//! Execution actor for posting orders to Polymarket.
//!
//! This module maintains execution state (orders, positions, balance) and
//! processes DecisionIntent events received via channel. It follows the same
//! pattern as the market actor: shared state via Arc<RwLock<ExecutionState>>.
//!
//! Also manages the user WebSocket stream for receiving order fill notifications.

use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use dotenv::dotenv;
use polymarket_rs_client::{AssetType, BalanceAllowanceParams, ClobClient, OpenOrder, OpenOrderParams, OrderArgs, OrderType, Side};
use rust_decimal::Decimal;
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::actors::decision::DecisionIntent;
use crate::core::{get_current_unix_time_secs, OrderUpdate, TradeUpdate, UserEvent};
use crate::stream::{WebSocketClient, WsConfig, WsEvent};

const POLYGON_CHAIN_ID: u64 = 137;
const CLOB_HOST: &str = "https://clob.polymarket.com";
const POLYMARKET_DATA_API: &str = "https://data-api.polymarket.com";
const POLYMARKET_USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";

// =============================================================================
// Credentials
// =============================================================================

/// Polymarket API credentials for HTTP and WebSocket authentication
#[derive(Clone)]
pub struct PolymarketCredentials {
    pub private_key: String,
    pub signature_type: u8,
    pub funder: String,
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
}

/// Raw environment credentials before API key derivation
struct EnvCredentials {
    private_key: String,
    signature_type: u8,
    funder: String,
}

/// Load and validate Polymarket credentials from environment variables.
/// Only loads raw credentials - API key derivation happens in initialize_execution().
fn load_env_credentials() -> Result<EnvCredentials> {
    dotenv().ok();

    let private_key = env::var("PRIVATE_KEY")
        .context("PRIVATE_KEY environment variable is required")?;
    let signature_type = env::var("SIGNATURE_TYPE")
        .context("SIGNATURE_TYPE environment variable is required")?
        .parse::<u8>()
        .context("SIGNATURE_TYPE must be a valid u8 number")?;
    let funder = env::var("FUNDER")
        .context("FUNDER environment variable is required")?;

    Ok(EnvCredentials {
        private_key,
        signature_type,
        funder,
    })
}

// =============================================================================
// Order Types
// =============================================================================

/// An order that has been submitted but is awaiting API response
#[derive(Debug, Clone)]
pub struct PendingOrder {
    pub idempotent_id: String,
    pub intent: DecisionIntent,
    pub submitted_at: Instant,
}

/// An order that has been accepted by the API but not yet fully filled
#[derive(Debug, Clone)]
pub struct ActiveOrder {
    pub order_id: String,
    pub asset_id: String,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub size_matched: Decimal,
    pub created_at: u64,
}

impl From<OpenOrder> for ActiveOrder {
    fn from(order: OpenOrder) -> Self {
        Self {
            order_id: order.id,
            asset_id: order.asset_id,
            side: order.side,
            price: order.price,
            size: order.original_size,
            size_matched: order.size_matched,
            created_at: order.created_at,
        }
    }
}

/// An order that has been completely filled
#[derive(Debug, Clone)]
pub struct FilledOrder {
    pub order_id: String,
    pub asset_id: String,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub filled_at: Instant,
}

/// An order that failed to be submitted to the API
#[derive(Debug, Clone)]
pub struct FailedOrder {
    pub idempotent_id: String,
    pub intent: DecisionIntent,
    pub error: String,
    pub failed_at: Instant,
}

// =============================================================================
// Position Tracking
// =============================================================================

/// Position in a specific asset
#[derive(Debug, Clone, Default)]
pub struct Position {
    /// Number of shares held (positive = long)
    pub shares: Decimal,
    /// Weighted average entry price
    pub avg_entry_price: Decimal,
    /// Total cost basis
    pub total_cost: Decimal,
    /// Realized P&L from closed positions
    pub realized_pnl: Decimal,
}

// =============================================================================
// Execution State
// =============================================================================

/// Complete execution state for the session
#[derive(Debug, Clone)]
pub struct ExecutionState {
    // Order tracking by lifecycle stage
    /// Orders submitted but awaiting API response (idempotent_id -> order)
    pub pending_orders: HashMap<String, PendingOrder>,
    /// Orders accepted by API, not yet filled (order_id -> order)
    pub active_orders: HashMap<String, ActiveOrder>,
    /// Completely filled orders
    pub filled_orders: Vec<FilledOrder>,
    /// Orders that failed to submit
    pub failed_orders: Vec<FailedOrder>,

    // Position tracking (asset_id -> position)
    pub positions: HashMap<String, Position>,
    
    // Deduplication: track processed trade IDs to avoid counting duplicates
    pub processed_trade_ids: HashSet<String>,

    /// Token IDs this bot is tracking. Trade updates for tokens outside this set
    /// are ignored to prevent phantom positions from other bots on the same account.
    pub tracked_asset_ids: HashSet<String>,

    // Balance tracking
    pub initial_balance: Decimal,
    pub total_spent: Decimal,
    pub max_spend: Decimal,

    // Session metrics
    pub session_pnl: Decimal,
}

impl ExecutionState {
    pub fn new(max_spend: Decimal) -> Self {
        Self {
            pending_orders: HashMap::new(),
            active_orders: HashMap::new(),
            filled_orders: Vec::new(),
            failed_orders: Vec::new(),
            positions: HashMap::new(),
            processed_trade_ids: HashSet::new(),
            tracked_asset_ids: HashSet::new(),
            initial_balance: Decimal::ZERO,
            total_spent: Decimal::ZERO,
            max_spend,
            session_pnl: Decimal::ZERO,
        }
    }

    /// Check if we can spend the given amount without exceeding max_spend
    pub fn can_spend(&self, amount: Decimal) -> bool {
        self.total_spent + amount <= self.max_spend
    }

    /// Get remaining spend capacity
    pub fn remaining_spend(&self) -> Decimal {
        self.max_spend - self.total_spent
    }
}

impl Default for ExecutionState {
    fn default() -> Self {
        Self::new(Decimal::ZERO)
    }
}

// =============================================================================
// Execution Configuration
// =============================================================================

/// Configuration for the execution actor
#[derive(Clone)]
pub struct ExecutionConfig {
    pub asset_ids: Vec<String>,
    pub max_spend: Decimal,
}

// =============================================================================
// Position Fetching from Data API
// =============================================================================

/// Position data from Polymarket Data API for wallet display (includes optional display fields)
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletPosition {
    pub asset: String,
    pub size: f64,
    pub avg_price: f64,
    #[serde(default)]
    pub current_value: f64,
    #[serde(default)]
    pub initial_value: f64,
    #[serde(default)]
    pub realized_pnl: f64,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub event_slug: Option<String>,
    #[serde(default)]
    pub condition_id: Option<String>,
    #[serde(default)]
    pub redeemable: bool,
}

/// Wallet data for display (balance + all positions)
#[derive(Debug, Clone)]
pub struct WalletData {
    pub balance: Decimal,
    pub positions: Vec<WalletPosition>,
}

/// Fetch all positions from Polymarket Data API (no filtering)
async fn fetch_all_positions_inner(user_address: &str) -> Vec<WalletPosition> {
    let http_client = reqwest::Client::new();
    let url = format!("{}/positions?user={}&sizeThreshold=0", POLYMARKET_DATA_API, user_address);

    match http_client.get(&url).send().await {
        Ok(response) => match response.json::<Vec<WalletPosition>>().await {
            Ok(positions) => positions
                .into_iter()
                .filter(|p| p.size.abs() > 0.0001)
                .collect(),
            Err(e) => {
                warn!(target: "execution", error = %e, "Failed to parse positions response");
                Vec::new()
            }
        },
        Err(e) => {
            warn!(target: "execution", error = %e, "Failed to fetch positions from Data API");
            Vec::new()
        }
    }
}

/// Fetch existing positions from Polymarket Data API (filtered by asset_ids)
async fn fetch_existing_positions(user_address: &str, asset_ids: &[String]) -> Vec<WalletPosition> {
    let all = fetch_all_positions_inner(user_address).await;
    let filtered: Vec<_> = all
        .into_iter()
        .filter(|p| asset_ids.contains(&p.asset))
        .collect();
    info!(
        target: "execution",
        total_fetched = filtered.len(),
        "Fetched existing positions from Data API"
    );
    filtered
}

/// Fetch wallet balance and all positions for the connected wallet.
/// Requires PRIVATE_KEY, SIGNATURE_TYPE, FUNDER env vars to be set.
pub async fn fetch_wallet_data(include_redeemable: bool) -> Result<WalletData, String> {
    let env_creds = load_env_credentials().map_err(|e| e.to_string())?;

    let mut client = ClobClient::with_l1_headers(
        CLOB_HOST,
        &env_creds.private_key,
        POLYGON_CHAIN_ID,
        Some(env_creds.signature_type),
        Some(env_creds.funder.clone()),
    );

    let api_creds = client
        .derive_api_key(None)
        .await
        .map_err(|e| e.to_string())?;

    client.set_api_creds(api_creds);

    let user_address = if !env_creds.funder.is_empty() {
        env_creds.funder.clone()
    } else {
        client.get_address().unwrap_or_default()
    };

    let mut balance = Decimal::ZERO;
    let balance_params = BalanceAllowanceParams {
        asset_type: Some(AssetType::COLLATERAL),
        token_id: None,
        signature_type: None,
    };
    if let Ok(balance_response) = client.get_balance_allowance(Some(balance_params)).await {
        if let Some(b) = balance_response.get("balance") {
            if let Some(s) = b.as_str() {
                if let Ok(v) = s.parse::<Decimal>() {
                    balance = v / Decimal::from(1_000_000);
                }
            }
        }
    }

    let positions = if user_address.is_empty() {
        Vec::new()
    } else {
        fetch_all_positions_inner(&user_address)
            .await
            .into_iter()
            .filter(|p| !p.redeemable || include_redeemable)
            .collect()
    };

    Ok(WalletData { balance, positions })
}

// =============================================================================
// Execution Actor
// =============================================================================

/// Initialize the execution actor.
///
/// This function:
/// 1. Loads Polymarket credentials from environment
/// 2. Creates a ClobClient and derives API credentials (once)
/// 3. Fetches initial balance via get_balance_allowance
/// 4. Fetches existing positions from the Data API
/// 5. Fetches existing orders for the configured asset IDs
/// 6. Returns the initialized client, state, and credentials (for user stream auth)
pub async fn initialize_execution(
    config: ExecutionConfig,
) -> Result<(Arc<ClobClient>, Arc<RwLock<ExecutionState>>, PolymarketCredentials)> {
    // Load environment credentials
    let env_creds = load_env_credentials()?;

    // Create client with L1 headers
    let mut client = ClobClient::with_l1_headers(
        CLOB_HOST,
        &env_creds.private_key,
        POLYGON_CHAIN_ID,
        Some(env_creds.signature_type),
        Some(env_creds.funder.clone()),
    );

    // Derive API credentials ONCE using derive_api_key (matching test_execution.rs pattern)
    let api_creds = client
        .derive_api_key(None)
        .await
        .context("Failed to derive API credentials")?;

    info!(target: "execution", "API credentials derived successfully");

    // Store credentials for WebSocket auth BEFORE setting on client
    let creds = PolymarketCredentials {
        private_key: env_creds.private_key,
        signature_type: env_creds.signature_type,
        funder: env_creds.funder,
        api_key: api_creds.api_key.clone(),
        api_secret: api_creds.secret.clone(),
        passphrase: api_creds.passphrase.clone(),
    };

    // Set credentials on client for HTTP requests
    client.set_api_creds(api_creds);

    // Create state
    let mut state = ExecutionState::new(config.max_spend);

    // Record which tokens this bot tracks so the user stream handler
    // only processes trades for our tokens (not other bots on the same account).
    state.tracked_asset_ids = config.asset_ids.iter().cloned().collect();

    // Fetch existing positions from Data API
    // Try funder address first (proxy wallet), then fall back to signer address
    let user_address = if !creds.funder.is_empty() {
        creds.funder.clone()
    } else {
        client.get_address().unwrap_or_default()
    };
    
    if !user_address.is_empty() {
        let existing_positions = fetch_existing_positions(&user_address, &config.asset_ids).await;
        for pos in existing_positions {
            if pos.size.abs() > 0.0001 {  // Only add non-zero positions
                let shares = Decimal::try_from(pos.size).unwrap_or(Decimal::ZERO);
                let avg_price = Decimal::try_from(pos.avg_price).unwrap_or(Decimal::ZERO);
                let total_cost = shares * avg_price;
                let realized_pnl = Decimal::try_from(pos.realized_pnl).unwrap_or(Decimal::ZERO);
                
                state.positions.insert(pos.asset.clone(), Position {
                    shares,
                    avg_entry_price: avg_price,
                    total_cost,
                    realized_pnl,
                });
                
                info!(
                    target: "execution",
                    asset_id = %pos.asset,
                    shares = %shares,
                    avg_price = %avg_price,
                    "Loaded existing position"
                );
            }
        }
    } else {
        warn!(target: "execution", "Could not get user address, skipping position fetch");
    }

    // Fetch initial balance
    let balance_params = BalanceAllowanceParams {
        asset_type: Some(AssetType::COLLATERAL),
        token_id: None,
        signature_type: None,
    };
    match client.get_balance_allowance(Some(balance_params)).await {
        Ok(balance_response) => {
            // The response is a JSON Value, extract the balance
            // Note: Polymarket API returns balance in micro-units (10^-6 USDC)
            if let Some(balance) = balance_response.get("balance") {
                if let Some(balance_str) = balance.as_str() {
                    if let Ok(balance_val) = balance_str.parse::<Decimal>() {
                        // Convert from micro-units to USDC
                        state.initial_balance = balance_val / Decimal::from(1_000_000);
                        info!(target: "execution", balance = %state.initial_balance, "Initial balance fetched");
                    }
                }
            }
        }
        Err(e) => {
            warn!(target: "execution", error = %e, "Failed to fetch initial balance, continuing with zero");
        }
    }

    // Fetch existing orders for configured assets
    for asset_id in &config.asset_ids {
        let params = OpenOrderParams {
            id: None,
            asset_id: Some(asset_id.clone()),
            market: None,
        };

        match client.get_orders(Some(&params), None).await {
            Ok(orders) => {
                for order in orders {
                    // Only add non-filled orders as active
                    if order.status != "FILLED" && order.status != "CANCELLED" {
                        let active_order = ActiveOrder::from(order);
                        state.active_orders.insert(active_order.order_id.clone(), active_order);
                    }
                }
            }
            Err(e) => {
                warn!(target: "execution", asset_id = %asset_id, error = %e, "Failed to fetch existing orders");
            }
        }
    }

    info!(
        target: "execution",
        initial_balance = %state.initial_balance,
        active_orders = state.active_orders.len(),
        positions = state.positions.len(),
        max_spend = %state.max_spend,
        "Execution actor initialized"
    );

    Ok((Arc::new(client), Arc::new(RwLock::new(state)), creds))
}

// =============================================================================
// User Stream
// =============================================================================

/// Parse a user event from the WebSocket message
fn parse_user_event(payload: &str) -> Result<Option<UserEvent>> {
    // Try to parse as a UserEvent directly
    match serde_json::from_str::<UserEvent>(payload) {
        Ok(event) => Ok(Some(event)),
        Err(_) => {
            // Try to parse as an array of events
            if let Ok(events) = serde_json::from_str::<Vec<UserEvent>>(payload) {
                // Return the first event if multiple
                Ok(events.into_iter().next())
            } else {
                // Could be a heartbeat or other message type
                debug!(target: "execution", payload = %payload, "Non-event message received");
                Ok(None)
            }
        }
    }
}

/// Spawn the user WebSocket stream for receiving order fill notifications.
/// Returns a receiver for UserEvent messages.
pub async fn spawn_user_stream(
    creds: &PolymarketCredentials,
) -> Result<mpsc::UnboundedReceiver<UserEvent>> {
    // Build authentication message
    let timestamp = get_current_unix_time_secs();
    let auth_msg = serde_json::json!({
        "type": "subscribe",
        "channel": "user",
        "auth": {
            "apiKey": creds.api_key,
            "secret": creds.api_secret,
            "passphrase": creds.passphrase,
            "timestamp": timestamp.to_string()
        }
    })
    .to_string();

    let ws_config = WsConfig {
        on_connect_message: Some(auth_msg),
        ping_interval: Duration::from_secs(10),
        reconnect_delay: Duration::from_secs(3),
    };

    let (ws_events_tx, mut ws_events_rx) = mpsc::unbounded_channel::<WsEvent>();
    let (user_events_tx, user_events_rx) = mpsc::unbounded_channel::<UserEvent>();

    let _handle = WebSocketClient::connect(POLYMARKET_USER_WS_URL, ws_config, ws_events_tx).await?;

    info!(target: "execution", "User stream connecting...");

    // Spawn task to process WebSocket events and forward UserEvents
    tokio::spawn(async move {
        while let Some(ws_event) = ws_events_rx.recv().await {
            match ws_event {
                WsEvent::Connected => {
                    info!(target: "execution", "User stream connected and authenticated");
                }
                WsEvent::Message(text) => {
                    match parse_user_event(&text) {
                        Ok(Some(event)) => {
                            debug!(target: "execution", event = ?event, "Received user event");
                            if let Err(e) = user_events_tx.send(event) {
                                warn!(target: "execution", error = %e, "Failed to send user event");
                                break;
                            }
                        }
                        Ok(None) => {
                            // Heartbeat or unrecognized message, ignore
                        }
                        Err(e) => {
                            warn!(target: "execution", error = %e, payload = %text, "Failed to parse user event");
                        }
                    }
                }
                WsEvent::Disconnected(reason) => {
                    warn!(target: "execution", reason = ?reason, "User stream disconnected");
                }
                WsEvent::Error(e) => {
                    warn!(target: "execution", error = %e, "User stream error");
                }
            }
        }
    });

    Ok(user_events_rx)
}

// =============================================================================
// User Event Handlers
// =============================================================================

/// Handle an order update from the user stream
fn handle_order_update(state: &mut ExecutionState, update: OrderUpdate) {
    let order_id = &update.order_id;

    // Check if we're tracking this order
    if let Some(active_order) = state.active_orders.get_mut(order_id) {
        // Update size_matched if provided
        if let Some(size_matched_str) = &update.size_matched {
            if let Ok(size_matched) = size_matched_str.parse::<Decimal>() {
                active_order.size_matched = size_matched;
            }
        }

        // Check if order is fully filled or cancelled
        match update.status.as_str() {
            "FILLED" => {
                // Move from active to filled
                if let Some(order) = state.active_orders.remove(order_id) {
                    info!(
                        target: "execution",
                        order_id = %order_id,
                        asset_id = %order.asset_id,
                        size = %order.size,
                        price = %order.price,
                        "Order fully filled"
                    );
                    state.filled_orders.push(FilledOrder {
                        order_id: order.order_id,
                        asset_id: order.asset_id,
                        side: order.side,
                        price: order.price,
                        size: order.size,
                        filled_at: Instant::now(),
                    });
                }
            }
            "CANCELLED" => {
                // Remove from active orders
                if let Some(order) = state.active_orders.remove(order_id) {
                    info!(
                        target: "execution",
                        order_id = %order_id,
                        "Order cancelled"
                    );
                    // Refund spend if it was a buy order
                    if matches!(order.side, Side::BUY) {
                        let unfilled_size = order.size - order.size_matched;
                        let refund = unfilled_size * order.price;
                        state.total_spent -= refund;
                    }
                }
            }
            _ => {
                // Other status updates (e.g., "LIVE", "MATCHED")
                debug!(
                    target: "execution",
                    order_id = %order_id,
                    status = %update.status,
                    "Order status update"
                );
            }
        }
    } else {
        debug!(
            target: "execution",
            order_id = %order_id,
            status = %update.status,
            "Received update for unknown order"
        );
    }
}

/// Handle a trade update from the user stream
fn handle_trade_update(state: &mut ExecutionState, trade: TradeUpdate) {
    // Ignore trades for tokens this bot isn't tracking.
    // The user stream is account-wide, so other bots' trades arrive here too.
    if !state.tracked_asset_ids.is_empty() && !state.tracked_asset_ids.contains(&trade.asset_id) {
        return;
    }

    // Deduplicate: skip if we've already processed this trade
    if state.processed_trade_ids.contains(&trade.trade_id) {
        return;
    }
    state.processed_trade_ids.insert(trade.trade_id.clone());

    // Use maker_order_id if order_id (taker) is empty - handles sells via UI
    let order_id = if trade.order_id.is_empty() {
        trade.maker_order_id.as_deref().unwrap_or("")
    } else {
        &trade.order_id
    };

    // Update position based on trade
    if let (Some(size_str), Some(price_str), Some(side_str)) =
        (&trade.size, &trade.price, &trade.side)
    {
        if let (Ok(size), Ok(price)) = (size_str.parse::<Decimal>(), price_str.parse::<Decimal>()) {
            let asset_id = &trade.asset_id;
            let position = state.positions.entry(asset_id.clone()).or_default();

            let is_buy = side_str == "BUY";
            let trade_value = size * price;

            if is_buy {
                // Buying increases position
                let new_shares = position.shares + size;
                if new_shares > Decimal::ZERO {
                    position.avg_entry_price =
                        (position.total_cost + trade_value) / new_shares;
                }
                position.shares = new_shares;
                position.total_cost += trade_value;
            } else {
                // Selling decreases position
                if position.shares > Decimal::ZERO {
                    // Calculate realized P&L
                    let cost_basis = size * position.avg_entry_price;
                    let realized = trade_value - cost_basis;
                    position.realized_pnl += realized;
                    state.session_pnl += realized;

                    // Free up the budget that was tied in this position so
                    // total_spent tracks current exposure, not lifetime spend.
                    state.total_spent = state
                        .total_spent
                        .saturating_sub(cost_basis);
                }
                position.shares -= size;
                position.total_cost = position.shares * position.avg_entry_price;
            }

            info!(
                target: "execution",
                trade_id = %trade.trade_id,
                order_id = %order_id,
                asset_id = %asset_id,
                side = %side_str,
                size = %size,
                price = %price,
                position_shares = %position.shares,
                "Trade executed"
            );
        }
    }

    // Update active order's size_matched if we're tracking it
    if let Some(active_order) = state.active_orders.get_mut(order_id) {
        if let Some(size_str) = &trade.size {
            if let Ok(size) = size_str.parse::<Decimal>() {
                active_order.size_matched += size;
            }
        }
    }
}

/// Run the execution loop.
///
/// Consumes DecisionIntent events from `rx` and UserEvent from the user stream,
/// posts orders to Polymarket, and updates shared state. Orders are executed concurrently.
pub async fn run_execution_loop(
    mut rx: mpsc::Receiver<DecisionIntent>,
    state: Arc<RwLock<ExecutionState>>,
    client: Arc<ClobClient>,
    creds: PolymarketCredentials,
) {
    info!(target: "execution", "Execution loop started");

    // Spawn user stream to receive order fill notifications
    let mut user_rx = match spawn_user_stream(&creds).await {
        Ok(rx) => Some(rx),
        Err(e) => {
            warn!(target: "execution", error = %e, "Failed to spawn user stream, continuing without fill notifications");
            None
        }
    };

    loop {
        tokio::select! {
            // Handle DecisionIntent from strategy
            Some(intent) = rx.recv() => {
                handle_decision_intent(intent, &state, &client).await;
            }

            // Handle UserEvent from user stream (if available)
            Some(user_event) = async {
                match &mut user_rx {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let mut state_write = state.write().await;
                match user_event {
                    UserEvent::Order(update) => {
                        handle_order_update(&mut state_write, update);
                    }
                    UserEvent::Trade(trade) => {
                        handle_trade_update(&mut state_write, trade);
                    }
                }
            }

            // Both channels closed
            else => {
                info!(target: "execution", "All channels closed, stopping execution loop");
                break;
            }
        }
    }

    info!(target: "execution", "Execution loop stopped");
}

/// Handle a DecisionIntent by posting an order
async fn handle_decision_intent(
    intent: DecisionIntent,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    match intent {
        DecisionIntent::Buy(..) | DecisionIntent::Sell(..) => {
            handle_limit_order(intent, state, client).await;
        }
        DecisionIntent::FokBuy { .. } | DecisionIntent::FokSell { .. } => {
            handle_fok_order(intent, state, client).await;
        }
        DecisionIntent::CancelOrder { order_id } => {
            handle_cancel_order(order_id, state, client).await;
        }
        DecisionIntent::CancelAllForToken { token_id } => {
            handle_cancel_all_for_token(token_id, state, client).await;
        }
        DecisionIntent::BatchFok(orders) => {
            handle_batch_fok(orders, state, client).await;
        }
    }
}

/// Handle a GTC limit order (Buy/Sell)
async fn handle_limit_order(
    intent: DecisionIntent,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    // Generate idempotent ID
    let idempotent_id = Uuid::new_v4().to_string();

    // Extract order details for spend check (handle_limit_order only handles Buy/Sell)
    let (size, price, is_buy) = match &intent {
        DecisionIntent::Buy(_, size, price) => (*size, *price, true),
        DecisionIntent::Sell(_, size, price) => (*size, *price, false),
        // Other variants are handled by dedicated functions
        DecisionIntent::FokBuy { .. }
        | DecisionIntent::FokSell { .. }
        | DecisionIntent::CancelOrder { .. }
        | DecisionIntent::CancelAllForToken { .. }
        | DecisionIntent::BatchFok(_) => return,
    };

    let order_cost = size * price;

    // Check max_spend constraint (only for buys, sells don't cost money)
    {
        let state_read = state.read().await;
        if is_buy && !state_read.can_spend(order_cost) {
            warn!(
                target: "execution",
                idempotent_id = %idempotent_id,
                order_cost = %order_cost,
                remaining = %state_read.remaining_spend(),
                "Order rejected: would exceed max_spend"
            );
            return;
        }
    }

    // Store as pending immediately
    {
        let mut state_write = state.write().await;
        state_write.pending_orders.insert(
            idempotent_id.clone(),
            PendingOrder {
                idempotent_id: idempotent_id.clone(),
                intent: intent.clone(),
                submitted_at: Instant::now(),
            },
        );

        // Pre-allocate spend for buys
        if is_buy {
            state_write.total_spent += order_cost;
        }
    }

    // Spawn task to post order concurrently
    let state_clone = state.clone();
    let client_clone = client.clone();
    let idempotent_id_clone = idempotent_id.clone();

    tokio::spawn(async move {
        let result = post_order(&client_clone, &intent, OrderType::GTC).await;

        let mut state_write = state_clone.write().await;

        // Remove from pending
        state_write.pending_orders.remove(&idempotent_id_clone);

        match result {
            Ok(order_id) => {
                info!(
                    target: "execution",
                    idempotent_id = %idempotent_id_clone,
                    order_id = %order_id,
                    "Order posted successfully"
                );

                // Add to active orders
                let (asset_id, size, price, side) = match &intent {
                    DecisionIntent::Buy(token, size, price) => {
                        (token.clone(), *size, *price, Side::BUY)
                    }
                    DecisionIntent::Sell(token, size, price) => {
                        (token.clone(), *size, *price, Side::SELL)
                    }
                    // Other variants are handled by dedicated functions
                    DecisionIntent::FokBuy { .. }
                    | DecisionIntent::FokSell { .. }
                    | DecisionIntent::CancelOrder { .. }
                    | DecisionIntent::CancelAllForToken { .. }
                    | DecisionIntent::BatchFok(_) => return,
                };

                state_write.active_orders.insert(
                    order_id.clone(),
                    ActiveOrder {
                        order_id,
                        asset_id,
                        side,
                        price,
                        size,
                        size_matched: Decimal::ZERO,
                        created_at: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_secs(),
                    },
                );
            }
            Err(e) => {
                error!(
                    target: "execution",
                    idempotent_id = %idempotent_id_clone,
                    error = %e,
                    "Failed to post order"
                );

                // Refund the pre-allocated spend for buys
                if is_buy {
                    state_write.total_spent -= order_cost;
                }

                // Add to failed orders
                state_write.failed_orders.push(FailedOrder {
                    idempotent_id: idempotent_id_clone,
                    intent,
                    error: e.to_string(),
                    failed_at: Instant::now(),
                });
            }
        }
    });
}

/// Handle a FOK order
async fn handle_fok_order(
    intent: DecisionIntent,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    let (token_id, size, price, is_buy) = match &intent {
        DecisionIntent::FokBuy { token_id, size, price } => (token_id.clone(), *size, *price, true),
        DecisionIntent::FokSell { token_id, size, price } => (token_id.clone(), *size, *price, false),
        _ => return,
    };

    let order_cost = size * price;

    // Check max_spend constraint for buys
    {
        let state_read = state.read().await;
        if is_buy && !state_read.can_spend(order_cost) {
            warn!(
                target: "execution",
                token_id = %token_id,
                order_cost = %order_cost,
                remaining = %state_read.remaining_spend(),
                "FOK order rejected: would exceed max_spend"
            );
            return;
        }
    }

    // Pre-allocate spend for buys
    if is_buy {
        let mut state_write = state.write().await;
        state_write.total_spent += order_cost;
    }

    // Post FOK order
    let result = post_order(client, &intent, OrderType::FOK).await;

    match result {
        Ok(order_id) => {
            info!(
                target: "execution",
                order_id = %order_id,
                token_id = %token_id,
                "FOK order posted successfully"
            );
            // FOK orders don't rest on book - they either fill immediately or cancel
            // The user stream will notify us if it filled
        }
        Err(e) => {
            error!(
                target: "execution",
                token_id = %token_id,
                error = %e,
                "Failed to post FOK order"
            );

            // Refund the pre-allocated spend for buys
            if is_buy {
                let mut state_write = state.write().await;
                state_write.total_spent -= order_cost;
            }
        }
    }
}

/// Handle a cancel order request
async fn handle_cancel_order(
    order_id: String,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    let result = cancel_order(client, &order_id).await;

    match result {
        Ok(()) => {
            info!(target: "execution", order_id = %order_id, "Order cancelled");
            // Remove from active orders and refund if needed
            let mut state_write = state.write().await;
            if let Some(order) = state_write.active_orders.remove(&order_id) {
                if matches!(order.side, Side::BUY) {
                    let unfilled = order.size - order.size_matched;
                    state_write.total_spent -= unfilled * order.price;
                }
            }
        }
        Err(e) => {
            warn!(target: "execution", order_id = %order_id, error = %e, "Failed to cancel order");
        }
    }
}

/// Handle a cancel all orders for token request
async fn handle_cancel_all_for_token(
    token_id: String,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    let result = cancel_all_for_token(client, &token_id).await;

    match result {
        Ok(()) => {
            info!(target: "execution", token_id = %token_id, "All orders cancelled for token");
            // Remove all active orders for this token and refund
            let mut state_write = state.write().await;
            let orders_to_remove: Vec<_> = state_write
                .active_orders
                .iter()
                .filter(|(_, o)| o.asset_id == token_id)
                .map(|(id, o)| (id.clone(), o.clone()))
                .collect();

            for (order_id, order) in orders_to_remove {
                state_write.active_orders.remove(&order_id);
                if matches!(order.side, Side::BUY) {
                    let unfilled = order.size - order.size_matched;
                    state_write.total_spent -= unfilled * order.price;
                }
            }
        }
        Err(e) => {
            warn!(target: "execution", token_id = %token_id, error = %e, "Failed to cancel orders for token");
        }
    }
}

/// Handle a batch of FOK orders (for arb execution)
async fn handle_batch_fok(
    orders: Vec<DecisionIntent>,
    state: &Arc<RwLock<ExecutionState>>,
    client: &Arc<ClobClient>,
) {
    // Calculate total cost for budget check
    let total_cost: Decimal = orders
        .iter()
        .filter_map(|intent| match intent {
            DecisionIntent::FokBuy { size, price, .. } => Some(*size * *price),
            _ => None,
        })
        .sum();

    // Check max_spend constraint
    {
        let state_read = state.read().await;
        if !state_read.can_spend(total_cost) {
            warn!(
                target: "execution",
                total_cost = %total_cost,
                remaining = %state_read.remaining_spend(),
                "Batch FOK rejected: would exceed max_spend"
            );
            return;
        }
    }

    // Pre-allocate spend
    {
        let mut state_write = state.write().await;
        state_write.total_spent += total_cost;
    }

    // Post batch FOK orders
    let results = post_batch_fok(client, &orders).await;

    // Calculate actual spent (sum of successful buy orders)
    let mut actual_spent = Decimal::ZERO;
    for (i, result) in results.iter().enumerate() {
        if result.is_ok() {
            if let Some(DecisionIntent::FokBuy { size, price, .. }) = orders.get(i) {
                actual_spent += *size * *price;
            }
        }
    }

    // Refund the difference
    let refund = total_cost - actual_spent;
    if refund > Decimal::ZERO {
        let mut state_write = state.write().await;
        state_write.total_spent -= refund;
    }

    // Log results
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    let fail_count = results.len() - success_count;

    if fail_count > 0 {
        warn!(
            target: "execution",
            success = success_count,
            failed = fail_count,
            "Batch FOK partially failed - leg risk may exist"
        );
    } else {
        info!(
            target: "execution",
            count = success_count,
            "Batch FOK completed successfully"
        );
    }
}

/// Post an order to Polymarket and return the order ID on success.
/// Handles both GTC (Buy/Sell) and FOK (FokBuy/FokSell) order types.
async fn post_order(client: &ClobClient, intent: &DecisionIntent, order_type: OrderType) -> Result<String> {
    let (token_id, price, size, side) = match intent {
        DecisionIntent::Buy(token, size, price) => (token.clone(), *price, *size, Side::BUY),
        DecisionIntent::Sell(token, size, price) => (token.clone(), *price, *size, Side::SELL),
        DecisionIntent::FokBuy { token_id, size, price } => (token_id.clone(), *price, *size, Side::BUY),
        DecisionIntent::FokSell { token_id, size, price } => (token_id.clone(), *price, *size, Side::SELL),
        _ => return Err(anyhow::anyhow!("post_order only handles Buy/Sell/FokBuy/FokSell intents")),
    };

    info!(
        target: "execution",
        token_id = %token_id,
        side = ?side,
        price = %price,
        size = %size,
        order_type = ?order_type,
        "Posting order"
    );

    let order_args = OrderArgs { token_id, price, size, side };

    let signed_order = client
        .create_order(&order_args, None, None, None)
        .await
        .context("Failed to create order")?;

    let result = client
        .post_order(signed_order, order_type)
        .await
        .context("Failed to post order")?;

    // Extract order ID from response
    let order_id = result
        .get("orderID")
        .or_else(|| result.get("order_id"))
        .or_else(|| result.get("id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    Ok(order_id)
}

/// Cancel a specific order by ID
async fn cancel_order(client: &ClobClient, order_id: &str) -> Result<()> {
    info!(target: "execution", order_id = %order_id, "Cancelling order");

    client
        .cancel(order_id)
        .await
        .context("Failed to cancel order")?;

    Ok(())
}

/// Cancel all orders for a specific token (asset)
async fn cancel_all_for_token(client: &ClobClient, token_id: &str) -> Result<()> {
    info!(target: "execution", token_id = %token_id, "Cancelling all orders for token");

    client
        .cancel_market_orders(None, Some(token_id))
        .await
        .context("Failed to cancel orders for token")?;

    Ok(())
}

/// Post a batch of FOK orders sequentially but as quickly as possible.
/// Returns results for each order in the same order as input.
async fn post_batch_fok(
    client: &ClobClient,
    orders: &[DecisionIntent],
) -> Vec<Result<String>> {
    let mut results = Vec::with_capacity(orders.len());

    for intent in orders {
        let result = match intent {
            DecisionIntent::FokBuy { .. } | DecisionIntent::FokSell { .. } => {
                post_order(client, intent, OrderType::FOK).await
            }
            _ => Err(anyhow::anyhow!("BatchFok only accepts FokBuy/FokSell intents")),
        };
        results.push(result);
    }

    results
}
