//! Bot manager for background bot execution.
//!
//! This module manages running bots, spawning/stopping execution tasks,
//! and providing status queries for the GUI.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tokio::sync::{mpsc, RwLock};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::actors::decision::run_decision_loop;
use crate::actors::execution::{
    initialize_execution, run_execution_loop, ExecutionConfig, ExecutionState,
};
use crate::actors::market::MarketData;
use crate::actors::strategies::build_strategy;
use crate::actors::DecisionIntent;
use crate::bot::{BotConfig, BotInfo, BotStatus};
use crate::core::EventAnnotation;
use crate::stream::{WebSocketClient, WsConfig, WsEvent};

/// Runtime state for a single running bot.
pub struct BotRuntime {
    /// Bot configuration
    pub config: BotConfig,
    /// Event annotations
    pub annotations: EventAnnotation,
    /// When the bot was started
    pub started_at: DateTime<Utc>,
    /// Shared market data state
    pub market_state: Arc<RwLock<MarketData>>,
    /// Shared execution state
    pub execution_state: Arc<RwLock<ExecutionState>>,
    /// Shutdown signal senders for each task
    shutdown_txs: Vec<mpsc::Sender<()>>,
    /// Task handles for cleanup
    _handles: Vec<JoinHandle<()>>,
    /// Bot operation logs (recent entries)
    pub bot_logs: Arc<RwLock<Vec<String>>>,
}

impl BotRuntime {
    /// Get the current PnL from the execution state.
    pub async fn get_pnl(&self) -> Decimal {
        self.execution_state.read().await.session_pnl
    }

    /// Get the session duration.
    pub fn session_duration(&self) -> Duration {
        let elapsed = Utc::now() - self.started_at;
        Duration::from_secs(elapsed.num_seconds().max(0) as u64)
    }
}

/// Manager for all running bots.
pub struct BotManager {
    /// Running bots (bot_id -> runtime)
    bots: HashMap<String, BotRuntime>,
}

impl BotManager {
    /// Create a new bot manager.
    pub fn new() -> Self {
        Self {
            bots: HashMap::new(),
        }
    }

    /// Check if a bot is running.
    pub fn is_running(&self, bot_id: &str) -> bool {
        self.bots.contains_key(bot_id)
    }

    /// Get status for a specific bot.
    pub async fn get_status(&self, bot_id: &str) -> Option<BotStatus> {
        if let Some(runtime) = self.bots.get(bot_id) {
            Some(BotStatus {
                is_active: true,
                pnl: runtime.get_pnl().await,
                started_at: Some(runtime.started_at),
            })
        } else {
            None
        }
    }

    /// Get status for all running bots.
    pub async fn get_all_statuses(&self) -> HashMap<String, BotStatus> {
        let mut statuses = HashMap::new();
        for (id, runtime) in &self.bots {
            statuses.insert(
                id.clone(),
                BotStatus {
                    is_active: true,
                    pnl: runtime.get_pnl().await,
                    started_at: Some(runtime.started_at),
                },
            );
        }
        statuses
    }

    /// Get a reference to a running bot's runtime.
    pub fn get_runtime(&self, bot_id: &str) -> Option<&BotRuntime> {
        self.bots.get(bot_id)
    }

    /// Start a bot.
    pub async fn start_bot(
        &mut self,
        config: BotConfig,
        annotations: EventAnnotation,
    ) -> Result<(), String> {
        let bot_id = config.id.clone();

        if self.bots.contains_key(&bot_id) {
            return Err("Bot is already running".to_string());
        }

        info!(target: "bot_manager", bot_id = %bot_id, "Starting bot");

        // Get asset IDs from annotations, filtering by selected markets if specified
        let asset_ids: Vec<String> = if let Some(ref selected_market_ids) = config.selected_market_ids {
            // Filter to only selected markets
            annotations
                .markets
                .iter()
                .filter(|m| selected_market_ids.contains(&m.id))
                .flat_map(|m| m.assets.iter().map(|a| a.id.clone()))
                .collect()
        } else {
            // Backward compatible: use all markets
            annotations
                .markets
                .iter()
                .flat_map(|m| m.assets.iter().map(|a| a.id.clone()))
                .collect()
        };

        if asset_ids.is_empty() {
            return Err("No assets found for selected markets".to_string());
        }

        // Initialize execution
        let exec_config = ExecutionConfig {
            asset_ids: asset_ids.clone(),
            max_spend: config.max_spend,
        };

        let (client, execution_state, creds) = initialize_execution(exec_config)
            .await
            .map_err(|e| format!("Failed to initialize execution: {}", e))?;

        // Initialize market data
        let market_data = MarketData::new_with_assets(&annotations);
        let market_state = Arc::new(RwLock::new(market_data));

        // Create decision channel
        let (decision_tx, decision_rx) = mpsc::channel::<DecisionIntent>(1000);

        // Create shutdown channels for each task
        let (shutdown_tx, shutdown_rx_decision) = mpsc::channel::<()>(1);
        let (shutdown_tx2, shutdown_rx_market) = mpsc::channel::<()>(1);
        let (shutdown_tx3, shutdown_rx_monitor) = mpsc::channel::<()>(1);

        // Bot directory for logs
        let bot_dir = PathBuf::from(format!("appdata/bots/{}", bot_id));

        // Build strategy and initialize trade logging
        let mut strategy = build_strategy(&config.strategy_kind, Some(&config.strategy_config));
        strategy.set_log_dir(&bot_dir);
        let stream_log_path = bot_dir.join("stream.log");
        let bot_log_path = bot_dir.join("bot.log");

        // Create bot operation logs storage
        let bot_logs = Arc::new(RwLock::new(Vec::<String>::new()));

        // Initialize bot log with startup message
        {
            let mut logs = bot_logs.write().await;
            logs.push(format!("[{}] Bot starting - strategy: {}, max_spend: {}",
                Utc::now().to_rfc3339(),
                config.strategy_kind,
                config.max_spend
            ));
        }

        // Spawn market data stream
        let market_state_clone = market_state.clone();
        let asset_ids_clone = asset_ids.clone();
        let market_handle = tokio::spawn(async move {
            run_market_stream(market_state_clone, asset_ids_clone, stream_log_path, shutdown_rx_market).await;
        });

        // Spawn execution loop
        let execution_state_clone = execution_state.clone();
        let exec_handle = tokio::spawn(async move {
            run_execution_loop(decision_rx, execution_state_clone, client, creds).await;
        });

        // Spawn decision loop
        let market_state_clone = market_state.clone();
        let execution_state_clone = execution_state.clone();
        let decision_handle = tokio::spawn(async move {
            run_decision_loop(market_state_clone, execution_state_clone, decision_tx, strategy, shutdown_rx_decision).await;
        });

        // Spawn bot operation monitor (logs execution state changes)
        let monitor_market_state = market_state.clone();
        let monitor_execution_state = execution_state.clone();
        let monitor_bot_logs = bot_logs.clone();
        let monitor_handle = tokio::spawn(async move {
            run_bot_monitor(monitor_market_state, monitor_execution_state, monitor_bot_logs, bot_log_path, shutdown_rx_monitor).await;
        });

        // Create runtime
        let runtime = BotRuntime {
            config,
            annotations,
            started_at: Utc::now(),
            market_state,
            execution_state,
            shutdown_txs: vec![shutdown_tx, shutdown_tx2, shutdown_tx3],
            _handles: vec![market_handle, exec_handle, decision_handle, monitor_handle],
            bot_logs,
        };

        self.bots.insert(bot_id.clone(), runtime);
        info!(target: "bot_manager", bot_id = %bot_id, "Bot started successfully");

        Ok(())
    }

    /// Stop a bot.
    pub async fn stop_bot(&mut self, bot_id: &str) -> Result<(), String> {
        if let Some(runtime) = self.bots.remove(bot_id) {
            info!(target: "bot_manager", bot_id = %bot_id, "Stopping bot");

            // Send shutdown signal to all tasks
            for shutdown_tx in runtime.shutdown_txs {
                let _ = shutdown_tx.send(()).await;
            }

            info!(target: "bot_manager", bot_id = %bot_id, "Bot stopped");
            Ok(())
        } else {
            Err("Bot is not running".to_string())
        }
    }

    /// Update bot info list with current statuses.
    pub async fn update_bot_infos(&self, bots: &mut Vec<BotInfo>) {
        for bot in bots.iter_mut() {
            if let Some(status) = self.get_status(&bot.config.id).await {
                bot.status = status;
            }
        }
    }
}

impl Default for BotManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Run the market data WebSocket stream with logging to file.
async fn run_market_stream(
    market_state: Arc<RwLock<MarketData>>,
    asset_ids: Vec<String>,
    log_path: PathBuf,
    mut shutdown_rx: mpsc::Receiver<()>,
) {
    use crate::core::{parse_ws_message, ActionableEvent, WsMessage};
    use tokio::fs::OpenOptions;
    use tokio::io::AsyncWriteExt;

    let subscribe_msg = serde_json::json!({
        "type": "market",
        "assets_ids": asset_ids
    })
    .to_string();

    let config = WsConfig {
        on_connect_message: Some(subscribe_msg),
        ping_interval: Duration::from_secs(10),
        reconnect_delay: Duration::from_secs(3),
    };

    let (ws_events_tx, mut ws_events_rx) = mpsc::unbounded_channel::<WsEvent>();

    // Open log file for appending
    let mut log_file = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .await
    {
        Ok(f) => Some(f),
        Err(e) => {
            error!(target: "bot_manager", error = %e, path = ?log_path, "Failed to open stream log file");
            None
        }
    };

    loop {
        match WebSocketClient::connect(
            "wss://ws-subscriptions-clob.polymarket.com/ws/market",
            config.clone(),
            ws_events_tx.clone(),
        )
        .await
        {
            Ok(_handle) => {
                info!(target: "bot_manager", "Market stream connected");

                let mut event_id = 0u64;
                loop {
                    tokio::select! {
                        _ = shutdown_rx.recv() => {
                            info!(target: "bot_manager", "Market stream received shutdown signal");
                            return;
                        }
                        ws_event = ws_events_rx.recv() => {
                            let Some(ws_event) = ws_event else {
                                break;
                            };
                            match ws_event {
                                WsEvent::Message(text) => {
                                    // Write to log file
                                    if let Some(ref mut file) = log_file {
                                        let now = Utc::now();
                                        let log_line = format!("[{}] {}\n", now.to_rfc3339(), text);
                                        if let Err(e) = file.write_all(log_line.as_bytes()).await {
                                            error!(target: "bot_manager", error = %e, "Failed to write to stream log");
                                        }
                                        let _ = file.flush().await;
                                    }

                                    // Update market state
                                    if let Ok(ws_msg) = parse_ws_message(&text) {
                                        if let WsMessage::Events(market_events) = ws_msg {
                                            let now = Utc::now();
                                            let mut market = market_state.write().await;
                                            for market_event in market_events {
                                                let actionable = ActionableEvent {
                                                    id: event_id,
                                                    market_event,
                                                    timestamp: now,
                                                };
                                                market.update(&actionable);
                                                event_id += 1;
                                            }
                                        }
                                    }
                                }
                                WsEvent::Disconnected(reason) => {
                                    let reason_str = reason.unwrap_or_else(|| "unknown".to_string());
                                    warn!(target: "bot_manager", reason = %reason_str, "Market stream disconnected");
                                    break;
                                }
                                WsEvent::Error(err) => {
                                    error!(target: "bot_manager", error = %err, "Market stream error");
                                }
                                WsEvent::Connected => {
                                    info!(target: "bot_manager", "Market stream reconnected");
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                error!(target: "bot_manager", error = %e, "Failed to connect market stream");
            }
        }

        // Check for shutdown before reconnecting
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!(target: "bot_manager", "Market stream received shutdown signal during reconnect");
                return;
            }
            _ = tokio::time::sleep(Duration::from_secs(3)) => {
                info!(target: "bot_manager", "Reconnecting market stream...");
            }
        }
    }
}

/// Monitor bot execution state and log significant changes.
async fn run_bot_monitor(
    market_state: Arc<RwLock<MarketData>>,
    execution_state: Arc<RwLock<ExecutionState>>,
    bot_logs: Arc<RwLock<Vec<String>>>,
    log_path: PathBuf,
    mut shutdown_rx: mpsc::Receiver<()>,
) {
    use std::collections::HashSet;
    use tokio::fs::OpenOptions;
    use tokio::io::AsyncWriteExt;

    const MAX_LOG_ENTRIES: usize = 500;
    const MONITOR_INTERVAL_MS: u64 = 100;
    const HEARTBEAT_INTERVAL: u64 = 100; // Log heartbeat every 100 ticks (~10 seconds)

    // Open log file for appending
    let mut log_file = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .await
    {
        Ok(f) => Some(f),
        Err(e) => {
            error!(target: "bot_manager", error = %e, path = ?log_path, "Failed to open bot log file");
            None
        }
    };

    // Track previous state for change detection
    let mut prev_pending_count = 0usize;
    let mut _prev_active_count = 0usize;
    let mut prev_filled_count = 0usize;
    let mut prev_failed_count = 0usize;
    let mut seen_order_ids: HashSet<String> = HashSet::new();
    let mut prev_pnl = Decimal::ZERO;
    let mut tick_count: u64 = 0;

    let mut interval = tokio::time::interval(Duration::from_millis(MONITOR_INTERVAL_MS));

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!(target: "bot_manager", "Bot monitor received shutdown signal");
                return;
            }
            _ = interval.tick() => {
                tick_count += 1;

                let state = execution_state.read().await;
                let market = market_state.read().await;

                let mut new_logs = Vec::new();

                // Check for new pending orders
                if state.pending_orders.len() > prev_pending_count {
                    let new_pending = state.pending_orders.len() - prev_pending_count;
                    new_logs.push(format!("📤 {} new order(s) pending", new_pending));
                }

                // Check for new active orders
                for (order_id, order) in &state.active_orders {
                    if !seen_order_ids.contains(order_id) {
                        seen_order_ids.insert(order_id.clone());
                        let side = match order.side {
                            polymarket_rs_client::Side::BUY => "BUY",
                            polymarket_rs_client::Side::SELL => "SELL",
                        };
                        new_logs.push(format!(
                            "📋 ORDER ACTIVE: {} {} @ {} ({})",
                            side, order.size, order.price, &order_id[..8.min(order_id.len())]
                        ));
                    }
                }

                // Check for newly filled orders
                if state.filled_orders.len() > prev_filled_count {
                    for order in state.filled_orders.iter().skip(prev_filled_count) {
                        let side = match order.side {
                            polymarket_rs_client::Side::BUY => "BUY",
                            polymarket_rs_client::Side::SELL => "SELL",
                        };
                        new_logs.push(format!(
                            "✅ ORDER FILLED: {} {} @ {} ({})",
                            side, order.size, order.price, &order.order_id[..8.min(order.order_id.len())]
                        ));
                    }
                }

                // Check for newly failed orders
                if state.failed_orders.len() > prev_failed_count {
                    for order in state.failed_orders.iter().skip(prev_failed_count) {
                        new_logs.push(format!(
                            "❌ ORDER FAILED: {} ({})",
                            order.error, &order.idempotent_id[..8.min(order.idempotent_id.len())]
                        ));
                    }
                }

                // Check for significant PnL changes (>= $0.01)
                let pnl_diff = state.session_pnl - prev_pnl;
                if pnl_diff.abs() >= Decimal::new(1, 2) {
                    let direction = if pnl_diff > Decimal::ZERO { "📈" } else { "📉" };
                    new_logs.push(format!(
                        "{} PnL: ${:.2} (change: {:+.2})",
                        direction, state.session_pnl, pnl_diff
                    ));
                }

                // Heartbeat every HEARTBEAT_INTERVAL ticks
                if tick_count % HEARTBEAT_INTERVAL == 0 {
                    let market_assets = market.assets.len();
                    let assets_with_books = market.assets.iter().filter(|a| !a.bids.is_empty() || !a.asks.is_empty()).count();
                    let active_orders = state.active_orders.len();
                    let positions = state.positions.iter().filter(|(_, p)| p.shares != Decimal::ZERO).count();
                    let balance = state.initial_balance - state.total_spent;
                    
                    new_logs.push(format!(
                        "💓 HEARTBEAT: {} assets ({} with books) | {} active orders, {} positions | balance: ${:.2} | PnL: ${:.2}",
                        market_assets, assets_with_books, active_orders, positions, balance, state.session_pnl
                    ));
                }

                // Update tracking state
                prev_pending_count = state.pending_orders.len();
                _prev_active_count = state.active_orders.len();
                prev_filled_count = state.filled_orders.len();
                prev_failed_count = state.failed_orders.len();
                prev_pnl = state.session_pnl;

                drop(state);
                drop(market);

                // Write new logs
                if !new_logs.is_empty() {
                    let mut logs = bot_logs.write().await;
                    for log_line in &new_logs {
                        let timestamped = format!("[{}] {}", Utc::now().to_rfc3339(), log_line);

                        // Write to file
                        if let Some(ref mut file) = log_file {
                            let _ = file.write_all(format!("{}\n", timestamped).as_bytes()).await;
                        }

                        // Keep in memory
                        logs.push(timestamped);
                        if logs.len() > MAX_LOG_ENTRIES {
                            logs.remove(0);
                        }
                    }

                    // Flush file
                    if let Some(ref mut file) = log_file {
                        let _ = file.flush().await;
                    }
                }
            }
        }
    }
}

/// Global bot manager instance (wrapped in Arc<RwLock> for thread safety).
pub type SharedBotManager = Arc<RwLock<BotManager>>;

/// Create a new shared bot manager.
pub fn create_bot_manager() -> SharedBotManager {
    Arc::new(RwLock::new(BotManager::new()))
}
