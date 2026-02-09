//! Live execution test - posts a buy and sell order, prints all API responses and user stream events.
//!
//! Usage:
//!   cargo run --example test_execution -- --token-id <TOKEN_ID> [--price <PRICE>] [--size <SIZE>]
//!
//! Example:
//!   cargo run --example test_execution -- \
//!     --token-id "21742633143463906290569050155826241533067272736897614950488156847949938836455" \
//!     --price 0.10 \
//!     --size 1.0

use std::env;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use dotenv::dotenv;
use polymarket_rs_client::{AssetType, BalanceAllowanceParams, ClobClient, OrderArgs, Side};
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use tokio::time;

const POLYGON_CHAIN_ID: u64 = 137;
const CLOB_HOST: &str = "https://clob.polymarket.com";
const POLYMARKET_USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";

#[derive(Parser, Debug)]
#[command(name = "test_execution")]
#[command(about = "Live test: post buy/sell orders and monitor user stream")]
struct Args {
    /// The token ID (asset ID) to trade
    #[arg(long)]
    token_id: String,

    /// Price for the buy order (default: 0.05 - very low, won't fill)
    #[arg(long, default_value = "0.05")]
    buy_price: Decimal,

    /// Price for the sell order (default: 0.95 - very high, won't fill)
    #[arg(long, default_value = "0.95")]
    sell_price: Decimal,

    /// Size of each order (default: 1.0)
    #[arg(long, default_value = "1.0")]
    size: Decimal,

    /// Duration to wait for user stream events before cancelling (seconds)
    #[arg(long, default_value = "10")]
    wait_secs: u64,

    /// Skip the sell order (only buy)
    #[arg(long, default_value = "false")]
    buy_only: bool,

    /// Skip the buy order (only sell) - requires having a position
    #[arg(long, default_value = "false")]
    sell_only: bool,
}

/// Credentials for both HTTP API and WebSocket auth
#[derive(Clone)]
struct Credentials {
    api_key: String,
    api_secret: String,
    passphrase: String,
}


/// Initialize client and derive credentials ONCE
async fn init_client() -> Result<(ClobClient, Credentials)> {
    dotenv().ok();

    let private_key =
        env::var("PRIVATE_KEY").context("PRIVATE_KEY environment variable is required")?;
    let signature_type = env::var("SIGNATURE_TYPE")
        .context("SIGNATURE_TYPE environment variable is required")?
        .parse::<u8>()
        .context("SIGNATURE_TYPE must be a valid u8 number")?;
    let funder = env::var("FUNDER").context("FUNDER environment variable is required")?;

    // Create client with L1 headers
    let mut client = ClobClient::with_l1_headers(
        CLOB_HOST,
        &private_key,
        POLYGON_CHAIN_ID,
        Some(signature_type),
        Some(funder),
    );

    println!("📡 Deriving API credentials...");
    println!("   Address: {:?}", client.get_address());
    
    let api_creds = client
        .derive_api_key(None)
        .await
        .context("Failed to derive API credentials")?;

    println!("✅ API credentials derived successfully");
    println!("   API Key: {}", &api_creds.api_key);
    println!("   Secret (first 20 chars): {}...", &api_creds.secret[..20.min(api_creds.secret.len())]);
    println!("   Passphrase: {}", &api_creds.passphrase);

    // Store credentials for WebSocket auth BEFORE setting on client
    let creds = Credentials {
        api_key: api_creds.api_key.clone(),
        api_secret: api_creds.secret.clone(),
        passphrase: api_creds.passphrase.clone(),
    };
    
    // Set credentials on client for HTTP requests
    client.set_api_creds(api_creds);

    // Verify credentials work by listing API keys (uses L2 auth with GET, no body)
    println!("\n🔐 Verifying credentials by listing API keys...");
    match client.get_api_keys().await {
        Ok(keys) => {
            println!("✅ get_api_keys succeeded! Found {} API key(s)", keys.len());
            for key in &keys {
                println!("   - {}", key);
            }
        }
        Err(e) => {
            println!("❌ get_api_keys failed: {}", e);
        }
    }

    // Also test balance (uses L2 auth with GET, no body)
    println!("\n💰 Verifying credentials by fetching balance...");
    let balance_params = BalanceAllowanceParams {
        asset_type: Some(AssetType::COLLATERAL),
        token_id: None,
        signature_type: None,
    };
    match client.get_balance_allowance(Some(balance_params)).await {
        Ok(balance) => {
            println!("✅ get_balance_allowance succeeded!");
            println!("   Response: {}", serde_json::to_string_pretty(&balance).unwrap_or_default());
        }
        Err(e) => {
            println!("❌ get_balance_allowance failed: {}", e);
        }
    }

    Ok((client, creds))
}

fn get_current_unix_time_secs() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn spawn_user_stream(
    creds: &Credentials,
) -> Result<mpsc::UnboundedReceiver<serde_json::Value>> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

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
    });

    println!("\n📡 Connecting to user WebSocket stream...");
    println!("   URL: {}", POLYMARKET_USER_WS_URL);
    println!("   Auth message: {}", serde_json::to_string_pretty(&auth_msg)?);

    let (ws_stream, response) = tokio_tungstenite::connect_async(POLYMARKET_USER_WS_URL)
        .await
        .context("Failed to connect to user WebSocket")?;

    println!("✅ WebSocket connected!");
    println!("   Response status: {}", response.status());

    let (mut write, mut read) = ws_stream.split();

    // Send auth message
    write
        .send(Message::Text(auth_msg.to_string()))
        .await
        .context("Failed to send auth message")?;
    println!("✅ Auth message sent");

    let (tx, rx) = mpsc::unbounded_channel();

    // Spawn reader task
    tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    println!("\n📨 [USER STREAM] Raw message:");
                    // Try to pretty-print JSON
                    if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                        println!("{}", serde_json::to_string_pretty(&json).unwrap_or(text.clone()));
                        let _ = tx.send(json);
                    } else {
                        println!("{}", text);
                    }
                }
                Ok(Message::Binary(data)) => {
                    if let Ok(text) = String::from_utf8(data) {
                        println!("\n📨 [USER STREAM] Binary message (as text):");
                        if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                            println!("{}", serde_json::to_string_pretty(&json).unwrap_or(text.clone()));
                            let _ = tx.send(json);
                        } else {
                            println!("{}", text);
                        }
                    }
                }
                Ok(Message::Ping(_)) => {
                    println!("🏓 [USER STREAM] Ping received");
                }
                Ok(Message::Pong(_)) => {
                    println!("🏓 [USER STREAM] Pong received");
                }
                Ok(Message::Close(frame)) => {
                    println!("🔌 [USER STREAM] Connection closed: {:?}", frame);
                    break;
                }
                Ok(Message::Frame(_)) => {}
                Err(e) => {
                    println!("❌ [USER STREAM] Error: {}", e);
                    break;
                }
            }
        }
        println!("🔌 [USER STREAM] Reader task ended");
    });

    Ok(rx)
}

async fn get_balance(client: &ClobClient) -> Result<Decimal> {
    let params = BalanceAllowanceParams {
        asset_type: Some(AssetType::COLLATERAL),
        token_id: None,
        signature_type: None,
    };
    let balance = client.get_balance_allowance(Some(params)).await?;
    if let Some(balance) = balance.get("balance") {
        if let Some(balance_str) = balance.as_str() {
            if let Ok(balance_val) = balance_str.parse::<Decimal>() {
                return Ok(balance_val);
            }
        }
    }
    bail!("No balance found in response");
}

async fn post_order(client: &ClobClient, token_id: &str, side: Side, price: Decimal, size: Decimal) -> Result<String> {
    let side_str = match side {
        Side::BUY => "BUY",
        Side::SELL => "SELL",
    };

    println!("\n📤 Posting {} order:", side_str);
    println!("   Token ID: {}", token_id);
    println!("   Price: {}", price);
    println!("   Size: {}", size);

    let order_args = OrderArgs {
        token_id: token_id.to_string(),
        price,
        size,
        side,
    };

    let result = client
        .create_and_post_order(&order_args)
        .await
        .context(format!("Failed to post {} order", side_str))?;

    println!("\n📥 {} order API response:", side_str);
    println!("{}", serde_json::to_string_pretty(&result)?);

    // Check for error in response
    if let Some(error) = result.get("error") {
        let error_msg = error.as_str().unwrap_or("Unknown error");
        bail!("API returned error: {}", error_msg);
    }

    // Extract order ID
    let order_id = result
        .get("orderID")
        .or_else(|| result.get("order_id"))
        .or_else(|| result.get("id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow::anyhow!("No order ID in response"))?;

    println!("✅ {} order posted! Order ID: {}", side_str, order_id);

    Ok(order_id)
}

async fn cancel_order(client: &ClobClient, order_id: &str) -> Result<()> {
    if order_id == "unknown" {
        println!("⚠️  Skipping cancel for unknown order ID");
        return Ok(());
    }

    println!("\n🗑️  Cancelling order: {}", order_id);

    let result = client
        .cancel(order_id)
        .await
        .context(format!("Failed to cancel order {}", order_id))?;

    println!("📥 Cancel API response:");
    println!("{}", serde_json::to_string_pretty(&result)?);

    Ok(())
}

async fn get_open_orders(client: &ClobClient, _token_id: &str) -> Result<()> {
    println!("\n📋 Fetching open orders...");

    let orders = client
        .get_orders(None, None)
        .await?;

    println!("📥 Open orders API response:");
    println!("   Found {} orders", orders.len());
    for order in &orders {
        println!("   - ID: {}, Side: {:?}, Price: {}, Size: {}, Status: {}",
            order.id, order.side, order.price, order.original_size, order.status);
    }

    Ok(())
}

async fn get_order_book(client: &ClobClient, token_id: &str) -> Result<()> {
    println!("\n📊 Fetching order book...");

    let book = client
        .get_order_book(token_id)
        .await
        .context("Failed to fetch order book")?;

    println!("📥 Order book:");
    println!("   Market: {}", book.market);
    println!("   Asset ID: {}", book.asset_id);
    println!("   Best bid: {:?}", book.bids.last());
    println!("   Best ask: {:?}", book.asks.last());
    println!("   Bid depth: {} levels", book.bids.len());
    println!("   Ask depth: {} levels", book.asks.len());

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║          POLYMARKET LIVE EXECUTION TEST                    ║");
    println!("╚═══════════════════════════════════════════════════════════╝\n");

    println!("Configuration:");
    println!("   Token ID: {}", args.token_id);
    println!("   Buy price: {}", args.buy_price);
    println!("   Sell price: {}", args.sell_price);
    println!("   Size: {}", args.size);
    println!("   Wait time: {} seconds", args.wait_secs);
    println!("   Buy only: {}", args.buy_only);
    println!("   Sell only: {}", args.sell_only);

    // Initialize client and get credentials (derived ONCE, used for both HTTP and WS)
    let (client, creds) = init_client().await?;

    get_balance(&client).await?;
    // Get initial state
    get_order_book(&client, &args.token_id).await?;
    get_open_orders(&client, &args.token_id).await?;

    // Spawn user stream
    let mut user_rx = spawn_user_stream(&creds).await?;

    // Give WebSocket time to connect
    println!("\n⏳ Waiting 2 seconds for WebSocket to stabilize...");
    time::sleep(Duration::from_secs(2)).await;

    // Post orders
    let mut order_ids = Vec::new();

    if !args.sell_only {
        match post_order(&client, &args.token_id, Side::BUY, args.buy_price, args.size).await {
            Ok(id) => order_ids.push(id),
            Err(e) => println!("❌ Failed to post BUY order: {}", e),
        }
    }

    if !args.buy_only {
        // Small delay between orders
        time::sleep(Duration::from_millis(500)).await;

        match post_order(&client, &args.token_id, Side::SELL, args.sell_price, args.size).await {
            Ok(id) => order_ids.push(id),
            Err(e) => println!("❌ Failed to post SELL order: {}", e),
        }
    }

    // Wait and collect user stream events
    println!("\n⏳ Waiting {} seconds to collect user stream events...", args.wait_secs);
    println!("   (Orders should appear in the user stream shortly)\n");

    let wait_duration = Duration::from_secs(args.wait_secs);
    let start = std::time::Instant::now();

    loop {
        tokio::select! {
            Some(event) = user_rx.recv() => {
                // Event already printed by the stream reader
                let _ = event; // suppress unused warning
            }
            _ = time::sleep(Duration::from_millis(100)) => {
                if start.elapsed() >= wait_duration {
                    break;
                }
            }
        }
    }

    // Get orders after posting
    println!("\n📋 Checking orders after posting...");
    get_open_orders(&client, &args.token_id).await?;

    // Cancel orders
    println!("\n🗑️  Cancelling orders...");
    for order_id in &order_ids {
        if let Err(e) = cancel_order(&client, order_id).await {
            println!("❌ Failed to cancel order {}: {}", order_id, e);
        }
    }

    // Wait for cancel events
    println!("\n⏳ Waiting 3 seconds for cancel events...");
    time::sleep(Duration::from_secs(3)).await;

    // Drain any remaining events
    while let Ok(event) = user_rx.try_recv() {
        let _ = event;
    }

    // Final state
    println!("\n📋 Final order state:");
    get_open_orders(&client, &args.token_id).await?;

    println!("\n╔═══════════════════════════════════════════════════════════╗");
    println!("║                    TEST COMPLETE                           ║");
    println!("╚═══════════════════════════════════════════════════════════╝");

    Ok(())
}
