//! Decision actor for executing trading strategies.
//!
//! This module runs a tick-based loop that reads market and execution state,
//! invokes the configured strategy, and sends DecisionIntent to the execution actor.

use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;
use tokio::sync::{mpsc, RwLock};
use tokio::time;
use tracing::{debug, info, warn};

use crate::actors::execution::ExecutionState;
use crate::actors::market::MarketData;
use crate::actors::strategies::Strategy;

const DECISION_TICK_INTERVAL_MS: u64 = 5;

/// Intent to buy or sell an asset
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionIntent {
    /// Buy(token_id, size, price) - GTC limit order
    Buy(String, Decimal, Decimal),
    /// Sell(token_id, size, price) - GTC limit order
    Sell(String, Decimal, Decimal),

    /// Fill-or-Kill buy order (for arbitrage legs)
    FokBuy {
        token_id: String,
        size: Decimal,
        price: Decimal,
    },
    /// Fill-or-Kill sell order (for arbitrage legs)
    FokSell {
        token_id: String,
        size: Decimal,
        price: Decimal,
    },

    /// Cancel a specific order by ID
    CancelOrder { order_id: String },
    /// Cancel all orders for a specific token
    CancelAllForToken { token_id: String },

    /// Batch of FOK orders (for atomic-like arb execution)
    /// Orders are submitted sequentially but as quickly as possible
    BatchFok(Vec<DecisionIntent>),
}

/// Ticks every 5ms, reads market and execution state, invokes the strategy,
/// and sends any DecisionIntent to the execution actor.
pub async fn run_decision_loop(
    market_state: Arc<RwLock<MarketData>>,
    execution_state: Arc<RwLock<ExecutionState>>,
    decision_tx: mpsc::Sender<DecisionIntent>,
    mut strategy: Box<dyn Strategy>,
    mut shutdown_rx: mpsc::Receiver<()>,
) {
    info!(target: "decision", "Decision loop starting");

    let mut interval = time::interval(Duration::from_millis(DECISION_TICK_INTERVAL_MS));

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!(target: "decision", "Decision loop received shutdown signal");
                strategy.on_stop();
                return;
            }
            _ = interval.tick() => {
                let market = market_state.read().await;
                let execution = execution_state.read().await;

                let intents = strategy.on_tick(&market, &execution);

                // Release locks before sending
                drop(market);
                drop(execution);

                for intent in intents {
                    debug!(target: "decision", intent = ?intent, "Sending intent to execution");
                    if let Err(e) = decision_tx.send(intent).await {
                        warn!(target: "decision", error = %e, "Failed to send intent, execution channel closed");
                        return;
                    }
                }
            }
        }
    }
}
