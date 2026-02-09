//! Complete-Set Arbitrage Strategy
//!
//! Simple arb on binary prediction markets: when ask(Yes) + ask(No) < $1 - buffer,
//! buy both tokens for guaranteed profit at resolution (1 Yes + 1 No = $1 payout).
//!
//! Uses Fill-or-Kill (FOK) batch orders to minimize leg risk.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::Utc;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::actors::execution::ExecutionState;
use crate::actors::market::{AssetState, MarketData};
use crate::actors::DecisionIntent;

use super::{ConfigField, ConfigFieldType, Strategy};

// =============================================================================
// Constants
// =============================================================================

/// Minimum profit margin to trigger arb (0.004 = 0.4 cents per share pair)
const DEFAULT_ARB_BUFFER: Decimal = Decimal::from_parts(4, 0, 0, false, 3);

/// Fraction of available touch liquidity to take (0.25 = 25%)
const DEFAULT_PARTICIPATION: Decimal = Decimal::from_parts(25, 0, 0, false, 2);

/// Maximum book age in ms to consider data fresh
const DEFAULT_MAX_BOOK_AGE_MS: i64 = 250;

/// Cooldown between arb attempts on the same pair (ms)
const ARB_COOLDOWN_MS: u128 = 1000;

/// Fallback timeout to clear inflight flag if execution never reports back (seconds)
const MAX_INFLIGHT_SECS: u64 = 5;

// =============================================================================
// Helpers
// =============================================================================

/// Get a short (8-char) version of a token ID for logging
#[inline]
fn short_id(id: &str) -> &str {
    &id[..8.min(id.len())]
}

// =============================================================================
// Types
// =============================================================================

/// Per-pair state tracking inflight orders and cooldown
#[derive(Debug, Clone)]
pub struct ArbState {
    /// Whether an arb batch is currently in-flight
    pub inflight: bool,
    /// Timestamp of the last arb attempt (for cooldown)
    pub last_attempt_at: Instant,
    /// No token ID (yes_id is the map key)
    pub no_token_id: String,
    /// Size of the current/last arb attempt
    pub size: Decimal,
}

/// Strategy configuration -- intentionally minimal
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SabrArbConfig {
    /// Minimum profit margin: arb triggers when ask_yes + ask_no < 1.0 - buffer
    pub arb_buffer: Decimal,
    /// Fraction of touch liquidity to take per arb
    pub participation: Decimal,
    /// Maximum book age in ms to consider fresh
    pub max_book_age_ms: i64,
}

impl Default for SabrArbConfig {
    fn default() -> Self {
        Self {
            arb_buffer: DEFAULT_ARB_BUFFER,
            participation: DEFAULT_PARTICIPATION,
            max_book_age_ms: DEFAULT_MAX_BOOK_AGE_MS,
        }
    }
}

// =============================================================================
// Trade Logger
// =============================================================================

const ARB_CSV_HEADER: &str = "timestamp,id,event,pair_id,yes_id,no_id,\
    ask_yes,ask_no,total_cost,threshold,size,profit_margin";

#[derive(Debug, Default)]
struct ArbSessionStats {
    total_arbs: u64,
    total_notional: Decimal,
    total_expected_profit: Decimal,
}

struct ArbTradeLogger {
    writer: BufWriter<File>,
    log_dir: PathBuf,
    trade_count: u64,
    stats: ArbSessionStats,
    session_start: String,
}

impl std::fmt::Debug for ArbTradeLogger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArbTradeLogger")
            .field("trade_count", &self.trade_count)
            .field("log_dir", &self.log_dir)
            .finish()
    }
}

impl ArbTradeLogger {
    fn new(log_dir: &Path) -> Option<Self> {
        let csv_path = log_dir.join("trades.csv");
        let file = match File::create(&csv_path) {
            Ok(f) => f,
            Err(e) => {
                warn!(target: "sabr_arb", error = %e, path = ?csv_path, "Failed to create trade log");
                return None;
            }
        };
        let mut writer = BufWriter::new(file);
        if let Err(e) = writeln!(writer, "{}", ARB_CSV_HEADER) {
            warn!(target: "sabr_arb", error = %e, "Failed to write CSV header");
            return None;
        }
        let _ = writer.flush();

        info!(target: "sabr_arb", path = ?csv_path, "Trade logger initialized");

        Some(Self {
            writer,
            log_dir: log_dir.to_path_buf(),
            trade_count: 0,
            stats: ArbSessionStats::default(),
            session_start: Utc::now().to_rfc3339(),
        })
    }

    fn log_arb(
        &mut self,
        pair_id: &str,
        yes_id: &str,
        no_id: &str,
        ask_yes: Decimal,
        ask_no: Decimal,
        size: Decimal,
    ) {
        self.trade_count += 1;
        let total_cost = ask_yes + ask_no;
        let profit_margin = Decimal::ONE - total_cost;
        let notional = size * total_cost;

        self.stats.total_arbs += 1;
        self.stats.total_notional += notional;
        self.stats.total_expected_profit += size * profit_margin;

        let row = format!(
            "{},{},ARB_BUY,{},{},{},{},{},{},{},{},{}",
            Utc::now().to_rfc3339(),
            self.trade_count,
            short_id(pair_id),
            short_id(yes_id),
            short_id(no_id),
            ask_yes,
            ask_no,
            total_cost,
            Decimal::ONE - Decimal::from_parts(4, 0, 0, false, 3), // threshold for reference
            size,
            profit_margin,
        );

        if let Err(e) = writeln!(self.writer, "{}", row) {
            warn!(target: "sabr_arb", error = %e, "Failed to write arb log");
        }
        let _ = self.writer.flush();
    }

    fn write_summary(&mut self, config: &SabrArbConfig) {
        let _ = self.writer.flush();
        let s = &self.stats;

        let summary = serde_json::json!({
            "session_start": self.session_start,
            "session_end": Utc::now().to_rfc3339(),
            "total_arbs": s.total_arbs,
            "total_notional": s.total_notional.to_string(),
            "total_expected_profit": s.total_expected_profit.to_string(),
            "config": {
                "arb_buffer": config.arb_buffer.to_string(),
                "participation": config.participation.to_string(),
                "max_book_age_ms": config.max_book_age_ms,
            },
        });

        let summary_path = self.log_dir.join("session_summary.json");
        match File::create(&summary_path) {
            Ok(f) => {
                if let Err(e) = serde_json::to_writer_pretty(f, &summary) {
                    warn!(target: "sabr_arb", error = %e, "Failed to write session summary");
                } else {
                    info!(
                        target: "sabr_arb",
                        path = ?summary_path,
                        "Session summary written"
                    );
                }
            }
            Err(e) => {
                warn!(target: "sabr_arb", error = %e, "Failed to create session summary file");
            }
        }
    }
}

// =============================================================================
// Strategy
// =============================================================================

/// Complete-set arbitrage strategy for binary prediction markets.
///
/// Core logic: if ask(Yes) + ask(No) < 1.0 - buffer, buy both with a batch FOK.
/// One arb per pair per tick, with cooldown between attempts.
#[derive(Debug)]
pub struct SabrArbStrategy {
    config: SabrArbConfig,
    /// Inflight/cooldown state per pair (yes_token_id -> ArbState)
    arb_states: HashMap<String, ArbState>,
    tick_count: u64,
    logger: Option<ArbTradeLogger>,
}

impl SabrArbStrategy {
    pub fn new() -> Self {
        Self::with_config(SabrArbConfig::default())
    }

    pub fn with_config(config: SabrArbConfig) -> Self {
        Self {
            config,
            arb_states: HashMap::new(),
            tick_count: 0,
            logger: None,
        }
    }

    /// Check if a pair is blocked (inflight or on cooldown)
    fn is_pair_blocked(&self, yes_id: &str) -> bool {
        match self.arb_states.get(yes_id) {
            Some(state) => {
                state.inflight
                    || state.last_attempt_at.elapsed().as_millis() < ARB_COOLDOWN_MS
            }
            None => false,
        }
    }

    /// Check if an asset's ask-side book is fresh enough for trading.
    fn is_book_fresh(&self, asset: &AssetState) -> bool {
        if !asset.book_valid {
            return false;
        }
        asset
            .book_age_ms
            .map(|age| age <= self.config.max_book_age_ms)
            .unwrap_or(asset.best_ask > Decimal::ZERO && asset.ask_size > Decimal::ZERO)
    }

    /// Sync inflight flags against execution state.
    ///
    /// If no active orders reference either token in a pair, the batch must have
    /// resolved (filled, cancelled, or timed out) -- clear inflight.
    /// Keeps the 5s timeout as a safety-net fallback.
    fn sync_inflight(&mut self, execution: &ExecutionState) {
        for (yes_id, state) in self.arb_states.iter_mut() {
            if !state.inflight {
                continue;
            }

            // Check if any active orders reference either leg of this arb
            let has_active = execution.active_orders.values().any(|o| {
                o.asset_id == *yes_id || o.asset_id == state.no_token_id
            });

            if !has_active {
                state.inflight = false;
            }

            // Fallback timeout
            if state.last_attempt_at.elapsed().as_secs() >= MAX_INFLIGHT_SECS {
                state.inflight = false;
            }
        }
    }
}

impl Default for SabrArbStrategy {
    fn default() -> Self {
        Self::new()
    }
}

impl Strategy for SabrArbStrategy {
    fn on_tick(&mut self, market: &MarketData, execution: &ExecutionState) -> Vec<DecisionIntent> {
        self.tick_count += 1;

        // Sync inflight from execution feedback (not just timeout)
        self.sync_inflight(execution);

        // Periodic heartbeat
        if self.tick_count % 100 == 0 {
            let pairs = market.get_condition_pairs();
            let inflight = self.arb_states.values().filter(|s| s.inflight).count();
            debug!(
                target: "sabr_arb",
                tick = self.tick_count,
                pairs = pairs.len(),
                inflight = inflight,
                budget = %execution.remaining_spend(),
                pnl = %execution.session_pnl,
                "Heartbeat"
            );
        }

        let mut intents = Vec::new();
        let available_budget = execution.remaining_spend();

        for (yes_id, no_id) in market.get_condition_pairs() {
            // --- Skip if blocked ---
            if self.is_pair_blocked(&yes_id) {
                continue;
            }

            // --- Get assets, check freshness ---
            let (yes, no) = match (market.get(&yes_id), market.get(&no_id)) {
                (Some(y), Some(n)) => (y, n),
                _ => continue,
            };

            if !self.is_book_fresh(yes) || !self.is_book_fresh(no) {
                continue;
            }

            // --- Core arb check: ask_yes + ask_no < 1.0 - buffer ---
            let ask_yes = yes.best_ask;
            let ask_no = no.best_ask;
            let total_cost = ask_yes + ask_no;
            let threshold = Decimal::ONE - self.config.arb_buffer;

            if total_cost >= threshold {
                // Log periodically when close but not triggered
                if self.tick_count % 200 == 0 {
                    debug!(
                        target: "sabr_arb",
                        pair = %short_id(&yes_id),
                        ask_yes = %ask_yes,
                        ask_no = %ask_no,
                        total = %total_cost,
                        threshold = %threshold,
                        "No arb (total >= threshold)"
                    );
                }
                continue;
            }

            // --- Size the order ---
            let max_fillable = yes.ask_size.min(no.ask_size);
            let min_size = yes.min_order_size.max(no.min_order_size);

            if max_fillable < min_size {
                debug!(
                    target: "sabr_arb",
                    pair = %short_id(&yes_id),
                    available = %max_fillable,
                    min = %min_size,
                    "Insufficient liquidity"
                );
                continue;
            }

            let raw_size = max_fillable * self.config.participation;
            let size = raw_size.max(min_size).min(max_fillable);

            // --- Budget check ---
            let cost = size * total_cost;
            if cost > available_budget {
                debug!(
                    target: "sabr_arb",
                    pair = %short_id(&yes_id),
                    cost = %cost,
                    budget = %available_budget,
                    "Insufficient budget"
                );
                continue;
            }

            // --- Execute: batch FOK buy both legs ---
            let profit_margin = Decimal::ONE - total_cost;
            info!(
                target: "sabr_arb",
                pair = %short_id(&yes_id),
                ask_yes = %ask_yes,
                ask_no = %ask_no,
                total = %total_cost,
                margin = %profit_margin,
                size = %size,
                "Arb detected -- buying complete set"
            );

            // Log the trade
            if let Some(ref mut logger) = self.logger {
                logger.log_arb(&yes_id, &yes_id, &no_id, ask_yes, ask_no, size);
            }

            // Mark inflight
            self.arb_states.insert(
                yes_id.clone(),
                ArbState {
                    inflight: true,
                    last_attempt_at: Instant::now(),
                    no_token_id: no_id.clone(),
                    size,
                },
            );

            intents.push(DecisionIntent::BatchFok(vec![
                DecisionIntent::FokBuy {
                    token_id: yes_id,
                    size,
                    price: ask_yes,
                },
                DecisionIntent::FokBuy {
                    token_id: no_id,
                    size,
                    price: ask_no,
                },
            ]));

            // One arb per tick is enough -- don't race ourselves
            break;
        }

        intents
    }

    fn kind(&self) -> &'static str {
        "sabr_arb"
    }

    fn set_log_dir(&mut self, path: &Path) {
        self.logger = ArbTradeLogger::new(path);
    }

    fn on_stop(&mut self) {
        if let Some(ref mut logger) = self.logger {
            let s = &logger.stats;
            info!(
                target: "sabr_arb",
                "Strategy shutting down -- writing session summary \
                 arbs={} notional={} expected_profit={}",
                s.total_arbs,
                s.total_notional,
                s.total_expected_profit,
            );
            logger.write_summary(&self.config);
        }
    }

    fn default_config(&self) -> Option<serde_json::Value> {
        Some(serde_json::to_value(SabrArbConfig::default()).unwrap())
    }

    fn config_schema(&self) -> Option<Vec<ConfigField>> {
        Some(vec![
            ConfigField {
                name: "arb_buffer",
                label: "Arb Buffer (min profit margin, e.g. 0.004)",
                field_type: ConfigFieldType::Decimal {
                    default: DEFAULT_ARB_BUFFER,
                },
            },
            ConfigField {
                name: "participation",
                label: "Participation (fraction of liquidity, e.g. 0.25)",
                field_type: ConfigFieldType::Decimal {
                    default: DEFAULT_PARTICIPATION,
                },
            },
            ConfigField {
                name: "max_book_age_ms",
                label: "Max Book Age (ms)",
                field_type: ConfigFieldType::Integer {
                    default: DEFAULT_MAX_BOOK_AGE_MS,
                },
            },
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = SabrArbConfig::default();
        assert_eq!(config.arb_buffer, DEFAULT_ARB_BUFFER);
        assert_eq!(config.participation, DEFAULT_PARTICIPATION);
        assert_eq!(config.max_book_age_ms, DEFAULT_MAX_BOOK_AGE_MS);
    }

    #[test]
    fn test_strategy_creation() {
        let strategy = SabrArbStrategy::new();
        assert_eq!(strategy.tick_count, 0);
        assert!(strategy.arb_states.is_empty());
        assert!(strategy.logger.is_none());
    }

    #[test]
    fn test_pair_not_blocked_initially() {
        let strategy = SabrArbStrategy::new();
        assert!(!strategy.is_pair_blocked("some_token_id"));
    }

    #[test]
    fn test_pair_blocked_when_inflight() {
        let mut strategy = SabrArbStrategy::new();
        strategy.arb_states.insert(
            "yes123".to_string(),
            ArbState {
                inflight: true,
                last_attempt_at: Instant::now(),
                no_token_id: "no456".to_string(),
                size: Decimal::from(5),
            },
        );
        assert!(strategy.is_pair_blocked("yes123"));
    }

    #[test]
    fn test_pair_blocked_on_cooldown() {
        let mut strategy = SabrArbStrategy::new();
        strategy.arb_states.insert(
            "yes123".to_string(),
            ArbState {
                inflight: false,
                last_attempt_at: Instant::now(), // just now
                no_token_id: "no456".to_string(),
                size: Decimal::from(5),
            },
        );
        // Just submitted -- still on cooldown
        assert!(strategy.is_pair_blocked("yes123"));
    }

    #[test]
    fn test_arb_condition_math() {
        let config = SabrArbConfig::default();
        let threshold = Decimal::ONE - config.arb_buffer; // 0.996

        // ask_yes=0.45, ask_no=0.54 => total=0.99 < 0.996 => arb!
        let total = Decimal::from_parts(99, 0, 0, false, 2);
        assert!(total < threshold);

        // ask_yes=0.50, ask_no=0.50 => total=1.00 >= 0.996 => no arb
        let total2 = Decimal::ONE;
        assert!(total2 >= threshold);

        // ask_yes=0.49, ask_no=0.505 => total=0.995 < 0.996 => arb!
        let total3 = Decimal::from_parts(995, 0, 0, false, 3);
        assert!(total3 < threshold);
    }

    #[test]
    fn test_sync_inflight_clears_when_no_orders() {
        let mut strategy = SabrArbStrategy::new();
        strategy.arb_states.insert(
            "yes123".to_string(),
            ArbState {
                inflight: true,
                last_attempt_at: Instant::now(),
                no_token_id: "no456".to_string(),
                size: Decimal::from(5),
            },
        );

        // Empty execution state -- no active orders
        let execution = ExecutionState::new(Decimal::from(100));
        strategy.sync_inflight(&execution);

        // Should be cleared since no active orders reference either token
        assert!(!strategy.arb_states["yes123"].inflight);
    }

    #[test]
    fn test_sync_inflight_keeps_when_active_orders_exist() {
        use crate::actors::execution::ActiveOrder;
        use polymarket_rs_client::Side;

        let mut strategy = SabrArbStrategy::new();
        strategy.arb_states.insert(
            "yes123".to_string(),
            ArbState {
                inflight: true,
                last_attempt_at: Instant::now(),
                no_token_id: "no456".to_string(),
                size: Decimal::from(5),
            },
        );

        let mut execution = ExecutionState::new(Decimal::from(100));
        execution.active_orders.insert(
            "order1".to_string(),
            ActiveOrder {
                order_id: "order1".to_string(),
                asset_id: "yes123".to_string(),
                side: Side::BUY,
                price: Decimal::from_parts(45, 0, 0, false, 2),
                size: Decimal::from(5),
                size_matched: Decimal::ZERO,
                created_at: 0,
            },
        );

        strategy.sync_inflight(&execution);

        // Should stay inflight -- there's an active order for this token
        assert!(strategy.arb_states["yes123"].inflight);
    }

    #[test]
    fn test_set_log_dir() {
        let dir = std::env::temp_dir().join("sabr_arb_test_log");
        let _ = std::fs::create_dir_all(&dir);

        let mut strategy = SabrArbStrategy::new();
        strategy.set_log_dir(&dir);
        assert!(strategy.logger.is_some());

        // Check CSV was created with header
        let csv = std::fs::read_to_string(dir.join("trades.csv")).unwrap();
        assert!(csv.starts_with("timestamp,id,event,"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
