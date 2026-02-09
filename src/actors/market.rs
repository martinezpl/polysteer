//! Market data aggregation and feature computation.
//!
//! This module maintains real-time market state derived from WebSocket events,
//! computing features like microprice, VWAP, volatility, and trade pressure.
//!
//! All rolling windows use event timestamps (not wall-clock arrival time) for
//! correct behavior during replay/backfill and to avoid jitter-induced noise.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tokio::sync::{mpsc, RwLock};
use tracing::debug;

use crate::core::{ActionableEvent, EventAnnotation, MarketEvent, Side};

const TWO: Decimal = Decimal::from_parts(2, 0, 0, false, 0);

// =============================================================================
// Configuration Constants
// =============================================================================

/// Rolling window for trade pressure and VWAP (milliseconds)
const TRADE_WINDOW_MS: i64 = 3000;
/// Rolling window for activity rate calculation (milliseconds)
const ACTIVITY_WINDOW_MS: i64 = 1000;
/// Number of price levels for near-touch depth
const DEPTH_LEVELS: usize = 3;
/// Max price history entries for charts
const MAX_PRICE_HISTORY: usize = 1000;
/// Max trade history entries for charts
const MAX_TRADE_HISTORY: usize = 1000;

// Hard caps for rolling windows (safety belt)
const MAX_TRADE_RECORDS: usize = 1000;
const MAX_ACTIVITY_RECORDS: usize = 200;

/// Maximum age (ms) for book sizes to be considered fresh for microprice
const TOUCH_SIZES_FRESHNESS_MS: i64 = 500;
/// Maximum lag (ms) between trade and book for disagreement calculation
const DISAGREEMENT_MAX_LAG_MS: i64 = 500;

/// EWMA decay factor for volatility (~60-sample half-life)
const VOL_DECAY: f64 = 0.94;

// =============================================================================
// Core Types
// =============================================================================

/// Record of a single trade for rolling window calculations
#[derive(Debug, Clone)]
struct TradeRecord {
    /// Event timestamp (Unix ms from exchange)
    event_ts: i64,
    /// Wall-clock arrival time (for latency tracking)
    #[allow(dead_code)]
    arrival: Instant,
    price: Decimal,
    size: Decimal,
    side: Side,
}

/// Complete market state for a single asset
#[derive(Debug, Clone)]
pub struct AssetState {
    // -------------------------------------------------------------------------
    // Asset Metadata (from annotations)
    // -------------------------------------------------------------------------
    /// Asset ID (clobTokenId)
    pub id: String,
    /// Question from the market (e.g., "Will Trump nominate Kevin Warsh?")
    pub question: String,
    /// Outcome: "Yes" or "No"
    pub outcome: String,

    // -------------------------------------------------------------------------
    // Market Structure (for arbitrage)
    // -------------------------------------------------------------------------
    /// Token ID of the complement outcome (Yes -> No, No -> Yes)
    pub complement_token_id: Option<String>,
    /// Tick size for price increments (default 0.01, can vary at extremes)
    pub tick_size: Decimal,
    /// Minimum order size
    pub min_order_size: Decimal,

    // -------------------------------------------------------------------------
    // 1) Price & Spread
    // -------------------------------------------------------------------------
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub mid_price: Decimal,
    pub spread: Decimal,
    pub relative_spread: Decimal,

    // -------------------------------------------------------------------------
    // 2) Size at touch (liquidity + pressure)
    // -------------------------------------------------------------------------
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    /// Top-level imbalance: (bid_size - ask_size) / (bid_size + ask_size)
    pub top_imbalance: Decimal,

    // -------------------------------------------------------------------------
    // 3) Microprice
    // -------------------------------------------------------------------------
    /// Microprice: (ask * bid_size + bid * ask_size) / (bid_size + ask_size)
    pub microprice: Decimal,
    /// Microprice - mid_price
    pub microprice_mid_delta: Decimal,

    // -------------------------------------------------------------------------
    // 4) Near-touch depth (3 levels)
    // -------------------------------------------------------------------------
    /// Cumulative bid depth within first N levels
    pub bid_depth_3: Decimal,
    /// Cumulative ask depth within first N levels
    pub ask_depth_3: Decimal,
    /// Depth ratio: bid_depth / ask_depth
    pub depth_ratio: Decimal,

    // -------------------------------------------------------------------------
    // 5) Trade pressure (rolling window)
    // -------------------------------------------------------------------------
    trades: VecDeque<TradeRecord>,
    pub buy_volume: Decimal,
    pub sell_volume: Decimal,
    /// Trade volume imbalance: (buy - sell) / (buy + sell)
    pub trade_imbalance: Decimal,

    // -------------------------------------------------------------------------
    // 6) VWAP (rolling window)
    // -------------------------------------------------------------------------
    pub vwap: Decimal,
    /// Mid - VWAP
    pub mid_vwap_delta: Decimal,
    /// Microprice - VWAP
    pub microprice_vwap_delta: Decimal,

    // -------------------------------------------------------------------------
    // 7) Volatility (EWMA-based)
    // -------------------------------------------------------------------------
    /// Previous mid price for volatility calculation (f64 for signal math)
    prev_mid_for_vol: Option<f64>,
    /// EWMA variance of log returns
    ewma_var: f64,
    /// Rolling return volatility (std of log returns)
    pub volatility: f64,

    // -------------------------------------------------------------------------
    // 8) Activity / Tempo
    // -------------------------------------------------------------------------
    /// Book update timestamps (event time, ms)
    book_updates: VecDeque<i64>,
    /// Trade update timestamps (event time, ms)
    trade_updates: VecDeque<i64>,
    /// Book updates per second
    pub book_rate: f64,
    /// Trades per second
    pub trade_rate: f64,

    // -------------------------------------------------------------------------
    // 9) Book-trade disagreement (toxicity proxy)
    // -------------------------------------------------------------------------
    /// Previous microprice for direction detection
    prev_microprice: Option<Decimal>,
    /// Last microprice direction: +1 up, -1 down, 0 unchanged
    pub last_microprice_direction: i8,
    /// Last trade sign
    pub last_trade_sign: Option<Side>,
    /// True if microprice direction disagrees with trade sign
    pub disagreement: bool,

    // -------------------------------------------------------------------------
    // Validity / Freshness Tracking
    // -------------------------------------------------------------------------
    /// Event timestamp of last book snapshot (ms)
    pub book_snapshot_ts: Option<i64>,
    /// Event timestamp of last trade (ms)
    pub last_trade_ts: Option<i64>,
    /// True if book has valid bid/ask (not empty or crossed)
    pub book_valid: bool,
    /// True if touch sizes are fresh enough for microprice
    pub microprice_valid: bool,
    /// Overall feature validity flag
    pub features_valid: bool,
    /// Age of book in ms (computed on each event)
    pub book_age_ms: Option<i64>,
    /// Age of last trade in ms (computed on each event)
    pub last_trade_age_ms: Option<i64>,

    // -------------------------------------------------------------------------
    // Chart Data (for UI)
    // -------------------------------------------------------------------------
    /// Price history for charts: (timestamp_ms, bid, ask)
    pub price_history: VecDeque<(f64, f64, f64)>,
    /// Trade history for charts: (timestamp_ms, price, side, size)
    pub trade_history: VecDeque<(f64, f64, Side, f64)>,

    // -------------------------------------------------------------------------
    // Order Book (for UI)
    // -------------------------------------------------------------------------
    /// Full bids sorted by price descending: (price, size)
    pub bids: Vec<(Decimal, Decimal)>,
    /// Full asks sorted by price ascending: (price, size)
    pub asks: Vec<(Decimal, Decimal)>,

    // -------------------------------------------------------------------------
    // Metadata
    // -------------------------------------------------------------------------
    /// Wall-clock time of last update (for UI staleness detection)
    pub last_update: Instant,
    /// Last processed event timestamp (ms)
    pub last_event_ts: Option<i64>,
}

impl AssetState {
    /// Create a new AssetState with the given metadata
    pub fn new(id: String, question: String, outcome: String) -> Self {
        Self {
            id,
            question,
            outcome,
            ..Default::default()
        }
    }
}

impl Default for AssetState {
    fn default() -> Self {
        Self {
            // Metadata (should be set via new())
            id: String::new(),
            question: String::new(),
            outcome: String::new(),

            // Market structure
            complement_token_id: None,
            tick_size: Decimal::new(1, 2), // 0.01
            min_order_size: Decimal::new(5, 0), // 5 shares minimum

            // Price & spread
            best_bid: Decimal::ZERO,
            best_ask: Decimal::ZERO,
            mid_price: Decimal::ZERO,
            spread: Decimal::ZERO,
            relative_spread: Decimal::ZERO,

            // Size at touch
            bid_size: Decimal::ZERO,
            ask_size: Decimal::ZERO,
            top_imbalance: Decimal::ZERO,

            // Microprice
            microprice: Decimal::ZERO,
            microprice_mid_delta: Decimal::ZERO,

            // Depth
            bid_depth_3: Decimal::ZERO,
            ask_depth_3: Decimal::ZERO,
            depth_ratio: Decimal::ZERO,

            // Trade pressure
            trades: VecDeque::new(),
            buy_volume: Decimal::ZERO,
            sell_volume: Decimal::ZERO,
            trade_imbalance: Decimal::ZERO,

            // VWAP
            vwap: Decimal::ZERO,
            mid_vwap_delta: Decimal::ZERO,
            microprice_vwap_delta: Decimal::ZERO,

            // Volatility (EWMA)
            prev_mid_for_vol: None,
            ewma_var: 0.0,
            volatility: 0.0,

            // Activity
            book_updates: VecDeque::new(),
            trade_updates: VecDeque::new(),
            book_rate: 0.0,
            trade_rate: 0.0,

            // Disagreement
            prev_microprice: None,
            last_microprice_direction: 0,
            last_trade_sign: None,
            disagreement: false,

            // Validity tracking
            book_snapshot_ts: None,
            last_trade_ts: None,
            book_valid: false,
            microprice_valid: false,
            features_valid: false,
            book_age_ms: None,
            last_trade_age_ms: None,

            // Chart data
            price_history: VecDeque::new(),
            trade_history: VecDeque::new(),

            // Order book
            bids: Vec::new(),
            asks: Vec::new(),

            // Metadata
            last_update: Instant::now(),
            last_event_ts: None,
        }
    }
}

/// Aggregated market data for all tracked assets
#[derive(Debug, Clone)]
pub struct MarketData {
    pub assets: Vec<AssetState>,
    /// Timestamp of the last processed event (DateTime for compatibility)
    pub last_event_timestamp: Option<DateTime<Utc>>,
    /// Last seen event timestamp (ms) - tracks order of arrival
    pub last_seen_event_ts: Option<i64>,
    /// Maximum event timestamp seen (ms) - for detecting out-of-order
    pub max_event_ts: Option<i64>,
    /// Event processing lag (ms): wall-clock now - max_event_ts
    pub event_lag_ms: Option<i64>,
}

impl Default for MarketData {
    fn default() -> Self {
        Self {
            assets: Vec::new(),
            last_event_timestamp: None,
            last_seen_event_ts: None,
            max_event_ts: None,
            event_lag_ms: None,
        }
    }
}

impl MarketData {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_assets(annotations: &EventAnnotation) -> Self {
        let mut assets = Vec::new();

        for market in &annotations.markets {
            // Binary markets have exactly 2 assets - link them as complements
            // This works for any outcome names: Yes/No, TeamA/TeamB, Over/Under, etc.
            let first_id = market.assets.get(0).map(|a| a.id.clone());
            let second_id = market.assets.get(1).map(|a| a.id.clone());

            for (idx, asset) in market.assets.iter().enumerate() {
                let mut state = AssetState::new(
                    asset.id.clone(),
                    market.question.clone(),
                    asset.outcome.clone(),
                );
                // First asset's complement is second, and vice versa
                state.complement_token_id = if idx == 0 { second_id.clone() } else { first_id.clone() };
                assets.push(state);
            }
        }

        Self {
            assets,
            last_event_timestamp: None,
            last_seen_event_ts: None,
            max_event_ts: None,
            event_lag_ms: None,
        }
    }

    pub fn get(&self, asset_id: &str) -> Option<&AssetState> {
        self.assets.iter().find(|a| a.id == asset_id)
    }

    fn get_mut(&mut self, asset_id: &str) -> Option<&mut AssetState> {
        self.assets.iter_mut().find(|a| a.id == asset_id)
    }

    /// Get all condition pairs as (first_token_id, second_token_id).
    /// Returns complete pairs where both assets in a binary market exist.
    /// Works for any outcome names (Yes/No, TeamA/TeamB, Over/Under, etc.)
    pub fn get_condition_pairs(&self) -> Vec<(String, String)> {
        use std::collections::HashSet;

        let mut pairs = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();

        for asset in &self.assets {
            if seen.contains(asset.id.as_str()) {
                continue;
            }

            if let Some(complement_id) = &asset.complement_token_id {
                // Return pair with this asset first, complement second
                // (preserves the order from annotations)
                pairs.push((asset.id.clone(), complement_id.clone()));
                seen.insert(&asset.id);
                seen.insert(complement_id);
            }
        }

        pairs
    }

    /// Get the complement asset for a given asset_id.
    /// Returns the opposite outcome token (Yes -> No, No -> Yes).
    pub fn get_complement(&self, asset_id: &str) -> Option<&AssetState> {
        let asset = self.get(asset_id)?;
        let complement_id = asset.complement_token_id.as_ref()?;
        self.get(complement_id)
    }

    pub fn update(&mut self, event: &ActionableEvent) {
        self.last_event_timestamp = Some(event.timestamp);

        match &event.market_event {
            MarketEvent::Book(book) => {
                self.handle_book_event(book);
            }
            MarketEvent::PriceChange(pc) => {
                self.handle_price_change_event(pc);
            }
            MarketEvent::LastTradePrice(trade) => {
                self.handle_trade_event(trade);
            }
            MarketEvent::Unknown => {}
        }
    }

    fn update_monotonicity(&mut self, event_ts: i64) {
        self.last_seen_event_ts = Some(event_ts);
        self.max_event_ts = Some(self.max_event_ts.map_or(event_ts, |max| max.max(event_ts)));

        // Compute lag: current wall-clock time in ms minus max event time
        let now_ms = chrono::Utc::now().timestamp_millis();
        self.event_lag_ms = self.max_event_ts.map(|max| now_ms - max);
    }

    fn handle_book_event(&mut self, book: &crate::core::BookEvent) {
        let Some(event_ts) = parse_event_ts(&book.timestamp) else {
            return;
        };
        self.update_monotonicity(event_ts);

        let Some(state) = self.get_mut(&book.asset_id) else {
            return; // Skip events for unknown assets
        };
        let now = Instant::now();

        // Parse and sort bids (highest first) and asks (lowest first)
        let mut bids: Vec<(Decimal, Decimal)> = book
            .bids
            .iter()
            .filter_map(|pl| {
                let price = pl.price.parse::<Decimal>().ok()?;
                let size = pl.size.parse::<Decimal>().ok()?;
                Some((price, size))
            })
            .collect();
        bids.sort_by(|a, b| b.0.cmp(&a.0)); // Descending by price

        let mut asks: Vec<(Decimal, Decimal)> = book
            .asks
            .iter()
            .filter_map(|pl| {
                let price = pl.price.parse::<Decimal>().ok()?;
                let size = pl.size.parse::<Decimal>().ok()?;
                Some((price, size))
            })
            .collect();
        asks.sort_by(|a, b| a.0.cmp(&b.0)); // Ascending by price

        // Store full order book for UI (move, not clone)
        state.bids = bids;
        state.asks = asks;

        // Extract top of book
        let has_bid = if let Some((bid_price, bid_size)) = state.bids.first() {
            state.best_bid = *bid_price;
            state.bid_size = *bid_size;
            true
        } else {
            state.best_bid = Decimal::ZERO;
            state.bid_size = Decimal::ZERO;
            false
        };

        let has_ask = if let Some((ask_price, ask_size)) = state.asks.first() {
            state.best_ask = *ask_price;
            state.ask_size = *ask_size;
            true
        } else {
            state.best_ask = Decimal::ZERO;
            state.ask_size = Decimal::ZERO;
            false
        };

        // Guard against empty book
        if !has_bid || !has_ask {
            state.book_valid = false;
            state.features_valid = false;
            state.spread = Decimal::ZERO;
            state.mid_price = Decimal::ZERO;
            state.relative_spread = Decimal::ZERO;
            state.microprice = Decimal::ZERO;
            state.microprice_mid_delta = Decimal::ZERO;
            state.top_imbalance = Decimal::ZERO;
            state.depth_ratio = Decimal::ZERO;
            state.last_update = now;
            state.last_event_ts = Some(event_ts);
            return;
        }

        // Compute spread and check for crossed book
        state.spread = state.best_ask - state.best_bid;
        if state.spread < Decimal::ZERO {
            // Crossed book - mark invalid
            state.book_valid = false;
            state.features_valid = false;
            state.spread = Decimal::ZERO;
            state.mid_price = Decimal::ZERO;
            state.relative_spread = Decimal::ZERO;
            state.last_update = now;
            state.last_event_ts = Some(event_ts);
            return;
        }

        state.book_valid = true;
        state.book_snapshot_ts = Some(event_ts);

        // Compute mid price
        state.mid_price = (state.best_bid + state.best_ask) / TWO;

        // Always assign relative_spread
        state.relative_spread = if state.mid_price > Decimal::ZERO {
            state.spread / state.mid_price
        } else {
            Decimal::ZERO
        };

        // Compute microprice and imbalance - always assign
        let total_size = state.bid_size + state.ask_size;
        if total_size > Decimal::ZERO {
            state.microprice =
                (state.best_ask * state.bid_size + state.best_bid * state.ask_size) / total_size;
            state.top_imbalance = (state.bid_size - state.ask_size) / total_size;
            state.microprice_valid = true;
        } else {
            state.microprice = state.mid_price;
            state.top_imbalance = Decimal::ZERO;
            state.microprice_valid = false;
        }
        state.microprice_mid_delta = state.microprice - state.mid_price;

        // Compute near-touch depth (first N levels) - always assign
        state.bid_depth_3 = state
            .bids
            .iter()
            .take(DEPTH_LEVELS)
            .map(|(_, s)| *s)
            .sum::<Decimal>();
        state.ask_depth_3 = state
            .asks
            .iter()
            .take(DEPTH_LEVELS)
            .map(|(_, s)| *s)
            .sum::<Decimal>();

        // Always assign depth_ratio
        state.depth_ratio = if state.ask_depth_3 > Decimal::ZERO {
            state.bid_depth_3 / state.ask_depth_3
        } else {
            Decimal::ZERO
        };

        // Track microprice direction for disagreement detection
        if let Some(prev) = state.prev_microprice {
            state.last_microprice_direction = if state.microprice > prev {
                1
            } else if state.microprice < prev {
                -1
            } else {
                0
            };
        }
        state.prev_microprice = Some(state.microprice);

        // Update EWMA volatility
        if let Some(mid_f64) = state.mid_price.to_f64() {
            Self::update_ewma_volatility(state, mid_f64);
        }

        // Track book update rate using event time
        state.book_updates.push_back(event_ts);
        Self::prune_ts_window(&mut state.book_updates, event_ts, ACTIVITY_WINDOW_MS);
        Self::enforce_cap(&mut state.book_updates, MAX_ACTIVITY_RECORDS);
        let window_secs = ACTIVITY_WINDOW_MS as f64 / 1000.0;
        state.book_rate = state.book_updates.len() as f64 / window_secs;

        // Update VWAP deltas
        if state.vwap > Decimal::ZERO {
            state.mid_vwap_delta = state.mid_price - state.vwap;
            state.microprice_vwap_delta = state.microprice - state.vwap;
        } else {
            state.mid_vwap_delta = Decimal::ZERO;
            state.microprice_vwap_delta = Decimal::ZERO;
        }

        // Update age tracking
        state.book_age_ms = Some(0); // Just updated
        if let Some(trade_ts) = state.last_trade_ts {
            state.last_trade_age_ms = Some(event_ts.saturating_sub(trade_ts));
        }

        // Update overall validity
        state.features_valid = state.book_valid && state.microprice_valid;

        state.last_update = now;
        state.last_event_ts = Some(event_ts);

        #[cfg(debug_assertions)]
        debug!(
            target: "market",
            asset_id = %book.asset_id,
            mid = %state.mid_price,
            spread = %state.spread,
            microprice = %state.microprice,
            book_valid = %state.book_valid,
            "Book update"
        );
    }

    fn handle_price_change_event(&mut self, pc: &crate::core::PriceChangeEvent) {
        let Some(event_ts) = parse_event_ts(&pc.timestamp) else {
            return;
        };
        self.update_monotonicity(event_ts);

        let now = Instant::now();
        let timestamp_f64 = event_ts as f64;

        for update in &pc.price_changes {
            let Some(state) = self.get_mut(&update.asset_id) else {
                continue; // Skip events for unknown assets
            };

            // Parse best bid/ask from price change
            if let (Ok(best_bid), Ok(best_ask)) = (
                update.best_bid.parse::<Decimal>(),
                update.best_ask.parse::<Decimal>(),
            ) {
                state.best_bid = best_bid;
                state.best_ask = best_ask;

                // Guard against crossed/empty book
                if best_bid == Decimal::ZERO || best_ask == Decimal::ZERO {
                    state.book_valid = false;
                    state.features_valid = false;
                    continue;
                }

                // Recompute derived values - always assign
                state.spread = state.best_ask - state.best_bid;
                if state.spread < Decimal::ZERO {
                    state.book_valid = false;
                    state.features_valid = false;
                    state.spread = Decimal::ZERO;
                    continue;
                }

                state.mid_price = (state.best_bid + state.best_ask) / TWO;
                state.book_valid = true;

                // Add bid/ask to chart history
                if state.price_history.len() >= MAX_PRICE_HISTORY {
                    state.price_history.pop_front();
                }
                let bid_f64 = state.best_bid.to_f64().unwrap_or(0.0);
                let ask_f64 = state.best_ask.to_f64().unwrap_or(0.0);
                state.price_history.push_back((timestamp_f64, bid_f64, ask_f64));

                state.relative_spread = if state.mid_price > Decimal::ZERO {
                    state.spread / state.mid_price
                } else {
                    Decimal::ZERO
                };

                // Check if touch sizes are fresh enough for microprice
                let sizes_fresh = state
                    .book_snapshot_ts
                    .map(|book_ts| event_ts.saturating_sub(book_ts) < TOUCH_SIZES_FRESHNESS_MS)
                    .unwrap_or(false);

                // Recompute microprice only if we have fresh sizes
                let total_size = state.bid_size + state.ask_size;
                if sizes_fresh && total_size > Decimal::ZERO {
                    state.microprice = (state.best_ask * state.bid_size
                        + state.best_bid * state.ask_size)
                        / total_size;
                    state.microprice_mid_delta = state.microprice - state.mid_price;
                    state.microprice_valid = true;
                } else {
                    // Sizes are stale - microprice is unreliable
                    state.microprice = state.mid_price;
                    state.microprice_mid_delta = Decimal::ZERO;
                    state.microprice_valid = false;
                }

                // Track microprice direction
                if let Some(prev) = state.prev_microprice {
                    state.last_microprice_direction = if state.microprice > prev {
                        1
                    } else if state.microprice < prev {
                        -1
                    } else {
                        0
                    };
                }
                state.prev_microprice = Some(state.microprice);

                // Update EWMA volatility
                if let Some(mid_f64) = state.mid_price.to_f64() {
                    Self::update_ewma_volatility(state, mid_f64);
                }

                // Update VWAP deltas - always assign
                if state.vwap > Decimal::ZERO {
                    state.mid_vwap_delta = state.mid_price - state.vwap;
                    state.microprice_vwap_delta = state.microprice - state.vwap;
                } else {
                    state.mid_vwap_delta = Decimal::ZERO;
                    state.microprice_vwap_delta = Decimal::ZERO;
                }

                // Update age tracking
                // PriceChangeEvent provides fresh prices, so book_age_ms = 0
                // (book_snapshot_ts is kept for microprice size freshness tracking)
                state.book_age_ms = Some(0);
                if let Some(trade_ts) = state.last_trade_ts {
                    state.last_trade_age_ms = Some(event_ts.saturating_sub(trade_ts));
                }

                // Update overall validity
                // Note: microprice_valid may be false if sizes are stale, but book is valid
                state.features_valid = state.book_valid && state.microprice_valid;

                state.last_update = now;
                state.last_event_ts = Some(event_ts);
            }
        }
    }

    fn handle_trade_event(&mut self, trade: &crate::core::LastTradeEvent) {
        let Some(event_ts) = parse_event_ts(&trade.timestamp) else {
            return;
        };
        self.update_monotonicity(event_ts);

        let Some(state) = self.get_mut(&trade.asset_id) else {
            return; // Skip events for unknown assets
        };
        let now = Instant::now();

        // Parse trade data
        let Ok(price) = trade.price.parse::<Decimal>() else {
            return;
        };
        let Ok(size) = trade.size.parse::<Decimal>() else {
            return;
        };

        state.last_trade_ts = Some(event_ts);

        // Add to trade history for charts
        if state.trade_history.len() >= MAX_TRADE_HISTORY {
            state.trade_history.pop_front();
        }
        let price_f64 = price.to_f64().unwrap_or(0.0);
        let size_f64 = size.to_f64().unwrap_or(0.0);
        state
            .trade_history
            .push_back((event_ts as f64, price_f64, trade.side, size_f64));

        // Record trade for rolling calculations
        state.trades.push_back(TradeRecord {
            event_ts,
            arrival: now,
            price,
            size,
            side: trade.side,
        });

        // Prune old trades using event time and enforce hard cap
        Self::prune_trades(&mut state.trades, event_ts, TRADE_WINDOW_MS);
        Self::enforce_trades_cap(&mut state.trades, MAX_TRADE_RECORDS);
        Self::compute_trade_volumes(state);

        // Compute VWAP - always assign
        state.vwap = Self::compute_vwap(&state.trades);
        if state.vwap > Decimal::ZERO {
            state.mid_vwap_delta = state.mid_price - state.vwap;
            state.microprice_vwap_delta = state.microprice - state.vwap;
        } else {
            state.mid_vwap_delta = Decimal::ZERO;
            state.microprice_vwap_delta = Decimal::ZERO;
        }

        // Track trade update rate using event time
        state.trade_updates.push_back(event_ts);
        Self::prune_ts_window(&mut state.trade_updates, event_ts, ACTIVITY_WINDOW_MS);
        Self::enforce_cap(&mut state.trade_updates, MAX_ACTIVITY_RECORDS);
        let window_secs = ACTIVITY_WINDOW_MS as f64 / 1000.0;
        state.trade_rate = state.trade_updates.len() as f64 / window_secs;

        // Update last trade sign and detect disagreement with time alignment
        state.last_trade_sign = Some(trade.side);
        state.disagreement = Self::detect_disagreement_aligned(state, event_ts, trade.side);

        // Update age tracking
        state.last_trade_age_ms = Some(0); // Just updated
        if let Some(book_ts) = state.book_snapshot_ts {
            state.book_age_ms = Some(event_ts.saturating_sub(book_ts));
        }

        state.last_update = now;
        state.last_event_ts = Some(event_ts);

        #[cfg(debug_assertions)]
        debug!(
            target: "market",
            asset_id = %trade.asset_id,
            price = %price,
            size = %size,
            side = ?trade.side,
            vwap = %state.vwap,
            disagreement = %state.disagreement,
            "Trade"
        );
    }

    fn prune_ts_window(deque: &mut VecDeque<i64>, now_ts: i64, window_ms: i64) {
        let cutoff = now_ts.saturating_sub(window_ms);
        while let Some(&ts) = deque.front() {
            if ts < cutoff {
                deque.pop_front();
            } else {
                break;
            }
        }
    }

    fn enforce_cap<T>(deque: &mut VecDeque<T>, max_size: usize) {
        while deque.len() > max_size {
            deque.pop_front();
        }
    }

    fn enforce_trades_cap(trades: &mut VecDeque<TradeRecord>, max_size: usize) {
        while trades.len() > max_size {
            trades.pop_front();
        }
    }

    fn prune_trades(trades: &mut VecDeque<TradeRecord>, now_ts: i64, window_ms: i64) {
        let cutoff = now_ts.saturating_sub(window_ms);
        while let Some(trade) = trades.front() {
            if trade.event_ts < cutoff {
                trades.pop_front();
            } else {
                break;
            }
        }
    }


    fn compute_trade_volumes(state: &mut AssetState) {
        let mut buy_vol = Decimal::ZERO;
        let mut sell_vol = Decimal::ZERO;

        for trade in &state.trades {
            match trade.side {
                Side::Buy => buy_vol += trade.size,
                Side::Sell => sell_vol += trade.size,
            }
        }

        state.buy_volume = buy_vol;
        state.sell_volume = sell_vol;

        // Always assign trade_imbalance
        let total = buy_vol + sell_vol;
        state.trade_imbalance = if total > Decimal::ZERO {
            (buy_vol - sell_vol) / total
        } else {
            Decimal::ZERO
        };
    }

    fn compute_vwap(trades: &VecDeque<TradeRecord>) -> Decimal {
        let mut sum_pv = Decimal::ZERO;
        let mut sum_v = Decimal::ZERO;

        for trade in trades {
            sum_pv += trade.price * trade.size;
            sum_v += trade.size;
        }

        if sum_v > Decimal::ZERO {
            sum_pv / sum_v
        } else {
            Decimal::ZERO
        }
    }

    fn update_ewma_volatility(state: &mut AssetState, new_mid: f64) {
        if new_mid <= 0.0 {
            return;
        }

        if let Some(prev) = state.prev_mid_for_vol {
            if prev > 0.0 {
                let ret = (new_mid / prev).ln();
                if ret.is_finite() {
                    state.ewma_var = VOL_DECAY * state.ewma_var + (1.0 - VOL_DECAY) * ret * ret;
                    state.volatility = state.ewma_var.sqrt();
                }
            }
        }
        state.prev_mid_for_vol = Some(new_mid);
    }

    /// Detect disagreement with time alignment and rolling majority
    fn detect_disagreement_aligned(state: &AssetState, trade_ts: i64, trade_side: Side) -> bool {
        // Only compute if trade is within X ms of current book state
        let Some(book_ts) = state.book_snapshot_ts else {
            return false;
        };

        if (trade_ts - book_ts).abs() > DISAGREEMENT_MAX_LAG_MS {
            return false;
        }

        // Use rolling majority of recent trades
        let lookback_ts = trade_ts.saturating_sub(500);
        let mut recent_buy_count = 0usize;
        let mut recent_sell_count = 0usize;

        for t in &state.trades {
            if t.event_ts >= lookback_ts {
                match t.side {
                    Side::Buy => recent_buy_count += 1,
                    Side::Sell => recent_sell_count += 1,
                }
            }
        }

        match trade_side {
            Side::Buy => recent_buy_count += 1,
            Side::Sell => recent_sell_count += 1,
        }

        let trade_majority_buy = recent_buy_count > recent_sell_count;
        let trade_majority_sell = recent_sell_count > recent_buy_count;

        // Compare with microprice direction
        match (state.last_microprice_direction, trade_majority_buy, trade_majority_sell) {
            // Microprice up but sells dominating = disagreement
            (1, false, true) => true,
            // Microprice down but buys dominating = disagreement
            (-1, true, false) => true,
            _ => false,
        }
    }
}

#[inline]
pub fn parse_event_ts(ts: &str) -> Option<i64> {
    ts.parse::<i64>().ok()
}

/// Consumes events from `market_rx`, updates shared state, and optionally
/// sends tick notifications to consumers.
pub async fn run_market_data_loop(
    mut market_rx: mpsc::Receiver<ActionableEvent>,
    state: Arc<RwLock<MarketData>>,
) {
    while let Some(event) = market_rx.recv().await {
        {
            let mut data = state.write().await;
            data.update(&event);
        }
    }
}
