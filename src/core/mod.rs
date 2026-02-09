//! Shared types and traits for the pipeline.

pub mod market_event;

pub use market_event::{
    BookEvent, LastTradeEvent, MarketEvent, PriceChangeEvent, Side, WsMessage, parse_ws_message,
};

use std::collections::HashMap;
use std::time::Instant;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};


#[derive(Debug, Clone)]
pub struct ActionableEvent {
    pub id: u64,
    pub market_event: MarketEvent,
    #[allow(dead_code)]
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct BotEvent {
    pub id: u64,
    pub message: String,
    pub timestamp: DateTime<Utc>,
}

/// Asset annotation (a single tradeable token within a market)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetAnnotation {
    /// "Yes" or "No"
    pub outcome: String,
    /// clobTokenId - the asset ID used for trading
    pub id: String,
}

/// Market annotation (a single question within an event)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketAnnotation {
    pub id: String,
    pub question: String,
    pub condition_id: String,
    pub assets: Vec<AssetAnnotation>,
}

/// Event annotation (the top-level container with all markets)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventAnnotation {
    pub id: String,
    pub slug: String,
    pub description: String,
    pub start_date: String,
    pub end_date: String,
    pub markets: Vec<MarketAnnotation>,
}

/// Events from the user WebSocket stream (order fills, trade confirmations)
/// Polymarket uses "type" field with uppercase values like "TRADE", "ORDER"
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum UserEvent {
    /// An order update (placement, fill, cancel)
    #[serde(rename = "ORDER")]
    Order(OrderUpdate),
    /// A trade has been executed
    #[serde(rename = "TRADE")]
    Trade(TradeUpdate),
}

/// Custom deserializer for timestamp that can handle both string and integer formats
fn deserialize_optional_timestamp<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{self, Visitor};
    
    struct TimestampVisitor;
    
    impl<'de> Visitor<'de> for TimestampVisitor {
        type Value = Option<u64>;
        
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a u64, a string containing a u64, or null")
        }
        
        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(None)
        }
        
        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(TimestampValueVisitor)
        }
        
        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(None)
        }
    }
    
    struct TimestampValueVisitor;
    
    impl<'de> Visitor<'de> for TimestampValueVisitor {
        type Value = Option<u64>;
        
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a u64 or a string containing a u64")
        }
        
        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(Some(v))
        }
        
        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(Some(v as u64))
        }
        
        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            v.parse::<u64>().map(Some).map_err(de::Error::custom)
        }
    }
    
    deserializer.deserialize_option(TimestampVisitor)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderUpdate {
    /// Order ID - Polymarket uses "id" field
    #[serde(alias = "id")]
    pub order_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub asset_id: String,
    /// Market ID - Polymarket sends "market" field
    #[serde(default)]
    pub market: Option<String>,
    #[serde(default)]
    pub size_matched: Option<String>,
    #[serde(default, alias = "original_size")]
    pub original_size: Option<String>,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_timestamp")]
    pub timestamp: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeUpdate {
    /// Trade ID - Polymarket uses "id" field
    #[serde(alias = "id")]
    pub trade_id: String,
    /// Taker Order ID - present when user is taker
    #[serde(default, alias = "taker_order_id")]
    pub order_id: String,
    /// Maker Order ID - present when user is maker (e.g., selling via UI)
    #[serde(default)]
    pub maker_order_id: Option<String>,
    #[serde(default)]
    pub status: String,
    /// Asset ID - Polymarket uses "asset_id" in the message
    #[serde(default)]
    pub asset_id: String,
    /// Market ID - Polymarket sends "market" field
    #[serde(default)]
    pub market: Option<String>,
    #[serde(default)]
    pub size: Option<String>,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_timestamp")]
    pub timestamp: Option<u64>,
}

pub fn get_current_unix_time_secs() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

// ============================================================================
// Bot State Types
// ============================================================================

/// Current price information for a token (from PriceChange events)
#[derive(Debug, Clone)]
pub struct TokenPrice {
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub last_update: Instant,
}

/// Position in a token (derived from trade fills)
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

/// A pending order that has been submitted but not yet filled
#[derive(Debug, Clone)]
pub struct PendingOrder {
    pub token_id: String,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub submitted_at: Instant,
}

/// Complete bot state passed to strategy on each event
#[derive(Debug, Default)]
pub struct BotState {
    /// Current best bid/ask per token (from PriceChange events)
    pub prices: HashMap<String, TokenPrice>,
    /// Current positions per token (derived from fills)
    pub positions: HashMap<String, Position>,
    /// Open orders by order_id
    pub open_orders: HashMap<String, PendingOrder>,
}

/// Intent to buy or sell an asset
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionIntent {
    /// Buy(token_id, size, price)
    Buy(String, Decimal, Decimal),
    /// Sell(token_id, size, price)
    Sell(String, Decimal, Decimal),
}