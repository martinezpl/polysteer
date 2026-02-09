//! Market event types and WebSocket message parsing.
//!
//! All numeric fields (price, size, asset_id, timestamp) are strings because:
//! - Preserves decimal precision for prices
//! - asset_id values exceed u128
//! - timestamp is Unix milliseconds

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceUpdate {
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: Side,
    pub hash: String,
    pub best_bid: String,
    pub best_ask: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceChangeEvent {
    pub market: String,
    pub price_changes: Vec<PriceUpdate>,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookEvent {
    pub market: String,
    pub asset_id: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub hash: String,
    pub timestamp: String,
    #[serde(default)]
    pub last_trade_price: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LastTradeEvent {
    pub market: String,
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub fee_rate_bps: String,
    pub side: Side,
    pub timestamp: String,
    pub transaction_hash: String,
}

/// discriminated by `event_type` field
/// unknown types use the `Unknown` variant
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum MarketEvent {
    PriceChange(PriceChangeEvent),
    Book(BookEvent),
    LastTradePrice(LastTradeEvent),
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct UnknownEvent {
    pub raw: serde_json::Value,
}

/// parsed WS message
#[derive(Debug, Clone)]
pub enum WsMessage {
    Events(Vec<MarketEvent>),
    Pong,
    Unknown(String),
}

/// parses a WS payload into a typed message
pub fn parse_ws_message(payload: &str) -> anyhow::Result<WsMessage> {
    let trimmed = payload.trim();

    if trimmed == "PONG" {
        return Ok(WsMessage::Pong);
    }

    // Check first character to determine message type without parsing to Value
    match trimmed.as_bytes().first() {
        Some(b'[') => {
            // Fast path: direct deserialization to Vec<MarketEvent>
            match serde_json::from_str::<Vec<MarketEvent>>(trimmed) {
                Ok(events) => Ok(WsMessage::Events(events)),
                Err(_) => {
                    // Slow path: item-by-item parsing for partial failures
                    let arr: Vec<serde_json::Value> = serde_json::from_str(trimmed)?;
                    let mut events = Vec::with_capacity(arr.len());
                    for item in arr {
                        match serde_json::from_value::<MarketEvent>(item) {
                            Ok(ev) => events.push(ev),
                            Err(e) => {
                                tracing::warn!("Failed to parse event in batch: {}", e);
                            }
                        }
                    }
                    Ok(WsMessage::Events(events))
                }
            }
        }
        Some(b'{') => {
            // Direct deserialization to MarketEvent
            match serde_json::from_str::<MarketEvent>(trimmed) {
                Ok(ev) => Ok(WsMessage::Events(vec![ev])),
                Err(_) => Ok(WsMessage::Unknown(payload.to_string())),
            }
        }
        _ => Ok(WsMessage::Unknown(payload.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_pong() {
        let msg = parse_ws_message("PONG").unwrap();
        assert!(matches!(msg, WsMessage::Pong));
    }

    #[test]
    fn test_parse_price_change() {
        let payload = r#"{"market":"0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e","price_changes":[{"asset_id":"49938691047375746154883740313032445333192333025057157775709855505364019395287","price":"0.95","size":"3140","side":"BUY","hash":"2038c0e5e4cda9d04cd12bea53d2352a1aca6d66","best_bid":"0.95","best_ask":"0.96"},{"asset_id":"6986131225906789640114073319207296338154167927772927525851407061512487066763","price":"0.05","size":"3140","side":"SELL","hash":"49ee4e6184ac433b2371b2d67704dcf783549e6b","best_bid":"0.04","best_ask":"0.05"}],"timestamp":"1764104166002","event_type":"price_change"}"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            assert_eq!(events.len(), 1);
            if let MarketEvent::PriceChange(pc) = &events[0] {
                assert_eq!(pc.market, "0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e");
                assert_eq!(pc.price_changes.len(), 2);
                assert_eq!(pc.price_changes[0].price, "0.95");
                assert_eq!(pc.price_changes[0].side, Side::Buy);
                assert_eq!(pc.price_changes[1].price, "0.05");
                assert_eq!(pc.price_changes[1].side, Side::Sell);
                assert_eq!(pc.timestamp, "1764104166002");
            } else {
                panic!("Expected PriceChange event");
            }
        } else {
            panic!("Expected Events message");
        }
    }

    #[test]
    fn test_parse_book() {
        let payload = r#"{"market":"0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e","asset_id":"6986131225906789640114073319207296338154167927772927525851407061512487066763","bids":[{"price":"0.01","size":"1873.6"},{"price":"0.02","size":"697.98"}],"asks":[{"price":"0.99","size":"33333"},{"price":"0.9","size":"15.15"}],"hash":"49ee4e6184ac433b2371b2d67704dcf783549e6b","timestamp":"1764104166002","event_type":"book"}"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            assert_eq!(events.len(), 1);
            if let MarketEvent::Book(book) = &events[0] {
                assert_eq!(book.market, "0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e");
                assert_eq!(book.bids.len(), 2);
                assert_eq!(book.asks.len(), 2);
                assert_eq!(book.bids[0].price, "0.01");
                assert_eq!(book.bids[0].size, "1873.6");
                assert_eq!(book.hash, "49ee4e6184ac433b2371b2d67704dcf783549e6b");
                assert!(book.last_trade_price.is_none());
            } else {
                panic!("Expected Book event");
            }
        } else {
            panic!("Expected Events message");
        }
    }

    #[test]
    fn test_parse_book_with_last_trade_price() {
        let payload = r#"{"market":"0xe7a33966fb3e7f8b11786a8c67685bd6499e6229d1f9fde62d72ae83ed9655a4","asset_id":"104735180858165640922495415187869731302970929675330636887553329634159935736203","bids":[{"price":"0.29","size":"9522.56"}],"asks":[{"price":"0.31","size":"4000.11"}],"hash":"8b4a2b0a83c3b26318213df2c159eb0bf6981527","timestamp":"1765025587003","event_type":"book","last_trade_price":"0.690"}"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            if let MarketEvent::Book(book) = &events[0] {
                assert_eq!(book.last_trade_price, Some("0.690".to_string()));
            } else {
                panic!("Expected Book event");
            }
        } else {
            panic!("Expected Events message");
        }
    }

    #[test]
    fn test_parse_last_trade_price() {
        let payload = r#"{"market":"0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e","asset_id":"6986131225906789640114073319207296338154167927772927525851407061512487066763","price":"0.05","size":"20","fee_rate_bps":"0","side":"BUY","timestamp":"1764104166033","event_type":"last_trade_price","transaction_hash":"0xbfc547443819374523459ed454730d02923a71e81961c7e740a301db2b6ab86d"}"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            assert_eq!(events.len(), 1);
            if let MarketEvent::LastTradePrice(trade) = &events[0] {
                assert_eq!(trade.market, "0x60a006d0360545ce1f132407bef7e9d25a8b9b785908afc1818d736ef13b352e");
                assert_eq!(trade.price, "0.05");
                assert_eq!(trade.size, "20");
                assert_eq!(trade.side, Side::Buy);
                assert_eq!(trade.fee_rate_bps, "0");
                assert_eq!(trade.transaction_hash, "0xbfc547443819374523459ed454730d02923a71e81961c7e740a301db2b6ab86d");
            } else {
                panic!("Expected LastTradePrice event");
            }
        } else {
            panic!("Expected Events message");
        }
    }

    #[test]
    fn test_parse_batched_events() {
        // From prices2.log line 1 - array of two book events
        let payload = r#"[{"market":"0xe7a33966fb3e7f8b11786a8c67685bd6499e6229d1f9fde62d72ae83ed9655a4","asset_id":"104735180858165640922495415187869731302970929675330636887553329634159935736203","timestamp":"1765025581439","hash":"416db9f86dcdbcc1ba39ff316fda75287593a8bc","bids":[{"price":"0.29","size":"9399.25"}],"asks":[{"price":"0.31","size":"5122.94"}],"event_type":"book","last_trade_price":"0.690"},{"market":"0xe7a33966fb3e7f8b11786a8c67685bd6499e6229d1f9fde62d72ae83ed9655a4","asset_id":"49626943466818446908267410884471212198911592921633032496137078693496685325352","timestamp":"1765025581439","hash":"c6fabd4f8d2b82624b421c5fc6d0bd83b3403142","bids":[{"price":"0.69","size":"5122.94"}],"asks":[{"price":"0.71","size":"9399.25"}],"event_type":"book","last_trade_price":"0.690"}]"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            assert_eq!(events.len(), 2);
            
            // First event
            if let MarketEvent::Book(book1) = &events[0] {
                assert_eq!(book1.asset_id, "104735180858165640922495415187869731302970929675330636887553329634159935736203");
                assert_eq!(book1.last_trade_price, Some("0.690".to_string()));
            } else {
                panic!("Expected Book event for first item");
            }
            
            // Second event
            if let MarketEvent::Book(book2) = &events[1] {
                assert_eq!(book2.asset_id, "49626943466818446908267410884471212198911592921633032496137078693496685325352");
            } else {
                panic!("Expected Book event for second item");
            }
        } else {
            panic!("Expected Events message");
        }
    }

    #[test]
    fn test_parse_unknown_message() {
        let payload = "some random garbage";
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Unknown(raw) = msg {
            assert_eq!(raw, "some random garbage");
        } else {
            panic!("Expected Unknown message");
        }
    }

    #[test]
    fn test_unknown_event_type() {
        // A hypothetical future event type
        let payload = r#"{"market":"0x123","event_type":"new_future_event","data":"something"}"#;
        
        let msg = parse_ws_message(payload).unwrap();
        
        if let WsMessage::Events(events) = msg {
            assert_eq!(events.len(), 1);
            assert!(matches!(events[0], MarketEvent::Unknown));
        } else {
            panic!("Expected Events message with Unknown variant");
        }
    }
}
