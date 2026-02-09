use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::{self, Sender, UnboundedReceiver, UnboundedSender};
use tokio::time::{self, Instant};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use url::Url;

use crate::core::ActionableEvent;
use crate::core::parse_ws_message;
use crate::core::WsMessage;

// ============================================================================
// WebSocket Client
// ============================================================================

#[derive(Debug)]
pub enum WsEvent {
    Connected,
    Message(String),
    Disconnected(Option<String>),
    Error(String),
}

#[derive(Clone, Debug)]
pub struct WsConfig {
    pub on_connect_message: Option<String>,
    pub ping_interval: Duration,
    pub reconnect_delay: Duration,
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            on_connect_message: None,
            ping_interval: Duration::from_secs(10),
            reconnect_delay: Duration::from_secs(3),
        }
    }
}

#[derive(Clone)]
pub struct WsHandle {
    #[allow(dead_code)]
    tx: UnboundedSender<String>, // TODO: handle shutdown, bound channel
}

impl WsHandle {
    #[allow(dead_code)]
    pub fn send(&self, text: impl Into<String>) -> Result<()> {
        self.tx
            .send(text.into())
            .map_err(|_| anyhow::anyhow!("WebSocket send channel closed"))
    }
}

pub struct WebSocketClient;

impl WebSocketClient {
    pub async fn connect(
        url: impl AsRef<str>,
        config: WsConfig,
        events_tx: UnboundedSender<WsEvent>,
    ) -> Result<WsHandle> {
        let url = Url::parse(url.as_ref()).context("Invalid WebSocket URL")?;

        let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel::<String>();
        let handle = WsHandle { tx: outgoing_tx };

        tokio::spawn(Self::connection_loop(url, config, events_tx, outgoing_rx));

        Ok(handle)
    }

    async fn connection_loop(
        url: Url,
        config: WsConfig,
        events_tx: UnboundedSender<WsEvent>,
        mut outgoing_rx: UnboundedReceiver<String>,
    ) {
        loop {
            match Self::run_connection(&url, &config, &events_tx, &mut outgoing_rx).await {
                Ok(()) => {
                    let _ = events_tx.send(WsEvent::Disconnected(None));
                }
                Err(e) => {
                    let _ = events_tx.send(WsEvent::Error(e.to_string()));
                    let _ = events_tx.send(WsEvent::Disconnected(Some(e.to_string())));
                }
            }

            time::sleep(config.reconnect_delay).await;
        }
    }

    async fn run_connection(
        url: &Url,
        config: &WsConfig,
        events_tx: &UnboundedSender<WsEvent>,
        outgoing_rx: &mut UnboundedReceiver<String>,
    ) -> Result<()> {
        let (ws_stream, _response) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .context("Failed to connect to WebSocket")?;

        let (mut write, mut read) = ws_stream.split();

        let _ = events_tx.send(WsEvent::Connected);

        if let Some(ref msg) = config.on_connect_message {
            write
                .send(Message::Text(msg.clone()))
                .await
                .context("Failed to send connect message")?;
        }

        let mut ping_interval = time::interval(config.ping_interval);

        loop {
            tokio::select! {
                _ = ping_interval.tick() => {
                    write.send(Message::Ping(Vec::new())).await?;
                }
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            let _ = events_tx.send(WsEvent::Message(text));
                        }
                        Some(Ok(Message::Binary(data))) => {
                            if let Ok(text) = String::from_utf8(data) {
                                let _ = events_tx.send(WsEvent::Message(text));
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            let reason = frame.map(|f| f.reason.to_string());
                            let _ = events_tx.send(WsEvent::Disconnected(reason));
                            return Ok(());
                        }
                        Some(Ok(_)) => {} // Ignore ping/pong frames
                        Some(Err(e)) => {
                            return Err(anyhow::anyhow!("WebSocket read error: {e}"));
                        }
                        None => return Ok(()),
                    }
                }
                Some(text) = outgoing_rx.recv() => {
                    write
                        .send(Message::Text(text))
                        .await
                        .context("Failed to send message")?;
                }
            }
        }
    }
}

// ============================================================================
// Polymarket Streams
// ============================================================================

const POLYMARKET_MARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

// ============================================================================
// Market Stream
// ============================================================================

pub struct PolymarketStream {
    asset_ids: Vec<String>,
    log_file: PathBuf,
}

fn process_event(
    payload: Arc<str>,
    id: u64,
    timestamp: DateTime<Utc>,
    market_tx: Option<&Sender<ActionableEvent>>,
    log_tx: Option<&UnboundedSender<String>>,
) -> Result<()> {
    let ws_message = match parse_ws_message(payload.as_ref()) {
        Ok(msg) => msg,
        Err(e) => {
            warn!(target: "ingest", event_id = id, error = %e, "Failed to parse event payload");
            return Err(anyhow::anyhow!("Failed to parse event payload: {e}"));
        }
    };

    match ws_message {
        WsMessage::Events(market_events) => {
            for market_event in market_events {
                debug!(
                    target: "ingest",
                    event_id = id,
                    market_event = ?market_event,
                    "ingest -> ui: forwarding market event"
                );
                if let Some(market_tx) = market_tx {
                    if let Err(e) = market_tx.try_send(ActionableEvent {
                        id: id,
                        market_event: market_event,
                        timestamp: timestamp,
                    }) {
                        warn!(target: "ingest", event_id = id, error = %e, "Bot channel full, dropping event");
                    }
                }
                if let Some(log_tx) = log_tx {
                    if let Err(e) = log_tx.send(format!(
                        "[{}] {}\n",
                        timestamp.to_rfc3339(),
                        payload.as_ref()
                    )) {
                        warn!(target: "ingest", event_id = id, error = %e, "Log channel full, dropping event");
                    }
                }
            }
        }
        WsMessage::Pong => {
            debug!(target: "ingest", event_id = id, "Received PONG heartbeat");
        }
        WsMessage::Unknown(raw) => {
            warn!(target: "ingest", event_id = id, raw = %raw, "Unknown message type");
        }
    }

    Ok(())
}

impl PolymarketStream {
    pub fn new(asset_ids: Vec<String>, log_file: PathBuf) -> Self {
        Self {
            asset_ids,
            log_file,
        }
    }

    pub async fn run(self, market_tx: Sender<ActionableEvent>) -> Result<()> {
        let subscribe_msg = serde_json::json!({
            "type": "market",
            "assets_ids": self.asset_ids
        })
        .to_string();

        let config = WsConfig {
            on_connect_message: Some(subscribe_msg),
            ping_interval: Duration::from_secs(10),
            reconnect_delay: Duration::from_secs(3),
        };

        let (ws_events_tx, mut ws_events_rx) = mpsc::unbounded_channel::<WsEvent>();
        let (log_tx, log_rx) = mpsc::unbounded_channel::<String>();

        self.spawn_log_writer(log_rx);
        let _handle = WebSocketClient::connect(POLYMARKET_MARKET_WS_URL, config, ws_events_tx).await?;

        let event_counter = AtomicU64::new(0);

        while let Some(ws_event) = ws_events_rx.recv().await {
            let now = Utc::now();
            let id = event_counter.fetch_add(1, Ordering::SeqCst);
            let payload = match ws_event {
                WsEvent::Message(text) => text,
                _ => continue,
            };
            let payload: Arc<str> = payload.into();
            if let Err(e) = process_event(payload, id, now, Some(&market_tx), Some(&log_tx))
            {
                warn!(target: "ingest", event_id = id, error = %e, "Failed to process event");
            }
        }

        Ok(())
    }

    fn spawn_log_writer(&self, mut rx: UnboundedReceiver<String>) {
        let log_file = self.log_file.clone();

        tokio::spawn(async move {
            let mut file = match OpenOptions::new().create(true).append(true).open(&log_file).await {
                Ok(f) => f,
                Err(e) => {
                    eprintln!("Failed to open log file {:?}: {e}", log_file);
                    return;
                }
            };

            while let Some(line) = rx.recv().await {
                if let Err(e) = file.write_all(line.as_bytes()).await {
                    eprintln!("Failed to write to log file: {e}");
                }
                // Flush to ensure data is persisted promptly
                let _ = file.flush().await;
            }
        });
    }
}

pub async fn run_stream(market_tx: Sender<ActionableEvent>, asset_ids: Vec<String>, log_file: PathBuf) -> Result<()> {
    PolymarketStream::new(asset_ids, log_file).run(market_tx).await
}

// ============================================================================
// Mock Stream (replay from log file)
// ============================================================================

struct LogEntry {
    timestamp: DateTime<Utc>,
    payload: Arc<str>,
}

/// parses log lines in format: `[RFC3339_TIMESTAMP] JSON_PAYLOAD`
fn parse_log_line(line: &str) -> Result<LogEntry> {
    let ts_end = line
        .find("] ")
        .context("Invalid log format: missing '] ' separator")?;

    let ts_str = &line[1..ts_end];
    let timestamp = DateTime::parse_from_rfc3339(ts_str)
        .context("Invalid timestamp format")?
        .with_timezone(&Utc);

    let payload: Arc<str> = line[ts_end + 2..].into();

    Ok(LogEntry { timestamp, payload })
}

/// replays events from a log file, preserving original inter-event timing
/// playback_speed controls the replay rate (1 = real-time, 2 = 2x faster, etc.)
pub async fn mock_stream(
    market_tx: Sender<ActionableEvent>,
    log_file: impl AsRef<Path>,
    playback_speed: Arc<AtomicU32>,
) -> Result<()> {
    let log_path = log_file.as_ref();
    info!(target: "stream", file = %log_path.display(), "Starting mock stream replay");

    let file = File::open(log_path)
        .await
        .context("Failed to open log file")?;

    let reader = BufReader::new(file);
    let mut lines = reader.lines();

    let event_counter = AtomicU64::new(0);
    // Track previous event for relative timing (handles speed changes gracefully)
    let mut prev_event: Option<(DateTime<Utc>, Instant)> = None;

    while let Some(line) = lines.next_line().await? {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let entry = match parse_log_line(line) {
            Ok(e) => e,
            Err(e) => {
                warn!(target: "stream", error = %e, "Skipping malformed log line");
                continue;
            }
        };

        // Calculate delay relative to previous event (not from start)
        // This allows speed changes to take effect immediately
        if let Some((prev_ts, prev_instant)) = prev_event {
            let delta = entry
                .timestamp
                .signed_duration_since(prev_ts)
                .to_std()
                .unwrap_or_default();

            let speed = playback_speed.load(Ordering::Relaxed).max(1);
            let adjusted_delta = delta / speed;
            time::sleep_until(prev_instant + adjusted_delta).await;
        }

        let now = Instant::now();
        prev_event = Some((entry.timestamp, now));

        let id = event_counter.fetch_add(1, Ordering::SeqCst);
        if let Err(e) = process_event(
            entry.payload.clone(),
            id,
            entry.timestamp,
            Some(&market_tx),
            None,
        ) {
            warn!(target: "stream", event_id = id, error = %e, "Failed to process replayed event");
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_log_line() {
        let line = r#"[2025-11-25T20:55:54.342Z] [{"market":"test"}]"#;
        let entry = parse_log_line(line).unwrap();

        assert_eq!(&*entry.payload, r#"[{"market":"test"}]"#);
        assert_eq!(entry.timestamp.to_rfc3339(), "2025-11-25T20:55:54.342+00:00");
    }

    #[test]
    fn test_parse_log_line_invalid() {
        assert!(parse_log_line("no brackets").is_err());
        assert!(parse_log_line("[invalid-date] payload").is_err());
    }
}
