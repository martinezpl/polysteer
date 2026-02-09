//! Event view: main view for viewing and interacting with an event.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use iced::widget::{column, container, row};
use iced::{Element, Length, Subscription, Task};
use tokio::sync::mpsc;

use crate::actors::market::MarketData;
use crate::core::{parse_ws_message, ActionableEvent, EventAnnotation, WsMessage};
use crate::gui::app::{EventAction, EventMessage, EventInfo};
use crate::gui::widgets::controls::{Controls, ControlsMessage};
use crate::gui::widgets::log_panel::{LogPanel, LogPanelMessage};
use crate::gui::widgets::market_panel::MarketPanel;
use crate::stream::{WsConfig, WsEvent, WebSocketClient};

/// Parsed event from log file for replay.
#[derive(Debug, Clone)]
struct ReplayEvent {
    timestamp: chrono::DateTime<chrono::Utc>,
    payload: Arc<str>,
    actionable: ActionableEvent,
}

/// Event view state.
pub struct EventView {
    info: EventInfo,
    annotations: EventAnnotation,
    market_data: MarketData,
    log_panel: LogPanel,
    market_panel: MarketPanel,
    controls: Controls,
    
    // Replay state
    events: Vec<ReplayEvent>,
    current_event_idx: usize,
    
    // Streaming state
    stream_tx: Option<mpsc::UnboundedSender<()>>, // For shutdown signaling
}

impl EventView {
    /// Create a new event view.
    pub fn new(info: EventInfo) -> Self {
        let annotations = info.annotations.clone().unwrap_or_else(|| EventAnnotation {
            id: String::new(),
            slug: info.slug.clone(),
            description: String::new(),
            start_date: String::new(),
            end_date: String::new(),
            markets: Vec::new(),
        });

        let market_data = MarketData::new_with_assets(&annotations);
        let market_panel = MarketPanel::new(&annotations);

        Self {
            info,
            annotations,
            market_data,
            log_panel: LogPanel::new(),
            market_panel,
            controls: Controls::new(),
            events: Vec::new(),
            current_event_idx: 0,
            stream_tx: None,
        }
    }

    /// Initialize the event (load log file, etc.).
    pub fn initialize(&self) -> Task<EventMessage> {
        let log_path = self.info.path.join("stream.log");
        
        Task::perform(
            async move {
                Self::load_log_file(&log_path).await
            },
            |lines| EventMessage::LogUpdated(lines),
        )
    }

    /// Load log file contents.
    async fn load_log_file(path: &PathBuf) -> Vec<String> {
        if !path.exists() {
            return Vec::new();
        }

        match tokio::fs::read_to_string(path).await {
            Ok(content) => content.lines().map(String::from).collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Parse log lines into replay events.
    fn parse_events(lines: &[String], _annotations: &EventAnnotation) -> Vec<ReplayEvent> {
        let mut events = Vec::new();
        let mut event_id = 0u64;

        for line in lines {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            // Parse timestamp and payload
            let Some(ts_end) = line.find("] ") else {
                continue;
            };
            let ts_str = &line[1..ts_end];
            let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(ts_str) else {
                continue;
            };
            let timestamp = timestamp.with_timezone(&chrono::Utc);
            let payload: Arc<str> = line[ts_end + 2..].into();

            // Parse the market events
            let Ok(ws_msg) = parse_ws_message(&payload) else {
                continue;
            };

            if let WsMessage::Events(market_events) = ws_msg {
                for market_event in market_events {
                    events.push(ReplayEvent {
                        timestamp,
                        payload: payload.clone(),
                        actionable: ActionableEvent {
                            id: event_id,
                            market_event,
                            timestamp,
                        },
                    });
                    event_id += 1;
                }
            }
        }

        events
    }

    /// Update view state.
    pub fn update(&mut self, message: EventMessage) -> EventAction {
        match message {
            EventMessage::BackToHome => {
                // Stop streaming if active
                if let Some(tx) = self.stream_tx.take() {
                    let _ = tx.send(());
                }
                EventAction::BackToHome
            }
            EventMessage::ToggleStreaming => {
                if self.controls.is_streaming() {
                    // Stop streaming
                    if let Some(tx) = self.stream_tx.take() {
                        let _ = tx.send(());
                    }
                    self.controls.set_streaming(false);
                } else {
                    // Start streaming
                    self.controls.set_streaming(true);
                    // Streaming is handled via subscription
                }
                EventAction::None
            }
            EventMessage::StreamEvent(payload) => {
                // Process incoming stream event
                if let Ok(ws_msg) = parse_ws_message(&payload) {
                    if let WsMessage::Events(market_events) = ws_msg {
                        let now = chrono::Utc::now();
                        for market_event in market_events {
                            let actionable = ActionableEvent {
                                id: self.events.len() as u64,
                                market_event,
                                timestamp: now,
                            };
                            self.market_data.update(&actionable);
                        }
                    }
                }
                // Also update log panel
                let now = chrono::Utc::now();
                let log_line = format!("[{}] {}", now.to_rfc3339(), payload);
                self.log_panel.add_line(&log_line);
                EventAction::None
            }
            EventMessage::StreamConnected => {
                self.controls.set_streaming(true);
                EventAction::None
            }
            EventMessage::StreamDisconnected => {
                self.controls.set_streaming(false);
                EventAction::None
            }
            EventMessage::PrevEvent => {
                if self.current_event_idx > 0 {
                    // Reset market data and replay up to previous event
                    self.current_event_idx -= 1;
                    self.replay_to_current();
                }
                EventAction::None
            }
            EventMessage::NextEvent => {
                if self.current_event_idx < self.events.len().saturating_sub(1) {
                    self.current_event_idx += 1;
                    // Apply only the new event
                    if let Some(event) = self.events.get(self.current_event_idx) {
                        self.market_data.update(&event.actionable);
                    }
                }
                self.controls.set_event_position(self.current_event_idx, self.events.len());
                EventAction::None
            }
            EventMessage::JumpToEvent(idx) => {
                if idx < self.events.len() && idx != self.current_event_idx {
                    self.current_event_idx = idx;
                    self.replay_to_current();
                }
                EventAction::None
            }
            EventMessage::LogUpdated(lines) => {
                // Parse events for replay
                self.events = Self::parse_events(&lines, &self.annotations);
                
                // Update log panel
                self.log_panel.set_entries(lines);
                
                // Set initial position
                if !self.events.is_empty() {
                    self.current_event_idx = self.events.len() - 1;
                    self.replay_to_current();
                }
                self.controls.set_event_position(self.current_event_idx, self.events.len());
                
                EventAction::None
            }
            EventMessage::MarketDataTick => {
                // Market data was updated externally
                EventAction::None
            }
            EventMessage::Tick => {
                // Periodic refresh - could reload log file here
                EventAction::None
            }
        }
    }

    /// Reset market data and replay all events up to current index.
    fn replay_to_current(&mut self) {
        self.market_data = MarketData::new_with_assets(&self.annotations);
        
        for i in 0..=self.current_event_idx {
            if let Some(event) = self.events.get(i) {
                self.market_data.update(&event.actionable);
            }
        }
        
        self.controls.set_event_position(self.current_event_idx, self.events.len());
    }

    /// Render the event view.
    pub fn view(&self) -> Element<EventMessage> {
        // Header
        let title = iced::widget::text(&self.info.slug)
            .size(20)
            .style(|_theme| iced::widget::text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.6, 1.0)),
            });

        let description = if !self.annotations.description.is_empty() {
            iced::widget::text(&self.annotations.description)
                .size(12)
                .style(|_theme| iced::widget::text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
        } else {
            iced::widget::text("")
        };

        let header = column![title, description].spacing(4).padding([10, 15]);

        // Main content area: Log panel (left) + Market panels (right)
        let log_panel_view = self.log_panel.view().map(|msg| match msg {
            LogPanelMessage::ToggleExpand(idx) => EventMessage::JumpToEvent(idx),
        });

        let market_panel_view: Element<EventMessage> = self.market_panel.view(&self.market_data);

        let main_content = row![
            container(log_panel_view)
                .width(Length::FillPortion(1))
                .height(Length::Fill),
            container(market_panel_view)
                .width(Length::FillPortion(2))
                .height(Length::Fill),
        ]
        .spacing(10)
        .padding([0, 15]);

        // Controls bar
        let controls_view = self.controls.view().map(|msg| match msg {
            ControlsMessage::ToggleStream => EventMessage::ToggleStreaming,
            ControlsMessage::PrevEvent => EventMessage::PrevEvent,
            ControlsMessage::NextEvent => EventMessage::NextEvent,
            ControlsMessage::JumpToEvent(idx) => EventMessage::JumpToEvent(idx),
            ControlsMessage::BackToHome => EventMessage::BackToHome,
        });

        let content = column![
            header,
            main_content,
            controls_view,
        ]
        .spacing(5)
        .height(Length::Fill);

        container(content)
            .width(Length::Fill)
            .height(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.08, 0.08, 0.1,
                ))),
                ..Default::default()
            })
            .into()
    }

    /// Subscriptions for background tasks.
    pub fn subscription(&self) -> Subscription<EventMessage> {
        let mut subscriptions = vec![];

        // Periodic tick for UI refresh
        subscriptions.push(
            iced::time::every(Duration::from_millis(100))
                .map(|_| EventMessage::Tick),
        );

        // Streaming subscription
        if self.controls.is_streaming() {
            let asset_ids: Vec<String> = self.annotations
                .markets
                .iter()
                .flat_map(|m| m.assets.iter().map(|a| a.id.clone()))
                .collect();

            if !asset_ids.is_empty() {
                let log_path = self.info.path.join("stream.log");
                subscriptions.push(
                    Subscription::run_with_id(
                        "stream",
                        stream_subscription(asset_ids, log_path),
                    ),
                );
            }
        }

        Subscription::batch(subscriptions)
    }
}

/// Create a stream subscription for live market data.
fn stream_subscription(
    asset_ids: Vec<String>,
    log_path: PathBuf,
) -> impl futures_util::Stream<Item = EventMessage> {
    iced::stream::channel(100, |mut output| async move {
        use futures_util::SinkExt;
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

        let _handle = match WebSocketClient::connect(
            "wss://ws-subscriptions-clob.polymarket.com/ws/market",
            config,
            ws_events_tx,
        )
        .await
        {
            Ok(h) => h,
            Err(_) => {
                let _ = output.send(EventMessage::StreamDisconnected).await;
                return;
            }
        };

        // Open log file for appending
        let mut log_file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .await
        {
            Ok(f) => Some(f),
            Err(e) => {
                eprintln!("Failed to open stream log file {:?}: {}", log_path, e);
                None
            }
        };

        let _ = output.send(EventMessage::StreamConnected).await;

        while let Some(ws_event) = ws_events_rx.recv().await {
            match ws_event {
                WsEvent::Message(text) => {
                    // Write to log file
                    if let Some(ref mut file) = log_file {
                        let now = chrono::Utc::now();
                        let log_line = format!("[{}] {}\n", now.to_rfc3339(), text);
                        if let Err(e) = file.write_all(log_line.as_bytes()).await {
                            eprintln!("Failed to write to stream log: {}", e);
                        }
                        let _ = file.flush().await;
                    }
                    let _ = output.send(EventMessage::StreamEvent(text.into())).await;
                }
                WsEvent::Connected => {
                    let _ = output.send(EventMessage::StreamConnected).await;
                }
                WsEvent::Disconnected(_) => {
                    let _ = output.send(EventMessage::StreamDisconnected).await;
                }
                WsEvent::Error(_) => {}
            }
        }

        let _ = output.send(EventMessage::StreamDisconnected).await;
    })
}

