use iced::widget::{column, container, row, scrollable, text, vertical_space, Column};
use iced::{Element, Length};

use crate::core::{parse_ws_message, MarketEvent, WsMessage};

/// A parsed log entry for display.
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub timestamp: String,
    pub event_type: EventType,
    pub summary: String,
    pub raw_json: String,
    pub expanded: bool,
}

/// Event type for visual badges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    Book,
    PriceChange,
    Trade,
    Unknown,
}

impl EventType {
    pub fn label(&self) -> &'static str {
        match self {
            EventType::Book => "BOOK",
            EventType::PriceChange => "PRICE",
            EventType::Trade => "TRADE",
            EventType::Unknown => "???",
        }
    }

    pub fn color(&self) -> iced::Color {
        match self {
            EventType::Book => iced::Color::from_rgb(0.4, 0.7, 1.0),
            EventType::PriceChange => iced::Color::from_rgb(0.9, 0.7, 0.3),
            EventType::Trade => iced::Color::from_rgb(0.5, 0.9, 0.5),
            EventType::Unknown => iced::Color::from_rgb(0.6, 0.6, 0.6),
        }
    }
}

/// Log panel state.
pub struct LogPanel {
    entries: Vec<LogEntry>,
    max_entries: usize,
    title: String,
}

/// Messages for the log panel.
#[derive(Debug, Clone)]
pub enum LogPanelMessage {
    ToggleExpand(usize),
}

impl LogPanel {
    /// Create a new log panel.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            max_entries: 100,
            title: "Stream Log".to_string(),
        }
    }

    /// Create a new log panel with a custom title.
    pub fn with_title(title: &str) -> Self {
        Self {
            entries: Vec::new(),
            max_entries: 100,
            title: title.to_string(),
        }
    }

    /// Parse a log line into a LogEntry.
    pub fn parse_log_line(line: &str) -> Option<LogEntry> {
        // Format: [RFC3339_TIMESTAMP] JSON_PAYLOAD
        let ts_end = line.find("] ")?;
        let timestamp = line[1..ts_end].to_string();
        let payload = &line[ts_end + 2..];

        let (event_type, summary) = match parse_ws_message(payload) {
            Ok(WsMessage::Events(events)) if !events.is_empty() => {
                Self::summarize_events(&events)
            }
            Ok(WsMessage::Pong) => (EventType::Unknown, "PONG".to_string()),
            _ => (EventType::Unknown, "Unknown event".to_string()),
        };

        Some(LogEntry {
            timestamp,
            event_type,
            summary,
            raw_json: payload.to_string(),
            expanded: false,
        })
    }

    /// Summarize a list of market events.
    fn summarize_events(events: &[MarketEvent]) -> (EventType, String) {
        if events.len() == 1 {
            match &events[0] {
                MarketEvent::Book(book) => {
                    let asset_short = Self::truncate_asset_id(&book.asset_id);
                    let bid_count = book.bids.len();
                    let ask_count = book.asks.len();
                    (
                        EventType::Book,
                        format!("{} ({} bids, {} asks)", asset_short, bid_count, ask_count),
                    )
                }
                MarketEvent::PriceChange(pc) => {
                    let changes: Vec<String> = pc
                        .price_changes
                        .iter()
                        .take(2)
                        .map(|c| {
                            let asset_short = Self::truncate_asset_id(&c.asset_id);
                            format!("{}@{}", asset_short, c.price)
                        })
                        .collect();
                    let suffix = if pc.price_changes.len() > 2 {
                        format!(" +{}", pc.price_changes.len() - 2)
                    } else {
                        String::new()
                    };
                    (EventType::PriceChange, format!("{}{}", changes.join(", "), suffix))
                }
                MarketEvent::LastTradePrice(trade) => {
                    let asset_short = Self::truncate_asset_id(&trade.asset_id);
                    let side = match trade.side {
                        crate::core::Side::Buy => "BUY",
                        crate::core::Side::Sell => "SELL",
                    };
                    (
                        EventType::Trade,
                        format!("{} {} {}@{}", asset_short, side, trade.size, trade.price),
                    )
                }
                MarketEvent::Unknown => (EventType::Unknown, "Unknown event type".to_string()),
            }
        } else {
            // Batch of events
            let mut books = 0;
            let mut prices = 0;
            let mut trades = 0;
            for event in events {
                match event {
                    MarketEvent::Book(_) => books += 1,
                    MarketEvent::PriceChange(_) => prices += 1,
                    MarketEvent::LastTradePrice(_) => trades += 1,
                    MarketEvent::Unknown => {}
                }
            }
            let primary_type = if books >= prices && books >= trades {
                EventType::Book
            } else if prices >= books && prices >= trades {
                EventType::PriceChange
            } else {
                EventType::Trade
            };
            (
                primary_type,
                format!("Batch: {} books, {} prices, {} trades", books, prices, trades),
            )
        }
    }

    /// Truncate asset ID for display.
    fn truncate_asset_id(id: &str) -> String {
        if id.len() > 8 {
            format!("{}..{}", &id[..4], &id[id.len() - 4..])
        } else {
            id.to_string()
        }
    }

    /// Add a new log line.
    pub fn add_line(&mut self, line: &str) {
        if let Some(entry) = Self::parse_log_line(line) {
            self.entries.push(entry);
            // Keep only max_entries
            while self.entries.len() > self.max_entries {
                self.entries.remove(0);
            }
        }
    }

    /// Set entries from a list of lines (replaces current entries).
    /// Parses lines as market stream JSON format.
    pub fn set_entries(&mut self, lines: Vec<String>) {
        self.entries.clear();
        // Only parse the last max_entries lines
        let start = lines.len().saturating_sub(self.max_entries);
        for line in lines.into_iter().skip(start) {
            if let Some(entry) = Self::parse_log_line(&line) {
                self.entries.push(entry);
            }
        }
    }

    /// Set entries from raw log lines (for bot operation logs).
    /// Lines are expected to be pre-formatted: "[timestamp] message"
    pub fn set_raw_entries(&mut self, lines: Vec<String>) {
        self.entries.clear();
        // Only keep the last max_entries lines
        let start = lines.len().saturating_sub(self.max_entries);
        for line in lines.into_iter().skip(start) {
            // Parse simple format: [timestamp] message
            let (timestamp, summary) = if let Some(ts_end) = line.find("] ") {
                let ts = line.get(1..ts_end).unwrap_or("").to_string();
                let msg = line.get(ts_end + 2..).unwrap_or("").to_string();
                (ts, msg)
            } else {
                (String::new(), line.clone())
            };

            self.entries.push(LogEntry {
                timestamp,
                event_type: EventType::Unknown, // Will use message text to determine styling
                summary,
                raw_json: line,
                expanded: false,
            });
        }
    }

    /// Update panel state.
    pub fn update(&mut self, message: LogPanelMessage) {
        match message {
            LogPanelMessage::ToggleExpand(idx) => {
                if let Some(entry) = self.entries.get_mut(idx) {
                    entry.expanded = !entry.expanded;
                }
            }
        }
    }

    /// Render the log panel.
    pub fn view(&self) -> Element<LogPanelMessage> {
        let header = text(&self.title)
            .size(16)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
            });

        let entries: Vec<Element<LogPanelMessage>> = self
            .entries
            .iter()
            .enumerate()
            .rev() // Most recent first
            .map(|(idx, entry)| self.render_entry(idx, entry))
            .collect();

        let list = if entries.is_empty() {
            Column::new().push(
                text("No events yet...")
                    .size(12)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                    }),
            )
        } else {
            Column::with_children(entries).spacing(4)
        };

        let content = column![header, vertical_space().height(10), scrollable(list).height(Length::Fill)]
            .spacing(5);

        container(content)
            .padding(10)
            .width(Length::Fill)
            .height(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.1, 0.1, 0.12,
                ))),
                border: iced::Border {
                    radius: 4.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.2, 0.2, 0.25),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render a single log entry.
    fn render_entry(&self, _idx: usize, entry: &LogEntry) -> Element<LogPanelMessage> {
        let badge_color = entry.event_type.color();
        let badge = container(
            text(entry.event_type.label())
                .size(10)
                .style(move |_theme| text::Style {
                    color: Some(badge_color),
                }),
        )
        .padding([2, 6])
        .style(move |_theme| container::Style {
            background: Some(iced::Background::Color(iced::Color {
                r: badge_color.r * 0.2,
                g: badge_color.g * 0.2,
                b: badge_color.b * 0.2,
                a: 1.0,
            })),
            border: iced::Border {
                radius: 3.0.into(),
                width: 0.0,
                color: iced::Color::TRANSPARENT,
            },
            ..Default::default()
        });

        let time_short = if entry.timestamp.len() > 19 {
            // Extract HH:MM:SS.mmm from ISO timestamp
            entry
                .timestamp
                .split('T')
                .nth(1)
                .and_then(|t| t.split('+').next())
                .and_then(|t| t.split('Z').next())
                .unwrap_or(&entry.timestamp)
                .to_string()
        } else {
            entry.timestamp.clone()
        };

        let timestamp = text(time_short)
            .size(10)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
            });

        let summary = text(entry.summary.clone())
            .size(11)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        let header_row = row![badge, timestamp, summary].spacing(8);

        container(header_row)
            .padding(6)
            .width(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.12, 0.12, 0.15,
                ))),
                border: iced::Border {
                    radius: 4.0.into(),
                    width: 0.0,
                    color: iced::Color::TRANSPARENT,
                },
                ..Default::default()
            })
            .into()
    }

    /// Get current entry count.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }
}

impl Default for LogPanel {
    fn default() -> Self {
        Self::new()
    }
}
