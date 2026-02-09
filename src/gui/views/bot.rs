//! Bot view: main view for viewing and interacting with a running bot.

use std::path::PathBuf;
use std::time::Duration;

use iced::widget::{button, column, container, horizontal_space, row, scrollable, text, Column};
use iced::{Element, Length, Subscription, Task};
use rust_decimal::Decimal;

use crate::actors::execution::ExecutionState;
use crate::actors::market::MarketData;
use crate::bot::BotInfo;
use crate::bot_manager::SharedBotManager;
use crate::core::EventAnnotation;
use crate::gui::widgets::log_panel::LogPanel;
use crate::gui::widgets::market_panel::MarketPanel;

/// Bot view state.
pub struct BotView {
    /// Bot info
    pub info: BotInfo,
    /// Event annotations
    annotations: EventAnnotation,
    /// Market panel
    market_panel: MarketPanel,
    /// Log panel for stream events
    log_panel: LogPanel,
    /// Reference to bot manager
    bot_manager: SharedBotManager,
    /// Cached market data for rendering
    cached_market_data: MarketData,
    /// Cached execution state for rendering
    cached_execution_state: ExecutionState,
    /// Whether the bot is running
    is_running: bool,
    /// Bot directory path
    bot_dir: PathBuf,
}

/// Messages for the bot view.
#[derive(Debug, Clone)]
pub enum BotMessage {
    /// Go back to home view
    BackToList,
    /// Start the bot
    StartBot,
    /// Stop the bot
    StopBot,
    /// Bot started successfully
    BotStarted,
    /// Bot stopped
    BotStopped,
    /// Bot operation failed
    BotError(String),
    /// Periodic refresh tick
    Tick,
    /// Market data refreshed
    MarketDataRefreshed(MarketData),
    /// Execution state refreshed
    ExecutionStateRefreshed(ExecutionState),
    /// Logs loaded from file
    LogsLoaded(Vec<String>),
}

/// Action returned by BotView::update
pub enum BotAction {
    None,
    Task(Task<BotMessage>),
    BackToList,
}

impl BotView {
    /// Create a new bot view.
    pub fn new(info: BotInfo, bot_manager: SharedBotManager) -> Self {
        // Bot directory
        let bot_dir = PathBuf::from(format!("appdata/bots/{}", info.config.id));

        // Load annotations from the event directory
        let event_dir = PathBuf::from(format!("appdata/events/{}", info.config.event_slug));
        let annotations_path = event_dir.join("annotations.json");
        let mut annotations = std::fs::read_to_string(&annotations_path)
            .ok()
            .and_then(|s| serde_json::from_str::<EventAnnotation>(&s).ok())
            .unwrap_or_else(|| EventAnnotation {
                id: String::new(),
                slug: info.config.event_slug.clone(),
                description: String::new(),
                start_date: String::new(),
                end_date: String::new(),
                markets: Vec::new(),
            });

        // Filter to only selected markets if specified
        if let Some(ref selected_ids) = info.config.selected_market_ids {
            annotations.markets.retain(|m| selected_ids.contains(&m.id));
        }

        let market_panel = MarketPanel::new(&annotations);
        let log_panel = LogPanel::with_title("Bot Activity");
        let cached_market_data = MarketData::new_with_assets(&annotations);

        Self {
            info,
            annotations,
            market_panel,
            log_panel,
            bot_manager,
            cached_market_data,
            cached_execution_state: ExecutionState::default(),
            is_running: false,
            bot_dir,
        }
    }

    /// Load bot operation logs from bot_manager or file.
    fn load_logs(&self) -> Task<BotMessage> {
        let bot_manager = self.bot_manager.clone();
        let bot_id = self.info.config.id.clone();
        let log_path = self.bot_dir.join("bot.log");

        Task::perform(
            async move {
                // First try to get logs from running bot
                let manager = bot_manager.read().await;
                if let Some(runtime) = manager.get_runtime(&bot_id) {
                    let logs = runtime.bot_logs.read().await;
                    return logs.clone();
                }
                drop(manager);

                // Fall back to reading from file
                if log_path.exists() {
                    match tokio::fs::read_to_string(&log_path).await {
                        Ok(content) => content.lines().map(String::from).collect(),
                        Err(_) => Vec::new(),
                    }
                } else {
                    Vec::new()
                }
            },
            BotMessage::LogsLoaded,
        )
    }

    /// Initialize the bot view.
    pub fn initialize(&self) -> Task<BotMessage> {
        let bot_manager = self.bot_manager.clone();
        let bot_id = self.info.config.id.clone();

        let check_running = Task::perform(
            async move {
                let manager = bot_manager.read().await;
                manager.is_running(&bot_id)
            },
            |is_running| {
                if is_running {
                    BotMessage::BotStarted
                } else {
                    BotMessage::BotStopped
                }
            },
        );

        // Also load initial logs
        let load_logs = self.load_logs();

        Task::batch([check_running, load_logs])
    }

    /// Update view state.
    pub fn update(&mut self, message: BotMessage) -> BotAction {
        match message {
            BotMessage::BackToList => BotAction::BackToList,
            BotMessage::StartBot => {
                let bot_manager = self.bot_manager.clone();
                let config = self.info.config.clone();
                let annotations = self.annotations.clone();

                BotAction::Task(Task::perform(
                    async move {
                        let mut manager = bot_manager.write().await;
                        manager.start_bot(config, annotations).await
                    },
                    |result| match result {
                        Ok(()) => BotMessage::BotStarted,
                        Err(e) => BotMessage::BotError(e),
                    },
                ))
            }
            BotMessage::StopBot => {
                let bot_manager = self.bot_manager.clone();
                let bot_id = self.info.config.id.clone();

                BotAction::Task(Task::perform(
                    async move {
                        let mut manager = bot_manager.write().await;
                        manager.stop_bot(&bot_id).await
                    },
                    |result| match result {
                        Ok(()) => BotMessage::BotStopped,
                        Err(e) => BotMessage::BotError(e),
                    },
                ))
            }
            BotMessage::BotStarted => {
                self.is_running = true;
                BotAction::None
            }
            BotMessage::BotStopped => {
                self.is_running = false;
                BotAction::None
            }
            BotMessage::BotError(e) => {
                // Could display error to user
                tracing::error!(target: "bot_view", error = %e, "Bot operation failed");
                BotAction::None
            }
            BotMessage::Tick => {
                // Refresh state from running bot
                if self.is_running {
                    let bot_manager = self.bot_manager.clone();
                    let bot_id = self.info.config.id.clone();

                    return BotAction::Task(Task::perform(
                        async move {
                            let manager = bot_manager.read().await;
                            if let Some(runtime) = manager.get_runtime(&bot_id) {
                                let market_data = runtime.market_state.read().await.clone();
                                Some(market_data)
                            } else {
                                None
                            }
                        },
                        |data| {
                            if let Some(market_data) = data {
                                BotMessage::MarketDataRefreshed(market_data)
                            } else {
                                BotMessage::BotStopped
                            }
                        },
                    ));
                }
                BotAction::None
            }
            BotMessage::MarketDataRefreshed(data) => {
                self.cached_market_data = data;

                // Also refresh execution state
                let bot_manager = self.bot_manager.clone();
                let bot_id = self.info.config.id.clone();

                BotAction::Task(Task::perform(
                    async move {
                        let manager = bot_manager.read().await;
                        if let Some(runtime) = manager.get_runtime(&bot_id) {
                            let exec_state = runtime.execution_state.read().await.clone();
                            Some(exec_state)
                        } else {
                            None
                        }
                    },
                    |data| {
                        if let Some(exec_state) = data {
                            BotMessage::ExecutionStateRefreshed(exec_state)
                        } else {
                            BotMessage::BotStopped
                        }
                    },
                ))
            }
            BotMessage::ExecutionStateRefreshed(state) => {
                self.cached_execution_state = state;
                // Also refresh logs
                BotAction::Task(self.load_logs())
            }
            BotMessage::LogsLoaded(lines) => {
                self.log_panel.set_raw_entries(lines);
                BotAction::None
            }
        }
    }

    /// Render the bot view.
    pub fn view(&self) -> Element<BotMessage> {
        // Header with bot info
        let title = text(format!("Bot: {}", &self.info.config.event_slug))
            .size(20)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.6, 1.0)),
            });

        let strategy_info = text(format!("Strategy: {}", &self.info.config.strategy_kind))
            .size(12)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
            });

        let status_badge = if self.is_running {
            text("● Running")
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.3, 0.9, 0.3)),
                })
        } else {
            text("○ Stopped")
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
                })
        };

        let back_button = button(text("← Back"))
            .on_press(BotMessage::BackToList)
            .padding([6, 12]);

        let control_button = if self.is_running {
            button(text("Stop Bot"))
                .on_press(BotMessage::StopBot)
                .padding([6, 12])
                .style(|_theme, _status| iced::widget::button::Style {
                    background: Some(iced::Background::Color(iced::Color::from_rgb(0.6, 0.2, 0.2))),
                    text_color: iced::Color::WHITE,
                    border: iced::Border {
                        radius: 4.0.into(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
        } else {
            button(text("Start Bot"))
                .on_press(BotMessage::StartBot)
                .padding([6, 12])
                .style(|_theme, _status| iced::widget::button::Style {
                    background: Some(iced::Background::Color(iced::Color::from_rgb(0.2, 0.5, 0.3))),
                    text_color: iced::Color::WHITE,
                    border: iced::Border {
                        radius: 4.0.into(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
        };

        let header_left = column![title, strategy_info].spacing(4);
        let header_right = row![status_badge, horizontal_space().width(20), control_button, horizontal_space().width(10), back_button]
            .align_y(iced::Alignment::Center);

        let header = row![header_left, horizontal_space(), header_right]
            .align_y(iced::Alignment::Center)
            .padding([10, 15]);

        // Execution state panel
        let exec_panel = self.execution_panel();

        // Market panel
        let market_panel_view: Element<BotMessage> = self.market_panel.view(&self.cached_market_data);

        // Upper section: Execution panel (left) + Market panel (right)
        let upper_section = row![
            container(exec_panel)
                .width(Length::FillPortion(1))
                .height(Length::Fill),
            container(market_panel_view)
                .width(Length::FillPortion(2))
                .height(Length::Fill),
        ]
        .spacing(10)
        .padding([0, 15]);

        // Log panel at the bottom - map LogPanelMessage to BotMessage
        let log_panel_view = self.log_panel.view().map(|_| BotMessage::Tick);
        let bottom_log_panel = container(log_panel_view)
            .width(Length::Fill)
            .height(Length::Fixed(180.0))
            .padding([0, 15]);

        let content = column![header, upper_section, bottom_log_panel]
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

    /// Render the execution state panel.
    fn execution_panel(&self) -> Element<BotMessage> {
        let state = &self.cached_execution_state;

        let header = text("Execution State")
            .size(16)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        // Balance info
        let balance_section = column![
            self.stat_row("Initial Balance", &format_decimal(state.initial_balance)),
            self.stat_row("Total Spent", &format_decimal(state.total_spent)),
            self.stat_row("Max Spend", &format_decimal(state.max_spend)),
            self.stat_row("Remaining", &format_decimal(state.remaining_spend())),
        ]
        .spacing(4);

        // PnL
        let pnl_color = if state.session_pnl >= Decimal::ZERO {
            iced::Color::from_rgb(0.3, 0.9, 0.3)
        } else {
            iced::Color::from_rgb(0.9, 0.3, 0.3)
        };
        let pnl_text = text(format!("PnL: ${}", format_decimal(state.session_pnl)))
            .size(18)
            .style(move |_theme| text::Style {
                color: Some(pnl_color),
            });

        // Order counts
        let orders_section = column![
            self.stat_row("Pending Orders", &state.pending_orders.len().to_string()),
            self.stat_row("Active Orders", &state.active_orders.len().to_string()),
            self.stat_row("Filled Orders", &state.filled_orders.len().to_string()),
            self.stat_row("Failed Orders", &state.failed_orders.len().to_string()),
        ]
        .spacing(4);

        // Positions
        let positions_header = text("Positions")
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
            });

        let positions_list: Element<BotMessage> = if state.positions.is_empty() {
            text("No positions")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
                .into()
        } else {
            let items: Vec<Element<BotMessage>> = state
                .positions
                .iter()
                .filter(|(_, pos)| pos.shares > Decimal::ZERO && pos.avg_entry_price > Decimal::ZERO)
                .map(|(asset_id, pos)| {
                    let short_id = &asset_id[..asset_id.len().min(8)];
                    text(format!(
                        "{}: {} @ {}",
                        short_id,
                        format_decimal(pos.shares),
                        format_decimal(pos.avg_entry_price)
                    ))
                    .size(11)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
                    })
                    .into()
                })
                .collect();

            if items.is_empty() {
                text("No positions")
                    .size(12)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                    })
                    .into()
            } else {
                scrollable(Column::with_children(items).spacing(2))
                    .height(Length::Fixed(100.0))
                    .into()
            }
        };

        let content = column![
            header,
            iced::widget::vertical_space().height(10),
            pnl_text,
            iced::widget::vertical_space().height(15),
            text("Balance").size(14).style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
            }),
            balance_section,
            iced::widget::vertical_space().height(15),
            text("Orders").size(14).style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
            }),
            orders_section,
            iced::widget::vertical_space().height(15),
            positions_header,
            positions_list,
        ]
        .spacing(5)
        .padding(15);

        container(scrollable(content))
            .width(Length::Fill)
            .height(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.12, 0.12, 0.15,
                ))),
                border: iced::Border {
                    radius: 8.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.2, 0.2, 0.25),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render a stat row.
    fn stat_row(&self, label: &'static str, value: &str) -> Element<BotMessage> {
        let value_owned = value.to_string();
        row![
            text(label)
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                }),
            horizontal_space(),
            text(value_owned)
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
                }),
        ]
        .into()
    }

    /// Subscriptions for background tasks.
    pub fn subscription(&self) -> Subscription<BotMessage> {
        // Periodic tick for UI refresh
        iced::time::every(Duration::from_millis(200)).map(|_| BotMessage::Tick)
    }
}

/// Format a decimal for display.
fn format_decimal(d: Decimal) -> String {
    format!("{:.2}", d)
}
