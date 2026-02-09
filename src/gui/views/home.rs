//! Home view: event list and new event form.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use iced::widget::{
    button, checkbox, column, container, horizontal_rule, horizontal_space, pick_list, row, scrollable, text,
    text_input, vertical_space, Column,
};
use iced::{Alignment, Element, Length, Task};
use rust_decimal::Decimal;

use crate::actors::execution::{fetch_wallet_data, WalletData, WalletPosition};
use crate::actors::strategies::{available_strategies, build_strategy, ConfigField, ConfigFieldType};
use crate::bot::{delete_bot, load_bots, BotConfig, BotInfo};
use crate::bot_manager::SharedBotManager;
use crate::core::{EventAnnotation, MarketAnnotation};
use crate::event::{create_event, delete_event};
use crate::gui::app::{HomeAction, HomeMessage, EventInfo};

/// Tab selection for the home view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Tab {
    #[default]
    Events,
    Bots,
    Wallet,
}

/// Home view state.
pub struct HomeView {
    active_tab: Tab,
    // Events tab state
    events: Vec<EventInfo>,
    slug_input: String,
    is_creating: bool,
    error_message: Option<String>,
    // Bots tab state
    bots: Vec<BotInfo>,
    show_create_bot_form: bool,
    selected_event_slug: Option<String>,
    selected_strategy: Option<String>,
    max_spend_input: String,
    is_creating_bot: bool,
    bot_error_message: Option<String>,
    /// Strategy config field values (field_name -> value as string)
    strategy_config_values: HashMap<String, String>,
    /// Current strategy's config schema
    strategy_config_schema: Vec<ConfigField>,
    /// Available markets from the selected event (for bot creation)
    available_markets: Vec<MarketAnnotation>,
    /// Selected market IDs for bot creation
    selected_market_ids: HashSet<String>,
    // Shared bot manager for status updates
    bot_manager: SharedBotManager,
    // Wallet tab state
    wallet_data: Option<WalletData>,
    wallet_loading: bool,
    wallet_error: Option<String>,
}

impl HomeView {
    /// Create a new home view.
    pub fn new(bot_manager: SharedBotManager) -> Self {
        Self::with_tab(bot_manager, Tab::default())
    }

    /// Create a new home view with a specific initial tab.
    pub fn with_tab(bot_manager: SharedBotManager, tab: Tab) -> Self {
        // Get default config schema for sabr_arb (default strategy)
        let default_strategy = build_strategy("sabr_arb", None);
        let schema = default_strategy.config_schema().unwrap_or_default();
        let mut config_values = HashMap::new();
        
        // Initialize config values with defaults
        for field in &schema {
            let default_val = match &field.field_type {
                ConfigFieldType::Decimal { default } => default.to_string(),
                ConfigFieldType::Integer { default } => default.to_string(),
            };
            config_values.insert(field.name.to_string(), default_val);
        }

        Self {
            active_tab: tab,
            events: Vec::new(),
            slug_input: String::new(),
            is_creating: false,
            error_message: None,
            bots: Vec::new(),
            show_create_bot_form: false,
            selected_event_slug: None,
            selected_strategy: Some("sabr_arb".to_string()),
            max_spend_input: "100".to_string(),
            is_creating_bot: false,
            bot_error_message: None,
            strategy_config_values: config_values,
            strategy_config_schema: schema,
            available_markets: Vec::new(),
            selected_market_ids: HashSet::new(),
            bot_manager,
            wallet_data: None,
            wallet_loading: false,
            wallet_error: None,
        }
    }

    /// Load bots from disk and update their status from bot_manager.
    pub fn load_bots(&self) -> Task<HomeMessage> {
        let bot_manager = self.bot_manager.clone();
        Task::perform(
            async move {
                let mut bots = load_bots().unwrap_or_default();
                // Update status from running bots
                let manager = bot_manager.read().await;
                manager.update_bot_infos(&mut bots).await;
                bots
            },
            HomeMessage::BotsLoaded,
        )
    }

    /// Load wallet data (balance + positions) from Polymarket API.
    pub fn load_wallet(&self) -> Task<HomeMessage> {
        Task::perform(
            async { fetch_wallet_data(false).await },
            HomeMessage::WalletLoaded,
        )
    }

    /// Load events from the events directory.
    pub fn load_events(&self) -> Task<HomeMessage> {
        Task::perform(
            async {
                let events_dir = PathBuf::from("appdata/events");
                let mut events = Vec::new();

                if let Ok(entries) = std::fs::read_dir(&events_dir) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if path.is_dir() {
                            let slug = path
                                .file_name()
                                .and_then(|n| n.to_str())
                                .unwrap_or("")
                                .to_string();

                            // Try to load annotations
                            let annotations_path = path.join("annotations.json");
                            let annotations = if annotations_path.exists() {
                                std::fs::read_to_string(&annotations_path)
                                    .ok()
                                    .and_then(|s| serde_json::from_str::<EventAnnotation>(&s).ok())
                            } else {
                                None
                            };

                            events.push(EventInfo {
                                slug,
                                path,
                                annotations,
                            });
                        }
                    }
                }

                // Sort by slug
                events.sort_by(|a, b| a.slug.cmp(&b.slug));
                events
            },
            HomeMessage::EventsLoaded,
        )
    }

    /// Update view state based on a message.
    pub fn update(&mut self, message: HomeMessage) -> HomeAction {
        match message {
            HomeMessage::EventsLoaded(events) => {
                self.events = events;
                HomeAction::None
            }
            HomeMessage::SlugInputChanged(slug) => {
                self.slug_input = slug;
                self.error_message = None;
                HomeAction::None
            }
            HomeMessage::CreateEvent => {
                if self.slug_input.trim().is_empty() {
                    self.error_message = Some("Please enter a slug".to_string());
                    return HomeAction::None;
                }

                self.is_creating = true;
                self.error_message = None;
                let slug = self.slug_input.clone();

                HomeAction::Task(Task::perform(
                    async move {
                        match create_event(&slug).await {
                            Ok((path, annotations)) => Ok(EventInfo {
                                slug,
                                path,
                                annotations: Some(annotations),
                            }),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    HomeMessage::EventCreated,
                ))
            }
            HomeMessage::EventCreated(result) => {
                self.is_creating = false;
                match result {
                    Ok(info) => {
                        self.slug_input.clear();
                        self.events.push(info.clone());
                        self.events.sort_by(|a, b| a.slug.cmp(&b.slug));
                        // Optionally open the event immediately
                        HomeAction::OpenEvent(info)
                    }
                    Err(e) => {
                        self.error_message = Some(e);
                        HomeAction::None
                    }
                }
            }
            HomeMessage::OpenEvent(info) => HomeAction::OpenEvent(info),
            HomeMessage::TabSelected(tab) => {
                self.active_tab = tab;
                // Load bots when switching to Bots tab
                if tab == Tab::Bots {
                    return HomeAction::Task(self.load_bots());
                }
                // Load wallet when switching to Wallet tab
                if tab == Tab::Wallet {
                    self.wallet_loading = true;
                    self.wallet_error = None;
                    return HomeAction::Task(self.load_wallet());
                }
                HomeAction::None
            }
            // Bot-related messages
            HomeMessage::BotsLoaded(bots) => {
                self.bots = bots;
                HomeAction::None
            }
            HomeMessage::ShowCreateBotForm => {
                self.show_create_bot_form = true;
                self.bot_error_message = None;
                // Default to first event if available and load its markets
                if self.selected_event_slug.is_none() && !self.events.is_empty() {
                    let first_event = &self.events[0];
                    self.selected_event_slug = Some(first_event.slug.clone());
                    // Load markets from the first event
                    if let Some(ref annotations) = first_event.annotations {
                        self.available_markets = annotations.markets.clone();
                        self.selected_market_ids = annotations.markets.iter().map(|m| m.id.clone()).collect();
                    } else {
                        self.available_markets.clear();
                        self.selected_market_ids.clear();
                    }
                }
                HomeAction::None
            }
            HomeMessage::HideCreateBotForm => {
                self.show_create_bot_form = false;
                self.bot_error_message = None;
                // Clear market selection state
                self.available_markets.clear();
                self.selected_market_ids.clear();
                HomeAction::None
            }
            HomeMessage::BotEventSelected(slug) => {
                self.selected_event_slug = Some(slug.clone());
                // Find the event and load its markets
                if let Some(event) = self.events.iter().find(|e| e.slug == slug) {
                    if let Some(ref annotations) = event.annotations {
                        self.available_markets = annotations.markets.clone();
                        // Default all markets to selected
                        self.selected_market_ids = annotations.markets.iter().map(|m| m.id.clone()).collect();
                    } else {
                        self.available_markets.clear();
                        self.selected_market_ids.clear();
                    }
                } else {
                    self.available_markets.clear();
                    self.selected_market_ids.clear();
                }
                HomeAction::None
            }
            HomeMessage::BotMarketToggled(market_id, is_selected) => {
                if is_selected {
                    self.selected_market_ids.insert(market_id);
                } else {
                    self.selected_market_ids.remove(&market_id);
                }
                HomeAction::None
            }
            HomeMessage::BotStrategySelected(strategy) => {
                self.selected_strategy = Some(strategy.clone());
                
                // Load config schema for selected strategy
                let strat = build_strategy(&strategy, None);
                self.strategy_config_schema = strat.config_schema().unwrap_or_default();
                
                // Reset config values to defaults
                self.strategy_config_values.clear();
                for field in &self.strategy_config_schema {
                    let default_val = match &field.field_type {
                        ConfigFieldType::Decimal { default } => default.to_string(),
                        ConfigFieldType::Integer { default } => default.to_string(),
                    };
                    self.strategy_config_values.insert(field.name.to_string(), default_val);
                }
                
                HomeAction::None
            }
            HomeMessage::BotMaxSpendChanged(value) => {
                self.max_spend_input = value;
                HomeAction::None
            }
            HomeMessage::StrategyConfigChanged(field_name, value) => {
                self.strategy_config_values.insert(field_name, value);
                HomeAction::None
            }
            HomeMessage::CreateBot => {
                let event_slug = match &self.selected_event_slug {
                    Some(s) => s.clone(),
                    None => {
                        self.bot_error_message = Some("Please select an event".to_string());
                        return HomeAction::None;
                    }
                };
                let strategy_kind = match &self.selected_strategy {
                    Some(s) => s.clone(),
                    None => {
                        self.bot_error_message = Some("Please select a strategy".to_string());
                        return HomeAction::None;
                    }
                };
                let max_spend: Decimal = match self.max_spend_input.parse() {
                    Ok(v) => v,
                    Err(_) => {
                        self.bot_error_message = Some("Invalid max spend value".to_string());
                        return HomeAction::None;
                    }
                };

                // Validate at least one market is selected
                if self.selected_market_ids.is_empty() {
                    self.bot_error_message = Some("Please select at least one market".to_string());
                    return HomeAction::None;
                }

                // Build strategy config JSON from form values
                let mut strategy_config = serde_json::Map::new();
                for field in &self.strategy_config_schema {
                    if let Some(val_str) = self.strategy_config_values.get(field.name) {
                        let json_val = match &field.field_type {
                            ConfigFieldType::Decimal { .. } => {
                                if let Ok(d) = val_str.parse::<Decimal>() {
                                    serde_json::json!(d.to_string())
                                } else {
                                    continue;
                                }
                            }
                            ConfigFieldType::Integer { .. } => {
                                if let Ok(i) = val_str.parse::<i64>() {
                                    serde_json::json!(i)
                                } else {
                                    continue;
                                }
                            }
                        };
                        strategy_config.insert(field.name.to_string(), json_val);
                    }
                }

                self.is_creating_bot = true;
                self.bot_error_message = None;

                // Collect selected market IDs
                let selected_markets: Vec<String> = self.selected_market_ids.iter().cloned().collect();

                let config = BotConfig::new(
                    event_slug,
                    strategy_kind,
                    serde_json::Value::Object(strategy_config),
                    max_spend,
                    Some(selected_markets),
                );

                HomeAction::Task(Task::perform(
                    async move {
                        crate::bot::create_bot(config)
                    },
                    |result| match result {
                        Ok((path, config)) => HomeMessage::BotCreated(Ok(BotInfo {
                            config,
                            status: Default::default(),
                            path,
                        })),
                        Err(e) => HomeMessage::BotCreated(Err(e.to_string())),
                    },
                ))
            }
            HomeMessage::BotCreated(result) => {
                self.is_creating_bot = false;
                match result {
                    Ok(info) => {
                        self.show_create_bot_form = false;
                        // Open the bot immediately
                        HomeAction::OpenBot(info)
                    }
                    Err(e) => {
                        self.bot_error_message = Some(e);
                        HomeAction::None
                    }
                }
            }
            HomeMessage::OpenBot(info) => HomeAction::OpenBot(info),
            HomeMessage::WalletLoaded(result) => {
                self.wallet_loading = false;
                match result {
                    Ok(data) => {
                        self.wallet_data = Some(data);
                        self.wallet_error = None;
                    }
                    Err(e) => {
                        self.wallet_error = Some(e);
                        self.wallet_data = None;
                    }
                }
                HomeAction::None
            }
            HomeMessage::RefreshWallet => {
                self.wallet_loading = true;
                self.wallet_error = None;
                HomeAction::Task(self.load_wallet())
            }
            HomeMessage::DeleteEvent(slug) => {
                let slug_clone = slug.clone();
                HomeAction::Task(Task::perform(
                    async move {
                        match delete_event(&slug_clone) {
                            Ok(()) => Ok(slug_clone),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    HomeMessage::EventDeleted,
                ))
            }
            HomeMessage::EventDeleted(result) => {
                match result {
                    Ok(slug) => {
                        self.events.retain(|e| e.slug != slug);
                    }
                    Err(e) => {
                        self.error_message = Some(e);
                    }
                }
                HomeAction::None
            }
            HomeMessage::DeleteBot(bot_id) => {
                let id_clone = bot_id.clone();
                HomeAction::Task(Task::perform(
                    async move {
                        match delete_bot(&id_clone) {
                            Ok(()) => Ok(id_clone),
                            Err(e) => Err(e.to_string()),
                        }
                    },
                    HomeMessage::BotDeleted,
                ))
            }
            HomeMessage::BotDeleted(result) => {
                match result {
                    Ok(id) => {
                        self.bots.retain(|b| b.config.id != id);
                    }
                    Err(e) => {
                        self.bot_error_message = Some(e);
                    }
                }
                HomeAction::None
            }
        }
    }

    /// Render the home view.
    pub fn view(&self) -> Element<HomeMessage> {
        let title = text("polysteer")
            .size(32)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.6, 1.0)),
            });

        let subtitle = text("Market Data Terminal")
            .size(16)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });

        // Tab bar
        let tab_bar = self.tab_bar();

        // Tab content
        let tab_content: Element<HomeMessage> = match self.active_tab {
            Tab::Events => self.event_tab_content(),
            Tab::Bots => self.bots_tab_content(),
            Tab::Wallet => self.wallet_tab_content(),
        };

        let content = column![
            title,
            subtitle,
            vertical_space().height(20),
            tab_bar,
            vertical_space().height(20),
            tab_content,
        ]
        .spacing(5)
        .padding(30)
        .width(Length::Fill);

        container(content)
            .width(Length::Fill)
            .height(Length::Fill)
            .into()
    }

    /// Render the tab bar.
    fn tab_bar(&self) -> Element<HomeMessage> {
        let event_tab = self.tab_button("Events", Tab::Events);
        let bots_tab = self.tab_button("Bots", Tab::Bots);
        let wallet_tab = self.tab_button("Wallet", Tab::Wallet);

        row![event_tab, bots_tab, wallet_tab]
            .spacing(4)
            .into()
    }

    /// Render a tab button.
    fn tab_button(&self, label: &'static str, tab: Tab) -> Element<HomeMessage> {
        let is_active = self.active_tab == tab;

        let btn = button(text(label).size(14))
            .on_press(HomeMessage::TabSelected(tab))
            .padding([8, 20]);

        if is_active {
            btn.style(|_theme, _status| button::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.3, 0.25, 0.4,
                ))),
                text_color: iced::Color::from_rgb(0.9, 0.8, 1.0),
                border: iced::Border {
                    radius: 6.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.5, 0.4, 0.6),
                },
                ..Default::default()
            })
            .into()
        } else {
            btn.style(|_theme, _status| button::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.15, 0.15, 0.18,
                ))),
                text_color: iced::Color::from_rgb(0.6, 0.6, 0.6),
                border: iced::Border {
                    radius: 6.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.25, 0.25, 0.3),
                },
                ..Default::default()
            })
            .into()
        }
    }

    /// Render the Event tab content.
    fn event_tab_content(&self) -> Element<HomeMessage> {
        // New event form
        let slug_input = text_input("Enter event slug...", &self.slug_input)
            .on_input(HomeMessage::SlugInputChanged)
            .on_submit(HomeMessage::CreateEvent)
            .padding(10)
            .width(Length::Fixed(300.0));

        let create_button = if self.is_creating {
            button(text("Creating...")).padding([8, 16])
        } else {
            button(text("Create Event"))
                .on_press(HomeMessage::CreateEvent)
                .padding([8, 16])
        };

        let form_row = row![slug_input, horizontal_space().width(10), create_button]
            .align_y(Alignment::Center);

        let error_text = if let Some(ref err) = self.error_message {
            text(err)
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(1.0, 0.4, 0.4)),
                })
        } else {
            text("")
        };

        // Event list
        let events_header = text("Events")
            .size(20)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        let events_list: Element<HomeMessage> = if self.events.is_empty() {
            text("No events found. Create one above!")
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
                .into()
        } else {
            let items: Vec<Element<HomeMessage>> = self
                .events
                .iter()
                .map(|event| self.event_card(event))
                .collect();

            scrollable(Column::with_children(items).spacing(8))
                .height(Length::Fill)
                .into()
        };

        column![
            form_row,
            error_text,
            vertical_space().height(20),
            horizontal_rule(1),
            vertical_space().height(15),
            events_header,
            vertical_space().height(10),
            events_list,
        ]
        .spacing(5)
        .width(Length::Fill)
        .height(Length::Fill)
        .into()
    }

    /// Render the Wallet tab content.
    fn wallet_tab_content(&self) -> Element<HomeMessage> {
        let token_lookup = self.build_token_lookup();

        if self.wallet_loading {
            let loading_text = text("Loading wallet data...")
                .size(16)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
                });
            return column![vertical_space().height(40), loading_text]
                .spacing(10)
                .width(Length::Fill)
                .height(Length::Fill)
                .into();
        }

        if let Some(ref err) = self.wallet_error {
            let error_text = text(err)
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(1.0, 0.4, 0.4)),
                });
            let refresh_btn = button(text("Retry"))
                .on_press(HomeMessage::RefreshWallet)
                .padding([8, 16]);
            return column![
                vertical_space().height(20),
                error_text,
                vertical_space().height(10),
                refresh_btn,
            ]
            .spacing(5)
            .width(Length::Fill)
            .into();
        }

        let balance_value: Element<HomeMessage> = if let Some(ref data) = self.wallet_data {
            text(format!("${:.2} USDC", data.balance))
                .size(28)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.3, 0.9, 0.5)),
                })
                .into()
        } else {
            text("—").size(28).into()
        };

        let positions_header = text("Open Positions")
            .size(20)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        let positions_list: Element<HomeMessage> = if let Some(ref data) = self.wallet_data {
            if data.positions.is_empty() {
                text("No open positions")
                    .size(14)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                    })
                    .into()
            } else {
                let items: Vec<Element<HomeMessage>> = data
                    .positions
                    .iter()
                    .map(|pos| self.wallet_position_card(pos, &token_lookup))
                    .collect();
                scrollable(Column::with_children(items).spacing(8))
                    .height(Length::Fill)
                    .into()
            }
        } else {
            text("—").into()
        };

        column![
            row![
                text("Wallet Balance").size(18).style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
                }),
                horizontal_space(),
                button(text("Refresh"))
                    .on_press(HomeMessage::RefreshWallet)
                    .padding([8, 16])
                    .style(|_theme, _status| button::Style {
                        background: Some(iced::Background::Color(iced::Color::from_rgb(
                            0.25, 0.4, 0.5,
                        ))),
                        text_color: iced::Color::WHITE,
                        border: iced::Border {
                            radius: 6.0.into(),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
            ]
            .align_y(Alignment::Center),
            balance_value,
            vertical_space().height(20),
            horizontal_rule(1),
            vertical_space().height(15),
            positions_header,
            vertical_space().height(10),
            positions_list,
        ]
        .spacing(5)
        .width(Length::Fill)
        .height(Length::Fill)
        .into()
    }

    /// Build token_id -> (question, outcome) lookup from local event annotations.
    fn build_token_lookup(&self) -> HashMap<String, (String, String)> {
        let mut lookup = HashMap::new();
        for event in &self.events {
            if let Some(ref ann) = event.annotations {
                for market in &ann.markets {
                    for asset in &market.assets {
                        let label = if market.question.len() > 50 {
                            format!("{}...", &market.question[..50])
                        } else {
                            market.question.clone()
                        };
                        lookup.insert(asset.id.clone(), (label, asset.outcome.clone()));
                    }
                }
            }
        }
        lookup
    }

    /// Render a single wallet position card.
    fn wallet_position_card(
        &self,
        pos: &WalletPosition,
        token_lookup: &HashMap<String, (String, String)>,
    ) -> Element<HomeMessage> {
        use rust_decimal::Decimal;
        let title = pos
            .title
            .clone()
            .or_else(|| token_lookup.get(&pos.asset).map(|(q, _)| q.clone()))
            .unwrap_or_else(|| format!("{}...", &pos.asset[..pos.asset.len().min(12)]));
        let outcome = pos
            .outcome
            .clone()
            .or_else(|| token_lookup.get(&pos.asset).map(|(_, o)| o.clone()))
            .unwrap_or_else(|| "?".to_string());
        let shares = Decimal::try_from(pos.size).unwrap_or(Decimal::ZERO);
        let avg_price = Decimal::try_from(pos.avg_price).unwrap_or(Decimal::ZERO);
        let current_val = Decimal::try_from(pos.current_value).unwrap_or(Decimal::ZERO);
        let initial_val = Decimal::try_from(pos.initial_value).unwrap_or(Decimal::ZERO);
        let unrealized = current_val - initial_val;

        let unrealized_color = if unrealized >= Decimal::ZERO {
            iced::Color::from_rgb(0.3, 0.9, 0.3)
        } else {
            iced::Color::from_rgb(0.9, 0.3, 0.3)
        };

        let title_text = text(format!("{} - {}", title, outcome))
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.9, 0.9, 0.9)),
            });
        let details = text(format!(
            "{:.2} shares @ ${:.2}  |  Value: ${:.2}",
            shares,
            avg_price,
            current_val
        ))
        .size(12)
        .style(|_theme| text::Style {
            color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
        });
        let pnl_text = text(format!("Unrealized: ${:.2}", unrealized))
            .size(12)
            .style(move |_theme| text::Style {
                color: Some(unrealized_color),
            });

        let content = column![title_text, details, pnl_text].spacing(4);

        container(content)
            .padding(15)
            .width(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.15, 0.15, 0.18,
                ))),
                border: iced::Border {
                    radius: 8.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.25, 0.25, 0.3),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render the Bots tab content.
    fn bots_tab_content(&self) -> Element<HomeMessage> {
        // Create Bot button or form
        let create_section: Element<HomeMessage> = if self.show_create_bot_form {
            self.create_bot_form()
        } else {
            let create_button = button(text("+ Create Bot"))
                .on_press(HomeMessage::ShowCreateBotForm)
                .padding([10, 20])
                .style(|_theme, _status| button::Style {
                    background: Some(iced::Background::Color(iced::Color::from_rgb(
                        0.2, 0.5, 0.3,
                    ))),
                    text_color: iced::Color::WHITE,
                    border: iced::Border {
                        radius: 6.0.into(),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            create_button.into()
        };

        // Bot list
        let bots_header = text("Bots")
            .size(20)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        let bots_list: Element<HomeMessage> = if self.bots.is_empty() {
            text("No bots found. Create one above!")
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
                .into()
        } else {
            let items: Vec<Element<HomeMessage>> = self
                .bots
                .iter()
                .map(|bot| self.bot_card(bot))
                .collect();

            scrollable(Column::with_children(items).spacing(8))
                .height(Length::Fill)
                .into()
        };

        column![
            create_section,
            vertical_space().height(20),
            horizontal_rule(1),
            vertical_space().height(15),
            bots_header,
            vertical_space().height(10),
            bots_list,
        ]
        .spacing(5)
        .width(Length::Fill)
        .height(Length::Fill)
        .into()
    }

    /// Render the create bot form.
    fn create_bot_form(&self) -> Element<HomeMessage> {
        let form_header = text("Create New Bot")
            .size(18)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.8, 0.8, 0.8)),
            });

        // Event selector
        let event_label = text("Event:")
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });
        let event_slugs: Vec<String> = self.events.iter().map(|e| e.slug.clone()).collect();
        let event_picker = pick_list(
            event_slugs,
            self.selected_event_slug.clone(),
            HomeMessage::BotEventSelected,
        )
        .placeholder("Select event...")
        .padding(8)
        .width(Length::Fixed(250.0));

        // Market selection
        let markets_label = text("Markets:")
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });

        let market_checkboxes: Vec<Element<HomeMessage>> = self.available_markets.iter().map(|market| {
            let market_id = market.id.clone();
            let is_selected = self.selected_market_ids.contains(&market.id);
            let label = if market.question.len() > 40 {
                format!("{}...", &market.question[..40])
            } else {
                market.question.clone()
            };
            
            checkbox(label, is_selected)
                .on_toggle(move |checked| HomeMessage::BotMarketToggled(market_id.clone(), checked))
                .text_size(12)
                .into()
        }).collect();

        let markets_section: Element<HomeMessage> = if market_checkboxes.is_empty() {
            text("Select an event to see available markets")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
                .into()
        } else {
            let selected_count = self.selected_market_ids.len();
            let total_count = self.available_markets.len();
            let count_label = text(format!("{}/{} selected", selected_count, total_count))
                .size(11)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                });
            
            column![
                count_label,
                vertical_space().height(5),
                scrollable(Column::with_children(market_checkboxes).spacing(4))
                    .height(Length::Fixed(120.0))
            ]
            .spacing(2)
            .into()
        };

        // Strategy selector
        let strategy_label = text("Strategy:")
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });
        let strategy_kinds: Vec<String> = available_strategies()
            .iter()
            .map(|s| s.kind.to_string())
            .collect();
        let strategy_picker = pick_list(
            strategy_kinds,
            self.selected_strategy.clone(),
            HomeMessage::BotStrategySelected,
        )
        .placeholder("Select strategy...")
        .padding(8)
        .width(Length::Fixed(250.0));

        // Max spend input
        let max_spend_label = text("Max Spend (USDC):")
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });
        let max_spend_input = text_input("100", &self.max_spend_input)
            .on_input(HomeMessage::BotMaxSpendChanged)
            .padding(8)
            .width(Length::Fixed(150.0));

        // Strategy config fields
        let config_fields: Vec<Element<HomeMessage>> = self.strategy_config_schema.iter().map(|field| {
            let field_name = field.name.to_string();
            let current_val = self.strategy_config_values.get(field.name).cloned().unwrap_or_default();
            
            let label = text(format!("{}:", field.label))
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                });
            
            let input = text_input("", &current_val)
                .on_input(move |v| HomeMessage::StrategyConfigChanged(field_name.clone(), v))
                .padding(6)
                .width(Length::Fixed(120.0));
            
            row![label, horizontal_space().width(10), input]
                .align_y(Alignment::Center)
                .into()
        }).collect();
        
        let config_section: Element<HomeMessage> = if config_fields.is_empty() {
            text("").into()
        } else {
            let config_header = text("Strategy Config:")
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
                });
            column![
                config_header,
                vertical_space().height(5),
                Column::with_children(config_fields).spacing(4),
            ].into()
        };

        // Error message
        let error_text: Element<HomeMessage> = if let Some(ref err) = self.bot_error_message {
            text(err)
                .size(14)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(1.0, 0.4, 0.4)),
                })
                .into()
        } else {
            text("").into()
        };

        // Buttons
        let create_button = if self.is_creating_bot {
            button(text("Creating...").size(14)).padding([8, 16])
        } else {
            button(text("Create").size(14))
                .on_press(HomeMessage::CreateBot)
                .padding([8, 16])
                .style(|_theme, _status| button::Style {
                    background: Some(iced::Background::Color(iced::Color::from_rgb(
                        0.2, 0.5, 0.3,
                    ))),
                    text_color: iced::Color::WHITE,
                    border: iced::Border {
                        radius: 4.0.into(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
        };
        let cancel_button = button(text("Cancel").size(14))
            .on_press(HomeMessage::HideCreateBotForm)
            .padding([8, 16])
            .style(|_theme, _status| button::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.3, 0.3, 0.35,
                ))),
                text_color: iced::Color::WHITE,
                border: iced::Border {
                    radius: 4.0.into(),
                    ..Default::default()
                },
                ..Default::default()
            });

        let button_row = row![create_button, horizontal_space().width(10), cancel_button];

        let form_content = column![
            form_header,
            vertical_space().height(15),
            event_label,
            event_picker,
            vertical_space().height(10),
            markets_label,
            markets_section,
            vertical_space().height(10),
            strategy_label,
            strategy_picker,
            vertical_space().height(10),
            max_spend_label,
            max_spend_input,
            vertical_space().height(10),
            config_section,
            vertical_space().height(10),
            error_text,
            vertical_space().height(15),
            button_row,
        ]
        .spacing(5);

        container(scrollable(form_content))
            .padding(20)
            .width(Length::Fixed(400.0))
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.12, 0.12, 0.15,
                ))),
                border: iced::Border {
                    radius: 8.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.25, 0.25, 0.3),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render a bot card.
    fn bot_card(&self, bot: &BotInfo) -> Element<HomeMessage> {
        let bot_id_short = &bot.config.id[..bot.config.id.len().min(8)];
        let title = text(format!("{} - {}", bot.config.event_slug, bot_id_short))
            .size(16);

        let strategy_text = text(format!("Strategy: {}", bot.config.strategy_kind))
            .size(12)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });

        let status_text = if bot.status.is_active {
            text("● Running")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.3, 0.9, 0.3)),
                })
        } else {
            text("○ Stopped")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
        };

        let pnl_color = if bot.status.pnl >= Decimal::ZERO {
            iced::Color::from_rgb(0.3, 0.9, 0.3)
        } else {
            iced::Color::from_rgb(0.9, 0.3, 0.3)
        };
        let pnl_text = text(format!("PnL: ${:.2}", bot.status.pnl))
            .size(12)
            .style(move |_theme| text::Style {
                color: Some(pnl_color),
            });

        let duration_text = if let Some(started) = bot.status.started_at {
            let duration = chrono::Utc::now() - started;
            text(format!("Duration: {}m", duration.num_minutes()))
                .size(11)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
        } else {
            text("")
        };

        let open_button = button(text("Open"))
            .on_press(HomeMessage::OpenBot(bot.clone()))
            .padding([6, 12]);

        let bot_id_for_delete = bot.config.id.clone();
        let delete_button = button(text("🗑"))
            .on_press(HomeMessage::DeleteBot(bot_id_for_delete))
            .padding([6, 10])
            .style(|_theme, _status| button::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(0.4, 0.15, 0.15))),
                text_color: iced::Color::from_rgb(1.0, 0.5, 0.5),
                border: iced::Border {
                    radius: 4.0.into(),
                    ..Default::default()
                },
                ..Default::default()
            });

        let info_col = column![status_text, pnl_text, duration_text].spacing(2);
        let left_col = column![title, strategy_text].spacing(4);
        let button_row = row![open_button, horizontal_space().width(8), delete_button].align_y(Alignment::Center);
        let right_col = column![info_col, button_row].spacing(8).align_x(iced::Alignment::End);

        let card_content = row![left_col, horizontal_space(), right_col].align_y(Alignment::Center);

        container(card_content)
            .padding(15)
            .width(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.15, 0.15, 0.18,
                ))),
                border: iced::Border {
                    radius: 8.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.25, 0.25, 0.3),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render an event card.
    fn event_card(&self, event: &EventInfo) -> Element<HomeMessage> {
        let slug_text = text(event.slug.clone()).size(16);

        let info_text = if let Some(ref ann) = event.annotations {
            let market_count = ann.markets.len();
            text(format!("{} markets", market_count))
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
                })
        } else {
            text("No annotations")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
        };

        let description = if let Some(ref ann) = event.annotations {
            text(ann.description.clone())
                .size(11)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                })
        } else {
            text("")
        };

        let open_button = button(text("Open"))
            .on_press(HomeMessage::OpenEvent(event.clone()))
            .padding([6, 12]);

        let slug_for_delete = event.slug.clone();
        let delete_button = button(text("🗑"))
            .on_press(HomeMessage::DeleteEvent(slug_for_delete))
            .padding([6, 10])
            .style(|_theme, _status| button::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(0.4, 0.15, 0.15))),
                text_color: iced::Color::from_rgb(1.0, 0.5, 0.5),
                border: iced::Border {
                    radius: 4.0.into(),
                    ..Default::default()
                },
                ..Default::default()
            });

        let left_col = column![slug_text, info_text, description].spacing(2);
        let button_row = row![open_button, horizontal_space().width(8), delete_button].align_y(Alignment::Center);

        let card_content = row![left_col, horizontal_space(), button_row].align_y(Alignment::Center);

        container(card_content)
            .padding(15)
            .width(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.15, 0.15, 0.18,
                ))),
                border: iced::Border {
                    radius: 8.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.25, 0.25, 0.3),
                },
                ..Default::default()
            })
            .into()
    }
}
