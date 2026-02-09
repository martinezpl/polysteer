//! Main Iced Application state machine.

use std::path::PathBuf;
use std::sync::Arc;

use iced::{Element, Subscription, Task, Theme};

use crate::bot::BotInfo;
use crate::bot_manager::{create_bot_manager, SharedBotManager};
use crate::core::EventAnnotation;
use crate::gui::theme::app_theme;
use crate::gui::views::bot::{BotAction, BotMessage, BotView};
use crate::gui::views::home::Tab;
use crate::gui::views::{EventView, HomeView};

/// Event metadata for the home view list.
#[derive(Debug, Clone)]
pub struct EventInfo {
    pub slug: String,
    pub path: PathBuf,
    pub annotations: Option<EventAnnotation>,
}

/// Application view state.
pub enum View {
    Home(HomeView),
    Event(EventView),
    Bot(BotView),
}

/// Main application state.
pub struct App {
    view: View,
    /// Shared bot manager for background execution
    bot_manager: SharedBotManager,
}

/// Application messages.
#[derive(Debug, Clone)]
pub enum Message {
    // Home view messages
    Home(HomeMessage),
    // Event view messages
    Event(EventMessage),
    // Bot view messages
    Bot(BotMessage),
}

/// Messages for the home view.
#[derive(Debug, Clone)]
pub enum HomeMessage {
    /// Events were loaded from disk
    EventsLoaded(Vec<EventInfo>),
    /// User typed in the new event slug field
    SlugInputChanged(String),
    /// User clicked create event button
    CreateEvent,
    /// Event creation completed
    EventCreated(Result<EventInfo, String>),
    /// User selected an event to open
    OpenEvent(EventInfo),
    /// User selected a tab
    TabSelected(Tab),
    /// User clicked delete event
    DeleteEvent(String),
    /// Event deletion completed
    EventDeleted(Result<String, String>),
    // Bot-related messages
    /// Bots were loaded from disk
    BotsLoaded(Vec<BotInfo>),
    /// Show the create bot form
    ShowCreateBotForm,
    /// Hide the create bot form
    HideCreateBotForm,
    /// Event selected for bot creation
    BotEventSelected(String),
    /// Strategy selected for bot creation
    BotStrategySelected(String),
    /// Max spend input changed
    BotMaxSpendChanged(String),
    /// Strategy config field changed (field_name, value)
    StrategyConfigChanged(String, String),
    /// User clicked create bot button
    CreateBot,
    /// Bot creation completed
    BotCreated(Result<BotInfo, String>),
    /// User selected a bot to open
    OpenBot(BotInfo),
    /// User clicked delete bot
    DeleteBot(String),
    /// Bot deletion completed
    BotDeleted(Result<String, String>),
    /// Market toggled for bot creation (market_id, is_selected)
    BotMarketToggled(String, bool),
    /// Wallet data loaded successfully
    WalletLoaded(Result<crate::actors::execution::WalletData, String>),
    /// User clicked refresh wallet
    RefreshWallet,
}

/// Messages for the event view.
#[derive(Debug, Clone)]
pub enum EventMessage {
    /// Go back to home view
    BackToHome,
    /// Toggle streaming on/off
    ToggleStreaming,
    /// Stream event received (for live mode)
    StreamEvent(Arc<str>),
    /// Stream connected
    StreamConnected,
    /// Stream disconnected
    StreamDisconnected,
    /// Navigate to previous event (replay mode)
    PrevEvent,
    /// Navigate to next event (replay mode)
    NextEvent,
    /// Jump to specific event index
    JumpToEvent(usize),
    /// Log file content updated
    LogUpdated(Vec<String>),
    /// Market data updated
    MarketDataTick,
    /// Periodic refresh tick
    Tick,
}

impl App {
    /// Create a new application instance.
    pub fn new() -> (Self, Task<Message>) {
        let bot_manager = create_bot_manager();
        let home_view = HomeView::new(bot_manager.clone());
        let task = home_view.load_events();

        (
            Self {
                view: View::Home(home_view),
                bot_manager,
            },
            task.map(Message::Home),
        )
    }

    /// Update application state based on a message.
    pub fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::Home(home_msg) => {
                if let View::Home(ref mut home) = self.view {
                    match home.update(home_msg) {
                        HomeAction::None => Task::none(),
                        HomeAction::Task(task) => task.map(Message::Home),
                        HomeAction::OpenEvent(info) => {
                            let event_view = EventView::new(info);
                            let task = event_view.initialize();
                            self.view = View::Event(event_view);
                            task.map(Message::Event)
                        }
                        HomeAction::OpenBot(info) => {
                            let bot_view = BotView::new(info, self.bot_manager.clone());
                            let task = bot_view.initialize();
                            self.view = View::Bot(bot_view);
                            task.map(Message::Bot)
                        }
                    }
                } else {
                    Task::none()
                }
            }
            Message::Event(event_msg) => {
                if let View::Event(ref mut event) = self.view {
                    match event.update(event_msg) {
                        EventAction::None => Task::none(),
                        EventAction::Task(task) => task.map(Message::Event),
                        EventAction::BackToHome => {
                            let home_view = HomeView::new(self.bot_manager.clone());
                            let task = home_view.load_events();
                            self.view = View::Home(home_view);
                            task.map(Message::Home)
                        }
                    }
                } else {
                    Task::none()
                }
            }
            Message::Bot(bot_msg) => {
                if let View::Bot(ref mut bot) = self.view {
                    match bot.update(bot_msg) {
                        BotAction::None => Task::none(),
                        BotAction::Task(task) => task.map(Message::Bot),
                        BotAction::BackToList => {
                            let home_view = HomeView::with_tab(self.bot_manager.clone(), Tab::Bots);
                            let load_events = home_view.load_events();
                            let load_bots = home_view.load_bots();
                            self.view = View::Home(home_view);
                            Task::batch([
                                load_events.map(Message::Home),
                                load_bots.map(Message::Home),
                            ])
                        }
                    }
                } else {
                    Task::none()
                }
            }
        }
    }

    /// Render the application view.
    pub fn view(&self) -> Element<Message> {
        match &self.view {
            View::Home(home) => home.view().map(Message::Home),
            View::Event(event) => event.view().map(Message::Event),
            View::Bot(bot) => bot.view().map(Message::Bot),
        }
    }

    /// Application subscriptions for background tasks.
    pub fn subscription(&self) -> Subscription<Message> {
        match &self.view {
            View::Home(_) => Subscription::none(),
            View::Event(event) => event.subscription().map(Message::Event),
            View::Bot(bot) => bot.subscription().map(Message::Bot),
        }
    }

    /// Get the application theme.
    pub fn theme(&self) -> Theme {
        app_theme()
    }
}

impl Default for App {
    fn default() -> Self {
        let bot_manager = create_bot_manager();
        Self {
            view: View::Home(HomeView::new(bot_manager.clone())),
            bot_manager,
        }
    }
}

/// Action returned by HomeView::update
pub enum HomeAction {
    None,
    Task(Task<HomeMessage>),
    OpenEvent(EventInfo),
    OpenBot(BotInfo),
}

/// Action returned by EventView::update
pub enum EventAction {
    None,
    Task(Task<EventMessage>),
    BackToHome,
}
