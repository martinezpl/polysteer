//! polysteer GUI - Iced-based graphical interface for market data visualization.

use iced::Size;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

use polysteer::gui::App;

fn main() -> iced::Result {
    // Initialize environment
    dotenv::dotenv().ok();

    // Initialize tracing subscriber for logging
    // Use RUST_LOG env var to control log levels, e.g.:
    //   RUST_LOG=debug                    - all debug logs
    //   RUST_LOG=sabr_arb=debug           - just strategy logs
    //   RUST_LOG=info,sabr_arb=debug      - info default, debug for strategy
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            // Default: info level, but debug for strategy
            "info,sabr_arb=debug".into()
        }))
        .with(tracing_subscriber::fmt::layer())
        .init();

    iced::application("polysteer", App::update, App::view)
        .subscription(App::subscription)
        .theme(App::theme)
        .window_size(Size::new(1400.0, 900.0))
        .run_with(App::new)
}
