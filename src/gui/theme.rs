//! Custom theming for the polysteer GUI.

use iced::Theme;

/// Get the application theme.
pub fn app_theme() -> Theme {
    Theme::Dark
}

/// Colors used throughout the application.
pub mod colors {
    use iced::Color;

    pub const BID: Color = Color::from_rgb(0.0, 0.8, 0.8); // Cyan
    pub const ASK: Color = Color::from_rgb(1.0, 0.8, 0.0); // Yellow
    pub const BUY: Color = Color::from_rgb(0.0, 0.8, 0.0); // Green
    pub const SELL: Color = Color::from_rgb(0.8, 0.0, 0.0); // Red
    pub const MUTED: Color = Color::from_rgb(0.5, 0.5, 0.5);
    pub const ACCENT: Color = Color::from_rgb(0.6, 0.4, 0.8); // Purple
    pub const POSITIVE: Color = Color::from_rgb(0.0, 0.7, 0.0);
    pub const NEGATIVE: Color = Color::from_rgb(0.7, 0.0, 0.0);
    pub const NEUTRAL: Color = Color::from_rgb(0.6, 0.6, 0.6);
}
