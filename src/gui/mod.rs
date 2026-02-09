//! Iced-based GUI for polysteer.
//!
//! Provides a graphical interface for:
//! - Listing and creating events
//! - Live market data visualization
//! - Stream control and event replay

pub mod app;
pub mod theme;
pub mod views;
pub mod widgets;

pub use app::App;
