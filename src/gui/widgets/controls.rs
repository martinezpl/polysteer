//! Controls widget for streaming toggle and event navigation.

use iced::widget::{button, container, horizontal_space, row, slider, text};
use iced::{Alignment, Element, Length};

/// Controls widget state.
pub struct Controls {
    is_streaming: bool,
    current_event: usize,
    total_events: usize,
}

/// Messages from the controls widget.
#[derive(Debug, Clone)]
pub enum ControlsMessage {
    ToggleStream,
    PrevEvent,
    NextEvent,
    JumpToEvent(usize),
    BackToHome,
}

impl Controls {
    /// Create new controls.
    pub fn new() -> Self {
        Self {
            is_streaming: false,
            current_event: 0,
            total_events: 0,
        }
    }

    /// Set streaming state.
    pub fn set_streaming(&mut self, streaming: bool) {
        self.is_streaming = streaming;
    }

    /// Get streaming state.
    pub fn is_streaming(&self) -> bool {
        self.is_streaming
    }

    /// Update event position.
    pub fn set_event_position(&mut self, current: usize, total: usize) {
        self.current_event = current;
        self.total_events = total;
    }

    /// Get current event index.
    pub fn current_event(&self) -> usize {
        self.current_event
    }

    /// Render the controls bar.
    pub fn view(&self) -> Element<ControlsMessage> {
        // Back button
        let back_btn = button(
            text("← Back")
                .size(12)
                .style(|_theme| text::Style {
                    color: Some(iced::Color::from_rgb(0.7, 0.7, 0.7)),
                }),
        )
        .on_press(ControlsMessage::BackToHome)
        .padding([6, 12])
        .style(|_theme, _status| button::Style {
            background: Some(iced::Background::Color(iced::Color::from_rgb(
                0.2, 0.2, 0.25,
            ))),
            border: iced::Border {
                radius: 4.0.into(),
                width: 1.0,
                color: iced::Color::from_rgb(0.3, 0.3, 0.35),
            },
            text_color: iced::Color::from_rgb(0.7, 0.7, 0.7),
            ..Default::default()
        });

        // Navigation controls (only enabled when not streaming)
        let nav_controls = if !self.is_streaming && self.total_events > 0 {
            let prev_btn = button(text("◀ Prev").size(11))
                .on_press_maybe(if self.current_event > 0 {
                    Some(ControlsMessage::PrevEvent)
                } else {
                    None
                })
                .padding([6, 12]);

            let next_btn = button(text("Next ▶").size(11))
                .on_press_maybe(if self.current_event < self.total_events.saturating_sub(1) {
                    Some(ControlsMessage::NextEvent)
                } else {
                    None
                })
                .padding([6, 12]);

            let position_text = text(format!(
                "{} / {}",
                self.current_event + 1,
                self.total_events
            ))
            .size(11)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.6, 0.6, 0.6)),
            });

            // Slider for jumping to events
            let max_event = self.total_events.saturating_sub(1) as f32;
            let current = self.current_event as f32;
            let slider_widget = slider(
                0.0..=max_event,
                current,
                |val| ControlsMessage::JumpToEvent(val as usize),
            )
            .width(Length::Fixed(200.0));

            row![
                prev_btn,
                slider_widget,
                position_text,
                next_btn,
            ]
            .spacing(10)
            .align_y(Alignment::Center)
        } else if !self.is_streaming {
            row![
                text("No events loaded")
                    .size(11)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                    }),
            ]
        } else {
            row![
                text("Streaming live...")
                    .size(11)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.4, 0.8, 0.4)),
                    }),
            ]
        };

        // Stream toggle button
        let (toggle_text, toggle_color) = if self.is_streaming {
            ("⏹ Stop Stream", iced::Color::from_rgb(0.9, 0.4, 0.4))
        } else {
            ("▶ Start Stream", iced::Color::from_rgb(0.4, 0.8, 0.4))
        };

        let stream_btn = button(
            text(toggle_text)
                .size(12)
                .style(move |_theme| text::Style {
                    color: Some(toggle_color),
                }),
        )
        .on_press(ControlsMessage::ToggleStream)
        .padding([8, 16])
        .style(move |_theme, _status| {
            let bg_color = if self.is_streaming {
                iced::Color::from_rgb(0.3, 0.15, 0.15)
            } else {
                iced::Color::from_rgb(0.15, 0.25, 0.15)
            };
            button::Style {
                background: Some(iced::Background::Color(bg_color)),
                border: iced::Border {
                    radius: 4.0.into(),
                    width: 1.0,
                    color: toggle_color,
                },
                text_color: toggle_color,
                ..Default::default()
            }
        });

        // Status indicator
        let status_indicator = if self.is_streaming {
            container(text("●").size(12).style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.4, 0.9, 0.4)),
            }))
            .padding([0, 8])
        } else {
            container(text("●").size(12).style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
            }))
            .padding([0, 8])
        };

        let content = row![
            back_btn,
            horizontal_space().width(20),
            nav_controls,
            horizontal_space(),
            status_indicator,
            stream_btn,
        ]
        .spacing(10)
        .align_y(Alignment::Center)
        .padding([8, 15]);

        container(content)
            .width(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.12, 0.12, 0.15,
                ))),
                border: iced::Border {
                    radius: 0.0.into(),
                    width: 0.0,
                    color: iced::Color::TRANSPARENT,
                },
                ..Default::default()
            })
            .into()
    }
}

impl Default for Controls {
    fn default() -> Self {
        Self::new()
    }
}
