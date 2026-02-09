//! Market panel widget for displaying MarketData state.

use iced::widget::{column, container, horizontal_rule, row, text, vertical_space, Column, Row};
use iced::{Element, Length};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::actors::market::{AssetState, MarketData};
use crate::core::EventAnnotation;
use crate::gui::theme::colors;
use super::price_chart::PriceChart;

/// Market info derived from annotations.
#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub market_id: String,
    pub question: String,
    /// First asset token ID (was "yes" in binary markets)
    pub first_token_id: String,
    /// Second asset token ID (was "no" in binary markets)
    pub second_token_id: String,
    /// First asset outcome label (e.g., "Yes", "9INE", "Over")
    pub first_outcome: String,
    /// Second asset outcome label (e.g., "No", "K27", "Under")
    pub second_outcome: String,
}

/// Market panel state.
pub struct MarketPanel {
    markets: Vec<MarketInfo>,
}

impl MarketPanel {
    /// Create a new market panel from annotations.
    pub fn new(annotations: &EventAnnotation) -> Self {
        let markets = annotations
            .markets
            .iter()
            .filter_map(|market| {
                // Binary markets have exactly 2 assets - use first/second by index
                // This works for "Yes/No", "TeamA/TeamB", "Over/Under", etc.
                let first_asset = market.assets.get(0)?;
                let second_asset = market.assets.get(1)?;

                Some(MarketInfo {
                    market_id: market.id.clone(),
                    question: market.question.clone(),
                    first_token_id: first_asset.id.clone(),
                    second_token_id: second_asset.id.clone(),
                    first_outcome: first_asset.outcome.clone(),
                    second_outcome: second_asset.outcome.clone(),
                })
            })
            .collect();

        Self { markets }
    }

    /// Render the market panel.
    pub fn view<'a, M: 'a + Clone>(&'a self, market_data: &'a MarketData) -> Element<'a, M> {
        if self.markets.is_empty() {
            return container(
                text("No markets configured")
                    .size(14)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.5, 0.5, 0.5)),
                    }),
            )
            .padding(20)
            .width(Length::Fill)
            .height(Length::Fill)
            .into();
        }

        let market_columns: Vec<Element<M>> = self
            .markets
            .iter()
            .map(|market| self.render_market(market, market_data))
            .collect();

        Row::with_children(market_columns)
            .spacing(10)
            .width(Length::Fill)
            .height(Length::Fill)
            .into()
    }

    /// Render a single market column.
    fn render_market<'a, M: 'a + Clone>(
        &'a self,
        market: &'a MarketInfo,
        market_data: &'a MarketData,
    ) -> Element<'a, M> {
        let title = Self::truncate_question(&market.question, 30);
        let header = text(title)
            .size(14)
            .style(|_theme| text::Style {
                color: Some(iced::Color::from_rgb(0.9, 0.75, 0.4)),
            });

        let first_state = market_data.get(&market.first_token_id);
        let second_state = market_data.get(&market.second_token_id);

        // Use actual outcome names as labels, truncate if too long
        let first_label = Self::truncate_question(&market.first_outcome, 10);
        let second_label = Self::truncate_question(&market.second_outcome, 10);

        let tokens_row = row![
            Self::render_token_dynamic(&first_label, first_state, colors::BUY),
            Self::render_token_dynamic(&second_label, second_state, colors::SELL),
        ]
        .spacing(8)
        .width(Length::Fill);

        let content = column![header, vertical_space().height(8), tokens_row]
            .spacing(4)
            .width(Length::Fill);

        container(content)
            .padding(10)
            .width(Length::Fill)
            .height(Length::Fill)
            .style(|_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.1, 0.1, 0.12,
                ))),
                border: iced::Border {
                    radius: 6.0.into(),
                    width: 1.0,
                    color: iced::Color::from_rgb(0.2, 0.2, 0.25),
                },
                ..Default::default()
            })
            .into()
    }

    /// Render a token (Yes or No) column with static label.
    fn render_token<'a, M: 'a + Clone>(
        label: &'static str,
        state: Option<&'a AssetState>,
        border_color: iced::Color,
    ) -> Element<'a, M> {
        Self::render_token_dynamic(label, state, border_color)
    }

    /// Render a token column with dynamic label (for arbitrary outcome names).
    fn render_token_dynamic<'a, M: 'a + Clone>(
        label: &str,
        state: Option<&'a AssetState>,
        border_color: iced::Color,
    ) -> Element<'a, M> {
        let header = text(label.to_string())
            .size(12)
            .style(move |_theme| text::Style {
                color: Some(border_color),
            });

        let inner = if let Some(state) = state {
            let chart = Self::render_price_chart(state);
            let stats = Self::render_asset_state(state);

            column![header, vertical_space().height(6), chart, vertical_space().height(4), stats]
                .spacing(2)
                .width(Length::Fill)
        } else {
            column![
                header,
                vertical_space().height(6),
                text("No data")
                    .size(11)
                    .style(|_theme| text::Style {
                        color: Some(iced::Color::from_rgb(0.4, 0.4, 0.4)),
                    })
            ]
            .spacing(2)
            .width(Length::Fill)
        };

        container(inner)
            .padding(8)
            .width(Length::Fill)
            .height(Length::Fill)
            .style(move |_theme| container::Style {
                background: Some(iced::Background::Color(iced::Color::from_rgb(
                    0.08, 0.08, 0.1,
                ))),
                border: iced::Border {
                    radius: 4.0.into(),
                    width: 1.0,
                    color: iced::Color {
                        r: border_color.r * 0.5,
                        g: border_color.g * 0.5,
                        b: border_color.b * 0.5,
                        a: 1.0,
                    },
                },
                ..Default::default()
            })
            .into()
    }

    /// Render the asset state details.
    fn render_asset_state<'a, M: 'a + Clone>(state: &'a AssetState) -> Column<'a, M> {
        let mut lines = Column::new().spacing(4);

        // Bid
        lines = lines.push(Self::labeled_row(
            "Bid",
            format!("{:.2}", state.best_bid),
            colors::BUY,
        ));

        // Ask
        lines = lines.push(Self::labeled_row(
            "Ask",
            format!("{:.2}", state.best_ask),
            colors::SELL,
        ));

        // Mid
        lines = lines.push(Self::labeled_row(
            "Mid",
            format!("{:.3}", state.mid_price),
            iced::Color::WHITE,
        ));

        // Spread
        lines = lines.push(Self::labeled_row(
            "Spread",
            format!("{:.2}%", state.relative_spread.to_f64().unwrap_or(0.0) * 100.0),
            colors::MUTED,
        ));

        // Order book separator
        lines = lines.push(vertical_space().height(4));
        lines = lines.push(horizontal_rule(1));
        lines = lines.push(vertical_space().height(4));

        // Order book preview (top 3 levels)
        lines = lines.push(
            text("Order Book")
                .size(10)
                .style(|_theme| text::Style {
                    color: Some(colors::MUTED),
                }),
        );

        let book_row = row![
            Self::render_book_side(&state.bids, colors::BID, true),
            Self::render_book_side(&state.asks, colors::ASK, false),
        ]
        .spacing(8);

        lines = lines.push(book_row);

        lines
    }

    /// Render the price chart for an asset.
    fn render_price_chart<'a, M: 'a>(state: &'a AssetState) -> Element<'a, M> {
        PriceChart::new(&state.price_history).view()
    }

    /// Render one side of the order book.
    fn render_book_side<'a, M: 'a>(
        levels: &'a [(Decimal, Decimal)],
        color: iced::Color,
        _is_bid: bool,
    ) -> Element<'a, M> {
        let items: Vec<Element<M>> = levels
            .iter()
            .take(3)
            .map(|(price, size)| {
                text(format!(
                    "{:.2} ({:.0})",
                    price.to_f64().unwrap_or(0.0),
                    size.to_f64().unwrap_or(0.0)
                ))
                .size(9)
                .style(move |_theme| text::Style {
                    color: Some(color),
                })
                .into()
            })
            .collect();

        if items.is_empty() {
            text("-")
                .size(9)
                .style(|_theme| text::Style {
                    color: Some(colors::MUTED),
                })
                .into()
        } else {
            Column::with_children(items).spacing(1).into()
        }
    }

    /// Create a labeled row with value.
    fn labeled_row<'a, M: 'a + Clone>(
        label: &'static str,
        value: String,
        value_color: iced::Color,
    ) -> Row<'a, M> {
        Row::new()
            .push(
                text(label)
                    .size(10)
                    .style(|_theme| text::Style {
                        color: Some(colors::MUTED),
                    }),
            )
            .push(
                text(value)
                    .size(10)
                    .style(move |_theme| text::Style {
                        color: Some(value_color),
                    }),
            )
            .spacing(6)
    }

    /// Truncate a question for display.
    fn truncate_question(question: &str, max_len: usize) -> String {
        if question.len() <= max_len {
            question.to_string()
        } else {
            format!("{}...", &question[..max_len - 3])
        }
    }
}
