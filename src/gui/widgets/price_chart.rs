use std::collections::VecDeque;

use iced::mouse;
use iced::widget::canvas::{self, Canvas, Frame, Geometry, Path, Stroke, Text};
use iced::{Element, Length, Point, Rectangle, Renderer, Size, Theme};

use crate::gui::theme::colors;

pub const CHART_HEIGHT: f32 = 80.0;

const PADDING: f32 = 4.0;
const Y_AXIS_WIDTH: f32 = 28.0;

/// Price chart widget that renders bid/ask history as two lines.
pub struct PriceChart<'a> {
    /// Price history: (timestamp_ms, bid, ask)
    price_history: &'a VecDeque<(f64, f64, f64)>,
}

impl<'a> PriceChart<'a> {
    pub fn new(price_history: &'a VecDeque<(f64, f64, f64)>) -> Self {
        Self { price_history }
    }

    pub fn view<M: 'a>(self) -> Element<'a, M> {
        Canvas::new(PriceChartProgram {
            price_history: self.price_history,
        })
        .width(Length::Fill)
        .height(Length::Fixed(CHART_HEIGHT))
        .into()
    }
}

struct PriceChartProgram<'a> {
    price_history: &'a VecDeque<(f64, f64, f64)>,
}

impl<'a, M> canvas::Program<M> for PriceChartProgram<'a> {
    type State = ();

    fn draw(
        &self,
        _state: &Self::State,
        renderer: &Renderer,
        _theme: &Theme,
        bounds: Rectangle,
        _cursor: mouse::Cursor,
    ) -> Vec<Geometry> {
        let mut frame = Frame::new(renderer, bounds.size());

        let chart_x = Y_AXIS_WIDTH;
        let chart_width = bounds.width - Y_AXIS_WIDTH - PADDING;
        let chart_height = bounds.height - PADDING * 2.0;

        if chart_width <= 0.0 || chart_height <= 0.0 {
            return vec![frame.into_geometry()];
        }

        // Draw background
        let bg_path = Path::rectangle(
            Point::new(chart_x, PADDING),
            Size::new(chart_width, chart_height),
        );
        frame.fill(&bg_path, iced::Color::from_rgba(0.05, 0.05, 0.07, 1.0));

        if self.price_history.is_empty() {
            let no_data_text = Text {
                content: "No data".to_string(),
                position: Point::new(chart_x + chart_width / 2.0 - 20.0, bounds.height / 2.0 - 6.0),
                color: colors::MUTED,
                size: 10.0.into(),
                ..Text::default()
            };
            frame.fill_text(no_data_text);
            return vec![frame.into_geometry()];
        }

        // Fixed price range: 0 to 1
        let min_price = 0.0;
        let max_price = 1.0;
        let price_range = 1.0;

        let (min_time, max_time) = self.calculate_time_range();
        let time_range = if max_time - min_time < 1.0 { 1000.0 } else { max_time - min_time };

        // Draw grid and labels
        self.draw_grid_and_labels(&mut frame, chart_x, chart_width, chart_height, min_price, max_price);

        // Draw bid line (green) and ask line (red)
        self.draw_bid_ask_lines(
            &mut frame,
            chart_x,
            chart_width,
            chart_height,
            min_price,
            price_range,
            min_time,
            time_range,
        );

        vec![frame.into_geometry()]
    }
}

impl<'a> PriceChartProgram<'a> {
    fn calculate_time_range(&self) -> (f64, f64) {
        let min_time = self.price_history.front().map(|(t, _, _)| *t).unwrap_or(0.0);
        let max_time = self.price_history.back().map(|(t, _, _)| *t).unwrap_or(0.0);
        (min_time, max_time)
    }

    fn draw_grid_and_labels(
        &self,
        frame: &mut Frame,
        chart_x: f32,
        chart_width: f32,
        chart_height: f32,
        min_price: f64,
        max_price: f64,
    ) {
        let grid_color = iced::Color::from_rgba(0.2, 0.2, 0.25, 1.0);

        // Draw 3 horizontal grid lines (top, middle, bottom)
        for i in 0..3 {
            let y_ratio = i as f32 / 2.0;
            let y = PADDING + chart_height * y_ratio;

            let line = Path::line(
                Point::new(chart_x, y),
                Point::new(chart_x + chart_width, y),
            );
            frame.stroke(&line, Stroke::default().with_color(grid_color).with_width(0.5));

            // Y-axis label
            let price = max_price - (max_price - min_price) * y_ratio as f64;
            let label = Text {
                content: format!("{:.1}", price),
                position: Point::new(2.0, y - 5.0),
                color: colors::MUTED,
                size: 9.0.into(),
                ..Text::default()
            };
            frame.fill_text(label);
        }
    }

    fn draw_bid_ask_lines(
        &self,
        frame: &mut Frame,
        chart_x: f32,
        chart_width: f32,
        chart_height: f32,
        min_price: f64,
        price_range: f64,
        min_time: f64,
        time_range: f64,
    ) {
        if self.price_history.len() < 2 {
            // Single point - draw dots for bid and ask
            if let Some((ts, bid, ask)) = self.price_history.front() {
                let x = chart_x + ((ts - min_time) / time_range * chart_width as f64) as f32;
                
                let bid_y = PADDING + chart_height * (1.0 - ((bid - min_price) / price_range) as f32);
                let ask_y = PADDING + chart_height * (1.0 - ((ask - min_price) / price_range) as f32);

                if x.is_finite() && bid_y.is_finite() {
                    let dot = Path::circle(Point::new(x, bid_y), 2.0);
                    frame.fill(&dot, colors::BUY);
                }
                if x.is_finite() && ask_y.is_finite() {
                    let dot = Path::circle(Point::new(x, ask_y), 2.0);
                    frame.fill(&dot, colors::SELL);
                }
            }
            return;
        }

        // Draw bid line (green)
        let mut prev_bid_point: Option<Point> = None;
        for (ts, bid, _) in self.price_history {
            let x = chart_x + ((*ts - min_time) / time_range * chart_width as f64) as f32;
            let y = PADDING + chart_height * (1.0 - ((*bid - min_price) / price_range) as f32);

            if !x.is_finite() || !y.is_finite() {
                continue;
            }

            let current_point = Point::new(x, y);
            if let Some(prev) = prev_bid_point {
                let segment = Path::line(prev, current_point);
                frame.stroke(&segment, Stroke::default().with_color(colors::BUY).with_width(1.5));
            }
            prev_bid_point = Some(current_point);
        }

        // Draw ask line (red)
        let mut prev_ask_point: Option<Point> = None;
        for (ts, _, ask) in self.price_history {
            let x = chart_x + ((*ts - min_time) / time_range * chart_width as f64) as f32;
            let y = PADDING + chart_height * (1.0 - ((*ask - min_price) / price_range) as f32);

            if !x.is_finite() || !y.is_finite() {
                continue;
            }

            let current_point = Point::new(x, y);
            if let Some(prev) = prev_ask_point {
                let segment = Path::line(prev, current_point);
                frame.stroke(&segment, Stroke::default().with_color(colors::SELL).with_width(1.5));
            }
            prev_ask_point = Some(current_point);
        }

        // Draw dots at current prices
        if let Some(point) = prev_bid_point {
            let dot = Path::circle(point, 3.0);
            frame.fill(&dot, colors::BUY);
        }
        if let Some(point) = prev_ask_point {
            let dot = Path::circle(point, 3.0);
            frame.fill(&dot, colors::SELL);
        }
    }
}
