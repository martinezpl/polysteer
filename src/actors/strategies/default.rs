//! Default no-op strategy.

use crate::actors::execution::ExecutionState;
use crate::actors::market::MarketData;
use crate::actors::DecisionIntent;

use super::Strategy;

#[derive(Debug, Clone)]
pub struct DefaultStrategy {
    pub tick_count: u64,
}

impl DefaultStrategy {
    pub fn new() -> Self {
        Self { tick_count: 0 }
    }
}

impl Strategy for DefaultStrategy {
    fn on_tick(&mut self, _market: &MarketData, _execution: &ExecutionState) -> Vec<DecisionIntent> {
        self.tick_count += 1;
        vec![]
    }

    fn kind(&self) -> &'static str {
        "default"
    }
}
