//! Trading strategies module.
//!
//! Each strategy is implemented in its own file and registered in `build_strategy`.

mod volatile;
mod default;
mod sabr_arb;

pub use volatile::{VolatileConfig, VolatileStrategy};
pub use default::DefaultStrategy;
pub use sabr_arb::{SabrArbConfig, SabrArbStrategy};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::actors::execution::ExecutionState;
use crate::actors::market::MarketData;
use crate::actors::DecisionIntent;

/// Field type for strategy configuration UI rendering
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigFieldType {
    /// Decimal number field
    Decimal { default: Decimal },
    /// Integer field
    Integer { default: i64 },
}

/// A configuration field definition for UI rendering
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigField {
    /// Field name (key in JSON config)
    pub name: &'static str,
    /// Human-readable label
    pub label: &'static str,
    /// Field type with default value
    pub field_type: ConfigFieldType,
}

/// Information about a strategy for listing purposes
#[derive(Debug, Clone)]
pub struct StrategyInfo {
    /// Strategy identifier (e.g., "default", "sabr_arb")
    pub kind: &'static str,
    /// Human-readable name
    pub name: &'static str,
    /// Brief description
    pub description: &'static str,
}

/// Trait for implementing trading strategies
pub trait Strategy: Send {
    /// Called every tick with read-only access to market and execution state.
    /// Returns a list of intents to execute.
    fn on_tick(&mut self, market: &MarketData, execution: &ExecutionState) -> Vec<DecisionIntent>;

    /// Returns the strategy kind identifier (e.g., "sabr_arb").
    fn kind(&self) -> &'static str;

    /// Returns the default config as JSON. Returns None if strategy has no config.
    fn default_config(&self) -> Option<serde_json::Value> {
        None
    }

    /// Returns config field definitions for UI rendering. Returns None if no config.
    fn config_schema(&self) -> Option<Vec<ConfigField>> {
        None
    }

    /// Called after construction to set the directory for trade logs.
    /// Strategies that support logging should initialize their logger here.
    fn set_log_dir(&mut self, _path: &std::path::Path) {}

    /// Called when the strategy is shutting down (e.g., bot stopped).
    /// Strategies should flush logs and write session summaries here.
    fn on_stop(&mut self) {}
}

/// List of all available strategies
pub fn available_strategies() -> Vec<StrategyInfo> {
    vec![
        StrategyInfo {
            kind: "default",
            name: "Default",
            description: "No-op strategy for testing",
        },
        StrategyInfo {
            kind: "sabr_arb",
            name: "SABR Arbitrage",
            description: "Complete-set arbitrage on binary markets",
        },
        StrategyInfo {
            kind: "volatile",
            name: "Cheaper Token",
            description: "Buy cheaper token, exit on +/-1 cent, re-enter on heuristic signal",
        },
    ]
}

/// Build a strategy by name with optional JSON config.
pub fn build_strategy(kind: &str, config: Option<&serde_json::Value>) -> Box<dyn Strategy> {
    match kind {
        "default" => Box::new(DefaultStrategy::new()),
        "sabr_arb" => {
            if let Some(cfg) = config {
                match serde_json::from_value::<SabrArbConfig>(cfg.clone()) {
                    Ok(c) => Box::new(SabrArbStrategy::with_config(c)),
                    Err(_) => Box::new(SabrArbStrategy::new()),
                }
            } else {
                Box::new(SabrArbStrategy::new())
            }
        }
        "volatile" => {
            if let Some(cfg) = config {
                match serde_json::from_value::<VolatileConfig>(cfg.clone()) {
                    Ok(mut c) => {
                        c.validate_and_fix();
                        Box::new(VolatileStrategy::with_config(c))
                    }
                    Err(_) => Box::new(VolatileStrategy::new()),
                }
            } else {
                Box::new(VolatileStrategy::new())
            }
        }
        _ => panic!("Unknown strategy: {}", kind),
    }
}
