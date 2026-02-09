//! Bot configuration and persistence module.
//!
//! Handles bot configuration storage, loading, and status tracking.

use std::path::PathBuf;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::info;
use uuid::Uuid;

/// Bot configuration stored on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotConfig {
    /// Unique bot identifier
    pub id: String,
    /// Event slug this bot trades on
    pub event_slug: String,
    /// Strategy kind (e.g., "default", "sabr_arb")
    pub strategy_kind: String,
    /// Strategy-specific configuration as JSON
    pub strategy_config: serde_json::Value,
    /// Maximum spend limit in USDC
    pub max_spend: Decimal,
    /// When the bot was created
    pub created_at: DateTime<Utc>,
    /// Selected market IDs to trade on (if None, all markets in event are used)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_market_ids: Option<Vec<String>>,
}

/// Runtime status of a bot (not persisted, computed at runtime).
#[derive(Debug, Clone, Default)]
pub struct BotStatus {
    /// Whether the bot is currently running
    pub is_active: bool,
    /// Current profit/loss in USDC
    pub pnl: Decimal,
    /// When the current session started (if active)
    pub started_at: Option<DateTime<Utc>>,
}

/// Combined bot info for display purposes.
#[derive(Debug, Clone)]
pub struct BotInfo {
    /// Bot configuration
    pub config: BotConfig,
    /// Current status
    pub status: BotStatus,
    /// Path to bot directory
    pub path: PathBuf,
}

impl BotConfig {
    /// Create a new bot configuration.
    pub fn new(
        event_slug: String,
        strategy_kind: String,
        strategy_config: serde_json::Value,
        max_spend: Decimal,
        selected_market_ids: Option<Vec<String>>,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            event_slug,
            strategy_kind,
            strategy_config,
            max_spend,
            created_at: Utc::now(),
            selected_market_ids,
        }
    }
}

/// Creates a new bot and saves it to disk.
///
/// This function:
/// 1. Creates the bot directory at `appdata/bots/{id}`
/// 2. Writes the config to `config.json`
/// 3. Returns the bot directory path and config
pub fn create_bot(config: BotConfig) -> Result<(PathBuf, BotConfig)> {
    let bot_dir = PathBuf::from(format!("appdata/bots/{}", config.id));
    std::fs::create_dir_all(&bot_dir).with_context(|| {
        format!("Failed to create bot directory: {}", bot_dir.display())
    })?;

    // Write config to file
    let config_path = bot_dir.join("config.json");
    let config_json = serde_json::to_string_pretty(&config)
        .context("Failed to serialize bot config")?;
    std::fs::write(&config_path, &config_json).with_context(|| {
        format!("Failed to write bot config: {}", config_path.display())
    })?;

    info!(target: "bot", "Created bot directory: {}", bot_dir.display());
    info!(target: "bot", "Wrote config to: {}", config_path.display());

    Ok((bot_dir, config))
}

/// Load all bots from the bots directory.
pub fn load_bots() -> Result<Vec<BotInfo>> {
    let bots_dir = PathBuf::from("appdata/bots");
    let mut bots = Vec::new();

    // Create directory if it doesn't exist
    if !bots_dir.exists() {
        std::fs::create_dir_all(&bots_dir)?;
        return Ok(bots);
    }

    if let Ok(entries) = std::fs::read_dir(&bots_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let config_path = path.join("config.json");
                if config_path.exists() {
                    if let Ok(content) = std::fs::read_to_string(&config_path) {
                        if let Ok(config) = serde_json::from_str::<BotConfig>(&content) {
                            bots.push(BotInfo {
                                config,
                                status: BotStatus::default(),
                                path,
                            });
                        }
                    }
                }
            }
        }
    }

    // Sort by creation date (newest first)
    bots.sort_by(|a, b| b.config.created_at.cmp(&a.config.created_at));
    Ok(bots)
}

/// Load a single bot by ID.
pub fn load_bot(id: &str) -> Result<BotInfo> {
    let bot_dir = PathBuf::from(format!("appdata/bots/{}", id));
    let config_path = bot_dir.join("config.json");

    let content = std::fs::read_to_string(&config_path)
        .with_context(|| format!("Failed to read bot config: {}", config_path.display()))?;
    let config: BotConfig = serde_json::from_str(&content)
        .context("Failed to parse bot config")?;

    Ok(BotInfo {
        config,
        status: BotStatus::default(),
        path: bot_dir,
    })
}

/// Delete a bot by ID.
pub fn delete_bot(id: &str) -> Result<()> {
    let bot_dir = PathBuf::from(format!("appdata/bots/{}", id));
    if bot_dir.exists() {
        std::fs::remove_dir_all(&bot_dir)
            .with_context(|| format!("Failed to delete bot: {}", bot_dir.display()))?;
        info!(target: "bot", "Deleted bot: {}", id);
    }
    Ok(())
}
