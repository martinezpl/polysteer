//! Check open positions for a given Polymarket event.
//!
//! Usage:
//!   cargo run --example check_orders          # list all positions (no filter)
//!   cargo run --example check_orders -- <slug>  # filter by event slug

use std::collections::{HashMap, HashSet};
use std::env;
use std::path::PathBuf;

use anyhow::{Context, Result};
use dotenv::dotenv;
use polysteer::actors::execution::{fetch_wallet_data, WalletPosition};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EventAnnotation {
    slug: String,
    markets: Vec<MarketAnnotation>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarketAnnotation {
    id: String,
    question: String,
    assets: Vec<AssetAnnotation>,
}

#[derive(Debug, Deserialize)]
struct AssetAnnotation {
    id: String,
    outcome: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let slug = env::args().nth(1);

    let (filter_asset_ids, asset_to_outcome, asset_to_question) = if let Some(ref s) = slug {
        println!("Checking positions for event: {}", s);
        let events_dir = PathBuf::from("appdata/events");
        let annotations_path = events_dir.join(s).join("annotations.json");

        let annotations: EventAnnotation = if annotations_path.exists() {
            let text = std::fs::read_to_string(&annotations_path)
                .context("Failed to read annotations")?;
            serde_json::from_str(&text).context("Failed to parse annotations")?
        } else {
            anyhow::bail!(
                "Event '{}' not found. Expected annotations at {}",
                s,
                annotations_path.display()
            );
        };

        let asset_ids: HashSet<String> = annotations
            .markets
            .iter()
            .flat_map(|m| m.assets.iter().map(|a| a.id.clone()))
            .collect();

        let outcome_map: HashMap<String, String> = annotations
            .markets
            .iter()
            .flat_map(|m| m.assets.iter().map(|a| (a.id.clone(), a.outcome.clone())))
            .collect();

        let question_map: HashMap<String, String> = annotations
            .markets
            .iter()
            .flat_map(|m| m.assets.iter().map(|a| (a.id.clone(), m.question.clone())))
            .collect();

        println!("  Markets: {} (asset IDs: {})", annotations.markets.len(), asset_ids.len());
        println!();

        (Some(asset_ids), outcome_map, question_map)
    } else {
        println!("Listing all open positions (no filter)\n");
        (None, HashMap::new(), HashMap::new())
    };

    let wallet_data = fetch_wallet_data(true).await.map_err(|e| anyhow::anyhow!("{}", e))?;

    println!("Balance: ${:.2} USDC", wallet_data.balance);
    println!();

    // Filter by event slug if provided, otherwise show all
    let relevant: Vec<&WalletPosition> = match &filter_asset_ids {
        Some(ids) => wallet_data
            .positions
            .iter()
            .filter(|p| ids.contains(&p.asset))
            .collect(),
        None => wallet_data.positions.iter().collect(),
    };

    if relevant.is_empty() {
        println!("No open positions found.");
        if slug.is_some() {
            println!("  (Total positions in account: {})", wallet_data.positions.len());
        }
        return Ok(());
    }

    let header = slug
        .as_ref()
        .map(|s| format!("Found {} position(s) for {}:\n", relevant.len(), s))
        .unwrap_or_else(|| format!("Found {} position(s):\n", relevant.len()));
    println!("{}", header);

    for (i, pos) in relevant.iter().enumerate() {
        let title = pos
            .title
            .as_deref()
            .or_else(|| asset_to_question.get(&pos.asset).map(String::as_str))
            .unwrap_or("?");
        let outcome = pos
            .outcome
            .as_deref()
            .or_else(|| asset_to_outcome.get(&pos.asset).map(String::as_str))
            .unwrap_or("?");

        let unrealized = pos.current_value - pos.initial_value;

        println!("--- Position {} ---", i + 1);
        println!("  Asset:     {}...", &pos.asset[..pos.asset.len().min(16)]);
        println!("  Title:     {}", title);
        println!("  Outcome:   {}", outcome);
        println!("  Shares:    {:.2}", pos.size);
        println!("  Avg Price: ${:.2}", pos.avg_price);
        println!("  Value:    ${:.2} (cost: ${:.2})", pos.current_value, pos.initial_value);
        println!("  Unrealized PnL: ${:.2}", unrealized);
        println!("  Realized PnL:   ${:.2}", pos.realized_pnl);
        println!();
    }

    Ok(())
}
