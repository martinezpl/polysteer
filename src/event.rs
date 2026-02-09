//! Event management module.
//!
//! Handles creation of new events by fetching event data from the Polymarket API
//! and building annotations for market tracking.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use tracing::info;
use serde::Deserialize;

use crate::core::{EventAnnotation, MarketAnnotation, AssetAnnotation};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Market {
    pub id: String,
    pub question: String,
    pub condition_id: String,
    pub clob_token_ids: String,
    /// JSON array string, e.g., "[\"Yes\", \"No\"]"
    pub outcomes: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EventResponse {
    pub id: String,
    pub slug: String,
    pub description: String,
    pub start_date: String,
    pub end_date: String,
    pub markets: Vec<Market>,
}

async fn get_event_response(slug: &str) -> Result<EventResponse> {
    let url = format!("https://gamma-api.polymarket.com/events/slug/{}", slug);
    
    info!(target: "app", "Fetching event data for slug: {}", slug);
    
    let response = reqwest::get(&url)
        .await
        .context("Failed to fetch event data")?;
    
    if !response.status().is_success() {
        bail!("Event not found: {}", slug);
    }
    
    let event: EventResponse = response
        .json()
        .await
        .context("Failed to parse event response")?;

    Ok(event)
}


/// Creates a new event directory and returns annotations for the given event slug.
///
/// This function:
/// 1. Creates the event directory at `appdata/events/{slug}`
/// 2. Fetches event data from the Polymarket API
/// 3. Builds annotations from the API response
/// 4. Writes annotations to `annotations.json` in the event directory
/// 5. Returns the event directory path and annotations
pub async fn create_event(slug: &str) -> Result<(PathBuf, EventAnnotation)> {
    // Create event directory
    let event_dir = PathBuf::from(format!("appdata/events/{}", slug));
    std::fs::create_dir_all(&event_dir).with_context(|| {
        format!(
            "Failed to create event directory: {}",
            event_dir.display()
        )
    })?;

    // Fetch event data from API
    let event_response = get_event_response(slug).await?;

    // Build EventAnnotation from API response
    let annotations = build_annotations(&event_response)?;

    // Write annotations to file
    let annotations_path = event_dir.join("annotations.json");
    let annotations_json =
        serde_json::to_string_pretty(&annotations).context("Failed to serialize annotations")?;
    std::fs::write(&annotations_path, &annotations_json).with_context(|| {
        format!(
            "Failed to write annotations: {}",
            annotations_path.display()
        )
    })?;

    info!(target: "event", "Created event directory: {}", event_dir.display());
    info!(target: "event", "Wrote annotations to: {}", annotations_path.display());

    Ok((event_dir, annotations))
}

/// Build EventAnnotation from the API event response.
/// Delete an event directory by slug.
pub fn delete_event(slug: &str) -> Result<()> {
    let event_dir = PathBuf::from(format!("appdata/events/{}", slug));
    if event_dir.exists() {
        std::fs::remove_dir_all(&event_dir)
            .with_context(|| format!("Failed to delete event: {}", event_dir.display()))?;
        info!(target: "event", "Deleted event: {}", slug);
    }
    Ok(())
}

/// Build EventAnnotation from the API event response.
fn build_annotations(event_response: &EventResponse) -> Result<EventAnnotation> {
    let mut markets: Vec<MarketAnnotation> = Vec::new();

    for market in &event_response.markets {
        // Parse clob_token_ids: JSON array string "[\"yes_id\", \"no_id\"]"
        let token_ids: Vec<String> = serde_json::from_str(&market.clob_token_ids)
            .with_context(|| format!("Failed to parse clobTokenIds: {}", market.clob_token_ids))?;

        // Parse outcomes: JSON array string "[\"Yes\", \"No\"]"
        let outcomes: Vec<String> = serde_json::from_str(&market.outcomes)
            .with_context(|| format!("Failed to parse outcomes: {}", market.outcomes))?;

        if token_ids.len() != outcomes.len() {
            bail!(
                "Token IDs count ({}) doesn't match outcomes count ({})",
                token_ids.len(),
                outcomes.len()
            );
        }

        // Build assets by pairing token IDs with their outcomes
        let assets: Vec<AssetAnnotation> = token_ids
            .into_iter()
            .zip(outcomes.into_iter())
            .map(|(id, outcome)| AssetAnnotation { outcome, id })
            .collect();

        markets.push(MarketAnnotation {
            id: market.id.clone(),
            question: market.question.clone(),
            condition_id: market.condition_id.clone(),
            assets,
        });
    }

    Ok(EventAnnotation {
        id: event_response.id.clone(),
        slug: event_response.slug.clone(),
        description: event_response.description.clone(),
        start_date: event_response.start_date.clone(),
        end_date: event_response.end_date.clone(),
        markets,
    })
}

