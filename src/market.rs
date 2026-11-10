use anyhow::{Context, Result, bail};
use polymarket_client_sdk_v2::gamma;
use polymarket_client_sdk_v2::gamma::types::request::MarketBySlugRequest;
use polymarket_client_sdk_v2::types::{B256, Decimal, U256};

pub const WINDOW_S: u64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum Outcome {
    Up,
    Down,
}

#[derive(Debug, Clone)]
pub struct Market {
    pub asset: String,
    pub slug: String,
    pub start: u64,
    pub condition_id: B256,
    pub up: U256,
    pub down: U256,
    pub tick: Decimal,
    pub min_size: Decimal,
}

impl Market {
    pub fn end(&self) -> u64 {
        self.start + WINDOW_S
    }
}

pub fn slug(asset: &str, start: u64) -> String {
    format!("{asset}-updown-5m-{start}")
}

pub fn window_start(now: u64) -> u64 {
    now / WINDOW_S * WINDOW_S
}

pub async fn fetch(gamma: &gamma::Client, asset: &str, start: u64) -> Result<Market> {
    let slug = slug(asset, start);
    let m = gamma
        .market_by_slug(&MarketBySlugRequest::builder().slug(slug.clone()).build())
        .await
        .with_context(|| format!("gamma market {slug}"))?;

    let outcomes = m.outcomes.clone().context("market has no outcomes")?;
    let tokens = m.clob_token_ids.clone().context("market has no clob token ids")?;
    if outcomes.len() != 2 || tokens.len() != 2 {
        bail!("{slug}: expected two outcomes, got {outcomes:?}");
    }
    let up_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("up"))
        .with_context(|| format!("{slug}: no Up outcome in {outcomes:?}"))?;

    Ok(Market {
        asset: asset.to_owned(),
        slug,
        start,
        condition_id: m.condition_id.context("market has no condition id")?,
        up: tokens[up_idx],
        down: tokens[1 - up_idx],
        tick: m.order_price_min_tick_size.unwrap_or(Decimal::new(1, 2)),
        min_size: m.order_min_size.unwrap_or(Decimal::from(5)),
    })
}

/// Returns the winner once Gamma reports the market closed with a 1/0 payout.
pub async fn resolution(gamma: &gamma::Client, market: &Market) -> Result<Option<Outcome>> {
    let m = gamma
        .market_by_slug(&MarketBySlugRequest::builder().slug(market.slug.clone()).build())
        .await?;
    if m.closed != Some(true) {
        return Ok(None);
    }
    let (Some(outcomes), Some(prices)) = (m.outcomes, m.outcome_prices) else {
        return Ok(None);
    };
    let Some(win_idx) = prices.iter().position(|p| *p == Decimal::ONE) else {
        return Ok(None);
    };
    Ok(match outcomes.get(win_idx).map(|s| s.to_lowercase()).as_deref() {
        Some("up") => Some(Outcome::Up),
        Some("down") => Some(Outcome::Down),
        _ => None,
    })
}
