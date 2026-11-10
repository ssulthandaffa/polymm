//! `polymm smoke`: exercises every live-only code path against the real
//! exchange with at most two 5-share bids at 1 cent (about $0.10 at risk).
//!
//! Paper mode never signs, posts, lists, looks up or cancels an order, so it
//! cannot prove the live path works. This does, step by step, and always
//! cleans up after itself.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use polymarket_client_sdk_v2::gamma;
use polymarket_client_sdk_v2::types::{Decimal, dec};
use tracing::{error, info};

use crate::config::Config;
use crate::heartbeat;
use crate::ladder::Level;
use crate::limiter::OrderLimiter;
use crate::market::{self, Market};
use crate::venue::{AuthClient, LiveVenue, Signer, Venue};

const PRICE: Decimal = dec!(0.01);
const SIZE: Decimal = dec!(5);
/// Need at least this long before the market's stop to finish the test.
const MIN_TIME_LEFT_S: u64 = 90;

struct Report {
    passed: Vec<String>,
}

impl Report {
    fn pass(&mut self, step: &str, detail: impl std::fmt::Display) {
        info!(step, %detail, "PASS");
        self.passed.push(step.to_owned());
    }
}

pub async fn run(cfg: &Config, client: AuthClient, signer: Signer, maker: polymarket_client_sdk_v2::types::Address) -> Result<()> {
    let mut report = Report { passed: Vec::new() };
    report.pass("login", format!("maker {maker}, wallet {:?}", cfg.wallet));

    let (hb, hb_task) = heartbeat::spawn(Arc::clone(&client));
    let result = steps(cfg, &client, signer, maker, &hb, &mut report).await;
    // The steps cancel their own orders; this is the backstop.
    match tokio::time::timeout(Duration::from_secs(5), client.cancel_all_orders()).await {
        Ok(Ok(r)) if r.canceled.is_empty() => {}
        Ok(Ok(r)) => error!(canceled = r.canceled.len(), "cleanup cancelled leftover orders"),
        _ => error!("cleanup cancel-all failed; check open orders on polymarket.com"),
    }
    hb_task.abort();

    match result {
        Ok(()) => {
            info!(steps = report.passed.len(), "smoke test passed: the live path works end to end");
            Ok(())
        }
        Err(e) => {
            error!(passed = ?report.passed, "smoke test FAILED");
            Err(e)
        }
    }
}

async fn steps(
    cfg: &Config,
    client: &AuthClient,
    signer: Signer,
    maker: polymarket_client_sdk_v2::types::Address,
    hb: &Arc<heartbeat::Heartbeat>,
    report: &mut Report,
) -> Result<()> {
    // Heartbeat chain: the dead-man switch must arm.
    wait_until(Duration::from_secs(20), || hb.fresh())
        .await
        .context("no heartbeat accepted within 20s")?;
    report.pass("heartbeat", "first heartbeat accepted");

    // A market with enough time left in its quoting window.
    let gamma = gamma::Client::new(&cfg.gamma_host)?;
    let asset = cfg.assets.first().context("no asset configured")?;
    let m = pick_market(&gamma, asset, cfg.stop_offset_s).await?;
    report.pass("market", &m.slug);

    let mut venue = Venue::Live(LiveVenue {
        client: Arc::clone(client),
        signer,
        maker,
        batch_size: cfg.batch_size,
        limiter: Arc::new(OrderLimiter::default()),
        heartbeat: Arc::clone(hb),
    });

    // Sign and post one batch with a bid on each side.
    let level = Level { price: PRICE, size: SIZE };
    let accepted = venue.post(&m, &[(m.up, level), (m.down, level)]).await?;
    if accepted.len() != 2 {
        bail!("post: {} of 2 orders accepted (see the warnings above for the exchange's reason)", accepted.len());
    }
    report.pass("post", format!("2 post-only bids at {PRICE} x {SIZE}"));

    // They must show up in the open-order listing with the right terms.
    let open = venue.open_orders(&m).await?;
    for a in &accepted {
        let Some(o) = open.iter().find(|o| o.id == a.id) else {
            bail!("list: order {} missing from open orders", a.id);
        };
        if o.price.normalize() != PRICE.normalize() || o.original.normalize() != SIZE.normalize() {
            bail!("list: order {} listed as {} x {}", a.id, o.price, o.original);
        }
    }
    report.pass("list", format!("{} open orders, both found", open.len()));

    // Final-state lookup by id, used to tell fills from cancels.
    let ids: Vec<String> = accepted.iter().map(|o| o.id.clone()).collect();
    let states = venue.final_state(&ids, tokio::time::Instant::now() + Duration::from_secs(5)).await;
    if states.len() != 2 || !states.values().all(|(_, live)| *live) {
        bail!("lookup: expected 2 live orders, got {states:?}");
    }
    report.pass("lookup", "both orders report live");

    // Cancel one by id.
    let cancelled = venue.cancel(&ids[..1]).await?;
    if cancelled != ids[..1] {
        bail!("cancel: expected {:?} cancelled, got {cancelled:?}", &ids[..1]);
    }
    let after = venue.final_state(&ids[..1], tokio::time::Instant::now() + Duration::from_secs(5)).await;
    if after.get(&ids[0]).is_none_or(|(_, live)| *live) {
        bail!("cancel: order {} still live or not found after cancel: {after:?}", ids[0]);
    }
    report.pass("cancel", "order cancelled by id and confirmed not live");

    // Cancel the rest by market, and confirm the book is empty.
    venue.cancel_market(&m).await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let left = venue.open_orders(&m).await?;
    if !left.is_empty() {
        bail!("cancel_market: {} orders still open", left.len());
    }
    report.pass("cancel_market", "market cancelled, no open orders left");

    // Trade history parses (normally empty for this test).
    let fills = venue.exchange_fills(&m).await?.unwrap_or_default();
    report.pass("trades", format!("trade history read, filled cost {}", fills.cost));

    // The heartbeat chain keeps being accepted across several sends.
    tokio::time::sleep(Duration::from_secs(11)).await;
    if !hb.fresh() {
        bail!("heartbeat went stale after 11s");
    }
    report.pass("heartbeat_chain", "still accepted after 11s");
    Ok(())
}

async fn wait_until(limit: Duration, ok: impl Fn() -> bool) -> Result<()> {
    tokio::time::timeout(limit, async {
        while !ok() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out"))
}

/// The current market if its quoting window has room for the test, else the next.
async fn pick_market(gamma: &gamma::Client, asset: &str, stop_offset_s: u64) -> Result<Market> {
    let now = crate::engine::now_s();
    let start = market::window_start(now);
    let start = if now + MIN_TIME_LEFT_S < start + stop_offset_s {
        start
    } else {
        start + market::WINDOW_S
    };
    market::fetch(gamma, asset, start).await
}
