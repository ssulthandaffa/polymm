//! `polymm smoke`: exercises every live-only code path against the real
//! exchange with at most two 5-share bids at 1 cent (about $0.10 at risk).
//!
//! Paper mode never signs, posts, lists, looks up or cancels an order, so it
//! cannot prove the live path works. This does, step by step, and cleans up
//! its own orders. It refuses to run beside a bot using the same API key.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use polymarket_client_sdk_v2::clob::types::request::OrdersRequest;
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
/// Seconds after a market opens before the test posts into it.
const OPEN_DELAY_S: u64 = 15;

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

    // A running bot (or manual orders) on this key would be disrupted by the
    // test and would make its checks fail, so refuse up front.
    let open = tokio::time::timeout(
        Duration::from_secs(5),
        client.orders(&OrdersRequest::default(), None),
    )
    .await
    .context("listing open orders timed out")??;
    if !open.data.is_empty() {
        bail!(
            "{} open orders on this account; stop any running bot and cancel them before the smoke test",
            open.data.len()
        );
    }
    report.pass("no_open_orders", "account has no open orders");

    let (hb, hb_task) = heartbeat::spawn(Arc::clone(&client));
    let mut placed: Vec<String> = Vec::new();
    let result = steps(cfg, &client, signer, maker, &hb, &mut report, &mut placed).await;
    // The steps cancel their own orders; this is the backstop, by id only.
    if !placed.is_empty() {
        let refs: Vec<&str> = placed.iter().map(String::as_str).collect();
        match tokio::time::timeout(Duration::from_secs(5), client.cancel_orders(&refs)).await {
            Ok(Ok(_)) => {}
            _ => error!(orders = ?placed, "cleanup cancel failed; check open orders on polymarket.com"),
        }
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
    placed: &mut Vec<String>,
) -> Result<()> {
    // Heartbeat chain: the dead-man switch must arm.
    wait_until(Duration::from_secs(20), || hb.fresh())
        .await
        .context("no heartbeat accepted within 20s")?;
    if hb.saw_foreign_chain() {
        bail!(
            "another process is sending heartbeats on this API key (a running bot, or one stopped \
             less than 10s ago); stop it and retry"
        );
    }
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
        balance_rejections: Default::default(),
    });

    // Sign and post one batch with a bid on each side.
    let level = Level { price: PRICE, size: SIZE };
    let accepted = venue.post(&m, &[(m.up, level), (m.down, level)]).await?;
    placed.extend(accepted.iter().map(|o| o.id.clone()));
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

/// The current market if its quoting window has room for the test, else the
/// next one once it has opened (orders on a market that has not started may
/// be refused, which would fail the test for the wrong reason).
async fn pick_market(gamma: &gamma::Client, asset: &str, stop_offset_s: u64) -> Result<Market> {
    let now = crate::engine::now_s();
    let mut start = market::window_start(now);
    if now + MIN_TIME_LEFT_S >= start + stop_offset_s {
        start += market::WINDOW_S;
        let wait = (start + OPEN_DELAY_S).saturating_sub(now);
        info!(wait_s = wait, "current market too close to its stop, waiting for the next one");
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
    market::fetch(gamma, asset, start).await
}
