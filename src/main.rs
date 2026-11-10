mod book;
mod config;
mod engine;
mod heartbeat;
mod ladder;
mod ledger;
mod limiter;
mod market;
mod redeem;
mod smoke;
mod venue;

use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use polymarket_client_sdk_v2::auth::Signer as _;
use polymarket_client_sdk_v2::auth::{Normal, state::Authenticated};
use polymarket_client_sdk_v2::clob::types::request::{
    BalanceAllowanceRequest, CancelMarketOrderRequest, OrdersRequest, UpdateBalanceAllowanceRequest,
};
use polymarket_client_sdk_v2::clob::types::{AssetType, SignatureType};
use polymarket_client_sdk_v2::types::{Address, Decimal, dec};
use polymarket_client_sdk_v2::{
    POLYGON, PRIVATE_KEY_VAR, clob, derive_proxy_wallet, derive_safe_wallet, gamma,
};
use tokio::signal::unix::{SignalKind, signal};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::{Config, WalletKind};
use crate::engine::{Ctx, now_s};
use crate::ladder::LadderParams;
use crate::ledger::Ledger;
use crate::redeem::Redeemer;
use crate::limiter::OrderLimiter;
use crate::venue::{AuthClient, FillSource, LiveVenue, PaperVenue, Signer, Venue};

const USAGE: &str =
    "usage: polymm <ladder [top]|paper|live --confirm|smoke --confirm|report [paper|live]|balance|cancel-all>";
const MAX_CLOCK_SKEW_S: i64 = 2;
const SETTLE_GRACE: Duration = Duration::from_secs(10 * 60);
const SHUTDOWN_CALL_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_RECHECK: Duration = Duration::from_millis(1500);
const HEARTBEAT_ARM_TIMEOUT: Duration = Duration::from_secs(20);
const ALLOWANCE_REFRESH: Duration = Duration::from_secs(15 * 60);
/// Offset between asset loops' cycles; see `engine::run_asset`.
const ASSET_PHASE: Duration = Duration::from_secs(1);

type RawClient = clob::Client<Authenticated<Normal>>;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            // serde_helpers only reports API fields the SDK does not know yet.
            EnvFilter::new("polymm=info,polymarket_client_sdk_v2=warn,polymarket_client_sdk_v2::serde_helpers=error")
        }))
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let cfg = Config::from_env()?;
    match args.first().map(String::as_str) {
        Some("ladder") => print_ladder(&cfg, args.get(1)),
        Some("paper") => run(cfg, false).await,
        Some("live") if args.iter().any(|a| a == "--confirm") => run(cfg, true).await,
        Some("live") => bail!("live mode trades real money; rerun as `polymm live --confirm`"),
        Some("balance") => balance(&cfg).await,
        Some("report") => report(&cfg, args.get(1).map_or("paper", String::as_str)),
        Some("smoke") if args.iter().any(|a| a == "--confirm") => {
            let (client, signer, maker) = login(&cfg).await?;
            let client: AuthClient = Arc::new(client);
            refresh_allowance(&client).await?;
            smoke::run(&cfg, client, signer, maker).await
        }
        Some("smoke") => bail!(
            "smoke posts two real 5-share bids at 1c (about $0.10 at risk) and cancels them; rerun as `polymm smoke --confirm`"
        ),
        Some("cancel-all") => {
            let (client, _, _) = login(&cfg).await?;
            let r = client.cancel_all_orders().await?;
            info!(canceled = r.canceled.len(), not_canceled = r.not_canceled.len(), "cancel-all");
            Ok(())
        }
        _ => bail!(USAGE),
    }
}

async fn run(cfg: Config, live: bool) -> Result<()> {
    let mode = if live { "live" } else { "paper" };
    let ledger = Ledger::open(&cfg.data_dir, mode, cfg.daily_loss_limit)?;
    let gamma = gamma::Client::new(&cfg.gamma_host)?;
    let public = clob::Client::new(&cfg.clob_host, clob::Config::default())?;
    check_clock(&public).await?;

    let mut venues = Vec::new();
    let mut redeemer = None;
    // Every live venue shares this one client; see `AuthClient`.
    let mut live_client: Option<AuthClient> = None;
    let mut live_maker: Option<Address> = None;
    let mut heartbeat_task = None;
    let mut allowance_task = None;
    if live {
        let (client, signer, maker) = login(&cfg).await?;
        let client: AuthClient = Arc::new(client);
        info!(%maker, wallet = ?cfg.wallet, "authenticated");
        refresh_allowance(&client).await?;
        let free = read_balance(&client).await?;
        let needed = cfg.max_cost_per_market * Decimal::from(cfg.assets.len());
        if free.is_zero() {
            bail!("pUSD balance is 0 for {maker}; deposit before going live");
        }
        if free < needed {
            warn!(
                %free,
                %needed,
                "pUSD balance is below assets x POLYMM_MAX_COST_PER_MARKET; some bids will be rejected for balance"
            );
        }
        info!(%free, "pUSD balance");
        allowance_task = Some(tokio::spawn(keep_allowance_fresh(Arc::clone(&client))));
        // The dead-man switch must be armed before the first order goes out.
        let (hb, handle) = heartbeat::spawn(Arc::clone(&client));
        heartbeat_task = Some(handle);
        let armed = tokio::time::timeout(HEARTBEAT_ARM_TIMEOUT, async {
            while !hb.fresh() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
        if armed.is_err() {
            bail!("no CLOB heartbeat accepted within {HEARTBEAT_ARM_TIMEOUT:?}; refusing to trade without the dead-man switch");
        }
        info!("heartbeat accepted, dead-man switch armed");
        let limiter = Arc::new(OrderLimiter::default());
        for _ in &cfg.assets {
            venues.push(Venue::Live(LiveVenue {
                client: Arc::clone(&client),
                signer: signer.clone(),
                maker,
                batch_size: cfg.batch_size,
                limiter: Arc::clone(&limiter),
                heartbeat: Arc::clone(&hb),
                balance_rejections: Default::default(),
            }));
        }
        if cfg.auto_redeem && cfg.wallet == WalletKind::Eoa {
            redeemer = Some(Redeemer::new(&cfg.rpc_url, signer.clone()).await?);
        } else if cfg.auto_redeem {
            warn!("auto redeem only works for an EOA wallet; claim winnings from the Polymarket UI");
        }
        live_client = Some(client);
        live_maker = Some(maker);
    } else {
        for _ in &cfg.assets {
            venues.push(Venue::Paper(PaperVenue::default()));
        }
    }

    let exposure = cfg.max_cost_per_market * Decimal::from(cfg.assets.len());
    if cfg.daily_loss_limit < exposure {
        warn!(
            daily_loss_limit = %cfg.daily_loss_limit,
            %exposure,
            "the daily limit is below assets x per-market cap; one-sided fills across assets can halt the bot within a single window"
        );
    }
    info!(
        mode,
        assets = ?cfg.assets,
        k = %cfg.k,
        price_range = %format!("{}-{}", cfg.min_price, cfg.max_price),
        window = %format!("{}s-{}s", cfg.start_offset_s, cfg.stop_offset_s),
        refresh_ms = cfg.refresh_ms,
        max_cost_per_market = %cfg.max_cost_per_market,
        daily_loss_limit = %cfg.daily_loss_limit,
        "starting"
    );
    let assets = cfg.assets.clone();
    let stop_offset = cfg.stop_offset_s;
    let ctx = Arc::new(Ctx::new(cfg, gamma, public, ledger, redeemer));
    // Markets the previous run left unsettled. One its asset loop will quote
    // again is handed to that loop, so it settles once with both runs' fills;
    // every other one is settled now.
    let now = now_s();
    for (slug, pending) in ctx.ledger.restored_pending() {
        if assets.contains(&pending.asset) && now < pending.start + stop_offset {
            ctx.carried.lock().expect("carried lock").insert(slug, pending);
            continue;
        }
        let source = match &live_client {
            Some(client) => FillSource::Trades {
                client: Arc::clone(client),
                maker: live_maker.expect("maker set with live client"),
            },
            None => FillSource::Known(pending.fills.clone()),
        };
        engine::spawn_restored_settle(&ctx, slug, pending, source);
    }

    let mut tasks = Vec::new();
    for (i, (asset, venue)) in assets.into_iter().zip(venues).enumerate() {
        let phase = ASSET_PHASE * i as u32;
        tasks.push(tokio::spawn(engine::run_asset(Arc::clone(&ctx), asset, venue, phase)));
    }

    let mut sigterm = signal(SignalKind::terminate())?;
    let ended = tokio::select! {
        _ = tokio::signal::ctrl_c() => { info!("Ctrl-C, shutting down"); None }
        _ = sigterm.recv() => { info!("SIGTERM, shutting down"); None }
        (res, idx, _) = futures::future::select_all(tasks.iter_mut()) => {
            error!(task = idx, result = ?res.map_err(|e| e.to_string()), "an asset loop ended, shutting down");
            Some(idx)
        }
    };
    // A finished handle must not be awaited again.
    if let Some(idx) = ended {
        tasks.swap_remove(idx);
    }
    // Wait for the loops to actually stop, so no request of theirs lands
    // after the pull below.
    for t in &tasks {
        t.abort();
    }
    for t in tasks {
        let _ = tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, t).await;
    }
    if let Some(client) = &live_client {
        pull_active(client, &ctx).await;
    }
    // Orders are pulled; stopping heartbeats now only lets the exchange's
    // timeout cancel run on an empty book.
    if let Some(h) = heartbeat_task {
        h.abort();
    }
    if let Some(h) = allowance_task {
        h.abort();
    }
    wait_for_settles(&ctx).await;
    Ok(())
}

/// Cancels the markets that were being quoted and confirms each is empty,
/// falling back to cancel-all.
async fn pull_active(client: &AuthClient, ctx: &Ctx) {
    let markets: Vec<_> = ctx.active.lock().expect("active lock").iter().copied().collect();
    let mut failed = false;
    let is_empty = |market| async move {
        let request = OrdersRequest::builder().market(market).build();
        matches!(
            tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, client.orders(&request, None)).await,
            Ok(Ok(page)) if page.data.is_empty()
        )
    };
    for market in markets {
        let request = CancelMarketOrderRequest::builder().market(market).build();
        let cancelled =
            tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, client.cancel_market_orders(&request)).await;
        // Confirmed twice, like at the stop, in case a post was still in flight.
        let empty = is_empty(market).await && {
            tokio::time::sleep(SHUTDOWN_RECHECK).await;
            is_empty(market).await
        };
        match cancelled {
            Ok(Ok(r)) if empty => info!(%market, canceled = r.canceled.len(), "pulled orders"),
            _ => failed = true,
        }
    }
    if failed {
        warn!("a market cancel failed, cancelling every order on the account");
        match tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, client.cancel_all_orders()).await {
            Ok(Ok(r)) => info!(canceled = r.canceled.len(), "cancel-all"),
            _ => error!("cancel-all failed; check open orders on polymarket.com"),
        }
    }
}

/// Gives pending settles a chance to land in the ledger, so the kill switch
/// is right after a restart. A second Ctrl-C skips the wait.
async fn wait_for_settles(ctx: &Ctx) {
    ctx.settles.close();
    let n = ctx.settles.len();
    if n == 0 {
        return;
    }
    info!(pending = n, "waiting up to 10 minutes for markets to settle; Ctrl-C again to skip");
    tokio::select! {
        _ = ctx.settles.wait() => info!("all markets settled"),
        _ = tokio::signal::ctrl_c() => warn!(left = ctx.settles.len(), "skipped; those markets stay in the pending file and settle on the next start"),
        _ = tokio::time::sleep(SETTLE_GRACE) => warn!(left = ctx.settles.len(), "settle wait timed out; those markets stay in the pending file and settle on the next start"),
    }
}

/// Market windows come from the local clock, so a skewed clock would quote
/// into the last minute. Refuse to start rather than guess an offset.
async fn check_clock(public: &clob::Client<polymarket_client_sdk_v2::auth::state::Unauthenticated>) -> Result<()> {
    let server = tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, public.server_time())
        .await
        .context("server time request timed out")??;
    let skew = server - now_s() as i64;
    if skew.abs() > MAX_CLOCK_SKEW_S {
        bail!("local clock is {skew}s off the CLOB server; sync the system clock first");
    }
    Ok(())
}

/// Logs in. Sends no heartbeat: only `run` starts the heartbeat loop, so the
/// one-shot commands never arm the dead-man switch on a key a bot is using.
async fn login(cfg: &Config) -> Result<(RawClient, Signer, Address)> {
    let key = std::env::var(PRIVATE_KEY_VAR).with_context(|| format!("{PRIVATE_KEY_VAR} not set"))?;
    let signer = Signer::from_str(key.trim())?.with_chain_id(Some(POLYGON));
    let eoa = signer.address();

    let mut builder = clob::Client::new(&cfg.clob_host, clob::Config::default())?
        .authentication_builder(&signer);
    let maker = match cfg.wallet {
        WalletKind::Eoa => eoa,
        WalletKind::Proxy => {
            builder = builder.signature_type(SignatureType::Proxy);
            cfg.funder
                .or_else(|| derive_proxy_wallet(eoa, POLYGON))
                .context("cannot derive proxy wallet; set POLYMM_FUNDER")?
        }
        WalletKind::Safe => {
            builder = builder.signature_type(SignatureType::GnosisSafe);
            cfg.funder
                .or_else(|| derive_safe_wallet(eoa, POLYGON))
                .context("cannot derive safe wallet; set POLYMM_FUNDER")?
        }
        WalletKind::Deposit => {
            builder = builder.signature_type(SignatureType::Poly1271);
            let wallet = cfg
                .funder
                .context("POLYMM_WALLET=deposit needs POLYMM_FUNDER set to the Deposit Wallet address")?;
            check_deposit_owner(&cfg.rpc_url, wallet, eoa).await?;
            wallet
        }
    };
    if cfg.wallet != WalletKind::Eoa {
        builder = builder.funder(maker);
    }
    let client = builder.authenticate().await?;
    Ok((client, signer, maker))
}

/// A Deposit Wallet only honours orders signed by its owner. A private key
/// for any other address still logs in to the CLOB, and then every order is
/// rejected, so compare against the wallet's on-chain `owner()` up front.
async fn check_deposit_owner(rpc_url: &str, wallet: Address, signer: Address) -> Result<()> {
    use alloy::providers::{Provider as _, ProviderBuilder};
    const OWNER_SELECTOR: &str = "0x8da5cb5b";
    let provider = ProviderBuilder::new()
        .connect(rpc_url)
        .await
        .with_context(|| format!("connect {rpc_url}"))?;
    let call = serde_json::json!({ "to": wallet, "data": OWNER_SELECTOR });
    let reply = tokio::time::timeout(
        SHUTDOWN_CALL_TIMEOUT,
        provider.raw_request::<_, String>("eth_call".into(), (call, "latest")),
    )
    .await;
    let owner = match reply {
        Ok(Ok(hex)) => {
            let hex = hex.trim_start_matches("0x");
            if hex.len() < 40 {
                bail!("{wallet} returned no owner; is POLYMM_FUNDER really a Deposit Wallet?");
            }
            Address::from_str(&hex[hex.len() - 40..])?
        }
        Ok(Err(e)) => {
            warn!(error = %e, "could not read the Deposit Wallet owner; skipping the signer check");
            return Ok(());
        }
        Err(_) => {
            warn!("reading the Deposit Wallet owner timed out; skipping the signer check");
            return Ok(());
        }
    };
    if owner != signer {
        bail!(
            "POLYMARKET_PRIVATE_KEY belongs to {signer}, but Deposit Wallet {wallet} is owned by \
             {owner}; use the owner's private key"
        );
    }
    info!(%signer, %wallet, "private key matches the Deposit Wallet owner");
    Ok(())
}

/// Refreshes the exchange's cached collateral balance and allowance. Deposit
/// Wallet orders are rejected until this cache knows the wallet's allowance.
async fn refresh_allowance(client: &AuthClient) -> Result<()> {
    let request = UpdateBalanceAllowanceRequest::builder()
        .asset_type(AssetType::Collateral)
        .build();
    tokio::time::timeout(SHUTDOWN_CALL_TIMEOUT, client.update_balance_allowance(request))
        .await
        .context("balance allowance refresh timed out")??;
    Ok(())
}

async fn keep_allowance_fresh(client: AuthClient) {
    loop {
        tokio::time::sleep(ALLOWANCE_REFRESH).await;
        if let Err(e) = refresh_allowance(&client).await {
            warn!(error = %e, "balance allowance refresh failed");
            continue;
        }
        match read_balance(&client).await {
            // Winnings from a Deposit, Proxy or Safe wallet stay as tokens
            // until redeemed in the UI, so this falls as markets settle.
            Ok(free) => info!(%free, "pUSD balance"),
            Err(e) => warn!(error = %e, "balance read failed"),
        }
    }
}

/// Free pUSD per the exchange; the API reports it with 6 implied decimals.
async fn read_balance(client: &AuthClient) -> Result<Decimal> {
    let r = tokio::time::timeout(
        SHUTDOWN_CALL_TIMEOUT,
        client.balance_allowance(
            BalanceAllowanceRequest::builder()
                .asset_type(AssetType::Collateral)
                .build(),
        ),
    )
    .await
    .context("balance request timed out")??;
    Ok(r.balance / dec!(1_000_000))
}

async fn balance(cfg: &Config) -> Result<()> {
    let (client, signer, maker) = login(cfg).await?;
    let client: AuthClient = Arc::new(client);
    refresh_allowance(&client).await?;
    println!("signer {}", signer.address());
    let r = client
        .balance_allowance(BalanceAllowanceRequest::builder().asset_type(AssetType::Collateral).build())
        .await?;
    println!("wallet {maker}");
    // The API reports collateral with 6 implied decimals.
    println!("pUSD balance {}", r.balance / dec!(1_000_000));
    for (spender, allowance) in &r.allowances {
        println!("allowance {spender} {allowance}");
    }
    Ok(())
}

/// Summarises `<data>/<mode>-markets.jsonl` per UTC day and per asset.
fn report(cfg: &Config, mode: &str) -> Result<()> {
    use std::collections::BTreeMap;
    let path = cfg.data_dir.join(format!("{mode}-markets.jsonl"));
    // Markets with fills that have not settled yet (resolution takes a few
    // minutes after the close).
    let pending_path = cfg.data_dir.join(format!("{mode}-pending.json"));
    let pending: serde_json::Map<String, serde_json::Value> = std::fs::read_to_string(&pending_path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    if !pending.is_empty() {
        println!("waiting to settle: {}", pending.keys().cloned().collect::<Vec<_>>().join(", "));
    }
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            println!(
                "no settled {mode} markets yet in {} (a market settles a few minutes after it closes)",
                path.display()
            );
            return Ok(());
        }
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    #[derive(Default)]
    struct Agg {
        markets: u64,
        wins: u64,
        unresolved: u64,
        cost: Decimal,
        pnl: Decimal,
    }
    impl Agg {
        fn add(&mut self, cost: Decimal, pnl: Decimal, resolved: bool) {
            self.markets += 1;
            self.wins += u64::from(pnl > Decimal::ZERO);
            self.unresolved += u64::from(!resolved);
            self.cost += cost;
            self.pnl += pnl;
        }
        fn line(&self, label: &str) -> String {
            let roi = if self.cost.is_zero() {
                Decimal::ZERO
            } else {
                (self.pnl / self.cost * dec!(100)).round_dp(2)
            };
            format!(
                "{label:<12} {:>7} {:>6} {:>10} {:>10} {:>7}% {:>5}",
                self.markets,
                self.wins,
                self.cost.round_dp(2),
                self.pnl.round_dp(2),
                roi,
                self.unresolved
            )
        }
    }
    let (mut days, mut assets, mut all) = (BTreeMap::new(), BTreeMap::new(), Agg::default());
    for line in raw.lines() {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let num = |k: &str| v[k].as_str().and_then(|s| s.parse::<Decimal>().ok()).unwrap_or_default();
        let (cost, pnl) = (num("cost"), num("pnl"));
        let resolved = v["resolved"].as_bool().unwrap_or(true);
        let day = v["day"].as_str().unwrap_or("?").to_owned();
        let asset = v["asset"].as_str().unwrap_or("?").to_owned();
        days.entry(day).or_insert_with(Agg::default).add(cost, pnl, resolved);
        assets.entry(asset).or_insert_with(Agg::default).add(cost, pnl, resolved);
        all.add(cost, pnl, resolved);
    }
    let header = format!(
        "{:<12} {:>7} {:>6} {:>10} {:>10} {:>8} {:>5}",
        "", "markets", "wins", "cost", "pnl", "roi", "unres"
    );
    println!("{mode} ledger: {}", path.display());
    println!("{header}");
    for (day, a) in &days {
        println!("{}", a.line(day));
    }
    println!("{header}");
    for (asset, a) in &assets {
        println!("{}", a.line(asset));
    }
    println!("{}", all.line("total"));
    if mode == "paper" {
        println!("paper fills ignore queue position and assume consumed levels filled; numbers are rough");
    }
    Ok(())
}

/// Prints the ladder for one side and the capital it ties up, without touching
/// the network. Useful for picking k and the price range for a given bankroll.
fn print_ladder(cfg: &Config, top: Option<&String>) -> Result<()> {
    let top: Decimal = top.map(|s| s.parse()).transpose()?.unwrap_or(dec!(0.50));
    let params = LadderParams {
        k: cfg.k,
        min_price: cfg.min_price,
        max_price: cfg.max_price,
        tick: dec!(0.01),
        min_size: dec!(5),
    };
    let up = ladder::build(&params, top);
    let down = ladder::build(&params, Decimal::ONE - top - dec!(0.01));
    println!("k={} top={top} range={}-{}", cfg.k, cfg.min_price, cfg.max_price);
    println!("{:>6} {:>9} {:>9}", "price", "shares", "usd");
    for l in &up {
        println!("{:>6} {:>9} {:>9}", l.price, l.size, l.cost().round_dp(2));
    }
    let side = ladder::total_cost(&up);
    let both = side + ladder::total_cost(&down);
    println!("one side (UP from {top}): {} levels, ${}", up.len(), side.round_dp(2));
    println!("both sides, one market: ${}", both.round_dp(2));
    println!(
        "both sides x {} assets: ${}",
        cfg.assets.len(),
        (both * Decimal::from(cfg.assets.len())).round_dp(2)
    );
    println!(
        "POLYMM_MAX_COST_PER_MARKET=${} keeps the levels nearest the top that fit",
        cfg.max_cost_per_market
    );
    Ok(())
}
