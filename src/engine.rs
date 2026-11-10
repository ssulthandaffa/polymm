//! Per-asset loop: one 5 minute market at a time, a ladder of maker bids on
//! both sides, refreshed every few seconds, pulled before the close, held to
//! resolution.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use polymarket_client_sdk_v2::auth::state::Unauthenticated;
use polymarket_client_sdk_v2::clob;
use polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest;
use polymarket_client_sdk_v2::gamma;
use polymarket_client_sdk_v2::types::{B256, Decimal, U256};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::task::TaskTracker;
use tracing::{error, info, warn};

use crate::book::BookView;
use crate::config::Config;
use crate::ladder::{self, LadderParams, Level};
use crate::ledger::{Ledger, MarketResult, Pending, utc_day};
use crate::market::{self, Market, Outcome};
use crate::redeem::Redeemer;
use crate::venue::{FillSource, Fills, RestingOrder, Venue};

/// Upper bound for one REST call; the SDK sets no HTTP timeout of its own.
const CALL_TIMEOUT: Duration = Duration::from_secs(5);
/// One refresh cycle may sign and post a full ladder, so it gets more room.
const CYCLE_TIMEOUT: Duration = Duration::from_secs(8);
/// No new orders in a cycle that starts this close to the stop.
const POST_MARGIN: Duration = Duration::from_secs(1);
/// Live only: how often the fill estimate is reset to the trade history.
const RECONCILE_EVERY: u32 = 5;
/// Live only: final-state lookups for departed orders per cycle; the rest
/// wait for the next cycle, still booked as fully filled.
const LOOKUPS_PER_CYCLE: usize = 20;
/// Time a cycle may spend on those lookups.
const LOOKUP_BUDGET: Duration = Duration::from_millis(1500);
const PULL_RETRY: Duration = Duration::from_secs(2);
/// A post already in flight when the stop hits can land after the first
/// empty read, so the empty book is confirmed twice this far apart.
const PULL_RECHECK: Duration = Duration::from_millis(1500);
const SETTLE_RETRY: Duration = Duration::from_secs(15);
const RESOLUTION_POLL: Duration = Duration::from_secs(20);
const RESOLUTION_TIMEOUT_S: u64 = 60 * 60;

pub struct Ctx {
    pub cfg: Config,
    pub gamma: gamma::Client,
    pub public: clob::Client<Unauthenticated>,
    pub ledger: Ledger,
    pub redeemer: Option<Redeemer>,
    pub settles: TaskTracker,
    /// Markets currently being quoted, so shutdown can pull their orders.
    pub active: Mutex<HashSet<B256>>,
    /// Unsettled markets from the previous run that are still quotable; the
    /// asset loop takes them over so one market never settles twice.
    pub carried: Mutex<HashMap<String, Pending>>,
    /// Slugs with a settle running.
    settling: Mutex<HashSet<String>>,
}

impl Ctx {
    pub fn new(cfg: Config, gamma: gamma::Client, public: clob::Client<Unauthenticated>, ledger: Ledger, redeemer: Option<Redeemer>) -> Self {
        Self {
            cfg,
            gamma,
            public,
            ledger,
            redeemer,
            settles: TaskTracker::new(),
            active: Mutex::new(HashSet::new()),
            carried: Mutex::new(HashMap::new()),
            settling: Mutex::new(HashSet::new()),
        }
    }
}

/// Holds a slug in `Ctx::settling` for as long as its settle runs.
struct SettleClaim {
    ctx: Arc<Ctx>,
    slug: String,
}

impl SettleClaim {
    fn take(ctx: &Arc<Ctx>, slug: &str) -> Option<Self> {
        let fresh = ctx.settling.lock().expect("settling lock").insert(slug.to_owned());
        fresh.then(|| Self {
            ctx: Arc::clone(ctx),
            slug: slug.to_owned(),
        })
    }
}

impl Drop for SettleClaim {
    fn drop(&mut self) {
        if let Ok(mut s) = self.ctx.settling.lock() {
            s.remove(&self.slug);
        }
    }
}

/// Settles a market from an earlier run, unless a settle for it already runs.
pub fn spawn_restored_settle(ctx: &Arc<Ctx>, slug: String, pending: Pending, source: FillSource) {
    let Some(claim) = SettleClaim::take(ctx, &slug) else {
        warn!(%slug, "settle already running, restored entry skipped");
        return;
    };
    let ctx2 = Arc::clone(ctx);
    ctx.settles.spawn(async move {
        let _claim = claim;
        settle_restored(ctx2, slug, pending, source).await;
    });
}

pub fn now_s() -> u64 {
    now_ms() / 1000
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// The tokio instant matching a wall-clock unix second.
fn instant_at(ts: u64) -> Instant {
    Instant::now() + Duration::from_millis((ts * 1000).saturating_sub(now_ms()))
}

async fn sleep_until(ts: u64) {
    tokio::time::sleep_until(instant_at(ts)).await;
}

/// Runs forever; the caller treats a return or panic as fatal. `phase`
/// offsets this loop's cycles from the other assets', so their posts do not
/// all draw on the shared rate budget in the same instant.
pub async fn run_asset(ctx: Arc<Ctx>, asset: String, mut venue: Venue, phase: Duration) {
    loop {
        let now = now_s();
        let mut start = market::window_start(now);
        if now >= start + ctx.cfg.stop_offset_s {
            start += market::WINDOW_S;
        }
        // Carried entries this loop will never quote (their window passed
        // before it got there) are settled instead of left pending.
        let missed: Vec<(String, Pending)> = {
            let mut c = ctx.carried.lock().expect("carried lock");
            let slugs: Vec<String> = c
                .iter()
                .filter(|(_, p)| p.asset == asset && p.start < start)
                .map(|(s, _)| s.clone())
                .collect();
            slugs.into_iter().filter_map(|s| c.remove(&s).map(|p| (s, p))).collect()
        };
        for (slug, p) in missed {
            spawn_restored_settle(&ctx, slug, p.clone(), venue.source_for(p.fills));
        }

        sleep_until(start + ctx.cfg.start_offset_s).await;
        tokio::time::sleep(phase).await;
        let slug = market::slug(&asset, start);
        let carried = ctx.carried.lock().expect("carried lock").remove(&slug);

        if ctx.ledger.halted(now_s()) {
            let t = ctx.ledger.today(now_s());
            warn!(%asset, pnl = %t.pnl, at_risk = %t.pending, "daily loss limit hit, sitting out this market");
            if let Some(p) = carried {
                spawn_restored_settle(&ctx, slug, p.clone(), venue.source_for(p.fills));
            }
            sleep_until(start + market::WINDOW_S).await;
            continue;
        }

        let Some(m) = fetch_with_retry(&ctx.gamma, &asset, start).await else {
            if let Some(p) = carried {
                spawn_restored_settle(&ctx, slug, p.clone(), venue.source_for(p.fills));
            }
            sleep_until(start + market::WINDOW_S).await;
            continue;
        };

        let seed = carried.map(|p| p.fills).unwrap_or_default();
        if !seed.cost.is_zero() {
            info!(slug = %m.slug, est_cost = %seed.cost, "resuming market from previous run");
        }
        venue.seed(&seed);
        info!(slug = %m.slug, "quoting");
        ctx.active.lock().expect("active lock").insert(m.condition_id);
        let estimate = quote_market(&ctx, &mut venue, &m, seed).await;
        pull_orders(&mut venue, &m).await;
        ctx.active.lock().expect("active lock").remove(&m.condition_id);
        info!(slug = %m.slug, est_cost = %estimate.cost, "stopped quoting");

        let source = venue.finish();
        let Some(claim) = SettleClaim::take(&ctx, &m.slug) else {
            warn!(slug = %m.slug, "settle already running for this market");
            continue;
        };
        let ctx2 = Arc::clone(&ctx);
        ctx.settles.spawn(async move {
            let _claim = claim;
            settle(ctx2, m, source, estimate).await;
        });
    }
}

async fn fetch_with_retry(gamma: &gamma::Client, asset: &str, start: u64) -> Option<Market> {
    for attempt in 1..=5 {
        match timeout(CALL_TIMEOUT, market::fetch(gamma, asset, start)).await {
            Ok(Ok(m)) => return Some(m),
            Ok(Err(e)) => warn!(asset, start, attempt, error = %e, "market lookup failed"),
            Err(_) => warn!(asset, start, attempt, "market lookup timed out"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    None
}

/// Quotes until the stop and returns the estimated fills. `seed` holds fills
/// an earlier run already made in this market.
async fn quote_market(ctx: &Ctx, venue: &mut Venue, m: &Market, seed: Fills) -> Fills {
    let cfg = &ctx.cfg;
    let params = LadderParams {
        k: cfg.k,
        min_price: cfg.min_price,
        max_price: cfg.max_price,
        tick: m.tick,
        min_size: m.min_size,
    };
    let stop = instant_at(m.start + cfg.stop_offset_s);
    let refresh = Duration::from_millis(cfg.refresh_ms);
    let mut tracker = FillTracker::default();
    tracker.seed(seed);
    let mut n: u32 = 0;

    while Instant::now() < stop {
        let started = Instant::now();
        // The first pass also picks up fills from before a restart.
        if venue.is_live() && n.is_multiple_of(RECONCILE_EVERY) {
            reconcile(venue, m, &mut tracker, stop).await;
        }
        let allow_post = Instant::now() + POST_MARGIN < stop;
        let deadline = (Instant::now() + CYCLE_TIMEOUT).min(stop);
        match timeout_at(deadline, cycle(ctx, venue, m, &params, &mut tracker, allow_post)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "cycle failed"),
            // A cycle that runs into the stop is cut there on purpose.
            Err(_) if deadline >= stop => tracing::debug!(slug = %m.slug, "cycle cut at the stop"),
            Err(_) => warn!(slug = %m.slug, "cycle timed out"),
        }
        ctx.ledger.set_pending(&m.slug, pending_for(m, &tracker));
        n += 1;
        tokio::time::sleep_until((started + refresh).min(stop)).await;
    }
    tracker.total()
}

fn pending_for(m: &Market, tracker: &FillTracker) -> Pending {
    Pending {
        asset: m.asset.clone(),
        start: m.start,
        fills: tracker.total(),
        worst_loss: Some(tracker.worst_loss()),
    }
}

/// Raises the estimate to the exchange's trade history when that shows more,
/// which catches fills the order list cannot see (before a restart, partial
/// fills on orders that were then cancelled). Never lowers it, so stale or
/// mis-attributed trade data cannot reopen the budget. Capped at the stop.
async fn reconcile(venue: &Venue, m: &Market, tracker: &mut FillTracker, stop: Instant) {
    let deadline = (Instant::now() + CALL_TIMEOUT).min(stop);
    match timeout_at(deadline, venue.exchange_fills(m)).await {
        Ok(Ok(Some(trades))) => {
            let estimate = tracker.total();
            if trades.cost > estimate.cost {
                info!(slug = %m.slug, estimate = %estimate.cost, trades = %trades.cost, "fill estimate raised to trade history");
            }
            tracker.set_floor(trades);
        }
        Ok(Ok(None)) => {}
        Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "trade reconcile failed"),
        Err(_) => warn!(slug = %m.slug, "trade reconcile timed out"),
    }
}

async fn cycle(
    ctx: &Ctx,
    venue: &mut Venue,
    m: &Market,
    params: &LadderParams,
    tracker: &mut FillTracker,
    allow_post: bool,
) -> Result<()> {
    let open = venue.open_orders(m).await?;

    let requests = [m.up, m.down].map(|t| OrderBookSummaryRequest::builder().token_id(t).build());
    let books = ctx.public.order_books(&requests).await?;
    let book_for = |token: U256| books.iter().find(|b| b.asset_id == token);
    let (Some(up_book), Some(down_book)) = (book_for(m.up), book_for(m.down)) else {
        anyhow::bail!("order book missing a side");
    };
    // Only live orders rest in the real book; paper orders must not be subtracted.
    let own = |token| {
        if venue.is_live() {
            own_bids(&open, token)
        } else {
            HashMap::new()
        }
    };
    let up_view = BookView::new(up_book, &own(m.up));
    let down_view = BookView::new(down_book, &own(m.down));

    venue.observe(m, &up_view, &down_view);
    // The simulator may have filled orders; re-read so the diff sees it.
    let open = if venue.is_live() {
        open
    } else {
        venue.open_orders(m).await?
    };
    // After the simulator ran, so the budget below already counts this cycle's fills.
    tracker.update(m, &open);
    let mut open = open;
    if venue.is_live() {
        let ids = tracker.next_lookups(LOOKUPS_PER_CYCLE);
        if !ids.is_empty() {
            // Bounded, so slow lookups never starve the cancels and the kill
            // switch below; unanswered ids stay booked as filled and retry.
            let states = venue.final_state(&ids, Instant::now() + LOOKUP_BUDGET).await;
            let listed: HashSet<String> = open.iter().map(|o| o.id.clone()).collect();
            open.extend(
                tracker
                    .resolve(m, &states)
                    .into_iter()
                    .filter(|o| !listed.contains(&o.id)),
            );
        }
    } else {
        tracker.trust_departures();
    }

    let halted = ctx.ledger.halted(now_s());
    // A stale heartbeat means the exchange may cancel everything any moment;
    // pull the ladder rather than leave orders that might vanish unseen.
    let heartbeat_ok = venue.heartbeat_fresh();
    if !heartbeat_ok {
        warn!(slug = %m.slug, "CLOB heartbeat stale, pulling the ladder until it recovers");
    }
    let filled = tracker.total().cost;
    let budget = if halted || !allow_post || !heartbeat_ok {
        Decimal::ZERO
    } else {
        (ctx.cfg.max_cost_per_market - filled).max(Decimal::ZERO)
    };
    let ladder_for = |view: &BookView| {
        view.ladder_top(m.tick)
            .map(|top| ladder::build(params, top))
            .unwrap_or_default()
    };
    let (up, down) = ladder::fit_budget(ladder_for(&up_view), ladder_for(&down_view), budget);

    let desired = interleave(m, up, down);
    let (to_cancel, to_post) = diff(&open, &desired);

    if !to_cancel.is_empty() {
        let cancelled = venue.cancel(&to_cancel).await?;
        tracker.cancelled(&cancelled);
    }
    let posted = if to_post.is_empty() {
        0
    } else {
        let accepted = venue.post(m, &to_post).await?;
        tracker.posted(&accepted);
        accepted.len()
    };
    tracing::debug!(
        slug = %m.slug,
        up_top = ?up_view.ladder_top(m.tick),
        down_top = ?down_view.ladder_top(m.tick),
        resting = open.len(),
        %filled,
        %budget,
        halted,
        cancelled = to_cancel.len(),
        posted,
        "cycle"
    );
    Ok(())
}

/// Cancels the market's orders and confirms, twice, that none are left,
/// retrying until just before the close. If that never succeeds, cancels
/// everything on the account.
async fn pull_orders(venue: &mut Venue, m: &Market) {
    let give_up = instant_at(m.end().saturating_sub(5));
    let mut confirmed_once = false;
    loop {
        match timeout(CALL_TIMEOUT, venue.cancel_market(m)).await {
            Ok(Ok(())) => match timeout(CALL_TIMEOUT, venue.open_orders(m)).await {
                Ok(Ok(open)) if open.is_empty() => {
                    if confirmed_once || !venue.is_live() {
                        return;
                    }
                    confirmed_once = true;
                    tokio::time::sleep(PULL_RECHECK).await;
                    continue;
                }
                Ok(Ok(open)) => warn!(slug = %m.slug, left = open.len(), "orders still open after cancel"),
                Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "could not confirm cancel"),
                Err(_) => warn!(slug = %m.slug, "confirming cancel timed out"),
            },
            Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "cancel_market failed"),
            Err(_) => warn!(slug = %m.slug, "cancel_market timed out"),
        }
        confirmed_once = false;
        if Instant::now() >= give_up {
            break;
        }
        tokio::time::sleep(PULL_RETRY).await;
    }
    error!(slug = %m.slug, "could not confirm orders pulled, cancelling every order on the account");
    match timeout(CALL_TIMEOUT, venue.cancel_all()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => error!(error = %e, "cancel-all failed"),
        Err(_) => error!("cancel-all timed out"),
    }
}

/// UP and DOWN levels alternately, each side nearest its top first, so when
/// the rate budget cuts a cycle's posts short both sides still get quoted.
fn interleave(m: &Market, up: Vec<Level>, down: Vec<Level>) -> Vec<(U256, Level)> {
    let mut out = Vec::with_capacity(up.len() + down.len());
    let (mut u, mut d) = (up.into_iter(), down.into_iter());
    loop {
        match (u.next(), d.next()) {
            (None, None) => break,
            (a, b) => {
                out.extend(a.map(|l| (m.up, l)));
                out.extend(b.map(|l| (m.down, l)));
            }
        }
    }
    out
}

fn own_bids(open: &[RestingOrder], token: U256) -> HashMap<Decimal, Decimal> {
    let mut map = HashMap::new();
    for o in open.iter().filter(|o| o.token == token) {
        *map.entry(o.price.normalize()).or_insert(Decimal::ZERO) += o.remaining();
    }
    map
}

/// Keeps a resting order when its level is still wanted (queue priority),
/// cancels levels that left the ladder or duplicate a level, and posts the
/// levels that have no order, which also refills levels that just filled.
fn diff(open: &[RestingOrder], desired: &[(U256, Level)]) -> (Vec<String>, Vec<(U256, Level)>) {
    let wanted: HashSet<(U256, Decimal)> =
        desired.iter().map(|(t, l)| (*t, l.price.normalize())).collect();
    let mut have = HashSet::new();
    let mut cancel = Vec::new();
    for o in open {
        let key = (o.token, o.price.normalize());
        if !wanted.contains(&key) || !have.insert(key) {
            cancel.push(o.id.clone());
        }
    }
    let post = desired
        .iter()
        .filter(|(t, l)| !have.contains(&(*t, l.price.normalize())))
        .copied()
        .collect();
    (cancel, post)
}

/// Fill estimate within one market, for the per-market budget and the kill
/// switch. `orders` counts matched sizes from the exchange's order data. An
/// order that leaves the open list is booked as fully filled at once, which
/// is the safe value if the cycle is cut short, and corrected down once a
/// lookup of its final state succeeds; failed lookups are retried each cycle.
/// `floor` is the latest trade history, which also sees what the order data
/// cannot (fills before a restart, partial fills on orders we then
/// cancelled). The total is the larger of the two, never their sum, so
/// nothing is counted twice and stale trade data cannot lower it. Settle
/// recomputes the real fills.
#[derive(Default)]
struct FillTracker {
    known: HashMap<String, RestingOrder>,
    /// Left the list and booked as fully filled, awaiting a final-state lookup.
    unresolved: HashMap<String, RestingOrder>,
    /// Lookup rotation, so ids whose lookups keep failing do not starve the rest.
    lookup_queue: std::collections::VecDeque<String>,
    orders: Fills,
    floor: Fills,
    /// After a restart the first listing is a baseline: those orders' matched
    /// sizes are already in the seeded fills.
    baseline_next: bool,
}

fn larger(a: &Fills, b: &Fills) -> Fills {
    if a.cost >= b.cost { a.clone() } else { b.clone() }
}

impl FillTracker {
    fn total(&self) -> Fills {
        larger(&self.orders, &self.floor)
    }

    /// The larger worst case of the two sources. Picking one `Fills` by cost
    /// could pick the side with more (possibly assumed) hedge shares.
    fn worst_loss(&self) -> Decimal {
        self.orders.worst_loss().max(self.floor.worst_loss())
    }

    /// Fills an earlier run made in this market.
    fn seed(&mut self, saved: Fills) {
        self.baseline_next = !saved.cost.is_zero();
        self.orders = saved;
    }

    /// Latest trade history; a lower reading than before is ignored.
    fn set_floor(&mut self, trades: Fills) {
        self.floor = larger(&self.floor, &trades);
    }

    /// Books matched-size increases on listed orders, and books every known
    /// order that left the list as fully filled, queueing it for a lookup.
    fn update(&mut self, m: &Market, open: &[RestingOrder]) {
        if std::mem::take(&mut self.baseline_next) {
            for o in open {
                self.known.insert(o.id.clone(), o.clone());
            }
            return;
        }
        let open_ids: HashSet<&str> = open.iter().map(|o| o.id.as_str()).collect();
        let gone_ids: Vec<String> = self
            .known
            .keys()
            .filter(|id| !open_ids.contains(id.as_str()))
            .cloned()
            .collect();
        for id in gone_ids {
            if let Some(o) = self.known.remove(&id) {
                self.orders.add(m, o.token, o.price, o.remaining());
                self.lookup_queue.push_back(id.clone());
                self.unresolved.insert(id, o);
            }
        }
        for o in open {
            // Back in the listing before its lookup: undo the assumed full fill.
            if let Some(u) = self.unresolved.remove(&o.id) {
                self.orders.add(m, u.token, u.price, -u.remaining());
                self.known.insert(u.id.clone(), u);
            }
            let prev = self.known.get(&o.id).map(|k| k.matched).unwrap_or_default();
            if o.matched > prev {
                self.orders.add(m, o.token, o.price, o.matched - prev);
            }
            self.known.insert(o.id.clone(), o.clone());
        }
    }

    /// Up to `limit` order ids waiting for a final-state lookup, rotating so
    /// each gets a turn. Picked ids go to the back; resolved ones drop out
    /// when they come round again.
    fn next_lookups(&mut self, limit: usize) -> Vec<String> {
        let mut picked = Vec::new();
        let mut scanned = 0;
        let len = self.lookup_queue.len();
        while picked.len() < limit && scanned < len {
            scanned += 1;
            let Some(id) = self.lookup_queue.pop_front() else {
                break;
            };
            if self.unresolved.contains_key(&id) {
                self.lookup_queue.push_back(id.clone());
                picked.push(id);
            }
        }
        picked
    }

    /// Applies looked-up final states: corrects the assumed full fill down to
    /// the real matched size, and puts orders that are in fact still live
    /// back under tracking. Returns those, so the caller's diff sees them.
    fn resolve(
        &mut self,
        m: &Market,
        states: &HashMap<String, (Decimal, bool)>,
    ) -> Vec<RestingOrder> {
        let mut still_live = Vec::new();
        for (id, (matched, live)) in states {
            let Some(o) = self.unresolved.remove(id) else {
                continue;
            };
            // max/min rather than clamp, which panics if the venue ever
            // reports matched above original.
            let matched = (*matched).max(o.matched).min(o.original);
            let overbooked = o.original - matched;
            if overbooked > Decimal::ZERO {
                self.orders.add(m, o.token, o.price, -overbooked);
            }
            if *live {
                let o = RestingOrder { matched, ..o };
                self.known.insert(o.id.clone(), o.clone());
                still_live.push(o);
            }
        }
        still_live
    }

    /// Paper orders only leave the list fully filled or cancelled by us, so
    /// the assumed full fill is exact and needs no lookup.
    fn trust_departures(&mut self) {
        self.unresolved.clear();
        self.lookup_queue.clear();
    }

    /// Registers new orders right away, so one that fills before the next
    /// poll still counts against the budget when it disappears.
    fn posted(&mut self, orders: &[RestingOrder]) {
        for o in orders {
            self.known.insert(o.id.clone(), o.clone());
        }
    }

    /// Only ids the venue confirmed as cancelled; a refused cancel means the
    /// order filled, and the next update books it when it disappears.
    fn cancelled(&mut self, ids: &[String]) {
        for id in ids {
            self.known.remove(id);
        }
    }
}

/// Settles a market left unsettled by the previous run. If the market cannot
/// be found before the resolution deadline, books the saved fills as a full
/// loss so the entry never lingers.
async fn settle_restored(ctx: Arc<Ctx>, slug: String, pending: Pending, source: FillSource) {
    let deadline = pending.start + market::WINDOW_S + RESOLUTION_TIMEOUT_S;
    let m = loop {
        if let Some(m) = fetch_with_retry(&ctx.gamma, &pending.asset, pending.start).await {
            break m;
        }
        if now_s() > deadline {
            error!(%slug, "restored market never found, booking its saved fills as a full loss");
            let result = MarketResult {
                day: utc_day(pending.start),
                settled_at: now_s(),
                asset: pending.asset.clone(),
                slug: slug.clone(),
                resolved: false,
                winner: None,
                up_shares: pending.fills.up_shares,
                down_shares: pending.fills.down_shares,
                cost: pending.fills.cost.round_dp(4),
                payout: Decimal::ZERO,
                pnl: (-pending.fills.cost).round_dp(4),
            };
            if let Err(e) = ctx.ledger.record(&result) {
                error!(%slug, error = %e, "ledger write failed");
            }
            return;
        }
        warn!(%slug, "restored market lookup failed, retrying");
        tokio::time::sleep(SETTLE_RETRY).await;
    };
    info!(%slug, est_cost = %pending.fills.cost, "settling market from previous run");
    settle(ctx, m, source, pending.fills).await;
}

async fn settle(ctx: Arc<Ctx>, m: Market, source: FillSource, estimate: Fills) {
    sleep_until(m.end() + 5).await;
    let deadline = m.end() + RESOLUTION_TIMEOUT_S;

    let fills = loop {
        match timeout(CALL_TIMEOUT * 2, source.resolve(&m)).await {
            Ok(Ok(f)) => break f,
            Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "reading fills failed"),
            Err(_) => warn!(slug = %m.slug, "reading fills timed out"),
        }
        if now_s() > deadline {
            error!(slug = %m.slug, est_cost = %estimate.cost, "gave up reading fills, settling on the estimate");
            break estimate.clone();
        }
        tokio::time::sleep(SETTLE_RETRY).await;
    };
    // The order data saw more filled than the trade history reports: the
    // trades may not be attributed to us as expected. Book the larger, so a
    // loss is never dropped from the kill switch.
    let fills = if estimate.cost > fills.cost + Decimal::new(1, 2) {
        warn!(
            slug = %m.slug,
            trades = %fills.cost,
            orders = %estimate.cost,
            "trade history shows fewer fills than the order data; settling on the order data"
        );
        estimate
    } else {
        fills
    };
    if fills.cost.is_zero() {
        ctx.ledger.clear_pending(&m.slug);
        info!(slug = %m.slug, "no fills");
        return;
    }
    // Pending now reflects the real fills until the result is recorded.
    ctx.ledger.set_pending(
        &m.slug,
        Pending {
            asset: m.asset.clone(),
            start: m.start,
            fills: fills.clone(),
            worst_loss: None,
        },
    );

    let winner = loop {
        match timeout(CALL_TIMEOUT, market::resolution(&ctx.gamma, &m)).await {
            Ok(Ok(Some(w))) => break Some(w),
            Ok(Ok(None)) => {}
            Ok(Err(e)) => warn!(slug = %m.slug, error = %e, "resolution lookup failed"),
            Err(_) => warn!(slug = %m.slug, "resolution lookup timed out"),
        }
        if now_s() > deadline {
            break None;
        }
        tokio::time::sleep(RESOLUTION_POLL).await;
    };

    let payout = match winner {
        Some(Outcome::Up) => fills.up_shares,
        Some(Outcome::Down) => fills.down_shares,
        None => Decimal::ZERO,
    };
    let result = MarketResult {
        day: utc_day(m.start),
        settled_at: now_s(),
        asset: m.asset.clone(),
        slug: m.slug.clone(),
        resolved: winner.is_some(),
        winner,
        up_shares: fills.up_shares,
        down_shares: fills.down_shares,
        cost: fills.cost.round_dp(4),
        payout,
        pnl: (payout - fills.cost).round_dp(4),
    };
    match winner {
        Some(w) => info!(slug = %m.slug, winner = ?w, cost = %result.cost, pnl = %result.pnl, "settled"),
        None => warn!(slug = %m.slug, cost = %result.cost, "no resolution in time, booked as a full loss"),
    }
    if let Err(e) = ctx.ledger.record(&result) {
        error!(slug = %m.slug, error = %e, "ledger write failed (totals still updated in memory)");
    }
    let t = ctx.ledger.today(now_s());
    info!(day_pnl = %t.pnl, markets = t.markets, at_risk = %t.pending, "today");

    if payout > Decimal::ZERO
        && let Some(r) = &ctx.redeemer
    {
        r.redeem(&m).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::types::dec;

    fn market() -> Market {
        Market {
            asset: "btc".into(),
            slug: "btc-updown-5m-0".into(),
            start: 0,
            condition_id: B256::ZERO,
            up: U256::from(1),
            down: U256::from(2),
            tick: dec!(0.01),
            min_size: dec!(5),
        }
    }

    fn order(id: &str, token: u64, price: Decimal) -> RestingOrder {
        RestingOrder {
            id: id.into(),
            token: U256::from(token),
            price,
            original: dec!(10),
            matched: dec!(0),
        }
    }

    fn level(price: Decimal) -> Level {
        Level { price, size: dec!(10) }
    }

    #[test]
    fn diff_keeps_wanted_cancels_stale_posts_missing() {
        let open = vec![
            order("a", 1, dec!(0.40)),
            order("b", 1, dec!(0.45)),
            order("c", 1, dec!(0.40)),
        ];
        let desired = vec![(U256::from(1), level(dec!(0.4))), (U256::from(1), level(dec!(0.39)))];
        let (cancel, post) = diff(&open, &desired);
        assert_eq!(cancel, vec!["b".to_string(), "c".to_string()]);
        assert_eq!(post.len(), 1);
        assert_eq!(post[0].1.price, dec!(0.39));
    }

    #[test]
    fn interleave_alternates_sides() {
        let m = market();
        let up = vec![level(dec!(0.50)), level(dec!(0.49)), level(dec!(0.48))];
        let down = vec![level(dec!(0.49))];
        let tokens: Vec<u64> = interleave(&m, up, down)
            .iter()
            .map(|(t, _)| t.to::<u64>())
            .collect();
        assert_eq!(tokens, vec![1, 2, 1, 1]);
    }

    #[test]
    fn diff_with_empty_ladder_cancels_everything() {
        let open = vec![order("a", 1, dec!(0.40)), order("b", 2, dec!(0.55))];
        let (cancel, post) = diff(&open, &[]);
        assert_eq!(cancel.len(), 2);
        assert!(post.is_empty());
    }

    /// One poll: update from the listing, then book departed orders using
    /// the given final states (none means every lookup failed).
    fn poll(t: &mut FillTracker, m: &Market, open: &[RestingOrder], states: &[(&str, Decimal, bool)]) {
        let states: HashMap<String, (Decimal, bool)> =
            states.iter().map(|(id, q, live)| ((*id).to_string(), (*q, *live))).collect();
        t.update(m, open);
        t.resolve(m, &states);
    }

    #[test]
    fn vanished_order_with_failed_lookup_counts_as_filled() {
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5)), order("b", 1, dec!(0.4))], &[]);
        t.cancelled(&["b".to_string()]);
        poll(&mut t, &m, &[], &[]);
        assert_eq!(t.total().cost, dec!(5.0));
        assert_eq!(t.total().up_shares, dec!(10));
    }

    #[test]
    fn vanished_order_uses_its_looked_up_fill() {
        // Cancelled by the exchange after 4 of 10 shares filled.
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        poll(&mut t, &m, &[], &[("a", dec!(4), false)]);
        assert_eq!(t.total().cost, dec!(2.0));
    }

    #[test]
    fn order_missing_from_one_listing_stays_tracked() {
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        poll(&mut t, &m, &[], &[("a", dec!(0), true)]);
        assert!(t.total().cost.is_zero());
        poll(&mut t, &m, &[], &[]);
        assert_eq!(t.total().cost, dec!(5.0));
    }

    #[test]
    fn order_that_fills_before_first_poll_counts() {
        let m = market();
        let mut t = FillTracker::default();
        t.posted(&[order("a", 1, dec!(0.5))]);
        poll(&mut t, &m, &[], &[]);
        assert_eq!(t.total().cost, dec!(5.0));
    }

    #[test]
    fn partial_fill_counts_once() {
        let m = market();
        let mut t = FillTracker::default();
        let mut o = order("a", 1, dec!(0.5));
        poll(&mut t, &m, std::slice::from_ref(&o), &[]);
        o.matched = dec!(4);
        poll(&mut t, &m, std::slice::from_ref(&o), &[]);
        poll(&mut t, &m, std::slice::from_ref(&o), &[]);
        assert_eq!(t.total().cost, dec!(2.0));
    }

    fn fills(up: Decimal, down: Decimal, cost: Decimal) -> Fills {
        Fills {
            up_shares: up,
            down_shares: down,
            cost,
        }
    }

    #[test]
    fn trade_floor_and_order_data_never_add_up() {
        // "a" filled: trades and the order lookup both see it.
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5)), order("b", 2, dec!(0.4))], &[]);
        t.set_floor(fills(dec!(10), dec!(0), dec!(5.0)));
        poll(&mut t, &m, &[order("b", 2, dec!(0.4))], &[("a", dec!(10), false)]);
        assert_eq!(t.total().cost, dec!(5.0));
    }

    #[test]
    fn trade_floor_catches_what_orders_missed() {
        // A partial fill on an order we then cancelled never shows in the listing.
        let mut t = FillTracker::default();
        t.set_floor(fills(dec!(4), dec!(0), dec!(2.0)));
        assert_eq!(t.total().cost, dec!(2.0));
    }

    #[test]
    fn stale_trades_never_lower_the_total() {
        let m = market();
        let mut t = FillTracker::default();
        t.set_floor(fills(dec!(10), dec!(0), dec!(5.0)));
        t.set_floor(fills(dec!(0), dec!(0), dec!(0)));
        assert_eq!(t.total().cost, dec!(5.0));
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        assert_eq!(t.total().cost, dec!(5.0));
    }

    #[test]
    fn cycle_cut_before_lookup_keeps_the_safe_value() {
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        // The cycle is dropped right after update(): no resolve ever runs.
        t.update(&m, &[]);
        assert_eq!(t.total().cost, dec!(5.0));
        // A later cycle's lookup still corrects it.
        assert_eq!(t.next_lookups(20), vec!["a".to_string()]);
        t.resolve(&m, &HashMap::from([("a".to_string(), (dec!(0), false))]));
        assert!(t.total().cost.is_zero());
    }

    #[test]
    fn order_back_in_the_listing_before_its_lookup_is_not_double_booked() {
        let m = market();
        let mut t = FillTracker::default();
        let mut a = order("a", 1, dec!(0.5));
        a.matched = dec!(2);
        poll(&mut t, &m, std::slice::from_ref(&a), &[]);
        assert_eq!(t.total().cost, dec!(1.0));
        t.update(&m, &[]);
        assert_eq!(t.total().cost, dec!(5.0));
        t.update(&m, std::slice::from_ref(&a));
        assert_eq!(t.total().cost, dec!(1.0));
        assert!(t.next_lookups(20).is_empty());
    }

    #[test]
    fn lookups_rotate_past_ids_that_keep_failing() {
        let m = market();
        let mut t = FillTracker::default();
        let open: Vec<RestingOrder> = (0..3).map(|i| order(&format!("o{i}"), 1, dec!(0.5))).collect();
        poll(&mut t, &m, &open, &[]);
        t.update(&m, &[]);
        let first = t.next_lookups(2);
        let second = t.next_lookups(2);
        assert_eq!(first.len(), 2);
        assert!(second.iter().any(|id| !first.contains(id)));
    }

    #[test]
    fn odd_matched_above_original_does_not_panic() {
        let m = market();
        let mut t = FillTracker::default();
        let mut a = order("a", 1, dec!(0.5));
        a.matched = dec!(12);
        poll(&mut t, &m, std::slice::from_ref(&a), &[]);
        t.update(&m, &[]);
        t.resolve(&m, &HashMap::from([("a".to_string(), (dec!(11), false))]));
    }

    #[test]
    fn still_live_order_is_handed_back_for_the_diff() {
        let m = market();
        let mut t = FillTracker::default();
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        t.update(&m, &[]);
        let back = t.resolve(&m, &HashMap::from([("a".to_string(), (dec!(2), true))]));
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].matched, dec!(2));
        assert_eq!(t.total().cost, dec!(1.0));
    }

    #[test]
    fn worst_loss_takes_the_larger_of_both_sources() {
        // Trades: one-sided $30. Orders: more cost but with assumed DOWN hedge.
        let mut t = FillTracker::default();
        t.set_floor(fills(dec!(60), dec!(0), dec!(30)));
        t.orders = fills(dec!(60), dec!(15.6), dec!(37.5));
        assert_eq!(t.worst_loss(), dec!(30));
    }

    #[test]
    fn first_listing_after_restart_is_a_baseline() {
        // The old run saw 4 shares of "a" fill; the restart lists it again.
        let m = market();
        let mut t = FillTracker::default();
        t.seed(fills(dec!(4), dec!(0), dec!(2.0)));
        let mut a = order("a", 1, dec!(0.5));
        a.matched = dec!(4);
        poll(&mut t, &m, std::slice::from_ref(&a), &[]);
        assert_eq!(t.total().cost, dec!(2.0));
        a.matched = dec!(6);
        poll(&mut t, &m, std::slice::from_ref(&a), &[]);
        assert_eq!(t.total().cost, dec!(3.0));
    }

    #[test]
    fn seed_carries_an_earlier_run() {
        let m = market();
        let mut t = FillTracker::default();
        t.seed(fills(dec!(10), dec!(0), dec!(3.0)));
        poll(&mut t, &m, &[order("a", 1, dec!(0.5))], &[]);
        poll(&mut t, &m, &[], &[("a", dec!(10), false)]);
        assert_eq!(t.total().cost, dec!(8.0));
    }
}
