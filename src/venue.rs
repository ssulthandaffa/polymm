//! Where orders go: a paper simulator or the live CLOB. Both expose the same
//! calls so the engine does not care which one it drives.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use anyhow::Result;
use futures::StreamExt as _;
use polymarket_client_sdk_v2::auth::{Normal, state::Authenticated};
use polymarket_client_sdk_v2::clob;
use polymarket_client_sdk_v2::clob::types::request::{
    CancelMarketOrderRequest, OrdersRequest, TradesRequest,
};
use polymarket_client_sdk_v2::clob::types::{
    OrderStatusType, OrderType, Side, SignedOrder, TradeStatusType,
};
use polymarket_client_sdk_v2::types::{Address, Decimal, U256};
use tracing::{debug, error, warn};

use crate::book::BookView;
use crate::heartbeat::Heartbeat;
use crate::limiter::OrderLimiter;
use crate::ladder::Level;
use crate::market::Market;

/// Always shared through an `Arc`. Cloning the SDK client itself copies its
/// heartbeat token, and dropping any such copy stops heartbeats for all of them.
pub type AuthClient = Arc<clob::Client<Authenticated<Normal>>>;
pub type Signer = alloy::signers::local::PrivateKeySigner;

const END_CURSOR: &str = "LTE=";
const MAX_PAGES: usize = 50;
const LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// Pause after a 429 (rate limit), 425 (engine restart) or 503 (paused).
const BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);
const BALANCE_ALERT_AFTER: u32 = 5;
const BALANCE_ALERT_EVERY: u32 = 100;

fn is_backoff_status(e: &polymarket_client_sdk_v2::error::Error) -> bool {
    e.downcast_ref::<polymarket_client_sdk_v2::error::Status>()
        .is_some_and(|s| matches!(s.status_code.as_u16(), 425 | 429 | 503))
}
const LOOKUP_CONCURRENCY: usize = 5;

#[derive(Debug, Clone)]
pub struct RestingOrder {
    pub id: String,
    pub token: U256,
    pub price: Decimal,
    pub original: Decimal,
    pub matched: Decimal,
}

impl RestingOrder {
    fn new(id: String, token: U256, level: &Level) -> Self {
        Self {
            id,
            token,
            price: level.price,
            original: level.size,
            matched: Decimal::ZERO,
        }
    }

    pub fn remaining(&self) -> Decimal {
        self.original - self.matched
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Fills {
    pub up_shares: Decimal,
    pub down_shares: Decimal,
    pub cost: Decimal,
}

impl Fills {
    /// Loss if the market resolves against us: one side always pays out, so
    /// matched UP and DOWN shares are safe.
    pub fn worst_loss(&self) -> Decimal {
        (self.cost - self.up_shares.min(self.down_shares)).max(Decimal::ZERO)
    }

    pub(crate) fn add(&mut self, market: &Market, token: U256, price: Decimal, shares: Decimal) {
        if token == market.up {
            self.up_shares += shares;
        } else if token == market.down {
            self.down_shares += shares;
        } else {
            return;
        }
        self.cost += price * shares;
    }
}

/// How the settle task learns what filled in a finished market.
pub enum FillSource {
    Known(Fills),
    Trades { client: AuthClient, maker: Address },
}

impl FillSource {
    pub async fn resolve(&self, market: &Market) -> Result<Fills> {
        match self {
            FillSource::Known(f) => Ok(f.clone()),
            FillSource::Trades { client, maker } => live_fills(client, *maker, market).await,
        }
    }
}

pub enum Venue {
    Paper(PaperVenue),
    Live(LiveVenue),
}

impl Venue {
    pub fn is_live(&self) -> bool {
        matches!(self, Venue::Live(_))
    }

    pub async fn open_orders(&mut self, market: &Market) -> Result<Vec<RestingOrder>> {
        match self {
            Venue::Paper(p) => Ok(p.orders.values().cloned().collect()),
            Venue::Live(l) => l.open_orders(market).await,
        }
    }

    /// Posts bids and returns the orders the venue accepted.
    pub async fn post(
        &mut self,
        market: &Market,
        bids: &[(U256, Level)],
    ) -> Result<Vec<RestingOrder>> {
        match self {
            Venue::Paper(p) => Ok(p.post(bids)),
            Venue::Live(l) => l.post(market, bids).await,
        }
    }

    /// Returns the ids that were actually cancelled. An id missing from the
    /// result most likely filled before the cancel arrived.
    pub async fn cancel(&mut self, ids: &[String]) -> Result<Vec<String>> {
        match self {
            Venue::Paper(p) => Ok(ids
                .iter()
                .filter(|id| p.orders.remove(*id).is_some())
                .cloned()
                .collect()),
            Venue::Live(l) => l.cancel(ids).await,
        }
    }

    pub async fn cancel_market(&mut self, market: &Market) -> Result<()> {
        match self {
            Venue::Paper(p) => {
                p.orders.clear();
                Ok(())
            }
            Venue::Live(l) => l.cancel_market(market).await,
        }
    }

    /// Last resort when per-market cancels keep failing: cancels every order
    /// on the account, including other markets'.
    pub async fn cancel_all(&mut self) -> Result<()> {
        match self {
            Venue::Paper(p) => {
                p.orders.clear();
                Ok(())
            }
            Venue::Live(l) => {
                let r = l.client.cancel_all_orders().await?;
                warn!(canceled = r.canceled.len(), not_canceled = ?r.not_canceled, "cancel-all");
                Ok(())
            }
        }
    }

    /// Final state of orders that left the open-order list: matched size and
    /// whether the order is in fact still live. Ids missing from the result
    /// could not be looked up, and the caller assumes them fully filled. Paper
    /// returns nothing, which is exact there: a paper order only leaves the
    /// list when it fully fills or when we cancel it.
    pub async fn final_state(
        &self,
        ids: &[String],
        deadline: tokio::time::Instant,
    ) -> HashMap<String, (Decimal, bool)> {
        let Venue::Live(l) = self else {
            return HashMap::new();
        };
        let lookups = ids.iter().cloned().map(|id| {
            let client = Arc::clone(&l.client);
            async move {
                let until = deadline.min(tokio::time::Instant::now() + LOOKUP_TIMEOUT);
                match tokio::time::timeout_at(until, client.order(&id)).await {
                    Ok(Ok(o)) => {
                        let live =
                            matches!(o.status, OrderStatusType::Live | OrderStatusType::Delayed);
                        Some((id, (o.size_matched, live)))
                    }
                    Ok(Err(e)) => {
                        debug!(%id, error = %e, "order lookup failed");
                        None
                    }
                    Err(_) => None,
                }
            }
        });
        // A few at a time, so a sweep does not turn into a burst of requests.
        let results: Vec<_> = futures::stream::iter(lookups)
            .buffer_unordered(LOOKUP_CONCURRENCY)
            .collect()
            .await;
        results.into_iter().flatten().collect()
    }

    /// The fill source for a market from an earlier run, given its saved fills.
    pub fn source_for(&self, saved: Fills) -> FillSource {
        match self {
            Venue::Paper(_) => FillSource::Known(saved),
            Venue::Live(l) => FillSource::Trades {
                client: Arc::clone(&l.client),
                maker: l.maker,
            },
        }
    }

    /// Paper only: carries fills over from an earlier run of the same market,
    /// so its settle covers both runs. Live reads them from the trade history.
    pub fn seed(&mut self, saved: &Fills) {
        if let Venue::Paper(p) = self {
            p.fills = saved.clone();
        }
    }

    /// Fills for this market according to the exchange's trade history.
    /// None for paper, where the simulator's own count is exact.
    pub async fn exchange_fills(&self, market: &Market) -> Result<Option<Fills>> {
        match self {
            Venue::Paper(_) => Ok(None),
            Venue::Live(l) => Ok(Some(live_fills(&l.client, l.maker, market).await?)),
        }
    }

    /// False while the last accepted CLOB heartbeat is too old: the exchange
    /// may be about to cancel everything, so the engine stops posting.
    pub fn heartbeat_fresh(&self) -> bool {
        match self {
            Venue::Paper(_) => true,
            Venue::Live(l) => l.heartbeat.fresh(),
        }
    }

    /// Feeds fresh books to the simulator. A no-op for the live venue.
    pub fn observe(&mut self, market: &Market, up: &BookView, down: &BookView) {
        if let Venue::Paper(p) = self {
            p.observe(market, up, down);
        }
    }

    /// Hands over this market's fills and resets per-market state.
    pub fn finish(&mut self) -> FillSource {
        match self {
            Venue::Paper(p) => {
                p.orders.clear();
                p.prev_best_bid.clear();
                FillSource::Known(std::mem::take(&mut p.fills))
            }
            Venue::Live(l) => FillSource::Trades {
                client: Arc::clone(&l.client),
                maker: l.maker,
            },
        }
    }
}

/// Optimistic fill model: ignores queue position, and treats a bid level that
/// vanished while trades printed at or below it as consumed by sellers. Good
/// for checking plumbing, not for estimating edge. Paper orders never sit in
/// the real book, so the engine must hand it views that include no own bids.
#[derive(Default)]
pub struct PaperVenue {
    orders: HashMap<String, RestingOrder>,
    prev_best_bid: HashMap<U256, Decimal>,
    fills: Fills,
    next_id: u64,
}

impl PaperVenue {
    fn post(&mut self, bids: &[(U256, Level)]) -> Vec<RestingOrder> {
        let mut accepted = Vec::with_capacity(bids.len());
        for (token, level) in bids {
            self.next_id += 1;
            let order = RestingOrder::new(format!("paper-{}", self.next_id), *token, level);
            self.orders.insert(order.id.clone(), order.clone());
            accepted.push(order);
        }
        accepted
    }

    fn observe(&mut self, market: &Market, up: &BookView, down: &BookView) {
        for (token, view) in [(market.up, up), (market.down, down)] {
            self.observe_side(market, token, view);
            match view.best_bid {
                Some(b) => self.prev_best_bid.insert(token, b),
                None => self.prev_best_bid.remove(&token),
            };
        }
    }

    fn observe_side(&mut self, market: &Market, token: U256, view: &BookView) {
        let prev_bid = self.prev_best_bid.get(&token).copied();
        // Highest bid first: a crossing ask fills the best price first, and
        // each share of ask depth fills only one of our orders.
        let mut ids: Vec<(Decimal, String)> = self
            .orders
            .values()
            .filter(|o| o.token == token)
            .map(|o| (o.price, o.id.clone()))
            .collect();
        ids.sort_by_key(|(price, _)| std::cmp::Reverse(*price));

        let mut used_depth = Decimal::ZERO;
        for (price, id) in ids {
            let Some(order) = self.orders.get_mut(&id) else {
                continue;
            };
            let crossed = view.best_ask.is_some_and(|a| a <= price);
            let ate_through = prev_bid.is_some_and(|b| b >= price)
                && view.best_bid.is_none_or(|b| b < price)
                && view.last_trade.is_some_and(|t| t <= price + market.tick);
            let qty = if crossed {
                let free = (view.ask_depth_at_or_below(price) - used_depth).max(Decimal::ZERO);
                let q = free.min(order.remaining());
                used_depth += q;
                q
            } else if ate_through {
                order.remaining()
            } else {
                continue;
            };
            if qty <= Decimal::ZERO {
                continue;
            }
            order.matched += qty;
            self.fills.add(market, token, price, qty);
            debug!(slug = %market.slug, %price, %qty, "paper fill");
            if order.remaining() <= Decimal::ZERO {
                self.orders.remove(&id);
            }
        }
    }
}

pub struct LiveVenue {
    pub client: AuthClient,
    pub signer: Signer,
    pub maker: Address,
    pub batch_size: usize,
    /// Shared by all asset loops: the exchange meters orders per signer.
    pub limiter: Arc<OrderLimiter>,
    pub heartbeat: Arc<Heartbeat>,
    /// Consecutive batches with balance/allowance rejections.
    pub balance_rejections: AtomicU32,
}

/// A batch entry counts as placed only with an order ID and no error: the
/// exchange reports some per-order errors with `success: true` and an empty ID.
fn order_accepted(success: bool, order_id: &str, error_msg: &str) -> bool {
    success && !order_id.is_empty() && error_msg.is_empty()
}

impl LiveVenue {
    async fn open_orders(&self, market: &Market) -> Result<Vec<RestingOrder>> {
        let request = OrdersRequest::builder().market(market.condition_id).build();
        let mut out = Vec::new();
        let mut cursor = None;
        for _ in 0..MAX_PAGES {
            let page = self.client.orders(&request, cursor.clone()).await?;
            out.extend(page.data.into_iter().map(|o| RestingOrder {
                id: o.id,
                token: o.asset_id,
                price: o.price,
                original: o.original_size,
                matched: o.size_matched,
            }));
            if page.next_cursor.is_empty() || page.next_cursor == END_CURSOR {
                break;
            }
            cursor = Some(page.next_cursor);
        }
        Ok(out)
    }

    /// Signs and posts in batches while the rate budget allows; the rest
    /// waits for the next cycle. Rejections other than a post-only cross are
    /// logged at warn, since they usually mean a setup problem (balance,
    /// allowance, auth) rather than market movement. Never fails after the
    /// first batch went out, so orders already placed are always reported.
    async fn post(&self, market: &Market, bids: &[(U256, Level)]) -> Result<Vec<RestingOrder>> {
        let mut accepted = Vec::new();
        let mut rest = bids;
        while !rest.is_empty() {
            let granted = self.limiter.take_up_to(rest.len().min(self.batch_size));
            if granted == 0 {
                debug!(slug = %market.slug, left = rest.len(), "order rate budget used, rest next cycle");
                break;
            }
            let (chunk, tail) = rest.split_at(granted);
            rest = tail;
            let signed = match self.sign_all(chunk).await {
                Ok(signed) => signed,
                Err(e) => {
                    warn!(slug = %market.slug, error = %e, "could not build or sign orders");
                    break;
                }
            };
            match self.client.post_orders(signed).await {
                // Assumes the batch endpoint answers in submission order. If it
                // ever does not, the trade-based floor in the engine still
                // bounds the budget.
                Ok(responses) => {
                    let mut problems: HashMap<String, usize> = HashMap::new();
                    for (r, (token, level)) in responses.into_iter().zip(chunk) {
                        let msg = r.error_msg.clone().unwrap_or_default();
                        if order_accepted(r.success, &r.order_id, &msg) {
                            accepted.push(RestingOrder::new(r.order_id, *token, level));
                        } else if msg.contains("crosses") {
                            debug!(slug = %market.slug, price = %level.price, "post-only order would cross");
                        } else {
                            *problems.entry(msg).or_default() += 1;
                        }
                    }
                    self.note_balance_rejections(&problems, !accepted.is_empty());
                    for (msg, n) in problems {
                        warn!(slug = %market.slug, orders = n, error = %msg, "orders rejected");
                    }
                }
                Err(e) => {
                    if is_backoff_status(&e) {
                        self.limiter.cool_down(BACKOFF);
                    }
                    warn!(slug = %market.slug, error = %e, "post_orders failed");
                    break;
                }
            }
        }
        Ok(accepted)
    }

    async fn sign_all(&self, chunk: &[(U256, Level)]) -> Result<Vec<SignedOrder>> {
        let mut signed = Vec::with_capacity(chunk.len());
        for (token, level) in chunk {
            let order = self
                .client
                .limit_order()
                .token_id(*token)
                .side(Side::Buy)
                .price(level.price)
                .size(level.size)
                .order_type(OrderType::GTC)
                .post_only(true)
                .build()
                .await?;
            signed.push(self.client.sign(&self.signer, order).await?);
        }
        Ok(signed)
    }

    /// Orders failing for balance or allowance usually mean free pUSD is
    /// tied up in resting bids or in winnings not yet redeemed. Says so once
    /// the rejections persist, instead of only repeating the raw message.
    fn note_balance_rejections(&self, problems: &HashMap<String, usize>, any_accepted: bool) {
        let balance_issue = problems.keys().any(|m| {
            let m = m.to_lowercase();
            m.contains("balance") || m.contains("allowance")
        });
        if !balance_issue {
            if any_accepted {
                self.balance_rejections.store(0, Ordering::Relaxed);
            }
            return;
        }
        let n = self.balance_rejections.fetch_add(1, Ordering::Relaxed) + 1;
        if n == BALANCE_ALERT_AFTER || n.is_multiple_of(BALANCE_ALERT_EVERY) {
            error!(
                batches = n,
                "orders keep failing for balance/allowance: free pUSD is short. Redeem settled \
                 winnings in the Polymarket UI, deposit more, or lower POLYMM_MAX_COST_PER_MARKET"
            );
        }
    }

    async fn cancel(&self, ids: &[String]) -> Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let resp = self.client.cancel_orders(&refs).await?;
        if !resp.not_canceled.is_empty() {
            debug!(not_canceled = ?resp.not_canceled, "some cancels were refused");
        }
        Ok(resp.canceled)
    }

    async fn cancel_market(&self, market: &Market) -> Result<()> {
        let request = CancelMarketOrderRequest::builder()
            .market(market.condition_id)
            .build();
        let resp = self.client.cancel_market_orders(&request).await?;
        if !resp.not_canceled.is_empty() {
            warn!(slug = %market.slug, not_canceled = ?resp.not_canceled, "cancel_market left orders");
        }
        Ok(())
    }
}

pub async fn live_fills(client: &AuthClient, maker: Address, market: &Market) -> Result<Fills> {
    let request = TradesRequest::builder()
        .market(market.condition_id)
        .maker_address(maker)
        .build();
    let mut fills = Fills::default();
    // A leg is ours if it carries our API key or our maker address; the key
    // does not depend on how the wallet type reports the maker address.
    let key = client.credentials().key();
    // Keyed per maker leg, which is correct whether the API returns one row
    // per match or one row per maker order.
    let mut seen = HashSet::new();
    let mut cursor = None;
    for _ in 0..MAX_PAGES {
        let page = client.trades(&request, cursor.clone()).await?;
        for trade in page.data {
            if trade.status == TradeStatusType::Failed {
                continue;
            }
            for mo in trade
                .maker_orders
                .iter()
                .filter(|mo| mo.maker_address == maker || mo.owner == key)
            {
                if seen.insert((trade.id.clone(), mo.order_id.clone())) {
                    fills.add(market, mo.asset_id, mo.price, mo.matched_amount);
                }
            }
        }
        if page.next_cursor.is_empty() || page.next_cursor == END_CURSOR {
            return Ok(fills);
        }
        cursor = Some(page.next_cursor);
    }
    // A partial count would understate fills, so fail rather than return it.
    anyhow::bail!("trade history for {} exceeds {MAX_PAGES} pages", market.slug)
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::types::{B256, dec};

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

    fn view(bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)], last: Decimal) -> BookView {
        BookView::from_levels(bids, asks, Some(last), &HashMap::new())
    }

    fn bid(price: Decimal, size: Decimal) -> (U256, Level) {
        (U256::from(1), Level { price, size })
    }

    #[test]
    fn batch_entry_needs_an_id_and_no_error() {
        assert!(order_accepted(true, "0xabc", ""));
        assert!(!order_accepted(true, "", "post-only mode: only post-only orders and cancels are allowed"));
        assert!(!order_accepted(true, "", ""));
        assert!(!order_accepted(true, "0xabc", "not enough balance / allowance"));
        assert!(!order_accepted(false, "0xabc", ""));
    }

    #[test]
    fn unchanged_book_never_fills() {
        let m = market();
        let mut p = PaperVenue::default();
        let up = view(&[(dec!(0.50), dec!(5)), (dec!(0.49), dec!(300))], &[(dec!(0.51), dec!(50))], dec!(0.50));
        let down = view(&[], &[], dec!(0.50));
        p.post(&[bid(dec!(0.50), dec!(5.2))]);
        for _ in 0..4 {
            p.observe(&m, &up, &down);
        }
        assert!(p.fills.cost.is_zero());
    }

    #[test]
    fn one_ask_fills_each_share_once() {
        let m = market();
        let mut p = PaperVenue::default();
        p.post(&[
            bid(dec!(0.50), dec!(5.2)),
            bid(dec!(0.49), dec!(5.2)),
            bid(dec!(0.48), dec!(5.2)),
        ]);
        let up = view(&[(dec!(0.47), dec!(100))], &[(dec!(0.48), dec!(10))], dec!(0.48));
        let down = view(&[], &[], dec!(0.50));
        p.observe(&m, &up, &down);
        assert_eq!(p.fills.up_shares, dec!(10));
    }
}
