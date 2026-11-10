use std::collections::HashMap;

use polymarket_client_sdk_v2::clob::types::response::OrderBookSummaryResponse;
use polymarket_client_sdk_v2::types::Decimal;

/// One side of the book with our own resting bids taken out, so the ladder
/// anchors on other traders' prices instead of chasing itself.
#[derive(Debug, Clone, Default)]
pub struct BookView {
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub last_trade: Option<Decimal>,
    asks: Vec<(Decimal, Decimal)>,
}

impl BookView {
    /// `own_bids` must hold only orders that really rest in this book (live
    /// mode); paper orders never reach the exchange and must not be passed.
    pub fn new(book: &OrderBookSummaryResponse, own_bids: &HashMap<Decimal, Decimal>) -> Self {
        let bids: Vec<(Decimal, Decimal)> = book.bids.iter().map(|l| (l.price, l.size)).collect();
        let asks: Vec<(Decimal, Decimal)> = book.asks.iter().map(|l| (l.price, l.size)).collect();
        Self::from_levels(&bids, &asks, book.last_trade_price, own_bids)
    }

    pub fn from_levels(
        bids: &[(Decimal, Decimal)],
        asks: &[(Decimal, Decimal)],
        last_trade: Option<Decimal>,
        own_bids: &HashMap<Decimal, Decimal>,
    ) -> Self {
        let best_bid = bids
            .iter()
            .filter(|(p, s)| {
                let own = own_bids.get(&p.normalize()).copied().unwrap_or_default();
                *s - own > Decimal::new(1, 2)
            })
            .map(|(p, _)| *p)
            .max();
        let best_ask = asks.iter().map(|(p, _)| *p).min();
        Self {
            best_bid,
            best_ask,
            last_trade,
            asks: asks.to_vec(),
        }
    }

    /// Highest price we may bid without crossing, or None when the side is
    /// empty or priced below one tick (the exchange shrinks the tick near 0 and 1).
    pub fn ladder_top(&self, tick: Decimal) -> Option<Decimal> {
        let bid = self.best_bid?;
        let top = match self.best_ask {
            Some(ask) => bid.min(ask - tick),
            None => bid,
        };
        (top >= tick).then_some(top)
    }

    pub fn ask_depth_at_or_below(&self, price: Decimal) -> Decimal {
        self.asks
            .iter()
            .filter(|(p, _)| *p <= price)
            .map(|(_, s)| *s)
            .sum()
    }
}
