//! Bid ladder sizing: shares at price p = k / (p * (1 - p)).
//!
//! This is the depth profile of an LMSR market maker with liquidity b = k / tick,
//! which matches the fills observed from the reference wallet exactly.

use polymarket_client_sdk_v2::types::Decimal;
use rust_decimal::RoundingStrategy;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    pub price: Decimal,
    pub size: Decimal,
}

impl Level {
    pub fn cost(&self) -> Decimal {
        self.price * self.size
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LadderParams {
    pub k: Decimal,
    pub min_price: Decimal,
    pub max_price: Decimal,
    pub tick: Decimal,
    pub min_size: Decimal,
}

pub fn size_at(k: Decimal, price: Decimal) -> Decimal {
    let denom = price * (Decimal::ONE - price);
    if denom <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (k / denom).round_dp_with_strategy(2, RoundingStrategy::ToZero)
}

/// Bids from `top` down to `min_price`, nearest to the top first.
/// Levels below the exchange minimum size are skipped.
pub fn build(params: &LadderParams, top: Decimal) -> Vec<Level> {
    let top = top.min(params.max_price);
    let top_ticks = (top / params.tick).floor();
    let min_ticks = (params.min_price / params.tick).ceil().max(Decimal::ONE);
    let mut levels = Vec::new();
    let mut t = top_ticks;
    while t >= min_ticks {
        let price = (t * params.tick).normalize();
        let size = size_at(params.k, price);
        if size >= params.min_size {
            levels.push(Level { price, size });
        }
        t -= Decimal::ONE;
    }
    levels
}

pub fn total_cost(levels: &[Level]) -> Decimal {
    levels.iter().map(Level::cost).sum()
}

/// Trims both sides to fit `budget`, alternating UP and DOWN so neither side
/// starves. Levels nearest the top are kept first because they fill most often;
/// a level too expensive for what is left is skipped in favour of cheaper ones.
pub fn fit_budget(up: Vec<Level>, down: Vec<Level>, budget: Decimal) -> (Vec<Level>, Vec<Level>) {
    let mut left = budget;
    let (mut keep_up, mut keep_down) = (Vec::new(), Vec::new());
    let (mut up_iter, mut down_iter) = (up.into_iter(), down.into_iter());
    let (mut up_open, mut down_open) = (true, true);
    while up_open || down_open {
        if up_open {
            up_open = take_if_fits(&mut up_iter, &mut keep_up, &mut left);
        }
        if down_open {
            down_open = take_if_fits(&mut down_iter, &mut keep_down, &mut left);
        }
    }
    (keep_up, keep_down)
}

fn take_if_fits(
    iter: &mut impl Iterator<Item = Level>,
    keep: &mut Vec<Level>,
    left: &mut Decimal,
) -> bool {
    for level in iter.by_ref() {
        if level.cost() <= *left {
            *left -= level.cost();
            keep.push(level);
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::types::dec;

    fn params(k: Decimal) -> LadderParams {
        LadderParams {
            k,
            min_price: dec!(0.01),
            max_price: dec!(0.99),
            tick: dec!(0.01),
            min_size: dec!(5),
        }
    }

    #[test]
    fn sizes_match_reference_wallet() {
        // Modal per-level fills observed on-chain with k = 3.5.
        let k = dec!(3.5);
        assert_eq!(size_at(k, dec!(0.50)), dec!(14.00));
        assert_eq!(size_at(k, dec!(0.30)), dec!(16.66));
        assert_eq!(size_at(k, dec!(0.10)), dec!(38.88));
        assert_eq!(size_at(k, dec!(0.05)), dec!(73.68));
        assert_eq!(size_at(k, dec!(0.01)), dec!(353.53));
        assert_eq!(size_at(k, dec!(0.90)), size_at(k, dec!(0.10)));
    }

    #[test]
    fn ladder_runs_from_top_down_to_min() {
        let levels = build(&params(dec!(1.3)), dec!(0.45));
        assert_eq!(levels.len(), 45);
        assert_eq!(levels.first().unwrap().price, dec!(0.45));
        assert_eq!(levels.last().unwrap().price, dec!(0.01));
    }

    #[test]
    fn skips_levels_below_min_size() {
        // k = 1.2 gives 4.8 shares at 50c, below the 5 share minimum.
        let levels = build(&params(dec!(1.2)), dec!(0.50));
        assert!(levels.iter().all(|l| l.size >= dec!(5)));
        assert!(levels.iter().all(|l| l.price != dec!(0.50)));
    }

    #[test]
    fn respects_max_price() {
        let mut p = params(dec!(1.3));
        p.max_price = dec!(0.30);
        let levels = build(&p, dec!(0.80));
        assert_eq!(levels.first().unwrap().price, dec!(0.30));
    }

    #[test]
    fn budget_keeps_levels_near_top_on_both_sides() {
        let p = params(dec!(1.3));
        let up = build(&p, dec!(0.50));
        let down = build(&p, dec!(0.49));
        let (u, d) = fit_budget(up, down, dec!(20));
        assert!(total_cost(&u) + total_cost(&d) <= dec!(20));
        assert_eq!(u.first().unwrap().price, dec!(0.50));
        assert_eq!(d.first().unwrap().price, dec!(0.49));
        assert!(!u.is_empty() && !d.is_empty());
    }

    #[test]
    fn budget_skips_a_top_level_it_cannot_afford() {
        // At 98c one level costs 1.3 / 0.02 = $65, more than the $50 budget.
        let p = params(dec!(1.3));
        let (u, _) = fit_budget(build(&p, dec!(0.98)), Vec::new(), dec!(50));
        assert_eq!(u.first().unwrap().price, dec!(0.97));
        assert!(total_cost(&u) <= dec!(50));
    }
}
