//! Client-side budget for order posts, shared by every asset loop.
//!
//! The CLOB meters orders per signer with a token bucket (Standard tier: 40
//! tokens/s, burst 60) and rejects a whole batch when the bucket cannot cover
//! every order in it. Staying under a smaller bucket here keeps batches from
//! being refused, and a cooldown after a 429/425/503 backs off as the docs ask.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

pub const RATE_PER_SEC: f64 = 30.0;
pub const BURST: f64 = 45.0;

pub struct OrderLimiter {
    state: Mutex<State>,
    rate: f64,
    burst: f64,
}

struct State {
    tokens: f64,
    refilled_at: Instant,
    cooldown_until: Option<Instant>,
}

impl Default for OrderLimiter {
    fn default() -> Self {
        Self::new(RATE_PER_SEC, BURST)
    }
}

impl OrderLimiter {
    pub fn new(rate: f64, burst: f64) -> Self {
        Self {
            state: Mutex::new(State {
                tokens: burst,
                refilled_at: Instant::now(),
                cooldown_until: None,
            }),
            rate,
            burst,
        }
    }

    /// Takes as many of `n` tokens as are available now (0 during a
    /// cooldown) and returns how many it took.
    pub fn take_up_to(&self, n: usize) -> usize {
        let now = Instant::now();
        let mut s = self.state.lock().expect("limiter lock");
        if s.cooldown_until.is_some_and(|t| now < t) {
            return 0;
        }
        let elapsed = now.duration_since(s.refilled_at).as_secs_f64();
        s.tokens = (s.tokens + elapsed * self.rate).min(self.burst);
        s.refilled_at = now;
        let granted = (s.tokens.floor() as usize).min(n);
        s.tokens -= granted as f64;
        granted
    }

    /// Blocks posts for `d`, for rate-limit and engine-restart responses.
    pub fn cool_down(&self, d: Duration) {
        let until = Instant::now() + d;
        let mut s = self.state.lock().expect("limiter lock");
        s.cooldown_until = Some(s.cooldown_until.map_or(until, |t| t.max(until)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn burst_then_refill() {
        let l = OrderLimiter::new(10.0, 15.0);
        assert_eq!(l.take_up_to(15), 15);
        assert_eq!(l.take_up_to(1), 0);
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(l.take_up_to(10), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn take_up_to_grants_what_is_left() {
        let l = OrderLimiter::new(10.0, 15.0);
        assert_eq!(l.take_up_to(10), 10);
        assert_eq!(l.take_up_to(10), 5);
        assert_eq!(l.take_up_to(10), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_blocks_until_it_ends() {
        let l = OrderLimiter::new(10.0, 15.0);
        l.cool_down(Duration::from_secs(5));
        assert_eq!(l.take_up_to(1), 0);
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(l.take_up_to(1), 1);
    }
}
