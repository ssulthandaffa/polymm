//! Settled market results, appended as JSON lines, plus the daily loss kill switch.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use polymarket_client_sdk_v2::types::{DateTime, Decimal, Utc};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::market::Outcome;
use crate::venue::Fills;

/// A market with fills that has not settled yet. Persisted, so a restart can
/// settle it instead of forgetting the exposure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pending {
    pub asset: String,
    pub start: u64,
    pub fills: Fills,
    /// Worst-case loss when it differs from what `fills` alone implies (the
    /// fill estimate blends two sources). None means `fills.worst_loss()`.
    #[serde(default)]
    pub worst_loss: Option<Decimal>,
}

impl Pending {
    pub fn at_risk(&self) -> Decimal {
        self.worst_loss.unwrap_or_else(|| self.fills.worst_loss())
    }
}

#[derive(Debug, Serialize)]
pub struct MarketResult {
    pub day: String,
    pub settled_at: u64,
    pub asset: String,
    pub slug: String,
    /// False when no resolution arrived in time; the market is then booked
    /// as a full loss, which is the conservative choice for the kill switch.
    pub resolved: bool,
    pub winner: Option<Outcome>,
    pub up_shares: Decimal,
    pub down_shares: Decimal,
    pub cost: Decimal,
    pub payout: Decimal,
    pub pnl: Decimal,
}

#[derive(Default, Clone, Copy)]
struct DayTotals {
    pnl: Decimal,
    markets: u64,
}

#[derive(Default)]
struct State {
    days: HashMap<String, DayTotals>,
    /// Markets with fills that have not settled yet, by slug.
    pending: HashMap<String, Pending>,
    /// Slugs already in the ledger file; a second result for one is dropped.
    recorded: std::collections::HashSet<String>,
    /// Settled in memory but missing from the ledger file after a failed
    /// write. Kept in the pending file so the next start settles them again;
    /// left out of `at_risk`, since their loss is already in the totals.
    stranded: HashMap<String, Pending>,
}

pub struct Ledger {
    path: PathBuf,
    pending_path: PathBuf,
    daily_loss_limit: Decimal,
    state: Mutex<State>,
}

pub struct Today {
    pub pnl: Decimal,
    pub markets: u64,
    pub pending: Decimal,
}

pub fn utc_day(ts: u64) -> String {
    DateTime::<Utc>::from_timestamp(ts as i64, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

impl Ledger {
    /// Opens `<dir>/<mode>-markets.jsonl` and restores per-day PnL from it, so
    /// a restart does not reset the kill switch. Unsettled markets come back
    /// from `<dir>/<mode>-pending.json`; see [`Ledger::restored_pending`].
    pub fn open(dir: &Path, mode: &str, daily_loss_limit: Decimal) -> Result<Self> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let path = dir.join(format!("{mode}-markets.jsonl"));
        let pending_path = dir.join(format!("{mode}-pending.json"));
        let mut state = State::default();
        if let Ok(raw) = fs::read_to_string(&pending_path) {
            match serde_json::from_str(&raw) {
                Ok(p) => state.pending = p,
                Err(e) => warn!(path = %pending_path.display(), error = %e, "unreadable pending file ignored"),
            }
        }
        if let Ok(file) = fs::File::open(&path) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
                    continue;
                };
                let (Some(day), Some(pnl)) = (
                    v["day"].as_str(),
                    v["pnl"].as_str().and_then(|s| s.parse::<Decimal>().ok()),
                ) else {
                    continue;
                };
                if let Some(slug) = v["slug"].as_str()
                    && !state.recorded.insert(slug.to_owned())
                {
                    continue;
                }
                let t = state.days.entry(day.to_owned()).or_default();
                t.pnl += pnl;
                t.markets += 1;
            }
        }
        // A crash after the ledger line but before the pending update leaves
        // a settled market in the pending file; the ledger wins.
        let State { pending, recorded, .. } = &mut state;
        pending.retain(|slug, _| !recorded.contains(slug));
        Ok(Self {
            path,
            pending_path,
            daily_loss_limit,
            state: Mutex::new(state),
        })
    }

    /// Unsettled markets left over from the previous run, to be settled again.
    pub fn restored_pending(&self) -> Vec<(String, Pending)> {
        self.lock()
            .pending
            .iter()
            .map(|(slug, p)| (slug.clone(), p.clone()))
            .collect()
    }

    /// Rewrites the pending file atomically. Called with the state lock held.
    fn persist_pending(&self, state: &State) {
        let tmp = self.pending_path.with_extension("json.tmp");
        let result = (|| -> Result<()> {
            let mut f = fs::File::create(&tmp)?;
            let mut all = state.pending.clone();
            all.extend(state.stranded.iter().map(|(k, v)| (k.clone(), v.clone())));
            f.write_all(serde_json::to_string(&all)?.as_bytes())?;
            f.sync_all()?;
            fs::rename(&tmp, &self.pending_path)?;
            Ok(())
        })();
        if let Err(e) = result {
            warn!(error = %e, "could not persist pending markets");
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("ledger lock poisoned")
    }

    /// Updates the in-memory totals first, so the kill switch sees the loss
    /// even if the file write fails, then appends the line.
    /// Records a settled market once; a second result for the same slug is
    /// ignored. Order matters for crashes: the totals move first (the kill
    /// switch sees the loss even if the write fails), then the ledger line,
    /// and only then does the market leave the pending file.
    pub fn record(&self, result: &MarketResult) -> Result<()> {
        let mut line = serde_json::to_string(result)?;
        line.push('\n');
        // Held across the write so concurrent settles never interleave lines.
        let mut s = self.lock();
        if s.recorded.contains(&result.slug) {
            warn!(slug = %result.slug, "already recorded, duplicate result dropped");
            return Ok(());
        }
        let t = s.days.entry(result.day.clone()).or_default();
        t.pnl += result.pnl;
        t.markets += 1;
        s.recorded.insert(result.slug.clone());
        let written = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .with_context(|| format!("open {}", self.path.display()))
            .and_then(|mut f| f.write_all(line.as_bytes()).map_err(Into::into));
        if let Some(p) = s.pending.remove(&result.slug) {
            if written.is_err() {
                // Its loss is in the totals now, but the ledger lacks the
                // line: keep it in the pending file for the next start.
                s.stranded.insert(result.slug.clone(), p);
            }
            self.persist_pending(&s);
        }
        written
    }

    /// Records the fills so far in a market that has not settled. Persists
    /// only when the fills changed, so an idle market does not rewrite the file.
    pub fn set_pending(&self, slug: &str, pending: Pending) {
        let mut s = self.lock();
        let changed = match s.pending.get(slug) {
            Some(old) => {
                old.fills.cost != pending.fills.cost
                    || old.fills.up_shares != pending.fills.up_shares
                    || old.fills.down_shares != pending.fills.down_shares
                    || old.at_risk() != pending.at_risk()
            }
            None => !pending.fills.cost.is_zero(),
        };
        if !changed {
            return;
        }
        if pending.fills.cost.is_zero() {
            s.pending.remove(slug);
        } else {
            s.pending.insert(slug.to_owned(), pending);
        }
        self.persist_pending(&s);
    }

    pub fn clear_pending(&self, slug: &str) {
        let mut s = self.lock();
        if s.pending.remove(slug).is_some() {
            self.persist_pending(&s);
        }
    }

    /// True once today's settled PnL minus the worst-case loss of every
    /// unsettled market has lost at least the daily limit.
    pub fn halted(&self, now: u64) -> bool {
        let t = self.today(now);
        t.pnl - t.pending <= -self.daily_loss_limit
    }

    pub fn today(&self, now: u64) -> Today {
        let s = self.lock();
        let t = s.days.get(&utc_day(now)).copied().unwrap_or_default();
        Today {
            pnl: t.pnl,
            markets: t.markets,
            pending: s.pending.values().map(Pending::at_risk).sum(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::types::dec;

    const D1: u64 = 1_794_268_800; // 2026-11-10T00:00:00Z
    const D2: u64 = D1 + 86_400;

    fn result(day_ts: u64, slug: &str, pnl: Decimal) -> MarketResult {
        MarketResult {
            day: utc_day(day_ts),
            settled_at: day_ts,
            asset: "btc".into(),
            slug: slug.into(),
            resolved: true,
            winner: Some(Outcome::Up),
            up_shares: dec!(0),
            down_shares: dec!(0),
            cost: -pnl,
            payout: dec!(0),
            pnl,
        }
    }

    fn ledger(limit: Decimal) -> (Ledger, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "polymm-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        (Ledger::open(&dir, "paper", limit).unwrap(), dir)
    }

    #[test]
    fn late_settle_for_yesterday_keeps_today() {
        let (l, dir) = ledger(dec!(25));
        l.record(&result(D2, "today", dec!(-20))).unwrap();
        l.record(&result(D1 + 86_000, "yesterday", dec!(5))).unwrap();
        assert_eq!(l.today(D2 + 10).pnl, dec!(-20));
        fs::remove_dir_all(dir).ok();
    }

    fn pending(cost: Decimal, up: Decimal, down: Decimal) -> Pending {
        Pending {
            asset: "btc".into(),
            start: D2,
            fills: Fills {
                up_shares: up,
                down_shares: down,
                cost,
            },
            worst_loss: None,
        }
    }

    #[test]
    fn pending_worst_loss_counts_toward_the_limit() {
        let (l, dir) = ledger(dec!(25));
        l.record(&result(D2, "a", dec!(-10))).unwrap();
        assert!(!l.halted(D2 + 10));
        l.set_pending("b", pending(dec!(15), dec!(0), dec!(40)));
        assert!(l.halted(D2 + 10));
        l.clear_pending("b");
        assert!(!l.halted(D2 + 10));
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn matched_shares_are_not_at_risk() {
        // $30 spent on 20 UP + 20 DOWN: one side pays $20, so at most $10 is lost.
        let (l, dir) = ledger(dec!(25));
        l.set_pending("b", pending(dec!(30), dec!(20), dec!(20)));
        assert_eq!(l.today(D2 + 10).pending, dec!(10));
        assert!(!l.halted(D2 + 10));
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn pending_survives_restart_until_settled() {
        let (l, dir) = ledger(dec!(25));
        l.set_pending("b", pending(dec!(30), dec!(0), dec!(60)));
        drop(l);
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        assert_eq!(again.restored_pending().len(), 1);
        assert!(again.halted(D2 + 10));
        again.record(&result(D2, "b", dec!(30))).unwrap();
        drop(again);
        let third = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        assert!(third.restored_pending().is_empty());
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn same_slug_is_recorded_once_even_across_restarts() {
        let (l, dir) = ledger(dec!(25));
        l.record(&result(D2, "a", dec!(-20))).unwrap();
        l.record(&result(D2, "a", dec!(-20))).unwrap();
        assert_eq!(l.today(D2 + 10).pnl, dec!(-20));
        drop(l);
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        again.record(&result(D2, "a", dec!(-20))).unwrap();
        assert_eq!(again.today(D2 + 10).pnl, dec!(-20));
        assert_eq!(fs::read_to_string(dir.join("paper-markets.jsonl")).unwrap().lines().count(), 1);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn failed_write_keeps_the_market_for_the_next_start() {
        let (l, dir) = ledger(dec!(25));
        l.set_pending("b", pending(dec!(30), dec!(0), dec!(60)));
        // Make the ledger path a directory so the append fails.
        fs::create_dir_all(dir.join("paper-markets.jsonl")).unwrap();
        assert!(l.record(&result(D2, "b", dec!(-30))).is_err());
        // Counted once in memory: in the totals, no longer in pending.
        let t = l.today(D2 + 10);
        assert_eq!((t.pnl, t.pending), (dec!(-30), dec!(0)));
        fs::remove_dir_all(dir.join("paper-markets.jsonl")).unwrap();
        drop(l);
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        assert_eq!(again.restored_pending().len(), 1);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn stranded_entry_survives_later_pending_writes() {
        let (l, dir) = ledger(dec!(25));
        l.set_pending("b", pending(dec!(30), dec!(0), dec!(60)));
        fs::create_dir_all(dir.join("paper-markets.jsonl")).unwrap();
        assert!(l.record(&result(D2, "b", dec!(-30))).is_err());
        fs::remove_dir_all(dir.join("paper-markets.jsonl")).unwrap();
        // Another market's update rewrites the pending file.
        l.set_pending("c", pending(dec!(5), dec!(0), dec!(10)));
        l.clear_pending("c");
        assert_eq!(l.today(D2 + 10).pending, dec!(0));
        drop(l);
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        let restored: Vec<String> = again.restored_pending().into_iter().map(|(s, _)| s).collect();
        assert_eq!(restored, vec!["b".to_string()]);
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn pending_from_an_older_file_without_worst_loss_loads() {
        let (l, dir) = ledger(dec!(25));
        drop(l);
        fs::write(
            dir.join("paper-pending.json"),
            r#"{"x":{"asset":"btc","start":1794312000,"fills":{"up_shares":"0","down_shares":"10","cost":"4"}}}"#,
        )
        .unwrap();
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        assert_eq!(again.today(D2 + 10).pending, dec!(4));
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn restart_restores_today_from_file() {
        let (l, dir) = ledger(dec!(25));
        l.record(&result(D2, "a", dec!(-30))).unwrap();
        drop(l);
        let again = Ledger::open(&dir, "paper", dec!(25)).unwrap();
        assert!(again.halted(D2 + 10));
        fs::remove_dir_all(dir).ok();
    }
}
