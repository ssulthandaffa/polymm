//! CLOB order heartbeats with ID-mismatch recovery.
//!
//! The exchange chains heartbeats: each accepted send returns the ID the next
//! send must carry, and 10 seconds without an accepted send queues a cancel of
//! every open order on the API key. A response lost after the server accepted
//! the send leaves the client holding a stale ID, and every later send is then
//! rejected with HTTP 400 "Invalid Heartbeat ID" plus the expected ID. The
//! SDK's built-in loop ignores that and keeps the stale ID, which turns one
//! dropped response into permanent order cancellation. This loop reads the
//! expected ID from the rejection and resends at once.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use polymarket_client_sdk_v2::auth::Uuid;
use polymarket_client_sdk_v2::error::Status;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::venue::AuthClient;

const INTERVAL: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_millis(700);
/// Resends after an ID mismatch within one interval, before backing off.
const MAX_MISMATCH_RESENDS: u32 = 2;
/// The server expires a registration 10 s after the last accepted send. One
/// timed-out send plus its retry stays inside this window, so a single slow
/// request does not make the engine pull its ladders.
pub const FRESH_FOR: Duration = Duration::from_secs(9);

#[derive(Default)]
pub struct Heartbeat {
    /// When the last accepted send left this process. The server accepted
    /// it no earlier, so this is a safe lower bound. Monotonic, so a clock
    /// step cannot make a dead loop look alive.
    last_accepted: Mutex<Option<Instant>>,
    /// Set when the very first send was answered with someone else's ID:
    /// another process (a running bot, or one that just died) is sending
    /// heartbeats on this API key.
    foreign_chain: AtomicBool,
}

impl Heartbeat {
    pub fn fresh(&self) -> bool {
        self.last_accepted
            .lock()
            .expect("heartbeat lock")
            .is_some_and(|t| t.elapsed() < FRESH_FOR)
    }

    pub fn saw_foreign_chain(&self) -> bool {
        self.foreign_chain.load(Ordering::Relaxed)
    }

    fn accepted(&self, sent_at: Instant) {
        *self.last_accepted.lock().expect("heartbeat lock") = Some(sent_at);
    }

    fn ever_accepted(&self) -> bool {
        self.last_accepted.lock().expect("heartbeat lock").is_some()
    }
}

/// What the server expects next after a rejected send, if the rejection says.
enum Rejection {
    /// Mismatch: resend with this ID (None means an empty ID).
    Expected(Option<Uuid>),
    Other,
}

fn classify(err: &polymarket_client_sdk_v2::error::Error) -> Rejection {
    let Some(status) = err.downcast_ref::<Status>() else {
        return Rejection::Other;
    };
    if status.status_code.as_u16() != 400 {
        return Rejection::Other;
    }
    expected_id(&status.message).map_or(Rejection::Other, Rejection::Expected)
}

/// Parses `{"error_msg": "Invalid Heartbeat ID", "heartbeat_id": "..."}`.
fn expected_id(body: &str) -> Option<Option<Uuid>> {
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    if v["error_msg"].as_str() != Some("Invalid Heartbeat ID") {
        return None;
    }
    match v["heartbeat_id"].as_str() {
        None | Some("") => Some(None),
        Some(s) => Uuid::parse_str(s).ok().map(Some),
    }
}

/// Starts the heartbeat loop. Abort the handle to stop sending; the exchange
/// then cancels the key's open orders about 10 seconds later.
pub fn spawn(client: AuthClient) -> (Arc<Heartbeat>, JoinHandle<()>) {
    let state = Arc::new(Heartbeat::default());
    let s = Arc::clone(&state);
    let handle = tokio::spawn(async move {
        let mut id: Option<Uuid> = None;
        let mut ticker = tokio::time::interval(INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            // Keep trying within this interval; sends are serialized.
            let deadline = tokio::time::Instant::now() + INTERVAL - RETRY_DELAY;
            let mut mismatches = 0;
            loop {
                let sent_at = Instant::now();
                let mut resend_now = false;
                match tokio::time::timeout(SEND_TIMEOUT, client.post_heartbeat(id)).await {
                    Ok(Ok(r)) => {
                        id = Some(r.heartbeat_id);
                        s.accepted(sent_at);
                        debug!("heartbeat accepted");
                        break;
                    }
                    Ok(Err(e)) => match classify(&e) {
                        Rejection::Expected(expected) => {
                            if !s.ever_accepted() && expected.is_some() {
                                s.foreign_chain.store(true, Ordering::Relaxed);
                            }
                            debug!(?expected, "heartbeat id mismatch, resending with expected id");
                            id = expected;
                            mismatches += 1;
                            resend_now = mismatches <= MAX_MISMATCH_RESENDS;
                            if !resend_now {
                                warn!("heartbeat id keeps mismatching; is another process using this API key?");
                            }
                        }
                        Rejection::Other => warn!(error = %e, "heartbeat rejected"),
                    },
                    Err(_) => warn!("heartbeat timed out"),
                }
                if tokio::time::Instant::now() + RETRY_DELAY >= deadline {
                    break;
                }
                if !resend_now {
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    });
    (state, handle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mismatch_body_yields_the_expected_id() {
        let body = r#"{"error_msg":"Invalid Heartbeat ID","heartbeat_id":"550e8400-e29b-41d4-a716-446655440000"}"#;
        let id = expected_id(body).unwrap().unwrap();
        assert_eq!(id.to_string(), "550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    fn empty_expected_id_means_start_over() {
        let body = r#"{"error_msg":"Invalid Heartbeat ID","heartbeat_id":""}"#;
        assert_eq!(expected_id(body), Some(None));
    }

    #[test]
    fn other_bad_requests_are_not_mismatches() {
        assert_eq!(expected_id(r#"{"error":"Invalid payload"}"#), None);
        assert_eq!(expected_id("not json"), None);
    }

    #[test]
    fn fresh_only_after_a_recent_accept() {
        let h = Heartbeat::default();
        assert!(!h.fresh());
        h.accepted(Instant::now());
        assert!(h.fresh());
        h.accepted(Instant::now() - FRESH_FOR - Duration::from_millis(1));
        assert!(!h.fresh());
    }

    #[test]
    fn one_timeout_and_retry_stay_fresh() {
        // Accepted send at t0; the next one (t0+5) times out after
        // SEND_TIMEOUT, and its retry leaves RETRY_DELAY later.
        let retry_sent = INTERVAL + SEND_TIMEOUT + RETRY_DELAY;
        assert!(retry_sent < FRESH_FOR);
        assert!(FRESH_FOR < Duration::from_secs(10));
    }
}
