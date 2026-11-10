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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use polymarket_client_sdk_v2::auth::Uuid;
use polymarket_client_sdk_v2::error::Status;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::venue::AuthClient;

const INTERVAL: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(3);
const RETRY_DELAY: Duration = Duration::from_millis(700);
/// The server expires a registration after 10 s; treat it as at risk sooner.
pub const FRESH_FOR: Duration = Duration::from_secs(8);

#[derive(Default)]
pub struct Heartbeat {
    /// Unix milliseconds of the last accepted send, 0 before the first.
    last_accepted_ms: AtomicU64,
}

impl Heartbeat {
    pub fn fresh(&self) -> bool {
        let last = self.last_accepted_ms.load(Ordering::Relaxed);
        last > 0 && now_ms().saturating_sub(last) < FRESH_FOR.as_millis() as u64
    }

    fn accepted(&self) {
        self.last_accepted_ms.store(now_ms(), Ordering::Relaxed);
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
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
            loop {
                match tokio::time::timeout(SEND_TIMEOUT, client.post_heartbeat(id)).await {
                    Ok(Ok(r)) => {
                        id = Some(r.heartbeat_id);
                        s.accepted();
                        debug!("heartbeat accepted");
                        break;
                    }
                    Ok(Err(e)) => match classify(&e) {
                        Rejection::Expected(expected) => {
                            debug!(?expected, "heartbeat id mismatch, resending with expected id");
                            id = expected;
                            continue;
                        }
                        Rejection::Other => warn!(error = %e, "heartbeat rejected"),
                    },
                    Err(_) => warn!("heartbeat timed out"),
                }
                if tokio::time::Instant::now() + RETRY_DELAY >= deadline {
                    break;
                }
                tokio::time::sleep(RETRY_DELAY).await;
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
        h.accepted();
        assert!(h.fresh());
        h.last_accepted_ms
            .store(now_ms() - FRESH_FOR.as_millis() as u64 - 1, Ordering::Relaxed);
        assert!(!h.fresh());
    }
}
