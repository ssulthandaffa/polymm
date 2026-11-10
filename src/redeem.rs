//! Redeems winning positions on the Conditional Tokens contract. Only works
//! when the positions sit in the EOA itself; proxy and Safe wallets hold them
//! in a contract wallet, so those are claimed from the Polymarket UI.

use std::time::Duration;

use anyhow::{Context, Result};
use alloy::providers::{DynProvider, Provider, ProviderBuilder};
use polymarket_client_sdk_v2::ctf;
use polymarket_client_sdk_v2::ctf::types::RedeemPositionsRequest;
use polymarket_client_sdk_v2::types::Address;
use polymarket_client_sdk_v2::{POLYGON, contract_config};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::market::Market;
use crate::venue::Signer;

const ATTEMPTS: u32 = 5;
const RETRY_DELAY: Duration = Duration::from_secs(60);
const TX_TIMEOUT: Duration = Duration::from_secs(120);

pub struct Redeemer {
    client: ctf::Client<DynProvider>,
    collateral: Address,
    /// One transaction at a time from this EOA, so concurrent settles never
    /// race each other for a nonce.
    serial: Mutex<()>,
}

impl Redeemer {
    pub async fn new(rpc_url: &str, signer: Signer) -> Result<Self> {
        let provider = ProviderBuilder::new()
            .wallet(signer)
            .connect(rpc_url)
            .await
            .with_context(|| format!("connect {rpc_url}"))?
            .erased();
        let collateral = contract_config(POLYGON, false)
            .context("no Polygon contract config")?
            .collateral;
        Ok(Self {
            client: ctf::Client::new(provider, POLYGON)?,
            collateral,
            serial: Mutex::new(()),
        })
    }

    /// Retries for a few minutes, since the oracle report can land on chain
    /// after Gamma already shows the market as resolved.
    pub async fn redeem(&self, market: &Market) {
        let request = RedeemPositionsRequest::for_binary_market(self.collateral, market.condition_id);
        for attempt in 1..=ATTEMPTS {
            let outcome = {
                let _turn = self.serial.lock().await;
                tokio::time::timeout(TX_TIMEOUT, self.client.redeem_positions(&request)).await
            };
            match outcome {
                Ok(Ok(r)) => {
                    info!(slug = %market.slug, tx = %r.transaction_hash, "redeemed");
                    return;
                }
                Ok(Err(e)) => warn!(slug = %market.slug, attempt, error = %e, "redeem failed"),
                Err(_) => warn!(slug = %market.slug, attempt, "redeem timed out"),
            }
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }
}
