use std::env;
use std::path::PathBuf;
use std::str::FromStr;

use anyhow::{Context, Result, bail};
use polymarket_client_sdk_v2::types::{Address, Decimal};

/// Kept at the batch size the CLOB has historically accepted; larger batches
/// would fail every post and leave the bot quoting nothing.
const MAX_BATCH: usize = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalletKind {
    Eoa,
    Proxy,
    Safe,
    /// Default for Polymarket accounts deployed since May 2026: a smart wallet
    /// owned by an EOA, signing with signature type 3 (EIP-1271).
    Deposit,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub assets: Vec<String>,
    pub k: Decimal,
    pub min_price: Decimal,
    pub max_price: Decimal,
    pub start_offset_s: u64,
    pub stop_offset_s: u64,
    pub refresh_ms: u64,
    pub max_cost_per_market: Decimal,
    pub daily_loss_limit: Decimal,
    pub batch_size: usize,
    pub clob_host: String,
    pub gamma_host: String,
    pub rpc_url: String,
    pub wallet: WalletKind,
    pub funder: Option<Address>,
    pub auto_redeem: bool,
    pub data_dir: PathBuf,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let assets: Vec<String> = var_or("POLYMM_ASSETS", "btc,eth,sol")
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        for a in &assets {
            if !matches!(a.as_str(), "btc" | "eth" | "sol") {
                bail!("unsupported asset {a}");
            }
        }
        // Two loops on one market would cancel each other's orders.
        let mut seen = std::collections::HashSet::new();
        let assets: Vec<String> = assets.into_iter().filter(|a| seen.insert(a.clone())).collect();

        let wallet = match var_or("POLYMM_WALLET", "eoa").as_str() {
            "eoa" => WalletKind::Eoa,
            "proxy" => WalletKind::Proxy,
            "safe" => WalletKind::Safe,
            "deposit" => WalletKind::Deposit,
            other => bail!("POLYMM_WALLET must be eoa, proxy, safe or deposit, got {other}"),
        };
        let funder = match env::var("POLYMM_FUNDER") {
            Ok(s) if !s.trim().is_empty() => {
                Some(Address::from_str(s.trim()).context("POLYMM_FUNDER")?)
            }
            _ => None,
        };

        let cfg = Self {
            assets,
            k: parse("POLYMM_K", "1.3")?,
            min_price: parse("POLYMM_MIN_PRICE", "0.01")?,
            max_price: parse("POLYMM_MAX_PRICE", "0.99")?,
            start_offset_s: parse("POLYMM_START_S", "15")?,
            stop_offset_s: parse("POLYMM_STOP_S", "240")?,
            refresh_ms: parse("POLYMM_REFRESH_MS", "3000")?,
            max_cost_per_market: parse("POLYMM_MAX_COST_PER_MARKET", "50")?,
            daily_loss_limit: parse("POLYMM_DAILY_LOSS_LIMIT", "25")?,
            batch_size: parse("POLYMM_BATCH_SIZE", "15")?,
            clob_host: var_or("CLOB_HOST", "https://clob.polymarket.com"),
            gamma_host: var_or("GAMMA_HOST", "https://gamma-api.polymarket.com"),
            rpc_url: var_or("POLYGON_RPC_URL", "https://polygon-bor-rpc.publicnode.com"),
            wallet,
            funder,
            auto_redeem: parse("POLYMM_AUTO_REDEEM", "true")?,
            data_dir: PathBuf::from(var_or("POLYMM_DATA_DIR", "data")),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        if self.assets.is_empty() {
            bail!("POLYMM_ASSETS is empty");
        }
        if self.k <= Decimal::ZERO {
            bail!("POLYMM_K must be positive");
        }
        if self.min_price <= Decimal::ZERO || self.max_price >= Decimal::ONE {
            bail!("price range must sit inside (0, 1)");
        }
        if self.min_price > self.max_price {
            bail!("POLYMM_MIN_PRICE is above POLYMM_MAX_PRICE");
        }
        if self.start_offset_s >= self.stop_offset_s || self.stop_offset_s >= 300 {
            bail!("need POLYMM_START_S < POLYMM_STOP_S < 300");
        }
        if self.refresh_ms < 500 {
            bail!("POLYMM_REFRESH_MS below 500 will hit rate limits");
        }
        if self.batch_size == 0 || self.batch_size > MAX_BATCH {
            bail!("POLYMM_BATCH_SIZE must be 1..={MAX_BATCH}");
        }
        if self.max_cost_per_market <= Decimal::ZERO {
            bail!("POLYMM_MAX_COST_PER_MARKET must be positive");
        }
        if self.daily_loss_limit <= Decimal::ZERO {
            bail!("POLYMM_DAILY_LOSS_LIMIT must be positive");
        }
        if self.wallet == WalletKind::Eoa && self.funder.is_some() {
            bail!("POLYMM_FUNDER is only used with POLYMM_WALLET=proxy, safe or deposit");
        }
        Ok(())
    }
}

fn var_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_owned())
}

fn parse<T: FromStr>(key: &str, default: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    let raw = var_or(key, default);
    raw.trim()
        .parse::<T>()
        .map_err(|e| anyhow::anyhow!("{key}={raw}: {e}"))
}
