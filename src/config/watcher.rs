use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use notify::{Event, RecursiveMode, Watcher};
use tokio::sync::{RwLock, mpsc};
use tracing::{error, info, warn};

use super::{ChainConfig, Config, HttpConfig};
use crate::api::{SharedTrustedCidrs, parse_cidrs};

pub type SharedHttpConfig = Arc<RwLock<HttpConfig>>;

#[derive(Debug, Clone)]
pub struct NewChainEvent {
    pub chain: ChainConfig,
    known: Arc<RwLock<HashSet<u64>>>,
}

impl NewChainEvent {
    /// Release the in-flight reservation so reconciliation can retry.
    pub async fn initialization_failed(&self) {
        self.known.write().await.remove(&self.chain.chain_id);
    }
}

pub struct ConfigWatcher {
    config_path: PathBuf,
    http_config: SharedHttpConfig,
    trusted_cidrs: SharedTrustedCidrs,
    chain_tx: mpsc::Sender<NewChainEvent>,
    known_chain_ids: Arc<RwLock<HashSet<u64>>>,
}

impl ConfigWatcher {
    pub fn new(
        config_path: PathBuf,
        initial_config: &Config,
        chain_tx: mpsc::Sender<NewChainEvent>,
    ) -> Result<Self> {
        let known_chain_ids: HashSet<u64> =
            initial_config.chains.iter().map(|c| c.chain_id).collect();
        let trusted_cidrs = parse_cidrs(&initial_config.http.trusted_cidrs)?;

        Ok(Self {
            config_path,
            http_config: Arc::new(RwLock::new(initial_config.http.clone())),
            trusted_cidrs: Arc::new(std::sync::RwLock::new(trusted_cidrs)),
            chain_tx,
            known_chain_ids: Arc::new(RwLock::new(known_chain_ids)),
        })
    }

    pub fn http_config(&self) -> SharedHttpConfig {
        Arc::clone(&self.http_config)
    }

    pub fn trusted_cidrs(&self) -> SharedTrustedCidrs {
        Arc::clone(&self.trusted_cidrs)
    }

    pub fn start(self) -> Result<()> {
        let config_path = self.config_path.clone();
        let http_config = self.http_config.clone();
        let trusted_cidrs = self.trusted_cidrs.clone();
        let chain_tx = self.chain_tx.clone();
        let known_chain_ids = self.known_chain_ids.clone();

        let (tx, mut rx) = mpsc::channel::<()>(1);

        let mut watcher =
            notify::recommended_watcher(move |res: Result<Event, notify::Error>| match res {
                Ok(event)
                    if event.need_rescan()
                        || !matches!(event.kind, notify::EventKind::Access(_)) =>
                {
                    let _ = tx.try_send(());
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(error = %e, "Config watcher error");
                    let _ = tx.try_send(());
                }
            })?;

        let watch_path = config_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        watcher.watch(watch_path, RecursiveMode::NonRecursive)?;

        info!(path = %config_path.display(), "Config watcher started");

        tokio::spawn(async move {
            let _watcher = watcher;
            let mut debounce = tokio::time::interval(tokio::time::Duration::from_millis(500));
            debounce.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            // Reconcile after registration and periodically: a bind-mounted file
            // can change without its parent directory receiving an event.
            let mut pending = true;
            let mut ticks = 0;

            loop {
                tokio::select! {
                    Some(()) = rx.recv() => {
                        pending = true;
                    }
                    _ = debounce.tick() => {
                        ticks += 1;
                        if pending || ticks >= 10 {
                            ticks = 0;
                            pending = false;
                            if let Err(e) = reload_config(
                                &config_path,
                                &http_config,
                                &trusted_cidrs,
                                &chain_tx,
                                &known_chain_ids,
                            ).await {
                                error!(error = %e, "Failed to reload config");
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }
}

async fn reload_config(
    config_path: &PathBuf,
    http_config: &SharedHttpConfig,
    trusted_cidrs: &SharedTrustedCidrs,
    chain_tx: &mpsc::Sender<NewChainEvent>,
    known_chain_ids: &Arc<RwLock<HashSet<u64>>>,
) -> Result<()> {
    let new_config = Config::load(config_path)?;
    let new_trusted_cidrs = parse_cidrs(&new_config.http.trusted_cidrs)?;

    {
        let mut http = http_config.write().await;
        *http = new_config.http.clone();
    }

    {
        let mut cidrs = trusted_cidrs
            .write()
            .map_err(|_| anyhow::anyhow!("trusted CIDR lock poisoned"))?;
        *cidrs = new_trusted_cidrs;
    }

    let mut known = known_chain_ids.write().await;
    for chain in &new_config.chains {
        if !known.contains(&chain.chain_id) {
            info!(
                chain = %chain.name,
                chain_id = chain.chain_id,
                "New chain detected, starting indexer"
            );
            let Ok(permit) = chain_tx.try_reserve() else {
                // Retry on the next tick without blocking unrelated trust updates.
                break;
            };
            known.insert(chain.chain_id);
            permit.send(NewChainEvent {
                chain: chain.clone(),
                known: Arc::clone(known_chain_ids),
            });
        }
    }

    tracing::debug!("Config reloaded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PrometheusConfig;

    #[tokio::test]
    async fn retry_chain_after_failure_without_blocking_trust_updates() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.toml");
        let config = r#"
            [http]
            trusted_cidrs = ["127.0.0.1/32"]
            [[chains]]
            chain_id=1
            name="local"
            rpc_url="http://localhost"
            [chains.postgres]
            url="postgres://localhost/tidx"
        "#;
        std::fs::write(&file, config).unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let known = Arc::new(RwLock::new(HashSet::new()));
        let trusted = Arc::default();
        let http = Arc::default();
        let reload = || reload_config(&file, &http, &trusted, &tx, &known);
        reload().await.unwrap();
        assert_eq!(trusted.read().unwrap().len(), 1);
        known.write().await.clear();
        std::fs::write(&file, config.replace(r#""127.0.0.1/32""#, "")).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), reload())
            .await
            .unwrap()
            .unwrap();
        assert!(trusted.read().unwrap().is_empty());
        rx.recv().await.unwrap().initialization_failed().await;
        reload().await.unwrap();
        assert_eq!(rx.try_recv().unwrap().chain.chain_id, 1);
        reload().await.unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn test_new_rejects_invalid_trusted_cidr() {
        let config = Config {
            http: HttpConfig {
                trusted_cidrs: vec!["100.64.0.0/33".to_string()],
                ..Default::default()
            },
            prometheus: PrometheusConfig::default(),
            chains: vec![],
        };
        let (chain_tx, _chain_rx) = mpsc::channel(1);

        let result = ConfigWatcher::new(PathBuf::from("config.toml"), &config, chain_tx);

        assert!(result.is_err());
    }
}
