use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use notify::{Event, EventKind, RecursiveMode, Watcher};
use tokio::sync::{RwLock, mpsc};
use tracing::{error, info, warn};

use super::{ChainConfig, Config, HttpConfig};
use crate::api::{SharedTrustedNetworks, TrustedNetworks};

pub type SharedHttpConfig = Arc<RwLock<HttpConfig>>;

#[derive(Debug, Clone)]
pub struct NewChainEvent {
    pub chain: ChainConfig,
}

pub struct ConfigWatcher {
    config_path: PathBuf,
    http_config: SharedHttpConfig,
    trusted_networks: SharedTrustedNetworks,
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
        let trusted_networks = TrustedNetworks::from_config(&initial_config.http)?;

        Ok(Self {
            config_path,
            http_config: Arc::new(RwLock::new(initial_config.http.clone())),
            trusted_networks: Arc::new(std::sync::RwLock::new(trusted_networks)),
            chain_tx,
            known_chain_ids: Arc::new(RwLock::new(known_chain_ids)),
        })
    }

    pub fn http_config(&self) -> SharedHttpConfig {
        Arc::clone(&self.http_config)
    }

    pub fn trusted_networks(&self) -> SharedTrustedNetworks {
        Arc::clone(&self.trusted_networks)
    }

    pub fn start(self) -> Result<()> {
        let config_path = self.config_path.clone();
        let http_config = self.http_config.clone();
        let trusted_networks = self.trusted_networks.clone();
        let chain_tx = self.chain_tx.clone();
        let known_chain_ids = self.known_chain_ids.clone();

        let (tx, mut rx) = mpsc::channel::<()>(1);

        let mut watcher =
            notify::recommended_watcher(move |res: Result<Event, notify::Error>| match res {
                Ok(event) => {
                    if matches!(event.kind, EventKind::Modify(_) | EventKind::Create(_)) {
                        let _ = tx.blocking_send(());
                    }
                }
                Err(e) => {
                    warn!(error = %e, "Config watcher error");
                }
            })?;

        let watch_path = config_path.parent().unwrap_or(&config_path);
        watcher.watch(watch_path, RecursiveMode::NonRecursive)?;

        info!(path = %config_path.display(), "Config watcher started");

        tokio::spawn(async move {
            let _watcher = watcher;
            let mut debounce = tokio::time::interval(tokio::time::Duration::from_millis(500));
            debounce.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let mut pending = false;

            loop {
                tokio::select! {
                    Some(()) = rx.recv() => {
                        pending = true;
                    }
                    _ = debounce.tick() => {
                        if pending {
                            pending = false;
                            if let Err(e) = reload_config(
                                &config_path,
                                &http_config,
                                &trusted_networks,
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
    trusted_networks: &SharedTrustedNetworks,
    chain_tx: &mpsc::Sender<NewChainEvent>,
    known_chain_ids: &Arc<RwLock<HashSet<u64>>>,
) -> Result<()> {
    let new_config = Config::load(config_path)?;
    let new_trusted_networks = TrustedNetworks::from_config(&new_config.http)?;

    {
        let mut http = http_config.write().await;
        *http = new_config.http.clone();
    }

    {
        let mut networks = trusted_networks
            .write()
            .map_err(|_| anyhow::anyhow!("trusted network lock poisoned"))?;
        *networks = new_trusted_networks;
    }

    let mut known = known_chain_ids.write().await;
    for chain in &new_config.chains {
        if !known.contains(&chain.chain_id) {
            info!(
                chain = %chain.name,
                chain_id = chain.chain_id,
                "New chain detected, starting indexer"
            );
            known.insert(chain.chain_id);
            chain_tx
                .send(NewChainEvent {
                    chain: chain.clone(),
                })
                .await?;
        }
    }

    info!("Config reloaded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PrometheusConfig;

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

    #[test]
    fn test_new_rejects_invalid_trusted_proxy() {
        let config = Config {
            http: HttpConfig {
                trusted_proxies: vec!["100.64.0.0/33".to_string()],
                ..Default::default()
            },
            prometheus: PrometheusConfig::default(),
            chains: vec![],
        };
        let (chain_tx, _chain_rx) = mpsc::channel(1);

        let result = ConfigWatcher::new(PathBuf::from("config.toml"), &config, chain_tx);

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_reload_updates_trusted_networks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let write_config = |http: &str| {
            std::fs::write(
                &path,
                format!(
                    "[http]\n{http}\n\n[[chains]]\nname = \"test\"\nchain_id = 1\nrpc_url = \"http://localhost:8545\"\n\n[chains.postgres]\nurl = \"postgres://tidx@localhost/tidx\"\n"
                ),
            )
            .unwrap();
        };
        write_config("trusted_cidrs = [\"127.0.0.1/32\"]\ntrusted_proxies = [\"10.0.0.0/8\"]");
        let config = Config::load(&path).unwrap();
        let (chain_tx, _chain_rx) = mpsc::channel(1);
        let watcher = ConfigWatcher::new(path.clone(), &config, chain_tx.clone()).unwrap();
        let networks = watcher.trusted_networks();
        let known = Arc::new(RwLock::new(HashSet::from([1])));

        write_config("trusted_cidrs = [\"100.64.0.0/10\"]\ntrusted_proxies = [\"192.168.0.0/16\"]");
        reload_config(&path, &watcher.http_config(), &networks, &chain_tx, &known)
            .await
            .unwrap();
        {
            let networks = networks.read().unwrap();
            assert!(networks.is_admin(&"100.64.0.1".parse().unwrap()));
            assert!(!networks.is_admin(&"127.0.0.1".parse().unwrap()));
            assert!(networks.is_proxy(&"192.168.1.1".parse().unwrap()));
            assert!(!networks.is_proxy(&"10.0.0.1".parse().unwrap()));
        }

        // An invalid list keeps the previous configuration.
        write_config("trusted_proxies = [\"100.64.0.0/33\"]");
        assert!(
            reload_config(&path, &watcher.http_config(), &networks, &chain_tx, &known)
                .await
                .is_err()
        );
        assert!(
            networks
                .read()
                .unwrap()
                .is_proxy(&"192.168.1.1".parse().unwrap())
        );
    }
}
