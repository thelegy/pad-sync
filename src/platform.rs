use crate::backends::{AnyPadBackend, BackendRegistry};
use crate::supervisor::SupervisorHandle;
use anyhow::{Result, anyhow};
use regex::RegexSet;
use serde::Deserialize;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use tokio::sync::mpsc;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformInfo {
    pub name: String,
    #[serde(rename = "match")]
    pub match_regex: String,
    pub archive_root: String,
    // #[serde(default = "default_poll_interval_secs")]
    // pub poll_interval_secs: u64,
    // #[serde(default = "default_domain_gap_secs")]
    // pub domain_gap_secs: u64,
    // #[serde(default = "default_max_backoff_secs")]
    // pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    pub kind: String,
    #[serde(flatten)]
    pub info: PlatformInfo,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformsFile {
    pub platforms: Vec<PlatformConfig>,
}

#[derive(Debug, Clone)]
pub struct Platform {
    pub backend: Arc<AnyPadBackend>,
    pub info: PlatformInfo,
}
impl Platform {
    pub fn new(registry: &BackendRegistry, config: PlatformConfig) -> Result<Self> {
        let backend = registry.backend_for_kind(&config.kind)?;
        let info = config.info;
        Ok(Platform { backend, info })
    }
}

#[derive(Debug, Clone)]
pub enum Workload {
    Add(Url),
    Remove(Url),
}

#[derive(Debug)]
pub struct Platforms {
    platforms: Arc<[Platform]>,
    regexes: RegexSet,
    work_sender: mpsc::UnboundedSender<Workload>,
}
impl DerefMut for Platforms {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.platforms
    }
}
impl Deref for Platforms {
    type Target = Arc<[Platform]>;
    fn deref(&self) -> &Self::Target {
        &self.platforms
    }
}
impl Platforms {
    pub fn new(
        supervisor: &SupervisorHandle,
        registry: &BackendRegistry,
        platform_configs: Vec<PlatformConfig>,
    ) -> Result<Arc<Self>> {
        let platforms: Arc<[_]> = platform_configs
            .into_iter()
            .map(|config| Platform::new(registry, config))
            .collect::<Result<_>>()?;
        let regexes = platforms.iter().map(|x| &x.info.match_regex);
        let regexes = RegexSet::new(regexes)?;
        let (work_sender, mut work_receiver) = mpsc::unbounded_channel();
        let platforms = Arc::new(Self {
            platforms,
            regexes,
            work_sender,
        });

        supervisor.spawn({
            let _platforms = platforms.clone();
            let supervisor = supervisor.clone();
            async move {
                while let Some(workload) = supervisor
                    .token()
                    .run_until_cancelled(work_receiver.recv())
                    .await
                {
                    match workload {
                        Some(Workload::Add(url)) => {
                            log::info!("Add: {}", url);
                        }
                        Some(Workload::Remove(url)) => {
                            log::info!("Remove: {}", url);
                        }
                        None => todo!(),
                    }
                }
                Ok(())
            }
        })?;
        Ok(platforms)
    }
    pub fn platform_for_url(&self, url: &Url) -> Result<Option<&Platform>> {
        let matches: Vec<_> = self.regexes.matches(url.as_str()).iter().collect();
        let index_to_platform = |idx: &usize| {
            self.platforms
                .get(*idx)
                .ok_or_else(|| anyhow!("Failed to find Platform for matched regex"))
        };

        Ok(match matches.as_slice() {
            [] => {
                log::warn!("Url {} matches no platform", url);
                None
            }
            [idx] => Some(index_to_platform(idx)?),
            idxes => {
                let platforms = idxes
                    .iter()
                    .map(index_to_platform)
                    .map(|result| result.map(|platform| &platform.info.name))
                    .collect::<Result<Vec<_>>>()?;
                log::warn!("Url {} matches multiple platforms: {:?}", url, platforms);
                None
            }
        })
    }
    pub fn add_monitored_url(&self, url: &Url) {
        if let Err(e) = self.work_sender.send(Workload::Add(url.clone())) {
            log::warn!("Failed to add monitored_url: {}", e);
        }
    }
    pub fn remove_monitored_url(&self, url: &Url) {
        if let Err(e) = self.work_sender.send(Workload::Remove(url.clone())) {
            log::warn!("Failed to remove monitored_url: {}", e);
        }
    }
}
