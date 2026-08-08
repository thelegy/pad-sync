use crate::backends::{BackendRegistry, PadBackendKind};
use anyhow::{Result, anyhow};
use regex::RegexSet;
use serde::Deserialize;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformInfo {
    pub name: String,
    #[serde(rename = "match")]
    //#[serde(with = "serde_regex")]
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
    pub kind: Arc<PadBackendKind>,
    pub info: PlatformInfo,
}
impl Platform {
    pub fn new(registry: &BackendRegistry, config: PlatformConfig) -> Result<Self> {
        let kind = registry.backend_for_kind(&config.kind)?;
        let info = config.info;
        Ok(Platform { kind, info })
    }
}

#[derive(Debug, Clone)]
pub struct Platforms {
    platforms: Arc<[Platform]>,
    regexes: RegexSet,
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
    pub fn new(platforms: Arc<[Platform]>) -> Result<Self> {
        let regexes = platforms.iter().map(|x| &x.info.match_regex);
        let regexes = RegexSet::new(regexes)?;
        Ok(Self { platforms, regexes })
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
}
