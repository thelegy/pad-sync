use crate::config::PlatformRuntime;
use anyhow::{Result, bail};
use async_trait::async_trait;
use std::sync::Arc;
use url::Url;

pub mod etherpad;

#[derive(Debug, Clone)]
pub struct FetchSnapshot {
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}

#[async_trait]
pub trait PadBackend: Send + Sync {
    fn kind(&self) -> &'static str;

    async fn fetch(&self, platform: &PlatformRuntime, url: &Url) -> Result<FetchSnapshot>;
}

#[derive(Clone)]
pub struct BackendRegistry {
    etherpad: Arc<etherpad::EtherpadBackend>,
}

impl BackendRegistry {
    pub fn new() -> Self {
        Self {
            etherpad: Arc::new(etherpad::EtherpadBackend::new()),
        }
    }

    pub fn backend_for_kind(&self, kind: &str) -> Result<Arc<dyn PadBackend>> {
        match kind {
            "etherpad" => Ok(self.etherpad.clone()),
            other => bail!("unsupported backend kind: {}", other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_returns_etherpad_backend() {
        let registry = BackendRegistry::new();
        assert_eq!(
            registry.backend_for_kind("etherpad").unwrap().kind(),
            "etherpad"
        );
    }
}
