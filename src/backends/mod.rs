use std::collections::HashMap;

use crate::config::Platform;
use crate::git_store::Frontmatter;
use anyhow::{Result, anyhow};
use url::Url;

pub mod etherpad;

#[derive(Debug, Clone)]
pub struct FetchSnapshot {
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}

#[allow(async_fn_in_trait)]
pub trait PadBackend: Send + Sync {
    fn kind(&self) -> &'static str;
    fn parse_links(&self, url: &Url, content: &str) -> Result<Vec<Url>>;

    async fn fetch(&self, url: &Url) -> Result<(Frontmatter, String)>;
}

pub enum PadBackendKind {
    Etherpad(etherpad::EtherpadBackend),
}
impl PadBackendKind {
    pub async fn fetch_legacy(&self, _platform: &Platform, url: &Url) -> Result<FetchSnapshot> {
        let (frontmatter, content) = self.fetch(url).await?;
        let links = self.parse_links(url, &content)?;
        Ok(FetchSnapshot {
            title: frontmatter.title,
            markdown: content,
            links,
        })
    }
}
impl PadBackend for PadBackendKind {
    fn kind(&self) -> &'static str {
        match self {
            PadBackendKind::Etherpad(backend) => backend.kind(),
        }
    }

    fn parse_links(&self, url: &Url, content: &str) -> Result<Vec<Url>> {
        match self {
            PadBackendKind::Etherpad(backend) => backend.parse_links(url, content),
        }
    }

    async fn fetch(&self, url: &Url) -> Result<(Frontmatter, String)> {
        match self {
            PadBackendKind::Etherpad(backend) => backend.fetch(url).await,
        }
    }
}

pub struct BackendRegistry(HashMap<&'static str, PadBackendKind>);

impl BackendRegistry {
    pub fn new() -> Self {
        use PadBackendKind as K;
        let mut registry = Self(Default::default());
        registry.register(K::Etherpad(etherpad::EtherpadBackend::new()));
        registry
    }

    fn register(&mut self, backend: PadBackendKind) {
        self.0.insert(backend.kind(), backend);
    }

    pub fn backend_for_kind(&self, kind: &str) -> Result<&PadBackendKind> {
        self.0
            .get(kind)
            .ok_or_else(|| anyhow!("unsupported backend kind: {}", kind))
    }
}

impl Default for BackendRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_returns_etherpad_backend() -> Result<()> {
        let registry = BackendRegistry::new();
        assert_eq!(registry.backend_for_kind("etherpad")?.kind(), "etherpad");
        Ok(())
    }
}
