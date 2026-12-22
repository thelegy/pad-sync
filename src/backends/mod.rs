use crate::archive_repo::Frontmatter;
use anyhow::{Result, anyhow};
use std::{collections::HashMap, sync::Arc};
use url::Url;

pub mod etherpad;

/// Whether a fetch failure should delay other documents on the platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureScope {
    Document,
    Platform,
}

pub fn failure_scope(error: &anyhow::Error) -> FailureScope {
    let Some(error) = error.downcast_ref::<reqwest::Error>() else {
        return FailureScope::Document;
    };
    if let Some(status) = error.status() {
        if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
            return FailureScope::Platform;
        }
        return FailureScope::Document;
    }
    if error.is_connect() || error.is_timeout() || error.is_request() || error.is_body() {
        FailureScope::Platform
    } else {
        FailureScope::Document
    }
}

#[allow(async_fn_in_trait)]
pub trait PadBackend: Send + Sync {
    fn kind(&self) -> &'static str;
    fn domain_regex(&self, domain: &str) -> Result<String>;
    fn mapping_defaults(&self) -> crate::url_mapping::MappingDefaults;
    fn parse_links(&self, url: &Url, content: &str) -> Result<Vec<Url>>;

    async fn fetch(&self, url: &Url) -> Result<(Frontmatter, String)>;
}

#[derive(Debug)]
pub enum AnyPadBackend {
    Etherpad(etherpad::EtherpadBackend),
}
impl PadBackend for AnyPadBackend {
    fn kind(&self) -> &'static str {
        match self {
            AnyPadBackend::Etherpad(backend) => backend.kind(),
        }
    }

    fn domain_regex(&self, domain: &str) -> Result<String> {
        match self {
            Self::Etherpad(backend) => backend.domain_regex(domain),
        }
    }

    fn mapping_defaults(&self) -> crate::url_mapping::MappingDefaults {
        match self {
            Self::Etherpad(backend) => backend.mapping_defaults(),
        }
    }

    fn parse_links(&self, url: &Url, content: &str) -> Result<Vec<Url>> {
        match self {
            AnyPadBackend::Etherpad(backend) => backend.parse_links(url, content),
        }
    }

    async fn fetch(&self, url: &Url) -> Result<(Frontmatter, String)> {
        match self {
            AnyPadBackend::Etherpad(backend) => backend.fetch(url).await,
        }
    }
}

#[derive(Debug)]
pub struct BackendRegistry(HashMap<&'static str, Arc<AnyPadBackend>>);

impl BackendRegistry {
    pub fn new() -> Self {
        use AnyPadBackend as K;
        let mut registry = Self(Default::default());
        registry.register(K::Etherpad(etherpad::EtherpadBackend::new()));
        registry
    }

    fn register(&mut self, backend: AnyPadBackend) {
        self.0.insert(backend.kind(), Arc::new(backend));
    }

    pub fn backend_for_kind(&self, kind: &str) -> Result<Arc<AnyPadBackend>> {
        self.0
            .get(kind)
            .map(Clone::clone)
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

    #[tokio::test]
    async fn classifies_http_errors_through_context() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        for (status, expected) in [
            (403, FailureScope::Document),
            (404, FailureScope::Document),
            (410, FailureScope::Document),
            (408, FailureScope::Platform),
            (429, FailureScope::Platform),
            (500, FailureScope::Platform),
            (503, FailureScope::Platform),
        ] {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
            let address = listener.local_addr()?;
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await?;
                let mut request = [0; 4096];
                socket.read(&mut request).await?;
                socket.write_all(format!("HTTP/1.1 {status} Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await?;
                Ok::<_, anyhow::Error>(())
            });
            let backend = etherpad::EtherpadBackend::new();
            let outcome = backend
                .fetch(&Url::parse(&format!("http://{address}/pad"))?)
                .await;
            let error = outcome
                .err()
                .ok_or_else(|| anyhow!("expected HTTP failure"))?;
            assert_eq!(
                failure_scope(&error),
                expected,
                "status {status}: {error:#}"
            );
            server.await??;
        }
        assert_eq!(
            failure_scope(&anyhow!("invalid document payload")),
            FailureScope::Document
        );
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        drop(listener);
        let error = etherpad::EtherpadBackend::new()
            .fetch(&Url::parse(&format!("http://{address}/pad"))?)
            .await
            .err()
            .ok_or_else(|| anyhow!("expected connection failure"))?;
        assert_eq!(failure_scope(&error), FailureScope::Platform);
        Ok(())
    }

    #[test]
    fn registry_returns_etherpad_backend() -> Result<()> {
        let registry = BackendRegistry::new();
        assert_eq!(registry.backend_for_kind("etherpad")?.kind(), "etherpad");
        Ok(())
    }
}
