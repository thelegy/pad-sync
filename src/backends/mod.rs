use crate::config::PlatformRuntime;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use regex::Regex;
use std::sync::Arc;
use tokio::fs;
use url::Url;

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

#[derive(Debug, Default)]
pub struct MarkdownBackend {
    client: reqwest::Client,
}

impl MarkdownBackend {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    async fn fetch_text(&self, url: &Url) -> Result<String> {
        match url.scheme() {
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| anyhow::anyhow!("invalid file url: {}", url))?;
                fs::read_to_string(path)
                    .await
                    .context("failed to read file url")
            }
            "http" | "https" => {
                let response = self
                    .client
                    .get(url.as_str())
                    .send()
                    .await
                    .context("failed to fetch url")?;
                let response = response
                    .error_for_status()
                    .context("unexpected HTTP status")?;
                response
                    .text()
                    .await
                    .context("failed to decode response text")
            }
            other => bail!("unsupported URL scheme for markdown backend: {}", other),
        }
    }

    fn extract_links(&self, markdown: &str, base: &Url) -> Vec<Url> {
        let link_regex = Regex::new(r"\[[^\]]+\]\(([^\)\s]+)\)").expect("valid regex");
        let mut links = Vec::new();
        for captures in link_regex.captures_iter(markdown) {
            if let Some(raw) = captures.get(1) {
                let raw = raw.as_str().trim_matches('"');
                if let Ok(link) = base.join(raw) {
                    links.push(link);
                }
            }
        }
        links.sort();
        links.dedup();
        links
    }

    fn title_from_markdown(&self, markdown: &str) -> Option<String> {
        for line in markdown.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("# ") {
                return Some(rest.trim().to_string());
            }
        }
        None
    }
}

#[async_trait]
impl PadBackend for MarkdownBackend {
    fn kind(&self) -> &'static str {
        "markdown"
    }

    async fn fetch(&self, _platform: &PlatformRuntime, url: &Url) -> Result<FetchSnapshot> {
        let markdown = self.fetch_text(url).await?;
        let links = self.extract_links(&markdown, url);
        Ok(FetchSnapshot {
            title: self.title_from_markdown(&markdown),
            markdown,
            links,
        })
    }
}

#[derive(Clone)]
pub struct BackendRegistry {
    markdown: Arc<MarkdownBackend>,
}

impl BackendRegistry {
    pub fn new() -> Self {
        Self {
            markdown: Arc::new(MarkdownBackend::new()),
        }
    }

    pub fn backend_for_kind(&self, kind: &str) -> Result<Arc<dyn PadBackend>> {
        match kind {
            "markdown" => Ok(self.markdown.clone()),
            other => bail!("unsupported backend kind: {}", other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PlatformConfig;
    use regex::Regex;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    async fn fetches_file_markdown() {
        let base = std::env::temp_dir().join(format!(
            "pad-sync-backend-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        tokio::fs::create_dir_all(&base).await.unwrap();
        let page = base.join("page.md");
        tokio::fs::write(&page, "# Title\n\n[child](relative.md)\n")
            .await
            .unwrap();

        let platform = PlatformRuntime {
            config: PlatformConfig {
                name: "example".into(),
                kind: "markdown".into(),
                match_pattern: r"^file://.*$".into(),
                archive_root: "example".into(),
                poll_interval_secs: 10,
                domain_gap_secs: 1,
                max_backoff_secs: 100,
            },
            matcher: Regex::new(r"^file://.*$").unwrap(),
        };

        let backend = MarkdownBackend::new();
        let snapshot = backend
            .fetch(&platform, &url::Url::from_file_path(&page).unwrap())
            .await
            .unwrap();

        assert_eq!(snapshot.title.as_deref(), Some("Title"));
        assert_eq!(snapshot.links.len(), 1);
    }
}
