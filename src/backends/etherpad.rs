use super::{FetchSnapshot, PadBackend};
use crate::config::PlatformRuntime;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use regex::Regex;
use serde_json::Value;
use std::sync::OnceLock;
use url::Url;

#[derive(Debug, Default)]
pub struct EtherpadBackend {
    client: reqwest::Client,
}

impl EtherpadBackend {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    async fn fetch_markdown(&self, url: &Url) -> Result<String> {
        let export_url = export_etherpad_url(url);
        match url.scheme() {
            "http" | "https" => {
                let response = self
                    .client
                    .get(export_url.as_str())
                    .send()
                    .await
                    .context("failed to fetch etherpad page")?;
                let response = response
                    .error_for_status()
                    .context("unexpected HTTP status")?;
                response
                    .text()
                    .await
                    .context("failed to decode etherpad page")
            }
            other => bail!("unsupported URL scheme for etherpad backend: {}", other),
        }
    }

    fn snapshot_from_markdown(&self, raw_export: &str, base: &Url) -> Result<FetchSnapshot> {
        let markdown = parse_etherpad_export(raw_export)?;
        let title = title_from_markdown(&markdown);
        let links = extract_links(&markdown, base);
        Ok(FetchSnapshot {
            title,
            markdown,
            links,
        })
    }
}

#[async_trait]
impl PadBackend for EtherpadBackend {
    fn kind(&self) -> &'static str {
        "etherpad"
    }

    async fn fetch(&self, _platform: &PlatformRuntime, url: &Url) -> Result<FetchSnapshot> {
        let raw_export = self.fetch_markdown(url).await?;
        self.snapshot_from_markdown(&raw_export, url)
    }
}

fn parse_etherpad_export(raw_export: &str) -> Result<String> {
    let export: Value = serde_json::from_str(raw_export).context("failed to parse etherpad export")?;
    let document = export
        .as_object()
        .and_then(|object| {
            object
                .iter()
                .find(|(key, _)| key.starts_with("pad:") && !key.contains(":revs:"))
                .map(|(_, value)| value)
        })
        .context("missing etherpad pad payload")?;
    let text = document
        .get("atext")
        .and_then(|atext| atext.get("text"))
        .and_then(Value::as_str)
        .context("missing etherpad pad text")?;
    Ok(text.to_string())
}

fn title_from_markdown(markdown: &str) -> Option<String> {
    for line in markdown.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("# ") {
            return Some(rest.trim().to_string());
        }
    }
    None
}

fn extract_links(markdown: &str, base: &Url) -> Vec<Url> {
    static LINK_RE: OnceLock<Regex> = OnceLock::new();
    static URL_RE: OnceLock<Regex> = OnceLock::new();
    let link_regex = LINK_RE.get_or_init(|| Regex::new(r"\[[^\]]+\]\(([^\)\s]+)\)").unwrap());
    let url_regex = URL_RE.get_or_init(|| Regex::new(r#"(?i)\bhttps?://[^\s<>()\[\]{}"']+"#).unwrap());
    let mut links = Vec::new();
    for captures in link_regex.captures_iter(markdown) {
        if let Some(raw) = captures.get(1) {
            let raw = raw.as_str().trim_matches('"');
            if let Ok(link) = base.join(raw) {
                links.push(link);
            }
        }
    }
    for raw in url_regex.find_iter(markdown).map(|m| m.as_str()) {
        let raw = raw.trim_end_matches(['.', ',', ';', ':', '!', '?']);
        if let Ok(link) = base.join(raw) {
            links.push(link);
        }
    }
    links.sort();
    links.dedup();
    links
}

fn export_etherpad_url(url: &Url) -> Url {
    let mut export_url = url.clone();
    let path = export_url.path().trim_end_matches('/');
    if !path.ends_with("/export/etherpad") {
        export_url.set_path(&format!("{}/export/etherpad", path));
    }
    export_url.set_query(None);
    export_url.set_fragment(None);
    export_url
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PlatformConfig, PlatformRuntime};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn platform() -> PlatformRuntime {
        PlatformRuntime {
            config: PlatformConfig {
                name: "example".into(),
                kind: "etherpad".into(),
                match_pattern: r"^https?://127\.0\.0\.1:.*$".into(),
                archive_root: "example".into(),
                poll_interval_secs: 10,
                domain_gap_secs: 1,
                max_backoff_secs: 100,
            },
            matcher: Regex::new(r"^https?://127\.0\.0\.1:.*$").unwrap(),
        }
    }

    #[tokio::test]
    async fn fetches_etherpad_markdown_snapshot() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let n = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]);
            assert!(request.starts_with("GET /pad/export/etherpad HTTP/1.1"));
            let body = format!(
                r##"{{"pad:pad":{{"atext":{{"text":"# Pad Title\n\nHello http://{addr}/child\n\nhttps://example.invalid/abs\n"}}}}}}"##,
                addr = addr
            );
            let response = concat!("HTTP/1.1 200 OK\r\n", "Content-Type: text/plain; charset=utf-8\r\n", "Connection: close\r\n");
            let response = format!("{}Content-Length: {}\r\n\r\n{}", response, body.len(), body);
            socket.write_all(response.as_bytes()).await.unwrap();
        });

        let backend = EtherpadBackend::new();
        let url = Url::parse(&format!("http://{addr}/pad")).unwrap();
        let snapshot = backend.fetch(&platform(), &url).await.unwrap();

        assert_eq!(snapshot.title.as_deref(), Some("Pad Title"));
        assert_eq!(
            snapshot.markdown,
            format!(
                "# Pad Title\n\nHello http://{addr}/child\n\nhttps://example.invalid/abs\n"
            )
        );
        assert_eq!(snapshot.links.len(), 2);
        assert!(
            snapshot
                .links
                .iter()
                .any(|link| link.as_str() == &format!("http://{addr}/child"))
        );
        assert!(
            snapshot
                .links
                .iter()
                .any(|link| link.as_str() == "https://example.invalid/abs")
        );

        server.await.unwrap();
    }
}
