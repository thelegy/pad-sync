use super::PadBackend;
use crate::archive_repo::Frontmatter;
use anyhow::{Context, Result, bail};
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
                    .timeout(std::time::Duration::from_secs(30))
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
}

impl PadBackend for EtherpadBackend {
    fn kind(&self) -> &'static str {
        "etherpad"
    }

    fn domain_regex(&self, domain: &str) -> Result<String> {
        let valid = domain.len() <= 253
            && domain.split('.').all(|label| {
                (1..=63).contains(&label.len())
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            });
        if !valid || !matches!(url::Host::parse(domain), Ok(url::Host::Domain(_))) {
            bail!("invalid Etherpad domain {domain:?}, expected a bare DNS name");
        }
        Ok(format!(
            r"^(?P<origin>https?://{})/(?P<pad>p/[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?$",
            regex::escape(&domain.to_ascii_lowercase())
        ))
    }

    fn mapping_defaults(&self) -> crate::url_mapping::MappingDefaults {
        crate::url_mapping::MappingDefaults {
            canonical_replacement: "${origin}/${pad}",
            naming_regex: r"^https?://[^/]+/(?P<pad>[^?#]+)$",
            naming_replacement: "${pad}.md",
        }
    }

    fn parse_links(&self, url: &Url, content: &str) -> Result<Vec<Url>> {
        static LINK_RE: OnceLock<std::result::Result<Regex, regex::Error>> = OnceLock::new();
        static URL_RE: OnceLock<std::result::Result<Regex, regex::Error>> = OnceLock::new();
        let link_regex = LINK_RE.get_or_init(|| Regex::new(r"\[[^\]]+\]\(([^\)\s]+)\)"));
        let url_regex = URL_RE.get_or_init(|| Regex::new(r#"(?i)\bhttps?://[^\s<>()\[\]{}"']+"#));
        let link_regex = link_regex
            .as_ref()
            .map_err(|error| anyhow::anyhow!("invalid link regex: {error}"))?;
        let url_regex = url_regex
            .as_ref()
            .map_err(|error| anyhow::anyhow!("invalid URL regex: {error}"))?;
        let mut links = Vec::new();
        for captures in link_regex.captures_iter(content) {
            if let Some(raw) = captures.get(1) {
                let raw = raw.as_str().trim_matches('"');
                if let Ok(link) = url.join(raw) {
                    links.push(link);
                }
            }
        }
        for raw in url_regex.find_iter(content).map(|m| m.as_str()) {
            let raw = raw.trim_end_matches(['.', ',', ';', ':', '!', '?']);
            if let Ok(link) = url.join(raw) {
                links.push(link);
            }
        }
        links.sort();
        links.dedup();
        Ok(links)
    }

    async fn fetch(&self, url: &Url) -> Result<(Frontmatter, String)> {
        let raw_export = self.fetch_markdown(url).await?;
        let content = parse_etherpad_export(&raw_export)?;
        let frontmatter = Frontmatter {
            url: url.clone(),
            title: title_from_markdown(&content),
        };
        Ok((frontmatter, content))
    }
}

fn parse_etherpad_export(raw_export: &str) -> Result<String> {
    let export: Value =
        serde_json::from_str(raw_export).context("failed to parse etherpad export")?;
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn fetches_etherpad_markdown_snapshot() -> Result<()> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = vec![0u8; 4096];
            let n = socket.read(&mut request).await?;
            let request = String::from_utf8_lossy(&request[..n]);
            assert!(request.starts_with("GET /pad/export/etherpad HTTP/1.1"));
            let body = format!(
                r##"{{"pad:pad":{{"atext":{{"text":"# Pad Title\n\nHello http://{addr}/child\n\nhttps://example.invalid/abs\n"}}}}}}"##,
                addr = addr
            );
            let response = concat!(
                "HTTP/1.1 200 OK\r\n",
                "Content-Type: text/plain; charset=utf-8\r\n",
                "Connection: close\r\n"
            );
            let response = format!("{}Content-Length: {}\r\n\r\n{}", response, body.len(), body);
            socket.write_all(response.as_bytes()).await?;

            Ok(())
        });

        let backend = EtherpadBackend::new();
        let url = Url::parse(&format!("http://{addr}/pad"))?;
        let (frontmatter, markdown) = backend.fetch(&url).await?;
        let links = backend.parse_links(&url, &markdown)?;

        assert_eq!(frontmatter.title.as_deref(), Some("Pad Title"));
        assert_eq!(
            markdown,
            format!("# Pad Title\n\nHello http://{addr}/child\n\nhttps://example.invalid/abs\n")
        );
        assert_eq!(links.len(), 2);
        assert!(
            links
                .iter()
                .any(|link| link.as_str() == format!("http://{addr}/child"))
        );
        assert!(
            links
                .iter()
                .any(|link| link.as_str() == "https://example.invalid/abs")
        );

        server.await?
    }
}
