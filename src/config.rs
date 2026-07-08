use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};
use tokio::fs;

#[derive(Debug, Clone, Deserialize, Default)]
pub struct WorkspaceConfigFile {
    #[serde(default)]
    pub platforms: Vec<PlatformConfig>,
    #[serde(default)]
    pub roots: Vec<RootConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlatformConfig {
    pub name: String,
    pub kind: String,
    #[serde(rename = "match")]
    pub match_pattern: String,
    pub archive_root: String,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_domain_gap_secs")]
    pub domain_gap_secs: u64,
    #[serde(default = "default_max_backoff_secs")]
    pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RootConfig {
    pub url: String,
    pub platform: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PlatformRuntime {
    pub config: PlatformConfig,
    pub matcher: Regex,
}

#[derive(Debug, Clone)]
pub struct WorkspaceConfig {
    pub repo_root: PathBuf,
    pub platforms: Vec<PlatformRuntime>,
    pub roots: Vec<RootConfig>,
}

impl WorkspaceConfig {
    pub async fn load(repo_root: impl AsRef<Path>) -> Result<Self> {
        let repo_root = repo_root.as_ref().to_path_buf();
        let platforms_path = repo_root.join("platforms.toml");
        let roots_path = repo_root.join("roots.toml");

        let platforms_raw = fs::read_to_string(&platforms_path)
            .await
            .with_context(|| format!("failed to read {}", platforms_path.display()))?;
        let roots_raw = fs::read_to_string(&roots_path)
            .await
            .with_context(|| format!("failed to read {}", roots_path.display()))?;

        let platforms_doc: WorkspaceConfigFile =
            toml::from_str(&platforms_raw).context("failed to parse platforms.toml")?;
        let roots_doc: WorkspaceConfigFile =
            toml::from_str(&roots_raw).context("failed to parse roots.toml")?;

        let mut seen_platforms = HashSet::new();
        let mut platforms = Vec::with_capacity(platforms_doc.platforms.len());
        for platform in platforms_doc.platforms {
            if !seen_platforms.insert(platform.name.clone()) {
                bail!("duplicate platform name: {}", platform.name);
            }
            platforms.push(PlatformRuntime {
                matcher: Regex::new(&platform.match_pattern)
                    .with_context(|| format!("invalid regex for platform {}", platform.name))?,
                config: platform,
            });
        }

        let platform_names: HashSet<_> = platforms
            .iter()
            .map(|platform| platform.config.name.as_str())
            .collect();
        for root in &roots_doc.roots {
            if !platform_names.contains(root.platform.as_str()) {
                bail!(
                    "root {} references unknown platform {}",
                    root.url,
                    root.platform
                );
            }
        }

        Ok(Self {
            repo_root,
            platforms,
            roots: roots_doc.roots,
        })
    }

    pub fn platform_for_url(&self, url: &url::Url) -> Option<&PlatformRuntime> {
        self.platforms
            .iter()
            .find(|platform| platform.matcher.is_match(url.as_str()))
    }

    pub fn platform_by_name(&self, name: &str) -> Option<&PlatformRuntime> {
        self.platforms
            .iter()
            .find(|platform| platform.config.name == name)
    }
}

fn default_enabled() -> bool {
    true
}

fn default_poll_interval_secs() -> u64 {
    300
}

fn default_domain_gap_secs() -> u64 {
    1
}

fn default_max_backoff_secs() -> u64 {
    86_400
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::fs;

    #[tokio::test]
    async fn loads_workspace_files() {
        let base = std::env::temp_dir().join(format!(
            "pad-sync-config-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&base).await.unwrap();
        fs::write(
            base.join("platforms.toml"),
            r#"
[[platforms]]
name = "example"
kind = "etherpad"
match = '^https?://example\.invalid/.*$'
archive_root = "example"
"#,
        )
        .await
        .unwrap();
        fs::write(
            base.join("roots.toml"),
            r#"
[[roots]]
url = "https://example.invalid/root"
platform = "example"
"#,
        )
        .await
        .unwrap();

        let workspace = WorkspaceConfig::load(&base).await.unwrap();
        assert_eq!(workspace.platforms.len(), 1);
        assert_eq!(workspace.roots.len(), 1);
        assert!(
            workspace
                .platform_for_url(&url::Url::parse("https://example.invalid/root").unwrap())
                .is_some()
        );
    }
}
