use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};
use tokio::fs;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Platform {
    pub name: String,
    pub kind: String,
    #[serde(rename = "match")]
    #[serde(with = "serde_regex")]
    pub matcher: Regex,
    pub archive_root: String,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_domain_gap_secs")]
    pub domain_gap_secs: u64,
    #[serde(default = "default_max_backoff_secs")]
    pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlatformsFile {
    pub platforms: Vec<Platform>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceConfig {
    pub repo_root: PathBuf,
    pub platforms: Vec<Platform>,
}

impl WorkspaceConfig {
    pub async fn load(repo_root: impl AsRef<Path>) -> Result<Self> {
        let repo_root = repo_root.as_ref().to_path_buf();
        let platforms_path = repo_root.join("platforms.toml");

        let platforms_raw = fs::read_to_string(&platforms_path)
            .await
            .with_context(|| format!("failed to read {}", platforms_path.display()))?;

        let platforms_doc: PlatformsFile =
            toml::from_str(&platforms_raw).context("failed to parse platforms.toml")?;

        let mut seen_platforms = HashSet::new();
        let mut platforms = Vec::with_capacity(platforms_doc.platforms.len());
        for platform in platforms_doc.platforms {
            if !seen_platforms.insert(platform.name.clone()) {
                bail!("duplicate platform name: {}", platform.name);
            }
            platforms.push(platform);
        }

        Ok(Self {
            repo_root,
            platforms,
        })
    }

    pub fn platform_for_url(&self, url: &url::Url) -> Option<&Platform> {
        self.platforms
            .iter()
            .find(|platform| platform.matcher.is_match(url.as_str()))
    }

    pub fn platform_by_name(&self, name: &str) -> Option<&Platform> {
        self.platforms.iter().find(|platform| platform.name == name)
    }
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
    use tempfile::tempdir;
    use tokio::fs;

    #[tokio::test]
    async fn loads_workspace_files() -> Result<()> {
        let base = tempdir()?;
        fs::write(
            base.path().join("platforms.toml"),
            r#"
[[platforms]]
name = "example"
kind = "etherpad"
match = '^https?://example\.invalid/.*$'
archive_root = "example"
"#,
        )
        .await?;

        let workspace = WorkspaceConfig::load(&base).await?;
        assert_eq!(workspace.platforms.len(), 1);
        assert!(
            workspace
                .platform_for_url(&url::Url::parse("https://example.invalid/root")?)
                .is_some()
        );
        Ok(())
    }
}
