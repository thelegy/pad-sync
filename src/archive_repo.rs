use crate::backends::{BackendRegistry, PadBackend as _};
use crate::git_repo::GitRepo;
use crate::platform::{PlatformConfig, Platforms, PlatformsFile};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::RwLock;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct RootConfig {
    pub url: Url,
    pub platform: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RootsFile {
    roots: Vec<RootConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct Frontmatter {
    #[serde(alias = "source_url")]
    pub url: Url,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Debug)]
pub struct ArchiveRepo {
    pub repo: RwLock<GitRepo>,
    pub registry: Arc<BackendRegistry>,
}

impl ArchiveRepo {
    pub async fn new(root: impl AsRef<Path>) -> Result<Self> {
        let mut repo = GitRepo::new(root)?;
        repo.hard_reset_to_upstream().await?;
        Ok(Self {
            repo: RwLock::new(repo),
            registry: Arc::default(),
        })
    }

    pub async fn load_roots(&self) -> Result<Vec<RootConfig>> {
        let repo = self.repo.read().await;
        let file_contents = repo.read_file("roots.toml").await?;
        let toml: RootsFile = toml::from_str(&file_contents)?;
        Ok(toml.roots)
    }

    pub async fn load_platforms(&self) -> Result<Vec<PlatformConfig>> {
        let repo = self.repo.read().await;
        let file_contents = repo.read_file("platforms.toml").await?;
        let toml: PlatformsFile = toml::from_str(&file_contents)?;
        Ok(toml.platforms)
    }

    pub async fn read_document(
        &self,
        platforms: &Platforms,
        rel_path: impl AsRef<Path>,
    ) -> Result<(Frontmatter, Option<Vec<Url>>)> {
        let repo = self.repo.read().await;
        Self::read_document_from_repo(platforms, &repo, rel_path).await
    }

    async fn read_document_from_repo(
        platforms: &Platforms,
        repo: &GitRepo,
        rel_path: impl AsRef<Path>,
    ) -> Result<(Frontmatter, Option<Vec<Url>>)> {
        let raw = repo.read_file(rel_path).await?;
        let (metadata, content): (Frontmatter, _) =
            markdown_frontmatter::parse(&raw).context("failed to parse frontmatter")?;
        let url = &metadata.url;
        let links = platforms
            .platform_for_url(url)?
            .map(|platform| platform.backend.parse_links(url, content))
            .transpose()?;
        Ok((metadata, links))
    }

    pub async fn read_documents(
        &self,
        platforms: &Platforms,
        pathspec: &str,
    ) -> Result<Vec<(Frontmatter, Option<Vec<Url>>)>> {
        let repo = self.repo.read().await;
        let rel_paths = repo.ls_files(pathspec).await?;
        let mut documents = Vec::with_capacity(rel_paths.len());
        for rel_path in rel_paths {
            match Self::read_document_from_repo(platforms, &repo, &rel_path).await {
                Ok(doc) => documents.push(doc),
                Err(e) => log::warn!("Failed to process {}: {}", rel_path.display(), e),
            }
        }
        Ok(documents)
    }

    pub async fn scan_documents(&self) -> Result<Vec<crate::legacy::git_store::ArchivedDocument>> {
        let mut documents = vec![];
        let repo = self.repo.read().await;
        for file_path in repo.ls_files("*.md").await? {
            if let Some(document) = self.legacy_read_document(&file_path).await? {
                documents.push(document);
            }
        }
        Ok(documents)
    }

    pub async fn legacy_write_document(
        &self,
        node: &crate::legacy::graph::DocumentNode,
    ) -> Result<()> {
        let rel_path = node.archive_path.clone();
        let body = node
            .markdown
            .as_ref()
            .context("missing markdown body for document write")?;
        let rendered =
            crate::legacy::git_store::render_document(node.title.as_deref(), &node.url, body);
        let mut repo = self.repo.write().await;
        repo.write_file(&rel_path, &rendered).await?;
        repo.commit_and_push(&format!("archive update: {}", node.url))
            .await
    }

    pub async fn write_document(
        &self,
        rel_path: impl AsRef<Path>,
        frontmatter: Frontmatter,
        content: &str,
    ) -> Result<bool> {
        let mut repo = self.repo.write().await;
        match repo.read_file(&rel_path).await {
            Ok(raw) => {
                let (previous, body): (Frontmatter, _) = markdown_frontmatter::parse(&raw)
                    .context("failed to parse archived frontmatter")?;
                if previous == frontmatter && body == content {
                    return Ok(false);
                }
            }
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {}
            Err(error) => return Err(error),
        }
        let rendered = format!("+++\n{}+++\n{}", toml::to_string(&frontmatter)?, content);
        repo.write_file(rel_path, rendered).await?;
        repo.commit_and_push(&format!("archive update: {}", frontmatter.url))
            .await?;
        Ok(true)
    }

    pub async fn delete_document(&self, rel_path: impl AsRef<Path>) -> Result<()> {
        let rel_path = rel_path.as_ref();
        let mut repo = self.repo.write().await;
        if repo.remove_file(rel_path).await? {
            repo.commit_and_push(&format!("archive delete: {}", rel_path.display()))
                .await
        } else {
            Ok(())
        }
    }

    async fn legacy_read_document(
        &self,
        rel_path: impl AsRef<Path>,
    ) -> Result<Option<crate::legacy::git_store::ArchivedDocument>> {
        let repo = self.repo.read().await;
        let raw = repo.read_file(rel_path).await?;
        Ok(crate::legacy::git_store::parse_document(&raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::supervisor::Supervisor;
    use tempfile::{TempDir, tempdir};
    use tokio::fs;
    use url::Url;

    fn git(cwd: impl AsRef<Path>, args: &[&str]) -> std::process::Output {
        let output = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .output()
            .expect("git command");
        assert!(output.status.success(), "git {:?} failed", args);
        output
    }

    fn commit_count(repo: impl AsRef<Path>, branch: &str) -> usize {
        let output = git(repo, &["rev-list", "--count", branch]);
        String::from_utf8(output.stdout)
            .expect("utf8")
            .trim()
            .parse()
            .expect("count")
    }

    fn sample_node(markdown: &str) -> crate::legacy::graph::DocumentNode {
        crate::legacy::graph::DocumentNode {
            url: Url::parse("https://example.invalid/pad").unwrap(),
            platform: "etherpad".to_string(),
            archive_path: "pads/pad.md".to_string(),
            title: Some("Pad".to_string()),
            markdown: Some(markdown.to_string()),
            links: Vec::new(),
            is_root: false,
            last_attempt_unix: None,
            last_success_unix: None,
            consecutive_successes: 0,
            consecutive_failures: 0,
            next_check_unix: 0,
            poll_interval_secs: 0,
            domain_gap_secs: 0,
            max_backoff_secs: 0,
        }
    }

    struct TestArchiveRepo {
        repo_path: TempDir,
        remote_path: TempDir,
        repo: ArchiveRepo,
    }
    impl std::ops::Deref for TestArchiveRepo {
        type Target = ArchiveRepo;
        fn deref(&self) -> &Self::Target {
            &self.repo
        }
    }
    impl std::ops::DerefMut for TestArchiveRepo {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.repo
        }
    }
    impl TestArchiveRepo {
        pub async fn new() -> Result<Self> {
            let remote = tempdir()?;
            let repo = tempdir()?;
            fs::create_dir_all(&remote).await.expect("remote dir");
            fs::create_dir_all(&repo).await.expect("repo dir");
            git(&remote, &["init", "--bare"]);
            git(&repo, &["init"]);
            git(&repo, &["config", "user.name", "pad-sync"]);
            git(&repo, &["config", "user.email", "pad-sync@example.invalid"]);
            fs::write(repo.path().join(".gitignore"), "\n")
                .await
                .expect("gitignore");
            git(&repo, &["add", ".gitignore"]);
            git(
                &repo,
                &["-c", "commit.gpgsign=false", "commit", "-m", "initial"],
            );
            git(&repo, &["branch", "-M", "main"]);
            git(
                &repo,
                &["remote", "add", "origin", remote.path().to_str().unwrap()],
            );
            git(&repo, &["push", "-u", "origin", "main"]);
            let archive_repo = ArchiveRepo::new(&repo).await?;
            Ok(TestArchiveRepo {
                repo_path: repo,
                remote_path: remote,
                repo: archive_repo,
            })
        }
        pub fn path(&self) -> &Path {
            self.repo_path.as_ref()
        }
        pub fn remote(&self) -> &Path {
            self.remote_path.as_ref()
        }
    }

    #[tokio::test]
    async fn loads_roots() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;

        fs::write(
            archive.path().join("roots.toml"),
            r#"
[[roots]]
url = "https://example.invalid/root"
platform = "example"
"#,
        )
        .await?;

        let roots = archive.load_roots().await?;
        assert_eq!(roots.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn load_platforms() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;

        fs::write(
            archive.path().join("platforms.toml"),
            r#"
[[platforms]]
name = "example"
kind = "etherpad"
match = '^https?://example\.invalid/.*$'
archive_root = "example"
"#,
        )
        .await?;

        let supervisor = Supervisor::default();
        let platforms = Platforms::new(
            &supervisor.handle(),
            &Arc::new(ArchiveRepo::new(archive.path()).await?),
            archive.load_platforms().await?,
        )?;
        assert_eq!(platforms.len(), 1);
        assert!(
            platforms
                .platform_for_url(&url::Url::parse("https://example.invalid/root")?)?
                .is_some()
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_document_commits_and_pushes_each_change() -> Result<()> {
        let mut archive = TestArchiveRepo::new().await?;

        archive
            .legacy_write_document(&sample_node("# Pad\n\nFirst\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 2);

        archive
            .legacy_write_document(&sample_node("# Pad\n\nSecond\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 3);

        Ok(())
    }

    #[tokio::test]
    async fn accepts_existing_frontmatter_and_preserves_invalid_files() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        let metadata = Frontmatter {
            url: Url::parse("https://example.invalid/pad")?,
            title: Some("Pad".into()),
        };
        let existing = "---\nsource_url: https://example.invalid/pad\ntitle: Pad\n---\nFirst\n";
        fs::write(archive.path().join("pad.md"), existing).await?;
        assert!(
            !archive
                .write_document("pad.md", metadata.clone(), "First\n")
                .await?
        );
        assert_eq!(
            fs::read_to_string(archive.path().join("pad.md")).await?,
            existing
        );
        let (old_name, _): (Frontmatter, _) = markdown_frontmatter::parse(
            "+++\nurl = 'https://example.invalid/pad'\ntitle = 'Pad'\n+++\nFirst\n",
        )?;
        assert_eq!(old_name, metadata);

        let invalid = "---\ntitle: Missing URL\n---\nKeep me\n";
        fs::write(archive.path().join("pad.md"), invalid).await?;
        assert!(
            archive
                .write_document("pad.md", metadata, "Replacement\n")
                .await
                .is_err()
        );
        assert_eq!(
            fs::read_to_string(archive.path().join("pad.md")).await?,
            invalid
        );
        assert_eq!(commit_count(archive.remote(), "main"), 1);
        Ok(())
    }

    #[tokio::test]
    async fn fetched_documents_only_commit_changes() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        let mut metadata = Frontmatter {
            url: Url::parse("https://example.invalid/pad")?,
            title: Some("Pad".into()),
        };
        assert!(
            archive
                .write_document("pads/pad.md", metadata.clone(), "First\n")
                .await?
        );
        assert!(
            !archive
                .write_document("pads/pad.md", metadata.clone(), "First\n")
                .await?
        );
        assert_eq!(commit_count(archive.remote(), "main"), 2);
        assert!(
            archive
                .write_document("pads/pad.md", metadata.clone(), "Second\n")
                .await?
        );
        metadata.title = Some("Renamed".into());
        assert!(
            archive
                .write_document("pads/pad.md", metadata.clone(), "Second\n")
                .await?
        );
        assert_eq!(commit_count(archive.remote(), "main"), 4);
        let raw = fs::read_to_string(archive.path().join("pads/pad.md")).await?;
        assert!(raw.contains("\nurl = "));
        assert!(!raw.contains("source_url"));
        let (stored, body): (Frontmatter, _) = markdown_frontmatter::parse(&raw)?;
        assert_eq!(stored, metadata);
        assert_eq!(body, "Second\n");
        Ok(())
    }

    #[tokio::test]
    async fn delete_document_commits_and_pushes_removals() -> Result<()> {
        let mut archive = TestArchiveRepo::new().await?;

        archive
            .legacy_write_document(&sample_node("# Pad\n\nFirst\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 2);

        archive.delete_document("pads/pad.md").await.unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 3);

        Ok(())
    }
}
