use crate::backends::{BackendRegistry, PadBackend as _};
use crate::git_repo::GitRepo;
use crate::platform::{PlatformConfig, Platforms, PlatformsFile};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::RwLock;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootConfig {
    pub url: Url,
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
pub(crate) struct ArchivePathCollision;

impl std::fmt::Display for ArchivePathCollision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("archive path collision")
    }
}

#[derive(Debug)]
pub struct ArchiveRepo {
    pub repo: RwLock<GitRepo>,
    pub registry: Arc<BackendRegistry>,
}

async fn read_existing(repo: &GitRepo, path: &Path) -> Result<Option<String>> {
    use std::io::ErrorKind::{IsADirectory, NotADirectory, NotFound};
    match repo.read_file(path).await {
        Ok(raw) => Ok(Some(raw)),
        Err(error) => match error.downcast_ref::<std::io::Error>().map(|e| e.kind()) {
            Some(NotFound) => Ok(None),
            Some(IsADirectory | NotADirectory) => Err(error.context(ArchivePathCollision)),
            _ => Err(error),
        },
    }
}

fn owned_document<'a>(raw: &'a str, expected: &Url) -> Result<(Frontmatter, &'a str)> {
    let (metadata, body) = markdown_frontmatter::parse::<Frontmatter>(raw)
        .context("failed to parse archived frontmatter")?;
    if metadata.url != *expected {
        return Err(
            anyhow::anyhow!("belongs to {}, expected {expected}", metadata.url)
                .context(ArchivePathCollision),
        );
    }
    Ok((metadata, body))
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
    ) -> Result<Vec<(PathBuf, Frontmatter, Option<Vec<Url>>)>> {
        let repo = self.repo.read().await;
        let rel_paths = repo.ls_files(pathspec).await?;
        let mut documents = Vec::with_capacity(rel_paths.len());
        for rel_path in rel_paths {
            match Self::read_document_from_repo(platforms, &repo, &rel_path).await {
                Ok((metadata, links)) => documents.push((rel_path, metadata, links)),
                Err(e) => log::warn!("Failed to process {}: {}", rel_path.display(), e),
            }
        }
        Ok(documents)
    }

    pub(crate) async fn migrate_archives(
        &self,
        moves: std::collections::BTreeMap<PathBuf, PathBuf>,
        aliases: Vec<(PathBuf, Url)>,
    ) -> Result<()> {
        if moves.is_empty() && aliases.is_empty() {
            return Ok(());
        }
        let mut repo = self.repo.write().await;
        // Prepare edits before moving files. Keep extra frontmatter fields and the entire body.
        let mut edits = Vec::with_capacity(aliases.len());
        for (path, canonical) in aliases {
            let raw = repo.read_file(&path).await?;
            let (mut fields, body) = markdown_frontmatter::parse::<toml::Table>(&raw)
                .with_context(|| format!("Cannot migrate frontmatter in {}", path.display()))?;
            fields.remove("source_url");
            fields.insert("url".into(), toml::Value::String(canonical.into()));
            let updated = format!("+++\n{}+++\n{}", toml::to_string(&fields)?, body);
            edits.push((path, updated));
        }
        repo.migrate_archives(moves, edits).await
    }

    pub async fn write_document(
        &self,
        rel_path: impl AsRef<Path>,
        frontmatter: Frontmatter,
        content: &str,
    ) -> Result<bool> {
        let mut repo = self.repo.write().await;
        let rel_path = rel_path.as_ref();
        if let Some(raw) = read_existing(&repo, rel_path).await? {
            let (previous, body) = owned_document(&raw, &frontmatter.url)
                .with_context(|| format!("Cannot update {}", rel_path.display()))?;
            if previous == frontmatter && body == content {
                return Ok(false);
            }
        }
        let rendered = format!("+++\n{}+++\n{}", toml::to_string(&frontmatter)?, content);
        repo.write_file(rel_path, rendered).await?;
        repo.commit_and_push(&format!("archive update: {}", frontmatter.url))
            .await?;
        Ok(true)
    }

    pub async fn delete_document(
        &self,
        rel_path: impl AsRef<Path>,
        expected_url: &Url,
    ) -> Result<()> {
        let rel_path = rel_path.as_ref();
        let mut repo = self.repo.write().await;
        let raw = match read_existing(&repo, rel_path).await {
            Ok(Some(raw)) => raw,
            Ok(None) => return Ok(()),
            Err(error) if error.is::<ArchivePathCollision>() => {
                log::warn!("Skipping deletion of {}: {error:#}", rel_path.display());
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if let Err(error) = owned_document(&raw, expected_url) {
            log::warn!("Skipping deletion of {}: {error:#}", rel_path.display());
            return Ok(());
        }
        if repo.remove_file(rel_path).await? {
            repo.commit_and_push(&format!("archive delete: {}", rel_path.display()))
                .await
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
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

    pub(crate) fn commit_count(repo: impl AsRef<Path>, branch: &str) -> usize {
        let output = git(repo, &["rev-list", "--count", branch]);
        String::from_utf8(output.stdout)
            .expect("utf8")
            .trim()
            .parse()
            .expect("count")
    }

    pub(crate) fn sample_frontmatter() -> Result<Frontmatter> {
        Ok(Frontmatter {
            url: Url::parse("https://example.invalid/pad")?,
            title: Some("Pad".into()),
        })
    }

    pub(crate) struct TestArchiveRepo {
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
    async fn startup_deletes_orphans_and_disconnected_cycles() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        fs::write(archive.path().join("roots.toml"), "roots = []\n").await?;
        fs::write(
            archive.path().join("platforms.toml"),
            r#"
[[platforms]]
name = "example"
kind = "etherpad"
canonical_replacement = "$0"
match = '^https://example\.invalid/.*$'
archive_root = "example"
"#,
        )
        .await?;
        for (name, body) in [
            ("orphan", "body"),
            ("a", "[b](https://example.invalid/b)"),
            ("b", "[a](https://example.invalid/a)"),
        ] {
            archive
                .write_document(
                    format!("example/{name}.md"),
                    Frontmatter {
                        url: Url::parse(&format!("https://example.invalid/{name}"))?,
                        title: None,
                    },
                    body,
                )
                .await?;
        }
        let supervisor = Supervisor::default();
        let service = crate::bootstrap::bootstrap(supervisor.handle(), archive.path()).await?;
        let token = supervisor.handle().token().clone();
        let observe = async {
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if commit_count(archive.remote(), "main") == 7 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await;
            token.cancel();
            result
        };
        let (observed, running) = tokio::join!(observe, supervisor.run());
        observed?;
        running?;
        for name in ["orphan", "a", "b"] {
            assert!(!archive.path().join(format!("example/{name}.md")).exists());
        }
        drop(service);
        Ok(())
    }

    #[tokio::test]
    async fn disabled_platform_preserves_archive_and_reads_links() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        let content = "[Child](https://example.invalid/child)\n";
        archive
            .write_document("disabled/pad.md", sample_frontmatter()?, content)
            .await?;
        let before = fs::read(archive.path().join("disabled/pad.md")).await?;
        let repo = Arc::new(ArchiveRepo::new(archive.path()).await?);
        let config: crate::platform::PlatformsFile = toml::from_str(
            r#"
[[platforms]]
name = "disabled"
kind = "etherpad"
canonical_replacement = "$0"
enabled = false
match = '^https://example\.invalid/.*$'
archive_root = "disabled"
"#,
        )?;
        let supervisor = Supervisor::default();
        let platforms = Platforms::new(&supervisor.handle(), &repo, config.platforms)?;
        let url = Url::parse("https://example.invalid/pad")?;
        let platform = platforms
            .platform_for_url(&url)?
            .context("disabled platform must still match")?;
        assert!(!platform.enabled);
        platforms.add_monitored_url(&url);
        let (metadata, links) = repo.read_document(&platforms, "disabled/pad.md").await?;
        assert_eq!(metadata.url, url);
        assert_eq!(
            links,
            Some(vec![Url::parse("https://example.invalid/child")?])
        );
        assert_eq!(
            fs::read(archive.path().join("disabled/pad.md")).await?,
            before
        );
        assert_eq!(commit_count(archive.remote(), "main"), 2);
        Ok(())
    }

    #[tokio::test]
    async fn reconstructs_last_change_from_git() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        archive
            .write_document("pads/pad.md", sample_frontmatter()?, "Body\n")
            .await?;
        let expected = String::from_utf8(
            git(
                archive.path(),
                &["log", "-1", "--format=%ct", "--", "pads/pad.md"],
            )
            .stdout,
        )?;
        let expected = std::time::UNIX_EPOCH
            .checked_add(std::time::Duration::from_secs(expected.trim().parse()?))
            .context("clock range")?;
        let reopened = ArchiveRepo::new(archive.path()).await?;
        assert_eq!(
            reopened
                .repo
                .read()
                .await
                .last_change("pads/pad.md")
                .await?,
            Some(expected)
        );
        assert_eq!(
            reopened
                .repo
                .read()
                .await
                .last_change("pads/missing.md")
                .await?,
            None
        );
        assert!(
            !reopened
                .write_document("pads/pad.md", sample_frontmatter()?, "Body\n")
                .await?
        );
        assert_eq!(
            reopened
                .repo
                .read()
                .await
                .last_change("pads/pad.md")
                .await?,
            Some(expected)
        );
        Ok(())
    }

    #[tokio::test]
    async fn loads_roots() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;

        fs::write(
            archive.path().join("roots.toml"),
            r#"
[[roots]]
url = "https://example.invalid/root"
"#,
        )
        .await?;

        let roots = archive.load_roots().await?;
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].url.as_str(), "https://example.invalid/root");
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
canonical_replacement = "$0"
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
    async fn rejected_push_fails_supervision_and_restart_resets_to_upstream() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        archive
            .write_document("pads/pad.md", sample_frontmatter()?, "Original\n")
            .await?;
        let other = tempdir()?;
        git(
            other.path(),
            &[
                "clone",
                "--branch",
                "main",
                archive.remote().to_str().unwrap(),
                ".",
            ],
        );
        git(other.path(), &["config", "user.name", "pad-sync"]);
        git(
            other.path(),
            &["config", "user.email", "pad-sync@example.invalid"],
        );
        fs::write(other.path().join("upstream.txt"), "upstream\n").await?;
        git(other.path(), &["add", "upstream.txt"]);
        git(
            other.path(),
            &[
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "upstream change",
            ],
        );
        git(other.path(), &["push", "origin", "main"]);
        let upstream = git(archive.remote(), &["rev-parse", "main"]).stdout;

        let repo = Arc::new(ArchiveRepo::new(archive.path()).await?);
        // Move upstream again after startup, so the next archive push is rejected.
        fs::write(other.path().join("upstream.txt"), "new upstream\n").await?;
        git(other.path(), &["add", "upstream.txt"]);
        git(
            other.path(),
            &[
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "another upstream change",
            ],
        );
        git(other.path(), &["push", "origin", "main"]);
        let latest = git(archive.remote(), &["rev-parse", "main"]).stdout;
        assert_ne!(upstream, latest);
        let supervisor = Supervisor::default();
        supervisor.handle().spawn(async move {
            repo.write_document("pads/pad.md", sample_frontmatter()?, "Local change\n")
                .await?;
            Ok(())
        })?;
        let error = supervisor
            .run()
            .await
            .expect_err("push rejection must fail supervision");
        assert!(format!("{error:#}").contains("git push"));
        assert_eq!(git(archive.remote(), &["rev-parse", "main"]).stdout, latest);
        ArchiveRepo::new(archive.path()).await?;
        assert_eq!(git(archive.path(), &["rev-parse", "HEAD"]).stdout, latest);
        assert!(
            fs::read_to_string(archive.path().join("pads/pad.md"))
                .await?
                .ends_with("Original\n")
        );
        Ok(())
    }

    #[tokio::test]
    async fn delete_document_commits_and_pushes_removals() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;

        archive
            .write_document("pads/pad.md", sample_frontmatter()?, "# Pad\n\nFirst\n")
            .await?;
        assert_eq!(commit_count(archive.remote(), "main"), 2);

        archive
            .delete_document("pads/pad.md", &sample_frontmatter()?.url)
            .await?;
        assert_eq!(commit_count(archive.remote(), "main"), 3);

        Ok(())
    }

    #[tokio::test]
    async fn git_handles_readable_names_literally() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        archive
            .write_document("pads/Übung1.md", sample_frontmatter()?, "Body")
            .await?;
        let git = archive.repo.repo.read().await;
        assert_eq!(
            git.ls_files("*.md").await?,
            [PathBuf::from("pads/Übung1.md")]
        );
        assert_eq!(git.last_change("pads/Übung[1].md").await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn conflicting_writes_and_deletions_preserve_the_original() -> Result<()> {
        let archive = TestArchiveRepo::new().await?;
        let existing = "pads/group.md/nested.md";
        archive
            .write_document(existing, sample_frontmatter()?, "Original")
            .await?;
        let mut other = sample_frontmatter()?;
        other.url.set_path("/other");
        for conflict in [
            existing,
            "pads/group.md",
            "pads/group.md/nested.md/child.md",
        ] {
            let error = archive
                .write_document(conflict, other.clone(), "Replacement")
                .await
                .unwrap_err();
            assert!(error.is::<ArchivePathCollision>());
            archive.delete_document(conflict, &other.url).await?;
            assert!(
                fs::read_to_string(archive.path().join(existing))
                    .await?
                    .ends_with("Original")
            );
        }
        Ok(())
    }
}
