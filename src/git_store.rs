use crate::backends::{BackendRegistry, PadBackend, PadBackendKind};
use anyhow::{Context, Result, anyhow};
use regex::RegexSet;
use serde::{Deserialize, Serialize};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use tokio::fs;
use tokio::process::Command;
use tokio::sync::OnceCell;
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

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformInfo {
    pub name: String,
    #[serde(rename = "match")]
    //#[serde(with = "serde_regex")]
    pub match_regex: String,
    pub archive_root: String,
    // #[serde(default = "default_poll_interval_secs")]
    // pub poll_interval_secs: u64,
    // #[serde(default = "default_domain_gap_secs")]
    // pub domain_gap_secs: u64,
    // #[serde(default = "default_max_backoff_secs")]
    // pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    pub kind: String,
    #[serde(flatten)]
    pub info: PlatformInfo,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformsFile {
    platforms: Vec<PlatformConfig>,
}

#[derive(Debug, Clone)]
pub struct Platform {
    pub kind: Arc<PadBackendKind>,
    pub info: PlatformInfo,
}
impl Platform {
    pub fn new(registry: &BackendRegistry, config: PlatformConfig) -> Result<Self> {
        let kind = registry.backend_for_kind(&config.kind)?;
        let info = config.info;
        Ok(Platform { kind, info })
    }
}

#[derive(Debug, Clone)]
pub struct Platforms {
    platforms: Arc<[Platform]>,
    regexes: RegexSet,
}
impl DerefMut for Platforms {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.platforms
    }
}
impl Deref for Platforms {
    type Target = Arc<[Platform]>;
    fn deref(&self) -> &Self::Target {
        &self.platforms
    }
}
impl Platforms {
    pub fn new(platforms: Arc<[Platform]>) -> Result<Self> {
        let regexes = platforms.iter().map(|x| &x.info.match_regex);
        let regexes = RegexSet::new(regexes)?;
        Ok(Self { platforms, regexes })
    }
    pub fn platform_for_url(&self, url: &Url) -> Result<Option<&Platform>> {
        let matches: Vec<_> = self.regexes.matches(url.as_str()).iter().collect();
        let index_to_platform = |idx: &usize| {
            self.platforms
                .get(*idx)
                .ok_or_else(|| anyhow!("Failed to find Platform for matched regex"))
        };

        Ok(match matches.as_slice() {
            [] => {
                log::warn!("Url {} matches no platform", url);
                None
            }
            [idx] => Some(index_to_platform(idx)?),
            idxes => {
                let platforms = idxes
                    .iter()
                    .map(index_to_platform)
                    .map(|result| result.map(|platform| &platform.info.name))
                    .collect::<Result<Vec<_>>>()?;
                log::warn!("Url {} matches multiple platforms: {:?}", url, platforms);
                None
            }
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Frontmatter {
    pub url: Url,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Debug)]
pub struct ArchiveRepo {
    pub repo: GitRepo,
    pub registry: Arc<BackendRegistry>,
    roots: OnceCell<Vec<RootConfig>>,
    platforms: OnceCell<Platforms>,
}

impl ArchiveRepo {
    pub async fn new(root: impl AsRef<Path>) -> Result<Self> {
        let mut repo = GitRepo::new(root)?;
        repo.hard_reset_to_upstream().await?;
        Ok(Self {
            repo,
            registry: Arc::default(),
            roots: OnceCell::new(),
            platforms: OnceCell::new(),
        })
    }

    pub async fn roots(&self) -> Result<&Vec<RootConfig>> {
        self.roots
            .get_or_try_init(async || {
                let file_contents = self.repo.read_file("roots.toml").await?;
                let toml: RootsFile = toml::from_str(&file_contents)?;
                Ok(toml.roots)
            })
            .await
    }

    pub async fn platforms(&self) -> Result<&Platforms> {
        self.platforms
            .get_or_try_init(async || {
                let file_contents = self.repo.read_file("platforms.toml").await?;
                let toml: PlatformsFile = toml::from_str(&file_contents)?;
                let platforms = toml
                    .platforms
                    .into_iter()
                    .map(|config| Platform::new(&self.registry, config))
                    .collect::<Result<_>>()?;
                Platforms::new(platforms)
            })
            .await
    }

    pub async fn read_document2(
        &self,
        rel_path: impl AsRef<Path>,
    ) -> Result<(Frontmatter, Option<Vec<Url>>)> {
        let raw = self.repo.read_file(rel_path).await?;
        let (metadata, content): (Frontmatter, _) = markdown_frontmatter::parse(&raw)?;
        let url = &metadata.url;
        let links = self
            .platforms()
            .await?
            .platform_for_url(url)?
            .map(|platform| platform.kind.parse_links(url, content))
            .transpose()?;
        Ok((metadata, links))
    }

    pub async fn scan_documents(&self) -> Result<Vec<crate::legacy::git_store::ArchivedDocument>> {
        let mut documents = vec![];
        for file_path in self.repo.ls_files("*.md").await? {
            if let Some(document) = self.read_document(&file_path).await? {
                documents.push(document);
            }
        }
        Ok(documents)
    }

    pub async fn write_document(
        &mut self,
        node: &crate::legacy::graph::DocumentNode,
    ) -> Result<()> {
        let rel_path = node.archive_path.clone();
        let body = node
            .markdown
            .as_ref()
            .context("missing markdown body for document write")?;
        let rendered =
            crate::legacy::git_store::render_document(node.title.as_deref(), &node.url, body);
        self.repo.write_file(&rel_path, &rendered).await?;
        self.repo
            .commit_and_push(&format!("archive update: {}", node.url))
            .await
    }

    pub async fn delete_document(&mut self, rel_path: impl AsRef<Path>) -> Result<()> {
        let rel_path = rel_path.as_ref();
        if self.repo.remove_file(rel_path).await? {
            self.repo
                .commit_and_push(&format!("archive delete: {}", rel_path.display()))
                .await
        } else {
            Ok(())
        }
    }

    async fn read_document(
        &self,
        rel_path: impl AsRef<Path>,
    ) -> Result<Option<crate::legacy::git_store::ArchivedDocument>> {
        let raw = self.repo.read_file(rel_path).await?;
        Ok(crate::legacy::git_store::parse_document(&raw))
    }
}

fn git_error(command: &str, output: Output) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(&output.stderr);
    anyhow::anyhow!("{} failed: {}", command, stderr.trim())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::{TempDir, tempdir};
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
            std::fs::create_dir_all(&remote).expect("remote dir");
            std::fs::create_dir_all(&repo).expect("repo dir");
            git(&remote, &["init", "--bare"]);
            git(&repo, &["init"]);
            git(&repo, &["config", "user.name", "pad-sync"]);
            git(&repo, &["config", "user.email", "pad-sync@example.invalid"]);
            std::fs::write(repo.path().join(".gitignore"), "\n").expect("gitignore");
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

        let roots = archive.roots().await?;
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

        let platforms = archive.platforms().await?;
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
            .write_document(&sample_node("# Pad\n\nFirst\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 2);

        archive
            .write_document(&sample_node("# Pad\n\nSecond\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 3);

        Ok(())
    }

    #[tokio::test]
    async fn delete_document_commits_and_pushes_removals() -> Result<()> {
        let mut archive = TestArchiveRepo::new().await?;

        archive
            .write_document(&sample_node("# Pad\n\nFirst\n"))
            .await
            .unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 2);

        archive.delete_document("pads/pad.md").await.unwrap();
        assert_eq!(commit_count(archive.remote(), "main"), 3);

        Ok(())
    }
}

#[derive(Debug)]
pub struct GitRepo(PathBuf);

impl GitRepo {
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        Ok(GitRepo(root))
    }

    pub async fn commit_and_push(&mut self, message: &str) -> Result<()> {
        self.unchecked_run_git_ok("git add -A", ["add", "-A"])
            .await?;

        let diff = self
            .unchecked_run_git(["diff", "--cached", "--quiet"])
            .await?;
        match diff.status.code() {
            Some(0) => return Ok(()),
            Some(1) => {}
            _ => return Err(git_error("git diff --cached --quiet", diff)),
        }

        self.commit(message).await?;
        self.push().await
    }

    pub async fn commit(&mut self, message: &str) -> Result<()> {
        self.unchecked_run_git_ok(
            "git commit",
            [
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--quiet",
                "--message",
                message,
            ],
        )
        .await
        .context("Failed to commit to git repo")
        .map(|_| ())
    }

    pub async fn fetch(&mut self) -> Result<()> {
        self.unchecked_run_git_ok("git fetch", ["fetch", "--quiet"])
            .await
            .map(|_| ())
    }

    pub async fn hard_reset_to_upstream(&mut self) -> Result<()> {
        self.fetch().await?;

        self.unchecked_run_git_ok("git reset", ["reset", "--quiet", "--hard", "@{upstream}"])
            .await
            .map(|_| ())
    }

    pub async fn push(&mut self) -> Result<()> {
        self.unchecked_run_git_ok("git push", ["push", "--quiet"])
            .await
            .map(|_| ())
    }

    pub async fn read_file(&self, rel_path: impl AsRef<Path>) -> Result<String> {
        Ok(fs::read_to_string(self.0.join(rel_path)).await?)
    }

    pub async fn write_file(
        &mut self,
        rel_path: impl AsRef<Path>,
        contents: impl AsRef<[u8]>,
    ) -> Result<()> {
        let path = self.0.join(rel_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .await
                .context("failed to create archive directory")?;
        }

        Ok(fs::write(path, contents).await?)
    }

    pub async fn remove_file(&mut self, rel_path: impl AsRef<Path>) -> Result<bool> {
        let rel_path = rel_path.as_ref();
        match fs::remove_file(self.0.join(rel_path)).await {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => {
                Err(err).with_context(|| format!("failed to delete {}", rel_path.display()))
            }
        }
    }

    pub async fn ls_files(&self, pathspec: &str) -> Result<Vec<PathBuf>> {
        let ls_files = self
            .unchecked_run_git_ok("ls-files", ["ls-files", pathspec])
            .await?;
        let files: Vec<_> = String::from_utf8(ls_files.stdout)?
            .lines()
            .map(PathBuf::from)
            .collect();
        Ok(files)
    }

    async fn unchecked_run_git<const N: usize>(&self, args: [&str; N]) -> Result<Output> {
        let root = &self.0;
        Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .await
            .with_context(|| format!("failed to run git in {}", root.display()))
    }

    async fn unchecked_run_git_ok<const N: usize>(
        &self,
        operation: &str,
        args: [&str; N],
    ) -> Result<Output> {
        let output = self.unchecked_run_git(args).await?;
        if output.status.success() {
            Ok(output)
        } else {
            Err(Self::git_error(operation, &output))
        }
    }

    pub fn git_error(operation: &str, output: &Output) -> anyhow::Error {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::anyhow!(
            "{} failed with {}: {}",
            operation,
            output.status,
            stderr.trim()
        )
    }
}
