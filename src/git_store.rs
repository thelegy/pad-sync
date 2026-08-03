use crate::graph::DocumentNode;
use anyhow::{Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Output;
use tokio::fs;
use tokio::process::Command;
use url::Url;

#[derive(Debug)]
pub struct ArchiveRepo {
    pub repo: GitRepo,
}

#[derive(Debug, Clone)]
pub struct ArchivedDocument {
    pub url: Url,
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RootConfig {
    pub url: Url,
    pub platform: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RootsFile {
    roots: Vec<RootConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Frontmatter {
    pub url: Url,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

impl ArchiveRepo {
    pub async fn new(root: impl AsRef<Path>) -> Result<Self> {
        let mut repo = GitRepo::new(root)?;
        repo.hard_reset_to_upstream().await?;
        Ok(Self { repo })
    }

    pub async fn get_roots(&self) -> Result<Vec<RootConfig>> {
        let file_contents = self.repo.read_file("roots.toml").await?;
        let toml: RootsFile = toml::from_str(&file_contents)?;
        Ok(toml.roots)
    }

    pub async fn read_document2(&self, rel_path: impl AsRef<Path>) -> Result<()> {
        let raw = self.repo.read_file(rel_path).await?;
        let (metadata, rest): (Frontmatter, _) = markdown_frontmatter::parse(&raw)?;
        todo!()
    }

    pub async fn scan_documents(&self) -> Result<Vec<ArchivedDocument>> {
        let mut documents = vec![];
        for file_path in self.repo.ls_files("*.md").await? {
            if let Some(document) = self.read_document(&file_path).await? {
                documents.push(document);
            }
        }
        Ok(documents)
    }

    pub async fn write_document(&mut self, node: &DocumentNode) -> Result<()> {
        let rel_path = node.archive_path.clone();
        let body = node
            .markdown
            .as_ref()
            .context("missing markdown body for document write")?;
        let rendered = render_document(node.title.as_deref(), &node.url, body);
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

    async fn read_document(&self, rel_path: impl AsRef<Path>) -> Result<Option<ArchivedDocument>> {
        let raw = self.repo.read_file(rel_path).await?;
        Ok(parse_document(&raw))
    }
}

fn git_error(command: &str, output: Output) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(&output.stderr);
    anyhow::anyhow!("{} failed: {}", command, stderr.trim())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::DocumentNode;
    use std::process::Command as StdCommand;
    use tempfile::{TempDir, tempdir};
    use url::Url;

    fn git(cwd: impl AsRef<Path>, args: &[&str]) {
        let status = StdCommand::new("git")
            .current_dir(cwd)
            .args(args)
            .status()
            .expect("git command");
        assert!(status.success(), "git {:?} failed", args);
    }

    fn commit_count(repo: impl AsRef<Path>, branch: &str) -> usize {
        let output = StdCommand::new("git")
            .current_dir(repo)
            .args(["rev-list", "--count", branch])
            .output()
            .expect("git rev-list");
        assert!(output.status.success(), "git rev-list failed");
        String::from_utf8(output.stdout)
            .expect("utf8")
            .trim()
            .parse()
            .expect("count")
    }

    fn sample_node(markdown: &str) -> DocumentNode {
        DocumentNode {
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

        println!("Archive: {}", archive.path().display());

        let roots = archive.get_roots().await?;
        assert_eq!(roots.len(), 1);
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

fn render_document(title: Option<&str>, url: &Url, body: &str) -> String {
    let mut rendered = String::new();
    rendered.push_str("---\n");
    rendered.push_str("source_url: \"");
    rendered.push_str(url.as_str());
    rendered.push_str("\"\n");
    if let Some(title) = title {
        rendered.push_str("title: \"");
        rendered.push_str(&escape_frontmatter_value(title));
        rendered.push_str("\"\n");
    }
    rendered.push_str("---\n\n");
    rendered.push_str(body);
    if !body.ends_with('\n') {
        rendered.push('\n');
    }
    rendered
}

fn parse_document(raw: &str) -> Option<ArchivedDocument> {
    let (frontmatter, body) = split_frontmatter(raw)?;
    let mut source_url = None;
    let mut title = None;
    for line in frontmatter.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("source_url:") {
            source_url = parse_quoted(rest.trim());
        } else if let Some(rest) = line.strip_prefix("title:") {
            title = parse_quoted(rest.trim());
        }
    }
    let url = Url::parse(source_url?.as_str()).ok()?;
    let links = extract_links(body, &url);
    let title = title.or_else(|| first_heading(body));
    Some(ArchivedDocument {
        url,
        title,
        markdown: body.to_string(),
        links,
    })
}

fn split_frontmatter(raw: &str) -> Option<(&str, &str)> {
    let mut lines = raw.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }

    let mut frontmatter_end = None;
    let mut offset = 0usize;
    for (index, line) in raw.lines().enumerate().skip(1) {
        offset += line.len() + 1;
        if line.trim() == "---" {
            frontmatter_end = Some(offset);
            break;
        }
        if index > 1024 {
            break;
        }
    }

    let end = frontmatter_end?;
    let body = raw[end..].trim_start_matches(['\n', '\r']).trim_start();
    let frontmatter = raw.split_once("---\n")?.1.split_once("\n---\n")?.0;
    Some((frontmatter, body))
}

fn parse_quoted(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.strip_prefix('"')?.strip_suffix('"')?;
    Some(stripped.replace("\\\"", "\"").replace("\\\\", "\\"))
}

fn escape_frontmatter_value(raw: &str) -> String {
    raw.replace('\\', "\\\\").replace('"', "\\\"")
}

fn first_heading(body: &str) -> Option<String> {
    body.lines().map(str::trim).find_map(|line| {
        line.strip_prefix("# ")
            .map(|title| title.trim().to_string())
    })
}

fn extract_links(markdown: &str, base: &Url) -> Vec<Url> {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocumentSnapshot {
    pub url: Url,
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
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
