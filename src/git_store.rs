use crate::graph::DocumentNode;
use anyhow::{Context, Result};
use log::info;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Output;
use tokio::fs;
use tokio::process::Command;
use url::Url;
use walkdir::WalkDir;

#[derive(Debug, Clone)]
pub struct ArchiveRepo {
    pub root: PathBuf,
}

#[derive(Debug, Clone)]
pub struct ArchivedDocument {
    pub url: Url,
    pub title: Option<String>,
    pub markdown: String,
    pub links: Vec<Url>,
}

impl ArchiveRepo {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
        }
    }

    pub async fn scan_documents(&self) -> Result<Vec<ArchivedDocument>> {
        let mut documents = Vec::new();
        for entry in WalkDir::new(&self.root).into_iter().filter_map(Result::ok) {
            let path = entry.path();
            if !entry.file_type().is_file() {
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
                continue;
            }

            if let Some(document) = self.read_document(path).await? {
                documents.push(document);
            }
        }
        Ok(documents)
    }

    pub async fn write_document(&self, node: &DocumentNode) -> Result<()> {
        let relative_path = node.archive_path.clone();
        let body = node
            .markdown
            .as_ref()
            .context("missing markdown body for document write")?;
        let rendered = render_document(node.title.as_deref(), &node.url, body);
        let path = self.root.join(&relative_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .await
                .context("failed to create archive directories")?;
        }
        fs::write(&path, rendered)
            .await
            .with_context(|| format!("failed to write {}", path.display()))
            ?;
        self.commit_and_push(&relative_path, format!("archive update: {}", node.url))
            .await
    }

    pub async fn delete_document(&self, path: &str) -> Result<()> {
        let relative_path = path.to_string();
        let path = self.root.join(&relative_path);
        let deleted = match fs::remove_file(&path).await {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => return Err(err).with_context(|| format!("failed to delete {}", path.display())),
        };
        if deleted {
            self.commit_and_push(&relative_path, format!("archive delete: {}", relative_path))
                .await
        } else {
            Ok(())
        }
    }

    async fn read_document(&self, path: &Path) -> Result<Option<ArchivedDocument>> {
        let raw = fs::read_to_string(path)
            .await
            .with_context(|| format!("failed to read {}", path.display()))?;
        Ok(parse_document(&raw))
    }

    async fn commit_and_push(&self, relative_path: &str, message: String) -> Result<()> {
        self.ensure_up_to_date().await?;
        self.run_git_ok(["add", "-A", "--", relative_path])
            .await?;

        let diff = self.run_git(["diff", "--cached", "--quiet", "--", relative_path]).await?;
        match diff.status.code() {
            Some(0) => return Ok(()),
            Some(1) => {}
            _ => return Err(git_error("git diff --cached --quiet", diff)),
        }

        self.run_git_ok(["-c", "commit.gpgsign=false", "commit", "--quiet", "-m", &message])
            .await?;
        self.run_git_ok(["push", "--quiet"])
            .await?;
        info!("committed and pushed {}", relative_path);
        Ok(())
    }

    async fn ensure_up_to_date(&self) -> Result<()> {
        self.run_git_ok(["fetch", "--quiet"]).await?;
        let merge = self.run_git(["merge", "--ff-only", "--quiet", "@{u}"]).await?;
        if merge.status.success() {
            Ok(())
        } else {
            Err(git_error("git merge --ff-only --quiet @{u}", merge))
        }
    }

    async fn run_git<const N: usize>(&self, args: [&str; N]) -> Result<Output> {
        Command::new("git")
            .arg("-C")
            .arg(&self.root)
            .args(args)
            .output()
            .await
            .with_context(|| format!("failed to run git in {}", self.root.display()))
    }

    async fn run_git_ok<const N: usize>(&self, args: [&str; N]) -> Result<()> {
        let output = self.run_git(args).await?;
        if output.status.success() {
            Ok(())
        } else {
            Err(git_error("git command", output))
        }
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
    use std::path::PathBuf;
    use std::process::Command as StdCommand;
    use std::time::{SystemTime, UNIX_EPOCH};
    use url::Url;

    fn unique_dir(name: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!("pad-sync-{}-{}-{}", name, std::process::id(), stamp))
    }

    fn git(cwd: &Path, args: &[&str]) {
        let status = StdCommand::new("git")
            .current_dir(cwd)
            .args(args)
            .status()
            .expect("git command");
        assert!(status.success(), "git {:?} failed", args);
    }

    fn commit_count(repo: &Path, branch: &str) -> usize {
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

    fn setup_repo() -> (PathBuf, PathBuf) {
        let remote = unique_dir("remote");
        let repo = unique_dir("repo");
        std::fs::create_dir_all(&remote).expect("remote dir");
        std::fs::create_dir_all(&repo).expect("repo dir");
        git(&remote, &["init", "--bare"]);
        git(&repo, &["init"]);
        git(&repo, &["config", "user.name", "pad-sync"]);
        git(&repo, &["config", "user.email", "pad-sync@example.invalid"]);
        std::fs::write(repo.join(".gitignore"), "\n").expect("gitignore");
        git(&repo, &["add", ".gitignore"]);
        git(&repo, &["-c", "commit.gpgsign=false", "commit", "-m", "initial"]);
        git(&repo, &["branch", "-M", "main"]);
        git(&repo, &["remote", "add", "origin", remote.to_str().unwrap()]);
        git(&repo, &["push", "-u", "origin", "main"]);
        (repo, remote)
    }

    #[tokio::test]
    async fn write_document_commits_and_pushes_each_change() {
        let (repo, remote) = setup_repo();
        let archive = ArchiveRepo::new(&repo);

        archive.write_document(&sample_node("# Pad\n\nFirst\n")).await.unwrap();
        assert_eq!(commit_count(&remote, "main"), 2);

        archive.write_document(&sample_node("# Pad\n\nSecond\n")).await.unwrap();
        assert_eq!(commit_count(&remote, "main"), 3);
    }

    #[tokio::test]
    async fn delete_document_commits_and_pushes_removals() {
        let (repo, remote) = setup_repo();
        let archive = ArchiveRepo::new(&repo);

        archive.write_document(&sample_node("# Pad\n\nFirst\n")).await.unwrap();
        assert_eq!(commit_count(&remote, "main"), 2);

        archive.delete_document("pads/pad.md").await.unwrap();
        assert_eq!(commit_count(&remote, "main"), 3);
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
