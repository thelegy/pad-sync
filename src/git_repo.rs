use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::process::Output;
use tokio::fs;
use tokio::process::Command;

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
        self.push().await?;
        log::info!("{message}");
        Ok(())
    }

    pub(crate) async fn commit_report(&mut self, path: &str) -> Result<()> {
        let message = "Update unmatched URLs";
        self.unchecked_run_git_ok("git add report", ["add", "-f", "--", path])
            .await?;
        self.unchecked_run_git_ok(
            "git commit report",
            [
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--quiet",
                "-m",
                message,
                "--only",
                "--",
                path,
            ],
        )
        .await?;
        self.push().await?;
        log::info!("{message}");
        Ok(())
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

    /// Called once before the schedulers start. Refuse occupied destinations,
    /// including moves that would require swapping two tracked paths.
    pub(crate) async fn migrate_archives(
        &mut self,
        moves: std::collections::BTreeMap<PathBuf, PathBuf>,
        edits: Vec<(PathBuf, String)>,
    ) -> Result<()> {
        for target in moves.keys() {
            anyhow::ensure!(
                !fs::try_exists(self.0.join(target)).await?,
                "archive destination already exists: {}",
                target.display()
            );
            for parent in target.ancestors().skip(1) {
                anyhow::ensure!(
                    !moves.contains_key(parent),
                    "archive destinations conflict: {} and {}",
                    parent.display(),
                    target.display()
                );
            }
        }
        for (path, updated) in edits {
            self.write_file(&path, updated).await?;
            self.unchecked_run_git_ok(
                "git add",
                [
                    "--literal-pathspecs",
                    "add",
                    "--",
                    path.to_str().context("invalid archive path")?,
                ],
            )
            .await?;
        }
        for (target, source) in moves {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(self.0.join(parent)).await?;
            }
            self.unchecked_run_git_ok(
                "git mv",
                [
                    "mv",
                    "--",
                    source.to_str().context("invalid source path")?,
                    target.to_str().context("invalid destination path")?,
                ],
            )
            .await?;
        }
        self.commit("Apply canonical archive URLs and paths")
            .await?;
        self.push().await?;
        log::info!("Applied canonical archive URLs and paths");
        Ok(())
    }

    pub async fn last_change(
        &self,
        rel_path: impl AsRef<Path>,
    ) -> Result<Option<std::time::SystemTime>> {
        let path = rel_path
            .as_ref()
            .to_str()
            .context("archive path is not UTF-8")?;
        let output = self
            .unchecked_run_git_ok(
                "git log",
                [
                    "--literal-pathspecs",
                    "log",
                    "-1",
                    "--format=%ct",
                    "--",
                    path,
                ],
            )
            .await?;
        let timestamp = String::from_utf8(output.stdout)?;
        if timestamp.trim().is_empty() {
            return Ok(None);
        }
        let seconds = timestamp
            .trim()
            .parse::<u64>()
            .context("invalid git commit timestamp")?;
        Ok(Some(
            std::time::UNIX_EPOCH
                .checked_add(std::time::Duration::from_secs(seconds))
                .context("git timestamp exceeds clock range")?,
        ))
    }

    pub(crate) async fn is_symlink(&self, path: &Path) -> Result<bool> {
        match fs::symlink_metadata(self.0.join(path)).await {
            Ok(meta) => Ok(meta.is_symlink()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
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
            .unchecked_run_git_ok("ls-files", ["ls-files", "-z", "--", pathspec])
            .await?;
        let mut files = Vec::new();
        for entry in ls_files.stdout.split(|&byte| byte == 0) {
            if entry.is_empty() {
                continue;
            }
            match std::str::from_utf8(entry) {
                Ok(path) => files.push(PathBuf::from(path)),
                Err(error) => log::warn!(
                    "Skipping non-UTF-8 tracked path {:?}: {error}",
                    String::from_utf8_lossy(entry)
                ),
            }
        }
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

fn git_error(command: &str, output: Output) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(&output.stderr);
    anyhow::anyhow!("{} failed: {}", command, stderr.trim())
}
