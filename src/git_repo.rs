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

    pub(crate) async fn commit_and_push(&mut self, path: &Path, message: &str) -> Result<bool> {
        let path = path.to_str().context("invalid archive path")?;
        self.unchecked_run_git_ok("git add", ["--literal-pathspecs", "add", "-f", "--", path])
            .await?;
        // Git may normalize line endings back to the existing blob.
        let diff = self
            .unchecked_run_git([
                "--literal-pathspecs",
                "diff",
                "--cached",
                "--quiet",
                "--",
                path,
            ])
            .await?;
        match diff.status.code() {
            Some(0) => return Ok(false),
            Some(1) => {}
            _ => return Err(Self::git_error("git diff", &diff)),
        }
        self.unchecked_run_git_ok(
            "git commit",
            [
                "--literal-pathspecs",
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
        Ok(true)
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
        // Git would otherwise walk up to the enclosing repository and reset it.
        anyhow::ensure!(
            fs::try_exists(self.0.join(".git")).await?,
            "The archive path must be the root of a Git checkout"
        );
        self.fetch().await?;

        // Reset can overwrite untracked files (even ignored ones) in the way
        // of an upstream file or directory. Leave them for manual recovery.
        let untracked = self.untracked_files().await?;
        if !untracked.is_empty() {
            let tree = self
                .unchecked_run_git_ok(
                    "git ls-tree",
                    ["ls-tree", "-rz", "--name-only", "@{upstream}"],
                )
                .await?;
            let upstream = paths(&tree)?;
            for path in &untracked {
                let reserved = path.to_string_lossy().ends_with(".md")
                    || matches!(path.to_str(), Some("roots.toml" | "platforms.toml"));
                let collision = upstream
                    .iter()
                    .any(|p| path.starts_with(p) || p.starts_with(path));
                anyhow::ensure!(
                    !reserved && !collision,
                    "Move untracked {} out of the archive checkout before restarting",
                    path.display()
                );
            }
        }

        self.unchecked_run_git_ok("git reset", ["reset", "--quiet", "--hard", "@{upstream}"])
            .await?;
        // Ignore rules themselves may have changed on reset.
        if !untracked.is_empty() {
            let status = self
                .unchecked_run_git_ok(
                    "git status",
                    ["status", "--porcelain", "--untracked-files=all"],
                )
                .await?;
            anyhow::ensure!(
                status.stdout.is_empty(),
                "Move untracked files out of the archive checkout before restarting:\n{}",
                String::from_utf8_lossy(&status.stdout)
            );
        }
        Ok(())
    }

    pub async fn push(&mut self) -> Result<()> {
        // A default push can succeed on an entirely different branch.
        let branches = self
            .unchecked_run_git_ok(
                "git for-each-ref",
                [
                    "for-each-ref",
                    "--format=%(HEAD)%(upstream:remotename) %(upstream:remoteref)",
                    "refs/heads",
                ],
            )
            .await?;
        let (remote, branch) = std::str::from_utf8(&branches.stdout)?
            .lines()
            .find_map(|line| line.strip_prefix('*')?.split_once(' '))
            .context("archive branch has no upstream")?;
        self.unchecked_run_git_ok(
            "git push",
            ["push", "--quiet", "--", remote, &format!("HEAD:{branch}")],
        )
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
            self.check_path(target).await?;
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

    async fn check_path(&self, path: &Path) -> Result<()> {
        let mut current = self.0.clone();
        for component in path {
            current.push(component);
            match fs::symlink_metadata(&current).await {
                Ok(meta) => anyhow::ensure!(
                    !meta.is_symlink(),
                    "Refusing archive path through symlink: {}",
                    path.display()
                ),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub async fn read_file(&self, rel_path: impl AsRef<Path>) -> Result<String> {
        self.check_path(rel_path.as_ref()).await?;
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
        let files = self
            .unchecked_run_git_ok("git ls-files", ["ls-files", "-z", "--", pathspec])
            .await?;
        paths(&files)
    }

    pub(crate) async fn untracked_files(&self) -> Result<Vec<PathBuf>> {
        let files = self
            .unchecked_run_git_ok("git ls-files", ["ls-files", "-z", "--others"])
            .await?;
        paths(&files)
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

fn paths(output: &Output) -> Result<Vec<PathBuf>> {
    let entries = output.stdout.split(|&b| b == 0).filter(|p| !p.is_empty());
    // Keep Unix names intact for collision checks and per-document diagnostics.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Ok(entries
            .map(|p| std::ffi::OsStr::from_bytes(p).into())
            .collect())
    }
    #[cfg(not(unix))]
    entries
        .map(|p| Ok(PathBuf::from(std::str::from_utf8(p)?)))
        .collect()
}
