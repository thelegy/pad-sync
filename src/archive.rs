use crate::archive_repo::{ArchivePathCollision, ArchiveRepo, Frontmatter};
use crate::link_store::{Graph, GraphChanges};
use crate::platform::{FetchOutcome, Platforms};
use anyhow::{Result, bail};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::SystemTime;
use tokio::sync::{Mutex, Notify};
use url::Url;

#[derive(Debug)]
pub struct Archive {
    state: Mutex<State>,
    platforms: Platforms,
    pub(crate) report_dirty: Notify,
}

#[derive(Debug)]
struct State {
    graph: Graph,
    repo: ArchiveRepo,
    failure: Option<Cow<'static, str>>,
}

impl Archive {
    pub(crate) async fn new(
        mut repo: ArchiveRepo,
        platforms: Platforms,
        roots: HashSet<Url>,
        outgoing: HashMap<Url, HashSet<Url>>,
    ) -> Result<Self> {
        let (graph, initial) = Graph::from_archive(roots, outgoing);
        if !platforms.shutdown.is_cancelled() {
            repo.write_unmatched(platforms.unmatched_report(&graph))
                .await?;
            Self::delete_and_publish(&platforms, &mut repo, initial).await?;
        }
        Ok(Self {
            state: Mutex::new(State {
                graph,
                repo,
                failure: None,
            }),
            platforms,
            report_dirty: Notify::new(),
        })
    }

    async fn access<T>(&self, operation: impl AsyncFnOnce(&mut State) -> Result<T>) -> Result<T> {
        let mut state = self.state.lock().await;
        if let Some(cause) = &state.failure {
            bail!("archive stopped after a previous failure: {cause}");
        }
        // Leave the archive stopped even if an in-flight write is interrupted.
        state.failure = Some("operation interrupted".into());
        let result = operation(&mut state).await;
        state.failure = result
            .as_ref()
            .err()
            .map(|error| format!("{error:#}").into());
        result
    }

    pub(crate) async fn last_change(&self, path: &Path) -> Result<Option<SystemTime>> {
        self.access(async |state| state.repo.repo.last_change(path).await)
            .await
    }

    pub(crate) async fn write_report(&self) -> Result<()> {
        self.access(async |state| {
            if self.platforms.shutdown.is_cancelled() {
                return Ok(());
            }
            let report = self.platforms.unmatched_report(&state.graph);
            state.repo.write_unmatched(report).await
        })
        .await
    }

    pub(crate) async fn apply(
        &self,
        generation: u64,
        path: &Path,
        frontmatter: Frontmatter,
        content: &str,
        links: &[Url],
    ) -> Result<FetchOutcome> {
        let url = frontmatter.url.clone();
        let links = self.platforms.canonical_links(&url, links);
        self.access(async |state| {
            if self.platforms.shutdown.is_cancelled()
                || state.graph.monitored().get(&url).map(|m| m.generation) != Some(generation)
            {
                return Ok(FetchOutcome::Stale);
            }
            let written = match state.repo.write_document(path, frontmatter, content).await {
                Ok(written) => written,
                Err(error) if error.is::<ArchivePathCollision>() => {
                    log::error!("Archive write skipped for {url}: {error:#}");
                    return Ok(FetchOutcome::DocumentFailure);
                }
                Err(error) => return Err(error),
            };
            let outcome = if written {
                let timestamp = state
                    .repo
                    .repo
                    .last_change(path)
                    .await?
                    .unwrap_or_else(SystemTime::now);
                FetchOutcome::Changed(timestamp)
            } else {
                FetchOutcome::Unchanged
            };
            self.update_links(state, &url, links).await?;
            Ok(outcome)
        })
        .await
    }

    async fn update_links(&self, state: &mut State, url: &Url, links: HashSet<Url>) -> Result<()> {
        let changes = state.graph.update_document_links(url, links);
        let dirty = changes.membership_changed();
        Self::delete_and_publish(&self.platforms, &mut state.repo, changes).await?;
        if dirty {
            self.report_dirty.notify_one();
        }
        Ok(())
    }

    async fn delete_and_publish(
        platforms: &Platforms,
        repo: &mut ArchiveRepo,
        changes: GraphChanges,
    ) -> Result<()> {
        for url in &changes.removed {
            // Finish any push already in progress. Startup reconciles the rest.
            if platforms.shutdown.is_cancelled() {
                return Ok(());
            }
            if let Some(platform) = platforms.platform_for_url(url)?
                && platform.enabled
            {
                match platform.info.archive_path(url) {
                    Ok(path) => repo.delete_document(path, url).await?,
                    Err(error) => log::warn!("Skipping deletion of {url}: {error:#}"),
                }
            }
        }
        platforms.publish(changes)
    }

    #[cfg(test)]
    pub(crate) async fn update_document_links(&self, url: &Url, urls: &[Url]) -> Result<()> {
        let links = self.platforms.canonical_links(url, urls);
        self.access(async |state| self.update_links(state, url, links).await)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn monitored(&self) -> HashMap<Url, crate::link_store::Monitoring> {
        self.state.lock().await.graph.monitored().clone()
    }
}
