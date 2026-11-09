use crate::archive_repo::ArchiveRepo;
use crate::backends::{AnyPadBackend, BackendRegistry, PadBackend};
use crate::supervisor::SupervisorHandle;
use anyhow::{Result, anyhow};
use futures::future::pending;
use regex::RegexSet;
use serde::Deserialize;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;
use tokio::{select, time};
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformInfo {
    pub name: String,
    #[serde(rename = "match")]
    pub match_regex: String,
    pub archive_root: String,
    // #[serde(default = "default_poll_interval_secs")]
    // pub poll_interval_secs: u64,
    // #[serde(default = "default_domain_gap_secs")]
    // pub domain_gap_secs: u64,
    // #[serde(default = "default_max_backoff_secs")]
    // pub max_backoff_secs: u64,
}

impl PlatformInfo {
    pub fn archive_path(&self, url: &Url) -> PathBuf {
        let mut path = PathBuf::from(&self.archive_root);
        let mut segments: Vec<String> = url
            .path_segments()
            .map(|segments| {
                segments
                    .filter(|segment| !segment.is_empty())
                    .map(sanitize_segment)
                    .collect()
            })
            .unwrap_or_default();

        if segments.is_empty() {
            segments.push("index".to_string());
        }

        for segment in segments.iter().take(segments.len().saturating_sub(1)) {
            path.push(segment);
        }

        let mut filename = segments
            .last()
            .cloned()
            .unwrap_or_else(|| "index".to_string());
        if let Some(query) = url.query() {
            filename.push_str("__q_");
            filename.push_str(&sanitize_segment(query));
        }
        filename.push_str(".md");
        path.push(filename);
        path
    }
}

fn sanitize_segment(segment: &str) -> String {
    segment
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0' => '_',
            ch if ch.is_control() => '_',
            other => other,
        })
        .collect()
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    pub kind: String,
    #[serde(flatten)]
    pub info: PlatformInfo,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformsFile {
    pub platforms: Vec<PlatformConfig>,
}

#[derive(Debug, Clone)]
pub struct FetchJob {
    url: Url,
    scheduled_time: std::time::SystemTime,
}
impl FetchJob {
    pub fn time_until_scheduled(&self) -> Duration {
        self.scheduled_time
            .duration_since(SystemTime::now())
            .unwrap_or_default()
    }
}
impl PartialEq for FetchJob {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for FetchJob {}
impl PartialOrd for FetchJob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for FetchJob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.scheduled_time.cmp(&other.scheduled_time).reverse()
    }
}

#[derive(Debug)]
pub struct Scheduler {
    token: CancellationToken,
    heap: BinaryHeap<FetchJob>,
    work_receiver: mpsc::UnboundedReceiver<Workload>,
    backend: Arc<AnyPadBackend>,
    repo: Arc<ArchiveRepo>,
    platform: PlatformInfo,
}
impl Scheduler {
    pub fn new(
        token: CancellationToken,
        work_receiver: mpsc::UnboundedReceiver<Workload>,
        backend: Arc<AnyPadBackend>,
        repo: Arc<ArchiveRepo>,
        platform: PlatformInfo,
    ) -> Self {
        let heap: BinaryHeap<FetchJob> = BinaryHeap::new();
        Self {
            token,
            heap,
            work_receiver,
            backend,
            repo,
            platform,
        }
    }
    pub async fn run(mut self) -> Result<()> {
        while let Some(job) = self.next_job().await {
            if let Err(err) = self.fetch(&job).await {
                log::warn!("Error fetching: {:?}", err);
            }
            self.heap.push(FetchJob {
                url: job.url,
                scheduled_time: SystemTime::now() + Duration::from_secs(5),
            });
            self.token
                .run_until_cancelled(time::sleep(Duration::from_secs(5)))
                .await;
        }
        Ok(())
    }
    async fn fetch(&mut self, job: &FetchJob) -> Result<()> {
        log::info!("Run job: {:?}", job);
        let (frontmatter, content) = self.backend.fetch(&job.url).await?;
        log::debug!("Fetched: ({}) {:?}", content.len(), frontmatter);
        let path = self.platform.archive_path(&job.url);
        self.repo
            .write_document(path, frontmatter, &content)
            .await?;
        Ok(())
    }
    fn process_workload(&mut self, workload: Workload) {
        match workload {
            Workload::Add(url) => {
                if self.heap.iter().all(|x| x.url != url) {
                    let schdeduled_time = SystemTime::now() + Duration::from_secs(1);
                    self.heap.push(FetchJob {
                        url,
                        scheduled_time: schdeduled_time,
                    });
                }
            }
            Workload::Remove(url) => self.heap.retain(|x| x.url != url),
        }
    }
    async fn next_job(&mut self) -> Option<FetchJob> {
        loop {
            let next_job = async {
                let Some(job) = self.heap.peek_mut() else {
                    return pending().await;
                };

                time::sleep(job.time_until_scheduled()).await;
                PeekMut::pop(job)
            };
            select! {
                biased;
                _ = self.token.cancelled() => return None,
                Some(workload) = self.work_receiver.recv() => self.process_workload(workload),
                job = next_job => return Some(job),
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct Platform {
    pub backend: Arc<AnyPadBackend>,
    pub info: PlatformInfo,
    work_sender: mpsc::UnboundedSender<Workload>,
}
impl Platform {
    pub fn new(
        supervisor: &SupervisorHandle,
        repo: &Arc<ArchiveRepo>,
        registry: &BackendRegistry,
        config: PlatformConfig,
    ) -> Result<Self> {
        let backend = registry.backend_for_kind(&config.kind)?;
        let info = config.info;
        let (work_sender, work_receiver) = mpsc::unbounded_channel();
        let scheduler = Scheduler::new(
            supervisor.token().clone(),
            work_receiver,
            backend.clone(),
            repo.clone(),
            info.clone(),
        );
        supervisor.spawn(scheduler.run())?;
        Ok(Platform {
            backend,
            info,
            work_sender,
        })
    }
    pub fn send_workload(&self, workload: Workload) {
        if let Err(e) = self.work_sender.send(workload) {
            log::warn!("Failed to send workload: {}", e);
        }
    }
}

#[derive(Debug, Clone)]
pub enum Workload {
    Add(Url),
    Remove(Url),
}
impl Workload {
    pub fn url(&self) -> &Url {
        match self {
            Workload::Add(url) => url,
            Workload::Remove(url) => url,
        }
    }
}

#[derive(Debug)]
pub struct Platforms {
    platforms: Arc<[Platform]>,
    regexes: RegexSet,
    work_sender: mpsc::UnboundedSender<Workload>,
    cancellation_token: CancellationToken,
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
    pub fn new(
        supervisor: &SupervisorHandle,
        repo: &Arc<ArchiveRepo>,
        platform_configs: Vec<PlatformConfig>,
    ) -> Result<Arc<Self>> {
        let registry = &repo.registry;
        let platforms: Arc<[_]> = platform_configs
            .into_iter()
            .map(|config| Platform::new(supervisor, repo, registry, config))
            .collect::<Result<_>>()?;
        let regexes = platforms.iter().map(|x| &x.info.match_regex);
        let regexes = RegexSet::new(regexes)?;
        let (work_sender, mut work_receiver) = mpsc::unbounded_channel();
        let cancellation_token = supervisor.token().clone();
        let platforms = Arc::new(Self {
            platforms,
            regexes,
            work_sender,
            cancellation_token,
        });

        supervisor.spawn({
            let platforms = platforms.clone();
            let supervisor = supervisor.clone();
            async move {
                while let Some(Some(workload)) = supervisor
                    .token()
                    .run_until_cancelled(work_receiver.recv())
                    .await
                {
                    match &workload {
                        Workload::Add(url) => log::info!("Add: {}", url),
                        Workload::Remove(url) => log::info!("Remove: {}", url),
                    }
                    if let Some(platform) = platforms.platform_for_url(workload.url())? {
                        platform.send_workload(workload);
                    } else {
                        log::warn!("Failed to get platform for {}", workload.url())
                    }
                }
                Ok(())
            }
        })?;
        Ok(platforms)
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
    pub fn add_monitored_url(&self, url: &Url) {
        if let Err(e) = self.work_sender.send(Workload::Add(url.clone())) {
            log::warn!("Failed to add monitored_url: {}", e);
        }
    }
    pub fn remove_monitored_url(&self, url: &Url) {
        if let Err(e) = self.work_sender.send(Workload::Remove(url.clone()))
            && !self.cancellation_token.is_cancelled()
        {
            log::warn!("Failed to remove monitored_url: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_paths_preserve_layout() -> Result<()> {
        let platform = PlatformInfo {
            name: "example".into(),
            match_regex: "^https://example.invalid/".into(),
            archive_root: "example".into(),
        };
        for (url, expected) in [
            ("https://example.invalid/a/b?c=d", "example/a/b__q_c=d.md"),
            ("https://example.invalid/", "example/index.md"),
            ("https://example.invalid/a:b", "example/a_b.md"),
        ] {
            assert_eq!(
                platform.archive_path(&Url::parse(url)?),
                PathBuf::from(expected)
            );
        }
        Ok(())
    }
}
