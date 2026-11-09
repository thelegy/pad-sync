use crate::archive_repo::ArchiveRepo;
use crate::backends::{AnyPadBackend, BackendRegistry, FailureScope, PadBackend, failure_scope};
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
use std::time::Duration;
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
    scheduled_time: time::Instant,
    interval: Duration,
}
impl FetchJob {
    pub fn time_until_scheduled(&self) -> Duration {
        self.scheduled_time
            .saturating_duration_since(time::Instant::now())
    }
    fn reschedule(&mut self, outcome: FetchOutcome) -> Result<()> {
        self.interval = match outcome {
            FetchOutcome::Changed => POLL_INTERVAL,
            FetchOutcome::Unchanged | FetchOutcome::DocumentFailure => {
                self.interval.saturating_mul(2).min(MAX_DOCUMENT_BACKOFF)
            }
            FetchOutcome::PlatformFailure | FetchOutcome::ArchiveFailure => self.interval,
        };
        self.scheduled_time = time::Instant::now()
            .checked_add(self.interval)
            .ok_or_else(|| anyhow!("document schedule exceeds clock range"))?;
        Ok(())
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

const POLL_INTERVAL: Duration = Duration::from_secs(5);
const MAX_PLATFORM_BACKOFF: Duration = Duration::from_secs(300);
const MAX_DOCUMENT_BACKOFF: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Debug, Clone, Copy)]
enum FetchOutcome {
    Changed,
    Unchanged,
    DocumentFailure,
    PlatformFailure,
    ArchiveFailure,
}

#[derive(Debug, Default)]
struct PlatformBackoff {
    delay: Duration,
    last_attempt: Option<time::Instant>,
}
impl PlatformBackoff {
    fn record(&mut self, scope: Option<FailureScope>) {
        self.delay = match scope {
            Some(FailureScope::Platform) => self
                .delay
                .saturating_mul(2)
                .max(POLL_INTERVAL * 2)
                .min(MAX_PLATFORM_BACKOFF),
            _ => POLL_INTERVAL,
        };
        self.last_attempt = Some(time::Instant::now());
    }

    fn remaining(&self) -> Duration {
        self.last_attempt
            .map(|attempt| self.delay.saturating_sub(attempt.elapsed()))
            .unwrap_or_default()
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
    backoff: PlatformBackoff,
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
            backoff: PlatformBackoff::default(),
        }
    }
    pub async fn run(mut self) -> Result<()> {
        while let Some(mut job) = self.next_job().await {
            let Some(outcome) = self.fetch(&job).await else {
                break;
            };
            job.reschedule(outcome)?;
            log::debug!(
                "Rescheduled {} after {:?} ({outcome:?})",
                job.url,
                job.interval
            );
            self.heap.push(job);
        }
        Ok(())
    }
    async fn fetch(&mut self, job: &FetchJob) -> Option<FetchOutcome> {
        log::info!("Run job: {:?}", job);
        let snapshot = self
            .token
            .run_until_cancelled(self.backend.fetch(&job.url))
            .await;
        let snapshot = snapshot?;
        Some(match snapshot {
            Ok((frontmatter, content)) => {
                self.backoff.record(None);
                let path = self.platform.archive_path(&job.url);
                match self.repo.write_document(path, frontmatter, &content).await {
                    Ok(true) => FetchOutcome::Changed,
                    Ok(false) => FetchOutcome::Unchanged,
                    Err(error) => {
                        log::warn!("Archive write failed for {}: {error:#}", job.url);
                        FetchOutcome::ArchiveFailure
                    }
                }
            }
            Err(error) => {
                let scope = failure_scope(&error);
                self.backoff.record(Some(scope));
                log::warn!(
                    "Fetch failed for {} on platform {} ({scope:?}); platform delay {:?}: {error:#}",
                    job.url,
                    self.platform.name,
                    self.backoff.delay,
                );
                match scope {
                    FailureScope::Document => FetchOutcome::DocumentFailure,
                    FailureScope::Platform => FetchOutcome::PlatformFailure,
                }
            }
        })
    }
    fn process_workload(&mut self, workload: Workload) {
        match workload {
            Workload::Add(url) => {
                if self.heap.iter().all(|x| x.url != url) {
                    let Some(scheduled_time) =
                        time::Instant::now().checked_add(Duration::from_secs(1))
                    else {
                        log::warn!("Unable to schedule {}: clock range exceeded", url);
                        return;
                    };
                    self.heap.push(FetchJob {
                        url,
                        scheduled_time,
                        interval: POLL_INTERVAL,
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

                time::sleep(job.time_until_scheduled().max(self.backoff.remaining())).await;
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

    #[tokio::test(start_paused = true)]
    async fn document_backoff_tracks_stability_and_errors() -> Result<()> {
        let mut job = FetchJob {
            url: Url::parse("https://example.invalid/stable")?,
            scheduled_time: time::Instant::now(),
            interval: POLL_INTERVAL,
        };
        for (outcome, seconds) in [
            (FetchOutcome::Unchanged, 10),
            (FetchOutcome::DocumentFailure, 20),
            (FetchOutcome::Unchanged, 40),
            (FetchOutcome::DocumentFailure, 80),
            (FetchOutcome::Unchanged, 160),
            (FetchOutcome::DocumentFailure, 320),
            (FetchOutcome::Unchanged, 640),
            (FetchOutcome::Unchanged, 1_280),
            (FetchOutcome::Unchanged, 2_560),
            (FetchOutcome::Unchanged, 5_120),
            (FetchOutcome::Unchanged, 10_240),
            (FetchOutcome::Unchanged, 20_480),
            (FetchOutcome::Unchanged, 40_960),
            (FetchOutcome::Unchanged, 81_920),
            (FetchOutcome::DocumentFailure, 163_840),
            (FetchOutcome::DocumentFailure, 327_680),
            (FetchOutcome::DocumentFailure, 604_800),
            (FetchOutcome::Unchanged, 604_800),
            (FetchOutcome::PlatformFailure, 604_800),
            (FetchOutcome::ArchiveFailure, 604_800),
            (FetchOutcome::Changed, 5),
            (FetchOutcome::Unchanged, 10),
        ] {
            job.reschedule(outcome)?;
            assert_eq!(job.time_until_scheduled(), Duration::from_secs(seconds));
            time::advance(Duration::from_secs(seconds)).await;
            assert_eq!(job.time_until_scheduled(), Duration::ZERO);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn platform_backoff_doubles_caps_and_resets() {
        let mut backoff = PlatformBackoff::default();
        assert_eq!(backoff.remaining(), Duration::ZERO);
        for seconds in [10, 20, 40, 80, 160, 300, 300] {
            backoff.record(Some(FailureScope::Platform));
            assert_eq!(backoff.remaining(), Duration::from_secs(seconds));
            time::advance(Duration::from_secs(seconds)).await;
            assert_eq!(backoff.remaining(), Duration::ZERO);
        }
        backoff.record(Some(FailureScope::Document));
        assert_eq!(backoff.remaining(), POLL_INTERVAL);
        backoff.record(Some(FailureScope::Platform));
        assert_eq!(backoff.remaining(), Duration::from_secs(10));
        backoff.record(None);
        assert_eq!(backoff.remaining(), POLL_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn platform_backoff_gates_all_jobs_and_accepts_removals() -> Result<()> {
        let root = tempfile::tempdir()?;
        let repo = Arc::new(ArchiveRepo {
            repo: tokio::sync::RwLock::new(crate::git_repo::GitRepo::new(root.path())?),
            registry: Arc::default(),
        });
        let (sender, receiver) = mpsc::unbounded_channel();
        let token = CancellationToken::new();
        let mut scheduler = Scheduler::new(
            token.clone(),
            receiver,
            repo.registry.backend_for_kind("etherpad")?,
            repo,
            PlatformInfo {
                name: "example".into(),
                match_regex: "example".into(),
                archive_root: "example".into(),
            },
        );
        let removed = Url::parse("https://example.invalid/removed")?;
        let remaining = Url::parse("https://example.invalid/remaining")?;
        for url in [&removed, &remaining] {
            scheduler.heap.push(FetchJob {
                url: url.clone(),
                scheduled_time: time::Instant::now(),
                interval: POLL_INTERVAL,
            });
        }
        scheduler.backoff.record(Some(FailureScope::Platform));
        scheduler.backoff.record(Some(FailureScope::Platform));
        sender.send(Workload::Remove(removed))?;
        let started = time::Instant::now();
        let job = scheduler
            .next_job()
            .await
            .ok_or_else(|| anyhow!("missing job"))?;
        assert_eq!(job.url, remaining);
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        assert!(scheduler.heap.is_empty());

        // A stable document must not delay another document on the same platform.
        let mut stable = FetchJob {
            url: Url::parse("https://example.invalid/stable")?,
            scheduled_time: time::Instant::now(),
            interval: POLL_INTERVAL,
        };
        stable.reschedule(FetchOutcome::Unchanged)?;
        stable.reschedule(FetchOutcome::DocumentFailure)?;
        let mut changed = FetchJob {
            url: Url::parse("https://example.invalid/changed")?,
            scheduled_time: time::Instant::now(),
            interval: MAX_DOCUMENT_BACKOFF,
        };
        changed.reschedule(FetchOutcome::Changed)?;
        scheduler.heap.extend([stable, changed]);
        scheduler.backoff.record(None);
        let started = time::Instant::now();
        let next = scheduler
            .next_job()
            .await
            .ok_or_else(|| anyhow!("missing changed job"))?;
        assert_eq!(next.url.path(), "/changed");
        assert_eq!(started.elapsed(), POLL_INTERVAL);
        let next = scheduler
            .next_job()
            .await
            .ok_or_else(|| anyhow!("missing stable job"))?;
        assert_eq!(next.url.path(), "/stable");
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        sender.send(Workload::Add(Url::parse("https://example.invalid/new")?))?;
        token.cancel();
        assert!(scheduler.next_job().await.is_none());
        Ok(())
    }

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
