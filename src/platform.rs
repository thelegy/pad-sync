use crate::archive_repo::ArchiveRepo;
use crate::backends::{AnyPadBackend, BackendRegistry, FailureScope, PadBackend, failure_scope};
use crate::link_store::LinkStore;
use crate::supervisor::SupervisorHandle;
use anyhow::{Result, anyhow};
use futures::future::pending;
use regex::RegexSet;
use serde::Deserialize;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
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
    #[serde(default)]
    pub scheduling: SchedulingPolicy,
    pub kind: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(flatten)]
    pub info: PlatformInfo,
}

fn default_enabled() -> bool {
    true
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
    last_change: SystemTime,
    last_check: time::Instant,
    checked_at: SystemTime,
    initial_fetch: bool,
}
impl FetchJob {
    pub fn time_until_scheduled(&self) -> Duration {
        self.scheduled_time
            .saturating_duration_since(time::Instant::now())
    }
    fn reschedule(&mut self, depth: u32, policy: &SchedulingPolicy) -> Result<()> {
        self.initial_fetch = false;
        self.interval = policy.document_interval(self.last_change, self.checked_at, depth);
        self.scheduled_time = self
            .last_check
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

/// Per-platform polling targets; all durations in configuration are seconds.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchedulingPolicy {
    pub root_interval_secs: u32,
    pub depth_one_active_interval_secs: u32,
    pub depth_one_active_window_secs: u32,
    pub min_interval_secs: u32,
    pub max_interval_secs: u32,
    pub age_divisor: u32,
    pub depth_cap: u32,
    pub platform_gap_secs: u32,
    pub max_platform_backoff_secs: u32,
}

impl Default for SchedulingPolicy {
    fn default() -> Self {
        Self {
            root_interval_secs: 60,
            depth_one_active_interval_secs: 120,
            depth_one_active_window_secs: 7 * 24 * 60 * 60,
            min_interval_secs: 300,
            max_interval_secs: MAX_DOCUMENT_BACKOFF.as_secs() as u32,
            age_divisor: 24,
            depth_cap: 32,
            platform_gap_secs: POLL_INTERVAL.as_secs() as u32,
            max_platform_backoff_secs: MAX_PLATFORM_BACKOFF.as_secs() as u32,
        }
    }
}

impl SchedulingPolicy {
    fn validate(&self) -> Result<()> {
        if [
            self.root_interval_secs,
            self.depth_one_active_interval_secs,
            self.depth_one_active_window_secs,
            self.min_interval_secs,
            self.max_interval_secs,
            self.age_divisor,
            self.depth_cap,
            self.platform_gap_secs,
            self.max_platform_backoff_secs,
        ]
        .contains(&0)
        {
            return Err(anyhow!("scheduling values must be positive"));
        }
        if self.max_interval_secs < self.min_interval_secs
            || self.max_interval_secs < self.depth_one_active_interval_secs
            || self.max_interval_secs < self.root_interval_secs
            || self.max_platform_backoff_secs < self.platform_gap_secs
        {
            return Err(anyhow!(
                "scheduling maximums must be at least their minimums and fixed intervals"
            ));
        }
        Ok(())
    }

    fn document_interval(&self, last_change: SystemTime, now: SystemTime, depth: u32) -> Duration {
        let seconds = |value: u32| Duration::from_secs(u64::from(value));
        if depth == 0 {
            return seconds(self.root_interval_secs);
        }
        let age = now.duration_since(last_change).unwrap_or_default();
        if depth == 1 && age <= seconds(self.depth_one_active_window_secs) {
            return seconds(self.depth_one_active_interval_secs);
        }
        // Depth one is the baseline for older pads. Deeper pads slow down
        // further, but every changed pad starts again at its minimum interval.
        let factor = depth.min(self.depth_cap);
        let floor = if depth == 1 {
            seconds(self.depth_one_active_interval_secs)
        } else {
            seconds(self.min_interval_secs)
        };
        (age / self.age_divisor)
            .saturating_mul(factor)
            .max(floor)
            .min(seconds(self.max_interval_secs))
    }
}

#[derive(Debug, Default)]
pub struct GraphContext {
    pub store: OnceLock<Weak<LinkStore>>,
    changed: tokio::sync::Notify,
    pub ready: CancellationToken,
}
type SharedGraph = Arc<GraphContext>;

#[derive(Debug, Clone, Copy)]
enum FetchOutcome {
    Changed,
    Unchanged,
    DocumentFailure,
    PlatformFailure,
}

#[derive(Debug, Default)]
struct PlatformBackoff {
    policy: SchedulingPolicy,
    delay: Duration,
    last_attempt: Option<time::Instant>,
}
impl PlatformBackoff {
    fn record(&mut self, scope: Option<FailureScope>) {
        self.delay = match scope {
            Some(FailureScope::Platform) => self
                .delay
                .saturating_mul(2)
                .max(Duration::from_secs(u64::from(self.policy.platform_gap_secs)) * 2)
                .min(Duration::from_secs(u64::from(
                    self.policy.max_platform_backoff_secs,
                ))),
            _ => Duration::from_secs(u64::from(self.policy.platform_gap_secs)),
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
    graph: SharedGraph,
    started_at: SystemTime,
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
            graph: Arc::default(),
            started_at: SystemTime::now(),
        }
    }
    pub async fn run(mut self) -> Result<()> {
        select! {
            biased;
            _ = self.token.cancelled() => return Ok(()),
            _ = self.graph.ready.cancelled() => {},
        }
        while let Some(mut job) = self.next_job().await? {
            let Some(outcome) = self.fetch(&job).await? else {
                break;
            };
            job.last_check = time::Instant::now();
            job.checked_at = SystemTime::now();
            if matches!(outcome, FetchOutcome::Changed) {
                job.last_change = self
                    .repo
                    .repo
                    .read()
                    .await
                    .last_change(self.platform.archive_path(&job.url))
                    .await?
                    .unwrap_or_else(SystemTime::now);
            }
            let depth = self
                .graph
                .store
                .get()
                .and_then(Weak::upgrade)
                .map(|graph| graph.depths())
                .transpose()?
                .and_then(|depths| depths.get(&job.url).copied())
                .unwrap_or_default();
            job.reschedule(depth, &self.backoff.policy)?;
            log::debug!(
                "Rescheduled {} after {:?} ({outcome:?})",
                job.url,
                job.interval
            );
            self.heap.push(job);
        }
        Ok(())
    }
    async fn fetch(&mut self, job: &FetchJob) -> Result<Option<FetchOutcome>> {
        log::info!("Run job: {:?}", job);
        let snapshot = self
            .token
            .run_until_cancelled(self.backend.fetch(&job.url))
            .await;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        Ok(Some(match snapshot {
            Ok((frontmatter, content)) => {
                self.backoff.record(None);
                let links = self.backend.parse_links(&job.url, &content);
                let path = self.platform.archive_path(&job.url);
                let written = self
                    .repo
                    .write_document(path, frontmatter, &content)
                    .await?;
                if let Some(graph) = self.graph.store.get().and_then(Weak::upgrade) {
                    let update = (|| -> Result<()> {
                        let links = links?;
                        graph.update_document_links(&job.url, &links)
                    })();
                    match update {
                        Ok(()) => self.graph.changed.notify_waiters(),
                        Err(error) => {
                            log::warn!("Graph update failed for {}: {error:#}", job.url)
                        }
                    }
                }
                if written {
                    FetchOutcome::Changed
                } else {
                    FetchOutcome::Unchanged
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
        }))
    }
    async fn process_workload(&mut self, workload: Workload) -> Result<()> {
        match workload {
            Workload::Add(url) => {
                if self.heap.iter().all(|x| x.url != url) {
                    let Some(scheduled_time) =
                        time::Instant::now().checked_add(Duration::from_secs(1))
                    else {
                        return Err(anyhow!("Unable to schedule {}: clock range exceeded", url));
                    };
                    let last_change = self
                        .repo
                        .repo
                        .read()
                        .await
                        .last_change(self.platform.archive_path(&url))
                        .await?
                        .unwrap_or(self.started_at);
                    self.heap.push(FetchJob {
                        url,
                        scheduled_time,
                        interval: POLL_INTERVAL,
                        last_change,
                        last_check: time::Instant::now(),
                        checked_at: SystemTime::now(),
                        initial_fetch: true,
                    });
                }
            }
            Workload::Remove(url) => {
                if self.token.is_cancelled() {
                    return Ok(());
                }
                // A queued removal may predate a new incoming link. A dropped
                // graph (including shutdown) is not evidence of unreachability.
                if let Some(graph) = self.graph.store.get().and_then(Weak::upgrade)
                    && !graph.depths()?.contains_key(&url)
                {
                    self.heap.retain(|x| x.url != url);
                    self.repo
                        .delete_document(self.platform.archive_path(&url))
                        .await?;
                } else if self.graph.store.get().is_none() {
                    self.heap.retain(|x| x.url != url);
                }
            }
        }
        Ok(())
    }
    async fn next_job(&mut self) -> Result<Option<FetchJob>> {
        loop {
            if let Some(graph) = self.graph.store.get().and_then(Weak::upgrade) {
                let depths = graph.depths()?;
                let jobs = std::mem::take(&mut self.heap);
                for mut job in jobs {
                    if let Some(depth) = depths.get(&job.url) {
                        if job.initial_fetch {
                            self.heap.push(job);
                            continue;
                        }
                        job.interval = self.backoff.policy.document_interval(
                            job.last_change,
                            job.checked_at,
                            *depth,
                        );
                        job.scheduled_time =
                            job.last_check.checked_add(job.interval).ok_or_else(|| {
                                anyhow!("Unable to reschedule {}: clock range exceeded", job.url)
                            })?;
                        self.heap.push(job);
                    }
                }
            }
            let next_job = async {
                let Some(job) = self.heap.peek_mut() else {
                    return pending().await;
                };

                time::sleep(job.time_until_scheduled().max(self.backoff.remaining())).await;
                PeekMut::pop(job)
            };
            select! {
                biased;
                _ = self.token.cancelled() => return Ok(None),
                _ = self.graph.changed.notified() => {},
                Some(workload) = self.work_receiver.recv() => {
                    self.process_workload(workload).await?;
                },
                job = next_job => return Ok(Some(job)),
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct Platform {
    pub backend: Arc<AnyPadBackend>,
    pub info: PlatformInfo,
    pub enabled: bool,
    work_sender: Option<mpsc::UnboundedSender<Workload>>,
}
impl Platform {
    pub fn new(
        supervisor: &SupervisorHandle,
        repo: &Arc<ArchiveRepo>,
        registry: &BackendRegistry,
        config: PlatformConfig,
        graph: SharedGraph,
    ) -> Result<Self> {
        config.scheduling.validate()?;
        let backend = registry.backend_for_kind(&config.kind)?;
        let info = config.info;
        let work_sender = if config.enabled {
            let (sender, receiver) = mpsc::unbounded_channel();
            let mut scheduler = Scheduler::new(
                supervisor.token().clone(),
                receiver,
                backend.clone(),
                repo.clone(),
                info.clone(),
            );
            scheduler.backoff.policy = config.scheduling;
            scheduler.graph = graph;
            supervisor.spawn(scheduler.run())?;
            Some(sender)
        } else {
            None
        };
        Ok(Platform {
            backend,
            info,
            enabled: config.enabled,
            work_sender,
        })
    }
    pub fn send_workload(&self, workload: Workload) {
        if let Some(sender) = &self.work_sender {
            if let Err(e) = sender.send(workload) {
                log::warn!("Failed to send workload: {}", e);
            }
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
    pub graph: SharedGraph,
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
        let graph: SharedGraph = Arc::default();
        let platforms: Arc<[_]> = platform_configs
            .into_iter()
            .map(|config| Platform::new(supervisor, repo, registry, config, graph.clone()))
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
            graph,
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
                    if let Some(platform) = platforms.platform_for_url(workload.url())? {
                        if platform.enabled {
                            match &workload {
                                Workload::Add(url) => log::info!("Add: {}", url),
                                Workload::Remove(url) => log::info!("Remove: {}", url),
                            }
                            platform.send_workload(workload);
                        }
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

    #[tokio::test]
    async fn removals_recheck_reachability_and_preserve_shutdown_archives() -> Result<()> {
        let archive = crate::archive_repo::tests::TestArchiveRepo::new().await?;
        let repo = Arc::new(ArchiveRepo::new(archive.path()).await?);
        let root = Url::parse("https://example.invalid/root")?;
        let child = Url::parse("https://example.invalid/child")?;
        let graph = LinkStore::new(std::slice::from_ref(&root), |_| {}, |_| {});
        let (_, receiver) = mpsc::unbounded_channel();
        let mut scheduler = Scheduler::new(
            CancellationToken::new(),
            receiver,
            repo.registry.backend_for_kind("etherpad")?,
            repo.clone(),
            PlatformInfo {
                name: "example".into(),
                match_regex: "example".into(),
                archive_root: "example".into(),
            },
        );
        scheduler.graph.store.set(Arc::downgrade(&graph)).unwrap();
        let path = scheduler.platform.archive_path(&child);
        repo.write_document(
            &path,
            crate::archive_repo::Frontmatter {
                url: child.clone(),
                title: None,
            },
            "body",
        )
        .await?;
        graph.update_document_links(&root, std::slice::from_ref(&child))?;
        scheduler
            .process_workload(Workload::Remove(child.clone()))
            .await?;
        assert!(
            archive.path().join(&path).exists(),
            "re-added link must survive"
        );
        graph.update_document_links(&root, &[])?;
        scheduler
            .process_workload(Workload::Remove(child.clone()))
            .await?;
        assert!(!archive.path().join(&path).exists());
        let remote_files = std::process::Command::new("git")
            .arg("-C")
            .arg(archive.remote())
            .args(["ls-tree", "-r", "--name-only", "main"])
            .output()?;
        assert!(remote_files.status.success());
        assert!(!String::from_utf8(remote_files.stdout)?.contains("child.md"));
        repo.write_document(
            &path,
            crate::archive_repo::Frontmatter {
                url: child.clone(),
                title: None,
            },
            "body",
        )
        .await?;
        scheduler.token.cancel();
        scheduler.process_workload(Workload::Remove(child)).await?;
        assert!(
            archive.path().join(path).exists(),
            "shutdown must preserve archives"
        );
        Ok(())
    }

    #[test]
    fn disabled_platform_has_no_scheduler() -> Result<()> {
        let config: PlatformsFile = toml::from_str(
            r#"
[[platforms]]
name = "disabled"
kind = "etherpad"
enabled = false
match = '^https://example\.invalid/p/[^/]+$'
archive_root = "disabled"
[platforms.scheduling]
root_interval_secs = 30
[[platforms]]
name = "default"
kind = "etherpad"
match = '^https://other\.invalid/p/[^/]+$'
archive_root = "default"
"#,
        )?;
        let mut configs = config.platforms.into_iter();
        let disabled = configs.next().ok_or_else(|| anyhow!("missing config"))?;
        assert!(!disabled.enabled);
        assert_eq!(disabled.scheduling.root_interval_secs, 30);
        assert!(
            configs
                .next()
                .ok_or_else(|| anyhow!("missing default config"))?
                .enabled
        );
        let root = tempfile::tempdir()?;
        let repo = Arc::new(ArchiveRepo {
            repo: tokio::sync::RwLock::new(crate::git_repo::GitRepo::new(root.path())?),
            registry: Arc::default(),
        });
        let supervisor = crate::supervisor::Supervisor::default();
        let platform = Platform::new(
            &supervisor.handle(),
            &repo,
            &repo.registry,
            disabled,
            Arc::default(),
        )?;
        assert!(platform.work_sender.is_none());
        platform.send_workload(Workload::Add(Url::parse("https://example.invalid/p/pad")?));
        Ok(())
    }

    #[test]
    fn document_policy_keeps_roots_and_recently_changed_depth_one_pads_fresh() -> Result<()> {
        let policy = SchedulingPolicy::default();
        policy.validate()?;
        let changed = std::time::UNIX_EPOCH;
        let interval = |age, depth| {
            policy
                .document_interval(changed, changed + Duration::from_secs(age), depth)
                .as_secs()
        };
        let day = 24 * 3600;
        assert_eq!(interval(365 * day, 0), 60);
        assert_eq!(interval(0, 1), 120);
        assert_eq!(interval(7 * day, 1), 120);
        assert!(interval(7 * day + 1, 1) > 120);
        assert_eq!(interval(0, 2), 300);
        assert_eq!(interval(day, 2), 7200);
        assert!(interval(day, 3) > interval(day, 2));
        assert_eq!(interval(365 * day, u32::MAX), 7 * day);
        assert_eq!(
            policy
                .document_interval(changed + Duration::from_secs(day), changed, 1)
                .as_secs(),
            120
        );
        // A newly observed change restores frequent checks, regardless of depth.
        assert_eq!(interval(0, u32::MAX), 300);
        Ok(())
    }

    #[test]
    fn scheduling_configuration_defaults_overrides_and_validation() -> Result<()> {
        let policy: SchedulingPolicy = toml::from_str("root_interval_secs = 30")?;
        policy.validate()?;
        assert_eq!(policy.root_interval_secs, 30);
        assert_eq!(policy.depth_one_active_window_secs, 604800);
        for invalid in [
            "age_divisor = 0",
            "depth_cap = 0",
            "platform_gap_secs = 0",
            "max_interval_secs = 1",
            "max_platform_backoff_secs = 1",
        ] {
            let policy: SchedulingPolicy = toml::from_str(invalid)?;
            assert!(policy.validate().is_err(), "{invalid}");
        }
        assert!(toml::from_str::<SchedulingPolicy>("root_interva_secs = 30").is_err());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn first_fetch_is_prompt_and_new_root_links_shorten_deadlines() -> Result<()> {
        let root_dir = tempfile::tempdir()?;
        let repo = Arc::new(ArchiveRepo {
            repo: tokio::sync::RwLock::new(crate::git_repo::GitRepo::new(root_dir.path())?),
            registry: Arc::default(),
        });
        let (_, receiver) = mpsc::unbounded_channel();
        let mut scheduler = Scheduler::new(
            CancellationToken::new(),
            receiver,
            repo.registry.backend_for_kind("etherpad")?,
            repo,
            PlatformInfo {
                name: "example".into(),
                match_regex: "example".into(),
                archive_root: "example".into(),
            },
        );
        let root = Url::parse("https://example.invalid/root")?;
        let depth_one_pad = Url::parse("https://example.invalid/depth-one")?;
        let pad = Url::parse("https://example.invalid/pad")?;
        let graph = LinkStore::new(std::slice::from_ref(&root), |_| {}, |_| {});
        graph.update_document_links(&root, std::slice::from_ref(&depth_one_pad))?;
        graph.update_document_links(&depth_one_pad, std::slice::from_ref(&pad))?;
        scheduler.graph.store.set(Arc::downgrade(&graph)).unwrap();
        let started = time::Instant::now();
        scheduler.heap.push(FetchJob {
            url: pad.clone(),
            scheduled_time: started + Duration::from_secs(1),
            interval: POLL_INTERVAL,
            last_change: SystemTime::now() - Duration::from_secs(86400),
            last_check: started,
            checked_at: SystemTime::now(),
            initial_fetch: true,
        });
        let mut job = scheduler.next_job().await?.unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        job.last_check = time::Instant::now();
        job.reschedule(2, &scheduler.backoff.policy)?;
        assert!(job.interval > Duration::from_secs(120));
        scheduler.heap.push(job);
        // A new direct root link promotes this pad into the recently changed depth-one tier.
        graph.update_document_links(&root, &[depth_one_pad, pad.clone()])?;
        let checked = time::Instant::now();
        let job = scheduler.next_job().await?.unwrap();
        assert_eq!(job.url, pad);
        assert_eq!(checked.elapsed(), Duration::from_secs(120));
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

        backoff.policy.platform_gap_secs = 9;
        backoff.policy.max_platform_backoff_secs = 12;
        backoff.record(Some(FailureScope::Platform));
        assert_eq!(backoff.remaining(), Duration::from_secs(12));
        backoff.record(None);
        assert_eq!(backoff.remaining(), Duration::from_secs(9));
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
                last_change: SystemTime::now(),
                last_check: time::Instant::now(),
                checked_at: SystemTime::now(),
                initial_fetch: false,
            });
        }
        scheduler.backoff.record(Some(FailureScope::Platform));
        scheduler.backoff.record(Some(FailureScope::Platform));
        sender.send(Workload::Remove(removed))?;
        let started = time::Instant::now();
        let job = scheduler
            .next_job()
            .await?
            .ok_or_else(|| anyhow!("missing job"))?;
        assert_eq!(job.url, remaining);
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        assert!(scheduler.heap.is_empty());

        sender.send(Workload::Add(Url::parse("https://example.invalid/new")?))?;
        token.cancel();
        assert!(scheduler.next_job().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn scheduling_git_error_fails_supervision() -> Result<()> {
        let root = tempfile::tempdir()?;
        // An existing directory without Git metadata makes last_change fail.
        let repo = Arc::new(ArchiveRepo {
            repo: tokio::sync::RwLock::new(crate::git_repo::GitRepo::new(root.path())?),
            registry: Arc::default(),
        });
        let supervisor = crate::supervisor::Supervisor::default();
        let (sender, receiver) = mpsc::unbounded_channel();
        let scheduler = Scheduler::new(
            supervisor.handle().token().clone(),
            receiver,
            repo.registry.backend_for_kind("etherpad")?,
            repo,
            PlatformInfo {
                name: "example".into(),
                match_regex: "example".into(),
                archive_root: "example".into(),
            },
        );
        sender.send(Workload::Add(Url::parse("https://example.invalid/pad")?))?;
        scheduler.graph.ready.cancel();
        supervisor.handle().spawn(scheduler.run())?;
        let error = supervisor.run().await.expect_err("scheduling must fail");
        assert!(format!("{error:#}").contains("git log"));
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
