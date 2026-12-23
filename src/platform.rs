use crate::archive_repo::ArchiveRepo;
use crate::backends::{AnyPadBackend, BackendRegistry, FailureScope, PadBackend, failure_scope};
use crate::link_store::{GraphChanges, LinkStore};
use crate::supervisor::SupervisorHandle;
use anyhow::{Result, anyhow};
use futures::future::pending;
use regex::RegexSet;
use serde::Deserialize;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;
use tokio::{select, time};
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformSettings {
    pub name: String,
    #[serde(rename = "match")]
    pub match_regex: Option<String>,
    pub domain: Option<String>,
    pub archive_root: String,
    #[serde(default)]
    pub canonical_replacement: Option<String>,
    #[serde(default)]
    pub naming: Option<crate::url_mapping::Rewrite>,
}

#[derive(Debug, Clone)]
pub struct PlatformInfo {
    pub name: String,
    pub(crate) archive_root: String,
    mapping: crate::url_mapping::Mapping,
}

impl PlatformSettings {
    fn compile(self, backend: &AnyPadBackend) -> Result<PlatformInfo> {
        let selector = match (self.match_regex, self.domain) {
            (Some(pattern), None) => {
                anyhow::ensure!(
                    !pattern.trim().is_empty(),
                    "platform {} has an empty match regex",
                    self.name
                );
                pattern
            }
            (None, Some(domain)) => backend.domain_regex(&domain)?,
            _ => anyhow::bail!(
                "platform {} requires exactly one of domain or match",
                self.name
            ),
        };
        let mapping = crate::url_mapping::Mapping::new(
            &selector,
            self.canonical_replacement.as_deref(),
            self.naming.as_ref(),
            backend.mapping_defaults(),
        )?;
        Ok(PlatformInfo {
            name: self.name,
            archive_root: self.archive_root,
            mapping,
        })
    }
}

impl PlatformInfo {
    pub fn canonicalize(&self, url: &Url) -> Result<Url> {
        self.mapping.canonicalize(url)
    }
    pub fn archive_path(&self, canonical: &Url) -> Result<PathBuf> {
        self.mapping.archive_path(&self.archive_root, canonical)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    #[serde(default)]
    pub scheduling: SchedulingPolicy,
    pub kind: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(flatten)]
    pub info: PlatformSettings,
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
    depth: u32,
    scheduled_time: time::Instant,
    interval: Duration,
    last_change: SystemTime,
    last_check: time::Instant,
    checked_at: SystemTime,
    initial_fetch: bool,
}
impl FetchJob {
    fn reschedule(&mut self, policy: &SchedulingPolicy) -> Result<()> {
        self.initial_fetch = false;
        self.interval = policy.document_interval(self.last_change, self.checked_at, self.depth);
        self.scheduled_time = self
            .last_check
            .checked_add(self.interval)
            .ok_or_else(|| anyhow!("document schedule exceeds clock range"))?;
        Ok(())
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
    jobs: HashMap<Url, FetchJob>,
    deadlines: BTreeSet<(time::Instant, Url)>,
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
        Self {
            token,
            jobs: HashMap::new(),
            deadlines: BTreeSet::new(),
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
                    .last_change(self.platform.archive_path(&job.url)?)
                    .await?
                    .unwrap_or_else(SystemTime::now);
            }
            job.reschedule(&self.backoff.policy)?;
            log::debug!(
                "Rescheduled {} after {:?} at depth {} ({outcome:?})",
                job.url,
                job.interval,
                job.depth
            );
            // next_job applies queued changes to this job before choosing a deadline.
            self.queue(job);
        }
        Ok(())
    }
    async fn fetch(&mut self, job: &FetchJob) -> Result<Option<FetchOutcome>> {
        log::debug!("Run job: {:?}", job);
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
                let path = self.platform.archive_path(&job.url)?;
                let written = match self.repo.write_document(path, frontmatter, &content).await {
                    Ok(written) => written,
                    Err(error) if error.is::<crate::archive_repo::ArchivePathCollision>() => {
                        log::error!("Archive write skipped for {}: {error:#}", job.url);
                        return Ok(Some(FetchOutcome::DocumentFailure));
                    }
                    Err(error) => return Err(error),
                };
                if let Some(graph) = self.graph.store.get().and_then(Weak::upgrade)
                    && let Err(error) =
                        links.and_then(|links| graph.update_document_links(&job.url, &links))
                {
                    log::warn!("Graph update failed for {}: {error:#}", job.url);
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

    fn queue(&mut self, job: FetchJob) {
        self.deadlines.insert((job.scheduled_time, job.url.clone()));
        self.jobs.insert(job.url.clone(), job);
    }

    fn unschedule(&mut self, url: Url) -> Option<FetchJob> {
        let job = self.jobs.remove(&url)?;
        self.deadlines.remove(&(job.scheduled_time, url));
        Some(job)
    }

    async fn process_workload(&mut self, workload: Workload) -> Result<()> {
        let archive_path = |url: &Url| match self.platform.archive_path(url) {
            Ok(path) => Some(path),
            Err(error) => {
                log::warn!("Skipping {url}: cannot map archive path: {error:#}");
                None
            }
        };
        match workload {
            Workload::Add(url, depth) => {
                let Some(path) = archive_path(&url) else {
                    return Ok(());
                };
                if self.jobs.contains_key(&url) {
                    return Ok(());
                }
                let scheduled_time = time::Instant::now()
                    .checked_add(Duration::from_secs(1))
                    .ok_or_else(|| anyhow!("Unable to schedule {url}: clock range exceeded"))?;
                let last_change = self
                    .repo
                    .repo
                    .read()
                    .await
                    .last_change(path)
                    .await?
                    .unwrap_or(self.started_at);
                self.queue(FetchJob {
                    url,
                    depth,
                    scheduled_time,
                    interval: POLL_INTERVAL,
                    last_change,
                    last_check: time::Instant::now(),
                    checked_at: SystemTime::now(),
                    initial_fetch: true,
                });
            }
            Workload::DepthChanged(url, depth) => {
                if let Some(mut job) = self.unschedule(url) {
                    job.depth = depth;
                    if !job.initial_fetch {
                        job.reschedule(&self.backoff.policy)?;
                        log::debug!(
                            "Rescheduled {} after {:?} at depth {depth}",
                            job.url,
                            job.interval
                        );
                    }
                    self.queue(job);
                }
            }
            Workload::Remove(url) => {
                let Some(path) = archive_path(&url) else {
                    return Ok(());
                };
                if self.token.is_cancelled() {
                    return Ok(());
                }
                // A later Add starts a fresh job even if deletion is no longer safe.
                self.unschedule(url.clone());
                // A queued removal may predate a new incoming link. A dropped
                // graph (including shutdown) is not evidence of unreachability.
                if let Some(graph) = self.graph.store.get().and_then(Weak::upgrade)
                    && graph.depth(&url)?.is_none()
                {
                    self.repo.delete_document(&path, &url).await?;
                }
            }
        }
        Ok(())
    }
    async fn next_job(&mut self) -> Result<Option<FetchJob>> {
        loop {
            let next_job = async {
                let Some((deadline, url)) = self.deadlines.first() else {
                    return pending().await;
                };
                let wait = deadline.saturating_duration_since(time::Instant::now());
                time::sleep(wait.max(self.backoff.remaining())).await;
                url.clone()
            };
            select! {
                biased;
                _ = self.token.cancelled() => return Ok(None),
                Some(workload) = self.work_receiver.recv() => {
                    self.process_workload(workload).await?;
                },
                url = next_job => return Ok(self.unschedule(url)),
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
        let info = config.info.compile(&backend)?;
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Workload {
    Add(Url, u32),
    DepthChanged(Url, u32),
    Remove(Url),
}
impl Workload {
    pub fn url(&self) -> &Url {
        match self {
            Self::Add(url, _) | Self::DepthChanged(url, _) | Self::Remove(url) => url,
        }
    }
}

#[derive(Debug)]
pub struct Platforms {
    platforms: Arc<[Platform]>,
    regexes: RegexSet,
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
        let regexes = RegexSet::new(
            platforms
                .iter()
                .map(|platform| platform.info.mapping.selector()),
        )?;
        Ok(Arc::new(Self {
            platforms,
            regexes,
            graph,
        }))
    }
    pub(crate) fn unmatched_report(&self, graph: &LinkStore) -> Result<String> {
        use std::collections::BTreeMap;
        let mut hosts = BTreeMap::<String, Vec<Url>>::new();
        for url in graph.depths()?.keys() {
            if !self.regexes.is_match(url.as_str()) {
                let host = url.host_str().unwrap_or("No host").to_owned();
                hosts.entry(host).or_default().push(url.clone());
            }
        }
        let mut report = String::new();
        for (host, mut urls) in hosts {
            urls.sort();
            report.push_str(&format!("\n## {host} ({})\n\n", urls.len()));
            for url in urls {
                report.push_str(&format!("- <{url}>\n"));
            }
        }
        Ok(report)
    }

    fn matching_platforms(&self, url: &Url) -> Result<Vec<&Platform>> {
        self.regexes
            .matches(url.as_str())
            .iter()
            .map(|idx| {
                self.platforms
                    .get(idx)
                    .ok_or_else(|| anyhow!("Failed to find Platform for matched regex"))
            })
            .collect()
    }

    pub fn platform_for_url(&self, url: &Url) -> Result<Option<&Platform>> {
        Ok(match self.matching_platforms(url)?.as_slice() {
            [platform] => Some(*platform),
            _ => None,
        })
    }

    // Report failed matches at dispatch, after canonicalization and graph loading.
    fn dispatch(&self, workload: Workload) -> Result<()> {
        let url = workload.url();
        match self.matching_platforms(url)?.as_slice() {
            [] => {
                if matches!(workload, Workload::Add(_, 0)) {
                    log::warn!("Configured root {url} matches no platform");
                } else {
                    log::debug!("URL {url} matches no platform");
                }
            }
            [platform] => {
                if platform.enabled {
                    match &workload {
                        Workload::Add(url, depth) => log::debug!("Add: {url} at depth {depth}"),
                        Workload::DepthChanged(url, depth) => {
                            log::debug!("Depth changed: {url} to {depth}")
                        }
                        Workload::Remove(url) => log::debug!("Remove: {url}"),
                    }
                    platform.send_workload(workload);
                }
            }
            _ if matches!(workload, Workload::DepthChanged(..)) => {}
            platforms => {
                let names: Vec<_> = platforms.iter().map(|p| &p.info.name).collect();
                log::warn!("URL {url} matches multiple platforms: {names:?}");
            }
        }
        Ok(())
    }

    pub fn canonicalize(&self, url: &Url) -> Result<Url> {
        match self.platform_for_url(url)? {
            Some(platform) => {
                let canonical = platform.info.canonicalize(url)?;
                let owners = self.matching_platforms(&canonical)?;
                anyhow::ensure!(
                    matches!(owners.as_slice(), [owner] if std::ptr::eq(*owner, platform)),
                    "canonical URL changed platform: {canonical} matches {:?}",
                    owners.iter().map(|p| &p.info.name).collect::<Vec<_>>()
                );
                Ok(canonical)
            }
            None => Ok(url.clone()),
        }
    }
    pub(crate) fn canonical_links(&self, source: &Url, urls: &[Url]) -> HashSet<Url> {
        urls.iter()
            .filter_map(|url| match self.canonicalize(url) {
                Ok(canonical) => Some(canonical),
                Err(error) => {
                    log::warn!("Skipping outgoing link {url} from {source}: {error:#}");
                    None
                }
            })
            .collect()
    }

    pub(crate) fn publish(&self, changes: GraphChanges) -> Result<()> {
        for (url, depth) in changes.added {
            self.dispatch(Workload::Add(url, depth))?;
        }
        for (url, depth) in changes.depth_changed {
            self.dispatch(Workload::DepthChanged(url, depth))?;
        }
        for url in changes.removed {
            self.dispatch(Workload::Remove(url))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn configured_platform(fields: &str) -> Result<PlatformInfo> {
        let config: PlatformConfig = toml::from_str(&format!(
            "name = 'example'\nkind = 'etherpad'\narchive_root = 'archive'\n{fields}"
        ))?;
        test_platform(config.info)
    }

    #[test]
    fn etherpad_domain_matches_explicit_selector() -> Result<()> {
        let explicit = r"match = '^(?P<origin>https?://example\.invalid)/(?P<pad>p/[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?$'";
        let custom = r"[naming]
regex = '^https?://[^/]+/p/(?P<pad>[^/?#]+)$'
replacement = '${pad}.md'";
        for (naming, path) in [("", "archive/p/Test.md"), (custom, "archive/Test.md")] {
            let short = configured_platform(&format!("domain = 'Example.invalid'\n{naming}"))?;
            let long = configured_platform(&format!("{explicit}\n{naming}"))?;
            for platform in [short, long] {
                let selector = RegexSet::new([platform.mapping.selector()])?;
                for (scheme, port) in [("http", 80), ("https", 443)] {
                    let expected = Url::parse(&format!("{scheme}://example.invalid/p/Test"))?;
                    for suffix in ["", "?edit#here", "#here", "/export/etherpad?x"] {
                        let url = Url::parse(&format!(
                            "{scheme}://example.invalid:{port}/p/Test{suffix}"
                        ))?;
                        assert!(selector.is_match(url.as_str()));
                        let canonical = platform.canonicalize(&url)?;
                        assert_eq!(canonical, expected);
                        assert_eq!(platform.archive_path(&canonical)?, PathBuf::from(path));
                    }
                }
                for url in [
                    "https://sub.example.invalid/p/Test",
                    "https://exampleXinvalid/p/Test",
                    "https://example.invalid.other/p/Test",
                    "https://example.invalid:8443/p/Test",
                    "ftp://example.invalid/p/Test",
                    "https://example.invalid/p/",
                    "https://example.invalid/p/Test/",
                    "https://example.invalid/p/Test/export/txt",
                ] {
                    assert!(!selector.is_match(Url::parse(url)?.as_str()), "{url}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_platform_selectors() {
        for (fields, reason) in [
            ("", "exactly one"),
            ("domain = 'example.invalid'\nmatch = '.*'", "exactly one"),
            ("match = '['", "invalid platform match regex"),
            ("match = ''", "empty match regex"),
        ] {
            assert!(
                configured_platform(fields)
                    .unwrap_err()
                    .to_string()
                    .contains(reason)
            );
        }
        for domain in [
            "",
            "https://host",
            "host:80",
            "host/path",
            "*.invalid",
            "a..b",
            "-bad",
            "a b",
            "127.0.0.1",
        ] {
            let error = configured_platform(&format!("domain = '{domain}'")).unwrap_err();
            assert!(
                error.to_string().contains("invalid Etherpad domain"),
                "{domain}"
            );
        }
    }

    fn test_platform(settings: PlatformSettings) -> Result<PlatformInfo> {
        settings.compile(
            BackendRegistry::default()
                .backend_for_kind("etherpad")?
                .as_ref(),
        )
    }

    fn example_platform() -> Result<PlatformInfo> {
        test_platform(PlatformSettings {
            name: "example".into(),
            match_regex: Some(r"^https://example\.invalid/.*$".into()),
            domain: None,
            archive_root: "example".into(),
            canonical_replacement: Some("$0".into()),
            naming: None,
        })
    }

    fn test_platforms() -> Result<(Arc<Platforms>, mpsc::UnboundedReceiver<Workload>)> {
        let (sender, receiver) = mpsc::unbounded_channel();
        let info = example_platform()?;
        let platforms = Arc::new(Platforms {
            regexes: RegexSet::new([info.mapping.selector()])?,
            platforms: [Platform {
                backend: BackendRegistry::default().backend_for_kind("etherpad")?,
                info,
                enabled: true,
                work_sender: Some(sender),
            }]
            .into(),
            graph: Arc::default(),
        });
        Ok((platforms, receiver))
    }

    fn test_scheduler(repo: Arc<ArchiveRepo>) -> Result<(Scheduler, Arc<Platforms>)> {
        let (platforms, receiver) = test_platforms()?;
        let mut scheduler = Scheduler::new(
            CancellationToken::new(),
            receiver,
            platforms[0].backend.clone(),
            repo,
            platforms[0].info.clone(),
        );
        scheduler.graph = platforms.graph.clone();
        Ok((scheduler, platforms))
    }

    #[test]
    fn graph_publishes_completed_membership_and_depth_changes_in_order() -> Result<()> {
        use futures::FutureExt;
        let (platforms, mut work) = test_platforms()?;
        let root = Url::parse("https://example.invalid/root")?;
        let a = root.join("a")?;
        let b = root.join("b")?;
        let orphan = root.join("orphan")?;
        let store = LinkStore::new(
            [root.clone()].into(),
            [
                (root.clone(), [b.clone(), a.clone()].into()),
                (a.clone(), [b.clone()].into()),
                (orphan.clone(), [orphan.clone()].into()),
            ]
            .into(),
            platforms,
        )?;
        for (url, depth) in [(&a, 1), (&b, 1), (&root, 0)] {
            assert_eq!(work.try_recv()?, Workload::Add(url.clone(), depth));
        }
        assert_eq!(work.try_recv()?, Workload::Remove(orphan.clone()));

        store.update_document_links(&root, &[a.clone(), b.clone(), a.clone()])?;
        assert!(work.is_empty());
        store.update_document_links(&root, std::slice::from_ref(&a))?;
        assert_eq!(work.try_recv()?, Workload::DepthChanged(b.clone(), 2));
        assert!(work.is_empty());
        assert!(store.report_dirty.notified().now_or_never().is_none());

        store.update_document_links(&root, std::slice::from_ref(&orphan))?;
        assert_eq!(work.try_recv()?, Workload::Add(orphan, 1));
        assert_eq!(work.try_recv()?, Workload::Remove(a));
        assert_eq!(work.try_recv()?, Workload::Remove(b));
        assert!(store.report_dirty.notified().now_or_never().is_some());
        drop(store);
        assert!(work.is_empty(), "shutdown must not publish removals");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn removals_recheck_reachability_and_preserve_shutdown_archives() -> Result<()> {
        let archive = crate::archive_repo::tests::TestArchiveRepo::new().await?;
        let repo = Arc::new(ArchiveRepo::new(archive.path()).await?);
        let root = Url::parse("https://other.invalid/root")?;
        let via = root.join("via")?;
        let child = Url::parse("https://example.invalid/child")?;
        let (mut scheduler, platforms) = test_scheduler(repo.clone())?;
        let graph = LinkStore::new(
            [root.clone()].into(),
            [
                (root.clone(), [via.clone()].into()),
                (via, [child.clone()].into()),
            ]
            .into(),
            platforms,
        )?;
        let path = scheduler.platform.archive_path(&child)?;
        repo.write_document(
            &path,
            crate::archive_repo::Frontmatter {
                url: child.clone(),
                title: None,
            },
            "body",
        )
        .await?;
        // A query prevents the default naming rule from matching. The next job still runs.
        let invalid = Url::parse("https://example.invalid/child?edit")?;
        scheduler
            .process_workload(Workload::Add(invalid, 1))
            .await?;
        assert!(scheduler.jobs.is_empty());
        let mut job = scheduler.next_job().await?.unwrap();
        assert_eq!(job.depth, 2);
        job.reschedule(&scheduler.backoff.policy)?;
        scheduler.queue(job);

        let readded = time::Instant::now();
        graph.update_document_links(&root, &[])?;
        graph.update_document_links(&root, std::slice::from_ref(&child))?;
        let job = scheduler.next_job().await?.unwrap();
        assert!(
            archive.path().join(&path).exists(),
            "re-added link must survive"
        );
        assert_eq!(job.depth, 1);
        assert_eq!(readded.elapsed(), Duration::from_secs(1));
        assert!(scheduler.deadlines.is_empty());
        graph.update_document_links(&root, &[])?;
        let removal = scheduler.work_receiver.try_recv()?;
        scheduler.process_workload(removal).await?;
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
canonical_replacement = "$0"
enabled = false
match = '^https://example\.invalid/p/[^/]+$'
archive_root = "disabled"
[platforms.scheduling]
root_interval_secs = 30
[[platforms]]
name = "default"
kind = "etherpad"
canonical_replacement = "$0"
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
        platform.send_workload(Workload::Add(
            Url::parse("https://example.invalid/p/pad")?,
            0,
        ));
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
    async fn depth_changes_keep_first_fetch_prompt_and_adjust_only_from_last_check() -> Result<()> {
        let archive = crate::archive_repo::tests::TestArchiveRepo::new().await?;
        let repo = Arc::new(ArchiveRepo::new(archive.path()).await?);
        let (mut scheduler, platforms) = test_scheduler(repo)?;
        let root = Url::parse("https://other.invalid/root")?;
        let via = root.join("via")?;
        let pad = Url::parse("https://example.invalid/pad")?;
        let graph = LinkStore::new(
            [root.clone()].into(),
            [
                (root.clone(), [pad.clone(), via.clone()].into()),
                (via.clone(), [pad.clone()].into()),
            ]
            .into(),
            platforms,
        )?;
        let started = time::Instant::now();
        graph.update_document_links(&root, std::slice::from_ref(&via))?;
        let mut job = scheduler.next_job().await?.unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert_eq!(job.depth, 2);

        // A shorter path must wake an already waiting scheduler without an Add.
        let checked = time::Instant::now();
        job.last_check = checked;
        job.reschedule(&scheduler.backoff.policy)?;
        scheduler.queue(job);
        scheduler.backoff.record(Some(FailureScope::Platform));
        let promote = async {
            time::sleep(Duration::from_secs(5)).await;
            graph.update_document_links(&root, &[via.clone(), pad.clone()])
        };
        let (job, update) = tokio::join!(scheduler.next_job(), promote);
        update?;
        let mut job = job?.unwrap();
        assert_eq!(job.url, pad);
        assert_eq!(checked.elapsed(), Duration::from_secs(120));

        // A change queued while the job is in flight must survive its reinsertion.
        graph.update_document_links(&root, &[via])?;
        let checked = time::Instant::now();
        job.last_check = checked;
        job.reschedule(&scheduler.backoff.policy)?;
        scheduler.queue(job);
        time::advance(Duration::from_secs(120)).await;
        let job = scheduler.next_job().await?.unwrap();
        assert_eq!(job.depth, 2);
        assert_eq!(checked.elapsed(), Duration::from_secs(300));
        assert!(scheduler.deadlines.is_empty());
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
            example_platform()?,
        );
        let removed = Url::parse("https://example.invalid/removed")?;
        let remaining = Url::parse("https://example.invalid/remaining")?;
        for url in [&removed, &remaining] {
            scheduler.queue(FetchJob {
                depth: 1,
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
        assert!(scheduler.jobs.is_empty());

        sender.send(Workload::Add(Url::parse("https://example.invalid/new")?, 0))?;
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
            example_platform()?,
        );
        sender.send(Workload::Add(Url::parse("https://example.invalid/pad")?, 0))?;
        scheduler.graph.ready.cancel();
        supervisor.handle().spawn(scheduler.run())?;
        let error = supervisor.run().await.expect_err("scheduling must fail");
        assert!(format!("{error:#}").contains("git log"));
        Ok(())
    }
}
