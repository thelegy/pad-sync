use crate::config::{PlatformRuntime, RootConfig, WorkspaceConfig};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use url::Url;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ArchiveState {
    pub documents: Vec<DocumentState>,
    pub domains: Vec<DomainState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocumentState {
    pub url: Url,
    pub platform: String,
    pub archive_path: String,
    pub title: Option<String>,
    pub links: Vec<Url>,
    pub is_root: bool,
    pub last_attempt_unix: Option<u64>,
    pub last_success_unix: Option<u64>,
    pub consecutive_successes: u32,
    pub consecutive_failures: u32,
    pub next_check_unix: u64,
    pub poll_interval_secs: u64,
    pub domain_gap_secs: u64,
    pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DomainState {
    pub domain: String,
    pub next_allowed_unix: u64,
    pub failure_count: u32,
}

#[derive(Debug, Clone)]
pub struct DocumentNode {
    pub url: Url,
    pub platform: String,
    pub archive_path: String,
    pub title: Option<String>,
    pub markdown: Option<String>,
    pub links: Vec<Url>,
    pub is_root: bool,
    pub last_attempt_unix: Option<u64>,
    pub last_success_unix: Option<u64>,
    pub consecutive_successes: u32,
    pub consecutive_failures: u32,
    pub next_check_unix: u64,
    pub poll_interval_secs: u64,
    pub domain_gap_secs: u64,
    pub max_backoff_secs: u64,
}

#[derive(Debug, Clone, Default)]
pub struct GraphStore {
    pub documents: HashMap<Url, DocumentNode>,
    pub domains: HashMap<String, DomainState>,
}

impl GraphStore {
    pub fn seed_from_workspace(
        mut self,
        workspace: &WorkspaceConfig,
        archive_root: &std::path::Path,
        state: ArchiveState,
        scanned_documents: Vec<crate::git_store::ArchivedDocument>,
        now: u64,
    ) -> Result<Self> {
        for domain in state.domains {
            self.domains.insert(domain.domain.clone(), domain);
        }

        let mut seeded = HashSet::new();
        for doc in scanned_documents {
            seeded.insert(doc.url.clone());
            self.upsert_from_scanned(workspace, archive_root, doc, now)?;
        }

        for root in &workspace.roots {
            if !root.enabled {
                continue;
            }
            let url = Url::parse(&root.url)?;
            self.seed_root(workspace, archive_root, url, root, now)?;
        }

        for doc in state.documents {
            if let Some(node) = self.documents.get_mut(&doc.url) {
                node.platform = doc.platform;
                node.archive_path = doc.archive_path;
                node.title = doc.title;
                node.links = doc.links;
                node.is_root = doc.is_root;
                node.last_attempt_unix = doc.last_attempt_unix;
                node.last_success_unix = doc.last_success_unix;
                node.consecutive_successes = doc.consecutive_successes;
                node.consecutive_failures = doc.consecutive_failures;
                node.next_check_unix = doc.next_check_unix;
                node.poll_interval_secs = doc.poll_interval_secs;
                node.domain_gap_secs = doc.domain_gap_secs;
                node.max_backoff_secs = doc.max_backoff_secs;
            } else if !seeded.contains(&doc.url) {
                self.documents.insert(
                    doc.url.clone(),
                    DocumentNode {
                        url: doc.url,
                        platform: doc.platform,
                        archive_path: doc.archive_path,
                        title: doc.title,
                        markdown: None,
                        links: doc.links,
                        is_root: doc.is_root,
                        last_attempt_unix: doc.last_attempt_unix,
                        last_success_unix: doc.last_success_unix,
                        consecutive_successes: doc.consecutive_successes,
                        consecutive_failures: doc.consecutive_failures,
                        next_check_unix: doc.next_check_unix,
                        poll_interval_secs: doc.poll_interval_secs,
                        domain_gap_secs: doc.domain_gap_secs,
                        max_backoff_secs: doc.max_backoff_secs,
                    },
                );
            }
        }

        Ok(self)
    }

    fn seed_root(
        &mut self,
        workspace: &WorkspaceConfig,
        archive_root: &std::path::Path,
        url: Url,
        root: &RootConfig,
        now: u64,
    ) -> Result<()> {
        let platform = workspace
            .platform_by_name(&root.platform)
            .ok_or_else(|| anyhow::anyhow!("unknown platform: {}", root.platform))?;
        self.upsert_placeholder(url, platform, archive_root, true, now)?;
        Ok(())
    }

    fn upsert_from_scanned(
        &mut self,
        workspace: &WorkspaceConfig,
        archive_root: &std::path::Path,
        doc: crate::git_store::ArchivedDocument,
        now: u64,
    ) -> Result<()> {
        let platform = workspace.platform_for_url(&doc.url).ok_or_else(|| {
            anyhow::anyhow!("scanned document does not match any platform: {}", doc.url)
        })?;
        let node = self.upsert_placeholder(doc.url.clone(), platform, archive_root, false, now)?;
        node.title = doc.title;
        node.markdown = Some(doc.markdown);
        node.links = doc.links;
        Ok(())
    }

    pub fn upsert_placeholder(
        &mut self,
        url: Url,
        platform: &PlatformRuntime,
        archive_root: &std::path::Path,
        is_root: bool,
        now: u64,
    ) -> Result<&mut DocumentNode> {
        let archive_path = archive_path_for_url(archive_root, &platform.config.archive_root, &url)?;
        let poll_interval_secs = platform.config.poll_interval_secs;
        let domain_gap_secs = platform.config.domain_gap_secs;
        let max_backoff_secs = platform.config.max_backoff_secs;
        let node = self
            .documents
            .entry(url.clone())
            .or_insert_with(|| DocumentNode {
                url: url.clone(),
                platform: platform.config.name.clone(),
                archive_path: archive_path.clone(),
                title: None,
                markdown: None,
                links: Vec::new(),
                is_root,
                last_attempt_unix: None,
                last_success_unix: None,
                consecutive_successes: 0,
                consecutive_failures: 0,
                next_check_unix: now,
                poll_interval_secs,
                domain_gap_secs,
                max_backoff_secs,
            });
        node.platform = platform.config.name.clone();
        node.archive_path = archive_path;
        node.is_root |= is_root;
        node.poll_interval_secs = poll_interval_secs;
        node.domain_gap_secs = domain_gap_secs;
        node.max_backoff_secs = max_backoff_secs;
        Ok(node)
    }

    pub fn record_success(
        &mut self,
        workspace: &WorkspaceConfig,
        archive_root: &std::path::Path,
        url: &Url,
        title: Option<String>,
        markdown: String,
        links: Vec<Url>,
        now: u64,
    ) -> Result<Vec<Url>> {
        let platform = workspace
            .platform_for_url(url)
            .ok_or_else(|| anyhow::anyhow!("document does not match any platform: {}", url))?;
        let node = self.upsert_placeholder(url.clone(), platform, archive_root, false, now)?;
        node.title = title;
        node.markdown = Some(markdown);
        node.links = links.clone();
        node.last_attempt_unix = Some(now);
        node.last_success_unix = Some(now);
        node.consecutive_successes = node.consecutive_successes.saturating_add(1);
        node.consecutive_failures = 0;
        node.next_check_unix = now.saturating_add(success_delay(node));

        let domain = domain_key(url);
        self.domains.insert(
            domain.clone(),
            DomainState {
                domain,
                next_allowed_unix: now.saturating_add(platform.config.domain_gap_secs),
                failure_count: 0,
            },
        );

        let mut discovered = Vec::new();
        for link in links {
            if self.documents.contains_key(&link) {
                continue;
            }
            if let Some(link_platform) = workspace.platform_for_url(&link) {
                self.upsert_placeholder(link.clone(), link_platform, archive_root, false, now)?;
                discovered.push(link);
            }
        }

        Ok(discovered)
    }

    pub fn record_failure(
        &mut self,
        workspace: &WorkspaceConfig,
        url: &Url,
        now: u64,
    ) -> Result<()> {
        let platform = workspace
            .platform_for_url(url)
            .ok_or_else(|| anyhow::anyhow!("document does not match any platform: {}", url))?;
        if let Some(node) = self.documents.get_mut(url) {
            node.last_attempt_unix = Some(now);
            node.consecutive_failures = node.consecutive_failures.saturating_add(1);
            node.consecutive_successes = 0;
            node.next_check_unix = now.saturating_add(failure_delay(node));
            let domain = domain_key(url);
            let entry = self
                .domains
                .entry(domain.clone())
                .or_insert_with(|| DomainState {
                    domain,
                    next_allowed_unix: now,
                    failure_count: 0,
                });
            entry.failure_count = entry.failure_count.saturating_add(1);
            let backoff = 1u64 << (entry.failure_count.min(10) as u32);
            entry.next_allowed_unix =
                now.saturating_add(platform.config.domain_gap_secs.saturating_mul(backoff));
        }
        Ok(())
    }

    pub fn select_batch(&self, now: u64, max_parallel: usize) -> Vec<Url> {
        let mut candidates: Vec<_> = self
            .documents
            .values()
            .filter(|node| node.next_check_unix <= now)
            .collect();
        candidates.sort_by_key(|node| (node.next_check_unix, node.url.to_string()));

        let mut selected = Vec::new();
        let mut selected_domains = HashSet::new();
        for node in candidates {
            let domain = domain_key(&node.url);
            if selected_domains.contains(&domain) {
                continue;
            }
            if let Some(domain_state) = self.domains.get(&domain) {
                if domain_state.next_allowed_unix > now {
                    continue;
                }
            }
            selected_domains.insert(domain);
            selected.push(node.url.clone());
            if selected.len() >= max_parallel {
                break;
            }
        }
        selected
    }

    pub fn next_wakeup_unix(&self, now: u64) -> Option<u64> {
        let next_document = self
            .documents
            .values()
            .map(|node| node.next_check_unix)
            .min();
        let next_domain = self
            .domains
            .values()
            .map(|domain| domain.next_allowed_unix)
            .min();
        [next_document, next_domain]
            .into_iter()
            .flatten()
            .filter(|instant| *instant > now)
            .min()
    }

    pub fn prune_unreachable(&mut self) -> Vec<Url> {
        let reachable = self.reachable_urls();
        let to_remove: Vec<Url> = self
            .documents
            .keys()
            .filter(|url| !reachable.contains(*url))
            .cloned()
            .collect();

        for url in &to_remove {
            if let Some(node) = self.documents.get(url) {
                if node.is_root {
                    continue;
                }
            }
            self.documents.remove(url);
        }

        to_remove
    }

    pub fn reachable_urls(&self) -> HashSet<Url> {
        let mut reachable = HashSet::new();
        let mut queue = VecDeque::new();

        for node in self.documents.values().filter(|node| node.is_root) {
            queue.push_back(node.url.clone());
        }

        while let Some(url) = queue.pop_front() {
            if !reachable.insert(url.clone()) {
                continue;
            }
            if let Some(node) = self.documents.get(&url) {
                for link in &node.links {
                    queue.push_back(link.clone());
                }
            }
        }

        reachable
    }

    pub fn to_state(&self) -> ArchiveState {
        let mut documents: Vec<_> = self
            .documents
            .values()
            .map(|node| DocumentState {
                url: node.url.clone(),
                platform: node.platform.clone(),
                archive_path: node.archive_path.clone(),
                title: node.title.clone(),
                links: node.links.clone(),
                is_root: node.is_root,
                last_attempt_unix: node.last_attempt_unix,
                last_success_unix: node.last_success_unix,
                consecutive_successes: node.consecutive_successes,
                consecutive_failures: node.consecutive_failures,
                next_check_unix: node.next_check_unix,
                poll_interval_secs: node.poll_interval_secs,
                domain_gap_secs: node.domain_gap_secs,
                max_backoff_secs: node.max_backoff_secs,
            })
            .collect();
        documents.sort_by_key(|doc| doc.url.to_string());

        let mut domains: Vec<_> = self.domains.values().cloned().collect();
        domains.sort_by_key(|domain| domain.domain.clone());

        ArchiveState { documents, domains }
    }
}

pub fn domain_key(url: &Url) -> String {
    let host = url.host_str().unwrap_or("<unknown>");
    match url.port() {
        Some(port) => format!("{}:{}", host, port),
        None => host.to_string(),
    }
}

pub fn archive_path_for_url(
    archive_root: &std::path::Path,
    platform_root: &str,
    url: &Url,
) -> Result<String> {
    let mut path = archive_root.join(platform_root);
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
    Ok(path.to_string_lossy().to_string())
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

fn success_delay(node: &DocumentNode) -> u64 {
    let step = node.consecutive_successes / 3;
    let multiplier = 1u64 << step.min(10);
    node.poll_interval_secs
        .saturating_mul(multiplier)
        .min(node.max_backoff_secs)
}

fn failure_delay(node: &DocumentNode) -> u64 {
    let multiplier = 1u64 << node.consecutive_failures.min(10);
    node.poll_interval_secs
        .saturating_mul(multiplier)
        .min(node.max_backoff_secs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PlatformConfig, PlatformRuntime, RootConfig, WorkspaceConfig};
    use regex::Regex;
    use std::path::PathBuf;

    fn workspace() -> WorkspaceConfig {
        WorkspaceConfig {
            repo_root: PathBuf::from("/tmp/archive"),
            platforms: vec![PlatformRuntime {
                config: PlatformConfig {
                    name: "example".to_string(),
                    kind: "etherpad".to_string(),
                    match_pattern: r"^https?://example\.invalid/.*$".to_string(),
                    archive_root: "example".to_string(),
                    poll_interval_secs: 10,
                    domain_gap_secs: 1,
                    max_backoff_secs: 100,
                },
                matcher: Regex::new(r"^https?://example\.invalid/.*$").unwrap(),
            }],
            roots: vec![RootConfig {
                url: "https://example.invalid/root".to_string(),
                platform: "example".to_string(),
                enabled: true,
                label: None,
            }],
        }
    }

    #[test]
    fn schedule_respects_roots() {
        let workspace = workspace();
        let graph = GraphStore::default();
        let graph = graph
            .seed_from_workspace(
                &workspace,
                std::path::Path::new("/tmp/archive"),
                ArchiveState::default(),
                vec![],
                0,
            )
            .unwrap();
        assert!(
            graph
                .documents
                .contains_key(&Url::parse("https://example.invalid/root").unwrap())
        );
    }

    #[test]
    fn path_is_stable() {
        let path = archive_path_for_url(
            std::path::Path::new("/archive"),
            "example",
            &Url::parse("https://example.invalid/a/b?c=d").unwrap(),
        )
        .unwrap();
        assert!(path.ends_with("example/a/b__q_c=d.md"));
    }
}
