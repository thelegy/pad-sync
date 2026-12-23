use crate::platform::Platforms;
use anyhow::{Result, anyhow};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;
use url::Url;

/// Canonical URLs only. Each reachable URL has one shortest distance from any root.
#[derive(Debug)]
pub struct Graph {
    roots: HashSet<Url>,
    outgoing: HashMap<Url, HashSet<Url>>,
    // Readers can keep a snapshot without holding the graph lock or retaining edges.
    depths: Arc<HashMap<Url, u32>>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct GraphChanges {
    pub added: BTreeMap<Url, u32>,
    pub removed: BTreeSet<Url>,
    pub depth_changed: BTreeMap<Url, u32>,
}

impl GraphChanges {
    pub fn membership_changed(&self) -> bool {
        !self.added.is_empty() || !self.removed.is_empty()
    }
}

impl Graph {
    /// Include archived documents even when they have no links, so startup can
    /// remove unreachable files without ever scheduling them for a fetch.
    pub fn from_archive(
        roots: HashSet<Url>,
        outgoing: HashMap<Url, HashSet<Url>>,
    ) -> (Self, GraphChanges) {
        let mut graph = Self {
            roots,
            outgoing,
            depths: Arc::default(),
        };
        let changes = graph.recompute();
        (graph, changes)
    }

    pub fn depths(&self) -> &HashMap<Url, u32> {
        &self.depths
    }

    pub fn update_document_links(&mut self, url: &Url, links: HashSet<Url>) -> GraphChanges {
        if !self.depths.contains_key(url)
            || self
                .outgoing
                .get(url)
                .map_or(links.is_empty(), |old| *old == links)
        {
            return GraphChanges::default();
        }
        self.outgoing.insert(url.clone(), links);
        self.recompute()
    }

    fn recompute(&mut self) -> GraphChanges {
        let mut depths = HashMap::new();
        let mut queue = VecDeque::new();
        for root in &self.roots {
            depths.insert(root.clone(), 0u32);
            queue.push_back(root);
        }
        while let Some(url) = queue.pop_front() {
            let depth = depths[url].saturating_add(1);
            if let Some(links) = self.outgoing.get(url) {
                for link in links {
                    if !depths.contains_key(link) {
                        depths.insert(link.clone(), depth);
                        queue.push_back(link);
                    }
                }
            }
        }

        let mut changes = GraphChanges::default();
        for (url, &depth) in &depths {
            match self.depths.get(url) {
                None => {
                    changes.added.insert(url.clone(), depth);
                }
                Some(&previous) if previous != depth => {
                    changes.depth_changed.insert(url.clone(), depth);
                }
                _ => {}
            }
        }
        // At startup the archive can contain orphans. At runtime a monitored
        // URL can disappear before its first fetch, without any outgoing entry.
        for url in self.depths.keys().chain(self.outgoing.keys()) {
            if !depths.contains_key(url) {
                changes.removed.insert(url.clone());
            }
        }
        for url in &changes.removed {
            self.outgoing.remove(url);
        }
        self.depths = Arc::new(depths);
        changes
    }
}

/// Serialize each graph mutation and its workload messages together.
#[derive(Debug)]
pub struct LinkStore {
    graph: Mutex<Graph>,
    platforms: Arc<Platforms>,
    pub(crate) report_dirty: Notify,
}

impl LinkStore {
    pub(crate) fn new(
        roots: HashSet<Url>,
        outgoing: HashMap<Url, HashSet<Url>>,
        platforms: Arc<Platforms>,
    ) -> Result<Arc<Self>> {
        let (graph, initial) = Graph::from_archive(roots, outgoing);
        let store = Arc::new(Self {
            graph: Mutex::new(graph),
            platforms,
            report_dirty: Notify::new(),
        });
        store
            .platforms
            .graph
            .store
            .set(Arc::downgrade(&store))
            .map_err(|_| anyhow!("graph already initialized"))?;
        store.platforms.publish(initial);
        Ok(store)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Graph>> {
        self.graph
            .lock()
            .map_err(|_| anyhow!("graph lock was poisoned"))
    }

    pub fn depths(&self) -> Result<Arc<HashMap<Url, u32>>> {
        Ok(self.lock()?.depths.clone())
    }

    pub fn depth(&self, url: &Url) -> Result<Option<u32>> {
        Ok(self.lock()?.depths().get(url).copied())
    }

    pub fn update_document_links(&self, url: &Url, urls: &[Url]) -> Result<()> {
        let links = self.platforms.canonical_links(url, urls);
        let mut graph = self.lock()?;
        let changes = graph.update_document_links(url, links);
        if changes.membership_changed() {
            self.report_dirty.notify_one();
        }
        self.platforms.publish(changes);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_descendants_change_depth_without_leaving_the_graph() -> Result<()> {
        let root = Url::parse("https://example.invalid/root")?;
        let other = root.join("other")?;
        let via = root.join("via")?;
        let shared = root.join("shared")?;
        let leaf = root.join("leaf")?;
        let (mut graph, initial) = Graph::from_archive(
            [root.clone(), other.clone()].into(),
            [
                (shared.clone(), [leaf.clone()].into()),
                (via.clone(), [shared.clone()].into()),
                (root.clone(), [via.clone(), other.clone()].into()),
                (other.clone(), [shared.clone()].into()),
            ]
            .into(),
        );
        assert_eq!(
            initial.added,
            [
                (root, 0),
                (other.clone(), 0),
                (via, 1),
                (shared.clone(), 1),
                (leaf.clone(), 2)
            ]
            .into()
        );
        let longer = graph.update_document_links(&other, HashSet::new());
        assert!(!longer.membership_changed());
        assert_eq!(
            longer.depth_changed,
            [(shared.clone(), 2), (leaf.clone(), 3)].into()
        );
        let shorter = graph.update_document_links(&other, [shared.clone()].into());
        assert!(!shorter.membership_changed());
        assert_eq!(shorter.depth_changed, [(shared, 1), (leaf, 2)].into());
        Ok(())
    }

    #[test]
    fn detached_cycles_and_unfetched_leaves_stay_gone_on_rediscovery() -> Result<()> {
        let root = Url::parse("https://example.invalid/root")?;
        let a = root.join("a")?;
        let b = root.join("b")?;
        let leaf = root.join("leaf")?;
        let (mut graph, _) = Graph::from_archive(
            [root.clone()].into(),
            [
                (root.clone(), [a.clone()].into()),
                (a.clone(), [b.clone()].into()),
                (b.clone(), [a.clone(), leaf.clone()].into()),
            ]
            .into(),
        );
        let removed = graph.update_document_links(&root, HashSet::new());
        assert_eq!(removed.removed, [a.clone(), b.clone(), leaf.clone()].into());
        assert_eq!(graph.depths(), &HashMap::from([(root.clone(), 0)]));
        assert_eq!(
            graph.update_document_links(&b, [leaf].into()),
            GraphChanges::default()
        );
        let rediscovered = graph.update_document_links(&root, [b.clone()].into());
        assert_eq!(rediscovered.added, [(b, 1)].into());
        Ok(())
    }
}
