use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Monitoring {
    pub depth: u32,
    pub generation: u64,
}

/// Canonical URLs only. Each reachable URL has one shortest distance from any root.
#[derive(Debug)]
pub struct Graph {
    roots: HashSet<Url>,
    outgoing: HashMap<Url, HashSet<Url>>,
    monitored: HashMap<Url, Monitoring>,
    generation: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct GraphChanges {
    pub added: BTreeMap<Url, Monitoring>,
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
            monitored: HashMap::new(),
            generation: 0,
        };
        let changes = graph.recompute();
        (graph, changes)
    }

    pub fn monitored(&self) -> &HashMap<Url, Monitoring> {
        &self.monitored
    }

    pub fn update_document_links(&mut self, url: &Url, links: HashSet<Url>) -> GraphChanges {
        if !self.monitored.contains_key(url)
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
        self.generation += 1;
        let discovered = |depth| Monitoring {
            depth,
            generation: self.generation,
        };
        let mut monitored = HashMap::new();
        let mut queue = VecDeque::new();
        for root in &self.roots {
            monitored.insert(root.clone(), discovered(0));
            queue.push_back(root);
        }
        while let Some(url) = queue.pop_front() {
            let depth = monitored[url].depth.saturating_add(1);
            if let Some(links) = self.outgoing.get(url) {
                for link in links {
                    if !monitored.contains_key(link) {
                        monitored.insert(link.clone(), discovered(depth));
                        queue.push_back(link);
                    }
                }
            }
        }

        let mut changes = GraphChanges::default();
        for (url, current) in &mut monitored {
            if let Some(previous) = self.monitored.get(url) {
                // A depth change keeps in-flight work valid. Rediscovery does not.
                current.generation = previous.generation;
                if previous.depth != current.depth {
                    changes.depth_changed.insert(url.clone(), current.depth);
                }
            } else {
                changes.added.insert(url.clone(), *current);
            }
        }
        // At startup the archive can contain orphans. At runtime a monitored
        // URL can disappear before its first fetch, without any outgoing entry.
        for url in self.monitored.keys().chain(self.outgoing.keys()) {
            if !monitored.contains_key(url) {
                changes.removed.insert(url.clone());
            }
        }
        for url in &changes.removed {
            self.outgoing.remove(url);
        }
        self.monitored = monitored;
        changes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;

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
            initial
                .added
                .into_iter()
                .map(|(url, m)| (url, m.depth))
                .collect::<BTreeMap<_, _>>(),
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
        assert_eq!(graph.monitored().len(), 1);
        assert_eq!(graph.monitored()[&root].depth, 0);
        assert_eq!(
            graph.update_document_links(&b, [leaf].into()),
            GraphChanges::default()
        );
        let rediscovered = graph.update_document_links(&root, [b.clone()].into());
        assert_eq!(rediscovered.added[&b].depth, 1);
        Ok(())
    }
}
