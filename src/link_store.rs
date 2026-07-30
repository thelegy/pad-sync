use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use url::Url;

#[derive(Debug)]
pub struct Link {
    pub url: Url,
    links: Mutex<LinkMap>,
    pub store: Weak<LinkStore>,
}

impl Link {
    fn new(url: Url, store: Weak<LinkStore>) -> Self {
        Self {
            url,
            links: Default::default(),
            store,
        }
    }
    fn lock_links(&self) -> Result<MutexGuard<'_, LinkMap>> {
        self.links
            .lock()
            .map_err(|_| anyhow!("Link links mutex was poisoned"))
    }
    pub fn store(&self) -> Result<Arc<LinkStore>> {
        self.store
            .upgrade()
            .ok_or_else(|| anyhow!("Link store has already been dropped"))
    }
    pub fn set_links(&self, urls: &[Url]) -> Result<()> {
        if urls.is_empty() {
            self.lock_links()?.clear();
            return Ok(());
        }
        let mut links = LinkMap::with_capacity(urls.len());
        let store = self.store()?;
        for url in urls {
            links.insert(store.get_link(url)?);
        }

        *self.lock_links()? = links;
        Ok(())
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        if let Ok(store) = self.store() {
            store.deregister_link(self);
        }
    }
}

impl PartialEq for Link {
    fn eq(&self, other: &Self) -> bool {
        self.url == other.url
    }
}

impl Eq for Link {}

impl std::hash::Hash for Link {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.url.hash(state);
    }
}

#[derive(Debug, Default)]
pub struct LinkMap(HashMap<Url, Arc<Link>>);
impl LinkMap {
    pub fn with_capacity(capacity: usize) -> Self {
        Self(HashMap::with_capacity(capacity))
    }
    pub fn insert(&mut self, link: Arc<Link>) -> Option<Arc<Link>> {
        self.0.insert(link.url.clone(), link)
    }
    pub fn remove(&mut self, link: &Link) -> Option<Arc<Link>> {
        self.0.remove(&link.url)
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
}
impl Deref for LinkMap {
    type Target = HashMap<Url, Arc<Link>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug, Default)]
pub struct WeakLinkMap(HashMap<Url, Weak<Link>>);
impl WeakLinkMap {
    pub fn with_capacity(capacity: usize) -> Self {
        Self(HashMap::with_capacity(capacity))
    }
    pub fn insert(&mut self, link: &Arc<Link>) -> Option<Arc<Link>> {
        self.0
            .insert(link.url.clone(), Arc::downgrade(link))?
            .upgrade()
    }
    pub fn remove(&mut self, link: &Link) -> Option<Arc<Link>> {
        self.0.remove(&link.url)?.upgrade()
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
    pub fn filter_upgradable(&mut self) {
        self.0.retain(|_, weak| weak.strong_count() > 0);
    }
    pub fn upgraded_and_filter(&mut self) -> LinkMap {
        let mut link_map = LinkMap::default();
        self.0.retain(|_, weak| {
            if let Some(link) = weak.upgrade() {
                link_map.insert(link);
                true
            } else {
                false
            }
        });
        link_map
    }
    pub fn upgraded(&self) -> LinkMap {
        let mut link_map: LinkMap = Default::default();
        for weak in self.values() {
            if let Some(link) = weak.upgrade() {
                link_map.insert(link);
            }
        }
        link_map
    }
}
impl Deref for WeakLinkMap {
    type Target = HashMap<Url, Weak<Link>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug)]
pub struct LinkStore {
    pub roots: LinkMap,
    links: Mutex<WeakLinkMap>,
}

fn get_link_internal(store: Weak<LinkStore>, links: &mut WeakLinkMap, url: &Url) -> Arc<Link> {
    if let Some(link) = links.get(url).and_then(Weak::upgrade) {
        return link;
    }

    log::debug!("Creating new link for {:?}", url.to_string());
    let link = Arc::new(Link::new(url.clone(), store));
    links.insert(&link);
    link
}

impl Drop for LinkStore {
    fn drop(&mut self) {
        // Arc is already dropped so Link drop trait is disarmed

        // PoisonError::into_inner is fine here.
        // We are dropping right now, so poison can be handled by best effort deregistering
        let mut links = std::mem::take(&mut self.links)
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .upgraded();

        for link in std::mem::take(&mut self.roots).values() {
            self.deregister_link(link);
            if let Some(l2) = links.remove(link)
                && !Arc::ptr_eq(link, &l2)
            {
                self.deregister_link(&l2);
            }
        }
        for link in links.values() {
            self.deregister_link(link);
        }
    }
}

impl LinkStore {
    pub fn new(root_urls: &[Url]) -> Arc<LinkStore> {
        Arc::new_cyclic(|store| {
            let mut roots: LinkMap = Default::default();
            let mut links: WeakLinkMap = Default::default();

            for root_url in root_urls {
                let root_link = get_link_internal(store.clone(), &mut links, root_url);
                roots.insert(root_link);
            }

            Self {
                roots,
                links: Mutex::new(links),
            }
        })
    }
    pub fn lock_links(&self) -> Result<MutexGuard<'_, WeakLinkMap>> {
        self.links
            .lock()
            .map_err(|_| anyhow!("LinkStore links mutex was poisoned"))
    }
    pub fn get_link(self: &Arc<Self>, url: &Url) -> Result<Arc<Link>> {
        let mut links = self.lock_links()?;
        Ok(get_link_internal(Arc::downgrade(self), &mut links, url))
    }
    pub fn get_all_links(&self) -> Result<HashMap<Url, Arc<Link>>> {
        let mut links = HashMap::new();
        let weak_links = self.lock_links()?.clone();
        for (url, weak_link) in weak_links {
            if let Some(link) = weak_link.upgrade() {
                links.insert(url, link);
            }
        }
        Ok(links)
    }
    fn deregister_link(&self, link: &Link) {
        if let Err(error) = || -> Result<()> {
            log::debug!("Deregister link for {:?}", link.url.to_string());
            link.set_links(&[])?;
            Ok(())
        }() {
            log::warn!("Failed to deregister link {:?}: {error:#}", link.url);
        }
    }
    pub fn cleanup_non_reachable_links(&self) -> Result<()> {
        fn was_visited(visited_row: &[Arc<Link>], link: &Arc<Link>) -> bool {
            visited_row
                .iter()
                .any(|visited_cell| Arc::ptr_eq(link, visited_cell))
        }
        let mut weak_links = self.lock_links()?;
        let links = weak_links.upgraded_and_filter();
        let mut to_check: Vec<Arc<Link>> = self.roots.values().cloned().collect();
        let mut visited: HashMap<Url, Vec<Arc<Link>>> = Default::default();
        while let Some(link) = to_check.pop() {
            let visited_row = visited.entry(link.url.clone()).or_default();
            if !was_visited(visited_row, &link) {
                to_check.extend(link.lock_links()?.values().cloned());
                visited_row.push(link);
            }
        }
        for link in links.values() {
            if let Some(visited_row) = visited.get(&link.url)
                && was_visited(visited_row, link)
            {
            } else {
                // Removal from links breaks the invariant, so lets delete outgoing links to break
                // cycles
                link.lock_links()?.clear();
            }
        }
        drop(weak_links);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_with_the_same_url_share_state() -> Result<()> {
        let store = LinkStore::new(&[]);

        let shared_url = Url::parse("https://example.com/shared")?;
        let different_url = Url::parse("https://example.com/different")?;

        let first_shared = store.get_link(&shared_url)?;
        let second_shared = store.get_link(&shared_url)?;
        let different = store.get_link(&different_url)?;

        // The store should return the same canonical Link for the same URL.
        assert!(Arc::ptr_eq(&first_shared, &second_shared));
        assert!(!Arc::ptr_eq(&first_shared, &different));

        first_shared.lock_links()?.insert(Arc::clone(&different));

        // Updating one handle for the shared URL should be visible through
        // the other handle.
        {
            let links = second_shared.lock_links()?;

            assert_eq!(links.len(), 1);
            assert!(links.values().any(|link| Arc::ptr_eq(link, &different)));
        }

        // The Link with a different URL should retain its own independent state.
        {
            let links = different.lock_links()?;
            assert!(links.is_empty());
        }

        Ok(())
    }

    #[test]
    fn cleanup_non_reachable_links_breaks_cycles_until_arcs_are_dropped() -> Result<()> {
        let root_url = Url::parse("https://example.com/root")?;
        let child_url = Url::parse("https://example.com/child")?;
        let orphan_a_url = Url::parse("https://example.com/orphan-a")?;
        let orphan_b_url = Url::parse("https://example.com/orphan-b")?;
        let store = LinkStore::new(std::slice::from_ref(&root_url));

        let root = store.get_link(&root_url)?;
        let child = store.get_link(&child_url)?;
        let orphan_a = store.get_link(&orphan_a_url)?;
        let orphan_b = store.get_link(&orphan_b_url)?;

        root.lock_links()?.insert(Arc::clone(&child));

        orphan_a.lock_links()?.insert(Arc::clone(&orphan_b));

        orphan_b.lock_links()?.insert(Arc::clone(&orphan_a));

        store.cleanup_non_reachable_links()?;

        assert_eq!(root.lock_links()?.len(), 1);
        assert!(
            root.lock_links()?
                .values()
                .any(|link| Arc::ptr_eq(link, &child))
        );
        assert!(orphan_a.lock_links()?.is_empty());
        assert!(orphan_b.lock_links()?.is_empty());

        let all_links_before_drop = store.get_all_links()?;
        assert_eq!(all_links_before_drop.len(), 4);
        assert!(all_links_before_drop.contains_key(&orphan_a_url));
        assert!(all_links_before_drop.contains_key(&orphan_b_url));
        drop(all_links_before_drop);

        drop(orphan_a);
        drop(orphan_b);

        let all_links_after_drop = store.get_all_links()?;
        assert_eq!(all_links_after_drop.len(), 2);
        assert!(all_links_after_drop.contains_key(&root_url));
        assert!(all_links_after_drop.contains_key(&child_url));
        assert!(!all_links_after_drop.contains_key(&orphan_a_url));
        assert!(!all_links_after_drop.contains_key(&orphan_b_url));

        Ok(())
    }
}
