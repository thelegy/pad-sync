use anyhow::{Result, anyhow};
use derive_more::Debug;
use std::collections::{HashMap, VecDeque};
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
        self.replace_links(urls).map(|_| ())
    }
    fn replace_links(&self, urls: &[Url]) -> Result<bool> {
        if urls.is_empty() {
            let mut links = self.lock_links()?;
            let changed = !links.is_empty();
            links.clear();
            return Ok(changed);
        }
        let mut links = LinkMap::with_capacity(urls.len());
        let store = self.store()?;
        for url in urls {
            let canonical = match (store.canonicalize)(url) {
                Ok(canonical) => canonical,
                Err(error) => {
                    log::warn!(
                        "Skipping outgoing link {} from {}: {error:#}",
                        url,
                        self.url
                    );
                    continue;
                }
            };
            links.insert(store.get_canonical_link(&canonical)?);
        }

        let mut current = self.lock_links()?;
        let changed = current.0 != links.0;
        *current = links;
        Ok(changed)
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

struct CallbackHandle {
    link_callback: Box<dyn Fn(&Url) + Send + Sync>,
    unlink_callback: Box<dyn Fn(&Url) + Send + Sync>,
}
impl CallbackHandle {
    fn link(&self, url: &Url) {
        (*self.link_callback)(url)
    }
    fn unlink(&self, url: &Url) {
        (*self.unlink_callback)(url)
    }
}

type Canonicalizer = Box<dyn Fn(&Url) -> Result<Url> + Send + Sync>;

#[derive(Debug)]
pub struct LinkStore {
    pub roots: LinkMap,
    pub(crate) report_dirty: tokio::sync::Notify,
    links: Mutex<WeakLinkMap>,
    #[debug(ignore)]
    callbacks: CallbackHandle,
    #[debug(ignore)]
    canonicalize: Canonicalizer,
}

fn get_link_internal(
    store: Weak<LinkStore>,
    callbacks: &CallbackHandle,
    links: &mut WeakLinkMap,
    url: &Url,
) -> Arc<Link> {
    if let Some(link) = links.get(url).and_then(Weak::upgrade) {
        return link;
    }

    log::debug!("Creating new link for {:?}", url.to_string());
    let link = Arc::new(Link::new(url.clone(), store));
    links.insert(&link);
    callbacks.link(&link.url);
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
    pub fn new(
        root_urls: &[Url],
        link_callback: impl Fn(&Url) + Send + Sync + 'static,
        unlink_callback: impl Fn(&Url) + Send + Sync + 'static,
    ) -> Arc<LinkStore> {
        Self::with_canonicalizer(root_urls, link_callback, unlink_callback, |url| {
            Ok(url.clone())
        })
    }
    /// Root URLs must already be canonical; every subsequent insertion is normalized here.
    pub fn with_canonicalizer(
        root_urls: &[Url],
        link_callback: impl Fn(&Url) + Send + Sync + 'static,
        unlink_callback: impl Fn(&Url) + Send + Sync + 'static,
        canonicalize: impl Fn(&Url) -> Result<Url> + Send + Sync + 'static,
    ) -> Arc<LinkStore> {
        Arc::new_cyclic(|store| {
            let mut roots: LinkMap = Default::default();
            let mut links: WeakLinkMap = Default::default();

            let callbacks = CallbackHandle {
                link_callback: Box::new(link_callback),
                unlink_callback: Box::new(unlink_callback),
            };

            for root_url in root_urls {
                let root_link = get_link_internal(store.clone(), &callbacks, &mut links, root_url);
                roots.insert(root_link);
            }

            Self {
                roots,
                report_dirty: Default::default(),
                links: Mutex::new(links),
                callbacks,
                canonicalize: Box::new(canonicalize),
            }
        })
    }
    pub fn lock_links(&self) -> Result<MutexGuard<'_, WeakLinkMap>> {
        self.links
            .lock()
            .map_err(|_| anyhow!("LinkStore links mutex was poisoned"))
    }
    fn get_canonical_link(self: &Arc<Self>, url: &Url) -> Result<Arc<Link>> {
        let mut links = self.lock_links()?;
        Ok(get_link_internal(
            Arc::downgrade(self),
            &self.callbacks,
            &mut links,
            url,
        ))
    }
    pub fn get_link(self: &Arc<Self>, url: &Url) -> Result<Arc<Link>> {
        let url = (self.canonicalize)(url)?;
        self.get_canonical_link(&url)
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
        self.callbacks.unlink(&link.url);
    }
    pub fn update_document_links(&self, url: &Url, urls: &[Url]) -> Result<()> {
        let changed = match self.get_all_links()?.get(url) {
            Some(link) => link.replace_links(urls)?,
            None => false,
        };
        self.cleanup_non_reachable_links()?;
        if changed {
            self.report_dirty.notify_one();
        }
        Ok(())
    }

    /// Shortest link distance from any root; cycles and unreachable nodes are excluded.
    pub fn depths(&self) -> Result<HashMap<Url, u32>> {
        let mut depths = HashMap::new();
        let mut queue = VecDeque::new();
        for link in self.roots.values() {
            depths.insert(link.url.clone(), 0u32);
            queue.push_back(link.clone());
        }
        while let Some(link) = queue.pop_front() {
            let depth = depths.get(&link.url).copied().unwrap_or_default();
            for child in link.lock_links()?.values() {
                if !depths.contains_key(&child.url) {
                    depths.insert(child.url.clone(), depth.saturating_add(1));
                    queue.push_back(child.clone());
                }
            }
        }
        Ok(depths)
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
    use std::sync::MutexGuard;

    type CallbackEvents = Arc<Mutex<Vec<Url>>>;

    fn callback_recorder() -> (CallbackEvents, impl Fn(&Url) + Send + Sync + 'static) {
        let recorder = Arc::new(Mutex::new(Vec::new()));

        let recorder2 = recorder.clone();
        let record_fn = move |url: &Url| {
            recorder2.lock().unwrap().push(url.clone());
        };

        (recorder, record_fn)
    }

    fn locked_urls(events: &CallbackEvents) -> MutexGuard<'_, Vec<Url>> {
        events.lock().unwrap()
    }

    #[test]
    fn live_links_update_shortest_depths_and_reachability() -> Result<()> {
        let root = Url::parse("https://example.invalid/root")?;
        let child = Url::parse("https://example.invalid/child")?;
        let leaf = Url::parse("https://example.invalid/leaf")?;
        let store = LinkStore::new(std::slice::from_ref(&root), |_| {}, |_| {});
        store.update_document_links(&root, std::slice::from_ref(&child))?;
        store.update_document_links(&child, std::slice::from_ref(&leaf))?;
        store.update_document_links(&leaf, std::slice::from_ref(&root))?;
        assert_eq!(store.depths()?.get(&root), Some(&0));
        assert_eq!(store.depths()?.get(&leaf), Some(&2));
        store.update_document_links(&root, &[child.clone(), leaf.clone()])?;
        assert_eq!(store.depths()?.get(&leaf), Some(&1));
        store.update_document_links(&root, &[])?;
        assert_eq!(store.depths()?.len(), 1);
        assert_eq!(store.get_all_links()?.len(), 1);
        Ok(())
    }

    #[test]
    fn links_with_the_same_url_share_state() -> Result<()> {
        let (linked, link_callback) = callback_recorder();
        let (unlinked, unlink_callback) = callback_recorder();
        let store = LinkStore::new(&[], link_callback, unlink_callback);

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

        {
            let linked = locked_urls(&linked);
            assert_eq!(linked.len(), 2);
            assert_eq!(linked[0], shared_url);
            assert_eq!(linked[1], different_url);
        }
        assert!(locked_urls(&unlinked).is_empty());

        drop(first_shared);
        drop(second_shared);
        drop(different);

        {
            let unlinked = locked_urls(&unlinked);
            assert_eq!(unlinked.len(), 2);
            assert!(unlinked.contains(&shared_url));
            assert!(unlinked.contains(&different_url));
        }

        Ok(())
    }

    #[test]
    fn cleanup_non_reachable_links_breaks_cycles_until_arcs_are_dropped() -> Result<()> {
        let root_url = Url::parse("https://example.com/root")?;
        let child_url = Url::parse("https://example.com/child")?;
        let orphan_a_url = Url::parse("https://example.com/orphan-a")?;
        let orphan_b_url = Url::parse("https://example.com/orphan-b")?;
        let (linked, link_callback) = callback_recorder();
        let (unlinked, unlink_callback) = callback_recorder();
        let store = LinkStore::new(
            std::slice::from_ref(&root_url),
            link_callback,
            unlink_callback,
        );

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

        {
            let linked = locked_urls(&linked);
            assert_eq!(linked.len(), 4);
            assert!(linked.contains(&root_url));
            assert!(linked.contains(&child_url));
            assert!(linked.contains(&orphan_a_url));
            assert!(linked.contains(&orphan_b_url));
        }
        assert!(locked_urls(&unlinked).is_empty());

        drop(orphan_a);
        drop(orphan_b);

        {
            let unlinked = locked_urls(&unlinked);
            assert_eq!(unlinked.len(), 2);
            assert!(unlinked.contains(&orphan_a_url));
            assert!(unlinked.contains(&orphan_b_url));
        }

        let all_links_after_drop = store.get_all_links()?;
        assert_eq!(all_links_after_drop.len(), 2);
        assert!(all_links_after_drop.contains_key(&root_url));
        assert!(all_links_after_drop.contains_key(&child_url));
        assert!(!all_links_after_drop.contains_key(&orphan_a_url));
        assert!(!all_links_after_drop.contains_key(&orphan_b_url));

        drop(root);
        drop(child);
        drop(store);

        {
            let unlinked = locked_urls(&unlinked);
            assert_eq!(unlinked.len(), 4);
            assert!(unlinked.contains(&root_url));
            assert!(unlinked.contains(&child_url));
            assert!(unlinked.contains(&orphan_a_url));
            assert!(unlinked.contains(&orphan_b_url));
        }

        Ok(())
    }
}
