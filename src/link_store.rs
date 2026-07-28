use anyhow::{Result, anyhow};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use url::Url;

#[derive(Debug, Clone, Default)]
pub struct LinkState {
    pub links: HashSet<Arc<Link>>,
}

#[derive(Debug)]
pub struct Link {
    pub url: Url,
    state: Mutex<LinkState>,
    store: Weak<LinkStoreInner>,
}

impl Link {
    fn new(url: Url, store: Weak<LinkStoreInner>) -> Self {
        Self {
            url,
            state: Default::default(),
            store,
        }
    }
    fn state(&self) -> Result<MutexGuard<'_, LinkState>> {
        self.state
            .lock()
            .map_err(|_| anyhow!("Link state mutex was poisoned"))
    }
    pub fn store(&self) -> Result<LinkStore> {
        self.store
            .upgrade()
            .ok_or_else(|| anyhow!("Link store has already been dropped"))
    }
    pub fn set_links(&self, urls: &[Url]) -> Result<()> {
        if urls.is_empty() {
            self.state()?.links.clear();
            return Ok(());
        }
        // Hash and Eq depend only on the immutable `url` field.
        // The mutex-protected state does not affect key identity.
        #[allow(clippy::mutable_key_type)]
        let mut links = HashSet::with_capacity(urls.len());
        let store = self.store()?;
        for url in urls {
            links.insert(store.get_link(url)?);
        }

        self.state()?.links = links;
        Ok(())
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        if let Some(store) = self.store.upgrade() {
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

#[derive(Debug)]
pub struct LinkStoreInner {
    pub roots: HashSet<Arc<Link>>,
    links: Mutex<HashMap<Url, Weak<Link>>>,
}

pub type LinkStore = Arc<LinkStoreInner>;

fn get_link_internal(
    store: Weak<LinkStoreInner>,
    links: &mut HashMap<Url, Weak<Link>>,
    url: &Url,
) -> Arc<Link> {
    if let Some(link) = links.get(url).and_then(Weak::upgrade) {
        return link;
    }

    log::debug!("Creating new link for {:?}", url.to_string());
    let link = Arc::new(Link::new(url.clone(), store));
    links.insert(url.clone(), Arc::downgrade(&link));
    link
}

impl Drop for LinkStoreInner {
    fn drop(&mut self) {
        // Arc is already dropped so Link drop trait is disarmed

        // PoisonError::into_inner is fine here.
        // We are dropping right now, so poison can be handled by best effort deregistering
        let weak_links = std::mem::take(&mut self.links)
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let mut links = HashMap::with_capacity(weak_links.len());
        for (key, weak_link) in weak_links {
            if let Some(link) = weak_link.upgrade() {
                links.insert(key, link);
            }
        }

        for link in std::mem::take(&mut self.roots) {
            self.deregister_link(&link);
            if let Some(l2) = links.remove(&link.url)
                && !Arc::ptr_eq(&link, &l2)
            {
                self.deregister_link(&l2);
            }
        }
        for link in links.values() {
            self.deregister_link(link);
        }
    }
}

impl LinkStoreInner {
    pub fn new(root_urls: &[Url]) -> LinkStore {
        Arc::new_cyclic(|store| {
            let mut links = HashMap::new();

            // Hash and Eq depend only on the immutable `url` field.
            // The mutex-protected state does not affect key identity.
            #[allow(clippy::mutable_key_type)]
            let mut roots = HashSet::new();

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
    pub fn links(&self) -> Result<MutexGuard<'_, HashMap<Url, Weak<Link>>>> {
        self.links
            .lock()
            .map_err(|_| anyhow!("LinkStore links mutex was poisoned"))
    }
    pub fn get_link(self: &Arc<Self>, url: &Url) -> Result<Arc<Link>> {
        let mut links = self.links()?;
        Ok(get_link_internal(Arc::downgrade(self), &mut links, url))
    }
    pub fn get_all_links(&self) -> Result<HashMap<Url, Arc<Link>>> {
        let mut links = HashMap::new();
        let weak_links = self.links()?.clone();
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
        let links = self.links()?;
        let mut to_check: Vec<Arc<Link>> = self.roots.iter().cloned().collect();
        #[allow(clippy::mutable_key_type)]
        let mut visited = HashSet::new();
        while let Some(link) = to_check.pop() {
            if !visited.insert(link.clone()) {
                continue;
            }
            to_check.extend(link.state()?.links.iter().cloned());
        }
        for (_url, weak_link) in links.iter() {
            if let Some(link) = weak_link.upgrade()
                && !visited.contains(&link)
            {
                // Removal from links breaks the contract, so lets delete outgoing links to break
                // cycles
                link.state()?.links.clear();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_with_the_same_url_share_state() -> Result<()> {
        let store = LinkStoreInner::new(&[]);

        let shared_url = Url::parse("https://example.com/shared")?;
        let different_url = Url::parse("https://example.com/different")?;

        let first_shared = store.get_link(&shared_url)?;
        let second_shared = store.get_link(&shared_url)?;
        let different = store.get_link(&different_url)?;

        // The store should return the same canonical Link for the same URL.
        assert!(Arc::ptr_eq(&first_shared, &second_shared));
        assert!(!Arc::ptr_eq(&first_shared, &different));

        {
            let mut state = first_shared.state()?;
            state.links.insert(Arc::clone(&different));
        }

        // Updating one handle for the shared URL should be visible through
        // the other handle.
        {
            let state = second_shared.state()?;

            assert_eq!(state.links.len(), 1);
            assert!(state.links.iter().any(|link| Arc::ptr_eq(link, &different)));
        }

        // The Link with a different URL should retain its own independent state.
        {
            let state = different.state()?;
            assert!(state.links.is_empty());
        }

        Ok(())
    }

    #[test]
    fn cleanup_non_reachable_links_breaks_cycles_until_arcs_are_dropped() -> Result<()> {
        let root_url = Url::parse("https://example.com/root")?;
        let child_url = Url::parse("https://example.com/child")?;
        let orphan_a_url = Url::parse("https://example.com/orphan-a")?;
        let orphan_b_url = Url::parse("https://example.com/orphan-b")?;
        let store = LinkStoreInner::new(std::slice::from_ref(&root_url));

        let root = store.get_link(&root_url)?;
        let child = store.get_link(&child_url)?;
        let orphan_a = store.get_link(&orphan_a_url)?;
        let orphan_b = store.get_link(&orphan_b_url)?;

        {
            let mut root_state = root.state()?;
            root_state.links.insert(Arc::clone(&child));
        }
        {
            let mut orphan_a_state = orphan_a.state()?;
            orphan_a_state.links.insert(Arc::clone(&orphan_b));
        }
        {
            let mut orphan_b_state = orphan_b.state()?;
            orphan_b_state.links.insert(Arc::clone(&orphan_a));
        }

        store.cleanup_non_reachable_links()?;

        assert_eq!(root.state()?.links.len(), 1);
        assert!(
            root.state()?
                .links
                .iter()
                .any(|link| Arc::ptr_eq(link, &child))
        );
        assert!(orphan_a.state()?.links.is_empty());
        assert!(orphan_b.state()?.links.is_empty());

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
