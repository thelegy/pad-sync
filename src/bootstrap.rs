use anyhow::Result;
use std::path::Path;
use std::sync::Arc;

use crate::archive_repo::ArchiveRepo;
use crate::link_store::LinkStore;
use crate::platform::Platforms;
use crate::supervisor::SupervisorHandle;

pub struct PadSync {
    _repo: Arc<ArchiveRepo>,
    _link_store: Arc<LinkStore>,
}

pub async fn bootstrap(
    supervisor: SupervisorHandle,
    root_dir: impl AsRef<Path>,
) -> Result<PadSync> {
    let repo = Arc::new(ArchiveRepo::new(root_dir).await?);
    let root_urls: Vec<_> = repo
        .load_roots()
        .await?
        .into_iter()
        .map(|root_config| root_config.url)
        .collect();
    let platform_configs = repo.load_platforms().await?;
    let platforms = Platforms::new(&supervisor, &repo, platform_configs)?;
    let link_store = LinkStore::new(
        &root_urls,
        {
            let platforms = platforms.clone();
            move |url| platforms.add_monitored_url(url)
        },
        {
            let platforms = platforms.clone();
            move |url| platforms.remove_monitored_url(url)
        },
    );
    platforms
        .graph
        .store
        .set(Arc::downgrade(&link_store))
        .map_err(|_| anyhow::anyhow!("graph already initialized"))?;
    let mut bootstrap_links = vec![];
    {
        for (metadata, urls) in repo.read_documents(&platforms, "*.md").await? {
            let link = link_store.get_link(&metadata.url)?;
            link.set_links(&urls.unwrap_or_default())?;
            bootstrap_links.push(link);
        }
    }
    link_store.cleanup_non_reachable_links()?;
    drop(bootstrap_links);
    platforms.graph.ready.cancel();
    Ok(PadSync {
        _repo: repo,
        _link_store: link_store,
    })
}
