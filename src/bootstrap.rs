use anyhow::Result;
use std::path::Path;
use std::sync::Arc;

use crate::archive_repo::ArchiveRepo;
use crate::link_store::LinkStore;
use crate::platform::Platforms;
use crate::supervisor::SupervisorHandle;

pub struct PadSync {
    _repo: ArchiveRepo,
    _link_store: Arc<LinkStore>,
}

pub async fn bootstrap(
    supervisor: SupervisorHandle,
    root_dir: impl AsRef<Path>,
) -> Result<PadSync> {
    let repo = ArchiveRepo::new(root_dir).await?;
    let root_urls: Vec<_> = repo
        .load_roots()
        .await?
        .into_iter()
        .map(|root_config| root_config.url)
        .collect();
    let platforms = Platforms::new(&supervisor, &repo.registry, repo.load_platforms().await?)?;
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
    let mut bootstrap_links = vec![];
    for rel_path in repo.repo.ls_files("*.md").await? {
        match repo.read_document2(&platforms, &rel_path).await {
            Ok((metadata, urls)) => {
                let link = link_store.get_link(&metadata.url)?;
                link.set_links(&urls.unwrap_or_default())?;
                bootstrap_links.push(link);
            }
            Err(e) => log::warn!("Failed to process {}: {}", rel_path.display(), e),
        }
    }
    // todo!("Arm the callbacks");
    drop(bootstrap_links);
    // todo!()
    Ok(PadSync {
        _repo: repo,
        _link_store: link_store,
    })
}
