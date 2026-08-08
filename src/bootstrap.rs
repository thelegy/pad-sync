use anyhow::Result;
use std::path::Path;

use crate::archive_repo::ArchiveRepo;
use crate::link_store::LinkStore;

pub async fn bootstrap(root_dir: impl AsRef<Path>) -> Result<()> {
    let repo = ArchiveRepo::new(root_dir).await?;
    let root_urls: Vec<_> = repo
        .roots()
        .await?
        .iter()
        .map(|root_config| root_config.url.clone())
        .collect();
    let link_store = LinkStore::new(&root_urls, |_| {}, |_| {});
    let mut bootstrap_links = vec![];
    for rel_path in repo.repo.ls_files("*.md").await? {
        match repo.read_document2(&rel_path).await {
            Ok((metadata, urls)) => {
                let link = link_store.get_link(&metadata.url)?;
                link.set_links(&urls.unwrap_or_default())?;
                bootstrap_links.push(link);
            }
            Err(e) => log::warn!("Failed to process {}: {}", rel_path.display(), e),
        }
    }
    todo!("Arm the callbacks");
    drop(bootstrap_links);
    todo!()
}
