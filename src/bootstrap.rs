use anyhow::Result;
use std::path::Path;

use crate::git_store::ArchiveRepo;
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
        let (metadata, urls) = repo.read_document2(rel_path).await?;
        let link = link_store.get_link(&metadata.url)?;
        link.set_links(&urls.unwrap_or_default())?;
        bootstrap_links.push(link);
    }
    todo!("Arm the callbacks");
    drop(bootstrap_links);
    todo!()
}
