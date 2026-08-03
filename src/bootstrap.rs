use anyhow::Result;
use std::path::Path;

use crate::git_store::ArchiveRepo;
use crate::link_store::LinkStore;

pub async fn bootstrap(root_dir: impl AsRef<Path>) -> Result<()> {
    let repo = ArchiveRepo::new(root_dir).await?;
    let root_urls: Vec<_> = repo
        .get_roots()
        .await?
        .drain(..)
        .map(|root_config| root_config.url)
        .collect();
    let link_store = LinkStore::new(&root_urls, |_| {}, |_| {});
    let _ = repo.repo.ls_files("*.md").await?;
    todo!()
}
