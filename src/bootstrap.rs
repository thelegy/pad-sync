use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use crate::archive::Archive;
use crate::archive_repo::ArchiveRepo;
use crate::platform::Platforms;
use crate::supervisor::SupervisorHandle;

pub async fn bootstrap(
    supervisor: SupervisorHandle,
    root_dir: impl AsRef<Path>,
) -> Result<Arc<Archive>> {
    let mut repo = ArchiveRepo::new(root_dir).await?;
    let (platforms, schedulers) = Platforms::new(
        supervisor.token(),
        &repo.registry,
        repo.load_platforms().await?,
    )?;
    let root_urls = repo
        .load_roots()
        .await?
        .into_iter()
        .map(|root| platforms.canonicalize(&root.url))
        .collect::<Result<HashSet<_>>>()?;
    let mut outgoing = HashMap::new();
    let mut moves = std::collections::BTreeMap::new();
    let mut aliases = Vec::new();
    for (path, metadata, urls) in repo.read_documents(&platforms, "*.md").await? {
        let url = platforms.canonicalize(&metadata.url)?;
        if let Some(urls) = urls {
            outgoing.insert(url.clone(), platforms.canonical_links(&url, &urls));
            if let Some(platform) = platforms.platform_for_url(&url)?
                && platform.enabled
            {
                if metadata.url != url {
                    aliases.push((path.clone(), url.clone()));
                }
                match platform.info.archive_path(&url) {
                    Ok(target) if target != path => {
                        anyhow::ensure!(
                            moves.insert(target.clone(), path).is_none(),
                            "multiple archives map to {}",
                            target.display()
                        );
                    }
                    Ok(_) => {}
                    Err(error) => log::warn!("Leaving {} in place: {error:#}", path.display()),
                }
            }
        }
    }
    if !supervisor.token().is_cancelled() {
        repo.migrate_archives(moves, aliases).await?;
    }
    let archive = Arc::new(Archive::new(repo, platforms, root_urls, outgoing).await?);
    if supervisor.token().is_cancelled() {
        return Ok(archive);
    }
    for scheduler in schedulers {
        supervisor.spawn(scheduler.run(archive.clone()))?;
    }
    supervisor.spawn({
        let archive = archive.clone();
        let token = supervisor.token().clone();
        async move {
            // Only cancel the wait. Let any in-flight Git write finish.
            while token
                .run_until_cancelled(async {
                    archive.report_dirty.notified().await;
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                })
                .await
                .is_some()
            {
                archive.write_report().await?;
            }
            Ok(())
        }
    })?;
    Ok(archive)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive_repo::{Frontmatter, tests::TestArchiveRepo};
    use crate::supervisor::Supervisor;
    use url::Url;

    #[tokio::test]
    async fn unmatched_report_batches_graph_updates_and_reconciles_on_restart() -> Result<()> {
        use crate::archive_repo::tests::commit_count;
        use tokio::{
            fs,
            time::{Duration, sleep, timeout},
        };

        let archive = TestArchiveRepo::new().await?;
        let root = Url::parse("https://z.invalid/root")?;
        fs::write(archive.path().join("platforms.toml"), "platforms = []").await?;
        fs::write(
            archive.path().join("roots.toml"),
            format!("[[roots]]\nurl = '{root}'"),
        )
        .await?;
        archive.commit_fixture();
        let report = archive.path().join("unmatched.md");
        let supervisor = Supervisor::default();
        let service = bootstrap(supervisor.handle(), archive.path()).await?;
        let original = fs::read_to_string(&report).await?;
        assert!(original.ends_with("## z.invalid (1)\n\n- <https://z.invalid/root>\n"));
        let before = commit_count(archive.remote(), "main");
        let a = Url::parse("https://a.invalid/a")?;
        let b = Url::parse("https://a.invalid/b")?;
        service
            .update_document_links(&root, &[Url::parse("https://gone.invalid")?])
            .await?;
        service
            .update_document_links(&root, &[b, a.clone(), a])
            .await?;
        let token = supervisor.handle().token().clone();
        let observe = async {
            let result = timeout(Duration::from_secs(10), async {
                while commit_count(archive.remote(), "main") == before {
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await;
            token.cancel();
            result
        };
        let (observed, running) = tokio::join!(observe, supervisor.run());
        observed?;
        running?;
        assert_eq!(commit_count(archive.remote(), "main"), before + 1);
        assert_eq!(
            fs::read_to_string(&report).await?,
            original.replace(
                "## z",
                "## a.invalid (2)\n\n- <https://a.invalid/a>\n- <https://a.invalid/b>\n\n## z"
            )
        );
        for _ in 0..2 {
            bootstrap(Supervisor::default().handle(), archive.path()).await?;
            assert_eq!(fs::read_to_string(&report).await?, original);
            assert_eq!(commit_count(archive.remote(), "main"), before + 2);
            archive.assert_clean_and_pushed();
        }
        Ok(())
    }

    #[tokio::test]
    async fn roots_frontmatter_and_discovered_aliases_share_graph_nodes() -> Result<()> {
        let mut archive = TestArchiveRepo::new().await?;
        tokio::fs::write(
            archive.path().join("platforms.toml"),
            r#"
[[platforms]]
name = "pads"
kind = "etherpad"
enabled = false
match = '^(?P<origin>https://pads\.invalid)/(?P<pad>p/[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?'
archive_root = "pads"
"#,
        )
        .await?;
        tokio::fs::write(
            archive.path().join("roots.toml"),
            r#"
[[roots]]
url = 'https://pads.invalid/p/root#section'
[[roots]]
url = 'https://pads.invalid/p/root/export/etherpad'
"#,
        )
        .await?;
        archive.commit_fixture();
        // A partial selector match must not prevent loading the valid aliases.
        let root = Frontmatter {
            url: Url::parse("https://pads.invalid/p/root/export/etherpad?editor=1")?,
            title: None,
        };
        archive
            .write_document(
                "pads/legacy.md",
                root,
                concat!(
                    "[bad](https://pads.invalid/p/bad/extra)\n",
                    "[child](child#section)\n",
                    "[alias](child/export/etherpad)\n",
                ),
            )
            .await?;
        let supervisor = Supervisor::default();
        let service = bootstrap(supervisor.handle(), archive.path()).await?;
        let depths = service.monitored().await;
        let root = Url::parse("https://pads.invalid/p/root")?;
        assert_eq!(depths.len(), 2);
        assert_eq!(depths[&root].depth, 0);
        assert_eq!(
            depths[&Url::parse("https://pads.invalid/p/child")?].depth,
            1
        );
        service
            .update_document_links(&root, &[Url::parse("https://pads.invalid/p/child?edit")?])
            .await?;
        assert_eq!(depths, service.monitored().await);
        assert!(
            archive.path().join("pads/legacy.md").exists(),
            "disabled platform"
        );
        Ok(())
    }

    #[tokio::test]
    async fn startup_moves_archives_once_and_refuses_occupied_destinations() -> Result<()> {
        use crate::archive_repo::tests::commit_count;
        use crate::archive_repo::tests::sample_frontmatter;
        use tokio::fs;
        let mut archive = TestArchiveRepo::new().await?;
        fs::write(
            archive.path().join("platforms.toml"),
            r#"
[[platforms]]
name = "pads"
kind = "etherpad"
match = '^(?P<origin>https://example\.invalid)/(?P<pad>[^/?#]+)(?:/export/etherpad)?(?:[?#].*)?$'
archive_root = "pads"
[platforms.naming]
regex = '^https://example\.invalid/(?P<pad>[^/?#]+)$'
replacement = 'new/${pad}.md'
"#,
        )
        .await?;
        fs::write(
            archive.path().join("roots.toml"),
            "[[roots]]\nurl = 'https://example.invalid/other'\n",
        )
        .await?;
        // A legacy alias already at its configured path needs only a metadata edit.
        let in_place = archive.path().join("pads/new/other.md");
        fs::create_dir_all(in_place.parent().unwrap()).await?;
        // Only this relative link keeps the moved pad reachable on the first startup.
        let body_before = "# Body\n\nhttps://example.invalid/other/export/etherpad\n[pad](pad)\n";
        fs::write(
            &in_place,
            format!("---\nsource_url: https://example.invalid/other/export/etherpad\ntitle: Notes\nextra: keep\n---\n{body_before}"),
        )
        .await?;
        archive.commit_fixture();
        let mut alias = sample_frontmatter()?;
        alias.url.set_fragment(Some("section"));
        archive.write_document("old/pad.md", alias, "Body").await?;
        let target = "pads/new/pad.md";
        let supervisor = Supervisor::default();
        let _service = bootstrap(supervisor.handle(), archive.path()).await?;
        assert!(!archive.path().join("old/pad.md").exists());
        let original = fs::read_to_string(archive.path().join(target)).await?;
        let (stored, body) = markdown_frontmatter::parse::<Frontmatter>(&original)?;
        assert_eq!(stored, sample_frontmatter()?);
        assert_eq!(body, "Body");
        let raw = fs::read_to_string(&in_place).await?;
        let (fields, body) = markdown_frontmatter::parse::<toml::Table>(&raw)?;
        assert_eq!(
            fields["url"].as_str(),
            Some("https://example.invalid/other")
        );
        assert_eq!(fields["title"].as_str(), Some("Notes"));
        assert_eq!(fields["extra"].as_str(), Some("keep"));
        assert_eq!(body, body_before);
        assert_eq!(commit_count(archive.remote(), "main"), 5);
        archive.assert_clean_and_pushed();
        assert!(
            !archive
                .write_document(target, sample_frontmatter()?, "Body")
                .await?
        );
        let restart = Supervisor::default();
        bootstrap(restart.handle(), archive.path()).await?;
        assert_eq!(commit_count(archive.remote(), "main"), 5);

        archive
            .write_document("old/duplicate.md", sample_frontmatter()?, "Duplicate")
            .await?;
        let conflict = Supervisor::default();
        let result = bootstrap(conflict.handle(), archive.path()).await;
        assert!(
            result
                .err()
                .is_some_and(|e| e.to_string().contains("destination already exists"))
        );
        assert_eq!(
            fs::read_to_string(archive.path().join(target)).await?,
            original
        );
        assert!(archive.path().join("old/duplicate.md").exists());
        assert_eq!(commit_count(archive.remote(), "main"), 6);
        Ok(())
    }
}
