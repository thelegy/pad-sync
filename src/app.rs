use crate::backends::BackendRegistry;
use crate::config::WorkspaceConfig;
use crate::git_store::ArchiveRepo;
use crate::graph::GraphStore;
use crate::scheduler::Scheduler;
use anyhow::{Context, Result};
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use futures::stream::{self, StreamExt};
use log::{info, warn};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{signal, sync::RwLock};

#[derive(Debug, Parser)]
#[command(
    name = "pad-sync",
    about = "Crawl pads and archive them into a git repository"
)]
pub struct Cli {
    #[arg(long, default_value = ".")]
    pub archive_repo: PathBuf,

    #[arg(long, default_value_t = 4)]
    pub max_parallel_fetches: usize,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    Serve,
    Once,
    Validate,
    Completions {
        #[arg(value_enum)]
        shell: CompletionShell,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CompletionShell {
    Bash,
    Zsh,
    Fish,
    PowerShell,
    Elvish,
}

pub async fn run() -> Result<()> {
    env_logger::init();

    let cli = Cli::parse();
    match cli.command {
        Command::Completions { shell } => {
            generate_completions(shell);
            Ok(())
        }
        Command::Validate => {
            let workspace = WorkspaceConfig::load(&cli.archive_repo).await?;
            info!("loaded {} platforms", workspace.platforms.len(),);
            Ok(())
        }
        Command::Once => {
            let context = AppContext::load(cli.archive_repo).await?;
            let mut graph = context.graph.clone();
            let _ = run_once(&context, &mut graph, cli.max_parallel_fetches).await?;
            Ok(())
        }
        Command::Serve => {
            let context = AppContext::load(cli.archive_repo).await?;
            let mut graph = context.graph.clone();
            loop {
                let sleep_for = run_once(&context, &mut graph, cli.max_parallel_fetches).await?;
                tokio::select! {
                    _ = signal::ctrl_c() => break,
                    _ = tokio::time::sleep(sleep_for) => {}
                }
            }
            Ok(())
        }
    }
}

struct AppContext {
    workspace: WorkspaceConfig,
    repo: RwLock<ArchiveRepo>,
    repo_path: Arc<PathBuf>,
    backend_registry: Arc<BackendRegistry>,
    graph: GraphStore,
}

impl AppContext {
    async fn load(repo_root: PathBuf) -> Result<Self> {
        let repo = ArchiveRepo::new(&repo_root).await?;
        let roots = repo.get_roots().await?;
        let repo = RwLock::new(repo);
        let workspace = WorkspaceConfig::load(&repo_root).await?;
        let scanned = repo.write().await.scan_documents().await?;
        let now = unix_now();
        let graph = GraphStore::default().seed_from_workspace(
            &workspace,
            &roots,
            &repo_root,
            crate::graph::ArchiveState::default(),
            scanned,
            now,
        )?;
        Ok(Self {
            workspace,
            repo,
            repo_path: Arc::new(repo_root),
            backend_registry: Arc::default(),
            graph,
        })
    }
}

async fn run_once(
    context: &AppContext,
    graph: &mut GraphStore,
    max_parallel_fetches: usize,
) -> Result<Duration> {
    let now = unix_now();
    let batch = Scheduler::select_batch(graph, now, max_parallel_fetches);
    if batch.is_empty() {
        let sleep_for = Scheduler::sleep_duration(graph, now);
        return Ok(sleep_for);
    }

    info!("fetching {} document(s)", batch.len());
    let workspace = context.workspace.clone();
    let registry = &context.backend_registry;
    let mut repo = context.repo.write().await;

    let results = stream::iter(batch.into_iter().map(|url| {
        let workspace = workspace.clone();
        let registry = registry.clone();
        async move {
            let platform = workspace
                .platform_for_url(&url)
                .context("no matching platform for url")?;
            let backend = registry.backend_for_kind(&platform.kind)?;
            let snapshot = backend.fetch_legacy(platform, &url).await;
            Ok::<_, anyhow::Error>((url, snapshot))
        }
    }))
    .buffer_unordered(max_parallel_fetches.max(1))
    .collect::<Vec<_>>()
    .await;

    for outcome in results {
        let (url, snapshot) = outcome?;
        match snapshot {
            Ok(snapshot) => {
                let discovered = graph.record_success(
                    &workspace,
                    &context.repo_path,
                    &url,
                    snapshot.title,
                    snapshot.markdown,
                    snapshot.links,
                    now,
                )?;
                if let Some(node) = graph.documents.get(&url) {
                    repo.write_document(node).await?;
                }
                if !discovered.is_empty() {
                    info!("discovered {} new links from {}", discovered.len(), url);
                }
            }
            Err(err) => {
                warn!("failed to fetch {}: {}", url, err);
                graph.record_failure(&workspace, &url, now)?;
            }
        }
    }

    let reachable = graph.reachable_urls();
    let mut removed = Vec::new();
    for (url, node) in graph.documents.iter() {
        if node.is_root {
            continue;
        }
        if !reachable.contains(url) {
            removed.push((url.clone(), node.archive_path.clone()));
        }
    }
    for (_, path) in &removed {
        repo.delete_document(path).await?;
    }
    for (url, _) in removed {
        graph.documents.remove(&url);
    }
    Ok(Scheduler::sleep_duration(&graph, now))
}

fn generate_completions(shell: CompletionShell) {
    use clap_complete::{generate, shells};

    let mut cmd = Cli::command();
    let mut stdout = std::io::stdout();
    match shell {
        CompletionShell::Bash => generate(shells::Bash, &mut cmd, "pad-sync", &mut stdout),
        CompletionShell::Zsh => generate(shells::Zsh, &mut cmd, "pad-sync", &mut stdout),
        CompletionShell::Fish => generate(shells::Fish, &mut cmd, "pad-sync", &mut stdout),
        CompletionShell::PowerShell => {
            generate(shells::PowerShell, &mut cmd, "pad-sync", &mut stdout)
        }
        CompletionShell::Elvish => generate(shells::Elvish, &mut cmd, "pad-sync", &mut stdout),
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
