use crate::bootstrap::bootstrap;
use crate::supervisor::Supervisor;
use anyhow::Result;
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::sleep;

#[derive(Debug, Parser)]
#[command(
    name = "pad-sync",
    about = "Crawl pads and archive them into a git repository"
)]
pub struct Cli {
    #[arg(long, default_value = ".")]
    pub archive_repo: PathBuf,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    Serve,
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
        Command::Serve => {
            let supervisor = Supervisor::default();
            let _x = bootstrap(supervisor.handle(), &cli.archive_repo).await?;
            let handle = supervisor.handle();
            supervisor.handle().spawn({
                async move {
                    if handle
                        .token()
                        .run_until_cancelled(sleep(Duration::from_secs(30)))
                        .await
                        .is_some()
                    {
                        log::debug!("Cancel");
                        handle.token().cancel();
                    }
                    Ok(())
                }
            })?;
            supervisor.run().await?;
            Ok(())
        }
    }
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
