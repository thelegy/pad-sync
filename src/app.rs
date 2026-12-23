use crate::bootstrap::bootstrap;
use crate::supervisor::Supervisor;
use anyhow::Result;
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "pad-sync",
    about = "Crawl pads and archive them into a git repository"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    Serve {
        /// Path to the archive Git repository.
        archive_repo: PathBuf,
    },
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
        Command::Serve { archive_repo } => {
            let supervisor = Supervisor::default();
            let handle = supervisor.handle();
            supervisor.handle().spawn(async move {
                bootstrap(handle, archive_repo).await?;
                Ok(())
            })?;
            supervisor.run().await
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_requires_an_archive_path() {
        let error = Cli::try_parse_from(["pad-sync", "serve"]).unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );

        let cli = Cli::try_parse_from(["pad-sync", "serve", "."]).unwrap();
        assert!(
            matches!(cli.command, Command::Serve { archive_repo } if archive_repo == std::path::Path::new("."))
        );
    }

    #[test]
    fn completions_needs_no_archive() {
        Cli::try_parse_from(["pad-sync", "completions", "zsh"]).unwrap();
    }
}
