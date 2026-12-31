use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use mysql_async::{Conn, Opts};
use oceanfs::{
    Source,
    catalog::{self, Workspace},
    create,
};
use serde_json::json;
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser)]
#[command(version, about = "OceanSeek-backed workspaces")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, PartialEq, Subcommand)]
enum Command {
    /// Import a directory into a new workspace.
    Import {
        input: PathBuf,
        workspace: Workspace,
    },
    /// Mount a workspace on Linux.
    Mount {
        workspace: Workspace,
        mountpoint: PathBuf,
    },
    /// Branch a workspace at the database snapshot.
    Fork {
        source: Workspace,
        target: Workspace,
    },
    /// List published workspaces and mount status.
    List,
    /// Detach a mount without deleting its volume.
    Unmount { mountpoint: PathBuf },
    /// Remove an unmounted workspace.
    Drop { workspace: Workspace },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("oceanfs: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn connect() -> Result<Conn> {
    let url =
        std::env::var("OCEANFS_URL").context("set OCEANFS_URL to the OceanSeek MySQL endpoint")?;
    let opts = Opts::from_url(&url).map_err(|_| anyhow::anyhow!("invalid OCEANFS_URL"))?;
    Ok(Conn::new(opts).await?)
}

async fn run(command: Command) -> Result<()> {
    match command {
        Command::Import { input, workspace } => {
            create(&mut connect().await?, &workspace, Source::Tree(&input)).await?;
        }
        Command::Fork { source, target } => {
            let mut db = connect().await?;
            let parent = catalog::resolve(&mut db, &source)
                .await?
                .with_context(|| format!("unknown workspace: {}", source.as_str()))?;
            create(&mut db, &target, Source::Branch(parent)).await?;
        }
        Command::List => {
            // This CLI cannot create a mount yet. Join session state here when
            // the mount service lands.
            let rows: Vec<_> = catalog::names(&mut connect().await?)
                .await?
                .into_iter()
                .map(|name| json!({"name": name, "mounted": false, "mountpoint": null}))
                .collect();
            serde_json::to_writer(std::io::stdout().lock(), &rows)?;
            println!();
        }
        Command::Mount { .. } | Command::Unmount { .. } | Command::Drop { .. } => {
            bail!("mount, unmount and drop are not implemented yet")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn challenge_command_contract() {
        let main = "main".parse::<Workspace>().unwrap();
        let trial = "trial".parse::<Workspace>().unwrap();
        let cases = [
            (
                "import ./input main",
                Command::Import {
                    input: "./input".into(),
                    workspace: main.clone(),
                },
            ),
            (
                "mount main ./work",
                Command::Mount {
                    workspace: main.clone(),
                    mountpoint: "./work".into(),
                },
            ),
            (
                "fork main trial",
                Command::Fork {
                    source: main,
                    target: trial.clone(),
                },
            ),
            ("list", Command::List),
            (
                "unmount ./test",
                Command::Unmount {
                    mountpoint: "./test".into(),
                },
            ),
            ("drop trial", Command::Drop { workspace: trial }),
        ];
        for (args, expected) in cases {
            let argv = std::iter::once("oceanfs").chain(args.split_whitespace());
            assert_eq!(Cli::try_parse_from(argv).unwrap().command, expected);
        }
        for args in ["fork main", "drop", "list trial", "mount main"] {
            assert!(
                Cli::try_parse_from(std::iter::once("oceanfs").chain(args.split_whitespace()))
                    .is_err()
            );
        }
    }
}
