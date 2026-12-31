use clap::{Parser, Subcommand};
use oceanfs::catalog::Workspace;
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser)]
#[command(
    version,
    about = "OceanSeek-backed workspaces (draft CLI, execution pending)"
)]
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

fn main() -> ExitCode {
    let _cli = Cli::parse();
    eprintln!("oceanfs: command execution is not implemented in this draft");
    ExitCode::FAILURE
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
