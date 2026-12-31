# OceanFS

A Linux workspace filesystem for [OceanSeek #15](https://github.com/oceanbase/oceanseek/issues/15).
This draft establishes the storage and CLI contracts. See [the design](DESIGN.md)
for the target architecture and the ten acceptance scenarios.

```text
workspace name  →  oceanfs_catalog.volumes  →  volume database
                                                  ├── entries (parent_id, name) → file_id
                                                  └── files   (id) → attributes + LONGBLOB
```

The catalog stays outside the fork. Each volume uses a generated SQL identifier.
The storage API takes a mysql_async connection so the caller can scope connection
use to one operation. A directory cursor keeps up to 512 rows between replies
without retaining a connection. Only the PLUS projection joins file attributes.

## Try the draft

Use stable Rust with Cargo from the oceanfs directory. The Linux build includes
fuser with its default features disabled. The other modules also build on macOS.

```sh
cargo build --locked
cargo run --locked -- --help
cargo test --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
```

All six commands parse their arguments. Execution currently reports an error
and exits with status 1. No CLI invocation creates a database or a mount yet.

| Command | Intended operation |
| --- | --- |
| `oceanfs import ./input main` | Import a tree and publish the volume |
| `oceanfs mount main ./work` | Start a Linux FUSE session |
| `oceanfs fork main trial` | Fork the database and publish the branch |
| `oceanfs list` | List published names and live mounts |
| `oceanfs unmount ./work` | Detach a session and keep its volume |
| `oceanfs drop trial` | Unpublish and remove an idle volume |

## Opt-in storage test

Use a fresh, disposable local OceanSeek MySQL-mode tenant with CREATE DATABASE
and FORK DATABASE privileges. Set OCEANFS_TEST_URL to its MySQL connection URL
in the environment. The minimal driver build uses no TLS. Use a local connection.

```sh
cargo test --locked --test oceanseek -- --ignored
```

This test creates the catalog and two fixed-ID volumes. It checks publication,
binary directory names, switching to PLUS mid-scan and isolation of a fork
from a subsequent source update. It leaves the databases for inspection.
Use a fresh tenant for each run.

## Remaining work

Connect the CLI to the daemon, implement import and file operations, and wire
the Linux mount callbacks, directory offsets and invalidation. Validate fork
readiness, recovery and teardown on OceanSeek before running the #15 suite.
