# OceanFS

A Linux workspace filesystem for [OceanSeek #15](https://github.com/oceanbase/oceanseek/issues/15).
The draft supports import, native database fork and listing published workspaces. See [the design](DESIGN.md)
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

Set `OCEANFS_URL` to the MySQL URL of a local, dedicated OceanSeek
MySQL-mode tenant. The login needs database and table creation, DML and
`FORK DATABASE` privileges. The minimal client build uses no TLS. Use a local
connection and keep credentials out of command arguments.

```sh
# Example endpoint. Supply credentials through your local environment.
export OCEANFS_URL='mysql://user@127.0.0.1:2881/'
cargo build --release --locked
./target/release/oceanfs import ./input main
./target/release/oceanfs fork main trial
./target/release/oceanfs list
```

Expected output on a fresh tenant

```json
[{"mounted":false,"mountpoint":null,"name":"main"},{"mounted":false,"mountpoint":null,"name":"trial"}]
```

| Command | Current behavior |
| --- | --- |
| `oceanfs import ./input main` | Load a read-only directory tree and publish the volume |
| `oceanfs fork main trial` | Execute one native fork and publish after a root probe |
| `oceanfs list` | Print published names in binary name order. All volumes are unmounted in this draft |
| `oceanfs mount main ./work` | Pending Linux FUSE session support |
| `oceanfs unmount ./work` | Pending session teardown |
| `oceanfs drop trial` | Pending lifecycle checks and removal |

Keep the input unchanged for the duration of import. Each directory is sorted
by raw filename bytes before assigning consecutive sibling IDs. Inserts batch
up to 256 files with a 1 MiB content budget. Larger regular files start with an
empty LOB and use 1 MiB `LOB_WRITEAPPEND` segments. Symlinks store the literal
target. Special files fail the import.

Pending commands exit nonzero. A failed build can leave a registered volume
without a name. Check the volume ID in the error and the catalog before retrying.
The unique workspace constraint arbitrates concurrent publication. This draft
does not automatically reclaim losing volumes or retry ambiguous DDL.

## Opt-in CLI tests

Set `OCEANFS_TEST_URL` to a disposable tenant. Tests use unique names and
leave volumes in place. The first test also works against local MySQL 8.4.
The second requires native OceanSeek features.

```sh
cargo test --locked --test oceanseek import_and_list -- --ignored
cargo test --locked --test oceanseek stream_and_fork -- --ignored
```

The first test removes its input after import, then checks binary content,
directory pagination, symlinks and failure visibility. The second appends
multiple binary chunks and checks fork isolation after a source update.

## Remaining work

Implement the mount service and file operations, wire directory offsets and
invalidation, and add safe teardown. Validate readiness and recovery on
OceanSeek before running the #15 suite.
