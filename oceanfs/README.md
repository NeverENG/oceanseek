# OceanFS

A Linux workspace filesystem for [OceanSeek #15](https://github.com/oceanbase/oceanseek/issues/15).
The draft supports import, native database fork, listing and writable Linux mounts. See [the design](DESIGN.md)
for the target architecture and the ten acceptance scenarios.

```text
workspace name  →  oceanfs_catalog.volumes  →  volume database
                                                  ├── entries (parent_id, name) → file_id
                                                  └── files   (id) → attributes + LONGBLOB
```

The catalog stays outside the fork. Each volume uses a generated SQL identifier.
The mount worker resolves the workspace once. Its Linux adapter handles FUSE
requests and caching. A `VolumeSession` holds the physical volume, owns the
connection pool and commits file and directory changes. File operations do
not query the catalog. A directory cursor keeps up to 512 rows between replies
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
| `oceanfs list` | Print published names and current mount paths in binary name order |
| `oceanfs mount main ./work` | Start a writable Linux FUSE session. Use `--read-only` for inspection |
| `oceanfs unmount ./work` | Unmount without removing the volume |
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

## Linux mounts

Use a Linux host with access to `/dev/fuse` and install the distribution's
`fuse3` package for unprivileged mounts. Choose an empty directory with a
UTF-8 path. Names inside the volume may contain arbitrary Linux filename bytes.

```sh
mkdir ./work
./target/release/oceanfs mount main ./work
./target/release/oceanfs list
ls -la ./work
printf 'hello\n' > ./work/note
printf 'again\n' >> ./work/note
rg --files ./work
./target/release/oceanfs unmount ./work
```

The CLI waits for the kernel handshake and a successful root stat. Each
mount runs in a separate worker with four FUSE threads and up to four
connections. The kernel enforces Unix permissions and the optional read-only flag.
The owner is the mounting user. Raw symlink targets are preserved, including
those that resolve outside the mount. Only use trusted trees or an isolated
environment.

Use one mount per volume in a single mount namespace. Multiple local processes
can share that mount. Send all writes through it. The kernel caches positive and
negative lookups and attributes for 60 seconds and can retain file pages,
directory listings and symlink targets across opens. Out-of-band SQL writes
have no invalidation channel. Mount status comes from the calling process's
Linux mount namespace. A busy mount is left intact on unmount failure.

## Write semantics

Each FUSE write commits its content and attributes in one database transaction
before replying. A large system call may span several requests. Kernel
writeback caching is disabled. An append at EOF uses OceanSeek
`LOB_WRITEAPPEND` after locking the file row. Linux resolves the append offset.
Only the MariaDB compatibility path uses `CONCAT` for append. Ambiguous
commits are never retried.

| Operation | Current behavior |
| --- | --- |
| Complete replacement or truncate to zero | Assign a binary value directly |
| Overwrite in the middle | Preserve both untouched slices with server-side SUBSTR and CONCAT |
| Shorten to a nonzero size | Keep a prefix with SUBSTR |
| Extend or write past EOF | Append zero bytes before the payload |
| Rename over an existing file | Replace the name atomically. Existing handles keep the old object until release |

SQL expressions may rebuild the entire result. The draft bounds splice and
nonzero shrink results at 64 MiB and zero filling at 16 MiB per request.
Larger requests in those paths return EFBIG. Server packet and transaction
limits may be lower. Ordinary sequential append and truncate-to-zero avoid
these rebuild limits. Sparse allocation, hard links, writable mmap, owner
changes and full POSIX compatibility are outside the current contract.
A crash or fork during the lifetime of an unlinked open file may leave an
unreferenced object pending reclamation.

## Opt-in CLI tests

Set `OCEANFS_TEST_URL` to a disposable tenant. Tests use unique names and
leave volumes in place. The first test also works against local MySQL 8.4.
Mount tests require Linux FUSE. MariaDB can exercise the first three paths
with a small input tree. The final two tests need native OceanSeek features.

```sh
cargo test --locked --test oceanseek import_and_list -- --ignored
cargo test --locked --test oceanseek read_only_mount -- --ignored
cargo test --locked --test oceanseek writable_mount -- --ignored
cargo test --locked --test oceanseek stream_and_fork -- --ignored
cargo test --locked --test oceanseek fork_while_mounted -- --ignored
```

The writable test compares binary edits with a byte-vector model, checks
concurrent appends and open-file replacement, and verifies persistence on
remount. The mounted fork test appends through an open parent handle across
the snapshot, overwrites bytes across a 256 KiB boundary in the child,
shrinks it and compares both files after remounting. Run the native suite
against a dedicated OceanSeek tenant with Linux FUSE available.

```sh
cargo test --locked --test oceanseek -- --ignored --test-threads=1
```

## Remaining work

Coordinate safe workspace drop and orphan recovery. Measure physical
storage amplification after compaction and run the full #15 acceptance suite.
