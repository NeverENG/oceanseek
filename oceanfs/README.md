# OceanFS

A Linux workspace filesystem for [OceanSeek #15](https://github.com/oceanbase/oceanseek/issues/15).
The CLI supports import, fork, listing, writable Linux mounts, unmount and drop.
The default layout uses native database forks. The experimental [layered layout](#shared-workspaces)
lets many workspaces share one physical database.
See [the current design and ten acceptance scenarios](DESIGN.md).
The [design vision](VISION.md) follows a group of agents starting from the same
project version. [ADR 0001](decisions/0001-agent-workspace-runtime.md) describes
the proposed single-database layout, resource budgets and cross-node handoff.
[ADR 0002](decisions/0002-single-node-read-sharing.md) covers change tracking
and shared reads. [ADR 0003](decisions/0003-single-node-runtime.md) defines
operation ordering and resource ownership for the proposed single-host runtime.
Mount workers currently execute reads independently.

```text
workspace name  →  oceanfs_catalog.volumes  →  volume database
                                                  ├── entries (parent_id, name) → file_id
                                                  └── files   (id) → attributes + LONGBLOB
```

In the default layout the catalog stays outside the fork. Each volume uses a generated SQL identifier.
The mount worker binds the workspace to a single volume during startup. Its Linux adapter handles FUSE
requests and caching. A `VolumeSession` holds the physical volume, owns the
connection pool and commits file and directory changes. Native file operations bypass the catalog. A directory cursor keeps up to 512 rows between replies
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
MySQL-mode tenant. The login needs database and table creation, DML, database deletion and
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
| `oceanfs fork main trial` | Inherit the source layout and publish the new name |
| `oceanfs list` | Print published names and current mount paths in binary name order |
| `oceanfs mount main ./work` | Start a writable Linux FUSE session. Use `--read-only` for inspection |
| `oceanfs unmount ./work` | Unmount without removing the volume |
| `oceanfs drop trial` | Retire an unmounted name and reclaim unreferenced storage on Linux |

Keep the input unchanged for the duration of import. Each directory is sorted
by raw filename bytes before assigning consecutive sibling IDs. Inserts batch
up to 256 files with a 1 MiB content budget. Larger regular files start with an
empty LOB and use 1 MiB `LOB_WRITEAPPEND` segments. Symlinks store the literal
target. Special files fail the import.

## Shared workspaces

Choose the layout once at import. Both batched import and `--direct` support
`--layered`. Existing workspaces retain their layout. Upgrade all workers and
the [catalog](#upgrading-an-earlier-draft) first if using an earlier release.

```sh
./target/release/oceanfs import --layered ./input base
./target/release/oceanfs fork base agent-a
./target/release/oceanfs fork base agent-b
mkdir -p ./work
./target/release/oceanfs mount agent-a ./work
printf 'new file\n' > ./work/note
./target/release/oceanfs fork agent-a checkpoint
./target/release/oceanfs unmount ./work
./target/release/oceanfs drop agent-a
```

The import creates two data tables, `entries` and `files`, keyed by layer
and then by the original primary key. Layer zero is the immutable root.
Each workspace sees the root, at most one shared delta and at most one
private delta. Lookup and enumeration resolve names and objects separately.
A name with `file_id=0` masks an inherited entry. Reads use the mount's view.
Each write locks the workspace binding, refreshes the view and commits before
replying. The first committed edit allocates a private layer. Workers lease
IDs in ranges of 256 from one `oceanfs_catalog.stores` row per physical database.

- A clean fork inserts one catalog binding. It creates no database or file rows.
  If the CLI loses the commit response, check the target with `list` and verify
  its identity before retrying. The name can already be published.
- A fork with a private layer freezes it in place. When a shared delta already
  exists, OceanFS first copies its missing, still-visible rows into the private
  layer inside the publication transaction. This can block writers during a
  large merge. While unlinked files are pinned, the child receives its own
  merged delta without those handles. The parent's layer stays writable.
- Copy-on-write operates on whole objects. Full replacement and truncation
  to zero skip the inherited body. A first partial write, rename or attribute
  change can copy an entire inherited LOB within OceanSeek.
- The ID printed by `drop --defer` identifies the binding. Treat it as opaque.
  Recovery keeps shared layers until their last reference is gone. The last
  binding owns database cleanup, even if the original import was dropped first.

This path requires one Linux host and a single mount per workspace. Separate
workspaces in a store can be mounted concurrently. Keep direct SQL writes
out of the data tables. See [Layer and View](LAYERS.md) for the invariants.

## Full Direct Load

```sh
./target/release/oceanfs import --direct ./input template
./target/release/oceanfs fork template trial
```

Use this option on a trusted OceanSeek shared-storage endpoint with TCP,
Full Direct Load and LOCAL INFILE enabled. The CLI disables automatic Unix
socket selection for this import. It walks the tree once, streams two
ordered tables over two connections and publishes only after both succeed.
The one-shot handlers supply bytes from the walk and never open a path
requested by the server. The two statements request a ten-minute timeout.
There is no intermediate file or tenant-wide merge.

[Local measurements](PERFORMANCE.md#full-direct-load) show the trade-off.
Ordinary import is faster on the small fixture. Direct load can make the
initial LOB blocks immediately shareable across many branches. A server
that allows fallback can use conventional loading. Verify physical block
IDs before relying on reuse.

Each escaped file must fit in one 64 MiB parser record, with 256 bytes
reserved for attributes. NUL, tab, newline, carriage return and backslash
each take two bytes. Use ordinary import for larger records. A failed load
leaves the name unpublished. Inspect the volume with `recover` on Linux.

## Volume lifecycle

Run all control commands on one Linux host in the same mount and network
namespaces, using one dedicated tenant and one CLI version. The kernel
tracks mounts and releases the per-workspace abstract socket on process exit.
For native database forks, the catalog tracks a fork's source until the target is published or reclaimed.
Distinct forks can build concurrently. The unique workspace key arbitrates
competing names. A rejected build may leave an unpublished volume.

A new native branch can serve files before OceanSeek allows it to be forked again.
Only the explicit unfinished-destination rejection (4179) triggers a retry,
using the same target ID and up to two minutes of backoff. The snapshot
is taken when OceanSeek accepts the fork. Writes during the wait may be
included. If every attempt receives this rejection, OceanFS removes the
unpublished registration to release its hold on the source. A lost DDL
response leaves the registration for explicit recovery and is never retried.

`drop` refuses mounted volumes and volumes with a pending fork. Unmount first,
including after a mount worker has died. Once the name is retired, a new
`fork` can reuse it with a different registration ID. Database reclamation can lag
behind name removal. The command waits for physical database deletion and
catalog cleanup. Immediately after a fork, server-side locks can keep it
waiting for minutes. If a command loses its response, **do not retry deletion
by name**. Inspect `list` and the old volume ID in the error.

- `oceanfs recover` lists unpublished registrations without changing them.
  A record with `retired: false` can still be building.
- `oceanfs recover <volume-id>` permanently discards that unpublished volume,
  including a partial import or fork, or finishes an interrupted drop.
  Confirm the build and any server-side DDL have stopped first. Use the exact
  ID returned by the diagnostic command, including the `ofs_v_` prefix. Published, mounted, locally locked,
  referenced and unknown IDs are rejected. Never sweep by database prefix.

For a scheduler that owns cleanup, `drop --defer` performs the same safety
checks and commits retirement, then prints the exact ID. Physical storage
and the catalog row remain until the scheduler calls `recover`. There is no
background worker. Persist the ID before scheduling cleanup.

```sh
old=$(oceanfs drop --defer trial) || exit 1
oceanfs fork main trial
# Later, off the branch creation path
oceanfs recover "$old"
```

### Upgrading an earlier draft

Fresh imports create the catalog. For a previous catalog without these two
columns, stop old workers and builders, resolve any pending forks, and run
this once before upgrading all clients. Per-volume tables are unchanged.

```sql
ALTER TABLE oceanfs_catalog.volumes
  ADD COLUMN source_id BINARY(16) NULL,
  ADD COLUMN retired_at TIMESTAMP(6) NULL DEFAULT NULL;
```

For a catalog that already has `source_id` and `retired_at`, native workspaces
also run without the following migration. Before the first layered import,
stop older clients and add these columns once if absent. New catalogs include
them automatically. The first layered import creates the allocator table.
Never run earlier binaries against layered workspaces. They can drop a
physical database that other bindings still reference.

```sql
ALTER TABLE oceanfs_catalog.volumes
  ADD COLUMN store_id BINARY(16) NULL,
  ADD COLUMN shared_layer BIGINT UNSIGNED NULL,
  ADD COLUMN head_layer BIGINT UNSIGNED NULL;
```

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

Use one mount per workspace in a single mount namespace. Multiple local processes
can share that mount. Send all writes through it. The kernel caches positive and
negative lookups and attributes for 60 seconds and can retain file pages,
directory listings and symlink targets across opens. Out-of-band SQL writes
have no invalidation channel. Mount status comes from the calling process's
Linux mount namespace. A busy mount is left intact on unmount failure.

## Write semantics

Mounted database operations default to a 30-second deadline. Set
`OCEANFS_IO_TIMEOUT_MS` to a positive integer in milliseconds before
mounting to override it. Pool checkout and all statements in one operation
share the budget, including commit or rollback. Workspace resolution and
volume initialization each get a startup budget. Import, fork and drop
have separate lifecycles. This is not a wall-clock limit on a system call.
Linux can issue several FUSE requests, and requests can wait on local locks.

A timeout before COMMIT returns `ETIMEDOUT` and discards the connection
if one was acquired. The server may still be rolling back the transaction.
A timeout during COMMIT follows the same recovery procedure as a lost reply.

Each FUSE write commits its content and attributes in one database transaction
before replying. A large system call may span several requests. Kernel
writeback caching is disabled. An append at EOF uses OceanSeek
`LOB_WRITEAPPEND` under the file or workspace lock. Linux resolves the append offset.
Only the MariaDB compatibility path uses `CONCAT` for append. Ambiguous
commits are never retried. A statement failure before COMMIT fails that
request. Later requests can use a fresh connection. Any error returned
by COMMIT terminates the affected mount worker. Linux may still have
cached the old file length or pathname. Stop using the mount, close its
descriptors, unmount and remount. Verify the result of all in-flight
changes before deciding whether to retry. A failed write may have committed.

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
Open files remain accessible through their existing handles after unlink or
replacement and report a link count of zero. Writable mounts count both
kernel lookup references and open handles, including the lookup held by
`O_PATH`. Linux may deliver FORGET and RELEASE asynchronously. The final
reference triggers deletion of the file and its private entry.

A fork inherits no handles. OceanFS removes detached objects from the child
before publishing it. After a worker crash, unmount the disconnected mount
and mount again. Even a read-only mount needs DELETE permission during
startup if detached rows remain. An external lazy unmount can leave a
worker serving old descriptors. Close them before mounting or dropping the
volume.

Stop all earlier workers before upgrading. Existing native tables are unchanged.
Earlier drafts left no marker for detached files, so this cleanup cannot
identify those historical rows. Do not mix worker versions on a volume.

## Opt-in CLI tests

The [single-host plan](ACCEPTANCE.md) separates these regression tests from
the planned checks for shared reads across workspaces.

Set `OCEANFS_TEST_URL` to a disposable tenant. Tests use unique names. Lifecycle tests delete their own volumes.
Other tests may leave volumes for inspection. The first test also works against local MySQL 8.4.
Mount tests require Linux FUSE. MariaDB can exercise the first five paths
with a small input tree. The final five tests need native OceanSeek features.

```sh
cargo test --locked --test oceanseek import_and_list -- --ignored
cargo test --locked --test oceanseek read_only_mount -- --ignored
cargo test --locked --test oceanseek writable_mount -- --ignored
cargo test --locked --test oceanseek concurrent_replace_and_unlink -- --ignored
cargo test --locked --test oceanseek lifecycle_recovery -- --ignored
cargo test --locked --test oceanseek stream_and_fork -- --ignored
cargo test --locked --test oceanseek fork_while_mounted -- --ignored
cargo test --locked --test oceanseek detached_file_recovery -- --ignored
cargo test --locked --test oceanseek branch_lifecycle -- --ignored
cargo test --locked --test oceanseek direct_import -- --ignored
```

The layered integration tests check catalog and data rows directly. They cover
concurrent first writes, folding a shared delta, open unlinked files, rollback
on a duplicate name, name reuse, racing a write against fork, worker death and final cleanup.
The shell walkthrough accepts the same import flags as the CLI.

```sh
cargo test --locked --test oceanseek layered_ -- --ignored --test-threads=1
OCEANFS_URL="$OCEANFS_TEST_URL" sh tests/acceptance.sh target/release/oceanfs --layered
OCEANFS_URL="$OCEANFS_TEST_URL" sh tests/acceptance.sh target/release/oceanfs --layered --direct
```

For [stall, disconnect and lost-response tests](PERFORMANCE.md#transaction-fault-injection)
use a local disposable tenant with a plaintext TCP test URL and Python 3.
The script starts a loopback-only relay for the mount. It creates six
uniquely named volumes and leaves them available for inspection.

```sh
python3 tests/faults.py target/release/oceanfs
python3 tests/faults.py target/release/oceanfs --layered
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

Run the ten #15 scenarios as a single black-box walkthrough on Linux with
standard shell utilities and `sha256sum`. It starts a fresh mount process for
the persistence check and uses a generated fixture. It prints the temporary
path and workspace names for inspection. On failure, check for live mounts
before removing any fixture files.

```sh
cargo build --locked
OCEANFS_URL="$OCEANFS_TEST_URL" sh tests/acceptance.sh
```

## Performance

Run the [local #15 benchmark](PERFORMANCE.md) with a release build. It measures
one validated import and three distinct fork-to-read trials. Use
[`--layered`](PERFORMANCE.md#shared-workspace-forks) for logical branches. The
optional native block inventory needs access to OceanSeek virtual tables.

## Remaining work

Measure physical storage amplification after compaction and run the official
ranking workload.
