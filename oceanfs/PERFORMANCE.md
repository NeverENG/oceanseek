# OceanFS performance notes

These are local [#15](https://github.com/oceanbase/oceanseek/issues/15) experiments.
The organizers supply the ranking workload. No official score is implied.

## Reproduce the timing run

Use a disposable, empty MySQL-mode tenant, a Linux FUSE host and Python 3.12.
Set `OCEANFS_URL` as in the [README](README.md). Run from `oceanfs/`.

```sh
cargo build --release --locked
python3 tests/benchmark.py target/release/oceanfs
```

The script prints JSON lines including the fixture directory and workspace.
Keep the four volumes for inspection. After testing, unmount any remaining
mounts and use `drop` on the three generated suffixes and then the base.
The script never recursively deletes a potentially mounted directory.

- The seed is 15. The 32 MiB fixture includes 2,048 files of 4 KiB each,
  16 files of 1 MiB, one 8 MiB file, an empty file, an empty directory and a
  relative symlink. The probe is `d0/f0` (4 KiB).
- Time one import until CLI exit. Rename the input, mount and compare the
  full path, type, size, SHA-256 and symlink manifest before reporting.
- Keep the base mounted. Time each new CLI fork through mount and an exact
  byte comparison of the first read. Validate the complete branch and
  unmount before the next trial. A failure aborts the run before the median.
- Each child adds `added`, overwrites `d0/f1` and deletes `d0/f2`. Each
  operation involves a 4 KiB file. Verify each changed manifest and check
  the original again. Generation and full validation are outside timing.

### Release build on Linux arm64

Observed on Linux 6.12, 6 vCPUs, 14 GiB VM, real FUSE, OceanSeek 4.6.3.1
in shared storage mode, three LogService processes and MinIO on the same
host. The new tenant had 2 CPUs and 2 GiB. The first run used the normal
synchronous CLI, default tenant settings and no measurement hooks.

Import took **1,646.90 ms (19.43 MiB/s)**. Timings include process startup
and connection setup. All three manifests passed.

| Trial | Fork ms | Mount ms | First read and compare ms | Total ms |
|---|---:|---:|---:|---:|
| 1 | 220.838 | 6.822 | 5.301 | 232.960 |
| 2 | 155.713 | 5.829 | 6.141 | 167.684 |
| 3 | 153.892 | 6.502 | 5.220 | 165.613 |

Median **167.684 ms**. Fork accounts for 93% of the middle trial.
This fixture gives little reason to complicate the FUSE read path.

Two verification runs with the final CLI used the **populated** tenant.
With shorter upload and checkpoint intervals, import reached 22.23 MiB/s
and the median was 237.38 ms. After restoring the original settings, import
took 1.622 s (19.73 MiB/s). The trials took 236.118, 165.662 and 390.223 ms
(median 236.118 ms). Both passed all comparisons. These runs have different
cache and background conditions from the empty-tenant run.

## Storage experiment

Measure the physical IDs referenced by the four volume databases on one
observer and one user log stream. Count each complete `macro_block_id` once
at its reported `occupy_size`, including data and metadata blocks for
`entries`, `files` and both internal LOB tablets. The
[virtual table](../src/observer/virtual_table/ob_all_virtual_tablet_sstable_macro_info.cpp#L460)
prints the full identity. The block index alone is insufficient.
Reuse is the fraction of child reference bytes whose IDs also occur on
the base. It is measured independently of net storage growth.

This measures visible SSTable occupancy. It excludes memtables, logs,
catalog, allocator slack, replicas and obsolete objects awaiting GC.
It cannot predict billed object storage. The view can include old versions,
and the set changes during compaction. Never infer zero growth from absent
child tablets.

| Source when forked | Before B | Forked B | Edited B | Fork delta B | Edit delta B | Sum B | Child reuse at fork |
|---|---:|---:|---:|---:|---:|---:|---:|
| Private blocks after minor freeze | 33,704,457 | 134,813,826 | 134,819,708 | 101,109,369 | 5,882 | 101,115,251 | 0% |
| Shared Major present | 67,370,101 | 67,370,101 | 67,375,988 | 0 | 5,887 | 5,887 | 100% |

These are separate diagnostic runs with the same input and edits. The
private run grew from 25 to 100 distinct blocks. A sample while fork tasks
were pending still showed only the 25 parent blocks. The edited reading
was repeated after flush, before later compaction changed the inventory.

The second run waited **242 s** between import and the initial sample
after requesting a tenant major freeze. The four source tablets had shared
Major blocks while tenant compaction was still running. The base retained
25 private and 25 shared blocks. All 100,996,923 child reference bytes
matched base IDs. After edits 137 references mapped to 62 unique blocks.
The edited inventory was unchanged after tenant compaction finished.
The second run's import took 1.535 s and median fork-to-read took 1.063 s
under compaction load. The extra preparation and retained source bytes
matter when comparing end-to-end cost.

A separate second-generation probe used one edited child of the private
run as a source. Three more children matched it byte for byte. Seventeen
blocks (25,191,368 bytes) occurred in all four volumes. The children reused
75,574,104 of 101,085,447 referenced bytes (74.76%). This is useful for
repeated branching from an existing stable snapshot.

[Major and Minor selection](../src/storage/ddl/ob_tablet_fork_task.cpp#L925)
checks shared storage, SCN, unresolved rows and the upper transaction version.
A private or unsafe Minor goes through rewrite. A commit or a minor freeze
alone cannot guarantee reuse. Keep compaction outside normal import and fork.

### Collect the three samples

`tests/blocks.py` is read-only and targets this version's internal views.
Set `OCEANFS_TENANT_SQL` and `OCEANFS_SYS_SQL` to two local executable
wrappers. Each accepts a single SQL argument and prints headerless TSV.
Use the benchmark tenant for the first and the same cluster's sys tenant
for the second. An example wrapper with an existing protected client file
is shown below. Use separate client files for the two roles.

```sh
#!/bin/sh
exec mysql --defaults-extra-file="$HOME/.my-bench.cnf" --batch --skip-column-names -e "$1"
```

Supply the generated base name, observer IP, RPC port and user LS ID.
The probe expects an unpartitioned schema on a single LS. It fails closed
on missing tablets or conflicting sizes. Never combine different observers.

```sh
python3 tests/blocks.py "$base" 10.0.0.1 2882 1001
```

For an instrumented run, set `OCEANFS_SAMPLE` to an executable. It receives
`before`, `forked` or `edited` as argument 1 and the generated name as argument
2. The driver waits for the hook outside the timed operations. A minimal
manual sampling hook for an isolated lab is below. Set `BLOCKS` to the
absolute path of the probe and set the three endpoint variables.

```sh
#!/bin/sh
set -eu
echo "Wait for $1 on $2. Press Enter when ready to sample." >&2
read -r answer
python3 "$BLOCKS" "$2" "$OBSERVER" "$RPC_PORT" "$USER_LS"
```

1. In a separate lab admin session, request a minor freeze after import for
   the private run. For the shared run request a major freeze instead and
   verify shared Major IDs on the source tablets. Check the ID types in
   `__all_virtual_tablet_sstable_macro_info` using the query in the probe.
   These tenant-wide operations can affect unrelated workloads.
2. Wait for the tenant's fork tasks in `__all_virtual_ddl_task_status`
   (types 1019 and 1020 in this build) to drain. Confirm all tablets have
   landed before sampling.
3. After edits request a minor freeze. Repeat the inventory until the edits
   are on disk and counts settle. An initial five-second wait missed the
   edits in the private run. Record the sampling window. Use differences
   of `unique_bytes` for the two deltas.

## Why synchronous drop can take minutes

1. The CLI commits name retirement before sending DDL. No database row
   lock spans the wait. The physical ID stays registered for recovery.
2. [Database deletion](../src/rootserver/ob_ddl_service.cpp#L7401) locks the
   member tables. The trace showed repeated `OB_EAGAIN` there. The
   [fork task](../src/rootserver/ddl_task/ob_fork_table_task.cpp#L607)
   still awaited tablet completion. Its [cleanup](../src/rootserver/ddl_task/ob_fork_table_task.cpp#L814)
   releases the fork locks.
3. In one correlated trace, [Minor rewrite](../src/storage/ddl/ob_tablet_fork_task.cpp#L1204)
   tried to create an SSTable. The [atomic protocol](../src/storage/incremental/atomic_protocol/ob_atomic_protocol.cpp#L566)
   requested the [parent tablet lock row](../src/storage/incremental/atomic_protocol/ob_sstable_atomic_protocol.cpp#L588)
   and got `OB_ITER_END`. This check serializes with tablet deletion. Skipping
   it would be unsafe. The [fork service](../src/storage/high_availability/ob_fork_table_service.cpp#L863)
   also waits for replicas to install the snapshot before reporting success.
4. During a blocked drop in the disposable tenant, changing the
   [incremental upload interval](../src/storage/incremental/ob_ls_inc_sstable_uploader.cpp#L70)
   from 10 minutes to 5 seconds was followed by shared publication, local
   installation and lock release. The whole call took **167.45 s** including
   about 142 s before that change. A later fresh fork followed by immediate
   synchronous drop took **32.41 s** for drop with the shorter interval.
   Source state and background load differed. These observations do not
   establish a speedup factor or prove a single cause for every slow drop.

The shared Major experiment also shortened the checkpoint interval to 1 min
and the compaction scheduling interval to 5 s during preparation. No CLI
operation changes tenant configuration. The [internal intervals](../src/share/parameter/ob_parameter_seed.ipp#L3192)
apply across the tenant. Shortening them can increase background IO.

### Keep name reuse off the DDL wait path

Use [deferred retirement](README.md#volume-lifecycle) only when a scheduler
owns cleanup. Ordinary `drop` still waits for deletion. Both paths take the
same mount guard and check durable fork references. A deferred call returns
only after the name is retired and the physical ID remains recoverable.

During the final regression run, fork from the shared Major fixture, time
`drop --defer`, check absence in `list`, import a replacement under the same
name, time `recover` by old ID, then mount and verify the replacement.
Three repetitions passed with 5 s upload and 1 min checkpoint intervals.

| Trial | Retire name ms | Recover old ID s |
|---|---:|---:|
| 1 | 32.72 | 40.65 |
| 2 | 30.57 | 51.09 |
| 3 | 13.97 | 52.06 |

The median of 30.57 ms covers only retirement. No space is reclaimed by
that step. Keep the ID until recovery succeeds. Never replay a deletion by
workspace name after an ambiguous response.
