# OceanFS performance notes

These are local [#15](https://github.com/oceanbase/oceanseek/issues/15) experiments.
The organizers supply the ranking workload. No official score is implied.
The [single-host acceptance plan](ACCEPTANCE.md) specifies future comparisons
for shared reads. The measurements below predate cross-workspace read sharing.

## Reproduce the timing run

Use a disposable, empty MySQL-mode tenant, a Linux FUSE host and Python 3.12.
Set `OCEANFS_URL` as in the [README](README.md). Run from `oceanfs/`.

```sh
cargo build --release --locked
python3 tests/benchmark.py target/release/oceanfs
```

The script prints JSON lines including the fixture directory and workspace.
Keep the four workspaces for inspection. After testing, unmount any remaining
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

## Shared workspace forks

Use the same fixture and validation on both layouts. Set up the catalog as
described under [upgrades](README.md#upgrading-an-earlier-draft). Leave
`OCEANFS_SAMPLE` unset. The block inventory for native forks assumes four
independent databases and cannot measure the layered layout.

```sh
python3 tests/benchmark.py target/release/oceanfs --layered
python3 tests/benchmark.py target/release/oceanfs
```

Two pairs ran in opposite order on a populated disposable OceanSeek 4.6.3.1
tenant, Linux 6.12.123 arm64, 6 vCPUs, 14 GiB, release build and real FUSE.
Both layouts used batched import. The test tenant used a 5 s
`_shared_inc_sstable_upload_interval` for native cleanup. OceanFS does not
set this parameter. The second pair included explicit layer-zero predicates
on the import root check and initial ID lookup. No mount or fork code changed
between pairs. The three samples in each row include CLI, mount, first read
and byte comparison. All manifests and branch edits passed.

| Pair and order | Layout | Import ms | First readable ms, three forks | Median ms |
|---|---|---:|---|---:|
| 1, first | Layered | 2,578.63 | 41.50, 21.61, 23.35 | 23.35 |
| 1, second | Native | 2,846.94 | 819.69, 407.90, 402.23 | 407.90 |
| 2, first | Native | 1,724.37 | 196.31, 157.10, 147.73 | 157.10 |
| 2, second | Layered | 5,096.48 | 28.37, 14.77, 19.65 | 19.65 |

A clean layered fork publishes a binding in one transaction. It avoids native
fork DDL. Import time varied in both directions. These samples do not establish
an import improvement, a tail latency bound or a cost for merging modified
layers. A first partial write can still copy an inherited LOB.

A separate fan-out check imported 520 files of 4 KiB each and forked the
unmodified workspace 100 times sequentially. At 1, 10 and 100 forks the
store held 520 entries and 521 objects including the root, all in layer zero.
At the end there were 101 catalog bindings, one distinct store ID and zero
shared or private layer IDs. Creating 300 files in the original mount
produced one private layer and 300 distinct inodes across two ID leases.
Dropping the original followed by four concurrent cleanup clients left no
store registration. These are logical row counts. Physical bytes and
post-compaction write amplification require separate storage measurements.

The release build passed the 10-scenario walkthrough with both
`--layered` and `--layered --direct`. During a later combined regression
run the guest kernel reported soft lockups across several CPUs. The guest
stopped responding. The cause is unresolved. The interrupted run is excluded.
A fresh disposable guest ran all 15 integration tests serially in 171.88 s,
including three write/fork races and recovery after killing a mounted worker.
This is functional coverage under a local workload. A long-running concurrent
soak remains open.

## Recursive walks on fresh mounts

Compare release builds of `60aab9f0` and the directory hint change on the
Linux arm64 setup above. In a Git repository, create 12 directories, each
with 8 subdirectories containing 4 short text files each. Put one unique
line containing `needle` in each file. Commit all 384 files, run `git gc`
and import the repository once, including `.git`.

For each command, alternate which binary runs first over 12 pairs. Use a
fresh read-only mount for every invocation and run from its root. Compare
stdout byte for byte across all runs. Time only the command, including
process startup. The database stays warm. The disposable tenant used a
5 s incremental upload interval. Sample the tenant's `ps execute count`
in `oceanbase.gv$sysstat` immediately before and after each command with
no other client workload.

| Command | Median ms before | Median ms after | Prepared executions before → after |
|---|---:|---:|---:|
| `ls -lR` | 45.750 | 30.955 | 218 → 110 |
| `rg --sort path needle` | 191.690 | 167.280 | 1,045 → 936 |
| `git --no-optional-locks status --porcelain` | 208.090 | 188.895 | 1,072 → 964 |

Counts were identical across repetitions for each build. For `ls`, the
root still needs a metadata query and a listing. All 108 child directories
reuse the attributes from the parent listing for `.` and `..`, leaving
one listing query each. Timings varied with background activity. For
example, Git ranged from 197–595 ms before and 180–399 ms after.

### Small-file reads and missing names

A separate diagnostic build of `bf4e0718` logged the queries for
`rg --sort path needle` on the same fixture. Excluding the mount's root stat,
all 936 prepared executions were accounted for.

| Query | Count |
|---|---:|
| Directory listings, including the root and `.git` | 110 |
| Root dot entries | 1 |
| Name probes for `.git` | 109 |
| Name probes for `.rgignore`, `.ignore`, `.gitignore` | 330 |
| Git metadata probes for `info` and `exclude` | 2 |
| File ranges | 384 |

Sorted search listed first. The first name of each of 109 directories
ruled out four missing names, saving 436 probes. Reading four files per
leaf in one primary-key query reduced 384 reads to 96. A batch-only build
measured 648 executions. Both changes together measured 212. Parallel
search probed first, so it benefited from retaining the empty interval
between a requested name and the first greater key.

The following run used uninstrumented release builds, default upload
settings, ten alternating pairs and the same tenant counter as above.
Repeat each command immediately on its own mount before unmounting.
Compare all output, sorting parallel search results before comparison.
Times are medians in ms. A fresh mount resets client caches only.

| Command | First scan before → after | Executions before → after | Repeat before → after |
|---|---:|---:|---:|
| `rg --sort path needle` | 181.500 → 89.935 | 936 → 212 | 19.525 → 18.845 |
| `rg -j4 needle` | 56.635 → 35.180 | 932 → 321 | 8.595 → 8.465 |
| `ls -lR` | 42.650 → 39.970 | 110 → 110 | 6.100 → 6.320 |
| `git --no-optional-locks status --porcelain` | 217.835 → 222.440 | 964 → 948 | 16.995 → 18.765 |

Every immediate repeat recorded zero prepared executions on both builds.
Parallel search ranged from 320 to 325 executions after the change.
Concurrent readers can use ordinary range reads while a batch is in
flight. Git took slightly longer despite fewer executions. These results
cover short files in narrow directories. A sparse reader can fetch up
to 15 unused siblings per batch, so the scan gains should not be
extrapolated to random reads.

### Sharing the first directory page with LOOKUP

A diagnostic build showed that parallel search opens each directory
*before* probing hidden names. A prototype that handed off the preview
at open missed that opportunity. The final build fills the open handle's
own cursor between OPENDIR and the first READDIRPLUS. Only hidden-name
probes can trigger the 17-row preview. A full preview leaves EOF unknown.

Compare `3ff44f36` with this change using ten alternating pairs and
fresh read-only mounts. The setup and counter are the same as in the
small-file run. The table shows medians. Fractional counts are the
average of the two central samples. All 120 immediate repeats across
both builds recorded zero prepared executions.

| Workload | First run ms before → after | Executions before → after |
|---|---:|---:|
| `rg -j4 needle` | 33.114 → 26.545 | 322.5 → 211 |
| `rg --sort path needle` | 86.474 → 83.485 | 212 → 212 |
| `git --no-optional-locks status --porcelain` | 191.394 → 192.132 | 948 → 948 |
| Random lstat | 106.295 → 106.545 | 255 → 255 |
| After listing the parent | 105.476 → 105.798 | 254 → 254 |
| After listing the parent, including a missing hidden name | 106.219 → 106.506 | 255 → 255 |

For the random workloads import a separate tree with 4,096 one-byte
files named `wide/f0000` through `wide/f4095`. Use Python
`random.Random(15).sample(range(4096), 256)` for the lstat order.
For the last two rows list the mount root outside timing. The last
row probes `wide/.ignore` before the sample. Check inode and size
against the baseline, and compare command output (sort parallel
matches first). These rows leave the wide directory unopened.
The Git and random medians increased slightly with unchanged counts.

To exercise the preview on the same wide tree, open `os.scandir("wide")`
after listing the root but leave the iterator unread. In 12 alternating
pairs, probing `.ignore` cost **0.616 → 0.682 ms** (one execution each).
The 256 random stats then took 111.661 → 109.409 ms (254 executions
each). Consuming the iterator took 7.781 → 6.425 ms (9 → 8 executions).
Verify all 4,096 names in order. A caller that closes the iterator without
reading it pays for unused metadata. The preview never fetches file data.

### Git index refresh before directory enumeration

Use the same 384 tracked files and ten alternating pairs, comparing
`0a019b93` with the lookup handoff. Import the committed repository
including its original index. Run `git --no-optional-locks status --porcelain`
on a new read-only mount per trial. For diagnosis only, set
`GIT_TRACE2_PERF` to an absolute path outside the mount, inspect
`refresh/sum_lstat` and `refresh/sum_scan`, and log each volume query.
Exclude the mount's root stat. Time uninstrumented release builds.

Git 2.49.1 [refreshes the index](https://github.com/git/git/blob/v2.49.1/builtin/commit.c#L1591-L1599)
before scanning untracked paths. Its [stat comparison](https://github.com/git/git/blob/v2.49.1/statinfo.c#L63-L100)
includes the inode. Compare `git ls-files --debug pkg1/mod1/src1` with
`stat pkg1/mod1/src1` on the mount. For this file the indexed inode was
6667 and the imported inode was 127 with matching size and timestamps.
Both builds recorded 384 stats and 384 [content checks](https://github.com/git/git/blob/v2.49.1/read-cache.c#L1404-L1454).
Later READDIRPLUS replies cannot supply those earlier reads.

| Prepared executions | Before | After |
|---|---:|---:|
| Name probes | 442 | 345 |
| Single file ranges | 392 | 12 |
| Small-file batches | 0 | 95 |
| Directory pages | 111 | 111 |
| Dot pairs | 3 | 3 |
| Total | 948 | 566 |

The baseline probed `.gitattributes` 109 times. A common sequence was
`LOOKUP src1`, [attribute lookup](https://github.com/git/git/blob/v2.49.1/attr.c#L1010-L1028),
then `READ src1`. A missing attributes file still yields later keys in
the ordered range. Keep those keys and use their IDs for demand reads.
The 95 batches served 380 tracked files. The first directory had
intervening lookups in other directories and used individual reads.

On OceanSeek 4.6.3.1, `EXPLAIN EXTENDED` on the batch SELECT for
IDs 127 through 130 showed TABLE GET with four point ranges on
`files.id`. The [scan iterator](../src/storage/access/ob_table_scan_iterator.cpp#L279-L286)
selects multi-get for multiple point keys. Execution counts measure
prepared statements, not physical disk operations.

| Fresh mount | Median ms before → after | Executions before → after |
|---|---:|---:|
| Git status | 192.077 → 146.106 | 948 → 566 |
| Git status with `-uno` | 170.720 → 123.865 | 837 → 455 |
| `rg -j4 needle` | 40.852 → 40.091 | 213 → 212 |
| `rg --sort path needle` | 81.945 → 81.998 | 212 → 212 |
| Random lstat | 127.203 → 120.150 | 255 → 255 |
| Random full reads | 179.879 → 184.478 | 511 → 511 |

Use the same 256 paths from the wide test for both random workloads.
Random reads took 2.6% longer in this run. A broader prototype also
grouped ordinary increasing lookups, saving two more Git executions
but risking up to 15 unwanted sibling reads per sparse request.
The selected version only hands off ranges triggered by hidden names.
All 120 immediate repeats used zero prepared executions. Repeat Git
medians were 17.922 and 17.518 ms. Linux [attribute validity](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1300-L1346)
and [KEEP_CACHE](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L276-L280)
let the kernel serve repeat work. A separate dirty fixture with staged,
modified, deleted and untracked paths matched local Git output on both builds.

#### Let Git persist a refreshed index

As a separate control, run `git status --porcelain` once on a writable
mount of the clean fixture, allowing Git to refresh its index. Unmount
and repeat the read-only benchmark for ten pairs. Trace2 now reported
384 stats and zero content checks. Fresh-mount medians were 102.350 ms
and 455 executions before, 102.024 ms and 453 executions after. This
improvement comes mainly from Git's refreshed stat data. OceanFS does
not edit the index or change Git's validation settings.

### Parallel search and FUSE request costs

An earlier comparison saw `rg -j4 needle` rise from 31.30 to 33.95 ms
after directory hints moved into the scan window. To isolate locking,
use four release builds on the same 384-file repository. Run all 24
permutations once in shuffled order (Python seed 15). For each build,
mount read-only, time the search and its immediate repeat, then unmount.
Compare sorted output to all 384 local matches. Sample prepared executions
outside each timed interval. Only the client mount starts cold.

| Build | First scan median ms | Repeat median ms | First scan executions |
|---|---:|---:|---:|
| Before the directory fixes, `35b64bcc` | 26.237 | 7.684 | 211 |
| Shared scan window, `0b889169` | 26.395 | 7.602 | 211 |
| Same fixes with only the directory hint split restored | 26.256 | 7.804 | 211.5 |
| Shared window with kernel file opens | 25.284 | 5.297 | 212 |

All 96 repeats recorded zero prepared executions. The split prototype
kept directory resumption and detached-handle fixes. It won 16 of 24
first scans against the shared window, with a median paired saving of
0.336 ms and a median absolute deviation of 0.832 ms. The earlier 8.5%
difference did not recur consistently. Keep the shared window.

In separate diagnostic builds, time each scan mutex acquisition with
`Instant` and aggregate counters once at teardown. Over 16 fresh mounts
of the shared-window baseline, 1,137 acquisitions per scan took a
median of 0.459 ms in total (maximum total 0.676 ms). This includes
uncontended acquisition and timer cost. It does not measure lock hold
time or rule out scheduling effects. Worker times overlap and cannot
be subtracted from elapsed time.

On read-only mounts Linux can [handle file opens](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L123-L153)
and [suppress flush requests](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L494-L519).
Median regular-file OPEN / FLUSH / RELEASE callback counts fell from
384 / 0 / 384 to 1 / 1 / 0. Against `0b889169`, kernel opens won 18 of
24 first scans and all 24 repeats. Median paired savings were 1.443 and
2.468 ms. The read-write mount still tracks open references, including
read-only descriptors, across unlink and rename.

For a two-build check, keep the original tree outside the mount and use
a workspace imported from that tree. The script alternates build order,
checks both results against local ripgrep and emits raw timings in ns.

```sh
python3 tests/scan.py ./repo walk ./before ./after --pairs 24 > scans.csv
```

## Namespace and object boundaries

Compare `4f2a5b56` with `38bd105b` in the same Linux arm64 VM on OceanSeek
4.6.3.1. Import the 384-file Git fixture once. Alternate the two binaries
over six pairs per operation, mounting fresh each time. Sample the tenant's
`ps execute count` immediately before and after each operation. All pairs
returned identical output and counts. This counter excludes mount setup and
does not measure every network packet or transaction command.

| Operation | Before | After |
|---|---:|---:|
| Stat a file two directories below the root | 3 | 3 |
| `ls -R` | 110 | 110 |
| `rg --sort path needle .` | 212 | 212 |
| `git --no-optional-locks status --porcelain` | 566 | 566 |
| Create, write, append, patch, truncate, rename, unlink and read via the open descriptor | 29 | 29 |

For the writable case, create an unbuffered file, write `abc` then `def`,
overwrite byte 1 with `Z`, and truncate to five bytes. After rename and
unlink, verify that the descriptor still reads `aZcde`. The other four
cases use read-only mounts.

An immediate remount once encountered a draining worker. The paired run
allowed 200 ms after unmount, outside measurement. After adding bounded
worker acquisition, all five cases passed twelve more times each without
a delay between mounts, with the same counts.

## Transaction fault injection

On Linux arm64 6.12 and OceanSeek 4.6.3.1, [faults.py](tests/faults.py)
uses a loopback TCP relay for the affected operation. Import and the
verification mount connect directly. Each trial starts with `log` containing
`base`, caches a missing target name, and opens an append descriptor.
The test interrupts an append of `A` or a rename, then tries to append `B`
through the same descriptor. The first operation reports an error in all
four cases. Five runs per case and one independent rerun on a clean
guest gave the following results.

| Disconnected at | Next write | Fresh mount |
|---|---|---|
| First prepared execute before COMMIT | Accepted | log = baseB |
| Before forwarding COMMIT | Rejected | log = base |
| After receiving COMMIT OK for append | Rejected | log = baseA |
| After receiving COMMIT OK for rename | Rejected | renamed = base |

The last two cases deliberately discard a confirmed success. At
`1fd791a4`, losing the append response allowed the next write to overwrite
`A`, leaving `baseB`. Direct SQL confirmed the baseline overwrite and the
four new outcomes on both guests. The client cannot infer the result
of COMMIT from a broken connection. Disconnecting the affected mount
trades availability for protection against stale kernel offsets and names.
These disconnect cases do not model tenant failover.

### Uncertain layered fork publication

With `--layered`, two extra trials put the fork CLI behind the relay and
leave the parent directly connected. The parent opens `log`, appends `A`,
runs a fork and appends `B` through the same descriptor after the fork
command reports failure. A fresh child mount verifies the bytes.

| Interrupted step | Target after error | Parent | Child |
|---|---|---|---|
| COMMIT never forwarded | Absent, a new fork under that name succeeded after B | `baseAB` | `baseAB` |
| COMMIT OK discarded | Already published, mounted directly | `baseAB` | `baseA` |

The client sees an error in both cases. The second result checks that a
mounted parent refreshes its write target after a different process froze
the old head. Inspect the target binding before deciding how to recover.
The deliberate second fork in the first trial depends on knowing exactly
which packet the test relay removed.

### Small-file batch errors

Withhold every execute response during the first read of a four-byte file
after READDIRPLUS. On Linux 6.12 and OceanSeek 4.6.3.1 the relay checked
that the first stalled statement was the batch query. With a one-second
budget, `57b32d0a` issued a second range read after the timeout. Propagating
the batch error removed that extra execution.

| Read mode | Before | After |
|---|---:|---:|
| O_DIRECT, one FUSE request | 2 executions, 2.001 s | 1 execution, 1.002 s |
| Buffered read | 3 executions, 3.003 s | 2 executions, 2.003 s |

The regression test uses O_DIRECT only to isolate the request. The mount
still uses Linux page caching. The test requires ETIMEDOUT, then reads the
original bytes on the same descriptor after restoring traffic. A successful
batch missing the requested ID can still fall back to a range read.

### Silent connections

The relay can also hold a response without closing TCP. The test uses
a 1,000 ms client budget and a separate five-second relay safety limit.
With `88264a4a`, four parallel cold reads waited for the relay to break
the connections. The harness observed two groups of four requests about
five seconds apart and eventually received EIO. The client had no deadline.

| Withheld response | Elapsed in one local run | Outcome |
|---|---:|---|
| Initial server greeting | 1.002 s | Mount failed, next mount succeeded |
| Four parallel 8 KiB reads | 2.004 s | All returned ETIMEDOUT, all four rereads matched |
| Prepared execute inside the write transaction | 1.002 s | ETIMEDOUT, next append succeeded, log = baseB |
| COMMIT OK for append | 1.002 s | Worker disconnected, next write rejected, log = baseA |

The parallel read time covers the application calls. A diagnostic run
showed two waves of four database operations about one second apart.
The deadline applies to each database operation. A single application
read can involve multiple requests. Direct SQL and a fresh mount agreed
on the contents of all six volumes in the extended test.

One guest running the fault tests, extra stress cases and lifecycle suite
together logged a soft lockup and a Linux kernel oops in `filp_flush`.
That run is excluded from the full regression totals. The cause remains
unresolved. A separate clean guest ran the regression suite without the
additional load. Long-running mixed workloads still need validation.

## Kernel references and concurrent replacement

At `1fd791a4`, unlinking a file held only by O_PATH deleted its database
row. The [concurrency test](tests/oceanseek.rs) verifies the row survives,
reopens the inode via procfs and checks the link count. Each run also races
open and write against replacement, then unlink against a write, for eight
rounds. It checks both objects by ID in SQL and waits for all private entries
to drain without a remount. Five additional runs passed.

A separate walk unlinked 513 files while holding nine O_PATH descriptors.
The database retained nine private entries and ten file rows including
the root. All nine descriptors reopened with the expected data. After
closing them only the root remained. Tracking writable lookup references
can defer deletion until FORGET and adds an entry per referenced inode
in the existing reference map. Read-only mounts skip this accounting.

## Detached object recovery

On Linux 6.12 and OceanSeek 4.6.3.1, the native `detached_file_recovery`
test kept a 1 MiB + 1 byte file open across unlink, same-name recreation
and fork. The child had no old file or marker before its first mount.
The parent descriptor still supported reads and writes. After SIGKILL,
the source retained the old row until remount. With two independent opens,
reclamation waited for the final handle and lookup reference.

Observed `EXPLAIN` operators on this fixture for the [volume SQL](src/volume.rs)
were as follows. Plans can vary with statistics.

| Path | entries | files |
|---|---|---|
| Clean mount probe | TABLE RANGE SCAN on parent 0 | No access for this probe |
| Last release | TABLE GET | TABLE GET |
| Recovery batch | TABLE RANGE SCAN through the last selected key | TABLE GET via nested loop |

A separate stress run held 130 replaced files and one removed directory
open. The child kept only the root and one linked file after three batches.
After an external lazy unmount, both remount and deferred drop failed while
the descriptors remained usable. After closing them, read-only remount
succeeded. A separate SIGKILL followed by a read-only remount reduced the
source file count from three to two and preserved the linked file. These
checks measure logical rows, not bytes reclaimed by compaction.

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
   the private run. For the older compaction experiment request a major freeze instead and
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

## Full Direct Load

Run the same fixture twice, first with the ordinary command above, then with
the optional [direct importer](src/import/direct.rs).

```sh
python3 tests/benchmark.py target/release/oceanfs --direct
```

Both runs used the same release binary, Linux guest and populated 4.6.3.1
tenant. They ran consecutively, including the edit and validation phase.
Both used TCP (`prefer_socket=false`). In this isolated lab the upload
interval was 5 s, checkpoint interval 1 min and `direct_load_allow_fallback`
was false. No tenant major freeze was requested. The tenant's frozen SCN
remained 1. These are single imports with three forks each.

| Import path | Import s | MiB/s | Fork through first correct read, ms | Median ms |
|---|---:|---:|---|---:|
| Batched INSERT and LOB append | 1.816 | 17.62 | 295.16, 248.59, 200.64 | 248.59 |
| Full Direct Load | 5.508 | 5.81 | 206.19, 276.01, 139.90 | 206.19 |

The small fixture cost an extra 3.69 s to load directly. The latency
samples overlap. Do not extrapolate a first-read speedup from these
medians. The repeatable difference was in the blocks the forks referenced.

| Import path | Unique B before | After three forks | After edits | Child reuse at fork |
|---|---:|---:|---:|---:|
| Batched INSERT and LOB append | 33,703,043 | 134,809,831 | 134,815,703 | 0% |
| Full Direct Load | 33,663,763 | 33,663,763 | 33,669,643 | 100% |

Use the [sampling hook](#collect-the-three-samples). Before the first fork,
request a minor freeze only for the ordinary path and wait for all four
source tablets. The direct path needs no freeze here. Check
`base_shared_major_blocks` against `base_blocks` in the probe output.
The ordinary source had 0 of 25, the direct source 25 of 25, including
LOB Meta and Piece. After fork DDL drained, 100 references mapped to
100 and 25 unique blocks respectively. For both runs request a minor
freeze after edits and repeat each inventory after two seconds to confirm
stability. All waits and probes are outside the CLI timers. This measures
SSTable occupancy with the exclusions in the storage experiment.
The three direct branches shared all 100,991,289 referenced bytes.
Their edits added 5,880 B. The ordinary branches and edits together
added 101,112,660 B.

### LOB-heavy input

A separate 256 MiB test used eight 24 MiB files and 64 one MiB files.
To regenerate the source in an empty directory, use Python 3.12.

```python
import random
from pathlib import Path

rng = random.Random(15)
for prefix, count, size in (("b", 8, 24), ("f", 64, 1)):
    for i in range(count):
        Path(f"{prefix}{i}").write_bytes(rng.randbytes(size << 20))
```

Time the CLI through successful publication, mount the result and compare
all file SHA-256 digests with the input outside the timer. Use a fresh
volume each time. The first direct attempt hit the 10 s query timeout
during commit and left the name unpublished. The CLI now requests
`QUERY_TIMEOUT(600000000)` for each LOAD only. The 32 MiB runs above
predate this hint. No tenant setting needs to change for the longer timeout.

| Order | Ordinary s (MiB/s) | Full Direct Load s (MiB/s) |
|---|---:|---:|
| Ordinary then direct, successful attempts | 21.73 (11.78) | 14.76 (17.35) |
| Direct then ordinary | 39.85 (6.42) | 13.66 (18.75) |

The longer statement budget allowed the load to complete. Times exclude the
failed attempt. Background fork and deletion tasks overlapped some imports.
Treat these as observations on this deployment. The first successful direct
volume and one fork matched the input. Of its 156 shared Major blocks, 150
belonged to LOB Piece. The child matched all 268,854,613 referenced bytes
by full physical ID. This is a separate two-volume probe using the same
inventory query with the source and one child selected.

### Transport

With the driver defaults a local connection switched from TCP to
`run/sql.sock`. LOCAL INFILE then failed with a packet sequence error.
The [Unix listener](../src/observer/ob_srv_network_frame.cpp#L379)
uses the legacy [request operator](../deps/oblib/src/rpc/ob_sql_request_operator.cpp#L22)
whose [read handle](../deps/oblib/src/rpc/ob_sql_request_operator.h#L56)
is unsupported. The CLI disables socket discovery for direct imports.
Both connections use the same endpoint.

### Why this works

- [Hint resolution](../src/sql/optimizer/ob_direct_load_optimizer_ctx.cpp#L439)
  selects the load method and sorting option. The CLI supplies two ordered
  binary streams via [LOCAL packets](../src/sql/engine/cmd/ob_load_data_file_reader.cpp#L397).
  [Server fallback](../src/sql/optimizer/ob_direct_load_optimizer_ctx.cpp#L583)
  can change the execution path. A successful SQL response alone cannot
  establish physical sharing.
- The [column check](../src/observer/table_load/ob_table_load_service.cpp#L768)
  rejects EXTBLOB. OceanFS uses LONGBLOB. For out-of-row values the
  [LOB writer](../src/storage/ddl/ob_lob_macro_block_writer.cpp#L264)
  drains Meta and Piece rows before returning a locator. The
  [64 MiB buffer](../src/sql/engine/cmd/ob_load_data_direct_impl.h#L202)
  bounds a complete encoded row even though the client sends chunks.
- [Shared full load](../src/storage/ddl/ob_direct_load_mgr_utils.cpp#L269)
  uses [output mode and a Major descriptor](../src/storage/ddl/ob_direct_insert_sstable_ctx_new.cpp#L2352).
  [Fork](../src/storage/ddl/ob_tablet_fork_task.cpp#L925) reuses shared
  Majors. Later writes still face the Minor snapshot safety checks.

In exploratory runs two sequential loads took 8.97 s with sorting and
9.54 s with ordered input. Overlapping both ordered loads took 4.80 s.
Background work differed. The CLI keeps the concurrent version, with
one bounded queue per table and publication after both complete.
Ordinary import stays the default. Use direct import when the template
will be forked repeatedly and duplicate storage is expensive.

## A rejected nested fork must not pin its source

On OceanSeek 4.6.3.1, fork a new branch and immediately fork that branch
again. To exercise exhaustion deterministically once the server rejects the
request, use two disposable builds with the retry iterator empty. Require the
exact unfinished-destination error 4179 in both runs. Count catalog rows with
`source_id` equal to the new branch ID, then run `drop --defer` on that branch.

| Build | Remaining references | Retire source |
|---|---:|---|
| `4d266258` | 1 | Blocked |
| Conditional cleanup | 0 | Succeeded |

Both builds reported the rejected fork to the caller. Only the test copies
skipped the wait. This comparison exercises cleanup, not the duration of the
normal retry window. A lost reply still requires explicit recovery.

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
