# native_br Maintainer Guide

This document is for maintainers of the `components/native_br` crate.
It explains the complex flows, invariants, and design tradeoffs that are
not obvious from reading the code alone.
It intentionally skips trivial field lists and one-to-one code mappings.

## Scope and responsibilities

native_br provides native backup and restore logic used by the cloud
storage engine and related tooling.
It covers:
- Lightweight (incremental) backup orchestration.
- Full restore (storage-node + PD metadata) from lightweight backups.
- Keyspace-level restore with range alignment and region reshaping.
- WAL capture and replay, including online chunk fallback.
- Archive packaging of cold backup data for low-cost storage.
- Restore throttling and data-size calibration.

It does not implement the low-level storage engines themselves.
Instead, it orchestrates rfengine, kvengine, PD/etcd, and S3-compatible
object storage via HTTP and gRPC entrypoints.

## Big picture: data and control flow

```
        +-----------------+         +------------------+
        | PD / etcd       |         | Storage nodes    |
        | (cluster meta)  |         | (rfengine, kv)   |
        +--------+--------+         +--------+---------+
                 |                           |
                 | lightweight backup RPC    | /rfengine/backup + flush
                 |                            | runtime DFS worker control
                 | (meta, GC safepoint)      |
                 v                           v
            +----+-------------------------------+
            | S3-compatible object storage       |
            | - backup/*.meta                    |
            | - Raft-log backup manifests      |
            | - store_backup/... (rlog/WAL data) |
            | - archive/* (packaged cold data)   |
            +----+-------------------------------+
                 ^                           |
                 | restore (WAL + snapshots) |
                 | + keyspace restore HTTP   | /restore-shard
                 |                           v
        +--------+---------+         +-------+---------+
        | PD / etcd        |         | Storage nodes   |
        | (restore meta)   |         | (apply snapshot)|
        +------------------+         +-----------------+
```

Two paths dominate maintenance work:
- **Lightweight backup** produces metadata and WAL/rlog data for each store.
- **Keyspace restore** reconstructs a target keyspace by replaying WAL,
  aligning backup shards to live regions, and restoring snapshots.

## Glossary and mental model

The terms below are used consistently across modules.
They are the minimum set you need to keep a correct mental model.

### Time markers
- **backup_ts**: The timestamp at which a backup is taken.
  This is the upper bound of data included in the backup.
- **safe_ts**: The GC safe point at backup time.
  A restore should not use data older than this without extra checks.
- **truncate_ts**: The target time for PITR-like restore.
  Must satisfy `safe_ts <= truncate_ts <= backup_ts`.

### Data artifacts
- **Snapshot meta / rlog**: rfengine snapshot metadata and raft log payload
  that bootstrap the raft engine during restore.
- **WAL chunk**: A compressed segment of WAL with `[start_off, end_off)`.
  WAL chunks are stored per epoch and may be incomplete in the last epoch.
- **Online WAL chunk**: A tail segment fetched directly from a CSE node
  when the latest WAL chunks have not reached object storage yet.

### Topology and range concepts
- **Region**: PD-level region metadata (`metapb::Region`).
- **Shard**: kvengine/rfengine unit (mapped 1:1 to region in restore logic).
- **Keyspace range**: The byte range for a keyspace, including the prefix.
- **Inner key**: The logical key range inside a keyspace prefix.
  Alignment logic uses inner keys to compare ranges between keyspaces.

### Backup metadata
- **ClusterBackupMeta**: Top-level metadata for a backup.
  Includes backup_ts, safe_ts, store list, and keyspace metadata.
- **StoreBackupMeta**: Per-store metadata (snapshot epoch, WAL offsets,
  wal_chunks list, and per-keyspace sizes).

## External systems and APIs

native_br depends on several external APIs.
The interfaces and failure modes shape many design choices.

- **PD (gRPC)**
  - Get TSO, safe point, cluster ID, store list, region info.
  - Control endpoints for splitting and scattering regions.
  - Keyspace metadata and placement rules through PD control.

- **etcd (gRPC)**
  - Used for backing up keyspace metadata (raw key-value pairs).
  - Used for restoring PD state in a fresh cluster.

- **Store status HTTP**
  - `/config`: enable or disable lightweight backup with the
    `rfengine.lightweight-backup` field.
  - `GET /rfengine/dfs_worker`: poll the normal DFS worker.
  - There is no cloud-worker cluster proxy for these two store APIs; external
    control planes fan out and aggregate them directly.
  - `/rfengine/backup`: capture a store-local lightweight-backup WAL boundary.
  - `/rfengine/flush_wal`: make prior captured WAL boundaries durable before
    cluster metadata publication.
  - `/rfengine/wal_chunk`: fetch online WAL chunk (tail of epoch).
  - `/restore-shard`: restore snapshot data to a region.
  - `/kvengine/files_with_type`: list file IDs by type for throttling.
  - `/tiflash/sync-region/keyspace/<id>`: check TiFlash replica status.

- **S3-compatible object storage**
  - Stores backup meta, WAL chunks, and archive packages.
  - Accessed through `kvengine::dfs::S3Fs` with optional object cache.

## Module map (what is complex vs obvious)

You will spend most of your time in a few modules.
This is the only "map" section; details are elsewhere.

- `backup.rs` and `backup_worker.rs`:
  Complex orchestration, safe point updates, and batching logic.
- `restore_keyspace.rs`:
  The most complex flow: shard selection, preprocess, lock resolution,
  alignment, snapshot generation, and restore retry.
- `common.rs` and `wal.rs`:
  WAL chunk collection, integrity checks, online chunk fallback, and
  WAL assembly into a replayable stream.
- `archive.rs`:
  Packaging and index format for cold backups and file restoration.
- `lock.rs`:
  Lock resolution and transaction status reconstruction for correctness.
- `limiter.rs` and `tikv.rs`:
  Throughput limiter and store file existence cache.
- `packed_reader/` (`mod.rs`, `http.rs`, `observability.rs`):
  Read-only raw KV range access to one packed backup through kvengine
  snapshots and its HTTP Unix-socket transport.

Simple or mechanical modules (`metrics.rs`, `error.rs`) are not expanded
beyond their interactions with complex flows.

## Packed backup range reader

`PackedBackupReader` is the narrow storage boundary used by offline tools.
It accepts one half-open TiDB inner-key range, adds the API V2 keyspace prefix
recorded in the packed manifest, and streams visible raw key-value pairs at
`backup_ts` by default. Callers may select a timestamp in the inclusive
`[safe_ts, backup_ts]` range. Emitted keys have the prefix removed again. The
reader does not parse TiDB schema, table IDs, or row values.

The caller supplies the process-wide legacy master key when constructing the
reader. Shards carrying the legacy exported-key property use that key, while
CMEK shards continue to resolve their KMS and data-key metadata through
`EncryptionKeyManager`. The reader owns the shared snapshot resources, including
the transaction chunk manager required by `SnapCtx`. `PackedContentDfs` only
maps and reads content objects; it must not own the manager, which holds a DFS
reference and would create a strong reference cycle.

The scan must preserve three invariants. Packed shards must cover the entire
requested range without a gap. Reads use `WRITE_CF` and the manifest timestamp
through `SnapAccess`, so file lookup, decompression, checksums, and MVCC
visibility stay in kvengine. Snapshot construction receives the current
shard-local scan range as a hint and prepares only overlapping SSTs; SSTs with
missing bounds are retained conservatively. Finally, each shard snapshot stays
inside one lazy shard stream. Polling creates the current snapshot and yields
batches on demand; the next shard starts only after the current stream finishes.
Dropping the stream releases its snapshot directly, with no coordinator or
background shard task. HTTP scan consumers run on a dedicated Tokio runtime.
Its worker-thread count limits parallel execution across requests, not the
number of snapshots retained by tasks waiting on I/O or HTTP backpressure.

`cse-ctl packed-backup-dumper` loads one fixed metadata path, manifest, legacy master key, and
reader before starting native_br's `PackedReaderHttpServer`. Its optional
`--snapshot` argument selects a timestamp in the manifest's inclusive
`[safe_ts, backup_ts]` range. `--strict-file-memory-quota` and
`--strict-file-memory-quota-wait-timeout` set the reader's shared snapshot
memory bound, defaulting to 80% of total memory and 2 s. The metadata path
uses the same `<bucket-or-container>/<meta-object-key>` format as cloud_worker's
copy-packed and restore-packed APIs. Its storage name must match the DFS
environment configuration; the object key includes any DFS prefix. The DFS
backend, bucket or container, endpoint, credentials, region, and prefix come
from `DFS_*` environment variables. The same read-only DFS instance loads the
manifest and its content objects. This keeps the reader's
`EncryptionKeyManager` and its CMEK data-key cache alive across range requests.

`PackedReaderHttpServer` owns the Unix-socket and HTTP protocol so non-CLI
callers and integration tests do not depend on cse-ctl. An existing socket path
is a bind error, regardless of whether its listener is live. An inode-checked
guard makes a best-effort attempt to remove the socket created by this process
when serving stops, including graceful SIGINT and SIGTERM shutdown. The server
accepts HTTP/2 connections only: scan completion and failures travel in
HTTP/2 trailing HEADERS frames, and hyper 0.14 emits response trailers only on
HTTP/2. Its HTTP/1.1
codec drops trailers silently, which would let a client treat a truncated scan
as complete.
`GET /shards?start_key_hex=<hex>&end_key_hex=<hex>` returns the ordered
intersections of the requested inner range with packed shard ranges without
loading snapshots or content objects. `GET /data?start_key_hex=<hex>&end_key_hex=<hex>`
returns the repeated `(u32_le key_len, u32_le value_len, key, value)` frames as
the former stdout interface. A response is complete only when its HTTP/2
trailing HEADERS frame contains `x-dumper-scan-status: complete`. Known scan failures use `failed` plus
a percent-encoded UTF-8 message in `x-dumper-scan-error`; a missing trailer is
also incomplete. `GET /metrics` exposes the process-wide Prometheus registry on
the same HTTP connection.

Packed-reader Prometheus counters report scanned shards, emitted KV, SST
selection and object reads. Histograms report snapshot, object-read and
iteration latency per operation. These observations stay inside the packed
reader and dumper command; generic kvengine metadata and writer paths have no
packed-export hooks.

### Backup request ownership invariant

The current deployment routes lightweight cluster backup requests to one
designated cloud worker. Its `BackupWorker` / `BackupRunner` owns periodic and
instant backups. Temporary DFS-worker enablement still uses the ordinary
instant-backup path and therefore enters the same `BackupRunner` queue; there
is no separate on-demand backup entry point.

The worker protects second-based backup names within that owner. If backup
routing is changed to allow multiple owners, equivalent cluster-wide
coordination is required first.

## Lightweight backup: correctness and operational behavior

Lightweight backup is the "source of truth" for restore flows in this crate.
It is intentionally conservative in time and topology handling to avoid
silent data loss.

### High-level sequence

```
backup entry -> backup_stores -> /rfengine/backup
             \-> backup_pd_keyspace_meta (etcd)
             \-> write ClusterBackupMeta to S3
```

Key design choices:
- **Backup_ts from PD**: The backup timestamp is anchored on PD's TSO
  so all stores share a consistent time boundary.
- **GC protection follows the entry point**:
  - One backup owner writes the shared `"native_br"` ID via `SetGlobalGCBarrier`.
    gRPC UNIMPLEMENTED or an incompatible version response selects the legacy
    service safe point path. An older Nextgen PD can also select that path for
    initialization by rejecting the automatic timestamp (`0`) as behind the
    transaction safe point.
  - `backup_cluster` and the periodic `BackupWorker` pin protection before
    capture and require `backup_ts` to reach the pinned timestamp. The worker
    refreshes the pin after half its TTL, including before delayed capture.
    Protected captures check the conservative lease deadline before publishing
    `.meta` (`ClusterBackupMeta.safe_ts` keeps its existing `get_gc_safe_point`
    semantics).
  - Explicit advancement follows the metadata write. An unsafe rejection fails
    the backup, logs the `.meta` path, preserves the previous successful backup
    state, and prompts the owner to re-pin. The `.meta` remains in DFS. Uncertain
    renewal errors also keep `.meta` durable in case PD already advanced the
    barrier. The owner retries the explicit timestamp even after the last
    confirmed lease expires.
  - With `periodic_backup_interval == 0`, instant worker requests skip shared
    GC barrier management.
- **Incremental keyspace meta**: PD keyspace metadata is backed up
  incrementally by revision to avoid full scans and preserve history.

### backup_cluster and store fan-out

`backup_cluster` drives the core flow and writes the meta file.
Important logic that often surprises maintainers:
- **Tolerated store errors** are allowed to a configured limit.
  The backup meta records tolerated stores to inform later restore logic.
- **Missing stores are detected after fan-out** by comparing PD store
  list with the stores recorded in the meta.

`backup_stores` handles concurrency and error tolerance:
- Each store is contacted via `/rfengine/backup`.
- Errors are aggregated; if missing stores are within tolerance,
  the backup proceeds and records them.
- On retry, the missing stores list is narrowed to improve success rate.

Why tolerate store errors at all?
- Lightweight backup is often run frequently.
- A single store can be transiently unavailable.
- It is better to succeed with metadata that declares partial coverage
  than to fail and block all backup progress.

A caller that temporarily enables DFS workers uses the same ordinary instant
backup and `/rfengine/backup` fan-out. The cloud-worker instant-backup endpoint
issues the existing cluster WAL Flush before returning; native_br has no
dedicated on-demand path or per-store flush mode.

### backup_pd_keyspace_meta and etcd behavior

Keyspace metadata is stored in PD's etcd space.
native_br intentionally backs up **raw key-value pairs**, not parsed data:
- Parsing PD's internal formats would require tight coupling to PD versions.
- Raw KV preserves fidelity and makes restore safe across versions.

The backup path has two collection modes.
The default mode scans etcd directly.
When `backup_pd_meta_watch_cache_enabled` is enabled for the worker,
`BackupRunner` owns a long-lived PD metadata watch cache and asks it for a
complete snapshot before falling back to the scan path.
The cache:
- Bootstraps from the latest backup meta when it has `keyspace_meta` and a
  non-zero `meta_revision`; otherwise it takes a full etcd snapshot at one
  fixed revision.
- Watches all etcd keys on one stream, but applies only put/delete events
  whose keys are under the same raw prefixes as the scan path.
- Tracks the resume-safe revision, not merely the response header revision:
  event batches advance to the maximum delivered event modification revision,
  while empty progress responses advance to the header revision.
- Requests watch progress for each backup snapshot request; if progress cannot
  be proven before the configured timeout, the backup falls back to scanning.
- Marks itself stale and resyncs on compacted/canceled watch, stream EOF, or
  stream errors. Stream EOF/errors restart from the local snapshot revision.
  A compacted watch cannot restart from that old revision, so it first performs
  an incremental scan with `min_mod_revision` from the local snapshot revision
  and then watches from the scan revision.

Incremental scans use a single etcd revision and merge changed keys into the
last backup. They replace the contents of `affinity_groups/` and
`region_label/affinity_group/` at that revision to drop deleted groups and label
rules.

### Backup naming and conflict avoidance

Incremental backup files are named by UTC second.
`BackupWorker` serializes periodic and instant requests and retries a batch when
its name matches the last successful backup. Client-composed temporary
enablement uses this same queue.

If you see repeated "backup_ts conflict" logs, the batching logic is working
as intended and intentionally requeues those requests.

Raft-group manifest names isolate keyspaces to prevent concurrent backups from
colliding at the same timestamp.

### Backup worker batching and delay

The worker coordinates instant and periodic requests:
- **batch_interval** controls when a batch is collected.
- **backup_delay** defers instant and periodic batch execution to allow WAL
  flush to complete.

Why introduce a delay at all?
- The backup RPC captures a boundary, but the latest WAL chunks
  may still be in flight to object storage.
- A short delay reduces the risk of having to fetch online WAL
  for the last epoch, which would slow restore.

### Failure classification and retriable errors

`backup_store` treats rfengine DFS worker health specially.
If the store reports a DFS worker unhealthy, the error is surfaced
so that higher-level logic can decide to tolerate or retry.

In the worker:
- Errors are returned to all batched requests.
- The worker itself keeps running; it is meant to be long-lived.

## Offline packed backup

`PackContext::create_from_config`, used by the CLI and worker, resolves the
requested keyspace from `ClusterBackupMeta` without contacting live PD and
accepts only keyspaces whose backed-up state is `ENABLED`. The lower-level
`create_from_env` constructor relies on its caller to provide an offline client
and a validated keyspace. The worker supplies its startup-resolved legacy
master key; the CLI resolves it from the packing security config. New manifests
retain the raw backed-up PD keyspace metadata while continuing to populate the
legacy ID and name fields.
Bulk metadata lookup for descriptive listing skips records that cannot be
parsed and returns their count; exact-target lookup remains fail-closed.

Lightweight pack file IDs come from a local TSO. New KVEngine files are written to the
`new_tables` overlay, leaving source backup objects unchanged. For normal
backups, packing disables online WAL fallback and aborts before publishing the
manifest when DFS does not cover the backup offset. Archive-backed packing
relies on the archive index's completeness invariant.

Raft-log packing selects an exact keyspace ID and backup TSO. It reuses
`BackupCluster::of_raft_log_backup` and the online pack lock resolution and
flush path, allocating file IDs through live PD in the cluster DFS namespace.
`packed_backup/online/raft_log/` protects canonical files through scheduled
GC without adding historical timestamps to the live snapshot catalog.

Unpacking allocates new physical IDs for blob files as well as SSTs. Snapshot
`blob_id_map` preserves the IDs embedded in SST references and composes directly
to the latest physical files on subsequent migrations. Restore range alignment
must retain and merge these mappings with the selected blob files, rejecting
conflicting references.

### Durable roots for DFS GC

`gc::RetainedRootCollector` retains SSTs from packed and published Raft-log
backup manifests. Packed roots retain their exact content bucket and object
key; unpacked roots use the target cluster's rewritten IDs, including parent
snapshots. Raft-log roots use canonical keys in the manifest's cluster
namespace after its cluster ID is validated. Segment GC requires a published
Raft-log manifest and retains both metadata and data from
[`collect_backup_references`](src/raft_log_backup/references.rs). Only unchanged nonempty ETags
permit packed-manifest cache reuse. Listing or metadata
errors abort the collection, and a failed collection must block the namespace's
deletion round. Lightweight manifests are not roots: their complete file
inventory requires WAL reconstruction, which this collector does not perform.
DFS GC runs alongside them, and an SST that only an old restore point needs is
put back from the recycle path before that restore. Backup expiration remains
the backup owner's responsibility.

## Online packed backup

`pack_backups_from_online_snapshot_with_cfg` captures ENABLED non-default
keyspaces at one live-PD timestamp without lightweight backups or WAL replay.
Online pack and online snapshot restore require `GetMinTS` and select the minimum
timestamp across TSO groups. Concurrent attempts can select the same timestamp.
Boundary preparation, scheduling-guard installation, and operator drain run
concurrently across keyspaces before selecting the shared timestamp. The final
pre-T Region scan supplies both the version baseline and initial capture targets;
only operator waits and uncovered-range retries require another scan. Each
source registers the shared backup timestamp as its service GC safe point
before capture and renews it through publication. Lease validity is bounded by the acknowledged RPC start plus TTL. Renewal errors retry
within that deadline; expiry or an unsafe safepoint is terminal even if a later
renewal succeeds. Source scheduling guards fence capture. Keyspace and Store
barrier preparation, initial GC-lease acquisition, topology scans, and retry
scans use an internal request concurrency limit of 32. Initial online-pack
operator drain is bounded per source by the PD-control timeout and half the
remaining attempt divided across scan waves. This leaves time for healthy
sources' common Store barrier, capture, and publication after slow sources fail.
`online-snapshot-capture-concurrency` bounds concurrent Store captures
independently of preparation and metadata requests. The client buffers and
decodes at most two Region payloads at a time. Completed memtable allocations
stay in memory within the request's `online-pack-memtable-memory-limit` (default
1 GiB); captures that do not fit own temporary spill files until materialization
or discard. Spill files are atomically created with mode 0600 inside a 0700 job
directory and AES-GCM encrypted with one memory-only key per capture buffer/job.
Each file owns its nonce, authentication tag, and key reference in memory; readback
authenticates ciphertext before reconstructing memtables. Restart discards spills.
Worker startup removes abandoned `online-pack-*` directories under native BR's
data directory. That directory belongs to one worker process; startup cleanup
does not coordinate with other processes.
Zero spills every capture. The budget excludes receive/decode/encryption
buffers and engine memory. Receive admission applies backpressure to active
Store response bodies, independently of the Store capture limit. Waiting for a
receive slot is bounded by the attempt deadline without consuming a Store's
active receive timeout. Once admitted, the complete Region must arrive and be
buffered within that timeout. Materialization loads and flushes one captured
Region before loading the next, so payload memory does not grow with the number
of Regions or keyspaces. Each keyspace's local engine cache is reclaimed after
materialization, using bounded removal retries even after the attempt deadline
while retaining the completed manifest. Persistent cleanup failure stops later
engines without invalidating published manifests. Temporary
disk capacity must accommodate pending capture spills and the current keyspace's
engine cache. Before opening the KVEngine snapshot, the Store sends
`CheckLeader` to the Region peer. The peer must be leader, have applied an
entry in its current term, and match the requested Region version. A valid
leader lease satisfies the leadership check locally. Otherwise the peer uses
ReadIndex to confirm leadership with a quorum. This check complements the
cluster-wide commit barrier. Each capture's validated leader-local Region version and
range are compared with the pre-T baseline, allowing only split transitions.
Packing needs no post-capture source scan or file-reference dump: subsequent
source changes do not invalidate captured immutable contents while DFS GC is
excluded. Each keyspace resolves locks only after all its Regions are installed,
since primary and secondary locks can span Regions. Resolution changes are
flushed before publication. The resolver enforces its deadline while joining
shard tasks and aborts and drains them on failure before engine/cache teardown;
an in-progress synchronous operation may extend that drain past the deadline.
Each keyspace publishes its independent manifest at
`packed_backup/online/<manual|scheduled>/<keyspace_id>/<backup_ts:020>-<attempt_uuid>.packed.meta` under the DFS
prefix. The filename uses the full shared PD TSO, so keyspace-local listings
sort by backup time. The attempt UUID also owns the GC leases, isolating cleanup
and publication across concurrent attempts. Its `safe_ts` equals `backup_ts` and
promises that point in time only. Timestamp truncation and schema preparation
remain restore-time operations. Before publication, the source must still exist with the same ID
and name and be ENABLED; other configuration changes do not invalidate it. The
manifest keeps the source metadata from initial discovery.
The batch returns one outcome per input keyspace. Preparation, GC
leases, capture validation, materialization, and publication failures belong to
that source; later sources continue. Successful manifest publication is final
even if a post-publication check fails. Published or failed sources stop GC-lease
renewals before other sources materialize; abandoned safepoints can expire by
TTL. Final cleanup drains all renewers before bounded-concurrency removals under
one shared deadline; unfinished removals fall back to TTL expiry without changing
outcomes. Common setup failures may affect all sources. Each Store batch checks
only its sources'
guards. Lost guards interrupt the batch; completed Regions survive, unfinished
Regions retry, and healthy later batches run. Retry discovery isolates topology
errors per source and bounds metadata concurrency. Transient discovery failures
defer only affected ranges while usable routes proceed; terminal topology errors
still reject the whole source.

Capture groups Regions across source keyspaces by leader Store into bounded
streaming requests. A Region is retained only after its explicit completion
frame and payload validation. Transport failures preserve completed Regions.
Retry discovery estimates PD page counts from the initial topology, merging
nearby holes or scanning a whole keyspace when worthwhile. At equal page counts,
a whole-keyspace scan may read at most twice the estimated local metadata.
Broader responses are filtered to holes before split-only validation and
recapture; changes to already captured ranges do not invalidate their snapshots.

Transient missing leaders and retryable PD failures during rediscovery keep
the original holes pending within the same retry budget. Topology violations
remain terminal even if another concurrent scan fails transiently. Initial
baseline scans and retry discovery are bounded by the remaining attempt deadline;
blocking scheduling-guard installation is still drained before cleanup.
Each leader Store has one concurrent capture task that splits its Regions into
batches and sends them serially, allowing at most one in-flight batch per Store.
Region builds within each Store also obey its shared CPU and memory limits.

Flush outputs use the online PD allocator and canonical cluster DFS paths,
including SSTs produced by lock resolution. Every manifest enumerates typed
file references for both existing and new files. Failed attempts leave new
cluster files for normal DFS GC; they must not delete shared source objects.
Callers must exclude concurrent DFS GC through manifest publication. The shared
`dfs_gc::run_gc` implementation always retains live Store files. Only scheduled
GC also protects canonical file references from manifests under
`packed_backup/online/`. Lightweight backups, offline packs, and unpacked
backups rely on lifecycle retention. The CLI collects Store references only.
Scheduled GC sweeps all eight shard data
file types with a configurable age window (default one day). It excludes
encryption dictionaries because Store inventories do not report them. The age
cutoff is fixed before reference collection, and files at the cutoff are skipped.
Store inventory HTTP requests share a
30-second deadline covering headers and bodies, with the blocking wait bounded
as well. A failed inventory or manifest collection aborts before removals start.
Packed protection also rejects DFS prefixes with boundary slashes: manifest
publication trims them but DFS listing and canonical file keys preserve them.
Do not normalize an existing DFS namespace implicitly to resolve this mismatch.
Removal errors drain submitted requests before returning, so callers can safely
release exclusion.
`dfs_gc::verify_gc` reuses these Store and canonical packed-reference collectors
for read-only diagnostics. It lists existing canonical referenced objects and
reads their deletion markers without the GC age filter. It reports both source
sets and never repairs tags. Callers exclude packing and GC through the scan;
failed inventory, manifest, listing or tag reads do not yield a success report.
It does not establish existence or payload integrity of every reference.
The worker uses shared read guards for concurrent online packs and an exclusive
write guard for GC, held by blocking work through completion. External callers
remain responsible for cross-process exclusion.

Same-physical-cluster restore skips unpack only when cluster identity, content
bucket, canonical file paths, complete snapshot file references, and copy-source
account identity match the destination. Azure external copy endpoints require
unpack because matching container names do not establish account identity.
Copied files or offline overlays still require unpacking. The eligibility check
scans snapshot references directly and deduplicates shared files globally.
`unconverted_l0s` must name that snapshot's row L0 creates, and
`fts_pending_l0_ids` must name its columnar L0 creates. The declared file
reference follows from those creates. Shared recoverability validation checks
these worklists before direct restore or unpack file copying. Named restores of
already-unpacked manifests validate each shard and parent snapshot too, because
older unpackers could preserve cross-shard IDs and clear file references.
Worker routing moves a validated manifest bound to its physical cluster and DFS
instance into `restore_keyspace` as `RestoreSource::DirectPacked`. Named packed
manifests use `RestoreSource::PackedBackupName` and undergo validation when
loaded. Both packed paths construct `RestorePackEnv` at this common entry point.
This avoids repeating the full check or cloning the manifest. The shared packed
restore pipeline performs timestamp truncation, cross-keyspace range rewriting,
schema preparation, and encryption-config synchronization.

### Store startup and the backup timestamp

`storage.check_backup_ts` must stay enabled. The Store seeds `latest_backup_ts`
during initialization. After PD acknowledges `put_store` and before starting
Raft, `Node::start` advances it with a fresh default-group TSO. Online pack
reads the cross-group minimum `T = backup_ts` before scanning Store membership.
A Store that registers after the scan therefore starts serving with a commit
lower bound greater than T, including when it later becomes a Region leader.
[TikvServer::new](../cloud_server/src/tikv_server.rs) ·
[ConcurrencyManager::new_with_config](../concurrency_manager/src/lib.rs) ·
[Node::start](../cloud_server/src/node.rs) ·
[2PC primary commit](../../src/storage/txn/actions/commit.rs)

Before capture, every non-TiFlash, non-tombstone Store in the initial PD list
completes the backup-ts barrier, including followers. The final list includes
tombstones that PD still retains. A newly observed Store ID or a missing
prepared Store fails the attempt. Historical tombstones may disappear.
Capture also requires the process-local `online_snapshot_prepared_ts` gate.
During capture recovery, batches on the same Store share preparation at T.
Transient failures retry on that Store every 200 ms within the preparation
timeout. If preparation fails, its remaining batches return to PD leader
discovery together, subject to the overall attempt deadline.
[online_snapshot_prepared_ts](../cloud_server/src/status_server/mod.rs)

## Full restore: store and PD recovery

Full restore is less frequent but has strict correctness requirements.
It rehydrates the raft engine, replays WAL, and reconstructs PD metadata.

### Store ID remapping

The restore path always assumes a new cluster.
Store IDs in the backup must be remapped to avoid collisions:
- The new base is derived from the **latest** backup's alloc_id.
- A user-provided delta is added to avoid conflicts with post-backup stores.
- The mapping is deterministic: sorted store IDs map to increasing IDs.

Why is this needed?
- PD's alloc_id is monotonically increasing.
- A restored cluster should not reuse IDs that might still exist in PD
  or in object storage, or it can accidentally reuse old artifacts.

### setup_raft_engine in full restore

`restore_tikv` calls `setup_raft_engine` with `full_restore = true`:
- The rfengine snapshot (meta + rlog) is restored first.
- WAL for each epoch after the snapshot is replayed.
- Store and region metadata are rewritten with the new store IDs.

Key correctness checks:
- The snapshot epoch used is the latest valid snapshot before backup.
- WAL replay is bounded by backup_offset to avoid reading beyond backup_ts.

### PD metadata restore

`restore_pd` is intended for a **fresh** PD cluster.
It uses etcd transactions to guarantee atomic bootstrap:
- Writes cluster_id, alloc_id, and cluster meta in a single txn.
- Uses `create_revision == 0` to ensure the PD cluster is empty.

After bootstrap, keyspace metadata is written in batches because etcd
lacks a true bulk put API.

PD backup and restore preserve `affinity_groups/` and
`region_label/affinity_group/` metadata verbatim, including group ranges and
`balance_policy`. If target store IDs change during a full TiKV restore, PD
automatically expires unreachable targets and relearns them from the restored
replica layout during Region patrol according to each group's `balance_policy`.

Design rationale:
- The check protects against accidental restore into a live PD cluster.
- The new alloc_id is offset beyond all known store IDs to avoid reuse.

## Keyspace restore: the most complex path

Keyspace restore is the main reason this crate exists.
It reconstructs a **subset** of the data by keyspace range, and
can optionally restore into a different target keyspace.

### Restore pipeline (major steps)

The steps are reported through `RestoreStep` in strict order.
The core loop is:

```
Init -> LoadBackupMeta -> ExtractBackupShards
-> ResolveLocks -> FlushShards -> TruncateTs
-> SplitRegions -> AlignRegions
-> RestoreSnapshotsToServers -> RetainSstFiles -> Finalize
```

Each step is idempotent or retried with backoff.
Only a few steps can safely fail fast (e.g., invalid backup range).

### In-place vs cross-keyspace restore

Two modes are supported:
- **In-place**: restore into the same keyspace ID.
- **Cross-keyspace**: restore into a different keyspace ID.

Cross-keyspace restore rewrites the keyspace prefix in range boundaries
and shard metadata.
It is intentionally blocked for the default keyspace to avoid
catastrophic misrouting of data.

Source and target names are resolved through the PD HTTP control endpoint
(`PdControl::get_keyspace_by_name`), like the other restore control-plane
operations.

For metadata-based CMEK, restore outside the same-cluster in-place path
republishes the source encryption meta under a new file ID allocated by the
target PD before sending snapshots.
The key material is unchanged; restore appends the previous current epoch to
history and advances the current meta file ID. The restored file ID is newer
than metadata previously allocated by the target PD,
which preserves TiFlash's monotonic file-ID expectation when an empty target
was initialized with CMEK before restore.
Restore selects the compatible maximum from every reconstructed source shard
before target mutation. Compatibility requires ciphertext-identical coverage
of every older data key. The master-key wrapper may differ after a CMEK switch;
restore does not require access to an obsolete CMEK to compare source metadata.
History is retained as metadata but is not used to validate ancestry.
Shard sort order is never an encryption authority.
Target lifecycle and encryption-mode compatibility remain control-plane
responsibilities. After snapshots are retained, the existing restore flow
synchronizes the target CMEK config from the republished metadata.

### BackupCluster: shared state and invariants

`BackupCluster` is the workhorse that owns:
- A set of rfengine instances per store.
- A shared kvengine instance used for lock resolution and flushing.
- Shard metadata (range, files, raft state, and properties).
- Derived sets (shards needing flush, truncate, or columnar reset).

Important invariants:
- `sorted_shards` must cover the keyspace range without gaps.
- Full-range reconstruction excludes only peers whose persisted
  `RegionLocalState` is `Tombstone`; transitional states remain eligible so
  split and merge preprocessing can recover a continuous view.
- If persisted full-range peers are observed but tombstone filtering removes
  every eligible peer across all stores, reconstruction fails with an integrity
  error rather than treating the backup as a genuinely empty cluster.
- Full-range coverage verification returns a structured integrity error.
  Endpoint mismatches, gaps, or overlaps must abort reconstruction rather than
  publishing a partial view.
- `raw_metas` is consumed when initializing kvengine and must be
  reconstructed if the keyspace changes.
- This offline engine has no local GC worker. Each `load_shards` call must
  release retired parent snapshots on success or error; children retain the
  parent data they need. See `BackupCluster::setup_kv_engine_with`.
- `shards_need_flush` and `shards_need_truncate` are computed only after shards
  are loaded. Rfengine-backed restore derives them from Raft state; direct
  snapshot sources derive them from the materialized data.
- `BackupCluster` reuses a caller's resolved master key for restore or packing,
  or resolves it once from `restore_conf.security`. WAL scanning and KVEngine
  setup use the cached key.

### Raft-log backup and restore

The [Raft-log backup developer guide](../../doc/features/raft_log_backup.md)
covers Region snapshots, committed-log publication, and the shared restore
pipeline. Architectural requirements for the replay/restore boundary:

- Callers coordinate Raft-log backup directly through `native_br`, independently
  of cloud-worker HTTP tasks. [The client](src/raft_log_backup/client.rs) owns
  authentication, storage and request policy. Manifests record `safe_ts` from
  the effective PD GC state after Region capture, so they promise only history
  retained throughout capture. The
  [cloud-worker controller](../cloud_worker/src/raft_log_backup/mod.rs)
  manages continuity between scheduled backups. Standalone callers manage
  their own continuity.
  Workload policy mutation is gated by `testexport` to keep test controls out
  of the production client API.
- With timestamp checks enabled, Raft-log backup shares the online snapshot
  barrier. Every active Store, including followers that may become leaders,
  must fence commits through the inclusive cutoff before capture. The client
  checks Store membership again after all capture retries. A failed barrier
  or membership check marks every selected Region with `has_missing_commit_record`
  because the affected ranges are unknown. This permits publication with
  unproven timestamp completeness. Complete Region coverage remains mandatory.
- Use the `raft_log_backup` namespace consistently across Rust APIs, HTTP
  routes, configuration, metrics, failpoints, and manifest paths. Keep producers
  and consumers aligned when changing these external names.
- Backup and replay must support arbitrary Region sets across keyspaces. The
  current single-keyspace backup scope is a collection policy, never a restore
  restriction. Keyspace selection and coverage checks belong to the requested
  keyspace restore operation, while replay operates on individual Region epochs.
- The persisted data sequence belongs to the SST layout. Tail memtables and
  unresolved locks stay in the restore engine until all Regions are ready.
- Cluster identity validation belongs exclusively to the top-level API. Replay
  tasks and snapshot wire representations carry operational state, without
  cluster/keyspace identity fields added solely for validation. Restore policy
  receives any required source identity through trusted runtime context. Segment
  readers and object addressing are independent of stored cluster IDs.

Raft-log replay uses the same engine as native BR lock resolution and flush
([implementation](src/raft_log_backup/restore.rs)):
- PiTR lookup finds the earliest manifest whose retained range covers the cutoff.
  Restore validates the cutoff against the explicitly named manifest and replays
  its captured Region prefixes before applying the MVCC cutoff.
- Raft-log backup is an explicit backup type. Ordinary backup requests do
  not request Raft-group export or return export positions.
- Store capture uses ordinary leader snapshot reads after the optional timestamp
  barrier, then freezes each Region's current backupable prefix for publication.
  Later commits and membership-only epoch changes must not delay completion;
  Region logs need not become idle. Adding another completion condition requires
  explicit approval from a non-agent developer.
- [Range requests](src/raft_log_backup/client.rs) discover Store-local leaders
  independently of PD's leader view; worker and Store protocols upgrade together.
  The client owns complete coverage and Region-ID uniqueness; manifests trust
  that result. Region preparation failures leave coverage missing and share
  the retry budget with transport failures. Request validation failures still
  fail fast.
- Forced refresh republishes every initial snapshot and its replay tail from
  durable metadata and local logs without forcing a data flush. Even an idle
  Region needs a fresh segment meta ID to let GC advance as older manifests expire.
  Export eligibility comes from PD keyspace policy; backup requests preserve it.
- A backup has one `RegionMeta` per Region ID. [ResolvedBackupMeta](src/raft_log_backup/manifest.rs)
  resolves each selected snapshot and verifies log coverage from its index
  (exclusive) through the same Region's `state.replay_index()` (inclusive).
  Keep snapshot references in manifests and payloads in segment metadata.
  Decode a loaded snapshot only on replay admission to bound live shard layouts.
  Boundaries follow the
  [rfstore export contract](../rfstore/MAINTAINER_GUIDE.md#persistence-pipeline-rfengine-and-io-worker).
- Leader changes can produce overlapping log blocks across segments.
  [ContinuousLogBlocks](src/raft_log_backup/source.rs) selects one continuous range
  per Region and block class before download. First-pass blocks share their
  segment's compressed prefix until consumed in Region Raft order.
  `restore-raft-log-concurrency` bounds both active Regions and archive reads
  across all Regions. Each Region holds its decoded tail through synchronous
  recovery, which must finish before the engine can close.
- Restore expects the archive and its file dependencies in the restore worker's
  DFS namespace. Each snapshot and its original tail share a segment. Later
  extensions have higher IDs, so [discovery](src/raft_log_backup/source.rs)
  starts at the earliest snapshot with a tail. Fixed-width lowercase hex IDs
  keep LIST order consistent with publication order. A PD TSO taken after
  capture bounds the scan independently of `backup_ts`, which can precede
  publication. Snapshot-only Regions use direct reads. Bump the manifest
  version independently of the segment format when ignoring an extension
  would change restore semantics.
- Replay needs a fresh WAL on each attempt. Keep it on the restore volume so
  concurrent jobs cannot fill the node's system temporary directory.
- [GC reference collection](src/raft_log_backup/references.rs) retains every
  segment metadata object at or above the oldest snapshot segment ID across
  retained manifests. Each retained object protects all its data segments
  regardless of their IDs or replay overlap.
  Only manifest-selected snapshot ordinals contribute snapshot files, including
  their parent chains. Callers own metadata I/O and concurrency.
- Manifest construction validates only that selected Region states form one
  exact, gap-free keyspace tree. It must not read segments or add per-Region
  content preflight checks unless a concrete end-to-end failure can violate the
  export-state contract. Segment content and integrity validation belong to restore.
- Replay validates source metadata through shared preprocessing while preserving
  flush inputs and properties for restoration. Accepted ingest changes come from
  the initial snapshot. Replay loads the resulting snapshot before passing
  entries above its data sequence to the normal applier.
  This boundary requires careful review: source hard-limit switches can precede
  their flush records across batches, with intervening tail writes. Compaction
  outputs are unavailable; backup retention keeps their inputs. Unexpected
  topology or encryption state fails closed.
- [`RaftLogBackupError`](src/error.rs) variants must describe reusable failure
  classes or a specific condition that a caller explicitly needs to identify.
  Preserve diagnostic context and decode causes within those classes. Validation
  and internal encoding establish invariants; restore still requires complete,
  contiguous publications through each Region's target. Classified directories
  retain publication coverage independently of payload bounds: sparse metadata
  must still prove coverage, while a trailing flush record must not force reading
  already-persisted ordinary writes. Each block class certifies its own range.
  Each entry belongs to exactly one class. Merging both payloads restores the
  contiguous Raft tail, including empty entries and their terms.
- Keep the replayed memtables and live lock state in the restore engine until
  the shared lock resolver finishes. A sealed memtable can carry older
  transaction-file properties than the live shard. Resolution searches primary
  records across the complete restored keyspace, including Regions covered by
  their initial snapshots. The shared flush path persists the resolved data.
  The persisted max timestamp determines which Regions need all tables at load.
  Writes above the cutoff in the tail are covered by truncating flushed Regions.
- Exported-log state stays in the replay adapter. Online snapshots retain their
  captured Region metadata and memtables; `is_online_snapshot` gates source-voter
  placement, required scheduling guards, and target epoch fences.
- The Raft-log backup timestamp is the default MVCC cutoff. Replay ends
  at `nop_after_index`, which equals `exported_index` for
  Regions with an empty no-op suffix. An initial snapshot at or beyond this
  boundary can be restored directly. Lock resolution, flush, region alignment,
  snapshot delivery, and retained-file handling are shared with native BR.

### Shard selection and leader choice

Shard selection uses rfengine state directly rather than PD metadata.
Reasons:
- Backup is taken from store-local rfengine snapshots.
- PD metadata may be stale or missing in a partial restore scenario.

Leader selection uses raft state:
- The leader is chosen as the peer with max `(term, last_index)`.
- Store ID is a deterministic tie-breaker to avoid retry loops.
- If the chosen leader's commit index is behind its last index,
  commit is forced forward to allow preprocessing.

Why force commit forward?
- In tolerated-error scenarios, the true leader may be missing.
- The most up-to-date follower is still a safe replay source when
  its last index is committed in practice.

### Preprocessing raft logs

Preprocessing applies committed raft entries to rebuild in-memory
metadata that is not fully represented in the snapshot:
- `preprocess_shard` replays raft entries from `data_sequence + 1` to
  `commit + 1`.
- The resulting meta may include split or merge changes.
- If a split is detected (range changed), the shard set is reloaded
  to avoid complex in-place reconciliation.
- `restore_shard` is intentionally rejected in `PreprocessScene::Restore`.
  It is not a
  transactional record and carries no timestamp, so offline replay cannot tell
  whether it should survive the later `truncate_ts` step or be truncated away.
  Rejecting it is safer than replaying a restore barrier across an unknown
  PITR boundary.

This is intentionally conservative:
- Splits and merges are rare at the exact boundary of backup.
- Reloading provides a consistent view at the cost of extra I/O.
- Rejecting `restore_shard` is preferred over continuing with a partially
  preprocessed view; callers should retry with another backup.

### Overlapping shards and the intact chain

Shard ranges can overlap when followers lag during split/merge.
The restore logic models shards as edges in a DAG:
- Nodes are inner start/end keys.
- A valid restore path is a chain from keyspace start to end.

`find_intact_shards` walks this DAG to find a continuous coverage.
If no chain exists, restore fails early.
This avoids restoring a keyspace with gaps or overlaps.

### Lock resolution and transaction correctness

After shard extraction, **all locks are resolved** before truncation.
This is crucial and easy to get wrong:
- Lock CF cannot be truncated by timestamp.
- A committed primary key without its secondary locks can be
  compacted away after restore, causing data loss.

Lock resolution has these paths:
- **Normal locks** in LOCK CF are committed or rolled back.
- **Txn file locks** are handled using `TxnFileRef` and custom logs.
- **Shared-lock wrappers** in normal LOCK CF are deleted as lock cleanup.
  native_br does not reconstruct lock-only `WriteType::Lock` records or
  rollback metadata for shared-lock holders. This intentionally differs from
  online commit/resolve behavior: shared locks carry no user value, and
  native_br prioritizes restored user-visible data plus a clean LOCK CF.

Transaction status checks are expensive and cached:
- Ordinary pessimistic locks that never reached prewrite are deleted without
  looking up the primary or writing an MVCC record, as in online commit.
  Ordinary and txn-file prewrites for one `start_ts` share a primary. A
  `OnceCell` keyed by `start_ts` shares its lookup across shards and caches
  the outcome on success. A failed lookup can be retried.
- With a still-locked async primary, a secondary's recorded commit or rollback
  determines the outcome. A 2PC prewrite or a missing secondary record leaves
  the search open. Only a complete set of async prewrites allows restore to
  infer the commit timestamp from the maximum `min_commit_ts`.

Committed-lock materialization for ordinary `txn_types::Lock` values is a
separate step from status lookup:
- Once restore proves a lock is committed, it must still validate
  `commit_ts > start_ts` and `commit_ts >= min_commit_ts`.
- Restore mirrors online commit semantics for the final write record.
- Restore also preserves the commit metadata that still matters offline:
  `last_change_ts`, `versions_to_last_change`, `txn_source`, and the
  overlapped-rollback marker when the lock already recorded that `commit_ts`.

Concurrency pitfalls:
- `apply_custom_log_in_recover` conflicts with `load_unloaded_tables`.
- `ApplyLocks` enforces a per-shard mutex to prevent races.

Why use CloudReader instead of direct engine reads?
- It respects MVCC semantics and provides uniform access to locks
  and commit records across sharded storage.

### Flushing memtables and meta application

Some shards require flush because:
- Their raft last index exceeds snapshot data_sequence.
- They are derived from a parent snapshot (initial flush needed).

Flush logic:
- Each shard is flushed via kvengine to persist memtables.
- `MetaApplier` listens for change sets and applies them to shard meta.
- Before taking shard metadata back from the applier, require `all_persisted()`:
  txn-file secondary rollback can leave persistent property changes without KV
  bytes, so an empty memtable alone does not establish flush completion.

Why a separate MetaApplier thread?
- The kvengine emits change sets asynchronously during flush.
- The applier serializes metadata updates and captures errors.

### Truncation to truncate_ts

Truncation is applied to shards where `max_ts >= truncate_ts`:
- It uses kvengine's `truncate_with_ts` and applies the returned
  change set to shard metadata.
- This is the main mechanism enabling PITR within a keyspace.

Truncation happens after lock resolution to avoid dropping locks
that are needed to resolve committed transactions.

### Online snapshot source

`online_snapshot.rs` supplies a live-source adapter for near-current branches.
It records every source Region's identity, range, and version before selecting
`branch_ts`, registers a GC safe point at that timestamp, and holds a
source-keyspace `schedule=deny` lease while it discovers the source topology,
prepares the empty target, and captures every source Region from its leader.
Installing the rule does not
cancel operators that PD already accepted: the adapter snapshots active
operators before its first Region scan, waits for all active operators on
the scanned Region IDs, and then rescans the source keyspace after a wait.
After that stable scan, the target's `schedule=deny` lease is installed
before a lightweight plan splits and places the empty target once under both
scheduling guards. Only then does the adapter prepare current leader Stores
with the existing backup-ts barrier and begin capture. A leader transfer lazily prepares
the new leader Store before retrying capture. A Region split discards
the partial capture and re-captures the refined Region set at the same
`branch_ts`; a same-layout Region version change is also re-captured so the
attempt can finish its cleanup and report the conflict during the final
`file_refs` validation. Every capture-time split transition must follow
RFStore's batch-split invariant:
splitting one Region into N Regions increments every child version by N-1 and
keeps the parent ID on the rightmost child. The final `file_refs` validation
compares its observation with the pre-branch topology, so it accepts at most
one split generation for an initial Region; a child splitting again retries the
attempt.
Prepare success is determined only by the HTTP status. Capture
validation uses the Region/version/range, paired data sequence, and V3
memtable format carried by the payload rather than echoed response headers.
`online-snapshot-capture-concurrency` limits only concurrent Region payload
capture; completed payloads are still retained until the temporary engine is
materialized, so worker memory sizing remains an independent concern.

Captured full-CF memtables and immutable-file metadata are loaded into one
temporary KVEngine. Online restore constructs that engine directly rather than
through the packed-backup constructor: packed inputs have already resolved
locks, while online restore must load every L0/lock-CF file before running
`LockResolver`. The captured snapshot's `TXN_FILE_REF` property reloads
unresolved txn-file locks, while committed txn files attached to WRITE_CF
memtables remain in the V3 memtable payload. Captured memtables are installed
directly in KVEngine shards; their shard metadata remains owned by
`MetaApplier` until the shared flush completes. From `LockResolver` onward, the
normal flush, truncation, final target reconciliation, `RestoreShard`, and
retain pipeline is reused. The final reconciliation is normally a no-op, but it
splits and replaces descendants if the source topology refined during capture.
One in-memory hard deadline covers pre-capture target preparation through final
retention; it is never persisted. The final source `file_refs` phase uses a
five-minute cooperative deadline and a thirty-second timeout per Store request.
The online adapter does not clear or rebuild schema, vector, or FTS metadata;
timestamp correctness for those structures remains in the restore path shared
with PITR.
Every cross-keyspace restore synchronizes the target PD encryption config to
the complete restored source mode, including legacy and plaintext, so future
target files remain readable with the restored shard properties. In-place
Normal/PITR restore keeps its established behavior of patching the target only
for exported metadata encryption.

Before capture, online restore installs the target scheduling guard and then
attempts once to align target voters with source voter Stores under both guards,
tolerating a configured number of unaligned voters. Before the first
`RestoreShard`, it reconciles capture-time source splits under the target guard.
Region metadata checks and placement submissions use bounded concurrency;
`online-snapshot-placement-concurrency` defaults to 64. Each placement round
shares one active-operator snapshot and retains per-Region submission backoff.
The observed voter Store set alone defines convergence; while it does not match,
any active operator suppresses a conflicting submission. Preferred leader
placement remains best effort. A target-keyspace
`schedule=deny` lease is held from the pre-capture reconciliation
through the last successful `RestoreShard`. A transient renewal failure is tolerated only until the last
conservatively acknowledged TTL expires; crossing that deadline is terminal for
the attempt. Each online `RestoreShard` also fences the target Region's
`conf_ver` at the leader and rejects an already pending configuration change.
Version-only changes are reconciled only when the current topology is a
split-only refinement of the failed request range; merges and configuration
changes fail the attempt. Disk-full retries keep placement unchanged instead of
scattering Regions under this fence.

After target RestoreShard, a metadata-only source dump enumerates current typed
file references, including txn chunks from `TXN_FILE_REF`. The retain filter
processes only `R_target - S_source`; any dump or coverage-validation error
aborts the attempt before file retention because a complete leader-local
file-reference observation is required. After validating every response against
its scanned `(range, id, version)` tuple, the filter compares that topology with
the pre-`branch_ts` baseline before retaining files. Each Region's successful
stable `file_refs` access is
its own final observation boundary; a later change to that Region is outside
the check. One transition that exactly follows the batch-split invariant is
accepted; continuous splits are outside the supported model and are not
guaranteed to be detected.
RestoreShard atomically adds an extra increment to the affected Region version;
leader transfers do not, so rolling TiKV restarts and valid splits are ignored
while a RestoreShard or merge observed by the affected Region check makes the
attempt return an error.
Final retain skips files whose TSO-based file IDs are less than fifteen minutes
old. Production DFS GC enforces a thirty-minute minimum start-time safety
interval, leaving another fifteen minutes for clock drift and operational
delay. Test-only DFS GC profiles may use a shorter interval.

### Region pre-splitting and scatter

Before snapshot restore, target regions are split to match backup shards.
Why this is needed:
- Restoring a large shard into a large region is expensive and can
  overload a single store.
- Region splits improve parallelism and reduce per-region restore cost.

The logic uses two levels:
- **Coarse split** at a configurable factor to avoid too many splits.
- **Fine split** for the remaining boundaries.

Scatter is best-effort:
- Failure to scatter is not fatal but may lead to temporary hotspots.
- Online snapshot restore disables this coarse scatter because each split pass
  is followed by exact source-voter placement; scatter operators would only
  conflict with and delay that placement.

### Alignment of backup shards to target regions

Alignment maps backup shards onto the **current** target regions:
- Both are sorted by start key.
- Inner-key comparison handles cross-keyspace restore correctly.
- A region may map to multiple shards, or a shard may cover multiple regions.

Alignment is repeated on retry because region layout can change between
attempts (splits, merges, leadership changes).

### Snapshot generation and schema handling

For each target region, a new `ShardMeta` is constructed:
- File lists are filtered by overlap with the target range.
- Properties are merged with a helper to keep metadata consistent.
- The schema version effective at `truncate_ts` is read from the backup
  keyspace's TiDB meta KV using MVCC snapshot reads.
- If that version matches the backup schema file with the largest file ID, the
  file is reused after rewriting `restore_version` and target keyspace ID.
- If the versions differ, the schema is fully rebuilt from the backup meta KV
  at `truncate_ts`.
- One prepared schema file is shared by all target regions.

Why rewrite schema files?
- Schema versioning is used to guard columnar and indexing metadata.
- A restore must produce the schema view at `truncate_ts`, not the newer view
  represented by the backup-time schema file.

Columnar and vector index metadata:
- Columnar L0 lists are filtered to only include files in range.
- Vector index files are grouped by table/column/index ID.
- Missing columnar or vector files can trigger a reset to avoid
  restoring inconsistent metadata.
- PiTR decides derived-metadata retention before truncate rewrites allocate new
  file IDs. A Shard keeps columnar metadata only when its columnar table IDs
  match schema-at-T and every source columnar file ID is at or before
  `truncate_ts`; otherwise columnar, FTS, and vector metadata are reset
  together.
- With reusable columnar state, FTS is retained as a Shard-wide unit only when
  its tracked definitions match schema-at-T and all source FTS files are at or
  before `truncate_ts`. Vector retention is decided independently for each
  logical `(table_id, index_id, column_id)` index.
- A target Region may reuse a range-filtered subset of one backup Shard.
  Derived metadata is conservatively reset when it spans multiple backup
  Shards, because their coverage watermarks cannot be combined here without
  reconstructing pending work.

### Snapshot restore requests

Each snapshot is sent to the **current leader** of the region:
- The region's epoch is verified before sending.
- The restore request is retried until timeout.
- Disk-full errors are detected and trigger region scatter + retry.

Concurrency is controlled by a semaphore to limit in-flight requests.
This prevents excessive memory and network usage.
If one request returns a terminal error, the batch prevents queued requests
from starting but does not abort requests that may already have reached a
Store. It keeps the scheduling lease active and drains every spawned task
before returning the error, so a persisted terminal restore state means no
local batch task from the failed attempt is still running.

### Throughput throttling (optional)

If enabled, the restore process estimates the size of each snapshot
and uses a limiter to throttle total restore throughput.
Two estimation paths exist:
- **Local estimate**: sum sizes from snapshot metadata.
- **Calibrated estimate**: consult CSE nodes for missing files
  when total size exceeds a threshold.

Calibration is designed to be conservative:
- If a store does not respond, all files are considered missing.
- This slows down restore, which is safer than overloading a cluster.

### Retaining restored files in object storage

After a successful ordinary restore, all referenced SST/metadata files are
explicitly "retained" in object storage. Online snapshot restore may first
validate source Region versions and subtract files that are already referenced
by the source keyspace.
This is a guard against external cleanup policies that might
otherwise delete files still needed by CSE nodes.
The newly written schema-at-T file is retained explicitly because it is not
part of the source shard file inventory.

## WAL collection and replay

WAL handling is one of the most subtle parts of native_br.
It must bridge object storage, online store state, and rfengine replay
without gaps or overlaps.

### WAL epochs and chunk integrity

WAL data is organized by epoch.
For each epoch, WAL chunks are expected to be contiguous:
- Each chunk has `[start_off, end_off)`.
- The last chunk is marked with `last = true`.

`collect_wal_chunk_metas` enforces integrity:
- If `end_off == u64::MAX`, the last chunk must exist.
- If `end_off == 0`, continuity is required but "last" is not.

Why two modes?
- The last epoch may still be writing to DFS.
- Earlier epochs should be complete and verified strictly.

### Online WAL chunk fallback

The most error-prone case is the **last epoch**:
- DFS may not yet contain the tail of WAL.
- The restore still needs a complete WAL to replay up to backup_ts.

The fallback strategy is:
1. List chunk files from DFS.
2. If the last offset is short, fetch the tail directly from the store
   via `/rfengine/wal_chunk`.
3. If the store reports "epoch overwritten", wait for DFS to catch up
   and retry using DFS data only.

This handles the race between async WAL writer and DFS worker.
The design intentionally prefers DFS when possible to avoid
stale or overwritten online WAL.

### WAL assembly: memory vs local files

WAL chunks can be assembled in multiple modes:
- **In-memory** for normal restore.
- **Local files** when `lower_memory` is enabled.
- **Local chunks with cache hook** when object cache is used.

The assembly path is selected by `assemble_wal_chunks` based on:
- Whether chunks are memory or local files.
- Whether object cache is enabled (for decompressed cache mode).

Why support local-file mode?
- Some restores require replaying large amounts of WAL.
- Local files reduce memory usage at the cost of disk I/O.

### WAL readers and partial range reads

`LocalWalChunksReader` provides a streaming view of WAL:
- It lazily loads and decompresses each chunk.
- It supports reading a partial range `[start, end)`.
- Chunks are closed and released as the reader moves forward.

This is critical for large restores where WAL does not fit in memory.

### Replay into rfengine

Replay uses the rfengine API:
- The WAL reader is passed to `replay_wal_file`.
- For the last epoch, replay is truncated at `backup_offset`.
- Earlier epochs replay the full WAL range.

Full restore uses `full_restore = true`.
Keyspace restore uses `full_restore = false`, which allows rfengine
to apply keyspace-aware replay when supported (keyspace IDs are
provided during lightweight restore).

## Archive packaging for cold backups

Archive support exists to reduce object count and move cold backup
data to lower-cost storage classes.
It is intentionally separated from the main backup flow.

### Design overview

The archive process:
- Iterates daily backups in order.
- Looks ahead to the next real backup when a day has no backup meta; the
  legacy `skip-no-meta-days` setting is ignored.
- Computes **deleted files** between consecutive days.
- Writes deleted files and WAL/rlog into compact packages.
- Emits an index describing object addresses.

Empty archive input is a no-op, not an archive failure:
- Missing archive indexes from the requested start date only means the
  archiver should locate the first incremental backup.
- If no incremental backup exists from that date, the archive command
  succeeds without writing packages.
- `BackupEmptyForKeyspace(0)` during full-range archiving means there is no
  cluster data to archive for that backup date. The archiver keeps scanning
  later dates instead of ending the whole archive window.
  Other keyspace-empty errors remain restore errors.
- An archive candidate is considered to have cluster data only when its
  collected file map is non-empty. Empty candidates are kept as scan state
  but never write archive packages or indexes.
- A full-range candidate that returns `RejectReplayRestore` or
  `ShardRangeIntegrityError` is skipped at the calendar-date level. The last
  usable backup remains the comparison base, no archive package or index is
  written for the rejected candidate, and the existing next-backup lookup
  selects a later date. All other candidate errors remain fatal and do not
  advance archive scan state.

Why archive deleted files only?
- Unchanged files remain referenced by newer backups.
- Archiving only deleted files minimizes storage and avoids duplication.

### Archive index format and object addresses

Archive objects are addressed by `(package_id, offset, length)`.
The index supports two versions; v2 is the current format:
- v1: meta address + table file addresses.
- v2: meta address + per-store rlog/WAL addresses + table file addresses.

Store metadata includes:
- Snapshot meta and rlog addresses.
- A list of WAL epochs and chunk addresses.

Why store WAL separately?
- WAL is needed for replay and must be accessed by epoch.
- Keeping WAL addresses grouped enables streaming restore.

### ArchiveWriter behavior

`ArchiveWriter` appends objects into a buffer until it reaches
`max_archive_file_size`, then rotates to a new package:
- The first object is always the cluster backup meta.
- Each store's rlog/WAL data is appended before table files.
- Packages are stored in a cold storage class when supported.

Rotation is **not** optional:
- Keeping packages reasonably sized avoids huge object downloads
  during restore and fits within S3 request limits.

### ArchiveReader behavior

`ArchiveReader` builds an index map from the start date onward:
- The start date's index provides the meta address and store list.
- Later indices may provide more recent table file addresses.

Restoration uses the map as a lookup table:
- If a file is missing from the normal backup path, restore from archive.
- This is used in keyspace restore when older backups were archived.
- Archive inventories exclude columnar, vector, and FTS files. Restore still
  fetches all required row/schema/transaction files and resets the affected
  Shard's complete derived state for rebuilding.

Columnar files are special:
- If columnar or vector index files are missing, restore resets
  columnar metadata to avoid inconsistent state.

## Throughput limiter and store file cache

Throttling is optional but useful for large restores.
It keeps restore throughput under a configured maximum.

### Local size estimation

`ThroughputLimiter::estimate_snapshot_size_locally`:
- Sums L0, table, and blob sizes from snapshot metadata.
- For IA storage class, estimates table size by meta overhead only.

This is intentionally approximate.
Accuracy is improved by calibration when enabled.

### Calibration from CSE nodes

When the total estimated size exceeds a threshold:
- The restore queries CSE nodes for existing SST files.
- Only **missing** files are counted toward restore size.

`StoresFiles` caches store responses with a TTL.
If a store is unreachable:
- All files are treated as missing.
- The limiter slows down restore (safe but conservative).

Why tolerate missing store responses?
- The restore can continue even if one replica is down.
- Over-throttling is safer than under-throttling.

## Metrics that matter in practice

This crate exposes a small set of metrics that reflect real issues.

Backup:
- `native_br_backup_success`, `native_br_backup_error`.
- `native_br_backup_missing_commit_record`: backup consistency warning.
- `native_br_backup_batch_size`: batch sizes in backup worker.

Archive:
- `native_br_archive_candidate_skipped_total{reason=...}`: candidates skipped
  after reconstruction proves they are unsafe to use as an archive boundary.

Restore:
- `native_br_restore_error{type=...}`: categorized restore failures.
- `native_br_restore_pending_data_size`: throttler queue size.
- `native_br_restored_data_size`, `native_br_restored_kv_size`.
- Raft-group read-size observations distinguish complete metadata objects from
  compressed data-block ranges. Repeated reads count again; compare transfer
  volume separately from the deduplicated storage inventory.

WAL:
- `native_br_restore_rfengine_wal_epoch_overwritten_error`.

Packed reader:
- `native_br_packed_reader_scanned_shards_total` and
  `native_br_packed_reader_emitted_kv_total` report completed scan work.
- `native_br_packed_reader_ssts_total{state=...}` reports candidate, retained,
  and missing-bound SST observations.
- `native_br_packed_reader_phase_duration_seconds{phase=...}` reports
  per-operation snapshot, object-read, and iteration latency.

Interpretation hints:
- A rising WAL epoch overwritten count usually means DFS is lagging.

## Operational guidance and failure modes

This section is intentionally opinionated.
It is where most maintenance mistakes happen.

### Time boundaries and safety

- Always validate `truncate_ts` against `safe_ts` and `backup_ts`.
- For archive-based restore, `truncate_ts` is forced to `backup_ts`.
- Avoid restoring data earlier than safe_ts unless you fully control
  GC configuration and can prove safety.

### Tolerated errors during restore

`RestoreConfig.tolerate_err` and `strict_tolerate` are dangerous knobs:
- Tolerance is only safe for errors that do not affect data completeness
  (e.g., transient store unavailability during WAL fetch).
- If backup already tolerated errors, restore refuses to tolerate more.

When in doubt, keep tolerance at zero and fail fast.

### Lower-memory mode and WAL cache

`lower_memory` and `cache_for_decompressed_wal_chunks` are useful
for large restores but change performance characteristics:
- Lower memory mode writes WAL chunks to local disk.
- Decompressed cache can increase CPU efficiency but uses memory.

Always consider local disk capacity when enabling these options.

### Region split strategy

`coarse_split_regions_factor` trades off:
- Fewer splits (faster pre-split) vs larger restore units.
- More splits (slower pre-split) vs better restore parallelism.

Use higher values for large keyspaces to avoid split storms.

### TiFlash replica removal

In-place keyspace restore removes TiFlash replicas first:
- TiFlash may lag or keep stale data.
- The restore waits for TiFlash to acknowledge removal before proceeding.
- If PD reports no TiFlash stores, restore skips TiFlash placement-rule HTTP
  calls entirely.

If this step times out, investigate TiFlash availability and
placement rule configurations.

## Debugging and observability

### Step reporting

`step!` and `step_error!` emit structured log lines.
Set `STEP_TO_STDOUT` to mirror these to stdout for CLI tooling.

Use this when debugging interactive restore flows.

### Failpoints

Failpoints exist in backup store paths (e.g., `native_br::backup_store`).
Use them to simulate store failures or slow responses.

### Logs and crash analysis

The repository-level tip applies here too:
- Use `LOG_FILE=/tmp/test.log` to capture panics.
- Some panic hooks may call `_exit(1)` without flushing logs.

## Testing and validation

Exercise the durable producer/consumer boundary and assert the data visibility
or resource retention it guarantees. Derive expected data independently of the
history builder. Test archive selection with complete objects and observed DFS
reads. Prefer the [export worker](../rfstore/src/store/raft_log_backup/testing/worker.rs)
over hand-built publications. Construct malformed objects directly when needed.

Suggested workflows:
- `cargo test -p native_br` for unit tests.
- `cargo test -p native_br --features failpoints` for failpoint coverage.
- `cargo test -p tests --test cloud_engine` for integration flows.

When changing restore logic, also consider running:
- Targeted nextest runs for keyspace restore tests.

## Appendix: error taxonomy (what to expect)

A few error classes are particularly important:
- **WalChunkIntegrityError**: often a DFS lag or partial upload.
- **RegionVerNotMatch / RegionNotFoundOrNoLeader**: retriable,
  caused by region movement during restore.
- **StoreDiskFull**: triggers region scatter and backoff.

Errors are deliberately bubbled with context so callers can choose
whether to retry, tolerate, or abort.

## Appendix: invariants to protect when changing code

If you change any of these, re-evaluate correctness carefully:
- A backup must not advance GC safe point before it is fully written.
- WAL replay for the last epoch must not exceed backup_offset.
- A restore must not mix shards from different keyspace ranges.
- Lock resolution must happen before truncate_ts is applied.
- Shard ranges must cover the keyspace range without gaps.
- Restored schema files must represent the backup meta KV snapshot at
  `truncate_ts` and use the target keyspace ID.

Violating these invariants can lead to silent data loss.
