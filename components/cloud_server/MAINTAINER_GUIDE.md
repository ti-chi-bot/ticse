# cloud_server Maintainer Guide

This document is for maintainers of the `components/cloud_server` crate.
It focuses on design intent, invariants, and failure behavior.
It intentionally skips routine API details that are easy to read in code.
When you need exact struct fields, read the source under `components/cloud_server/src`.

This guide assumes you already understand distributed storage systems and Raft at a high level.
It explains how cloud_server wires the cloud engine stack together.
The goal is to make it safe to change, debug, and extend this component.

## Quick index
- Scope and mental model
- Component boundaries and responsibility split
- High level architecture diagram
- Project map and reading order
- Threading model and workers
- Startup lifecycle (prepare -> setup -> run)
- Identity, StoreIdent, and bootstrap
- Engine initialization and DFS integration
- Flow control and resource control
- RaftKv engine wrapper
- Custom raft log encoding and txn semantics
- Async write and snapshot flows
- Replica read lock check and read index handling
- Raft transport overview
- RaftClient queueing, batching, and backoff
- Address resolver and store cache
- gRPC server lifecycle
- gRPC service patterns (unary, streaming, batch)
- Request batching heuristics
- Import SST service flow
- Backup and diagnostics services
- Status server architecture
- Status endpoints (by family, not exhaustive)
- Status server security gating
- Recovery, blacklist, and panic region handling
- Observability and metrics
- Failure modes and invariants
- Testing and harnesses
- Debugging playbook
- Glossary
- References

## Scope and mental model
cloud_server is the server runtime for the Cloud Storage Engine stack.
It is the glue that wires the storage engine, Raft store, and RPC services.
It owns the startup sequence, gRPC server, status server, and transport.
It does not own Raft state machines or storage engines themselves.

Think of cloud_server as the process coordinator.
It configures and starts rfstore (Raft layer) and kvengine (data layer).
It exposes RPC endpoints used by TiDB, client libraries, and internal workers.
It also exposes administrative HTTP endpoints via the status server.

What this guide covers.
- How cloud_server initializes, owns, and shuts down core components.
- How it wires Raft transport, address resolution, and gRPC services.
- How async write, snapshot, and custom raft log flows work together.
- Why specific ordering and gating choices exist in startup and shutdown.

What this guide intentionally skips.
- Exhaustive RPC method lists and request/response structs.
- Routine config fields whose meaning is obvious from code.
- Implementation details inside kvengine, rfengine, and rfstore.

If you need deeper details.
- rfstore behavior: `components/rfstore/README.md`.
- kvengine behavior: `components/kvengine/README.md`.
- rfengine behavior: `components/rfengine/README.md`.
- txn file feature: `doc/features/txn_file.md`.

## Component boundaries and responsibility split
cloud_server sits between external callers and the storage stack.
Its responsibilities are process and network facing.
Its dependencies implement the storage semantics.

Boundary summary.
- rfstore owns Raft groups and apply logic.
- kvengine owns user data and shard metadata.
- rfengine owns Raft log persistence.
- cloud_server owns lifecycle, network, and service wiring.

Why this separation matters.
- It keeps Raft and storage correctness logic in dedicated crates.
- It keeps server orchestration changes localized and testable.
- It allows alternative server front ends without rewriting rfstore.

## High level architecture
cloud_server is the component that binds together IO, Raft, and RPC.
It also maintains a control plane (status server) separate from data plane.

Simplified diagram.
```ascii
+-------------------+        +-------------------+
|   RPC clients     |        |        PD         |
| (TiDB, tools,     |        |   metadata + ts   |
|  tikv-worker)     |        +---------+---------+
+---------+---------+                  ^
          |                            |
          v                            |
+---------+----------------------------+---------+
|                cloud_server                   |
|  - TikvServer lifecycle                        |
|  - gRPC server + services                      |
|  - Status server (HTTP)                        |
|  - Raft transport (RaftClient)                 |
+---------+----------------------------+---------+
          |                            |
          v                            v
+---------+---------+        +---------+---------+
|     rfstore       |        |     kvengine     |
|  Raft groups      |        |  data + shards   |
+---------+---------+        +---------+---------+
          |                            |
          v                            v
       rfengine                    DFS / local
```

Control plane vs data plane.
- Data plane: gRPC Tikv service, Raft transport, storage RPCs.
- Control plane: status server, config management, recovery endpoints.

## Project map and reading order
Start here if you are new to cloud_server.
This order mirrors the startup path and request flow.

Core lifecycle and wiring.
- `components/cloud_server/src/tikv_server.rs`.
- `components/cloud_server/src/setup.rs`.
- `components/cloud_server/src/node.rs`.

RPC and server side surface.
- `components/cloud_server/src/server.rs`.
- `components/cloud_server/src/service/kv.rs`.
- `components/cloud_server/src/service/batch.rs`.
- `components/cloud_server/src/service/sst_service.rs`.
- `components/cloud_server/src/service/diagnostics/mod.rs`.

Raft transport and address resolution.
- `components/cloud_server/src/raft_client.rs`.
- `components/cloud_server/src/transport.rs`.
- `components/cloud_server/src/resolve.rs`.

Engine wrapper and request encoding.
- `components/cloud_server/src/raftkv.rs`.

Status server.
- `components/cloud_server/src/status_server/mod.rs`.
- `components/cloud_server/src/status_server/metrics.rs`.

Heap profile utilities (shared component used by cloud_server and cloud_worker).
- `components/memory_profile/src/lib.rs`.

Entry points.
- `cmd/tikv-server/src/main.rs` uses `cloud_server::TikvServer`.

Related docs worth keeping open.
- `components/rfstore/README.md` for Raft store internals.
- `components/kvengine/README.md` for shard and file layout.
- `doc/features/txn_file.md` for txn file write flow details.

## Threading model and workers
cloud_server uses multiple thread pools and worker types.
These are configured to isolate workloads and avoid starvation.

Thread pools used by cloud_server.
- gRPC worker threads (grpcio env, sized by cpu_cores quota and grpc_concurrency_factor).
- Read pools (unified yatp read pool).
- Scheduler worker pool, which defaults to a dedicated pool and only reuses
  the unified read pool when `storage.use-separated-scheduler-pool` is false.
- Debug thread pool (used by diagnostics).
- Status server runtime thread pool (HTTP server).
- Import SST runtime (per importer).
- Background worker (general purpose).

Additional runtime loops.
- stats_pool for gRPC thread load and memory sampling.
- global timer tasks used by load statistics and sampling intervals.

Why stats_pool exists.
- The gRPC server itself should avoid expensive periodic work.
- Load statistics and memory sampling are isolated from request paths.

Worker loops and schedulers.
- PD worker (for PD tasks from rfstore).
- Address resolver worker (resolve store address via PD).
- Resource metering workers (recorder, reporter, single target).

Read pool selection.
- `storage.enable-get-in-read-pool` controls whether transactional point-get
  storage work executes as one task in the unified read pool. It can be changed
  online. Keyspace fairness takes precedence and always sends that task through
  the keyspace fair queue; gRPC request decoding and response encoding remain
  on the gRPC side.

Write scheduler selection.
- `storage.scheduler-keyspace-fairness.enabled` requires a separated YATP pool.
  It is startup-only and default off. The server passes the write fairness
  policy into `SchedPool::new_yatp`; read CPU gates and read-pool task limits
  are not attached to this pool. See the
  [write scheduler contract](../../doc/features/scheduler-keyspace-fairness.md).

Design rationale.
- Keep admin and debug work off the data plane.
- Avoid blocking gRPC threads with heavy IO.
- Preserve predictable latency under high load.

Key invariants.
- gRPC services are registered before server start.
- Workers that depend on engines are started after engines open.
- Background workers are stopped before engines are closed.

## Startup lifecycle
Startup in cloud_server is deliberate and sequential.
Many components depend on earlier initialization steps.
The startup is split across `prepare`, `setup`, and `run`.

### Phase 1: prepare
`TikvServer::prepare` does early environment and connection setup.
It runs before full config validation and before engines are opened.
Key reasons for this ordering.
- Logging must be configured before anything else can fail.
- PD connection is needed to derive cluster id and feature gate.
- DFS selection determines engine options and encryption setup.

Key steps.
- Initialize logging (`setup::initial_logger`).
- Print build version and resource quota.
- Check critical environment variables and set panic hooks.
- Apply environment overrides before building `SecurityManager`, so TLS consumers
  and the effective security config use the same certificate paths.
- Build gRPC environment with thread count from CPU quota.
- Connect to PD and fetch the cluster id.
- Choose DFS implementation based on config.

DFS selection logic (simplified).
- If S3 bucket and endpoint are empty, use builtin DFS.
- If endpoint is `memory`, use in-memory DFS for tests.
- Else use S3 DFS with configured endpoint and credentials.

Important design note.
- DFS choice happens before engines open because it affects engine paths.
- The choice also controls IA defaults and remote compactor behavior.

### Phase 2: setup
`TikvServer::setup` constructs the server object and opens engines.
It does config validation and initializes resource controllers.

Key steps.
- Validate config and persist it (`init_config`).
- Share one [keyspace config provider](../pd_client/src/keyspace_config.rs) with
  rfstore. `pd.watch-keyspace-config` opts TiKV into the PD subscription and
  its full-keyspace metadata cost. Startup proceeds while the provider syncs.
- Probe the effective advertised store and status endpoints before opening
  engines. Hostname resolution waits up to the shared network-inspection
  threshold per endpoint. A timeout is advisory and does not cancel the
  underlying system resolver thread.
- Initialize flow control and store limiter.
- Build IO rate limiter and set the IO budget.
- Create master key for encryption from security config.
- For either active cold-region policy, record the lease guard timestamp before
  engine recovery and wait out any remainder before creating `RaftBatchSystem`.
- Open rfengine and kvengine (see Engine initialization).
- Create the rfstore `RaftBatchSystem` and router.
- Create background workers (worker pool, resolver worker).
- Initialize concurrency manager using PD TSO.
- Initialize resource controller.
- Lock in storage-size metric label schemas via `init_store_size_metric` and
  `init_keyspace_size_metric` before any emit.

Design rationale.
- Config validation happens before engine open to prevent wrong path usage.
- Flow control and rate limiting must be ready before storage starts.
- Concurrency manager must use a recent PD TSO for lock correctness.

### Phase 3: run
`TikvServer::run` wires everything and starts serving.
It should be called only after `setup` has completed.

Key steps in run order.
- Register memory usage high water thresholds.
- Check for conflicting addresses in lock dir.
- Acquire file locks and check for panic mark files.
- Initialize Yatp metrics (one time global).
- Build `RaftKv` wrapper and local reader.
- Build servers, storage, and Raft node (`init_servers`).
- Register gRPC services (`register_services`).
- Start metrics flushing background task.
- Bind and start the gRPC server.
- Start status server if enabled.
- Start memory profile auto-dump observer.
- Start safe point watchers and metrics push (if configured).
- Start the resource controller.

Design rationale.
- gRPC services must be registered before the server is built and started.
- Status server is intentionally separate from gRPC server for isolation.
- The run order ensures the Raft node is started before exposing RPCs.

### Shutdown
`TikvServer::stop` and `TikvServer::force_stop` drive shutdown.
They ensure that services stop before engines are closed.

Key shutdown steps.
- Stop gRPC server and health service.
- Stop rfstore node and region info accessor.
- Stop lock manager, background workers, and status server.
- Close rfengine writer and stop its worker.
- Stop resource controller.
- Release lock files (best effort).

Important invariant.
- Never close engines before stopping components that may access them.

## Config controller and online config
cloud_server uses ConfigController to manage runtime configuration changes.
It is created during init_config and passed to status server and modules.

Candidate resolution lives in `src/config_reload.rs`: reuse startup parsing,
overrides, and validation, never `prepare` or `init_config` (which initialize and
persist). File-based reload requires an original startup config path; never adopt
validation's generated `last_tikv.toml` fallback. Retain parsed CLI defaults and
the pre-validation memory throttling threshold alongside the validated config.
TLS uses the environment-overridden security config and is compared through the
validated config.
Validation never publishes compression metrics; startup publishes the active
settings after the persisted-config compatibility check, not while validating
candidates or historical settings. Serde-visible comparison
(`tikv::config::reload`) must precede the partial online diff. Serde alone controls
field visibility and precision: omitted fields, even runtime-affecting ones, are
not compared, and no round-trip or typed-equality coverage check is performed.
Candidate validation remains separate; diagnostics expose field paths, never
comparison values. Override diagnostics match names literally rather than
duplicating compatibility migrations, so legacy names may be missing or retain
their old spelling; effective config resolution still applies compatibility.

`PUT /config/reload` ([ReloadContext::reload](src/config_reload.rs)) takes
`ConfigController::lock_updates`, the lock that `POST /config` takes, before it
reads the startup file, and holds it until the reload is applied; otherwise a
persisting POST could land between hashing and applying. It compares the digest
of the exact bytes before parsing and resolves those bytes. `UpdateGuard::reload`
compares the candidate with the live config, dispatches only changes accepted by
the manager dry runs (in module name order), and rejects the whole file before
applying anything if any other field changed. Reload never writes the file, so a
later persisting `POST /config` makes the mounted file differ from its published
digest. Once the controller can no longer prove what the managers run, no later
reload reports `reloaded` or `unchanged` until restart: see
`ReloadError::RuntimeStateUncertain`, which the restart-only engine switches of
`/build_columnar` and `/build_fts_index` also set. The operator contract and
rollout protocol are in
[config-hot-reload.md](../../doc/features/config-hot-reload.md).

Registration highlights.
- Resource metering config manager updates recorder and reporter behavior.
- Resource control config manager updates resource controller policy.
- Backup endpoint config manager allows runtime tuning of backup settings.
- The DFS manager replaces the configured compaction endpoint on the open
  engine. The dedicated Analyze and SQL Checksum route is updated separately
  by the kvengine config manager.

Why this matters.
- Cloud workloads require safe online tuning without restarts.
- The status server exposes config updates and validation.

## Identity, StoreIdent, and bootstrap
cloud_server owns store identity and bootstrap decisions.
This logic lives in `node.rs` and is invoked during `init_servers`.

### Store identity
Each store is identified by a store id assigned by PD.
On disk, the store id and cluster id are stored in `StoreIdent`.
When starting, cloud_server checks for an existing StoreIdent.

Key behaviors.
- If the cluster id in StoreIdent mismatches PD, startup fails.
- If StoreIdent is missing, a new store id is allocated.
- The store id is also set on kvengine and rfengine.

### Cluster bootstrap
If the cluster is not bootstrapped, the first store may bootstrap it.
The sequence is explicitly guarded and retried.

Bootstrap flow (simplified).
1. Check if a prepared bootstrap region exists on disk.
2. Ask PD if the cluster is bootstrapped.
3. If not bootstrapped, allocate region id and peer id.
4. Prepare bootstrap state in engines.
5. Try PD bootstrap.
6. Clear prepared state on success or if PD has bootstrapped already.

Why this design.
- Prevents multiple stores bootstrapping simultaneously.
- Allows idempotent restart if the process dies mid bootstrap.
- The prepared bootstrap state survives restarts.

### Store start
Once identity is established, the Raft store is started.
`Node::start` spawns rfstore workers via `RaftBatchSystem`.
After PD registers the Store and before Raft starts, a Store with backup-ts
checks enabled advances its minimum commit timestamp using a fresh default-group
TSO. This covers snapshots whose membership scans preceded registration.

Important invariants.
- `Node::start` must run after store id and cluster id are set.
- The router and transports must exist before rfstore starts.

## Server wiring details
`init_servers` is where the core runtime wiring happens.
It builds storage, coprocessor, lock manager, and the gRPC server.

Key wiring steps.
- Create LockManager and register deadlock observer hooks.
- Build the unified yatp read pool.
- Create debug thread pool shared by diagnostics service.
- Initialize resource metering recorder, reporter, and sink workers.
- Register ConfigController modules for resource metering.
- Create Storage backed by RaftKv and ConcurrencyManager.
- Register ReplicaReadLockChecker in CoprocessorHost.
- Create coprocessor Endpoint and configure remote execution settings.
- Share StorageRuntimeConfig's lock-hint policy with the Endpoint so online
  origin-policy changes atomically affect both entry points. Filter hints before
  memory-lock checks and forwarding; retain each request's initial decision.
- Create Server with gRPC environment, transport, and read pool.
- Initialize SstImporter and set compression types for CFs.
- Start Node with transports, store meta, and importer.
- Start CDC after Node. Before requesting a snapshot, each incremental scan
  records a deadline equal to two thirds of the startup value of
  `raftstore.local-file-gc-timeout`. The scan checks it before its initial
  snapshot access and before each delta-scan batch; an expired scan truncates
  pending events and returns `Congested` instead of reading another batch.
  Resolver lock scans are covered by the initial check and are expected to be
  short.
  Compaction refreshes the mtime of retired local files, so the deadline leaves
  one third of the configured lifetime for an in-flight batch. CDC does not
  track online changes to the GC timeout; rfstore preserves the same safety
  bound by rejecting online decreases below the process startup value.

Why this structure.
- LockManager and concurrency manager must be in place before storage.
- The coprocessor endpoint needs the read pool and resource control.
- Install the coprocessor resource controller before building its remote context, because
  load-aware remote dispatch captures the controller's total CPU monitor at construction.
- Importer and backup services depend on storage and router.

Resource metering detail.
- Recorder and reporter workers are started and stored for shutdown.
- A single target worker sends reports to a configured receiver.
- ConfigController updates metering behavior online.

Why this matters.
- Metering is used for billing and workload attribution in cloud deployments.
- It must be isolated from latency critical paths.

## Engine initialization and DFS integration
cloud_server opens and configures both rfengine and kvengine.
This is where cloud-specific storage behavior is bound in.

### rfengine
rfengine is opened by `init_raft_engine`.
It is given the raftdb path, data dir, and optional DFS handle.

Why DFS matters for rfengine.
- rfengine can place or access raft WAL chunks on DFS.
- The DFS handle must be available to avoid corrupting WAL layout.

### kvengine
kvengine is opened by `init_kv_engine`.
It needs DFS, multiple local directories, and config options.

Key initialization steps.
- Compute block cache capacity from total memory or config.
- Ensure all local directories exist (main + extra dirs).
- Apply RocksDB-derived settings (memtable, block size, compression).
- Enable flow control, IA, and columnar settings.
- Configure remote compactor addresses and concurrency limits.
- Choose txn file worker pool size based on memory.
- Build the PD id allocator and meta change listener.
- Pass recovery handler and blacklist to kvengine. With the default-on,
  restart-only `kvengine.meta-pack` setting, install the reader and scheduler
  before recovery and start the cache writer only after shard loading. The
  cache lives at `<data-dir>/metas.pack`; cache open/start failures disable it
  without preventing startup. Stop it before closing kvengine so queued
  metadata is available on the next restart. See the
  [MetaPack invariants](../kvengine/MAINTAINER_GUIDE.md#134-meta-pack-and-tiny-metadata).

Important constraints.
- `max_mem_table_size` is capped to kvengine maximum.
- Flow control thresholds are derived from config and must be consistent.
- Some options are intentionally dynamic (IA capacity is always dynamic).

### DFS selection
DFS selection is done in `prepare`.
DFS controls where data files are stored and how reads are performed.

Paths and semantics.
- builtin DFS uses PD-backed metadata for local operations.
- S3 DFS uses an object store for file persistence.
- In-memory DFS is only for tests and does not persist data.

### IO rate limiter and store limiter
Two layers of IO control are initialized.
- `IoRateLimiter` enforces global bytes per second limit.
- `StoreLimiter` enforces storage flow control (write throttling).

Why two layers.
- The IO rate limiter is a global budget shared across operations.
- The store limiter is a dynamic throttle based on memory usage feedback.

IO metrics flusher.
- IO stats are collected from either the OS collector or the rate limiter.
- Proc accounting derives `Other` from process I/O minus classified thread I/O.
  Only threads that change I/O type need TLS registration. Process sampling must
  precede the thread snapshot and flush; incomplete samples keep `Other` unchanged.
  Sampling skew can delay `Other` increments until a later collection.
- A background task periodically flushes IO metrics to Prometheus.

### Kubernetes data volumes
Before persisting the immutable directory layout, [startup](src/setup.rs)
checks that extra directories use distinct disks, separate from the primary
data directory, KV database and container root. The local device resolver
groups partitions by parent disk when Linux sysfs exposes that mapping and
otherwise uses the filesystem device number. The primary data directory
retains its minimum capacity check before engine initialization.

### Panic regions and blacklist escalation
cloud_server uses panic region files to build a blacklist.
This is a recovery safety net after repeated panics.

Key inputs.
- Panic region files are discovered in the data directory.
- Region to peer mapping is loaded from rfengine.
- Snapshot metadata gives keyspace and table id.

Escalation logic.
- Count panics per table and keyspace.
- If counts exceed thresholds, add to blacklist.
- Merge with blacklist config files and recovery blacklist.
- Apply whitelist overrides (whitelist wins).

Design rationale.
- Prevents repeatedly crashing regions from being reopened immediately.
- Escalation to table and keyspace avoids many individual region entries.
- The logic is data driven and resilient to partial data loss.

## Flow control and resource control
Several subsystems regulate workload and resource usage.
These are initialized in `setup` and registered in config controller.

### Flow control
Flow control uses a `StoreLimiter` and `FlowController`.
It ties memory usage to write throttling.

Key design points.
- The max speed is derived from hard limit and PD heartbeat interval.
- The min speed is clamped to `CLOUD_MIN_THROTTLE_SPEED`.
- Flow control is enabled via storage config.

### Resource controller
`ResourceController` coordinates resource control subscriptions.
It registers subscribers for read and transfer leader tasks.

Where it matters.
- The unified read pool uses read limiter subscriptions.
- Transfer leader operations are throttled to avoid cluster churn.
- CPU throttling separates burst capacity (`burst-window`) from refill cadence
  (`refill-interval`). Both settings are restart-only. Fair-queue dispatch,
  legacy request admission, and runtime token allocation retry at the exact
  absolute deadline of the bucket that blocked them.
- The `100ms` burst-window default preserves the effective bucket capacity from
  before this separation. Raising it to `300ms` or `500ms` would allow three or
  five times as many cached tokens and therefore requires explicit burst/cap
  validation instead of being treated as a refill-cadence optimization.
- `enable-fair-allocation` is a legacy-throttle burst-share guard. It is not the
  read-pool keyspace fairness switch.

### Concurrency manager and lock tracking
ConcurrencyManager is initialized using PD TSO.
It is used by RaftKv, replica read lock checking, and backup flows.

Key usage points.
- Update max ts on read index paths to enforce monotonicity.
- Track backup_ts to coordinate snapshot and backup safety.
- Provide lock checks for replica reads via ReadIndexObserver.

## RaftKv engine wrapper
`RaftKv` is the engine wrapper exposed to the Storage layer.
It bridges storage requests to rfstore via Raft commands.

### Purpose
- Convert Storage write and read calls into Raft commands. MVCC modifications
  carry an unversioned `Key` and a separate timestamp (`PutVersion` / `DeleteVersion`);
  lock records use `PutLock` / `DeleteLock` with no CF argument. Generic fixture
  KV writes live only on BTreeEngine. All point modifications reject timestamp
  suffixes. Generic Raft requests own timestamp encoding/decoding; BTreeEngine
  writes never infer versions from keys.
- Provide async write and snapshot APIs for Storage.
- Track write progress and provide proposed and committed events.

### Async write flow
`async_write` is the central write path for KV operations.
It builds a `RaftCmdRequest` and sends it to rfstore.
It returns a stream of `WriteEvent` values.

Key stages.
1. Validate request (non empty writes, failpoints).
2. Convert `WriteData` into a custom raft log request.
3. Build request header and set flags (one_pc, stale read, etc).
4. Send to rfstore with a callback that completes the WriteRes stream.
   Only ordinary inline MVCC encoding grants Raft IO reorder permission.
   The generic command path, file-backed transactions, and flashback stay ordered.
5. Update metrics based on result and duration.

Why a stream.
- Some callers want proposed and committed events before apply.
- The stream model lets them subscribe to those events efficiently.

Safety handling.
- If the on_applied callback is dropped, the write becomes undetermined.
- The callback is wrapped with `must_call` to enforce completion.

### Async snapshot flow
`async_snapshot` issues a Raft `Snap` command.
It returns a future that resolves to a `RegionSnapshot`.

Key behaviors.
- The request may include key ranges and a read index start_ts.
- Stale reads set a special flag and include start_ts in flag_data.
- The response may contain either a snapshot or an error response.

Why it is async.
- Snapshot acquisition can be slow and should not block threads.
- It also allows cancellation and integrates with async scheduling.

### Custom raft log encoding
`modifies_to_requests` encodes logical txn operations into a custom log.
This is a key cloud engine optimization.

Design goals.
- Shrink Raft log size by storing only essential metadata.
- Avoid repeated value payloads when they can be fetched on apply.
- Preserve transactional semantics and rollback safety.

Key cases (conceptual).
- Prewrite merges default CF values into lock values when possible.
- Commit stores key + commit_ts and applies the value on apply.
- OnePc handles put, del, and lock in a single log entry.
- Rollback and CheckTxnStatus encode rollback semantics compactly.
- ResolveLock may contain Commit and Rollback sub-entries in one log. This
  mixed shape is triggered by kv_commit batches that also need stale
  pessimistic-lock cleanup, and intentionally reuses the existing persisted
  format to avoid introducing a new raft-log format during rolling upgrades.
- Shared-lock holder updates carry one batch-level provenance bit in
  `WriteData.extra.shared_lock_lifecycle`. Ordinary requests keep the old fast
  path unchanged. For request types whose compact encoding cannot represent
  shared-lock holder updates, a request containing shared-lock lifecycle work is
  emitted as `SharedLockModifies` instead of trying to split the batch per key.
  Pessimistic-lock acquire can use the same bit to avoid in-memory lock writes
  while still using the normal pessimistic-lock custom log.

Why this is complex.
- The same set of Modify operations can represent different txn stages.
- Some cases depend on whether one_pc is set or not.
- Correctness depends on matching the exact txn command type.

Common pitfalls.
- Prewrite must merge default CF values into lock values correctly.
- OnePc must detect deleted locks to preserve semantics.
- Rollback logic must avoid conflicting rollback and commit records.
- Shared-lock commits, rollbacks, and resolve-lock batches cannot assume the
  final lock action is delete-only. If other holders remain, the custom log must
  preserve the updated shared-lock bytes so rfstore apply can write them back.
- `SharedLockModifies` encodes write puts before lock updates. Some write-put
  replay paths consult the current lock bytes, so lock updates must not
  overwrite or delete those bytes before the write record is applied.
- Mixed batches are intentional in the current design. A single logical request
  can contain an ordinary primary plus shared secondary keys. Once the batch is
  marked as shared-lock lifecycle, the whole batch goes through
  `SharedLockModifies`, and rfstore apply must preserve the existing normal
  commit behavior for any ordinary `Put` or `Delete` entries replayed there.

### Txn file integration
When `WriteData` contains `txn_file`, `modifies_to_requests` stores a ref.
The ref is carried in the custom request to rfstore.
This integrates with the txn file feature described in `doc/features/txn_file.md`.

Design note.
- The custom request carries a `TxnFileRef`, not the file content.
- The actual file data is stored in DFS and loaded by kvengine.
- cloud_server also starts a dedicated `txn-file-lock-resolve-worker` for
  maintenance-tick-triggered active resolution of old txn-file locks.
- That worker owns a small multi-thread tokio runtime plus a single shared
  `tikv_client::TransactionClient` cache built lazily in `api_v2_no_prefix`
  mode from PD endpoints plus `SecurityConfig`.
- A shared `TxnFileLockResolveLimiter` gates how many started resolve tasks may
  run concurrently.
- A separate admission semaphore, sized to the resolver worker's pending
  capacity, bounds how many spawned attempts may live in the runtime at once.
  If admission is full, the task is dropped before start, the region returns to
  `Ready`, and a distinct load-shedding metric is recorded.
- rfstore now keeps only per-region `Inflight` scheduler state. cloud_server
  receives tasks only after rfstore has already done the authoritative
  per-region schedule decision.
- The resolver creates an attempt guard before `runtime.spawn` and keeps that
  guard alive for the entire async attempt.
- If startup, admission overflow, client initialization, limiter acquisition,
  or runtime shutdown prevents the future from completing normally, dropping the
  guard returns the region to `Ready` immediately.
- There is no post-attempt cooldown; retries are paced by later maintenance
  ticks plus the existing worker/admission/concurrency bounds.
- It resolves locks through the normal online `resolve_locks` path, so region
  routing comes from each lock key instead of the original region id.

### Replica read lock check
`ReplicaReadLockChecker` is registered as a read index observer.
It checks for lock conflicts during read index processing.

Key behavior.
- It runs only on leaders and only for MsgReadIndex.
- It parses the read index context and checks key ranges.
- It updates ReadIndexContext with lock info if conflicts exist.

Why this matters.
- Replica reads can bypass leader lease checks.
- This provides a safety guard to ensure a lock conflict is visible.

### Write path sequence (simplified)
This is a high level view of a write request through cloud_server.
It omits details inside rfstore and kvengine.

Sequence.
1. gRPC KvService receives a write request.
2. Storage builds WriteData and calls RaftKv::async_write.
3. RaftKv encodes WriteData into a custom raft log request.
4. rfstore proposes the Raft command and replicates it.
5. rfengine persists the log entry.
6. rfstore apply workers apply to kvengine.
7. RaftKv callback completes the WriteEvent stream.

Why the sequence matters.
- The custom log encoding must align with apply logic in rfstore.
- The callback is the only signal that the write is durable and applied.

### Read path sequence (simplified)
This is a high level view of a read request.
It focuses on linearizable reads and replica reads.

Sequence.
1. gRPC KvService receives a read request.
2. Storage chooses a read path and calls RaftKv::async_snapshot.
3. rfstore processes the read index request if needed.
4. ReplicaReadLockChecker injects lock info when leader handles read index.
5. RaftKv returns a RegionSnapshot or error.

Why the sequence matters.
- Read index contexts carry lock info that affects correctness.
- Replica reads must be checked against lock conflicts explicitly.

## Raft transport and address resolution
cloud_server provides rfstore with a transport implementation.
This transport is implemented by `RaftClient` and `ServerTransport`.

### ServerTransport
`ServerTransport` is a thin adapter.
It forwards `send`, `need_flush`, and `flush` to `RaftClient`.
rfstore owns a boxed Transport and calls these methods.

One transport is shared by the main, auxiliary, and IO workers through
cloned `ServerTransport` handles. All peers use the same `RaftClient` batching
and connection management, including Cold heartbeat traffic.

### Address resolver
`PdStoreAddrResolver` resolves store ids to addresses using PD.
It runs in a dedicated worker and caches results by TTL.

Key behaviors.
- Uses PD get_store and handles tombstone stores explicitly.
- Caches address for `STORE_ADDRESS_REFRESH_SECONDS`.
- Returns error for empty address (tests may set it empty).

Why caching exists.
- Raft message transport is hot path and must avoid PD hammering.
- Store address changes are infrequent compared to Raft traffic.

Resolver execution model.
- Each resolve call enqueues a Task onto a worker Scheduler.
- The callback is executed on the worker thread and returns a Result.

### RaftClient architecture
RaftClient manages gRPC streams per (store_id, conn_id).
It has a connection pool, a local LRU cache, and a queue per stream.

Key data structures.
- Queue holds outbound RaftMessage instances.
- ConnectionPool tracks active connections and tombstone stores.
- CachedQueue tracks dirtiness and full state for flushing.
- BatchMessageBuffer batches raft messages into BatchRaftMessage.

Why this architecture.
- Raft messages are frequent and must be batched.
- gRPC streams are long lived and need reconnection logic.
- A small cache avoids locking the connection pool on every send.

Connection sharding.
- The target connection id is derived from region id and grpc_raft_conn_num.
- This spreads regions across multiple streams to reduce head of line blocking.

Dynamic config tracking.
- BatchMessageBuffer uses a VersionTrack tracker to refresh limits.
- This allows adjusting batching behavior without restart.

### Connection lifecycle
Connection lifecycle is managed by `start` in `raft_client.rs`.
It is a loop that retries on failure with backoff.

Lifecycle sequence (simplified).
1. Resolve store address (PD resolver).
2. Connect gRPC channel to the address.
3. Start batch_raft stream.
4. If unsupported, fallback to legacy raft stream.
5. Wait until stream ends, then retry.

Failure handling.
- Resolve failure clears pending messages and increments metrics.
- Tombstone errors remove the connection and mark store as tombstoned.
- Connection timeouts broadcast unreachable to rfstore.
- Cold-region store-down recovery does not consume connection reachability;
  it uses PD Store heartbeat metadata instead.
- Disconnection triggers backoff and stream rebuild.

Why fallback exists.
- Mixed version clusters may not support batch_raft.
- Fallback keeps compatibility with older nodes.

Connection config notes.
- ChannelBuilder applies keepalive, compression, and window sizes.
- Reconnect backoff is bounded by raft_client_* config.
- A random channel arg forces new connections on rebuild.

### Queue and flush semantics
`RaftClient::send` enqueues messages into a queue.
It does not send immediately to gRPC.
The caller must call `flush` to notify queues.

Why explicit flush.
- Reduces wakeups and allows higher batching efficiency.
- Lets rfstore send many messages and then flush once.

Queue states.
- Established: accepts messages.
- Paused: rejects messages with DiscardReason::Paused.
- Disconnected: rejects messages and triggers reconnection.

When queue becomes full.
- `send` returns DiscardReason::Full.
- The queue is notified so the sender drains it.
- Metrics are incremented for observability.

### Store allowlist
`RaftClient` can pause traffic to stores not in allowlist.
This is used to limit traffic in specific scenarios.

Behavior summary.
- If allowlist is empty, all stores are allowed.
- If allowlist is non empty, others are paused.
- Paused stores return DiscardReason::Paused on send.

### Raft message send sequence (simplified)
This illustrates the interaction between rfstore and RaftClient.

Sequence.
1. rfstore calls Transport::send for each RaftMessage.
2. RaftClient enqueues into Queue and marks it dirty.
3. rfstore calls Transport::flush after batching.
4. RaftClient notifies queues to wake the AsyncRaftSender.
5. AsyncRaftSender batches and flushes to gRPC stream.

Why this matters.
- Flush boundaries define batching efficiency.
- Queue capacity and pause state determine backpressure behavior.

## gRPC server lifecycle
`Server` encapsulates gRPC server creation and lifecycle.
It owns the gRPC environment, server builder, and load stats.

### Build vs start
`build_and_bind` creates the gRPC server and binds to a port.
`start` starts serving and initializes load tracking.

Why two phases.
- Services must be registered before the server is built.
- Tests may use port 0 and need the resolved address.

Registration behavior.
- register_service returns the service if called after start.
- This prevents late registration from silently being ignored.

### gRPC configuration
Several settings are tuned from config.
Examples include.
- Stream window size and message size limits.
- Memory quota for gRPC internal buffers.
- Keepalive settings and compression level.

Design rationale.
- Cloud workloads can have large messages (SST, backup).
- Keepalive tuning avoids idle connection drops.

### Load and memory metrics
The server tracks load on gRPC threads.
It periodically records thread load and memory usage.

Why this exists.
- Load spikes must be observed early for stability.
- Memory usage is sampled to support alerting and auto-tuning.

### Health service
A gRPC health service is registered and updated.
It reports Serving only after the server is fully started.
This avoids early routing to an unready node.

## gRPC service patterns
The `service` module implements the TiKV-compatible gRPC services.
It relies on Storage, coprocessor endpoint, and raft router.

### Proxy forwarding
KvService uses Proxy to optionally forward RPCs.
Forwarding is invoked at the start of each RPC.
It enables flexible routing without changing service code.

Design note.
- Forwarding is a cross cutting concern handled before request work.
- It keeps service logic focused on request execution.

### Unary request pattern
Most KV RPCs use a standard pattern.
- Convert request into a future (for example, future_get).
- Await and send response on sink.
- Record metrics and error counters.

Why this matters.
- Ensures consistent latency and failure metrics.
- Minimizes per method boilerplate using macros.

Thread load tracking.
- KvService receives a ThreadLoadPool used to record gRPC thread load.
- The load signal is used to report system pressure and guide batching.

`UnsafeDestroyRange` for an exact transaction-keyspace prefix requires permanent
retirement by the caller. It sends DeletePrefix even to empty shards so retries
can clean residual encryption and storage-class state. Pause these calls and
drain asynchronous deletions before rolling upgrades or downgrades, then resume
after all servers and replay readers have the same cleanup semantics. RPC
completion confirms logical deletion; physical cleanup still runs asynchronously
through DestroyRange.

### Streaming request pattern
Coprocessor requests use unary responses. BatchCommands and Raft use streams.
They use async tasks and channels to decouple request handling.

Design rationale.
- Avoid blocking gRPC threads on heavy processing.
- Provide backpressure via stream consumption.

### Batch commands flow
batch_commands is a duplex stream for heterogeneous requests.
It accepts a stream of requests and returns a stream of responses.

Key behaviors.
- Register through `KvService::register_services`: its raw BatchCommands handler
  must follow the generated service registration to replace that method path.
- The raw handler uses `MessageReader` and `GrpcSlice`; protobuf adapters run
  when the request and response tasks are polled.
  `server.rpc-worker.tasks` is a comma-separated string selecting which tasks
  run on the unified read pool, for example `"stream-recv,stream-send"`:
  `stream-recv` receives and decodes requests; `stream-send` encodes and sends
  responses. An empty string disables offloading. Whitespace around each name
  and duplicate names are ignored. `all` selects all current and future
  categories, including when mixed with other valid names. Unknown names and
  empty comma-separated entries, such as `"stream-recv,"`, are rejected even
  alongside `all`. The selection is represented by a bitset and atomically
  replaced on online updates.
  Stream placement is selected at creation, so changes apply to new streams.
  `handle_batch_commands` accepts request and response `CodecMethod` strategies
  and routes both directions through `CodecHandle::codec_stream` only when
  heavy codec is enabled at RPC entry. The dispatcher
  uses the `RpcWorkerPool` submission/metrics interface, with `ReadPoolHandle` as
  its default backend. Codec handles retain submission state weakly and upgrade
  only around submission; single
  calls release the upgraded handle before awaiting results. If submission
  state has expired, selected offloads run inline instead.
  The raw handler decodes `MessageReader` and encodes `GrpcSlice`; the generated
  protobuf handler uses inline passthrough strategies because its marshallers
  perform serialization. Both preserve gRPC errors and response write flags.
  A stream created with `heavy-codec` disabled runs every message inline.
  A stream created with it enabled checks the current task setting and size
  threshold per message. Offload also requires a keyspace ID.
  Requests use raw body length; responses reuse the batch's payload estimate.
  The codec returns actual processed bytes for scheduling: raw input length for
  decoding and serialized output length for encoding. Only inline work counts
  toward the accumulated 256 KiB checkpoint in each direction.

  Heavy codec offloads for a keyspace share a semaphore across streams and directions
  controlled by `heavy-codec-backlog-limit-per-keyspace` (default 16).
  The registry holds only weak references to keyspace contexts. A heavy-codec
  stream with a keyspace ID holds a strong reference until input EOF or stream
  drop, even if it processes every message inline. Successive single-call heavy
  codec offloads for that keyspace can then reuse the context and its limiters,
  avoiding repeated allocation between calls. Pending offloads also hold a
  reference until execution admission. Dropping the last strong reference
  removes the matching registry entry.
  A slot is acquired before submission and held through queueing and the global
  concurrency wait, then released before codec execution. When slots are
  exhausted, further input polling pauses while completed results can still
  drain. Tasks waiting for admission are not bounded by this limit, so total
  backlog can exceed it. Workers acquire the shared
  `heavy-codec-max-concurrency` execution permit before running synchronous
  codec work. Its default is half the read pool worker count at startup, rounded
  down with a minimum of 1; the default offload threshold is 8 MiB. Explicit
  concurrency and backlog limits must be in `1..=65535`. Both limiters
  observe shared atomic settings on acquisition and
  resize the existing `ResizableSemaphore`. Shrinking retires permit IDs without
  cancelling their holders, so outstanding work may temporarily exceed the new
  capacity. Configuration writes alone do not wake pending acquisitions.

  Worker results use an unbounded channel and can arrive out of order relative
  to inline results or other workers. Completed results no longer consume a
  keyspace slot, which was released before execution. Request IDs and write flags
  stay with each body. Input EOF explicitly releases the producer's sender;
  output drains until all worker senders are dropped. The local response task
  monitors receive completion while sending. It drains responses on success
  and fails the RPC without waiting for pending responses on receive failure.
  Closing the result receiver lets polled workers exit their concurrency waits.
  Synchronous codec work already started is not interrupted. Single-call
  dispatch delivers results through a oneshot collector, while stream workers
  use an unbounded mpsc collector. Dropping a single-call result future closes
  its receiver, cancelling queued work and execution-permit waits when polled.
  A rejected submission falls back to the polling task after releasing the pool
  handle. It keeps its backlog slot until acquiring execution capacity, then
  returns the result directly in both modes.
  Accepted work dropped before execution reports cancellation through the
  collector. Executor shutdown may leave pending futures alive.

  Local batching uses a 128-response cap and a 1 MiB estimated-byte threshold;
  an individually oversized response is kept separate. Estimates count payload
  data rather than protobuf wire sizes, including Get values, coprocessor data,
  BatchGet/Scan key-value bytes, and ScanLock key data. Forwarded batches use the
  same estimator without fabricating local duration measurements.
  Codec workers use `FairCpuTaskType::Codec` and separate `server_decode` /
  `server_encode` CPU metrics. RPC tasks bypass ordinary read-task admission
  slots while retaining keyspace fairness and configured CPU admission.
  A stream without `tikv-keyspace-id` remains on the gRPC executor. Proxy
  forwarding preserves the header and generated client wire format; its response
  bridge uses the same caller-provided codec strategy as local responses.
  If `resource-control.max-read-cpu-ratio` is omitted, startup resolves it to 0.8
  when `stream-recv` or `stream-send` is selected, and 0.6 otherwise. Explicit
  values take precedence; online task changes do not resize the startup budget.
- Responses are multiplexed by request id.
- A batcher may coalesce get requests into batch_get.

Why this exists.
- Reduces RPC overhead for high throughput workloads.
- Enables mixed request types in a single stream.

### Request batching heuristics
ReqBatcher coalesces get requests under certain conditions.
It is intentionally conservative to avoid latency spikes.

Heuristics used.
- Only batch normal priority GETs.
- Batch size is capped by MAX_BATCH_GET_REQUEST_COUNT.
- Batching depends on pool size and queue size.
- Batches are always partitioned by keyspace. While load-based split is
  enabled, they are also partitioned by Region so one shared read-pool future
  has one Region CPU owner. The resulting resource tag carries every point key
  in that Region batch and charges the future CPU once.

Design rationale.
- Batch GET only helps when enough requests are present.
- Over batching can harm tail latency and fairness.
- Keeping cross-Region batching when load-based split is disabled preserves the
  existing snapshot batching behavior.

### Coprocessor requests
Coprocessor requests are handled by the Endpoint.
The endpoint can be configured for remote execution.

With `server.rpc-worker.tasks` selecting `heavy-codec`, TiKV's HTTP DAG and
DB9 dispatch decode large worker responses in the same keyspace-fair codec
pool, with the same per-keyspace backlog and execution capacity, as
BatchCommands. Eligibility uses the received body length, the wait shares the
request deadline, and the codec metrics label it `client_decode`. An offloaded
decode runs under the tag of the request's read-pool task, so TopSQL and
load-based split still charge its CPU to the request. Resource control reports
the combined CPU once the request and its decode release their shared recorder.
The endpoint memory reservation (`server.end-point-memory-quota`) follows the
queued body and its result through delivery or cancellation. If a body exceeds
the available quota, the caller tries the shared codec permit once. It decodes
inline on success and returns the memory quota error when the permit is busy.

TiKV builds the request body on the request's read-pool task and reuses it
across HTTP retries.

Why remote coprocessor.
- Cloud deployments may offload heavy scans to remote workers.
- The endpoint supports remote URLs and minimum thresholds.

### Raft and batch_raft RPCs
KvService handles both raft and batch_raft streams.
These are used by RaftClient and other nodes for replication.

Key points.
- batch_raft accepts BatchRaftMessage and splits them.
- Both streams forward messages to rfstore router.
- Observability counters track message counts and failures.

### Service registration order
Service registration happens in register_services.
The order matters because some services depend on others being ready.

Key registrations.
- ImportSST service and its runtime handle.
- Deadlock service from LockManager.
- Backup service and backup endpoint worker.
- Diagnostics service using the debug thread pool.

LockManager start.
- LockManager is started after gRPC service registration.
- It uses PD, resolver, and security manager for lock role changes.

Why the ordering.
- Deadlock service depends on LockManager availability.
- LockManager callbacks may rely on gRPC server readiness.

## Import SST service
ImportSstService handles SST ingestion into rfstore.
It uses a dedicated tokio runtime for importer tasks.

Key stages.
- Create a snapshot for the target region.
- Acquire a per SST lock to avoid duplicate ingest.
- Download or receive SST data and write to importer path.
- Send raft ingest command to rfstore.
- Release lock and report result.

Design reasons.
- Snapshot ensures the region is at a consistent term and epoch.
- Locks prevent two concurrent ingests for the same SST.
- Dedicated runtime isolates IO heavy ingest from gRPC threads.

Additional notes.
- Import threads use IO type tagging to isolate IO metrics.
- A periodic tick shrinks importer state to control memory usage.

Cleanup trust boundary.
- `ClearFiles.prefix` is RPC input; only the import root is derived from Store
  configuration. Filesystem confinement belongs in `SstImporter::remove_dir`,
  so direct RPC callers and restore clients share the same boundary. Cleanup
  must preserve the import root and every path outside it.

## Backup and diagnostics services
cloud_server registers several additional gRPC services.
These are started during register_services.

### Backup service
Backup is handled by the backup crate.
The legacy BR gRPC service and its endpoint worker are created only when
`backup.enable` is set at startup (default false). This does not control CSE
native backups through `native_br` and the status server.

Key points.
- The endpoint uses RaftKv and region info accessor.
- When enabled, endpoint tuning is registered for online updates; enabling or
  disabling the service requires a restart.
- The service is registered before server start.

### Diagnostics service
Diagnostics service exposes log search and server info.
It uses the debug thread pool and tokio runtime handle.

Why it exists.
- Helps operators inspect logs without SSH access.
- Provides hardware and load info for debugging.

## Status server architecture
The status server is an HTTP server for admin endpoints.
It is separate from the gRPC server by design.

### Runtime and threading
The status server creates its own tokio runtime.
It runs on a dedicated thread pool with a configurable size.
Requests are handled by hyper using this runtime.

Design rationale.
- Separates admin workload from user RPC workload.
- Allows blocking or heavy operations without gRPC impact.

### TLS and security
The status server accepts HTTP/1.1 over plain TCP or TLS. Keep the Hyper protocol
setting and the shared TLS acceptor's ALPN list in sync.
It uses the PD security manager to build the acceptor.

Certificate gating.
- With TLS, protected endpoints require a trusted client certificate. A nonempty
  CN allowlist additionally requires an exactly matching subject CN; an empty
  allowlist skips only the CN check. Missing certificates or disallowed CNs return
  HTTP 403. Without TLS, this gate is skipped.
- TLS handshakes stay optional for client certificates so public GET endpoints
  remain accessible. Hyper captures a shared peer identity before the lazy
  handshake; the TLS stream fills it before processing the first HTTP request.
- Authorization runs per request, including on reused connections and before
  failpoint dispatch. See [authorization.rs](src/status_server/authorization.rs).

KMS destination trust is separate from HTTP authentication. Before gen-meta
accesses key material, a request-supplied endpoint must exactly match a
`security.trusted-kms-endpoints` entry (vendor names are case-insensitive).
An empty endpoint uses the vendor's normal defaults and trusted deployment
configuration, including environment variables and profiles. The trusted list
requires a restart; online config updates cannot change it. This policy does
not authorize callers or grant access to destination KMS keys.

Allowlist behavior.
- With a nonempty allowlist, supported certificates and renewal templates use
  UTF8String or PrintableString CNs; legacy DirectoryString encodings are rejected
  on protected endpoints.

Endpoints allowed without cert (GET only).
- /metrics
- /status

Configuration reads.
- Both `GET /config` views expose SHA-256 fingerprints of nonempty DFS
  credentials and the wrapped master key for cross-node comparisons. Empty
  values stay empty. Only the response copy changes, so reload and persistence
  keep the original values.

### Request dispatch
Requests are matched by method and path.
The handler uses a shared StatusContext with key dependencies.

Shared context includes.
- ConfigController for online config updates.
- RaftRouter to send administrative raft messages.
- kvengine and rfengine handles.
- ConcurrencyManager for backup and safe point logic.
- Store info cache for PD stats.

Shutdown behavior.
- Status server runs in a dedicated thread that listens for close_rx.
- Shutdown requests stop serving without killing the runtime abruptly.

### Endpoint families (high level)
The list below is not exhaustive.
It groups endpoints by behavior and purpose.

Observability and debugging.
- Metrics export (/metrics).
- PProf endpoints (/debug/pprof/*).
- Log level and config changes (/config).
- Failpoints (when enabled).

Cluster and region operations.
- Region sync and region info (/region/*).
- Unsafe recovery and split and merge support.
- Major compaction and flush control.

Storage engine operations.
- `/rfengine/backup` captures a regular lightweight-backup WAL boundary; the
  DFS worker must already be enabled and healthy.
- `/encryption/sync-latest` structurally validates and resolves the candidate
  current data key on the handling Region leader before proposing the metadata
  through Raft. Cloud/KMS request failures return HTTP 503 without proposing a
  change and receive bounded rollout retries. They also remain in master-key
  cache backoff so a keyspace can recover without a process restart. An
  already-synced request remains an idempotent no-op.
- `/rfengine/track_wal_progress` reports async WAL progress.
- `GET /rfengine/dfs_worker` reports runtime `enabled`, `running`, and
  `healthy`. Runtime enable and disable use `POST /config` with the
  `rfengine.lightweight-backup` field; there is no DFS-worker-specific POST.
- Restore shard (ChangeSet based).
- Online snapshot Store prepare and full-CF Region capture.
- Metadata-only typed Region file-reference dumps.
- `/kvengine/files` keeps its per-Region file-ID response and also includes
  pending apply files and persisted shard metadata. A complete response carries
  `x-cse-dfs-gc-roots: 1`; collection errors return HTTP 500 so DFS GC cannot
  mistake partial roots for a complete inventory.
- DFS file read and write helpers.
- Schema notifications validate the 24-bit keyspace id (excluding the reserved
  unknown id) and require it to match the file header before querying Regions
  or sending updates.
- Columnar build and cleanup.
- Storage-class status counts local replicas whose immediate tier matches the
  target and which have no pending or transiting entry in the schema worker.
  Lifecycle rules govern future file transitions and do not affect the requested
  immediate tier.

Backup and WAL tracking notes.
- rfengine backup validates cluster id from StoreIdent.
- Lightweight backup handles its optional timestamp barrier in the backup RPC.
  A failed drain permits capture with a missing-commit warning.
- The [Raft-log backup client](../native_br/src/raft_log_backup/client.rs)
  uses online snapshot prepare across Stores before requesting leader captures.
  Only the client can judge barrier coverage across leader transfers. Normal
  commit progress after the captured target must not delay completion.

Recovery and blacklist.
- Recovery mode management (/recovery/*).
- Whitelist and blacklist updates and queries.

Design note.
- Many endpoints are intentionally rate limited or guarded.
- Expensive operations run on blocking threads or via worker tasks.

### Concurrency control in status server
For real-timestamp `/kvengine/snapshot` reads, advancing the store-wide
`max_ts` must leave room for a fast commit below the maximum sentinel.
Check the live drift allowance against local time. On a local miss, check
leadership before contacting the default TSO so a follower can redirect
immediately. Another group may already have issued a timestamp beyond
both bounds, so return a retryable 503 without publishing it. Publication
is local to the store. Cross-group leader transfers and merges depend on
transaction-layer synchronization (#2977).

Check memory locks after publication even when `max_ts` already covers the
read. Confirm leadership after the scan even if it was checked before the
TSO request, then revalidate the shard range before capture.
Check `LOCK_CF` on that snapshot over the same clipped
range before reading the captured memtable generation's live started version.
Only a successful check permits a payload or a cache hit. Return 304
only when it is no newer than the snapshot's captured `SnapVersion` and both
client sequences match. Using the shard's current memtable is unsafe: a switch
can replace the changed generation with a new one whose watermark is zero.
`SnapAccess` also resamples the write sequence after acquiring `ShardData` so
snapshot construction cannot pair an old sequence with that new generation.
`u64::MAX` reads skip timestamp publication. A matching legacy cache version
still returns 304 for rolling upgrades. Every fresh snapshot must check both
memory and persisted locks, including 1PC or async commit writes awaiting apply.
Snapshot endpoints return `NotLeader` and `EpochNotMatch` in an HTTP 200
`DelegateResponse`. Other Raft errors use a non-success status with a bare
`errorpb::Error` so older clients stop before decoding a snapshot payload.

Some endpoints limit concurrency explicitly.
The DFS file read path combines a configurable in-flight request limit with
kvengine's non-blocking cache-read memory admission.
Online `capture` and `file_refs` dumps share a separate per-Store semaphore
sized to half of the Store's CPU quota, rounded down with a minimum concurrency
of one, and a 512 MiB response limit. A leadership check timeout returns HTTP
503 and releases the dump permit. Capture also uses a 1 GiB weighted memory
budget, charging twice the captured memtable skiplist KV bytes in 16 MiB units.
The memory permit remains attached to the response body until it is consumed
or dropped. These endpoints do not consume the legacy snapshot-cache
concurrency budget. Their CPU-intensive snapshot and response construction
runs on the Tokio blocking pool instead of occupying the status server's async
workers.

Online snapshot control endpoints:
- `POST /kvengine/online-snapshot/prepare` advances the Store backup-ts
  boundary to `branch_ts.next()` and waits for markers at or below `branch_ts` to drain.
  Branch timestamps must exclude the zero and maximum sentinels.
- `GET /kvengine/online-snapshot/capture/<region>` requires that Store prepare
  and returns V3 full-CF memtable data without entering the legacy snapshot
  cache path. Capture validates the local Region version; the native-BR caller
  checks each source Region version again at that Region's final file-reference
  observation.
- `GET /kvengine/online-snapshot/file-refs/<region>` returns typed references
  from one stable `SnapAccess` without entering the snapshot dump path.
- `POST /kvengine/online-snapshot/capture-batch` accepts a bounded JSON list of
  Region IDs and expected versions at one branch timestamp. It streams V1
  frames for each Region independently, including its HTTP status and an
  explicit completion marker. A failed Region does not discard other results.
  Each batch prefetches under the Store's CPU and memory admission bounds and
  retains memory permits through body consumption. Responses may arrive in
  any order; HTTP backpressure bounds prefetch rather than collecting all
  responses before sending the first one.
- Online `POST /restore-shard` requests carry `expected_conf_ver`; the status
  server preserves it when routing to the Region leader, while legacy restore
  requests omit it and retain their existing version-only behavior.

Successful prepare requests use the HTTP status as their complete
acknowledgement and return an empty body. Capture responses likewise do not echo
request identity in headers; consumers validate the structured payload and the
V3 memtable format instead.

Why.
- DFS file reads can be large and block the runtime.
- Request count bounds per-request overhead; byte admission bounds full source
  buffers using spare process headroom without consuming required-load quota.
- Larger cache reservations preserve the complete future required-load quota in
  the process headroom check; rejected reads return HTTP 503 for fallback.
- DFS reads are executed via spawn_blocking to avoid reactor stalls.
- Request and byte guards are acquired before allocating the source buffer and
  stay with the response body until completion, cancellation, or drop.

### Store info cache
Store stats are cached with a TTL.
The cache is per store id and protected by an async mutex.

Behavior summary.
- Fetch fresh stats if cache is older than TTL.
- If PD fails, return stale cache until max TTL.
- After max TTL, propagate PD error to the caller.

Why this design.
- Avoids PD hot loops under many status queries.
- Still allows stale information for best effort operations.

### Status request flow (simplified)
This is the typical control plane request flow.

Sequence.
1. Hyper accepts connection with or without TLS.
2. The service_fn builds a handler with StatusContext.
3. Certificate gating requires authentication and checks cert_allowed_cn when set.
4. Path and method dispatch select a handler.
5. Handler runs, often via spawn_blocking for heavy IO.
6. Response is returned and latency is recorded in histogram.

## Recovery, blacklist, and panic region handling
cloud_server uses multiple safeguards for unstable regions.
These safeguards are tied to the startup sequence.

### Panic region files
Panic region files are created on repeated failures.
Startup collects them and uses the counts to derive blacklists.

Why.
- Repeated panics often indicate corrupt data or inconsistent state.
- Blacklisting prevents the region from crashing the node repeatedly.

### Blacklist sources
Blacklists come from multiple sources.
- Static blacklist file (black_list_path).
- Recovery mode blacklist files.
- Auto blacklist derived from panic regions.
- Additional keyspace files in data dir.

Whitelist override.
- Whitelist file can remove keyspaces from blacklist.
- This allows targeted recovery and exception handling.

### Recovery mode
Recovery mode is toggled via config and status server.
It enables recovery oriented behavior in kvengine.

Design note.
- Recovery mode is intentionally explicit and opt in.
- Use it cautiously and document in runbooks.

## Observability and metrics
Observability is built into each layer.
cloud_server emits metrics and logs for critical paths.

### Cloud volume capacity observation

The default-on, restart-only observer maps DATA/Raft paths to devices, queries the
selected cloud provider, and publishes capacity and specification-change facts.
It has no limiter dependency; instance budgets and cross-volume coordination
remain outside its scope. See [the observer](src/io_capacity.rs) and
[provider contracts](../cloud/src/io_capacity.rs).
Cloud workers reuse this observer for their local `data_dir`, without Raft paths.

- Match volumes through unique stable serials/IDs. Missing or ambiguous mappings
  prevent snapshot replacement; kernel device names are not authoritative.
- Normalize kernel-declared partitions to their parent disk before reading serials
  and merging roles. Keep the original filesystem `st_dev`; do not traverse stacked devices.
- Modification-query failure preserves newly fetched capacity, clears old
  transition facts, and publishes modification state as `unknown`. The round
  stays partial; the last-success timestamp advances only for a complete round.
- Keep provider semantics: AWS reports original/target capacity; Aliyun reports
  processing state only. Unknown dimensions stay absent and burst stays separate
  from sustained capacity.
- Query stages have bounded timeouts. The observer owns outcome metrics and
  refresh/backoff scheduling; detailed errors stay in logs.

Key metric groups.
- Shared `tikv_server_is_busy_total{type}` counts busy responses constructed for clients
  when service and lower storage layers construct them.
- gRPC request latency and failure counts.
- Raft message batching and flush counters.
- Async write and snapshot counters.
- Status server request histograms.
- Memory usage and load statistics.
- Shared memory profile auto-dump counter with `component` + `action` labels.

Where metrics come from.
- server.rs records gRPC thread load and memory usage.
- raftkv.rs records async write and snapshot metrics.
- raft_client.rs records flush and error counters.
- status_server/metrics.rs records HTTP endpoint latency and snapshot-cache
  validation, lock-check, build, and payload metrics for `/kvengine/snapshot`.

Startup info metrics.
- SERVER_INFO_GAUGE_VEC records build version and startup timestamp.

Logging practices.
- Startup logs record key configuration and addresses.
- Errors include store id, region id, and addresses where possible.
- Slow status requests are logged with path and elapsed time.

## Failure modes and invariants
This section lists failure modes that influence design choices.
Understanding them is key to safe changes.

### Startup invariants
- Config must be validated before engine open.
- build_and_bind must run before Server::start.
- Services must be registered before the gRPC server is built.
- Store id must be set before rfstore is started.

### Async write failure modes
- Dropped on_applied callback yields undetermined error.
- Empty write requests are rejected early.
- Early error injection is supported via failpoints.

### Transport failure modes
- Address resolve failures clear pending messages.
- Tombstone store resolution removes connection and pauses traffic.
- Queue full returns DiscardReason::Full and increments metrics.
- Paused stores return DiscardReason::Paused and do not reconnect.

### Status server failure modes
- With TLS, absent certificates or disallowed client CNs return 403 for protected
  endpoints; untrusted certificates fail the handshake even on public endpoints.
- DFS file reads can fail with too many concurrent requests.
- PD stats failures return stale data until max TTL expires.

### Storage safety invariants
- Panic mark file indicates prior panic and blocks startup.
- LOCK file ensures only one process uses a data directory.
- Cluster id mismatch prevents accidental cross-cluster join.

## Testing and harnesses
Several crates and tests exercise cloud_server behavior.
Use them when making changes to the server or transport layers.

Local integration.
- components/test_cloud_server provides a test harness.
- It wraps cloud_server and offers cluster builders.

Integration suites.
- tests/cloud_engine exercises the storage engine.
- tests/cloud_engine_failpoints cover failpoint scenarios.
- tests/random uses test_cloud_server for randomized testing.

Why these matter.
- Many bugs only appear under multi node or failpoint scenarios.
- The harness simulates PD, store bootstrap, and raft traffic.

## Debugging playbook
This is a lightweight guide to common issues.
Keep it updated as new failure modes appear.

### Startup failures
If startup fails early.
- Check logs for config validation errors.
- Verify cluster id and StoreIdent match PD.
- Check data directory LOCK file and panic mark.
- Confirm disk capacity if running on Kubernetes.

### RPC issues
If client requests fail.
- Check gRPC server health status.
- Inspect gRPC request metrics and failure counters.
- Verify proxy forwarding rules if configured.

### Raft transport issues
If raft traffic stalls.
- Check resolve failures and unreachable logs.
- Inspect RAFT_MESSAGE_FLUSH_COUNTER for high full counts.
- Verify store allowlist settings.
- Check if any store is marked tombstone.

### Status server issues
If status endpoints fail.
- Verify TLS configuration and cert CN allowlist.
- Check for 403 responses due to cert gating.
- Review status server logs for slow requests.

### Backup and restore issues
For backup.
- Confirm cluster id match in backup config.
- Ensure concurrency manager backup ts is advanced.
- Temporary backup orchestration is client-side. It changes the normal DFS
  worker through `/config`, polls health, invokes the ordinary cloud-worker
  instant backup, and restores the initial disabled state.

For restore.
- Validate ChangeSet input and shard range coverage.
- Check for unsafe recovery restrictions.

## Glossary
- cloud_server: this crate, process coordinator for the Cloud Storage Engine server.
- rfstore: Raft store implementation for cloud engine.
- rfengine: Raft log and state persistence engine.
- kvengine: data engine storing shards and tables.
- DFS: distributed file system, builtin or S3.
- RaftKv: engine wrapper converting storage ops to Raft commands.
- Status server: HTTP server exposing admin and debug endpoints.

## References
- `components/cloud_server/src/tikv_server.rs` for lifecycle.
- `components/cloud_server/src/raftkv.rs` for custom raft logs.
- `components/cloud_server/src/raft_client.rs` for transport logic.
- `components/cloud_server/src/service/kv.rs` for gRPC service patterns.
- `components/cloud_server/src/status_server/mod.rs` for HTTP admin logic.
- `components/rfstore/README.md` for Raft store internals.
- `doc/features/txn_file.md` for txn file feature flow.
