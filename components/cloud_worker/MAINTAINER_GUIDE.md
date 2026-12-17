# Cloud Worker (tikv-worker) Maintainer Guide

This document is for maintainers who need to reason about correctness,
performance, and operability of the `cloud_worker` component.
It emphasizes complex logic and design rationale rather than restating code.

Scope of this doc:
- The `components/cloud_worker` crate and its runtime behavior.
- The interactions with PD, CSE nodes, DFS (S3), and Kubernetes.
- The major subsystems hosted inside the worker process.

Out of scope:
- Full API parameter listings that are trivially read from code.
- Detailed CSE or kvengine internals not directly exercised by worker logic.
- Detailed Kubernetes manifests outside of what the worker reads or writes.

If you are new to the codebase, skim these first:
- `components/cloud_worker/src/lib.rs`
- `components/cloud_worker/src/server.rs`
- `components/cloud_worker/src/remote_cop_batch.rs`
- `components/cloud_worker/src/load_data.rs`
- `components/cloud_worker/src/worker_scaler.rs`
- `components/cloud_worker/src/native_br.rs`
- `components/cloud_worker/src/schema_manager.rs`
- `components/cloud_worker/src/remote_cop.rs`
- `components/cloud_worker/src/txn_chunk.rs`

Related feature docs (read for background, not for code truth):
- `doc/features/remote_coprocessor.md`
- `doc/features/txn_file.md`
- `doc/features/schema_manager.md`
- `doc/features/worker-scaler.md`

--------------------------------------------------------------------------
## High-Level Responsibilities

The cloud worker is a sidecar-style service that offloads heavy or
specialized operations from CSE nodes or other components.
It is deployed as the `tikv-worker` binary in cloud environments.

It hosts multiple subsystems:
- Remote coprocessor execution (HTTP and gRPC paths).
- Remote compaction of SSTs (store-triggered).
- Load data ingestion and optional load-data worker scaling.
- Native backup and restore of keyspaces (native BR).
- Schema manager for columnar/schema-file propagation.
- Transaction chunk file creation for file-based transactions.
- Replication worker (CDC) request handling.
- Local GC for IA segments (kvengine IA integration).

The worker is intentionally broad in scope.
This is why it owns its own runtimes, caching, memory controls,
and several background loops.

--------------------------------------------------------------------------
## System Context and Data Flows

The worker sits between control plane services and CSE nodes.
It talks to three main categories of dependencies:

- PD (Placement Driver)
  - cluster id, TSO, global config, store metadata.
- DFS / S3 (via kvengine::dfs::S3Fs)
  - read/write schema files, compaction IO, txn chunks, backups.
- CSE nodes
  - REST endpoints for schema update and stats.
  - gRPC delegate coprocessor requests.

A typical deployment has several worker instances.
Most requests are stateless per worker, but some tasks are long-running.
Per-process state is intentionally persisted in small local files
to survive restarts (e.g., native BR restore metadata,
load data checkpoints, schema meta file state).

Simplified interaction diagram:

  +------------------+        +-------------------------+
  |  Clients (TiDB)  |        |    Control Plane (PD)   |
  +------------------+        +-------------------------+
            |                           |
            |  offload / manage         |  metadata / TSO
            v                           v
  +------------------------------------------------------+
  |               tikv-worker (cloud_worker)             |
  |  - HTTP server  - gRPC server  - background loops    |
  |  - DFS client   - PD client    - security manager    |
  +------------------------------------------------------+
            |                           |
            |  schema / compaction      |  stores list
            v                           v
  +------------------+        +-------------------------+
  |    CSE nodes     |        |         S3/DFS          |
  +------------------+        +-------------------------+

Key idea:
- The worker is a coordinator and executor for data-plane tasks
  that would otherwise overload CSE nodes or require extra dependencies.

--------------------------------------------------------------------------
## Process Model and Startup Sequence

The startup sequence is layered to isolate heavy work from request IO.
This helps avoid deadlocks and reduces latency impact.

Main steps (rough order):
1. Build two Tokio runtimes.
   - One for heavy worker tasks (`worker-server`).
   - One for HTTP serving (`hyper-server`).
   - The split prevents hyper from being blocked by long tasks.
2. Create one `WorkerLifecycle` for admission, drain, and maintenance shutdown.
3. Initialize DFS client (`S3Fs`) from config.
4. Initialize caches and helpers.
   - block cache, columnar meta cache, meta file cache.
   - transaction chunk manager.
5. Initialize security manager and decrypt one startup master key.
   - The same `MasterKey` is cloned into `LoadDataManager`,
     `NativeBrManager` / `BrContext`, and `server::Context`.
6. Optionally start worker scaler.
7. Create data directories (if configured).
8. Create `LoadDataManager` and possibly recover checkpointed tasks.
9. Create `NativeBrManager` and start its background loop.
10. Create `TxnChunkHandler`.
11. Create `WorkerLimiter` and `MemoryLimiter`.
12. Create IA context and start local GC if IA is enabled.
13. Optionally start replication worker.
14. Build server context (`server::Context`).
15. Start HTTP server and optional gRPC remote coprocessor server.
16. Start schema manager if enabled.
17. Optionally register remote compactor with all stores.
18. Spawn a background task to record global memory usage and optionally
    auto-dump heap profiles to DFS when memory usage crosses threshold.
19. Optionally start Prometheus push loop.
20. Start resource metering recorder, reporter, and the
    `ResourceMeteringPubSub` service on the worker gRPC endpoint.

Design rationale:
- `worker-server` runtime is used for CPU and IO-heavy tasks.
- `hyper-server` runtime is used for short-lived request parsing.
- Some tasks run in std threads to avoid Tokio drop panics
  or to keep background loops simple.

Shutdown behavior:
- Normal termination irreversibly closes common admission before stopping
  services: `Accepting -> Draining -> Drained`. `/readyz` then returns 503;
  HTTP dispatch rejects requests after authorization, except `/healthz`,
  `/metrics`, `/debug`, and `/debug/*`. `/healthz` remains 200 for liveness
  compatibility. Permit waiters and pre-admission coprocessor, compaction, and
  load-data uploads wake and reject. Compactor registration stops.
- Drain counts execution ownership, not connections or semaphore occupancy:
  detached preparation/compaction and batch item cancellation retain their
  guards; the batch coordinator retains a separate guard through merge/encode.
  HTTP keep-alive and gRPC delegate requests cannot bypass closure.
- Keep transports, fair-executor owner, IO runtimes, memory owners and resource
  metering alive until accepted work drains, then gracefully finish HTTP
  responses before stopping services. Dropping the fair owner earlier cancels
  accepted requests. Drain has no timeout; forced termination needs recovery.
- The same lifecycle closes native BR maintenance, local GC, and compactor
  registration; their interval waits wake on closure without counting idle
  maintenance as accepted work. An owner-only guard closes the lifecycle on
  drop or startup unwind; dropping shared handles does not close it.
  Replication worker is stopped and joined. The test-only force path may
  interrupt work instead of draining.

--------------------------------------------------------------------------
## Configuration Model (Conceptual)

Config is a flat struct with embedded nested configs.
Fields are serialized with `kebab-case` names.

Key categories and why they exist:
- **Network / endpoints**
  - `addr` and `cop_addr` define HTTP and gRPC front doors.
  - Distinct addresses allow separating remote cop paths.
- **Storage / DFS**
  - `dfs` controls S3 and compression behavior.
  - `data_dir` is used for local caching and task metadata.
- **Resource control**
  - `thread_pool_size_factor` scales worker runtime threads.
  - `memory_upper_threshold` sets the shared [memory budget](#memorylimiter).
  - `memory_profile_auto_dump.usage_threshold` controls when heap profile
    auto-dump is triggered (default 80%).
  - Auto dump uploads two symbolized heap profile objects per dump:
    pprof (`.heap.pprof`) and flamegraph SVG (`.heap.svg`).
  - `memory_profile_auto_dump.rearm_usage_threshold` controls when auto-dump is
    re-armed after one trigger (default 60%).
  - `memory_profile_auto_dump.trigger_hold_duration` requires sustained high
    usage before trigger (default 10s).
  - `memory_profile_auto_dump.min_dump_interval` enforces cooldown between
    two dumps (default 10m).
  - `worker_limiter` throttles concurrency globally and per keyspace.
- **Subsystem toggles**
  - `schema_manager.enabled`, `replication_worker.enabled`,
    `worker_scaler.run`, etc.
- **Submodule knobs**
  - Each subsystem has its own config block.

Dynamic reloading:
- Native BR configuration is reloaded by the background worker. Raft-group
  backup intervals come from PD's `WatchKeyspaces` stream.
- Security config and the startup-resolved master key are not hot-reloaded.
- Other config fields require restart to take effect.

IA enablement (conceptual):
- IA is enabled only when remote cop is enabled,
  `data_dir` is set, and the active main-queue cap is non-zero. Disk mode uses
  `disk-cap`; memory mode uses `memory-main-queue-cap`, whose percentage is
  based on the process/container memory limit and whose effective capacity is
  clamped by the shared memory budget.
  In disk mode, a zero memory cap bypasses the small queue while retaining the
  disk cache.
- This avoids IA overhead when the worker is not serving cop requests.
- In memory mode, RSS pressure is worker-local so embedded workers do not alter
  TiKV's global high-water state. Pressure sampling runs independently of heap
  dumping.

--------------------------------------------------------------------------
## Server Surface and Request Dispatch

The worker exposes two servers:
- An HTTP/1.1 server (hyper) for most APIs, over plain TCP or TLS. The shared
  TLS acceptor advertises only HTTP/1.1, matching the status server.
- An optional gRPC server for delegate remote coprocessor requests.

Request dispatch is centralized in `server::start`.
Handlers offload heavy work to the worker runtime.
This avoids blocking hyper IO threads.

The worker uses consistent patterns:
- Parse and validate inputs early.
- Reject blacklisted keyspaces before delegate fetches or snapshot construction.
- Enforce security and cluster id checks.
- Enforce concurrency and memory limits before heavy work.
- Use detailed logs and metrics for long operations.

Important endpoints (high-level):
- `/coprocessor`: HTTP remote coprocessor execution.
- `/compact`: remote compaction entry point.
- `/cdc/*`: CDC related requests delegated to replication worker.
- `/cdc/unsafe_recover/*`: replication-worker admin requests delegated to the
  same scheduler path as other `/cdc/*` requests.
- `/load_data`: load data task management and ingestion.
- `/txn_chunk`: transaction chunk creation for file-based transactions.
- `/api/v1/backups`: list backups for native BR.
- `/api/v1/restore_keyspace/*`: restore keyspace operations.
- `/metrics` and `/debug/pprof/*`: observability endpoints.

Why a single HTTP server?
- Most operations share common security and config context.
- We can enforce resource limits consistently.
- The hyper runtime can be sized to match request volume.

Remote cop blacklist semantics:
- The blacklist is keyed by request type (`remote-cop`, `analyze`, `checksum`)
  and keyspace ID.
- `remote-cop` covers both the classic DAG request and `REQ_TYPE_DB9_DAG`.
- TOML config layout uses `black-list` as the top-level table:
  ```toml
  [black-list.remote-cop]
  keyspace-ids = [1, 2]

  [black-list.analyze]
  keyspace-ids = [3]

  [black-list.checksum]
  keyspace-ids = [4]
  ```
- Rejected HTTP requests return `403 Forbidden` with a plain-text body.
- Rejected gRPC delegate requests return `PERMISSION_DENIED` with the same
  message.

--------------------------------------------------------------------------
## Cross-Cutting Resource Controls

The worker has multiple layers of protection.
They are intentionally redundant because different operations
stress different resources.

### MemoryLimiter

- Constructed from `memory_upper_threshold`; shared by request bodies, snapshots,
  IA, compaction and response buffers.
- Admission is checked again after permit waiting. Completed response buffers
  retain their charge through the last shared view; in-flight work may temporarily
  exceed capacity, while subsequent admission must fit after cache reclamation.

Design rationale:
- Snapshot construction is expensive and must be bounded.
- Compaction can double memory use (read + write buffers).
- Separate memory limiter avoids OOM in the worker process.

### WorkerLimiter

- Global semaphore limits total concurrent work.
- Per-keyspace semaphores prevent a single keyspace from monopolizing
  worker capacity.
- Vector-index compaction has its own semaphore and is fail-fast.

Design rationale:
- Keyspace fairness is required for multi-tenant environments.
- Vector-index compaction is CPU heavy and must not queue long.
- Use semaphores instead of queues to keep timeouts simple. Permit waits rejected
  by drain report `draining`, not `queue_full`.

### Thread pools and runtime separation

- Heavy work is delegated to the `worker-server` runtime.
- HTTP parsing stays on the `hyper-server` runtime.
- Long synchronous loops (native BR cleanup, local GC)
  run on dedicated OS threads.

--------------------------------------------------------------------------
## Remote Coprocessor (HTTP Path)

This is the primary offload path for heavy TiDB queries.
The HTTP path is used when CSE decides to offload requests
based on size or policy.

### Request Flow Summary

1. Hyper receives `/coprocessor` request.
2. Known-length bodies reserve shared memory before reading. Legacy chunked
   bodies are bounded by total capacity and charged after reception. Both retain
   the charge through their last slice. Memory-store admission reserves quota
   within FIFO's bounded eviction pass; its reply owns the guard until received.
   Reclamation and reception share a 60-second deadline.
3. Request is decoded into three parts:
   - coprocessor request protobuf.
   - in-memory table data.
   - snapshot change data.
4. The request is validated and parsed.
5. Per-keyspace and global permits are acquired.
6. A `SnapCtx` is built with DFS and caches.
7. `SnapAccess::construct_snapshot` builds a snapshot.
8. Optional IA prefetch for DAG requests.
9. The coprocessor is executed via `parse_request_and_handle_remote_cop`.
10. Metrics and logs are emitted.
11. Response is serialized and returned in bounded chunks. The final chunk is
    copied so a small transport-held tail cannot retain the complete allocation.

### Coprocessor batches

`/coprocessor/batch` is a sibling of the unchanged unary route. It accepts only
Analyze requests, because its items skip the unary route's DAG-only steps, the
TopN paging rewrite and IA prefetch; full-sampling Analyze is its store-side
caller. `server.rs` only routes the request;
`remote_cop_batch.rs` owns its HTTP admission and execution. Its V2 envelope
carries one top V1 body plus ordinal child task IDs and bodies. Like the unary
route, it returns 503 at RSS high water before reading the body. The body's
content length is charged to the worker memory limiter before it is read. The
combined response is not capped: `cop_max_resp_size` only bounds DAG handlers,
so the unary Analyze route returns responses of any size, and a cap here would
only reject finished work for the store to redo over V1.
Preflight rejects a top request that is not Analyze with HTTP 422, which the
store treats like a 404 and answers through V1, so a later store can batch
another type without breaking older workers. It also requires every child to
match the top request's type and payload, and checks every item against the
blacklist before any permit or snapshot is acquired.
Each item then runs on the worker runtime with its own tracker,
resource-metering tag, and keyspace permit, serially or concurrently as the
envelope requests. Batch items use the worker runtime even when the optional
`coprocessor-fairness` pool is on. The store prefers `remote-worker-addr` for
Analyze and uses `remote-coprocessor-addr` when the dedicated address is empty.
A coordinator and its task sets enforce the deadline on the
items, including while an item is inside a long poll. A serial batch gives its
items the request budget minus one item's share. At that deadline it keeps the
items that finished: the item that ran out of time is aborted, and it and the
items that never started are answered as deadline exceeded, so the client
retries only those. The share left over is a best-effort reserve for returning
the response before the client's RPC timeout, which equals the request budget.
A concurrent batch that reaches the request deadline is rejected as a whole.
HTTP cancellation or an item infrastructure failure aborts item tasks, while
shared tracker ownership keeps registrations alive until aborted tasks are
actually dropped. The snapshot build runs in its own task, which keeps the
item's permit, processing gauge, and body and snapshot memory charges until its
DFS downloads and blocking file work drain. Only the item task, which can still
be aborted, starts the scan. The worker is the only merge boundary: the
finalizer merges compatible outputs into the top response and serializes
non-mergeable outputs separately. Unary and batch execution use the same handler
output; unary materializes it immediately, while batch keeps it until merging.
The finalizer runs without a limiter permit and without a deadline: every item
that produced a result already ran under a permit, and a finalizer can only
start once its items are done or stopped, so item admission bounds finalizer
concurrency. A wait or a timeout here would only hold or
discard results whose scans are finished; HTTP cancellation still stops it. It
encodes the outer response under the top request's tracker and resource tag, so
attribution covers the batch end to end. An infrastructure failure rejects the
whole batch without starting later serial items; ordinary per-item coprocessor
errors remain finalizer inputs.
Closing a permit wait also returns an item-level retryable busy response rather
than aborting accepted siblings during normal shutdown.
Memory pressure is an item
outcome, not an infrastructure failure: RSS high water after the permit wait,
a snapshot that the memory limiter rejects, or a strict file-memory-quota wait
timeout answers that item as
`MemoryQuotaExceeded`, which the client retries as `server_is_busy`. The unary
route returns HTTP 503 instead, but a batch 503 would make the store repeat
the items that finished, so a worker short of memory might never complete a
batch.
Per-item metrics count logical items: each item records its range count, the
processing gauge while it holds a permit, scan work, and the snapshot and
process duration histograms on success. Per-request metrics count HTTP
requests: the batch records one request duration after a successful finalizer,
covering items, merge, and encode, one outcome, and one failure reason for each
error response. A cancelled batch records a failed outcome and no reason, since
no response is sent. Because items skip the DAG-only steps, the TopN rewrite
counter, the prefetch duration histogram, and `prefetch_*` reasons count unary
requests only.
`batch_timeout` names no stage, because the work it covers may be in any stage:
a serial batch counts it once for each item that its deadline stopped or kept
from starting, and a concurrent batch counts it once when its deadline rejects
the batch. An item that finds the deadline passed after building its snapshot
reports `snapshot_timeout`, a handler that runs out of time reports
`process_timeout`, and memory pressure reports `memory_limiter`; each is the
item's own outcome and does not reject the batch.
An item that the batch deadline stops in its last poll can count both its
stage timeout and `batch_timeout`.

### Why this design

- The request carries snapshot deltas from CSE to avoid
  coordinating snapshot materialization in the worker.
- The worker reads data from DFS/S3 and can use a remote DFS cache
  to avoid repeated network reads.
- Timeouts at multiple stages prevent worker overload.
- Per-keyspace permits bound concurrency.

### Optional keyspace fair execution

`coprocessor-fairness.enabled` is a startup-only switch, default off. When on,
snapshot construction, IA prefetch, coprocessor execution and response encoding
run in one request on the worker-owned `cop-worker` YATP pool. HTTP IO, initial
request decode, blacklist and limiter waits stay on Tokio. This covers DAG,
Analyze and checksum. The separate gRPC delegate path keeps its execution policy.
`SnapCtx::prepare_on_caller` keeps file preparation and segment prefetch futures
on the caller. Each poll enters the appropriate Tokio IO runtime. Independent
downloads and blocking file operations retain their existing executors.

The pool reuses the effective Tokio execution-thread count, including explicit
`CloudWorker::new` test counts. Production derives that count from CPU quota times
`thread-pool-size-factor`, with the existing clamp and integer conversion. The
pool uses the shared 10 MiB read-pool stack default, fixed concurrency, Normal
priority, equal keyspace weights and per-keyspace task admission. Within each
keyspace, ready task slices run in FIFO order. Yielded or woken tasks join the
tail, without multilevel demotion or query-history priority. Scheduling IDs still
use the request start timestamp and task ID. Cancellation registrations remain
independent. There is no global admission controller or per-keyspace CPU
cap. The existing coprocessor limiter still bounds in-flight requests and memory.

Each execution poll enters the worker Tokio runtime and scopes tracker and
resource-metering TLS to that poll. This supports Tokio timers and DFS/IA IO
without keeping thread-local guards across migration. Execution futures are also
destroyed inside that runtime context on cancellation. A queued request can be
cancelled before snapshot construction. Started snapshot construction drains before
cancellation destroys its owners: txn-file loads and IA-meta reads/writes use
`spawn_blocking`, whose work can outlive a dropped join handle. Prefetch uses
caller-owned async DFS futures and is cancellable, as are scan and encoding.
Cancellation is checked at poll boundaries, after preparation drains (including
errors), and before publishing a success. The task
owns the permit and tracker through encoding and owns snapshot accounting until
scan ends. The processing gauge counts started tasks until they finish, even
after an HTTP disconnect. Queue wait and preparation consume the original deadline.
Preparation and scan reach cooperative checkpoints, but individual synchronous operations,
including protobuf encoding and local file reads, cannot be preempted.
Pool saturation returns HTTP 503. Both modes create the deadline before waiting
for a permit. ON anchors it to `handle_start` and uses the remaining budget for
permit acquisition and execution through encoding. Permit wait timeout remains
HTTP 503 with `wait_timeout`. After admission, ON deadline failures use
`process_timeout` and HTTP 500, with protobuf `server_is_busy` when requested.
OFF retains its existing stage-specific timeout responses and starts tracker
accounting after snapshot construction. ON includes caller-polled snapshot work
in request accounting.

Normal worker shutdown drains common execution ownership before dropping the
service owner. Its destructor closes pool admission, cancels any remaining tasks
(including on forced shutdown), stops maintenance, and joins YATP before Tokio
and resource metering shut down.
Idle maintenance uses the existing shared queue/metric cleanup intervals without
TiKV's automatic scaling manager. Request handles cannot submit after owner
shutdown. Snapshot draining has no hard time bound: neither per-chunk S3 timeouts
nor retry limits bound every admission wait or blocking file operation. A shutdown
timeout must not release resource accounting while those operations still run.

`kv_engine_ia_cop_worker_sync_read_total` records entry into the synchronous IA
bridge during a fair-pool poll, before it can block. One warning includes keyspace,
file ID and backtrace. It detects missing async paths without changing read
results. Ordinary local file reads are still synchronous. The Cloud Worker
Service dashboard shows this counter per instance as a cumulative total. Any
positive value is unexpected. `/metrics` omits zero counters, so a rate-only
alert can miss the first observed read. The scraper must retain
`kv_engine_ia_cop_worker_sync_read_total`. Missing data is not proof of zero reads.

`coprocessor-keyspace-metrics` is a separate startup-only switch, default false.
Enable it for the Cloud Worker Service fairness panels, which select
`name="cop-worker"` and the worker instance/keyspace. Cardinality grows with the
active worker/keyspace pairs. The scraper must retain `tikv_yatp_.*` and
`tikv_unified_read_pool_.*`. Queue length is sampled on enqueue and group count
includes idle groups until cleanup. Response details and finished logs report
cumulative queue wait, poll wall and poll CPU durations through scan completion.
Pool metrics also include encoding. `process_duration` remains scan-stage wall
time, including rescheduling and asynchronous IO waits.
The response uses the existing `ExecDetailsV2.read_pool_task_details` field.
The originating CSE node can overwrite it with its own read-pool details, so use
worker logs and metrics for worker attribution. A separate protobuf field is
deferred.

### Timeouts, response size, and DFS cache

- Request timeout uses the coprocessor context max duration.
- If max duration is zero, a default timeout is applied.
- Unary DAGs with resumable row scans can finish a page after crossing
  `cop_max_resp_size`. Finishing a page flushes buffered partial aggregates
  before returning the continuation. The flush can exceed the size threshold.
- TiKV normally applies `kvengine.remote_coprocessor_topn_max_pushdown_rows`
  while it still has the parsed DAG, sending `TopN.limit - 1` as the page for a
  larger non-partition TopN. The worker's `cop_topn_max_pushdown_rows` is a
  rolling-upgrade compatibility override for older TiKV requests carrying the
  `u32::MAX` paging sentinel. It defaults to zero, which returns before parsing
  the nested DAG. A finite page from a newer TiKV also skips worker parsing.
  Rewritten TopN on a resumable row scan can also use this page-break path
  because it passes through source batches. The normal row cap still applies.
- If the request includes `DFS_REMOTE_CACHE_ADDR_HEADER`,
  the worker wraps S3Fs with `RemoteCachedDfs`.
- The remote cache path uses `cop_remote_dfs_cache_ttl`
  to expire cached entries.
- `read_columnar` switches snapshot preparation from
  `SstOnly` to `All`, enabling columnar metadata reads.

### Snapshot construction and memory guard

`SnapAccess::construct_snapshot` is the expensive step.
It allocates memory for both memtable data and snapshot state.
The memory guard from `MemoryLimiter` must be held for the entire
coprocessor execution to avoid unbounded memory use.

Behavior:
- If snapshot construction exceeds memory limits,
  the handler returns `503 Service Unavailable`.
- If construction exceeds request timeout,
  the handler returns `503 Service Unavailable`.

### IA prefetch (when enabled)

DAG requests discover missing SST/blob segments before execution. Memory stores
reserve the entire batch before IO, skip it if admission fails, and retain its
backing through request completion. Protection is capped at half the shared
budget; it does not reserve that half while idle. RSS pressure skips new prefetch.
Columnar background prefetch remains opportunistic and does not retain a request
batch. Both fairness modes return the first observed segment read error and
cancel outstanding reads in that batch. Dropping a request also cancels its prefetch.

Cache-hit ratios are recorded. Prefetch deadline failures follow the error mapping
below; successful prefetch reduces remote reads during execution but does not
reserve space for additional cold segments.

### Error handling

Errors are mapped to:
- `500` for internal failures.
- `503` for retryable failures (permit timeout, memory limit, deadline).
- If the client accepted protobuf, error responses are serialized
  in protobuf format to avoid client-side parsing issues. This covers
  both prefetch and processing errors; a prefetch deadline error becomes
  a `server_is_busy` region error so tidb-server retries it.

### Observability

Key metrics:
- `tikv_worker_remote_cop_snapshot_duration_seconds`
- `tikv_worker_remote_cop_prefetch_duration_seconds`
- `tikv_worker_remote_cop_request_duration_seconds`
- Request and failure metrics use bounded top-level request types and
  stage-oriented reasons. Whole HTTP coprocessor requests rejected by drain
  before decoding count once as `unknown`/`failure` with reason `draining`.
- Fair-execution cancellation uses failure reason `cancelled`, separate from
  `process_error`. Execution and HTTP cancellation share one atomic decision
  for the terminal outcome and failure reason. The first recorded result wins,
  even if a disconnect races the final execution poll. OFF records directly.
- Completed scan work is recorded before RU discounting. HTTP request and stage
  duration histograms retain their success-path semantics.
- Successful HTTP DAG responses carry write and default CF read flow in optional
  headers for the originating store's flow accounting. Older workers omit the
  headers, so the store has no read flow for those offloads.
- Derive failure rate from `tikv_worker_remote_cop_requests_total` alone, as
  `outcome="failure"` over all outcomes. `tikv_worker_remote_cop_failed_requests_counter`
  attributes failed units of work and is not a subset of requests: a batch
  item error that the finalizer folds into a 200 response counts its reason
  while the batch counts as a success.

Key log context:
- request tag (keyspace, region, epoch, start_ts)
- query digest on successful remote-coprocessor send/finish logs
- snapshot duration
- prefetch duration
- processing duration
- response size

### Resource metering

The HTTP `/coprocessor` path attaches the request's
`resource_group_tag` to the worker-side resource metering context.
The worker is a TiKV-side `ResourceUsageAgent` producer; it does not
produce SQL or plan metadata.

The metered scope intentionally starts after HTTP parsing and limiter
waiting. It includes:
- snapshot construction.
- optional IA prefetch.
- local coprocessor execution.

The scope intentionally excludes:
- HTTP request parsing.
- limiter queue waiting.
- final reporting of resource records.

`ResourceMeteringPubSub` is registered on `cop_addr`, the existing worker
gRPC endpoint. It is not exposed on the HTTP `addr`; discovery should use
the worker gRPC address for TopSQL/resource-metering subscription.

--------------------------------------------------------------------------
## Remote Coprocessor (gRPC Delegate Path)

The gRPC path is used for a different deployment model.
In this model, CSE sends a delegate request to the worker,
which then proxies a request back to a CSE node.

### Request Flow Summary

1. CSE calls worker gRPC `coprocessor`.
2. Worker builds a `DelegateRequest` with the ranges.
3. Worker looks up the CSE node address from PD.
4. Worker sends delegate request to the CSE node via gRPC.
5. The CSE node replies with memtable data and snapshot deltas.
6. Worker constructs snapshot using those deltas.
7. Worker executes coprocessor locally.
8. Worker returns gRPC response.

The gRPC path retains its completion-queue execution policy. A common lifecycle
guard spans delegate execution and response bookkeeping; requests arriving after
closure are rejected with `UNAVAILABLE` while accepted work drains.
Synchronous store lookup or execution can still delay rejection on a busy
completion queue.

### Why this path exists

- Some environments prefer gRPC and direct delegate requests.
- It allows CSE to retain control of snapshot generation.
- It avoids large HTTP bodies at the expense of another gRPC hop.

### Concurrency and memory protection

- MemoryLimiter is applied to snapshot construction.
- The gRPC server has explicit channel settings to avoid
  default low limits for message size.

### Store address caching

The worker caches store addresses and gRPC channels:
- Store addresses are fetched from PD and cached by store id.
- gRPC channels are cached by address and re-used.

Rationale:
- Reduce PD load and connection churn.
- Keep per-request latency stable under load.

--------------------------------------------------------------------------
## Remote Compaction

Remote compaction is a store-driven operation.
CSE nodes ask the worker to compact SST data and return a new file.

### Registration with CSE nodes

When `config.register` is enabled:
- The worker builds a remote compaction URL.
- Only a unicast worker address with a nonzero port can be advertised.
- A worker-pool task periodically registers the URL with each non-TiFlash store
  discovered through PD. On admission closure, it finishes its bounded
  registration round and deregisters its URL only from stores in the last
  successful PD listing. A failed lookup retains that list; a successful empty
  lookup clears it.
- Deregistration is best effort and independent of the configured compaction
  URL. To scale to zero, clear the configured URL and verify that
  `GET /kvengine/compactor` returns an empty list on each store after workers
  shut down.

Design rationale:
- Periodic re-registration tolerates store restarts.
- Excluding TiFlash avoids sending irrelevant requests.

### Compaction request handling

Key steps in `/compact`:
- Parse JSON `CompactionRequest`.
- Acquire a compaction permit and hand the request to the worker runtime.
- Validate compactor version for compatibility.
- Special-case vector-index compaction: try to acquire a
  vector-index permit without waiting.
- Reserve compaction memory and prepare inputs.
- Decrypt exported encryption key if present.
- Build `CompactionCtx` with DFS, checksum and compression.
- Run `local_compact` in the same task. Keep permits and memory guards until
  the worker finishes, even if the HTTP waiter disconnects.
- Serialize `CompactionResponse` or return errors.

Why the memory multiplier is 2x:
- Compaction simultaneously reads and writes.
- Buffering for both sides can exceed input size.

Why vector-index compaction is fail-fast:
- Vector-index compactions are heavy.
- They are safe to retry on other workers.
- This prevents long queues from stalling normal compactions.

Error semantics:
- `503` for memory limit or throttled vector-index compaction.
- Custom error code (`INCOMPATIBLE_COMPACTOR_ERROR_CODE`)
  for incompatible compactor version.
- `500` for other failures.

--------------------------------------------------------------------------
## Load Data Manager

Load data is a long-running ingestion flow.
The worker may execute the task locally or delegate to
separate load-data worker pods (via worker scaler).

The worker owns task scheduling, checkpoint recovery,
and load-data task state reporting.

### Core design choices

- Use a per-task scheduler running in its own OS thread.
- Keep the HTTP API small and use task IDs as the main handle.
- Persist task state with checkpoints if enabled.
- Delegate large tasks to dedicated load-data worker pods.
- Route small tasks to a shared load-data worker pool when worker scaler is enabled.

### Load data config derivation

- `enable_checkpoint` and `checksum_type` are propagated to `LoadDataConfig`.
- If `TIKV_LOAD_DATA_WORKER` is set, the worker uses
  `TIKV_LOAD_DATA_WORKER_WORKER_NUM_ENV` to size local worker threads.
- If `report_wru` is enabled, the worker loads the resource group
  config from PD global config path `resource_group/controller`.
- The resource group config is attached to the load data runtime
  to drive WRU reporting in load data metrics.

### Task lifecycle (conceptual)

1. Client sends an init request with task id and timestamps.
2. Worker decides if it should run locally, use the shared pool, or spawn a pod.
3. Client streams chunk data via PUT requests.
4. Client triggers flush and build phases.
5. Client polls task state for progress.
6. Client deletes task when finished or canceled.

### Local execution path

- `LoadDataManager::init_task` spawns a dispatcher thread.
- `LoadTaskScheduler` receives commands via a channel.
- Each task is tracked in `running_tasks` (DashMap).
- `flush` and `build` operations are executed asynchronously
  and may block until completion.

### Checkpoint recovery

If `enable_checkpoint` is set:
- Checkpoint files are stored in `data_dir` (or `.` if unset).
- At startup, the manager scans for checkpoint files.
- Temporary checkpoint files are deleted.
- Checkpointed tasks are reconstructed and resumed.
- A cleanup worker runs to GC finished or idle tasks.

Why this design:
- Long ingestion tasks can survive worker restarts.
- The cleanup worker prevents checkpoint buildup.

### Redirect semantics with worker scaler

When worker scaler is enabled:
- A GET for an unknown task may return a 302 with Location
  pointing to a load-data worker pod.
- An init request may also return 302 if a pod is already available
  or if the task should run remotely.

Rationale:
- Clients keep the same HTTP API while workers scale dynamically.

--------------------------------------------------------------------------
## Worker Scaler (Kubernetes)

Worker scaler is responsible for provisioning dedicated
load-data worker pods for large tasks and managing a shared
pool for small tasks when enabled.

It is implemented directly in the worker process
and only used when `worker_scaler.run` is enabled.

### Inputs that influence scaling

- Task `data_size` parameter.
- Current number of local running tasks.
- `spawn_data_size` threshold.
- `spawn_running_tasks` threshold.
- Maximum allowed task size (`max_size`).
 - Shared pool task concurrency and pool replica limits.

### Key responsibilities

- Create a task-specific StatefulSet and Service.
- Wait for the pod to become ready.
- Track task progress for cleanup.
- Delete StatefulSet, Service, and PVCs when tasks finish or expire.
- Maintain a shared pool StatefulSet and scale it based on aggregated load.

### StatefulSet creation strategy

Worker scaler uses a template StatefulSet:
- The template is fetched by name from the same namespace.
- The template is cloned and adjusted per task.
- Labels are set to allow service selection.
- Liveness probes are disabled to prevent automatic restarts.
- Environment variables are injected to mark the pod as a
  load-data worker and to set its internal worker count.

Resource sizing logic:
- The selected config depends on `data_size`.
- Default configs are merged with user overrides.
- CPU requests are capped by `worker_max_cores`.
- Memory defaults to 4x CPU when not explicitly set.
- Storage defaults to `data_size / worker_num * 3` with a minimum.

Why a StatefulSet:
- It simplifies per-task volume management.
- Each task has stable naming for pods and PVCs.
- It avoids complex Deployment rollouts for ephemeral pods.

Shared pool specifics:
- aws-shared-cd provisions the StatefulSet and headless Service before `tikv-api`
  starts and owns images, resources, placement, environment and PVC templates.
- The scaler requires both resources to exist and only patches the StatefulSet
  `scale` subresource. Missing resources are errors, never recreated by CSE.
- Existing shared resources must be imported into deployment state before a CSE
  upgrade. Dedicated task StatefulSets still use the startup-cached template.
- Tasks are routed to a specific shared pod to preserve per-task state.
- The pool scales based on total running tasks and per-pod capacity, defaulting to
  zero minimum replicas after all pods are idle for `shared_idle_pod_expire_sec`.
- Deployment preserves `persistentVolumeClaimRetentionPolicy.whenScaled=Delete`
  so Kubernetes deletes PVCs for scaled-down replicas.

### Per-task volume layout

The scaler adds extra PVC templates:
- Each worker instance gets its own subdirectory.
- Volume mounts are constructed using task id and worker id.
- This prevents local IO contention between workers.

### Tracking and cleanup logic

The scaler tracks each task in memory using `WorkerPod`:
- `started_at` is set when the pod becomes Ready.
- `updated_at` is refreshed when progress changes.
- `stopped_at` is set when the task is canceled.
- `cleanup` flag determines whether resources are deleted.

A task is cleaned up when:
- The worker reports no tasks (GCed by worker).
- The task is canceled and expires after a timeout.
- The task is finished and expires after a timeout.
- The task is idle (no progress) beyond a timeout.
- Querying task states fails too many times.

Why these rules exist:
- Pods must survive short gaps in client activity.
- Load-data workers can be slow to update state.
- Cleanup must be aggressive when task status is unknown
  to avoid leaking resources.

### Querying task state

Two modes exist:
- In-cluster: use HTTP to the service address.
- Out-of-cluster: use `kubectl exec` via the API.

Reasoning:
- In-cluster mode is efficient and simple.
- Out-of-cluster mode helps local debugging or admin tools.

### Failure handling

- The scaler and replication worker connect directly to the Kubernetes API.
  [Their shared client](../replication_worker/src/kube.rs) limits idle reads
  and leaves retries to the workers so a server retry delay cannot block cleanup.
- Worker scaler has a hard limit of tasks to avoid runaway creation.
- If a pod never becomes Ready, the task is rejected.

--------------------------------------------------------------------------
## Transaction Chunk Builder

Transaction chunk files are part of file-based transactions.
The worker provides a small API to assemble chunks
and store them in DFS for later commit.

### Design rationale

- Chunk files reduce per-row overhead during commits.
- Clients can parallelize chunk uploads.
- Files are stored in DFS and referenced by id in 2PC.

### Key flow

1. Client sends `/txn_chunk` POST with keyspace id.
2. Worker validates the request and acquires dedicated global and per-keyspace
   txn admission before reading the body.
3. Worker resolves the keyspace encryption state through PD and DFS, falling
   back to shard metadata when PD has no encryption-meta file id.
4. Worker decrypts the selected encryption key (if any).
5. Worker allocates a chunk id, then receives the whole body under memory
   admission.
6. Worker validates the trailing checksum, builds entries, and finalizes the
   `TxnChunk`.
7. Worker stores the file to DFS with type `TxnChunk`.
8. Worker returns the chunk id (from PD TSO).

The worker owns admission through metadata lookup and upload, even if the HTTP
waiter disconnects. During reception, 60 seconds without non-empty body data
ends the request with `503` (`body_read_timeout`) and releases the receive buffer,
shared quota, and permit. The idle timeout does not apply to the DFS write.
Legacy GET follows the same admission and metadata flow without reading its body.

### Why per-keyspace permits

- Prevent a single keyspace from exhausting CPU and memory.
- Protect DFS from overload due to large uploads.

### Encryption key handling

- The normal next-generation CMEK path selects the current encryption-meta file
  through PD and reads its stable `EncryptionMeta` from DFS.
- Shard metadata is used only when PD reports the encryption-meta file id as
  unavailable.
- Master key decrypts the exported key.
- Only next-generation keyspace-level encryption results are cached per worker
  and keyspace; legacy per-shard keys are not cached by keyspace.

Reasoning:
- Avoid repeated PD/DFS or fallback CSE-node lookups.
- Use encryption metadata that has rolled out consistently across regions.

### Integrity checks

- The request body includes a trailing CRC32 checksum.
- The worker receives the whole body before validating its trailing checksum or
  building entries. Only successful EOF framing, checksum validation and entry
  validation permit DFS publication; checksum-only empty requests remain valid.
- Checksum mismatch returns `400`.
- Checked decoding rejects truncated fields, unsupported operations/actions and
  non-increasing inner keys with `400` after EOF. The previous inner key borrows
  the stable request buffer; each transaction key must have exactly one mutation.
  Strictly increasing keys also satisfy block prefix encoding's ordering
  requirement.
- Txn uploads check entry lengths and u16 block/key addresses on insertion, then
  actual encoded section lengths and u32 file offsets during finalization.
  A format error aborts the upload without publishing a file. These limits are
  independent of memory admission.
- Reception charges only planned receive capacity before copying, excluding the
  short-lived transport fragment and transient old/new allocation overlap when
  growing. The contiguous body buffer grows to the greater of twice its current
  capacity and the actual required length, admitting the entire target before
  allocation. Charged spare capacity preserves amortized receive cost but can
  reduce admission concurrency. Declared lengths check framing, never authorize
  preallocation.
- After checksum validation, one shared memory admission charges
  `body capacity + ceil(factor * body length)` before creating the builder. The
  startup-only `txn-chunk-builder-memory-estimate-factor` defaults to `4.0` and
  must be finite and at least `1.0`. The factor allows for builder/output overlap
  during finalization. Unrepresentable estimates reject admission. No per-entry
  admission checks are needed. This heuristic is not a peak heap bound: allocator
  excess capacity is included only in the next admission, if any; builder indexes
  and temporaries are not separately charged. Receive storage drops before
  finalization and its capacity charge is released immediately; the remaining
  builder/output allowance stays held through finalization.
  After the builder drops, the charge is reconciled to actual output capacity
  and retained through DFS retries, even after a disconnect.
  The dedicated microservice serving `/txn_chunk` runs with IA disabled.
  To keep admission simple, uploads use the shared memory limiter directly
  rather than asking the IA manager to reclaim cache. If quota is unavailable,
  the request returns `503` without waiting.
  `tikv_worker_upload_reserved_bytes{endpoint="txn_chunk"}` reports held charges;
  `memory_receive`, `memory_build`, and `memory_finish` attribute rejections.
  This accounts application payloads, not connection buffers or an RSS ceiling.
  See [the calibration methodology and results](../../doc/features/txn_file.md#appendix-buffered-builder-memory-calibration)
  when revisiting the factor.
- Rejections are counted by endpoint and bounded
  `malformed_input`/`format_limit` reason in `tikv_worker_upload_rejections_total`;
  txn admission rejections share this counter with `queue_full`/`wait_timeout`.

--------------------------------------------------------------------------
## Native BR (Backup and Restore)

Native BR is a core subsystem for keyspace backup and restore.
It runs inside the worker process and handles:
- Listing incremental backups stored in DFS.
- Triggering keyspace restore (normal or PiTR).
- Tracking restore progress and state.
- Enforcing concurrency and task conflict rules.

Ordinary cluster backup requests are routed to one designated cloud worker. Its
`BackupWorker` owns periodic and instant backups, including instant requests
made while a client temporarily enables DFS workers. Online-pack scheduling has
one designated owner, selected by a default-off, restart-only switch. The same
worker can also run periodic lightweight backups. Per-keyspace timing
and progress are loaded once from a fixed DFS state object and shared in memory.
A separate background scan collects the last three days of published online
packs in a memory-only catalog; older queries read DFS without expanding it.
Historical scan failures never block backup execution or schedule control.
One mutex serializes configuration updates and scheduling progress. PUT replaces
all schedules; PATCH changes only supplied entries and uses null to delete a
named keyspace schedule. Disjoint patches merge under that mutex, and
every supplied entry is validated before persistence. Failed initialization
retries. Unchanged schedules retain progress. Runtime progress contains only
`next_run`; execution results are logged and published manifests supply backup
queries. Each tick attempts due keyspaces in name order in sequential groups
of at most 1,000. Worker time determines which slots are due at tick start.
Successful keyspaces advance to the first aligned slot after their batch
started. Each batch shares one PD snapshot timestamp and attempt budget.
Failed keyspaces remain due while the tick continues to later names.
A memory-only `changed` flag tracks unsaved
time updates. Tick-end persistence skips unchanged state, clears the flag after
success, and retains it after failure so a later tick retries the latest times.
A failed write retains memory progress; after a restart the last saved times
may repeat an execution. There are no in-flight claim records or completion queues.
PUT, PATCH and DELETE update the cache before persisting. After a DFS error,
the caller retries the same HTTP request to confirm durability. A failed
PUT or PATCH preserves any pending progress flush.
A dedicated DFS GC thread uses the startup date’s 00:15 UTC as its cadence
anchor. Only the dedicated `tibr` node enables GC with a positive
`dfsgc.interval`. Load-data scale-out uses a separate worker template
with the default interval of `"0s"` (GC disabled).
Manual and scheduled online packs take shared read guards. DFS GC takes the write guard. Blocking work owns its guard through completion.
Lightweight backups and offline packs rely on the existing lifecycle retention
window. See the [GC review decisions](../../doc/features/packed-backup-schedule.md#gc-review-decisions).
Pack registration, frontier queries, and `backup_ts`
selection all require PD's `GetMinTS` RPC and use the minimum across TSO groups.
PD reads run outside a single synchronous state lock. Registration clamps its
bound to the published frontier; reference counts retain shared bounds until
all corresponding packs finish. Frontier reads advance monotonically, bounded
by active registrations. Blocking work retains registration through catalog
updates, including cancellation of the async waiter. Successful results enter
the catalog before the guard releases its bound; failure also releases the guard.
Consumers read an upper frontier before listing from the previous cursor,
process only the half-open interval, and save the new cursor after success.
Scheduled GC also retains canonical files referenced by manifests under
`packed_backup/online/`.
The read-only DFS-GC verifier uses the same exclusive lock and reference
collection, checks existing referenced objects for deletion markers without an
age cutoff, and reports violations without repairing them. Blocking work owns
the lock through completion, including HTTP cancellation. Collection or tag-read
errors fail the request; missing objects and payload integrity are outside its scope.
The GC thread reads its protection window at startup (default one day). See
[schedule semantics](../../doc/features/packed-backup-schedule.md).

[Raft-log backup scheduling](src/raft_log_backup/mod.rs) reads the shared
[backup policy view](../rfstore/src/store/raft_log_backup/policy.rs). The
startup-only `native-br.raft-log-backup-enabled` setting starts the designated
worker's scheduler and keyspace config provider. Scheduling waits for the first
PD sync and uses a positive `raft_log_backup_interval`. TiKV export requires
`pd.watch-keyspace-config` on each store.
Each enabled keyspace runner serializes manifest GC with capture and publication.
MVCC safe point renewal runs independently. Disabling backup stops both loops.
Set `raft_log_backup_retention` to a positive duration such as `7d` to expire
manifests older than that window by backup TSO. Missing, zero or invalid values
disable deletion. The hourly scan can remove the last manifest. Without a
retained manifest, the next backup must refresh snapshots because Store export
state can outlive its files. DFS GC reclaims the underlying objects separately.
Set `raft_log_backup_initial_snapshot_interval` to a positive count such as
`"10"` to request a refresh on every tenth successful scheduled backup. A
missing, zero, or invalid value disables periodic refresh requests. The task
keeps its count across config changes and starts at zero when recreated. The
refresh republishes even idle Regions so their old segment metadata can expire.
Scheduled capture uses PD's minimum TSO across groups so its cutoff is valid
even when the source group's clock trails the default group. Unavailable or
non-advancing timestamps use the backup retry path. Before capture, an effective
GC safe point that has overtaken the retention timestamp raises the renewal
target and logs an error. Successful manifest publication advances the renewal
target to the backup timestamp.
Each runner uses a unique checkpoint ID so cleanup for a disabled keyspace
can overlap a new runner. Runner teardown removes the safe point when its
policy is disabled. With backup enabled, the TTL preserves GC protection
across worker handoff. The TTL also covers interrupted cleanup and renewals
that PD applies after removal.

### API surface (conceptual)

- `GET /api/v1/backups`: list backups after a timestamp.
- `GET /api/v1/x/dfs_gc/verify`: check live Store and online packed-backup references
  for DFS deletion markers. HTTP 200 contains `passed` and offending paths;
  incomplete scans fail with HTTP 500.
- `GET /api/v1/x/packed_backup_schedule`: read configuration and next due time
  for scheduled keyspaces. Optional `keyspace` filters by name.
- `GET /api/v1/x/packed_backups` and `/api/v1/x/packed_backups/latest`:
  list published online packs with an inclusive `backup_ts >= ts` filter.
  Omitted `ts` defaults to the worker time minus 24 hours, with zero logical bits.
  The catalog tracks the earliest TSO it fully covers. Only initialization and
  eviction advance this bound. Queries outside coverage or the
  72-hour window scan DFS for the entire requested range. Specified keyspace IDs
  narrow DFS listing to their prefixes. Queries require a complete successful
  scan; failures return errors and may be retried. Live publications never wait
  for historical IO and are merged with scan results. Only the recent catalog
  is reconstructed on restart. Reads enforce the 72-hour cutoff, and the BR
  maintenance thread evicts expired entries even with scheduling disabled. Results
  contain one manifest per keyspace and backup timestamp. Listing
  requires no pagination or live PD lookup. The latest query returns the largest
  TSO for one keyspace within 72 hours, scanning DFS when a clock rollback
  leaves part of the window uncovered and no newer cached entry exists. External manifest deletion can
  leave a stale path in recent and latest results until expiry or catalog rebuild.
- `GET /api/v1/x/packed_backups/resolved_ts`: a worker-local exclusive upper
  bound for incrementally listing and consuming published online packs.
  Route all online packs and frontier reads to the same designated owner. Owner
  replacement requires stopping the old process before reading the new frontier.
- `PUT /api/v1/restore_keyspace/<id>`: start restore.
- `GET /api/v1/restore_keyspace/<id>`: query status.
- `DELETE /api/v1/restore_keyspace/<id>`: delete task.
- `GET /api/v1/restore_keyspace`: list all tasks.
- `POST /api/v1/x/cluster/lightweight_backup`: enqueue an ordinary instant
  backup and flush every store's WAL before returning its backup name.
- `POST /api/v1/x/cluster/flush_wal`: flush every store's WAL explicitly.
- `PUT/PATCH/GET/DELETE /api/v1/x/packed_backup_schedule`: replace,
  partially update, inspect, or remove per-keyspace online-pack schedules. Each uses a positive integer `interval_minutes` and an RFC 3339
  start time aligned to any whole minute. Later slots follow the interval in
  minutes. Changes preserve progress for unchanged cadence.

There is no cluster DFS-worker proxy or dedicated on-demand-backup task API. A
caller that needs temporary remote durability updates each TiKV through
`POST /config`, polls each TiKV's `GET /rfengine/dfs_worker`, calls the ordinary
instant-backup API, and restores the initial configuration afterwards.

`GET /api/v1/x/backups?load_details=true` derives keyspace details from
backed-up PD metadata and reports sizes only for `ENABLED` keyspaces. Metadata
records that cannot be parsed are omitted, and each backup's details reports
their number as `skipped_keyspace_count`.

`PUT /api/v1/x/task/pack_backup/<id>?pack_mode=online_snapshot` accepts a JSON
body containing `{"keyspaces":["ks1","ks2"]}` so thousand-keyspace requests do
not depend on URI length limits. Parameters are parsed from the query first.
When neither `keyspace` nor `keyspaces` is supplied in the URI, the body is
parsed only for `keyspaces`, ignoring other fields, without a body size limit.
Task IDs come from the URL. Pack parameters are validated before task creation;
execution borrows the validated keyspace names. The request creates one
independently restorable manifest per live keyspace at a common PD timestamp. It
rejects `backup_name` and storage overrides because newly flushed files belong
to the live physical cluster.

When an online pack task reaches `Done`, its `info` field contains one outcome
per requested keyspace, in input order. Check each `status` even when the task
is `Done`. Use the returned `backup.path` to locate a successful manifest.
Failed entries carry an `error` string. For example, the `info` field for a
partially successful batch can contain the following array.

```json
[
  {
    "status": "succeeded",
    "keyspace_name": "ks1",
    "backup": {
      "cluster_id": 42, "backup_ts": 100, "safe_ts": 100, "resolved_ts": 100,
      "keyspace_name": "ks1", "engine_size": 4096, "keyspace_size": 4096,
      "path": "bucket/packed_backup/online/manual/7/00000000000000000100-392bf023-bb26-40ed-a881-b57b6438ee56.packed.meta"
    }
  },
  {"status": "failed", "keyspace_name": "ks2", "error": "source keyspace metadata changed during online pack"}
]
```

In backup mode, `Done.info` contains a single packed-backup view. Offline
packing reuses the startup-resolved legacy master key from `BrContext`.
Keyspace and Store barrier preparation, initial GC-lease acquisition, topology
scans, and retry scans use an internal request concurrency limit of 32.
`online-snapshot-capture-concurrency` bounds concurrent Store capture tasks,
including preparation during capture retries. Each active Store sends serial
batches combining Regions from all sources. Retries retain completed snapshots
and rediscover only uncovered ranges.
`native-br.online-pack-memtable-memory-limit` bounds retained memtable
allocations per request (default 1 GiB); captures exceeding it spill to local
temporary files encrypted with a job-scoped memory-only AES-GCM key, with private
Unix directory/file permissions. Before admitting requests, startup removes
abandoned `native_br/online-pack-*` directories. The data directory belongs to
one worker process; cleanup does not coordinate across processes. Restore state is
retained. Zero spills every capture. Receive/decode/encryption buffers and engine
memory are additional. Materialization flushes each Region before loading the
next, then resolves cross-Region transactions after the keyspace is fully
installed. The restore-packed task skips unpack when the manifest's physical
cluster and complete canonical file references match local DFS; other manifests
retain the normal unpack path. The eligibility check runs on a blocking worker
once and transfers the validated manifest into the common `restore_keyspace`
entry without cloning or rechecking its file references. Unpacked inputs use
the same entry by metadata name. Callers coordinate external GC with all workers that publish online packs.

The actual parameters are in code and may evolve.
The key correctness points are in the restore state machine.

### Restore types

- **Normal**: restore from a specific backup file.
- **PiTR**: restore to a point-in-time.
- **OnlineSnapshot**: create a near-current branch from a live source
  keyspace. It is selected only by the explicit
  `restore_mode=online_snapshot` query parameter and rejects backup/PiTR
  parameters.
- **RaftLogBackup**: restore a managed export's manifest through the v1x
  task API. The source keyspace is selected by ID because these
  manifests retain Region identities rather than PD keyspace-name metadata.
  Restore requires `backup_name` and accepts an optional `point_in_time`.
  `GET /api/v1/x/backup` with `query=for-pitr-from-raft-log`, `source_keyspace_id`,
  and `point_in_time` returns the manifest name to pass to restore.
  `details.keyspaces[0].size` estimates the selected manifest's file and Raft
  payload bytes. Restore disk usage can differ because replay reuses flushed
  data. Older manifests without size estimates return zero.
  To pack that exact manifest, send `PUT /api/v1/x/task/pack_backup/<id>`
  with `type=raft_log`, `keyspace=details.keyspaces[0].keyspace_id` and
  `ts=details.backup_ts` from the query result. Use the full decimal TSO,
  including its logical bits. The lookup time is a restore cutoff only.
  Raft-log packing uses the worker's PD and DFS and rejects storage overrides.

A PiTR request can select:
- An existing incremental backup after the target time.
- An instant backup if no later backup exists.

When instant backup is taken:
- PiTR needs a consistent boundary for WAL replay, so restore normally takes an
  instant backup to protect data written after the selected backup.
- Restore skips this backup only when every non-tombstone TiKV store reports
  that its DFS worker is disabled. PiTR is already unavailable in this state,
  so the extra backup provides no recovery guarantee.
- Mixed or unknown DFS-worker state does not qualify for skipping; restore
  keeps the conservative instant-backup behavior.
- A PiTR request with no later incremental backup still needs an instant backup
  as its restore source and fails if all DFS workers are disabled.

OnlineSnapshot is the exception: it skips instant backup and rfengine/WAL
reconstruction, then enters the shared native BR pipeline with captured leader
snapshots.

### Restore task state machine

States:
- Pending
- Init
- Running
- Succeed (final)
- Error (final)

Transitions (simplified):
- Pending -> Init when task is accepted.
- Init -> Running when restore thread starts.
- Running -> Succeed on success.
- Running -> Error on failure.
- Error -> Init is allowed for retry.

State is stored in memory and persisted on disk.
On restart, tasks are reloaded and marked `Error` with `interrupted`.
This prevents silent partial restores.

OnlineSnapshot deliberately has the same non-resumable semantics. Only task
inputs and start metadata are persisted. A retry removes its attempt
subdirectory, chooses a new `branch_ts`, and reruns every source and target
range from the beginning; runtime phase state and `restore_ts` are not
persisted.

### Task conflict and keyspace locking

Rules:
- Only one restore per target keyspace at a time.
- Tasks map keyspace -> restore id.
- Conflicts return `409` with the conflicting id.

Why this is required:
- Restores modify keyspace metadata and region layout.
- Concurrent restores could corrupt metadata.

### Task metadata persistence

Each restore task gets a working directory:
- `data_dir/r<restore_id>/meta.json`
- Metadata includes keyspace, restore params, start time.

Persistence details:
- Writes are done via a temp file and `rename`.
- This makes metadata updates atomic on POSIX filesystems.

Why persistence is needed:
- Restore is long and can outlive the process.
- On restart, tasks are marked interrupted and surfaced to clients.

### Restore execution

Main steps (simplified):
1. Resolve source and target keyspace names through the PD HTTP control
   endpoint.
2. Query each TiKV's DFS-worker status and run instant backup unless every
   worker is disabled.
3. Resolve restore source and truncate timestamp (PiTR).
4. Build restore config and start restore core.
   - `BrContext` injects the startup-resolved master key into the restore
     path, so `BackupCluster` does not perform a second KMS decrypt.
5. Update progress reporter at key steps.
6. Mark task as Succeed or Error.
7. Clean working directory on success.

Progress reporting:
- Each restore step maps to a progress percentage.
- Progress is monotonic by design.
- Steps are exposed via the REST response.

### Concurrency limiting

The worker enforces a global restore concurrency limit:
- Derived from CPU cores and config factor.
- Requests beyond the limit return an error.

Rationale:
- Restore is heavy on CPU and IO.
- Limiting concurrency prevents worker collapse.

### Object cache and throughput limiter

Optional features:
- Object cache for frequently accessed restore objects.
- Throughput limiter for rate-limiting restore IO.
- Native BR's optional PD metadata watcher supplies backup snapshots and falls
  back to etcd scans.

Object caching and throughput limiting are optional `native_br` settings.

### TTL cleanup

- Finished restore tasks are kept in memory for a TTL.
- Background loop deletes expired tasks and working dirs.

Why keep completed tasks:
- Clients may query status after completion.
- TTL provides a reasonable observation window.

### Restore parameter validation

Requests are validated to prevent ambiguous restores:
- Normal restore requires backup id and name consistency.
- PiTR requires a valid timestamp and time gap.
- Mixed normal and PiTR parameters are rejected.

--------------------------------------------------------------------------
## Schema Manager

The schema manager keeps columnar schema files
in sync with keyspaces on CSE nodes.
It runs as a background loop inside the worker.

This is one of the most complex parts of the worker.
The complexity comes from:
- Multiple keyspaces and shards.
- Schema evolution over time.
- Partial failures during sync.
- Keyspace restore scenarios.
- The need to avoid rebuilding schema files unnecessarily.

### Primary responsibilities

- Periodically scan keyspace stats from stores.
- Determine which keyspaces need schema updates.
- Fetch schema diffs from the schema store.
- Build and upload schema files to DFS.
- Broadcast schema file updates to CSE nodes.
- Persist local metadata for recovery and GC.

### Key data structures

**Schema files**:
- Stored in DFS and cached locally per keyspace.
- Contain schema info for tables that require it
  (columnar or storage class changes).

**Meta file** (`schemas.meta`):
- Tracks schema file versions per keyspace.
- Tracks `checked_version` to skip redundant updates.
- Tracks `write_sequence` for small keyspaces.

Why a meta file:
- Avoid scanning local directories on every loop.
- Track progress across worker restarts.
- Maintain ordering and detect version rollback.

### Main loop overview

Each loop iteration:
1. Get all TiKV stores from PD.
2. Fetch shard stats from all TiKV stores with a shared HTTP client and bounded
   concurrency. Keep successful responses when individual stores fail.
3. Group shard stats by keyspace id.
4. For each keyspace:
   - Validate whether it should be processed.
   - Read and validate local schema files.
   - Detect restored keyspaces and clean stale files.
   - Fetch schema version from schema store.
   - Decide whether to sync schema changes.
   - Build a new schema file if needed.
   - Upload to DFS and broadcast update.
5. Save meta file updates.
6. Periodically GC old schema files.

### Keyspace validation logic

A keyspace is skipped if:
- It is the default keyspace (not supported by APIv2 client).
- It is in the blacklist file.
- Its total size is zero (empty or tombstone).
- The keyspace restore version is inconsistent across shards.
- A single-shard keyspace has unchanged write sequence.

Stats-dependent validation requires the latest observed leader shards to form
an exact partition of the full transactional keyspace range. Duplicate shard
IDs use the highest observed epoch; visible gaps, overlaps, and equal-epoch
conflicts skip that keyspace. All-store stats support coverage and restore
checks and decide rebroadcasts. Blacklist cleanup does not depend on stats
coverage.

Why these checks:
- Avoids work for irrelevant keyspaces.
- Prevents schema changes during restore.
- Allows very small keyspaces to avoid repeated scans.

### Local schema file handling

If a local schema file exists:
- Its schema version and restore version are extracted.
- If shard restore version differs, the keyspace
  is considered restored and files are cleared.
- Store shard versions are checked to determine
  if a broadcast is needed even without rebuilding.

Why clear on restore:
- A restore can roll back schema version.
- Old schema files are no longer valid for the new data.

### Schema sync and version checks

- Schema version is fetched from schema store (via txn client).
- If the version matches `checked_version`,
  the keyspace is considered up-to-date.
- If local file is missing, full schema sync is forced.
- `sync_schema` fetches incremental changes when possible.

Why use `checked_version`:
- If a schema file already includes recent changes,
  we do not need to rebuild the file.
- This reduces load on the schema store.

### Building a new schema file

A new schema file is built when:
- Any table has required changes (columnar or storage class).
- An existing schema file needs removals for tables
  that no longer require schema entries.

Steps:
1. Convert each table info to schema entries.
2. Remove tables that no longer require schema entries.
3. Merge with previous schema file contents.
4. Serialize into schema file format.

Key rationale:
- Schema files are incremental but must remain self-contained.
- Removing obsolete tables prevents stale metadata use.
- CSE preserves TiDB's full-text `index_fields` order because each array
  position is the Tantivy field ID. The `column_id` values do not need to be
  sorted, and multiple fields may reference the same column.

### Upload and broadcast

For each new schema file:
- Allocate a new file id via PD.
- Upload to DFS (type `Schema`).
- Write the file to local disk.
- Broadcast to all stores: `/schema_file?keyspace_id&file_id`.

Why broadcast after upload:
- Stores must switch to the new schema file id.
- Doing it after upload avoids references to missing files.

### Upload concurrency and meta updates

- Uploads are spawned as async tasks.
- Concurrency is limited by `schema_upload_concurrency` via a semaphore.
- Each task sends its result through an mpsc channel.
- The meta file is updated only after all tasks complete.
- `checked_version` is updated on success.
- `write_sequence` is intentionally not updated on upload,
  so a later loop can re-broadcast if stores missed the update.

### Handling schema version rollback

If the new schema version is less than the latest:
- The meta file rejects the update.
- The worker clears local schema files for the keyspace.
- The keyspace will be rebuilt in the next loop.

Why this is safe:
- Rollbacks happen after process restart or restore.
- Clearing local state ensures consistency with stores.

### Write sequence optimization

Small keyspaces with a single shard can avoid
schema syncing if write sequence is unchanged.
The write sequence is stored per keyspace in the meta file.

Rationale:
- Schema changes correlate with write sequence changes.
- Avoids scanning schema store for idle keyspaces.

### Schema file GC

GC runs periodically:
- Keeps a fixed number of versions per keyspace.
- Removes old local schema files.
- Updates meta file accordingly.
 - A value of `0` disables GC and keeps all versions.

Why only local GC:
- DFS objects are managed by external retention policies.
- Local disk is limited and must be cleaned aggressively.

### Meta file repair

On startup, the manager may repair the meta file:
- Scans local schema file directories.
- Validates and re-adds missing file entries.
- Persists repaired meta file.

Rationale:
- Local meta file may be lost or corrupted.
- Repair avoids a full re-sync on restart.

--------------------------------------------------------------------------
## Local GC for IA

Local GC is a small but critical loop
when IA (segment cache) is enabled.

Behavior:
- Runs in a dedicated thread.
- Periodically invokes IA GC runner.
- Stops when the worker lifecycle closes, including during its interval wait.

Why a dedicated thread:
- IA GC is independent from request handling.
- It should not block the worker runtime.

--------------------------------------------------------------------------
## DFS GC

[`dfs_gc::spawn`](src/dfs_gc/mod.rs) starts one `dfs-gc` thread with its own
small runtime when `[dfs-gc] enabled` is set. Only the namespace's single
long-running TiBR worker enables it; every other deployment keeps the default
`false`. It reuses the worker's PD client, security manager, and DFS. A setup
failure logs an error and disables only DFS GC. A panic still exits the whole
process through the global panic hook, so its parsing paths must return errors
instead.

Candidate history is kept only in memory, so nothing but the deployment makes
GC single-instance, and a restart times every object again. This is safe
because each process observes a full grace period on its own and a move is
idempotent. `dfs-gc.mode` is `dryrun` by default. In `move` mode GC copies an
eligible SST or Raft-log segment object to the recycle path and then deletes the original;
[`restore_recycled`](src/dfs_gc/recycle.rs) is the inverse and backs
`cse-ctl dfs-gc-restore`. In `delete` mode GC deletes the object without a copy.
Lightweight backups are not roots, so GC also runs while they are taken. See
[DFS GC](../../doc/features/dfsgc_worker.md).

## Replication Worker (CDC)

The worker optionally starts a replication worker.
This is controlled by `config.replication_worker.enabled`.

Integration points:
- The worker starts the replication worker in a thread.
- The scheduler is stored in the server context.
- Requests under `/cdc` are routed to replication worker handler.
- Requests under `/cdc`, including `/cdc/unsafe_recover`, are routed to the
  replication worker handler so admin clear stays on the worker's serialized
  control path.

Shutdown behavior:
- On shutdown, a `CdcMsg::Stop` is scheduled.
- In force mode, the scheduler is forced to stop.
- The worker thread is joined to avoid leaks.

Why in the worker:
- CDC benefits from proximity to DFS and worker cache.
- It offloads CDC work from CSE nodes.

--------------------------------------------------------------------------
## Background and Maintenance Loops

The worker has several loops:

- Native BR background loop
  - Reloads native BR config from file (if provided).
  - Cleans up expired restore tasks.

- Schema manager loop
  - Refreshes keyspace stats and schema files.
  - Performs periodic GC of schema files.

- Worker scaler loop (optional)
  - Cleans up finished load-data worker pods.
  - Periodically deletes orphan PVCs.

- Memory usage loop
  - Records global memory usage into metrics.
  - Triggers one heap profile dump per high-water period and uploads it to
    `diagnostics/memory-profile/` under DFS prefix, using a `cloud_worker-*`
    object name prefix.
  - Uploads one symbolized heap pprof object with `.heap.pprof` suffix.
  - Uses hysteresis (`usage_threshold` and `rearm_usage_threshold`) and
    cooldown (`min_dump_interval`) to avoid repeated dumps due to usage
    fluctuation.

- Prometheus push loop (optional)
  - Pushes select metrics to a pushgateway endpoint.

These loops run independently and do not share a
common scheduler; they use std threads or Tokio tasks.

--------------------------------------------------------------------------
## Data Layout on Disk

With a nonempty `data_dir`, the default-on, restart-only `[io-capacity]` observer
reports its backing disk as DATA. It reuses the [server observer](../cloud_server/src/io_capacity.rs)
and metrics, runs on the DFS runtime, and is aborted when worker services stop.
Workers without a local data directory do not start discovery.

`data_dir` is a common root for worker state:

- `native_br/`
  - restore working directories and metadata files.
- `ia/`
  - IA segments and metadata when IA is enabled.
- Load data checkpoints (if enabled)
  - checkpoint files stored at the data_dir root.

Schema manager uses its own directory:
- `schema_manager.dir` contains:
  - `schemas.meta`
  - `<keyspace_id>/` directories with `.schema` files.

Why these are local:
- They represent transient state and caches.
- They are not authoritative across workers.
- They enable faster recovery and avoid DFS roundtrips.

--------------------------------------------------------------------------
## Security and Networking

The worker relies on `SecurityManager` for:
- TLS settings; client certificates are optional during the HTTP handshake,
  but presented certificates must be trusted. Only `GET /healthz`, `GET /readyz`
  and `GET /metrics` allow anonymous requests. Other routes, including profiling,
  require a trusted client certificate and, when `cert_allowed_cn` is nonempty,
  an exact subject CN match. Authorization runs per request before dispatch.
- Building HTTPS URIs for store status endpoints.
- Creating HTTP clients for internal calls.
- Binding gRPC servers with TLS settings.

Key points:
- Many operations depend on store `status_address`.
- Worker must be able to reach those addresses.
- DNS names and service discovery are external concerns.

--------------------------------------------------------------------------
## Observability

The worker exposes multiple signals:

### Metrics

Key metric groups:
- Remote coprocessor durations and sizes.
- `tikv_worker_remote_cop_topn_paging_rewrite_total` counts compatibility
  rewrites performed by the worker. New TiKV servers count dispatch-side
  rewrites in `tikv_coprocessor_remote_topn_paging_rewrite_total`.
- Remote compaction durations.
- Native BR durations and counters.
- Worker scaler query failures.
- Schema manager loop counts and errors.
- Memory limiter current usage.
- Shared memory profile auto-dump counter with `component` + `action` labels.

Metrics are served at `/metrics` and can be pushed
to a pushgateway if configured.
The push loop currently pushes `LOAD_DATA_WRU_COST_COUNTER`.

### Logs

Most long-running operations log:
- The target keyspace or request tag.
- The operation type and timing.
- Key config values at startup.

For debugging native BR:
- The `LOG_FILE=/tmp/test.log` pattern can be used
  when running integration tests.

### Profiling

The worker exposes pprof endpoints:
- `/debug/pprof/profile`
- `/debug/pprof/heap`
- `/debug/pprof/symbol`

These are enabled by default in the HTTP server.
Auto-dump decision, heap dump, and DFS upload key generation logic are shared
in `components/memory_profile/src/lib.rs`.

--------------------------------------------------------------------------
## Error Handling and Retry Semantics

The worker distinguishes between:
- Retryable errors (return 503) where clients can retry.
- Permanent errors (return 400/500) for invalid inputs.

Examples:
- Permit timeout -> 503 (retryable).
- Memory limit exceeded -> 503 (retryable).
- Invalid request format -> 400 (not retryable).

Internal errors are logged with context
but generally mapped to 500 for clients.

For schema manager and worker scaler:
- Errors are logged and counted in metrics.
- The next loop attempts recovery.

For native BR:
- Errors transition tasks to `Error` state.
- Clients must explicitly retry by re-submitting restore.

--------------------------------------------------------------------------
## Design Notes by Subsystem

This section documents tricky or non-obvious details
that are easy to miss when reading code.

### Worker runtime separation

- `hyper-server` runtime handles request IO.
- `worker-server` runtime handles heavy compute.
- This is critical because many operations read or write DFS.

If you merge the runtimes:
- A slow DFS call can block request processing.
- Latency spikes propagate to all endpoints.

### TxnChunkManager runtime ownership

- `TxnChunkManager` is created with the worker runtime handle.
- This avoids dropping a Tokio runtime inside an async context.
- If you refactor this, preserve the same ownership model.

### Snapshot construction in remote cop

- Snapshot building uses both memtable data and delta logs.
- The memory guard is held for the entire request.
- If you change this behavior, validate memory
  accounting in `kvengine::SnapAccess`.

### Native BR restore metadata

- Meta file writes are atomic via rename.
- A partial write will not be visible after crash.
- On restart, tasks are marked interrupted to
  avoid silent partial restore completions.

### Schema manager version rollback

- If a new schema file has a lower version,
  the manager clears local files to resync.
- This prevents a mismatch between stores and worker.
- Do not ignore this condition; it signals restore or
  a major process restart.

### Worker scaler cleanup safety

- Cleanup waits for pod warm-up to avoid false positives.
- Query failure counters are used to detect dead pods.
- This avoids leaking StatefulSets when pods disappear
  or API calls repeatedly fail.

### Txn chunk encryption

- Next-generation encryption keys normally come from the current
  `EncryptionMeta` selected through PD and read from DFS; shard metadata is the
  fallback when PD has no encryption-meta file id.
- Only next-generation keyspace-level results are cached per worker and
  keyspace. Legacy per-shard keys are not cached by keyspace, and cache state
  does not leak across worker lifecycles.
- If you change keyspace metadata, consider cache invalidation.

--------------------------------------------------------------------------
## Operational Guidance

### Startup checklist

- Ensure PD endpoints are configured and reachable.
- Ensure DFS credentials are valid.
- Ensure `data_dir` is writable if used.
- For schema manager, ensure `schema_manager.dir` is writable.
- For worker scaler, ensure Kubernetes RBAC allows
  StatefulSet, Service, and PVC operations.

### Scaling guidance

- Use multiple worker instances for high QPS.
- Increase `thread_pool_size_factor` cautiously;
  DFS and compaction may become the bottleneck.
- Monitor memory limiter metrics when scaling.

### Troubleshooting

Common symptoms and causes:
- **Remote cop 503**: memory or permit limits reached.
- **Compaction 503**: memory limit or vector-index throttle.
- **Load data redirect loops**: worker scaler failure
  or stale task id.
- **Schema manager stuck**: store stats API failing,
  schema manager blacklists, or schema store unavailable.
- **Restore conflict**: concurrent restore for same keyspace.

### Cleaning up leaked resources

- Worker scaler cleanup might miss resources if the worker
  is down for too long.
- Use Kubernetes to delete stale StatefulSets and PVCs
  with the `load-data-worker` label.
- Clean schema manager local dirs if you intentionally
  want to reset its state.

--------------------------------------------------------------------------
## Testing and Validation

Backup renewal timing tests use scripted RPC outcomes under a paused clock.
The probe records TTLs without duplicating PD's GC model; worker configuration
and backup/restore behavior are exercised through the cluster harness.
Use targeted tests during iteration:

- Remote coprocessor:
  - See `doc/features/remote_coprocessor.md`.
- Schema manager:
  - Unit tests in `schema_manager.rs`.
- Worker scaler:
  - Unit tests in `worker_scaler.rs`.
- Native BR and restore keyspace:
  - Integration tests under `tests/cloud_engine/`.
  - The random-test harness starts one dedicated `tikv_api_worker` for instant
    backup and DFS-worker runtime control. The random backup workload
    temporarily enables DFS workers through the client helper and owns, stops,
    and rebuilds its regular `BackupWorker` around those requests. Ordinary
    `tikv_workers` continue serving non-BR worker workloads.
- Txn chunk:
  - Unit tests in `txn_chunk.rs`.

When adding new functionality:
- Add tests in the subsystem module when possible.
- Prefer integration tests for end-to-end flows.
- Use `tests/cloud_engine` for cloud-specific behavior.

--------------------------------------------------------------------------
## Quick Module Map (for navigation)

- `lib.rs`
  - process startup, config, background loops.
- `server.rs`
  - HTTP routing and request handling.
- `remote_cop.rs`
  - gRPC remote coprocessor server and delegate flow.
- `worker_limiter.rs`
  - concurrency control primitives.
- `worker_scaler.rs`
  - Kubernetes based load-data worker scaling.
- `load_data.rs`
  - load data HTTP API and task scheduling.
- `native_br.rs`
  - backup/restore handlers and restore state machine.
- `schema_manager.rs`
  - schema sync loop and schema file management.
- `txn_chunk.rs`
  - transaction chunk file creation.
- `local_gc.rs`
  - IA segment GC loop.
- `metrics.rs`
  - Prometheus metrics definitions.

--------------------------------------------------------------------------
## Known Tradeoffs and Future Work

These are inherent design tradeoffs or areas to improve.
They help explain current behavior and limits.

- Remote coprocessor uses full request bodies in memory.
  - It simplifies decoding but increases memory pressure.
- Schema manager uses local disk for schema files.
  - It avoids repeated DFS reads but requires GC and repair.
- Worker scaler uses StatefulSet per task.
  - It simplifies volume layout but increases k8s objects.
- Native BR restore is serialized by keyspace.
  - It avoids conflicts but reduces parallelism.
- Load data uses per-task threads.
  - It simplifies task isolation but can be thread heavy.

--------------------------------------------------------------------------
## Glossary

- **DFS**: Distributed file system abstraction backed by S3.
- **IA**: kvengine IA subsystem (segments and GC used by remote cop prefetch).
- **Schema file**: Compact representation of table schemas
  used by columnar reads.
- **Restore working dir**: Local directory per restore task.
- **Worker scaler**: Controller that spawns load-data workers.
- **Txn chunk**: File fragment of a transaction written to DFS.

--------------------------------------------------------------------------
## Maintainer Notes

When touching this component, keep these principles in mind:
- Avoid drive-by refactors that touch multiple subsystems.
- Keep request handlers thin and push heavy work to runtimes.
- Preserve error mappings (500 vs 503) for client behavior.
- Treat the meta file as authoritative for schema sync.
- Keep maintenance interval waits interruptible via `WorkerLifecycle` closure.

If you need to add new subsystems:
- Create a clear boundary in `server.rs`.
- Add config blocks at the end of `Config`.
- Ensure memory and concurrency limits are considered.
- Add metrics for long-running operations.
