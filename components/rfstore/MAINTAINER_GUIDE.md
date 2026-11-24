# Rfstore Maintainer Guide
This document is for maintainers of the `rfstore` component in this repo.
It focuses on design intent, invariants, and failure behavior.
It intentionally skips routine API details that are easy to read in code.
When you need exact struct fields, read the source under `components/rfstore/src`.

## Quick index
- Scope and mental model
- Project map and reading order
- Invariants and guardrails
- High level architecture
- Threading model and workers
- Batching, fairness, and backpressure
- Message channels and queues
- Store level FSM and metadata
- Peer lifecycle and state
- Internal data structures and caches
- Raft ready pipeline
- Persistence pipeline (rfengine and IO worker)
- Apply pipeline (applier and apply pool)
- Preprocess pipeline (metadata and ordering)
- Kvengine change set pipeline
- Integration points with kvengine and rfengine
- Custom raft log format
- Read path and read index logic
- Write path and proposal lifecycle
- Split, merge, and conf change
- Snapshot creation and restore
- Dependencies and raft log truncation
- Maintenance and background tasks
- Security and encryption
- Recovery, blacklist, and restore flows
- Schema and storage class integration
- GC and file lifecycle
- PD interaction and statistics
- Errors, drops, and backpressure
- Stale peer handling and membership safety
- Configuration knobs with rationale
- Metrics and slow log signals
- Detailed event sequences
- Debugging playbook
- Tests and references

## Scope and mental model
rfstore is the Raft layer for the cloud engine stack.
It owns Raft groups, proposes commands, and applies committed logs.
It uses `rfengine` for raft log and state persistence.
It uses `kvengine` for user data and shard metadata.
Each rfstore region maps to exactly one kvengine shard.
Each region is replicated by a Raft group of peers.
A `Peer` is the local replica of a region in this store.
A `PeerFsm` wraps a `Peer` plus ticker and message handling.
The store has one `RaftBatchSystem` which wires workers and routers.
All messages flow through typed channels (`StoreMsg`, `PeerMsg`, `ApplyMsg`).
The core execution pipeline is propose -> replicate -> persist -> apply -> post apply.

Key terms used in this guide.
- Region: Raft group metadata, key range, and epoch.
- Shard: kvengine storage unit for a region key range.
- Peer: local replica of a region.
- Peer storage: `PeerStorage` implements `raft::Storage` for a peer.
- Raft log: entries stored in rfengine and replicated by raft-rs.
- Apply: applying committed entries to kvengine state machine.
- Preprocess: rfstore only step that updates metadata before apply.
- Change set: kvengine meta change (flush, compaction, ingest, etc).
- Snapshot: a `kvenginepb::ChangeSet` embedded in raft snapshot data.
- Dependents: parent and child region relationships used to gate truncation.
- Lease: leader lease used for local reads.
- Read index: raft safe read mechanism used for linearizable reads.

Design principles that show up repeatedly in code.
- Keep Raft state persistence on the raft thread, but IO in a separate worker.
- Separate preprocessing from apply to keep metadata consistent under lag.
- Avoid blocking the raft loop with expensive tasks (use background workers).
- Make state transitions explicit and monotonic (apply index, preprocessed index).
- Prefer eventual cleanup over synchronous teardown (dependents and delayed destroy).

## Project map and reading order
Start here if you are new to the code.
- `components/rfstore/src/store/store_fsm.rs` for system wiring and store level FSM.
- `components/rfstore/src/store/peer_worker.rs` for raft worker loops and batching.
- `components/rfstore/src/store/peer_fsm.rs` for peer message handling and proposals.
- `components/rfstore/src/store/peer.rs` for core peer logic and raft ready handling.
- `components/rfstore/src/store/peer_storage.rs` for raft storage and snapshot handling.
- `components/rfstore/src/store/apply.rs` for apply state machine (applier logic).
- `components/rfstore/src/store/read.rs` for local read path and lease checks.
- `components/rfstore/src/store/read_queue.rs` for read index queueing and retries.
- `components/rfstore/src/store/msg.rs` for message types and callbacks.
- `components/rfstore/src/store/rlog/mod.rs` for custom raft log encoding.
- `components/rfstore/src/store/util.rs` for shared helpers and epoch checks.
- `components/rfstore/src/store/worker/pd.rs` for PD worker and heartbeats.
- `components/rfstore/src/store/worker/gc.rs` for local file GC.
- `components/rfstore/src/store/worker/schema.rs` for schema and storage class tasks.
- `components/rfstore/src/store/bootstrap.rs` for bootstrap and initial change set.
- `components/rfstore/src/store/recover.rs` for offline recovery flows and blacklist.
- `components/rfstore/src/store/config.rs` for configuration and defaults.
- `components/rfstore/src/router.rs` and `components/rfstore/src/store/transport.rs` for routing.

Related docs that provide feature level context.
- `doc/features/rfstore.md` for a concise runtime flow overview.
- `doc/features/txn_file.md` for transaction file handling details.
- `components/rfengine/README.md` for raft log persistence details.
- `components/kvengine/README.md` for shard behavior and change sets.

## Invariants and guardrails
These invariants are enforced across rfstore and should not be violated.
They explain many design choices in the code.

Raft state invariants.
- `applied_index` and `applied_index_term` are monotonic per peer.
- `RaftState::last_preprocessed_index` is monotonic per peer.
- `RaftState::last_index` is monotonic unless a snapshot is restored.
- `RaftTruncatedState` only moves forward unless in restore flows.

Metadata invariants.
- `RegionEpoch` must never move backward.
- `preprocessed_region` is always at least as new as `region`.
- `ShardMeta::seq` strictly increases with change sets.
- Change sets for a shard must be applied in sequence order.

Safety invariants.
- A snapshot cannot be applied while another region depends on the peer.
- A peer cannot be destroyed while another region depends on it.
- A split or merge proposal is rejected if metadata is known to be stale.
- Local reads require the leader lease to be valid.
- A peer re-syncs max ts from PD when it becomes leader and after commit merge.
  Async-commit and 1PC prewrites are rejected until the sync finishes.

Progress invariants.
- Persisted ready numbers must be applied before apply resumes.
- Read index responses are ordered by proposal time in the read queue.
- Pending apply results must be handled in order.

Guardrails in code.
- `check_region_epoch` and `check_peer_id` guard request validity.
- `cmd_epoch_checker` rejects proposals when metadata is stale.
- `paused_apply_queue` delays apply if a change set is pending.
- `dependents_is_empty_or_only_self` gates snapshot apply and destroy.

## High level architecture
rfstore sits between the network layer and kvengine.
It runs several worker threads and communicates through internal channels.
It also integrates with PD for heartbeats, splits, and stats.

High level flow.
Client request -> Router -> Raft worker -> Raft log persistence -> Apply worker -> kvengine

Key components in one diagram.
```ascii
+-----------------------+         +--------------------+
|   network / service   |         |        PD          |
|   (cloud_server etc)  |         | heartbeats, splits |
+-----------+-----------+         +---------+----------+
            |                               ^
            v                               |
     +------+-------------------------------+------+
     |                rfstore                     |
     | +-----------+   +-----------+   +--------+ |
     | | RaftWorker|   | ApplyWork |   | IoWork | |
     | | (peer FSM)|   |  (apply)  |   | persist| |
     | +-----------+   +-----------+   +--------+ |
     |    ^  ^  ^           ^                |    |
     |    |  |  |           |                v    |
     | StoreMsg PeerMsg   ApplyMsg        rfengine |
     |    |  |  |                                |
     +----+--+--+--------------------------------+
              |
              v
           kvengine
```

## Threading model and workers
rfstore is intentionally multi threaded to keep Raft loops responsive.
Each worker is single purpose and communicates through channels.

Raft worker threads.
- One main Raft worker (`RaftWorker`) runs the main loop.
- Optional auxiliary Raft workers (`RaftAuxWorker`) offload inbox processing.
- Aux workers are enabled dynamically based on `main_worker_max_util` and `aux_worker_max_util`.
- Before delegating an inbox, the main worker submits any pending Ready-only notifications. WAL writes, deferred releases, and ordering barriers keep the inboxes on the main worker for that round.
- The main worker syncs with aux workers each loop to avoid races.
- Raft workers handle `PeerMsg` and `StoreMsg`, then call `Peer::handle_raft_ready`.
- Raft workers own the `RaftContext` and `StoreContext` lifetimes.

Apply pool threads.
- Apply runs on an async apply pool (`yatp_pool::FuturePool`) created by `RaftBatchSystem`.
- Each region has a small apply queue (`ApplyTaskState`) and an `is_running` flag.
- Raft workers enqueue `ApplyMsg` batches into the per-region queue.
- A per-region `ApplyFuture` is spawned on demand and drains queued tasks.
- `ApplyFuture` yields (reschedules) after a small time slice to improve fairness.
- Apply pool size is configured via `Config::apply_batch_system.pool_size` and can be scaled online.

IO worker thread.
- `IoWorker` persists raft write batches to rfengine.
- It also sends raft messages after persistence and notifies `PeerMsg::Persisted`.
- IO writes are batched to reduce write amplification.

PD worker thread.
- `PdRunner` handles store and region heartbeats, split scheduling, and stats.
- It is wired by `RaftBatchSystem::spawn` and receives `PdTask` from store and peers.

GC worker thread.
- `GcRunner` periodically removes unused local files.
- It also runs IA GC when IA is enabled in kvengine.

Schema worker thread.
- `SchemaRunner` checks schema files and storage class metadata.
- It can request region splits or storage class updates.
- Storage-class transition completion is normally event driven: after apply
  finishes the storage-class change set, the apply side notifies
  `SchemaRunner`; proposal callback errors also notify the runner so false
  inflight entries are removed. The runner's timer is only a low-frequency
  stuck-transition guard.

Split-check worker thread.
- CPU-range fallback uses a dedicated single-thread worker so synchronous SST
  metadata and index reads cannot occupy the shared background pool.
- The scheduler admits at most one task per Store. A busy worker drops new
  best-effort fallback attempts instead of queuing them.
- A task resolves the current active kvengine Shard by Region ID and version
  when it starts, so queued work does not retain or inspect a replaced Shard.

Rationale for this layout.
- Raft loops must stay fast and are isolated from IO and heavy background work.
- Apply is CPU heavy and is parallelized across multiple threads.
- IO batching improves throughput and reduces sync overhead.
- Cold peers avoid regular Raft ticks and use segmented low-frequency scheduling.

Peer ownership and cold criteria.
- All peers remain in the main worker's Store peer map. Main and auxiliary
  workers process inboxes for every state; auxiliary work is synchronized
  before Store messages. State transitions change tick scheduling without
  transferring inbox ownership to another long-lived worker.
- Store handlers that wake peers outside `PeerInbox` must also update regular
  tick registration. Cold sweeps reconcile stale registrations when a peer is
  already `Regular` or `TempRegular`, so progress obligations retain ticks.
- `cold_region.policy` controls role eligibility only: `disabled` permits no
  peer, `enable-follower` permits followers, and `enabled` permits both leaders
  and followers.
- `ColdPeerState` has three runtime-only states: `Regular` runs normal ticks,
  `TempRegular` retains scheduling while safety or progress work drains, and
  `Cold` skips regular Raft ticks. Eligibility requires an initialized,
  persisted full-keyspace or multi-keyspace shard with no data or an old
  `max_ts` and no outstanding progress. Partial single-keyspace shards stay
  active even when empty so restore and ingest can use pre-split ranges. The
  unsplit bootstrap full-range shard also stays active until it is split.
- `TempRegular` suppresses timeout-driven campaigns. A leader continues normal
  Raft ticks only while active replication or other progress requires them.
- Peers with a pending merge, `PreCandidate`, and `Candidate` peers are always
  `Regular`. Merge recovery retains timeout-driven elections after leader loss;
  explicit cold recovery campaigns retain normal election retries.
- Cold peers use a 4096-segment low-frequency ticker. Cold leaders report to PD
  on the nominal five-minute sweep and send standard Raft heartbeats on a
  distributed nominal thirty-minute cadence driven by completed sweep count.
  Cold followers use the same sweep for stale-peer checks and for leader
  discovery when the leader is unknown or its Store is confirmed down by PD.
- A leader whose Region epoch changes retains one runtime-only PD heartbeat
  retry. Newly split children on the parent leader's Store do the same. The
  retry is cleared by a scheduled heartbeat or consumed before entering `Cold`.
- Foreground reads recover leadership on demand. Probe and read-index timeouts
  can start one campaign for a promotable voter; learners never campaign.
- Startup waits out any pre-restart leader lease. An eligible peer can then
  enter `Cold` immediately and satisfies startup-batch connectivity without a
  leader connection.
- Detailed behavior and invariants are documented in
  `doc/features/cold-region-on-demand-raft.md`.

## Batching, fairness, and backpressure
rfstore batches work to balance throughput and latency.

Batching in the raft worker.
- `RaftWorker::receive_msgs` coalesces peer messages into batches.
- `raft_worker_max_batch_size` caps batch size by estimated message bytes.
- `MAX_BATCH_COUNT` caps batch size by message count.
- Inbox processing is per peer to preserve ordering.

Tick segmentation.
- Peer ticks are segmented by region id hash.
- Base tick delivery is spread over multiple loops. The initial PD heartbeat,
  maintenance, and long-check schedules are additionally placed at a stable
  region-id-hashed offset across their own intervals; interval changes
  recompute the offset without postponing an existing earlier deadline, while
  subsequent runs retain the regular cadence.
- Large stores can enable deterministic startup batching based on a stable hash
  of `region_id`, then `mod startup_batch_count` (derived as
  `ceil(local_peer_count / startup_peer_per_batch)`).
- Startup batching only delays periodic tick activation for loaded peers.
- Loaded peers are still registered immediately, so incoming Raft messages can
  step them before their startup batch is activated.
- A startup batch only begins its connectivity wait timeout after every peer in
  the batch has consumed `PeerMsg::Start` and initialized its ticker.
- An initialized `Cold` peer immediately satisfies the batch connectivity
  condition because it intentionally has no leader connection; its passive
  recovery is delegated to the cold ticker.
- Once the wait begins, the batch can advance after all peers connect, once the
  connected peer ratio reaches `startup_batch_connected_threshold_percent`, or
  when the wait timeout expires.

Apply batching.
- Apply work is queued per region as `ApplyTask` items (each holds a batch of `ApplyMsg`).
- At most one `ApplyFuture` per region runs at a time and drains the per-region queue.
- `ApplyFuture` uses explicit yielding to avoid a single region monopolizing apply threads.

IO batching.
- `IoWorker` merges multiple persistence units into one persist call.
- This reduces fsync frequency and write amplification.
- With `io_worker_keyspace_fairness`, `persist_states` splits eligible work
  into per-peer `PersistUnit`s. For throughput fairness, the IO worker selects
  the keyspace with the smallest accumulated scheduling charge, then charges
  the full estimated encoded byte size, subject to a 4 KiB minimum. Rejoining
  keyspaces have at most 1 MiB of scheduling credit; both values are fixed
  internal policy constants.
- FIFO order is retained within each keyspace and for a peer whose keyspace
  changes. The IO consumer tracks ownership only for pending peer units and
  turns a changed attribution into a global barrier while older units remain.
  Selection retires this tracking; the selected batch finishes before more
  input is received, so drained peers need no ownership history.
- With fairness enabled, the IO worker persists the current batch when the
  next selected unit would exceed the size target. An oversized unit persists
  alone, with its full scheduling charge.
- Live write eligibility is operation-bound: `PersistBatch` encapsulates
  writes and completion work. Generic mutable access records a sticky barrier;
  only audited entry, Raft-state, and Ready-continuation methods retain
  eligibility. `pre_propose` forwards the ordinary inline MVCC permission
  from RaftKv into the replicated entry context before encryption and marks
  plain single-peer memtable switches independently of the fairness setting.
  With fairness enabled, ordinary L0 flushes and size-triggered row rewrites
  require a marked PRE_PROCESS log and local recovery checks at append and
  commit. Only the audited peer and index can pass the final stored-header
  check, and its manifest follows that same peer stream. Other metadata
  proposals retain their Store fence.
  Append, committed-entry, and stored-header checks reject missing/unknown
  permission. Overwrite, truncation, and batch merging cannot clear a veto.
  Split, merge, snapshots, dependency removal, and unknown ownership remain
  barriers. Predecessors may co-batch with a barrier; successors cannot pass it.
- Pending lookahead counts expanded units, not just channel envelopes. Stop
  draining an envelope snapshot when the pending threshold has been reached.
- See the [Raft IO fairness contract](../../doc/features/raft-io-keyspace-fairness.md)
  for scheduling guarantees and metrics.

Backpressure points.
- Peer and store channels are bounded by `channel_capacity` or worker specific limits.
- `DiscardReason::Full` is returned when channels are saturated.
- The main `RaftRouter` -> raft worker peer queue uses a loose message-count
  bound for `PeerMsg::RaftMessage` only, configured from
  `notify_capacity`. Non-raft peer messages bypass this limiter with
  `force_send`, so they are not rejected by raft-message backlog pressure.
- Raft worker logs slow loops to surface persistent overload.

Fairness tradeoffs.
- Larger batches increase throughput but can increase tail latency.
- Cold peers are excluded from regular tick batches.

## Message channels and queues
rfstore uses typed channels to keep responsibilities clear.

`RaftRouter` contains two senders.
- A store sender for `StoreMsg`.
- A peer sender for `(region_id, PeerMsg)`.
- The peer sender applies the loose count cap only to `PeerMsg::RaftMessage`.
  When the loose cap is reached, additional raft messages may be dropped at
  enqueue time while internal progress messages still flow through `force_send`.

Store messages (`StoreMsg`).
- Tick scheduling for store level periodic tasks.
- Store start and shutdown coordination.
- Incoming raft messages that need peer creation or validation.
- Engine change set notifications from kvengine.
- Region queries for PD or higher layers.
- Apply result forwarding to store FSM.

Peer messages (`PeerMsg`).
- Raft messages from transport (`RaftMessage`).
- Proposals from clients (`RaftCommand`).
- Peer ticks and lifecycle events.
- Apply results and post apply signals.
- Change set preparation results and snapshot events.

Apply messages (`ApplyMsg`).
- Apply committed raft entries (`Apply`).
- Registration when a peer is created or recreated.
- Change set prepare and apply tasks.
- Merge preparation and commit resume tasks.
- Transaction file preparation and resume tasks.
- Maintenance and unsafe destroy requests.

Why three tiers of messages.
- Store level messages gate peer creation and global tasks.
- Peer level messages preserve per region ordering and isolation.
- Apply level messages keep heavy apply work off the raft loop.

## Store level FSM and metadata
The store level FSM (`StoreFsm`) coordinates peers and store tasks.
It is created by `RaftBatchSystem::new` and driven by the main Raft worker.

Store initialization.
- `RaftBatchSystem::spawn` wires workers, PD scheduler, and transports.
- It loads existing peers by scanning rfengine region states.
- Tombstone peers are cleared on restart to avoid resurrecting stale peers.

`StoreMeta` is the shared metadata cache.
- `RegionMap` indexes regions by id and by end key.
- `readers` is a concurrent map of `ReadDelegate` for local reads.
- `pending_msgs` keeps early vote or append messages for newly split regions.
- `black_list` optionally filters regions, keyspaces, or tables.

`RegionMap` tradeoffs.
- End key BTree allows fast range scans for sync region queries.
- Overlap checks remove older entries when a new region arrives.
- Epoch comparison prevents overwriting newer regions with stale metadata.

Store level ticks.
- `STORE_TICK_PD_HEARTBEAT` drives store stats to PD.
- `STORE_TICK_UPDATE_SAFE_TS` updates safe ts via PD.
- `STORE_TICK_LOCAL_FILE_GC` triggers local file GC.

Store message handling highlights.
- `on_raft_message` validates store id and epoch, and respects blacklist.
- `on_apply_result` drains pending apply results and updates store metadata.
- `on_prepare_merge_request` re proposes merge commands after apply.
- `on_destroy_peer` enforces dependent checks before destruction.

Design rationale.
- Store FSM owns region maps to avoid per peer scans.
- Apply results are handled at store scope because they update global maps.
- Blacklist is enforced early to avoid creating peers that should stay isolated.

## Peer lifecycle and state
Peers can be created locally or by incoming raft messages.

Creation paths.
- `PeerFsm::create` is used for bootstrap, split, and merge creation.
- `PeerFsm::replicate` is used for peers created by raft messages.
- `RaftBatchSystem::load_peers` restores peers from rfengine state.

Key state objects inside a peer.
- `PeerStorage` implements `raft::Storage` and owns raft state.
- `RaftState` stores term, vote, commit, last index, and last preprocessed index.
- `RaftApplyState` stores applied index and applied index term.
- `SnapState` tracks snapshot application state (`Relax`, `Applying`, `ApplyAborted`).
- `pending_merge_state` and `want_rollback_merge_peers` track merge progress.
- `preprocessed_region` tracks metadata that has been preprocessed but not yet applied.
- `ApplyTaskState` queues pending apply tasks for the region and tracks whether an `ApplyFuture` is running.

Why `preprocessed_region` exists.
- Apply is async and can lag behind the raft loop.
- Preprocess must update metadata for split and merge validation immediately.
- Using `preprocessed_region` keeps epoch decisions consistent before apply catches up.

Peer destruction path.
- Peers can be destroyed by apply results or stale messages.
- Destruction is delayed if dependents exist or snapshot is applying.
- The store FSM enforces these gates to avoid unsafe log truncation.

## Internal data structures and caches
rfstore maintains several per peer caches for performance.
These caches also affect correctness in subtle ways.

Proposal queues.
- `ProposalQueue` tracks pending proposals with term and index ordering.
- It is used to match committed entries back to callbacks.
- Stale proposals are rejected when terms move forward.

Pending command queue in apply.
- `PendingCmdQueue` mirrors proposals on the apply side.
- Conf change callbacks are tracked separately from normal ones.
- This separation prevents losing a conf change when leadership flips.

Read index queue.
- `ReadIndexQueue` stores `ReadIndexRequest` objects.
- Each request has a UUID context and a propose timestamp.
- For followers, a map tracks UUID to queue offsets.

Lock cache.
- The applier keeps a lock cache for MVCC lock records.
- It avoids repeated reads from kvengine when applying commits.
- The cache is shrunk on maintenance ticks to control memory usage.

Memtable state.
- `MemTableState` tracks writable memtable size and flush thresholds.
- The applier updates it after each write batch.
- Leaders propose a `SwitchMemTable` custom log when needed.

Bucket statistics.
- Bucket metadata and stats are tracked per peer.
- They are updated on apply and reported to PD by the leader.

Per-peer memory.
- A store can host tens of thousands of small keyspaces, one peer each, so
  per-peer fixed cost and retained capacity dominate process memory.
- Per-peer buffers and queues must not keep their high-water capacity: reused
  encryption/decryption buffers are dropped after large entries, rarely used
  change-set maps are freed once empty, and idle raft-rs inflight buffers are
  freed on maintenance ticks. While regular ticks are suspended, the segmented
  Cold sweep trims idle inflights, crypt scratch and empty queues about once
  an hour per replica. Apply trims in message order and shrinks the lock cache
  around live locks. Busy buffers remain eligible on subsequent sweeps.
- Rarely set large fields are boxed to keep `PeerFsm` within its allocation
  size class.
- `tests/cloud_engine/small_keyspace_memory.rs` measures per-peer cost and
  retained capacity after a write burst.

## Raft ready pipeline
`Peer::handle_raft_ready` is the core raft loop entry point.
It is called from the raft worker after processing peer inbox messages.

Ready handling flow.
- Skip if the peer is pending removal or applying snapshot.
- Skip if no ready is available.
- If a snapshot is pending and dependents exist, defer handling.
- Update reported leader id and notify coprocessor host if changed.
- Get `Ready` from raft-rs and collect `ReadyStats` for logging.
- On leader, build and send raft messages for `ready.messages`.
- Apply read states from `ready.read_states` to serve pending reads.
- Preprocess committed entries and build apply messages.
- Hand off raft entries and snapshot to `PeerStorage::handle_raft_ready`.
- Collect persist messages and build `PersistReady` for IO worker.
- Advance raft append asynchronously and update per ready bookkeeping.

Why snapshots are gated.
- Applying a snapshot clears metadata and truncates logs.
- If dependents exist, they might still need the parent log for recovery.
- The guard avoids destroying data needed by child peers.

## Persistence pipeline (rfengine and IO worker)
Persistence is split between the raft loop and the IO worker.

In raft thread persistence.
- `RaftContext` collects a controlled `PersistBatch`. A no-log metadata write
  is conservative unless it uses a specific audited operation; valid routing
  ownership never grants permission by itself.
- `persist_states` transfers writes, Readies, trackers, dependency work, and
  policy together, applies the writes to rfengine, and submits opaque validated
  units. Only the IO builder constructs independently schedulable units.
- Cross-peer atomic state changes remain one barrier unit. Export-state writes
  use the same conservative envelope so fairness cannot reorder them past the
  metadata or log truncation they accompany.

IO worker flow.
- `IoWorker` receives persistence units and merges selected write batches.
- The default path is FIFO. The optional keyspace-fair path uses byte-based
  accumulated scheduling charges; idle keyspaces rejoin with bounded credit
  while oversized units retain their full debt.
- It persists a combined batch via `rfengine::RfEngine::persist`.
- It sends raft messages after persistence to avoid sending unpersisted logs.
- It returns `PeerMsg::Persisted` to the raft worker for each ready.
- It sleeps to enforce `io_worker_min_write_duration` to reduce write amplification.

Why persistence is split.
- Raft loop must not block on IO to maintain responsiveness.
- IO batching improves throughput and reduces sync overhead.
- The `Persisted` callback synchronizes raft state transitions.

Per-Region Raft-log backup export ([implementation](src/store/raft_log_backup/mod.rs)).
- Export stays asynchronous to normal Raft processing. Assign snapshot positions
  before encoding progress commands so their coverage matches the returned metadata.
  Propose only after upload succeeds, since committed coverage permits log GC.
- The [backup policy](src/store/raft_log_backup/policy.rs) reads TiKV's shared
  keyspace config. Export requires a complete single-keyspace shard range and
  a positive interval from a synced provider. Backup requests reconsider
  eligibility without policy-driven peer wakeups.
- The export worker estimates the store-wide backlog of eligible local
  leaders every five seconds. RegionInfoAccessor supplies the approximate
  leader list, and rfengine's in-memory log sample also estimates offloaded
  entries without reading log files.
- Policy changes preserve published progress. A newer initial snapshot can
  bridge a gap left by log GC. A Region version change requires a new initial
  snapshot.
  The provider retains its last synced config until it receives a fresh full
  list from PD.
- Export prepares each Region from one rfengine peer read view. A split can
  update both the old version's Raft state and the shard version in one batch,
  and a metadata rewrite can fold the diffs into the base and clear their keys.
  The subsequent log read can still encounter concurrent log GC.
- Checksum zero-allocation permits allocations whose total size is fixed at
  compile time. If checksum processing requires input-dependent allocations
  before production, replace application checksums with objstorage file-level
  checksums. Future agents must not treat application checksums as a production
  requirement.
  Block references carry checksums of their compressed bytes so range reads can
  verify integrity before decompression, without reading the entire segment or
  reserializing entries. The envelope and its snapshots have no application
  checksum. DFS object addressing is the sole source of segment identity;
  serialized envelopes must not introduce a competing identity check.
  Segment cluster/store IDs are debug provenance reserved for future use;
  readers must not validate them.
- Publication owns initial-snapshot selection and generation. A forced refresh
  gives idle Regions a new segment meta ID even at the same data sequence.
  Every new snapshot republishes its complete tail from the
  local Raft log. Each read uses `raft-log-export-region-size-limit` as a
  soft byte limit, including the entry that crosses it. A partial read is
  discarded. If a newer snapshot shortens the range, export retries from
  `data_sequence` once. An incomplete tail fails only that Region.
  The snapshot's segment meta ID is a lower bound for replay: subsequent
  exports allocate their meta IDs after capturing the snapshot reference.
  Snapshot restore and Peer destruction proceed independently of export.
  An initial snapshot covers all preceding Raft history. The effective replay
  boundary includes the snapshot index even when the logical export boundary
  stays the same. GC beyond effective coverage triggers a fresh initial snapshot.
  Snapshot telemetry counts actual export constructions with one exclusive cause;
  required initial snapshots take precedence over requested refresh. Version
  changes invalidate the previous initial snapshot; metadata recovery and
  snapshot replacement retain the coverage carried by their metadata image.
- Entry blocks evolve independently of publication metadata and writer
  provenance. Published archives share the two-class layout of independently
  compressed blocks. Replay uses the byte range and Raft index range in each
  block reference, independent of metadata order.
- Typed DFS writes let archive files inherit the backend's upload checksum and
  storage class policies. Data files precede segment metadata, including
  snapshot-only publications.
  Snapshot references become visible only after segment publication. They use a
  segment ID and zero-based entry ordinal, independently of Region identity or
  the snapshot's Raft index. The worker waits for the progress commands to
  apply before accepting the next flush or estimating the backlog again.
- Every proposed export state is complete and independently recoverable from
  already published objects. Once the objects are published, the worker submits
  the progress command through the normal Raft proposal path even if the backup
  policy changed. All replicas process committed commands independently of local
  backup policy.
- A progress command immediately after known coverage certifies its own index
  as a replay no-op. `exported_index` remains the capture boundary and
  `nop_after_index` records the archive boundary. Equal indexes indicate an
  empty no-op suffix. Ordinary idle captures reuse this coverage. Raft log GC
  retains the no-op suffix so the next publication can archive it with later
  entries and keep the replay range contiguous.
- Only a successful publication CAS advances the backup revision. Keep ingest
  independent of backup progress so mixed-version replicas agree before export
  is enabled. Enable publication only after all replicas understand the command.
  CAS checks the captured epoch and revision. A missed CAS leaves the uploaded
  archive usable for an ordinary capture. Forced refresh also needs the new
  snapshot installed for future exports, so a miss leaves the range for retry.
- An incremental export crossing any ingest rebuilds the snapshot from the same
  metadata view, even at an unchanged data sequence. This covers accepted ingests
  (including subsequent compaction) without reproducing admission decisions.
  The snapshot's metadata sequence deduplicates those changes during replay.
  Ordinary writes above the data sequence still need the full tail. A capture
  preceding a concurrent ingest can install safely because its GC fence stays
  below the ingest. Backup snapshots omit publication state.
- The periodic backup caller owns the backup read boundary. The backup request
  coordinator completes ordinary leader snapshot reads after timestamp
  preparation and submits the successful Peer IDs and Region versions directly
  to the export worker in one batch. Each result must cover its snapshot's
  applied index because apply can run ahead of rfengine's read view.
  The worker uses asynchronous role updates
  to skip stale leaders and checks the durable shard range against backup policy.
- Offline replay treats export-state commands as no-ops, preserving their
  indexes and terms.
- Dependencies comprise both incremental entry references and the initial
  snapshot's files, retaining their original cluster identity. External services
  own object retention and GC; export never archives or collects those objects.
  Replay reuses flush SSTs and retains compaction inputs. Repeated chunk
  references advance their last-use index.
  Estimate bytes from archived file metadata and uncompressed Raft payloads
  so source GC cannot shrink the reported size. Count a file once per Region
  since snapshot refresh, including when the tail repeats a snapshot SST.
  A flush preserves the archived writes, so this estimate includes both.
  When a custom log or a ChangeSet gains a file reference, update
  `CustomRaftLog::referenced_files` and check whether the exporter's replay
  filter should retain it.

## Apply pipeline (applier and apply pool)
Apply is the state machine execution path for committed entries.
It runs on an async apply pool to avoid blocking the raft loop.

Apply execution model.
- Raft workers build `ApplyMsg` batches per region and enqueue them to `ApplyTaskState`.
- A region spawns at most one `ApplyFuture` at a time; the future drains the queued tasks.
- Each apply pool thread owns a thread-local `ApplyContext` used by futures running on that thread.
- `ApplyFuture` may reschedule/yield after a short time slice when more tasks remain.
- Apply latencies are recorded via per-thread local histograms and periodically flushed.

Apply message types (non exhaustive).
- `Apply` holds committed raft entries and proposals.
- `Registration` reinitializes an applier for a peer.
- `PrepareChangeSet` and `ApplyChangeSet` handle kvengine change sets.
- `PrepareMerge` and `PrepareCommitMerge` handle merge sequencing.
- `ResumeCommitMerge` resumes apply after background preparation completes.
- `PrepareTxnFile` and `ResumeTxnFile` handle transaction file flows.
- `Maintenance` triggers lock cache shrink and memtable switching logic.
- `UnsafeDestroy` initiates peer destruction from apply side.

Apply result propagation.
- `Applier::finish_for` builds `MsgApplyResult` with exec results.
- Exec results include split, merge, conf change, and destroy operations.
- Results are sent back to the raft worker via `PeerMsg::ApplyResult`.
- The store FSM consumes results to update global region metadata.

Callback management.
- `PendingCmdQueue` keeps callbacks ordered by index and term.
- Conf change callbacks are separated from normal callbacks.
- Stale callbacks are notified when terms advance or roles change.
- CDC apply-response fence: each committed-entry pass snapshots the CDC
  observing bit once at pass entry. When the snapshot is active, matched
  applied callbacks are retained in applied-entry order, the accumulated
  observer batches are flushed once at the common tail of the pass, the
  retained callbacks are invoked immediately after the flush returns, and
  `finish_for` runs after all callback invocations. This preserves
  `MultiBatch enqueue -> applied response -> commit ts allocation` so CDC
  resolved-ts cannot advance past a lock it has not seen. When the
  snapshot is inactive, matched callbacks are invoked immediately inside
  the entry handler. The tradeoff is deliberate: every matched callback
  variant in an active pass, not only prewrite-class successes, waits for
  the terminal flush, while inactive-pass callbacks, stale callbacks, and
  callbacks outside the committed-entry loop keep their immediate paths.
  The snapshot must not be replaced by per-entry checks: individual
  observe-handle changes and whole-applier registration replacements are
  serialized with apply messages and cannot occur mid-pass, but the
  installed handle's shared atomic observing bit can stop concurrently,
  and a single snapshot prevents mixed callback policy and matched
  callback reordering within one pass.

## Preprocess pipeline (metadata and ordering)
Preprocess is a rfstore specific step performed on the raft thread.
It exists to update metadata and schedule apply tasks before apply executes.

When preprocess is triggered.
- Entries with `ProposalContext::PRE_PROCESS` are preprocessed.
- The flag is set for split, merge, and kvengine change set proposals.
- Custom logs for engine meta and txn file refs also use this path.

Preprocess data structures.
- `PreprocessRef` borrows a peer but only exposes metadata and raft state.
- `PreprocessContext` carries rfengine write batch plus an explicit
  `PreprocessScene` describing whether the caller is online raftstore,
  backup-side restore preprocessing, or merged-engine replay.
- `preprocessed_region` holds metadata after preprocess but before apply.
- `preprocessed_index` prevents reprocessing already preprocessed entries.

Preprocess responsibilities.
- Update `ShardMeta` with change sets before they are applied.
- Persist updated raft state and engine meta into rfengine write batch.
- Schedule apply messages (`ApplyMsg`) for async apply threads.
- Validate split and merge conditions that depend on up to date metadata.
- Enforce scene-specific safety policy for engine-meta logs. In particular,
  the `Restore` scene rejects `restore_shard` before any meta or
  raft-state writes because `restore_shard` is not transactional and has no
  timestamp, so backup-side preprocessing cannot decide whether it belongs before or
  after a later `truncate_ts` boundary.

Why preprocess is separate from apply.
- Apply is async and can lag behind the raft loop.
- Merge and split checks need up to date metadata immediately.
- Preprocess provides a deterministic ordering point for metadata updates.

Failure handling in preprocess.
- Errors are recorded per (term, index) in `PreprocessErrors`.
- When apply callbacks are resolved, preprocess errors are surfaced to clients.
- This preserves correctness without aborting the whole apply pipeline.

## Kvengine change set pipeline
Change sets represent kvengine metadata updates (flush, compaction, ingest, etc).
They are generated by kvengine and replicated via raft to all peers.

Where change sets originate.
- `MetaChangeListener::on_change_set` sends `StoreMsg::GenerateEngineChangeSet`.
- The store FSM forwards it to the target peer for proposal.
- The peer wraps the change set in a custom raft log.

Preprocess for change sets.
- Preprocess validates shard version against `ShardMeta`.
- Duplicated change sets are detected and skipped.
- Ingest change sets check overlap (unless legacy ingest).
- `kvengine::Engine::meta_committed` is invoked for bookkeeping.

Legacy SST conversion consumes caller-supplied metadata and records. Validation
failures must return through the proposal callback before a change set is
proposed: the process panic hook terminates the node even for a worker-thread
panic. See [`ingest.rs`](src/store/ingest.rs) for the conversion boundary.

Meta persistence strategy.
- Full metadata is stored under `KV_ENGINE_META_KEY` in rfengine.
- Diffs are stored under `KV_ENGINE_META_DIFF_KEY` when enabled.
- Snapshot diffs are stored under `KV_ENGINE_META_SNAP_DIFF_KEY`.
- Diffs are merged on load to reconstruct full `ShardMeta`.
- When diffs grow beyond a threshold, metadata is rewritten fully.

Prepare and apply phases.
- `ApplyMsg::PrepareChangeSet` calls `engine.prepare_change_set` in a background thread.
- The result returns to the raft worker as `PeerMsg::PrepareChangeSetResult`.
- `ApplyMsg::ApplyChangeSet` applies prepared change sets in order.

Ordering and pausing.
- `scheduled_change_sets` records change set sequences.
- `prepared_change_sets` stores prepared results by sequence.
- `paused_apply_queue` delays apply when a change set must be applied first.
- This avoids applying raft logs that depend on a change set not yet applied.

Special cases.
- Snapshot change sets reset apply state from snapshot metadata.
- Restore shard change sets bump region version to avoid stale change sets.
- Storage class updates may require reloading existing files.

## Integration points with kvengine and rfengine
rfstore sits between kvengine and rfengine and must honor both contracts.

kvengine integration points.
- Apply path writes MVCC data via kvengine write batches.
- Change sets are prepared and applied by kvengine.
- Shard metadata is stored in rfengine but interpreted by kvengine.
- Memtable switching is triggered from apply and executed in kvengine.
- Storage class updates reload files in kvengine.

rfengine integration points.
- Raft logs and state are persisted to rfengine via write batches.
- Engine meta and meta diffs are stored as state keys in rfengine.
- Dependents are tracked in rfengine and used to gate truncation.
- Peer state is stored with epoch derived keys.

Why meta lives in rfengine.
- Raft metadata must be durable with raft logs to ensure consistency.
- kvengine snapshots use rfengine metadata for recovery coordination.

## Custom raft log format
Custom raft logs encode user data operations efficiently.
They avoid extra lookups and minimize apply overhead.
The physical header is `type(1) | reserved(1) | entries`; the apply decoder does
not validate or negotiate the reserved byte. Independent-peer persistence
eligibility accepts only the known zero header shape; its permission lives in
`Entry.context`. Rolling-upgrade safety still relies on the feature gate
preventing new type bytes before every apply node understands them.
Type ids are append only once assigned. In particular, type id `11` is
reserved because older builds used it for `TYPE_TRIGGER_MAJOR_COMPACTION`.

`CustomRaftLogType` highlights.
- Prewrite and PessimisticLock write to `LOCK_CF`.
- Commit writes to `WRITE_CF` and removes locks.
- Rollback records rollback info and optionally deletes locks.
- OnePc combines prewrite and commit semantics.
- EngineMeta carries kvengine change sets.
- ResolveLock applies commit or rollback for a batch.
- SharedLockModifies / SharedLockWritePut / SharedLockLockPut /
  SharedLockLockDelete encode direct write-CF and lock-CF updates for
  shared-lock lifecycle requests whose holder-level lock changes cannot be
  represented by the older compact commit/rollback shortcuts.
- SwitchMemTable forces memtable switching by size.
- TriggerTrimOverBound triggers range trimming based on shard bounds.
- TxnFileRef applies transaction file references.

Why custom logs exist.
- MVCC operations are hot and need minimal overhead in apply.
- The log format is compact and avoids repeated parsing of RaftCmdRequest.
- It allows per entry direct iteration over payload data.
- Shared-lock support extends this scheme without abandoning the fast path:
  normal exclusive commit/rollback still use the existing compact encodings,
  while shared-lock holder updates fall back to explicit replay records that
  let apply rewrite a lock blob in place instead of assuming delete-only lock
  changes.
- The cloud builder intentionally keeps this provenance batch-level only. For
  request types whose compact encodings cannot represent shared-lock holder
  updates, a request marked `shared_lock_lifecycle` is emitted as
  `SharedLockModifies`; otherwise the older compact encodings remain untouched.
  Pessimistic-lock acquire uses the same flag to bypass in-memory lock writes,
  but still replays through the normal pessimistic-lock custom log.
- Apply therefore has to preserve normal MVCC behavior even when a mixed batch
  replays an ordinary commit entry through `SharedLockModifies`, especially for
  long-value `WriteType::Put` records whose default-CF payload already exists.
  For a given key, any `WritePut` replay item must appear before lock-CF
  updates in the same custom log so this fallback can still read the original
  lock state deterministically.

## Transaction file flow and locks
Transaction files are handled through the `TxnFileRef` custom log type.
This flow is easy to break if ordering is not respected.

Preprocess phase.
- `preprocess_txn_file_ref` validates shard version against `ShardMeta`.
- The txn file ref is merged into shard metadata at the log index.
- In the online raftstore scene, `ApplyMsg::PrepareTxnFile` is always scheduled.
- Restore and merged-engine scenes still skip online preparation and rely on
  kvengine fallback during replay.

Apply phase.
- The applier pauses the apply queue at the entry index for txn file refs.
- The applier records GC protection for txn chunks before dispatching the
  txn-chunk worker, so re-registration and destroy cleanup can always observe
  and clear that state.
- `handle_prepare_txn_file` prepares txn chunks and materializes a full
  `TxnFile` on the txn-chunk worker pool.
- `PeerMsg::PrepareTxnFileResult` and `ApplyMsg::ResumeTxnFile` carry an
  in-memory `apply_generation` token in addition to peer/log identity.
- Snapshot-ready re-registration bumps `Peer.apply_generation` before
  enqueuing `ApplyMsg::Registration`, so async txn-file results from the old
  applier lifetime can be identified later.
- Generation validation happens only in the applier. Peer FSM still checks
  `peer_id`, but it must not reject results by generation because the old
  applier stays current until registration is actually applied.
- The applier keeps prepared txn files ordered by raft log index and prunes
  stale entries on snapshot jumps.
- Re-registration and destroy may bulk-drop the old lifetime's txn-file
  pending-file tracking, while a stale same-peer cross-generation result only
  removes pending-file tracking for its exact log index.
- After generation matches, missing pause entries are still treated as logic
  bugs; `pick_unpause()` must continue to succeed for same-generation results.
- `exec_txn_file_ref` writes metadata for primary keys into `EXTRA_CF`.
- It only attaches the prepared `TxnFile` when the entry reaches the real
  write path, then sets `TXN_FILE_REF` for kvengine.

Interaction with split and merge.
- Splits are rejected when `ShardMeta` reports txn file locks.
- Split validation can return key errors derived from txn file locks.
- Leader maintenance ticks can schedule best-effort active resolve for old txn
  file locks independently of split-size heuristics, import mode, and the live
  shard's `initial_flushed` state.
- Tick-triggered active resolve reconstructs `LockInfo` from `TxnFileLocks` by
  using the preprocessed region start key only for region routing; it does not
  need an original txn-file key.
- Split request paths stay side-effect free for active resolve: they still deny
  split immediately and `validate_split_region` still returns `KeyErrors`.
- Active-resolve config now lives under the
  `txn_file_lock_active_resolve` submodule with `threshold` and `concurrency`.
- A threshold value of `0` disables active resolve entirely; non-zero means
  active resolve is enabled online without restarting the worker.
- Execution concurrency is controlled by
  `txn_file_lock_active_resolve.concurrency`; region-level scheduling still
  tracks state per region so only one attempt may be pending or running at a
  time.
- There is no post-attempt cooldown. Once an attempt exits, the region returns
  to `Ready` immediately and may be retried on the next maintenance tick if the
  lock is still present and still old enough.
- Concurrency decreases do not cancel already running tasks. A shared semaphore
  retires idle permits immediately and records shrink debt for permits that must
  be retired when current tasks finish.
- Lock age is always derived from `LockInfo.lock_version`, not from
  `duration_to_last_update_ms`.
- Scheduling is deduplicated per region so repeated maintenance ticks do not
  flood the resolver worker.
- Merge preparation is rejected when txn file locks exist.
- This prevents range changes while txn file data is incomplete.

Recovery interaction.
- In `Restore` and `MergedEngine` scenes, `PreprocessScene` does not carry a
  kvengine handle.
- In that case, chunk preparation is skipped and only metadata is updated.

## Read path and read index logic
rfstore supports multiple read policies based on safety requirements.

Request policy selection.
- `RequestInspector` decides ReadLocal, ReadIndex, or Propose.
- Reads use `ReadIndex` when lease is not valid or term not applied.
- Reads can be handled locally under a valid leader lease.
- `RequestPolicy::StaleRead` is used when the request explicitly allows stale reads.
- Stale reads are treated like local reads and skip leader checks.
- The flag is carried in the request header via `WriteBatchFlags::STALE_READ`.

Local read fast path.
- `LocalReader` uses `ReadDelegate` to serve reads without raft.
- It validates store id, peer id, term, and region epoch.
- It checks the leader lease before executing local reads.
- If validation fails, it forwards the request to raftstore.
- `ThreadReadId` allows reuse of a snapshot within a single RPC context.
- The snapshot time is refreshed if the delegate last valid timestamp advances.

Read index queueing.
- `ReadIndexQueue` batches read index requests per peer.
- It tracks outstanding requests with UUID contexts.
- Requests are merged within a lease window to reduce raft traffic.
- On followers, read index responses are tracked via the contexts map.
- Requests can carry an additional read index request for lock checking.
- If a locked result is returned, the response is sent immediately.

Retry behavior.
- Followers retry read index requests after election timeout.
- The retry uses the same request context to avoid reordering.
- This prevents permanent stalls when `MsgReadIndex` is lost.

Serving read index results.
- Leaders serve read responses when applied index is current term.
- Followers can serve replica reads when safe and requested.
- If a read index response carries a lock check result, it is returned directly.
- Replica reads require `replica_read` on the request header.
- Unsafe replica reads are only served when apply state has caught up.

Lease renewal interactions.
- Read index responses can trigger lease renewal on leaders.
- When lease is suspect, a no-op proposal can be issued to renew.

## Write path and proposal lifecycle
Write and admin requests are funneled through `PeerMsgHandler`.

Proposal pre checks.
- Store id check ensures the request targets the right store.
- Peer id check ensures the request targets the right replica.
- Term check rejects stale leaders.
- Region epoch check prevents stale metadata reads or writes.

Request policy in peer.
- Admin requests choose propose or read behavior via `RequestInspector`.
- Transfer leader requests are handled separately and do not apply logs.
- Conf change requests use special proposal paths.

`pre_propose` flags.
- Split and merge proposals set `ProposalContext::PRE_PROCESS`.
- Engine meta and txn file proposals also set `PRE_PROCESS`.
- User data requests set `ENCRYPTED` when encryption is enabled.
- Prepare merge proposals inject `min_index` to guard log gaps.

Proposal execution.
- `propose_normal` submits data to raft-rs and returns a log index.
- It checks `cmd_epoch_checker` only after applied index reaches current term.
- Admin proposals are rejected if the peer has not applied current term.

Proposal callbacks.
- Proposals carry callbacks with optional proposed and committed hooks.
- Stale proposals are notified when terms advance or leadership changes.
- Conf change callbacks are tracked separately to avoid mixing with normal ops.

## Split, merge, and conf change
Split and merge are the most complex admin flows in rfstore.
They involve preprocess, apply, store FSM updates, and PD coordination.

Split flow (high level).
- The peer FSM and load-based split controller share the store's
  `SplitValidator` with the PD worker, which updates it from `ChangeSplit`
  heartbeat responses. Suppressed regions still refresh split-check
  statistics and report bucket updates, and explicit admin splits can proceed.
- `validate_split_region` verifies leader role and epoch match.
- Initial flush is required to avoid deadlocks during snapshot creation.
- Txn file locks are checked to prevent unsafe splitting.
- `schedule_ask_split` is the last leader-local gate before PD split
  scheduling. When it sees txn file locks, it skips the PD request and returns
  without scheduling background work.
- `validate_split_region` keeps returning `KeyErrors` for txn file locks and no
  longer enqueues active resolve from the split request path.
- `on_maintenance_tick` is the only periodic scheduling path for active
  resolve. It keeps follower maintenance intact, does not wait for the live
  shard to reach `initial_flushed`, deduplicates in-flight work before lock
  reconstruction, and reconstructs only the eligible old locks with the
  preprocessed region start key as routing metadata.
- Split-denied metrics are phase labeled:
  `schedule_ask_split` and `validate_split_region` are leader-local checks,
  while `preprocess_pending_splits` is replay/apply-side and can run on
  replicas.
- A split proposal carries a change set to update shard metadata.
- Preprocess updates `preprocessed_region` and `ShardMeta` for new shards.
- In `PreprocessScene::MergedEngine`, if child peer metadata is intentionally
  skipped because a newer local child already exists, rfstore records that
  child shard ID in a small `ApplyMsg::PendingSplit.skip_new_shard_ids` list so
  kvengine replay will not materialize a stale child shard.
- Apply creates new regions and sends `ExecResult::SplitRegion`.
- Store FSM updates `RegionMap` and registers new peers. Split children on the
  parent leader's Store inherit its in-memory pessimistic locks before their
  first election. [Ready role handling](src/store/peer.rs) must preserve these
  locks through initial candidacy and leadership, while clearing them on a
  transition to Follower or loss of previously initialized leadership.

Why split checks are strict.
- Split changes region ranges and must be serialized with metadata updates.
- Txn file locks may be stored outside the in memory range checks.
- Initial flush ensures snapshot availability for the new shard.

Merge flow (high level).
- `PrepareMerge` and `CommitMerge` are separate admin commands.
- `pre_propose_prepare_merge` enforces log gap checks.
- Merge requires sibling regions and identical peer sets.
- `kvengine::Engine::check_merge` validates shard compatibility.
- Overbound data triggers trim operations instead of merging.
- Unconverted L0s block merges to avoid incorrect data layout.
- Txn file locks block merges for safety.

Merge rollback flow.
- Peers track `want_rollback_merge_peers` for quorum decisions.
- If scheduling fails on a leader, it may propose `RollbackMerge`.
- Followers send extra messages to request rollback.

Conf change flow.
- Conf changes are applied via `ApplyResult::ChangePeer`.
- Apply updates region peer lists and can mark a peer for removal.
- Store FSM updates `RegionMap` and may destroy peers if removed.

## Snapshot creation and restore
Snapshots are encoded as `kvenginepb::ChangeSet` plus region metadata.
The snapshot is carried in raft snapshot data.

Snapshot generation in `PeerStorage`.
- Snapshot is available only after initial flush.
- Snapshot is rejected if `preprocessed_region` is newer than region.
- Snapshot includes region data and change set metadata.
- When initial flush is not ready, the snapshot request is deferred.
- The peer id is recorded in `snapshot_not_ready_peers` to retry later.
- Leaders bump follower progress to avoid followers getting stuck on snapshot requests.

Snapshot restore flow.
- `PeerStorage::restore_snapshot` decodes region and change set.
- It clears old metadata and writes new peer state.
- It updates raft state and applied state to snapshot index.
- It sets `snap_state` to `Applying` and stores `restored_snapshot`.

After persistence.
- `Peer::on_persist_ready` detects restored snapshots.
- It schedules `ApplyMsg::Registration` and `ApplyMsg::PrepareChangeSet`.
- Apply then ingests the snapshot change set into kvengine.

Why snapshots are separated.
- Raft snapshot application must be durable before kvengine ingest.
- Applying the change set can be expensive and must run off the raft loop.

## Dependencies and raft log truncation
Dependencies protect parent logs during split and merge.
They are tracked in rfengine and surfaced to rfstore.

Dependency mechanics.
- A child region depends on its parent until initial flush or snapshot.
- rfengine stores dependent relationships between region ids.
- Dependency releases from preprocessing, snapshot replacement, and destruction
  match the historical parent version and run only after the corresponding state is persisted. These transitions remain
  ordering barriers, so parent cleanup cannot overtake child recovery metadata.
- A delayed destroy retains its parent dependency until its own tombstone is
  prepared and persisted. A self-dependency does not block that destruction
  and is cleared after the tombstone persists, even when current metadata no
  longer records a parent.
- When dependents drop to zero or only the parent itself remains,
  `StoreMsg::DependentsEmpty` wakes delayed destruction, which rechecks the
  dependent set before preparing a tombstone.
- The long-check tick only garbage-collects versioned region/raft state after
  the current shard has completed initial flush and the dependent set is
  strictly empty. It writes tombstones for at most 4096 distinct old versions
  through the normal rfengine write batch, retaining the current version and
  retrying any remainder on later ticks.

Truncation and destroy gates.
- Raft log truncation checks `has_dependents` before truncating.
- Peer destruction is delayed if dependents exist or snapshot is applying.
- `delay_destroy` captures the intent and resumes once dependents clear.

Why this matters.
- A child peer may require parent logs to recover after restart.
- Truncation before child recovery can make data unrecoverable.

## Maintenance and background tasks
Maintenance is handled via ticks to avoid polling overhead.

Peer maintenance tick (`PEER_TICK_MAINTENANCE`).
- Sends `ApplyMsg::Maintenance` to the applier.
- Shrinks the lock cache to control memory usage.
- Frees idle raft-rs inflight buffers.
- Triggers memtable switching when size thresholds are met.
- Calls `check_gc_compaction` to request compaction if safe.
- `check_gc_compaction` uses kvengine `is_critical_low_space()` to skip
  automatic GC compaction when available disk space is below 5% of capacity,
  avoiding temporary local-file growth while local file GC is still catching up.

Memtable switching rationale.
- Memtable size is only known on the apply side.
- Leaders propose a `SwitchMemTable` custom log when needed.
- The proposal is replicated to keep peers consistent.

Store maintenance ticks.
- Store heartbeat to PD includes region count and write stats.
- Safe ts updates are issued at fixed intervals.
- Local file GC runs periodically to reclaim disk space.

## Security and encryption
rfstore integrates with encryption for user data.

Encryption flow.
- A per shard encryption key can be stored in shard properties.
- The runtime currently supports two on-disk property formats:
  - legacy `ENCRYPTION_KEY`
  - CMEK/keyspace-aware `ENCRYPTION_META_KEY`
- Mixed-mode metadata is intentionally avoided for now:
  - shard/snapshot state should carry only one encryption property format
  - if both properties appear unexpectedly, the runtime prefers
    `ENCRYPTION_META_KEY` and warns
  - the process latch is only a best-effort signal for enabling encryption on
    new keyspaces; read/recovery paths still follow shard properties
  - that signal comes from loaded shard properties or, at startup, from a
    real-vendor global master key that seeds legacy mode
- Split-time admission for still-plain regions is conservative:
  - explicit CMEK intent comes from keyspace config carrying both `vendor` and
    `cmek_id`
  - if the global master key is backed by a real KMS vendor, plain regions are
    treated as legacy-preferred and split rejects new CMEK intent
  - if split intent disagrees with the current process latch, the split stops
    instead of silently switching formats
- `ProposalContext::ENCRYPTED` marks entries to be encrypted on proposal.
- Encrypted entries are decrypted in `util::parse_raft_cmd`.
- When an encrypted raft entry cannot be parsed or decrypted because of an
  encryption error, live apply pauses at that raft index instead of panicking.
  The applier keeps the failed entry and later entries in the paused apply
  queue. Periodic apply maintenance retries key resolution; once key resolution
  succeeds, apply resumes from the paused raft index.
- Raft tick, raft message handling, destroy checks, and leader transfer do not
  get special KMS-pause bypasses. Operational recovery for a permanently lost
  key should be handled by an explicit unsafe recovery flow rather than hidden
  peer lifecycle shortcuts.
- Custom logs that are metadata only are not encrypted.
- `SwitchMemTable` is also plaintext so it can follow a key-clearing
  DestroyRange. Cleanup requires a replicated marker and full shard coverage.
  It resets Peer encryption state during preprocessing and Applier state after
  engine apply. Unmarked entries retain the key for later legacy ciphertext.
- Pause whole-keyspace `UnsafeDestroyRange` calls and drain pending asynchronous
  deletions before rolling upgrades or downgrades. Resume after all replicas and
  metadata replay readers have the same DestroyRange cleanup semantics.

Snapshot and encryption.
- Snapshot change sets may carry encrypted properties.
- On restore, encryption keys are loaded from shard properties.
- Restore flows update `Peer` encryption key accordingly.

Why encryption is tied to proposal context.
- It avoids decrypting non user metadata unnecessarily.
- It keeps the raft log format consistent across peers.

CMEK data key auto rotation.
- `raftstore.enable-cmek-auto-rotation` defaults to false and requires restart.
  When off, `ensure_cmek_auto_rotate_task` creates no tasks or PD polling;
  manual encryption/rotation APIs remain available. Keep Starter disabled and
  explicitly enable all stores in Premium clusters that need automatic rotation.
  Once enabled, a keyspace opts in through the PD keyspace config key
  `encryption_meta_data_rotation_period` (`<int>` seconds or `<int>s|h|d`).
  Missing, empty, or zero disables it; periods below 7 days are raised to
  7 days. `PdKeyspaceEncryptionStatus::cmek_data_key_rotation_period` is only
  the parsed value, not the key name.
- The leader of the keyspace anchor region (start key equals the keyspace
  prefix) runs `run_cmek_auto_rotate_loop` in `worker/pd.rs`, checking once a
  day.
- With the store switch on but no keyspace opt-in (or with encryption off), the
  loop still polls PD daily but neither generates meta nor starts a rollout left
  pending by enable/switch CMEK, a manual rotation, or a canceled job.
- Disabled keyspaces that have opted in may finish pending rollouts, but get no
  new encryption meta until enabled again. The loop keeps polling to discover
  re-enablement.
- Archived and tombstone keyspaces neither get new encryption meta nor start
  pending rollouts. Staged encryption metadata is preserved; already running
  rollouts are not canceled by this check.
- The loops share the single-worker `EncryptionKeyManager` runtime with the
  CMEK health check and master key decryption, so blocking PD reads on the
  generate/start paths run on the blocking pool.

## Recovery, blacklist, and restore flows
rfstore includes a recovery path for offline or special restore flows.

Recover handler overview.
- `RecoverHandler` handles best-effort startup recovery. It loads region meta
  and raft state from rfengine and replays entries from applied index to last
  preprocessed index.
- It uses `PreprocessRef` to keep metadata consistent during replay.
- Whole-keyspace cleanup persists a full empty checkpoint at its Raft index
  and term. Replacing the metadata base and diffs together lets normal and
  parent recovery skip obsolete encrypted logs after the key is removed.
- If replay reaches an encrypted raft command that cannot be parsed or
  decrypted because of an encryption error, startup recovery defers the
  remaining work to live apply so the process can start and the affected region
  can enter encryption apply pause.
- The [archive recovery handler](src/store/raft_log_backup/replay.rs) receives
  the shard installed by the shared loader and replays its prepared tail through
  the standard Applier. Archive preprocessing retains compaction inputs because
  backup does not retain the outputs.
- Source and target metadata need independent mutable properties so source
  cleanup leaves the target's delete prefixes intact. The archive reader
  reapplies preprocessing decisions when it rereads each entry. Duplicate
  property updates can still have memtable effects. A flush record can follow
  newer writes, so recovery begins at the loaded shard's write sequence.

Blacklist handling.
- `BlackList` can filter keyspaces, tables, or region ids.
- It is applied during peer loading and message handling.
- Blacklisted regions are skipped or ignored, not created.

Merged engine mode.
- `RecoverHandler` can operate in merged engine mode.
- In this mode, `region_id` is used as `peer_id` mapping.

Restore shard flow (runtime).
- The request validates range and leader before proposing.
- Online requests additionally require the leader's preprocessed `conf_ver` to
  match the captured value and reject an already pending Raft configuration
  change. This closes the gap between the client PD check and proposal; a later
  configuration change remains safe because it is ordered after restore in the
  same Raft log.
- The snapshot base version is adjusted using current shard write sequence.
- `learner_skip_idx` is advanced to avoid sending restore to learners.
- Preprocess sets `pending_truncate` to trigger later log truncation.
- Region epoch is bumped to invalidate older change sets.

Why blacklist exists.
- Recovery sometimes needs to skip corrupted or irrelevant ranges.
- Filtering early prevents expensive peer creation and log replay.

## Schema and storage class integration
rfstore cooperates with schema management and storage class updates.

Schema worker responsibilities.
- `SchemaRunner` checks shard schema files against metadata.
- It detects overlaps and can request splits for exclusive tables.
- It proposes storage class changes via change sets.

Storage class update flow.
- A change set is built with `STORAGE_CLASS_KEY` property.
- The proposal is sent to the leader via `StoreMsg::GenerateEngineChangeSet`.
- On apply, kvengine reloads files for the target storage class.
- Storage-class updates are admitted by the single-threaded schema worker before
  proposing. Split requests do not consume this region cap. If the cap is full,
  the schema task records the full pending region context. The worker does not
  wait for proposal callbacks after submit; callback errors such as missing
  regions schedule `SchemaTask::StorageClassTransitionProposeFailed` so fake
  inflight entries are removed immediately. When apply finishes an admitted
  storage-class change, the apply side schedules
  `SchemaTask::StorageClassTransitionApplied`; the schema worker confirms the
  target spec, removes the transiting entry, and immediately drains pending
  regions. An apply notification also reconciles a matching pending entry
  before capacity gating, because a new leader may have completed that Region's
  transition while this Store still had it queued. The worker keeps a local
  transiting-region map, so duplicate tasks for the same region are skipped. A
  low-frequency timer remains only as a stuck-slot guard and removes entries
  when the configured wait timeout expires.
- The schema worker mirrors pending/transiting membership into a per-shard
  status flag and clears it when the entry finishes, fails, times out, or is
  discarded. The flag remains set during pending-to-transiting handoff. Status
  does not use `checked_schema_ver`, which remains an internal optimization.
  Completion observes the applied tier and worker state; queued schema tasks,
  follower apply, leadership changes and restart can race with it. Timeout
  clears worker tracking without cancelling a proposal.

Why schema checks live in rfstore.
- Schema overlap can require region splits at the Raft layer.
- Storage class changes must be replicated to keep peers consistent.

## GC and file lifecycle
rfstore manages local file cleanup via the GC worker.

GC worker behavior.
- It scans local directories for orphaned files.
- It compares file ids against shard metadata and blacklist.
- It retries shard snapshot collection up to 20 times; if shard versions keep
  changing, the current GC tick fails instead of looping forever.
- It removes unused SST, blob, columnar, vector, fts and schema files.
- It also cleans up importer files and txn chunk files.
- Retirement notifications expire old ID batches after collection; full GC
  also expires them before fallible scans. Full GC must collect live references
  before draining retirements to cover concurrent shard removal.

DFS GC roots.
- [`collect_dfs_gc_file_ids`](src/store/worker/dfs_gc.rs) backs
  `/kvengine/files` for the cluster DFS GC: current, pending-apply, and
  persisted-metadata files, plus the blacklist. A peer whose metadata cannot be
  read fails the request instead of returning partial roots. The scan is not
  atomic across peers: a peer created mid-scan may be missing and a peer
  destroyed mid-scan is skipped. The GC tolerates both because a file reported
  by any later round loses its unreferenced history.

IA GC behavior.
- When IA is enabled, `IaGcRunner` removes expired IA metadata.
- GC configuration may be adjusted in test builds.

Why GC is externalized.
- File deletion is expensive and should not block raft or apply threads.
- Periodic GC keeps disk usage predictable.

## PD interaction and statistics
rfstore relies on PD for scheduling and cluster metadata.

PD tasks issued by rfstore.
- Store heartbeat with engine stats and capacities.
- Region heartbeat with size, key counts, and replication status.
- Split scheduling and batch split reporting.
- Read and write flow statistics.
- Role change notifications.
- Safe ts updates and sync region queries.

GC state synchronization.

- `raftstore.enable-watch-gc-states` is startup-only and defaults off. Starter
  opts in. When enabled, one [Watch task](src/store/worker/gc_states.rs) per
  store applies updates in order and retries Watch with backoff on all errors.
  When disabled, the store polls GetAll with the legacy v1/v2 fallback.
- Each subscription delivers only live changes. CSE retains its cache across
  reconnects. A missed update can delay reclamation until PD publishes another
  update for that scope. Missing scopes use zero. See kvengine's
  [safe point rules](../kvengine/MAINTAINER_GUIDE.md#154-safe-point-integration).
- `tikv_gc_states_active_watches` counts a subscription after its first valid
  response. It can stay at zero while a healthy stream waits for a GC update.

Watch compatibility and limitations.

- Watch requires NextGen PD with incremental `WatchGCStates` support. Enable it
  only in deployments where every keyspace uses keyspace-level GC. PD publishes
  unified GC updates under the null scope, so a cold store can keep using zero
  for a legacy unified keyspace indefinitely. Before downgrading to a PD without
  Watch support, disable Watch and restart CSE. Evaluate the extra polling load
  on PD before switching Starter.
- With the default `gc-state-cache-warmup-concurrency = 0`, PD omits keyspace
  removal events even on a healthy stream. A deleted keyspace can stay in the
  cache until CSE restarts. Runtime GC-mode changes are unsupported.

Flow stats reporting.
- `FlowStatsReporter` forwards read and write stats to PD worker.
- It is also used by kvengine integration points.
- Read statistics carry the wall-clock interval covered by each TLS reporting
  window. Load-based split combines windows from the same TLS source before
  normalizing rates. PD heartbeat accounting uses the cumulative counters.
- On caller threads without a read-stats ticker, point gets whose snapshot is
  ready on its first poll collect synchronous query and flow data on the same
  execution TLS and report directly through `FlowStatsReporter`; they must not
  be merged into a read-pool TLS observation with a different reporting window.
- When load-based split is enabled, cloud reads defer query samples until their
  final async read, next to flow accounting and without another yield, so both
  parts enter the same read-pool TLS window. The reservoir materializes ranges
  only for selected observations. Disabled producers record counts directly.
- Point gets create the deferred guard only when their actual read task starts
  and borrow the request key until recording, so queued or in-flight reads do
  not retain another encoded point range. Request-future point gets whose
  redirected snapshot fails return without read-pool work or regional query
  accounting because no value read ran. Tasks rejected before execution do not
  enter load-split sampling.
- The producer enable check is a lock-free projection published by
  `SplitConfigManager`; read requests capture it once and never lock the split
  config on the hot path.
- Resource metering CPU records are accumulated independently for region
  heartbeat and store heartbeat. Region heartbeat is sent by the leader, but
  it drains the same local-peer scoped counters as read and query stats, so
  follower or stale reads served by this store can be included. The PD worker
  matches buffered samples to the current read delegate by Region and peer ID.
  Store totals still include read flow and query counts without a live peer.
  Real store heartbeat consumes the store-side copy for hot read peer
  reporting. Fake store heartbeats must not drain these records because the
  next real heartbeat still needs a full interval.
- The same always-on resource-metering collector feeds heartbeat observability
  and load-based split. Load split must not register or toggle a second
  collector. The PD worker forwards CPU windows by reference, and the split
  controller checks their store and live peer IDs. Point and span tags both
  contribute unified-read CPU to the Region. Resource summaries omit those tags
  from their identity, keeping aggregation bounded by resource group.
- A load-split config or read-pool-size change drains observations already in
  the bounded channels, primes a new thread-CPU baseline, and skips that
  detection tick. A TLS or resource-metering window already in progress can
  still arrive after the drain; the boundary is best effort until producers
  carry a configuration generation.
- Load-split samples, recorder history, and candidates are scoped to the local
  peer ID as well as the Region ID. The PD worker refreshes the Region epoch
  and forwards the sampled peer ID. Both key and CPU-range candidates retain
  that identity through the peer FSM and asynchronous SST lookup. The FSM
  checks peer identity, leadership, epoch, key range, import mode, and whether
  auto split is disabled before asking PD for split IDs. Auto-split eligibility
  is checked after the PD reply and again at proposal alongside import mode.
- Candidate dispatch is store local. A hotspot observed only through follower
  reads is rejected by the local leadership check; forwarding such candidates
  to the Region leader is not implemented. Region refreshes are also performed
  sequentially within one candidate batch, so one slow PD lookup delays later
  candidates in that batch.
- CPU-range fallback candidates are routed through the current peer FSM after
  the PD Region refresh. The controller sums each span's CPU across the windows
  batched for the detection tick. A point tag has no fallback bounds, and the
  controller and peer reject single-key spans, including `[k, k || 0x00)`.
  Empty start and end still represent an unbounded scan. The hottest span must
  meet the Region CPU threshold. Qualifying spans advance consecutive fallback
  rounds even without read stats. When a tick skips a peer, the controller
  resets its CPU fallback rounds and preserves any accumulated read history
  and its expiration time. The peer revalidates leadership and epoch, converts
  the raw outer-key range to Region encoding, and intersects it with the current
  Region. Split keys are chosen in this order: a current bucket boundary
  strictly inside the hot span;
  otherwise `approx_split` on that span (WRITE SST start, then overlapping
  loaded WRITE SST block indexes in descending `kv_size` order, capped at 8
  files and 512KiB of current-index bytes), rejecting keys
  that are not strictly inside the span; otherwise, as
  last-resort liveness, the middle internal bucket of the current Region. The
  last step is used only when SST metadata has no in-span candidate and valid
  buckets exist. It may sit outside the hot span so a still-hot Region can keep
  shrinking. When no usable internal bucket exists (including missing, stale,
  unordered, or disabled buckets), a Region-wide WRITE SST/block key is the
  last resort after the hot-span search. It shares the same metadata pass and
  index budget, never scans rows or reloads an index, and can cut cold data
  to let the hot Region keep shrinking. If no candidate fits the budget or
  metadata is incomplete, the check can still return no key. The
  worker resolves the current active Shard by Region ID and version, and its
  store-wide single-flight scheduler drops new attempts while one is pending or
  running. The result returns through the current peer FSM for leader, epoch,
  Region-bound, and split-precondition validation. A recorded range that no
  longer overlaps the current Region, or incomplete SST metadata, produces no
  in-span SST key; index-load errors are counted on
  `kv_engine_half_split_index_error` and the check still continues (later SST
  or last-resort bucket). Analyze and checksum tags are excluded from load-split
  CPU attribution. Dispatch failures before current-peer validation are counted
  separately from final Raft split failures.
- CPU fallback dispatch starts a cooldown of `2 * detect_times` seconds for each local peer and
  key range. A suppressed candidate yields to the next eligible candidate. Cooldowns survive
  dropped recorders and reset when load split is disabled, its configuration changes, or the
  Unified Read Pool is resized.
- Unified Read Pool "busy" is `thread_count * unified_read_pool_thread_cpu_overload_threshold_ratio`
  (default 0.4). It does not use the effective global read CPU budget
  (`max_read_cpu_ratio`). A store whose reads are quota-capped can stay below
  that line, so CPU fallback may never trigger while QPS/byte split still can.
  Whether quota-limited load should split is a product choice, not a threshold
  tweak.

CPU utilization feedback.
- `CpuUtilCollector` updates raft worker CPU usage.
- The main raft worker uses this to enable or disable aux workers.

## Errors, drops, and backpressure
rfstore contains explicit error types for common failure modes.

Notable error categories.
- `NotLeader` and `RegionNotFound` for stale routing.
- `EpochNotMatch` for stale region metadata.
- `MismatchPeerId` for requests routed to a replaced peer; converted to
  structured `errorpb.MismatchPeerId` so clients can invalidate region cache
  immediately.
- `ReadIndexNotReady` for safe read preconditions.
- `IngestOverlap` for ingest conflicts (tagged by `INGEST_OVERLAP_ERROR_TAG`).
- `Transport` with `DiscardReason` for message drop causes.

Message drop reasons.
- Store id mismatch.
- Stale or missing region epoch.
- Tombstone peers or stale peer ids.
- Blacklist filters.
- Paused or full transport channels (backpressure).
- Bounded raft-message queue pressure in the main router channel. This drop
  path is intentionally limited to `PeerMsg::RaftMessage` and increments both
  `tikv_rfstore_router_raft_message_dropped_total{type="full"}` and the
  compatibility metric `tikv_channel_full_total{type="normal"}`.

Why drops are explicit.
- Raft correctness requires some messages to be ignored rather than processed.
- Explicit counters and logs help diagnose unexpected drops.
- rfstore also treats a stuck rfengine sync-WAL probe as a fatal zombie-store
  condition.
- Without a secondary WAL, all fail-fast targets share one probe thread. With
  a secondary WAL, both sync WAL dirs are probed serially on one WAL thread,
  while raft-data and kv targets share a second thread. Successful sync-WAL
  persistence by the IO worker vetoes either WAL probe because successful
  Raft writes preserve availability.
- When kvengine local dirs live on mounts independent from rfengine, rfstore
  also probes those kv dirs separately with a write+sync pattern, and only
  accepts recent same-dir local publish progress as a veto.
- Fail-fast target wiring is intentionally symmetric at the monitor boundary:
  each target carries a probe kind, probe dir, and an optional recent-progress
  veto timestamp. The timestamp source itself is still target-specific:
  raft WAL uses successful IO-worker Raft persistence, kv uses same-dir local
  temp-file publish progress, and raft data uses successful async WAL sync.
- A target cannot trigger fail-fast until its synthetic probe has succeeded at
  least once. Disabling and re-enabling the monitor clears that eligibility, so
  stale success or failure state cannot cross the disabled period.
- Instead of attempting graceful shutdown, the fail-fast monitor panics so the
  panic hook can terminate the process promptly.

## Stale peer handling and membership safety
rfstore contains logic to avoid resurrecting stale peers.

Stale message handling.
- `StoreMsgHandler::check_msg` validates tombstone state.
- `PeerMsgHandler::check_msg` drops messages to stale peer ids.
- Stale messages may trigger GC messages to peers.

Stale merge handling.
- If merge targets are stale, peers may destroy themselves.
- This is safe because merge prechecks prevent partial merges.

Why this matters.
- Stale peers can cause split brain or incorrect metadata.
- Aggressive rejection is safer than accepting uncertain state.

## Configuration knobs with rationale
rfstore exposes many configuration fields via `Config`.
This section focuses on fields with non obvious impact.
Unknown configuration fields are ignored at normal startup. Strict
`--config-check` and `cse-ctl materialize-config` reject unknown fields, so
removed settings must be deleted from their input files.

Raft timing and elections.
- `raft_base_tick_interval` sets the base tick for all timers.
- Non zero peer/store tick intervals are rounded up to whole base ticks, so values smaller than `raft_base_tick_interval` still run once per base tick.
- `raft_heartbeat_ticks` and `raft_election_timeout_ticks` determine election timing.
- `raft_store_max_leader_lease` sets the lease used for local reads.
- `renew_leader_lease_advance_duration` controls early renewal.

Worker pools and batching.
- `apply_batch_system.pool_size` controls apply pool parallelism.
- `aux_worker_count` enables extra raft workers under CPU load.
- Runtime config preparation caps CPU-limited apply, store, and auxiliary worker
  counts before validation; direct `Config::validate` still rejects unsanitized
  values above those limits.
- CPU-derived apply, auxiliary, and schema worker defaults use the shared
  default-config CPU tier policy, which restores the core reserved for sidecars
  before floor division. This preserves the intended 8/16/32-core sizing tiers
  without promoting arbitrary fractional CPU quotas to the next tier.
- The flattened `apply-*` and `store-*` sections merge explicit values into
  rfstore's outer defaults. Omitting one of these keys must not fall back to the
  independent defaults of `batch_system::Config`.
- `raft_worker_max_batch_size` caps batch size for inbox processing.
- `raft_entry_max_size` defaults to 16 MiB and accepts values up to 128 MiB.
  Values above 16 MiB require the Crossbeam kvengine memtable. Raft workers
  account for normal and custom proposals and do not receive another message
  after the current batch exceeds its target. `RaftCommand` caches its protobuf
  size when constructed for batch accounting.
- Startup and online validation require `max(raft_entry_max_size,
  raft_max_size_per_msg) + 3 * raft_worker_max_batch_size <= 240 MiB`. The
  main/aux and IO aggregation each have one batch-sized allowance. The former
  idle-worker allowance remains extra headroom to preserve the accepted
  configuration range. The bound also leaves framing headroom below rfengine's
  `WAL_BATCH_SIZE_LIMIT`.
- `io_worker_min_write_duration` reduces write amplification in IO worker.
- `raft_log_export_compression_type` controls entries-only data-file
  compression, defaults to `lz4`, and also accepts `none` for compatibility.

Metadata persistence.
- `enable_kv_engine_meta_diff` enables diff based meta persistence.
- `kv_engine_meta_diff_rewrite_percent` controls when diffs are compacted.

Split and merge behavior.
- `split_region_check_tick_interval` controls periodic split checks. In cold
  mode it also bounds how long a temporarily active peer waits before it can
  return to `Cold`, so it must be nonzero. The default is three seconds.
- `split_region_max_keys` caps split key count per request.
- `region_split_size` and `region_split_keys` influence PD splits.
- `maintenance_tick_interval` is the retry cadence for best-effort active
  resolve once `txn_file_lock_active_resolve.threshold` is enabled.
- `txn_file_lock_active_resolve.threshold` gates when maintenance-tick
  txn-file locks are old enough for best-effort active resolve; `0` disables it
  and the default is `30s`.
- `txn_file_lock_active_resolve.concurrency` caps how many active resolve tasks
  may execute concurrently on one store; the default is `4` and it is online
  configurable with validation `>= 1`.
- `disk_hang_timeout` controls rfstore fail-fast on stuck local sync-backed IO.
  `0s` disables it explicitly, any other value must be `>= 30s`, and it is
  online configurable because the monitor re-reads the live config on each
  probe/check loop.

Cold regions.
- `cold_region.policy` is `disabled`, `enable-follower`, or `enabled`.
  Online activation must proceed on every Store as
  `disabled -> enable-follower -> enabled`; direct enable is rejected.
  `enabled -> enable-follower` is allowed as preparation for a binary rollback,
  but `enable-follower -> disabled` is rejected. Wait more than ten minutes
  after the downgrade propagates before replacing binaries. Regular and cold
  tick structures remain available under all policies; policy changes do not
  scan or wake peers in bulk.
- With Cold disabled, peers keep normal base-interval ticks.
- Other `cold_region` fields require restart. The defaults are a 24-hour
  `max_ts_threshold`, 10-minute `store_down_grace_period`, and five-minute
  nominal `region_heartbeat_interval`, and 30-minute nominal
  `leader_heartbeat_interval`.
- `split_region_check_tick_interval` must be nonzero in cold-region mode, and
  `region_heartbeat_interval` must not be shorter than
  `raft_base_tick_interval`. When leaders may enter `Cold`, the configured
  leader heartbeat rounded up to a whole cold sweep must remain shorter than
  `max_leader_missing_duration`.

Log GC.
- `raft_log_gc_tick_interval` schedules log GC.
- `raft_log_gc_size_limit` and `raft_log_gc_no_kv_count` gate GC triggers.

GC and file cleanup.
- `local_file_gc_timeout` and `local_file_gc_tick_interval` control file GC.
- `local_file_gc_timeout` may be increased online and later decreased, but it
  cannot be reduced below the value configured at process startup. CDC derives
  its incremental-scan deadline from that startup value, so this floor keeps
  the deadline conservative for every accepted online update.

Why some defaults differ from upstream raftstore.
- rfstore optimizes for cloud storage and larger shard sizes.
- IO batching and apply parallelism are tuned for higher throughput.

## Metrics and slow log signals
rfstore uses metrics to capture performance and health.

Key rfstore specific metrics.
- `tikv_server_is_busy_total{type}` counts busy responses constructed for clients through
  the shared `tikv_util` response-construction metric.
- `rfstore_propose_switch_mem_table_counter` tracks memtable switch proposals.
- `rfstore_cold_regions_count` tracks local peers currently in the `Cold` state.
- `rfstore_cold_region_state_transitions_total` counts cold-region state
  transitions by destination `state` (`regular`, `temp_regular`, or `cold`).
- `rfstore_cold_leader_probe_pending_count` tracks live pending leader probes.
- `rfstore_cold_campaign_events_total` counts actual campaign attempts by
  `reason` (`read_index`, `leader_unknown`, or `store_down`).
- `rfstore_lock_cache_len` and `rfstore_lock_cache_capacity` monitor lock cache.
- `tikv_rfstore_apply_running_duration_secs` tracks apply future running time per poll round.
- `tikv_rfstore_apply_handle_msgs_batch_number` tracks how many apply batches one poll round handles.
- Region heartbeats update region-level `tikv_store_size_bytes` and maintain
  the keyspace-level aggregate `tikv_keyspace_size_bytes` from the same
  exported storage-size samples.
- PD heartbeats use a one-byte floor for IA and total KV size when the shard
  storage class allows IA, so PD can identify those regions before they have
  IA data. Local storage-size samples use the measured estimates. The deprecated
  `raftstore.ia-kv-size-discount` key remains parseable for configuration
  compatibility, but its value is ignored and it is omitted from serialized
  configuration.
- The storage-stats task runs once before the first store heartbeat and then
  periodically. It samples IA paths and passes their physical total, available
  bytes, and IA data size into one manager call, rather than using the global
  capacity limited by store configuration. A failed sample skips IA capacity
  reconciliation, preserving the live caps. This report is the sole runtime path that reconciles
  desired IA cache settings into live queue caps. Dynamic-capacity mode uses
  the reported IA size and configured ratio; fixed-capacity mode targets the
  configured memory and disk capacities.
- `skip_storage_size_metrics_threshold` suppresses low-value storage-size
  samples for small whole-keyspace ranges, so those skipped regions are not
  included in `tikv_keyspace_size_bytes`.
- `tikv_raftstore_keyspace_gc_safe_points` reports all nonzero keyspace safe
  points until the known GC scope count, excluding NULL, exceeds
  `raftstore.gc-safe-point-metrics-keyspace-count-threshold` (restart required).
  Above it, `skip-storage-size-metrics-threshold` filters local candidates;
  SYSTEM is exempt and labeled `SYSTEM`. Zero filters every nonempty population.
  Poll counts its fresh response. Watch reads selected IDs when its approximate
  count exceeds the threshold. If a cache refill brings the full read over the
  threshold, Watch stops that read and uses the same selected IDs. All qualifying
  series are exported. Zero, removed, or filtered scopes lose stale series.
- The keyspace label for both storage-size metric families is selected at
  startup from PD config: legacy deployments emit `keyspace_id`; Premium emits
  `keyspace_name`.

Slow log signals.
- `SLOW_LOG_DURATION` is used for raft ready and apply path warnings.
- IO worker logs slow raft db writes and large batch sizes.
- Raft worker logs slow batch loops with top slow peers.
- `tikv_rfstore_disk_probe_duration_seconds` tracks fail-fast probe latency for
  the raft WAL mount, the rfengine data mount when different, and independent
  kvengine local dirs.

How to use these metrics.
- Repeated slow raft ready logs often indicate expensive preprocessing or IO backpressure.
- Spikes in lock cache metrics can hint at transaction or lock cleanup issues.
- Repeated fail-fast veto logs mean the direct disk probe looks bad but recent
  sync-backed work is still completing for that target or redundant WAL group,
  so the node has not yet crossed the "no forward progress" threshold.

## Detailed event sequences
This section provides step by step flows for complex operations.
Each sequence aligns with the actual code paths and message types.

Write request (normal, leader).
- Client sends a write request to the leader peer.
- `PeerMsg::RaftCommand` reaches the raft worker inbox.
- `PeerMsgHandler::propose_raft_command` runs pre checks.
- `pre_propose` sets proposal context flags and validates merge state.
- `propose_normal` submits the entry to raft-rs and returns an index.
- A `Proposal` is queued with callbacks and propose time.
- Raft replicates the entry and eventually commits it.
- `Peer::handle_raft_ready` preprocesses committed entries.
- `ApplyMsg::Apply` is enqueued to the region apply queue and executed on the apply pool.
- The applier writes KV data via kvengine write batch.
- `MsgApplyResult` is sent back to raft worker.
- `Peer::post_apply` updates apply state and read delegate.

Read request (local lease fast path).
- Request hits `LocalReader::read`.
- `LocalReader::pre_propose_raft_command` validates delegate and epoch.
- `RequestInspector` selects `ReadLocal` based on lease state.
- `LocalReader::execute` returns data from a region snapshot.
- Callback is invoked without touching raft.

Read request (read index path).
- Request reaches `PeerMsgHandler::propose_raft_command`.
- `RequestInspector` selects `ReadIndex`.
- `Peer::read_index` issues a raft read index request.
- `ReadIndexQueue` stores the request with a UUID context.
- `Ready.read_states` returns the read index for the context.
- `Peer::apply_reads` advances the queue and serves reads.

Engine change set (flush or compaction).
- kvengine calls `MetaChangeListener::on_change_set`.
- Store FSM sends `StoreMsg::GenerateEngineChangeSet` to the peer.
- Peer proposes a custom log with the change set.
- Preprocess applies the change set to `ShardMeta` and writes meta diff.
- `ApplyMsg::PrepareChangeSet` is enqueued and executed on the apply pool.
- Background prepare finishes and returns `PeerMsg::PrepareChangeSetResult`.
- `ApplyMsg::ApplyChangeSet` applies the change set in kvengine.
- Apply resumes any paused raft entry processing.

Split sequence (batch split).
- Leader receives split keys and validates them.
- Leader sends `PdTask::AskBatchSplit` to PD.
- PD responds with split instructions.
- Split is proposed and preprocessed with new shard metadata.
- Apply creates new regions and emits `ExecResult::SplitRegion`.
- Store FSM updates `RegionMap` and registers new peers.

Merge sequence (prepare and commit).
- Leader proposes `PrepareMerge` with min index check.
- Preprocess validates sibling regions and shard compatibility.
- `ApplyResult::PrepareMerge` updates region metadata.
- While merging, the source leader eagerly broadcasts the committed initial-flush index.
- Persistence of the Ready that makes source metadata merge-ready triggers a local merge check.
  The target leader proposes `CommitMerge` once the checks pass. The base tick retries pending merges.
- Source change set is prepared in background.
- Apply commits merge and emits `ExecResult::CommitMerge`.
- Store FSM updates target region and destroys source peer when safe.

Snapshot restore sequence.
- Follower receives a raft snapshot in `Ready`.
- `PeerStorage::restore_snapshot` updates region and raft state.
- `restored_snapshot` is saved with the ready number.
- IO worker persists the ready and sends `PeerMsg::Persisted`.
- `Peer::on_persist_ready` schedules registration and change set preparation.
- Apply ingests the snapshot change set into kvengine.

## Debugging playbook
Common issues and how to reason about them.

Stuck snapshot application.
- Check if the peer is `SnapState::Applying` in logs.
- Verify dependents are empty (`has_dependents` in rfengine).
- Ensure initial flush completed on the shard.

Read index stalls.
- Verify the leader has applied to the current term.
- Check if the peer is splitting or merging (reads are blocked).
- Look for lost read index responses and retry behavior.

Merge stuck or rolling back.
- Check for txn file locks or unconverted L0 files.
- Check `want_rollback_merge_peers` quorum logs.
- Verify `check_merge` errors from kvengine.

Split rejected or delayed.
- Confirm the split keys are encoded and within the region range.
- Ensure leader role and epoch match.
- Ensure initial flush is complete and no txn file locks exist.

Write latency spikes.
- Inspect IO worker batch size and write duration logs.
- Check `io_worker_min_write_duration` for intentional throttling.
- Look for apply pool saturation, per-region apply queue growth, or paused apply queues.

Unexpected region destruction.
- Look for stale raft messages or tombstone handling.
- Check store FSM logs for `delay_destroy` and `DependentsEmpty`.

## Tests and references

Keep stateful DSLs under `raft_log_backup::testing`, with fixtures and
scenario values beside the [cases](src/store/raft_log_backup/exporting/worker.rs)
in the same source file's `mod tests`; avoid separate test directories or path
redirects.
DSLs accept existing runtime objects and use their state; they must not depend
on case fixtures or invent a parallel Peer/GC model. The [history DSL](src/store/raft_log_backup/testing/history.rs)
stages file dependencies in DFS so cases can open the replay engine with a
cold cache.
Keep wire-format expectations and the MVCC oracle independent of history construction.
Before running tests after harness changes, repeat the dependency and redundancy
review until a complete pass finds no further extraction or reuse to perform.

Tests and references to keep handy.
- `tests/rfstore/mod.rs` for rfstore specific tests.
- `tests/cloud_engine` suites for integration flows.
- `cmd/cse-ctl` tools often exercise rfstore APIs for maintenance.

References in code.
- `components/rfstore/src/store/peer.rs` for the primary control flow.
- `components/rfstore/src/store/apply.rs` for apply state machine.
- `components/rfstore/src/store/peer_storage.rs` for snapshot restore details.
- `components/rfstore/src/store/read.rs` and `components/rfstore/src/store/read_queue.rs` for read index logic.
