// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// #[PerformanceCriticalPath
//! Scheduler which schedules the execution of `storage::Command`s.
//!
//! There is one scheduler for each store. It receives commands from clients,
//! executes them against the MVCC layer storage engine.
//!
//! Logically, the data organization hierarchy from bottom to top is row ->
//! region -> store -> database. But each region is replicated onto N stores for
//! reliability, the replicas form a Raft group, one of which acts as the
//! leader. When the client read or write a row, the command is sent to the
//! scheduler which is on the region leader's store.
//!
//! Scheduler runs in a single-thread event loop, but command executions are
//! delegated to a pool of worker thread.
//!
//! Scheduler keeps track of all the running commands and uses latches to ensure
//! serialized access to the overlapping rows involved in concurrent commands.
//! But note that scheduler only ensures serialized access to the overlapping
//! rows at command level, but a transaction may consist of multiple commands,
//! therefore conflicts may happen at transaction level. Transaction semantics
//! is ensured by the transaction protocol implemented in the client library,
//! which is transparent to the scheduler.

use std::{
    future::Future,
    marker::PhantomData,
    mem,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use api_version::{ApiV2, api_v2::DEFAULT_KEYSPACE_ID};
use collections::HashMap;
use concurrency_manager::{ConcurrencyManager, KeyHandleGuard, TrackedBackupTs};
use crossbeam::{atomic::AtomicCell, utils::CachePadded};
use futures::{StreamExt, compat::Future01CompatExt};
use kvengine::{IoType, ToEncryptionState};
use kvproto::{
    deadlock::WaitForEntry,
    kvrpcpb::{self, CommandPri, Context, DiskFullOpt, ExtraOp},
    pdpb::QueryKind,
};
use papaya::HashMap as PapayaHashMap;
use parking_lot::{Mutex, MutexGuard, RwLockWriteGuard};
use pd_client::{Feature, FeatureGate};
use raftstore::{
    RegionInfoAccessor,
    coprocessor::RegionInfoProvider,
    store::{FlowStatsReporter, TxnExt},
};
use resource_metering::{
    FutureExt, ResourceTagFactory, record_logical_read_bytes, record_logical_write_bytes,
    record_network_in_bytes,
};
use smallvec::{SmallVec, smallvec};
use tikv_kv::{Modify, Snapshot, SnapshotExt, WriteData, WriteEvent};
use tikv_util::{
    deadline::Deadline,
    sys::thread::ThreadBuildWrapper,
    time::{Instant, duration_to_sec},
    timer::GLOBAL_TIMER_HANDLE,
    txn_debug,
};
use tokio::sync::mpsc;
use trace_event::types::TraceContext;
use tracker::{
    GLOBAL_TRACKERS, TrackedFuture, TrackerToken, get_tls_trace_ctx, get_tls_tracker_token,
    set_tls_trace_ctx, set_tls_tracker_token,
};
use txn_types::{Key, LockInfoExt, TimeStamp};

use crate::{
    command_process_read, command_process_write,
    read_pool::{ReadPoolError, ReadPoolHandle},
    server::lock_manager::waiter_manager,
    storage::{
        DynamicConfigs, Error as StorageError, ErrorInner as StorageErrorInner,
        PessimisticLockKeyResult, PessimisticLockResults,
        config::{Config, ExtraCfScanMode},
        errors::SharedError,
        get_priority_tag,
        kv::{
            self, Engine, Result as EngineResult, SnapContext, Statistics, destroy_tls_engine,
            set_tls_engine, with_tls_engine,
        },
        lock_manager::{
            self, DiagnosticContext, LockManager, LockWaitToken,
            lock_wait_context::{LockWaitContext, PessimisticLockKeyCallback},
            lock_waiting_queue::{DelayedNotifyAllFuture, LockWaitEntry, LockWaitQueues},
        },
        metrics::*,
        mvcc::{
            Error as MvccError, ErrorInner as MvccErrorInner, ReleasedLock, SharedLockUpgradeHint,
        },
        txn::{
            AtomicInMemoryPessimisticLockSetting, Error, InMemoryPessimisticLockSetting,
            ProcessResult,
            async_batch_resolve_lock::{
                AsyncResolveLockTask, BatchAsyncResolveWorker, duration_to_micros,
            },
            commands::{
                self, Command, ReleasedLocks, ResolveLockReadPhase, ResponsePolicy, WriteContext,
                WriteResult, WriteResultLockInfo, txn_file,
                txn_file::{TxnFileCommand, TxnFileCommandContext},
            },
            flow_controller::{
                FlowControlHelper, FlowController, WriteOutcome,
                tenant::{TenantStoreLimiter, TenantWaitError},
            },
            latch::Lock,
            region_latch::{GlobalLatches, WakeupTask},
            sched_pool::{SchedPool, tls_collect_query, tls_collect_scan_details},
            txn_status_cache::TxnStatusCache,
        },
        types::StorageCallback,
    },
};

const TASKS_SLOTS_NUM: usize = 1 << 12; // 4096 slots.
const PER_KEYSPACE_PENDING_WRITE_RATIO_NUMERATOR: usize = 3;
const PER_KEYSPACE_PENDING_WRITE_RATIO_DENOMINATOR: usize = 10;

// The default limit is set to be very large. Then, requests without
// `max_exectuion_duration` will not be aborted unexpectedly.
pub const DEFAULT_EXECUTION_DURATION_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

fn per_keyspace_pending_write_threshold(global_threshold: usize) -> usize {
    if global_threshold == 0 {
        return 0;
    }
    let threshold = global_threshold.saturating_mul(PER_KEYSPACE_PENDING_WRITE_RATIO_NUMERATOR)
        / PER_KEYSPACE_PENDING_WRITE_RATIO_DENOMINATOR;
    std::cmp::max(1, threshold)
}

// Preserve the historical requirement for an explicit true.
const IN_MEMORY_PESSIMISTIC_LOCK_EXPLICIT_REQUIREMENT: Feature = Feature::require(6, 0, 0);
// The automatic default policy requires the agreed CSE mem-lock GA version.
const IN_MEMORY_PESSIMISTIC_LOCK_AUTO_REQUIREMENT: Feature = Feature::require(26, 3, 11);
/// Charges request-scoped V2 writes to their context. In a spanning Region,
/// other point writes use the common prepared prefix when one exists.
fn prepared_write_charge(
    write: &WriteData,
    snapshot_keyspace: Option<(u32, Option<u32>)>,
    ctx: &Context,
    tag: CommandKind,
) -> (usize, u32) {
    let region = match snapshot_keyspace {
        None => return (write.size(), ctx.get_keyspace_id()),
        Some((_, Some(single))) => return (write.size(), single),
        Some((region, None)) => region,
    };
    if write.txn_file.is_some() {
        return (write.size(), region);
    }
    let Some(first) = write.modifies.first() else {
        return (0, region);
    };
    // These commands write the keys supplied by one client request. A
    // PessimisticRollback may also be built from a Region scan (including its
    // final batch), and a resumed lock command can combine multiple waiters.
    if ctx.get_api_version() == kvrpcpb::ApiVersion::V2
        && matches!(
            tag,
            CommandKind::prewrite
                | CommandKind::acquire_pessimistic_lock
                | CommandKind::commit
                | CommandKind::cleanup
                | CommandKind::rollback
                | CommandKind::txn_heart_beat
                | CommandKind::check_txn_status
                | CommandKind::check_secondary_locks
                | CommandKind::resolve_lock_lite
        )
    {
        return (write.size(), ctx.get_keyspace_id());
    }
    // Memcomparable encoding preserves the four-byte transaction prefix.
    let key = first.key().as_encoded();
    let Some(keyspace) = ApiV2::get_u32_keyspace_id_by_key(key) else {
        return (write.size(), region);
    };
    let prefix = &key[..api_version::api_v2::KEYSPACE_PREFIX_LEN];
    let mut common = true;
    let bytes = write.size_with(|modify| {
        common = common && modify.key().as_encoded().starts_with(prefix);
    });
    (bytes, if common { keyspace } else { region })
}

pub const LAST_CHANGE_TS: Feature = Feature::require(6, 5, 0);

type SVec<T> = SmallVec<[T; 4]>;

#[derive(Clone)]
pub enum SchedulerPool {
    Merged(ReadPoolHandle),
    Separated(SchedPool),
}

impl SchedulerPool {
    pub fn spawn<F>(
        &self,
        future: F,
        priority: CommandPri,
        keyspace_id: u32,
        cid: u64,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            SchedulerPool::Merged(handle) => handle.spawn(future, priority, keyspace_id, cid),
            SchedulerPool::Separated(pool) => pool
                .spawn(future, priority, keyspace_id, cid)
                .map_err(ReadPoolError::from),
        }
    }

    pub fn scale_pool_size(&self, new_size: usize) {
        match self {
            SchedulerPool::Separated(SchedPool::Tokio { handle, .. }) => {
                handle.scale_pool_size(new_size)
            }
            SchedulerPool::Separated(SchedPool::Yatp { pool, .. }) => {
                pool.scale_pool_size(new_size)
            }
            SchedulerPool::Merged(_) => {
                warn!("cannot scale merged scheduler pool size, ignored.");
            }
        }
    }
}

/// Task is a running command.
pub(super) struct Task {
    pub(super) cid: u64,
    pub(super) tracker: TrackerToken,
    pub(super) trace_ctx: TraceContext,
    pub(super) cmd: Command,
    pub(super) extra_op: ExtraOp,
}

impl Task {
    /// Creates a task for a running command.
    pub(super) fn new(
        cid: u64,
        tracker: TrackerToken,
        trace_ctx: TraceContext,
        cmd: Command,
    ) -> Task {
        Task {
            cid,
            tracker,
            trace_ctx,
            cmd,
            extra_op: ExtraOp::Noop,
        }
    }
}

struct CmdTimer {
    tag: CommandKind,
    begin: Instant,
}

fn can_move_to_in_memory_pessimistic_lock_table(to_be_write: &WriteData) -> bool {
    // The in-memory lock table stores `PessimisticLock` structs only. Shared
    // pessimistic lock acquisition goes through `MvccTxn::put_shared_locks`,
    // which emits `Modify::PutLock(..., SharedLocks::to_bytes())`.
    // Reject those modifies here so shared locks always fall back to raft
    // proposal and are persisted by every peer.
    to_be_write
        .modifies
        .iter()
        .all(|modify| matches!(modify, Modify::PessimisticLock(..)))
}

impl Drop for CmdTimer {
    fn drop(&mut self) {
        SCHED_HISTOGRAM_VEC_STATIC
            .get(self.tag)
            .observe(self.begin.saturating_elapsed_secs());
    }
}

// It stores context of a task.
struct TaskContext {
    task: Option<Task>,

    lock: Lock,
    cb: Option<SchedulerTaskCallback>,
    pr: Option<ProcessResult>,
    woken_up_resumable_lock_requests: SVec<Box<LockWaitEntry>>,
    // The one who sets `owned` from false to true is allowed to take
    // `cb` and `pr` safely.
    owned: AtomicBool,
    write_bytes: usize,
    keyspace_id: u32,
    tag: CommandKind,
    // End the request's latch wait at acquisition or the first early error.
    latch_timer: Instant,
    latch_wait_recorded: bool,
    // Total duration of a command.
    _cmd_timer: CmdTimer,
}

impl TaskContext {
    fn new(
        mut task: Task,
        cb: SchedulerTaskCallback,
        prepared_latches: Option<Lock>,
    ) -> TaskContext {
        let tag = task.cmd.tag();
        let keyspace_id = task.cmd.ctx().get_keyspace_id();
        let lock = prepared_latches.unwrap_or_else(|| task.cmd.gen_lock());
        task.cmd.ctx_mut().set_keyspace_id(lock.keyspace_id); // keyspace_id may be fixed in `Lock::new`.

        // The initial locks should be either all acquired or all not acquired.
        assert!(lock.owned_count == 0 || lock.owned_count == lock.required_hashes.len());
        // Write command should acquire write lock.
        if !task.cmd.readonly() && !lock.is_write_lock() {
            panic!("write lock is expected for command {}", task.cmd);
        }
        let write_bytes = if lock.is_write_lock() {
            task.cmd.write_bytes()
        } else {
            0
        };

        TaskContext {
            task: Some(task),
            lock,
            cb: Some(cb),
            pr: None,
            woken_up_resumable_lock_requests: smallvec![],
            owned: AtomicBool::new(false),
            write_bytes,
            keyspace_id,
            tag,
            latch_timer: Instant::now(),
            latch_wait_recorded: false,
            _cmd_timer: CmdTimer {
                tag,
                begin: Instant::now(),
            },
        }
    }

    fn on_schedule(&mut self) {
        let elapsed = self.latch_timer.saturating_elapsed();
        SCHED_LATCH_HISTOGRAM_VEC
            .get(self.tag)
            .observe(duration_to_sec(elapsed));
        self.record_latch_wait(elapsed);
    }

    // An early response can leave this context queued until the latch is
    // released. Do not charge that post-response wait again on wakeup.
    fn record_latch_wait(&mut self, elapsed: Duration) {
        if self.latch_wait_recorded {
            return;
        }
        self.latch_wait_recorded = true;
        if let Some(task) = &self.task {
            GLOBAL_TRACKERS.with_tracker(task.tracker, |tracker| {
                tracker.metrics.latch_wait_nanos = tracker
                    .metrics
                    .latch_wait_nanos
                    .saturating_add(elapsed.as_nanos() as u64);
            });
        }
    }

    // Try to own this TaskContext by setting `owned` from false to true.
    // Returns whether it succeeds to own the TaskContext.
    fn try_own(&self) -> bool {
        self.owned
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
    }
}

pub enum SchedulerTaskCallback {
    NormalRequestCallback(StorageCallback),
    LockKeyCallbacks(Vec<PessimisticLockKeyCallback>),
}

impl SchedulerTaskCallback {
    fn execute(self, pr: ProcessResult) {
        match self {
            Self::NormalRequestCallback(cb) => cb.execute(pr),
            Self::LockKeyCallbacks(cbs) => match pr {
                ProcessResult::Failed { err }
                | ProcessResult::PessimisticLockRes { res: Err(err) } => {
                    let err = SharedError::from(err);
                    for cb in cbs {
                        cb(Err(err.clone()), false);
                    }
                }
                ProcessResult::PessimisticLockRes { res: Ok(v) } => {
                    assert_eq!(v.0.len(), cbs.len());
                    for (res, cb) in v.0.into_iter().zip(cbs) {
                        cb(Ok(res), false)
                    }
                }
                _ => unreachable!(),
            },
        }
    }

    fn unwrap_normal_request_callback(self) -> StorageCallback {
        match self {
            Self::NormalRequestCallback(cb) => cb,
            _ => panic!(""),
        }
    }
}

enum TooBusyReason {
    Global,
    Keyspace,
    FlowControl,
}

struct SchedulerInner<L: LockManager> {
    // slot_id -> { cid -> `TaskContext` } in the slot.
    // Contexts are boxed because each of the many slots usually holds at most
    // one task, and an inline table would retain several large contexts per
    // slot forever once the slot has been used.
    task_slots: Vec<CachePadded<Mutex<HashMap<u64, Box<TaskContext>>>>>,

    // write concurrency control
    latches: GlobalLatches,

    engine: Option<kvengine::Engine>,

    sched_pending_write_threshold: usize,
    sched_pending_write_threshold_per_keyspace: usize,

    // worker pool
    worker_pool: SchedulerPool,

    // background pool, introduced for deadline check tasks
    background_pool: Arc<tikv_util::worker_pool::WorkerPool>,

    // used to control write flow
    running_write_bytes: CachePadded<AtomicUsize>,
    running_write_bytes_by_keyspace: PapayaHashMap<u32, CachePadded<AtomicUsize>>,

    flow_controller: Arc<FlowController>,
    tenant_store_limiter: Option<Arc<TenantStoreLimiter>>,

    lock_mgr: L,

    concurrency_manager: ConcurrencyManager,

    extra_cf_scan_mode: AtomicCell<ExtraCfScanMode>,

    pipelined_pessimistic_lock: Arc<AtomicBool>,

    in_memory_pessimistic_lock: Arc<AtomicInMemoryPessimisticLockSetting>,

    enable_async_apply_prewrite: bool,
    max_txn_file_locks_per_region: Arc<AtomicUsize>,

    pessimistic_lock_wake_up_delay_duration_ms: Arc<AtomicU64>,
    in_memory_peer_size_limit: Arc<AtomicU64>,
    in_memory_instance_size_limit: Arc<AtomicU64>,

    resource_tag_factory: ResourceTagFactory,

    lock_wait_queues: LockWaitQueues<L>,

    feature_gate: FeatureGate,

    region_info_accessor: Option<RegionInfoAccessor>,

    txn_status_cache: TxnStatusCache,

    async_resolve_lock_task_tx: mpsc::Sender<AsyncResolveLockTask>,
    async_resolve_lock_batch_interval_us: Arc<AtomicU64>,
}

#[inline]
fn id_index(cid: u64) -> usize {
    cid as usize % TASKS_SLOTS_NUM
}

lazy_static::lazy_static! {
    static ref CMD_ID_ALLOC: CachePadded<AtomicU64> = CachePadded::new(AtomicU64::new(0));
}

impl<L: LockManager> SchedulerInner<L> {
    /// Generates the next command ID.
    #[inline]
    fn gen_id(&self) -> u64 {
        let id = CMD_ID_ALLOC.fetch_add(1, Ordering::Relaxed);
        id + 1
    }

    #[inline]
    fn get_task_slot(&self, cid: u64) -> MutexGuard<'_, HashMap<u64, Box<TaskContext>>> {
        self.task_slots[id_index(cid)].lock()
    }

    fn keyspace_running_write_bytes(&self, keyspace_id: u32) -> usize {
        let running_write_bytes_by_keyspace = self.running_write_bytes_by_keyspace.pin();
        running_write_bytes_by_keyspace
            .get(&keyspace_id)
            .map(|value| value.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    fn inc_running_write_bytes(&self, keyspace_id: u32, bytes: usize) -> (usize, usize) {
        let running_write_bytes =
            self.running_write_bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;

        let keyspace_write_bytes = if bytes == 0 {
            0
        } else {
            let running_write_bytes_by_keyspace = self.running_write_bytes_by_keyspace.pin();
            let counter = running_write_bytes_by_keyspace
                .get_or_insert_with(keyspace_id, || AtomicUsize::new(0).into());
            counter.fetch_add(bytes, Ordering::AcqRel) + bytes
        };

        (running_write_bytes, keyspace_write_bytes)
    }

    fn dec_running_write_bytes(&self, keyspace_id: u32, bytes: usize) -> (usize, usize) {
        let running_write_bytes = self.running_write_bytes.fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(running_write_bytes >= bytes);
        let running_write_bytes = running_write_bytes.saturating_sub(bytes);

        let keyspace_write_bytes = if bytes == 0 {
            0
        } else {
            let running_write_bytes_by_keyspace = self.running_write_bytes_by_keyspace.pin();
            let Some(counter) = running_write_bytes_by_keyspace.get(&keyspace_id) else {
                debug_assert!(false, "missing keyspace write bytes entry");
                return (running_write_bytes, 0);
            };
            let keyspace_write_bytes = counter.fetch_sub(bytes, Ordering::AcqRel);
            debug_assert!(keyspace_write_bytes >= bytes);
            // Keep entries even when they reach 0 to avoid races with concurrent increments
            // that would otherwise detach counters from the map.
            keyspace_write_bytes.saturating_sub(bytes)
        };

        (running_write_bytes, keyspace_write_bytes)
    }

    fn new_task_context(
        &self,
        task: Task,
        callback: SchedulerTaskCallback,
        prepared_latches: Option<Lock>,
    ) -> Box<TaskContext> {
        let tctx = TaskContext::new(task, callback, prepared_latches);
        let (running_write_bytes, _) =
            self.inc_running_write_bytes(tctx.keyspace_id, tctx.write_bytes);
        SCHED_WRITING_BYTES_GAUGE.set(running_write_bytes as i64);
        SCHED_CONTEXT_GAUGE.inc();
        Box::new(tctx)
    }

    fn dequeue_task_context(&self, cid: u64) -> Box<TaskContext> {
        let tctx = self.get_task_slot(cid).remove(&cid).unwrap();

        let (running_write_bytes, _) =
            self.dec_running_write_bytes(tctx.keyspace_id, tctx.write_bytes);
        SCHED_WRITING_BYTES_GAUGE.set(running_write_bytes as i64);
        SCHED_CONTEXT_GAUGE.dec();

        tctx
    }

    /// Try to own the corresponding task context and take the callback.
    ///
    /// If the task is been processing, it should be owned.
    /// If it has been finished, then it is not in the slot.
    /// In both cases, cb should be None. Otherwise, cb should be some.
    fn try_own_and_take_cb(&self, cid: u64) -> Option<SchedulerTaskCallback> {
        self.get_task_slot(cid).get_mut(&cid).and_then(|tctx| {
            if !tctx.try_own() {
                return None;
            }
            tctx.record_latch_wait(tctx.latch_timer.saturating_elapsed());
            tctx.cb.take()
        })
    }

    fn take_task_cb(&self, cid: u64) -> Option<SchedulerTaskCallback> {
        self.get_task_slot(cid)
            .get_mut(&cid)
            .map(|tctx| tctx.cb.take())
            .unwrap_or(None)
    }

    fn store_lock_changes(
        &self,
        cid: u64,
        woken_up_resumable_lock_requests: SVec<Box<LockWaitEntry>>,
    ) {
        self.get_task_slot(cid)
            .get_mut(&cid)
            .map(move |tctx| {
                assert!(tctx.woken_up_resumable_lock_requests.is_empty());
                tctx.woken_up_resumable_lock_requests = woken_up_resumable_lock_requests;
            })
            .unwrap();
    }

    fn too_busy(
        &self,
        keyspace_id: u32,
        region_id: u64,
        can_use_cleanup_reserve: bool,
    ) -> Option<TooBusyReason> {
        fail_point!("txn_scheduler_busy", |_| Some(TooBusyReason::Global));
        if self.running_write_bytes.load(Ordering::Acquire) >= self.sched_pending_write_threshold {
            return Some(TooBusyReason::Global);
        }
        if !can_use_cleanup_reserve
            && self.keyspace_running_write_bytes(keyspace_id)
                >= self.sched_pending_write_threshold_per_keyspace
        {
            return Some(TooBusyReason::Keyspace);
        }
        if self.flow_controller.should_drop(region_id) {
            return Some(TooBusyReason::FlowControl);
        }
        None
    }

    /// Tries to acquire all the required latches for a command when waken up by
    /// another finished command.
    ///
    /// Returns a deadline error if the deadline is exceeded. Returns the `Task`
    /// if all latches are acquired, returns `None` otherwise.
    fn acquire_lock_on_wakeup(
        &self,
        cid: u64,
    ) -> Result<Option<Task>, (u64 /* region_id */, StorageError)> {
        let mut task_slot = self.get_task_slot(cid);
        let tctx = task_slot.get_mut(&cid).unwrap_or_else(|| {
            panic!("cid {} not in task slot", cid);
        });
        if self.latches.acquire(&mut tctx.lock, cid) {
            // Check deadline early.
            // TODO: implement a fast path to release without acquiring the latch.
            if let Err(e) = tctx.task.as_ref().unwrap().cmd.deadline().check() {
                SCHED_STAGE_COUNTER_VEC
                    .get(tctx.tag)
                    .wakeup_deadline_exceeded
                    .inc();
                txn_debug!(
                    trace_event::types::Category::WriteDetails,
                    "acquire_lock_on_wakeup: deadline exceeded";
                    "cid" => cid, "lock" => ?tctx.lock
                );
                return Err((tctx.lock.region_id, e.into()));
            }
            tctx.on_schedule();
            return Ok(tctx.task.take());
        }
        Ok(None)
    }

    fn dump_wait_for_entries(
        &self,
        filter: Option<Box<dyn Fn(&WaitForEntry) -> bool + Send>>,
        cb: waiter_manager::Callback,
    ) {
        self.lock_mgr.dump_wait_for_entries(filter, cb);
    }

    fn scale_pool_size(&self, pool_size: usize) {
        self.worker_pool.scale_pool_size(pool_size);
    }

    /// Spawn a task in the background pool with monitoring
    fn spawn_background<F>(&self, f: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.background_pool.spawn(async move {
            SCHED_BACKGROUND_POOL_RUNNING_TASKS_GAUGE.inc();
            f.await;
            SCHED_BACKGROUND_POOL_RUNNING_TASKS_GAUGE.dec();
        });
    }
}

/// Scheduler which schedules the execution of `storage::Command`s.
#[derive(Clone)]
pub struct Scheduler<E: Engine, L: LockManager> {
    inner: Arc<SchedulerInner<L>>,
    // The engine can be fetched from the thread local storage of scheduler threads.
    // So, we don't store the engine here.
    _engine: PhantomData<E>,
}

unsafe impl<E: Engine, L: LockManager> Send for Scheduler<E, L> {}

impl<E: Engine, L: LockManager> Scheduler<E, L> {
    fn mark_txn_file_pessimistic_locks_deleted(
        start_ts: TimeStamp,
        pessimistic_locks: &mut raftstore::store::PeerPessimisticLocks,
    ) -> Vec<Key> {
        let mut removed_pessimistic_locks = vec![];
        for (key, (lock, deleted)) in &mut *pessimistic_locks {
            if lock.start_ts == start_ts && !*deleted {
                removed_pessimistic_locks.push(key.clone());
                *deleted = true;
            }
        }
        removed_pessimistic_locks
    }

    /// Creates a scheduler.
    pub(in crate::storage) fn new<R: FlowStatsReporter>(
        engine: E,
        lock_mgr: L,
        concurrency_manager: ConcurrencyManager,
        config: &Config,
        dynamic_configs: DynamicConfigs,
        flow_controller: Arc<FlowController>,
        _reporter: R,
        resource_tag_factory: ResourceTagFactory,
        feature_gate: FeatureGate,
        scheduler_pool: SchedulerPool,
        region_info_accessor: Option<RegionInfoAccessor>,
    ) -> Self {
        let t = Instant::now_coarse();
        let mut task_slots = Vec::with_capacity(TASKS_SLOTS_NUM);
        for _ in 0..TASKS_SLOTS_NUM {
            task_slots.push(Mutex::new(Default::default()).into());
        }

        let lock_wait_queues = LockWaitQueues::new(lock_mgr.clone());
        let background_pool = {
            let engine_for_background = Arc::new(std::sync::Mutex::new(engine.clone()));
            let props = tikv_util::thread_group::current_properties();
            tokio::runtime::Builder::new_multi_thread()
                .thread_name_fn(move || {
                    static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
                    let id = ATOMIC_ID.fetch_add(1, Ordering::SeqCst);
                    format!("sched-background-{}", id)
                })
                .worker_threads(config.scheduler_background_worker_pool_size)
                .after_start_wrapper(move || {
                    let engine = engine_for_background.lock().unwrap().clone();
                    set_tls_engine(engine);
                    tikv_util::thread_group::set_properties(props.clone());
                })
                .before_stop_wrapper(|| unsafe { destroy_tls_engine::<E>() })
                .enable_all()
                .build()
                .unwrap()
        };

        let sched_pending_write_threshold = config.scheduler_pending_write_threshold.0 as usize;
        let sched_pending_write_threshold_per_keyspace =
            per_keyspace_pending_write_threshold(sched_pending_write_threshold);
        let concrete_engine = engine.get_kvengine();
        let tenant_store_limiter = match flow_controller.as_ref() {
            FlowController::Cloud(store) if store.enabled() => {
                let controller = TenantStoreLimiter::new(
                    store.clone(),
                    &config.flow_control.tenant_aware_mode,
                    config.flow_control.tenant_aware_burst_window.0,
                    sched_pending_write_threshold,
                );
                if controller.needs_pressure_refresh() {
                    if let Some(engine) = concrete_engine.as_ref() {
                        engine.refresh_store_memtable_pressure();
                    }
                }
                Some(controller)
            }
            _ => None,
        };
        let async_resolve_lock_batch_interval_us = Arc::new(AtomicU64::new(duration_to_micros(
            config.scheduler_async_resolve_lock_batch_interval.0,
        )));
        let (batch_resolve_worker, async_resolve_lock_task_tx) =
            BatchAsyncResolveWorker::new(async_resolve_lock_batch_interval_us.clone());
        let inner = Arc::new(SchedulerInner {
            task_slots,
            latches: GlobalLatches::new(config.scheduler_concurrency),
            engine: concrete_engine,
            running_write_bytes: AtomicUsize::new(0).into(),
            running_write_bytes_by_keyspace: PapayaHashMap::new(),
            sched_pending_write_threshold,
            sched_pending_write_threshold_per_keyspace,
            worker_pool: scheduler_pool,
            background_pool: Arc::new(background_pool.into()),
            lock_mgr,
            concurrency_manager,
            extra_cf_scan_mode: AtomicCell::new(config.extra_cf_scan_mode()),
            pipelined_pessimistic_lock: dynamic_configs.pipelined_pessimistic_lock,
            in_memory_pessimistic_lock: dynamic_configs.in_memory_pessimistic_lock,
            enable_async_apply_prewrite: config.enable_async_apply_prewrite,
            max_txn_file_locks_per_region: Arc::new(AtomicUsize::new(
                config.max_txn_file_locks_per_region,
            )),
            pessimistic_lock_wake_up_delay_duration_ms: dynamic_configs.wake_up_delay_duration_ms,
            in_memory_peer_size_limit: dynamic_configs.in_memory_peer_size_limit,
            in_memory_instance_size_limit: dynamic_configs.in_memory_instance_size_limit,
            flow_controller,
            tenant_store_limiter,
            resource_tag_factory,
            lock_wait_queues,
            feature_gate,
            region_info_accessor,
            txn_status_cache: TxnStatusCache::new(config.txn_status_cache_capacity),
            async_resolve_lock_task_tx,
            async_resolve_lock_batch_interval_us,
        });

        slow_log!(
            t.saturating_elapsed(),
            "initialized the transaction scheduler"
        );
        let scheduler = Scheduler {
            inner,
            _engine: PhantomData,
        };
        scheduler.spawn_async_batch_resolve_loop(batch_resolve_worker);
        scheduler.spawn_tenant_store_limiter_loop();
        scheduler
    }

    fn spawn_tenant_store_limiter_loop(&self) {
        let Some(controller) = self.inner.tenant_store_limiter.as_ref() else {
            return;
        };
        let controller = Arc::downgrade(controller);
        let engine = self.inner.engine.clone();
        let background_pool = self.inner.background_pool.handle();
        self.inner.spawn_background(async move {
            let mut next_refresh = std::time::Instant::now();
            let mut refresh_task = None;
            while let Some(controller) = controller.upgrade() {
                let now = std::time::Instant::now();
                if now >= next_refresh
                    && refresh_task
                        .as_ref()
                        .is_none_or(tokio::task::JoinHandle::is_finished)
                    && controller.needs_pressure_refresh()
                {
                    if let Some(engine) = engine.as_ref() {
                        let engine = engine.clone();
                        // Keep only one sample in flight. Token service must
                        // continue while the Store scan is running.
                        refresh_task = Some(background_pool.spawn_blocking(move || {
                            engine.refresh_store_memtable_pressure();
                        }));
                    }
                    next_refresh = now + Duration::from_secs(1);
                }
                controller.tick();
                // Debt repayment needs finer wakeups than the 100 ms policy
                // interval; the controller also wakes on newly queued work.
                controller.wait_for_tick().await;
            }
        });
    }

    /// Returns the requested Store-limiter mode for this scheduler instance.
    pub fn tenant_store_limiter_mode(&self) -> &'static str {
        self.inner
            .tenant_store_limiter
            .as_ref()
            .map_or("legacy", |controller| controller.mode())
    }

    /// Changes the tenant-aware policy without replacing the request ledger.
    /// The controller drains existing accounting before switching enforcement.
    pub fn set_tenant_store_limiter_mode(&self, mode: &str) -> Result<(), String> {
        self.update_tenant_store_limiter_config(Some(mode), None)
    }

    /// Returns this scheduler's effective bucket window, if it has a
    /// controller.
    #[cfg(test)]
    pub fn tenant_store_limiter_burst_window(&self) -> Option<Duration> {
        self.inner
            .tenant_store_limiter
            .as_ref()
            .map(|controller| controller.burst_window())
    }

    /// Applies tenant Store limiting options together.
    pub fn update_tenant_store_limiter_config(
        &self,
        mode: Option<&str>,
        burst: Option<Duration>,
    ) -> Result<(), String> {
        if burst.is_some_and(|v| !(Duration::from_millis(1)..=Duration::from_secs(1)).contains(&v))
        {
            return Err("tenant-aware-burst-window must be between 1ms and 1s".to_owned());
        }
        let Some(controller) = self.inner.tenant_store_limiter.as_ref() else {
            return if mode.is_none_or(|value| value == "legacy") {
                Ok(())
            } else {
                Err("tenant-aware Store limiting requires an enabled StoreLimiter".to_owned())
            };
        };
        controller.update_config(mode, burst)
    }

    pub fn dump_wait_for_entries(
        &self,
        filter: Option<Box<dyn Fn(&WaitForEntry) -> bool + Send>>,
        cb: waiter_manager::Callback,
    ) {
        self.inner.dump_wait_for_entries(filter, cb);
    }

    pub fn scale_pool_size(&self, pool_size: usize) {
        self.inner.scale_pool_size(pool_size);
    }

    /// Returns the EXTRA_CF scan mode used by new commands on this scheduler.
    pub fn extra_cf_scan_mode(&self) -> ExtraCfScanMode {
        self.inner.extra_cf_scan_mode.load()
    }

    /// Updates the EXTRA_CF scan mode for new commands on this scheduler.
    /// Commands already being processed keep the mode captured in their
    /// `WriteContext`.
    pub fn set_extra_cf_scan_mode(&self, mode: ExtraCfScanMode) {
        self.inner.extra_cf_scan_mode.store(mode);
    }

    pub fn get_max_txn_file_locks_per_region(&self) -> usize {
        self.inner
            .max_txn_file_locks_per_region
            .load(Ordering::Relaxed)
    }

    pub fn set_max_txn_file_locks_per_region(&self, limit: usize) {
        self.inner
            .max_txn_file_locks_per_region
            .store(limit, Ordering::Relaxed);
    }

    pub fn get_async_resolve_lock_batch_interval(&self) -> Duration {
        Duration::from_micros(
            self.inner
                .async_resolve_lock_batch_interval_us
                .load(Ordering::Relaxed),
        )
    }

    pub fn set_async_resolve_lock_batch_interval(&self, interval: Duration) {
        self.inner
            .async_resolve_lock_batch_interval_us
            .store(duration_to_micros(interval), Ordering::Relaxed);
    }

    pub(in crate::storage) fn run_cmd(&self, cmd: Command, callback: StorageCallback) {
        txn_debug!(
            trace_event::types::Category::ReqResp,
            "Scheduler::run_cmd";
            "cmd" => ?cmd, "region_id" => cmd.ctx().get_region_id(),
            "request_source" => cmd.ctx().get_request_source()
        );

        let region_id = cmd.ctx().get_region_id();
        let keyspace_id = cmd.ctx().get_keyspace_id();
        // write flow control
        if cmd.need_flow_control() {
            // Let a cleanup command reach preparation despite its tenant's
            // ordinary load. The Store-wide scheduler guard still applies, and
            // the write must actually release a lock to use the Store reserve.
            let can_use_cleanup_reserve = cmd.is_lock_cleanup()
                && self
                    .inner
                    .tenant_store_limiter
                    .as_ref()
                    .is_some_and(|limiter| limiter.uses_pending_queue());
            if let Some(reason) =
                self.inner
                    .too_busy(keyspace_id, region_id, can_use_cleanup_reserve)
            {
                SCHED_TOO_BUSY_COUNTER_VEC.get(cmd.tag()).inc();
                txn_debug!(
                    trace_event::types::Category::ReqResp,
                    "Scheduler::run_cmd flow control rejected";
                    "cmd" => ?cmd, "region_id" => cmd.ctx().get_region_id()
                );
                match reason {
                    TooBusyReason::Global => {
                        SCHED_TOO_BUSY_REASON_COUNTER_VEC.global.inc();
                    }
                    TooBusyReason::Keyspace => {
                        SCHED_TOO_BUSY_REASON_COUNTER_VEC.keyspace.inc();
                    }
                    TooBusyReason::FlowControl => {}
                }
                callback.execute(ProcessResult::Failed {
                    err: StorageError::from(StorageErrorInner::SchedTooBusy),
                });
                return;
            }
        }

        // Workaround for the issue that the pending command is keep increasing, when
        // there is no leader in raft group.
        if let Err(err) = self.check_leader(region_id) {
            callback.execute(ProcessResult::Failed {
                err: StorageError::from(StorageErrorInner::Kv(err)),
            });
            return;
        }

        self.schedule_command(
            None,
            cmd,
            SchedulerTaskCallback::NormalRequestCallback(callback),
            None,
        );
    }

    pub(in crate::storage) fn apply_async_resolve_lock_config(&self, cmd: Command) -> Command {
        if self.get_async_resolve_lock_batch_interval().is_zero() {
            if let Command::ResolveLockAsync(cmd) = cmd {
                return Command::ResolveLockReadPhase(ResolveLockReadPhase {
                    ctx: cmd.ctx,
                    deadline: cmd.deadline,
                    txn_status: cmd.txn_status,
                    scan_key: None,
                    is_background: false,
                });
            }
        }
        cmd
    }

    fn check_leader(&self, region_id: u64) -> kv::Result<()> {
        if let Some(region_info_accessor) = self.inner.region_info_accessor.as_ref() {
            let region = region_info_accessor.find_region_by_id(region_id);
            if let Some(region) = region {
                let is_leader = fail::eval("check_leader_peer_is_leader", |t| {
                    t.and_then(|s: String| s.parse::<bool>().ok())
                })
                .flatten()
                .unwrap_or(region.is_leader());
                // Let Snap trigger a cold-follower probe or campaign.
                if is_leader || region.is_cold_peer {
                    return Ok(());
                }
                let mut not_leader_err = kvproto::errorpb::Error::default();
                not_leader_err.mut_not_leader().set_region_id(region_id);
                if let Some(leader) = region.leader_peer() {
                    not_leader_err.mut_not_leader().set_leader(leader.clone());
                }
                return Err(kv::ErrorInner::Request(not_leader_err).into());
            }
            let mut not_found_err = kvproto::errorpb::Error::default();
            not_found_err
                .mut_region_not_found()
                .set_region_id(region_id);
            return Err(kv::ErrorInner::Request(not_found_err).into());
        }
        Ok(())
    }

    /// Releases all the latches held by a command.
    fn release_latches(
        &self,
        lock: Lock,
        cid: u64,
        keep_latches_for_next_cmd: Option<(u64, &Lock)>,
    ) {
        let wakeup_list = self
            .inner
            .latches
            .release(&lock, cid, keep_latches_for_next_cmd);
        for w in wakeup_list {
            if w.in_waiting_list {
                self.try_to_wake_up(w.cid);
            } else {
                self.fast_fail_wake_up(w);
            }
        }
    }

    fn schedule_command(
        &self,
        specified_cid: Option<u64>,
        cmd: Command,
        callback: SchedulerTaskCallback,
        prepared_latches: Option<Lock>,
    ) {
        let cid = specified_cid.unwrap_or_else(|| self.inner.gen_id());
        let tracker = get_tls_tracker_token();
        txn_debug!(
            trace_event::types::Category::ReqResp,
            "received new command";
            "cid" => cid, "cmd" => ?cmd, "tracker" => ?tracker,
            "source" => cmd.ctx().get_request_source()
        );
        #[cfg(feature = "debug-trace-txn-tasks")]
        crate::storage::txn::debug::trace_txn_task(cid, &cmd);

        let tag = cmd.tag();
        let priority_tag = get_priority_tag(cmd.priority());
        SCHED_STAGE_COUNTER_VEC.get(tag).new.inc();
        SCHED_COMMANDS_PRI_COUNTER_VEC_STATIC
            .get(priority_tag)
            .inc();

        let region_id = cmd.ctx().get_region_id();
        tikv_util::set_current_region(region_id);
        if cmd.can_build_txn_file() {
            self.build_and_schedule_txn_file_cmd(tag, cid, cmd, callback, prepared_latches);
            return;
        }
        let ts = cmd.ts().into_inner();
        let mut task_slot = self.inner.get_task_slot(cid);
        let trace_id = get_tls_trace_ctx();
        let tctx = task_slot.entry(cid).or_insert_with(|| {
            self.inner.new_task_context(
                Task::new(cid, tracker, trace_id, cmd),
                callback,
                prepared_latches,
            )
        });
        tctx.lock.set_region_id_start_ts(region_id, ts);

        if self.inner.latches.acquire(&mut tctx.lock, cid) {
            fail_point!("txn_scheduler_acquire_success");
            tctx.on_schedule();
            let task = tctx.task.take().unwrap();
            drop(task_slot);
            self.execute(task);
            return;
        }
        let task = tctx.task.as_ref().unwrap();
        let deadline = task.cmd.deadline();
        let cmd_ctx = task.cmd.ctx().clone();
        self.fail_fast_or_check_deadline(cid, tag, cmd_ctx, deadline);
        fail_point!("txn_scheduler_acquire_fail");
    }

    fn fail_fast_or_check_deadline(
        &self,
        cid: u64,
        tag: CommandKind,
        cmd_ctx: Context,
        deadline: Deadline,
    ) {
        let sched = self.clone();
        // Spawn the task in the background pool
        // There is no cancellation for deadline check tasks, they can pile up
        // even if the tasks already finished successfully. See
        // cloud-storage-engine#2516 for more details
        self.inner.spawn_background(async move {
            match unsafe {
                with_tls_engine(|engine: &mut E| engine.precheck_write_with_ctx(&cmd_ctx))
            } {
                // Precheck failed, try to return err early.
                Err(e) => {
                    let cb = sched.inner.try_own_and_take_cb(cid);
                    // The task is not processing or finished currently. It's safe
                    // to response early here. In the future, the task will be waked up
                    // and it will finished with DeadlineExceeded error.
                    // As the cb is taken here, it will not be executed anymore.
                    if let Some(cb) = cb {
                        let pr = ProcessResult::Failed {
                            err: StorageError::from(e),
                        };
                        Self::early_response(
                            cid,
                            cb,
                            pr,
                            tag,
                            CommandStageKind::precheck_write_err,
                        );
                    }
                }
                Ok(()) => {
                    SCHED_STAGE_COUNTER_VEC.get(tag).precheck_write_ok.inc();
                    // Check deadline in background.
                    GLOBAL_TIMER_HANDLE
                        .delay(deadline.to_std_instant())
                        .compat()
                        .await
                        .unwrap();
                    let cb = sched.inner.try_own_and_take_cb(cid);
                    if let Some(cb) = cb {
                        cb.execute(ProcessResult::Failed {
                            err: StorageErrorInner::DeadlineExceeded.into(),
                        })
                    }
                }
            }
        });
    }

    /// Tries to acquire all the necessary latches. If all the necessary latches
    /// are acquired, the method initiates a get snapshot operation for further
    /// processing.
    fn try_to_wake_up(&self, cid: u64) {
        match self.inner.acquire_lock_on_wakeup(cid) {
            Ok(Some(task)) => {
                fail_point!("txn_scheduler_try_to_wake_up");
                self.execute(task);
            }
            Ok(None) => {}
            Err((region_id, err)) => {
                // Spawn the finish task to the pool to avoid stack overflow
                // when many queuing tasks fail successively.
                let this = self.clone();
                // Force spawn, otherwise we may directly invoke `finish_with_err`.
                self.force_spawn(
                    async move {
                        tikv_util::set_current_region(region_id);
                        this.finish_with_err(cid, err);
                    },
                    // This is an internal error completion task. It is not
                    // associated with a request context that should affect
                    // keyspace fairness.
                    DEFAULT_KEYSPACE_ID,
                    cid,
                );
            }
        }
    }

    /// Wake up the task NOT in waiting list with fast fail.
    fn fast_fail_wake_up(&self, task: WakeupTask) {
        debug_assert!(!task.in_waiting_list);
        let cid = task.cid;
        let (tag, deadline) = match task.deadline {
            Some(deadline) => (CommandKind::unknown, deadline),
            None => {
                let task_slot = self.inner.get_task_slot(cid);
                let tctx = task_slot.get(&cid).unwrap_or_else(|| {
                    panic!("cid {} is not in the slot", cid);
                });
                (tctx.tag, tctx.task.as_ref().unwrap().cmd.deadline())
            }
        };

        if let Err(e) = deadline.check() {
            SCHED_STAGE_COUNTER_VEC
                .get(tag)
                .wakeup_deadline_exceeded
                .inc();
            debug!("fast_wake_up: deadline exceeded"; "cid" => cid);
            self.finish_with_err_without_release_latch(cid, e);
            return;
        }

        self.try_to_wake_up(cid);
    }

    fn schedule_awakened_pessimistic_locks(
        &self,
        specified_cid: Option<u64>,
        prepared_latches: Option<Lock>,
        mut awakened_entries: SVec<Box<LockWaitEntry>>,
    ) {
        let key_callbacks: Vec<_> = awakened_entries
            .iter_mut()
            .map(|i| i.key_cb.take().unwrap().into_inner())
            .collect();

        let cmd = commands::AcquirePessimisticLockResumed::from_lock_wait_entries(awakened_entries);

        // TODO: Make flow control take effect on this thing.
        self.schedule_command(
            specified_cid,
            cmd.into(),
            SchedulerTaskCallback::LockKeyCallbacks(key_callbacks),
            prepared_latches,
        );
    }

    // pub for test
    pub fn get_sched_pool(&self) -> &SchedulerPool {
        &self.inner.worker_pool
    }

    fn try_spawn<F>(&self, f: F, priority: CommandPri, keyspace_id: u32, cid: u64, tag: CommandKind)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if let Err(err) = self.get_sched_pool().spawn(f, priority, keyspace_id, cid) {
            txn_debug!(trace_event::types::Category::WriteDetails, "try spawn task failed"; "cid" => cid, "err" => ?err);
            SCHED_TOO_BUSY_COUNTER_VEC.get(tag).inc();
            self.finish_with_err(cid, StorageError::from(StorageErrorInner::SchedTooBusy));
        }
    }

    pub fn force_spawn<F>(&self, f: F, keyspace_id: u32, cid: u64)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // Spawn high priority task must succeed.
        self.get_sched_pool()
            .spawn(f, CommandPri::High, keyspace_id, cid)
            .unwrap()
    }

    /// Executes the task in the sched pool.
    fn execute(&self, mut task: Task) {
        set_tls_tracker_token(task.tracker);
        set_tls_trace_ctx(task.trace_ctx.clone());
        txn_debug!(
            trace_event::types::Category::WriteDetails,
            "Scheduler::execute";
            "cid" => task.cid, "cmd" => ?task.cmd, "region_id" => task.cmd.ctx().get_region_id(), "tracker" => ?task.tracker
        );
        let sched = self.clone();
        let pri = task.cmd.priority();
        let keyspace_id = task.cmd.ctx().get_keyspace_id();
        let cid = task.cid;
        let tag = task.cmd.tag();
        self.try_spawn(TrackedFuture::new(
            async move {
                fail_point!("scheduler_start_execute");
                if sched.check_task_deadline_exceeded(&task) {
                    return;
                }

                SCHED_STAGE_COUNTER_VEC.get(tag).snapshot.inc();

                if !task.cmd.readonly() {
                    // TiDB may incorrectly set `replica_read` to true when retrying even for
                    // write commands. So we fix the flags here.
                    // See https://github.com/tidbcloud/cloud-storage-engine/issues/1211.
                    let ctx = task.cmd.ctx_mut();
                    ctx.set_replica_read(false);
                    ctx.set_stale_read(false);
                }

                let snap_ctx = SnapContext {
                    pb_ctx: task.cmd.ctx(),
                    ..Default::default()
                };
                // The program is currently in scheduler worker threads.
                // Safety: `self.inner.worker_pool` should ensure that a TLS engine exists.
                match unsafe { with_tls_engine(|engine: &mut E| kv::snapshot(engine, snap_ctx)) }
                    .await
                {
                    Ok(snapshot) => {
                        SCHED_STAGE_COUNTER_VEC.get(tag).snapshot_ok.inc();
                        let term = snapshot.ext().get_term();
                        let extra_op = snapshot.ext().get_txn_extra_op();
                        if !sched
                            .inner
                            .get_task_slot(task.cid)
                            .get(&task.cid)
                            .unwrap()
                            .try_own()
                        {
                            sched.finish_with_err(task.cid, StorageErrorInner::DeadlineExceeded);
                            return;
                        }

                        if let Some(term) = term {
                            task.cmd.ctx_mut().set_term(term.get());
                        }
                        task.extra_op = extra_op;

                        txn_debug!(
                            trace_event::types::Category::WriteDetails,
                            "process cmd with snapshot";
                            "cid" => task.cid, "term" => ?term, "extra_op" => ?extra_op, "tracker" => ?task.tracker
                        );
                        // Box this future. Inlined, it makes the spawned task about ten times
                        // larger, and each wrapper on the way into the pool copies the task
                        // on the calling RPC thread.
                        Box::pin(sched.process(snapshot, task)).await;
                    }
                    Err(err) => {
                        SCHED_STAGE_COUNTER_VEC.get(tag).snapshot_err.inc();

                        txn_debug!(trace_event::types::Category::WriteDetails, "get snapshot failed"; "cid" => task.cid, "err" => ?err);
                        sched.finish_with_err(task.cid, Error::from(err));
                    }
                }
            }),
            pri,
            keyspace_id,
            cid,
            tag,
        );
    }

    /// Calls the callback with an error.
    fn finish_with_err<ER>(&self, cid: u64, err: ER)
    where
        StorageError: From<ER>,
    {
        self.finish_with_err_opt(cid, err, true);
    }

    fn finish_with_err_without_release_latch<ER>(&self, cid: u64, err: ER)
    where
        StorageError: From<ER>,
    {
        self.finish_with_err_opt(cid, err, false);
    }

    fn finish_with_err_opt<ER>(&self, cid: u64, err: ER, release_latch: bool)
    where
        StorageError: From<ER>,
    {
        let err = StorageError::from(err);
        #[cfg(feature = "debug-trace-txn-tasks")]
        crate::storage::txn::debug::trace_txn_task_error(cid, &err);

        let mut tctx = self.inner.dequeue_task_context(cid);
        tctx.record_latch_wait(tctx.latch_timer.saturating_elapsed());
        let tracker = tctx.task.as_ref().map(|t| t.tracker);
        txn_debug!(
            trace_event::types::Category::ReqResp,
            "write command finished with error";
            "cid" => cid, "err" => ?err, "tracker" => ?tracker
        );
        SCHED_STAGE_COUNTER_VEC.get(tctx.tag).error.inc();

        let pr = ProcessResult::Failed { err };
        if let Some(cb) = tctx.cb {
            cb.execute(pr);
        }

        if !tctx.woken_up_resumable_lock_requests.is_empty() {
            self.put_back_lock_wait_entries(tctx.woken_up_resumable_lock_requests);
        }

        if release_latch {
            self.release_latches(tctx.lock, cid, None);
        }
    }

    /// Event handler for the success of read.
    ///
    /// If a next command is present, continues to execute; otherwise, delivers
    /// the result to the callback.
    fn on_read_finished(&self, cid: u64, pr: ProcessResult, tag: CommandKind) {
        SCHED_STAGE_COUNTER_VEC.get(tag).read_finish.inc();

        txn_debug!(
            trace_event::types::Category::ReqResp,
            "Scheduler::on_read_finished";
            "cid" => cid, "tag" => ?tag, "result" => ?pr
        );
        let tctx = self.inner.dequeue_task_context(cid);
        match pr {
            ProcessResult::NextCommand { cmd } => {
                SCHED_STAGE_COUNTER_VEC.get(tag).next_cmd.inc();
                self.schedule_command(None, cmd, tctx.cb.unwrap(), None);
            }
            ProcessResult::AsyncResolveLockTask { task } => {
                let pr = match self.inner.async_resolve_lock_task_tx.try_send(task) {
                    Ok(()) => {
                        // Foreground success means the async resolve signal is
                        // enqueued to TiKV's background worker, not that the
                        // lock has been resolved or that later background
                        // processing is guaranteed to succeed.
                        ASYNC_RESOLVE_LOCK_DISPATCH_COUNTER_VEC_STATIC
                            .get(AsyncResolveLockDispatchResult::ok)
                            .inc();
                        ProcessResult::Res
                    }
                    Err(mpsc::error::TrySendError::Full(task)) => {
                        warn!(
                            "failed to dispatch async resolve lock task";
                            "error" => "task channel is full",
                            "task" => ?task,
                        );
                        ASYNC_RESOLVE_LOCK_DISPATCH_COUNTER_VEC_STATIC
                            .get(AsyncResolveLockDispatchResult::err_full)
                            .inc();
                        ProcessResult::Failed {
                            err: StorageError::from(StorageErrorInner::SchedTooBusy),
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(task)) => {
                        warn!(
                            "failed to dispatch async resolve lock task";
                            "error" => "task channel is closed",
                            "task" => ?task,
                        );
                        ASYNC_RESOLVE_LOCK_DISPATCH_COUNTER_VEC_STATIC
                            .get(AsyncResolveLockDispatchResult::err_closed)
                            .inc();
                        ProcessResult::Failed {
                            err: StorageError::from(StorageErrorInner::Closed),
                        }
                    }
                };
                tctx.cb.unwrap().execute(pr);
            }
            pr => {
                tctx.cb.unwrap().execute(pr);
            }
        }

        self.release_latches(tctx.lock, cid, None);
    }

    /// Event handler for the success of write.
    fn on_write_finished(
        &self,
        cid: u64,
        pr: Option<ProcessResult>,
        result: EngineResult<()>,
        lock_guards: Vec<KeyHandleGuard>,
        pipelined: bool,
        async_apply_prewrite: bool,
        new_acquired_locks: Vec<kvrpcpb::LockInfo>,
        known_txn_status: Vec<(TimeStamp, TimeStamp)>,
        tag: CommandKind,
    ) {
        // TODO: Does async apply prewrite worth a special metric here?
        if pipelined {
            SCHED_STAGE_COUNTER_VEC
                .get(tag)
                .pipelined_write_finish
                .inc();
        } else if async_apply_prewrite {
            SCHED_STAGE_COUNTER_VEC
                .get(tag)
                .async_apply_prewrite_finish
                .inc();
        } else {
            SCHED_STAGE_COUNTER_VEC.get(tag).write_finish.inc();
        }

        txn_debug!(
            trace_event::types::Category::ReqResp,
            "Scheduler::on_write_finished";
            "cid" => cid, "tag" => ?tag, "pipelined" => pipelined,
            "async_apply_prewrite" => async_apply_prewrite, "result" => ?result, "pr" => ?pr
        );
        drop(lock_guards);
        let write_succeeded = result.is_ok();

        if result.is_ok() && !known_txn_status.is_empty() {
            // Update cache before calling the callback.
            // Reversing the order can lead to test failures as the cache may still
            // remain not updated after receiving signal from the callback.
            let now = std::time::SystemTime::now();
            for (start_ts, commit_ts) in known_txn_status {
                self.inner.txn_status_cache.insert(start_ts, commit_ts, now);
            }
        }

        let tctx = self.inner.dequeue_task_context(cid);
        let mut do_wake_up = !tctx.woken_up_resumable_lock_requests.is_empty();
        // If pipelined pessimistic lock or async apply prewrite takes effect, it's not
        // guaranteed that the proposed or committed callback is surely invoked, which
        // takes and invokes `tctx.cb(tctx.pr)`.
        if let Some(cb) = tctx.cb {
            let pr = match result {
                Ok(()) => pr.or(tctx.pr).unwrap(),
                Err(e) => {
                    if !Self::is_undetermined_error(&e) {
                        do_wake_up = false;
                    } else {
                        warn!(
                            "undetermined error: {:?} cid={}, tag={}, process result={:?}",
                            e, cid, tag, &pr
                        );
                    }
                    ProcessResult::Failed {
                        err: StorageError::from(e),
                    }
                }
            };
            if let ProcessResult::NextCommand { cmd } = pr {
                SCHED_STAGE_COUNTER_VEC.get(tag).next_cmd.inc();
                self.schedule_command(None, cmd, cb, None);
            } else {
                cb.execute(pr);
            }
        } else {
            assert!(pipelined || async_apply_prewrite);
        }

        if write_succeeded {
            self.on_acquired_locks_finished(new_acquired_locks);
        }

        if do_wake_up {
            let keyspace_id = tctx.lock.keyspace_id;
            let woken_up_resumable_lock_requests = tctx.woken_up_resumable_lock_requests;
            let next_cid = self.inner.gen_id();
            let mut next_latches = Self::gen_latches_for_lock_wait_entries(
                keyspace_id,
                woken_up_resumable_lock_requests.iter(),
            );

            self.release_latches(tctx.lock, cid, Some((next_cid, &next_latches)));

            next_latches.force_assume_acquired();
            self.schedule_awakened_pessimistic_locks(
                Some(next_cid),
                Some(next_latches),
                woken_up_resumable_lock_requests,
            );
        } else {
            if !tctx.woken_up_resumable_lock_requests.is_empty() {
                self.put_back_lock_wait_entries(tctx.woken_up_resumable_lock_requests);
            }
            self.release_latches(tctx.lock, cid, None);
        }
    }

    fn gen_latches_for_lock_wait_entries<'a>(
        keyspace_id: u32,
        entries: impl IntoIterator<Item = &'a Box<LockWaitEntry>>,
    ) -> Lock {
        Lock::new(
            keyspace_id,
            entries.into_iter().map(|entry| &entry.key),
            None,
        )
    }

    /// Event handler for the request of waiting for lock
    fn on_wait_for_lock(
        &self,
        ctx: &Context,
        cid: u64,
        lock_info: WriteResultLockInfo,
        tracker: TrackerToken,
    ) {
        let key = lock_info.key.clone();
        let lock_digest = lock_info.lock_digest;
        let start_ts = lock_info.parameters.start_ts;
        let is_first_lock = lock_info.parameters.is_first_lock;
        let is_lock_upgrade = lock_info.is_lock_upgrade;
        let wait_timeout = lock_info.parameters.wait_timeout;

        txn_debug!(trace_event::types::Category::WriteDetails, "wait for lock"; "cid" => cid, "key" => %key, "start_ts" => ?start_ts, "tracker" => ?tracker, "is_first_lock" => is_first_lock, "wait_timeout" => ?wait_timeout);

        let diag_ctx = DiagnosticContext {
            key: lock_info.key.to_raw().unwrap(),
            resource_group_tag: ctx.get_resource_group_tag().into(),
            tracker,
        };
        let wait_token = self.inner.lock_mgr.allocate_token();

        let (lock_req_ctx, lock_wait_entry, lock_info_pb) =
            self.make_lock_waiting(cid, wait_token, lock_info);

        // The entry must be pushed to the lock waiting queue before sending to
        // `lock_mgr`. When the request is canceled in anywhere outside the lock
        // waiting queue (including `lock_mgr`), it first tries to remove the
        // entry from the lock waiting queue. If the entry doesn't exist
        // in the queue, it will be regarded as already popped out from the queue and
        // therefore will woken up, thus the canceling operation will be
        // skipped. So pushing the entry to the queue must be done before any
        // possible cancellation.
        if !self
            .inner
            .lock_wait_queues
            .push_lock_wait(lock_wait_entry, lock_info_pb.clone())
        {
            // The request never became a queued waiter: it was completed
            // synchronously during enqueue (for example canceled before
            // enqueueing, or rejected by immediate lock-upgrade conflict).
            // The blocked-key callback has already consumed the request, so
            // registering `wait_for(...)` here would create a stale waiter.
            return;
        }

        let wait_info = lock_manager::KeyLockWaitInfo {
            key,
            lock_digest,
            lock_info: lock_info_pb,
        };
        self.inner.lock_mgr.wait_for(
            wait_token,
            ctx.get_region_id(),
            ctx.get_region_epoch().clone(),
            ctx.get_term(),
            start_ts,
            wait_info,
            is_first_lock,
            is_lock_upgrade,
            wait_timeout,
            lock_req_ctx.get_callback_for_cancellation(),
            diag_ctx,
        );
    }

    #[cfg(any(test, debug_assertions))]
    fn shared_lock_upgrade_hints_are_latched(lock: &Lock, hints: &[SharedLockUpgradeHint]) -> bool {
        lock.acquired()
            && hints.iter().all(|hint| {
                lock.required_hashes
                    .binary_search(&Lock::hash(&hint.key))
                    .is_ok()
            })
    }

    #[cfg(any(test, debug_assertions))]
    fn debug_assert_shared_lock_upgrade_hints_latched(
        &self,
        cid: u64,
        hints: &[SharedLockUpgradeHint],
    ) {
        let slot = self.inner.get_task_slot(cid);
        let task = slot.get(&cid).expect("write task must remain registered");
        debug_assert!(
            Self::shared_lock_upgrade_hints_are_latched(&task.lock, hints),
            "shared-lock upgrade hints must be covered by acquired same-key latches"
        );
    }

    fn on_release_locks(&self, released_locks: ReleasedLocks) -> SVec<Box<LockWaitEntry>> {
        // This function is always called when holding the latch of the involved keys.
        // So if we found the lock waiting queues are empty, there's no chance
        // that other threads/commands adds new lock-wait entries to the keys
        // concurrently. Therefore it's safe to skip waking up when we found the
        // lock waiting queues are empty.
        if self.inner.lock_wait_queues.is_empty() {
            return smallvec![];
        }

        let mut legacy_wake_up_list = SVec::new();
        let mut delay_wake_up_futures = SVec::new();
        let mut resumable_wake_up_list = SVec::new();
        let wake_up_delay_duration_ms = self
            .inner
            .pessimistic_lock_wake_up_delay_duration_ms
            .load(Ordering::Relaxed);

        released_locks.into_iter().for_each(|released_lock| {
            let (entries, delay_wake_up_future) = self.inner.lock_wait_queues.pop_for_waking_up(
                &released_lock.key,
                released_lock.start_ts,
                released_lock.commit_ts,
                wake_up_delay_duration_ms,
            );
            if entries.is_empty() {
                return;
            }

            let multi_entries = entries.len() > 1;
            for lock_wait_entry in entries {
                debug_assert!(
                    lock_wait_entry.is_shared_lock || !multi_entries,
                    "when multiple entries exist, all must be shared locks"
                );
                if lock_wait_entry.parameters.allow_lock_with_conflict {
                    resumable_wake_up_list.push(lock_wait_entry);
                } else {
                    legacy_wake_up_list.push((
                        lock_wait_entry,
                        ReleasedLock::new(
                            released_lock.start_ts,
                            released_lock.commit_ts,
                            released_lock.key.clone(),
                            released_lock.pessimistic,
                        ),
                    ));
                }
            }
            if let Some(f) = delay_wake_up_future {
                delay_wake_up_futures.push(f);
            }
        });

        if !legacy_wake_up_list.is_empty() || !delay_wake_up_futures.is_empty() {
            self.wake_up_legacy_pessimistic_locks(legacy_wake_up_list, delay_wake_up_futures);
        }

        resumable_wake_up_list
    }

    fn on_shared_lock_upgrade_hints_and_release_locks(
        &self,
        hints: Vec<SharedLockUpgradeHint>,
        released_locks: ReleasedLocks,
    ) -> SVec<Box<LockWaitEntry>> {
        self.inner
            .lock_wait_queues
            .consume_shared_lock_upgrade_hints(hints);
        if released_locks.is_empty() {
            smallvec![]
        } else {
            self.on_release_locks(released_locks)
        }
    }

    fn on_acquired_locks_finished(&self, new_acquired_locks: Vec<kvrpcpb::LockInfo>) {
        if new_acquired_locks.is_empty() || self.inner.lock_wait_queues.is_empty() {
            return;
        }
        self.inner
            .lock_wait_queues
            .update_lock_wait(new_acquired_locks);
    }

    fn wake_up_legacy_pessimistic_locks(
        &self,
        legacy_wake_up_list: impl IntoIterator<Item = (Box<LockWaitEntry>, ReleasedLock)>
        + Send
        + 'static,
        delayed_wake_up_futures: impl IntoIterator<Item = DelayedNotifyAllFuture> + Send + 'static,
    ) {
        let self1 = self.clone();
        // Force spawn for internal tasks.
        self.force_spawn(
            async move {
                for (lock_info, released_lock) in legacy_wake_up_list {
                    let cb = lock_info.key_cb.unwrap().into_inner();
                    let e = StorageError::from(Error::from(MvccError::from(
                        MvccErrorInner::WriteConflict {
                            start_ts: lock_info.parameters.start_ts,
                            conflict_start_ts: released_lock.start_ts,
                            conflict_commit_ts: released_lock.commit_ts,
                            key: released_lock.key.into_raw().unwrap(),
                            primary: lock_info.parameters.primary,
                            reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                        },
                    )));
                    cb(Err(e.into()), false);
                }

                for f in delayed_wake_up_futures {
                    let self2 = self1.clone();
                    self1.force_spawn(
                        async move {
                            let res = f.await;
                            if let Some(resumable_lock_wait_entry) = res {
                                self2.schedule_awakened_pessimistic_locks(
                                    None,
                                    None,
                                    smallvec![resumable_lock_wait_entry],
                                );
                            }
                        },
                        // This is an internal delayed wakeup task. The resumed
                        // lock, if any, will be rescheduled later with its own
                        // command context.
                        DEFAULT_KEYSPACE_ID,
                        0,
                    );
                }
            },
            // This legacy wakeup task only synthesizes callbacks and schedules
            // follow-up work; it is not itself tenant request work.
            DEFAULT_KEYSPACE_ID,
            0,
        );
    }

    fn is_undetermined_error(e: &tikv_kv::Error) -> bool {
        // TODO: If there's some cases that `engine.async_write` returns error but it's
        // still possible that the data is successfully written, return true.
        matches!(&*(e.0), tikv_kv::ErrorInner::Undetermined(_))
    }

    fn early_response(
        cid: u64,
        cb: SchedulerTaskCallback,
        pr: ProcessResult,
        tag: CommandKind,
        stage: CommandStageKind,
    ) {
        txn_debug!(trace_event::types::Category::ReqResp, "early return response"; "cid" => cid, "tag" => ?tag, "stage" => ?stage, "pr" => ?pr);
        SCHED_STAGE_COUNTER_VEC.get(tag).get(stage).inc();
        cb.execute(pr);
        // It won't release locks here until write finished.
    }

    /// Process the task in the current thread.
    async fn process(self, snapshot: E::Snap, task: Task) {
        if self.check_task_deadline_exceeded(&task) {
            return;
        }

        let resource_tag = self.inner.resource_tag_factory.new_tag(task.cmd.ctx());
        async {
            let tag = task.cmd.tag();
            let is_resumed_pessimistic_lock = tag == CommandKind::acquire_pessimistic_lock_resumed;
            // AcquirePessimisticLockResumed is an internal re-schedule after lock wait
            // instead of a new RPC ingress. Reusing the original request size or
            // command write_bytes here can double count and even misattribute
            // network/logical-write usage, so keep those metrics disabled until the
            // resumed path preserves per-request accounting context explicitly.
            fail_point!("scheduler_async_snapshot_finish");
            SCHED_STAGE_COUNTER_VEC.get(tag).process.inc();

            let timer = Instant::now();

            let region_id = task.cmd.ctx().get_region_id();
            let peer = task.cmd.ctx().into();
            let ts = task.cmd.ts();
            let mut statistics = Statistics::default();
            match &task.cmd {
                Command::Prewrite(_) | Command::PrewritePessimistic(_) => {
                    tls_collect_query(peer, QueryKind::Prewrite);
                }
                Command::AcquirePessimisticLock(_) => {
                    tls_collect_query(peer, QueryKind::AcquirePessimisticLock);
                }
                Command::Commit(_) => {
                    tls_collect_query(peer, QueryKind::Commit);
                }
                Command::Rollback(_) | Command::PessimisticRollback(_) => {
                    tls_collect_query(peer, QueryKind::Rollback);
                }
                _ => {}
            }
            let cid = task.cid;

            fail_point!("scheduler_process");
            if !is_resumed_pessimistic_lock {
                GLOBAL_TRACKERS.with_tracker(task.tracker, |tracker| {
                    record_network_in_bytes(tracker.metrics.grpc_req_size);
                });
            }
            if task.cmd.readonly() {
                self.process_read(snapshot, task, &mut statistics).await;
                record_logical_read_bytes(statistics.processed_size as u64);
            } else {
                if !is_resumed_pessimistic_lock {
                    record_logical_write_bytes(task.cmd.write_bytes() as u64);
                }
                self.process_write(snapshot, task, &mut statistics).await;
            };
            tls_collect_scan_details(tag.get_str(), &statistics);
            let elapsed = timer.saturating_elapsed();
            slow_log!(
                elapsed,
                "[region {}] scheduler handle command: {}, ts: {}, cid: {}",
                region_id,
                tag,
                ts,
                cid
            );
        }
        .in_resource_metering_tag(resource_tag)
        .await;
    }

    /// Processes a read command within a worker thread, then posts
    /// `ReadFinished` message back to the `Scheduler`.
    async fn process_read(self, snapshot: E::Snap, task: Task, statistics: &mut Statistics) {
        fail_point!("txn_before_process_read");
        txn_debug!(trace_event::types::Category::ReadDetails, "process read cmd in worker pool"; "cid" => task.cid, "tracker" => ?task.tracker);

        if let Some(snap_access) = snapshot.get_kvengine_snap() {
            tikv_util::set_current_region(snap_access.get_id());
        }
        let tag = task.cmd.tag();

        let begin_instant = Instant::now();
        let cmd = task.cmd;
        let pr = command_process_read!(cmd, snapshot, statistics)
            .unwrap_or_else(|e| ProcessResult::Failed { err: e.into() });
        let elapsed = begin_instant.saturating_elapsed();
        SCHED_PROCESSING_READ_HISTOGRAM_STATIC
            .get(tag)
            .observe(duration_to_sec(elapsed));
        GLOBAL_TRACKERS.with_tracker(task.tracker, |tracker| {
            tracker.metrics.scheduler_process_nanos = tracker
                .metrics
                .scheduler_process_nanos
                .saturating_add(elapsed.as_nanos() as u64);
        });
        self.on_read_finished(task.cid, pr, tag);
    }

    /// Processes a write command within a worker thread, then posts either a
    /// `WriteFinished` message if successful or a `FinishedWithErr` message
    /// back to the `Scheduler`.
    async fn process_write(self, snapshot: E::Snap, task: Task, statistics: &mut Statistics) {
        fail_point!("txn_before_process_write");
        let snap = snapshot.get_kvengine_snap();
        let region_id = snap.as_ref().map(|snap| snap.get_id()).unwrap_or_default();
        let snap_keyspace =
            snap.map(|snap| (snap.get_keyspace_id(), snap.single_txn_keyspace_id()));
        tikv_util::set_current_region(region_id);
        let tag = task.cmd.tag();
        let cleanup_command = task.cmd.is_lock_cleanup();
        let cid = task.cid;
        let tracker = task.tracker;
        let scheduler = self.clone();
        let pessimistic_lock_mode = self.pessimistic_lock_mode();
        let pipelined =
            task.cmd.can_be_pipelined() && pessimistic_lock_mode == PessimisticLockMode::Pipelined;
        let txn_ext = snapshot.ext().get_txn_ext().cloned();
        let concurrency_manager = self.inner.concurrency_manager.clone();
        let region_limiter = snap.as_ref().map(|snap| snap.get_limiter().clone());

        let deadline = task.cmd.deadline();
        let write_result = {
            let context = WriteContext {
                lock_mgr: &self.inner.lock_mgr,
                concurrency_manager,
                extra_op: task.extra_op,
                extra_cf_scan_mode: self.extra_cf_scan_mode(),
                statistics,
                async_apply_prewrite: self.inner.enable_async_apply_prewrite,
                txn_status_cache: &self.inner.txn_status_cache,
            };
            let begin_instant = Instant::now();
            let res =
                command_process_write!(task.cmd, snapshot, context).map_err(StorageError::from);
            let elapsed = begin_instant.saturating_elapsed();
            SCHED_PROCESSING_READ_HISTOGRAM_STATIC
                .get(tag)
                .observe(duration_to_sec(elapsed));
            GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                tracker.metrics.scheduler_process_nanos = tracker
                    .metrics
                    .scheduler_process_nanos
                    .saturating_add(elapsed.as_nanos() as u64);
            });
            res
        };

        let WriteResult {
            ctx,
            mut to_be_write,
            rows,
            pr,
            lock_info,
            released_locks,
            new_acquired_locks,
            shared_lock_upgrade_hints,
            lock_guards,
            response_policy,
            known_txn_status,
        } = match deadline
            .check()
            .map_err(StorageError::from)
            .and(write_result)
        {
            // Write prepare failure typically means conflicting transactions are detected. Delivers
            // the error to the callback, and releases the latches.
            Err(err) => {
                SCHED_STAGE_COUNTER_VEC.get(tag).prepare_write_err.inc();
                txn_debug!(trace_event::types::Category::WriteDetails, "write command failed"; "cid" => cid, "err" => ?err, "tracker" => ?tracker);
                scheduler.finish_with_err(cid, err);
                return;
            }
            // Initiates an async write operation on the storage engine, there'll be a
            // `WriteFinished` message when it finishes.
            Ok(res) => res,
        };
        let region_id = ctx.get_region_id();
        SCHED_STAGE_COUNTER_VEC.get(tag).write.inc();

        let mut pr = Some(pr);

        let is_cleanup = cleanup_command
            && (!released_locks.is_empty()
                || (to_be_write.extra.shared_lock_lifecycle
                    && to_be_write.modifies.iter().any(|modify| {
                        // Removing one shared holder can leave the wrapper
                        // and therefore produce no ReleasedLock.
                        matches!(
                            modify,
                            Modify::PutLock(_, lock)
                                if txn_types::decode_lock_type(lock)
                                    .is_ok_and(|kind| kind == txn_types::LockType::Shared)
                        )
                    }))
                || to_be_write.txn_file.as_ref().is_some_and(|write| {
                    // Txn-file lock removal is encoded in the file reference.
                    let file = &write.txn_file_ref;
                    file.get_lock_val_prefix().is_empty() && !file.get_user_meta().is_empty()
                }));

        if !lock_info.is_empty() {
            if tag == CommandKind::acquire_pessimistic_lock {
                assert_eq!(lock_info.len(), 1);
                let lock_info = lock_info.into_iter().next().unwrap();

                // Only handle lock waiting if `wait_timeout` is set. Otherwise it indicates
                // that it's a lock-no-wait request and we need to report error
                // immediately.
                if lock_info.parameters.wait_timeout.is_some() {
                    assert_eq!(to_be_write.size(), 0);
                    pr = Some(ProcessResult::Res);

                    scheduler.on_wait_for_lock(&ctx, cid, lock_info, tracker);
                } else {
                    // For requests with `allow_lock_with_conflict`, key errors are set key-wise.
                    // TODO: It's better to return this error from
                    // `commands::AcquirePessimisticLocks::process_write`.
                    if lock_info.parameters.allow_lock_with_conflict {
                        pr = Some(ProcessResult::PessimisticLockRes {
                            res: Err(StorageError::from(Error::from(MvccError::from(
                                MvccErrorInner::KeyIsLocked(lock_info.lock_info_pb),
                            )))),
                        });
                    }
                }
            } else if tag == CommandKind::acquire_pessimistic_lock_resumed {
                // Some requests meets lock again after waiting and resuming.
                scheduler.on_wait_for_lock_after_resuming(cid, pr.as_mut().unwrap(), lock_info);
            } else {
                // WriteResult returning lock info is only expected to exist for pessimistic
                // lock requests.
                unreachable!();
            }
        }

        // All lock-info handling is complete and the task still owns every command
        // latch. Consume upgrade hints before ordinary releases so a same-batch final
        // wrapper deletion cannot finish the pending upgrader's token first.
        #[cfg(any(test, debug_assertions))]
        scheduler.debug_assert_shared_lock_upgrade_hints_latched(cid, &shared_lock_upgrade_hints);
        let woken_up_resumable_entries = scheduler.on_shared_lock_upgrade_hints_and_release_locks(
            shared_lock_upgrade_hints,
            released_locks,
        );

        if !woken_up_resumable_entries.is_empty() {
            scheduler
                .inner
                .store_lock_changes(cid, woken_up_resumable_entries);
        }

        if to_be_write.modifies.is_empty() && to_be_write.txn_file.is_none() {
            scheduler.on_write_finished(
                cid,
                pr,
                Ok(()),
                lock_guards,
                false,
                false,
                new_acquired_locks,
                known_txn_status,
                tag,
            );
            return;
        }

        if matches!(
            tag,
            CommandKind::acquire_pessimistic_lock | CommandKind::acquire_pessimistic_lock_resumed
        ) && pessimistic_lock_mode == PessimisticLockMode::InMemory
            && !to_be_write.extra.shared_lock_lifecycle
            && self.try_write_in_memory_pessimistic_locks(
                txn_ext.as_deref(),
                &mut to_be_write,
                &ctx,
            )
        {
            // Safety: `self.sched_pool` ensures a TLS engine exists.
            unsafe {
                with_tls_engine(|engine: &mut E| {
                    // We skip writing the raftstore, but to improve CDC old value hit rate,
                    // we should send the old values to the CDC scheduler.
                    // Probe hook for old_value testing (always compiled for test package)
                    if tikv_kv::PROBE_OLD_VALUES_IN_TEST.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        tikv_kv::populate_old_values_probe_cache(
                            &to_be_write.extra.old_values,
                            &[],
                        );
                    }

                    engine.schedule_txn_extra(to_be_write.extra);
                })
            }
            scheduler.on_write_finished(
                cid,
                pr,
                Ok(()),
                lock_guards,
                false,
                false,
                new_acquired_locks,
                known_txn_status,
                tag,
            );
            return;
        }

        let mut is_async_apply_prewrite = false;
        if ctx.get_disk_full_opt() == DiskFullOpt::AllowedOnAlmostFull {
            to_be_write.disk_full_opt = DiskFullOpt::AllowedOnAlmostFull
        }
        to_be_write.deadline = Some(deadline);

        let sched = scheduler.clone();

        let mut subscribed = WriteEvent::BASIC_EVENT;
        match response_policy {
            ResponsePolicy::OnCommitted => {
                subscribed |= WriteEvent::EVENT_COMMITTED;
                is_async_apply_prewrite = true;
            }
            ResponsePolicy::OnProposed if pipelined => subscribed |= WriteEvent::EVENT_PROPOSED,
            _ => (),
        }

        let mut flow_control = FlowControlHelper::for_region(
            region_id,
            self.inner.flow_controller.clone(),
            region_limiter,
        )
        .with_tenant_limiter(
            ctx.get_keyspace_id(),
            self.inner.tenant_store_limiter.clone(),
            is_cleanup,
        );
        let throttle_started = Instant::now();
        let acquired = flow_control
            .acquire_measured(deadline.inner(), |attribute| {
                if attribute {
                    prepared_write_charge(&to_be_write, snap_keyspace, &ctx, tag)
                } else {
                    (to_be_write.size(), ctx.get_keyspace_id())
                }
            })
            .await;
        let waited = match &acquired {
            Ok(waited) => *waited,
            Err(_) => throttle_started.saturating_elapsed(),
        };
        GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
            tracker.metrics.scheduler_throttle_nanos = tracker
                .metrics
                .scheduler_throttle_nanos
                .saturating_add(waited.as_nanos() as u64);
        });
        match acquired {
            Ok(waited) => {
                if !waited.is_zero() {
                    SCHED_THROTTLE_TIME.observe(duration_to_sec(waited));
                }
            }
            Err(TenantWaitError::Deadline) => {
                scheduler.finish_with_err(cid, StorageErrorInner::DeadlineExceeded);
                return;
            }
            Err(TenantWaitError::Full) => {
                SCHED_TOO_BUSY_COUNTER_VEC.get(tag).inc();
                scheduler.finish_with_err(cid, StorageErrorInner::SchedTooBusy);
                return;
            }
        }

        let (version, term) = (ctx.get_region_epoch().get_version(), ctx.get_term());

        // Mutations on the lock CF should overwrite the memory locks.
        // We only set a deleted flag here, and the lock will be finally removed when it
        // finishes applying. See the comments in `PeerPessimisticLocks` for how this
        // flag is used.
        //
        // IMPORTANT: Make sure lock guards do not live across `.await` points. The
        // async write event stream below is awaited and is spawned into the
        // sched pool, so the whole future must be `Send`.
        let _write_timer = SCHED_PROCESSING_WRITE_HISTOGRAM_VEC
            .with_label_values(&[tag.get_str()])
            .start_timer();
        let mut res = {
            let txn_ext2 = txn_ext.clone();
            let mut pessimistic_locks_guard = txn_ext2
                .as_ref()
                .map(|txn_ext| txn_ext.pessimistic_locks.write());

            let removed_pessimistic_locks = match pessimistic_locks_guard.as_mut() {
                Some(locks)
                    // If there is a leader or region change, removing the locks is unnecessary.
                    if locks.term == term && locks.version == version && !locks.is_empty() =>
                {
                    let mut removed_pessimistic_locks = to_be_write
                        .modifies
                        .iter()
                        .filter_map(|write| match write {
                            // TODO: Consider restoring deleted marks on definite Raft rejection
                            // (e.g. RaftEntryTooLarge), including for PessimisticLock below.
                            // Otherwise, a later leader transfer may skip and lose the old
                            // memory lock. This is acceptable for now: in-memory pessimistic
                            // locks may be lost, and MVCC conflict checks still protect
                            // transaction correctness.
                            Modify::PutLock(key, ..) | Modify::DeleteLock(key) => {
                                locks.get_mut(key).map(|(_, deleted)| {
                                    *deleted = true;
                                    key.to_owned()
                                })
                            }
                            // A Raft fallback may overwrite CF_LOCK with a larger
                            // for_update_ts while an older in-memory lock still exists.
                            // Remove the stale copy after apply so a delayed rollback
                            // checks the newer lock and cannot delete it.
                            Modify::PessimisticLock(key, _) => {
                                locks.get_mut(key).map(|(_, deleted)| {
                                    *deleted = true;
                                    key.to_owned()
                                })
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    if let Some(txn_file) = to_be_write.txn_file.as_ref() {
                        if txn_types::parse_non_shared_lock(
                            txn_file.txn_file_ref.get_lock_val_prefix(),
                        )
                        .is_ok_and(|lock| !lock.for_update_ts.is_zero())
                        {
                            removed_pessimistic_locks.extend(
                                Self::mark_txn_file_pessimistic_locks_deleted(
                                    txn_file.txn_file_ref.start_ts.into(),
                                    locks,
                                ),
                            );
                        }
                    }
                    removed_pessimistic_locks
                }
                _ => vec![],
            };

            // Keep the read lock guard of the pessimistic lock table until the request is
            // sent to the raftstore.
            //
            // If some in-memory pessimistic locks need to be proposed, we will propose
            // another TransferLeader command. Then, we can guarantee even if the proposed
            // locks don't include the locks deleted here, the response message of the
            // transfer leader command must be later than this write command because this
            // write command has been sent to the raftstore. Then, we don't need to worry
            // this request will fail due to the voluntary leader transfer.
            let has_removed_pessimistic_locks = !removed_pessimistic_locks.is_empty();
            let downgraded_guard = pessimistic_locks_guard.and_then(|guard| {
                has_removed_pessimistic_locks.then(|| RwLockWriteGuard::downgrade(guard))
            });

            let backup_ts_checked: Option<TrackedBackupTs> = to_be_write.backup_ts_checked.take();
            let on_applied = Box::new(move |res: &mut kv::Result<()>| {
                drop(backup_ts_checked);
                if res.is_ok() && has_removed_pessimistic_locks {
                    // Removing pessimistic locks when it succeeds to apply. This should be done
                    // in the apply thread, to make sure it happens before other admin commands
                    // are executed.
                    if let Some(mut pessimistic_locks) = txn_ext
                        .as_ref()
                        .map(|txn_ext| txn_ext.pessimistic_locks.write())
                    {
                        // If epoch version or term does not match, region or leader change has
                        // happened, so we needn't remove the key.
                        if pessimistic_locks.term == term && pessimistic_locks.version == version {
                            for key in removed_pessimistic_locks {
                                pessimistic_locks.remove(&key);
                            }
                        }
                    }
                }
            });

            flow_control.mark_submitted();
            let new_res = unsafe {
                with_tls_engine(|e: &mut E| {
                    tikv_util::set_current_region(region_id);
                    // Probe hook for old_value testing (always compiled for test package)
                    if tikv_kv::PROBE_OLD_VALUES_IN_TEST.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        tikv_kv::populate_old_values_probe_cache(
                            &to_be_write.extra.old_values,
                            &[],
                        );
                    }
                    e.async_write(
                        &ctx,
                        to_be_write,
                        subscribed,
                        Some(on_applied),
                        Some(tracker),
                    )
                })
            };
            drop(downgraded_guard);
            new_res
        };

        while let Some(ev) = res.next().await {
            match ev {
                WriteEvent::Committed => {
                    let early_return = (|| {
                        fail_point!("before_async_apply_prewrite_finish", |_| false);
                        true
                    })();
                    if WriteEvent::subscribed_committed(subscribed) && early_return {
                        // Currently, the only case that response is returned after finishing
                        // commit is async applying prewrites for async commit transactions.
                        let cb = scheduler.inner.take_task_cb(cid);
                        Self::early_response(
                            cid,
                            cb.unwrap(),
                            pr.take().unwrap(),
                            tag,
                            CommandStageKind::async_apply_prewrite,
                        );
                    }
                }
                WriteEvent::Proposed => {
                    let early_return = (|| {
                        fail_point!("before_pipelined_write_finish", |_| false);
                        true
                    })();
                    if WriteEvent::subscribed_proposed(subscribed) && early_return {
                        // The normal write process is respond to clients and release
                        // latches after async write finished. If pipelined pessimistic
                        // locking is enabled, the process becomes parallel and there are
                        // two msgs for one command:
                        //   1. Msg::PipelinedWrite: respond to clients
                        //   2. Msg::WriteFinished: deque context and release latches
                        // Currently, the only case that response is returned after finishing
                        // proposed phase is pipelined pessimistic lock.
                        // TODO: Unify the code structure of pipelined pessimistic lock and
                        // async apply prewrite.
                        let cb = scheduler.inner.take_task_cb(cid);
                        Self::early_response(
                            cid,
                            cb.unwrap(),
                            pr.take().unwrap(),
                            tag,
                            CommandStageKind::pipelined_write,
                        );
                    }
                }
                WriteEvent::Finished(res) => {
                    fail_point!("scheduler_async_write_finish");
                    let outcome = match &res {
                        Ok(()) => WriteOutcome::Succeeded,
                        Err(err) if Self::is_undetermined_error(err) => WriteOutcome::Undetermined,
                        Err(_) => WriteOutcome::Failed,
                    };

                    sched.on_write_finished(
                        cid,
                        pr,
                        res,
                        lock_guards,
                        pipelined,
                        is_async_apply_prewrite,
                        new_acquired_locks,
                        known_txn_status,
                        tag,
                    );
                    KV_COMMAND_KEYWRITE_HISTOGRAM_VEC
                        .get(tag)
                        .observe(rows as f64);

                    flow_control.finish(outcome);
                    return;
                }
            }
        }
        // A closed stream without `Finished` leaves the write outcome unknown.
        // Keep the task context and its latches in place so any speculative
        // callback-triggered request remains serialized behind this write.
    }

    /// Returns whether it succeeds to write pessimistic locks to the in-memory
    /// lock table.
    fn try_write_in_memory_pessimistic_locks(
        &self,
        txn_ext: Option<&TxnExt>,
        to_be_write: &mut WriteData,
        context: &Context,
    ) -> bool {
        let txn_ext = match txn_ext {
            Some(txn_ext) => txn_ext,
            None => return false,
        };
        if !can_move_to_in_memory_pessimistic_lock_table(to_be_write) {
            return false;
        }
        let mut pessimistic_locks = txn_ext.pessimistic_locks.write();
        // When not writable, it only means we cannot write locks to the in-memory lock
        // table, but it is still possible for the region to propose request.
        // When term or epoch version has changed, the request must fail. To be simple,
        // here we just let the request fallback to propose and let raftstore generate
        // an appropriate error.
        if !pessimistic_locks.is_writable()
            || pessimistic_locks.term != context.get_term()
            || pessimistic_locks.version != context.get_region_epoch().get_version()
        {
            return false;
        }
        match pessimistic_locks.insert_with_limits(
            mem::take(&mut to_be_write.modifies),
            self.inner.in_memory_peer_size_limit.load(Ordering::Relaxed) as usize,
            self.inner
                .in_memory_instance_size_limit
                .load(Ordering::Relaxed) as usize,
        ) {
            Ok(()) => {
                IN_MEMORY_PESSIMISTIC_LOCKING_COUNTER_STATIC.success.inc();
                true
            }
            Err(modifies) => {
                IN_MEMORY_PESSIMISTIC_LOCKING_COUNTER_STATIC.full.inc();
                to_be_write.modifies = modifies;
                false
            }
        }
    }

    /// If the task has expired, return `true` and call the callback of
    /// the task with a `DeadlineExceeded` error.
    #[inline]
    fn check_task_deadline_exceeded(&self, task: &Task) -> bool {
        if let Err(e) = task.cmd.deadline().check() {
            self.finish_with_err(task.cid, e);
            true
        } else {
            false
        }
    }

    fn pessimistic_lock_mode(&self) -> PessimisticLockMode {
        let pipelined = self
            .inner
            .pipelined_pessimistic_lock
            .load(Ordering::Relaxed);
        if !pipelined {
            return PessimisticLockMode::Sync;
        }
        let requirement = match self.inner.in_memory_pessimistic_lock.load() {
            InMemoryPessimisticLockSetting::Disabled => return PessimisticLockMode::Pipelined,
            InMemoryPessimisticLockSetting::Enabled => {
                IN_MEMORY_PESSIMISTIC_LOCK_EXPLICIT_REQUIREMENT
            }
            InMemoryPessimisticLockSetting::Auto => IN_MEMORY_PESSIMISTIC_LOCK_AUTO_REQUIREMENT,
        };
        if self.inner.feature_gate.can_enable(requirement) {
            PessimisticLockMode::InMemory
        } else {
            PessimisticLockMode::Pipelined
        }
    }

    fn make_lock_waiting(
        &self,
        cid: u64,
        lock_wait_token: LockWaitToken,
        lock_info: WriteResultLockInfo,
    ) -> (LockWaitContext<L>, Box<LockWaitEntry>, kvrpcpb::LockInfo) {
        let mut slot = self.inner.get_task_slot(cid);
        let task_ctx = slot.get_mut(&cid).unwrap();
        let cb = task_ctx.cb.take().unwrap();
        let is_shared_lock = lock_info.is_shared_lock_request;

        let ctx = LockWaitContext::new(
            lock_info.key.clone(),
            self.inner.lock_wait_queues.clone(),
            lock_wait_token,
            cb.unwrap_normal_request_callback(),
            lock_info.parameters.allow_lock_with_conflict,
        );
        let first_batch_cb = ctx.get_callback_for_first_write_batch();
        task_ctx.cb = Some(SchedulerTaskCallback::NormalRequestCallback(first_batch_cb));
        drop(slot);

        assert!(lock_info.req_states.is_none());

        let lock_wait_entry = Box::new(LockWaitEntry {
            key: lock_info.key,
            lock_hash: lock_info.lock_digest.hash,
            parameters: lock_info.parameters,
            should_not_exist: lock_info.should_not_exist,
            is_shared_lock,
            is_lock_upgrade: lock_info.is_lock_upgrade,
            lock_wait_token,
            req_states: ctx.get_shared_states().clone(),
            legacy_wake_up_index: None,
            key_cb: Some(ctx.get_callback_for_blocked_key().into()),
        });

        (ctx, lock_wait_entry, lock_info.lock_info_pb)
    }

    fn make_lock_waiting_after_resuming(
        &self,
        lock_info: WriteResultLockInfo,
        cb: PessimisticLockKeyCallback,
    ) -> Box<LockWaitEntry> {
        assert!(lock_info.lock_info_pb.lock_type != kvrpcpb::Op::SharedLock);
        Box::new(LockWaitEntry {
            key: lock_info.key,
            lock_hash: lock_info.lock_digest.hash,
            parameters: lock_info.parameters,
            should_not_exist: lock_info.should_not_exist,
            is_shared_lock: false,
            is_lock_upgrade: false,
            lock_wait_token: lock_info.lock_wait_token,
            // This must be called after an execution fo AcquirePessimisticLockResumed, in which
            // case there must be a valid req_state.
            req_states: lock_info.req_states.unwrap(),
            legacy_wake_up_index: None,
            key_cb: Some(cb.into()),
        })
    }

    fn on_wait_for_lock_after_resuming(
        &self,
        cid: u64,
        pr: &mut ProcessResult,
        lock_info: Vec<WriteResultLockInfo>,
    ) {
        if lock_info.is_empty() {
            return;
        }

        // TODO: Update lock wait relationship.

        let results = match pr {
            ProcessResult::PessimisticLockRes {
                res: Ok(PessimisticLockResults(res)),
            } => res,
            _ => unreachable!(),
        };

        let mut slot = self.inner.get_task_slot(cid);
        let task_ctx = slot.get_mut(&cid).unwrap();
        let cbs = match task_ctx.cb {
            Some(SchedulerTaskCallback::LockKeyCallbacks(ref mut v)) => v,
            _ => unreachable!(),
        };
        assert_eq!(results.len(), cbs.len());

        let finished_len = results.len() - lock_info.len();

        let original_results = std::mem::replace(results, Vec::with_capacity(finished_len));
        let original_cbs = std::mem::replace(cbs, Vec::with_capacity(finished_len));
        let mut lock_wait_entries = SmallVec::<[_; 10]>::with_capacity(lock_info.len());
        let mut lock_info_it = lock_info.into_iter();

        for (result, cb) in original_results.into_iter().zip(original_cbs) {
            if let PessimisticLockKeyResult::Waiting = &result {
                let lock_info = lock_info_it.next().unwrap();
                if lock_info.lock_info_pb.is_shared_lock() {
                    let err = StorageError::from(Error::from(MvccError::from(
                        MvccErrorInner::KeyIsLocked(lock_info.lock_info_pb),
                    )));
                    results.push(PessimisticLockKeyResult::Failed(err.into()));
                    cbs.push(cb);
                } else {
                    let lock_info_pb = lock_info.lock_info_pb.clone();
                    let entry = self.make_lock_waiting_after_resuming(lock_info, cb);
                    lock_wait_entries.push((entry, lock_info_pb));
                }
            } else {
                results.push(result);
                cbs.push(cb);
            }
        }

        assert!(lock_info_it.next().is_none());
        assert_eq!(results.len(), cbs.len());

        // Release the mutex in the latch slot.
        drop(slot);

        // Add to the lock waiting queue.
        // TODO: the request may be canceled from lock manager at this time. If so, it
        // should not be added to the queue.
        for (entry, lock_info_pb) in lock_wait_entries {
            self.inner
                .lock_wait_queues
                .push_lock_wait(entry, lock_info_pb);
        }
    }

    fn put_back_lock_wait_entries(&self, entries: impl IntoIterator<Item = Box<LockWaitEntry>>) {
        for entry in entries.into_iter() {
            // TODO: Do not pass `default` as the lock info. Here we need another method
            // `put_back_lock_wait`, which doesn't require updating lock info and
            // additionally checks if the lock wait entry is already canceled.
            self.inner
                .lock_wait_queues
                .push_lock_wait(entry, Default::default());
        }
    }

    // Build commands with `can_build_txn_file() == true` to TxnFileCommand, and
    // re-schedule it.
    fn build_and_schedule_txn_file_cmd(
        &self,
        tag: CommandKind,
        cid: u64,
        cmd: Command,
        callback: SchedulerTaskCallback,
        prepared_latches: Option<Lock>,
    ) {
        let sched = self.clone();
        let manager = self.inner.engine.as_ref().unwrap().get_txn_chunk_manager();
        let worker_pool = manager.worker_pool().clone();
        let mut start = Instant::now();
        let keyspace_id = cmd.ctx().get_keyspace_id();
        // Force spawn as we just re-enqueue the tasks. Besides, as the task has not
        // been inserted to task slot, `finish_with_err` will fail.
        sched.clone().force_spawn(
            async move {
                let region_id = cmd.ctx().get_region_id();
                tikv_util::set_current_region(region_id);

                let snap_ctx = SnapContext {
                    pb_ctx: cmd.ctx(),
                    ..Default::default()
                };
                match unsafe { with_tls_engine(|engine: &mut E| kv::snapshot(engine, snap_ctx)) }
                    .await
                {
                    Ok(snapshot) => {
                        SCHED_STAGE_COUNTER_VEC.get(tag).snapshot_ok.inc();
                        let cmd_start_ts = cmd.ts();
                        let snap = snapshot.get_kvengine_snap().unwrap();
                        let max_txn_file_locks_per_region =
                            sched.get_max_txn_file_locks_per_region();
                        // reject txn-file prewrite request is the region has too many txn-file
                        // locks.
                        if matches!(&cmd, Command::Prewrite(_) | Command::PrewritePessimistic(_)) {
                            let start_ts = match &cmd {
                                Command::Prewrite(r) => r.start_ts,
                                Command::PrewritePessimistic(r) => r.start_ts,
                                _ => unreachable!(),
                            };
                            if let Some(err) = txn_file::reject_new_txn_file_prewrite_by_lock_limit(
                                start_ts.into_inner(),
                                region_id,
                                snap.get_lock_txn_files(),
                                max_txn_file_locks_per_region,
                            ) {
                                Self::finish_txn_file_cmd_with_err(cid, tag, callback, err);
                                return;
                            }
                        }
                        let chunks_id = txn_file::command_chunks_to_load(&cmd);
                        if !chunks_id.is_empty() && !manager.all_chunks_exists(chunks_id) {
                            let encryption_state = snap.get_encryption_key().to_encryption_state();
                            let manager = manager.clone();
                            let chunks_id = chunks_id.to_vec();
                            let prepare_res = worker_pool
                                .spawn_blocking(move || -> kvengine::Result<()> {
                                    tikv_util::set_current_region(region_id);

                                    let wait_dur = start.saturating_elapsed();
                                    start = Instant::now();
                                    manager.prepare_txn_chunks(
                                        chunks_id.clone(),
                                        encryption_state,
                                        IoType::ForegroundWrite,
                                    )?;
                                    let prepare_dur = start.saturating_elapsed();
                                    SCHED_TXN_FILE_HISTOGRAM_VEC_STATIC
                                        .get(tag)
                                        .prepare
                                        .observe(prepare_dur.as_secs_f64());
                                    info!("prepare txn file chunks";
                                        "region_id" => region_id,
                                        "cid" => cid,
                                        "chunks_id" => ?chunks_id,
                                        "chunks_count" => chunks_id.len(),
                                        "wait_dur" => ?wait_dur,
                                        "prepare_dur" => ?prepare_dur,
                                    );
                                    Ok(())
                                })
                                .await;
                            tikv_util::set_current_region(region_id);
                            if let Err(err) = prepare_res.unwrap() {
                                error!("txn file: prepare failed";
                                    "start_ts" => cmd_start_ts,
                                    "cid" => cid,
                                    "err" => ?err);
                                Self::finish_txn_file_cmd_with_err(cid, tag, callback, err);
                                return;
                            }
                        }

                        let txn_file_cmd_context = TxnFileCommandContext::new(
                            sched.inner.region_info_accessor.clone(),
                            max_txn_file_locks_per_region,
                        );
                        let txn_file_cmd = match TxnFileCommand::try_from(
                            cmd,
                            snapshot,
                            manager,
                            txn_file_cmd_context,
                        ) {
                            Ok(txn_file_cmd) => txn_file_cmd,
                            Err(err) => {
                                error!("txn file: build cmd failed";
                                    "start_ts" => cmd_start_ts,
                                    "cid" => cid,
                                    "err" => ?err);
                                Self::finish_txn_file_cmd_with_err(cid, tag, callback, err);
                                return;
                            }
                        };
                        fail::fail_point!("txn::before_schedule_txn_file_cmd");
                        txn_file_cmd.incr_cmd_metric();
                        sched.schedule_command(Some(cid), txn_file_cmd, callback, prepared_latches);
                    }
                    Err(err) => {
                        SCHED_STAGE_COUNTER_VEC.get(tag).snapshot_err.inc();
                        txn_debug!(
                            trace_event::types::Category::WriteDetails,
                            "txn file: get snapshot failed";
                            "cid" => cid, "cmd" => ?cmd, "err" => ?err
                        );
                        Self::finish_txn_file_cmd_with_err(cid, tag, callback, err);
                    }
                }
            },
            keyspace_id,
            cid,
        );
    }

    fn finish_txn_file_cmd_with_err<ER>(
        _cid: u64,
        tag: CommandKind,
        callback: SchedulerTaskCallback,
        err: ER,
    ) where
        StorageError: From<ER>,
    {
        let err = StorageError::from(err);

        #[cfg(feature = "debug-trace-txn-tasks")]
        crate::storage::txn::debug::trace_txn_task_error(_cid, &err);

        SCHED_STAGE_COUNTER_VEC.get(tag).error.inc();
        callback.execute(ProcessResult::Failed { err });
    }

    fn spawn_async_batch_resolve_loop(&self, worker: BatchAsyncResolveWorker) {
        let inner = Arc::downgrade(&self.inner);
        self.inner
            .spawn_background(tikv_util::init_task_local(async move {
                worker
                    .loop_with_scheduler(move |batch, cb| {
                        let Some(inner) = inner.upgrade() else {
                            cb(Err(StorageErrorInner::Closed.into()));
                            return;
                        };
                        let scheduler = Scheduler::<E, L> {
                            inner,
                            _engine: PhantomData,
                        };
                        let cmd: Command = batch.into_command().into();
                        cmd.incr_cmd_metric();
                        scheduler.schedule_command(
                            None,
                            cmd,
                            SchedulerTaskCallback::NormalRequestCallback(StorageCallback::Boolean(
                                Box::new(move |result| cb(result)),
                            )),
                            None,
                        );
                    })
                    .await;
            }));
    }

    #[cfg(test)]
    pub fn get_txn_status_cache(&self) -> &TxnStatusCache {
        &self.inner.txn_status_cache
    }
}

#[derive(Debug, PartialEq)]
enum PessimisticLockMode {
    // Return success only if the pessimistic lock is persisted.
    Sync,
    // Return success after the pessimistic lock is proposed successfully.
    Pipelined,
    // Try to store pessimistic locks only in the memory.
    InMemory,
}

#[cfg(test)]
mod tests {
    use std::{pin::Pin, sync::mpsc as std_mpsc, thread};

    use api_version::ApiV2;
    use cloud_server::mock_kv_engine::TestKvEngine;
    use futures_executor::block_on;
    use kvproto::kvrpcpb::{BatchRollbackRequest, CheckTxnStatusRequest, Context};
    use raftstore::store::{ReadStats, WriteStats};
    use tikv_util::{
        config::{ReadableDuration, ReadableSize},
        future::paired_future_callback,
    };
    use tracker::{RequestInfo, Tracker};
    use txn_types::{Key, PessimisticLock, TimeStamp};

    use super::*;
    use crate::{
        config::StorageReadPoolConfig,
        read_pool::ReadPool,
        storage::{
            BTreeEngine, TestEngineBuilder, TxnStatus,
            kv::{Error as KvError, ErrorInner as KvErrorInner},
            lock_manager::{
                MockLockManager, WaitTimeout, lock_wait_context::LockWaitContextSharedState,
            },
            mvcc::{self, Mutation, MvccTxn},
            read_pool::build_read_pool_for_test,
            test_util::latest_feature_gate,
            txn::{commands, commands::TypedCommand, flow_controller::FlowController, latch::*},
            types::PessimisticLockParameters,
        },
    };

    #[derive(Clone)]
    struct DummyReporter;

    impl FlowStatsReporter for DummyReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}
        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    struct TestRequestTracker {
        token: TrackerToken,
        previous: TrackerToken,
    }

    impl TestRequestTracker {
        fn new() -> Self {
            let token = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::default()));
            let previous = get_tls_tracker_token();
            set_tls_tracker_token(token);
            Self { token, previous }
        }

        fn write_detail(&self) -> kvproto::kvrpcpb::WriteDetail {
            GLOBAL_TRACKERS
                .with_tracker(self.token, |tracker| {
                    let mut detail = kvproto::kvrpcpb::WriteDetail::default();
                    tracker.write_write_detail(&mut detail);
                    detail
                })
                .unwrap()
        }
    }

    impl Drop for TestRequestTracker {
        fn drop(&mut self) {
            set_tls_tracker_token(self.previous);
            GLOBAL_TRACKERS.remove(self.token);
        }
    }

    /// Exercises real cloud MVCC reads, while recording prepared writes at the
    /// engine boundary. Raft and persistence are outside these timing tests.
    #[derive(Clone)]
    struct WriteDetailEngine {
        engine: kvengine::Engine,
        writes: Arc<Mutex<Vec<WriteData>>>,
        write_result: fn() -> EngineResult<()>,
    }

    impl Engine for WriteDetailEngine {
        type Snap = rfstore::store::RegionSnapshot;
        type Local = ();

        fn kv_engine(&self) -> Option<Self::Local> {
            None
        }

        fn raft_extension(&self) -> &tikv_kv::FakeExtension {
            &tikv_kv::FakeExtension
        }

        fn modify_on_kv_engine(&self, _modifies: HashMap<u64, Vec<Modify>>) -> EngineResult<()> {
            unreachable!("scheduler writes must use async_write")
        }

        type SnapshotRes = std::future::Ready<EngineResult<Self::Snap>>;

        fn async_snapshot(&mut self, _ctx: SnapContext<'_>) -> Self::SnapshotRes {
            let snap = self.engine.get_shard(1).unwrap().new_snap_access();
            let mut snapshot = rfstore::store::RegionSnapshot::from_snapshot(snap, None);
            let txn_ext = Arc::new(TxnExt::default());
            txn_ext.max_ts_sync_status.store(1, Ordering::SeqCst);
            snapshot.txn_ext = Some(txn_ext);
            std::future::ready(Ok(snapshot))
        }

        type WriteRes = impl futures::Stream<Item = WriteEvent> + Send;

        fn async_write(
            &self,
            _ctx: &Context,
            batch: WriteData,
            subscribed: u8,
            mut on_applied: Option<tikv_kv::OnAppliedCb>,
            _tracker: Option<TrackerToken>,
        ) -> Self::WriteRes {
            assert_eq!(subscribed, WriteEvent::BASIC_EVENT);
            assert!(!batch.modifies.is_empty());
            self.writes.lock().push(batch);
            let write_result = self.write_result;
            let mut finished = false;
            futures::stream::poll_fn(move |_| {
                if finished {
                    return std::task::Poll::Ready(None);
                }
                finished = true;
                let mut result = write_result();
                if let Some(callback) = on_applied.take() {
                    callback(&mut result);
                }
                std::task::Poll::Ready(Some(WriteEvent::Finished(result)))
            })
        }

        fn get_kvengine(&self) -> Option<kvengine::Engine> {
            Some(self.engine.clone())
        }
    }

    struct WriteDetailFixture {
        scheduler: Scheduler<WriteDetailEngine, MockLockManager>,
        _read_pool: ReadPoolHandle,
        _engine: kvengine::test_engine::TestEngine,
        writes: Arc<Mutex<Vec<WriteData>>>,
    }

    fn new_scheduler_for_write_details<E: Engine>(
        engine: E,
        flow_controller: Arc<FlowController>,
        pending_write_threshold: usize,
    ) -> (ReadPoolHandle, Scheduler<E, MockLockManager>) {
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(pending_write_threshold as u64),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            flow_controller,
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool.clone()),
            None,
        );
        (read_pool, scheduler)
    }

    fn new_write_detail_fixture(flow_controller: Arc<FlowController>) -> WriteDetailFixture {
        new_write_detail_fixture_with_result(flow_controller, || Ok(()))
    }

    fn new_write_detail_fixture_with_result(
        flow_controller: Arc<FlowController>,
        write_result: fn() -> EngineResult<()>,
    ) -> WriteDetailFixture {
        let (engine, _apply_tx) = kvengine::test_engine::new_test_engine();
        let writes = Arc::new(Mutex::new(Vec::new()));
        let scheduler_engine = WriteDetailEngine {
            engine: engine.engine.clone(),
            writes: writes.clone(),
            write_result,
        };
        let (read_pool, scheduler) =
            new_scheduler_for_write_details(scheduler_engine, flow_controller, 100 << 20);
        WriteDetailFixture {
            scheduler,
            _read_pool: read_pool,
            _engine: engine,
            writes,
        }
    }

    #[derive(Clone)]
    struct ScriptedWriteEngine {
        inner: TestKvEngine,
        finish_write: Arc<tokio::sync::Notify>,
        write_started: Arc<AtomicBool>,
    }

    impl ScriptedWriteEngine {
        fn new(inner: TestKvEngine) -> Self {
            Self {
                inner,
                finish_write: Arc::new(tokio::sync::Notify::new()),
                write_started: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl Engine for ScriptedWriteEngine {
        type Snap = <TestKvEngine as Engine>::Snap;
        type Local = <TestKvEngine as Engine>::Local;

        fn kv_engine(&self) -> Option<Self::Local> {
            self.inner.kv_engine()
        }

        fn modify_on_kv_engine(
            &self,
            _region_modifies: HashMap<u64, Vec<Modify>>,
        ) -> EngineResult<()> {
            unreachable!("scripted scheduler test does not write a local engine directly")
        }

        type SnapshotRes = <TestKvEngine as Engine>::SnapshotRes;

        fn async_snapshot(&mut self, ctx: SnapContext<'_>) -> Self::SnapshotRes {
            self.inner.async_snapshot(ctx)
        }

        type WriteRes = Pin<Box<dyn futures::Stream<Item = WriteEvent> + Send>>;

        fn async_write(
            &self,
            _ctx: &Context,
            _batch: WriteData,
            _subscribed: u8,
            _on_applied: Option<tikv_kv::OnAppliedCb>,
            _tracker: Option<TrackerToken>,
        ) -> Self::WriteRes {
            self.write_started.store(true, Ordering::SeqCst);
            let finish_write = self.finish_write.clone();
            Box::pin(futures::stream::unfold(
                (0, finish_write),
                |(event_index, finish_write)| async move {
                    match event_index {
                        0 => Some((WriteEvent::Proposed, (1, finish_write))),
                        1 => Some((WriteEvent::Committed, (2, finish_write))),
                        2 => {
                            finish_write.notified().await;
                            Some((WriteEvent::Finished(Ok(())), (3, finish_write)))
                        }
                        _ => None,
                    }
                },
            ))
        }
    }

    fn new_test_scheduler_with_engine<E: Engine>(engine: E) -> Scheduler<E, MockLockManager> {
        new_test_scheduler_with_engine_and_flow_controller(
            engine,
            Arc::new(FlowController::NoLimit),
        )
    }

    fn new_test_scheduler_with_engine_and_flow_controller<E: Engine>(
        engine: E,
        flow_controller: Arc<FlowController>,
    ) -> Scheduler<E, MockLockManager> {
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        Scheduler::new(
            engine.clone(),
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            flow_controller,
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(new_read_pool_handle(engine)),
            None,
        )
    }

    // TODO(cosven): use this in the following test cases to reduce duplicate code.
    fn new_test_scheduler() -> (Scheduler<BTreeEngine, MockLockManager>, BTreeEngine) {
        let engine = TestEngineBuilder::new().build().unwrap();
        (new_test_scheduler_with_engine(engine.clone()), engine)
    }

    fn push_test_waiter<E: Engine>(
        scheduler: &Scheduler<E, MockLockManager>,
        key: &Key,
        start_ts: TimeStamp,
        is_lock_upgrade: bool,
        resumable: bool,
    ) -> (
        LockWaitToken,
        std_mpsc::Receiver<Result<PessimisticLockKeyResult, crate::storage::errors::SharedError>>,
    ) {
        let token = scheduler.inner.lock_mgr.allocate_token();
        let req_states = Arc::new(LockWaitContextSharedState::new_dummy(token, key.clone()));
        let (result_tx, result_rx) = std_mpsc::channel();
        let callback: PessimisticLockKeyCallback = Box::new(move |result, _| {
            result_tx.send(result).unwrap();
        });
        let entry = Box::new(LockWaitEntry {
            key: key.clone(),
            lock_hash: key.gen_hash(),
            parameters: PessimisticLockParameters {
                primary: b"test-waiter-primary".to_vec(),
                start_ts,
                for_update_ts: start_ts,
                wait_timeout: Some(WaitTimeout::Default),
                allow_lock_with_conflict: resumable,
                ..Default::default()
            },
            should_not_exist: false,
            is_shared_lock: false,
            is_lock_upgrade,
            lock_wait_token: token,
            req_states,
            legacy_wake_up_index: None,
            key_cb: Some(callback.into()),
        });
        let mut current_lock = kvrpcpb::LockInfo::default();
        current_lock.set_key(key.to_raw().unwrap());
        current_lock.set_lock_type(kvrpcpb::Op::SharedLock);
        assert!(
            scheduler
                .inner
                .lock_wait_queues
                .push_lock_wait(entry, current_lock)
        );
        (token, result_rx)
    }

    fn scheduler_upgrade_hint(key: &Key, sole_holder_start_ts: TimeStamp) -> SharedLockUpgradeHint {
        SharedLockUpgradeHint {
            key: key.clone(),
            sole_holder_start_ts,
        }
    }

    fn new_test_scheduler_with_pending_write_threshold(
        threshold: usize,
        worker_pool_size: usize,
    ) -> (Scheduler<BTreeEngine, MockLockManager>, BTreeEngine) {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: worker_pool_size,
            scheduler_pending_write_threshold: ReadableSize(threshold as u64),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        (
            Scheduler::new(
                engine.clone(),
                MockLockManager::new(),
                ConcurrencyManager::new(1.into()),
                &config,
                DynamicConfigs {
                    pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                    in_memory_pessimistic_lock: Arc::new(
                        AtomicInMemoryPessimisticLockSetting::new(
                            InMemoryPessimisticLockSetting::Disabled,
                        ),
                    ),
                    wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                    in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                    in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
                },
                Arc::new(FlowController::NoLimit),
                DummyReporter,
                ResourceTagFactory::new_for_test(),
                latest_feature_gate(),
                SchedulerPool::Merged(new_read_pool_handle(engine.clone())),
                None,
            ),
            engine,
        )
    }

    fn new_read_pool_handle<E: Engine>(engine: E) -> ReadPoolHandle {
        let read_pool =
            build_read_pool_for_test(&StorageReadPoolConfig::default_for_test(), engine);
        ReadPool::from(read_pool).handle()
    }

    fn context_with_keyspace_id(keyspace_id: u32) -> Context {
        let mut ctx = Context::default();
        ctx.set_keyspace_id(keyspace_id);
        ctx
    }

    fn keyspace_key(keyspace_id: u32, payload_len: usize, fill: u8) -> Key {
        let mut raw = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        raw.extend(std::iter::repeat_n(fill, payload_len));
        Key::from_raw(&raw)
    }

    #[test]
    fn test_prepared_write_charge_uses_common_txn_prefix_and_counts_the_entire_batch() {
        let mut ctx = context_with_keyspace_id(99);
        ctx.set_api_version(kvrpcpb::ApiVersion::V2);
        let spanning = Some((7, None));
        let point = |id| Modify::DeleteLock(keyspace_key(id, 8, b'a'));
        let legacy = || Modify::DeleteLock(Key::from_raw(b"legacy"));
        for (modifies, expected_keyspace) in [
            (vec![point(23), point(23)], 23),
            (vec![point(0), point(0)], 0),
            (vec![point(23), point(24), point(23)], 7),
            (vec![point(23), legacy(), point(23)], 7),
            (vec![legacy(), point(23)], 7),
            (vec![], 7),
        ] {
            let bytes = modifies.iter().map(Modify::size).sum();
            let write = WriteData::from_modifies(modifies);
            assert_eq!(
                prepared_write_charge(&write, spanning, &ctx, CommandKind::resolve_lock),
                (bytes, expected_keyspace)
            );
            assert_eq!(
                prepared_write_charge(&write, Some((7, Some(11))), &ctx, CommandKind::resolve_lock),
                (bytes, 11)
            );
            assert_eq!(
                prepared_write_charge(&write, None, &ctx, CommandKind::resolve_lock),
                (bytes, 99)
            );
        }
    }

    #[test]
    fn test_prepared_write_charge_preserves_file_discount_and_region_fallback() {
        let mut ctx = context_with_keyspace_id(99);
        ctx.set_api_version(kvrpcpb::ApiVersion::V2);
        for modifies in [
            vec![],
            vec![Modify::PutLock(keyspace_key(23, 8, b'a'), vec![1; 32])],
        ] {
            let bytes = modifies.iter().map(Modify::size).sum::<usize>() + 50;
            let mut write = WriteData::from_modifies(modifies);
            write.txn_file = Some(tikv_kv::TxnFileWriteData {
                txn_file_ref: Default::default(),
                write_bytes: 101,
            });
            assert_eq!(write.size(), bytes);
            assert_eq!(
                prepared_write_charge(&write, Some((7, None)), &ctx, CommandKind::prewrite),
                (bytes, 7)
            );
            assert_eq!(
                prepared_write_charge(&write, Some((7, Some(11))), &ctx, CommandKind::prewrite),
                (bytes, 11)
            );
            assert_eq!(
                prepared_write_charge(&write, None, &ctx, CommandKind::prewrite),
                (bytes, 99)
            );
        }
    }

    #[test]
    fn test_prepared_write_charge_uses_context_only_for_request_scoped_v2_writes() {
        // Distinct context, prefix, and Region IDs make the attribution source
        // observable.
        let write = WriteData::from_modifies(vec![
            Modify::PutLock(keyspace_key(23, 8, b'a'), vec![0; 64]),
            Modify::DeleteLock(keyspace_key(23, 8, b'b')),
        ]);
        let bytes = write.size();
        for id in [0, 99] {
            let mut ctx = context_with_keyspace_id(id);
            ctx.set_api_version(kvrpcpb::ApiVersion::V2);
            let spanning = Some((7, None));
            for tag in [
                CommandKind::prewrite,
                CommandKind::acquire_pessimistic_lock,
                CommandKind::commit,
                CommandKind::cleanup,
                CommandKind::rollback,
                CommandKind::txn_heart_beat,
                CommandKind::check_txn_status,
                CommandKind::check_secondary_locks,
                CommandKind::resolve_lock_lite,
            ] {
                assert_eq!(
                    prepared_write_charge(&write, spanning, &ctx, tag),
                    (bytes, id)
                );
            }
            for tag in [
                CommandKind::resolve_lock,
                CommandKind::resolve_lock_background,
                CommandKind::pessimistic_rollback,
                CommandKind::acquire_pessimistic_lock_resumed,
                CommandKind::txn_file,
            ] {
                assert_eq!(
                    prepared_write_charge(&write, spanning, &ctx, tag),
                    (bytes, 23)
                );
            }
            assert_eq!(
                prepared_write_charge(&write, Some((7, Some(11))), &ctx, CommandKind::prewrite),
                (bytes, 11)
            );
            ctx.set_api_version(kvrpcpb::ApiVersion::V1);
            assert_eq!(
                prepared_write_charge(&write, spanning, &ctx, CommandKind::prewrite),
                (bytes, 23)
            );
        }
    }

    #[test]
    fn test_prepared_write_above_store_pending_limit_is_granted_on_idle_store() {
        use kvengine::limiter::{LimiterOptions, StoreLimiter};

        let (engine, _apply_tx) = kvengine::test_engine::new_test_engine();
        let writes = Arc::new(Mutex::new(Vec::new()));
        let scheduler_engine = WriteDetailEngine {
            engine: engine.engine.clone(),
            writes: writes.clone(),
            write_result: || Ok(()),
        };
        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 64 << 20,
            hard_limit: 128 << 20,
            min_speed_limit: 1 << 20,
            max_speed_limit: 100 << 20,
        }));
        store.update_usage(&kvengine::ShardTag::default(), 0, || None);
        let (_read_pool, scheduler) = new_scheduler_for_write_details(
            scheduler_engine,
            Arc::new(FlowController::Cloud(store)),
            8 << 20,
        );
        scheduler.set_tenant_store_limiter_mode("enforce").unwrap();

        // Keep individual values small while the prepared batch exceeds 8 MiB.
        let keys: Vec<_> = (0..24)
            .map(|i| format!("oversized-{i:02}").into_bytes())
            .collect();
        let mutations = keys
            .iter()
            .map(|key| Mutation::make_put(Key::from_raw(key), vec![b'x'; 512 << 10]))
            .collect();
        let mut ctx = Context::default();
        ctx.set_max_execution_duration_ms(5000);
        let cmd = commands::Prewrite::new(
            mutations,
            keys[0].clone(),
            10.into(),
            0,
            false,
            0,
            TimeStamp::zero(),
            20.into(),
            None,
            true,
            kvproto::kvrpcpb::AssertionLevel::Off,
            vec![],
            ctx,
        )
        .cmd;
        let (cb, result) = paired_future_callback();
        scheduler.run_cmd(cmd, StorageCallback::Prewrite(cb));
        block_on(result).unwrap().unwrap();
        let writes = writes.lock();
        assert_eq!(writes.len(), 1);
        assert!(writes[0].size() > 12 << 20);
        assert!(writes[0].size() < 16 << 20);
        assert_eq!(
            scheduler
                .inner
                .tenant_store_limiter
                .as_ref()
                .unwrap()
                .pending_requests(),
            0
        );
    }

    fn new_cleanup_reserve_test_scheduler(
        engine: &TestKvEngine,
    ) -> Scheduler<TestKvEngine, MockLockManager> {
        use kvengine::{
            ShardTag,
            limiter::{LimiterOptions, StoreLimiter},
        };

        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 100,
            hard_limit: 200,
            min_speed_limit: 1,
            max_speed_limit: 1,
        }));
        let scheduler = new_test_scheduler_with_engine_and_flow_controller(
            engine.clone(),
            Arc::new(FlowController::Cloud(store.clone())),
        );
        store.update_usage(&ShardTag::default(), 200, || None);
        scheduler.set_tenant_store_limiter_mode("enforce").unwrap();
        scheduler
    }

    #[test]
    fn test_transaction_cleanup_unlocks_when_ordinary_store_queue_is_full() {
        use kvengine::test_engine::KEYSPACE_ID;
        use kvproto::kvrpcpb::CommitRequest;

        use crate::storage::{mvcc::SnapshotReader, txn::actions::tests::must_prewrite_put};

        let mut engine = TestKvEngine::new().unwrap();
        let read_lock_ts = |engine: &mut TestKvEngine, key: &[u8]| {
            let snapshot = engine.snapshot(Default::default()).unwrap();
            let mut reader = SnapshotReader::new(TimeStamp::zero(), snapshot, true);
            reader
                .load_lock(&Key::from_raw(key))
                .unwrap()
                .map(|lock| lock.left().unwrap().ts.into_inner())
        };
        let key = keyspace_key(KEYSPACE_ID, 8, b'c').into_raw().unwrap();
        let commit_key = keyspace_key(KEYSPACE_ID, 8, b'd').into_raw().unwrap();
        let start_ts = 10;
        must_prewrite_put(&mut engine, &key, b"value", &key, start_ts);
        must_prewrite_put(
            &mut engine,
            &commit_key,
            b"value",
            &commit_key,
            start_ts + 1,
        );
        assert_eq!(read_lock_ts(&mut engine, &key), Some(start_ts));

        let scheduler = new_cleanup_reserve_test_scheduler(&engine);
        let controller = scheduler.inner.tenant_store_limiter.as_ref().unwrap();
        let deadline = Deadline::from_now(Duration::from_secs(10)).inner();
        let ordinary_keyspace = KEYSPACE_ID + 1;

        // Hold bucket debt so an ordinary request fills the ordinary byte budget
        // at the real admission point without allocating a matching payload.
        let debt = block_on(controller.acquire(
            ordinary_keyspace,
            4096,
            std::time::Instant::now(),
            deadline,
        ))
        .unwrap();
        let mut ordinary = Box::pin(controller.acquire(
            ordinary_keyspace,
            99 << 20,
            std::time::Instant::now(),
            deadline,
        ));
        assert!(block_on(async {
            futures::poll!(ordinary.as_mut()).is_pending()
        }));
        assert_eq!(controller.pending_requests(), 1);
        assert!(matches!(
            block_on(controller.acquire(KEYSPACE_ID, 1, std::time::Instant::now(), deadline)),
            Err(TenantWaitError::Full)
        ));

        // A commit that would also remove a lock cannot use the reserve with
        // client-supplied high priority.
        let running = scheduler.inner.sched_pending_write_threshold_per_keyspace;
        scheduler
            .inner
            .inc_running_write_bytes(KEYSPACE_ID, running);
        let mut ctx = context_with_keyspace_id(KEYSPACE_ID);
        ctx.set_region_id(1);
        ctx.set_max_execution_duration_ms(10_000);
        let mut commit_ctx = ctx.clone();
        commit_ctx.set_priority(CommandPri::High);
        let mut commit = CommitRequest::default();
        commit.set_context(commit_ctx);
        commit.set_start_version(start_ts + 1);
        commit.set_commit_version(start_ts + 2);
        commit.set_keys(vec![commit_key.clone()].into());
        let commit: TypedCommand<TxnStatus> = commit.into();
        let (callback, result) = std_mpsc::channel();
        scheduler.run_cmd(
            commit.cmd,
            StorageCallback::TxnStatus(Box::new(move |res| {
                let _ = callback.send(res);
            })),
        );
        assert!(matches!(
            result.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(StorageError(box StorageErrorInner::SchedTooBusy))
        ));
        assert_eq!(read_lock_ts(&mut engine, &commit_key), Some(start_ts + 1));

        // The cleanup reaches reserved admission despite its tenant and the
        // ordinary Store queue both being full.
        let mut request = BatchRollbackRequest::default();
        request.set_context(ctx);
        request.set_start_version(start_ts);
        request.set_keys(vec![key.clone()].into());
        let command: TypedCommand<()> = request.into();
        let (callback, result) = std_mpsc::channel();
        scheduler.run_cmd(
            command.cmd,
            StorageCallback::Boolean(Box::new(move |res| {
                let _ = callback.send(res);
            })),
        );
        let wait_until = std::time::Instant::now() + Duration::from_secs(5);
        while controller.pending_requests() != 2 {
            if let Ok(result) = result.try_recv() {
                panic!("rollback returned before reserving capacity: {:?}", result);
            }
            assert!(
                std::time::Instant::now() < wait_until,
                "cleanup did not join the full ordinary queue"
            );
            thread::sleep(Duration::from_millis(1));
        }

        // Refunding the debt ties both keyspaces at the same virtual time.
        // Normal grant order picks the lower keyspace ID, so the rollback
        // applies while the ordinary write remains in the queue.
        drop(debt);
        controller.tick();
        result
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        scheduler
            .inner
            .dec_running_write_bytes(KEYSPACE_ID, running);
        assert_eq!(read_lock_ts(&mut engine, &key), None);
        assert_eq!(controller.pending_requests(), 1);
        drop(ordinary);
    }

    #[test]
    fn test_check_secondary_locks_uses_cleanup_reserve_only_for_unlock() {
        use kvengine::test_engine::KEYSPACE_ID;

        use crate::storage::{
            mvcc::tests::{must_get_rollback_ts, must_get_rollback_ts_none, must_unlocked},
            txn::tests::must_acquire_pessimistic_lock,
            types::SecondaryLocksStatus,
        };

        let mut engine = TestKvEngine::new().unwrap();
        let locked = keyspace_key(KEYSPACE_ID, 8, b'l');
        let missing = keyspace_key(KEYSPACE_ID, 8, b'm');
        let raw_locked = locked.to_raw().unwrap();
        let raw_missing = missing.to_raw().unwrap();
        let start_ts = TimeStamp::new(10);
        must_acquire_pessimistic_lock(&mut engine, &raw_locked, &raw_locked, start_ts, start_ts);
        let scheduler = new_cleanup_reserve_test_scheduler(&engine);
        let controller = scheduler.inner.tenant_store_limiter.as_ref().unwrap();

        // Occupy the ordinary byte budget and hold token service in debt.
        let deadline = Deadline::from_now(Duration::from_secs(10)).inner();
        let acquire =
            |bytes| controller.acquire(KEYSPACE_ID + 1, bytes, std::time::Instant::now(), deadline);
        let debt = block_on(acquire(4096)).unwrap();
        let mut ordinary = Box::pin(acquire(99 << 20));
        assert!(block_on(async {
            futures::poll!(ordinary.as_mut()).is_pending()
        }));

        let check = |key| {
            let mut ctx = context_with_keyspace_id(KEYSPACE_ID);
            ctx.set_region_id(1);
            ctx.set_max_execution_duration_ms(10_000);
            let cmd = commands::CheckSecondaryLocks::new(vec![key], start_ts, ctx).cmd;
            let (send, recv) = std_mpsc::channel();
            scheduler.run_cmd(
                cmd,
                StorageCallback::SecondaryLocksStatus(Box::new(move |result| {
                    let _ = send.send(result);
                })),
            );
            recv
        };

        // With room at scheduler entry, a rollback-only write still hits the full Store
        // queue.
        assert!(matches!(
            check(missing).recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(StorageError(box StorageErrorInner::SchedTooBusy))
        ));
        assert_eq!(controller.pending_requests(), 1);
        must_get_rollback_ts_none(&mut engine, &raw_missing, start_ts);

        // A real unlock can also pass the scheduler's per-keyspace threshold.
        let running = scheduler.inner.sched_pending_write_threshold_per_keyspace;
        scheduler
            .inner
            .inc_running_write_bytes(KEYSPACE_ID, running);
        let result = check(locked);
        let wait_until = std::time::Instant::now() + Duration::from_secs(5);
        while controller.pending_requests() != 2 {
            if let Ok(result) = result.try_recv() {
                panic!(
                    "secondary-lock check returned before obtaining cleanup capacity: {:?}",
                    result
                );
            }
            assert!(
                std::time::Instant::now() < wait_until,
                "unlock did not enter the reserve"
            );
            thread::sleep(Duration::from_millis(1));
        }
        drop(debt);
        controller.tick();
        assert_eq!(
            result
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap(),
            SecondaryLocksStatus::RolledBack
        );
        scheduler
            .inner
            .dec_running_write_bytes(KEYSPACE_ID, running);
        must_unlocked(&mut engine, &raw_locked);
        must_get_rollback_ts(&mut engine, &raw_locked, start_ts);
        assert_eq!(controller.pending_requests(), 1);
    }

    #[test]
    fn test_on_wait_for_lock_forwards_upgrade_classification() {
        let (scheduler, _engine) = new_test_scheduler();
        let key = Key::from_raw(b"upgrade-wait-classification");
        let wait_key = key.clone();
        let start_ts = TimeStamp::new(10);

        let cid = scheduler.inner.gen_id();
        let cmd = commands::Pause::new(vec![key.clone()], 0, Context::default()).cmd;
        let tag = cmd.tag();
        let mut tctx = scheduler.inner.new_task_context(
            Task::new(cid, TrackerToken::default(), TraceContext::default(), cmd),
            SchedulerTaskCallback::NormalRequestCallback(StorageCallback::PessimisticLock(
                Box::new(|_| ()),
            )),
            None,
        );
        assert!(scheduler.inner.latches.acquire(&mut tctx.lock, cid));
        assert!(
            scheduler
                .inner
                .get_task_slot(cid)
                .insert(cid, tctx)
                .is_none()
        );

        let mut holder = kvrpcpb::LockInfo::default();
        holder.set_key(key.to_raw().unwrap());
        holder.set_lock_version(start_ts.into_inner());
        holder.set_lock_type(kvrpcpb::Op::PessimisticLock);

        let mut wrapper = kvrpcpb::LockInfo::default();
        wrapper.set_key(key.to_raw().unwrap());
        wrapper.set_lock_type(kvrpcpb::Op::SharedLock);
        wrapper.set_shared_lock_infos(vec![holder].into());

        let parameters = PessimisticLockParameters {
            primary: b"upgrade-primary".to_vec(),
            start_ts,
            for_update_ts: 11.into(),
            wait_timeout: Some(WaitTimeout::Default),
            ..Default::default()
        };
        let lock_info = WriteResultLockInfo::new(wrapper, parameters, key, false, false);
        assert!(lock_info.is_lock_upgrade);

        scheduler.on_wait_for_lock(&Context::default(), cid, lock_info, TrackerToken::default());

        let tokens = scheduler.inner.lock_mgr.get_all_tokens();
        assert_eq!(tokens.len(), 1);
        let token = *tokens.iter().next().unwrap();
        assert_eq!(scheduler.inner.lock_mgr.is_lock_upgrade(token), Some(true));

        // Complete the empty first write batch as the normal scheduler flow does
        // before canceling the queued lock wait.
        scheduler.on_write_finished(
            cid,
            Some(ProcessResult::Res),
            Ok(()),
            vec![],
            false,
            false,
            vec![],
            vec![],
            tag,
        );
        drop(
            scheduler
                .inner
                .lock_wait_queues
                .remove_by_token(&wait_key, token),
        );
        scheduler.inner.lock_mgr.simulate_timeout_all();
    }

    #[test]
    fn test_shared_lock_upgrade_hints_require_acquired_same_key_latches() {
        let scheduler = new_test_scheduler_with_engine(BTreeEngine::default());
        let latched_key = Key::from_raw(b"latched-upgrade-hint");
        let missing_key = Key::from_raw(b"missing-upgrade-hint");
        let cid = scheduler.inner.gen_id();
        let cmd = commands::Pause::new(vec![latched_key], 0, Context::default()).cmd;
        let mut lock = cmd.gen_lock();
        assert!(scheduler.inner.latches.acquire(&mut lock, cid));

        let hints = vec![scheduler_upgrade_hint(&missing_key, 10.into())];
        assert!(lock.acquired());
        assert!(
            !Scheduler::<BTreeEngine, MockLockManager>::shared_lock_upgrade_hints_are_latched(
                &lock, &hints,
            )
        );
        assert!(scheduler.inner.latches.release(&lock, cid, None).is_empty());
    }

    #[test]
    fn test_shared_lock_upgrade_hints_run_before_released_locks() {
        let scheduler = new_test_scheduler_with_engine(BTreeEngine::default());
        let key = Key::from_raw(b"upgrade-hint-before-release");
        let (pending_token, pending_rx) =
            push_test_waiter(&scheduler, &key, 10.into(), true, false);
        let (ordinary_token, _ordinary_rx) =
            push_test_waiter(&scheduler, &key, 20.into(), false, true);
        let mut released_locks = ReleasedLocks::new();
        released_locks.push(Some(ReleasedLock::new(
            30.into(),
            TimeStamp::zero(),
            key.clone(),
            true,
        )));

        let woken = scheduler.on_shared_lock_upgrade_hints_and_release_locks(
            vec![scheduler_upgrade_hint(&key, 10.into())],
            released_locks,
        );

        let pending_err = pending_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("matching hint should consume the pending upgrader")
            .unwrap_err();
        assert!(format!("{pending_err:?}").contains("PessimisticRetry"));
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].lock_wait_token, ordinary_token);
        assert_ne!(woken[0].lock_wait_token, pending_token);
    }

    #[test]
    fn test_new_acquired_locks_publish_only_after_confirmed_write() {
        enum WriteOutcome {
            Success,
            DeterminedError,
            Undetermined,
        }

        for (outcome, should_publish) in [
            (WriteOutcome::Success, true),
            (WriteOutcome::DeterminedError, false),
            (WriteOutcome::Undetermined, false),
        ] {
            let scheduler = new_test_scheduler_with_engine(BTreeEngine::default());
            let key = Key::from_raw(b"new-acquired-lock-write-outcome");

            let wait_token = scheduler.inner.lock_mgr.allocate_token();
            let req_states = Arc::new(LockWaitContextSharedState::new_dummy(
                wait_token,
                key.clone(),
            ));
            let waiter_cb: PessimisticLockKeyCallback = Box::new(|_, _| {});
            let entry = Box::new(LockWaitEntry {
                key: key.clone(),
                lock_hash: key.gen_hash(),
                parameters: PessimisticLockParameters {
                    primary: b"waiter-primary".to_vec(),
                    start_ts: 20.into(),
                    for_update_ts: 21.into(),
                    wait_timeout: Some(WaitTimeout::Default),
                    ..Default::default()
                },
                should_not_exist: false,
                is_shared_lock: false,
                is_lock_upgrade: false,
                lock_wait_token: wait_token,
                req_states,
                legacy_wake_up_index: None,
                key_cb: Some(waiter_cb.into()),
            });
            let mut current_lock = kvrpcpb::LockInfo::default();
            current_lock.set_key(key.to_raw().unwrap());
            current_lock.set_lock_version(10);
            current_lock.set_lock_type(kvrpcpb::Op::PessimisticLock);
            assert!(
                scheduler
                    .inner
                    .lock_wait_queues
                    .push_lock_wait(entry, current_lock)
            );

            let cid = scheduler.inner.gen_id();
            let cmd = commands::Pause::new(vec![key.clone()], 0, Context::default()).cmd;
            let tag = cmd.tag();
            let (callback, callback_future) = paired_future_callback();
            let mut tctx = scheduler.inner.new_task_context(
                Task::new(cid, TrackerToken::default(), TraceContext::default(), cmd),
                SchedulerTaskCallback::NormalRequestCallback(StorageCallback::Boolean(callback)),
                None,
            );
            assert!(scheduler.inner.latches.acquire(&mut tctx.lock, cid));
            tctx.task.take();
            assert!(
                scheduler
                    .inner
                    .get_task_slot(cid)
                    .insert(cid, tctx)
                    .is_none()
            );

            let mut holder = kvrpcpb::LockInfo::default();
            holder.set_key(key.to_raw().unwrap());
            holder.set_lock_version(30);
            holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
            let mut shared_wrapper = kvrpcpb::LockInfo::default();
            shared_wrapper.set_key(key.to_raw().unwrap());
            shared_wrapper.set_lock_type(kvrpcpb::Op::SharedLock);
            shared_wrapper.set_shared_lock_infos(vec![holder].into());

            let write_result = match outcome {
                WriteOutcome::Success => Ok(()),
                WriteOutcome::DeterminedError => {
                    let mut region_error = kvproto::errorpb::Error::default();
                    region_error.mut_region_not_found().set_region_id(42);
                    Err(tikv_kv::ErrorInner::Request(region_error).into())
                }
                WriteOutcome::Undetermined => Err(tikv_kv::ErrorInner::Undetermined(
                    "test undetermined result".to_owned(),
                )
                .into()),
            };

            scheduler.on_write_finished(
                cid,
                Some(ProcessResult::Res),
                write_result,
                vec![],
                false,
                false,
                vec![shared_wrapper],
                vec![],
                tag,
            );

            assert_eq!(block_on(callback_future).unwrap().is_ok(), should_publish);
            assert_eq!(
                scheduler.inner.lock_mgr.update_wait_for_event_count(),
                usize::from(should_publish)
            );
            assert!(!scheduler.inner.get_task_slot(cid).contains_key(&cid));
            assert!(
                scheduler
                    .inner
                    .lock_wait_queues
                    .remove_by_token(&key, wait_token)
                    .is_some()
            );
        }
    }

    #[test]
    fn test_speculative_upgrade_hint_keeps_retry_behind_writer_latch() {
        let key = Key::from_raw(b"speculative-hint-writer-latch");
        let mut shared_locks = txn_types::SharedLocks::new();
        for start_ts in [10, 20] {
            shared_locks
                .insert_lock(mvcc::Lock::new(
                    mvcc::LockType::Pessimistic,
                    b"shared-holder-primary".to_vec(),
                    start_ts.into(),
                    1000,
                    None,
                    start_ts.into(),
                    1,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }

        let inner = TestKvEngine::new().unwrap();
        let mut setup_txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new(TimeStamp::zero()),
        );
        setup_txn.put_shared_locks(
            key.clone(),
            shared_locks,
            mvcc::SharedLockMutation::NewWrapper,
        );
        let mut setup_write = WriteData::from_modifies(setup_txn.into_modifies());
        setup_write.extra.req_type = txn_types::ReqType::PessimisticLock;
        inner.write(&Context::default(), setup_write).unwrap();

        let engine = ScriptedWriteEngine::new(inner);
        let finish_write = engine.finish_write.clone();
        let write_started = engine.write_started.clone();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let scheduler_pool = SchedulerPool::Separated(SchedPool::new_yatp(
            engine.clone(),
            1,
            DummyReporter,
            latest_feature_gate(),
            "scripted-upgrade-hint",
            config.scheduler_keyspace_fairness,
            false,
        ));
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            scheduler_pool,
            None,
        );
        let (_pending_token, pending_rx) =
            push_test_waiter(&scheduler, &key, 10.into(), true, false);

        let cid = scheduler.inner.gen_id();
        let command = commands::PessimisticRollback::new(
            vec![key.clone()],
            20.into(),
            20.into(),
            None,
            Context::default(),
        )
        .cmd;
        let (write_tx, write_rx) = std_mpsc::channel();
        let mut tctx = scheduler.inner.new_task_context(
            Task::new(
                cid,
                TrackerToken::default(),
                TraceContext::default(),
                command,
            ),
            SchedulerTaskCallback::NormalRequestCallback(StorageCallback::Booleans(Box::new(
                move |result| write_tx.send(result).unwrap(),
            ))),
            None,
        );
        assert!(scheduler.inner.latches.acquire(&mut tctx.lock, cid));
        tctx.on_schedule();
        let task = tctx.task.take().unwrap();
        assert!(
            scheduler
                .inner
                .get_task_slot(cid)
                .insert(cid, tctx)
                .is_none()
        );
        scheduler.execute(task);

        let pending_err = pending_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|err| {
                panic!(
                    "matching speculative hint should retry the pending upgrader: {err:?}; write_started={}, queue_entries={}, writer_result={:?}",
                    write_started.load(Ordering::SeqCst),
                    scheduler.inner.lock_wait_queues.entry_count(),
                    write_rx.try_recv(),
                )
            })
            .unwrap_err();
        assert!(format!("{pending_err:?}").contains("PessimisticRetry"));

        let (probe_tx, probe_rx) = std_mpsc::channel();
        scheduler.schedule_command(
            None,
            commands::Pause::new(vec![key], 0, Context::default()).cmd,
            SchedulerTaskCallback::NormalRequestCallback(StorageCallback::Boolean(Box::new(
                move |result| probe_tx.send(result).unwrap(),
            ))),
            None,
        );
        assert!(matches!(
            probe_rx.recv_timeout(Duration::from_millis(100)),
            Err(std_mpsc::RecvTimeoutError::Timeout)
        ));

        finish_write.notify_one();
        write_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("writer should finish after the scripted Finished event")
            .unwrap();
        probe_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("same-key probe should run after the writer releases its latch")
            .unwrap();
    }

    #[test]
    fn test_async_resolve_lock_disabled_falls_back_to_normal_resolve() {
        let (scheduler, _engine) = new_test_scheduler();
        assert_eq!(
            scheduler.get_async_resolve_lock_batch_interval(),
            Duration::from_millis(500)
        );

        scheduler.set_async_resolve_lock_batch_interval(Duration::ZERO);
        let cmd = commands::ResolveLockAsync::new(
            vec![(TimeStamp::new(1), TimeStamp::new(2))]
                .into_iter()
                .collect(),
            Context::default(),
        )
        .cmd;

        let cmd = scheduler.apply_async_resolve_lock_config(cmd);
        match cmd {
            Command::ResolveLockReadPhase(cmd) => {
                assert!(!cmd.is_background);
                assert!(cmd.scan_key.is_none());
                assert_eq!(
                    cmd.txn_status.get(&TimeStamp::new(1)),
                    Some(&TimeStamp::new(2))
                );
            }
            other => panic!("unexpected command after fallback: {:?}", other),
        }
    }

    #[test]
    fn test_scheduler_inner_drop_shuts_down_background_pool() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            scheduler_background_worker_pool_size: 2,
            enable_async_apply_prewrite: false,
            ..Default::default()
        };

        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool),
            None,
        );

        // Spawn a long-running task in the background pool to verify it gets shut down
        let task_started = Arc::new(AtomicBool::new(false));
        let task_cancelled = Arc::new(AtomicBool::new(false));
        let task_started_clone = task_started.clone();
        let task_cancelled_clone = task_cancelled.clone();

        scheduler.inner.spawn_background(async move {
            task_started_clone.store(true, Ordering::SeqCst);
            // Simulate a long-running background task
            for i in 0..50 {
                tokio::time::sleep(Duration::from_millis(10)).await;
                if i % 10 == 0 {
                    // Check if we should stop (this simulates a cooperative cancellation)
                    tokio::task::yield_now().await;
                }
            }
            // If we reach here without being cancelled, the task completed normally
            task_cancelled_clone.store(false, Ordering::SeqCst);
        });

        // Wait a bit to ensure the task has started
        thread::sleep(Duration::from_millis(50));
        assert!(task_started.load(Ordering::SeqCst));

        // Keep an additional reference to the background pool
        let _background_pool_ref = scheduler.inner.background_pool.clone();

        // Drop the scheduler, which should trigger the Drop implementation
        drop(scheduler);

        // If we reach here without panicking, the test passes
        // The background pool reference will be dropped at the end of this
        // scope
    }

    #[test]
    fn test_scheduler_inner_drop_multiple_schedulers() {
        // Test creating and dropping multiple schedulers to ensure proper cleanup
        for _ in 0..3 {
            let engine = TestEngineBuilder::new().build().unwrap();
            let config = Config {
                scheduler_concurrency: 1024,
                scheduler_worker_pool_size: 1,
                scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
                scheduler_background_worker_pool_size: 1,
                enable_async_apply_prewrite: false,
                ..Default::default()
            };

            let read_pool = new_read_pool_handle(engine.clone());
            let scheduler = Scheduler::new(
                engine,
                MockLockManager::new(),
                ConcurrencyManager::new(1.into()),
                &config,
                DynamicConfigs {
                    pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                    in_memory_pessimistic_lock: Arc::new(
                        AtomicInMemoryPessimisticLockSetting::new(
                            InMemoryPessimisticLockSetting::Disabled,
                        ),
                    ),
                    wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                    in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                    in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
                },
                Arc::new(FlowController::NoLimit),
                DummyReporter,
                ResourceTagFactory::new_for_test(),
                latest_feature_gate(),
                SchedulerPool::Merged(read_pool),
                None,
            );

            // Spawn a background task
            scheduler.inner.spawn_background(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
            });

            // Drop the scheduler - should clean up properly
            drop(scheduler);

            // Brief pause between iterations
            thread::sleep(Duration::from_millis(10));
        }

        // If we reach here without issues, all schedulers were properly cleaned
        // up.
    }

    #[test]
    fn test_command_latches() {
        let mut temp_map = HashMap::default();
        temp_map.insert(10.into(), 20.into());
        let readonly_cmds: Vec<Command> = vec![
            commands::ResolveLockReadPhase::new(temp_map.clone(), None, false, Context::default())
                .into(),
            commands::MvccByKey::new(Key::from_raw(b"k"), Context::default()).into(),
            commands::MvccByStartTs::new(25.into(), Context::default()).into(),
        ];
        let write_cmds: Vec<Command> = vec![
            commands::Prewrite::with_defaults(
                vec![Mutation::make_put(Key::from_raw(b"k"), b"v".to_vec())],
                b"k".to_vec(),
                10.into(),
            )
            .into(),
            commands::AcquirePessimisticLock::new(
                vec![(Key::from_raw(b"k"), false, false)],
                b"k".to_vec(),
                10.into(),
                0,
                false,
                TimeStamp::default(),
                Some(WaitTimeout::Default),
                false,
                TimeStamp::default(),
                false,
                false,
                false,
                Context::default(),
            )
            .into(),
            commands::Commit::new(
                vec![Key::from_raw(b"k")],
                10.into(),
                20.into(),
                false,
                false,
                Context::default(),
            )
            .into(),
            commands::Cleanup::new(
                Key::from_raw(b"k"),
                10.into(),
                20.into(),
                Context::default(),
            )
            .into(),
            commands::Rollback::new(
                vec![Key::from_raw(b"k")],
                10.into(),
                false,
                Context::default(),
            )
            .into(),
            commands::PessimisticRollback::new(
                vec![Key::from_raw(b"k")],
                10.into(),
                20.into(),
                None,
                Context::default(),
            )
            .into(),
            commands::ResolveLock::new(
                temp_map,
                None,
                vec![(
                    Key::from_raw(b"k"),
                    mvcc::Lock::new(
                        mvcc::LockType::Put,
                        b"k".to_vec(),
                        10.into(),
                        20,
                        None,
                        TimeStamp::zero(),
                        0,
                        TimeStamp::zero(),
                    ),
                )],
                Default::default(),
                false,
                Context::default(),
            )
            .into(),
            commands::ResolveLockLite::new(
                10.into(),
                TimeStamp::zero(),
                vec![Key::from_raw(b"k")],
                false,
                Context::default(),
            )
            .into(),
            commands::TxnHeartBeat::new(
                Key::from_raw(b"k"),
                10.into(),
                100,
                false,
                Context::default(),
            )
            .into(),
        ];

        let latches = Latches::new(1024);
        let write_locks: Vec<Lock> = write_cmds
            .into_iter()
            .enumerate()
            .map(|(id, cmd)| {
                let mut lock = cmd.gen_lock();
                assert_eq!(latches.acquire(&mut lock, id as u64), id == 0);
                lock
            })
            .collect();

        for (id, cmd) in readonly_cmds.iter().enumerate() {
            let mut lock = cmd.gen_lock();
            assert!(latches.acquire(&mut lock, id as u64));
        }

        // acquire/release locks one by one.
        let max_id = write_locks.len() as u64 - 1;
        for (id, mut lock) in write_locks.into_iter().enumerate() {
            let id = id as u64;
            if id != 0 {
                assert!(latches.acquire(&mut lock, id));
            }
            let unlocked = latches.release(&lock, id, None);
            if id == max_id {
                assert!(unlocked.is_empty());
            } else {
                assert_eq!(unlocked, vec![id + 1]);
            }
        }
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_acquire_latch_deadline() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool),
            None,
        );

        let mut lock = Lock::new(0, &[Key::from_raw(b"b")], None);
        let cid = scheduler.inner.gen_id();
        assert!(scheduler.inner.latches.acquire(&mut lock, cid));

        let mut req = BatchRollbackRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());

        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));

        // The task waits for 200ms until it acquires the latch, but the execution
        // time limit is 100ms. Before the latch is released, it should return
        // DeadlineExceeded error.
        thread::sleep(Duration::from_millis(200));
        assert!(matches!(
            block_on(f).unwrap(),
            Err(StorageError(box StorageErrorInner::DeadlineExceeded))
        ));
        scheduler.release_latches(lock, cid, None);

        // A new request should not be blocked.
        let mut req = BatchRollbackRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());
        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));
        block_on(f).unwrap().unwrap();
    }

    /// When all latches are acquired, the command should be executed directly.
    /// When any latch is not acquired, the command should be prechecked.
    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_schedule_command_with_fail_fast_mode() {
        let (scheduler, engine) = new_test_scheduler();

        // req can acquire all latches, so it should be executed directly.
        let mut req = BatchRollbackRequest::default();
        req.mut_context().max_execution_duration_ms = 10000;
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());
        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));
        // It must be executed (and succeed).
        block_on(f).unwrap().unwrap();

        // Acquire the latch, so that next command(req2) can't require all latches.
        let mut lock = Lock::new(0, &[Key::from_raw(b"d")], None);
        let cid = scheduler.inner.gen_id();
        assert!(scheduler.inner.latches.acquire(&mut lock, cid));

        engine.trigger_not_leader();

        // req2 can't acquire all latches, req2 will be prechecked.
        let mut req2 = BatchRollbackRequest::default();
        req2.mut_context().max_execution_duration_ms = 10000;
        req2.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"d".to_vec()].into());
        let cmd2: TypedCommand<()> = req2.into();
        let (cb2, f2) = paired_future_callback();
        scheduler.run_cmd(cmd2.cmd, StorageCallback::Boolean(cb2));

        // Precheck should return NotLeader error.
        assert!(matches!(
            block_on(f2).unwrap(),
            Err(StorageError(box StorageErrorInner::Kv(KvError(
                box KvErrorInner::Request(ref e),
            )))) if e.has_not_leader(),
        ));
        // The task context should be owned, and it's cb should be taken.
        let cid2 = cid + 1; // Hack: get the cid of req2.
        let mut task_slot = scheduler.inner.get_task_slot(cid2);
        let tctx = task_slot.get_mut(&cid2).unwrap();
        assert!(!tctx.try_own());
        assert!(tctx.cb.is_none());
    }

    #[test]
    fn test_terminal_undetermined_keeps_legacy_charge_and_allows_enforce_handoff() {
        use kvengine::limiter::{LimiterOptions, StoreLimiter};

        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 100,
            hard_limit: 200,
            min_speed_limit: 10,
            max_speed_limit: 10,
        }));
        store.update_usage(&kvengine::ShardTag::default(), 0, || None);
        let fixture = new_write_detail_fixture_with_result(
            Arc::new(FlowController::Cloud(store.clone())),
            || Err(KvErrorInner::Undetermined("apply callback dropped".to_owned()).into()),
        );
        let scheduler = &fixture.scheduler;
        let cmd = write_detail_prewrite(b"undetermined-prewrite", 5000);
        let (cb, result) = paired_future_callback();
        scheduler.run_cmd(cmd, StorageCallback::Prewrite(cb));
        assert!(matches!(
            block_on(result).unwrap(),
            Err(StorageError(box StorageErrorInner::Kv(KvError(box KvErrorInner::Undetermined(
                _,
            )))))
        ));
        let bytes = fixture.writes.lock()[0].size();
        assert!(bytes > 0);

        // Wait for a new grant through the target ledger before reading the
        // old charge, since the error callback can precede receipt retirement.
        scheduler.set_tenant_store_limiter_mode("enforce").unwrap();
        store.update_usage(&kvengine::ShardTag::default(), 0, || None);
        let controller = scheduler.inner.tenant_store_limiter.as_ref().unwrap();
        let deadline = Deadline::from_now(Duration::from_secs(5)).inner();
        let _next =
            block_on(controller.acquire(1, 1, std::time::Instant::now(), deadline)).unwrap();
        assert_eq!(store.total_bytes_consumed(0), bytes);
    }

    #[test]
    fn test_write_detail_records_store_wait_and_timeout() {
        use kvengine::limiter::{LimiterOptions, StoreLimiter};

        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 100,
            hard_limit: 200,
            min_speed_limit: 1,
            max_speed_limit: 128,
        }));
        let fixture = new_write_detail_fixture(Arc::new(FlowController::Cloud(store.clone())));
        let scheduler = &fixture.scheduler;

        for (key, speed, deadline_ms, succeeds) in [
            (b"waited-store".as_slice(), 128.0, 5000, true),
            (b"expired-store".as_slice(), 1.0, 200, false),
        ] {
            store.set_speed_limit(0, speed);
            // Put real bytes ahead of the request instead of relying on an
            // initially empty bucket or clock overhead to produce a wait.
            assert!(!store.consume(0, 32).is_zero());
            let consumed_before = store.total_bytes_consumed(0);
            let tracker = TestRequestTracker::new();
            let cmd = write_detail_prewrite(key, deadline_ms);
            let started = Instant::now();
            let (cb, result) = paired_future_callback();
            scheduler.run_cmd(cmd, StorageCallback::Prewrite(cb));
            let result = block_on(result).unwrap();

            if succeeds {
                assert!(!result.unwrap().one_pc_commit_ts.is_zero());
            } else {
                assert!(matches!(
                    result,
                    Err(StorageError(box StorageErrorInner::DeadlineExceeded))
                ));
                // Observation must not change the failed grant's refund.
                assert_eq!(store.total_bytes_consumed(0), consumed_before);
            }
            assert_eq!(fixture.writes.lock().len(), 1);
            let detail = tracker.write_detail();
            assert!(detail.get_process_nanos() > 0);
            assert!(detail.get_throttle_nanos() > 0);
            assert!(detail.get_throttle_nanos() <= started.saturating_elapsed().as_nanos() as u64);
        }
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_pool_available_deadline() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool),
            None,
        );

        // Spawn a task that sleeps for 500ms to occupy the pool. The next request
        // cannot run within 500ms.
        scheduler
            .inner
            .worker_pool
            .spawn(
                async { thread::sleep(Duration::from_millis(500)) },
                CommandPri::Normal,
                DEFAULT_KEYSPACE_ID,
                1,
            )
            .unwrap();

        let mut req = BatchRollbackRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());

        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));

        // But the max execution duration is 100ms, so the deadline is exceeded.
        assert!(matches!(
            block_on(f).unwrap(),
            Err(StorageError(box StorageErrorInner::DeadlineExceeded))
        ));

        // A new request should not be blocked.
        let mut req = BatchRollbackRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());
        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));
        block_on(f).unwrap().unwrap();
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_flow_control_trottle_deadline() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool),
            None,
        );

        let mut req = CheckTxnStatusRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_primary_key(b"a".to_vec());
        req.set_lock_ts(10);
        req.set_rollback_if_not_exist(true);

        let cmd: TypedCommand<TxnStatus> = req.into();
        let (cb, f) = paired_future_callback();

        scheduler.inner.flow_controller.enable(true);
        scheduler.inner.flow_controller.set_speed_limit(0, 1.0);
        scheduler.run_cmd(cmd.cmd, StorageCallback::TxnStatus(cb));
        // The task waits for 200ms until it locks the control_mutex, but the execution
        // time limit is 100ms. Before the mutex is locked, it should return
        // DeadlineExceeded error.
        thread::sleep(Duration::from_millis(200));
        assert!(matches!(
            block_on(f).unwrap(),
            Err(StorageError(box StorageErrorInner::DeadlineExceeded))
        ));
        // should unconsume if the request fails
        assert_eq!(scheduler.inner.flow_controller.total_bytes_consumed(0), 0);

        // A new request should not be blocked without flow control.
        scheduler
            .inner
            .flow_controller
            .set_speed_limit(0, f64::INFINITY);
        let mut req = CheckTxnStatusRequest::default();
        req.mut_context().max_execution_duration_ms = 100;
        req.set_primary_key(b"a".to_vec());
        req.set_lock_ts(10);
        req.set_rollback_if_not_exist(true);

        let cmd: TypedCommand<TxnStatus> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::TxnStatus(cb));
        block_on(f).unwrap().unwrap();
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_accumulate_many_expired_commands() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };
        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(true)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            latest_feature_gate(),
            SchedulerPool::Merged(read_pool),
            None,
        );

        let mut lock = Lock::new(0, &[Key::from_raw(b"b")], None);
        let cid = scheduler.inner.gen_id();
        assert!(scheduler.inner.latches.acquire(&mut lock, cid));

        // Push lots of requests in the queue.
        for _ in 0..65536 {
            let mut req = BatchRollbackRequest::default();
            req.mut_context().max_execution_duration_ms = 100;
            req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());

            let cmd: TypedCommand<()> = req.into();
            let (cb, _) = paired_future_callback();
            scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));
        }

        // The task waits for 200ms until it acquires the latch, but the execution
        // time limit is 100ms.
        thread::sleep(Duration::from_millis(200));

        // When releasing the lock, the queuing tasks should be all waken up without
        // stack overflow.
        scheduler.release_latches(lock, cid, None);

        // A new request should not be blocked.
        let mut req = BatchRollbackRequest::default();
        req.set_keys(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into());
        let cmd: TypedCommand<()> = req.into();
        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Boolean(cb));
        block_on(f).unwrap().unwrap();
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_per_keyspace_pending_write_quota_blocks_only_one_keyspace() {
        let global_threshold = 1000;
        let per_keyspace_threshold = per_keyspace_pending_write_threshold(global_threshold);
        let (scheduler, _engine) =
            new_test_scheduler_with_pending_write_threshold(global_threshold, 1);

        let keyspace_a = 1;
        let keyspace_b = 2;

        let keys_a = vec![
            keyspace_key(keyspace_a, 220, b'a'),
            keyspace_key(keyspace_a, 220, b'b'),
        ];
        let write_bytes_a: usize = keys_a.iter().map(|k| k.as_encoded().len()).sum();
        assert!(write_bytes_a > per_keyspace_threshold);
        assert!(write_bytes_a < global_threshold);

        let (cb_a, f_a) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(keys_a, 200, context_with_keyspace_id(keyspace_a)).into(),
            StorageCallback::Boolean(cb_a),
        );

        let (cb_a2, f_a2) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(
                vec![keyspace_key(keyspace_a, 16, b'c')],
                0,
                context_with_keyspace_id(keyspace_a),
            )
            .into(),
            StorageCallback::Boolean(cb_a2),
        );
        assert!(matches!(
            block_on(f_a2).unwrap(),
            Err(StorageError(box StorageErrorInner::SchedTooBusy))
        ));

        let (cb_b, f_b) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(
                vec![keyspace_key(keyspace_b, 16, b'd')],
                0,
                context_with_keyspace_id(keyspace_b),
            )
            .into(),
            StorageCallback::Boolean(cb_b),
        );
        block_on(f_b).unwrap().unwrap();
        block_on(f_a).unwrap().unwrap();
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_global_pending_write_quota_still_enforced() {
        let global_threshold = 1000;
        let per_keyspace_threshold = per_keyspace_pending_write_threshold(global_threshold);
        let (scheduler, _engine) =
            new_test_scheduler_with_pending_write_threshold(global_threshold, 1);

        let keyspace_ids = [1_u32, 2, 3, 4];
        let mut futures = Vec::new();
        let mut total_pending = 0;

        for (idx, keyspace_id) in keyspace_ids.iter().enumerate() {
            let key = keyspace_key(*keyspace_id, 220, b'a' + idx as u8);
            let write_bytes = key.as_encoded().len();
            assert!(write_bytes < per_keyspace_threshold);
            total_pending += write_bytes;

            let (cb, f) = paired_future_callback();
            scheduler.run_cmd(
                commands::Pause::new(vec![key], 200, context_with_keyspace_id(*keyspace_id)).into(),
                StorageCallback::Boolean(cb),
            );
            futures.push(f);
        }
        assert!(total_pending > global_threshold);

        let (cb, f) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(
                vec![keyspace_key(1, 16, b'z')],
                0,
                context_with_keyspace_id(1),
            )
            .into(),
            StorageCallback::Boolean(cb),
        );
        assert!(matches!(
            block_on(f).unwrap(),
            Err(StorageError(box StorageErrorInner::SchedTooBusy))
        ));

        for f in futures {
            block_on(f).unwrap().unwrap();
        }
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_pending_write_quota_uses_context_keyspace_id() {
        let global_threshold = 1000;
        let per_keyspace_threshold = per_keyspace_pending_write_threshold(global_threshold);
        let (scheduler, _engine) =
            new_test_scheduler_with_pending_write_threshold(global_threshold, 1);

        let keyspace_busy = 1;
        let keyspace_context = 2;
        let busy_keys = vec![
            keyspace_key(keyspace_busy, 220, b'a'),
            keyspace_key(keyspace_busy, 220, b'b'),
        ];
        let busy_write_bytes: usize = busy_keys.iter().map(|k| k.as_encoded().len()).sum();
        assert!(busy_write_bytes > per_keyspace_threshold);

        let (cb_busy, f_busy) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(busy_keys, 200, context_with_keyspace_id(keyspace_busy)).into(),
            StorageCallback::Boolean(cb_busy),
        );

        let (cb_mismatch, f_mismatch) = paired_future_callback();
        scheduler.run_cmd(
            commands::Pause::new(
                vec![keyspace_key(keyspace_busy, 16, b'c')],
                0,
                context_with_keyspace_id(keyspace_context),
            )
            .into(),
            StorageCallback::Boolean(cb_mismatch),
        );
        block_on(f_mismatch).unwrap().unwrap();
        block_on(f_busy).unwrap().unwrap();
    }

    #[test]
    fn test_pessimistic_lock_mode() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let config = Config {
            scheduler_concurrency: 1024,
            scheduler_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize(100 * 1024 * 1024),
            enable_async_apply_prewrite: false,
            ..Default::default()
        };

        let read_pool = new_read_pool_handle(engine.clone());
        let scheduler = Scheduler::new(
            engine,
            MockLockManager::new(),
            ConcurrencyManager::new(1.into()),
            &config,
            DynamicConfigs {
                pipelined_pessimistic_lock: Arc::new(AtomicBool::new(false)),
                in_memory_pessimistic_lock: Arc::new(AtomicInMemoryPessimisticLockSetting::new(
                    InMemoryPessimisticLockSetting::Disabled,
                )),
                wake_up_delay_duration_ms: Arc::new(AtomicU64::new(0)),
                in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
                in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
            },
            Arc::new(FlowController::NoLimit),
            DummyReporter,
            ResourceTagFactory::new_for_test(),
            FeatureGate::default(),
            SchedulerPool::Merged(read_pool),
            None,
        );
        use InMemoryPessimisticLockSetting::{Auto, Disabled, Enabled};

        for (version, explicit_enabled, auto_enabled) in [
            (None, false, false),
            (Some("5.9.9"), false, false),
            (Some("6.0.0"), true, false),
            (Some("8.5.0"), true, false),
            (Some("8.5.4+branch-HEAD"), true, false),
            (Some("26.3.10"), true, false),
            (Some("26.3.11"), true, true),
            (Some("26.3.99"), true, true),
        ] {
            if let Some(version) = version {
                scheduler.inner.feature_gate.set_version(version).unwrap();
            }
            for pipelined in [false, true] {
                scheduler
                    .inner
                    .pipelined_pessimistic_lock
                    .store(pipelined, Ordering::Relaxed);
                for (setting, enabled) in [
                    (Auto, auto_enabled),
                    (Disabled, false),
                    (Enabled, explicit_enabled),
                ] {
                    scheduler.inner.in_memory_pessimistic_lock.store(setting);
                    let expected = if !pipelined {
                        PessimisticLockMode::Sync
                    } else if enabled {
                        PessimisticLockMode::InMemory
                    } else {
                        PessimisticLockMode::Pipelined
                    };
                    assert_eq!(
                        scheduler.pessimistic_lock_mode(),
                        expected,
                        "{version:?} {setting:?} {pipelined}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_in_memory_pessimistic_lock_accepts_only_pessimistic_lock_modifies() {
        let key = Key::from_raw(b"k");
        let lock = PessimisticLock {
            primary: Box::new(*b"pk"),
            start_ts: 10.into(),
            ttl: 3000,
            for_update_ts: 10.into(),
            min_commit_ts: 11.into(),
            last_change_ts: TimeStamp::zero(),
            versions_to_last_change: 1,
        };
        let write_data = WriteData::new(
            vec![Modify::PessimisticLock(key.clone(), lock)],
            txn_types::TxnExtra::default(),
            None,
        );
        assert!(can_move_to_in_memory_pessimistic_lock_table(&write_data));

        let write_data = WriteData::new(
            vec![Modify::PutLock(key, vec![b'H'])],
            txn_types::TxnExtra::default(),
            None,
        );
        assert!(!can_move_to_in_memory_pessimistic_lock_table(&write_data));
    }

    fn new_test_scheduler_with_flow_controller(
        flow_controller: Arc<FlowController>,
    ) -> (Scheduler<BTreeEngine, MockLockManager>, BTreeEngine) {
        let engine = TestEngineBuilder::new().build().unwrap();
        (
            new_test_scheduler_with_engine_and_flow_controller(engine.clone(), flow_controller),
            engine,
        )
    }
    fn write_detail_prewrite(key: &[u8], deadline_ms: u64) -> Command {
        let mut ctx = Context::default();
        ctx.set_max_execution_duration_ms(deadline_ms);
        commands::Prewrite::new(
            vec![Mutation::make_put(Key::from_raw(key), b"value".to_vec())],
            key.to_vec(),
            10.into(),
            0,
            false,
            0,
            TimeStamp::zero(),
            20.into(),
            None,
            true,
            kvproto::kvrpcpb::AssertionLevel::Off,
            vec![],
            ctx,
        )
        .cmd
    }
    #[test]
    fn test_tenant_store_limiter_online_configuration_is_scheduler_local() {
        use file_system::IoRateLimiter;
        use kvengine::limiter::{LimiterOptions, StoreLimiter};

        use crate::{
            config::{ConfigController, Module, TikvConfig},
            storage::{config::StorageRuntimeConfig, config_manager::StorageConfigManager},
        };

        let store = Arc::new(StoreLimiter::new(LimiterOptions {
            enable: true,
            soft_limit: 100,
            hard_limit: 200,
            min_speed_limit: 10,
            max_speed_limit: 100,
        }));
        store.update_usage(&kvengine::ShardTag::default(), 0, || None);
        let (scheduler, engine) =
            new_test_scheduler_with_flow_controller(Arc::new(FlowController::Cloud(store.clone())));
        let (other_scheduler, _other_engine) =
            new_test_scheduler_with_flow_controller(Arc::new(FlowController::Cloud(store)));
        let (mut config, _directory) = TikvConfig::with_tmp().unwrap();
        config.storage.flow_control.soft_store_mem_limit = Some(ReadableSize(100));
        config.storage.flow_control.hard_store_mem_limit = Some(ReadableSize(200));
        config.validate().unwrap();
        let manager = StorageConfigManager::new(
            engine,
            scheduler.inner.concurrency_manager.clone(),
            Arc::new(IoRateLimiter::new_for_test()),
            scheduler.clone(),
            StorageRuntimeConfig::new(&config.storage),
            config.storage.use_separated_scheduler_pool,
        );
        let config_controller = ConfigController::new(config);
        config_controller.register(Module::Storage, Box::new(manager));

        for mode in ["observe", "enforce", "legacy", "enforce", "legacy"] {
            config_controller
                .update_config("storage.flow-control.tenant-aware-mode", mode)
                .unwrap();
            assert_eq!(scheduler.tenant_store_limiter_mode(), mode);
            assert_eq!(
                config_controller
                    .get_current()
                    .storage
                    .flow_control
                    .tenant_aware_mode,
                mode
            );
            assert_eq!(other_scheduler.tenant_store_limiter_mode(), "legacy");
        }
        for millis in [5, 20] {
            config_controller
                .update_config(
                    "storage.flow-control.tenant-aware-burst-window",
                    &format!("{millis}ms"),
                )
                .unwrap();
            assert_eq!(
                scheduler.tenant_store_limiter_burst_window(),
                Some(Duration::from_millis(millis))
            );
            assert_eq!(
                config_controller
                    .get_current()
                    .storage
                    .flow_control
                    .tenant_aware_burst_window
                    .0,
                Duration::from_millis(millis)
            );
            assert_eq!(
                other_scheduler.tenant_store_limiter_burst_window(),
                Some(Duration::from_millis(10))
            );
        }
        config_controller
            .update(std::collections::HashMap::from([
                (
                    "storage.flow-control.tenant-aware-mode".to_owned(),
                    "observe".to_owned(),
                ),
                (
                    "storage.flow-control.tenant-aware-burst-window".to_owned(),
                    "30ms".to_owned(),
                ),
            ]))
            .unwrap();
        assert_eq!(scheduler.tenant_store_limiter_mode(), "observe");
        assert_eq!(
            scheduler.tenant_store_limiter_burst_window(),
            Some(Duration::from_millis(30))
        );
        for value in ["0ms", "999us", "1001ms", "invalid"] {
            assert!(
                config_controller
                    .update(std::collections::HashMap::from([
                        (
                            "storage.flow-control.tenant-aware-mode".to_owned(),
                            "enforce".to_owned()
                        ),
                        (
                            "storage.flow-control.tenant-aware-burst-window".to_owned(),
                            value.to_owned()
                        ),
                    ]))
                    .is_err()
            );

            assert_eq!(scheduler.tenant_store_limiter_mode(), "observe");
            assert_eq!(
                scheduler.tenant_store_limiter_burst_window(),
                Some(Duration::from_millis(30))
            );
            let current = config_controller.get_current();
            assert_eq!(current.storage.flow_control.tenant_aware_mode, "observe");
            assert_eq!(
                current.storage.flow_control.tenant_aware_burst_window,
                ReadableDuration::millis(30)
            );
        }
        for (name, value) in [
            ("tenant-aware-mode", "auto"),
            ("tenant-aware-metrics-keyspaces", "[1,2]"),
        ] {
            assert!(
                config_controller
                    .update_config(&format!("storage.flow-control.{name}"), value)
                    .is_err()
            );
            assert_eq!(scheduler.tenant_store_limiter_mode(), "observe");
        }
    }
    #[test]
    fn test_tenant_store_limiter_requires_an_enabled_store() {
        let (scheduler, _engine) = new_test_scheduler();
        assert!(scheduler.inner.tenant_store_limiter.is_none());
        scheduler
            .set_tenant_store_limiter_mode("observe")
            .unwrap_err();
        scheduler
            .set_tenant_store_limiter_mode("enforce")
            .unwrap_err();
        scheduler
            .set_tenant_store_limiter_mode("invalid")
            .unwrap_err();
        scheduler.set_tenant_store_limiter_mode("legacy").unwrap();
        scheduler
            .update_tenant_store_limiter_config(None, Some(Duration::from_millis(5)))
            .unwrap();
        scheduler
            .update_tenant_store_limiter_config(Some("legacy"), Some(Duration::from_millis(20)))
            .unwrap();
        assert!(scheduler.inner.tenant_store_limiter.is_none());
        assert_eq!(scheduler.tenant_store_limiter_burst_window(), None);
        scheduler
            .update_tenant_store_limiter_config(Some("enforce"), Some(Duration::from_millis(5)))
            .unwrap_err();
        scheduler
            .update_tenant_store_limiter_config(Some("legacy"), Some(Duration::ZERO))
            .unwrap_err();
    }
    #[test]
    fn test_write_detail_records_latch_wait_and_prepare() {
        let fixture = new_write_detail_fixture(Arc::new(FlowController::NoLimit));
        let scheduler = &fixture.scheduler;
        let key = Key::from_raw(b"tracked-prewrite");
        let mut lock = Lock::new(0, std::slice::from_ref(&key), None);
        let cid = scheduler.inner.gen_id();
        assert!(scheduler.inner.latches.acquire(&mut lock, cid));

        let tracker = TestRequestTracker::new();
        let started = Instant::now();
        let cmd = write_detail_prewrite(b"tracked-prewrite", 5000);
        let (cb, result) = paired_future_callback();
        scheduler.run_cmd(cmd, StorageCallback::Prewrite(cb));

        // The actual latch owner keeps this request out of MVCC preparation.
        let held_since = Instant::now();
        let detail = tracker.write_detail();
        assert_eq!(detail.get_latch_wait_nanos(), 0);
        assert_eq!(detail.get_process_nanos(), 0);
        assert_eq!(detail.get_throttle_nanos(), 0);
        let held_for = held_since.saturating_elapsed();
        scheduler.release_latches(lock, cid, None);
        let result = block_on(result).unwrap().unwrap();
        assert!(!result.one_pc_commit_ts.is_zero());
        let writes = fixture.writes.lock();
        assert_eq!(writes.len(), 1);
        assert!(writes[0].extra.one_pc);

        let detail = tracker.write_detail();
        assert!(detail.get_latch_wait_nanos() >= held_for.as_nanos() as u64);
        assert!(detail.get_process_nanos() > 0);
        assert_eq!(detail.get_throttle_nanos(), 0);
        let elapsed = started.saturating_elapsed().as_nanos() as u64;
        assert!(detail.get_latch_wait_nanos() + detail.get_process_nanos() <= elapsed);
    }
    #[test]
    fn test_write_detail_records_noop_prepare_without_throttle() {
        let fixture = new_write_detail_fixture(Arc::new(FlowController::NoLimit));
        let scheduler = &fixture.scheduler;
        let tracker = TestRequestTracker::new();
        let cmd = commands::PessimisticRollback::new(
            vec![Key::from_raw(b"missing-pessimistic-lock")],
            10.into(),
            20.into(),
            None,
            Context::default(),
        );
        let (cb, result) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::Booleans(cb));
        for result in block_on(result).unwrap().unwrap() {
            result.unwrap();
        }
        assert!(fixture.writes.lock().is_empty());

        let detail = tracker.write_detail();
        assert!(detail.get_process_nanos() > 0);
        assert_eq!(detail.get_throttle_nanos(), 0);
    }
    #[test]
    fn test_write_detail_records_prepare_failure_without_throttle() {
        let fixture = new_write_detail_fixture(Arc::new(FlowController::NoLimit));
        let scheduler = &fixture.scheduler;
        let tracker = TestRequestTracker::new();
        let cmd = commands::Commit::new(
            vec![Key::from_raw(b"missing-lock")],
            10.into(),
            20.into(),
            false,
            false,
            Context::default(),
        );
        let (cb, result) = paired_future_callback();
        scheduler.run_cmd(cmd.cmd, StorageCallback::TxnStatus(cb));
        block_on(result).unwrap().unwrap_err();
        assert!(fixture.writes.lock().is_empty());

        let detail = tracker.write_detail();
        assert!(detail.get_latch_wait_nanos() > 0);
        assert!(detail.get_process_nanos() > 0);
        assert_eq!(detail.get_throttle_nanos(), 0);
    }
}
