// Copyright 2022 PingCAP, Inc.

use std::{
    path::Path,
    time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use fail::fail_point;
use futures::{StreamExt, compat::Stream01CompatExt, executor::block_on};
use http::Request;
use hyper::Body;
use kvengine::dfs::{DFSConfig, new_dfs_from_config};
use kvproto::metapb::Store;
use pd_client::{PdClient, util::get_all_stores_except_tiflash};
use protobuf::Message;
use regex::Regex;
use rfenginepb::{ClusterBackupMeta, StoreBackupMeta};
use security::{SecurityConfig, SecurityManager};
use slog_global::{error, info, warn};
use tikv::storage::mvcc::TimeStamp;
use tikv_util::{
    backoff, config::ReadableDuration, deadline::Deadline, time::Instant,
    timer::GLOBAL_TIMER_HANDLE,
};

use crate::{
    common::{
        INCREMENTAL_BACKUP_FILE_NAME_FORMAT, INCREMENTAL_BACKUP_FOLDER_FORMAT, create_pd_client,
        get_latest_backup_meta, send_request_to_store,
    },
    error::{Error, SharedError},
    metrics::NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD,
    pd_meta::{PdMetaProvider, backup_pd_keyspace_meta},
};

const BACKUP_GC_BARRIER_ID: &str = "native_br";
// A single lease expires within 12 hours after its owner stops or becomes
// inactive. Active periodic and scheduled backups keep renewing protection
// during repeated failures to preserve the recovery chain.
pub(crate) const BACKUP_GC_BARRIER_TTL: Duration = Duration::from_secs(12 * 60 * 60);

const MIN_BARRIER_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_BARRIER_WAIT_POLL_INTERVAL: Duration = Duration::from_secs(3);

pub const BACKUP_TS_WAIT_TIMEOUT_DEFAULT: ReadableDuration = ReadableDuration::secs(30);
pub const BACKUP_TS_TTL_DEFAULT: ReadableDuration = ReadableDuration::secs(60);

pub type Result<T> = std::result::Result<T, Error>;
pub type SharedResult<T> = std::result::Result<T, SharedError>;

/// Generate full path `/<prefix>/backup/<name>`.
/// When `name` is empty, `backup_ts` must be some.
pub fn backup_file_full_path(prefix: String, name: String, backup_ts: Option<u64>) -> String {
    let name = if name.is_empty() {
        IncrementalBackupFile::from_backup_ts(backup_ts.unwrap()).into_name()
    } else {
        name
    };
    // If `name` is absolute path here, the result simply be `name`.
    // Which is almost impossible to be expected.
    let name = name.trim_matches('/');
    // Use `Path` to handle path separators.
    Path::new(&prefix)
        .join("backup")
        .join(name)
        .to_str()
        .unwrap()
        .to_string()
}

/// Generate full path `<prefix>/packed_backup/<name>`.
pub fn packed_backup_prefixed(prefix: &str, name: &str) -> String {
    let rel_prefix = prefix.trim_matches('/');
    let rel_name = name.trim_matches('/');
    format!("{rel_prefix}/packed_backup/{rel_name}")
}

// Backup once if interval is 0.
pub fn execute_lightweight_backup(
    config: BackupConfig,
    name: String,
    interval: Duration,
) -> Result<()> {
    let pd_client = create_pd_client(&config.security, &config.pd);

    // Once lightweight backup.
    if interval.is_zero() {
        return backup_cluster(config, name, &pd_client, None).map(|_| ());
    }

    // Cron lightweight backup.
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let gap = interval.as_secs() - duration.as_secs() % interval.as_secs();
    let start_time = StdInstant::now()
        .checked_add(Duration::from_secs(gap))
        .unwrap();
    let mut interval = GLOBAL_TIMER_HANDLE.interval(start_time, interval).compat();
    let mut cluster_backup_meta = None;
    let mut barrier_lease = None;
    while let Some(Ok(_)) = block_on(interval.next()) {
        match backup_cluster_with_lease(
            config.clone(),
            name.clone(),
            &pd_client,
            cluster_backup_meta.clone(),
            &mut barrier_lease,
        ) {
            Ok((path, meta)) => {
                info!("lightweight backup succeed"; "path" => path, "meta" => %meta);
                cluster_backup_meta = Some(meta);
            }
            Err(e) => {
                error!("lightweight backup fail, {:?}", e);
            }
        }
    }
    Ok(())
}

/// Pin the shared backup protection timestamp selected by PD.
pub fn init_gc_barrier(pd_client: &dyn PdClient) -> Result<u64> {
    match block_on(pd_client.set_global_gc_barrier(
        BACKUP_GC_BARRIER_ID.to_owned(),
        TimeStamp::zero(),
        BACKUP_GC_BARRIER_TTL,
    )) {
        Ok(ts) => {
            if ts.is_zero() {
                warn!(
                    "set_global_gc_barrier(0) returned 0; PD may not support automatic selection"
                );
            }
            info!("backup global gc barrier pinned"; "barrier_ts" => %ts);
            Ok(ts.into_inner())
        }
        Err(pd_client::Error::Incompatible) => {
            info!(
                "set_global_gc_barrier is incompatible/unimplemented, fall back to legacy service safe point"
            );
            init_legacy_service_safe_point(pd_client)
        }
        Err(pd_client::Error::GlobalGcBarrierBehindTxnSafePoint { .. }) => {
            info!(
                "PD does not support automatic barrier timestamp selection (pre-#11623 Nextgen PD), fall back to legacy service safe point"
            );
            init_legacy_service_safe_point(pd_client)
        }
        Err(err) => Err(Error::PdError(err)),
    }
}

<<<<<<< HEAD
fn update_legacy_service_safe_point(
    pd_client: &dyn PdClient,
    safepoint: u64,
) -> pd_client::Result<()> {
    block_on(pd_client.update_service_safe_point(
        BACKUP_GC_BARRIER_ID.to_string(),
        TimeStamp::from(safepoint),
        BACKUP_GC_BARRIER_TTL,
    ))
}

fn init_legacy_service_safe_point(pd_client: &dyn PdClient) -> Result<u64> {
    let mut safe_point = block_on(pd_client.get_gc_safe_point())?;
    loop {
        match update_legacy_service_safe_point(pd_client, safe_point) {
            Ok(()) => {
                info!("backup service safe point pinned"; "safepoint" => safe_point);
                return Ok(safe_point);
=======
/// Selects a backup timestamp safe across TSO groups, with legacy PD fallback.
pub fn get_backup_ts(pd_client: &dyn PdClient) -> Result<u64> {
    block_on(get_backup_ts_async(pd_client))
}

/// Asynchronously selects the minimum timestamp across TSO groups. Falls back
/// to ordinary TSO allocation only when PD does not implement GetMinTS.
pub async fn get_backup_ts_async(pd_client: &dyn PdClient) -> Result<u64> {
    match pd_client.get_min_tso().await {
        Ok(ts) => Ok(ts.into_inner()),
        Err(e) => {
            if pd_client::grpc_error_is_unimplemented(&e) {
                info!("get_min_tso is unimplemented, fall back to get_tso");
                Ok(pd_client.get_tso().await?.into_inner())
            } else {
                Err(e.into())
>>>>>>> 83ab9b8a2c (backup: enhance online keyspaces pack backup (#7215))
            }
            Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested,
                current_minimal,
            }) => {
                debug_assert_eq!(requested, safe_point.into());
                safe_point = current_minimal.into_inner();
                info!("backup service safe point advanced before it was pinned";
                    "current" => safe_point);
            }
            Err(err) => return Err(Error::PdError(err)),
        }
    }
}

/// Renew the shared backup protection at an explicit nonzero timestamp.
pub fn update_gc_barrier(pd_client: &dyn PdClient, safepoint: u64) -> Result<()> {
    if safepoint == 0 {
        return Err(Error::BackupError(
            "safepoint must be non-zero; use init_gc_barrier for automatic selection".to_owned(),
        ));
    }

    let result = match block_on(pd_client.set_global_gc_barrier(
        BACKUP_GC_BARRIER_ID.to_owned(),
        TimeStamp::from(safepoint),
        BACKUP_GC_BARRIER_TTL,
    )) {
        Ok(actual_ts) if actual_ts.into_inner() == safepoint => return Ok(()),
        Ok(actual_ts) => {
            return Err(Error::BackupError(format!(
                "set_global_gc_barrier returned timestamp {actual_ts}, requested {safepoint}"
            )));
        }
        Err(pd_client::Error::Incompatible) => {
            info!(
                "set_global_gc_barrier is incompatible/unimplemented, fall back to legacy service safe point"
            );
            update_legacy_service_safe_point(pd_client, safepoint)
        }
        Err(err) => Err(err),
    };
    result.map_err(Error::PdError)
}

/// Returns whether PD explicitly rejected an unsafe backup timestamp.
pub fn is_unsafe_backup_ts(err: &Error) -> bool {
    matches!(
        err,
        Error::PdError(
            pd_client::Error::UnsafeGlobalGcBarrier { .. }
                | pd_client::Error::GlobalGcBarrierBehindTxnSafePoint { .. }
                | pd_client::Error::UnsafeServiceGcSafePoint { .. }
        )
    )
}

pub fn get_backup_ts(pd_client: &dyn PdClient) -> Result<u64> {
    let ts = match block_on(pd_client.get_min_tso()) {
        Ok(ts) => ts.into_inner(),
        Err(e) => {
            if pd_client::grpc_error_is_unimplemented(&e) {
                info!("get_min_tso is unimplemented, fall back to get_tso");
                block_on(pd_client.get_tso())?.into_inner()
            } else {
                return Err(e.into());
            }
        }
    };
    if ts == 0 {
        return Err(Error::BackupError("PD returned zero backup_ts".to_owned()));
    }
    Ok(ts)
}

fn barrier_wait_duration(backup_ts: u64, pinned_barrier_ts: u64, remaining: Duration) -> Duration {
    let gap_ms = TimeStamp::from(pinned_barrier_ts)
        .physical()
        .saturating_sub(TimeStamp::from(backup_ts).physical());
    Duration::from_millis(gap_ms)
        .clamp(
            MIN_BARRIER_WAIT_POLL_INTERVAL,
            MAX_BARRIER_WAIT_POLL_INTERVAL,
        )
        .min(remaining)
}

fn wait_for_protected_backup_ts(
    pd_client: &dyn PdClient,
    pinned_barrier_ts: u64,
    timeout: Duration,
) -> Result<u64> {
    let start = Instant::now();
    loop {
        let backup_ts = get_backup_ts(pd_client)?;
        if backup_ts >= pinned_barrier_ts {
            return Ok(backup_ts);
        }
        let remaining = timeout.saturating_sub(start.saturating_elapsed());
        if remaining.is_zero() {
            return Err(Error::BackupError(format!(
                "backup_ts {backup_ts} is behind pinned global gc barrier {pinned_barrier_ts}"
            )));
        }
        std::thread::sleep(barrier_wait_duration(
            backup_ts,
            pinned_barrier_ts,
            remaining,
        ));
    }
}

/// Records the caller's local view of the shared pin, with
/// `Some(PinnedBarrier)` alone leaving the target write and lease validity
/// unverified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PinnedBarrier {
    /// Acknowledged PD barrier, possibly with an unacknowledged explicit write.
    Confirmed {
        ts: u64,
        /// Start of the acknowledged RPC, a conservative bound for the TTL.
        renewed_at: Instant,
        pending_ts: Option<u64>,
    },
    /// No live confirmed lease. PD may still hold this unacknowledged explicit
    /// write.
    PendingAdvance { ts: u64 },
}

impl PinnedBarrier {
    pub(crate) fn confirmed(ts: u64, renewed_at: Instant) -> Self {
        Self::Confirmed {
            ts,
            renewed_at,
            pending_ts: None,
        }
    }

    pub(crate) fn pending_ts(self) -> Option<u64> {
        match self {
            Self::Confirmed { pending_ts, .. } => pending_ts,
            Self::PendingAdvance { ts } => Some(ts),
        }
    }

    pub(crate) fn is_live_by_deadline(self) -> bool {
        self.deadline()
            .is_some_and(|deadline| deadline.check().is_ok())
    }

    pub(crate) fn is_live(self, now: Instant) -> bool {
        matches!(self, Self::Confirmed { renewed_at, .. }
            if now.saturating_duration_since(renewed_at) < BACKUP_GC_BARRIER_TTL)
    }

    pub(crate) fn min_safe_ts(self) -> u64 {
        match self {
            Self::Confirmed { ts, pending_ts, .. } => pending_ts.map_or(ts, |p| ts.max(p)),
            Self::PendingAdvance { ts } => ts,
        }
    }

    pub(crate) fn deadline(self) -> Option<Deadline> {
        match self {
            Self::Confirmed { renewed_at, .. } => {
                Some(Deadline::new(renewed_at + BACKUP_GC_BARRIER_TTL))
            }
            Self::PendingAdvance { .. } => None,
        }
    }

    pub(crate) fn after_uncertain_update(
        current: Option<Self>,
        target: u64,
        still_live: bool,
    ) -> Self {
        // PD may have committed an unacknowledged write. Keep its highest
        // possible target even after the last acknowledged lease expires.
        let next_pending = current
            .and_then(Self::pending_ts)
            .map_or(target, |pending| pending.max(target));
        match current {
            Some(Self::Confirmed { ts, renewed_at, .. }) if still_live => Self::Confirmed {
                ts,
                renewed_at,
                pending_ts: Some(next_pending),
            },
            _ => Self::PendingAdvance { ts: next_pending },
        }
    }
}

fn pin_or_renew_gc_barrier(
    pd_client: &dyn PdClient,
    lease: &mut Option<PinnedBarrier>,
) -> Result<(u64, Instant)> {
    let target = lease.and_then(|barrier| {
        barrier.pending_ts().or_else(|| match barrier {
            PinnedBarrier::Confirmed { ts, .. } if ts > 0 && barrier.is_live_by_deadline() => {
                Some(ts)
            }
            _ => None,
        })
    });
    if let Some(target) = target {
        // Bound the lease from the start of the renewal RPC.
        let started_at = Instant::now_coarse();
        match update_gc_barrier(pd_client, target) {
            Ok(()) => {
                *lease = Some(PinnedBarrier::confirmed(target, started_at));
                return Ok((target, started_at));
            }
            Err(err) if is_unsafe_backup_ts(&err) => {}
            Err(err) => {
                let still_live = lease.is_some_and(PinnedBarrier::is_live_by_deadline);
                *lease = Some(PinnedBarrier::after_uncertain_update(
                    *lease, target, still_live,
                ));
                return Err(err);
            }
        }
    }

    *lease = None;
    let started_at = Instant::now_coarse();
    let pinned_barrier_ts = init_gc_barrier(pd_client)?;
    Ok((pinned_barrier_ts, started_at))
}

/// Creates a lightweight backup while pinning and advancing the global GC
/// barrier. Returns the full object key and cluster backup metadata.
pub fn backup_cluster(
    config: BackupConfig,
    name: String,
    pd_client: &dyn PdClient,
    last_backup_meta: Option<ClusterBackupMeta>,
) -> Result<(String, ClusterBackupMeta)> {
    let mut lease = None;
    backup_cluster_with_lease(config, name, pd_client, last_backup_meta, &mut lease)
}

fn backup_cluster_with_lease(
    config: BackupConfig,
    name: String,
    pd_client: &dyn PdClient,
    last_backup_meta: Option<ClusterBackupMeta>,
    lease: &mut Option<PinnedBarrier>,
) -> Result<(String, ClusterBackupMeta)> {
    let (pinned_barrier_ts, barrier_started_at) = pin_or_renew_gc_barrier(pd_client, lease)?;
    let barrier_deadline = Deadline::new(barrier_started_at + BACKUP_GC_BARRIER_TTL);
    let backup_ts = wait_for_protected_backup_ts(pd_client, pinned_barrier_ts, config.timeout.0)?;
    let ret = backup_cluster_with_ts_and_deadline(
        config,
        name,
        pd_client,
        backup_ts,
        last_backup_meta,
        None,
        Some(barrier_deadline),
    )?;
    // Advance the barrier only after the backup metadata is durable.
    let post_started_at = Instant::now_coarse();
    match update_gc_barrier(pd_client, backup_ts) {
        Ok(()) => {
            *lease = Some(PinnedBarrier::confirmed(backup_ts, post_started_at));
            Ok(ret)
        }
        Err(err) if is_unsafe_backup_ts(&err) => {
            *lease = None;
            error!(
                "backup_ts is behind global gc barrier floor, failing backup";
                "path" => &ret.0,
                "backup_ts" => backup_ts,
                "err" => %err,
            );
            // TODO: Use logical deletion with is_removed filtering in backup readers.
            // Physical delete_object is forbidden because tibr lacks delete privileges.
            if let Err(repin_err) = init_gc_barrier(pd_client) {
                warn!("failed to re-pin global gc barrier"; "err" => ?repin_err);
            }
            Err(err)
        }
        Err(err) => {
            let step1 = PinnedBarrier::confirmed(pinned_barrier_ts, barrier_started_at);
            let still_live = step1.is_live_by_deadline();
            *lease = Some(PinnedBarrier::after_uncertain_update(
                Some(step1),
                backup_ts,
                still_live,
            ));
            Err(err)
        }
    }
}

/// Creates a lightweight backup at the supplied timestamp without advancing
/// the GC service safepoint.
pub fn backup_cluster_with_ts(
    config: BackupConfig,
    name: String,
    pd_client: &dyn PdClient,
    backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
) -> Result<(String, ClusterBackupMeta)> {
    backup_cluster_with_ts_and_deadline(
        config,
        name,
        pd_client,
        backup_ts,
        last_backup_meta,
        None,
        None,
    )
}

pub(crate) fn backup_cluster_with_ts_and_deadline(
    config: BackupConfig,
    name: String,
    pd_client: &dyn PdClient,
    backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
    pd_meta_provider: Option<&dyn PdMetaProvider>,
    barrier_deadline: Option<Deadline>,
) -> Result<(String, ClusterBackupMeta)> {
    let begin = Instant::now();
    let mut stores = get_all_stores_except_tiflash(pd_client)?;
    let cluster_id = pd_client.get_cluster_id()?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("backup-cluster")
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let dfs_conf = config.dfs.clone();
    let dfs = new_dfs_from_config(dfs_conf);
    let mut cluster_backup_meta = ClusterBackupMeta::new();
    let last_backup_meta = last_backup_meta.or_else(|| {
        match runtime.block_on(get_latest_backup_meta(dfs.as_ref(), cluster_id)) {
            Ok(latest) => Some(latest),
            Err(err) => {
                warn!("get latest backup meta failed"; "err" => ?err);
                None
            }
        }
    });
    if let Some(mut last_backup_meta) = last_backup_meta {
        // Incremental backup of keyspace meta.
        cluster_backup_meta.set_meta_revision(last_backup_meta.meta_revision);
        cluster_backup_meta.set_keyspace_meta(last_backup_meta.take_keyspace_meta());
    }
    cluster_backup_meta.set_backup_ts(backup_ts);
    cluster_backup_meta.set_cluster_id(cluster_id);
    cluster_backup_meta.set_is_lightweight(true);

    runtime.block_on(backup_pd_keyspace_meta(
        &config,
        &mut cluster_backup_meta,
        pd_meta_provider,
    ))?;

    let start_time = Instant::now_coarse();
    let mut bo = backoff::ExponentialBackoff::new(
        Duration::from_secs(1),
        Duration::from_secs(10),
        usize::MAX,
    );
    let tolerated_err_stores = loop {
        match runtime.block_on(backup_stores(
            &config,
            backup_ts,
            pd_client,
            stores.clone(),
            config.timeout.0 / 2,
            &mut cluster_backup_meta,
        )) {
            Ok(tolerated_err_stores) => {
                break tolerated_err_stores;
            }
            Err(err) => {
                if start_time.saturating_elapsed() > config.timeout.0 {
                    return Err(err);
                }
                let next_delay = bo.next_delay();
                if next_delay.is_err() {
                    return Err(err);
                }
                if let Error::BackupErrorOnStores(_, missing_stores) = err {
                    stores = missing_stores;
                }
                std::thread::sleep(next_delay.unwrap());
            }
        }
    };

    let alloc_id = pd_client.alloc_id()?;
    let safe_ts = runtime.block_on(pd_client.get_gc_safe_point())?;
    if safe_ts > backup_ts {
        return Err(Error::TsError(safe_ts, backup_ts));
    }
    cluster_backup_meta.set_alloc_id(alloc_id);
    cluster_backup_meta.set_safe_ts(safe_ts);
    cluster_backup_meta.set_tolerated_err(tolerated_err_stores.len() as u32);
    cluster_backup_meta
        .set_tolerated_err_stores(tolerated_err_stores.into_iter().map(|s| s.id).collect());

    let backup_key = backup_file_full_path(dfs.get_prefix(), name, Some(backup_ts));
    let backup_data = Bytes::from(cluster_backup_meta.write_to_bytes().unwrap());
    if barrier_deadline.is_some_and(|d| d.check().is_err()) {
        return Err(Error::BackupError(format!(
            "global gc barrier lease expired before publishing backup at ts {backup_ts}"
        )));
    }
    runtime
        .block_on(dfs.put_object(backup_key.clone(), backup_data, backup_key.clone()))
        .unwrap();

    let stores_has_missing_commit_record = cluster_backup_meta
        .get_stores()
        .iter()
        .filter_map(|s| s.has_missing_commit_record.then_some(s.store_id))
        .collect::<Vec<_>>();
    if !stores_has_missing_commit_record.is_empty() {
        NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD.inc();
        warn!("backup cluster: has missing commit record";
            "backup" => &backup_key, "stores" => ?stores_has_missing_commit_record);
    }

    info!(
        "cluster backup cluster_id:{}, backup_ts:{}, alloc_id:{}, safe_ts:{}, num_stores:{}, tolerance_errors:{}, path:{}",
        cluster_backup_meta.cluster_id,
        cluster_backup_meta.backup_ts,
        cluster_backup_meta.alloc_id,
        cluster_backup_meta.safe_ts,
        cluster_backup_meta.get_stores().len(),
        cluster_backup_meta.get_tolerated_err(),
        backup_key,
    );
    info!("backup done"; "takes" => ?begin.saturating_elapsed());
    Ok((backup_key, cluster_backup_meta))
}

async fn backup_stores(
    config: &BackupConfig,
    backup_ts: u64,
    pd_client: &dyn PdClient,
    stores: Vec<Store>,
    timeout: Duration,
    cluster_backup_meta: &mut ClusterBackupMeta,
) -> Result<Vec<Store> /* tolerated_err_stores */> {
    let mut tasks = tokio::task::JoinSet::new();
    let cluster_id = cluster_backup_meta.cluster_id;
    debug_assert!(cluster_id > 0);
    for store in stores {
        let rf_config = get_rf_backup_config(cluster_id, store.id, backup_ts, config);
        let security_mgr = pd_client.get_security_mgr();
        let task = async move {
            let res = backup_store(rf_config, &store, &security_mgr, timeout).await;
            (store, res)
        };
        tasks.spawn(task);
    }

    let mut error_stores = vec![];
    let mut errors = vec![];
    while let Some(res) = tasks.join_next().await {
        let (store, res) =
            res.map_err(|e| Error::BackupError(format!("backup stores: join task failed: {e:?}")))?;
        match res {
            Ok(store_backup_meta) => {
                merge_store_backup_meta(cluster_backup_meta, store_backup_meta);
            }
            Err(err) => {
                warn!("backup store failed"; "store" => store.id, "err" => ?err);
                error_stores.push(store);
                errors.push(err);
            }
        }
    }

    let stores = get_all_stores_except_tiflash(pd_client)?;
    if let Err(missing_stores) = check_backup_meta_intact(cluster_backup_meta, stores) {
        for store in missing_stores {
            if !error_stores.iter().any(|s| s.id == store.id) {
                error_stores.push(store);
            }
        }
    }

    if error_stores.is_empty() {
        Ok(error_stores)
    } else {
        let store_ids = error_stores.iter().map(|s| s.id).collect::<Vec<_>>();
        if error_stores.len() <= config.tolerate_err {
            info!("backup stores: tolerated error: {}", error_stores.len();
                "error_stores" => ?store_ids, "errors" => ?errors);
            Ok(error_stores)
        } else {
            warn!("backup stores: not intact"; "error_stores" => ?store_ids, "errors" => ?errors);
            Err(Error::BackupErrorOnStores(errors, error_stores))
        }
    }
}

async fn backup_store(
    config: rfengine::BackupConfig,
    store: &Store,
    security_mgr: &SecurityManager,
    timeout: Duration,
) -> Result<StoreBackupMeta> {
    fail_point!("native_br::backup_store");

    let uri = security_mgr
        .build_uri(format!("{}/rfengine/backup", &store.status_address))
        .unwrap();
    info!("Start backup store with config {:?}", config);
    let json_string = serde_json::to_string(&config).unwrap();
    let req = Request::post(uri.clone())
        .body(Body::from(json_string.clone()))
        .unwrap();
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let res = match send_request_to_store(req, store, &client, timeout).await {
        Ok((_, resp)) => {
            let mut store_backup_meta = StoreBackupMeta::default();
            store_backup_meta.merge_from_bytes(&resp).unwrap();
            Ok(store_backup_meta)
        }
        Err(Error::HttpError(_, err_msg))
            if err_msg.contains(rfengine::RFENGINE_DFS_WORKER_UNHEALTHY_ERR_MSG) =>
        {
            Err(Error::RfengineDfsWorkerUnhealthy(err_msg))
        }
        Err(e) => Err(e),
    };

    fail_point!("native_br::backup_store::ret");
    res
}

fn merge_store_backup_meta(
    cluster_backup_meta: &mut ClusterBackupMeta,
    store_backup_meta: StoreBackupMeta,
) {
    // remove the old one and add the new one.
    if let Some(index) = cluster_backup_meta
        .stores
        .iter()
        .position(|s| s.store_id == store_backup_meta.store_id)
    {
        cluster_backup_meta.stores.remove(index);
    }
    cluster_backup_meta.mut_stores().push(store_backup_meta);
}

fn get_rf_backup_config(
    cluster_id: u64,
    store_id: u64,
    backup_ts: u64,
    cfg: &BackupConfig,
) -> rfengine::BackupConfig {
    let backup_ts_opt = (!cfg.backup_delay.is_zero()).then_some(backup_ts);
    rfengine::BackupConfig {
        cluster_id,
        store_id,
        wal_epoch: 0,
        start_offset: 0,
        lightweight: true,
        backup_ts: backup_ts_opt,
        backup_ts_wait_secs: Some(cfg.backup_ts_wait_timeout.0.as_secs()),
        backup_ts_ttl_secs: Some(cfg.backup_ts_ttl.0.as_secs()),
    }
}

fn check_backup_meta_intact(
    backup_meta: &ClusterBackupMeta,
    stores: Vec<Store>,
) -> std::result::Result<(), Vec<Store> /* missing_stores */> {
    let missing_stores = stores
        .into_iter()
        .filter(|s| {
            !backup_meta
                .stores
                .iter()
                .any(|s_meta| s_meta.store_id == s.id)
        })
        .collect::<Vec<_>>();
    if missing_stores.is_empty() {
        Ok(())
    } else {
        Err(missing_stores)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BackupConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub tolerate_err: usize,
    pub timeout: ReadableDuration,
    pub backup_delay: ReadableDuration,
    pub backup_ts_wait_timeout: ReadableDuration,
    pub backup_ts_ttl: ReadableDuration,
    pub backup_pd_meta_watch_cache_enabled: bool,
    pub backup_pd_meta_watch_cache_progress_timeout: ReadableDuration,
    #[cfg(feature = "testexport")]
    pub skip_keyspace_meta: bool,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            pd: pd_client::Config::default(),
            security: SecurityConfig::default(),
            dfs: DFSConfig::default(),
            tolerate_err: 0,
            timeout: ReadableDuration::secs(30),
            backup_delay: ReadableDuration::ZERO,
            backup_ts_wait_timeout: BACKUP_TS_WAIT_TIMEOUT_DEFAULT,
            backup_ts_ttl: BACKUP_TS_TTL_DEFAULT,
            backup_pd_meta_watch_cache_enabled: false,
            backup_pd_meta_watch_cache_progress_timeout: ReadableDuration::secs(2),
            #[cfg(feature = "testexport")]
            skip_keyspace_meta: false,
        }
    }
}

/// Incremental Backup ID, name, and S3 path
///
/// Backup ID (`backup_id`) is the UNIX timestamp when the backup is created.
///
/// Backup Name is in the format of "YYYYmmdd/HHMMSS.meta", in which "YYYYmmdd"
/// & "HHMMSS" are the UTC data & time respectively, when the backup is created.
///
/// Backup S3 path is `/<s3_prefix>/backup/{{backup_name}}`.
///
/// Manual backups without name also follow this rule.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncrementalBackupFile {
    name: String,
    created_at: DateTime<Utc>,
}

impl IncrementalBackupFile {
    pub fn from_datetime(utc: DateTime<Utc>) -> Self {
        let name = Self::generate_name_from_utc(&utc);
        Self {
            name,
            created_at: utc,
        }
    }

    pub fn from_backup_ts(backup_ts: u64) -> Self {
        let physical_seconds = TimeStamp::from(backup_ts).physical() / 1000; // Unit of physical is millisecond.
        let datetime = NaiveDateTime::from_timestamp_opt(physical_seconds as i64, 0).unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Self::from_datetime(utc)
    }

    pub fn try_from_full_path(path: &str) -> Option<Self> {
        lazy_static::lazy_static! {
            static ref RE: Regex = Regex::new(r"/backup/([0-9]{8})/([0-9]{6})\.meta$").unwrap();
        }
        let caps = RE.captures(path)?;
        let date = NaiveDate::parse_from_str(&caps[1], INCREMENTAL_BACKUP_FOLDER_FORMAT).ok()?;
        let time = NaiveTime::parse_from_str(&caps[2], INCREMENTAL_BACKUP_FILE_NAME_FORMAT).ok()?;
        let datetime = NaiveDateTime::new(date, time);
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Some(Self::from_datetime(utc))
    }

    pub fn from_id(backup_id: u64) -> Self {
        let datetime = NaiveDateTime::from_timestamp_opt(backup_id as i64, 0).unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Self::from_datetime(utc)
    }

    pub fn id(&self) -> u64 {
        self.created_at.timestamp() as u64
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn into_name(self) -> String {
        self.name
    }

    pub fn created_at(&self) -> &DateTime<Utc> {
        &self.created_at
    }

    // `/<s3_prefix>/backup/{{backup_name}}`
    pub fn full_path(&self, s3_prefix: &str) -> String {
        Path::new(s3_prefix)
            .join("backup")
            .join(&self.name)
            .to_str()
            .unwrap()
            .to_string()
    }

    fn generate_name_from_utc(utc: &DateTime<Utc>) -> String {
        format!(
            "{}/{}.meta",
            utc.format(INCREMENTAL_BACKUP_FOLDER_FORMAT),
            utc.format(INCREMENTAL_BACKUP_FILE_NAME_FORMAT)
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use chrono::{DateTime, NaiveDateTime, Utc};
    use grpcio::{EnvBuilder, Marshaller, Method, MethodType, ServerBuilder, ServiceBuilder};
    use pd_client::{Error as PdError, PdFuture};
    use protobuf::well_known_types::Empty;
    use rfenginepb::{ChangeSet, ClusterBackupMeta, StoreBackupMeta, WalChunk};
    use security::GetSecurityManager;
    use test_cloud_server::oss::prepare_dfs;
    use test_pd_client::TestPdClient;
    use txn_types::NULL_KEYSPACE_ID;

    use super::*;

    fn bootstrapped_pd() -> TestPdClient {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        pd
    }

    #[test]
    fn test_init_gc_barrier_selects_the_floor() {
        let pd = bootstrapped_pd();
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        block_on(pd.advance_txn_safe_point(NULL_KEYSPACE_ID, ts(2).into())).unwrap();

        pd.set_tso_window_floor(None);
        let err = init_gc_barrier(&pd).unwrap_err();
        assert!(matches!(err, Error::PdError(PdError::Other(_))));
        assert!(err.to_string().contains("missing persisted TSO window"));
        assert!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).is_none());

        pd.set_tso_window_floor(Some(ts(1)));
        assert_eq!(init_gc_barrier(&pd).unwrap(), ts(2));
        pd.advance_global_gc_barrier_clock(BACKUP_GC_BARRIER_TTL + Duration::from_nanos(1));

        pd.set_tso_window_floor(Some(ts(3)));
        assert_eq!(init_gc_barrier(&pd).unwrap(), ts(3));
        pd.advance_global_gc_barrier_clock(BACKUP_GC_BARRIER_TTL + Duration::from_nanos(1));
        update_gc_barrier(&pd, ts(3)).unwrap();
        assert_eq!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0, ts(3));
    }

    #[test]
    fn test_init_gc_barrier_selects_the_minimum_active_barrier() {
        let pd = bootstrapped_pd();
        let other_ts = TimeStamp::compose(1_000, 0);
        let higher_ts = TimeStamp::compose(2_000, 0).into_inner();
        let floor = TimeStamp::compose(3_000, 0).into_inner();
        pd.set_tso_window_floor(Some(higher_ts));
        update_gc_barrier(&pd, higher_ts).unwrap();
        pd.advance_global_gc_barrier_clock(BACKUP_GC_BARRIER_TTL + Duration::from_nanos(1));

        pd.set_tso_window_floor(Some(other_ts.into_inner()));
        block_on(pd.set_global_gc_barrier("other".to_owned(), other_ts, Duration::from_secs(60)))
            .unwrap();
        update_gc_barrier(&pd, higher_ts).unwrap();
        pd.set_tso_window_floor(Some(floor));

        assert_eq!(init_gc_barrier(&pd).unwrap(), other_ts.into_inner());
        update_gc_barrier(&pd, other_ts.into_inner()).unwrap();
        pd.advance_global_gc_barrier_clock(Duration::from_secs(60) + Duration::from_nanos(1));

        // With the other barrier expired, the active native_br entry still sets the
        // floor.
        assert_eq!(init_gc_barrier(&pd).unwrap(), other_ts.into_inner());
        assert_eq!(
            pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0,
            other_ts.into_inner()
        );
    }

    #[test]
    fn test_update_gc_barrier_renews_without_mutating_on_rejection() {
        let pd = bootstrapped_pd();
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(1)));
        let err = update_gc_barrier(&pd, 0).unwrap_err();
        assert!(matches!(err, Error::BackupError(_)));
        assert!(err.to_string().contains("safepoint must be non-zero"));
        assert!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).is_none());

        update_gc_barrier(&pd, ts(1)).unwrap();
        let (_, first_expiration) = pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap();
        pd.advance_global_gc_barrier_clock(Duration::from_secs(60));
        update_gc_barrier(&pd, ts(2)).unwrap();
        let renewed = pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap();
        assert_eq!(renewed.0, ts(2));
        assert!(renewed.1.unwrap() >= first_expiration.unwrap() + Duration::from_secs(60));

        assert!(matches!(
            update_gc_barrier(&pd, ts(1)),
            Err(Error::PdError(PdError::UnsafeGlobalGcBarrier { requested, .. }))
                if requested.into_inner() == ts(1)
        ));
        assert_eq!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID), Some(renewed));
        assert_eq!(pd.set_gc_safe_point(ts(3)).unwrap(), ts(2));
        pd.advance_global_gc_barrier_clock(BACKUP_GC_BARRIER_TTL + Duration::from_nanos(1));
        assert_eq!(pd.set_gc_safe_point(ts(3)).unwrap(), ts(3));
    }

    #[test]
    fn test_service_safe_point_falls_back_then_uses_native_after_leader_change() {
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        for gc_safe_point in [0, ts(1)] {
            let pd = bootstrapped_pd();
            pd.set_global_gc_barrier_unimplemented(true);
            pd.set_gc_safe_point(gc_safe_point).unwrap();

            assert_eq!(init_gc_barrier(&pd).unwrap(), gc_safe_point);
            update_gc_barrier(&pd, ts(2)).unwrap();
            // The legacy helper must retry at current_minimal if the old record is ahead.
            assert_eq!(block_on(pd.get_gc_safe_point()).unwrap(), gc_safe_point);
            assert_eq!(init_gc_barrier(&pd).unwrap(), ts(2));
            assert!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).is_none());

            pd.set_tso_window_floor(Some(ts(3)));
            pd.set_global_gc_barrier_unimplemented(false);
            assert_eq!(init_gc_barrier(&pd).unwrap(), ts(3));
            update_gc_barrier(&pd, ts(4)).unwrap();
            assert_eq!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0, ts(4));
        }
    }

    #[test]
    fn test_service_safe_point_switches_to_native_after_mid_call_leader_change() {
        struct SwitchingPd(Arc<TestPdClient>);

        impl GetSecurityManager for SwitchingPd {}

        impl PdClient for SwitchingPd {
            fn set_global_gc_barrier(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> PdFuture<TimeStamp> {
                let inner = self.0.clone();
                Box::pin(async move {
                    let result = inner.set_global_gc_barrier(id, ts, ttl).await;
                    if matches!(result, Err(PdError::Incompatible)) {
                        inner.set_global_gc_barrier_unimplemented(false);
                    }
                    result
                })
            }

            fn get_gc_safe_point(&self) -> PdFuture<u64> {
                self.0.get_gc_safe_point()
            }

            fn update_service_safe_point(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> PdFuture<()> {
                self.0.update_service_safe_point(id, ts, ttl)
            }
        }

        let floor = TimeStamp::compose(1_000, 0).into_inner();
        let update_ts = TimeStamp::compose(2_000, 0).into_inner();
        let next_ts = TimeStamp::compose(3_000, 0).into_inner();
        for init in [true, false] {
            let pd = SwitchingPd(Arc::new(bootstrapped_pd()));
            pd.0.set_tso_window_floor(Some(floor));
            pd.0.set_global_gc_barrier_unimplemented(true);
            let expected = if init {
                assert_eq!(init_gc_barrier(&pd).unwrap(), floor);
                floor
            } else {
                update_gc_barrier(&pd, update_ts).unwrap();
                update_ts
            };
            assert_eq!(
                pd.0.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0,
                expected
            );

            // Subsequent calls go directly through native SetGlobalGCBarrier.
            update_gc_barrier(&pd, next_ts).unwrap();
            assert_eq!(
                pd.0.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0,
                next_ts
            );
            assert_eq!(init_gc_barrier(&pd).unwrap(), next_ts);
        }
    }

    struct LegacyNextgenPd {
        max_txn_safe_point: u64,
        native_requests: Mutex<Vec<u64>>,
        legacy_writes: Mutex<Vec<u64>>,
    }

    impl LegacyNextgenPd {
        fn new(max_txn_safe_point: u64) -> Self {
            Self {
                max_txn_safe_point,
                native_requests: Mutex::default(),
                legacy_writes: Mutex::default(),
            }
        }
    }

    impl GetSecurityManager for LegacyNextgenPd {}

    impl PdClient for LegacyNextgenPd {
        fn set_global_gc_barrier(
            &self,
            id: String,
            requested: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<TimeStamp> {
            assert_eq!(id, BACKUP_GC_BARRIER_ID);
            assert_eq!(ttl, BACKUP_GC_BARRIER_TTL);
            self.native_requests
                .lock()
                .unwrap()
                .push(requested.into_inner());
            let result = if requested.into_inner() < self.max_txn_safe_point {
                Err(PdError::GlobalGcBarrierBehindTxnSafePoint {
                    requested,
                    message: "behind txn safe point".to_owned(),
                })
            } else {
                Ok(requested)
            };
            Box::pin(futures::future::ready(result))
        }

        fn get_gc_safe_point(&self) -> PdFuture<u64> {
            Box::pin(futures::future::ok(self.max_txn_safe_point))
        }

        fn update_service_safe_point(
            &self,
            id: String,
            ts: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<()> {
            assert_eq!(id, BACKUP_GC_BARRIER_ID);
            assert_eq!(ttl, BACKUP_GC_BARRIER_TTL);
            assert_eq!(ts.into_inner(), self.max_txn_safe_point);
            self.legacy_writes.lock().unwrap().push(ts.into_inner());
            Box::pin(futures::future::ok(()))
        }
    }

    #[test]
    fn test_service_safe_point_falls_back_on_legacy_timestamp_rejection_only_at_init() {
        let pd = LegacyNextgenPd::new(42);
        assert_eq!(init_gc_barrier(&pd).unwrap(), 42);
        assert!(matches!(
            update_gc_barrier(&pd, 41),
            Err(Error::PdError(PdError::GlobalGcBarrierBehindTxnSafePoint { requested, .. }))
                if requested == TimeStamp::from(41)
        ));
    }

    #[test]
    fn test_pinned_barrier_uncertain_update_at_lease_boundary() {
        let renewed_at = Instant::from_timespec_second_coarse(100);
        let expires_at = renewed_at + BACKUP_GC_BARRIER_TTL;
        let confirmed = PinnedBarrier::confirmed(100, renewed_at);
        let pending = PinnedBarrier::after_uncertain_update(Some(confirmed), 120, true);
        assert_eq!(
            pending,
            PinnedBarrier::Confirmed {
                ts: 100,
                renewed_at,
                pending_ts: Some(120),
            }
        );
        assert_eq!(pending.deadline(), Some(Deadline::new(expires_at)));
        assert_eq!(pending.min_safe_ts(), 120);

        let expired = PinnedBarrier::PendingAdvance { ts: 120 };
        for (now, expected_live, expected_state) in [
            (expires_at - Duration::from_micros(800), true, pending),
            (expires_at, false, expired),
            (expires_at + Duration::from_micros(800), false, expired),
        ] {
            let still_live = pending.is_live(now);
            assert_eq!(still_live, expected_live);
            assert_eq!(
                PinnedBarrier::after_uncertain_update(Some(pending), 110, still_live),
                expected_state
            );
        }
        assert_eq!(
            PinnedBarrier::after_uncertain_update(Some(expired), 110, false),
            expired
        );
        assert_eq!(
            PinnedBarrier::after_uncertain_update(None, 120, false),
            expired
        );
    }

    #[test]
    fn test_pinned_barrier_cron_deadline() {
        let now = Instant::now_coarse();
        let live = PinnedBarrier::confirmed(100, now);
        let expired =
            PinnedBarrier::confirmed(100, now - BACKUP_GC_BARRIER_TTL - Duration::from_secs(1));
        live.deadline().unwrap().check().unwrap();
        assert!(live.is_live_by_deadline());
        expired.deadline().unwrap().check().unwrap_err();
        assert!(!expired.is_live_by_deadline());
        assert!(!PinnedBarrier::PendingAdvance { ts: 100 }.is_live_by_deadline());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn test_pinned_barrier_cron_deadline_failpoint() {
        const CHILD: &str = "NATIVE_BR_TEST_PINNED_BARRIER_DEADLINE_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let _scenario = fail::FailScenario::setup();
            let now = Instant::now_coarse();
            let barrier = PinnedBarrier::confirmed(100, now);
            assert!(barrier.is_live_by_deadline());
            fail::cfg("deadline_check_fail", "return").unwrap();
            assert!(!barrier.is_live_by_deadline());
            assert!(barrier.is_live(now));
            return;
        }

        // The process-wide failpoint must not affect any parallel unit tests.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backup::tests::test_pinned_barrier_cron_deadline_failpoint",
            ])
            .env(CHILD, "1")
            .env_remove("FAILPOINTS")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn assert_confirmed_lease(lease: Option<PinnedBarrier>, expected_ts: u64) -> Instant {
        let Some(PinnedBarrier::Confirmed {
            ts,
            renewed_at,
            pending_ts: None,
        }) = lease
        else {
            panic!("expected a confirmed lease without a pending target, got {lease:?}");
        };
        assert_eq!(ts, expected_ts);
        renewed_at
    }

    #[test]
    fn test_cron_g2_renews_natively_then_reinitializes_when_behind() {
        let mut pd = LegacyNextgenPd::new(100);
        // The initial Set(0) is behind maxT, so init uses the legacy API.
        let ts = init_gc_barrier(&pd).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(*pd.native_requests.lock().unwrap(), [0]);
        assert_eq!(*pd.legacy_writes.lock().unwrap(), [100]);
        let previous_renewed_at = Instant::now_coarse() - BACKUP_GC_BARRIER_TTL / 2;
        let mut lease = Some(PinnedBarrier::confirmed(ts, previous_renewed_at));

        let (renewed_ts, renewed_at) = pin_or_renew_gc_barrier(&pd, &mut lease).unwrap();
        assert_eq!(renewed_ts, 100);
        assert_eq!(assert_confirmed_lease(lease, renewed_ts), renewed_at);
        assert!(renewed_at > previous_renewed_at);
        assert_eq!(*pd.native_requests.lock().unwrap(), [0, 100]);
        assert_eq!(*pd.legacy_writes.lock().unwrap(), [100]);

        pd.max_txn_safe_point = 110;
        let (repinned_ts, _) = pin_or_renew_gc_barrier(&pd, &mut lease).unwrap();
        assert_eq!(repinned_ts, 110);
        assert!(lease.is_none());
        assert_eq!(*pd.native_requests.lock().unwrap(), [0, 100, 100, 0]);
        assert_eq!(*pd.legacy_writes.lock().unwrap(), [100, 110]);
    }

    #[test]
    fn test_service_safe_point_propagates_other_native_errors() {
        struct RejectingPd(fn(TimeStamp) -> PdError);

        impl GetSecurityManager for RejectingPd {}

        impl PdClient for RejectingPd {
            fn set_global_gc_barrier(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> PdFuture<TimeStamp> {
                assert_eq!(id, BACKUP_GC_BARRIER_ID);
                assert_eq!(ttl, BACKUP_GC_BARRIER_TTL);
                Box::pin(futures::future::err(self.0(ts)))
            }
        }

        let errors: [fn(TimeStamp) -> PdError; 4] = [
            |_| PdError::ClusterNotBootstrapped(1),
            |requested| PdError::UnsafeGlobalGcBarrier {
                requested,
                message: "unsafe barrier".to_owned(),
            },
            |_| {
                PdError::Other(
                    "[PD:gc:ErrGlobalGCBarrierTSBehindTxnSafePoint] behind txn safe point".into(),
                )
            },
            |_| {
                PdError::Grpc(grpcio::Error::RpcFailure(grpcio::RpcStatus::new(
                    grpcio::RpcStatusCode::UNAVAILABLE,
                )))
            },
        ];
        let ts = TimeStamp::compose(1_000, 0);
        for make_error in errors {
            let pd = RejectingPd(make_error);
            for (requested, res) in [
                (TimeStamp::zero(), init_gc_barrier(&pd).map(|_| ())),
                (ts, update_gc_barrier(&pd, ts.into_inner())),
            ] {
                let Err(Error::PdError(err)) = res else {
                    panic!("expected a PD error, got {res:?}");
                };
                let expected = make_error(requested);
                assert_eq!(
                    std::mem::discriminant(&err),
                    std::mem::discriminant(&expected)
                );
                assert_eq!(err.to_string(), expected.to_string());
            }
        }
    }

    fn empty_etcd_server() -> grpcio::Server {
        // Serve an empty etcd RangeResponse with header.revision = 1.
        let mut header = Empty::new();
        header.mut_unknown_fields().add_varint(3, 1);
        let mut response = Empty::new();
        response
            .mut_unknown_fields()
            .add_length_delimited(1, header.write_to_bytes().unwrap());
        let codec = || Marshaller {
            ser: grpcio::pb_ser::<Empty>,
            de: grpcio::pb_de::<Empty>,
        };
        let range = Method {
            ty: MethodType::Unary,
            name: "/etcdserverpb.KV/Range",
            req_mar: codec(),
            resp_mar: codec(),
        };
        let service = ServiceBuilder::new()
            .add_unary_handler(&range, move |ctx, _, sink| {
                let reply = sink.success(response.clone());
                ctx.spawn(async { reply.await.unwrap() });
            })
            .build();
        let mut etcd = ServerBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
            .bind("127.0.0.1", 0)
            .register_service(service)
            .build()
            .unwrap();
        etcd.start();
        etcd
    }

    struct LegacyCronPd {
        inner: TestPdClient,
        backup_timestamps: Mutex<VecDeque<u64>>,
        safepoints: Mutex<LegacyCronSafePoints>,
    }

    #[derive(Clone, Copy)]
    enum LegacyCronUpdateFault {
        FailBeforeWrite,
        FailAfterWrite,
        LoseBarrierAndAdvanceGc(u64),
    }

    #[derive(Default)]
    struct LegacyCronSafePoints {
        gc_safe_point: u64,
        gc_worker: u64,
        native_br: Option<u64>,
        requests: Vec<u64>,
        writes: Vec<u64>,
        update_fault: Option<(u64, LegacyCronUpdateFault)>,
        capture_starts: Vec<(Option<u64>, Instant)>,
    }

    impl LegacyCronPd {
        fn new(gc_safe_point: u64, gc_worker: u64, backup_timestamps: VecDeque<u64>) -> Self {
            Self {
                inner: bootstrapped_pd(),
                backup_timestamps: Mutex::new(backup_timestamps),
                safepoints: Mutex::new(LegacyCronSafePoints {
                    gc_safe_point,
                    gc_worker,
                    ..Default::default()
                }),
            }
        }

        fn inject_update_fault(&self, ts: u64, fault: LegacyCronUpdateFault) {
            let mut safepoints = self.safepoints.lock().unwrap();
            assert!(safepoints.update_fault.is_none());
            safepoints.update_fault = Some((ts, fault));
        }
    }

    impl GetSecurityManager for LegacyCronPd {}

    impl PdClient for LegacyCronPd {
        fn set_global_gc_barrier(
            &self,
            id: String,
            _: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<TimeStamp> {
            assert_eq!(id, BACKUP_GC_BARRIER_ID);
            assert_eq!(ttl, BACKUP_GC_BARRIER_TTL);
            Box::pin(async { Err(PdError::Incompatible) })
        }

        fn update_service_safe_point(
            &self,
            id: String,
            requested: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<()> {
            assert_eq!(id, BACKUP_GC_BARRIER_ID);
            assert_eq!(ttl, BACKUP_GC_BARRIER_TTL);
            let mut safepoints = self.safepoints.lock().unwrap();
            let ts = requested.into_inner();
            safepoints.requests.push(ts);
            let fault = safepoints
                .update_fault
                .take_if(|(target, _)| *target == ts)
                .map(|(_, fault)| fault);
            if matches!(fault, Some(LegacyCronUpdateFault::FailBeforeWrite)) {
                return Box::pin(async { Err(tikv_util::box_err!("transient safepoint error")) });
            }
            if let Some(LegacyCronUpdateFault::LoseBarrierAndAdvanceGc(floor)) = fault {
                safepoints.native_br = None;
                safepoints.gc_safe_point = floor;
                safepoints.gc_worker = floor;
            }
            // The old PD checks the minimum across active services, including gc_worker.
            let minimum = safepoints
                .gc_worker
                .min(safepoints.native_br.unwrap_or(u64::MAX));
            if ts < minimum {
                return Box::pin(async move {
                    Err(PdError::UnsafeServiceGcSafePoint {
                        requested,
                        current_minimal: minimum.into(),
                    })
                });
            }
            safepoints.native_br = Some(ts);
            safepoints.writes.push(ts);
            if matches!(fault, Some(LegacyCronUpdateFault::FailAfterWrite)) {
                return Box::pin(async { Err(tikv_util::box_err!("lost safepoint response")) });
            }
            Box::pin(async { Ok(()) })
        }

        fn get_gc_safe_point(&self) -> PdFuture<u64> {
            let safe_point = self.safepoints.lock().unwrap().gc_safe_point;
            Box::pin(async move { Ok(safe_point) })
        }

        fn get_min_tso(&self) -> PdFuture<TimeStamp> {
            let ts = self.backup_timestamps.lock().unwrap().pop_front().unwrap();
            let (started_at, post_fault_pending) = {
                let mut safepoints = self.safepoints.lock().unwrap();
                let started_at = Instant::now_coarse();
                let pinned_ts = safepoints.native_br;
                safepoints.capture_starts.push((pinned_ts, started_at));
                let post_fault_pending = safepoints
                    .update_fault
                    .is_some_and(|(target, _)| target == ts);
                (started_at, post_fault_pending)
            };
            // Separate the pre-capture and post-backup deadlines even on a coarse clock.
            if post_fault_pending {
                while Instant::now_coarse() <= started_at {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Box::pin(async move { Ok(ts.into()) })
        }

        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            self.inner.get_cluster_id()
        }

        fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
            self.inner.get_all_stores_async(exclude_tombstone)
        }

        fn alloc_id(&self) -> pd_client::Result<u64> {
            self.inner.alloc_id()
        }
    }

    fn with_cron_backup_config(test: impl FnOnce(BackupConfig)) {
        let (_dir, mut oss, dfs) = prepare_dfs("cron-barrier");
        let mut etcd = empty_etcd_server();
        let (host, port) = etcd.bind_addrs().next().unwrap();
        let mut config = BackupConfig {
            dfs,
            ..Default::default()
        };
        config.pd.endpoints = vec![format!("{host}:{port}")];

        test(config);

        block_on(etcd.shutdown()).unwrap();
        oss.shutdown();
    }

    #[test]
    fn test_cron_renews_known_barrier_without_lowering_legacy_safepoint() {
        let (ts1, ts2) = (100, 120);
        let pd = LegacyCronPd::new(50, 50, [ts1, ts2].into());
        let mut lease = None;

        with_cron_backup_config(|config| {
            let (_, first) = backup_cluster_with_lease(
                config.clone(),
                "first.meta".into(),
                &pd,
                None,
                &mut lease,
            )
            .unwrap();
            assert_eq!(first.backup_ts, ts1);
            assert_confirmed_lease(lease, ts1);
            assert_eq!(pd.safepoints.lock().unwrap().writes, [50, ts1]);

            let (_, second) = backup_cluster_with_lease(
                config,
                "second.meta".into(),
                &pd,
                Some(first),
                &mut lease,
            )
            .unwrap();
            assert_eq!(second.backup_ts, ts2);
            assert_confirmed_lease(lease, ts2);
            let safepoints = pd.safepoints.lock().unwrap();
            assert_eq!(safepoints.requests, [50, ts1, ts1, ts2]);
            assert_eq!(safepoints.writes, [50, ts1, ts1, ts2]);
        });
    }

    #[test]
    fn test_cron_falls_back_to_init_when_lease_expired() {
        let pd = LegacyCronPd::new(50, 50, [120].into());
        let mut lease = Some(PinnedBarrier::confirmed(
            100,
            Instant::now_coarse() - BACKUP_GC_BARRIER_TTL,
        ));

        with_cron_backup_config(|config| {
            let (_, meta) =
                backup_cluster_with_lease(config, String::new(), &pd, None, &mut lease).unwrap();
            assert_eq!(meta.backup_ts, 120);
            assert_confirmed_lease(lease, 120);
            assert_eq!(pd.safepoints.lock().unwrap().requests, [50, 120]);
        });
    }

    #[test]
    fn test_cron_falls_back_to_init_when_renewal_is_unsafe() {
        // PD has only gc_worker active, and the first TSO is behind its floor.
        let pd = LegacyCronPd::new(110, 110, [105, 120].into());
        let mut lease = Some(PinnedBarrier::confirmed(100, Instant::now_coarse()));

        with_cron_backup_config(|config| {
            let (_, meta) =
                backup_cluster_with_lease(config, String::new(), &pd, None, &mut lease).unwrap();
            assert_eq!(meta.backup_ts, 120);
            assert_confirmed_lease(lease, 120);
            assert!(pd.backup_timestamps.lock().unwrap().is_empty());
            let safepoints = pd.safepoints.lock().unwrap();
            assert_eq!(safepoints.requests, [100, 110, 120]);
            assert_eq!(safepoints.writes, [110, 120]);
        });
    }

    #[test]
    fn test_cron_preserves_lease_when_renewal_fails_transiently() {
        let pd = LegacyCronPd::new(50, 50, [100, 120].into());
        let mut lease = None;

        with_cron_backup_config(|config| {
            let (_, first) = backup_cluster_with_lease(
                config.clone(),
                "first.meta".into(),
                &pd,
                None,
                &mut lease,
            )
            .unwrap();
            let previous_renewed_at = assert_confirmed_lease(lease, 100);
            pd.inject_update_fault(100, LegacyCronUpdateFault::FailBeforeWrite);

            let err = backup_cluster_with_lease(
                config.clone(),
                "second.meta".into(),
                &pd,
                Some(first.clone()),
                &mut lease,
            )
            .unwrap_err();
            assert!(matches!(err, Error::PdError(PdError::Other(_))));
            assert!(matches!(
                lease,
                Some(PinnedBarrier::Confirmed {
                    ts: 100,
                    renewed_at,
                    pending_ts: Some(100),
                }) if renewed_at == previous_renewed_at
            ));
            assert_eq!(*pd.backup_timestamps.lock().unwrap(), [120]);
            assert_eq!(pd.safepoints.lock().unwrap().writes, [50, 100]);

            let (_, second) = backup_cluster_with_lease(
                config,
                "second.meta".into(),
                &pd,
                Some(first),
                &mut lease,
            )
            .unwrap();
            assert_eq!(second.backup_ts, 120);
            assert_confirmed_lease(lease, 120);
            let safepoints = pd.safepoints.lock().unwrap();
            assert_eq!(safepoints.requests, [50, 100, 100, 100, 120]);
            assert_eq!(safepoints.writes, [50, 100, 100, 120]);
        });
    }

    fn check_cron_retries_unconfirmed_post_backup_update(fault: LegacyCronUpdateFault) {
        const PREVIOUS_TS: u64 = 100;
        const UNCONFIRMED_TS: u64 = 120;
        const NEXT_TS: u64 = 140;

        for steady_state in [false, true] {
            let mut timestamps = VecDeque::from([UNCONFIRMED_TS, NEXT_TS]);
            if steady_state {
                timestamps.push_front(PREVIOUS_TS);
            }
            let pd = LegacyCronPd::new(50, 50, timestamps);
            let mut lease = None;

            with_cron_backup_config(|config| {
                let run_backup = |name: &str, last_meta, lease: &mut Option<PinnedBarrier>| {
                    backup_cluster_with_lease(config.clone(), name.into(), &pd, last_meta, lease)
                };
                let previous_meta = steady_state.then(|| {
                    let (_, meta) = run_backup("previous.meta", None, &mut lease).unwrap();
                    assert_eq!(meta.backup_ts, PREVIOUS_TS);
                    meta
                });
                let mut expected_writes = if steady_state {
                    vec![50, PREVIOUS_TS, PREVIOUS_TS]
                } else {
                    vec![50]
                };
                let mut expected_requests = expected_writes.clone();
                expected_requests.push(UNCONFIRMED_TS);
                if matches!(fault, LegacyCronUpdateFault::FailAfterWrite) {
                    expected_writes.push(UNCONFIRMED_TS);
                }

                pd.inject_update_fault(UNCONFIRMED_TS, fault);
                let earliest_start = Instant::now_coarse();
                let err =
                    run_backup("unconfirmed.meta", previous_meta.clone(), &mut lease).unwrap_err();
                assert!(matches!(err, Error::PdError(PdError::Other(_))));
                let Some(PinnedBarrier::Confirmed {
                    ts: confirmed_ts,
                    renewed_at: pending_renewed_at,
                    pending_ts: Some(UNCONFIRMED_TS),
                }) = lease
                else {
                    panic!("expected a confirmed lease with an unconfirmed target, got {lease:?}");
                };
                assert_eq!(confirmed_ts, if steady_state { PREVIOUS_TS } else { 50 });
                let capture_count = {
                    let state = pd.safepoints.lock().unwrap();
                    assert_eq!(state.requests, expected_requests);
                    assert_eq!(state.writes, expected_writes);
                    assert_eq!(state.native_br, expected_writes.last().copied());
                    let &(pinned_ts, capture_start) = state.capture_starts.last().unwrap();
                    assert_eq!(pinned_ts, Some(if steady_state { PREVIOUS_TS } else { 50 }));
                    assert!((earliest_start..=capture_start).contains(&pending_renewed_at));
                    state.capture_starts.len()
                };

                // Another error during renewal leaves the pending lease and next TSO intact.
                pd.inject_update_fault(UNCONFIRMED_TS, LegacyCronUpdateFault::FailBeforeWrite);
                let err = run_backup("next.meta", previous_meta.clone(), &mut lease).unwrap_err();
                assert!(matches!(err, Error::PdError(PdError::Other(_))));
                assert!(matches!(
                    lease,
                    Some(PinnedBarrier::Confirmed {
                        ts,
                        renewed_at,
                        pending_ts: Some(UNCONFIRMED_TS),
                    }) if ts == confirmed_ts && renewed_at == pending_renewed_at
                ));
                assert_eq!(*pd.backup_timestamps.lock().unwrap(), [NEXT_TS]);
                expected_requests.push(UNCONFIRMED_TS);
                {
                    let state = pd.safepoints.lock().unwrap();
                    assert_eq!(state.requests, expected_requests);
                    assert_eq!(state.writes, expected_writes);
                    assert_eq!(state.capture_starts.len(), capture_count);
                }

                let (_, next) = run_backup("next.meta", previous_meta, &mut lease).unwrap();
                assert_eq!(next.backup_ts, NEXT_TS);
                assert_confirmed_lease(lease, NEXT_TS);
                expected_requests.extend([UNCONFIRMED_TS, NEXT_TS]);
                expected_writes.extend([UNCONFIRMED_TS, NEXT_TS]);
                let state = pd.safepoints.lock().unwrap();
                assert_eq!(state.requests, expected_requests);
                assert_eq!(state.writes, expected_writes);
                assert_eq!(state.capture_starts.len(), capture_count + 1);
                assert_eq!(state.capture_starts[capture_count].0, Some(UNCONFIRMED_TS));
            });
        }
    }

    #[test]
    fn test_cron_retries_post_backup_update_after_lost_response() {
        check_cron_retries_unconfirmed_post_backup_update(LegacyCronUpdateFault::FailAfterWrite);
    }

    #[test]
    fn test_cron_retries_post_backup_update_after_write_failure() {
        check_cron_retries_unconfirmed_post_backup_update(LegacyCronUpdateFault::FailBeforeWrite);
    }

    fn check_cron_replays_lost_response_after_lease_expiry(during_renewal: bool) {
        const PINNED_TS: u64 = 100;
        const ADVANCED_TS: u64 = 120;
        const NEXT_TS: u64 = 140;
        let mut timestamps = VecDeque::from([NEXT_TS]);
        if !during_renewal {
            timestamps.push_front(ADVANCED_TS);
        }
        let pd = LegacyCronPd::new(50, 50, timestamps);
        pd.safepoints.lock().unwrap().native_br = Some(PINNED_TS);
        let mut lease = Some(PinnedBarrier::confirmed(PINNED_TS, Instant::now_coarse()));
        let target = if during_renewal {
            PINNED_TS
        } else {
            ADVANCED_TS
        };

        with_cron_backup_config(|config| {
            let run_backup = |name: &str, lease: &mut Option<PinnedBarrier>| {
                backup_cluster_with_lease(config.clone(), name.into(), &pd, None, lease)
            };
            pd.inject_update_fault(target, LegacyCronUpdateFault::FailAfterWrite);
            let err = run_backup("unconfirmed.meta", &mut lease).unwrap_err();
            assert!(matches!(err, Error::PdError(PdError::Other(_))));
            assert!(matches!(
                lease,
                Some(PinnedBarrier::Confirmed {
                    ts: PINNED_TS,
                    pending_ts: Some(pending_ts),
                    ..
                }) if pending_ts == target
            ));
            let mut expected_writes = if during_renewal {
                vec![PINNED_TS]
            } else {
                vec![PINNED_TS, ADVANCED_TS]
            };
            assert_eq!(pd.safepoints.lock().unwrap().writes, expected_writes);

            // Expire the owner's acknowledged lease while PD still holds the
            // write whose response was lost.
            let Some(PinnedBarrier::Confirmed { renewed_at, .. }) = &mut lease else {
                unreachable!();
            };
            *renewed_at = Instant::now_coarse() - BACKUP_GC_BARRIER_TTL;

            pd.inject_update_fault(target, LegacyCronUpdateFault::FailBeforeWrite);
            let err = run_backup("next.meta", &mut lease).unwrap_err();
            assert!(matches!(err, Error::PdError(PdError::Other(_))));
            assert!(matches!(
                lease,
                Some(PinnedBarrier::PendingAdvance { ts }) if ts == target
            ));
            assert_eq!(*pd.backup_timestamps.lock().unwrap(), [NEXT_TS]);
            let mut expected_requests = expected_writes.clone();
            expected_requests.push(target);

            let (_, meta) = run_backup("next.meta", &mut lease).unwrap();
            assert_eq!(meta.backup_ts, NEXT_TS);
            assert_confirmed_lease(lease, NEXT_TS);
            expected_requests.extend([target, NEXT_TS]);
            expected_writes.extend([target, NEXT_TS]);
            let state = pd.safepoints.lock().unwrap();
            assert_eq!(state.requests, expected_requests);
            assert_eq!(state.writes, expected_writes);
            assert_eq!(state.capture_starts.last().unwrap().0, Some(target));
        });
    }

    #[test]
    fn test_cron_replays_post_backup_update_after_lost_response_and_lease_expiry() {
        check_cron_replays_lost_response_after_lease_expiry(false);
    }

    #[test]
    fn test_cron_replays_pre_capture_renewal_after_lost_response_and_lease_expiry() {
        check_cron_replays_lost_response_after_lease_expiry(true);
    }

    #[test]
    fn test_cron_clears_lease_when_post_backup_update_is_unsafe() {
        let pd = LegacyCronPd::new(50, 50, [100, 120, 140].into());
        let mut lease = None;

        with_cron_backup_config(|config| {
            let run_backup = |name: &str, last_meta, lease: &mut Option<PinnedBarrier>| {
                backup_cluster_with_lease(config.clone(), name.into(), &pd, last_meta, lease)
            };
            let (_, previous) = run_backup("previous.meta", None, &mut lease).unwrap();
            assert_confirmed_lease(lease, 100);
            pd.inject_update_fault(120, LegacyCronUpdateFault::LoseBarrierAndAdvanceGc(130));

            let err = run_backup("unsafe.meta", Some(previous.clone()), &mut lease).unwrap_err();
            assert!(matches!(
                err,
                Error::PdError(PdError::UnsafeServiceGcSafePoint { requested, current_minimal })
                    if requested.into_inner() == 120 && current_minimal.into_inner() == 130
            ));
            assert!(lease.is_none());
            {
                let state = pd.safepoints.lock().unwrap();
                assert_eq!(state.requests, [50, 100, 100, 120, 130]);
                assert_eq!(state.writes, [50, 100, 100, 130]);
            }

            // Best-effort re-pin leaves the next round on the cold initialization path.
            let (_, next) = run_backup("next.meta", Some(previous), &mut lease).unwrap();
            assert_eq!(next.backup_ts, 140);
            assert_confirmed_lease(lease, 140);
            let state = pd.safepoints.lock().unwrap();
            assert_eq!(state.requests, [50, 100, 100, 120, 130, 130, 140]);
            assert_eq!(state.writes, [50, 100, 100, 130, 130, 140]);
            assert_eq!(state.capture_starts[2].0, Some(130));
        });
    }

    #[test]
    fn test_barrier_wait_duration() {
        let backup_ts = TimeStamp::compose(1_000, 0).into_inner();
        for (gap_ms, remaining_ms, expected_ms) in [
            (500, 5_000, 500),
            (3_000, 5_000, 3_000),
            (0, 5_000, 10),
            (20_000, 5_000, 3_000),
            (500, 100, 100),
            (500, 5, 5),
            (500, 0, 0),
        ] {
            let pinned_barrier_ts = TimeStamp::compose(1_000 + gap_ms, 1).into_inner();
            assert_eq!(
                barrier_wait_duration(
                    backup_ts,
                    pinned_barrier_ts,
                    Duration::from_millis(remaining_ms),
                ),
                Duration::from_millis(expected_ms),
                "gap: {gap_ms}ms, remaining: {remaining_ms}ms"
            );
        }
    }

    #[test]
    fn test_wait_for_protected_backup_ts_polls_before_timeout_with_large_gap() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CatchingUpPd {
            calls: AtomicUsize,
            initial_ts: TimeStamp,
            caught_up_ts: TimeStamp,
        }

        impl GetSecurityManager for CatchingUpPd {}

        impl PdClient for CatchingUpPd {
            fn get_min_tso(&self) -> PdFuture<TimeStamp> {
                let ts = match self.calls.fetch_add(1, Ordering::SeqCst) {
                    0 => self.initial_ts,
                    1 => self.caught_up_ts,
                    _ => panic!("backup timestamp should have caught up on the second poll"),
                };
                Box::pin(async move { Ok(ts) })
            }
        }

        let pd = CatchingUpPd {
            calls: AtomicUsize::new(0),
            initial_ts: TimeStamp::compose(1_000, 0),
            caught_up_ts: TimeStamp::compose(21_000, 0),
        };
        let floor = pd.caught_up_ts.into_inner();
        let timeout = Duration::from_secs(8);
        let start = Instant::now();
        assert_eq!(
            wait_for_protected_backup_ts(&pd, floor, timeout).unwrap(),
            floor
        );
        let elapsed = start.saturating_elapsed();
        assert!(elapsed >= MAX_BARRIER_WAIT_POLL_INTERVAL, "{elapsed:?}");
        assert_eq!(pd.calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_backup_cluster_waits_for_tso_to_reach_the_pinned_barrier() {
        struct CatchingUpPd {
            inner: TestPdClient,
            floor: u64,
            caught_up_ts: u64,
        }

        impl GetSecurityManager for CatchingUpPd {}

        impl PdClient for CatchingUpPd {
            fn get_min_tso(&self) -> PdFuture<TimeStamp> {
                assert_eq!(
                    self.inner
                        .global_gc_barrier(BACKUP_GC_BARRIER_ID)
                        .unwrap()
                        .0,
                    self.floor
                );
                let tso = self.inner.get_min_tso();
                self.inner.set_group_tso(0, self.caught_up_ts);
                tso
            }

            fn set_global_gc_barrier(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> PdFuture<TimeStamp> {
                self.inner.set_global_gc_barrier(id, ts, ttl)
            }

            fn get_cluster_id(&self) -> pd_client::Result<u64> {
                self.inner.get_cluster_id()
            }

            fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
                self.inner.get_all_stores_async(exclude_tombstone)
            }

            fn alloc_id(&self) -> pd_client::Result<u64> {
                self.inner.alloc_id()
            }

            fn get_gc_safe_point(&self) -> PdFuture<u64> {
                self.inner.get_gc_safe_point()
            }
        }

        let pd = CatchingUpPd {
            inner: bootstrapped_pd(),
            floor: TimeStamp::compose(2_000, 0).into_inner(),
            caught_up_ts: TimeStamp::compose(2_100, 0).into_inner(),
        };
        let initial_ts = TimeStamp::compose(1_950, 0).into_inner();
        let safe_ts = TimeStamp::compose(500, 0).into_inner();
        pd.inner.set_group_tso(0, initial_ts);
        pd.inner.set_gc_safe_point(safe_ts).unwrap();
        pd.inner.set_tso_window_floor(Some(pd.floor));
        let (_dir, mut oss, dfs) = prepare_dfs("protected-backup");
        let mut etcd = empty_etcd_server();
        let (host, port) = etcd.bind_addrs().next().unwrap();
        let mut config = BackupConfig {
            dfs,
            ..Default::default()
        };
        config.pd.endpoints = vec![format!("{host}:{port}")];

        let (path, meta) = backup_cluster(config, String::new(), &pd, None).unwrap();
        assert!(path.ends_with("000002.meta"));
        assert_eq!(meta.backup_ts, pd.caught_up_ts);
        assert_eq!(meta.safe_ts, safe_ts);
        assert_eq!(meta.meta_revision, 1);
        assert!(meta.stores.is_empty());
        assert_eq!(
            pd.inner.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0,
            meta.backup_ts
        );

        block_on(etcd.shutdown()).unwrap();
        oss.shutdown();
    }

    #[test]
    fn test_backup_cluster_writes_no_metadata_if_tso_does_not_reach_the_barrier() {
        let pd = bootstrapped_pd();
        let backup_ts = TimeStamp::compose(1_000, 0).into_inner();
        let floor = TimeStamp::compose(2_000, 0).into_inner();
        pd.set_group_tso(0, backup_ts);
        pd.set_tso_window_floor(Some(floor));
        let (_dir, mut oss, dfs_config) = prepare_dfs("backup-ts-timeout");
        let dfs = new_dfs_from_config(dfs_config.clone());

        for timeout in [Duration::ZERO, Duration::from_millis(10)] {
            let config = BackupConfig {
                dfs: dfs_config.clone(),
                timeout: ReadableDuration(timeout),
                ..Default::default()
            };
            let err = backup_cluster(config, String::new(), &pd, None).unwrap_err();
            assert!(
                matches!(err, Error::BackupError(message) if message == format!(
                    "backup_ts {backup_ts} is behind pinned global gc barrier {floor}"
                ))
            );
            assert_eq!(pd.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0, floor);
            let (objects, ..) = dfs
                .get_runtime()
                .block_on(dfs.list("", Some("backup/"), None))
                .unwrap();
            assert!(objects.is_empty());
        }
        oss.shutdown();
    }

    #[test]
    fn test_backup_cluster_skips_metadata_after_barrier_deadline() {
        let pd = bootstrapped_pd();
        let initial_floor = TimeStamp::compose(100_000, 0).into_inner();
        let other_floor = TimeStamp::compose(200_000, 0);
        let backup_ts = TimeStamp::compose(250_000, 0).into_inner();
        pd.set_tso_window_floor(Some(initial_floor));
        assert_eq!(init_gc_barrier(&pd).unwrap(), initial_floor);
        block_on(pd.set_global_gc_barrier("other".into(), other_floor, BACKUP_GC_BARRIER_TTL * 2))
            .unwrap();
        pd.advance_global_gc_barrier_clock(BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(backup_ts + 1));

        let (_dir, mut oss, dfs_config) = prepare_dfs("backup-expired-lease");
        let dfs = new_dfs_from_config(dfs_config.clone());
        let path = backup_file_full_path(dfs.get_prefix(), String::new(), Some(backup_ts));
        let mut etcd = empty_etcd_server();
        let (host, port) = etcd.bind_addrs().next().unwrap();
        let mut config = BackupConfig {
            dfs: dfs_config,
            ..Default::default()
        };
        config.pd.endpoints = vec![format!("{host}:{port}")];

        for offset in [Some(Duration::from_secs(1)), None] {
            let deadline = match offset {
                Some(past) => Deadline::new(Instant::now_coarse() - past),
                None => Deadline::from_now(Duration::ZERO),
            };
            let err = backup_cluster_with_ts_and_deadline(
                config.clone(),
                String::new(),
                &pd,
                backup_ts,
                None,
                None,
                Some(deadline),
            )
            .unwrap_err();
            assert!(
                matches!(err, Error::BackupError(message) if message == format!(
                    "global gc barrier lease expired before publishing backup at ts {backup_ts}"
                ))
            );
            assert!(
                !dfs.get_runtime()
                    .block_on(dfs.exist(path.clone(), path.clone()))
                    .unwrap()
            );
        }
        // The surviving barrier would have allowed the explicit update.
        update_gc_barrier(&pd, backup_ts).unwrap();
        block_on(etcd.shutdown()).unwrap();
        oss.shutdown();
    }

    #[test]
    fn test_backup_cluster_fails_and_repins_if_barrier_is_lost_during_backup() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use kvengine::dfs::Dfs;

        struct ExpiringBarrierPd {
            inner: TestPdClient,
            dfs: Arc<dyn Dfs>,
            path: String,
            initial_floor: u64,
            new_floor: u64,
            expired_before_update: AtomicBool,
        }

        impl security::GetSecurityManager for ExpiringBarrierPd {}

        impl PdClient for ExpiringBarrierPd {
            fn get_min_tso(&self) -> PdFuture<TimeStamp> {
                self.inner.get_min_tso()
            }

            fn set_global_gc_barrier(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> PdFuture<TimeStamp> {
                if !ts.is_zero() && !self.expired_before_update.swap(true, Ordering::SeqCst) {
                    // PD still holds the original pin after metadata is durable;
                    // simulate barrier expiration and a higher floor before renewal.
                    assert_eq!(
                        self.inner
                            .global_gc_barrier(BACKUP_GC_BARRIER_ID)
                            .map(|barrier| barrier.0),
                        Some(self.initial_floor)
                    );
                    assert!(
                        self.dfs
                            .get_runtime()
                            .block_on(self.dfs.exist(self.path.clone(), self.path.clone()))
                            .unwrap(),
                        "backup did not write metadata before barrier update"
                    );
                    self.inner.advance_global_gc_barrier_clock(
                        BACKUP_GC_BARRIER_TTL + Duration::from_secs(1),
                    );
                    self.inner.set_tso_window_floor(Some(self.new_floor));
                }
                self.inner.set_global_gc_barrier(id, ts, ttl)
            }

            fn get_cluster_id(&self) -> pd_client::Result<u64> {
                self.inner.get_cluster_id()
            }

            fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
                self.inner.get_all_stores_async(exclude_tombstone)
            }

            fn alloc_id(&self) -> pd_client::Result<u64> {
                self.inner.alloc_id()
            }

            fn get_gc_safe_point(&self) -> PdFuture<u64> {
                self.inner.get_gc_safe_point()
            }
        }

        let initial_floor = TimeStamp::compose(1_000, 0).into_inner();
        let backup_ts = TimeStamp::compose(2_000, 0).into_inner();
        let new_floor = TimeStamp::compose(3_000, 0).into_inner();
        let (_dir, mut oss, dfs_config) = prepare_dfs("backup-lost-barrier");
        let dfs = new_dfs_from_config(dfs_config.clone());
        let path = backup_file_full_path(dfs.get_prefix(), String::new(), Some(backup_ts));
        let pd = ExpiringBarrierPd {
            inner: bootstrapped_pd(),
            dfs: dfs.clone(),
            path: path.clone(),
            initial_floor,
            new_floor,
            expired_before_update: AtomicBool::new(false),
        };
        pd.inner.set_group_tso(0, backup_ts);
        pd.inner.set_tso_window_floor(Some(initial_floor));
        let mut etcd = empty_etcd_server();
        let (host, port) = etcd.bind_addrs().next().unwrap();
        let mut config = BackupConfig {
            dfs: dfs_config,
            ..Default::default()
        };
        config.pd.endpoints = vec![format!("{host}:{port}")];

        let result = backup_cluster(config, String::new(), &pd, None);
        assert!(pd.expired_before_update.load(Ordering::SeqCst));
        assert!(matches!(
            result,
            Err(Error::PdError(PdError::UnsafeGlobalGcBarrier { requested, .. }))
                if requested.into_inner() == backup_ts
        ));
        assert_eq!(
            pd.inner.global_gc_barrier(BACKUP_GC_BARRIER_ID).unwrap().0,
            new_floor
        );
        assert!(
            dfs.get_runtime()
                .block_on(dfs.exist(path.clone(), path))
                .unwrap()
        );
        block_on(etcd.shutdown()).unwrap();
        oss.shutdown();
    }

    #[test]
    fn test_backup_timestamp_uses_slowest_tso_group() {
        let pd = TestPdClient::new(1, false);
        pd.set_group_tso(1, 500);
        pd.set_group_tso(0, 1000);
        assert_eq!(get_backup_ts(&pd).unwrap(), 500);
        assert_eq!(block_on(get_backup_ts_async(&pd)).unwrap(), 500);
    }

    struct TimestampPd {
        status: grpcio::RpcStatusCode,
    }
    impl security::GetSecurityManager for TimestampPd {}
    impl PdClient for TimestampPd {
        fn get_min_tso(&self) -> pd_client::PdFuture<TimeStamp> {
            let error = grpcio::Error::RpcFailure(grpcio::RpcStatus::new(self.status));
            Box::pin(async { Err(error.into()) })
        }
        fn get_tso(&self) -> pd_client::PdFuture<TimeStamp> {
            assert_eq!(self.status, grpcio::RpcStatusCode::UNIMPLEMENTED);
            Box::pin(async { Ok(1000.into()) })
        }
    }

    #[tokio::test]
    async fn test_backup_timestamp_falls_back_only_when_unimplemented() {
        let pd = TimestampPd {
            status: grpcio::RpcStatusCode::UNIMPLEMENTED,
        };
        assert_eq!(get_backup_ts_async(&pd).await.unwrap(), 1000);
        let pd = TimestampPd {
            status: grpcio::RpcStatusCode::UNAVAILABLE,
        };
        get_backup_ts_async(&pd)
            .await
            .expect_err("PD failures must not fall back to group 0");
    }

    #[tokio::test]
    async fn test_backup_timestamp_wait_remains_cancellable() {
        struct PendingPd;
        impl security::GetSecurityManager for PendingPd {}
        impl PdClient for PendingPd {
            fn get_min_tso(&self) -> pd_client::PdFuture<TimeStamp> {
                Box::pin(futures::future::pending())
            }
        }
        tokio::time::timeout(Duration::from_millis(20), get_backup_ts_async(&PendingPd))
            .await
            .expect_err("timestamp selection must respect its enclosing deadline");
    }

    #[test]
    fn test_merge_store_backup_meta() {
        let mut cluster_meta = ClusterBackupMeta::new();
        let mut store_meta = StoreBackupMeta::new();
        let store_id = 1;
        let wal_chunk_cnt = 3;
        store_meta.set_store_id(store_id);
        store_meta.set_manifest(ChangeSet::default());
        for i in 0..wal_chunk_cnt {
            store_meta.mut_wal_chunks().push(WalChunk {
                epoch: 1,
                start_off: i * 10,
                end_off: i * 20,
                ..Default::default()
            });
        }
        // cluster_meta is empty, store meta has manifest, it is added.
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 1);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);

        // Add a new store meta
        store_meta.set_store_id(store_id + 1);
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 2);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);

        store_meta.set_store_id(store_id);
        for chunk in store_meta.mut_wal_chunks().iter_mut() {
            chunk.epoch = 2;
        }
        // replace the old one.
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 2);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);
    }

    #[test]
    fn test_incremental_backup_file() {
        let datetime =
            NaiveDateTime::parse_from_str("2023-03-21 11:22:33", "%Y-%m-%d %H:%M:%S").unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);

        let backup = IncrementalBackupFile::from_datetime(utc);
        assert_eq!(backup.name(), "20230321/112233.meta");
        assert_eq!(backup.id(), 1679397753);
        let full_path = backup.full_path("cse-local");
        assert_eq!(&full_path, "cse-local/backup/20230321/112233.meta");
        assert_eq!(
            full_path,
            backup_file_full_path("cse-local".to_owned(), backup.name.to_owned(), None)
        );

        let backup1 = IncrementalBackupFile::try_from_full_path(&full_path).unwrap();
        assert_eq!(backup, backup1);

        let backup2 = IncrementalBackupFile::from_id(backup.id());
        assert_eq!(backup, backup2);

        let backup_ts = TimeStamp::compose(datetime.timestamp_millis() as u64, 0);
        let backup3 = IncrementalBackupFile::from_backup_ts(backup_ts.into_inner());
        assert_eq!(backup, backup3);
    }

    #[test]
    fn test_get_latest_backup_meta() {
        test_util::init_log_for_test();

        let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
        let dfs = new_dfs_from_config(dfs_config);
        let pd_client = TestPdClient::new(1, false);

        // Use cluster_id to distinguish with different backup meta.
        const CLUSTER_ID_INCREMENTAL: u64 = 1;
        const CLUSTER_ID_MANUAL: u64 = 2;

        let prefix = dfs.get_prefix();
        dfs.get_runtime().block_on(async {
            {
                let backup_ts = pd_client.get_tso().await.unwrap().into_inner();
                let mut backup_meta = ClusterBackupMeta::new();
                backup_meta.set_cluster_id(CLUSTER_ID_INCREMENTAL);
                let backup_key =
                    backup_file_full_path(prefix.clone(), "".to_string(), Some(backup_ts));
                let backup_data = Bytes::from(backup_meta.write_to_bytes().unwrap());
                dfs.put_object(backup_key.clone(), backup_data, backup_key)
                    .await
                    .unwrap();
            }

            {
                // Write manual backup file named as "check_table".
                // See https://github.com/tidbcloud/cloud-storage-engine/issues/867.
                let mut backup_meta = ClusterBackupMeta::new();
                backup_meta.set_cluster_id(CLUSTER_ID_MANUAL);
                let backup_key =
                    backup_file_full_path(prefix.clone(), "check_table".to_string(), None);
                let backup_data = Bytes::from(backup_meta.write_to_bytes().unwrap());
                dfs.put_object(backup_key.clone(), backup_data, backup_key)
                    .await
                    .unwrap();
            }

            // `check_table` will be the latest one if we don't filter incremental backup
            // metas.
            let (objects, ..) = dfs.list("", Some("backup/"), None).await.unwrap();
            assert_eq!(objects.len(), 2);
            assert_eq!(
                objects.last().unwrap().key,
                format!("{}/backup/check_table", prefix)
            );

            let _ = get_latest_backup_meta(dfs.as_ref(), CLUSTER_ID_INCREMENTAL)
                .await
                .unwrap();
        });

        oss.shutdown();
    }
}
