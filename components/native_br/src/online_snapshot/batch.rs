// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, Bytes};
use cloud_server::status_server::{
    ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE, ONLINE_SNAPSHOT_BATCH_HEADER_BYTES,
    ONLINE_SNAPSHOT_BATCH_MAX_REGION_BYTES, ONLINE_SNAPSHOT_BATCH_MAX_REGIONS,
    OnlineSnapshotBatchRegion, OnlineSnapshotBatchRequest,
};
use futures::{StreamExt, stream};
use http::Request;
use hyper::{Body, StatusCode, body::HttpBody};
use kvproto::{
    coprocessor::DelegateResponse,
    keyspacepb::KeyspaceMeta,
    metapb::{Peer, Region},
};
use pd_client::PdClient;
use protobuf::Message;
use security::{HttpClient, SecurityManager};
use slog_global::{info, warn};
use tikv_util::{box_err, box_try};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{
    KeyspaceSafePointLease, ONLINE_SNAPSHOT_REQUEST_CONCURRENCY, OnlineSnapshotBarrier,
    PreparedOnlinePackSource, SOURCE_REGION_RETRY_INTERVAL, SourceRegionVersion,
    SourceRegionVersionRef, decode_captured_snapshot, decode_source_region_range, prepare_store,
    spill::SpillCipher, validate_captured_source_versions, validate_source_region_descendants,
    wait_while_schedule_guards_healthy,
};
use crate::{
    error::{Error, Result, SharedError},
    restore::RestoreConfig,
    restore_keyspace::{
        OnlinePackMemTableData, OnlinePackSnapshotShard, OnlineSnapshotShard, RestoreDeadline,
        RestoreScheduleGuardState, SCAN_REGION_BATCH_SIZE, scan_regions,
    },
};

pub(super) struct CaptureContext<'a> {
    pub pd_client: Arc<dyn PdClient>,
    pub security_manager: &'a SecurityManager,
    pub client: &'a HttpClient,
    pub branch_ts: u64,
    pub timeout: Duration,
    pub deadline: RestoreDeadline,
    pub buffer: CaptureBuffer,
    pub discovery_limit: Semaphore,
}

const CAPTURE_RECEIVE_CONCURRENCY: usize = 2;

/// Retains memtable payloads within a per-request memory budget and spills
/// excess bytes to disk. At most two Regions are buffered and decoded at a time
/// (each at most 512 MiB on the wire, plus its decoded representation), in
/// addition to that budget. A slow Store must not own the only receive slot.
/// Spill encryption holds plaintext and ciphertext under the same receive
/// permit, releasing plaintext before disk IO.
/// Acquire after receiving the first header so each admitted Store receives its
/// HTTP request before client-side memory admission applies backpressure.
pub(super) struct CaptureBuffer {
    path: PathBuf,
    cipher: Arc<SpillCipher>,
    receive_permit: Arc<Semaphore>,
    memory_limit: u64,
    retained_bytes: AtomicU64,
}

impl CaptureBuffer {
    pub fn new(path: PathBuf, memory_limit: u64) -> Result<Self> {
        box_try!(std::fs::create_dir_all(&path));
        Ok(Self {
            path,
            cipher: Arc::new(SpillCipher::new()?),
            receive_permit: Arc::new(Semaphore::new(CAPTURE_RECEIVE_CONCURRENCY)),
            memory_limit,
            retained_bytes: AtomicU64::new(0),
        })
    }

    async fn persist(
        &self,
        shard_id: u64,
        mem_table_data: Vec<u8>,
        permit: OwnedSemaphorePermit,
    ) -> Result<OnlinePackMemTableData> {
        // Account capacity rather than length. Captures retain the allocation
        // until materialization or discard.
        let bytes = mem_table_data.capacity() as u64;
        if self
            .retained_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|&total| total <= self.memory_limit)
            })
            .is_ok()
        {
            return Ok(OnlinePackMemTableData::Memory(mem_table_data));
        }
        // A canceled write may finish on the blocking pool. Never reuse its
        // filename on retry, and keep memory admission until that write exits.
        let path = self.path.clone();
        let cipher = self.cipher.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            cipher
                .spill(&path, shard_id, mem_table_data)
                .map(OnlinePackMemTableData::File)
        })
        .await
        .map_err(|err| -> Error { box_err!(err) })?
    }

    /// Drops failed captures and returns their memory allowance for retries.
    fn discard_snapshots(&self, snapshots: &mut Vec<OnlinePackSnapshotShard>) {
        let released_bytes = snapshots
            .iter()
            .map(|snapshot| match &snapshot.mem_table_data {
                OnlinePackMemTableData::Memory(data) => data.capacity() as u64,
                OnlinePackMemTableData::File(_) => 0,
            })
            .sum::<u64>();
        // Free the allocations before making their allowance available again.
        snapshots.clear();
        let retained_bytes = self
            .retained_bytes
            .fetch_sub(released_bytes, Ordering::Relaxed);
        debug_assert!(retained_bytes >= released_bytes);
    }
}

#[derive(Clone)]
struct PendingCapture {
    source: usize,
    region: Region,
    leader: Peer,
}

/// A batch guard or capture failure leaves later batches eligible to run.
/// A Store barrier or preparation failure defers them all to leader discovery.
#[derive(Debug)]
enum CaptureBatchError {
    Batch(Error),
    Store(Error),
}

impl From<Error> for CaptureBatchError {
    fn from(err: Error) -> Self {
        Self::Batch(err)
    }
}

#[derive(Default)]
struct HoleDiscovery {
    ready: Vec<PendingCapture>,
    deferred: Vec<PendingCapture>,
    retry_error: Option<Error>,
}

fn retryable_discovery_error(err: &Error) -> bool {
    matches!(err, Error::RegionNotFoundOrNoLeader(_))
        || matches!(err, Error::PdError(pd) if pd.retryable())
}

struct RetryScan {
    holes: Range<usize>,
    baseline_start: usize,
    estimated_regions: usize,
    whole_keyspace: bool,
}

/// Plans one keyspace's scans using its first topology as an estimate, never as
/// authoritative routing. Merge local holes when that saves a PD page; use a
/// full-keyspace scan if it needs fewer pages, or the same pages with at most
/// twice the estimated metadata. All actual responses still require exact range
/// covers.
struct RetryScanPlan {
    holes: Vec<PendingCapture>,
    scans: Vec<RetryScan>,
}

impl RetryScanPlan {
    fn new(mut holes: Vec<PendingCapture>, baseline: &[SourceRegionVersion]) -> Result<Self> {
        holes.sort_unstable_by(|left, right| {
            left.region
                .get_start_key()
                .cmp(right.region.get_start_key())
        });
        let mut scans: Vec<RetryScan> = Vec::new();
        if holes.is_empty() {
            return Ok(Self { holes, scans });
        }
        for (index, hole) in holes.iter().enumerate() {
            let region = &hole.region;
            let first =
                baseline.partition_point(|base| base.end_key.as_slice() <= region.get_start_key());
            let last =
                baseline.partition_point(|base| base.start_key.as_slice() < region.get_end_key());
            if first >= last
                || region.get_start_key() < baseline[0].start_key.as_slice()
                || region.get_end_key() > baseline[baseline.len() - 1].end_key.as_slice()
            {
                return Err(box_err!(
                    "retry Region {} lies outside its source baseline",
                    region.get_id()
                ));
            }
            if let Some(previous) = scans.last_mut() {
                let merged_regions =
                    (last - previous.baseline_start).max(index + 1 - previous.holes.start);
                let adjacent = holes[index - 1].region.get_end_key() == region.get_start_key();
                if adjacent
                    || merged_regions.div_ceil(SCAN_REGION_BATCH_SIZE)
                        < previous.estimated_regions.div_ceil(SCAN_REGION_BATCH_SIZE)
                            + (last - first).div_ceil(SCAN_REGION_BATCH_SIZE)
                {
                    previous.holes.end = index + 1;
                    previous.estimated_regions = merged_regions;
                    continue;
                }
            }
            scans.push(RetryScan {
                holes: index..index + 1,
                baseline_start: first,
                estimated_regions: last - first,
                whole_keyspace: false,
            });
        }
        let local_pages = scans
            .iter()
            .map(|scan| scan.estimated_regions.div_ceil(SCAN_REGION_BATCH_SIZE))
            .sum::<usize>();
        let local_regions = scans
            .iter()
            .map(|scan| scan.estimated_regions)
            .sum::<usize>();
        let full_regions = baseline.len().max(holes.len());
        let full_pages = full_regions.div_ceil(SCAN_REGION_BATCH_SIZE);
        if full_pages < local_pages
            || (full_pages == local_pages && full_regions <= local_regions.saturating_mul(2))
        {
            scans.clear();
            scans.push(RetryScan {
                holes: 0..holes.len(),
                baseline_start: 0,
                estimated_regions: full_regions,
                whole_keyspace: true,
            });
        }
        Ok(Self { holes, scans })
    }
}

/// Collect all keyspaces before dispatch so Regions on the same Store can
/// share requests. Guards remain owned until the complete batch is validated.
pub(super) async fn capture_online_pack_sources(
    mut sources: Vec<PreparedOnlinePackSource>,
    leases: &[KeyspaceSafePointLease],
    config: &RestoreConfig,
    context: CaptureContext<'_>,
) -> Vec<(KeyspaceMeta, Result<Vec<OnlinePackSnapshotShard>>)> {
    let mut initial_errors = Vec::with_capacity(sources.len());
    let mut pending = Vec::new();
    for (index, (source, lease)) in sources.iter_mut().zip(leases).enumerate() {
        let regions = lease
            .check_healthy()
            .map(|()| std::mem::take(&mut source.regions));
        match regions {
            Ok(regions) => {
                initial_errors.push(None);
                pending.extend(regions.into_iter().map(|(region, leader)| PendingCapture {
                    source: index,
                    region,
                    leader,
                }));
            }
            Err(err) => initial_errors.push(Some(err)),
        }
    }
    // Sources whose GC leases expired need no Store barrier or capture.
    if pending.is_empty() {
        return sources
            .into_iter()
            .zip(initial_errors)
            .map(|(source, error)| {
                let error =
                    error.unwrap_or(Error::BackupEmptyForKeyspace(source.keyspace.get_id()));
                (source.keyspace, Err(error))
            })
            .collect();
    }
    let barrier = match OnlineSnapshotBarrier::prepare(
        context.pd_client.as_ref(),
        context.security_manager,
        context.client,
        context.branch_ts,
        context.timeout,
        context.deadline,
    )
    .await
    {
        Ok(barrier) => barrier,
        Err(err) => {
            let err = SharedError::from(err);
            return sources
                .into_iter()
                .map(|source| (source.keyspace, Err(err.clone().into())))
                .collect();
        }
    };
    fail::fail_point!("online_pack_after_store_barrier");
    let states = sources
        .iter()
        .map(|source| source.scheduling_guard.state())
        .collect::<Vec<_>>();
    let baselines = sources
        .iter()
        .map(|source| source.initial_versions.as_slice())
        .collect::<Vec<_>>();
    let snapshots = context
        .capture_regions(
            pending,
            &baselines,
            config.online_snapshot_capture_concurrency,
            config.max_retry,
            &states,
            &barrier,
        )
        .await;
    fail::fail_point!("online_pack_before_store_barrier_validation");
    // Capture retries share the attempt deadline with mandatory Store validation
    // and publication. Exhausting it invalidates even completed captures here:
    // accepting them without membership validation would be unsafe. The default
    // six-hour budget and 30 attempts make immediate failures unlikely to reach
    // this boundary, but short budgets or prolonged requests can still do so.
    let barrier_error = barrier
        .validate(context.pd_client.as_ref(), context.deadline)
        .await
        .err()
        .map(SharedError::from);
    sources
        .into_iter()
        .zip(snapshots)
        .zip(leases)
        .zip(initial_errors)
        .map(|(((source, snapshots), lease), initial_error)| {
            if let Some(err) = &barrier_error {
                return (source.keyspace, Err(err.clone().into()));
            }
            let result = match initial_error {
                Some(err) => Err(err),
                None => snapshots.and_then(|snapshots| {
                    lease.check_healthy()?;
                    source.scheduling_guard.check_healthy()?;
                    validate_captured_source_versions(&source.initial_versions, &snapshots)?;
                    Ok(snapshots)
                }),
            };
            (source.keyspace, result)
        })
        .collect()
}

impl CaptureContext<'_> {
    async fn capture_regions(
        &self,
        mut pending: Vec<PendingCapture>,
        baselines: &[&[SourceRegionVersion]],
        capture_concurrency: usize,
        max_retry: usize,
        guards: &[RestoreScheduleGuardState],
        barrier: &OnlineSnapshotBarrier,
    ) -> Vec<Result<Vec<OnlinePackSnapshotShard>>> {
        let mut snapshots = (0..baselines.len()).map(|_| Vec::new()).collect::<Vec<_>>();
        let mut failures: Vec<Option<Error>> = (0..baselines.len()).map(|_| None).collect();
        let mut last_errors: Vec<Option<Error>> = (0..baselines.len()).map(|_| None).collect();
        for attempt in 0..max_retry.max(1) {
            discard_unhealthy_sources(&self.buffer, guards, &mut snapshots, &mut failures);
            pending.retain(|region| failures[region.source].is_none());
            if pending.is_empty() {
                break;
            }
            if let Err(err) = self.deadline.remaining("batched online snapshot capture") {
                record_source_errors(&pending, err, &mut last_errors);
                break;
            }
            let mut deferred = Vec::new();
            if attempt > 0 {
                info!("retry uncovered online snapshot ranges";
                    "pending_regions" => pending.len(), "attempt" => attempt);
                fail::fail_point!("online_snapshot_batch_before_hole_discovery");
                if let Err(err) = self
                    .deadline
                    .run("online snapshot retry backoff", async {
                        tokio::time::sleep(SOURCE_REGION_RETRY_INTERVAL).await;
                        Ok(())
                    })
                    .await
                {
                    record_source_errors(&pending, err, &mut last_errors);
                    break;
                }
                let mut by_source: HashMap<usize, Vec<PendingCapture>> = HashMap::new();
                for region in pending {
                    by_source.entry(region.source).or_default().push(region);
                }
                pending = Vec::new();
                // Each source owns its topology error. The shared semaphore
                // in rediscover_scan keeps aggregate PD concurrency bounded.
                let mut scans = stream::iter(by_source)
                    .map(|(source, holes)| async move {
                        (
                            source,
                            self.rediscover_holes(holes, baselines[source], &guards[source])
                                .await,
                        )
                    })
                    .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY);
                while let Some((source, result)) = scans.next().await {
                    match result {
                        Ok(discovery) => {
                            pending.extend(discovery.ready);
                            deferred.extend(discovery.deferred);
                            if let Some(err) = discovery.retry_error {
                                last_errors[source] = Some(err);
                            }
                        }
                        Err(err) => {
                            failures[source] = Some(err);
                            self.buffer.discard_snapshots(&mut snapshots[source]);
                        }
                    }
                }
            }
            let mut stores: HashMap<u64, Vec<PendingCapture>> = HashMap::new();
            for region in pending {
                stores
                    .entry(region.leader.get_store_id())
                    .or_default()
                    .push(region);
            }
            // Bound Store requests independently of Region receive admission.
            // Each admitted Store still sends all of its batches serially.
            let mut requests = stream::iter(stores.into_values())
                .map(|regions| self.capture_store(regions, guards, barrier, attempt > 0))
                .buffer_unordered(capture_concurrency);
            pending = deferred;
            while let Some((captured, holes, error)) = requests.next().await {
                for (source, snapshot) in captured {
                    snapshots[source].push(snapshot);
                }
                if let Some(error) = error {
                    // TODO: Preserve per-Region/source errors through frame reception
                    // and Store batching. Sharing the last Store error can report
                    // another keyspace's Region failure for this source.
                    record_source_errors(&holes, error, &mut last_errors);
                }
                pending.extend(holes);
            }
            drop(requests);
            discard_unhealthy_sources(&self.buffer, guards, &mut snapshots, &mut failures);
            pending.retain(|region| failures[region.source].is_none());
            if pending.is_empty() {
                break;
            }
        }
        let mut holes = vec![0; baselines.len()];
        for region in pending {
            holes[region.source] += 1;
        }
        snapshots
            .into_iter()
            .zip(failures)
            .zip(last_errors)
            .zip(holes)
            .map(|(((snapshots, failure), last_error), holes)| {
                if let Some(err) = failure {
                    return Err(err);
                }
                if holes != 0 {
                    return Err(last_error.unwrap_or_else(|| {
                        box_err!(
                            "online snapshot capture exhausted retries with {} uncovered Regions",
                            holes
                        )
                    }));
                }
                Ok(snapshots)
            })
            .collect()
    }

    async fn rediscover_holes(
        &self,
        pending: Vec<PendingCapture>,
        baseline: &[SourceRegionVersion],
        guard: &RestoreScheduleGuardState,
    ) -> Result<HoleDiscovery> {
        let RetryScanPlan { holes, scans } = RetryScanPlan::new(pending, baseline)?;
        info!("plan online snapshot retry scans"; "holes" => holes.len(),
            "scans" => scans.len(), "whole_keyspaces" => scans.iter().filter(|scan| scan.whole_keyspace).count());
        let mut scans = stream::iter(scans)
            .map(|scan| {
                let range = scan.holes.clone();
                let holes = &holes;
                async move {
                    (
                        range,
                        self.rediscover_scan(scan, holes, baseline, guard).await,
                    )
                }
            })
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY);
        let mut discovered = HoleDiscovery::default();
        let mut terminal_error = None;
        // Drain every query before dropping source guards or GC leases.
        while let Some((range, result)) = scans.next().await {
            match result {
                Ok(result) => {
                    discovered.ready.extend(result.ready);
                    discovered.deferred.extend(result.deferred);
                    if let Some(err) = result.retry_error {
                        discovered.retry_error.get_or_insert(err);
                    }
                }
                Err(err) if retryable_discovery_error(&err) => {
                    discovered.deferred.extend_from_slice(&holes[range]);
                    discovered.retry_error.get_or_insert(err);
                }
                Err(err) => {
                    terminal_error.get_or_insert(err);
                }
            }
        }
        drop(scans);
        terminal_error.map_or(Ok(discovered), Err)
    }

    async fn rediscover_scan(
        &self,
        scan: RetryScan,
        holes: &[PendingCapture],
        baseline: &[SourceRegionVersion],
        guard: &RestoreScheduleGuardState,
    ) -> Result<HoleDiscovery> {
        let _permit = self
            .deadline
            .run("online snapshot discovery admission", async {
                self.discovery_limit
                    .acquire()
                    .await
                    .map_err(|err| -> Error { box_err!(err) })
            })
            .await?;
        let timeout = self.deadline.remaining("online snapshot hole discovery")?;
        let holes = &holes[scan.holes];
        let (start, end) = if scan.whole_keyspace {
            (
                baseline[0].start_key.as_slice(),
                baseline[baseline.len() - 1].end_key.as_slice(),
            )
        } else {
            (
                holes[0].region.get_start_key(),
                holes[holes.len() - 1].region.get_end_key(),
            )
        };
        let (start, end) = decode_source_region_range(start, end)?;
        let mut regions = wait_while_schedule_guards_healthy(std::slice::from_ref(guard), async {
            tokio::time::timeout(timeout, scan_regions(self.pd_client.as_ref(), &start, &end))
                .await
                .map_err(|err| -> Error {
                    box_err!(
                        "online snapshot retry scan exceeded attempt deadline: {}",
                        err
                    )
                })?
        })
        .await?;
        let mut discovered = HoleDiscovery::default();
        let mut offset = 0;
        for hole in holes {
            while offset < regions.len()
                && regions[offset].get_region().get_end_key() <= hole.region.get_start_key()
            {
                offset += 1;
            }
            let start = offset;
            while offset < regions.len()
                && regions[offset].get_region().get_start_key() < hole.region.get_end_key()
            {
                offset += 1;
            }
            let descendants = regions[start..offset]
                .iter()
                .map(|region| SourceRegionVersionRef::from(region.get_region()))
                .collect::<Vec<_>>();
            validate_source_region_descendants(
                SourceRegionVersionRef::from(&hole.region),
                &descendants,
            )?;
            for region in &mut regions[start..offset] {
                let leader = region.take_leader();
                let pending = PendingCapture {
                    source: hole.source,
                    region: region.take_region(),
                    leader,
                };
                if pending.leader.get_store_id() == 0 {
                    discovered
                        .retry_error
                        .get_or_insert(Error::RegionNotFoundOrNoLeader(pending.region.get_id()));
                    discovered.deferred.push(pending);
                } else {
                    discovered.ready.push(pending);
                }
            }
        }
        Ok(discovered)
    }

    /// Sends one Store's batches serially while the other Stores progress
    /// independently. Keep completed Regions and collect holes across all its
    /// batches so a failed batch does not discard other captures. Each batch
    /// checks only its sources' guards; later batches can still proceed.
    /// Retry rounds prepare the Store again to restore a restarted Store's
    /// capture gate, without admitting Stores outside the original barrier.
    async fn capture_store(
        &self,
        regions: Vec<PendingCapture>,
        guards: &[RestoreScheduleGuardState],
        barrier: &OnlineSnapshotBarrier,
        mut needs_prepare: bool,
    ) -> (
        Vec<(usize, OnlinePackSnapshotShard)>,
        Vec<PendingCapture>,
        Option<Error>,
    ) {
        let mut regions = regions.into_iter();
        let mut captured = Vec::new();
        let mut holes = Vec::new();
        let mut last_error = None;
        while !regions.as_slice().is_empty() {
            let batch = regions
                .by_ref()
                .take(ONLINE_SNAPSHOT_BATCH_MAX_REGIONS)
                .collect::<Vec<_>>();
            let batch_guards = batch
                .iter()
                .map(|region| region.source)
                .collect::<HashSet<_>>()
                .into_iter()
                .map(|source| guards[source].clone())
                .collect::<Vec<_>>();
            let (completed, pending, error) = self
                .capture_store_batch(batch, &batch_guards, barrier, &mut needs_prepare)
                .await;
            captured.extend(completed);
            holes.extend(pending);
            match error {
                Some(CaptureBatchError::Store(err)) => {
                    last_error = Some(err);
                    holes.extend(regions);
                    break;
                }
                Some(CaptureBatchError::Batch(err)) => last_error = Some(err),
                None => {}
            }
        }
        (captured, holes, last_error)
    }

    async fn capture_store_batch(
        &self,
        regions: Vec<PendingCapture>,
        guards: &[RestoreScheduleGuardState],
        barrier: &OnlineSnapshotBarrier,
        needs_prepare: &mut bool,
    ) -> (
        Vec<(usize, OnlinePackSnapshotShard)>,
        Vec<PendingCapture>,
        Option<CaptureBatchError>,
    ) {
        let store_id = regions[0].leader.get_store_id();
        let mut holes = regions
            .into_iter()
            .map(|region| (region.region.get_id(), region))
            .collect::<HashMap<_, _>>();
        let mut captured = Vec::with_capacity(holes.len());
        let result = wait_while_schedule_guards_healthy(guards, async {
            if !barrier.prepared_store_ids.contains(&store_id) {
                return Err(CaptureBatchError::Store(box_err!(
                    "Store {} is outside the online snapshot barrier; retry the entire attempt",
                    store_id
                )));
            }
            if *needs_prepare {
                self.deadline
                    .run("Store capture retry preparation", async {
                        let store = self.pd_client.get_store_async(store_id).await?;
                        prepare_store(
                            self.security_manager,
                            self.client,
                            &store,
                            self.branch_ts,
                            self.deadline
                                .cap_timeout(self.timeout, "Store capture retry preparation")?,
                        )
                        .await
                    })
                    .await
                    .map_err(CaptureBatchError::Store)?;
                // Keep this across batches even if the subsequent capture fails.
                *needs_prepare = false;
            }
            let timeout = self
                .deadline
                .cap_timeout(self.timeout, "Store batch capture")?;
            let response = tokio::time::timeout(timeout, async {
                let store = self.pd_client.get_store_async(store_id).await?;
                let request = OnlineSnapshotBatchRequest {
                    branch_ts: self.branch_ts,
                    regions: holes
                        .values()
                        .map(|region| OnlineSnapshotBatchRegion {
                            shard_id: region.region.get_id(),
                            shard_ver: region.region.get_region_epoch().get_version(),
                        })
                        .collect(),
                };
                let uri = box_try!(self.security_manager.build_uri(format!(
                    "{}/kvengine/online-snapshot/capture-batch",
                    store.get_status_address()
                )));
                let request = Request::post(uri)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(box_try!(serde_json::to_vec(&request))))
                    .unwrap();
                let response = self
                    .client
                    .request(request)
                    .await
                    .map_err(|err| -> Error { box_err!(err) })?;
                if response.status() != StatusCode::OK {
                    return Err(Error::HttpError(
                        response.status(),
                        "online snapshot batch rejected".into(),
                    ));
                }
                if response
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    != Some(ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE)
                {
                    return Err(box_err!(
                        "Store {} returned an unsupported capture batch format",
                        store_id
                    ));
                }
                Ok(response)
            })
            .await
            .map_err(|err| -> Error {
                box_err!("Store {} capture batch timed out: {}", store_id, err)
            })??;
            receive_snapshots(
                response.into_body(),
                &mut holes,
                &mut captured,
                &self.buffer,
                self.timeout,
                self.deadline,
            )
            .await
            .map_err(CaptureBatchError::Batch)
        })
        .await;
        if let Err(err) = &result {
            warn!("online snapshot Store batch incomplete"; "store_id" => store_id,
                "completed_regions" => captured.len(), "err" => ?err);
        }
        (captured, holes.into_values().collect(), result.err())
    }
}

/// Records one shared error for each source represented by the Regions.
fn record_source_errors(
    regions: &[PendingCapture],
    error: Error,
    last_errors: &mut [Option<Error>],
) {
    let error = SharedError::from(error);
    let sources = regions
        .iter()
        .map(|region| region.source)
        .collect::<HashSet<_>>();
    for source in sources {
        last_errors[source] = Some(error.clone().into());
    }
}

fn discard_unhealthy_sources(
    buffer: &CaptureBuffer,
    guards: &[RestoreScheduleGuardState],
    snapshots: &mut [Vec<OnlinePackSnapshotShard>],
    failures: &mut [Option<Error>],
) {
    for (source, guard) in guards.iter().enumerate() {
        if failures[source].is_none() {
            if let Err(err) = guard.check_healthy() {
                failures[source] = Some(err);
                buffer.discard_snapshots(&mut snapshots[source]);
            }
        }
    }
}

async fn read_bytes(
    body: &mut Body,
    chunk: &mut Bytes,
    bytes: &mut Vec<u8>,
    count: usize,
) -> Result<()> {
    let end = bytes.len() + count;
    while bytes.len() < end {
        if chunk.is_empty() {
            *chunk = body
                .data()
                .await
                .ok_or_else(|| -> Error {
                    box_err!("online snapshot batch ended before Region completion")
                })?
                .map_err(|err| -> Error { box_err!(err) })?;
        }
        let len = (end - bytes.len()).min(chunk.len());
        bytes.extend_from_slice(&chunk[..len]);
        chunk.advance(len);
    }
    Ok(())
}

async fn receive_snapshots(
    mut body: Body,
    holes: &mut HashMap<u64, PendingCapture>,
    captured: &mut Vec<(usize, OnlinePackSnapshotShard)>,
    buffer: &CaptureBuffer,
    timeout: Duration,
    deadline: RestoreDeadline,
) -> Result<()> {
    let mut chunk = Bytes::new();
    let mut failed = HashSet::new();
    let mut last_error = None;
    let mut header = Vec::with_capacity(ONLINE_SNAPSHOT_BATCH_HEADER_BYTES);
    while holes.len() > failed.len() {
        let mut payload = Vec::new();
        let mut identity = None;
        let mut permit = None;
        let mut receive_deadline = deadline.capped(timeout)?;
        loop {
            header.clear();
            receive_deadline
                .run(
                    "online snapshot frame header",
                    read_bytes(
                        &mut body,
                        &mut chunk,
                        &mut header,
                        ONLINE_SNAPSHOT_BATCH_HEADER_BYTES,
                    ),
                )
                .await?;
            let mut fields = header.as_slice();
            let id = fields.get_u64_le();
            let status = fields.get_u32_le();
            let len = fields.get_u32_le() as usize;
            if !holes.contains_key(&id)
                || failed.contains(&id)
                || identity.is_some_and(|identity| identity != (id, status))
            {
                return Err(box_err!(
                    "unexpected or interleaved Region {} in capture batch",
                    id
                ));
            }
            identity = Some((id, status));
            if len > ONLINE_SNAPSHOT_BATCH_MAX_REGION_BYTES.saturating_sub(payload.len()) {
                return Err(box_err!(
                    "capture batch Region {} exceeds response limit",
                    id
                ));
            }
            if permit.is_none() {
                permit = Some(
                    // Waiting for another Store's memory slot consumes only
                    // the attempt deadline, not this Store's I/O timeout.
                    deadline
                        .run("online snapshot receive admission", async {
                            buffer
                                .receive_permit
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(|err| -> Error { box_err!(err) })
                        })
                        .await?,
                );
                receive_deadline = deadline.capped(timeout)?;
            }
            if len == 0 {
                if status != StatusCode::OK.as_u16() as u32 {
                    last_error = Some(box_err!(
                        "Region {} capture returned HTTP {}: {}",
                        id,
                        status,
                        String::from_utf8_lossy(&payload[..payload.len().min(1024)])
                    ));
                    failed.insert(id);
                    break;
                }
                let mut response = DelegateResponse::default();
                if let Err(err) = response.merge_from_bytes(&payload) {
                    last_error = Some(box_err!("Region {} invalid capture: {}", id, err));
                    failed.insert(id);
                    break;
                }
                if response.has_region_error() {
                    last_error = Some(box_err!(
                        "Region {} capture failed: {:?}",
                        id,
                        response.get_region_error()
                    ));
                    failed.insert(id);
                    break;
                }
                if !response.get_other_error().is_empty() || response.has_locked() {
                    last_error = Some(box_err!(
                        "Region {} capture failed: {}, locked={}",
                        id,
                        response.get_other_error(),
                        response.has_locked()
                    ));
                    failed.insert(id);
                    break;
                }
                let hole = &holes[&id];
                let (change_set, mem_table_data) = match decode_captured_snapshot(
                    response,
                    &hole.region,
                    hole.leader.get_store_id(),
                ) {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        last_error = Some(err);
                        failed.insert(id);
                        break;
                    }
                };
                drop(payload);
                let mem_table_data = receive_deadline
                    .run(
                        "online snapshot capture buffering",
                        buffer.persist(id, mem_table_data, permit.take().unwrap()),
                    )
                    .await?;
                let hole = holes.remove(&id).unwrap();
                // TODO: Budget or spill retained ChangeSet metadata too. File
                // inventories, indexes and properties accumulate across all
                // sources until materialization, even with a zero memtable budget.
                captured.push((
                    hole.source,
                    OnlineSnapshotShard {
                        region: hole.region,
                        leader: hole.leader,
                        change_set,
                        mem_table_data,
                    },
                ));
                break;
            }
            receive_deadline
                .run(
                    "online snapshot frame payload",
                    read_bytes(&mut body, &mut chunk, &mut payload, len),
                )
                .await?;
        }
    }
    last_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Instant};

    use bytes::BufMut;
    use kvengine::read::ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION;
    use kvenginepb::ChangeSet;
    use kvproto::pdpb;
    use security::GetSecurityManager;
    use tikv::storage::mvcc::Key;

    use super::*;

    fn store_barrier(store_ids: impl IntoIterator<Item = u64>) -> OnlineSnapshotBarrier {
        let store_ids = store_ids.into_iter().collect::<HashSet<_>>();
        OnlineSnapshotBarrier {
            prepared_store_ids: store_ids.clone(),
            store_ids,
        }
    }

    #[tokio::test]
    async fn test_capture_rejects_store_outside_barrier_before_request() {
        use test_pd_client::TestPdClient;

        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let security = pd.get_security_mgr();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            pd_client: pd,
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_secs(5)).unwrap(),
            buffer: CaptureBuffer::new(dir.path().to_path_buf(), 0).unwrap(),
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
        };
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            Instant::now() + Duration::from_secs(60),
        );
        // PD has no Store 2: reaching Store lookup would return a different error.
        for mut needs_prepare in [false, true] {
            let mut region = pending(1);
            region.leader.set_store_id(2);
            let (captured, holes, error) = context
                .capture_store_batch(
                    vec![region],
                    std::slice::from_ref(&guard),
                    &store_barrier([1]),
                    &mut needs_prepare,
                )
                .await;
            assert!(captured.is_empty());
            assert_eq!(holes.len(), 1);
            assert!(matches!(error, Some(CaptureBatchError::Store(err))
                if err.to_string().contains("outside the online snapshot barrier")));
        }
    }

    #[tokio::test]
    async fn test_capture_limits_concurrent_stores_and_completes_serial_batches() {
        use std::{
            convert::Infallible,
            sync::atomic::{AtomicUsize, Ordering},
        };

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };
        use test_pd_client::TestPdClient;

        let capture_concurrency = 2;
        let counts = [
            ONLINE_SNAPSHOT_BATCH_MAX_REGIONS + 1,
            1,
            ONLINE_SNAPSHOT_BATCH_MAX_REGIONS * 2 + 1,
            1,
        ];
        let mut regions = Vec::new();
        let mut owners = HashMap::new();
        for (store, count) in counts.into_iter().enumerate() {
            for _ in 0..count {
                let id = regions.len() as u64 + 1;
                let mut region = pending(id);
                region.leader.set_store_id(store as u64 + 1);
                regions.push(region);
                owners.insert(id, store);
            }
        }
        let baseline = regions
            .iter()
            .map(|region| SourceRegionVersion::from(&region.region))
            .collect::<Vec<_>>();
        let owners = Arc::new(owners);
        let calls = Arc::new(counts.map(|_| AtomicUsize::new(0)));
        let active = Arc::new(counts.map(|_| AtomicUsize::new(0)));
        let peak = Arc::new(counts.map(|_| AtomicUsize::new(0)));
        let first_batches = Arc::new(tokio::sync::Barrier::new(capture_concurrency));
        let active_total = Arc::new(AtomicUsize::new(0));
        let peak_total = Arc::new(AtomicUsize::new(0));
        let observed_active_total = active_total.clone();
        let observed_peak_total = peak_total.clone();
        let observed_calls = calls.clone();
        let observed_peak = peak.clone();
        let make_service = make_service_fn(move |_| {
            let active_total = active_total.clone();
            let peak_total = peak_total.clone();
            let (owners, calls, active, peak, first_batches) = (
                owners.clone(),
                calls.clone(),
                active.clone(),
                peak.clone(),
                first_batches.clone(),
            );
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let active_total = active_total.clone();
                    let peak_total = peak_total.clone();
                    let (owners, calls, active, peak, first_batches) = (
                        owners.clone(),
                        calls.clone(),
                        active.clone(),
                        peak.clone(),
                        first_batches.clone(),
                    );
                    async move {
                        assert_eq!(
                            request.uri().path(),
                            "/kvengine/online-snapshot/capture-batch"
                        );
                        let bytes = hyper::body::to_bytes(request.into_body()).await.unwrap();
                        let request: OnlineSnapshotBatchRequest =
                            serde_json::from_slice(&bytes).unwrap();
                        assert_eq!(request.branch_ts, 100);
                        assert!(!request.regions.is_empty());
                        assert!(request.regions.len() <= ONLINE_SNAPSHOT_BATCH_MAX_REGIONS);
                        let store = owners[&request.regions[0].shard_id];
                        let call = calls[store].fetch_add(1, Ordering::SeqCst);
                        let current = active[store].fetch_add(1, Ordering::SeqCst) + 1;
                        peak[store].fetch_max(current, Ordering::SeqCst);
                        let current = active_total.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_total.fetch_max(current, Ordering::SeqCst);
                        assert!(current <= capture_concurrency);
                        let mut bytes = Vec::new();
                        for region in request.regions {
                            assert_eq!(owners[&region.shard_id], store);
                            assert_eq!(region.shard_ver, 3);
                            bytes.extend(frame(
                                region.shard_id,
                                200,
                                &snapshot_response(region.shard_id),
                                true,
                            ));
                        }
                        let body = Body::wrap_stream(stream::once(async move {
                            // Fill the configured slots before responding, then
                            // allow queued Stores to progress as slots are freed.
                            if call == 0 {
                                first_batches.wait().await;
                            }
                            tokio::task::yield_now().await;
                            active[store].fetch_sub(1, Ordering::SeqCst);
                            active_total.fetch_sub(1, Ordering::SeqCst);
                            Ok::<_, Infallible>(Bytes::from(bytes))
                        }));
                        Ok::<_, Infallible>(
                            Response::builder()
                                .header(
                                    http::header::CONTENT_TYPE,
                                    ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE,
                                )
                                .body(body)
                                .unwrap(),
                        )
                    }
                }))
            }
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(Server::from_tcp(listener).unwrap().serve(make_service));
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        for id in 1..=counts.len() as u64 {
            let mut store = kvproto::metapb::Store::default();
            store.set_id(id);
            store.set_address(address.to_string());
            store.set_status_address(address.to_string());
            pd.put_store(store).unwrap();
        }
        let security = pd.get_security_mgr();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let spool_dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
            pd_client: pd,
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_secs(5)).unwrap(),
            buffer: CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap(),
        };
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            Instant::now() + Duration::from_secs(60),
        );
        let result = context
            .capture_regions(
                regions,
                &[&baseline],
                capture_concurrency,
                1,
                &[guard],
                &store_barrier(1..=counts.len() as u64),
            )
            .await;
        server.abort();
        assert_eq!(result.len(), 1);
        let snapshots = result.into_iter().next().unwrap().unwrap();
        let ids = snapshots
            .iter()
            .map(|snapshot| snapshot.region.get_id())
            .collect::<HashSet<_>>();
        assert_eq!(
            ids,
            (1..=counts.into_iter().sum::<usize>() as u64).collect()
        );
        assert_eq!(observed_active_total.load(Ordering::SeqCst), 0);
        assert_eq!(
            observed_peak_total.load(Ordering::SeqCst),
            capture_concurrency
        );
        for (store, count) in counts.into_iter().enumerate() {
            assert_eq!(
                observed_calls[store].load(Ordering::SeqCst),
                count.div_ceil(ONLINE_SNAPSHOT_BATCH_MAX_REGIONS)
            );
            assert_eq!(observed_peak[store].load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn test_capture_store_guard_failure_does_not_block_later_healthy_batch() {
        use std::convert::Infallible;

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };
        use test_pd_client::TestPdClient;

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed_requests = requests.clone();
        let service = make_service_fn(move |_| {
            let requests = requests.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let requests = requests.clone();
                    async move {
                        if request.uri().path().ends_with("/prepare") {
                            return Ok::<_, Infallible>(Response::new(Body::empty()));
                        }
                        let body = hyper::body::to_bytes(request.into_body()).await.unwrap();
                        let request: OnlineSnapshotBatchRequest =
                            serde_json::from_slice(&body).unwrap();
                        let mut data = Vec::new();
                        for region in request.regions {
                            requests.lock().unwrap().push(region.shard_id);
                            data.extend(frame(
                                region.shard_id,
                                200,
                                &snapshot_response(region.shard_id),
                                true,
                            ));
                        }
                        Ok(Response::builder()
                            .header(
                                http::header::CONTENT_TYPE,
                                ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE,
                            )
                            .body(Body::from(data))
                            .unwrap())
                    }
                }))
            }
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(Server::from_tcp(listener).unwrap().serve(service));
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let mut store = kvproto::metapb::Store::default();
        store.set_id(1);
        store.set_address(address.to_string());
        store.set_status_address(address.to_string());
        pd.put_store(store).unwrap();
        let security = pd.get_security_mgr();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            pd_client: pd,
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_secs(5)).unwrap(),
            buffer: CaptureBuffer::new(dir.path().to_path_buf(), 0).unwrap(),
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
        };

        // The first batch mixes an expired source with a healthy one. Only the
        // healthy source appears in the second batch.
        let last_id = ONLINE_SNAPSHOT_BATCH_MAX_REGIONS as u64 + 1;
        let regions = (1..=last_id)
            .map(|id| {
                let mut region = pending(id);
                region.source = if id == last_id { 1 } else { id as usize % 2 };
                region.leader.set_store_id(1);
                region
            })
            .collect();
        let guards = [
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() - Duration::from_secs(1),
            ),
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() + Duration::from_secs(60),
            ),
        ];
        let (captured, holes, error) = context
            .capture_store(regions, &guards, &store_barrier([1]), true)
            .await;
        server.abort();
        assert!(error.unwrap().to_string().contains("lease expired"));
        assert_eq!(holes.len(), ONLINE_SNAPSHOT_BATCH_MAX_REGIONS);
        assert!(holes.iter().any(|hole| hole.source == 1));
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, 1);
        assert_eq!(captured[0].1.region.get_id(), last_id);
        assert_eq!(*observed_requests.lock().unwrap(), vec![last_id]);
    }

    #[tokio::test]
    async fn test_failed_store_prepare_defers_later_batch_when_guard_expires() {
        use std::sync::atomic::AtomicUsize;

        struct FailingPreparePd {
            guard: RestoreScheduleGuardState,
            lookups: AtomicUsize,
        }
        impl GetSecurityManager for FailingPreparePd {}
        impl PdClient for FailingPreparePd {
            fn get_store_async(&self, _: u64) -> pd_client::PdFuture<kvproto::metapb::Store> {
                self.lookups.fetch_add(1, Ordering::SeqCst);
                // Expire the lease in the same poll that fails Store preparation.
                self.guard.expire_for_test();
                Box::pin(async { Err(pd_client::Error::ChannelDrop) })
            }
        }

        let guards = [0, 1].map(|_| {
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() + Duration::from_secs(60),
            )
        });
        let pd = Arc::new(FailingPreparePd {
            guard: guards[0].clone(),
            lookups: AtomicUsize::new(0),
        });
        let security = pd.get_security_mgr();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            pd_client: pd.clone(),
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_secs(5)).unwrap(),
            buffer: CaptureBuffer::new(dir.path().to_path_buf(), 0).unwrap(),
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
        };
        // Only the first batch contains the source whose guard expires.
        let last_id = ONLINE_SNAPSHOT_BATCH_MAX_REGIONS as u64 + 1;
        let regions = (1..=last_id)
            .map(|id| {
                let mut region = pending(id);
                region.source = usize::from(id != 1);
                region.leader.set_store_id(1);
                region
            })
            .collect();
        let (captured, holes, error) = context
            .capture_store(regions, &guards, &store_barrier([1]), true)
            .await;
        assert_eq!(pd.lookups.load(Ordering::SeqCst), 1);
        assert!(matches!(
            error,
            Some(Error::PdError(pd_client::Error::ChannelDrop))
        ));
        assert!(captured.is_empty());
        assert_eq!(holes.len(), last_id as usize);
    }

    #[tokio::test]
    async fn test_capture_reprepares_store_and_preserves_successes_across_discovery_failures() {
        use std::{convert::Infallible, sync::atomic::AtomicUsize};

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };
        struct RecoveringPd {
            stores: [kvproto::metapb::Store; 2],
            regions: Vec<Region>,
            scans: AtomicUsize,
            old_store_lookups: AtomicUsize,
        }
        impl GetSecurityManager for RecoveringPd {}
        impl PdClient for RecoveringPd {
            fn get_store_async(&self, id: u64) -> pd_client::PdFuture<kvproto::metapb::Store> {
                if id == 1 {
                    self.old_store_lookups.fetch_add(1, Ordering::SeqCst);
                }
                let store = self.stores[(id - 1) as usize].clone();
                Box::pin(async move { Ok(store) })
            }
            fn scan_regions(
                &self,
                start: Vec<u8>,
                end: Vec<u8>,
                _: usize,
            ) -> pd_client::PdFuture<Vec<pdpb::Region>> {
                let scan = self.scans.fetch_add(1, Ordering::SeqCst);
                let regions = self
                    .regions
                    .iter()
                    .filter(|region| {
                        region.get_start_key() < end.as_slice()
                            && region.get_end_key() > start.as_slice()
                    })
                    .map(|source| {
                        let mut region = pdpb::Region::default();
                        region.set_region(source.clone());
                        if scan > 0 {
                            // PD still reports the unavailable leader on the first
                            // successful rescan, then reports the replacement.
                            let store_id = if scan == 2 { 1 } else { 2 };
                            let mut leader = Peer::default();
                            leader.set_id(store_id);
                            leader.set_store_id(store_id);
                            region.set_leader(leader);
                        }
                        region
                    })
                    .collect();
                Box::pin(async move {
                    if scan == 1 {
                        Err(pd_client::Error::ChannelDrop)
                    } else {
                        Ok(regions)
                    }
                })
            }
        }
        struct StoreState {
            prepared: bool,
            prepares: [usize; 2],
            calls: HashMap<u64, usize>,
        }
        let state = Arc::new(Mutex::new(StoreState {
            prepared: true,
            prepares: [0; 2],
            calls: HashMap::new(),
        }));
        let observed_state = state.clone();
        let bind = || {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            listener
        };
        let old_listener = bind();
        let old_address = old_listener.local_addr().unwrap();
        let service = make_service_fn(move |conn: &hyper::server::conn::AddrStream| {
            let store_index = usize::from(conn.local_addr() != old_address);
            let state = state.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let state = state.clone();
                    async move {
                        if request.uri().path().ends_with("/prepare") {
                            assert!(request.uri().query().unwrap().contains("branch_ts=100"));
                            let mut state = state.lock().unwrap();
                            state.prepares[store_index] += 1;
                            // The old Store times out. The new Store recovers on its
                            // third prepare request within the same PD routing round.
                            if store_index == 0 || state.prepares[store_index] <= 2 {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(Body::empty())
                                        .unwrap(),
                                );
                            }
                            state.prepared = true;
                            return Ok::<_, Infallible>(Response::new(Body::empty()));
                        }
                        let body = hyper::body::to_bytes(request.into_body()).await.unwrap();
                        let mut request: OnlineSnapshotBatchRequest =
                            serde_json::from_slice(&body).unwrap();
                        assert_eq!(request.branch_ts, 100);
                        request.regions.sort_by_key(|region| region.shard_id);
                        let mut data = Vec::new();
                        let mut state = state.lock().unwrap();
                        for region in request.regions {
                            *state.calls.entry(region.shard_id).or_default() += 1;
                            if !state.prepared {
                                data.extend(frame(region.shard_id, 412, b"not prepared", true));
                            } else {
                                data.extend(frame(
                                    region.shard_id,
                                    200,
                                    &snapshot_response(region.shard_id),
                                    true,
                                ));
                                if region.shard_id == 1 {
                                    // Simulate a restart after one completed capture:
                                    // the commit barrier survives, but the gate is lost.
                                    assert_eq!(state.prepares, [0, 0]);
                                    state.prepared = false;
                                }
                            }
                        }
                        Ok(Response::builder()
                            .header(
                                http::header::CONTENT_TYPE,
                                ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE,
                            )
                            .body(Body::from(data))
                            .unwrap())
                    }
                }))
            }
        });
        let new_listener = bind();
        let new_address = new_listener.local_addr().unwrap();
        let old_server = tokio::spawn(
            Server::from_tcp(old_listener)
                .unwrap()
                .serve(service.clone()),
        );
        let new_server = tokio::spawn(Server::from_tcp(new_listener).unwrap().serve(service));
        // Pending Regions span multiple batches, which must share one prepare.
        let last_id = ONLINE_SNAPSHOT_BATCH_MAX_REGIONS as u64 + 2;
        let pd = Arc::new(RecoveringPd {
            stores: [(1, old_address), (2, new_address)].map(|(id, address)| {
                let mut store = kvproto::metapb::Store::default();
                store.set_id(id);
                store.set_status_address(address.to_string());
                store
            }),
            regions: (1..=last_id).map(|id| pending(id).region).collect(),
            scans: AtomicUsize::new(0),
            old_store_lookups: AtomicUsize::new(0),
        });
        let security = pd.get_security_mgr();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
            pd_client: pd.clone(),
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(1),
            deadline: RestoreDeadline::after(Duration::from_secs(5)).unwrap(),
            buffer: CaptureBuffer::new(dir.path().to_path_buf(), 1024).unwrap(),
        };
        let regions = (1..=last_id)
            .map(|id| {
                let mut region = pending(id);
                region.leader.set_store_id(1);
                region
            })
            .collect::<Vec<_>>();
        let baseline = regions
            .iter()
            .map(|region| SourceRegionVersion::from(&region.region))
            .collect::<Vec<_>>();
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            Instant::now() + Duration::from_secs(60),
        );
        let result = context
            .capture_regions(
                regions,
                &[&baseline],
                1,
                5,
                &[guard],
                &store_barrier([1, 2]),
            )
            .await;
        old_server.abort();
        new_server.abort();
        assert_eq!(
            result.into_iter().next().unwrap().unwrap().len(),
            last_id as usize
        );
        assert_eq!(pd.scans.load(Ordering::SeqCst), 4);
        // Two initial capture batches, then one failed preparation for both retry
        // batches.
        assert_eq!(pd.old_store_lookups.load(Ordering::SeqCst), 3);
        let state = observed_state.lock().unwrap();
        assert!(state.prepares[0] > 0);
        assert_eq!(state.prepares[1], 3);
        assert_eq!(
            state.calls,
            (1..=last_id)
                .map(|id| (id, if id == 1 { 1 } else { 2 }))
                .collect()
        );
    }

    #[test]
    fn test_initial_pack_scan_stops_at_attempt_deadline() {
        check_pack_preparation_scan(true);
    }

    #[test]
    fn test_pack_preparation_scans_once_without_operators() {
        check_pack_preparation_scan(false);
    }

    fn check_pack_preparation_scan(stalled: bool) {
        use std::sync::atomic::AtomicUsize;

        use test_pd_client::{TestPdClient, TestPdControlServer};
        struct PreparationPd {
            scans: AtomicUsize,
            stalled: bool,
        }
        impl GetSecurityManager for PreparationPd {}
        impl PdClient for PreparationPd {
            fn load_keyspace(&self, name: String) -> pd_client::Result<KeyspaceMeta> {
                let mut meta = KeyspaceMeta::default();
                meta.set_id(1);
                meta.set_name(name);
                meta.set_state(kvproto::keyspacepb::KeyspaceState::Enabled);
                Ok(meta)
            }
            fn get_region_async<'k>(
                &'k self,
                key: &'k [u8],
            ) -> futures::future::BoxFuture<'k, pd_client::Result<Region>> {
                let mut region = Region::default();
                region.set_start_key(key.to_vec());
                Box::pin(async { Ok(region) })
            }
            fn scan_regions(
                &self,
                _: Vec<u8>,
                _: Vec<u8>,
                _: usize,
            ) -> pd_client::PdFuture<Vec<pdpb::Region>> {
                self.scans.fetch_add(1, Ordering::SeqCst);
                if self.stalled {
                    return Box::pin(futures::future::pending());
                }
                let (start, end) = api_version::ApiV2::get_keyspace_range_by_id(1);
                let mut region = Region::default();
                region.set_id(7);
                region.mut_region_epoch().set_version(3);
                region.set_start_key(Key::from_raw(&start).into_encoded());
                region.set_end_key(Key::from_raw(&end).into_encoded());
                let mut scanned = pdpb::Region::default();
                scanned.set_region(region);
                scanned.mut_leader().set_id(8);
                scanned.mut_leader().set_store_id(1);
                Box::pin(async move { Ok(vec![scanned]) })
            }
        }
        let runtime = Arc::new(tokio::runtime::Runtime::new().unwrap());
        let control =
            TestPdControlServer::start(&runtime, Arc::new(TestPdClient::new(1, false)), |_| None);
        let pd = Arc::new(PreparationPd {
            scans: AtomicUsize::new(0),
            stalled,
        });
        let pd_control = pd_client::pd_control::PdControl::new(
            pd_client::Config::new(vec![control.endpoint().to_owned()]),
            pd.get_security_mgr(),
        )
        .unwrap();
        let result = super::super::prepare_online_pack_sources(
            &["ks1".to_owned()],
            pd.clone(),
            pd_control,
            runtime,
            &RestoreConfig::default_for_test(),
            RestoreDeadline::after(if stalled {
                Duration::from_millis(500)
            } else {
                Duration::from_secs(5)
            })
            .unwrap(),
        );
        assert_eq!(pd.scans.load(Ordering::SeqCst), 1);
        let source = result.into_iter().next().unwrap();
        if stalled {
            let error = source.err().unwrap().to_string();
            assert!(error.contains("attempt deadline"), "{error}");
        } else {
            let source = source.unwrap();
            assert_eq!(source.regions.len(), 1);
            assert_eq!(source.regions[0].0.get_id(), 7);
            assert_eq!(source.initial_versions[0].id, 7);
            assert_eq!(source.initial_versions[0].version, 3);
        }
    }

    fn topology(count: usize) -> Vec<Region> {
        (0..count)
            .map(|index| {
                let mut region = Region::default();
                region.set_id(index as u64 + 1);
                region.mut_region_epoch().set_version(3);
                region.set_start_key(Key::from_raw(&(index as u32).to_be_bytes()).into_encoded());
                region.set_end_key(Key::from_raw(&(index as u32 + 1).to_be_bytes()).into_encoded());
                region
            })
            .collect()
    }

    fn topology_baseline(regions: &[Region]) -> Vec<SourceRegionVersion> {
        regions.iter().map(SourceRegionVersion::from).collect()
    }

    fn topology_holes(regions: &[Region], indexes: &[usize]) -> Vec<PendingCapture> {
        indexes
            .iter()
            .map(|&index| PendingCapture {
                source: 0,
                region: regions[index].clone(),
                leader: Peer::default(),
            })
            .collect()
    }

    struct ScanPd {
        regions: Vec<pdpb::Region>,
        calls: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    }

    impl PdClient for ScanPd {
        fn scan_regions(
            &self,
            start: Vec<u8>,
            end: Vec<u8>,
            limit: usize,
        ) -> pd_client::PdFuture<Vec<pdpb::Region>> {
            let regions = self
                .regions
                .iter()
                .filter(|region| {
                    region.get_region().get_end_key() > start.as_slice()
                        && region.get_region().get_start_key() < end.as_slice()
                })
                .take(limit)
                .cloned()
                .collect();
            self.calls.lock().unwrap().push((start, end));
            Box::pin(async move { Ok(regions) })
        }
    }

    impl GetSecurityManager for ScanPd {}

    #[tokio::test]
    async fn test_retry_scan_stops_at_attempt_deadline() {
        struct StalledPd;
        impl GetSecurityManager for StalledPd {}
        impl PdClient for StalledPd {
            fn scan_regions(
                &self,
                _: Vec<u8>,
                _: Vec<u8>,
                _: usize,
            ) -> pd_client::PdFuture<Vec<pdpb::Region>> {
                Box::pin(futures::future::pending())
            }
        }
        let regions = topology(8);
        let baseline = topology_baseline(&regions);
        let holes = topology_holes(&regions, &[1, 3]);
        let security = SecurityManager::default();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let spool_dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
            pd_client: Arc::new(StalledPd),
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_millis(20)).unwrap(),
            buffer: CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap(),
        };
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            Instant::now() + Duration::from_secs(60),
        );
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            context.rediscover_holes(holes, &baseline, &guard),
        )
        .await
        .unwrap();
        let error = result.err().unwrap().to_string();
        assert!(error.contains("attempt deadline"), "{error}");
    }

    async fn discover_for_test(
        baseline: &[SourceRegionVersion],
        holes: Vec<PendingCapture>,
        observed: Vec<Region>,
        leaderless: &[u64],
    ) -> (Result<HoleDiscovery>, Arc<ScanPd>) {
        let pd = Arc::new(ScanPd {
            regions: observed
                .into_iter()
                .map(|region| {
                    let mut observed = pdpb::Region::default();
                    let mut leader = Peer::default();
                    if !leaderless.contains(&region.get_id()) {
                        leader.set_store_id(1);
                    }
                    leader.set_id(region.get_id());
                    observed.set_region(region);
                    observed.set_leader(leader);
                    observed
                })
                .collect(),
            calls: Mutex::new(Vec::new()),
        });
        let security = SecurityManager::default();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let spool_dir = tempfile::tempdir().unwrap();
        let context = CaptureContext {
            discovery_limit: Semaphore::new(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY),
            pd_client: pd.clone(),
            security_manager: &security,
            client: &client,
            branch_ts: 100,
            timeout: Duration::from_secs(5),
            deadline: RestoreDeadline::after(Duration::from_secs(10)).unwrap(),
            buffer: CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap(),
        };
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            Instant::now() + Duration::from_secs(60),
        );
        let result = context.rediscover_holes(holes, baseline, &guard).await;
        (result, pd)
    }

    #[tokio::test]
    async fn test_retry_scans_keep_sparse_holes_and_merge_local_clusters() {
        let regions = topology(2048);
        let baseline = topology_baseline(&regions);
        for (indexes, expected_calls) in [
            (vec![10], 1),
            (vec![10, 600, 1200], 3),
            (vec![10, 12, 1010, 1012], 2),
        ] {
            let holes = topology_holes(&regions, &indexes);
            let plan = RetryScanPlan::new(holes, &baseline).unwrap();
            assert_eq!(plan.scans.len(), expected_calls);
            assert!(plan.scans.iter().all(|scan| !scan.whole_keyspace));
            let (result, pd) = discover_for_test(&baseline, plan.holes, regions.clone(), &[]).await;
            let found = result.unwrap().ready;
            assert_eq!(found.len(), indexes.len());
            assert_eq!(pd.calls.lock().unwrap().len(), expected_calls);
            assert_eq!(
                found
                    .iter()
                    .map(|hole| hole.region.get_id())
                    .collect::<HashSet<_>>(),
                indexes.iter().map(|&index| index as u64 + 1).collect()
            );
        }
    }

    #[tokio::test]
    async fn test_retry_discovery_preserves_routes_when_leaders_alternate() {
        // Exercise both a coalesced scan and separate scans for sparse holes.
        for (count, indexes, scan_count) in [(8, [1, 3], 1), (2048, [10, 1200], 2)] {
            let regions = topology(count);
            let baseline = topology_baseline(&regions);
            let [a, b] = indexes.map(|index| regions[index].get_id());
            let (first, pd) = discover_for_test(
                &baseline,
                topology_holes(&regions, &indexes),
                regions.clone(),
                &[a],
            )
            .await;
            let first = first.unwrap();
            assert_eq!(pd.calls.lock().unwrap().len(), scan_count);
            assert_eq!(first.ready.len(), 1);
            assert_eq!(first.ready[0].region.get_id(), b);
            assert_eq!(first.deferred.len(), 1);
            assert_eq!(first.deferred[0].region.get_id(), a);
            assert!(
                matches!(first.retry_error, Some(Error::RegionNotFoundOrNoLeader(id)) if id == a)
            );

            // B can be captured now. Only A is rediscovered when leaders change.
            let (second, pd) =
                discover_for_test(&baseline, first.deferred, regions.clone(), &[b]).await;
            let second = second.unwrap();
            assert_eq!(pd.calls.lock().unwrap().len(), 1);
            assert_eq!(second.ready.len(), 1);
            assert_eq!(second.ready[0].region.get_id(), a);
            assert!(second.deferred.is_empty());
            assert!(second.retry_error.is_none());

            // A transient error must not hide a terminal topology violation,
            // whether it is discovered in the same scan or a different scan.
            let mut restored = regions.clone();
            restored[indexes[1]].mut_region_epoch().set_version(4);
            let (result, _) = discover_for_test(
                &baseline,
                topology_holes(&regions, &indexes),
                restored,
                &[a],
            )
            .await;
            let error = result.err().unwrap().to_string();
            assert!(error.contains("RestoreShard or a merge"), "{error}");
        }
    }

    #[tokio::test]
    async fn test_retry_scan_uses_paginated_keyspace_cover_for_many_holes() {
        let mut regions = topology(600);
        let baseline = topology_baseline(&regions);
        let indexes = (0..600).step_by(2).collect::<Vec<_>>();
        let holes = topology_holes(&regions, &indexes);
        let plan = RetryScanPlan::new(holes, &baseline).unwrap();
        assert_eq!(plan.scans.len(), 1);
        assert!(plan.scans[0].whole_keyspace);
        // Already captured Regions may have changed since capture. Their
        // metadata is scanned but must neither invalidate nor repeat captures.
        for index in (1..600).step_by(2) {
            regions[index].mut_region_epoch().set_version(9);
        }
        let (result, pd) = discover_for_test(&baseline, plan.holes, regions, &[]).await;
        let found = result.unwrap().ready;
        assert_eq!(found.len(), 300);
        assert!(found.iter().all(|hole| hole.region.get_id() % 2 == 1));
        let calls = pd.calls.lock().unwrap();
        assert_eq!(calls.len(), 600_usize.div_ceil(SCAN_REGION_BATCH_SIZE));
        assert_eq!(calls[0].0, baseline[0].start_key);
        assert_eq!(calls[0].1, baseline[599].end_key);
    }

    #[tokio::test]
    async fn test_coalesced_retry_scan_accepts_split_hole_and_ignores_captured_gaps() {
        let regions = topology(8);
        let baseline = topology_baseline(&regions);
        let holes = topology_holes(&regions, &[1, 3]);
        let mut middle = 1_u32.to_be_bytes().to_vec();
        middle.push(128);
        let middle = Key::from_raw(&middle).into_encoded();
        let mut left = regions[1].clone();
        left.set_id(1000);
        left.set_end_key(middle.clone());
        left.mut_region_epoch().set_version(4);
        let mut right = regions[1].clone();
        right.set_start_key(middle);
        right.mut_region_epoch().set_version(4);
        let mut observed = vec![regions[0].clone(), left, right];
        observed.extend_from_slice(&regions[2..]);
        observed[3].mut_region_epoch().set_version(9);
        let (result, pd) = discover_for_test(&baseline, holes, observed, &[]).await;
        assert_eq!(pd.calls.lock().unwrap().len(), 1);
        assert_eq!(
            result
                .unwrap()
                .ready
                .iter()
                .map(|hole| hole.region.get_id())
                .collect::<HashSet<_>>(),
            HashSet::from([1000, 2, 4])
        );
    }

    #[tokio::test]
    async fn test_coalesced_retry_scan_rejects_merge_or_restore_inside_hole() {
        let regions = topology(8);
        let baseline = topology_baseline(&regions);
        let mut restored = regions.clone();
        restored[3].mut_region_epoch().set_version(4);
        let mut merged = regions.clone();
        merged[3].set_start_key(regions[2].get_start_key().to_vec());
        merged[3].mut_region_epoch().set_version(4);
        merged.remove(2);
        for observed in [restored, merged] {
            let holes = topology_holes(&regions, &[1, 3]);
            let (result, _) = discover_for_test(&baseline, holes, observed, &[]).await;
            let error = result.err().unwrap().to_string();
            assert!(error.contains("RestoreShard or a merge"), "{error}");
        }
    }

    #[test]
    fn test_retry_scan_plan_sorts_holes_within_keyspace() {
        let regions = topology(8);
        let baseline = topology_baseline(&regions);
        let mut holes = topology_holes(&regions, &[3, 1]);
        for hole in &mut holes {
            hole.source = 7;
        }
        let plan = RetryScanPlan::new(holes, &baseline).unwrap();
        assert_eq!(plan.scans.len(), 1);
        assert_eq!(plan.scans[0].holes, 0..2);
        assert!(plan.holes.iter().all(|hole| hole.source == 7));
        assert_eq!(
            plan.holes
                .iter()
                .map(|hole| hole.region.get_id())
                .collect::<Vec<_>>(),
            vec![2, 4]
        );
    }
    use crate::common::RawRegion;

    fn pending(id: u64) -> PendingCapture {
        let mut region = Region::default();
        region.set_id(id);
        region.mut_region_epoch().set_version(3);
        region.set_start_key(Key::from_raw(&[id as u8]).into_encoded());
        region.set_end_key(Key::from_raw(&[id as u8 + 1]).into_encoded());
        PendingCapture {
            source: 0,
            region,
            leader: Peer::default(),
        }
    }

    fn snapshot_response(id: u64) -> Vec<u8> {
        let region = pending(id).region;
        let raw = RawRegion::from(region);
        let mut change_set = ChangeSet::default();
        change_set.set_shard_id(id);
        change_set.set_shard_ver(3);
        change_set.mut_snapshot().set_outer_start(raw.raw_start);
        change_set.mut_snapshot().set_outer_end(raw.raw_end);
        let mut response = DelegateResponse::default();
        response.set_snapshot(change_set.write_to_bytes().unwrap());
        response.set_mem_table_data(
            ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION
                .to_le_bytes()
                .to_vec(),
        );
        response.write_to_bytes().unwrap()
    }

    fn frame(id: u64, status: u32, payload: &[u8], complete: bool) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.put_u64_le(id);
        bytes.put_u32_le(status);
        bytes.put_u32_le(payload.len() as u32);
        bytes.extend_from_slice(payload);
        if complete && !payload.is_empty() {
            bytes.extend_from_slice(&frame(id, status, &[], false));
        }
        bytes
    }

    #[tokio::test]
    async fn test_capture_spills_only_payloads_exceeding_shared_memory_budget() {
        let spool_dir = tempfile::tempdir().unwrap();
        let buffer = CaptureBuffer::new(spool_dir.path().to_path_buf(), 16).unwrap();
        // Both Regions fit individually; their combined allocation does not.
        let data = vec![1; 12];
        let first = buffer
            .persist(
                1,
                data,
                buffer.receive_permit.clone().acquire_owned().await.unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(first, OnlinePackMemTableData::Memory(_)));
        assert_eq!(std::fs::read_dir(spool_dir.path()).unwrap().count(), 0);
        let second = buffer
            .persist(
                2,
                vec![2; 12],
                buffer.receive_permit.clone().acquire_owned().await.unwrap(),
            )
            .await
            .unwrap();
        let OnlinePackMemTableData::File(path) = second else {
            panic!("combined captures must not exceed the memory budget");
        };
        assert_eq!(path.read().unwrap(), vec![2; 12]);
        assert_eq!(buffer.retained_bytes.load(Ordering::Relaxed), 12);
        assert_eq!(
            buffer.receive_permit.available_permits(),
            CAPTURE_RECEIVE_CONCURRENCY
        );
    }

    #[tokio::test]
    async fn test_discard_unhealthy_source_removes_only_its_spill_files() {
        let spool_dir = tempfile::tempdir().unwrap();
        let buffer = CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap();
        let mut snapshots = Vec::new();
        let mut paths = Vec::new();
        for id in 1..=2 {
            let mem_table_data = buffer
                .persist(
                    id,
                    vec![id as u8; 12],
                    buffer.receive_permit.clone().acquire_owned().await.unwrap(),
                )
                .await
                .unwrap();
            let OnlinePackMemTableData::File(path) = &mem_table_data else {
                panic!("zero budget must spill the capture");
            };
            paths.push(path.path().to_path_buf());
            let capture = pending(id);
            snapshots.push(vec![OnlineSnapshotShard {
                region: capture.region,
                leader: capture.leader,
                change_set: Default::default(),
                mem_table_data,
            }]);
        }
        assert!(paths.iter().all(|path| path.exists()));
        let guards = [
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() - Duration::from_secs(1),
            ),
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() + Duration::from_secs(60),
            ),
        ];
        let mut failures = [None, None];
        discard_unhealthy_sources(&buffer, &guards, &mut snapshots, &mut failures);
        assert!(failures[0].is_some());
        assert!(snapshots[0].is_empty());
        assert!(!paths[0].exists());
        assert!(failures[1].is_none());
        assert_eq!(snapshots[1].len(), 1);
        assert!(paths[1].exists());

        // Dropping the remaining capture also reclaims its file before job cleanup.
        snapshots[1].clear();
        assert!(!paths[1].exists());
        assert_eq!(std::fs::read_dir(spool_dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn test_discard_unhealthy_source_reuses_memory_budget() {
        let dir = tempfile::tempdir().unwrap();
        let buffer = CaptureBuffer::new(dir.path().to_path_buf(), 24).unwrap();
        let mut snapshots = vec![Vec::new(), Vec::new()];
        // Fill memory with both sources, then spill another capture for the
        // source that will fail. Allocation capacities exceed payload lengths.
        for (id, source, capacity) in [(1, 0, 16), (2, 1, 8), (3, 0, 4)] {
            let mut data = Vec::with_capacity(capacity);
            data.push(id as u8);
            let mem_table_data = buffer
                .persist(
                    id,
                    data,
                    buffer.receive_permit.clone().acquire_owned().await.unwrap(),
                )
                .await
                .unwrap();
            let capture = pending(id);
            snapshots[source].push(OnlineSnapshotShard {
                region: capture.region,
                leader: capture.leader,
                change_set: Default::default(),
                mem_table_data,
            });
        }
        let OnlinePackMemTableData::File(path) = &snapshots[0][1].mem_table_data else {
            panic!("the capture after filling memory must spill");
        };
        let path = path.path().to_path_buf();
        let guards = [
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() - Duration::from_secs(1),
            ),
            RestoreScheduleGuardState::with_valid_until_for_test(
                Instant::now() + Duration::from_secs(60),
            ),
        ];
        let mut failures = [None, None];
        discard_unhealthy_sources(&buffer, &guards, &mut snapshots, &mut failures);
        assert!(snapshots[0].is_empty());
        assert!(failures[0].is_some());
        assert_eq!(snapshots[1].len(), 1);
        assert!(failures[1].is_none());
        assert!(!path.exists());
        assert_eq!(buffer.retained_bytes.load(Ordering::Relaxed), 8);

        // The healthy source can use the failed source's allowance on retry.
        let retry = buffer
            .persist(
                4,
                vec![4; 16],
                buffer.receive_permit.clone().acquire_owned().await.unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(retry, OnlinePackMemTableData::Memory(_)));
        assert_eq!(buffer.retained_bytes.load(Ordering::Relaxed), 24);
    }

    #[tokio::test]
    async fn test_slow_store_does_not_block_healthy_store_capture() {
        let dir = tempfile::tempdir().unwrap();
        let buffer = CaptureBuffer::new(dir.path().to_path_buf(), 1024).unwrap();
        let header = frame(1, 200, b"x", false);
        let slow_body = Body::wrap_stream(
            stream::once(async move {
                Ok::<_, std::io::Error>(Bytes::copy_from_slice(
                    &header[..ONLINE_SNAPSHOT_BATCH_HEADER_BYTES],
                ))
            })
            .chain(stream::pending()),
        );
        let mut slow_holes = HashMap::from([(1, pending(1))]);
        let mut slow_captured = Vec::new();
        let deadline = RestoreDeadline::after(Duration::from_secs(5)).unwrap();
        let mut slow = Box::pin(receive_snapshots(
            slow_body,
            &mut slow_holes,
            &mut slow_captured,
            &buffer,
            Duration::from_secs(1),
            deadline,
        ));
        tokio::time::timeout(Duration::from_millis(20), &mut slow)
            .await
            .expect_err("slow Store must still be waiting for payload bytes");
        assert_eq!(
            buffer.receive_permit.available_permits(),
            CAPTURE_RECEIVE_CONCURRENCY - 1
        );
        let mut healthy_holes = HashMap::from([(2, pending(2))]);
        let mut healthy_captured = Vec::new();
        tokio::time::timeout(
            Duration::from_millis(200),
            receive_snapshots(
                Body::from(frame(2, 200, &snapshot_response(2), true)),
                &mut healthy_holes,
                &mut healthy_captured,
                &buffer,
                Duration::from_secs(1),
                deadline,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(healthy_holes.is_empty());
        assert_eq!(healthy_captured.len(), 1);
        // The stalled Store still owns its slot; it was not needed by the
        // healthy Store and cancellation releases it normally.
        assert_eq!(
            buffer.receive_permit.available_permits(),
            CAPTURE_RECEIVE_CONCURRENCY - 1
        );
        drop(slow);
        assert_eq!(
            buffer.receive_permit.available_permits(),
            CAPTURE_RECEIVE_CONCURRENCY
        );
    }

    #[tokio::test]
    async fn test_receive_admission_wait_does_not_consume_store_io_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let buffer = CaptureBuffer::new(dir.path().to_path_buf(), 1024).unwrap();
        let permit = buffer
            .receive_permit
            .clone()
            .acquire_many_owned(CAPTURE_RECEIVE_CONCURRENCY as u32)
            .await
            .unwrap();
        let mut holes = HashMap::from([(1, pending(1))]);
        let mut captured = Vec::new();
        {
            let mut receive = Box::pin(receive_snapshots(
                Body::from(frame(1, 200, &snapshot_response(1), true)),
                &mut holes,
                &mut captured,
                &buffer,
                Duration::from_millis(40),
                RestoreDeadline::after(Duration::from_secs(2)).unwrap(),
            ));
            tokio::time::timeout(Duration::from_millis(120), &mut receive)
                .await
                .expect_err("admission must wait beyond the Store's I/O timeout");
            drop(permit);
            receive.await.unwrap();
        }
        assert!(holes.is_empty());
        assert_eq!(captured.len(), 1);
    }

    #[tokio::test]
    async fn test_capture_spools_payload_before_releasing_receive_admission() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let spool_dir = tempfile::tempdir().unwrap();
        let spool = CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap();
        let permit = spool
            .receive_permit
            .clone()
            .acquire_many_owned(CAPTURE_RECEIVE_CONCURRENCY as u32)
            .await
            .unwrap();
        let bytes = frame(1, 200, &snapshot_response(1), true);
        let chunks = Arc::new(AtomicUsize::new(0));
        let observed_chunks = chunks.clone();
        let body = Body::wrap_stream(
            stream::iter([
                Ok::<_, std::io::Error>(Bytes::copy_from_slice(
                    &bytes[..ONLINE_SNAPSHOT_BATCH_HEADER_BYTES],
                )),
                Ok(Bytes::copy_from_slice(
                    &bytes[ONLINE_SNAPSHOT_BATCH_HEADER_BYTES..],
                )),
            ])
            .inspect(move |_| {
                observed_chunks.fetch_add(1, Ordering::SeqCst);
            }),
        );
        let mut holes = HashMap::from([(1, pending(1))]);
        let mut captured = Vec::new();
        {
            let receive = receive_snapshots(
                body,
                &mut holes,
                &mut captured,
                &spool,
                Duration::from_secs(5),
                RestoreDeadline::after(Duration::from_secs(10)).unwrap(),
            );
            tokio::pin!(receive);
            tokio::time::timeout(Duration::from_millis(20), &mut receive)
                .await
                .expect_err("receive must wait for payload memory admission");
            // Only the header is read while another Region owns the payload slot.
            assert_eq!(chunks.load(Ordering::SeqCst), 1);
            drop(permit);
            receive.await.unwrap();
        }
        assert!(holes.is_empty());
        assert_eq!(captured.len(), 1);
        assert_eq!(
            match captured.pop().unwrap().1.mem_table_data {
                OnlinePackMemTableData::File(path) => path.read().unwrap(),
                OnlinePackMemTableData::Memory(_) => panic!("zero budget must spill the capture"),
            },
            ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION.to_le_bytes()
        );
        assert_eq!(
            spool.receive_permit.available_permits(),
            CAPTURE_RECEIVE_CONCURRENCY
        );
    }

    #[tokio::test]
    async fn test_capture_batch_keeps_completed_regions_after_partial_failure() {
        let spool_dir = tempfile::tempdir().unwrap();
        let spool = CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap();
        let mut holes = (1..=3).map(|id| (id, pending(id))).collect();
        let mut captured = Vec::new();
        let bytes = [
            frame(1, 503, b"unavailable", true),
            frame(2, 200, &snapshot_response(2), true),
            // A complete protobuf without its completion marker is a hole.
            frame(3, 200, &snapshot_response(3), false),
        ]
        .concat();
        // Arbitrary HTTP chunk boundaries, including within frame headers.
        let body = Body::wrap_stream(stream::iter(
            bytes
                .into_iter()
                .map(|byte| Ok::<_, std::io::Error>(Bytes::from(vec![byte]))),
        ));
        assert!(
            receive_snapshots(
                body,
                &mut holes,
                &mut captured,
                &spool,
                Duration::from_secs(5),
                RestoreDeadline::after(Duration::from_secs(10)).unwrap()
            )
            .await
            .is_err()
        );
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].1.region.get_id(), 2);
        assert_eq!(
            holes.keys().copied().collect::<HashSet<_>>(),
            HashSet::from([1, 3])
        );

        let retry = [
            frame(1, 200, &snapshot_response(1), true),
            frame(3, 200, &snapshot_response(3), true),
        ]
        .concat();
        receive_snapshots(
            Body::from(retry),
            &mut holes,
            &mut captured,
            &spool,
            Duration::from_secs(5),
            RestoreDeadline::after(Duration::from_secs(10)).unwrap(),
        )
        .await
        .unwrap();
        assert!(holes.is_empty());
        assert_eq!(
            captured
                .iter()
                .map(|(_, snapshot)| snapshot.region.get_id())
                .collect::<HashSet<_>>(),
            HashSet::from([1, 2, 3])
        );
    }

    #[tokio::test]
    async fn test_capture_region_error_preserves_other_keyspace_in_same_stream() {
        let spool_dir = tempfile::tempdir().unwrap();
        let spool = CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap();
        let mut second = pending(2);
        second.source = 1;
        let mut holes = HashMap::from([(1, pending(1)), (2, second)]);
        let mut captured = Vec::new();
        let mut error = DelegateResponse::default();
        error.set_other_error("source restored".into());
        let body = [
            frame(1, 200, &error.write_to_bytes().unwrap(), true),
            frame(2, 200, &snapshot_response(2), true),
        ]
        .concat();
        assert!(
            receive_snapshots(
                Body::from(body),
                &mut holes,
                &mut captured,
                &spool,
                Duration::from_secs(5),
                RestoreDeadline::after(Duration::from_secs(10)).unwrap(),
            )
            .await
            .is_err()
        );
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, 1);
        assert_eq!(captured[0].1.region.get_id(), 2);
        assert_eq!(holes.keys().copied().collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn test_capture_batch_rejects_unrequested_interleaved_and_oversized_frames() {
        let spool_dir = tempfile::tempdir().unwrap();
        let spool = CaptureBuffer::new(spool_dir.path().to_path_buf(), 0).unwrap();
        let mut oversized = frame(1, 200, &[], false);
        oversized[12..16]
            .copy_from_slice(&((ONLINE_SNAPSHOT_BATCH_MAX_REGION_BYTES + 1) as u32).to_le_bytes());
        for bytes in [
            frame(9, 200, &[], false),
            [frame(1, 200, b"partial", false), frame(2, 200, &[], false)].concat(),
            oversized,
            frame(1, 200, b"invalid protobuf", true),
        ] {
            let mut holes = (1..=2).map(|id| (id, pending(id))).collect();
            let mut captured = Vec::new();
            assert!(
                receive_snapshots(
                    Body::from(bytes),
                    &mut holes,
                    &mut captured,
                    &spool,
                    Duration::from_secs(5),
                    RestoreDeadline::after(Duration::from_secs(10)).unwrap()
                )
                .await
                .is_err()
            );
            assert!(captured.is_empty());
            assert_eq!(holes.len(), 2);
        }
    }
}
