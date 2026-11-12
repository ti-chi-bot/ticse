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

//! DFS GC for ordinary SST objects in one CSE namespace.
//!
//! The loop runs on a dedicated thread of the TiBR worker process when
//! `[dfs-gc] enabled` is set. Every other worker deployment leaves it disabled.
//!
//! GC never deletes an SST outright. It moves the object to the recycle path
//! `<prefix>/gc_deleted/`, where a bucket lifecycle rule expires it later.
//! Until then [`restore_recycled`] can put it back.
//!
//! TODO: The recycle path is a transitional safeguard. Once root collection
//! has been validated in production, delete eligible objects directly under
//! the same eligibility rules.

mod metrics;
mod recycle;
mod state;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{self, DFSConfig, Dfs, FileType, Tagging, try_parse_sst_file_id};
use kvproto::metapb::Store;
use native_br::gc::{RetainedRootCollector, find_lightweight_backup};
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use security::SecurityManager;
use slog_global::{error, info, warn};
use tikv_util::{config::ReadableDuration, sys::thread::StdThreadBuildWrapper};

pub use self::recycle::{RestoreSummary, restore_recycled};
use self::{
    metrics::*,
    recycle::{original_key, recycle_key},
    state::{Object, State},
};
use crate::worker_limiter::WorkerLifecycle;

/// Ready candidates named in each round's log for spot checks. Candidate
/// history is not persisted, so the log is where an audit finds them.
const READY_SAMPLE_SIZE: usize = 20;

/// `[dfs-gc]`: DFS GC switches and round timing. Restart-only.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "kebab-case")]
pub struct DfsGcConfig {
    /// Run DFS GC in this process. Enable it only in the namespace's single
    /// TiBR worker.
    pub enabled: bool,
    /// Minimum delay between the end of one round and the start of the next.
    pub round_interval: ReadableDuration,
    /// How long an object must stay unreferenced before it is moved to the
    /// recycle path.
    pub zero_ref_grace: ReadableDuration,
    /// Objects modified more recently than this are never candidates.
    pub min_object_age: ReadableDuration,
    /// Upper bound of one round, including moves.
    pub round_timeout: ReadableDuration,
    /// Concurrent Store root requests, manifest reads, and moves.
    pub concurrency: usize,
    /// Move eligible objects to the recycle path, which removes them from
    /// their original keys. Otherwise only record candidates.
    pub delete: bool,
}

impl Default for DfsGcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            round_interval: ReadableDuration::hours(1),
            zero_ref_grace: ReadableDuration::hours(72),
            min_object_age: ReadableDuration::hours(1),
            round_timeout: ReadableDuration::minutes(30),
            concurrency: 16,
            delete: false,
        }
    }
}

impl DfsGcConfig {
    /// Checks an enabled configuration together with its DFS namespace. A
    /// disabled configuration is never used and accepts any value.
    pub fn validate(&self, dfs: &DFSConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        // A shared prefix would mix another cluster's objects into this inventory.
        ensure!(
            !dfs.prefix.trim_matches('/').is_empty(),
            "an explicit DFS cluster prefix is required"
        );
        ensure!(self.concurrency > 0, "concurrency must be positive");
        ensure!(
            self.round_interval.0 >= Duration::from_secs(3600),
            "round-interval must be at least one hour"
        );
        ensure!(
            self.zero_ref_grace.0 >= self.round_interval.0
                && self.zero_ref_grace.0 >= Duration::from_secs(3 * 24 * 3600),
            "zero-ref-grace must cover at least three days and one round interval"
        );
        ensure!(
            self.min_object_age.0 >= Duration::from_secs(3600),
            "min-object-age must be at least one hour"
        );
        ensure!(
            !self.round_timeout.0.is_zero() && self.round_timeout.0 < self.zero_ref_grace.0,
            "round-timeout must be positive and shorter than zero-ref-grace"
        );
        Ok(())
    }
}

/// Starts DFS GC on a dedicated thread when `[dfs-gc] enabled` is set. A setup
/// failure only disables GC in this process.
pub(crate) fn spawn(
    config: &crate::Config,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    lifecycle: WorkerLifecycle,
) {
    if !config.dfs_gc.enabled {
        return;
    }
    let gc_config = config.dfs_gc.clone();
    std::thread::Builder::new()
        .name("dfs-gc".into())
        .spawn_wrapper(move || match Worker::open(gc_config, pd, dfs) {
            Ok(mut worker) => worker.run(&lifecycle),
            Err(err) => error!("DFS GC disabled: setup failed"; "error" => ?err),
        })
        .unwrap();
}

struct Worker {
    config: DfsGcConfig,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    bucket: String,
    state: State,
    backups: RetainedRootCollector,
    /// Set once a referenced SST was found only in the recycle path. Root
    /// collection missed a file in use, so no candidate can be trusted: every
    /// later round fails until the worker restarts.
    halted: bool,
}

impl Worker {
    /// Starts with an empty candidate history for this cluster and DFS
    /// namespace.
    fn open(config: DfsGcConfig, pd: Arc<dyn PdClient>, dfs: Arc<dyn Dfs>) -> Result<Self> {
        let cluster_id = pd.get_cluster_id()?;
        let bucket = dfs.get_storage_name();
        ensure!(
            !bucket.is_empty() && !dfs.get_prefix().trim_matches('/').is_empty(),
            "DFS GC requires an explicit bucket and nonempty cluster prefix"
        );
        info!("DFS GC started"; "delete" => config.delete);
        Ok(Self {
            config,
            pd,
            dfs,
            cluster_id,
            bucket,
            state: State::default(),
            backups: RetainedRootCollector::default(),
            halted: false,
        })
    }

    /// Runs serial rounds until the worker stops. The delay starts after each
    /// round, avoiding overlap and catch-up bursts after slow rounds.
    fn run(&mut self, lifecycle: &WorkerLifecycle) {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("dfs-gc-io")
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                error!("DFS GC disabled: build runtime failed"; "error" => ?err);
                return;
            }
        };
        DFS_GC_ENABLED
            .with_label_values(&[if self.config.delete { "true" } else { "false" }])
            .set(1);
        while lifecycle.is_accepting() {
            let timeout = self.config.round_timeout.0;
            // A timed-out round is dropped before it advances history or,
            // after that, part way through its moves; both are safe to retry.
            let result = match runtime.block_on(tokio::time::timeout(timeout, self.round())) {
                Ok(Ok(summary)) => {
                    summary.publish();
                    if summary.delete_errors == 0 {
                        DFS_GC_LAST_SUCCESS_TIMESTAMP.set(Utc::now().timestamp());
                        "success"
                    } else {
                        error!("DFS GC moves failed; candidates retained for the next round";
                            "failed" => summary.delete_errors);
                        "delete_failed"
                    }
                }
                Ok(Err((stage, err))) => {
                    error!("DFS GC round failed"; "stage" => stage.as_str(), "error" => ?err);
                    stage.as_str()
                }
                Err(_) => {
                    error!("DFS GC round timed out"; "timeout" => ?timeout);
                    "timeout"
                }
            };
            DFS_GC_ROUND_COUNTER.with_label_values(&[result]).inc();
            if lifecycle.wait_closed_timeout(self.config.round_interval.0) {
                break;
            }
        }
    }

    /// Runs one round. A failure names the first failed step; candidate
    /// history advances only after every root source and the complete
    /// inventory succeeded.
    async fn round(&mut self) -> std::result::Result<RoundSummary, (Stage, anyhow::Error)> {
        if self.halted {
            return Err((
                Stage::RecycledInUse,
                anyhow!("DFS GC is halted; restart the worker after the investigation"),
            ));
        }
        let started = Utc::now();
        self.check_due(started).map_err(|e| (Stage::NotDue, e))?;
        let mut summary = RoundSummary::default();
        let mut phase = Instant::now();

        let (live, topology) = self
            .collect_live_roots()
            .await
            .map_err(|e| (Stage::StoreRoots, e))?;
        summary.stores = topology.len();
        summary.store_file_ids = live.len();
        observe_phase("store_roots", &mut phase);

        let lightweight = find_lightweight_backup(self.dfs.as_ref())
            .await
            .map_err(|e| (Stage::BackupRoots, e.into()))?;
        if let Some(key) = lightweight {
            return Err((
                Stage::LightweightBackup,
                anyhow!("retained lightweight backup {key} requires WAL-based root collection"),
            ));
        }
        let durable = self
            .backups
            .collect(
                self.dfs.as_ref(),
                self.cluster_id,
                NonZeroUsize::new(self.config.concurrency).unwrap(),
            )
            .await
            .map_err(|e| (Stage::BackupRoots, e.into()))?;
        summary.backup_manifests = self.backups.manifest_count();
        summary.backup_sst_roots = durable.len();
        let durable_keys: HashSet<&str> = durable
            .iter()
            .filter(|root| root.bucket == self.bucket)
            .map(|root| root.key.as_str())
            .collect();
        observe_phase("backup_roots", &mut phase);

        let (absent, recycled_roots) = self
            .list_inventory(started, &live, &durable_keys, &mut summary)
            .await
            .map_err(|e| (Stage::Listing, e))?;
        observe_phase("listing", &mut phase);

        self.check_topology(&topology)
            .await
            .map_err(|e| (Stage::TopologyChanged, e))?;
        let lost = self
            .find_recycled_in_use(&recycled_roots)
            .await
            .map_err(|e| (Stage::Listing, e))?;
        if let Some(key) = lost {
            self.halted = true;
            return Err((
                Stage::RecycledInUse,
                anyhow!(
                    "referenced SST {key} exists only in the recycle path; DFS GC is halted, \
                     restore it and restart the worker"
                ),
            ));
        }
        let ready = self
            .advance_history(started, absent)
            .map_err(|e| (Stage::NotDue, e))?;
        summary.record_candidates(&self.state, &ready, started);
        observe_phase("candidates", &mut phase);

        if self.config.delete {
            self.recycle(&ready, &mut summary).await;
            observe_phase("delete", &mut phase);
        }
        info!("DFS GC round complete"; "summary" => ?summary, "shadow" => !self.config.delete,
            "ready_sample" => ?&ready[..ready.len().min(READY_SAMPLE_SIZE)]);
        Ok(summary)
    }

    fn check_due(&self, now: DateTime<Utc>) -> Result<()> {
        if let Some(last) = self.state.last_completed_at {
            ensure!(
                now - last >= chrono::Duration::from_std(self.config.round_interval.0)?,
                "next GC round is not due yet"
            );
        }
        Ok(())
    }

    /// Returns every Store's file IDs and the PD topology they came from.
    async fn collect_live_roots(&self) -> Result<(HashSet<u64>, Vec<(u64, String, i32)>)> {
        let stores = get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await?;
        ensure!(
            !stores.is_empty(),
            "PD returned no CSE stores; refusing an empty root set"
        );
        let topology = store_topology(&stores);
        let collected_at = Instant::now();
        let roots: Vec<HashSet<u64>> = stream::iter(stores)
            .map(|store| {
                let security = self.pd.get_security_mgr().clone();
                async move { collect_store_roots(store, security).await }
            })
            .buffer_unordered(self.config.concurrency)
            .try_collect()
            .await?;
        // Preserve the existing collector's bound on cross-store peer movement.
        ensure!(
            collected_at.elapsed() < Duration::from_secs(30),
            "store root collection exceeded 30 seconds"
        );
        Ok((roots.into_iter().flatten().collect(), topology))
    }

    /// Lists the whole namespace and classifies every canonical SST. Returns
    /// the old enough unreferenced ones, and the original keys of recycled
    /// SSTs that a root references.
    async fn list_inventory(
        &self,
        started: DateTime<Utc>,
        live: &HashSet<u64>,
        durable_keys: &HashSet<&str>,
        summary: &mut RoundSummary,
    ) -> Result<(BTreeMap<String, Object>, Vec<String>)> {
        let old_before = started - chrono::Duration::from_std(self.config.min_object_age.0)?;
        let prefix = self.dfs.get_prefix();
        let mut absent = BTreeMap::new();
        let mut recycled_roots = Vec::new();
        let mut cursor = String::new();
        loop {
            let (objects, truncated, next) = self.dfs.list(&cursor, None, None).await?;
            ensure!(
                !truncated || next.is_some(),
                "truncated DFS listing has no continuation"
            );
            for listed in objects {
                summary.scanned += 1;
                let Some((id, FileType::Sst)) = try_parse_sst_file_id(&listed.key) else {
                    continue;
                };
                // A filename match is insufficient: never sweep packed/task copies or
                // another namespace with the same numeric ID.
                let canonical = self.dfs.file_key(id, FileType::Sst);
                if listed.key != canonical {
                    if original_key(&prefix, &listed.key).as_deref() == Some(canonical.as_str()) {
                        summary.recycled.add(listed.size);
                        if live.contains(&id) || durable_keys.contains(canonical.as_str()) {
                            recycled_roots.push(canonical);
                        }
                    }
                    continue;
                }
                if live.contains(&id) {
                    summary.store_ref.add(listed.size);
                    continue;
                }
                if durable_keys.contains(listed.key.as_str()) {
                    summary.backup_only_ref.add(listed.size);
                    continue;
                }
                let modified: DateTime<Utc> = DateTime::parse_from_rfc3339(&listed.last_modified)
                    .with_context(|| format!("invalid modification time for {}", listed.key))?
                    .into();
                if modified > old_before {
                    summary.too_young.add(listed.size);
                    continue;
                }
                ensure!(
                    !listed.etag.is_empty(),
                    "DFS listing omitted ETag for {}",
                    listed.key
                );
                let object = Object {
                    etag: listed.etag,
                    modified,
                    size: listed.size,
                };
                ensure!(
                    absent.insert(listed.key, object).is_none(),
                    "DFS listing repeated an object"
                );
            }
            match next {
                Some(next) => {
                    ensure!(next > cursor, "DFS listing cursor did not advance");
                    cursor = next;
                }
                None => break,
            }
        }
        Ok((absent, recycled_roots))
    }

    async fn check_topology(&self, topology: &[(u64, String, i32)]) -> Result<()> {
        let current = get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await?;
        ensure!(
            topology == store_topology(&current),
            "PD store membership changed during GC round"
        );
        Ok(())
    }

    /// Returns a referenced SST that is missing at its original key and left
    /// only in the recycle path, if any. Such a file was moved while in use,
    /// so the round must not move anything else.
    ///
    /// `recycled_roots` is normally empty or tiny: a recycled copy whose
    /// original still exists is left behind when the object changed or
    /// regained a reference before its original was deleted.
    async fn find_recycled_in_use(&self, recycled_roots: &[String]) -> Result<Option<String>> {
        let dfs = &self.dfs;
        let mut checks = stream::iter(recycled_roots)
            .map(|key| async move { (key, dfs.exist(key.clone(), key.clone()).await) })
            .buffer_unordered(self.config.concurrency);
        while let Some((key, exists)) = checks.next().await {
            if !exists? {
                return Ok(Some(key.clone()));
            }
        }
        Ok(None)
    }

    /// Advances the in-memory history with the completed round and returns
    /// the candidates whose grace period has elapsed.
    fn advance_history(
        &mut self,
        started: DateTime<Utc>,
        absent: BTreeMap<String, Object>,
    ) -> Result<Vec<String>> {
        let round_interval = self.config.round_interval.0;
        // Complete rounds start at most `round_interval + round_timeout`
        // apart. One missed round keeps the history, with an interval of
        // slack for scheduling delays; a longer gap times every object again.
        let max_round_gap = 2 * (round_interval + self.config.round_timeout.0) + round_interval;
        let (next, ready) = self.state.complete_round(
            started,
            absent,
            chrono::Duration::from_std(round_interval)?,
            chrono::Duration::from_std(max_round_gap)?,
            chrono::Duration::from_std(self.config.zero_ref_grace.0)?,
        )?;
        self.state = next;
        Ok(ready)
    }

    /// Moves eligible candidates to the recycle path. An object whose move
    /// fails keeps its original and remains a candidate for a later round; a
    /// copy left in the recycle path expires on its own.
    async fn recycle(&self, ready: &[String], summary: &mut RoundSummary) {
        let candidates = &self.state.candidates;
        let mut moves = stream::iter(ready)
            .map(|key| async move {
                let object = &candidates[key].object;
                (
                    key,
                    object.size,
                    self.move_to_recycle(key, &object.etag).await,
                )
            })
            .buffer_unordered(self.config.concurrency);
        while let Some((key, size, moved)) = moves.next().await {
            match moved {
                Moved::Recycled => {
                    summary.deleted.add(size);
                    DFS_GC_DELETED_OBJECTS.inc();
                    DFS_GC_DELETED_BYTES.inc_by(size);
                }
                Moved::Changed => {
                    summary.precondition_failures += 1;
                    DFS_GC_DELETE_FAILURES
                        .with_label_values(&["precondition"])
                        .inc();
                    warn!("DFS GC object changed; retained"; "key" => key);
                }
                Moved::Gone => {}
                Moved::CopyFailed(err) => {
                    summary.delete_errors += 1;
                    DFS_GC_DELETE_FAILURES.with_label_values(&["error"]).inc();
                    error!("DFS GC copy to the recycle path failed"; "key" => key, "error" => %err);
                }
                Moved::DeleteFailed(err) => {
                    summary.delete_errors += 1;
                    DFS_GC_DELETE_FAILURES.with_label_values(&["error"]).inc();
                    error!("DFS GC delete failed after the copy; no more moves in this round";
                        "key" => key, "error" => %err);
                    // Copying on while originals cannot be deleted, as on a
                    // provider without conditional delete or a role without
                    // `DeleteObject`, would only fill the recycle path.
                    break;
                }
            }
        }
    }

    /// Copies one candidate to its recycle key, then deletes the original
    /// only if it is still the listed object.
    async fn move_to_recycle(&self, key: &str, etag: &str) -> Moved {
        let prefix = self.dfs.get_prefix();
        let Some(target) = recycle_key(&prefix, key) else {
            return Moved::CopyFailed(dfs::Error::Other(format!("{key} is outside {prefix}")));
        };
        // Drop the tags: a copy that kept the `deleted=true` tag of the old
        // DFS GC would expire by that tag's lifecycle rule instead of the
        // recycle path's own.
        let copied = self
            .dfs
            .raw_copy_object(
                &format!("{}/{key}", self.bucket),
                &target,
                Some(&Tagging::default()),
                None,
            )
            .await;
        if let Err(err) = copied {
            // A listed object can expire, or another GC process can move it,
            // before this round reaches it.
            return match self.dfs.exist(key.to_owned(), key.to_owned()).await {
                Ok(false) => Moved::Gone,
                _ => Moved::CopyFailed(err),
            };
        }
        match self
            .dfs
            .delete_object_if_match(key.to_owned(), etag.to_owned())
            .await
        {
            Ok(true) => Moved::Recycled,
            Ok(false) => Moved::Changed,
            Err(err) => Moved::DeleteFailed(err),
        }
    }
}

/// What happened to one candidate that a round tried to move.
enum Moved {
    /// Copied to the recycle path and deleted at its original key.
    Recycled,
    /// Changed after it was listed, so the original was kept.
    Changed,
    /// Disappeared after it was listed.
    Gone,
    CopyFailed(dfs::Error),
    /// The copy succeeded, but the original is still in place.
    DeleteFailed(dfs::Error),
}

/// The first failed step of a round, used as its result label.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    NotDue,
    StoreRoots,
    LightweightBackup,
    BackupRoots,
    Listing,
    TopologyChanged,
    /// A referenced SST exists only in the recycle path. GC halts and needs
    /// an operator: restore the recycled objects, then restart the worker.
    RecycledInUse,
}

impl Stage {
    fn as_str(self) -> &'static str {
        match self {
            Stage::NotDue => "not_due",
            Stage::StoreRoots => "store_roots",
            Stage::LightweightBackup => "lightweight_backup",
            Stage::BackupRoots => "backup_roots",
            Stage::Listing => "listing",
            Stage::TopologyChanged => "topology_changed",
            Stage::RecycledInUse => "recycled_in_use",
        }
    }
}

fn observe_phase(phase: &str, started: &mut Instant) {
    DFS_GC_ROUND_DURATION
        .with_label_values(&[phase])
        .observe(started.elapsed().as_secs_f64());
    *started = Instant::now();
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Usage {
    objects: u64,
    bytes: u64,
}

impl Usage {
    fn add(&mut self, bytes: u64) {
        self.objects += 1;
        self.bytes += bytes;
    }
}

/// Upper bounds of the unreferenced-age buckets, in hours.
const UNREFERENCED_AGE_BUCKETS: [(&str, i64); 4] = [
    ("lt_1d", 24),
    ("1d_3d", 72),
    ("3d_7d", 168),
    ("gt_7d", i64::MAX),
];

/// What one completed round observed; the source of the per-round gauges.
#[derive(Debug, Default)]
struct RoundSummary {
    stores: usize,
    store_file_ids: usize,
    backup_manifests: usize,
    backup_sst_roots: usize,
    scanned: u64,
    /// Referenced by a Store root, whether or not a backup also references it.
    store_ref: Usage,
    /// Referenced only by retained backups.
    backup_only_ref: Usage,
    /// Unreferenced but younger than `min-object-age`.
    too_young: Usage,
    /// Unreferenced and still within the grace period.
    candidate: Usage,
    /// Unreferenced for the whole grace period.
    eligible: Usage,
    unreferenced_bytes: [u64; UNREFERENCED_AGE_BUCKETS.len()],
    oldest_candidate_age_secs: i64,
    /// SSTs in the recycle path that the lifecycle rule has not expired yet.
    recycled: Usage,
    /// Moved to the recycle path in this round.
    deleted: Usage,
    precondition_failures: u64,
    delete_errors: u64,
}

impl RoundSummary {
    fn record_candidates(&mut self, state: &State, ready: &[String], now: DateTime<Utc>) {
        let ready: HashSet<&str> = ready.iter().map(String::as_str).collect();
        for (key, candidate) in &state.candidates {
            let size = candidate.object.size;
            if ready.contains(key.as_str()) {
                self.eligible.add(size);
            } else {
                self.candidate.add(size);
            }
            let age = now - candidate.first_zero_ref;
            let bucket = UNREFERENCED_AGE_BUCKETS
                .iter()
                .position(|(_, hours)| age.num_hours() < *hours)
                .unwrap();
            self.unreferenced_bytes[bucket] += size;
            self.oldest_candidate_age_secs = self.oldest_candidate_age_secs.max(age.num_seconds());
        }
    }

    fn publish(&self) {
        for (state, usage) in [
            ("store_ref", self.store_ref),
            ("backup_only_ref", self.backup_only_ref),
            ("too_young", self.too_young),
            ("candidate", self.candidate),
            ("eligible", self.eligible),
            ("recycled", self.recycled),
        ] {
            DFS_GC_OBJECTS
                .with_label_values(&[state])
                .set(usage.objects as i64);
            DFS_GC_BYTES
                .with_label_values(&[state])
                .set(usage.bytes as i64);
        }
        for (source, count) in [
            ("store_file_ids", self.store_file_ids),
            ("backup_manifests", self.backup_manifests),
            ("backup_sst_roots", self.backup_sst_roots),
        ] {
            DFS_GC_ROOTS.with_label_values(&[source]).set(count as i64);
        }
        DFS_GC_STORES.set(self.stores as i64);
        for ((age, _), bytes) in UNREFERENCED_AGE_BUCKETS.iter().zip(self.unreferenced_bytes) {
            DFS_GC_UNREFERENCED_BYTES
                .with_label_values(&[age])
                .set(bytes as i64);
        }
        DFS_GC_OLDEST_CANDIDATE_AGE.set(self.oldest_candidate_age_secs);
    }
}

fn store_topology(stores: &[Store]) -> Vec<(u64, String, i32)> {
    let mut result: Vec<_> = stores
        .iter()
        .map(|s| (s.id, s.status_address.clone(), s.get_state() as i32))
        .collect();
    result.sort_unstable();
    result
}

async fn collect_store_roots(store: Store, security: Arc<SecurityManager>) -> Result<HashSet<u64>> {
    let id = store.id;
    let uri = security.build_uri(format!("{}/kvengine/files", store.status_address))?;
    let client = security.http_client(hyper::Client::builder())?;
    let response = client
        .get(uri)
        .await
        .with_context(|| format!("fetch roots from store {id}"))?;
    ensure!(
        response.status().is_success(),
        "store {id} returned {}",
        response.status()
    );
    if response
        .headers()
        .get("x-cse-dfs-gc-roots")
        .and_then(|v| v.to_str().ok())
        != Some("1")
    {
        bail!("store {id} does not report complete DFS GC roots; upgrade it before collecting");
    }
    let bytes = hyper::body::to_bytes(response.into_body()).await?;
    let roots: Vec<(u64, Vec<u64>)> =
        serde_json::from_slice(&bytes).with_context(|| format!("decode roots from store {id}"))?;
    Ok(roots.into_iter().flat_map(|(_, files)| files).collect())
}
