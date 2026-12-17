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

//! DFS GC for SSTs and Raft-log segments in one CSE namespace.
//!
//! The loop runs on a dedicated thread of the TiBR worker process when
//! `[dfs-gc] enabled` is set. Every other worker deployment leaves it disabled.
//!
//! [`DfsGcMode`] selects what happens to an object that stayed unreferenced for
//! the grace period. `move` puts it in the recycle path `<prefix>/gc_deleted/`,
//! where a bucket lifecycle rule expires it later; until then
//! [`restore_recycled`] can put it back. `delete` removes it for good under
//! the same eligibility rules, for use once root collection has been validated
//! in production.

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
use kvengine::dfs::{self, DFSConfig, Dfs, FileType, Tagging};
use kvproto::metapb::Store;
use native_br::gc::RetainedRootCollector;
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use security::SecurityManager;
use slog_global::{error, info};
use tikv_util::{config::ReadableDuration, sys::thread::StdThreadBuildWrapper};

pub use self::recycle::{RestoreSummary, restore_recycled};
use self::{
    metrics::*,
    recycle::{canonical_file, original_key, recycle_key},
    state::{FileId, Object, State},
};
use crate::worker_limiter::WorkerLifecycle;

/// Ready candidates named in each round's log for spot checks. Candidate
/// history is not persisted, so the log is where an audit finds them.
const READY_SAMPLE_SIZE: usize = 20;

/// Copy failures in a row after which a round stops reclaiming. A failure that
/// affects every candidate, as with a role without `PutObject` on the recycle
/// path, would otherwise cost two requests and one log line per candidate in
/// every round. Candidates that can never be copied do not block the others
/// unless this many of them follow each other.
const MAX_CONSECUTIVE_COPY_FAILURES: u64 = 100;

/// What DFS GC does with an object that stayed unreferenced for the grace
/// period.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DfsGcMode {
    /// Only record candidates.
    #[default]
    Dryrun,
    /// Copy the object to the recycle path, then delete the original.
    Move,
    /// Delete the object. Nothing can restore it.
    Delete,
}

impl DfsGcMode {
    fn as_str(self) -> &'static str {
        match self {
            DfsGcMode::Dryrun => "dryrun",
            DfsGcMode::Move => "move",
            DfsGcMode::Delete => "delete",
        }
    }
}

/// `[dfs-gc]`: DFS GC switches and round timing. Restart-only.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "kebab-case")]
pub struct DfsGcConfig {
    /// Run DFS GC in this process. Enable it only in the namespace's single
    /// TiBR worker.
    pub enabled: bool,
    /// Minimum delay between the end of one round and the start of the next.
    pub round_interval: ReadableDuration,
    /// How long an object must stay unreferenced before it is reclaimed.
    pub zero_ref_grace: ReadableDuration,
    /// Objects modified more recently than this are never candidates.
    pub min_object_age: ReadableDuration,
    /// Upper bound of one round, including moves and deletes.
    pub round_timeout: ReadableDuration,
    /// Concurrent Store root requests, manifest reads, and moves or deletes.
    pub concurrency: usize,
    /// What to do with eligible objects.
    pub mode: DfsGcMode,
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
            mode: DfsGcMode::Dryrun,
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
        // Backup manifests are written under the prefix without its surrounding
        // slashes, so listing under a slash-wrapped prefix would miss them.
        ensure!(
            !dfs.prefix.is_empty() && !dfs.prefix.starts_with('/') && !dfs.prefix.ends_with('/'),
            "an explicit DFS cluster prefix without a leading or trailing slash is required"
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
    /// Set once a referenced object was found only in the recycle path. Root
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
        info!("DFS GC started"; "mode" => config.mode.as_str());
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
            .with_label_values(&[self.config.mode.as_str()])
            .set(1);
        while lifecycle.is_accepting() {
            let timeout = self.config.round_timeout.0;
            // A timed-out round is dropped before it advances history or,
            // after that, part way through reclaiming; both are safe to retry.
            let round_result =
                runtime.block_on(async { tokio::time::timeout(timeout, self.round()).await });
            let result = match round_result {
                Ok(Ok(summary)) => {
                    summary.publish();
                    if summary.delete_errors == 0 {
                        DFS_GC_LAST_SUCCESS_TIMESTAMP.set(Utc::now().timestamp());
                        "success"
                    } else {
                        error!("DFS GC reclaim failed; candidates retained for the next round";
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
        summary.backup_sst_roots = durable.ssts.len();
        let durable_keys: HashSet<&str> = durable
            .ssts
            .iter()
            .filter(|root| root.bucket == self.bucket)
            .map(|root| root.key.as_str())
            .collect();
        observe_phase("backup_roots", &mut phase);

        let (absent, recycled_roots) = self
            .list_inventory(
                started,
                &live,
                &durable_keys,
                durable.segments.as_ref(),
                &mut summary,
            )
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
                    "referenced object {key} exists only in the recycle path; DFS GC is halted, \
                     restore it and restart the worker"
                ),
            ));
        }
        // A DFS prefix that belongs to another cluster shows every SST as
        // unreferenced. Best effort: file IDs of two clusters can coincide.
        if summary.store_ref.objects == 0 && absent.keys().any(|(kind, _)| *kind == FileType::Sst) {
            return Err((
                Stage::NamespaceMismatch,
                anyhow!(
                    "no SST under {} is referenced by a store of PD cluster {}",
                    self.dfs.get_prefix(),
                    self.cluster_id
                ),
            ));
        }
        let ready = self
            .advance_history(started, absent)
            .map_err(|e| (Stage::NotDue, e))?;
        summary.record_candidates(&self.state, &ready, started);
        self.report_rereferenced(&summary);
        observe_phase("candidates", &mut phase);

        if self.config.mode != DfsGcMode::Dryrun {
            self.reclaim(&ready, &mut summary).await;
            observe_phase("delete", &mut phase);
        }
        let ready_sample: Vec<String> = ready
            .iter()
            .take(READY_SAMPLE_SIZE)
            .map(|&(kind, id)| self.dfs.file_key(id, kind))
            .collect();
        info!("DFS GC round complete"; "summary" => ?summary, "mode" => self.config.mode.as_str(),
            "ready_sample" => ?ready_sample);
        Ok(summary)
    }

    /// Reports the candidates of the previous complete round that a root
    /// references again. Called once per complete round, after the history
    /// advanced, so that no candidate is reported twice.
    fn report_rereferenced(&self, summary: &RoundSummary) {
        DFS_GC_REREFERENCED_OBJECTS
            .with_label_values(&["candidate"])
            .inc_by(summary.rereferenced_candidates);
        DFS_GC_REREFERENCED_OBJECTS
            .with_label_values(&["eligible"])
            .inc_by(summary.rereferenced_eligible);
        if summary.rereferenced_eligible > 0 {
            error!("Objects that DFS GC found eligible are referenced again; root collection \
                    missed them for the whole grace period";
                "count" => summary.rereferenced_eligible,
                "sample" => ?summary.rereferenced_eligible_sample);
        }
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

    /// Lists the whole namespace and classifies canonical SSTs and segments.
    /// Returns the old enough unreferenced ones by file ID, and the
    /// original keys of recycled objects that a root references.
    async fn list_inventory(
        &self,
        started: DateTime<Utc>,
        live: &HashSet<u64>,
        durable_keys: &HashSet<&str>,
        segments: Option<&HashSet<FileId>>,
        summary: &mut RoundSummary,
    ) -> Result<(BTreeMap<FileId, Object>, Vec<String>)> {
        let old_before = started - chrono::Duration::from_std(self.config.min_object_age.0)?;
        let grace = chrono::Duration::from_std(self.config.zero_ref_grace.0)?;
        let last_completed_at = self.state.last_completed_at;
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
                let original = original_key(&prefix, &listed.key);
                let key = original.as_deref().unwrap_or(&listed.key);
                let Some(file @ (kind, id)) = canonical_file(self.dfs.as_ref(), key) else {
                    continue;
                };
                let store_ref = kind == FileType::Sst && live.contains(&id);
                let referenced = if kind == FileType::Sst {
                    store_ref || durable_keys.contains(key)
                } else {
                    let Some(roots) = segments else {
                        // No published manifest: discard prior segment history as well.
                        if original.is_none() {
                            summary.raft_log(kind).skipped.add(listed.size);
                        }
                        continue;
                    };
                    roots.contains(&file)
                };
                if let Some(original) = original {
                    if kind == FileType::Sst {
                        summary.recycled.add(listed.size);
                    }
                    if referenced {
                        recycled_roots.push(original);
                    }
                    continue;
                }
                if referenced {
                    if store_ref {
                        summary.store_ref.add(listed.size);
                    } else if kind == FileType::Sst {
                        summary.backup_only_ref.add(listed.size);
                    } else {
                        summary.raft_log(kind).retained.add(listed.size);
                    }
                    if let Some(candidate) = self.state.candidates.get(&file) {
                        // Whether the previous complete round found it eligible.
                        let eligible = last_completed_at
                            .is_some_and(|last| last - candidate.first_zero_ref >= grace);
                        summary.record_rereferenced(listed.key, eligible);
                    }
                    continue;
                }
                let modified: DateTime<Utc> = DateTime::parse_from_rfc3339(&listed.last_modified)
                    .with_context(|| format!("invalid modification time for {}", listed.key))?
                    .into();
                if modified > old_before {
                    if kind == FileType::Sst {
                        summary.too_young.add(listed.size);
                    } else {
                        summary.raft_log(kind).too_young.add(listed.size);
                    }
                    continue;
                }
                let object = Object {
                    modified,
                    size: listed.size,
                };
                ensure!(
                    absent.insert(file, object).is_none(),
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

    /// Returns a referenced object that is missing at its original key and left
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
        absent: BTreeMap<FileId, Object>,
    ) -> Result<Vec<FileId>> {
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

    /// Removes eligible candidates from their original keys: moved to the
    /// recycle path in `move` mode, deleted in `delete` mode. An object that
    /// fails keeps its original and remains a candidate for a later round; a
    /// copy left in the recycle path expires on its own.
    async fn reclaim(&self, ready: &[FileId], summary: &mut RoundSummary) {
        let candidates = &self.state.candidates;
        let mut consecutive_copy_failures = 0;
        let mut outcomes = stream::iter(ready)
            .map(|file @ &(kind, id)| async move {
                let key = self.dfs.file_key(id, kind);
                let outcome = self.reclaim_object(&key).await;
                (key, candidates[file].object.size, outcome)
            })
            .buffer_unordered(self.config.concurrency);
        while let Some((key, size, outcome)) = outcomes.next().await {
            match outcome {
                Reclaim::Removed => {
                    consecutive_copy_failures = 0;
                    summary.deleted.add(size);
                    DFS_GC_DELETED_OBJECTS.inc();
                    DFS_GC_DELETED_BYTES.inc_by(size);
                }
                Reclaim::Gone => {}
                Reclaim::CopyFailed(err) => {
                    summary.delete_errors += 1;
                    DFS_GC_DELETE_FAILURES.with_label_values(&["copy"]).inc();
                    error!("DFS GC copy to the recycle path failed"; "key" => key, "error" => %err);
                    consecutive_copy_failures += 1;
                    if consecutive_copy_failures >= MAX_CONSECUTIVE_COPY_FAILURES {
                        error!("DFS GC copy keeps failing; nothing more is reclaimed in this round";
                            "failed_in_a_row" => consecutive_copy_failures);
                        break;
                    }
                }
                Reclaim::DeleteFailed(err) => {
                    summary.delete_errors += 1;
                    DFS_GC_DELETE_FAILURES.with_label_values(&["delete"]).inc();
                    error!("DFS GC delete failed; nothing more is reclaimed in this round";
                        "key" => key, "error" => %err);
                    // A delete that fails for one object, as with a role
                    // without `DeleteObject`, fails for all of them. In `move`
                    // mode, copying on would also fill the recycle path.
                    break;
                }
            }
        }
    }

    /// Removes one candidate from its original key. In `move` mode it is
    /// copied to its recycle key first.
    ///
    /// The delete is unconditional. An object rewritten after it was listed is
    /// removed as well; in `move` mode the copy made just before holds its
    /// content.
    async fn reclaim_object(&self, key: &str) -> Reclaim {
        if self.config.mode == DfsGcMode::Move {
            if let Some(not_copied) = self.copy_to_recycle(key).await {
                return not_copied;
            }
        }
        match self.dfs.delete_object(key.to_owned(), key.to_owned()).await {
            Ok(()) => Reclaim::Removed,
            Err(err) => Reclaim::DeleteFailed(err),
        }
    }

    /// Copies one candidate to its recycle key. Returns the outcome when no
    /// copy was made.
    async fn copy_to_recycle(&self, key: &str) -> Option<Reclaim> {
        let prefix = self.dfs.get_prefix();
        let Some(target) = recycle_key(&prefix, key) else {
            return Some(Reclaim::CopyFailed(dfs::Error::Other(format!(
                "{key} is outside {prefix}"
            ))));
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
        let err = copied.err()?;
        // A listed object can expire, or another GC process can move it,
        // before this round reaches it.
        Some(match self.dfs.exist(key.to_owned(), key.to_owned()).await {
            Ok(false) => Reclaim::Gone,
            _ => Reclaim::CopyFailed(err),
        })
    }
}

/// What happened to one candidate that a round tried to reclaim.
enum Reclaim {
    /// Deleted at its original key, after a copy to the recycle path in
    /// `move` mode.
    Removed,
    /// Disappeared after it was listed.
    Gone,
    CopyFailed(dfs::Error),
    /// The original is still in place. In `move` mode its copy was made.
    DeleteFailed(dfs::Error),
}

/// The first failed step of a round, used as its result label.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    NotDue,
    StoreRoots,
    BackupRoots,
    Listing,
    /// Unreferenced SSTs exist but no listed SST is referenced by a store:
    /// the DFS prefix does not belong to this PD cluster.
    NamespaceMismatch,
    TopologyChanged,
    /// A referenced object exists only in the recycle path. GC halts and needs
    /// an operator: restore the recycled objects, then restart the worker.
    RecycledInUse,
}

impl Stage {
    fn as_str(self) -> &'static str {
        match self {
            Stage::NotDue => "not_due",
            Stage::StoreRoots => "store_roots",
            Stage::BackupRoots => "backup_roots",
            Stage::Listing => "listing",
            Stage::NamespaceMismatch => "namespace_mismatch",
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

/// Segment inventory includes objects awaiting the first backup manifest.
#[derive(Debug, Default)]
struct RaftLogUsage {
    skipped: Usage,
    retained: Usage,
    too_young: Usage,
    candidate: Usage,
    eligible: Usage,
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
    segment: RaftLogUsage,
    segment_meta: RaftLogUsage,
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
    /// Candidates of the previous complete round that a root references
    /// again: still within the grace period in that round, or already
    /// eligible. An eligible one means root collection missed a file in use
    /// for the whole grace period.
    rereferenced_candidates: u64,
    rereferenced_eligible: u64,
    /// Keys of the first `READY_SAMPLE_SIZE` eligible ones, for the log.
    rereferenced_eligible_sample: Vec<String>,
    unreferenced_bytes: [u64; UNREFERENCED_AGE_BUCKETS.len()],
    oldest_candidate_age_secs: i64,
    /// SSTs in the recycle path that the lifecycle rule has not expired yet.
    recycled: Usage,
    /// Removed from their original keys in this round, by a move or a delete.
    deleted: Usage,
    delete_errors: u64,
}

impl RoundSummary {
    fn raft_log(&mut self, kind: FileType) -> &mut RaftLogUsage {
        match kind {
            FileType::RaftLogSegment => &mut self.segment,
            FileType::RaftLogSegmentMeta => &mut self.segment_meta,
            _ => unreachable!("expected a Raft-log segment or its metadata"),
        }
    }

    fn record_rereferenced(&mut self, key: String, eligible: bool) {
        if !eligible {
            self.rereferenced_candidates += 1;
            return;
        }
        self.rereferenced_eligible += 1;
        if self.rereferenced_eligible_sample.len() < READY_SAMPLE_SIZE {
            self.rereferenced_eligible_sample.push(key);
        }
    }

    fn record_candidates(&mut self, state: &State, ready: &[FileId], now: DateTime<Utc>) {
        let ready: HashSet<FileId> = ready.iter().copied().collect();
        for (id, candidate) in &state.candidates {
            let size = candidate.object.size;
            let eligible = ready.contains(id);
            if id.0 != FileType::Sst {
                let usage = self.raft_log(id.0);
                if eligible {
                    usage.eligible.add(size);
                } else {
                    usage.candidate.add(size);
                }
                continue;
            }
            if eligible {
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
        for (kind, stats) in [
            ("segment", &self.segment),
            ("segment_meta", &self.segment_meta),
        ] {
            for (state, usage) in [
                ("skipped", stats.skipped),
                ("retained", stats.retained),
                ("too_young", stats.too_young),
                ("candidate", stats.candidate),
                ("eligible", stats.eligible),
            ] {
                DFS_GC_RAFT_LOG_OBJECTS
                    .with_label_values(&[kind, state])
                    .set(usage.objects as i64);
                DFS_GC_RAFT_LOG_BYTES
                    .with_label_values(&[kind, state])
                    .set(usage.bytes as i64);
            }
        }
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
