// Copyright 2026 PingCAP, Inc.

//! DFS GC for ordinary SST objects in one CSE namespace.
//!
//! The loop runs on a dedicated thread of the TiBR worker process when
//! `[dfs-gc] enabled` is set. Every other worker deployment leaves it disabled.

mod state;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{DFSConfig, Dfs, FileType, try_parse_sst_file_id};
use kvproto::metapb::Store;
use native_br::gc::RetainedRootCollector;
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use security::SecurityManager;
use slog_global::{error, info, warn};
use tikv_util::{config::ReadableDuration, sys::thread::StdThreadBuildWrapper};

use self::state::{Object, Scope, State};
use crate::worker_limiter::WorkerLifecycle;

/// Subdirectory of the worker `data-dir` holding the lock and candidate state.
const DATA_SUBDIR: &str = "dfs_gc";

/// `[dfs-gc]`: DFS GC switches and round timing. Restart-only.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct DfsGcConfig {
    /// Run DFS GC in this process. Enable it only in the namespace's single
    /// TiBR worker.
    pub enabled: bool,
    /// Minimum delay between the end of one round and the start of the next.
    pub round_interval: ReadableDuration,
    /// How long an object must stay unreferenced before deletion.
    pub zero_ref_grace: ReadableDuration,
    /// Objects modified more recently than this are never candidates.
    pub min_object_age: ReadableDuration,
    /// Upper bound of one round, including deletion.
    pub round_timeout: ReadableDuration,
    /// Concurrent Store root requests, manifest reads, and deletes.
    pub concurrency: usize,
    /// Permanently delete eligible objects. Otherwise only record candidates.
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
/// failure, such as another process holding the data directory, only disables
/// GC in this process.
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
    let data_dir = PathBuf::from(&config.data_dir).join(DATA_SUBDIR);
    std::thread::Builder::new()
        .name("dfs-gc".into())
        .spawn_wrapper(move || match Worker::open(gc_config, pd, dfs, &data_dir) {
            Ok(mut worker) => worker.run(&lifecycle),
            Err(err) => error!("DFS GC disabled: setup failed"; "error" => ?err),
        })
        .unwrap();
}

struct Worker {
    config: DfsGcConfig,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    state: State,
    state_path: PathBuf,
    backups: RetainedRootCollector,
    _lock: File,
}

impl Worker {
    /// Locks persistent history under `data_dir` and loads it for this
    /// cluster and DFS namespace.
    fn open(
        config: DfsGcConfig,
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        data_dir: &Path,
    ) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data_dir.join("LOCK"))?;
        fs2::FileExt::try_lock_exclusive(&lock).context("another DFS GC process owns data-dir")?;
        let scope = Scope {
            cluster_id: pd.get_cluster_id()?,
            bucket: dfs.get_storage_name(),
            prefix: dfs.get_prefix(),
        };
        ensure!(
            !scope.bucket.is_empty() && !scope.prefix.trim_matches('/').is_empty(),
            "DFS GC requires an explicit bucket and nonempty cluster prefix"
        );
        let state_path = data_dir.join("candidates.json");
        let state = State::load(&state_path, scope)?;
        info!("DFS GC started"; "delete" => config.delete, "data_dir" => %data_dir.display());
        Ok(Self {
            config,
            pd,
            dfs,
            state,
            state_path,
            backups: RetainedRootCollector::default(),
            _lock: lock,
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
        while lifecycle.is_accepting() {
            let timeout = self.config.round_timeout.0;
            // A timed-out round is dropped before it saves history or, after
            // saving, part way through deletion; both are safe to retry.
            match runtime.block_on(tokio::time::timeout(timeout, self.round())) {
                Ok(Ok(())) => {}
                Ok(Err(err)) => error!("DFS GC round failed"; "error" => ?err),
                Err(_) => error!("DFS GC round timed out"; "timeout" => ?timeout),
            }
            if lifecycle.wait_closed_timeout(self.config.round_interval.0) {
                break;
            }
        }
    }

    async fn round(&mut self) -> Result<()> {
        let started = Utc::now();
        if let Some(last) = self.state.last_completed_at {
            ensure!(
                started - last >= chrono::Duration::from_std(self.config.round_interval.0)?,
                "next GC round is not due yet"
            );
        }
        let round_id = uuid::Uuid::new_v4().to_string();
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
        let live: HashSet<u64> = roots.into_iter().flatten().collect();
        let durable = self
            .backups
            .collect(
                self.dfs.as_ref(),
                self.state.scope.cluster_id,
                NonZeroUsize::new(self.config.concurrency).unwrap(),
            )
            .await?;
        let durable_keys: HashSet<&str> = durable
            .iter()
            .filter(|root| root.bucket == self.state.scope.bucket)
            .map(|root| root.key.as_str())
            .collect();
        let old_before = started - chrono::Duration::from_std(self.config.min_object_age.0)?;
        let mut absent = BTreeMap::new();
        let mut scanned = 0u64;
        let mut cursor = String::new();
        loop {
            let (objects, truncated, next) = self.dfs.list(&cursor, None, None).await?;
            ensure!(
                !truncated || next.is_some(),
                "truncated DFS listing has no continuation"
            );
            for listed in objects {
                scanned += 1;
                let Some((id, FileType::Sst)) = try_parse_sst_file_id(&listed.key) else {
                    continue;
                };
                // A filename match is insufficient: never sweep packed/task copies or
                // another namespace with the same numeric ID.
                if listed.key != self.dfs.file_key(id, FileType::Sst)
                    || live.contains(&id)
                    || durable_keys.contains(listed.key.as_str())
                {
                    continue;
                }
                let modified: DateTime<Utc> = DateTime::parse_from_rfc3339(&listed.last_modified)
                    .with_context(|| format!("invalid modification time for {}", listed.key))?
                    .into();
                if modified > old_before {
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
        let current = get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await?;
        ensure!(
            topology == store_topology(&current),
            "PD store membership changed during GC round"
        );
        let (next, ready) = self.state.complete_round(
            round_id.clone(),
            started,
            absent,
            chrono::Duration::from_std(self.config.round_interval.0)?,
            chrono::Duration::from_std(self.config.zero_ref_grace.0)?,
        )?;
        next.save(&self.state_path)?;
        self.state = next;
        let mut deleted = 0usize;
        let mut failed = 0usize;
        if self.config.delete {
            let dfs = &self.dfs;
            let candidates = &self.state.candidates;
            let mut requests = stream::iter(ready.iter())
                .map(|key| async move {
                    let result = dfs
                        .delete_object_if_match(key.clone(), candidates[key].object.etag.clone())
                        .await;
                    (key, result)
                })
                .buffer_unordered(self.config.concurrency);
            while let Some((key, result)) = requests.next().await {
                match result {
                    Ok(true) => deleted += 1,
                    Ok(false) => warn!("DFS GC object changed; retained"; "key" => key),
                    Err(err) => {
                        failed += 1;
                        error!("DFS GC delete failed"; "key" => key, "error" => %err);
                    }
                }
            }
        }
        info!("DFS GC round complete"; "round_id" => round_id, "objects_scanned" => scanned,
            "live_file_ids" => live.len(), "backup_roots" => durable.len(),
            "candidates" => self.state.candidates.len(), "eligible" => ready.len(),
            "deleted" => deleted, "failed" => failed, "shadow" => !self.config.delete);
        ensure!(
            failed == 0,
            "{failed} conditional deletes failed; candidates retained for the next round"
        );
        Ok(())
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
