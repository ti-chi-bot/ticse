// Copyright 2026 PingCAP, Inc.
// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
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

//! Backup service safe points and immutable backup references for DFS GC.

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use engine_traits::{GetObjectOptions, ListObjectContent};
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, FileType};
use kvenginepb::{ChangeSet, PackedBackup};
use pd_client::PdClient;
use protobuf::Message;
use rfenginepb::RaftLogBackupMeta;
use slog_global::info;

use crate::{
    common::check_backup_page_progress,
    error::{Error, Result},
    raft_log_backup::{
        BackupStorageExt, EnumerateBackupMetasOptions, SegmentMeta, archive_read_error,
        collect_backup_references,
    },
};

const LIST_PAGE_SIZE: u32 = 1_000;

/// An SST reference preserves its storage location, including copied backups
/// whose file IDs coincide with files in the source cluster.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RetainedSstObject {
    pub bucket: String,
    pub key: String,
}

/// Durable roots from one complete backup scan.
#[derive(Default)]
pub struct RetainedRoots {
    /// SSTs can be copied to another bucket or object key.
    pub ssts: HashSet<RetainedSstObject>,
    /// Local segment data and metadata. Without a published Raft-log manifest
    /// the first backup may still be uploading, so skip segment GC entirely.
    pub segments: Option<HashSet<(FileType, u64)>>,
}

#[derive(Clone)]
struct CachedManifest {
    etag: String,
    last_modified: String,
    size: u64,
    roots: Arc<HashSet<RetainedSstObject>>,
}

impl CachedManifest {
    fn matches(&self, object: &ListObjectContent) -> bool {
        !object.etag.is_empty()
            && self.etag == object.etag
            && self.last_modified == object.last_modified
            && self.size == object.size
    }
}

/// Collects SST roots from existing packed and Raft-log backup manifests.
/// Expiration belongs to the backup owner. Cached packed roots are reused only
/// when a nonempty ETag and listing metadata match.
#[derive(Default)]
pub struct RetainedRootCollector {
    namespace: Option<(String, String, u64)>,
    manifests: HashMap<String, CachedManifest>,
    raft_log_manifest_count: usize,
}

impl RetainedRootCollector {
    /// Returns all retained SST and Raft-log segment references, or an error
    /// that must prevent deletion for this namespace.
    ///
    /// Lightweight backups (`backup/*.meta`) are not roots: their SST
    /// references require WAL replay, which this collector does not perform.
    /// DFS GC runs alongside them and may move an SST that only an old
    /// restore point still needs.
    pub async fn collect(
        &mut self,
        dfs: &dyn Dfs,
        cluster_id: u64,
        concurrency: NonZeroUsize,
    ) -> Result<RetainedRoots> {
        let namespace = (dfs.get_storage_name(), dfs.get_prefix(), cluster_id);
        if namespace.0.is_empty() || cluster_id == 0 {
            return Err(invalid(
                "backup root collection needs a bucket and cluster ID",
            ));
        }
        let cached = (self.namespace.as_ref() == Some(&namespace)).then_some(&self.manifests);
        let mut manifests = HashMap::new();
        let mut roots = RetainedRoots::default();
        let prefix = "packed_backup/";
        let mut start_after = String::new();
        loop {
            let (objects, has_more, next_start_after) = dfs
                .list(&start_after, Some(prefix), Some(LIST_PAGE_SIZE))
                .await?;
            check_backup_page_progress(&start_after, has_more, next_start_after.as_deref())?;
            let mut reads = stream::iter(objects.into_iter().filter(|o| o.key.ends_with(".meta")))
                .map(|object| async move {
                    if let Some(hit) = cached.and_then(|cache| cache.get(&object.key)) {
                        if hit.matches(&object) {
                            return Ok((object.key, hit.clone()));
                        }
                    }
                    let data = dfs
                        .get_object(
                            object.key.clone(),
                            object.key.clone(),
                            GetObjectOptions::default(),
                        )
                        .await?;
                    let parsed = packed_backup_roots(dfs, cluster_id, &data)
                        .map_err(|err| invalid(format!("{}: {err}", object.key)))?;
                    Ok::<_, Error>((
                        object.key,
                        CachedManifest {
                            etag: object.etag,
                            last_modified: object.last_modified,
                            size: object.size,
                            roots: Arc::new(parsed),
                        },
                    ))
                })
                .buffer_unordered(concurrency.get());
            while let Some(result) = reads.next().await {
                let (key, manifest) = result?;
                roots.ssts.extend(manifest.roots.iter().cloned());
                manifests.insert(key, manifest);
            }
            let Some(next) = next_start_after else { break };
            start_after = next;
        }
        let raft_log_backups = read_raft_log_backup_manifests(dfs, cluster_id, concurrency).await?;
        if !raft_log_backups.is_empty() {
            let segments = dfs
                .enumerate_segment_metas(0)
                .map_ok(|id| async move {
                    SegmentMeta::read(dfs, id)
                        .await
                        .map_err(|source| archive_read_error(format!("segment {id}"), source))
                })
                .try_buffer_unordered(concurrency.get());
            let mut references = collect_backup_references(&raft_log_backups, segments).await?;
            references.retain(|&(kind, id)| match kind {
                FileType::Sst => {
                    roots.ssts.insert(local_sst(dfs, id));
                    false
                }
                FileType::RaftLogSegment | FileType::RaftLogSegmentMeta => true,
                _ => false,
            });
            roots.segments = Some(references);
        }

        // A failed scan never publishes partial cache contents. Removed manifests
        // disappear only after the complete replacement listing succeeds.
        self.namespace = Some(namespace);
        self.manifests = manifests;
        self.raft_log_manifest_count = raft_log_backups.len();
        Ok(roots)
    }

    /// Number of manifests found by the last successful collection.
    pub fn manifest_count(&self) -> usize {
        self.manifests.len() + self.raft_log_manifest_count
    }
}

async fn read_raft_log_backup_manifests(
    dfs: &dyn Dfs,
    cluster_id: u64,
    concurrency: NonZeroUsize,
) -> Result<Vec<RaftLogBackupMeta>> {
    dfs.enumerate_backup_metas(EnumerateBackupMetasOptions::All)
        .map_ok(|manifest| async move {
            let backup = dfs.read_backup_meta(&manifest.value).await?;
            if backup.cluster_id != cluster_id {
                return Err(invalid(format!(
                    "{}: Raft-log backup cluster ID {} does not match {cluster_id}",
                    manifest.name, backup.cluster_id
                )));
            }
            if backup.regions.is_empty() {
                return Err(invalid(format!(
                    "{}: Raft-log backup has no Regions",
                    manifest.name
                )));
            }
            Ok(backup)
        })
        .try_buffer_unordered(concurrency.get())
        .try_collect()
        .await
}

fn invalid(message: impl Into<String>) -> Error {
    Error::BackupError(format!("DFS GC retained roots: {}", message.into()))
}

fn known_fields(message: &impl Message) -> Result<()> {
    if message.get_unknown_fields().iter().next().is_some() {
        return Err(invalid("unsupported backup metadata fields"));
    }
    Ok(())
}

fn snapshot_sst_ids(change_set: &ChangeSet) -> Result<HashSet<u64>> {
    known_fields(change_set)?;
    if !change_set.has_snapshot() {
        return Err(invalid("backup shard has no full snapshot"));
    }
    let snapshot = change_set.get_snapshot();
    known_fields(snapshot)?;
    let mut ids = snapshot
        .l0_creates
        .iter()
        .map(|file| file.id)
        .chain(snapshot.table_creates.iter().map(|file| file.id))
        .collect::<HashSet<_>>();
    if ids.contains(&0) {
        return Err(invalid("snapshot contains a zero SST file ID"));
    }
    if let Some(parent) = change_set.parent.as_ref() {
        ids.extend(snapshot_sst_ids(parent)?);
    }
    Ok(ids)
}

fn local_sst(dfs: &dyn Dfs, id: u64) -> RetainedSstObject {
    RetainedSstObject {
        bucket: dfs.get_storage_name(),
        key: dfs.file_key(id, FileType::Sst),
    }
}

fn checked_file_type(value: u32) -> Result<FileType> {
    u8::try_from(value)
        .ok()
        .and_then(FileType::from_u8)
        .ok_or_else(|| invalid(format!("unsupported file type {value}")))
}

fn packed_backup_roots(
    dfs: &dyn Dfs,
    cluster_id: u64,
    data: &[u8],
) -> Result<HashSet<RetainedSstObject>> {
    let meta: PackedBackup = protobuf::parse_from_bytes(data)
        .map_err(|err| invalid(format!("invalid packed manifest: {err}")))?;
    known_fields(&meta)?;
    if meta.cluster_id == 0 || meta.backup_ts == 0 || meta.shards.is_empty() {
        return Err(invalid(
            "invalid packed manifest identity or empty shard inventory",
        ));
    }
    let mut expected = HashSet::new();
    for shard in &meta.shards {
        expected.extend(snapshot_sst_ids(shard)?);
    }
    if meta.unpacked {
        if meta.cluster_id != cluster_id || !meta.content_file_refs.is_empty() {
            return Err(invalid("unpacked backup does not identify this cluster"));
        }
        return Ok(expected.into_iter().map(|id| local_sst(dfs, id)).collect());
    }
    if meta.content_bucket.is_empty() {
        return Err(invalid("packed backup has no content bucket"));
    }
    let mut roots = HashSet::new();
    for file in &meta.content_file_refs {
        known_fields(file)?;
        let file_type = checked_file_type(file.file_type)?;
        if file.file_id == 0 || file.file_abs_path.is_empty() {
            return Err(invalid("packed backup has an invalid file reference"));
        }
        if file_type == FileType::Sst {
            expected.remove(&file.file_id);
            roots.insert(RetainedSstObject {
                bucket: meta.content_bucket.clone(),
                key: file.file_abs_path.clone(),
            });
        }
    }
    if !expected.is_empty() {
        return Err(invalid("packed backup is missing SST object locations"));
    }
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use kvengine::dfs::InMemFs;
    use kvenginepb::{FileRef, L0Create, Snapshot, TableCreate};

    use super::*;

    fn snapshot() -> ChangeSet {
        let mut snapshot = Snapshot::new();
        snapshot.data_sequence = 5;
        let mut l0 = L0Create::new();
        l0.id = 11;
        snapshot.l0_creates.push(l0);
        let mut table = TableCreate::new();
        table.id = 12;
        snapshot.table_creates.push(table);
        let mut change_set = ChangeSet::new();
        change_set.shard_id = 1;
        change_set.shard_ver = 2;
        change_set.set_snapshot(snapshot);
        change_set
    }

    fn packed_manifest() -> PackedBackup {
        let mut meta = PackedBackup::new();
        meta.cluster_id = 8;
        meta.backup_ts = 100;
        meta.content_bucket = "source-bucket".to_owned();
        meta.shards.push(snapshot());
        for id in [11, 12] {
            let mut file = FileRef::new();
            file.file_id = id;
            file.file_type = FileType::Sst as u32;
            file.file_abs_path = format!("source-prefix/new_tables/{id}.sst");
            meta.content_file_refs.push(file);
        }
        meta
    }

    #[test]
    fn test_packed_roots_preserve_foreign_bucket_and_overlay_keys() {
        let dfs = InMemFs::default();
        let meta = packed_manifest();
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12]
                .into_iter()
                .map(|id| RetainedSstObject {
                    bucket: "source-bucket".to_owned(),
                    key: format!("source-prefix/new_tables/{id}.sst"),
                })
                .collect()
        );
    }

    #[test]
    fn test_packed_roots_reject_missing_locations_and_resolve_unpacked_files() {
        let dfs = InMemFs::default();
        let mut meta = packed_manifest();
        meta.content_file_refs.pop();
        packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.content_file_refs.clear();
        meta.unpacked = true;
        packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.cluster_id = 7;
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12].into_iter().map(|id| local_sst(&dfs, id)).collect()
        );
    }

    #[test]
    fn test_unpacked_roots_include_snapshot_parent_ssts() {
        let dfs = InMemFs::default();
        let mut meta = packed_manifest();
        meta.cluster_id = 7;
        meta.unpacked = true;
        meta.content_file_refs.clear();
        let mut parent = snapshot();
        parent.mut_snapshot().mut_l0_creates()[0].id = 14;
        meta.shards[0].set_parent(parent);
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12, 14]
                .into_iter()
                .map(|id| local_sst(&dfs, id))
                .collect()
        );
    }

    #[test]
    fn test_manifest_cache_requires_matching_nonempty_etag() {
        let mut object = ListObjectContent {
            etag: "first".to_owned(),
            size: 100,
            ..Default::default()
        };
        let cached = CachedManifest {
            etag: object.etag.clone(),
            last_modified: object.last_modified.clone(),
            size: object.size,
            roots: Arc::new(HashSet::new()),
        };
        assert!(cached.matches(&object));
        object.etag = "second".to_owned();
        assert!(!cached.matches(&object));
        object.etag.clear();
        assert!(!cached.matches(&object));
        check_backup_page_progress("previous", true, None).unwrap_err();
        check_backup_page_progress("previous", true, Some("previous")).unwrap_err();
    }
}

/// Bounds how long a stopped backup owner can block GC without renewal.
pub const SERVICE_SAFE_POINT_TTL: Duration = Duration::from_secs(12 * 60 * 60);

/// Identifies a backup owner's service barrier in PD. This value owns no task
/// or lease; dropping it does not remove the barrier.
#[derive(Clone, Copy, Debug)]
pub enum GcService {
    /// A cluster-wide service safe point.
    Cluster { name: &'static str },
    /// A service safe point scoped to one keyspace.
    Keyspace {
        name: &'static str,
        keyspace_id: u32,
    },
}

impl GcService {
    /// Pins the earliest available boundary, reclaiming any surviving barrier.
    /// Only initialization adopts PD's newer boundary when history is
    /// unavailable.
    pub async fn pin(self, pd: &dyn PdClient) -> Result<u64> {
        let mut safe_point = match self {
            Self::Cluster { .. } => pd.get_gc_safe_point().await?,
            // Probe from the earliest nonzero timestamp for a keyspace barrier.
            Self::Keyspace { .. } => 1,
        };
        loop {
            match self.update(pd, safe_point).await {
                Ok(()) => {
                    info!("backup service safe point pinned"; "service" => ?self, "safepoint" => safe_point);
                    return Ok(safe_point);
                }
                Err(Error::PdError(pd_client::Error::UnsafeServiceGcSafePoint {
                    current_minimal,
                    ..
                })) => {
                    safe_point = current_minimal.into_inner();
                    info!("backup service safe point advanced before it was pinned";
                        "service" => ?self, "current" => safe_point);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Renews or advances a barrier with the shared TTL. A lost boundary is
    /// returned as an error so callers cannot silently accept a history gap.
    pub async fn update(self, pd: &dyn PdClient, safe_point: u64) -> Result<()> {
        self.set(pd, safe_point, SERVICE_SAFE_POINT_TTL).await
    }

    /// Explicitly releases the owner's barrier without affecting other
    /// services.
    pub async fn remove(self, pd: &dyn PdClient) -> Result<()> {
        self.set(pd, u64::MAX, Duration::ZERO).await
    }

    async fn set(self, pd: &dyn PdClient, safe_point: u64, ttl: Duration) -> Result<()> {
        match self {
            Self::Cluster { name } => {
                pd.update_service_safe_point(name.to_owned(), safe_point.into(), ttl)
                    .await?;
            }
            Self::Keyspace { name, keyspace_id } => {
                pd.update_keyspace_service_safe_point(
                    keyspace_id,
                    name.to_owned(),
                    safe_point.into(),
                    ttl,
                )
                .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod service_safe_point_tests {
    use futures::executor::block_on;
    use test_pd_client::TestPdClient;

    #[test]
    fn test_gc_cluster_pin_reclaims_existing_service_boundary() {
        test_util::init_log_for_test();
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        pd.set_gc_safe_point(1000).unwrap();
        let service = super::GcService::Cluster { name: "test_gc" };
        assert_eq!(block_on(service.pin(&pd)).unwrap(), 1000);
        block_on(service.update(&pd, 2000)).unwrap();
        assert_eq!(block_on(service.pin(&pd)).unwrap(), 2000);
    }
}
