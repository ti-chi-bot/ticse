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
    cmp::Reverse, collections::HashSet, fmt, future::Future, ops::RangeInclusive, path::Path,
    str::FromStr,
};

use bytes::Bytes;
use engine_traits::ListObjectContent;
use futures::{Stream, stream};
use itertools::Itertools;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options, RAFT_LOG_SEGMENT_META_PREFIX},
};
use kvproto::metapb;
use protobuf::Message;
use raft::eraftpb::Entry;
use rfenginepb::{
    InitialSnapshot, RaftLogBackupMeta, RaftLogSegmentBlockRef,
    RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta,
};
use rfstore::store::{needs_preprocess, peer_storage::decode_snap_data, raft_log_backup::format};
use txn_types::Key;

use super::decode_error_source;
use crate::{
    common::{DfsObject, check_backup_page_progress},
    error::{RaftLogBackupError, Result},
};

const LIST_PAGE_SIZE: u32 = 1_000;
const BACKUP_DIR: &str = "raft_log_backup";

/// Identifies a Raft-log manifest independently of the DFS namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupMetaRef {
    /// Source keyspace recorded in the manifest name.
    pub keyspace_id: u32,
    /// Full TSO, including logical bits.
    pub backup_ts: u64,
}

impl BackupMetaRef {
    /// Selects one manifest by keyspace and full backup timestamp.
    pub fn new(keyspace_id: u32, backup_ts: u64) -> Self {
        Self {
            keyspace_id,
            backup_ts,
        }
    }

    pub(super) fn object_key(&self, prefix: &str) -> String {
        format!("{}{self}", backup_root(prefix))
    }
}

fn backup_root(prefix: &str) -> String {
    Path::new(prefix)
        .join(BACKUP_DIR)
        .join("")
        .display()
        .to_string()
}

/// The relative name is part of the worker's backup query and restore API.
impl fmt::Display for BackupMetaRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "k{:016X}/{:016X}.meta", self.keyspace_id, self.backup_ts)
    }
}

impl FromStr for BackupMetaRef {
    type Err = &'static str;

    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        const INVALID: &str = "invalid Raft-log backup name";
        let (keyspace, ts) = name
            .strip_prefix('k')
            .and_then(|s| s.strip_suffix(".meta"))
            .and_then(|s| s.split_once('/'))
            .ok_or(INVALID)?;
        // Only accept canonical keys: a listed reference must read back the
        // same object when the storage adapter formats it.
        for field in [keyspace, ts] {
            if field.len() != 16
                || !field
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'A'..=b'F'))
            {
                return Err(INVALID);
            }
        }
        let keyspace_id = u32::from_str_radix(keyspace, 16).map_err(|_| INVALID)?;
        if keyspace_id > api_version::api_v2::MAX_KEYSPACE_ID {
            return Err(INVALID);
        }
        let backup_ts = u64::from_str_radix(ts, 16).map_err(|_| INVALID)?;
        Ok(Self::new(keyspace_id, backup_ts))
    }
}

/// Selects which Raft-log manifests to list.
#[derive(Default)]
pub enum EnumerateBackupMetasOptions {
    /// List every keyspace's manifests.
    #[default]
    All,
    /// List one keyspace's manifests from the given timestamp, inclusively.
    Keyspace { keyspace_id: u32, min_ts: u64 },
}

/// Object-store operations specific to Raft-log backup archives.
pub trait BackupStorageExt: Dfs {
    /// Lists segment metadata IDs in ascending order from `min_id` inclusive.
    /// Unrelated keys are ignored. A listing error ends the stream.
    fn enumerate_segment_metas(&self, min_id: u64) -> impl Stream<Item = Result<u64>> + Send + '_;

    /// Lists published manifests in DFS order.
    fn enumerate_backup_metas(
        &self,
        opt: EnumerateBackupMetasOptions,
    ) -> impl Stream<Item = Result<DfsObject<BackupMetaRef>>> + Send + '_;

    /// Reads the exact manifest and validates its published timestamp.
    fn read_backup_meta<'a>(
        &'a self,
        backup: &'a BackupMetaRef,
    ) -> impl Future<Output = Result<RaftLogBackupMeta>> + Send + 'a;

    /// Publishes a manifest under its keyspace and full backup timestamp.
    fn write_backup_meta<'a>(
        &'a self,
        keyspace_id: u32,
        meta: &'a RaftLogBackupMeta,
    ) -> impl Future<Output = Result<BackupMetaRef>> + Send + 'a;
}

impl<T: Dfs + ?Sized> BackupStorageExt for T {
    fn enumerate_segment_metas(&self, min_id: u64) -> impl Stream<Item = Result<u64>> + Send + '_ {
        async_stream::try_stream! {
            let root = format!("{}/{RAFT_LOG_SEGMENT_META_PREFIX}", self.get_prefix());
            // LIST excludes its cursor. The bare ID sorts just before the .meta key.
            let mut cursor = Some(format!("{min_id:016x}"));
            while let Some(start) = cursor {
                let (objects, has_more, next) = self
                    .list(&start, Some(RAFT_LOG_SEGMENT_META_PREFIX), Some(LIST_PAGE_SIZE))
                    .await?;
                check_backup_page_progress(&start, has_more, next.as_deref())?;
                for object in objects {
                    if let Some(id) = object.key.strip_prefix(&root).and_then(segment_meta_id) {
                        yield id;
                    }
                }
                cursor = next;
            }
        }
    }

    fn enumerate_backup_metas(
        &self,
        opt: EnumerateBackupMetasOptions,
    ) -> impl Stream<Item = Result<DfsObject<BackupMetaRef>>> + Send + '_ {
        let scan_all = matches!(opt, EnumerateBackupMetasOptions::All);
        let (prefix, start_after) = match opt {
            EnumerateBackupMetasOptions::All => (format!("{BACKUP_DIR}/"), String::new()),
            EnumerateBackupMetasOptions::Keyspace {
                keyspace_id,
                min_ts,
            } => {
                // Omitting the suffix includes a manifest at the exact timestamp.
                let prefix = format!("{BACKUP_DIR}/k{keyspace_id:016X}/");
                (prefix, format!("{min_ts:016X}"))
            }
        };
        let root = backup_root(&self.get_prefix());
        let page = std::vec::IntoIter::<ListObjectContent>::default();
        stream::try_unfold(
            (prefix, root, Some(start_after), page),
            move |(prefix, root, mut cursor, mut page)| async move {
                loop {
                    for object in page.by_ref() {
                        let parsed = object
                            .key
                            .strip_prefix(&root)
                            .and_then(|name| Some((name, name.parse::<BackupMetaRef>().ok()?)));
                        let Some((name, value)) = parsed else {
                            // A full GC scan must not silently drop a potential SST root.
                            if scan_all && object.key.ends_with(".meta") {
                                return Err(RaftLogBackupError::InvalidArchive(format!(
                                    "invalid Raft-log manifest name: {}",
                                    object.key
                                ))
                                .into());
                            }
                            continue;
                        };
                        let manifest = DfsObject {
                            name: name.to_owned(),
                            last_modified: object.last_modified,
                            value,
                        };
                        return Ok(Some((manifest, (prefix, root, cursor, page))));
                    }
                    let Some(start) = cursor else {
                        return Ok(None);
                    };
                    let (objects, has_more, next) = self
                        .list(&start, Some(&prefix), Some(LIST_PAGE_SIZE))
                        .await?;
                    check_backup_page_progress(&start, has_more, next.as_deref())?;
                    cursor = next;
                    page = objects.into_iter();
                }
            },
        )
    }

    async fn read_backup_meta<'a>(
        &'a self,
        backup: &'a BackupMetaRef,
    ) -> Result<RaftLogBackupMeta> {
        let key = backup.object_key(&self.get_prefix());
        let data = self
            .get_object(key.clone(), key, Default::default())
            .await?;
        let meta: RaftLogBackupMeta = protobuf::parse_from_bytes(&data).map_err(|err| {
            super::archive_read_error(format!("manifest {backup}"), Box::new(err))
        })?;
        if meta.version != RaftLogBackupMeta::VERSION {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "unsupported raft log backup manifest version {}",
                meta.version
            ))
            .into());
        }
        if meta.backup_ts != backup.backup_ts {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "manifest {backup} contains backup timestamp {}",
                meta.backup_ts
            ))
            .into());
        }
        Ok(meta)
    }

    async fn write_backup_meta<'a>(
        &'a self,
        keyspace_id: u32,
        meta: &'a RaftLogBackupMeta,
    ) -> Result<BackupMetaRef> {
        let backup = BackupMetaRef::new(keyspace_id, meta.backup_ts);
        let key = backup.object_key(&self.get_prefix());
        let data = tikv_util::box_try!(meta.write_to_bytes());
        self.put_object(key.clone(), data.into(), key).await?;
        Ok(backup)
    }
}

// Only canonical names preserve numeric order and round-trip through file_key.
fn segment_meta_id(name: &str) -> Option<u64> {
    let id = name.strip_suffix(".meta")?;
    if id.len() != 16 || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    u64::from_str_radix(id, 16).ok()
}

pub(super) fn decode_initial_snapshot(
    snapshot: &InitialSnapshot,
) -> Result<(metapb::Region, kvenginepb::ChangeSet)> {
    decode_snap_data(snapshot.get_snapshot_data()).map_err(|source| {
        RaftLogBackupError::Decode {
            context: format!("initial snapshot at index {}", snapshot.index),
            source: decode_error_source(source),
        }
        .into()
    })
}

/// Replay inputs for one Region, excluding the export's dependency list.
pub(super) struct RegionSource {
    pub(super) region_id: u64,
    pub(super) target: u64,
    pub(super) logs: ContinuousLogBlocks,
    epoch_version: u64,
    start_key: Key,
    end_key: Key,
    snapshot: InitialSnapshot,
}

impl RegionSource {
    pub(super) fn new(
        meta: RegionMeta,
        snapshot: InitialSnapshot,
        logs: ContinuousLogBlocks,
    ) -> Self {
        Self {
            region_id: meta.region_id,
            target: meta.get_state().replay_index(),
            logs,
            epoch_version: meta.epoch_version,
            start_key: Key::from_encoded(meta.start_key.into()),
            end_key: Key::from_encoded(meta.end_key.into()),
            snapshot,
        }
    }

    pub(super) fn snapshot_index(&self) -> u64 {
        self.snapshot.index
    }

    /// Decode only when the Region is admitted to replay. Building all shard
    /// layouts during manifest resolution would retain them across downloads.
    pub(super) fn extract_snapshot(&self, store_id: u64) -> Result<(metapb::Region, ShardMeta)> {
        let (region, change_set) = decode_initial_snapshot(&self.snapshot)?;
        if self.region_id != region.id
            || self.epoch_version != region.get_region_epoch().version
            || self.start_key.as_encoded() != region.get_start_key()
            || self.end_key.as_encoded() != region.get_end_key()
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "region {} has mismatched backup metadata",
                self.region_id
            ))
            .into());
        }
        let mut meta = ShardMeta::new(store_id, &change_set);
        if meta.data_sequence != self.snapshot.index {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "region {} snapshot index {} differs from data sequence {}",
                self.region_id, self.snapshot.index, meta.data_sequence,
            ))
            .into());
        }
        // Initial snapshots are self-contained. Their source lineage is only needed
        // to reconstruct unflushed children and is outside this restore's input.
        meta.parent = None;
        Ok((region, meta))
    }
}

/// A continuous Raft index range certified by every requested block type
/// for one Region. Empty payloads still certify their descriptor's range.
#[derive(Default)]
pub(super) struct ContinuousLogBlocks {
    block_refs: Vec<BlockRef>,
}

impl ContinuousLogBlocks {
    /// Every group must certify the same interval, even if its block
    /// boundaries differ from those of the other groups.
    pub(super) fn of(
        block_refs: impl IntoIterator<Item = BlockRef>,
        required: HashSet<BlockEntryType>,
    ) -> Result<Self> {
        let mut groups = block_refs
            .into_iter()
            .into_group_map_by(|block_ref| block_ref.descriptor.entry_type);
        let mut result = Self::default();
        for kind in required {
            let group = groups.remove(&kind).unwrap_or_default();
            let selected = Self::verified(group, kind)?;
            if let Some(expected) = result.range() {
                let actual = selected.range().unwrap();
                if actual != expected {
                    return Err(RaftLogBackupError::IncompleteBackup(format!(
                        "Region {} has {kind:?} coverage {actual:?}, expected {expected:?}",
                        selected.block_refs[0].descriptor.region_id
                    ))
                    .into());
                }
            }
            result.block_refs.extend(selected.block_refs);
        }
        Ok(result)
    }

    /// Keeps whole blocks that extend coverage and rejects gaps.
    fn verified(mut group: Vec<BlockRef>, kind: BlockEntryType) -> Result<Self> {
        group.sort_unstable_by_key(|block_ref| {
            (
                *block_ref.log_range.start(),
                Reverse(*block_ref.log_range.end()),
            )
        });
        let mut selected = Vec::with_capacity(group.len());
        let mut block_refs = group.into_iter();
        let first = block_refs.next().ok_or_else(|| {
            RaftLogBackupError::IncompleteBackup(format!("missing {kind:?} blocks"))
        })?;
        let mut covered = *first.log_range.end();
        selected.push(first);
        for block_ref in block_refs {
            let end = *block_ref.log_range.end();
            if end <= covered {
                continue;
            }
            if *block_ref.log_range.start() > covered + 1 {
                return Err(RaftLogBackupError::IncompleteBackup(format!(
                    "Region {} has a gap in {kind:?} coverage after {covered}, next block starts at {}",
                    block_ref.descriptor.region_id, block_ref.log_range.start()
                ))
                .into());
            }
            covered = end;
            selected.push(block_ref);
        }
        Ok(Self {
            block_refs: selected,
        })
    }

    fn range(&self) -> Option<RangeInclusive<u64>> {
        Some(*self.block_refs.first()?.log_range.start()..=*self.block_refs.last()?.log_range.end())
    }

    /// Checks both inclusive bounds of the requested replay interval.
    pub(super) fn ensure_contains(&self, start: u64, end: u64) -> Result<()> {
        let range = self.range().ok_or_else(|| {
            RaftLogBackupError::IncompleteBackup(format!("missing blocks for {start}..={end}"))
        })?;
        if !range.contains(&start) || !range.contains(&end) {
            return Err(RaftLogBackupError::IncompleteBackup(format!(
                "Region {} covers {range:?}, expected {start}..={end}",
                self.block_refs[0].descriptor.region_id
            ))
            .into());
        }
        Ok(())
    }

    /// Yields whole blocks of the requested types that overlap [start, end].
    pub(super) fn blocks(
        &self,
        start: u64,
        end: u64,
        kinds: HashSet<BlockEntryType>,
    ) -> impl Iterator<Item = BlockRef> + '_ {
        self.block_refs
            .iter()
            .filter(move |block_ref| {
                kinds.contains(&block_ref.descriptor.entry_type) && block_ref.overlaps(start, end)
            })
            .cloned()
    }
}

/// A reference to a compressed block and the Raft indexes selected for replay.
#[derive(Clone)]
pub(super) struct BlockRef {
    pub(super) segment_id: u64,
    compression_type: u32,
    descriptor: RaftLogSegmentBlockRef,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    pub(super) log_range: RangeInclusive<u64>,
}

impl BlockRef {
    pub(super) fn new(
        segment_id: u64,
        compression_type: u32,
        descriptor: RaftLogSegmentBlockRef,
        log_range: RangeInclusive<u64>,
    ) -> Result<Self> {
        if descriptor.entry_type == BlockEntryType::Invalid {
            return Err(
                RaftLogBackupError::InvalidArchive("invalid block entry type".into()).into(),
            );
        }
        Ok(Self {
            segment_id,
            compression_type,
            descriptor,
            log_range,
        })
    }

    fn overlaps(&self, start: u64, end: u64) -> bool {
        start.max(*self.log_range.start()) <= end.min(*self.log_range.end())
    }

    pub(super) fn has_payload(&self, range: &RangeInclusive<u64>) -> bool {
        self.descriptor.compressed_length != 0
            && self.descriptor.last_payload_index >= *range.start()
            && self.descriptor.first_payload_index <= *range.end()
    }

    fn end_offset(&self) -> Result<u64> {
        // Corrupt archive offsets can overflow the end of the requested block.
        let start = self.descriptor.compressed_offset;
        start
            .checked_add(self.descriptor.compressed_length)
            .ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "data file {} block range overflows: offset {start}, length {}",
                    self.segment_id, self.descriptor.compressed_length,
                ))
            })
            .map_err(Into::into)
    }

    /// Reads, verifies and decodes the selected part of a tail block.
    pub(super) async fn read_entries(
        &self,
        dfs: &dyn Dfs,
        range: &RangeInclusive<u64>,
    ) -> Result<Vec<Entry>> {
        if !self.has_payload(range) {
            return Ok(Vec::new());
        }
        let data = dfs
            .read_file(
                self.segment_id,
                Options::default()
                    .with_type(FileType::RaftLogSegment)
                    .with_start_off(self.descriptor.compressed_offset)
                    .with_end_off(self.end_offset()?),
            )
            .await?;
        self.decode(&data, range)
    }

    fn decode(&self, data: &[u8], range: &RangeInclusive<u64>) -> Result<Vec<Entry>> {
        let mut entries =
            format::decode_region_block(data, self.compression_type, self.descriptor.checksum)
                .map_err(|source| RaftLogBackupError::Decode {
                    context: format!(
                        "segment data file {}, region {}",
                        self.segment_id, self.descriptor.region_id
                    ),
                    source,
                })?;
        // A corrupt block must not bypass preprocessing or introduce out-of-range
        // entries.
        let preprocess = self.descriptor.entry_type == BlockEntryType::Preprocess;
        if entries.iter().any(|entry| {
            entry.index < self.descriptor.first_index
                || entry.index > self.descriptor.last_index
                || needs_preprocess(entry) != preprocess
        }) || entries
            .windows(2)
            .any(|pair| pair[0].index >= pair[1].index)
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "invalid block in file {}, region {}",
                self.segment_id, self.descriptor.region_id,
            ))
            .into());
        }
        entries.retain(|entry| range.contains(&entry.index));
        Ok(entries)
    }
}

/// A first-pass block sharing the compressed buffer of its segment.
pub(super) struct CompressedBlock {
    pub(super) block_ref: BlockRef,
    bytes: Bytes,
}

impl CompressedBlock {
    pub(super) fn region_id(&self) -> u64 {
        self.block_ref.descriptor.region_id
    }

    pub(super) fn into_entries(self) -> Result<Vec<Entry>> {
        self.block_ref
            .decode(&self.bytes, &self.block_ref.log_range)
    }
}

/// Reads the preprocess prefix through the last selected payload in one
/// request. The writer places every preprocess block before the ordinary
/// blocks.
pub(super) async fn read_preprocess_batch(
    dfs: &dyn Dfs,
    segment_id: u64,
    block_refs: Vec<BlockRef>,
) -> Result<Vec<CompressedBlock>> {
    let mut end = 0;
    for block_ref in &block_refs {
        end = end.max(block_ref.end_offset()?);
    }
    let prefix = dfs
        .read_file(
            segment_id,
            Options::default()
                .with_type(FileType::RaftLogSegment)
                .with_end_off(end),
        )
        .await?;
    // A short range response cannot contain all the selected block slices.
    if prefix.len() as u64 != end {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "segment {segment_id} preprocess prefix: expected {end} bytes, got {}",
            prefix.len()
        ))
        .into());
    }
    Ok(block_refs
        .into_iter()
        .map(|block_ref| {
            let start = block_ref.descriptor.compressed_offset as usize;
            let bytes =
                prefix.slice(start..start + block_ref.descriptor.compressed_length as usize);
            CompressedBlock { block_ref, bytes }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use kvengine::dfs::{FileType::RaftLogSegmentMeta, new_dfs_from_config};
    use rfstore::store::raft_log_backup::testing::history::History;
    use test_cloud_server::oss::prepare_dfs;

    use super::*;
    use crate::raft_log_backup::{
        ResolvedBackupMeta,
        testing::{exporter, region},
    };

    #[test]
    fn test_discovery_reads_metadata_once_across_snapshot_and_log_loading() {
        let (path, oss, config) = prepare_dfs("raft-group-archive");
        let object_root = path.path().join("oss").join(&config.s3_bucket);
        let dfs = new_dfs_from_config(config);
        let (active, shard) = region(11);
        let (idle, base) = region(22);
        let worker = exporter(dfs.clone(), [&active, &idle]);

        // Only the idle Region's snapshot is needed before the first replay tail.
        let earlier = worker.capture(vec![worker.seed_with_meta(
            &idle,
            &base,
            base.data_sequence,
            &[],
        )]);
        let gap = earlier.segment_meta_id_upper_bound;
        let rt = dfs.get_runtime();
        rt.block_on(dfs.create(
            gap,
            Bytes::from_static(b"unrelated"),
            Options::default().with_type(RaftLogSegmentMeta),
        ))
        .unwrap();

        // The active Region needs the same segment for its snapshot and tail.
        let (_, entries) = History::new(dfs.clone(), &active, 6, 5)
            .put(b"a", b"one", 10..11)
            .put(b"b", b"two", 12..13)
            .put(b"c", b"three", 14..15)
            .into_entries();
        let mut meta = worker.capture(vec![worker.seed_with_meta(&active, &shard, 8, &entries)]);
        meta.regions.push(earlier.regions.into_vec().pop().unwrap());

        let read_bytes =
            |id| oss.read_bytes_stats_for_path(&dfs.file_key(id, RaftLogSegmentMeta)) as u64;
        rt.block_on(async {
            let meta_ids: Vec<_> = meta
                .regions
                .iter()
                .map(|region| region.get_state().get_initial_snapshot().segment_meta_id)
                .collect();
            let resolved = ResolvedBackupMeta::resolve(dfs.as_ref(), meta, 2)
                .await
                .unwrap();
            for source in &resolved.sources {
                source.extract_snapshot(1).unwrap();
            }
            assert_eq!(oss.read_bytes_stats_for_path("raft_log/segments/"), 0);
            let mut actual = Vec::new();
            for source in resolved.sources {
                for block in source.logs.blocks(6, 8, [BlockEntryType::Ordinary].into()) {
                    actual.extend(
                        block
                            .read_entries(dfs.as_ref(), &block.log_range)
                            .await
                            .unwrap(),
                    );
                }
            }
            assert_eq!(actual, entries);

            assert_eq!(read_bytes(gap), 0);
            for id in meta_ids {
                let key = dfs.file_key(id, RaftLogSegmentMeta);
                assert_eq!(
                    read_bytes(id),
                    object_root.join(key).metadata().unwrap().len()
                );
            }
        });
    }

    #[rstest::rstest]
    #[case::tail_excludes_upper_bound(true)]
    #[case::complete_snapshot_skips_unreferenced_segment(false)]
    fn test_restore_skips_unneeded_corrupt_metadata(#[case] with_tail: bool) {
        let (_path, oss, config) = prepare_dfs("raft-group-archive");
        let dfs = new_dfs_from_config(config);
        let (region, shard) = region(11);
        let worker = exporter(dfs.clone(), [&region]);
        let (_, entries) = History::new(dfs.clone(), &region, 6, 5)
            .put(b"a", b"value", 10..11)
            .into_entries();
        let entries = if with_tail { &entries[..] } else { &[] };
        let target = shard.data_sequence + entries.len() as u64;
        let mut meta = worker.capture(vec![
            worker.seed_with_meta(&region, &shard, target, entries),
        ]);
        let corrupt = meta.segment_meta_id_upper_bound;
        if !with_tail {
            // Even an object inside the bound is irrelevant for snapshot-only restore.
            meta.segment_meta_id_upper_bound += 1;
        }
        let rt = dfs.get_runtime();
        rt.block_on(dfs.create(
            corrupt,
            Bytes::from_static(b"corrupt"),
            Options::default().with_type(RaftLogSegmentMeta),
        ))
        .unwrap();
        // Exercise the persisted manifest and the default keyspace's empty start key.
        let backup = rt.block_on(dfs.write_backup_meta(0, &meta)).unwrap();
        let resolved = rt
            .block_on(ResolvedBackupMeta::load(dfs.as_ref(), &backup, 2))
            .unwrap();
        assert_eq!(resolved.sources[0].logs.range().is_some(), with_tail);
        assert_eq!(
            oss.read_bytes_stats_for_path(&dfs.file_key(corrupt, RaftLogSegmentMeta)),
            0
        );
    }

    #[test]
    fn test_segment_meta_listing_skips_unrelated_keys_across_pages() {
        let (path, oss, mut config) = prepare_dfs("raft-group-archive");
        config.conn_options.max_retry_count = 0;
        let object_root = path.path().join("oss").join(&config.s3_bucket);
        let dfs = new_dfs_from_config(config);

        let listing = dfs.enumerate_segment_metas(1);
        // Objects added before the first poll must appear even across LIST pages.
        let dir = object_root
            .join(dfs.get_prefix())
            .join("raft_log/segment_meta");
        std::fs::create_dir_all(&dir).unwrap();
        for id in 0..=1_001 {
            std::fs::write(object_root.join(dfs.file_key(id, RaftLogSegmentMeta)), []).unwrap();
        }

        std::fs::create_dir(dir.join("other")).unwrap();
        for name in [
            "other/0000000000000005.meta",
            "000000000000000A.meta",
            "10.meta",
            "backup.meta",
            "0000000000000003.segment",
        ] {
            std::fs::write(dir.join(name), []).unwrap();
        }

        let ids = dfs
            .get_runtime()
            .block_on(listing.try_collect::<Vec<_>>())
            .unwrap();
        assert_eq!(ids, (1..=1_001).collect::<Vec<_>>());

        // A failed second page must surface once and end the listing.
        dfs.get_runtime().block_on(async {
            let listing = dfs.enumerate_segment_metas(1);
            futures::pin_mut!(listing);
            assert_eq!(listing.try_next().await.unwrap(), Some(1));
            oss.set_fail_all(true);
            listing
                .as_mut()
                .try_collect::<Vec<_>>()
                .await
                .expect_err("the next LIST request must fail");
            oss.set_fail_all(false);
            assert_eq!(listing.try_next().await.unwrap(), None);
        });
    }
}
