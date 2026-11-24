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

use std::collections::{BTreeMap, BTreeSet};

use kvengine::{ShardMeta, util::TxnFileRefPropertyHelper};
use tikv_util::box_err;

use crate::{Result, store::peer_storage::load_engine_meta_from_wb};

/// Collects durable DFS roots for the existing Store file-list endpoint.
///
/// Current applied files and pending apply files protect the online engine.
/// Persisted metadata also covers prepare work that has not started. A peer
/// whose metadata cannot be read fails the request; the caller must not use
/// partial roots for deletion.
///
/// The scan is not atomic: a peer created while it runs may be missing from
/// this response, and a peer destroyed while it runs is skipped. The caller
/// tolerates both because a file reported by any later round loses its
/// unreferenced history.
///
/// TODO: After raft-group backup lands, also retain the active export state's
/// initial snapshot files and `dependency_objects`, and the file references in
/// committed Raft entries above `min(data_persisted_log_index, exported_index)`
/// using the exporter's entry dependency extraction. Recovery and export replay
/// open those files, and they may already be absent from the current shard.
pub fn collect_dfs_gc_file_ids(
    raft: &rfengine::RfEngine,
    kv: &kvengine::Engine,
) -> Result<Vec<(u64, Vec<u64>)>> {
    let mut roots = BTreeMap::<u64, BTreeSet<u64>>::new();
    let peers = raft.get_region_peer_map();
    for (&region_id, &peer_id) in &peers {
        if region_id == 0 {
            continue;
        }
        if let Some(mut files) = collect_peer_meta_files(raft, region_id, peer_id)? {
            roots.entry(region_id).or_default().append(&mut files);
        }
    }
    // Pending files must be read before applied files: apply installs the new
    // data before removing its pending record, so this order cannot miss that
    // handoff. The safe shard walk also retains split parents during collection.
    for (id, shard) in kv.safe_collect_all_shards()? {
        let files = roots.entry(id).or_default();
        files.extend(shard.get_unapplied_pending_files());
        files.extend(shard.get_all_files());
    }
    roots
        .entry(0)
        .or_default()
        .extend(kv.get_files_in_blacklist().iter().copied());
    Ok(roots
        .into_iter()
        .map(|(id, files)| (id, files.into_iter().collect()))
        .collect())
}

/// Returns the files in one peer's persisted metadata, or `None` when the peer
/// was destroyed after the caller listed it. Destroying a peer clears its
/// states, so only a peer that is still alive must have readable metadata.
fn collect_peer_meta_files(
    raft: &rfengine::RfEngine,
    region_id: u64,
    peer_id: u64,
) -> Result<Option<BTreeSet<u64>>> {
    let mut wb = rfengine::WriteBatch::new();
    for (key, value) in raft.get_peer_all_states(peer_id, false) {
        wb.set_state(peer_id, region_id, 0, &key, &value);
    }
    let Some(meta) = load_engine_meta_from_wb(&wb, raft.get_engine_id(), peer_id) else {
        if raft.get_region_peer_map().get(&region_id) != Some(&peer_id) {
            return Ok(None);
        }
        return Err(box_err!("missing DFS GC metadata for peer {}", peer_id));
    };
    if meta.id != region_id {
        return Err(box_err!("mismatched DFS GC metadata for peer {}", peer_id));
    }
    let mut files = BTreeSet::new();
    collect_meta_files(&meta, &mut files)?;
    Ok(Some(files))
}

fn collect_meta_files(meta: &ShardMeta, files: &mut BTreeSet<u64>) -> Result<()> {
    files.extend(meta.all_files().keys().copied());
    if meta.schema.is_valid() {
        files.insert(meta.schema.file_id());
    }
    let refs = TxnFileRefPropertyHelper::from_property(meta.get_property(kvengine::TXN_FILE_REF))?;
    files.extend(refs.get_all_chunk_ids());
    if let Some(parent) = &meta.parent {
        collect_meta_files(parent, files)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use kvengine::{FileMeta, PendingFileType};

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX,
        peer_storage::{load_engine_meta, write_engine_meta},
        tests::new_test_engines,
    };

    #[test]
    fn test_collect_protects_persisted_meta_and_unapplied_files() {
        let (engines, _dir) = new_test_engines();
        // A file recorded only in persisted metadata is still a root.
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let mut file = kvenginepb::L0Create::default();
        file.id = 41;
        meta.add_file(41, FileMeta::from_l0_table(&file));
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        engines.raft.write(wb).unwrap();
        engines.kv.track_unapplied_pending_files_txn_file(
            1,
            RAFT_INIT_LOG_INDEX + 1,
            PendingFileType::TxnFile,
            vec![44],
        );

        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();

        let files = &roots.iter().find(|(id, _)| *id == 1).unwrap().1;
        for file in [41, 44] {
            assert!(files.contains(&file), "missing protected file {}", file);
        }
    }

    #[test]
    fn test_collect_fails_on_peer_without_persisted_meta() {
        let (engines, _dir) = new_test_engines();
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(1, 1, 0, rfengine::KV_ENGINE_META_KEY, &[]);
        engines.raft.write(wb).unwrap();
        assert!(load_engine_meta(&engines.raft, 1, 1).is_none());

        collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap_err();
    }

    #[test]
    fn test_collect_skips_peer_destroyed_after_it_was_listed() {
        let (engines, _dir) = new_test_engines();
        assert!(
            collect_peer_meta_files(&engines.raft, 1, 1)
                .unwrap()
                .is_some()
        );

        // Destroying a peer clears its states and truncates all of its logs.
        let mut wb = rfengine::WriteBatch::new();
        for (key, _) in engines.raft.get_peer_all_states(1, false) {
            wb.set_state(1, 1, 0, &key, &[]);
        }
        wb.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        engines.raft.write(wb).unwrap();

        // The caller listed the peer before it was destroyed.
        assert!(
            collect_peer_meta_files(&engines.raft, 1, 1)
                .unwrap()
                .is_none()
        );
    }
}
