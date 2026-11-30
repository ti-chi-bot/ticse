// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{cmp, collections::HashMap, iter::Iterator};

use api_version::api_v2::KEYSPACE_PREFIX_LEN;
use bytes::{Buf, Bytes};
use cloud_encryption::encryption_state_from_meta_bytes;
use file_system::IoType;
use kvenginepb::{TxnFileRef, TxnFileRefs};
use protobuf::Message;
use slog_global::info;

use crate::{
    metrics::*,
    table::{self, InnerKey, SnapVersion, TxnFile, memtable},
    util::TxnFileRefPropertyHelper,
    *,
};

/// The order in which `Engine::write` applies a batch's CFs to the writable
/// memtable, which snapshots share with apply.
///
/// A commit or rollback writes its WRITE_CF or EXTRA_CF record and removes the
/// lock in the same batch. Removing the lock last guarantees that a reader that
/// no longer sees the lock sees the record that resolved it.
const MEM_TABLE_APPLY_CF_ORDER: [usize; NUM_CFS] = [WRITE_CF, EXTRA_CF, LOCK_CF];
const _: () = assert!(MEM_TABLE_APPLY_CF_ORDER[NUM_CFS - 1] == LOCK_CF);

// IMPORTANT: All fields MUST be reset.
pub struct WriteBatch {
    shard_id: u64,
    cf_batches: [memtable::WriteBatch; NUM_CFS],
    properties: HashMap<String, Bytes>,
    prepared_txn_file: Option<TxnFile>,
    sequence: u64,
    switch_mem_table: bool,
}

impl Default for WriteBatch {
    fn default() -> Self {
        let cf_batches = [
            memtable::WriteBatch::new(),
            memtable::WriteBatch::new(),
            memtable::WriteBatch::new(),
        ];
        Self {
            shard_id: 0,
            cf_batches,
            properties: HashMap::new(),
            prepared_txn_file: None,
            sequence: 0,
            switch_mem_table: false,
        }
    }
}

impl WriteBatch {
    pub fn reset(&mut self, shard_id: u64) {
        for wb in &mut self.cf_batches {
            wb.reset();
        }
        self.shard_id = shard_id;
        self.properties.clear();
        self.prepared_txn_file = None;
        self.sequence = 0;
        self.switch_mem_table = false;
    }

    #[cfg(any(test, feature = "testexport"))]
    #[allow(dead_code)]
    pub(crate) fn new(shard_id: u64) -> Self {
        let mut wb = Self::default();
        wb.shard_id = shard_id;
        wb
    }

    pub fn put(
        &mut self,
        cf: usize,
        key: &[u8],
        val: &[u8],
        meta: u8,
        user_meta: &[u8],
        version: u64,
    ) {
        self.validate_version(cf, version);
        let inner_key = InnerKey::from_outer_key(key);
        self.get_cf_mut(cf)
            .put(inner_key, meta, user_meta, version, val);
    }

    fn validate_version(&self, cf: usize, version: u64) {
        if CF_MANAGED[cf] {
            if version == 0 {
                panic!("version is zero for managed CF")
            }
        } else if version != 0 {
            panic!("version is not zero for not managed CF")
        }
    }

    pub fn delete(&mut self, cf: usize, key: &[u8], version: u64) {
        let inner_key = InnerKey::from_outer_key(key);
        self.delete_with_inner_key(cf, inner_key, version);
    }

    #[inline]
    pub fn delete_with_inner_key(&mut self, cf: usize, inner_key: InnerKey<'_>, version: u64) {
        self.validate_version(cf, version);
        self.get_cf_mut(cf)
            .put(inner_key, table::BIT_DELETE, &[], version, &[]);
    }

    pub fn set_property(&mut self, key: &str, val: &[u8]) {
        self.properties
            .insert(key.to_string(), Bytes::copy_from_slice(val));
    }

    /// Attaches a prepared txn file to this write batch so `Engine::write()`
    /// can consume it without reloading chunks from `TxnChunkManager`.
    pub fn set_prepared_txn_file(&mut self, txn_file: TxnFile) {
        self.prepared_txn_file = Some(txn_file);
    }

    /// Takes the attached prepared txn file, if any.
    pub fn take_prepared_txn_file(&mut self) -> Option<TxnFile> {
        self.prepared_txn_file.take()
    }

    pub fn get_property(&self, key: &str) -> Option<&Bytes> {
        self.properties.get(key)
    }

    pub fn set_sequence(&mut self, seq: u64) {
        self.sequence = seq;
    }

    pub fn set_switch_mem_table(&mut self) {
        self.switch_mem_table = true;
    }

    pub fn num_entries(&self) -> usize {
        let mut num = 0;
        for wb in &self.cf_batches {
            num += wb.len();
        }
        num
    }

    pub fn size(&self) -> usize {
        let mut size = 0;
        for wb in &self.cf_batches {
            size += wb.size();
        }
        size
    }

    pub fn get_cf_mut(&mut self, cf: usize) -> &mut memtable::WriteBatch {
        &mut self.cf_batches[cf]
    }

    pub fn get_cf(&self, cf: usize) -> &memtable::WriteBatch {
        &self.cf_batches[cf]
    }

    pub fn cf_len(&self, cf: usize) -> usize {
        self.cf_batches[cf].len()
    }
}

impl Engine {
    // `force`: Should be set to `true` during split/merge, to help initial flush
    // get the properties need to be flush.
    // See https://github.com/tidbcloud/cloud-storage-engine/issues/1553.
    pub fn switch_mem_table(
        &self,
        shard: &Shard,
        snap_version: SnapVersion,
        force: bool,
        write_sequence: u64,
    ) {
        let data = shard.get_data();
        let mem_table = data.get_writable_mem_table();
        if !force && mem_table.size() == 0 {
            return;
        }
        mem_table.set_snap_version(snap_version);
        if force {
            mem_table.set_force_switch();
        }

        // This is the single transition from writable to immutable. Crossbeam
        // flush iterators rely on the permanent seal to borrow version nodes;
        // Arena treats it as a no-op.
        mem_table.seal();

        #[cfg(feature = "debug-trace-mem-table")]
        if !self.opts.for_restore {
            debug::trace_switch_mem_table(&shard, &mem_table, write_sequence);
        }

        let new_tbl = mem_table.new_empty_like();
        let mut new_mem_tbls = Vec::with_capacity(data.mem_tbls.len() + 1);
        new_mem_tbls.push(new_tbl);
        new_mem_tbls.extend_from_slice(data.mem_tbls.as_slice());
        let mut builder = ShardDataBuilder::new(data.clone());
        builder.set_mem_tbls(new_mem_tbls);
        let new_data = builder.build();
        new_data.refresh_for_limiter(&shard.tag());
        shard.set_data(new_data);
        info!(
            "shard {} switch mem-table snap_version {}, size {}, force {}, write_seq {}",
            shard.tag(),
            snap_version,
            mem_table.size(),
            force,
            write_sequence,
        );
        let props = shard.properties.to_pb(shard.id);
        mem_table.set_properties(props);
    }

    // Return `None` when mem table is switched.
    // `_custom_log` is for debug trace only.
    pub fn write(
        &self,
        wb: &mut WriteBatch,
        custom_log: &[u8],
    ) -> Option<(
        u64,   // mem_tbl_size
        usize, // unpersisted_props_size
    )> {
        self.write_checked(wb, custom_log)
            .unwrap_or_else(|err| panic!("kvengine write failed: {}", err))
    }

    // Return `None` when mem table is switched.
    // `_custom_log` is for debug trace only.
    pub fn write_checked(
        &self,
        wb: &mut WriteBatch,
        _custom_log: &[u8],
    ) -> Result<
        Option<(
            u64,   // mem_tbl_size
            usize, // unpersisted_props_size
        )>,
    > {
        let _t = ENGINE_WRITE_DURATION.start_timer();
        ENGINE_WRITE_FLOW.keys.observe(wb.num_entries() as f64);
        ENGINE_WRITE_FLOW.bytes.observe(wb.size() as f64);

        let shard = self.get_shard(wb.shard_id).unwrap_or_else(|| {
            let tag = ShardTag::new(self.get_engine_id(), IdVer::new(wb.shard_id, 0));
            panic!("{} unable to get shard", tag);
        });
        let sequence = wb.sequence;
        let snap_version = SnapVersion::new(shard.get_base_version(), sequence);
        self.update_write_batch_snap_version(wb, snap_version);
        let mut data = shard.get_data();
        let snap = shard.try_new_snap_access()?;
        let mut mem_tbl = data.get_writable_mem_table();
        // Publish before modifying any CF. A reader that observes a removed
        // lock must reject an older cached snapshot or cursor even while
        // write_sequence still describes the preceding batch.
        mem_tbl.begin_write(snap_version);
        for cf in MEM_TABLE_APPLY_CF_ORDER {
            mem_tbl
                .get_cf(cf)
                .put_batch(wb.get_cf_mut(cf), Some(&snap), cf);
        }
        let mut need_refresh_shard_states = false;

        // Property may be duplicated when `Shard.properties` is restored from
        // `ShardMeta.properties`, in scene of recover shard or restore snapshot. But
        // we must still apply the side effect of setting property (i.e. switch
        // mem-table), which has not been persisted. Otherwise peers of a region would
        // be inconsistent.
        let is_property_duplicated = wb.sequence <= shard.get_meta_sequence();

        let properties = std::mem::take(&mut wb.properties);
        for (k, v) in &properties {
            match k.as_str() {
                DEL_PREFIXES_KEY => {
                    // Use property value, other than merged del_prefixes, to make switch mem-table
                    // determined. As shard.get_del_prefixes() among peers may not be the same.
                    let prefix = v.chunk();
                    let mut del_prefixes = DeletePrefixes::new_with_keyspace_id(shard.keyspace_id);
                    del_prefixes.merge_prefix_in_place(prefix);
                    if del_prefixes
                        .inner_delete_bounds()
                        .any(|bound| mem_tbl.has_data_in_bound(bound))
                    {
                        info!(
                            "{} kvengine::write set_switch_mem_table for del_prefixes, prefix {:?}",
                            shard.tag(),
                            prefix
                        );
                        wb.set_switch_mem_table();
                    }
                    need_refresh_shard_states = true;

                    if !is_property_duplicated {
                        shard.merge_del_prefix(prefix);
                        shard
                            .properties
                            .set(k.as_str(), &shard.get_del_prefixes().marshal());
                    } else {
                        info!(
                            "{} kvengine::write: del_prefixes is duplicated, skip merge prefix {:?}, current del_prefixes {:?}",
                            shard.tag(),
                            prefix,
                            shard.get_del_prefixes()
                        );
                    }
                }
                TRIM_OVER_BOUND => {
                    // TODO: handle duplicated property.
                    shard.set_trim_over_bound(v.chunk());
                    need_refresh_shard_states = true;
                    shard.properties.set(k.as_str(), v.chunk());
                }
                MANUAL_MAJOR_COMPACTION => {
                    shard.set_manual_major_compaction(v.chunk());
                    need_refresh_shard_states = true;
                    shard.properties.set(k.as_str(), v.chunk());
                }
                TXN_FILE_REF => {
                    self.write_txn_file_ref(&shard, wb, v.chunk());
                    need_refresh_shard_states = true;

                    data = shard.get_data();
                    mem_tbl = data.get_writable_mem_table();
                }
                ENCRYPTION_META_KEY => {
                    if v.is_empty() {
                        // NOTE: In the normal raft ChangeSet flow, empty encryption meta should
                        // be rejected at preprocess stage
                        warn!(
                            "{} kvengine::write: empty encryption meta bytes, clear current encryption key",
                            shard.tag()
                        );
                        self.encryption_key_manager
                            .deregister_current_key_for_shard(shard.id);
                        continue;
                    } else {
                        let key_state = encryption_state_from_meta_bytes(
                            self.encryption_key_manager.clone(),
                            v.chunk(),
                            Some(shard.range.keyspace_id),
                        );
                        shard.set_encryption_state(key_state.clone());
                        let _ = self
                            .encryption_key_manager
                            .register_current_encryption_state_for_shard(shard.id, &key_state);
                    }
                    shard.properties.set(k.as_str(), v.chunk());
                }
                _ => {
                    shard.properties.set(k.as_str(), v.chunk());
                }
            }

            if is_property_must_persist(k.as_str()) {
                mem_tbl.add_unpersisted_props_size(k.len() + v.len());
            }
        }
        wb.properties = properties; // restore properties for apply observer.
        if need_refresh_shard_states {
            self.refresh_shard_states(&shard);
        }
        fail::fail_point!("kvengine_before_publish_write_sequence");
        store_u64(&shard.write_sequence, wb.sequence);
        mem_tbl.finish_write(snap_version);
        let mut size = mem_tbl.size();
        let skip_list_entries = mem_tbl.skip_list_entries();
        if data.prepend_keyspace_id().is_some() {
            size += (skip_list_entries * KEYSPACE_PREFIX_LEN) as u64;
        }
        let unpersisted_props_size = mem_tbl.unpersisted_props_size();

        #[cfg(feature = "debug-trace-mem-table")]
        if !self.opts.for_restore {
            debug::trace_write_mem_table(&shard, &mem_tbl, size, wb.sequence, _custom_log);
        }

        let write_result = if wb.switch_mem_table || size > self.opts.max_mem_table_size {
            self.switch_mem_table(&shard, snap_version, false, wb.sequence);
            if let Err(err) = self.trigger_flush(&shard) {
                warn!("{} trigger_flush error: {:?}", shard.tag(), err);
            }
            Ok(None)
        } else {
            Ok(Some((size, unpersisted_props_size)))
        };
        // Untrack pending txn files only after the write has actually succeeded.
        // If key resolution fails before apply consumes a TxnFileRef entry, the
        // pending chunk IDs must stay protected from local-file GC for retry.
        self.cleanup_unapplied_pending_files(&shard, sequence, PendingFileType::TxnFile);
        write_result
    }

    fn write_txn_file_ref(&self, shard: &Shard, wb: &mut WriteBatch, v: &[u8]) {
        let mut txn_file_refs = TxnFileRefs::new();
        txn_file_refs.merge_from_bytes(v).unwrap();
        debug_assert_eq!(txn_file_refs.txn_file_refs.len(), 1);
        let txn_file_ref = txn_file_refs.take_txn_file_refs().pop().unwrap();
        let old_data = shard.get_data();
        let mut lock_txn_files = old_data.lock_txn_files.clone();
        let encryption_state = shard.get_encryption_state();

        let txn_file = wb.take_prepared_txn_file().unwrap_or_else(|| {
            self.txn_chunk_mgr
                .load_txn_file_from_ref(
                    shard.id,
                    shard.ver,
                    &txn_file_ref,
                    true,
                    encryption_state,
                    IoType::ForegroundWrite,
                )
                .unwrap()
        });

        let (is_commit, is_rollback) = Self::merge_txn_file_ref(shard, txn_file_ref);

        // lock txn files will be merged into ShardData.
        Self::merge_lock_txn_files(&mut lock_txn_files, &txn_file, is_commit || is_rollback);

        // commit txn files will be added to the writable mem-table.
        let mut mem_tbls = old_data.mem_tbls.clone();
        if is_commit {
            mem_tbls[0] = old_data
                .get_writable_mem_table()
                .add_write_cf_txn_files(&[txn_file]);
        }
        let mut builder = ShardDataBuilder::new(old_data);
        builder.set_mem_tbls(mem_tbls);
        builder.set_lock_txn_files(lock_txn_files);
        shard.set_data(builder.build());
    }

    fn merge_txn_file_ref(
        shard: &Shard,
        wb_ref: TxnFileRef,
    ) -> (bool /* is_commit */, bool /* is_rollback */) {
        let tag = shard.tag();
        let mut prop =
            TxnFileRefPropertyHelper::from_property(shard.get_property(TXN_FILE_REF)).unwrap();
        let (is_commit, is_rollback) = prop.merge_txn_file_ref(&tag, &wb_ref);
        shard.properties.set(TXN_FILE_REF, &prop.marshall());
        debug!("{} merge txn file ref", tag; "wb_ref" => ?wb_ref, "prop" => ?prop);
        (is_commit, is_rollback)
    }

    fn merge_lock_txn_files(
        shard_lock_txn_files: &mut Vec<TxnFile>,
        txn_file: &TxnFile,
        is_commit_or_rollback: bool,
    ) {
        if let Some(idx) = shard_lock_txn_files
            .iter()
            .position(|x| x.start_ts() == txn_file.start_ts())
        {
            if is_commit_or_rollback {
                shard_lock_txn_files.remove(idx);
            } else {
                shard_lock_txn_files[idx] = txn_file.clone()
            }
        } else {
            debug_assert!(!is_commit_or_rollback);
            shard_lock_txn_files.push(txn_file.clone());
        }
    }

    fn update_write_batch_snap_version(&self, wb: &mut WriteBatch, snap_version: SnapVersion) {
        for cf in 0..NUM_CFS {
            if !CF_MANAGED[cf] {
                wb.get_cf_mut(cf).iterate_mut(|e, _| {
                    e.version = snap_version.into_inner();
                });
            };
        }
        if let Some(txn_file_refs_bin) = wb.get_property(TXN_FILE_REF) {
            let mut txn_file_refs = TxnFileRefs::new();
            txn_file_refs.merge_from_bytes(txn_file_refs_bin).unwrap();
            for txn_file_ref in txn_file_refs.mut_txn_file_refs().iter_mut() {
                txn_file_ref.version = snap_version.into_inner();
            }
            if let Some(txn_file) = wb.take_prepared_txn_file() {
                let txn_file_ref = txn_file_refs.get_txn_file_refs().first().unwrap();
                let rebased_txn_file =
                    txn_file.clone_with_ref(txn_file_ref).unwrap_or_else(|err| {
                        panic!(
                            "shard {} failed to rebase prepared txn file: {:?}, txn_file_ref {:?}",
                            wb.shard_id, err, txn_file_ref
                        )
                    });
                wb.set_prepared_txn_file(rebased_txn_file);
            }
            wb.set_property(TXN_FILE_REF, &txn_file_refs.write_to_bytes().unwrap());
        }
    }

    pub fn flush_shard_for_restore(&self, shard: &Shard) -> Result<()> {
        let write_seq = shard.get_write_sequence();
        let meta_seq = shard.get_meta_sequence();
        let snap_ver =
            SnapVersion::new(shard.get_base_version(), cmp::max(write_seq, meta_seq) + 1);
        debug!(
            "{} flush_shard_for_restore, snap_ver: {}, base_ver: {}, write_seq: {}, meta_seq: {}",
            shard.tag(),
            snap_ver,
            shard.get_base_version(),
            write_seq,
            meta_seq,
        );

        if !shard.get_initial_flushed() {
            self.load_unloaded_tables(shard.id, shard.ver, false, IoType::Import)?;
        }
        // A secondary txn-file rollback may only update persistent properties.
        // Those changes must reach shard metadata even without any KV writes.
        let force = shard
            .get_data()
            .get_writable_mem_table()
            .unpersisted_props_size()
            != 0;
        self.switch_mem_table(shard, snap_ver, force, write_seq);
        self.set_shard_active(shard.id, true);
        self.trigger_flush(shard)
    }
}
