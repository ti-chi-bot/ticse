// Copyright 2023 PingCAP, Inc.

use std::{
    collections::{HashMap, hash_map::Entry::Vacant},
    default::Default,
    sync::Arc,
};

use cloud_server::modifies_to_requests;
use dashmap::DashMap;
use file_system::IoType;
use kvengine::{Shard, UserMeta};
use kvproto::kvrpcpb;
use tikv::storage::{
    kv::{TxnFileWriteData, WriteData},
    mvcc::{CloudReader, Key, MvccTxn, TxnCommitRecord, WriteType},
};
use tikv_util::{Either, box_err, debug, info, warn};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock};
use txn_types::{Lock, LockType, ReqType, SharedLocks, TimeStamp};

use crate::{
    Result,
    common::{RawRegion, RegionMetaGetter},
    error::Error,
    restore_keyspace::RestoreDeadline,
};

// Limit the batch size to avoid exceed the size of mem tables.
// At the same time, the batch size should not be too small to reduce the
// overhead of creating applier.
const DEFAULT_TXN_BATCH_SIZE: usize = 32 * 1024 * 1024; // 32MB

#[derive(Clone)]
pub struct LockResolver {
    tag: Arc<String>,
    en: kvengine::Engine,
    shards: Arc<Vec<RawRegion>>,
    shard_meta_getter: RegionMetaGetter,
    truncate_ts: u64,
    batch_size: usize,
    txn_status: TxnStatus,
    // `cm` is actually not used but meet the requirement of `MvccTxn`.
    cm: concurrency_manager::ConcurrencyManager,
    // `apply_locks` is used to make applying process mutual exclusive for each shard. As
    // commit/rollback locks will be conflict with `load_unloaded_tbls` during
    // `check_txn_status`.
    apply_locks: ApplyLocks,
}

#[derive(Debug)]
pub struct ResolvedLocks {
    pub total_normal_locks_cnt: usize,
    pub total_lock_txn_files_cnt: usize, // Number of lock txn files resolved.
    pub resolved_shards: Vec<u64>,       // The shards that have locks which are resolved.
    pub resolved_ts: Option<TimeStamp>,
}

impl LockResolver {
    pub fn new(
        tag: &str,
        en: kvengine::Engine,
        truncate_ts: u64,
        batch_size: usize,
        shard_meta_getter: RegionMetaGetter,
    ) -> Self {
        let shards = Arc::new(Self::collect_shards(&en));
        debug!("{} collect_shards", tag; "shards" => ?shards);

        let apply_locks = ApplyLocks::default();
        let txn_status = TxnStatus {
            en: en.clone(),
            shards: shards.clone(),
            txns: Default::default(),
            apply_locks: apply_locks.clone(),
        };
        Self {
            tag: Arc::new(tag.to_string()),
            en,
            shards,
            shard_meta_getter,
            truncate_ts,
            batch_size,
            txn_status,
            cm: concurrency_manager::ConcurrencyManager::new(1.into()),
            apply_locks,
        }
    }

    /// Resolves shard locks and drains all spawned tasks before returning an
    /// error.
    pub async fn resolve_locks(&self) -> Result<ResolvedLocks> {
        self.resolve_locks_with_deadline(None).await
    }

    /// Checks the deadline before spawning shard tasks and while joining them.
    /// On failure, the caller must let the resolver abort and drain its tasks.
    pub(crate) async fn resolve_locks_with_deadline(
        &self,
        deadline: Option<RestoreDeadline>,
    ) -> Result<ResolvedLocks> {
        if let Some(deadline) = deadline {
            deadline.remaining("lock resolution")?;
        }
        let mut js = tokio::task::JoinSet::new();
        for shard in self.shards.iter() {
            let shard_id = shard.id;
            let clone = self.clone();
            js.spawn(async move { (shard_id, clone.resolve_shard(shard_id).await) });
        }
        Self::join_shard_tasks(js, self.truncate_ts, deadline).await
    }

    async fn join_shard_tasks(
        mut js: tokio::task::JoinSet<(u64, Result<(usize, usize)>)>,
        truncate_ts: u64,
        deadline: Option<RestoreDeadline>,
    ) -> Result<ResolvedLocks> {
        let mut resolved_locks = ResolvedLocks {
            total_normal_locks_cnt: 0,
            total_lock_txn_files_cnt: 0,
            resolved_shards: vec![],
            resolved_ts: Some(TimeStamp::from(truncate_ts)),
        };
        while !js.is_empty() {
            let join = async {
                let (shard_id, result) = js
                    .join_next()
                    .await
                    .unwrap()
                    .map_err(|err| -> Error { box_err!(err) })?;
                Ok((shard_id, result?))
            };
            let result = match deadline {
                Some(deadline) => deadline.run("lock resolution", join).await,
                None => join.await,
            };
            match result {
                Ok((shard_id, (normal_locks_cnt, lock_txn_files_cnt))) => {
                    if normal_locks_cnt > 0 || lock_txn_files_cnt > 0 {
                        resolved_locks.total_normal_locks_cnt += normal_locks_cnt;
                        resolved_locks.total_lock_txn_files_cnt += lock_txn_files_cnt;
                        resolved_locks.resolved_shards.push(shard_id);
                    }
                }
                Err(err) => {
                    warn!("failed to resolve lock."; "err" => %err);
                    // Abort is cooperative: a task in synchronous engine I/O must
                    // exit before the caller can close the engine or remove its cache.
                    js.shutdown().await;
                    return Err(err);
                }
            };
        }
        Ok(resolved_locks)
    }

    fn collect_shards(en: &kvengine::Engine) -> Vec<RawRegion> {
        let mut shards: Vec<RawRegion> = en
            .collect_shard_id_vers()
            .into_iter()
            .map(|idver| {
                let shard = en.get_shard(idver.id).unwrap();
                RawRegion {
                    id: shard.id,
                    raw_start: shard.outer_start.to_vec(),
                    raw_end: shard.outer_end.to_vec(),
                    ..Default::default()
                }
            })
            .collect();
        shards.sort_unstable_by(|x, y| x.raw_start.cmp(&y.raw_start));
        shards
    }

    async fn resolve_shard(
        &self,
        shard_id: u64,
    ) -> Result<(
        usize, // normal_locks_cnt
        usize, // txn_file_locks_cnt
    )> {
        // Resolve txn file locks first. Otherwise, txn file locks will be met during
        // resolving normal locks.
        let txn_file_locks_cnt = self.resolve_shard_txn_file_locks(shard_id).await?;
        let normal_locks_cnt = self.resolve_shard_normal_locks(shard_id).await?;

        // Confirm all locks have been resolved.
        // Note: get a new SnapAccess for scan locks.
        let shard = self.en.get_shard(shard_id).unwrap();
        let snap = shard.try_new_snap_access()?;
        let mut reader = CloudReader::new(snap, false);
        let start = Key::from_raw(&shard.outer_start);
        let end = Key::from_raw(&shard.outer_end);
        let (kv_pairs, _) =
            reader.scan_locks_from_storage(Some(&start), Some(&end), |_| true, 10)?;
        assert!(
            kv_pairs.is_empty(),
            "{} has more locks to resolve: {:?}",
            self.tag,
            kv_pairs
        );

        Ok((normal_locks_cnt, txn_file_locks_cnt))
    }

    async fn resolve_shard_normal_locks(&self, shard_id: u64) -> Result<usize /* locks_cnt */> {
        let mut locks_cnt = 0;
        let mut mvcc_txn = MvccTxn::new(TimeStamp::zero(), self.cm.clone());
        // Once a batch sees any shared-lock lifecycle work, keep the batch on
        // the shared-lock replay path until it is flushed. This may taint later
        // ordinary lock deletes in the same in-memory batch, but that replay is
        // functionally equivalent and preserves the invariant that shared-lock
        // work is not routed through the legacy non-shared builder.
        let mut shared_lock_lifecycle = false;

        let shard = self.en.get_shard(shard_id).unwrap();
        let snap = shard.try_new_snap_access()?;
        let mut reader = CloudReader::new(snap, false); // TODO: check memory usage & enable fill_cache
        let mut start = Key::from_raw(&shard.outer_start);
        let end = Key::from_raw(&shard.outer_end);
        loop {
            // Resolve all locks, because LOCK_CF can't be truncated during truncate_ts. And
            // the lock value in LOCK_CF is invalid for the new keyspace.
            // Pessimistic locks are not necessary here, so we only need to scan from
            // storage.
            let (kv_pairs, is_remain) = reader.scan_locks_from_storage(
                Some(&start),
                Some(&end),
                |_| true,
                self.batch_size,
            )?;
            info!("{} scan_locks", self.tag; "shard_id" => shard_id, "locks" => ?kv_pairs);
            if is_remain {
                let mut raw_last = kv_pairs
                    .last()
                    .unwrap()
                    .0
                    .to_raw()
                    .map_err(|err| -> Error {
                        box_err!(
                            "to_raw error: key {:?}, err {:?}",
                            kv_pairs.last().unwrap().0,
                            err
                        )
                    })?;
                raw_last.push(0);
                start = Key::from_raw(&raw_last);
            }

            for (key, lock_or_shared) in kv_pairs {
                let lock = match lock_or_shared {
                    Either::Left(lock) => lock,
                    Either::Right(shared_locks) => {
                        // Shared locks are pure lock-mode metadata and carry no
                        // user value. Native BR restore only needs to remove
                        // the lock-CF wrapper so the restored keyspace does not
                        // retain invalid in-flight lock state.
                        //
                        // Intentionally do not distinguish shared pessimistic
                        // holders from shared prewrite holders here. Unlike
                        // the online txn path, native BR restore does not try
                        // to reconstruct exact shared-lock rollback/commit
                        // metadata; it only clears stale lock-CF state while
                        // preserving restored user-visible data.
                        //
                        // In other words, this branch is correct exactly
                        // because restore only needs "no invalid shared-lock
                        // wrapper remains after restore", not "replay the exact
                        // online shared-lock lifecycle".
                        let shared_lock_count = shared_locks.len();
                        shared_lock_lifecycle = true;
                        Self::rollback(
                            &self.tag,
                            &mut mvcc_txn,
                            key,
                            Either::Right(&shared_locks),
                        )?;
                        // Count each removed shared holder here. That is more
                        // fine-grained than "one physical LOCK_CF key = one
                        // lock", but better reflects how many stale shared
                        // entries native BR cleaned up.
                        locks_cnt += shared_lock_count;

                        if mvcc_txn.write_size() >= DEFAULT_TXN_BATCH_SIZE {
                            let mt = std::mem::replace(
                                &mut mvcc_txn,
                                MvccTxn::new(TimeStamp::zero(), self.cm.clone()),
                            );
                            self.apply(&shard, Some(mt), None, shared_lock_lifecycle)
                                .await?;
                            shared_lock_lifecycle = false;
                        }
                        continue;
                    }
                };
                let commit_ts = if lock.ts.into_inner() < self.truncate_ts {
                    self.txn_status.check_txn_status(&self.tag, &lock).await?
                } else {
                    0
                };
                if commit_ts > 0 && commit_ts <= self.truncate_ts {
                    Self::commit_lock(&self.tag, &mut mvcc_txn, key, &lock, commit_ts.into())?;
                    locks_cnt += 1;
                } else {
                    Self::rollback(&self.tag, &mut mvcc_txn, key, Either::Left(&lock))?;
                    locks_cnt += 1;
                }

                if mvcc_txn.write_size() >= DEFAULT_TXN_BATCH_SIZE {
                    let mt = std::mem::replace(
                        &mut mvcc_txn,
                        MvccTxn::new(TimeStamp::zero(), self.cm.clone()),
                    );
                    self.apply(&shard, Some(mt), None, shared_lock_lifecycle)
                        .await?;
                    shared_lock_lifecycle = false;
                }
            }

            if !is_remain {
                break;
            }
        }

        if !mvcc_txn.is_empty() {
            self.apply(&shard, Some(mvcc_txn), None, shared_lock_lifecycle)
                .await?;
        }

        Ok(locks_cnt)
    }

    // Ref: tikv::storage::txn::actions::commit
    fn commit_lock(
        tag: &str,
        txn: &mut MvccTxn,
        key: Key,
        lock: &Lock,
        commit_ts: TimeStamp,
    ) -> Result<()> {
        Self::validate_restore_commit_ts(tag, key.as_encoded(), lock, commit_ts)?;
        let write = Self::build_write_for_restore_commit(tag, &key, lock, commit_ts);
        info!("native_br resolve_lock committing transaction";
            "tag" => tag,
            "key" => %key,
            "start_ts" => lock.ts,
            "commit_ts" => commit_ts,
            "lock_type" => ?lock.lock_type,
            "ttl" => lock.ttl,
            "for_update_ts" => lock.for_update_ts,
            "use_async_commit" => lock.use_async_commit,
            "min_commit_ts" => lock.min_commit_ts,
        );
        txn.put_write(key.clone(), commit_ts, write.as_ref().to_bytes());
        // `unlock_key` only used to build resolve locks requests, and then will be
        // ignored. The lock will be removed on applying commit.
        txn.unlock_key(
            key,
            true,              // unused
            TimeStamp::zero(), // unused
        );
        Ok(())
    }

    fn rollback(
        tag: &str,
        txn: &mut MvccTxn,
        key: Key,
        lock_or_shared: Either<&Lock, &SharedLocks>,
    ) -> Result<()> {
        match lock_or_shared {
            Either::Left(lock) => {
                info!("native_br resolve_lock rolling back transaction";
                    "tag" => tag,
                    "key" => %key,
                    "start_ts" => lock.ts,
                    "lock_type" => ?lock.lock_type,
                    "ttl" => lock.ttl,
                    "for_update_ts" => lock.for_update_ts,
                    "use_async_commit" => lock.use_async_commit,
                    "min_commit_ts" => lock.min_commit_ts,
                );
            }
            Either::Right(shared_locks) => {
                info!(
                    "{} remove shared locks during native BR lock resolution",
                    tag;
                    "key" => ?key,
                    "shared_lock_count" => shared_locks.len(),
                    "reason" => "shared lock wrapper has no txn_types::Lock metadata",
                );
            }
        }
        txn.unlock_key(
            key,
            true,              // unused
            TimeStamp::zero(), // unused
        );
        Ok(())
    }

    async fn apply(
        &self,
        shard: &Shard,
        txn: Option<MvccTxn>,
        txn_file_ref: Option<kvenginepb::TxnFileRef>,
        force_shared_lock_lifecycle: bool,
    ) -> Result<()> {
        let store_id = self.en.get_engine_id();
        let region_meta = self
            .shard_meta_getter
            .load_region_meta(shard.id, shard.ver, store_id)
            .ok_or_else::<Error, _>(
                || box_err!(
                    "{} apply: load_region_meta failed, shard_id {}, shard_ver {}, shard_meta_getter {:?}",
                    self.tag,
                    shard.id,
                    shard.ver,
                    self.shard_meta_getter
                )
            )?;

        let mut write_data = if let Some(txn) = txn {
            let shared_lock_lifecycle =
                force_shared_lock_lifecycle || txn.has_shared_lock_lifecycle();
            let mut write_data = WriteData::from_modifies(txn.into_modifies());
            write_data.set_req_type(ReqType::ResolveLock);
            write_data.set_shared_lock_lifecycle(shared_lock_lifecycle);
            write_data
        } else if let Some(txn_file_ref) = txn_file_ref {
            let mut write_data = WriteData::default();
            write_data.txn_file = Some(TxnFileWriteData {
                txn_file_ref,
                write_bytes: 0, // write_bytes is unused here.
            });
            write_data
        } else {
            unreachable!()
        };

        let custom_req = modifies_to_requests(&kvrpcpb::Context::default(), &mut write_data);
        let guard = self.apply_locks.lock(shard.id).await;
        rfstore::store::apply_custom_log_in_recover(
            &self.en,
            store_id,
            shard,
            region_meta,
            custom_req,
        )
        .map_err(|err| -> Error {
            box_err!(
                "{} apply_custom_log_in_recover error: shard_id {:?}, err {:?}",
                self.tag,
                shard.id,
                err
            )
        })?;
        drop(guard);
        Ok(())
    }

    async fn resolve_shard_txn_file_locks(
        &self,
        shard_id: u64,
    ) -> Result<usize /* lock_txn_files_cnt */> {
        let shard = self.en.get_shard(shard_id).unwrap();
        let snap = shard.try_new_snap_access()?;

        let lock_txn_files = snap.get_lock_txn_files();
        for lock_txn_file in lock_txn_files {
            // NOTE: txn-file shared locks are intentionally out of scope for
            // the current shared-lock rollout. If txn-file shared locks are
            // ever supported, this raw parse site must be upgraded to
            // `parse_lock` + `Either` dispatch before such data can be safely
            // replayed here.
            let lock = txn_types::parse_non_shared_lock(lock_txn_file.get_lock_val_prefix())
                .map_err(|err| -> Error {
                    box_err!(
                        "{} parse lock error: shard_id {}, lock_txn_file {:?}, err {:?}",
                        self.tag,
                        shard_id,
                        lock_txn_file,
                        err
                    )
                })?;
            let commit_ts = if lock.ts.into_inner() < self.truncate_ts {
                self.txn_status.check_txn_status(&self.tag, &lock).await?
            } else {
                0
            };
            let txn_file_ref = if commit_ts > 0 && commit_ts <= self.truncate_ts {
                self.commit_txn_file_lock(&snap, lock_txn_file, &lock, commit_ts.into())?
            } else {
                self.rollback_txn_file_lock(&snap, lock_txn_file, &lock)?
            };
            self.apply(&shard, None, Some(txn_file_ref), false).await?;
        }
        Ok(lock_txn_files.len())
    }

    fn commit_txn_file_lock(
        &self,
        snap: &kvengine::SnapAccess,
        lock_txn_file: &kvengine::table::TxnFile,
        lock: &Lock,
        commit_ts: TimeStamp,
    ) -> Result<kvenginepb::TxnFileRef> {
        let key = &lock_txn_file.lower_bound()[..];
        Self::validate_restore_commit_ts(&self.tag, key, lock, commit_ts)?;
        info!("native_br resolve_lock committing txn file transaction";
            "tag" => self.tag.as_str(),
            "start_ts" => lock.ts,
            "commit_ts" => commit_ts,
            "lock_type" => ?lock.lock_type,
            "ttl" => lock.ttl,
            "for_update_ts" => lock.for_update_ts,
            "use_async_commit" => lock.use_async_commit,
            "min_commit_ts" => lock.min_commit_ts,
            "lock_txn_file" => ?lock_txn_file,
        );
        self.build_txn_file_ref(snap, lock_txn_file, lock, commit_ts)
    }

    fn rollback_txn_file_lock(
        &self,
        snap: &kvengine::SnapAccess,
        lock_txn_file: &kvengine::table::TxnFile,
        lock: &Lock,
    ) -> Result<kvenginepb::TxnFileRef> {
        info!("native_br resolve_lock rolling back txn file transaction";
            "tag" => self.tag.as_str(),
            "start_ts" => lock.ts,
            "lock_type" => ?lock.lock_type,
            "ttl" => lock.ttl,
            "for_update_ts" => lock.for_update_ts,
            "use_async_commit" => lock.use_async_commit,
            "min_commit_ts" => lock.min_commit_ts,
            "lock_txn_file" => ?lock_txn_file,
        );
        self.build_txn_file_ref(snap, lock_txn_file, lock, TimeStamp::zero())
    }

    // Ref: TxnFileCommand::build_commit_txn_file_ref
    // Keyspace ID is not prepend here, as the generated `TxnFileRef` will not be
    // used by old versions.
    fn build_txn_file_ref(
        &self,
        snap: &kvengine::SnapAccess,
        lock_txn_file: &kvengine::table::TxnFile,
        lock: &Lock,
        commit_ts: TimeStamp,
    ) -> Result<kvenginepb::TxnFileRef> {
        let mut txn_file_ref = kvenginepb::TxnFileRef::new();

        let user_meta = UserMeta::new(lock.ts.into_inner(), commit_ts.into_inner());
        txn_file_ref.set_user_meta(user_meta.to_array().to_vec());
        txn_file_ref.set_shard_ver(snap.get_version());
        txn_file_ref.set_start_ts(user_meta.start_ts);

        txn_file_ref.set_chunk_ids(lock_txn_file.chunk_ids());
        txn_file_ref.set_inner_lower_bound(lock_txn_file.lower_bound().to_vec());
        txn_file_ref.set_inner_upper_bound(lock_txn_file.upper_bound().to_vec());
        Ok(txn_file_ref)
    }

    fn validate_restore_commit_ts(
        tag: &str,
        key: &[u8],
        lock: &Lock,
        commit_ts: TimeStamp,
    ) -> Result<()> {
        if commit_ts < lock.min_commit_ts {
            return Err(box_err!(
                "{} trying to commit with smaller commit_ts than min_commit_ts, key {:?}, lock {:?}, commit_ts {:?}, min_commit_ts {:?}",
                tag,
                log_wrappers::Value::key(key),
                lock,
                commit_ts,
                lock.min_commit_ts
            ));
        }
        Ok(())
    }

    // Restore caches transaction outcome by start_ts, then materializes each
    // committed lock with the same per-lock rule as the online commit process,
    // i.e. `commit()` in `src/storage/txn/actions/commit.rs`. That includes
    // mapping a committed leftover pessimistic lock to `WriteType::Lock`.
    fn build_write_for_restore_commit(
        tag: &str,
        key: &Key,
        lock: &Lock,
        commit_ts: TimeStamp,
    ) -> txn_types::Write {
        let mut lock_type = lock.lock_type;
        if lock_type == LockType::Pessimistic {
            warn!(
                "commit a pessimistic lock with Lock type";
                "tag" => tag,
                "key" => %key,
                "start_ts" => lock.ts,
                "commit_ts" => commit_ts,
                "lock" => ?lock,
            );
            lock_type = LockType::Lock;
        }

        let mut write =
            txn_types::Write::new(WriteType::from_lock_type(lock_type).unwrap(), lock.ts, None)
                .set_last_change(lock.last_change_ts, lock.versions_to_last_change)
                .set_txn_source(lock.txn_source);

        for ts in &lock.rollback_ts {
            if *ts == commit_ts {
                write = write.set_overlapped_rollback(true, None);
                break;
            }
        }

        write
    }
}

#[derive(Clone)]
struct TxnStatus {
    en: kvengine::Engine,
    shards: Arc<Vec<RawRegion>>,
    // Cache transaction outcome by start_ts on purpose. The cached value is only the
    // txn-wide commit/rollback result; the final committed write shape is decided per
    // lock when restore materializes that outcome.
    txns: Arc<DashMap<u64 /* txn_id */, Arc<RwLock<Option<u64 /* commit_id */>>>>>,
    apply_locks: ApplyLocks,
}

impl TxnStatus {
    pub async fn check_txn_status(&self, tag: &str, lock: &Lock) -> Result<u64 /* commit_ts */> {
        let txn_status = self.txns.entry(lock.ts.into_inner()).or_default().clone();
        {
            let status = txn_status.read().await;
            if let Some(commit_ts) = *status {
                return Ok(commit_ts);
            }
        }

        let mut status = txn_status.write().await;
        if let Some(commit_ts) = *status {
            return Ok(commit_ts);
        }

        let commit_ts = self.check_txn_status_from_engine(lock).await?;
        *status = Some(commit_ts);
        info!("{} check_txn_status", tag; "lock" => ?lock, "commit_ts" => ?commit_ts);
        Ok(commit_ts)
    }

    async fn check_txn_status_from_engine(&self, lock: &Lock) -> Result<u64 /* commit_id */> {
        let mut reader_cache = HashMap::new();
        let cloud_reader = self
            .load_cloud_reader_by_key(&lock.primary, lock, &mut reader_cache)
            .await?;
        let primary_key = Key::from_raw(&lock.primary);
        if let Some(lock_or_shared) = cloud_reader.load_lock(&primary_key).unwrap() {
            match lock_or_shared {
                Either::Left(pk_lock) if lock.ts == pk_lock.ts => {
                    return if pk_lock.use_async_commit {
                        self.check_secondary_locks(&pk_lock, &mut reader_cache)
                            .await
                    } else {
                        Ok(0)
                    };
                }
                Either::Right(shared_locks) => {
                    if shared_locks.contains_start_ts(lock.ts) {
                        return Err(box_err!(
                            "unexpected shared-lock primary in native BR txn-status check: {:?}",
                            primary_key
                        ));
                    }
                    // Shared locks cannot be primary keys. If a shared-lock
                    // wrapper exists here, it belongs to another transaction
                    // and should not decide the target transaction status.
                    //
                    // Intentionally do not distinguish whether those foreign
                    // holders are still shared pessimistic locks or already
                    // shared prewrite locks: once the target `start_ts` is not
                    // inside the wrapper, their stage is irrelevant to the
                    // target transaction's commit/rollback status.
                }
                Either::Left(_) => {}
            }
        }
        Self::get_txn_status_from_cloud_reader(cloud_reader, &primary_key, lock.ts).await
    }

    async fn load_cloud_reader_by_key<'a>(
        &'a self,
        key: &[u8],
        lock: &Lock,
        reader_cache: &'a mut HashMap<u64, CloudReader>,
    ) -> Result<&'a mut CloudReader> {
        let shard_id = self.get_shard_by_key(key);
        if shard_id.is_none() {
            return Err(box_err!(
                "shard not found for key {:?}, lock {:?}",
                tikv_util::escape(key),
                lock
            ));
        }
        let shard_id = shard_id.unwrap();
        if let Vacant(e) = reader_cache.entry(shard_id) {
            let mut shard = self
                .en
                .get_shard(shard_id)
                .ok_or(kvengine::Error::ShardNotFound)?;
            let mut snap = shard.try_new_snap_access()?;
            if snap.has_unloaded_tables() {
                let guard = self.apply_locks.lock(shard_id).await;
                self.en.load_unloaded_tables(
                    snap.get_id(),
                    snap.get_version(),
                    false,
                    IoType::Import,
                )?;
                drop(guard);
                shard = self
                    .en
                    .get_shard(shard_id)
                    .ok_or(kvengine::Error::ShardNotFound)?;
                snap = shard.try_new_snap_access()?;
            }
            // TODO: check memory usage & enable fill_cache
            e.insert(CloudReader::new(snap, false));
        }
        Ok(reader_cache.get_mut(&shard_id).unwrap())
    }

    async fn get_txn_status_from_cloud_reader(
        cloud_reader: &mut CloudReader,
        key: &Key,
        ts: TimeStamp,
    ) -> Result<u64 /* commit_id */> {
        // Ref: check_txn_status_missing_lock
        match cloud_reader.get_txn_commit_record_async(key, ts).await? {
            TxnCommitRecord::SingleRecord { commit_ts, write } => {
                if write.write_type == WriteType::Rollback {
                    Ok(0)
                } else {
                    Ok(commit_ts.into_inner())
                }
            }
            _ => Ok(0),
        }
    }

    async fn check_secondary_locks(
        &self,
        pk_lock: &Lock,
        reader_cache: &mut HashMap<u64, CloudReader>,
    ) -> Result<u64 /* commit_id */> {
        if matches!(pk_lock.lock_type, LockType::Pessimistic) {
            return Ok(0);
        }

        let mut commit_ts = pk_lock.min_commit_ts;
        for key in &pk_lock.secondaries {
            let cloud_reader = self
                .load_cloud_reader_by_key(key, pk_lock, reader_cache)
                .await?;
            let key = Key::from_raw(key);
            match cloud_reader.load_lock(&key).unwrap() {
                // Here check the lock type is necessary.
                // Pessimistic locks may have the same `start_ts` with Put locks.
                // Also See https://github.com/tidbcloud/cloud-storage-engine/issues/2596
                Some(Either::Left(lock))
                    if lock.ts == pk_lock.ts && lock.lock_type != LockType::Pessimistic =>
                {
                    if commit_ts < lock.min_commit_ts {
                        commit_ts = lock.min_commit_ts;
                    }
                }
                Some(Either::Right(shared_locks)) => {
                    if shared_locks.contains_start_ts(pk_lock.ts) {
                        return Err(box_err!(
                            "unexpected shared-lock secondary in async-commit native BR status check: {:?}",
                            key
                        ));
                    }
                    // Shared-lock transactions do not use async-commit
                    // secondaries. If this wrapper belongs to some other
                    // transaction, ignore it regardless of whether its holders
                    // are still shared pessimistic locks or already shared
                    // prewrite locks, and reconstruct the target transaction
                    // status from write CF instead.
                    return Self::get_txn_status_from_cloud_reader(cloud_reader, &key, pk_lock.ts)
                        .await;
                }
                _ => {
                    return Self::get_txn_status_from_cloud_reader(cloud_reader, &key, pk_lock.ts)
                        .await;
                }
            }
        }
        // All locks found, use min_commit_ts as commit_ts.
        Ok(commit_ts.into_inner())
    }

    fn get_shard_by_key(&self, key: &[u8]) -> Option<u64 /* shard_id */> {
        self.shards
            .binary_search_by(|x| x.compare_with_key(key))
            .ok()
            .map(|idx| self.shards[idx].id)
    }
}

#[derive(Default, Clone)]
struct ApplyLocks {
    inner: Arc<Mutex<HashMap<u64 /* shard_id */, Arc<Mutex<()>>>>>,
}

impl ApplyLocks {
    pub async fn lock(&self, shard_id: u64) -> OwnedMutexGuard<()> {
        let mut inner = self.inner.lock().await;
        let lock = inner.entry(shard_id).or_default().clone();
        drop(inner);
        lock.lock_owned().await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc,
        },
        time::Duration,
    };

    use super::*;

    #[test]
    fn test_expired_lock_resolution_returns_before_spawning_shard_tasks() {
        let (engine, _apply_tx) = kvengine::test_engine::new_test_engine();
        let resolver = LockResolver::new(
            "test",
            engine.engine.clone(),
            100,
            DEFAULT_TXN_BATCH_SIZE,
            RegionMetaGetter {
                shard_store_map: Default::default(),
                raft_engines: Default::default(),
                static_regions: Default::default(),
            },
        );
        assert!(!resolver.shards.is_empty());
        let timeout = Duration::from_millis(1);
        let deadline = RestoreDeadline::after(timeout).unwrap();
        std::thread::sleep(timeout);

        // Without a Tokio runtime, spawning even one shard task would panic.
        let error =
            futures::executor::block_on(resolver.resolve_locks_with_deadline(Some(deadline)))
                .unwrap_err();
        assert!(error.to_string().contains("deadline exceeded"), "{error}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lock_resolution_timeout_drains_sync_child_before_cache_cleanup() {
        struct ChildExit(Arc<AtomicBool>);
        impl Drop for ChildExit {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let cache = tempfile::TempDir::new().unwrap();
        let cache_path = cache.path().to_owned();
        let child_cache_path = cache_path.clone();
        let exited = Arc::new(AtomicBool::new(false));
        let child_exited = exited.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async move {
            let _exit = ChildExit(child_exited);
            entered_tx.send(()).unwrap();
            // Model an engine operation that cannot observe Tokio cancellation
            // until its synchronous I/O returns.
            release_rx.recv().unwrap();
            assert!(child_cache_path.exists());
            futures::future::pending::<()>().await;
            (1, Ok((0, 0)))
        });
        entered_rx.await.unwrap();
        let deadline = RestoreDeadline::after(Duration::from_millis(20)).unwrap();
        let resolver = tokio::spawn(async move {
            let result = LockResolver::join_shard_tasks(tasks, 100, Some(deadline)).await;
            // Mirror the caller's cache cleanup after lock resolution returns.
            drop(cache);
            result
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        let returned_early = resolver.is_finished();
        let cache_survived = cache_path.exists();
        let child_still_running = !exited.load(Ordering::SeqCst);
        // Always release the synchronous operation before asserting, so a failing
        // test cannot leave a runtime worker blocked during shutdown.
        release_tx.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), resolver)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("deadline exceeded"), "{error}");
        assert!(!returned_early);
        assert!(cache_survived);
        assert!(child_still_running);
        assert!(exited.load(Ordering::SeqCst));
        assert!(!cache_path.exists());
    }

    #[tokio::test]
    async fn test_lock_resolution_collects_shard_results() {
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async { (1, Ok((2, 3))) });
        tasks.spawn(async { (2, Ok((0, 0))) });
        let resolved = LockResolver::join_shard_tasks(tasks, 100, None)
            .await
            .unwrap();
        assert_eq!(resolved.resolved_shards, vec![1]);
        assert_eq!(resolved.total_normal_locks_cnt, 2);
        assert_eq!(resolved.total_lock_txn_files_cnt, 3);
        assert_eq!(resolved.resolved_ts, Some(TimeStamp::new(100)));
    }

    #[test]
    fn test_build_write_for_restore_commit_preserves_online_metadata() {
        let start_ts = TimeStamp::new(10);
        let commit_ts = TimeStamp::new(20);
        let last_change_ts = TimeStamp::new(7);
        let lock = Lock::new(
            LockType::Pessimistic,
            b"pk".to_vec(),
            start_ts,
            42,
            Some(b"short-value".to_vec()),
            TimeStamp::new(12),
            3,
            TimeStamp::new(11),
        )
        .with_rollback_ts(vec![TimeStamp::new(8), commit_ts])
        .set_last_change(last_change_ts, 5)
        .set_txn_source(99);

        let write = LockResolver::build_write_for_restore_commit(
            "test",
            &Key::from_raw(b"k"),
            &lock,
            commit_ts,
        );

        assert_eq!(write.write_type, WriteType::Lock);
        assert_eq!(write.start_ts, start_ts);
        assert!(write.short_value.is_none());
        assert!(write.has_overlapped_rollback);
        assert_eq!(write.gc_fence, None);
        assert_eq!(write.last_change_ts, last_change_ts);
        assert_eq!(write.versions_to_last_change, 5);
        assert_eq!(write.txn_source, 99);
    }

    #[test]
    fn test_build_write_for_restore_commit_maps_lock_types() {
        let start_ts = TimeStamp::new(10);
        let commit_ts = TimeStamp::new(20);
        for (lock_type, expected) in [
            (LockType::Put, WriteType::Put),
            (LockType::Delete, WriteType::Delete),
            (LockType::Lock, WriteType::Lock),
            (LockType::Pessimistic, WriteType::Lock),
        ] {
            let lock = Lock::new(
                lock_type,
                b"pk".to_vec(),
                start_ts,
                0,
                None,
                TimeStamp::zero(),
                0,
                TimeStamp::new(11),
            );
            let write = LockResolver::build_write_for_restore_commit(
                "test",
                &Key::from_raw(b"k"),
                &lock,
                commit_ts,
            );
            assert_eq!(write.write_type, expected, "lock_type {:?}", lock_type);
        }
    }
}
