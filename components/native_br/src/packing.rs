// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use cloud_encryption::MasterKey;
use futures::{TryStreamExt, stream::FuturesUnordered};
use kvengine::{
    IdAllocator, TXN_FILE_REF,
    dfs::{DFSConfig, Dfs, FileType, OverlaidFs, new_dfs_from_config},
    util::TxnFileRefPropertyHelper,
};
use kvenginepb::{ChangeSet, FileRef, PackedBackup};
use pd_client::{
    PdClient,
    pd_control::{KeyspaceMeta, PdControl},
};
use protobuf::Message;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::PdIdAllocator;
use security::SecurityConfig;
use tempfile::{Builder as TempDirBuilder, TempDir};
use tikv_util::{box_err, box_try, config::ReadableSize, info, warn};
use tokio::runtime::RuntimeFlavor;
use txn_types::TimeStamp;
use uuid::Uuid;

use self::offline_pd::OfflinePd;
use crate::{
    Result,
    archive::ArchiveReader,
    backup::packed_backup_prefixed,
    common::{PACKED_META_NAME_FORMAT, TableFile},
    error::Error,
    limiter::{ByteLimiter, TABLE_SIZE_MULTIPLIER},
    lock::LockResolver,
    restore::RestoreConfig,
    restore_keyspace::{
        self, BackupCluster, BackupClusterOptions, ReportRestoreStepTrait, RestoredKeyspace,
        load_norm_backup_meta,
    },
};

const WORKING_PATH_PREFIX: &str = "pack";

const DEFAULT_UNKNOWN_FILE_SIZE_BYTES: u64 = 1024 * 1024; // 1MiB
const ENABLED_KEYSPACE_STATE: &str = "ENABLED";

fn ensure_keyspace_enabled(keyspace: KeyspaceMeta) -> Result<KeyspaceMeta> {
    if keyspace.state != ENABLED_KEYSPACE_STATE {
        return Err(Error::Incompatible(format!(
            "keyspace {} is {}, only ENABLED keyspaces can be packed",
            keyspace.name, keyspace.state
        )));
    }
    Ok(keyspace)
}

fn keyspace_meta_key(keyspace_id: u32, cluster_id: u64) -> Vec<u8> {
    format!("/pd/{cluster_id}/keyspaces/meta/{keyspace_id:08}").into_bytes()
}

fn build_file_size_map(packed: &PackedBackup) -> HashMap<u64, u64> {
    let mut sizes = HashMap::new();
    for cs in packed.get_shards() {
        if !cs.has_snapshot() {
            continue;
        }
        let snap = cs.get_snapshot();

        for l0 in snap.get_l0_creates() {
            sizes.insert(l0.id, l0.size as u64);
        }
        for table in snap.get_table_creates() {
            let size = (table.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(table.id, size);
            }
        }
        for blob in snap.get_blob_creates() {
            let size = blob.meta_offset as u64;
            if size > 0 {
                sizes.insert(blob.id, size);
            }
        }
        for col in snap.get_columnar_creates() {
            let size = (col.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(col.id, size);
            }
        }
        for vec_idx in snap.get_vector_indexes() {
            for vfile in vec_idx.get_files() {
                let size = (vfile.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
                if size > 0 {
                    sizes.insert(vfile.id, size);
                }
            }
        }
        for file in snap
            .get_fts_l0_files()
            .iter()
            .chain(snap.get_fts_l1_files())
        {
            let size = (file.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(file.id, size);
            }
        }
        for file in snap.get_fts_l2_files() {
            let size = (file.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(file.id, size);
            }
        }

        // TODO: Schema and TxnChunk files are not in the size map, so they
        // fall back to DEFAULT_UNKNOWN_FILE_SIZE_BYTES (1 MiB) at rate-limit
        // time. Schema files are typically ~360 KB so the default is
        // conservative enough; TxnChunk files may be larger depending on
        // TiDB-side txn_chunk_max_size config. To get accurate sizes,
        // either add a DFS::size_by_key() method, or store chunk size in
        // the backup metadata.
    }
    sizes
}

pub struct PackContext {
    dfs: Arc<OverlaidFs>,

    cluster_backup: ClusterBackupMeta,
    cluster: BackupCluster,
    keyspace_meta: KeyspaceMeta,
    reporter: Arc<dyn ReportPackBackupStepTrait>,

    _temp_dir: Option<TempDir>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PackConfig {
    pub dfs: DFSConfig,
    pub security: SecurityConfig,

    pub data_dir: Option<PathBuf>,
    pub backup_name: String,

    pub keyspace_name: String,
}

pub struct PackedBackupMeta {
    pub copyable_path: String,
    pub packed_content: PackedBackup,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum PackBackupStep {
    CreateAdHocKvEngine,
    ResolveLock,
    FlushShard,
    CreateMeta,
}

pub struct NoopReporter;

pub trait ReportPackBackupStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: PackBackupStep) {}
}

impl ReportPackBackupStepTrait for NoopReporter {}

<<<<<<< HEAD
=======
/// Collects unique manifest references and their estimated total size.
/// File metadata covers SSTs that the online pack engine leaves unloaded.
fn collect_online_pack_files(files: Vec<TableFile>, dfs: &dyn Dfs) -> (Vec<FileRef>, u64) {
    let mut seen = HashSet::new();
    let mut refs = Vec::new();
    let mut size = 0;
    for file in files {
        if seen.insert((file.ftype, file.id)) {
            size += file.size;
            refs.push(FileRef {
                file_type: file.ftype as u32,
                file_id: file.id,
                file_abs_path: dfs.file_key(file.id, file.ftype),
                ..Default::default()
            });
        }
    }
    (refs, size)
}

/// Builds one packed manifest from captured leader state. The caller must
/// protect source files until manifest publication. All files
/// use the live cluster namespace and IDs allocated by its online PD. This
/// function does not publish metadata.
pub(crate) fn materialize_online_pack(
    snapshots: Vec<OnlinePackSnapshotShard>,
    keyspace: &kvproto::keyspacepb::KeyspaceMeta,
    backup_ts: u64,
    config: &RestoreConfig,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    work_path: PathBuf,
    master_key: Option<MasterKey>,
    runtime: &tokio::runtime::Runtime,
    reporter: &dyn ReportPackBackupStepTrait,
    deadline: RestoreDeadline,
) -> Result<PackedBackup> {
    reporter.report_step(PackBackupStep::CreateAdHocKvEngine);
    let cluster_id = pd_client.get_cluster_id()?;
    let mut cluster = BackupCluster::of_online_pack_snapshots(
        keyspace.get_id(),
        snapshots,
        work_path,
        pd_client,
        None,
        dfs.clone(),
        config.clone(),
        keyspace.get_id(),
        backup_ts,
        master_key,
        deadline,
    )?;
    let resolved_ts = runtime.block_on(cluster.prepare_pack(
        Some(deadline),
        config.timeout_wait_flush.0,
        reporter,
    ))?;
    let mut packed = PackedBackup::new();
    packed.set_cluster_id(cluster_id);
    packed.set_backup_ts(backup_ts);
    // Online exports promise one point in time, not historical PiTR coverage.
    packed.set_safe_ts(backup_ts);
    packed.set_resolved_ts(resolved_ts.into_inner());
    packed.set_keyspace_id(keyspace.get_id());
    packed.set_keyspace_name(keyspace.name.clone());
    packed.set_keyspace_meta(box_try!(keyspace.write_to_bytes()));
    packed.set_engine_size(cluster.get_kvengine().size());
    packed.set_content_bucket(dfs.get_storage_name());
    for shard in cluster.shards.values() {
        packed.mut_shards().push(shard.meta.to_change_set());
    }
    let (files, keyspace_size) =
        collect_online_pack_files(cluster.get_all_shard_files(None, None), dfs.as_ref());
    packed.set_content_file_refs(files.into());
    packed.set_keyspace_size(keyspace_size);
    Ok(packed)
}

>>>>>>> 83ab9b8a2c (backup: enhance online keyspaces pack backup (#7215))
pub fn pack_backup_with_cfg(
    reporter: Arc<dyn ReportPackBackupStepTrait>,
    cfg: PackConfig,
) -> Result<PackedBackupMeta> {
    info!("Welcome to pack backup."; "cfg" => ?cfg);
    // `ctx.execute` contains `load_tables_by_id` which is blocking.
    // If execute it in the dfs runtime, it may block the whole dfs runtime
    // which finally sticks the whole procedure.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut ctx = PackContext::create_from_config(&cfg, None)?;
    ctx.set_reporter(reporter);

    let (path, content) = runtime.block_on(ctx.execute(&cfg.backup_name))?;
    Ok(PackedBackupMeta {
        copyable_path: path,
        packed_content: content,
    })
}

pub struct PackEnv {
    pub pd_client: Arc<dyn PdClient>,
    pub dfs: Arc<dyn Dfs>,
    pub tmpfs: Arc<dyn Dfs>,

    pub work_path: PathBuf,
    pub _temp_dir: Option<TempDir>,

    pub restore_conf: RestoreConfig,
    /// A resolved process master key, if the caller already has one.
    pub master_key: Option<MasterKey>,
    pub reporter: Arc<dyn ReportPackBackupStepTrait>,
}

pub fn maybe_block_in_place<T>(f: impl FnOnce() -> T) -> T {
    if let Ok(hnd) = tokio::runtime::Handle::try_current() {
        if hnd.runtime_flavor() == RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(f);
        }
    }
    f()
}

impl PackContext {
    pub fn overlay_fs(&self) -> &OverlaidFs {
        &self.dfs
    }

    fn packed_backup_path(&self, backup_name: &str) -> String {
        let now = Utc::now();
        packed_backup_prefixed(
            &self.dfs.base_fs().get_prefix(),
            &format!(
                "native/{}/{}/{}.packed.meta",
                backup_name,
                self.keyspace_meta.name,
                now.format(PACKED_META_NAME_FORMAT)
            ),
        )
    }

    /// Creates an offline packing context, resolving the master key from config
    /// only if the caller has no cached key.
    pub fn create_from_config(config: &PackConfig, master_key: Option<MasterKey>) -> Result<Self> {
        let dfs = new_dfs_from_config(config.dfs.clone());
        let hnd = dfs.get_runtime().handle();

        let (backup_meta, archive_reader) =
            load_norm_backup_meta(dfs.clone(), &config.backup_name)?;
        let pd_client = hnd.block_on(OfflinePd::new(
            backup_meta.cluster_id,
            backup_meta.keyspace_meta.clone(),
        ))?;
        let keyspace_meta =
            ensure_keyspace_enabled(pd_client.get_keyspace_by_name(&config.keyspace_name)?)?;
        let pd_client = Arc::new(pd_client) as Arc<dyn PdClient>;

        let (work_path, _temp_dir) = match &config.data_dir {
            Some(path) => (path.clone(), None),
            None => {
                let dir = box_try!(TempDirBuilder::new().prefix(WORKING_PATH_PREFIX).tempdir());
                (dir.path().to_owned(), Some(dir))
            }
        };
        let restore_conf = RestoreConfig {
            security: config.security.clone(),
            ..Default::default()
        };

        let mut tmpfs_config = config.dfs.clone();
        tmpfs_config.prefix = packed_backup_prefixed(
            &tmpfs_config.prefix,
            &format!("native/{}/new_tables", config.backup_name),
        );
        let tmpfs = new_dfs_from_config(tmpfs_config);

        let env = PackEnv {
            pd_client,
            dfs,
            tmpfs,
            work_path,
            _temp_dir,
            restore_conf,
            master_key,
            reporter: Arc::new(NoopReporter),
        };
        Self::create_from_env(env, backup_meta, archive_reader, keyspace_meta)
    }

    pub fn create_from_env(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspace_meta: KeyspaceMeta,
    ) -> Result<Self> {
        env.reporter
            .report_step(PackBackupStep::CreateAdHocKvEngine);

        let overlay_fs = Arc::new(OverlaidFs::new(
            Arc::clone(&env.dfs),
            Arc::clone(&env.tmpfs),
        ));

        let opt = BackupClusterOptions {
            cluster_meta: backup_meta.clone(),
            path: env.work_path,
            pd_client: env.pd_client.clone(),
            // pack backup don't need pd-ctl
            pd_control: None,
            dfs: env.dfs.clone(),
            restore_conf: env.restore_conf,
            object_cache: None,
            keyspace_id: keyspace_meta.id,
            target_keyspace_id: keyspace_meta.id,
            truncate_ts: backup_meta.backup_ts,
            archiving: false,
            archive_reader,
            load_all_tables: false,
            override_dfs: Some(Arc::clone(&overlay_fs) as Arc<dyn Dfs>),
            offline_packing: true,
            master_key: env.master_key,
        };
        let cluster = maybe_block_in_place(|| BackupCluster::new_opt(opt))?;

        Ok(Self {
            dfs: overlay_fs,
            cluster_backup: backup_meta,
            cluster,
            keyspace_meta,
            reporter: env.reporter,
            _temp_dir: env._temp_dir,
        })
    }

    pub fn set_reporter(&mut self, reporter: Arc<dyn ReportPackBackupStepTrait>) {
        self.reporter = reporter;
    }

    async fn create_pack(&mut self) -> Result<PackedBackup> {
        self.reporter.report_step(PackBackupStep::ResolveLock);
        let lock_resolver = LockResolver::new(
            self.cluster.tag(),
            self.cluster.get_kvengine(),
            self.cluster_backup.backup_ts,
            1024,
            self.cluster.get_shard_meta_getter(),
        );
        let resolved_locks = lock_resolver.resolve_locks().await?;
        self.cluster
            .add_shards_need_flush(&resolved_locks.resolved_shards);

        self.reporter.report_step(PackBackupStep::FlushShard);
        self.cluster.flush_shards(Duration::MAX)?;

        self.reporter.report_step(PackBackupStep::CreateMeta);
        let vers = self.cluster.get_kvengine().get_all_shard_id_vers();
        let mut packed = PackedBackup::new();
        packed.set_backup_ts(self.cluster_backup.backup_ts);
        packed.set_cluster_id(self.cluster_backup.cluster_id);
        packed.set_safe_ts(self.cluster_backup.safe_ts);
        packed.set_keyspace_id(self.keyspace_meta.id);
        packed.set_keyspace_name(self.keyspace_meta.name.clone());
        if let Some(keyspace_meta) = self.cluster_backup.keyspace_meta.get(&keyspace_meta_key(
            self.keyspace_meta.id,
            self.cluster_backup.cluster_id,
        )) {
            packed.set_keyspace_meta(keyspace_meta.clone());
        }
        packed.set_keyspace_size({
            let mut size = 0;
            for shard in self.cluster_backup.stores.iter() {
                size += shard
                    .keyspace_size
                    .get(&self.keyspace_meta.id)
                    .unwrap_or_default()
                    .size;
            }
            size
        });
        packed.set_content_bucket(self.dfs.base_fs().get_storage_name());
        // Note: we need to get the actual size from the backup meta after they were
        // added. This size is probably not accurate.
        packed.set_engine_size(self.cluster.get_kvengine().size());
        packed.set_resolved_ts(
            resolved_locks
                .resolved_ts
                .map(TimeStamp::into_inner)
                .unwrap_or(self.cluster_backup.backup_ts),
        );
        for ver in vers {
            let shard = self.cluster.get_shard(ver.id).unwrap();
            packed.mut_shards().push(shard.meta.to_change_set());
        }
        packed.set_content_file_refs(self.engine_files().into());
        Ok(packed)
    }

    pub fn engine_files(&self) -> Vec<FileRef> {
        let schema_files = self
            .cluster
            .shards
            .values()
            .filter(|v| v.meta.schema.is_valid())
            .map(|v| {
                let mut file_ref = FileRef::new();
                file_ref.file_abs_path = self
                    .dfs
                    .base_fs()
                    .file_key(v.meta.schema.file_id(), FileType::Schema);
                file_ref.file_id = v.meta.schema.file_id();
                file_ref.file_type = FileType::Schema as _;
                file_ref
            });
        let table_files = self
            .cluster
            .get_all_shard_files(None, None)
            .into_iter()
            .map(|f| {
                let mut file_ref = FileRef::new();
                file_ref.file_abs_path = if self.dfs.file_is_modified(f.ftype, f.id) {
                    self.dfs.overlay_fs().file_key(f.id, f.ftype)
                } else {
                    self.dfs.base_fs().file_key(f.id, f.ftype)
                };
                file_ref.file_id = f.id;
                file_ref.file_type = f.ftype as u32;
                file_ref
            });
        table_files.chain(schema_files).collect()
    }

    /// execute the pack procedure and save the packed backup with the specified
    /// name.
    ///
    /// # Returns
    ///
    /// A tuple contains the full path (`<bucket>/<key>`) to the saved backup
    /// meta and the content of backup meta.
    pub async fn execute(&mut self, save_to: &str) -> Result<(String, PackedBackup)> {
        let manifest = self.create_pack().await?;
        let output_path = self.packed_backup_path(save_to);
        let json_content = protobuf::Message::write_to_bytes(&manifest).unwrap();
        self.dfs
            .base_fs()
            .put_object(
                output_path.clone(),
                json_content.into(),
                output_path.clone(),
            )
            .await?;
        let abs_output_path = format!("{}/{}", self.dfs.base_fs().get_storage_name(), output_path);
        Ok((abs_output_path, manifest))
    }
}

pub struct MigratePackEnv {
    dfs: Arc<dyn Dfs>,
    packed: PackedBackup,
    exotic_path: String,
    limiter: Option<Arc<ByteLimiter>>,
    file_sizes: HashMap<u64, u64>,
}

impl MigratePackEnv {
    pub fn get_packed_backup(&self) -> &PackedBackup {
        &self.packed
    }

    pub fn bucket(&self) -> String {
        let name = self.dfs.get_storage_name();
        if !name.is_empty() {
            return name;
        }
        self.packed.content_bucket.clone()
    }

    pub fn rel_file_key(&self, file_id: u64, file_type: FileType) -> String {
        let full_key = self.dfs.file_key(file_id, file_type);
        let prefix = self.dfs.get_prefix();
        let prefix = prefix.trim_matches('/');
        let full_key = full_key.trim_matches('/');
        full_key
            .strip_prefix(prefix)
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or(full_key)
            .to_string()
    }

    pub fn get_file_copy_source(&self, file: &FileRef) -> String {
        format!(
            "{}/{}",
            self.packed.content_bucket,
            file.get_file_abs_path()
        )
    }

    pub async fn save_patched_meta_to(
        &self,
        key: &str,
        patch: impl FnOnce(&mut PackedBackup),
    ) -> Result<()> {
        let mut packed = self.packed.clone();
        patch(&mut packed);
        let data = protobuf::Message::write_to_bytes(&packed).unwrap();
        self.dfs
            .put_object(key.to_owned(), data.into(), key.to_owned())
            .await?;
        Ok(())
    }

    pub async fn save_patched_meta_to_rel(
        &self,
        rel_key: &str,
        patch: impl FnOnce(&mut PackedBackup),
    ) -> Result<()> {
        let key = packed_backup_prefixed(&self.dfs.get_prefix(), rel_key);
        self.save_patched_meta_to(&key, patch).await
    }

    pub async fn load_exotic(dfs: Arc<dyn Dfs>, exotic_path: &str) -> Result<Self> {
        let uuid = Uuid::new_v4();
        let now = Utc::now();
        let tmp = packed_backup_prefixed(
            &dfs.get_prefix(),
            &format!("unpack_tmp/{}/{}.meta", now.format("%Y%m%d"), uuid),
        );

        // Don't reconfigurate the client but directly call `copy-object` to verify the
        // origin meta is accessible from this context.
        dfs.raw_copy_object(exotic_path, &tmp, None, None).await?;
        let packed_bytes = dfs
            .get_object(tmp.clone(), format!("temp({uuid})"), Default::default())
            .await?;
        let mut packed = PackedBackup::new();
        box_try!(packed.merge_from_bytes(&packed_bytes));

        // NOTE: actually, the tmp object won't be deleted but just tagged.
        // Perhaps a lifecycle rule at the whole `tmp` prefix is fine enough...
        if let Err(err) = dfs.delete_object(tmp, format!("temp({uuid})")).await {
            warn!("failed to delete tempfile during loading exotic packed backup."; "err" => ?err);
        }
        let file_sizes = build_file_size_map(&packed);
        Ok(Self {
            dfs,
            packed,
            exotic_path: exotic_path.to_owned(),
            limiter: None,
            file_sizes,
        })
    }

    pub fn with_rate_limit(
        mut self,
        max_throughput: ReadableSize,
        source: &'static str,
        request_id: u64,
    ) -> Self {
        self.limiter = (max_throughput.0 > 0)
            .then(|| Arc::new(ByteLimiter::new(max_throughput.0, source, request_id)));
        self
    }

    /// Sets an externally-created ByteLimiter (e.g. one sharing a global token
    /// bucket).
    pub fn with_byte_limiter(mut self, limiter: Arc<ByteLimiter>) -> Self {
        self.limiter = Some(limiter);
        self
    }

    pub fn limiter(&self) -> Option<Arc<ByteLimiter>> {
        self.limiter.clone()
    }

    pub fn estimate_file_size(&self, file: &FileRef) -> u64 {
        self.file_sizes
            .get(&file.file_id)
            .copied()
            .unwrap_or(DEFAULT_UNKNOWN_FILE_SIZE_BYTES)
    }
}

<<<<<<< HEAD
=======
/// Returns whether the manifest can reuse every file directly in this physical
/// cluster. Copied backups and offline overlays must go through unpacking.
pub fn can_restore_without_unpack(packed: &PackedBackup, cluster_id: u64, dfs: &dyn Dfs) -> bool {
    fail::fail_point!("packed_backup_direct_restore_check");
    if !dfs.copy_source_is_local()
        || packed.get_shards().is_empty()
        || packed.cluster_id != cluster_id
        || packed.content_bucket != dfs.get_storage_name()
    {
        return false;
    }
    // Deduplicate shared files without constructing per-shard metadata or
    // sorting txn chunks. Each declared file removes its required reference.
    let mut required = HashSet::with_capacity(packed.get_content_file_refs().len());
    for cs in packed.get_shards() {
        if cs.has_parent()
            || !cs.has_snapshot()
            || UnpackRun::verify_changeset_recoverable(cs).is_err()
            || !collect_snapshot_file_refs(cs.get_snapshot(), &mut required)
        {
            return false;
        }
    }
    for file in packed.get_content_file_refs() {
        let Some(ftype) = u8::try_from(file.file_type)
            .ok()
            .and_then(FileType::from_u8)
        else {
            return false;
        };
        if file.file_abs_path != dfs.file_key(file.file_id, ftype) {
            return false;
        }
        required.remove(&(ftype, file.file_id));
    }
    required.is_empty()
}

// Keep file-type coverage aligned with BackupCluster::get_shard_files while
// borrowing snapshot metadata and avoiding per-shard file lists.
fn collect_snapshot_file_refs(
    snapshot: &kvenginepb::Snapshot,
    required: &mut HashSet<(FileType, u64)>,
) -> bool {
    required.extend(
        snapshot
            .get_l0_creates()
            .iter()
            .map(|file| (FileType::Sst, file.id))
            .chain(
                snapshot
                    .get_table_creates()
                    .iter()
                    .map(|file| (FileType::Sst, file.id)),
            ),
    );
    required.extend(
        snapshot
            .get_blob_creates()
            .iter()
            .map(|file| (FileType::Blob, file.id)),
    );
    required.extend(
        snapshot
            .get_columnar_creates()
            .iter()
            .map(|file| (FileType::Columnar, file.id)),
    );
    required.extend(snapshot.get_vector_indexes().iter().flat_map(|index| {
        index
            .get_files()
            .iter()
            .map(|file| (FileType::VectorIndex, file.id))
    }));
    required.extend(
        snapshot
            .get_fts_l0_files()
            .iter()
            .chain(snapshot.get_fts_l1_files())
            .map(|file| (FileType::FtsPackedFile, file.id)),
    );
    required.extend(
        snapshot
            .get_fts_l2_files()
            .iter()
            .map(|file| (FileType::FtsDedicatedFile, file.id)),
    );
    let schema_id = snapshot.get_schema_meta().get_file_id();
    if schema_id > 0 {
        required.insert((FileType::Schema, schema_id));
    }

    let properties = snapshot.get_properties();
    if properties.get_keys().len() != properties.get_values().len() {
        return false;
    }
    // Properties::apply_pb keeps the last value of a repeated key. Borrow that
    // value directly instead of copying all shard properties into a map.
    if let Some(index) = properties
        .get_keys()
        .iter()
        .rposition(|key| key == TXN_FILE_REF)
    {
        let mut txn_refs = kvenginepb::TxnFileRefs::new();
        if txn_refs
            .merge_from_bytes(&properties.get_values()[index])
            .is_err()
        {
            return false;
        }
        required.extend(txn_refs.get_txn_file_refs().iter().flat_map(|txn| {
            txn.get_chunk_ids()
                .iter()
                .map(|&id| (FileType::TxnChunk, id))
        }));
    }
    true
}

/// Validates shard-local derived-index worklists before restoring or copying
/// files.
fn validate_derived_index_ids(changeset: &ChangeSet) -> Result<()> {
    let snapshot = changeset.get_snapshot();
    if !snapshot.get_unconverted_l0s().is_empty() {
        let l0_ids: HashSet<u64> = snapshot
            .get_l0_creates()
            .iter()
            .map(|file| file.id)
            .collect();
        if let Some(id) = snapshot
            .get_unconverted_l0s()
            .iter()
            .find(|id| !l0_ids.contains(id))
        {
            return Err(Error::Incompatible(format!(
                "shard {} unconverted L0 {} has no row L0 create",
                changeset.shard_id, id
            )));
        }
    }
    if !snapshot.get_fts_pending_l0_ids().is_empty() {
        let columnar_l0_ids: HashSet<u64> = snapshot
            .get_columnar_creates()
            .iter()
            .filter(|file| file.level == 0)
            .map(|file| file.id)
            .collect();
        if let Some(id) = snapshot
            .get_fts_pending_l0_ids()
            .iter()
            .find(|id| !columnar_l0_ids.contains(id))
        {
            return Err(Error::Incompatible(format!(
                "shard {} FTS pending L0 {} has no columnar L0 create",
                changeset.shard_id, id
            )));
        }
    }
    Ok(())
}

/// Selects direct restoration or unpacking while retaining ownership of all
/// manifest metadata. Only `MigratePackEnv::prepare_restore` creates direct
/// inputs.
pub enum PackedRestoreSource {
    /// A manifest validated for direct reuse in the destination cluster.
    Direct(DirectRestoreBackup),
    /// The unchanged migration input, still requiring unpacking.
    Unpack(MigratePackEnv),
}

/// An immutable manifest validated for direct restoration in one DFS instance.
/// Private fields prevent mutation after the eligibility check.
pub struct DirectRestoreBackup {
    packed: PackedBackup,
    dfs: Arc<dyn Dfs>,
}

>>>>>>> 83ab9b8a2c (backup: enhance online keyspaces pack backup (#7215))
pub struct RestorePackEnv<'a> {
    pub dfs: Arc<dyn Dfs>,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub target_keyspace: u32,
    pub reporter: Arc<dyn ReportRestoreStepTrait>,
    pub restore_config: RestoreConfig,
    pub data_dir: &'a Path,
    pub truncate_ts: Option<u64>,
    pub master_key: Option<MasterKey>,
}

impl RestorePackEnv<'_> {
    pub fn execute(&mut self, packed: PackedBackup) -> Result<RestoredKeyspace> {
<<<<<<< HEAD
        if !packed.unpacked {
=======
        if packed.unpacked {
            // Older unpackers could preserve IDs belonging to another shard.
            // File references are cleared by unpacking, so validate worklists
            // directly before constructing the restore engine.
            for shard in packed.get_shards() {
                let mut current = Some(shard);
                while let Some(changeset) = current {
                    validate_derived_index_ids(changeset)?;
                    current = changeset.parent.as_ref();
                }
            }
        }
        if !packed.unpacked
            && !can_restore_without_unpack(
                &packed,
                self.pd_client.get_cluster_id()?,
                self.dfs.as_ref(),
            )
        {
>>>>>>> 83ab9b8a2c (backup: enhance online keyspaces pack backup (#7215))
            return Err(Error::Incompatible(
                "the specified packed backup isn't ready, please `unpack` it first before restore"
                    .to_owned(),
            ));
        }
        info!("Restore Started.");
        let mut cluster = BackupCluster::of_packed(
            &packed,
            self.data_dir.to_owned(),
            self.pd_client.clone(),
            self.pd_control.clone(),
            self.dfs.clone(),
            self.restore_config.clone(),
            self.target_keyspace,
            self.truncate_ts.unwrap_or(packed.backup_ts),
            self.master_key.clone(),
        )?;

        let restored = restore_keyspace::prepare_and_restore_cluster(
            &mut cluster,
            self.restore_config.clone(),
            self.dfs.get_runtime(),
            self.reporter.clone(),
            None,
            None,
            None,
        )?;
        Ok(restored)
    }
}

#[derive(Serialize, Debug)]
#[serde(untagged)]
pub enum CopyStep {
    FetchMeta,
    CopySst {
        total: usize,
        running: usize,
        done: usize,
    },
    SaveMeta,
}

impl CopyStep {
    pub fn stage_name(&self) -> &'static str {
        match self {
            CopyStep::FetchMeta => "FetchMeta",
            CopyStep::CopySst { .. } => "CopySst",
            CopyStep::SaveMeta => "SaveMeta",
        }
    }
}

pub trait ReportCopyStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: CopyStep) {}
}

impl ReportCopyStepTrait for NoopReporter {}

#[derive(Debug, Serialize, Deserialize)]
pub struct CopiedPackedBackup {
    pub new_exotic_path: String,
    pub files_copied: usize,
}

pub struct CopyPackedRun {
    menv: MigratePackEnv,
    target_prefix: String,
    new_name: String,
    reporter: Arc<dyn ReportCopyStepTrait>,
}

impl CopyPackedRun {
    pub fn new(
        menv: MigratePackEnv,
        target_prefix: impl ToString,
        reporter: Arc<dyn ReportCopyStepTrait>,
    ) -> Self {
        Self {
            menv,
            target_prefix: target_prefix.to_string(),
            new_name: Utc::now().format("_meta/%Y%d%m/%H%M%S.meta").to_string(),
            reporter,
        }
    }

    fn prefixed(&self, pathlike: impl Display) -> String {
        let cluster_id = self.menv.get_packed_backup().cluster_id;
        format!(
            "{}/{}/{}/{}",
            self.menv.dfs.get_prefix().trim_matches('/'),
            self.target_prefix.trim_matches('/'),
            cluster_id,
            pathlike
        )
    }

    pub async fn execute(&mut self) -> Result<CopiedPackedBackup> {
        let new_files = self.copy_ssts().await?;

        self.reporter.report_step(CopyStep::SaveMeta);
        let files_copied = new_files.len();
        let new_meta_path = self.prefixed(&self.new_name);
        let new_content_bucket = self.menv.bucket();
        self.menv
            .save_patched_meta_to(&new_meta_path, move |meta| {
                meta.content_file_refs = new_files.into();
                meta.content_bucket = new_content_bucket;
            })
            .await?;
        let copied = CopiedPackedBackup {
            new_exotic_path: format!("{}/{}", self.menv.bucket(), new_meta_path),
            files_copied,
        };
        Ok(copied)
    }

    async fn copy_ssts(&self) -> Result<Vec<FileRef>> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        let mut new_files = vec![];
        let total_ssts = self.menv.packed.content_file_refs.len();
        for file in self.menv.packed.get_content_file_refs() {
            self.reporter.report_step(CopyStep::CopySst {
                total: total_ssts,
                running: futures.len(),
                done: new_files.len(),
            });

            if futures.len() > max_conc {
                new_files.push(futures.try_next().await?.unwrap());
            }

            let source_key = self.menv.get_file_copy_source(file);
            let file_key = self.menv.rel_file_key(
                file.file_id,
                FileType::from_u8(file.file_type as u8).unwrap_or(FileType::Sst),
            );
            let target_key = self.prefixed(file_key);
            let mut new_file = file.clone();
            let file_size = self.menv.estimate_file_size(file);
            let limiter = self.menv.limiter();
            // NOTE: No unconsume on failure. raw_copy_object is a server-side
            // S3 copy — data never flows through this process, so we cannot
            // know how many bytes were actually transferred before the error.
            // Consuming the budget upfront and not rolling back is intentional:
            // it keeps the limiter conservative under transient S3 errors.
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                self.menv
                    .dfs
                    .raw_copy_object(&source_key, &target_key, None, None)
                    .await?;
                new_file.set_file_abs_path(target_key);
                Result::Ok(new_file)
            });
        }

        while let Some(file) = futures.try_next().await? {
            new_files.push(file);
            self.reporter.report_step(CopyStep::CopySst {
                total: total_ssts,
                running: futures.len(),
                done: new_files.len(),
            });
        }

        Ok(new_files)
    }
}

#[derive(Serialize, Debug)]
#[serde(untagged)]
pub enum UnpackStep {
    VerifyBackup { total: usize, finished: usize },
    AllocateNewIds,
    MoveTableFiles { total: usize, finished: usize },
    WriteNewMeta,
}

impl UnpackStep {
    pub fn stage_name(&self) -> &'static str {
        match self {
            UnpackStep::VerifyBackup { .. } => "VerifyBackup",
            UnpackStep::AllocateNewIds => "AllocateNewIds",
            UnpackStep::MoveTableFiles { .. } => "MoveTableFiles",
            UnpackStep::WriteNewMeta => "WriteNewMeta",
        }
    }
}

pub trait ReportUnpackStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: UnpackStep) {}
}

impl ReportUnpackStepTrait for NoopReporter {}

pub struct UnpackRun {
    menv: MigratePackEnv,
    pd_client: Arc<dyn PdClient>,
    id_remap: BTreeMap<u64, u64>,
    reporter: Arc<dyn ReportUnpackStepTrait>,
}

impl UnpackRun {
    pub fn new(
        env: MigratePackEnv,
        pd_client: Arc<dyn PdClient>,
        reporter: Arc<dyn ReportUnpackStepTrait>,
    ) -> Self {
        Self {
            menv: env,
            pd_client,
            id_remap: BTreeMap::new(),
            reporter,
        }
    }

    pub async fn execute(&mut self) -> Result<String> {
        if self.menv.packed.unpacked {
            return Err(Error::Incompatible(format!(
                "the backup is already unpacked, you may unpack {:?} instead",
                self.menv.packed.unpacked_from
            )));
        }
        self.unpack_ssts().await?;

        let packed_backup_name = Utc::now()
            .format("exotic/%Y%m%d/%H%M%S.packed.meta")
            .to_string();
        let cluster_id = self.pd_client.get_cluster_id()?;
        self.menv
            .save_patched_meta_to_rel(&packed_backup_name, |packed| {
                // Set to the current cluster id.
                // So we know the backup meta was deeply copied.
                packed.set_cluster_id(cluster_id);
                packed.set_unpacked(true);
                packed.set_unpacked_from(self.menv.exotic_path.clone());
                packed.clear_content_file_refs();
            })
            .await?;
        Ok(packed_backup_name)
    }

    pub async fn unpack_ssts(&mut self) -> Result<()> {
        let total = self.menv.packed.shards.len();
        for (finished, cs) in self.menv.packed.get_shards().iter().enumerate() {
            self.reporter
                .report_step(UnpackStep::VerifyBackup { total, finished });
            Self::verify_changeset_recoverable(cs)?;
        }
        self.reporter.report_step(UnpackStep::VerifyBackup {
            total,
            finished: total,
        });
        self.move_files().await?;
        let mut shards = self.menv.packed.take_shards();
        for shard in shards.iter_mut() {
            self.rewrite_changeset(shard)?;
        }
        self.menv.packed.set_shards(shards);
        Ok(())
    }

    async fn paged_allocate_new_ids(&self) -> Result<Vec<u64>> {
        let id_alloc = PdIdAllocator::new(self.pd_client.clone());
        let to_allocate = self
            .menv
            .packed
            .get_content_file_refs()
            .iter()
            .map(|file| file.file_id)
            .collect::<HashSet<_>>()
            .len();
        let mut new_ids = Vec::with_capacity(to_allocate);
        while new_ids.len() < to_allocate {
            // PD's default configuration allows allocate 1 << 18 tso per `tso` call.
            // Leave a buffer here to avoid cannot allocate tso when tso server is busy.
            const MAX_ID_BATCH: usize = 1 << 15;
            let need_to_allocate = to_allocate - new_ids.len();
            let allocate_batch = Ord::min(MAX_ID_BATCH, need_to_allocate);
            new_ids.extend(id_alloc.alloc_id_async(allocate_batch).await?);
        }
        assert_eq!(new_ids.len(), to_allocate);
        Ok(new_ids)
    }

    async fn move_files(&mut self) -> Result<()> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        self.reporter.report_step(UnpackStep::AllocateNewIds);
        let new_ids = self.paged_allocate_new_ids().await?;
        let total = new_ids.len();
        let mut finished = 0usize;

        let mut seen_files = HashSet::with_capacity(total);
        for (file, new_id) in self
            .menv
            .packed
            .get_content_file_refs()
            .iter()
            .filter(|file| seen_files.insert(file.file_id))
            .zip(new_ids.iter())
        {
            self.reporter
                .report_step(UnpackStep::MoveTableFiles { total, finished });
            if futures.len() > max_conc {
                futures.try_next().await?;
                finished += 1;
            }
            let source_key = format!(
                "{}/{}",
                self.menv.packed.content_bucket,
                file.get_file_abs_path()
            );
            let file_size = self.menv.estimate_file_size(file);
            self.id_remap.insert(file.file_id, *new_id);
            let new_id = *new_id;
            let target_key = self.menv.dfs.file_key(
                new_id,
                FileType::from_u8(file.file_type as u8).ok_or_else(|| {
                    Error::Other(box_err!("unknown file type {}", file.file_type))
                })?,
            );
            let dfs = self.menv.dfs.as_ref();
            let limiter = self.menv.limiter();
            // NOTE: Same as copy — no unconsume on failure; see comment above.
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                dfs.raw_copy_object(&source_key, &target_key, None, None)
                    .await?;
                Result::Ok(())
            });
        }

        futures
            .try_for_each(|()| {
                finished += 1;
                self.reporter
                    .report_step(UnpackStep::MoveTableFiles { total, finished });

                futures::future::ok(())
            })
            .await?;
        Ok(())
    }

    fn verify_changeset_recoverable(changeset: &ChangeSet) -> Result<()> {
        macro_rules! zz_compatible_check {
            ($e:expr) => {
                if !$e {
                    return Err(Error::Incompatible(format!(
                        "requirement {} not satisfied",
                        stringify!($e)
                    )));
                }
            };
        }
        zz_compatible_check!(!changeset.has_compaction());
        zz_compatible_check!(!changeset.has_flush());
        zz_compatible_check!(!changeset.has_initial_flush());
        zz_compatible_check!(!changeset.has_split());
        zz_compatible_check!(!changeset.shard_delete);
        zz_compatible_check!(!changeset.has_ingest_files());
        zz_compatible_check!(!changeset.has_destroy_range());
        zz_compatible_check!(!changeset.has_truncate_ts());
        zz_compatible_check!(!changeset.has_trim_over_bound());
        zz_compatible_check!(!changeset.has_restore_shard());
        zz_compatible_check!(!changeset.has_major_compaction());
        zz_compatible_check!(!changeset.has_update_schema_meta());
        zz_compatible_check!(!changeset.has_columnar_compaction());
        zz_compatible_check!(!changeset.has_update_vector_index());
        zz_compatible_check!(!changeset.clear_columnar);

        validate_derived_index_ids(changeset)?;
        let snap = changeset.get_snapshot();
        kvengine::table::blobtable::validate_blob_id_map(
            &snap.blob_id_map,
            snap.get_blob_creates().iter().map(|b| b.id),
        )
        .map_err(|err| Error::Incompatible(err.to_string()))?;
        if changeset.has_parent() {
            Self::verify_changeset_recoverable(changeset.get_parent())?;
        }
        Ok(())
    }

    fn rewrite_changeset(&self, changeset: &mut ChangeSet) -> Result<()> {
        // This changeset was generated by `to_pb`, it should contains a snapshot only.

        let shard_id = changeset.shard_id;
        let snap = changeset.snapshot.get_mut_ref();
        let remap = |id: &mut u64, ty: &str| -> Result<()> {
            let old_id = *id;
            let new_id = self.id_remap.get(&old_id).ok_or_else(|| {
                Error::Other(box_err!(
                    "remap of type {} with id {} not found",
                    ty,
                    old_id
                ))
            })?;
            info!("remapping table id."; "old_id" => old_id, "new_id" => *new_id, "type" => %ty);
            *id = *new_id;
            Ok(())
        };

        // Compose existing reference mappings directly to the new physical IDs.
        let mapped_files: HashSet<_> = snap.blob_id_map.values().copied().collect();
        let mut blob_id_map = std::mem::take(&mut snap.blob_id_map);
        for physical_id in blob_id_map.values_mut() {
            remap(physical_id, "BlobTable")?;
        }
        for blob in snap.mut_blob_creates().iter_mut() {
            let old_id = blob.id;
            remap(&mut blob.id, "BlobTable")?;
            if !mapped_files.contains(&old_id) {
                blob_id_map.insert(old_id, blob.id);
            }
        }
        blob_id_map.retain(|reference_id, physical_id| reference_id != physical_id);
        snap.blob_id_map = blob_id_map;
        kvengine::table::blobtable::validate_blob_id_map(
            &snap.blob_id_map,
            snap.get_blob_creates().iter().map(|b| b.id),
        )
        .map_err(|err| Error::Incompatible(err.to_string()))?;
        for table_create in snap.mut_table_creates().iter_mut() {
            remap(&mut table_create.id, "NormalTable")?;
        }
        for l0_create in snap.mut_l0_creates().iter_mut() {
            remap(&mut l0_create.id, "L0TableFile")?;
        }
        for unconverted_l0 in snap.mut_unconverted_l0s().iter_mut() {
            remap(unconverted_l0, "UnconvertedL0")?;
        }
        for columnar_create in snap.mut_columnar_creates().iter_mut() {
            remap(&mut columnar_create.id, "ColumnarTable")?;
        }
        for vector_index in snap.mut_vector_indexes().iter_mut() {
            for vfile in vector_index.mut_files().iter_mut() {
                remap(&mut vfile.id, "VectorIndexFile")?;
            }
        }
        for file in snap.mut_fts_l0_files().iter_mut() {
            remap(&mut file.id, "FtsPackedFile")?;
        }
        for file in snap.mut_fts_l1_files().iter_mut() {
            remap(&mut file.id, "FtsPackedFile")?;
        }
        for file in snap.mut_fts_l2_files().iter_mut() {
            remap(&mut file.id, "FtsDedicatedFile")?;
        }
        for pending_l0_id in snap.mut_fts_pending_l0_ids() {
            remap(pending_l0_id, "FtsPendingColumnarL0")?;
        }

        let properties = kvengine::shard::Properties::new().apply_pb(snap.get_properties());
        let mut helper =
            TxnFileRefPropertyHelper::from_property(properties.get(TXN_FILE_REF)).unwrap();
        for tref in helper.mut_txn_file_refs() {
            for chunk_id in tref.mut_chunk_ids() {
                remap(chunk_id, "TxnFiles")?;
            }
        }
        properties.set(TXN_FILE_REF, &helper.marshall());
        snap.set_properties(properties.to_pb(shard_id));

        if changeset.has_parent() {
            self.rewrite_changeset(changeset.mut_parent())?;
        }

        Ok(())
    }
}

pub mod offline_pd {
    use std::{
        collections::{BTreeMap, HashMap},
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use bstr::ByteSlice;
    use dashmap::DashMap;
    use futures::{FutureExt, future};
    use kvproto::keyspacepb::{KeyspaceMeta as ProtoKeyspaceMeta, KeyspaceState};
    use pd_client::{PdClient, PdFuture, pd_control::KeyspaceMeta};
    use protobuf::Message;
    use security::GetSecurityManager;
    use tikv_util::box_err;
    use txn_types::TimeStamp;

    use crate::error::{Error, Result};

    #[derive(Default)]
    pub struct OfflinePd {
        cluster_id: u64,
        etcd: BTreeMap<Vec<u8>, Vec<u8>>,
        last_tso: Mutex<TimeStamp>,
    }

    impl GetSecurityManager for OfflinePd {}

    #[async_trait]
    impl PdClient for OfflinePd {
        fn batch_get_tso(&self, count: u32) -> PdFuture<TimeStamp> {
            let now = TimeStamp::compose(TimeStamp::physical_now(), 0);
            let mut last_tso = self.last_tso.lock().unwrap();
            if now > *last_tso {
                // Fast-forward tso when phsyical tso advanced.
                *last_tso = (now.into_inner() + count as u64).into();
            } else {
                *last_tso = (last_tso.into_inner() + count as u64).into();
            }
            future::ok(*last_tso).boxed()
        }

        fn get_keyspace_gc_safepoint_v2_cache(&self) -> Arc<DashMap<u32, u64>> {
            Arc::default()
        }

        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(self.cluster_id)
        }
    }

    impl OfflinePd {
        pub async fn new(
            cluster_id: u64,
            keyspace_meta: HashMap<Vec<u8>, Vec<u8>>,
        ) -> Result<Self> {
            let tso = TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner();
            Ok(Self {
                cluster_id,
                etcd: keyspace_meta.into_iter().collect(),
                last_tso: Mutex::new(tso.into()),
            })
        }

        pub fn keyspace_id(&self, keyspace: &str) -> Result<u32> {
            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                let id: u32 = keyspace.strip_prefix("ks").unwrap().parse().unwrap();
                Ok(id)
            });
            self.etcd
                .get(&keyspace_id_key(keyspace, self.cluster_id))
                .ok_or_else(|| {
                    Error::Other(box_err!(
                        "keyspace {} not found in the backup PD meta; cluster id = {}",
                        keyspace,
                        self.cluster_id
                    ))
                })
                .and_then(|val| {
                    val.as_slice()
                        .to_str_lossy()
                        .parse()
                        .map_err(|err| Error::Other(box_err!("parse keyspace ID failed: {}", err)))
                })
        }

        /// Loads the state-bearing metadata backed up for an exact keyspace.
        pub fn get_keyspace_by_name(&self, keyspace: &str) -> Result<KeyspaceMeta> {
            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                let id: u32 = keyspace.strip_prefix("ks").unwrap().parse().unwrap();
                Ok(KeyspaceMeta {
                    id,
                    name: keyspace.to_owned(),
                    state: "ENABLED".to_owned(),
                    ..Default::default()
                })
            });
            let id = self.keyspace_id(keyspace)?;
            let value = self
                .etcd
                .get(&super::keyspace_meta_key(id, self.cluster_id))
                .ok_or_else(|| {
                    Error::Other(box_err!(
                        "keyspace {} metadata not found in the backup PD meta; cluster id = {}",
                        keyspace,
                        self.cluster_id
                    ))
                })?;
            let meta = parse_keyspace_meta(value)?;
            validate_keyspace_identity(&meta, id, keyspace)?;
            Ok(meta)
        }

        /// Loads all parseable keyspaces and counts metadata records that were
        /// skipped.
        pub fn get_all_keyspaces(&self) -> Result<(HashMap<u32, KeyspaceMeta>, usize)> {
            let mut res = HashMap::new();

            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                for i in 0..100 {
                    let mut meta = KeyspaceMeta::default();
                    meta.id = i;
                    meta.name = format!("ks{i}");
                    meta.state = "ENABLED".to_owned();
                    res.insert(i, meta);
                }
                Ok((res.clone(), 0))
            });

            let mut skipped = 0;
            let prefix = keyspace_meta_prefix_key(self.cluster_id);
            for (k, v) in self.etcd.range(prefix.clone()..) {
                if !k.starts_with(&prefix) {
                    break;
                }
                match parse_keyspace_meta(v) {
                    Ok(meta) => {
                        res.insert(meta.id, meta);
                    }
                    Err(_) => skipped += 1,
                }
            }

            Ok((res, skipped))
        }
    }

    fn keyspace_id_key(keyspace: &str, cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/id/{}", cluster_id, keyspace).into_bytes()
    }

    fn keyspace_meta_prefix_key(cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/meta/", cluster_id).into_bytes()
    }

    fn parse_keyspace_meta(value: &[u8]) -> Result<KeyspaceMeta> {
        let mut proto = ProtoKeyspaceMeta::default();
        proto.merge_from_bytes(value).map_err(|err| {
            Error::Other(box_err!("parse keyspace metadata protobuf failed: {}", err))
        })?;
        let state = match proto.get_state() {
            KeyspaceState::Enabled => "ENABLED",
            KeyspaceState::Disabled => "DISABLED",
            KeyspaceState::Archived => "ARCHIVED",
            KeyspaceState::Tombstone => "TOMBSTONE",
        };
        Ok(KeyspaceMeta {
            id: proto.get_id(),
            name: proto.get_name().to_owned(),
            state: state.to_owned(),
            created_at: proto.get_created_at().try_into().map_err(|_| {
                Error::Other(box_err!(
                    "keyspace {} has a negative creation timestamp",
                    proto.get_id()
                ))
            })?,
            state_changed_at: proto.get_state_changed_at().try_into().map_err(|_| {
                Error::Other(box_err!(
                    "keyspace {} has a negative state change timestamp",
                    proto.get_id()
                ))
            })?,
            config: proto.get_config().clone(),
        })
    }

    fn validate_keyspace_identity(
        meta: &KeyspaceMeta,
        expected_id: u32,
        expected_name: &str,
    ) -> Result<()> {
        if (meta.id, meta.name.as_str()) != (expected_id, expected_name) {
            return Err(Error::Incompatible(format!(
                "backup metadata itself is inconsistent (this should be extremely rare): \
                 keyspace name {:?} maps to ID {}, but the referenced metadata contains name {:?} \
                 and ID {}",
                expected_name, expected_id, meta.name, meta.id
            )));
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn test_get_keyspace_by_name_validates_metadata_identity() {
            const CLUSTER_ID: u64 = 42;
            const MAPPED_ID: u32 = 7;
            const REQUESTED_NAME: &str = "requested";

            for (case, metadata_id, metadata_name, accepted) in [
                ("matching identity", MAPPED_ID, REQUESTED_NAME, true),
                ("mismatched ID", MAPPED_ID + 1, REQUESTED_NAME, false),
                ("mismatched name", MAPPED_ID, "other", false),
                ("default identity", 0, "", false),
            ] {
                let mut proto = ProtoKeyspaceMeta::default();
                proto.set_id(metadata_id);
                proto.set_name(metadata_name.to_owned());
                proto.set_state(KeyspaceState::Enabled);

                let keyspace_meta = HashMap::from([
                    (
                        keyspace_id_key(REQUESTED_NAME, CLUSTER_ID),
                        MAPPED_ID.to_string().into_bytes(),
                    ),
                    (
                        super::super::keyspace_meta_key(MAPPED_ID, CLUSTER_ID),
                        proto.write_to_bytes().unwrap(),
                    ),
                ]);
                let pd = OfflinePd::new(CLUSTER_ID, keyspace_meta).await.unwrap();

                let result = pd.get_keyspace_by_name(REQUESTED_NAME);
                assert_eq!(result.is_ok(), accepted, "case: {case}, result: {result:?}");
                if let Err(err) = result {
                    assert!(
                        err.to_string().contains(
                            "backup metadata itself is inconsistent \
                             (this should be extremely rare)"
                        ),
                        "case: {case}, error: {err}"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

<<<<<<< HEAD
=======
    struct AccountDfs {
        source_account: &'static str,
        objects: Mutex<HashMap<(&'static str, String), Bytes>>,
        runtime: tokio::runtime::Runtime,
    }

    #[async_trait]
    impl Dfs for AccountDfs {
        async fn exists(
            &self,
            id: u64,
            opts: kvengine::dfs::Options,
        ) -> kvengine::dfs::Result<bool> {
            Ok(self
                .objects
                .lock()
                .unwrap()
                .contains_key(&("origin", self.file_key(id, opts.file_type))))
        }

        async fn size(&self, id: u64, opts: kvengine::dfs::Options) -> kvengine::dfs::Result<u64> {
            Ok(self.read_file(id, opts).await?.len() as u64)
        }

        async fn read_file(
            &self,
            id: u64,
            opts: kvengine::dfs::Options,
        ) -> kvengine::dfs::Result<Bytes> {
            let key = self.file_key(id, opts.file_type);
            self.get_object(key.clone(), key, Default::default()).await
        }

        async fn create(
            &self,
            id: u64,
            data: Bytes,
            opts: kvengine::dfs::Options,
        ) -> kvengine::dfs::Result<()> {
            self.put_object(self.file_key(id, opts.file_type), data, String::new())
                .await
        }

        async fn remove(&self, id: u64, _: Option<u64>, opts: kvengine::dfs::Options) {
            self.permanently_remove(id, opts).await.unwrap();
        }

        async fn permanently_remove(
            &self,
            id: u64,
            opts: kvengine::dfs::Options,
        ) -> kvengine::dfs::Result<()> {
            self.delete_object(self.file_key(id, opts.file_type), String::new())
                .await
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            &self.runtime
        }

        fn get_prefix(&self) -> String {
            "cse".into()
        }

        fn get_storage_name(&self) -> String {
            "shared-container".into()
        }

        fn copy_source_is_local(&self) -> bool {
            self.source_account == "origin"
        }

        async fn get_object(
            &self,
            key: String,
            _: String,
            _: engine_traits::GetObjectOptions,
        ) -> kvengine::dfs::Result<Bytes> {
            self.objects
                .lock()
                .unwrap()
                .get(&("origin", key.clone()))
                .cloned()
                .ok_or(kvengine::dfs::Error::NoSuchKey(key))
        }

        async fn put_object(
            &self,
            key: String,
            data: Bytes,
            _: String,
        ) -> kvengine::dfs::Result<()> {
            self.objects.lock().unwrap().insert(("origin", key), data);
            Ok(())
        }

        async fn delete_object(&self, key: String, _: String) -> kvengine::dfs::Result<()> {
            self.objects.lock().unwrap().remove(&("origin", key));
            Ok(())
        }

        async fn raw_copy_object(
            &self,
            source: &str,
            target: &str,
            _: Option<&kvengine::dfs::Tagging>,
            _: Option<&str>,
        ) -> kvengine::dfs::Result<()> {
            let source = source.strip_prefix("shared-container/").unwrap();
            let mut objects = self.objects.lock().unwrap();
            let data = objects
                .get(&(self.source_account, source.to_owned()))
                .cloned()
                .ok_or_else(|| kvengine::dfs::Error::NoSuchKey(source.to_owned()))?;
            objects.insert(("origin", target.to_owned()), data);
            Ok(())
        }
    }

    #[test]
    fn test_direct_restore_same_container_requires_same_account() {
        for source_account in ["origin", "mirror"] {
            let dfs = Arc::new(AccountDfs {
                source_account,
                objects: Mutex::new(HashMap::new()),
                runtime: tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
            });
            let data = Bytes::from_static(b"mirrored SST contents");
            let key = dfs.file_key(123, FileType::Sst);
            let mut packed = PackedBackup::new();
            packed.set_cluster_id(42);
            packed.set_content_bucket(dfs.get_storage_name());
            let mut cs = ChangeSet::new();
            cs.set_shard_id(1);
            cs.mut_snapshot()
                .mut_l0_creates()
                .push(kvenginepb::L0Create {
                    id: 123,
                    ..Default::default()
                });
            packed.mut_shards().push(cs);
            packed.mut_content_file_refs().push(FileRef {
                file_id: 123,
                file_type: FileType::Sst as u32,
                file_abs_path: key.clone(),
                ..Default::default()
            });
            // Both accounts have identical container names, object keys and
            // manifests. Only the mirror still has its SST after origin GC.
            for account in ["origin", "mirror"] {
                let mut objects = dfs.objects.lock().unwrap();
                objects.insert(
                    (account, "backup.meta".into()),
                    packed.write_to_bytes().unwrap().into(),
                );
                objects.insert((account, key.clone()), data.clone());
            }
            if source_account == "mirror" {
                dfs.objects.lock().unwrap().remove(&("origin", key.clone()));
            }
            futures::executor::block_on(async {
                let env = MigratePackEnv::load_exotic(dfs.clone(), "shared-container/backup.meta")
                    .await
                    .unwrap();
                match env.prepare_restore(42) {
                    PackedRestoreSource::Direct(_) => assert_eq!(source_account, "origin"),
                    PackedRestoreSource::Unpack(env) => {
                        assert_eq!(source_account, "mirror");
                        dfs.get_object(key.clone(), key.clone(), Default::default())
                            .await
                            .expect_err("the origin SST must already have been collected");
                        let pd = Arc::new(OfflinePd::new(42, HashMap::new()).await.unwrap());
                        let mut run = UnpackRun::new(env, pd, Arc::new(NoopReporter));
                        run.move_files().await.unwrap();
                        let copied = dfs.file_key(run.id_remap[&123], FileType::Sst);
                        assert_eq!(
                            dfs.get_object(copied.clone(), copied, Default::default())
                                .await
                                .unwrap(),
                            data
                        );
                    }
                }
            });
        }
    }

    #[test]
    fn test_direct_restore_requires_complete_cluster_file_references() {
        let dfs = kvengine::dfs::InMemFs::new();
        let mut packed = PackedBackup::default();
        packed.set_cluster_id(42);
        packed.set_content_bucket(dfs.get_storage_name());
        let mut cs = ChangeSet::default();
        cs.set_shard_id(1);
        cs.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 123,
                ..Default::default()
            });
        packed.mut_shards().push(cs);
        let file = FileRef {
            file_id: 123,
            file_type: FileType::Sst as u32,
            file_abs_path: dfs.file_key(123, FileType::Sst),
            ..Default::default()
        };
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_content_file_refs().push(file.clone());
        assert!(can_restore_without_unpack(&packed, 42, &dfs));
        assert!(!can_restore_without_unpack(&packed, 43, &dfs));
        packed.mut_content_file_refs()[0].file_abs_path = "backup/new_tables/123.sst".into();
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_content_file_refs()[0] = file;
        packed.mut_content_file_refs()[0].file_type += 256;
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_content_file_refs()[0].file_type = FileType::Sst as u32;
        packed.set_content_bucket("other-bucket".into());
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
    }

    #[test]
    fn test_direct_restore_covers_all_file_types_and_shared_references() {
        let dfs = kvengine::dfs::InMemFs::new();
        let mut cs = ChangeSet::new();
        cs.set_shard_id(1);
        let snapshot = cs.mut_snapshot();
        snapshot.mut_l0_creates().push(kvenginepb::L0Create {
            id: 1,
            ..Default::default()
        });
        snapshot.mut_table_creates().push(kvenginepb::TableCreate {
            id: 2,
            ..Default::default()
        });
        snapshot.mut_blob_creates().push(kvenginepb::BlobCreate {
            id: 3,
            ..Default::default()
        });
        snapshot
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 4,
                ..Default::default()
            });
        snapshot.mut_schema_meta().set_file_id(5);
        let mut vector = kvenginepb::VectorIndex::new();
        vector.mut_files().push(kvenginepb::VectorIndexFile {
            id: 6,
            ..Default::default()
        });
        snapshot.mut_vector_indexes().push(vector);
        snapshot
            .mut_fts_l0_files()
            .push(kvenginepb::FtsPackedFileInfo {
                id: 7,
                ..Default::default()
            });
        snapshot
            .mut_fts_l1_files()
            .push(kvenginepb::FtsPackedFileInfo {
                id: 8,
                ..Default::default()
            });
        snapshot
            .mut_fts_l2_files()
            .push(kvenginepb::FtsDedFileInfo {
                id: 9,
                ..Default::default()
            });
        let mut txn_refs = kvenginepb::TxnFileRefs::new();
        let mut txn_ref = kvenginepb::TxnFileRef::new();
        txn_ref.set_chunk_ids(vec![11, 10, 11]);
        txn_refs.mut_txn_file_refs().push(txn_ref);
        snapshot
            .mut_properties()
            .mut_keys()
            .push(TXN_FILE_REF.to_owned());
        snapshot
            .mut_properties()
            .mut_values()
            .push(txn_refs.write_to_bytes().unwrap());
        snapshot.mut_unconverted_l0s().push(1);
        snapshot.mut_fts_pending_l0_ids().push(4);

        let files = [
            (FileType::Sst, 1),
            (FileType::Sst, 2),
            (FileType::Blob, 3),
            (FileType::Columnar, 4),
            (FileType::Schema, 5),
            (FileType::VectorIndex, 6),
            (FileType::FtsPackedFile, 7),
            (FileType::FtsPackedFile, 8),
            (FileType::FtsDedicatedFile, 9),
            (FileType::TxnChunk, 10),
            (FileType::TxnChunk, 11),
        ];
        let mut packed = PackedBackup::new();
        packed.set_cluster_id(42);
        packed.set_content_bucket(dfs.get_storage_name());
        packed.mut_shards().push(cs.clone());
        cs.set_shard_id(2);
        packed.mut_shards().push(cs);
        for (file_type, file_id) in files {
            packed.mut_content_file_refs().push(FileRef {
                file_type: file_type as u32,
                file_id,
                file_abs_path: dfs.file_key(file_id, file_type),
                ..Default::default()
            });
        }
        assert!(can_restore_without_unpack(&packed, 42, &dfs));
        for (index, expected) in files.iter().enumerate() {
            let file = packed.mut_content_file_refs().remove(index);
            assert!(
                !can_restore_without_unpack(&packed, 42, &dfs),
                "missing {:?}",
                expected
            );
            packed.mut_content_file_refs().insert(index, file);
        }
        // A canonical reference with the wrong type must not cover the same ID.
        packed.mut_content_file_refs()[0].file_type = FileType::Blob as u32;
        packed.mut_content_file_refs()[0].file_abs_path = dfs.file_key(1, FileType::Blob);
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
    }

    #[test]
    fn test_unpack_rejects_invalid_worklists_before_copying() {
        struct VerifyOnlyReporter;
        impl ReportUnpackStepTrait for VerifyOnlyReporter {
            fn report_step(&self, step: UnpackStep) {
                assert!(matches!(step, UnpackStep::VerifyBackup { .. }));
            }
        }

        let dfs: Arc<dyn Dfs> = Arc::new(kvengine::dfs::InMemFs::new());
        for (unconverted, id) in [(true, 7), (true, 99), (false, 7), (false, 8), (false, 99)] {
            let mut shard = ChangeSet::new();
            shard.shard_id = 42;
            let snap = shard.mut_snapshot();
            snap.mut_l0_creates().push(kvenginepb::L0Create {
                id: 7,
                ..Default::default()
            });
            snap.mut_columnar_creates()
                .push(kvenginepb::ColumnarCreate {
                    id: 8,
                    level: 1,
                    ..Default::default()
                });
            if unconverted {
                snap.mut_unconverted_l0s().push(id);
                // ID 7 exists in this shard but belongs to a columnar file here.
                if id == 7 {
                    snap.clear_l0_creates();
                    snap.mut_columnar_creates()[0].id = id;
                }
            } else {
                snap.mut_fts_pending_l0_ids().push(id);
            }
            let mut packed = PackedBackup::new();
            packed.mut_shards().push(shard);
            let env = MigratePackEnv {
                dfs: dfs.clone(),
                packed,
                exotic_path: String::new(),
                limiter: None,
                file_sizes: HashMap::new(),
            };
            let pd = Arc::new(
                futures::executor::block_on(offline_pd::OfflinePd::new(1, HashMap::new())).unwrap(),
            );
            let mut run = UnpackRun::new(env, pd, Arc::new(VerifyOnlyReporter));
            let err = futures::executor::block_on(run.execute())
                .unwrap_err()
                .to_string();
            assert!(err.contains("shard 42"), "{err}");
            assert!(err.contains(&format!("L0 {id}")), "{err}");
            assert!(run.id_remap.is_empty());
        }
    }

    #[test]
    fn test_direct_restore_rejects_dangling_derived_index_ids() {
        let dfs = kvengine::dfs::InMemFs::new();
        let mut cs = ChangeSet::new();
        cs.set_shard_id(1);
        let snapshot = cs.mut_snapshot();
        snapshot.mut_l0_creates().push(kvenginepb::L0Create {
            id: 7,
            ..Default::default()
        });
        snapshot
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 8,
                ..Default::default()
            });
        snapshot.mut_unconverted_l0s().push(7);
        snapshot.mut_fts_pending_l0_ids().push(8);
        let mut packed = PackedBackup::new();
        packed.set_cluster_id(42);
        packed.set_content_bucket(dfs.get_storage_name());
        packed.mut_shards().push(cs);
        for (file_type, file_id) in [(FileType::Sst, 7u64), (FileType::Columnar, 8)] {
            packed.mut_content_file_refs().push(FileRef {
                file_type: file_type as u32,
                file_id,
                file_abs_path: dfs.file_key(file_id, file_type),
                ..Default::default()
            });
        }
        assert!(can_restore_without_unpack(&packed, 42, &dfs));

        // A listed create still needs its declared file reference.
        for index in 0..packed.get_content_file_refs().len() {
            let file = packed.mut_content_file_refs().remove(index);
            assert!(!can_restore_without_unpack(&packed, 42, &dfs));
            packed.mut_content_file_refs().insert(index, file);
        }

        // A file reference does not cover an ID with no create in this shard.
        packed.mut_shards()[0].mut_snapshot().clear_l0_creates();
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0]
            .mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 7,
                ..Default::default()
            });
        packed.mut_shards()[0]
            .mut_snapshot()
            .clear_columnar_creates();
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        // Columnar Ln is not a pending L0.
        packed.mut_shards()[0]
            .mut_snapshot()
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 8,
                level: 1,
                ..Default::default()
            });
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));

        // Creates on another shard do not satisfy this shard's worklists.
        let mut other = ChangeSet::new();
        other.set_shard_id(2);
        other
            .mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 7,
                ..Default::default()
            });
        other
            .mut_snapshot()
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 8,
                ..Default::default()
            });
        packed.mut_shards()[0].mut_snapshot().clear_l0_creates();
        packed.mut_shards()[0]
            .mut_snapshot()
            .clear_columnar_creates();
        packed.mut_shards().push(other);
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
    }

    #[test]
    fn test_direct_restore_rejects_invalid_snapshots_and_txn_properties() {
        let dfs = kvengine::dfs::InMemFs::new();
        let mut packed = PackedBackup::new();
        packed.set_cluster_id(42);
        packed.set_content_bucket(dfs.get_storage_name());
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards().push(ChangeSet::new());
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0].mut_snapshot();
        assert!(can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0].set_parent(ChangeSet::new());
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0].clear_parent();
        packed.mut_shards()[0].mut_flush();
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0].clear_flush();
        packed.mut_shards()[0]
            .mut_snapshot()
            .mut_blob_id_map()
            .insert(1, 99);
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0]
            .mut_snapshot()
            .mut_blob_id_map()
            .clear();
        let properties = packed.mut_shards()[0].mut_snapshot().mut_properties();
        properties.mut_keys().push(TXN_FILE_REF.to_owned());
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        packed.mut_shards()[0]
            .mut_snapshot()
            .mut_properties()
            .mut_values()
            .push(vec![0xff]);
        assert!(!can_restore_without_unpack(&packed, 42, &dfs));
        // Duplicate properties use the last value, as shard loading does.
        let properties = packed.mut_shards()[0].mut_snapshot().mut_properties();
        properties.mut_keys().push(TXN_FILE_REF.to_owned());
        properties.mut_values().push(vec![]);
        assert!(can_restore_without_unpack(&packed, 42, &dfs));
    }

    #[test]
    fn test_named_unpacked_restore_validates_shard_worklists() {
        struct Reporter;
        impl ReportRestoreStepTrait for Reporter {
            fn report_step(&self, _: crate::restore_keyspace::RestoreStep) {}
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dfs: Arc<dyn Dfs> = Arc::new(AccountDfs {
            source_account: "origin",
            objects: Mutex::new(HashMap::new()),
            runtime: tokio::runtime::Runtime::new().unwrap(),
        });
        let pd = Arc::new(futures::executor::block_on(OfflinePd::new(42, HashMap::new())).unwrap());
        let work = tempfile::tempdir().unwrap();
        for in_parent in [false, true] {
            for unconverted in [false, true] {
                for valid in [false, true] {
                    let mut shard = ChangeSet::new();
                    shard.shard_id = 1;
                    let mut other = ChangeSet::new();
                    other.shard_id = 2;
                    other
                        .mut_snapshot()
                        .mut_l0_creates()
                        .push(kvenginepb::L0Create {
                            id: 7,
                            ..Default::default()
                        });
                    other
                        .mut_snapshot()
                        .mut_columnar_creates()
                        .push(kvenginepb::ColumnarCreate {
                            id: 8,
                            ..Default::default()
                        });
                    let checked = if in_parent {
                        shard.mut_parent().set_shard_id(3);
                        shard.mut_parent()
                    } else {
                        &mut shard
                    };
                    if valid {
                        checked.set_snapshot(other.get_snapshot().clone());
                    }
                    if unconverted {
                        checked.mut_snapshot().mut_unconverted_l0s().push(7);
                    } else {
                        checked.mut_snapshot().mut_fts_pending_l0_ids().push(8);
                    }
                    let mut packed = PackedBackup::new();
                    packed.set_unpacked(true);
                    packed.set_keyspace_id(1);
                    packed.set_backup_ts(10);
                    packed.mut_shards().push(shard);
                    packed.mut_shards().push(other);
                    // Unpacked manifests have no content_file_refs, including
                    // valid manifests created before this validation existed.
                    let name = "legacy-unpacked.packed.meta";
                    let path = crate::backup::packed_backup_prefixed(&dfs.get_prefix(), name);
                    runtime
                        .block_on(dfs.put_object(
                            path.clone(),
                            packed.write_to_bytes().unwrap().into(),
                            path,
                        ))
                        .unwrap();
                    let err = restore_keyspace::restore_keyspace(
                        1,
                        1,
                        restore_keyspace::RestoreSource::PackedBackupName(name.to_owned()),
                        Some(work.path().to_owned()),
                        dfs.clone(),
                        RestoreConfig::default(),
                        pd.clone(),
                        None,
                        &runtime,
                        Some(11),
                        None,
                        Arc::new(Reporter),
                        None,
                        None,
                    )
                    .unwrap_err();
                    if valid {
                        // Passing validation reaches the deliberately invalid
                        // timestamp before any engine or file access.
                        assert!(matches!(err, Error::PitrTsError(11, 0, 10)), "{err:?}");
                    } else {
                        let message = err.to_string();
                        let shard_id = if in_parent { 3 } else { 1 };
                        assert!(message.contains(&format!("shard {shard_id}")), "{message}");
                        assert!(message.contains("has no"), "{message}");
                        assert!(matches!(err, Error::Incompatible(_)), "{err:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_validated_direct_restore_rejects_other_cluster_or_dfs() {
        struct Reporter;
        impl ReportRestoreStepTrait for Reporter {
            fn report_step(&self, _: crate::restore_keyspace::RestoreStep) {}
        }
        let dfs: Arc<dyn Dfs> = Arc::new(kvengine::dfs::InMemFs::new());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        for (cluster_id, same_dfs) in [(43, true), (42, false)] {
            let mut packed = PackedBackup::new();
            packed.set_cluster_id(42);
            packed.set_keyspace_id(1);
            packed.set_content_bucket(dfs.get_storage_name());
            packed.mut_shards().push(ChangeSet::new());
            packed.mut_shards()[0].mut_snapshot();
            let source = MigratePackEnv {
                dfs: dfs.clone(),
                packed,
                exotic_path: String::new(),
                limiter: None,
                file_sizes: HashMap::new(),
            };
            let PackedRestoreSource::Direct(backup) = source.prepare_restore(42) else {
                panic!("valid direct backup rejected");
            };
            let mut env = RestorePackEnv {
                dfs: if same_dfs {
                    dfs.clone()
                } else {
                    Arc::new(kvengine::dfs::InMemFs::new())
                },
                pd_client: Arc::new(
                    futures::executor::block_on(OfflinePd::new(cluster_id, HashMap::new()))
                        .unwrap(),
                ),
                pd_control: None,
                target_keyspace: 1,
                reporter: Arc::new(Reporter),
                restore_config: RestoreConfig::default(),
                data_dir: Path::new("unused"),
                truncate_ts: None,
                master_key: None,
            };
            let err = restore_keyspace::restore_keyspace(
                1,
                1,
                restore_keyspace::RestoreSource::DirectPacked(Box::new(backup)),
                Some(env.data_dir.to_owned()),
                env.dfs.clone(),
                env.restore_config.clone(),
                env.pd_client.clone(),
                None,
                &runtime,
                None,
                None,
                env.reporter.clone(),
                None,
                None,
            )
            .unwrap_err();
            assert!(
                err.to_string()
                    .contains("different physical cluster or DFS"),
                "{err:?}"
            );
            // Independent callers still cannot restore an unchecked manifest.
            let err = env.execute(PackedBackup::new()).unwrap_err();
            assert!(err.to_string().contains("isn't ready"), "{err:?}");
        }
    }

>>>>>>> 83ab9b8a2c (backup: enhance online keyspaces pack backup (#7215))
    #[test]
    fn test_unpack_composes_blob_mappings_across_migrations() {
        let pd = Arc::new(futures::executor::block_on(OfflinePd::new(1, HashMap::new())).unwrap());
        let env = MigratePackEnv {
            dfs: Arc::new(kvengine::dfs::InMemFs::new()),
            packed: PackedBackup::default(),
            exotic_path: String::new(),
            limiter: None,
            file_sizes: HashMap::new(),
        };
        let mut run = UnpackRun::new(env, pd, Arc::new(NoopReporter));
        let mut cs = ChangeSet::new();
        for id in [900, 901] {
            let mut blob = kvenginepb::BlobCreate::new();
            blob.id = id;
            cs.mut_snapshot().mut_blob_creates().push(blob);
        }
        cs.mut_snapshot().blob_id_map.insert(100, 900);
        cs.set_parent(cs.clone());

        for (old_ids, new_ids) in [([900, 901], [1200, 1201]), ([1200, 1201], [1500, 1501])] {
            run.id_remap = old_ids
                .iter()
                .copied()
                .zip(new_ids.iter().copied())
                .collect();
            run.rewrite_changeset(&mut cs).unwrap();
            assert_eq!(
                cs.get_snapshot().blob_id_map,
                HashMap::from([(100, new_ids[0]), (901, new_ids[1])])
            );
            assert_eq!(
                cs.get_snapshot().blob_id_map,
                cs.get_parent().get_snapshot().blob_id_map
            );
            assert_eq!(
                cs.get_snapshot()
                    .get_blob_creates()
                    .iter()
                    .map(|b| b.id)
                    .collect::<Vec<_>>(),
                new_ids
            );
        }
    }

    #[test]
    fn test_pack_accepts_only_enabled_keyspaces() {
        for (state, accepted) in [
            ("ENABLED", true),
            ("DISABLED", false),
            ("ARCHIVED", false),
            ("TOMBSTONE", false),
        ] {
            let keyspace = KeyspaceMeta {
                id: 42,
                name: "test-keyspace".to_owned(),
                state: state.to_owned(),
                ..Default::default()
            };
            let result = ensure_keyspace_enabled(keyspace);
            assert_eq!(result.is_ok(), accepted, "state: {state}");
        }
    }

    #[test]
    fn test_build_file_size_map_includes_fts_files() {
        let mut packed = PackedBackup::new();
        let mut change_set = ChangeSet::new();
        let snap = change_set.mut_snapshot();

        let mut l0 = kvenginepb::FtsPackedFileInfo::new();
        l0.set_id(10);
        l0.set_meta_offset(100);
        snap.mut_fts_l0_files().push(l0);
        let mut l1 = kvenginepb::FtsPackedFileInfo::new();
        l1.set_id(11);
        l1.set_meta_offset(200);
        snap.mut_fts_l1_files().push(l1);
        let mut l2 = kvenginepb::FtsDedFileInfo::new();
        l2.set_id(12);
        l2.set_meta_offset(300);
        snap.mut_fts_l2_files().push(l2);
        packed.mut_shards().push(change_set);

        let sizes = build_file_size_map(&packed);

        assert_eq!(sizes[&10], (100.0 * TABLE_SIZE_MULTIPLIER) as u64);
        assert_eq!(sizes[&11], (200.0 * TABLE_SIZE_MULTIPLIER) as u64);
        assert_eq!(sizes[&12], (300.0 * TABLE_SIZE_MULTIPLIER) as u64);
    }

    #[test]
    fn test_online_pack_counts_shared_sst_once() {
        let dfs = kvengine::dfs::InMemFs::new();
        let sst = TableFile {
            id: 7,
            ftype: FileType::Sst,
            shard_id: 1,
            size: 1_000_000,
        };
        let shared = TableFile { shard_id: 2, ..sst };
        let blob = TableFile {
            id: 8,
            ftype: FileType::Blob,
            shard_id: 2,
            size: 50_000,
        };
        let (refs, size) = collect_online_pack_files(vec![sst, shared, blob], &dfs);
        assert_eq!(size, 1_050_000);
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].file_abs_path, dfs.file_key(7, FileType::Sst));
        assert_eq!(refs[1].file_abs_path, dfs.file_key(8, FileType::Blob));
    }
}
