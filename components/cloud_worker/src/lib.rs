// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod common;
mod coprocessor_pool;
pub mod dfs_gc;
mod encryption;
mod error;
mod load_data;
pub mod local_gc;
mod metrics;
pub mod native_br; // pub for tests.
pub mod raft_log_backup;
mod remote_cop;
mod remote_cop_batch;
mod schema_manager;
mod server;
mod txn_chunk;
mod worker_limiter;
mod worker_scaler;
mod write_sst;

use std::{
    fmt, fs,
    future::Future,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    thread,
    time::Duration,
};

use ::load_data::{
    metrics::LOAD_DATA_WRU_COST_COUNTER,
    task::{LoadDataConfig, ResourceGroupConfig},
};
use ::memory_profile::{
    AUTO_DUMP_METRIC_COMPONENT_CLOUD_WORKER, MemoryProfileAutoDumpConfig, spawn_auto_dump_observer,
};
use ::native_br::{backup::BackupConfig, restore::RestoreConfig};
use cloud_server::fatal;
use dashmap::DashMap;
use futures::future::join_all;
use hyper::Method;
use kvengine::{
    compaction::prefetch::SegmentFetcher,
    context::{IaCtx, new_meta_file_cache},
    dfs::{DFSConfig, Dfs},
    ia::{manager::IaManager, util::IaConfig},
    table::{
        ChecksumType,
        columnar::ColumnarMetaCache,
        sstable::{BlockCache, BlockCacheType},
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig},
};
use kvproto::metapb::Store;
#[cfg(feature = "testexport")]
pub use metrics::REMOTE_COMPACT_REQ_HANDLE_HISTOGRAM;
use metrics::WORKER_MEMORY_LIMITER_CURRENT_USED;
use pd_client::{
    PdClient, keyspace::init_keyspace_manager, util::get_all_stores_except_tiflash_async,
};
use prometheus::labels;
use replication_worker::{CdcMsg, ReplicationWorker, ReplicationWorkerConfig};
#[cfg(feature = "testexport")]
pub use schema_manager::get_keyspace_stats_from_store;
pub use schema_manager::{
    SchemaManager, SchemaManagerConfig, SchemaMgrContext, broadcast_schema_update_to_all_stores,
};
use security::{SecurityConfig, SecurityManager};
pub use server::get_cop_req_tag;
use slog_global::{crit, error, info, warn};
use tikv::config::MemoryConfig;
use tikv_util::{
    AsyncSafeRuntime,
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    memory::MemoryLimiter,
    shutdown_runtimes,
    sys::{
        SysQuota, get_global_memory_usage, record_global_memory_usage,
        thread::{StdThreadBuildWrapper, ThreadBuildWrapper},
    },
    worker::LazyWorker,
};
use tokio::sync::oneshot;
pub use txn_chunk::CreateTxnChunkResp;
#[cfg(not(feature = "testexport"))]
use worker_limiter::WorkerType;
#[cfg(feature = "testexport")]
pub use worker_limiter::WorkerType;

use crate::{
    load_data::{LoadDataManager, LoadDataWorkerConfig},
    local_gc::{LocalGcConfig, LocalGcRunner},
    native_br::{NativeBrConfig, NativeBrManager},
    remote_cop::{BlackListConfigWithReqTypes, RemoteCopServer},
    txn_chunk::TxnChunkHandler,
    worker_limiter::{
        CompactionLimiterConfig, CoprocessorLimiterConfig, TxnChunkLimiterConfig, WorkerLifecycle,
        WorkerLifecycleGuard, WorkerLimiter, WriteSstLimiterConfig,
    },
    worker_scaler::{
        LOAD_DATA_WORKER_ENV, LOAD_DATA_WORKER_WORKER_NUM_ENV, WorkerScaler, WorkerScalerConfig,
    },
    write_sst::WriteSstManager,
};

const BACKGROUND_WORKER_INTERVAL: Duration = Duration::from_secs(60); //1min
const RG_CONFIG_PATH: &str = "resource_group/controller";

const SERVER_READ_TIMEOUT: Duration = Duration::from_secs(600);
const SERVER_TCP_KEEPALIVE: Duration = Duration::from_secs(120);
const COMPACTOR_REGISTRATION_TIMEOUT: Duration = Duration::from_secs(5);
const COP_TOPN_MAX_PUSHDOWN_ROWS_DEFAULT: u64 = 0;

struct ServerFuture {
    http_server: Box<dyn Future<Output = hyper::Result<()>> + Send + Unpin>,
    _grpc_server: Option<RemoteCopServer>,
}

impl ServerFuture {
    pub fn new(
        http_server: Box<dyn Future<Output = hyper::Result<()>> + Send + Unpin>,
        grpc_server: Option<RemoteCopServer>,
    ) -> Self {
        ServerFuture {
            http_server,
            _grpc_server: grpc_server,
        }
    }
}

impl Future for ServerFuture {
    type Output = hyper::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.http_server).poll(cx)
    }
}

// Entry for `tikv_worker` binary.
pub fn run_cloud_worker(config: Config, config_file_path: Option<PathBuf>, pd: Arc<dyn PdClient>) {
    let worker_threads =
        SysQuota::cpu_cores_quota() * config.thread_pool_size_factor.clamp(1.0, 8.0);
    let thread_pool = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(worker_threads as usize)
            .thread_name("worker-server")
            .with_sys_hooks()
            .build()
            .unwrap(),
    ));
    let hyper_runtime = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("hyper-server")
            .build()
            .unwrap(),
    ));
    let encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
    let lifecycle = WorkerLifecycle::default();
    let _lifecycle_guard = lifecycle.close_on_drop();
    let (mut server, ctx, svc_handles) = start_server(
        config,
        config_file_path,
        thread_pool.clone(),
        worker_threads as usize,
        hyper_runtime.clone(),
        pd,
        lifecycle,
        encryption_key_manager,
    );
    let (close_tx, close_rx) = tokio::sync::oneshot::channel();
    if cfg!(unix) {
        thread::spawn(move || {
            cloud_server::signal_handler::wait_for_signal();
            close_tx.send(()).unwrap();
        });
    }
    let server_finished = hyper_runtime.block_on(async {
        tokio::select! {
            res = &mut server => {
                res.expect("cloud worker exit with error");
                true
            }
            _ = close_rx => false,
        }
    });
    // Keep one synchronous owner of `Context` until the Hyper server future has
    // fully exited so the final release of nested runtimes still happens on
    // this caller thread.
    ctx.lifecycle.close();
    let force = false;
    if server_finished {
        ctx.lifecycle.wait_drained();
    } else {
        let lifecycle = ctx.lifecycle.clone();
        hyper_runtime.block_on(async {
            let drain = tokio::task::spawn_blocking(move || lifecycle.wait_drained());
            let shutdown = async {
                drain.await.expect("worker drain panic");
                ctx.http_shutdown.cancel();
            };
            // Continue accepting and rejecting new requests during execution
            // drain; only then close HTTP and finish accepted response bodies.
            let (_, result) = tokio::join!(shutdown, &mut server);
            result.expect("cloud worker shutdown failed");
        });
    }
    stop_services(&ctx, svc_handles, force);
    drop(server);
    drop(ctx);
    // Final shutdown sequence for all background tasks (centralized macro)
    shutdown_runtimes!(hyper_runtime, thread_pool);
}

// `config_file_path`: optional path to the config file which cloud_worker will
// periodically reload config from it.
fn start_server(
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,
    lifecycle: WorkerLifecycle,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
) -> (ServerFuture, Arc<server::Context>, ServiceHandles) {
    tikv_util::init_task_local_sync(|| {
        start_server_impl(
            config,
            config_file_path,
            thread_pool,
            threads_cnt,
            hyper_runtime,
            pd,
            lifecycle,
            encryption_key_manager,
        )
    })
}

fn start_server_impl(
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,
    lifecycle: WorkerLifecycle,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
) -> (ServerFuture, Arc<server::Context>, ServiceHandles) {
    let coprocessor_pool = config.coprocessor_fairness.enabled.then(|| {
        coprocessor_pool::CoprocessorPool::new(
            config.coprocessor_fairness,
            threads_cnt,
            config.coprocessor_keyspace_metrics,
            thread_pool.handle().clone(),
        )
    });
    apply_redact_info_log(&config.security);
    let dfs_config = config.dfs.clone();
    let dfs = kvengine::dfs::new_dfs_from_config(dfs_config);

    init_keyspace_manager(pd.clone(), &config.pd);

    let block_cache = BlockCache::new(
        BlockCacheType::Quick,
        config.cop_block_cache_size.0,
        config.cop_block_size.0 as usize,
    );
    let columnar_meta_cache = ColumnarMetaCache::default();

    let addr = config.addr.parse().expect("Unable to parse socket address");

    let compression_lvl: i32 = config
        .dfs
        .zstd_compression_level
        .parse()
        .expect("Unable to parse zstd compression level");
    let checksum_type = config.checksum_type;
    let block_size = config.cop_block_size.0 as usize;

    let mut incoming = {
        let _enter = hyper_runtime.enter();
        hyper::server::conn::AddrIncoming::bind(&addr)
    }
    .unwrap();

    incoming.set_keepalive(Some(SERVER_TCP_KEEPALIVE));
    incoming.set_nodelay(true);

    let security_mgr = pd.get_security_mgr();
    let master_key = dfs
        .get_runtime()
        .block_on(config.security.new_master_key())
        .unwrap_or_else(|e| fatal!("failed to decrypt master key: {}", e));
    let is_load_data_worker = std::env::var(LOAD_DATA_WORKER_ENV).is_ok();
    let mut worker_scaler_opt: Option<WorkerScaler> = None;
    let cluster_id = pd.get_cluster_id().unwrap();
    if !is_load_data_worker && config.worker_scaler.run {
        let scaler_cfg = config.worker_scaler.clone();
        let worker_scaler = thread_pool
            .block_on(WorkerScaler::new(
                &scaler_cfg,
                cluster_id,
                security_mgr.clone(),
            ))
            .unwrap();
        worker_scaler_opt = Some(worker_scaler.clone());
        thread_pool.spawn(async move {
            worker_scaler.run().await;
        });
    }

    if !config.data_dir.is_empty() {
        fs::create_dir_all(&config.data_dir).unwrap();

        match fs2::statvfs(PathBuf::from(&config.data_dir)) {
            Ok(stats) => {
                info!("capacity for data dir: {}, available: {}", stats.total_space(), stats.available_space();
                    "path" => &config.data_dir);
            }
            Err(err) => {
                warn!("get disk capacity failed: {:?}", err; "path" => &config.data_dir);
            }
        }
    }

    let load_data_config = init_load_data_config(&config, &pd, &thread_pool);
    let load_manager = Arc::new(LoadDataManager::new(
        pd.clone(),
        config.data_dir.clone().into(),
        dfs.clone(),
        thread_pool.clone(),
        master_key.clone(),
        worker_scaler_opt,
        config.worker_scaler.clone(),
        load_data_config,
        encryption_key_manager.clone(),
    ));

    let native_br_data_dir = PathBuf::from(&config.data_dir).join("native_br");
    if let Err(e) = fs::create_dir_all(&native_br_data_dir) {
        // Avoid panic on disk full.
        warn!("create data dir failed: {:?}", e; "path" => native_br_data_dir.display());
    }
    match ::native_br::online_snapshot::cleanup_online_pack_work_dirs(&native_br_data_dir) {
        Ok(removed) => info!("removed abandoned online pack directories"; "count" => removed),
        Err(err) => warn!("online pack startup cleanup failed: {:?}", err),
    }
    let br_manager = Arc::new(NativeBrManager::new(
        thread_pool.clone(),
        pd.clone(),
        dfs.clone(),
        native_br_data_dir,
        master_key.clone(),
        config.clone(),
    ));
    spawn_br_background_worker(br_manager.clone(), config_file_path, lifecycle.clone());
    native_br::start_packed_backup_scheduler(br_manager.clone(), lifecycle.clone());
    native_br::start_dfs_gc_worker(
        br_manager.context.clone(),
        config.dfsgc.clone(),
        lifecycle.clone(),
    );
    dfs_gc::spawn(&config, pd.clone(), dfs.clone(), lifecycle.clone());

    let txn_chunk_handler = Arc::new(TxnChunkHandler::new(
        config.txn_chunk_target_block_size,
        config.txn_chunk_builder_memory_estimate_factor,
    ));
    let txn_chunk_limiter = WorkerLimiter::new(
        config.txn_chunk_limiter.global_concurrency_factor,
        config.txn_chunk_limiter.keyspace_concurrency_factor,
        1.0, // Transaction uploads do not use vector-index permits.
        config.txn_chunk_limiter.wait_timeout.0,
        config.txn_chunk_limiter.max_queue_size as u64,
        WorkerType::TxnChunk,
    )
    .with_lifecycle(lifecycle.clone());

    // Create task limiters for remote coprocessor and remote compaction
    let coprocessor_limiter = WorkerLimiter::new(
        config.coprocessor_limiter.global_concurrency_factor,
        config.coprocessor_limiter.keyspace_concurrency_factor,
        config.coprocessor_limiter.vector_index_concurrency_factor,
        // wait_timeout is not supported for coprocessor limiter.
        Duration::from_secs(u64::MAX),
        // max_queue_size is not supported for coprocessor limiter.
        i64::MAX as u64, // Use i64::MAX to avoid overflow.
        WorkerType::Coprocessor,
    )
    .with_lifecycle(lifecycle.clone());
    let compaction_limiter = WorkerLimiter::new(
        config.compaction_limiter.global_concurrency_factor,
        // keyspace_concurrency_factor is not supported for compaction limiter.
        // Use a safe value that won't cause overflow when calculating the permit by multiplying
        // number of cpu cores.
        1_000_000.0,
        config.coprocessor_limiter.vector_index_concurrency_factor,
        config.compaction_limiter.wait_timeout.0,
        config.compaction_limiter.max_queue_size as u64,
        WorkerType::Compaction,
    )
    .with_lifecycle(lifecycle.clone());
    let write_sst_limiter = WorkerLimiter::new(
        config.write_sst_limiter.global_concurrency_factor,
        // keyspace_concurrency_factor is not supported for write sst limiter.
        // Use a safe value that won't cause overflow when calculating the permit by multiplying
        // number of cpu cores.
        1_000_000.0,
        // vector index semaphore is not used for write sst.
        1.0,
        config.write_sst_limiter.wait_timeout.0,
        config.write_sst_limiter.max_queue_size as u64,
        WorkerType::WriteSst,
    )
    .with_lifecycle(lifecycle.clone());

    // `memory_upper_threshold` represents the total cop-worker memory budget;
    // subtract block and metadata caches so the residual MemoryLimiter cap
    // covers request, memory-store, and completed-response bytes.
    let memory_upper_threshold = config.memory_upper_threshold.as_memory_size();
    let cop_block_cache_size = config.cop_block_cache_size.0;
    let meta_file_cache_size = config.meta_file_cache_size();
    let ia_enabled = config.is_ia_enabled();
    // Subtract the cop block cache only when IA is enabled: the coprocessor-
    // worker's remote DAG reads actually fill it, so the limiter must leave
    // room or cache + in-flight bytes OOM the pod. With IA disabled (tikv-
    // worker analyze/checksum/compaction read fill_cache=false) it stays empty;
    // subtracting its 20% would just waste budget and cut memory utilization.
    let memory_limiter_cap = if ia_enabled {
        memory_upper_threshold
            .saturating_sub(cop_block_cache_size)
            .saturating_sub(meta_file_cache_size)
    } else {
        memory_upper_threshold
    };
    info!(
        "memory limiter cap derived";
        "ia_enabled" => ia_enabled,
        "memory_upper_threshold" => memory_upper_threshold,
        "cop_block_cache_size" => cop_block_cache_size,
        "memory_limiter_cap" => memory_limiter_cap,
    );
    let memory_limiter = MemoryLimiter::new(
        memory_limiter_cap,
        Some(WORKER_MEMORY_LIMITER_CURRENT_USED.clone()),
    );

    let strict_file_memory_quota_cap = config.strict_file_memory_quota.as_memory_size() as usize;
    let strict_file_memory_quota_wait_timeout = config.strict_file_memory_quota_wait_timeout.0;
    let strict_file_memory_quota = Arc::new(tikv_util::memory::MemoryQuota::new(
        strict_file_memory_quota_cap,
    ));
    info!(
        "cop-worker strict file memory quota";
        "cap" => strict_file_memory_quota_cap,
        "wait_timeout" => ?strict_file_memory_quota_wait_timeout,
    );

    let ia_ctx = create_ia_ctx(&config, dfs.clone(), thread_pool.handle(), &memory_limiter)
        .expect("create IA context failed");
    let segment_fetcher = SegmentFetcher::new(dfs.clone(), config.ia.dfs_concurrency);

    run_local_gc(&config, &ia_ctx, lifecycle.clone());

    // Create `TxnChunkManager` using `thread_pool`. Otherwise, as `TxnChunkManager`
    // is hold in async context, we will meet the panic of dropping tokio
    // runtime in async context.
    let txn_chunk_manager = TxnChunkManager::new(
        vec![],
        dfs.clone(),
        block_cache.clone(),
        None,
        thread_pool.handle().clone().into(),
        config.txn_chunk_manager.clone(),
    );

    let (_, collector_reg_handle, resource_tag_factory, recorder_worker) =
        resource_metering::init_recorder(
            config.resource_metering.precision.as_millis(),
            config.resource_metering.enable_network_io_collection,
            config.resource_metering.enable_detailed_io_collection,
        );
    let (_, data_sink_reg_handle, reporter_worker) =
        resource_metering::init_reporter(config.resource_metering.clone(), collector_reg_handle);
    let rsmeter_pubsub_service = resource_metering::PubSubService::new(data_sink_reg_handle);

    let (rep_scheduler, rep_handle) = if config.replication_worker.enabled {
        ReplicationWorker::new(
            pd.clone(),
            config.pd.endpoints.clone(),
            dfs.clone(),
            config.data_dir.clone(),
            config.security.clone(),
            config.replication_worker.clone(),
            thread_pool.clone(),
            encryption_key_manager.clone(),
        )
        .map(|mut replication_worker| {
            let scheduler = replication_worker.scheduler();
            let handle =
                thread::spawn(move || tikv_util::init_task_local_sync(|| replication_worker.run()));
            (scheduler, handle)
        })
        .map_err(|e| {
            error!("failed to create replication worker"; "err" => ?e);
            debug_assert!(false, "failed to create replication worker: {:?}", e);
        })
        .ok()
    } else {
        None
    }
    .unzip();
    let meta_file_cache = new_meta_file_cache(meta_file_cache_size);
    let http_client = Arc::new(
        security_mgr
            .http_client(hyper::Client::builder())
            .expect("create http client failed"),
    );
    let ctx = Arc::new(server::Context {
        lifecycle: lifecycle.clone(),
        http_shutdown: tokio_util::sync::CancellationToken::new(),
        config: config.clone(),
        cluster_id,
        block_size,
        compression_lvl,
        checksum_type,
        thread_pool: thread_pool.handle().clone(),
        coprocessor_pool: coprocessor_pool.as_ref().map(|pool| pool.handle()),
        dfs: dfs.clone(),
        pd: pd.clone(),
        load_manager: load_manager.clone(),
        br_manager,
        rep_scheduler,
        txn_chunk_handler,
        master_key,
        encryption_key_manager,
        keyspace_encryption_info_cache: Default::default(),
        memory_limiter,
        block_cache,
        columnar_meta_cache,
        schema_files: Some(Arc::new(DashMap::new())),
        coprocessor_limiter,
        compaction_limiter,
        txn_chunk_limiter,
        txn_chunk_manager,
        ia_ctx,
        segment_fetcher,
        read_columnar: config.read_columnar,
        meta_file_cache,
        http_client,
        remote_cache_ttl: config.cop_remote_dfs_cache_ttl.0,
        write_sst_manager: WriteSstManager::new(pd.clone(), write_sst_limiter),
        resource_tag_factory,
        rsmeter_pubsub_service,
        strict_file_memory_quota,
        strict_file_memory_quota_wait_timeout,
    });
    let memory_pressure_observer = spawn_memory_pressure_observer(&ctx);
    let acceptor = security_mgr.acceptor(incoming).unwrap();
    let server = start_serve!(ctx.clone(), acceptor);

    if config.schema_manager.enabled {
        let schema_manager = SchemaManager::new(
            Arc::new(ctx.clone().into()),
            security_mgr.clone(),
            config.security.clone(),
            config.schema_manager.clone(),
            config.pd.endpoints.as_ref(),
        );
        schema_manager.run(thread_pool.clone());
    }

    // try recover task from checkpoint
    load_manager.try_recover_or_clean_tasks_by_checkpoint();

    let compactor_registration = if !config.register {
        None
    } else if !is_compactor_registration_address(addr) {
        warn!("skipping compactor registration: worker address is not a unicast destination";
            "addr" => %addr);
        None
    } else {
        let remote_compact_url = security_mgr
            .build_uri(format!("{addr}/compact"))
            .unwrap()
            .to_string();
        let duration = config.update_interval.0;
        Some(thread_pool.spawn(async move {
            run_compactor_registration(
                pd.as_ref(),
                &remote_compact_url,
                &security_mgr,
                &lifecycle,
                duration,
            )
            .await;
        }))
    };

    let mut cop_server_opt = None;
    if !config.cop_addr.is_empty() {
        let cop_config = remote_cop::Config {
            addr: config.cop_addr,
            max_handle_duration: Duration::from_secs(60),
        };
        let cop_server = remote_cop::RemoteCopServer::new(ctx.clone(), cop_config);
        cop_server_opt = Some(cop_server);
    }
    if let Some(server) = cop_server_opt.as_mut() {
        server.start();
        info!("remote cop server started");
    }

    spawn_auto_dump_observer(
        AUTO_DUMP_METRIC_COMPONENT_CLOUD_WORKER,
        ctx.config.memory_profile_auto_dump.clone(),
        ctx.dfs.clone(),
    );

    if !config.push_metrics_addr.is_empty() && !config.push_metrics_interval.is_zero() {
        run_prometheus_push(config.push_metrics_addr, config.push_metrics_interval.0);
    }

    let svc_handles = ServiceHandles {
        compactor_registration,
        memory_pressure_observer,
        io_capacity_observer: cloud_server::spawn_io_capacity_observer(
            ctx.dfs.get_runtime(),
            ctx.config.io_capacity.enabled,
            if ctx.config.data_dir.is_empty() {
                Vec::new()
            } else {
                vec![PathBuf::from(&ctx.config.data_dir)]
            },
            Vec::new(),
        ),
        coprocessor_pool,
        rep_handle,
        resource_metering_workers: vec![recorder_worker, reporter_worker],
    };
    (ServerFuture::new(server, cop_server_opt), ctx, svc_handles)
}

fn stop_services(ctx: &server::Context, svc_handles: ServiceHandles, force: bool) {
    ctx.lifecycle.close();
    if let Some(registration) = svc_handles.compactor_registration {
        futures::executor::block_on(registration).expect("compactor registration panic");
    }
    if !force {
        // Includes detached work and batch finalizers, not just limiter slots.
        // Do not drop the fair pool: its Drop cancels otherwise drainable work.
        ctx.lifecycle.wait_drained();
    }
    if let Some(observer) = svc_handles.memory_pressure_observer {
        observer.abort();
    }
    if let Some(observer) = svc_handles.io_capacity_observer {
        observer.abort();
    }
    // Drain cop tasks while Tokio IO and resource metering are still available.
    drop(svc_handles.coprocessor_pool);
    if let Some(rep_scheduler) = &ctx.rep_scheduler {
        rep_scheduler.schedule(CdcMsg::Stop);
        if force {
            rep_scheduler.force_stop();
        }
    }
    if let Some(rep_handle) = svc_handles.rep_handle {
        rep_handle.join().expect("replication worker panic");
    }
    svc_handles
        .resource_metering_workers
        .into_iter()
        .for_each(|worker| worker.stop());
}

fn apply_redact_info_log(security: &SecurityConfig) {
    let redact_info_log = security.redact_info_log.unwrap_or(false);
    log_wrappers::set_redact_info_log(redact_info_log);
}

fn run_prometheus_push(push_metrics_addr: String, push_metrics_interval: Duration) {
    let pod_name: String = std::env::var("HOSTNAME").unwrap_or_default();
    if pod_name.is_empty() {
        warn!("failed to get pod name, metrics push will be disabled");
        return;
    }
    let container_name: String =
        std::env::var("CONTAINER_NAME").unwrap_or("tikv-worker".to_owned());
    thread::spawn(move || {
        info!("start to push metrics to prometheus");
        loop {
            thread::sleep(push_metrics_interval);
            let res = prometheus::push_collector(
                "tikv-worker",
                labels! {"pod".to_owned() => pod_name.clone(), "container".to_owned() => container_name.clone()},
                &push_metrics_addr,
                vec![Box::new(LOAD_DATA_WRU_COST_COUNTER.clone())
                    as Box<dyn prometheus::core::Collector>],
                None,
            );
            if let Err(e) = res {
                error!("failed to push metrics to prometheus: {}", e);
            }
        }
    });
}

fn create_ia_ctx(
    config: &Config,
    dfs: Arc<dyn Dfs>,
    runtime: &tokio::runtime::Handle,
    memory_limiter: &MemoryLimiter,
) -> Result<IaCtx, String> {
    if config.is_ia_enabled() {
        let ia_path = PathBuf::from(&config.data_dir).join("ia");

        let mut opts = config.ia_manager_options()?;
        opts.memory_limiter = Some(memory_limiter.clone());

        let ia_mgr = IaManager::new(opts, dfs, None, runtime.clone().into())
            .map_err(|err| format!("create IA manager failed: {err:?}"))?;

        let meta_path = ia_path.join("meta");
        fs::create_dir_all(&meta_path)
            .map_err(|err| format!("create meta path failed: {err:?}"))?;
        Ok(IaCtx::Enabled(ia_mgr, Arc::new(vec![meta_path])))
    } else {
        Ok(IaCtx::disabled(&config.ia))
    }
}

// Keep RSS sampling independent of heap dump/upload latency. One task owns
// pressure reclamation, so rejected requests never enqueue FIFO scans.
fn spawn_memory_pressure_observer(ctx: &server::Context) -> Option<tokio::task::JoinHandle<()>> {
    if ctx.config.ia_segment_store != IaSegmentStore::Memory {
        return None;
    }
    let IaCtx::Enabled(manager, _) = &ctx.ia_ctx else {
        return None;
    };
    let manager = manager.clone();
    let high_water = ctx.config.memory_upper_threshold.as_memory_size();
    let segment_size = ctx.config.ia.segment_size as u64;
    // Do not register a process-global threshold: embedded workers can share a
    // process with TiKV instances whose high-water configuration differs.
    record_global_memory_usage();
    manager.set_memory_pressure(get_global_memory_usage() >= high_water);
    Some(ctx.thread_pool.spawn(async move {
        loop {
            record_global_memory_usage();
            let usage = get_global_memory_usage();
            manager.set_memory_pressure(usage >= high_water);
            if usage >= high_water {
                // Leave room for one segment when exactly at the threshold.
                // FIFO work is bounded and reader-held bytes remain charged.
                let bytes = usage.saturating_sub(high_water).max(segment_size);
                let _ = tokio::time::timeout(Duration::from_secs(1), manager.reclaim_memory(bytes))
                    .await;
            }
            // Always wait after reclaiming before sampling again, even if the
            // runtime was busy. Never catch up with a burst of stale RSS scans.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }))
}

fn run_local_gc(config: &Config, ia_ctx: &IaCtx, lifecycle: WorkerLifecycle) {
    if let IaCtx::Enabled(ia_mgr, meta_path) = ia_ctx {
        let mut local_gc_runner =
            LocalGcRunner::new(config.local_gc.clone(), ia_mgr.clone(), meta_path.clone());
        thread::spawn(move || local_gc_runner.run(lifecycle));
    }
}

pub struct CloudWorker {
    // Close before dropping runtimes or service owners, even without shutdown().
    _lifecycle_guard: WorkerLifecycleGuard,
    lifecycle: WorkerLifecycle,
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,

    server_handle: Option<thread::JoinHandle<()>>,
    ctx: Option<Arc<server::Context>>,
    svc_handles: Option<ServiceHandles>,

    close_tx: oneshot::Sender<bool>,
    close_rx: Option<oneshot::Receiver<bool>>,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
}

impl CloudWorker {
    pub fn new(
        config: Config,
        config_file_path: Option<PathBuf>,
        threads_cnt: usize,
        pd: Arc<dyn PdClient>,
    ) -> Self {
        let lifecycle = WorkerLifecycle::default();
        let lifecycle_guard = lifecycle.close_on_drop();
        let thread_pool = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(threads_cnt)
                .thread_name("worker-server")
                .with_sys_hooks()
                .build()
                .unwrap(),
        ));
        let hyper_runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("hyper-server")
                .build()
                .unwrap(),
        ));
        let (close_tx, close_rx) = oneshot::channel();
        let encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
        CloudWorker {
            _lifecycle_guard: lifecycle_guard,
            lifecycle,
            config,
            config_file_path,
            thread_pool,
            threads_cnt,
            hyper_runtime,
            pd,
            server_handle: None,
            ctx: None,
            svc_handles: None,
            close_tx,
            close_rx: Some(close_rx),
            encryption_key_manager,
        }
    }

    pub fn addr(&self) -> &str {
        self.config.addr.as_str()
    }

    pub fn start(&mut self) {
        let close_rx = self.close_rx.take().expect("already started");

        let (mut server, ctx, svc_handles) = start_server(
            self.config.clone(),
            self.config_file_path.clone(),
            self.thread_pool.clone(),
            self.threads_cnt,
            self.hyper_runtime.clone(),
            self.pd.clone(),
            self.lifecycle.clone(),
            self.encryption_key_manager.clone(),
        );
        let addr = self.addr().to_string();
        info!("{} cloud_worker server start", addr; "config" => ?self.config);

        let handle = self.hyper_runtime.handle().clone();
        let http_shutdown = ctx.http_shutdown.clone();
        let server_handle = thread::spawn(move || {
            handle.block_on(async move {
                tokio::select! {
                    force = close_rx => {
                        info!("{} cloud_worker server shutdown", addr);
                        if !force.unwrap_or(true) {
                            http_shutdown.cancel();
                            if let Err(e) = (&mut server).await {
                                error!("{} cloud_worker shutdown error: {:?}", addr, e);
                            }
                        }
                    }
                    res = &mut server => {
                        if let Err(e) = res {
                            error!("{} cloud_worker server error: {:?}", addr, e);
                        } else {
                            info!("{} cloud_worker server graceful shutdown", addr);
                        }
                    }
                }
            })
        });
        self.server_handle = Some(server_handle);
        self.ctx = Some(ctx);
        self.svc_handles = Some(svc_handles);
    }

    pub fn shutdown(self) {
        self.shutdown_opt(false);
    }

    #[cfg(feature = "testexport")]
    /// Close admission without stopping transports, to exercise reused clients.
    pub fn close_admission(&self) {
        self.ctx
            .as_ref()
            .expect("worker has not started")
            .lifecycle
            .close();
    }

    pub fn shutdown_opt(mut self, force: bool) {
        self.lifecycle.close();
        if !force {
            if let Some(ctx) = &self.ctx {
                // Keep HTTP/gRPC owners alive so normal shutdown neither drops
                // waiters nor cancels accepted fair-pool and batch execution.
                ctx.lifecycle.wait_drained();
            }
        }
        if let Some(handle) = self.server_handle.take() {
            if self.close_tx.send(force).is_err() {
                warn!("notify shutdown failed");
            }
            handle.join().unwrap();
        }
        // Keep one synchronous owner of `Context` until the Hyper service
        // thread has fully exited. `Context` owns managers such as
        // `EncryptionKeyManager`, `LoadDataManager`, and `NativeBrManager`,
        // which in turn own Tokio runtimes. `shutdown_runtimes!` only handles
        // the top-level runtimes when their `Arc`s are unique; it does not fix
        // a later async-held `Arc<Context>` becoming the last owner of a nested
        // runtime. Drop `ctx` here so the final release happens on this
        // synchronous shutdown path rather than inside a Hyper task.
        if let Some((ctx, svc_handles)) = self.ctx.take().zip(self.svc_handles.take()) {
            stop_services(&ctx, svc_handles, force);
        }
        // Final shutdown sequence for all background tasks (centralized macro)
        shutdown_runtimes!(self.hyper_runtime, self.thread_pool);
    }

    #[cfg(feature = "testexport")]
    /// Acquire admission from this worker's live pool for isolation tests.
    pub async fn acquire_worker_permit(
        &self,
        worker_type: WorkerType,
        keyspace_id: u32,
    ) -> Option<worker_limiter::Permit> {
        let ctx = self.ctx.as_ref().expect("worker has not started");
        let limiter = match worker_type {
            WorkerType::Coprocessor => &ctx.coprocessor_limiter,
            WorkerType::Compaction => &ctx.compaction_limiter,
            WorkerType::WriteSst => &ctx.write_sst_manager.limiter,
            WorkerType::TxnChunk => &ctx.txn_chunk_limiter,
        };
        limiter.acquire_permit(keyspace_id).await.ok()
    }

    #[cfg(feature = "testexport")]
    pub fn random_force_shutdown(self, ratio: f64) {
        use rand::{Rng, thread_rng};
        let force = thread_rng().gen_bool(ratio);
        self.shutdown_opt(force);
    }
}

fn spawn_br_background_worker(
    br_manager: Arc<NativeBrManager>,
    path: Option<PathBuf>,
    lifecycle: WorkerLifecycle,
) {
    std::thread::Builder::new()
        .name("br-bg-worker".into())
        .spawn_wrapper(move || {
            info!("start br background worker");
            while lifecycle.is_accepting() {
                if let Some(path) = path.as_ref() {
                    update_native_br_config(br_manager.clone(), path.as_path());
                }

                br_manager.cleanup_expired_restores();
                br_manager.prune_packed_backup_catalog();

                let interval = fail::eval("br_background_worker_interval", |value| {
                    Duration::from_millis(value.unwrap().parse().unwrap())
                })
                .unwrap_or(BACKGROUND_WORKER_INTERVAL);
                if lifecycle.wait_closed_timeout(interval) {
                    break;
                }
            }
        })
        .unwrap();
}

fn update_native_br_config(br_manager: Arc<NativeBrManager>, path: &Path) {
    let data = match std::fs::read(path) {
        Ok(data) => data,
        Err(e) => {
            error!("failed to read config file {:?}", e);
            return;
        }
    };
    let config = match toml::from_slice::<Config>(&data) {
        Ok(config) => config,
        Err(e) => {
            error!("failed to parse config file {:?}", e);
            return;
        }
    };
    if let Err(err) = br_manager.update_native_br_config(config.native_br) {
        error!("invalid raft-log backup config"; "err" => err);
    }
}

fn get_rg_config_from_pd(
    pd_client: &Arc<dyn PdClient>,
    runtime: &tokio::runtime::Runtime,
) -> Result<ResourceGroupConfig, error::Error> {
    let configs =
        runtime.block_on(pd_client.load_global_config_by_path(RG_CONFIG_PATH.to_string()))?;
    if let Some(config) = configs.get(RG_CONFIG_PATH) {
        let rg_config = serde_json::from_slice(config)?;
        Ok(rg_config)
    } else {
        Err(error::Error::PdError(
            pd_client::Error::GlobalConfigNotFound("ru config not found".to_string()),
        ))
    }
}

fn ttl_secs_to_i64(ttl: ReadableDuration) -> i64 {
    let secs = ttl.as_secs();
    if secs > i64::MAX as u64 {
        i64::MAX
    } else {
        secs as i64
    }
}

fn init_load_data_config(
    config: &Config,
    pd_client: &Arc<dyn PdClient>,
    runtime: &tokio::runtime::Runtime,
) -> LoadDataConfig {
    let load_data = &config.load_data;
    let mut load_data_config = LoadDataConfig::default();
    load_data_config.enable_checkpoint = true;
    load_data_config.checksum_type = config.checksum_type;
    load_data_config.cancelled_task_expire_secs = ttl_secs_to_i64(load_data.cancelled_task_ttl);
    load_data_config.finished_task_expire_secs = ttl_secs_to_i64(load_data.finished_task_ttl);
    load_data_config.idle_task_expire_secs = ttl_secs_to_i64(load_data.idle_task_ttl);

    let is_load_data_worker = std::env::var(LOAD_DATA_WORKER_ENV).is_ok();
    if is_load_data_worker {
        let worker_num = std::env::var(LOAD_DATA_WORKER_WORKER_NUM_ENV)
            .unwrap()
            .parse()
            .unwrap();
        load_data_config.kvpairs_worker_num = worker_num;
        load_data_config.building_worker_num = worker_num;
    }

    // Prefer the deprecated top-level `report-wru` when present for backward
    // compatibility, otherwise use the canonical `[load-data] report-wru`.
    let report_wru = config.report_wru.unwrap_or(load_data.report_wru);
    let rg_config = if report_wru {
        let rg_config = get_rg_config_from_pd(pd_client, runtime)
            .unwrap_or_else(|e| panic!("failed to ru config: {:?}", e));
        info!("get rg config from pd: {:?}", rg_config);
        Some(rg_config)
    } else {
        None
    };

    load_data_config.rg_config = rg_config;
    load_data_config
}

pub(crate) fn get_all_stores_except_tiflash(
    pd_client: &Arc<dyn PdClient>,
) -> Result<Vec<Store>, pd_client::Error> {
    Ok(pd_client
        .get_all_stores(true)?
        .into_iter()
        .filter(|s| {
            !s.get_labels().iter().any(|l| {
                // including "tiflash" & "tiflash_compute"
                l.key.to_lowercase() == "engine" && l.value.to_lowercase().starts_with("tiflash")
            })
        })
        .collect())
}

/// Only advertise a worker listener with a unicast address and nonzero port.
fn is_compactor_registration_address(addr: SocketAddr) -> bool {
    let ip = addr.ip();
    addr.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && !matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
}

async fn run_compactor_registration(
    pd: &dyn PdClient,
    remote_url: &str,
    security_mgr: &SecurityManager,
    lifecycle: &WorkerLifecycle,
    interval: Duration,
) {
    let mut targets = Vec::new();
    loop {
        let stores = tokio::select! {
            biased;
            _ = lifecycle.closed() => break,
            stores = get_all_stores_except_tiflash_async(pd, true) => stores,
        };
        match stores {
            Ok(stores) => {
                targets = stores
                    .into_iter()
                    .map(|store| (store.id, store.status_address))
                    .collect();
                // Wait for this bounded round before sending any deletions.
                update_compactor_registrations(&targets, remote_url, security_mgr, Method::POST)
                    .await;
            }
            Err(err) => error!("failed to get all stores"; "err" => ?err),
        }
        tokio::select! {
            _ = lifecycle.closed() => break,
            _ = tokio::time::sleep(interval) => {}
        }
    }
    // Use the last successful PD listing, even if a POST wasn't acknowledged.
    update_compactor_registrations(&targets, remote_url, security_mgr, Method::DELETE).await;
}

async fn update_compactor_registrations(
    targets: &[(u64, String)],
    remote_url: &str,
    security_mgr: &SecurityManager,
    method: Method,
) {
    if targets.is_empty() {
        return;
    }
    let client = match security_mgr.http_client(hyper::Client::builder()) {
        Ok(client) => client,
        Err(err) => {
            warn!("failed to create compactor registration client"; "method" => %method, "err" => ?err);
            return;
        }
    };
    let method = &method;
    let client = &client;
    join_all(targets.iter().map(|(store_id, addr)| async move {
        let uri = match security_mgr.build_uri(format!("{addr}/kvengine/compactor")) {
            Ok(uri) => uri,
            Err(err) => {
                warn!("invalid store status address for compactor registration";
                    "store_id" => store_id, "store" => addr, "err" => ?err);
                return;
            }
        };
        let req = hyper::Request::builder()
            .method(method.clone())
            .uri(uri)
            .body(hyper::Body::from(remote_url.to_owned()))
            .expect("request builder");
        match tokio::time::timeout(COMPACTOR_REGISTRATION_TIMEOUT, client.request(req)).await {
            Ok(Ok(resp)) if resp.status() == hyper::StatusCode::OK => {}
            Ok(Ok(resp)) => warn!("store rejected compactor registration update";
                "store_id" => store_id, "store" => addr, "method" => %method, "status" => %resp.status()),
            Ok(Err(err)) => warn!("compactor registration update failed";
                "store_id" => store_id, "store" => addr, "method" => %method, "err" => ?err),
            Err(_) => warn!("compactor registration update timed out";
                "store_id" => store_id, "store" => addr, "method" => %method),
        }
    }))
    .await;
}

#[macro_use]
extern crate serde_derive;

/// `[compaction-streaming]`: remote compactions read their inputs by segment
/// instead of downloading them whole.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CompactionStreamingConfig {
    /// Default true. `false` downloads every input whole. How far each read
    /// stream reads ahead is set per stream in `kvengine::open_inputs`.
    pub enabled: bool,
    /// Requests whose streamable inputs total less than this download every
    /// input whole. Default 128 MiB: below it, the extra GETs and read-ahead
    /// waits slow the compaction more than streaming saves, since a streaming
    /// request also reserves ~96 MiB of fixed output terms.
    pub min_streamed_input_size: ReadableSize,
}

impl Default for CompactionStreamingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_streamed_input_size: ReadableSize::mb(128),
        }
    }
}

/// Restart-only storage backend for the IA main segment queue.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum IaSegmentStore {
    #[default]
    Disk,
    Memory,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    pub addr: String,
    pub update_interval: ReadableDuration,
    pub log_file: String,
    pub log_level: String,
    pub data_dir: String,
    pub register: bool,
    pub cop_addr: String,
    pub cop_block_cache_size: ReadableSize,
    /// Selects the main segment backend at startup. Metadata remains on disk.
    pub ia_segment_store: IaSegmentStore,
    // Used to calculate block cache capacity of items. Should be the same as tikv-server.
    pub cop_block_size: ReadableSize,
    // Used to determine if the file is expired on the remote dfs cache.
    pub cop_remote_dfs_cache_ttl: ReadableDuration,
    // When the coprocessor response reached this value, we update paging_size to return early.
    pub cop_max_resp_size: ReadableSize,
    /// Compatibility override for TiKV HTTP remote-offload requests from
    /// versions that still send the `u32::MAX` paging sentinel. Non-partition
    /// TopN limits above this value bypass TopN. Zero disables both DAG parsing
    /// and rewriting. New deployments should use TiKV's corresponding remote
    /// coprocessor configuration instead.
    pub cop_topn_max_pushdown_rows: u64,
    // The thread pool size is cpu_cores * thread_pool_size_factor,
    pub thread_pool_size_factor: f64,
    pub checksum_type: ChecksumType,

    /// Deprecated: moved to `[load-data] report-wru`. Kept for backward
    /// compatibility with existing configs; when set, it overrides
    /// `load_data.report_wru`. Not re-serialized, so dumped configs use the
    /// new location.
    #[serde(skip_serializing)]
    pub report_wru: Option<bool>,

    pub txn_chunk_target_block_size: usize,

    /// Startup-only multiplier for txn-chunk build and finalization memory
    /// admission. Must be finite and at least 1.0; this is not a heap bound.
    /// Default 4.0 favors utilization while accepting modest sampled overshoots
    /// on smaller chunks; receive capacity is charged separately. See
    /// doc/features/txn_file.md for calibration and a conservative override.
    pub txn_chunk_builder_memory_estimate_factor: f64,

    pub push_metrics_addr: String,
    pub push_metrics_interval: ReadableDuration,

    /// Enable columnar reader. Default is false.
    pub read_columnar: bool,

    /// Worker process/container memory budget. In memory IA mode, block-cache
    /// and metadata-cache reservations are deducted before the remaining
    /// shared budget is used by requests, downloads, backing, and both IA
    /// queues; the configured main-queue target is clamped again by that
    /// remaining budget.
    pub memory_upper_threshold: AbsoluteOrPercentSize,

    /// Hard upper bound on heap-resident SST `Bytes` flowing through the
    /// cop-worker IA-disabled read path. When this budget is reached, new
    /// downloads wait with backoff; if the wait budget is exhausted, the
    /// request fails with HTTP 503 so TiKV retries elsewhere. Accepts
    /// "10GiB" or "60%".
    ///
    /// Coverage: the quota only tracks reads whose caller provides a size
    /// hint (SST downloads on the cop-worker path). Reads without a size
    /// hint (Schema / TxnChunk / Fts) bypass the quota and are counted by
    /// `kv_engine_strict_file_memory_quota_nohint_fallback_total`.
    /// These file types are expected to stay low-volume; sustained growth
    /// on that counter means they now contribute meaningful bytes and the
    /// quota no longer fully bounds total SST `Bytes` memory.
    pub strict_file_memory_quota: AbsoluteOrPercentSize,
    /// Max time a cop-worker SST download waits for the strict file memory
    /// quota to free before failing the request with HTTP 503 so TiKV
    /// retries elsewhere. Default 2 s is chosen as ~1–2 memory-quota
    /// turnover windows (typical cop task holds a `Bytes` for 100 ms–
    /// several seconds): short enough to shed load fast under sustained
    /// pressure, long enough to ride through momentary spikes.
    ///
    /// The wait is per file, but `shard.rs::prepare_file` runs all files of
    /// one cop task concurrently via `runtime.spawn`. So the per-task added
    /// latency is `max` across files (~2 s), not `sum` (~N × 2 s). Tokio
    /// scheduling overhead is sub-millisecond and well below 2 s, so total
    /// added latency is on the order of a few seconds — far below the 60 s
    /// cop deadline.
    ///
    /// If production metrics show
    /// `kv_engine_strict_file_memory_quota_wait_timeout` fires too often,
    /// raise this.
    pub strict_file_memory_quota_wait_timeout: ReadableDuration,

    /// Collect per-keyspace fair-pool metrics. Startup-only and disabled by
    /// default because each active worker/keyspace pair adds histogram series.
    pub coprocessor_keyspace_metrics: bool,

    // Embedded configurations must be placed at the end of the struct.
    // Otherwise, it will fail to serialize to toml.
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub native_br: NativeBrConfig,
    pub dfsgc: native_br::DfsGcConfig,
    pub worker_scaler: WorkerScalerConfig,
    /// Startup-only HTTP coprocessor scheduling. No worker CPU cap is
    /// supported.
    pub coprocessor_fairness: tikv::config::FairnessConfig,
    pub coprocessor_limiter: CoprocessorLimiterConfig,
    pub compaction_limiter: CompactionLimiterConfig,
    pub compaction_streaming: CompactionStreamingConfig,
    pub write_sst_limiter: WriteSstLimiterConfig,
    pub load_data: LoadDataWorkerConfig,
    pub schema_manager: SchemaManagerConfig,
    pub txn_chunk_manager: TxnChunkManagerConfig,

    /// Enable IA for remote cop with a nonempty `data_dir` and a non-zero
    /// main-queue cap. Disk mode uses `ia.disk-cap`; memory mode uses
    /// `ia.memory-main-queue-cap`. Set `ia.mem-cap` to 0 to disable only the
    /// small queue in disk mode.
    pub ia: IaConfig,

    pub local_gc: LocalGcConfig,
    pub replication_worker: ReplicationWorkerConfig,
    pub memory: MemoryConfig,
    pub memory_profile_auto_dump: MemoryProfileAutoDumpConfig,
    pub resource_metering: resource_metering::Config,
    pub black_list: BlackListConfigWithReqTypes,
    /// Observes the disk backing `data_dir`; requires a restart to change.
    pub io_capacity: tikv::storage::config::IoCapacityConfig,
    /// `[dfs-gc]`: disabled by default; enabled only in the TiBR worker.
    pub dfs_gc: dfs_gc::DfsGcConfig,
    /// Restart-only transaction upload admission;
    pub txn_chunk_limiter: TxnChunkLimiterConfig,
    // Note: Fields of simple (not structure) type can not be the last. Otherwise serializing the
    // config will meet the "ValueAfterTable" error.
    // See https://docs.rs/toml/0.5.11/toml/ser/enum.Error.html#variant.ValueAfterTable.
}

impl Default for Config {
    fn default() -> Self {
        let mut pd = pd_client::Config::default();
        pd.endpoints.clear();
        let block_cache_size = SysQuota::memory_limit_in_bytes() * 2 / 10;
        Config {
            addr: String::from("0.0.0.0:19000"),
            pd,
            security: SecurityConfig::default(),
            update_interval: ReadableDuration::minutes(10),
            dfs: DFSConfig::default(),
            log_file: String::default(),
            log_level: String::default(),
            data_dir: String::default(),
            register: false,
            native_br: NativeBrConfig::default(),
            dfsgc: native_br::DfsGcConfig::default(),
            cop_addr: String::from("0.0.0.0:9500"),
            cop_block_cache_size: ReadableSize(block_cache_size),
            ia_segment_store: IaSegmentStore::Disk,
            cop_block_size: ReadableSize::kb(32),
            cop_remote_dfs_cache_ttl: ReadableDuration::minutes(10),
            cop_max_resp_size: ReadableSize::mb(32),
            cop_topn_max_pushdown_rows: COP_TOPN_MAX_PUSHDOWN_ROWS_DEFAULT,
            thread_pool_size_factor: 1.0,
            worker_scaler: WorkerScalerConfig::default(),
            checksum_type: ChecksumType::Crc32,
            report_wru: None,
            coprocessor_fairness: Default::default(),
            coprocessor_keyspace_metrics: false,
            coprocessor_limiter: CoprocessorLimiterConfig::default(),
            compaction_limiter: CompactionLimiterConfig::default(),
            compaction_streaming: CompactionStreamingConfig::default(),
            write_sst_limiter: WriteSstLimiterConfig::default(),
            txn_chunk_limiter: TxnChunkLimiterConfig::default(),
            load_data: LoadDataWorkerConfig::default(),
            schema_manager: SchemaManagerConfig::default(),
            txn_chunk_manager: TxnChunkManagerConfig::default(),
            txn_chunk_target_block_size: txn_chunk::TARGET_BLOCK_SIZE_DEF,
            txn_chunk_builder_memory_estimate_factor: 4.0,
            ia: IaConfig::disabled(),
            push_metrics_addr: String::default(),
            push_metrics_interval: ReadableDuration::secs(30),
            read_columnar: false,
            memory_upper_threshold: AbsoluteOrPercentSize::Percent(80.0),
            // Only the IA-disabled tikv-worker honors this quota; it never fills
            // the cop block cache, so 80% is a safe bound that keeps memory
            // utilization high.
            strict_file_memory_quota: AbsoluteOrPercentSize::Percent(80.0),
            strict_file_memory_quota_wait_timeout: ReadableDuration::secs(2),
            local_gc: LocalGcConfig::default(),
            replication_worker: ReplicationWorkerConfig::default(),
            memory: Default::default(),
            memory_profile_auto_dump: Default::default(),
            resource_metering: Default::default(),
            black_list: BlackListConfigWithReqTypes::default(),
            io_capacity: Default::default(),
            dfs_gc: Default::default(),
        }
    }
}

impl Config {
    pub fn to_backup_config(&self) -> BackupConfig {
        let tolerate_err = usize::from(self.native_br.backup_tolerate_err);
        BackupConfig {
            pd: self.pd.clone(),
            security: self.security.clone(),
            dfs: self.dfs.clone(),
            tolerate_err,
            timeout: self.native_br.instant_backup_timeout / 2,
            backup_delay: self.native_br.backup_delay,
            backup_ts_wait_timeout: self.native_br.backup_ts_wait_timeout,
            backup_ts_ttl: self.native_br.backup_ts_ttl,
            backup_pd_meta_watch_cache_enabled: self.native_br.backup_pd_meta_watch_cache_enabled,
            backup_pd_meta_watch_cache_progress_timeout: self
                .native_br
                .backup_pd_meta_watch_cache_progress_timeout,
            #[cfg(feature = "testexport")]
            skip_keyspace_meta: self.native_br.backup_skip_keyspace_meta,
        }
    }

    pub fn to_restore_config(&self) -> RestoreConfig {
        let tolerate_err = usize::from(self.native_br.restore_tolerate_err);
        RestoreConfig {
            pd: self.pd.clone(),
            security: self.security.clone(),
            dfs: self.dfs.clone(),
            timeout_wait_flush: self.native_br.restore_timeout_wait_flush,
            timeout_restore_snapshot: self.native_br.restore_timeout_restore_snapshot,
            restore_snapshot_concurrency: self.native_br.restore_snapshot_concurrency,
            restore_raft_log_concurrency: self.native_br.restore_raft_log_concurrency,
            timeout_fetch_wal: self.native_br.restore_timeout_fetch_wal,
            timeout_pd_control: self.native_br.restore_timeout_pd_control,
            max_retry: self.native_br.restore_max_retry,
            store_concurrency: self.native_br.restore_store_concurrency,
            tolerate_err,
            strict_tolerate: self.native_br.restore_strict_tolerate,
            coarse_split_regions_factor: self.native_br.restore_coarse_split_regions_factor,
            online_snapshot_max_unaligned_voter_peers: self
                .native_br
                .online_snapshot_max_unaligned_voter_peers,
            online_snapshot_attempt_timeout: self.native_br.online_snapshot_attempt_timeout,
            online_snapshot_capture_concurrency: self.native_br.online_snapshot_capture_concurrency,
            online_pack_memtable_memory_limit: self.native_br.online_pack_memtable_memory_limit,
            online_snapshot_placement_concurrency: self
                .native_br
                .online_snapshot_placement_concurrency,
            lower_memory: self.native_br.lower_memory,
            cache_for_decompressed_wal_chunks: self
                .native_br
                .restore_cache_for_decompressed_wal_chunks,
            ..Default::default()
        }
    }

    pub fn validate(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        coprocessor_pool::pool_config(
            self.coprocessor_fairness,
            1,
            self.coprocessor_keyspace_metrics,
        )?;
        self.coprocessor_limiter.validate()?;
        self.compaction_limiter.validate()?;
        self.write_sst_limiter.validate()?;
        self.txn_chunk_limiter.validate()?;
        if !self.txn_chunk_builder_memory_estimate_factor.is_finite()
            || self.txn_chunk_builder_memory_estimate_factor < 1.0
        {
            return Err(
                "txn-chunk-builder-memory-estimate-factor must be finite and at least 1.0".into(),
            );
        }
        self.memory_profile_auto_dump.validate()?;
        self.resource_metering.validate()?;
        self.dfsgc.validate()?;
        self.dfs_gc
            .validate(&self.dfs)
            .map_err(|err| format!("invalid dfs-gc config: {err:#}"))?;
        // Zero permits means `acquire().await` never returns, so every streaming
        // compaction would hang on its first segment.
        if self.compaction_streaming.enabled && self.ia.dfs_concurrency == 0 {
            return Err(
                "ia.dfs-concurrency must be positive when compaction-streaming is enabled".into(),
            );
        }
        // A non-positive size cuts zero-length segments, which only a
        // `debug_assert` would catch.
        if self.compaction_streaming.enabled && self.ia.segment_size <= 0 {
            return Err(
                "ia.segment-size must be positive when compaction-streaming is enabled".into(),
            );
        }
        if self.ia_segment_store == IaSegmentStore::Memory {
            if !self.is_ia_enabled() || self.ia.dynamic_capacity {
                return Err(
                    "memory segment store requires enabled IA and static capacities".into(),
                );
            }
            self.ia_manager_options()?
                .validate_memory_store()
                .map_err(|err| err.to_string())?;
            let reservation = self.meta_file_cache_size();
            let budget = self.memory_upper_threshold.as_memory_size();
            if budget > SysQuota::memory_limit_in_bytes() {
                return Err("memory-upper-threshold exceeds the process memory limit".into());
            }
            if reservation
                .checked_add(self.cop_block_cache_size.0)
                .is_none_or(|used| {
                    budget.saturating_sub(used) / 2 < self.ia.mem_cap.as_memory_size()
                })
            {
                return Err(
                    "IA shared memory budget after cache reservations must be at least twice ia.mem-cap".into(),
                );
            }
        }
        Ok(())
    }

    fn ia_manager_options(&self) -> Result<kvengine::ia::manager::IaManagerOptions, String> {
        let paths = match self.ia_segment_store {
            IaSegmentStore::Disk => vec![PathBuf::from(&self.data_dir).join("ia/segment")],
            IaSegmentStore::Memory => vec![],
        };
        let mut opts = self
            .ia
            .to_manager_options_with_main_queue_cap(paths, self.active_main_queue_cap())
            .map_err(|err| err.to_string())?;
        opts.dynamic_capacity = false;
        opts.bounded_memory_store = self.ia_segment_store == IaSegmentStore::Memory;
        Ok(opts)
    }

    // Metadata stays in memory for both disk and memory segment stores.
    fn meta_file_cache_size(&self) -> u64 {
        self.cop_block_cache_size.0 / 4
    }

    pub fn is_remote_cop_enabled(&self) -> bool {
        !self.addr.is_empty() || !self.cop_addr.is_empty()
    }

    pub fn is_ia_enabled(&self) -> bool {
        self.is_remote_cop_enabled()
            && !self.data_dir.is_empty()
            && !self.active_main_queue_cap().is_zero()
    }

    fn active_main_queue_cap(&self) -> AbsoluteOrPercentSize {
        match self.ia_segment_store {
            IaSegmentStore::Disk => self.ia.disk_cap,
            IaSegmentStore::Memory => self.ia.memory_main_queue_cap,
        }
    }
}

struct ServiceHandles {
    compactor_registration: Option<tokio::task::JoinHandle<()>>,
    memory_pressure_observer: Option<tokio::task::JoinHandle<()>>,
    io_capacity_observer: Option<tokio::task::JoinHandle<()>>,
    coprocessor_pool: Option<coprocessor_pool::CoprocessorPool>,
    rep_handle: Option<thread::JoinHandle<()>>,
    resource_metering_workers: Vec<Box<dyn Stop>>,
}

trait Stop: Send {
    fn stop(self: Box<Self>);
}

impl<T: fmt::Display + Send + 'static> Stop for LazyWorker<T> {
    fn stop(self: Box<Self>) {
        self.stop_worker();
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::sys::SysQuota;

    use super::*;

    #[tokio::test]
    async fn test_compactor_deregistration_skips_missing_ca_file() {
        let dir = tempfile::tempdir().unwrap();
        let security_mgr = SecurityManager::new(&SecurityConfig {
            ca_path: dir.path().join("ca.pem").to_str().unwrap().to_owned(),
            ..Default::default()
        })
        .unwrap();
        let targets = [(1, "127.0.0.1:20180".to_owned())];
        update_compactor_registrations(
            &targets,
            "https://worker/compact",
            &security_mgr,
            Method::DELETE,
        )
        .await;
    }

    #[tokio::test]
    async fn test_compactor_shutdown_uses_last_successful_store_listing() {
        use std::{collections::VecDeque, sync::Mutex};

        use hyper::service::{make_service_fn, service_fn};

        struct RegistrationPd {
            listings: Mutex<VecDeque<Vec<Store>>>,
            lifecycle: WorkerLifecycle,
        }
        impl security::GetSecurityManager for RegistrationPd {}
        impl PdClient for RegistrationPd {
            fn get_all_stores_async(
                &self,
                exclude_tombstone: bool,
            ) -> pd_client::PdFuture<Vec<Store>> {
                assert!(exclude_tombstone);
                let listing = self.listings.lock().unwrap().pop_front();
                let lifecycle = self.lifecycle.clone();
                Box::pin(async move {
                    if let Some(stores) = listing {
                        Ok(stores)
                    } else {
                        lifecycle.close();
                        Err(pd_client::Error::Incompatible)
                    }
                })
            }
        }

        let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let store = |id, name: &'static str| {
            let tx = tx.clone();
            let server = hyper::Server::bind(&"127.0.0.1:0".parse().unwrap()).serve(
                make_service_fn(move |_| {
                    let tx = tx.clone();
                    async move {
                        Ok::<_, hyper::Error>(service_fn(
                            move |req: hyper::Request<hyper::Body>| {
                                assert_eq!(req.uri().path(), "/kvengine/compactor");
                                tx.send(format!("{} {name}", req.method())).unwrap();
                                async {
                                    Ok::<_, hyper::Error>(
                                        hyper::Response::new(hyper::Body::empty()),
                                    )
                                }
                            },
                        ))
                    }
                }),
            );
            let status_address = server.local_addr().to_string();
            tokio::spawn(server);
            Store {
                id,
                status_address,
                ..Default::default()
            }
        };
        let pd = RegistrationPd {
            listings: Mutex::new(VecDeque::from([
                vec![store(1, "retired"), store(2, "old")],
                vec![store(2, "new")],
            ])),
            lifecycle: WorkerLifecycle::default(),
        };
        run_compactor_registration(
            &pd,
            "http://worker/compact",
            &SecurityManager::default(),
            &pd.lifecycle,
            Duration::ZERO,
        )
        .await;
        let mut observed = Vec::new();
        while let Ok(request) = requests.try_recv() {
            observed.push(request);
        }
        observed.sort();
        assert_eq!(
            observed,
            ["DELETE new", "POST new", "POST old", "POST retired",]
        );
    }

    #[test]
    fn test_compactor_registration_addresses() {
        for addr in ["127.0.0.1:19000", "[::1]:20180"] {
            assert!(
                is_compactor_registration_address(addr.parse().unwrap()),
                "{}",
                addr
            );
        }
        for addr in [
            "127.0.0.1:0",
            "0.0.0.0:19000",
            "[::]:19000",
            "255.255.255.255:80",
            "[ff02::1]:80",
        ] {
            assert!(
                !is_compactor_registration_address(addr.parse().unwrap()),
                "{}",
                addr
            );
        }
    }

    #[test]
    fn test_memory_segment_store_config_and_startup() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config {
            addr: "127.0.0.1:19000".into(),
            data_dir: dir.path().to_str().unwrap().into(),
            ia_segment_store: IaSegmentStore::Memory,
            cop_block_cache_size: ReadableSize::mb(4),
            memory_upper_threshold: ReadableSize::mb(128).into(),
            ia: IaConfig {
                mem_cap: ReadableSize::mb(8).into(),
                disk_cap: ReadableSize::mb(32).into(),
                memory_main_queue_cap: ReadableSize::mb(32).into(),
                dfs_concurrency: 2,
                dfs_keyspace_concurrency: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        config.validate().unwrap();
        assert_eq!(config.meta_file_cache_size(), ReadableSize::mb(1).0);
        let serialized = toml::to_string(&config).unwrap();
        let decoded: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(decoded.ia_segment_store, IaSegmentStore::Memory);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(kvengine::dfs::InMemFs::new());
        let memory_limiter = MemoryLimiter::new(ReadableSize::mb(123).0, None);
        let ctx = create_ia_ctx(&config, fs.clone(), runtime.handle(), &memory_limiter).unwrap();
        let IaCtx::Enabled(manager, meta_paths) = ctx else {
            panic!("IA must be enabled")
        };
        assert!(manager.main_store_paths().is_empty());
        assert!(!dir.path().join("ia/segment").exists());
        assert_eq!(meta_paths.as_ref(), &vec![dir.path().join("ia/meta")]);
        drop(manager);

        config.ia_segment_store = IaSegmentStore::Disk;
        assert_eq!(config.meta_file_cache_size(), ReadableSize::mb(1).0);
        let ctx = create_ia_ctx(&config, fs, runtime.handle(), &memory_limiter).unwrap();
        let IaCtx::Enabled(manager, _) = ctx else {
            panic!("IA must be enabled")
        };
        assert_eq!(manager.main_store_paths(), &[dir.path().join("ia/segment")]);
        assert!(dir.path().join("ia/segment").is_dir());
        drop(manager);

        config.ia_segment_store = IaSegmentStore::Memory;
        config.ia.disk_cap = AbsoluteOrPercentSize::Percent(90.0);
        config.ia.memory_main_queue_cap = AbsoluteOrPercentSize::Percent(50.0);
        // Percentages follow the process/container memory limit. The shared
        // budget clamps the effective queue capacity during manager startup.
        config.validate().unwrap();
        config.ia.memory_main_queue_cap = ReadableSize::gb(4).into();
        // The main queue target may exceed the actual shared budget.
        config.validate().unwrap();
        let ctx = create_ia_ctx(
            &config,
            Arc::new(kvengine::dfs::InMemFs::new()),
            runtime.handle(),
            &memory_limiter,
        )
        .unwrap();
        drop(ctx);
        // Reserve 4 MiB for blocks and 1 MiB for metadata. The remaining
        // budget must hold two reads as large as the 8 MiB small queue.
        config.memory_upper_threshold = ReadableSize(ReadableSize::mb(21).0 - 1).into();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("twice ia.mem-cap")
        );
        config.memory_upper_threshold = ReadableSize::mb(21).into();
        config.validate().unwrap();
        config.memory_upper_threshold = ReadableSize::mb(128).into();
        config.ia.dynamic_capacity = true;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("static")
        );
        config.ia.dynamic_capacity = false;
        config.ia.memory_main_queue_cap = 0.into();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("enabled IA")
        );
    }

    #[test]
    fn test_ia_enabled_with_zero_mem_capacity() {
        let mut cfg = Config::default();
        cfg.addr = "127.0.0.1:1234".to_string();
        cfg.data_dir = "/tmp/worker-ia-test".to_string();
        cfg.ia_segment_store = IaSegmentStore::Memory;
        assert!(!cfg.is_ia_enabled());
        cfg.ia_segment_store = IaSegmentStore::Disk;
        cfg.ia.mem_cap = 0_u64.into();
        cfg.ia.disk_cap = (1_u64 << 20).into();
        assert!(cfg.is_ia_enabled());

        cfg.data_dir.clear();
        assert!(!cfg.is_ia_enabled());
        cfg.data_dir = "/tmp/worker-ia-test".to_string();
        cfg.addr.clear();
        cfg.cop_addr.clear();
        assert!(!cfg.is_ia_enabled());
        cfg.cop_addr = "127.0.0.1:1234".to_string();
        assert!(cfg.is_ia_enabled());
        cfg.ia.disk_cap = 0_u64.into();
        assert!(!cfg.is_ia_enabled());
    }

    #[test]
    fn test_apply_redact_info_log() {
        let key = b"\xAB \xCD";

        let mut security = SecurityConfig::default();
        security.redact_info_log = None;
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "AB20CD");

        security.redact_info_log = Some(true);
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "?");

        security.redact_info_log = Some(false);
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "AB20CD");

        // Reset for other tests.
        log_wrappers::set_redact_info_log(false);
    }

    #[test]
    fn test_cop_cache_size_default() {
        let cfg = Config::default();
        let total_mem = SysQuota::memory_limit_in_bytes();
        assert_eq!(cfg.cop_block_cache_size, ReadableSize(total_mem * 2 / 10));
    }

    #[test]
    fn test_cop_cache_size_override() {
        let toml = r#"cop-block-cache-size = "1GiB""#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(cfg.cop_block_cache_size, ReadableSize::gb(1));
    }

    #[test]
    fn test_cop_topn_max_pushdown_rows_config() {
        assert_eq!(Config::default().cop_topn_max_pushdown_rows, 0);

        let cfg: Config = toml::from_str("cop-topn-max-pushdown-rows = 12345").unwrap();
        assert_eq!(cfg.cop_topn_max_pushdown_rows, 12_345);
    }

    #[test]
    fn test_txn_chunk_builder_memory_estimate_factor_config() {
        let default: Config = toml::from_str("").unwrap();
        assert_eq!(default.txn_chunk_builder_memory_estimate_factor, 4.0);

        for factor in [1.0, 2.5, 4.0, 6.0] {
            let mut config: Config = toml::from_str(&format!(
                "txn-chunk-builder-memory-estimate-factor = {factor:.1}"
            ))
            .unwrap();
            config.validate().unwrap();
            assert_eq!(config.txn_chunk_builder_memory_estimate_factor, factor);
            let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
            assert_eq!(decoded.txn_chunk_builder_memory_estimate_factor, factor);
        }
    }

    #[test]
    fn test_txn_chunk_builder_memory_estimate_factor_rejects_invalid_values() {
        for factor in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0, 0.5] {
            let mut config = Config {
                txn_chunk_builder_memory_estimate_factor: factor,
                ..Default::default()
            };
            let error = config.validate().unwrap_err().to_string();
            assert!(
                error.contains("txn-chunk-builder-memory-estimate-factor"),
                "{}",
                error
            );
        }
    }

    #[test]
    fn test_io_capacity_config() {
        let cfg: Config = toml::from_str("").unwrap();
        assert!(cfg.io_capacity.enabled);
        let cfg: Config = toml::from_str("[io-capacity]\nenabled = false").unwrap();
        assert!(!cfg.io_capacity.enabled);
        let cfg: Config = toml::from_str(&toml::to_string(&cfg).unwrap()).unwrap();
        assert!(!cfg.io_capacity.enabled);
    }

    #[test]
    fn test_load_data_ttl_secs_saturates_to_i64_max() {
        assert_eq!(
            ttl_secs_to_i64(ReadableDuration(Duration::from_secs(i64::MAX as u64))),
            i64::MAX
        );
        assert_eq!(
            ttl_secs_to_i64(ReadableDuration(Duration::from_secs(i64::MAX as u64 + 1))),
            i64::MAX
        );
    }

    #[test]
    fn test_deprecated_report_wru_is_not_serialized() {
        let toml = r#"
report-wru = true

[load-data]
report-wru = false
"#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(cfg.report_wru, Some(true));
        assert!(!cfg.load_data.report_wru);

        let dumped = toml::to_string_pretty(&cfg).unwrap();
        assert!(!dumped.contains("\nreport-wru = true"));
        assert!(dumped.contains("[load-data]\nreport-wru = false"));
    }

    #[test]
    fn test_replication_meta_pack_enablement_deserialization() {
        let cases = [
            ("", true),
            (
                "[replication-worker.merged-engine.meta-pack]\nmax-pending = 1000",
                true,
            ),
            (
                "[replication-worker.merged-engine.meta-pack]\nenabled = true",
                true,
            ),
            (
                "[replication-worker.merged-engine.meta-pack]\nenabled = false",
                false,
            ),
        ];

        for (toml, expected) in cases {
            let config: Config = toml::from_str(toml).unwrap();
            assert_eq!(
                config.replication_worker.merged_engine.meta_pack.enabled, expected,
                "config: {toml}"
            );
        }
    }

    #[test]
    fn test_validate_rejects_zero_dfs_concurrency_with_streaming_on() {
        // Streaming is on by default.
        let mut cfg = Config::default();
        cfg.validate().unwrap();
        cfg.ia.dfs_concurrency = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("dfs-concurrency"), "unexpected error: {}", err);

        // Streaming off: nothing acquires a permit, so zero is harmless.
        let mut cfg: Config = toml::from_str("[compaction-streaming]\nenabled = false\n").unwrap();
        cfg.ia.dfs_concurrency = 0;
        cfg.validate().unwrap();
    }

    #[test]
    fn test_validate_rejects_non_positive_segment_size_with_streaming_on() {
        let mut cfg = Config::default();
        cfg.validate().unwrap();
        cfg.ia.segment_size = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("segment-size"), "unexpected error: {}", err);
    }
}
