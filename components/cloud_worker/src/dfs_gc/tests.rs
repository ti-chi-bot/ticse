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
    convert::Infallible,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use engine_traits::ListObjectContent;
use hyper::{
    Body, Response, StatusCode,
    service::{make_service_fn, service_fn},
};
use kvengine::dfs::{self, Options};
use pd_client::PdFuture;
use security::GetSecurityManager;

use super::*;

struct TestPd {
    store: Store,
    change_topology: bool,
    calls: AtomicUsize,
}

impl GetSecurityManager for TestPd {}

#[async_trait]
impl PdClient for TestPd {
    fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
        assert!(exclude_tombstone);
        let mut store = self.store.clone();
        if self.calls.fetch_add(1, Ordering::SeqCst) > 0 && self.change_topology {
            store.id += 1;
        }
        Box::pin(async move { Ok(vec![store]) })
    }
}

#[derive(Default)]
struct TestDfs {
    objects: Mutex<Vec<ListObjectContent>>,
    deletes: Mutex<Vec<(String, String)>>,
    fail_second_page: bool,
    fail_backup_listing: bool,
    precondition_failed: bool,
}

// A regular function keeps async_trait's generated return expression from
// triggering diverging_sub_expression while still failing unexpected calls.
fn unexpected_dfs_call<T>(operation: &str) -> T {
    panic!("unexpected DFS operation: {}", operation)
}

#[async_trait]
impl Dfs for TestDfs {
    async fn exists(&self, _: u64, _: Options) -> dfs::Result<bool> {
        unexpected_dfs_call("exists")
    }

    async fn size(&self, _: u64, _: Options) -> dfs::Result<u64> {
        unexpected_dfs_call("size")
    }

    async fn read_file(&self, _: u64, _: Options) -> dfs::Result<Bytes> {
        unexpected_dfs_call("read_file")
    }

    async fn create(&self, _: u64, _: Bytes, _: Options) -> dfs::Result<()> {
        unexpected_dfs_call("create")
    }

    async fn remove(&self, _: u64, _: Option<u64>, _: Options) {
        unexpected_dfs_call("remove")
    }

    async fn permanently_remove(&self, _: u64, _: Options) -> dfs::Result<()> {
        unexpected_dfs_call("permanently_remove")
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        unreachable!("the worker owns its runtime")
    }

    fn get_prefix(&self) -> String {
        "cluster".into()
    }

    fn get_storage_name(&self) -> String {
        "bucket".into()
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        _: Option<u32>,
    ) -> dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        if prefix.is_some() {
            if self.fail_backup_listing {
                return Err(dfs::Error::Other("backup listing failed".into()));
            }
            return Ok((vec![], false, None));
        }
        if self.fail_second_page && !start_after.is_empty() {
            return Err(dfs::Error::Other("inventory page failed".into()));
        }
        Ok((
            self.objects.lock().unwrap().clone(),
            self.fail_second_page,
            self.fail_second_page.then(|| "next-page".into()),
        ))
    }

    async fn delete_object_if_match(&self, key: String, etag: String) -> dfs::Result<bool> {
        self.deletes.lock().unwrap().push((key, etag));
        Ok(!self.precondition_failed)
    }
}

struct RootServer(tokio::task::JoinHandle<()>);

impl Drop for RootServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn root_server(status: StatusCode, complete: bool, roots: &[u64]) -> (Store, RootServer) {
    let body = serde_json::to_string(&vec![(1u64, roots.to_vec())]).unwrap();
    let service = make_service_fn(move |_| {
        let body = body.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |request| {
                assert_eq!(request.uri().path(), "/kvengine/files");
                let mut response = Response::builder().status(status);
                if complete {
                    response = response.header("x-cse-dfs-gc-roots", "1");
                }
                let response = response.body(Body::from(body.clone())).unwrap();
                async move { Ok::<_, Infallible>(response) }
            }))
        }
    });
    let server = hyper::Server::bind(&"127.0.0.1:0".parse().unwrap()).serve(service);
    let mut store = Store::new();
    store.id = 1;
    store.status_address = server.local_addr().to_string();
    let server = RootServer(tokio::spawn(async move { server.await.unwrap() }));
    (store, server)
}

fn object(dfs: &TestDfs, id: u64) -> ListObjectContent {
    ListObjectContent {
        key: dfs.file_key(id, FileType::Sst),
        etag: format!("\"etag-{id}\""),
        last_modified: (Utc::now() - chrono::Duration::days(10)).to_rfc3339(),
        size: 50,
        ..Default::default()
    }
}

fn worker(dfs: Arc<TestDfs>, store: Store, change_topology: bool) -> (Worker, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("candidates.json");
    let scope = Scope {
        cluster_id: 7,
        bucket: dfs.get_storage_name(),
        prefix: dfs.get_prefix(),
    };
    let state = State::load(&state_path, scope).unwrap();
    let absent = dfs
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|object| {
            (
                object.key.clone(),
                Object {
                    etag: object.etag.clone(),
                    modified: DateTime::parse_from_rfc3339(&object.last_modified)
                        .unwrap()
                        .into(),
                    size: object.size,
                },
            )
        })
        .collect();
    let (state, _) = state
        .complete_round(
            "first-round".into(),
            Utc::now() - chrono::Duration::days(4),
            absent,
            chrono::Duration::hours(1),
            chrono::Duration::days(3),
        )
        .unwrap();
    state.save(&state_path).unwrap();
    let worker = Worker {
        config: DfsGcConfig {
            delete: true,
            ..Default::default()
        },
        pd: Arc::new(TestPd {
            store,
            change_topology,
            calls: AtomicUsize::new(0),
        }),
        dfs,
        state,
        state_path,
        backups: RetainedRootCollector::default(),
        _lock: File::create(dir.path().join("LOCK")).unwrap(),
    };
    (worker, dir)
}

#[tokio::test]
async fn test_incomplete_round_never_deletes_or_changes_persisted_history() {
    for (status, complete, fail_second_page, fail_backup_listing, change_topology, stage) in [
        (
            StatusCode::SERVICE_UNAVAILABLE,
            true,
            false,
            false,
            false,
            Stage::StoreRoots,
        ),
        (
            StatusCode::OK,
            false,
            false,
            false,
            false,
            Stage::StoreRoots,
        ),
        (StatusCode::OK, true, true, false, false, Stage::Listing),
        (StatusCode::OK, true, false, true, false, Stage::BackupRoots),
        (
            StatusCode::OK,
            true,
            false,
            false,
            true,
            Stage::TopologyChanged,
        ),
    ] {
        let (store, _server) = root_server(status, complete, &[]).await;
        let dfs = Arc::new(TestDfs {
            fail_second_page,
            fail_backup_listing,
            ..Default::default()
        });
        dfs.objects.lock().unwrap().push(object(&dfs, 11));
        let (mut worker, _dir) = worker(dfs.clone(), store, change_topology);
        let before = std::fs::read(&worker.state_path).unwrap();
        let memory_before = serde_json::to_value(&worker.state).unwrap();
        assert_eq!(worker.round().await.unwrap_err().0, stage);
        assert!(dfs.deletes.lock().unwrap().is_empty());
        assert_eq!(std::fs::read(&worker.state_path).unwrap(), before);
        assert_eq!(serde_json::to_value(&worker.state).unwrap(), memory_before);
    }
}

#[tokio::test]
async fn test_complete_round_deletes_only_canonical_unreferenced_ssts() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    let live = object(&dfs, 12);
    let mut foreign = object(&dfs, 13);
    foreign.key = format!("another-cluster/{}", foreign.key);
    let mut copied = object(&dfs, 14);
    copied.key = format!("cluster/packed_backup/{}", copied.key);
    *dfs.objects.lock().unwrap() = vec![dead.clone(), live, foreign, copied];
    let (mut worker, _dir) = worker(dfs.clone(), store, false);
    worker.round().await.unwrap();
    assert_eq!(
        *dfs.deletes.lock().unwrap(),
        vec![(dead.key.clone(), dead.etag)]
    );
    assert_eq!(worker.state.candidates.len(), 1);
    assert!(worker.state.candidates.contains_key(&dead.key));
}

#[tokio::test]
async fn test_precondition_failure_keeps_candidate_until_replacement_is_observed() {
    let (store, _server) = root_server(StatusCode::OK, true, &[]).await;
    let dfs = Arc::new(TestDfs {
        precondition_failed: true,
        ..Default::default()
    });
    let dead = object(&dfs, 11);
    dfs.objects.lock().unwrap().push(dead.clone());
    let (mut worker, _dir) = worker(dfs.clone(), store, false);
    worker.round().await.unwrap();
    assert_eq!(dfs.deletes.lock().unwrap().len(), 1);
    assert!(worker.state.candidates.contains_key(&dead.key));
    let persisted = State::load(&worker.state_path, worker.state.scope.clone()).unwrap();
    assert!(persisted.candidates.contains_key(&dead.key));

    // A later full round sees the replacement and starts its grace anew.
    dfs.objects.lock().unwrap()[0].etag = "\"replacement\"".into();
    worker.state.last_completed_at = Some(Utc::now() - chrono::Duration::hours(2));
    worker.round().await.unwrap();
    assert_eq!(dfs.deletes.lock().unwrap().len(), 1);
    assert_eq!(
        worker.state.candidates[&dead.key].object.etag,
        "\"replacement\""
    );
}

#[tokio::test]
async fn test_shadow_round_records_candidates_without_deletion() {
    let (store, _server) = root_server(StatusCode::OK, true, &[]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let (mut worker, _dir) = worker(dfs.clone(), store, false);
    worker.config.delete = false;
    worker.round().await.unwrap();
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(worker.state.candidates.len(), 1);
    assert_ne!(worker.state.last_round_id, "first-round");
}

#[test]
fn test_enabled_config_requires_explicit_prefix_and_multi_day_grace() {
    let mut config: crate::Config =
        toml::from_str("[dfs]\nprefix = 'cluster'\n[dfs-gc]\nenabled = true\n").unwrap();
    assert!(!config.dfs_gc.delete);
    config.validate().unwrap();
    for prefix in ["", "/"] {
        config.dfs.prefix = prefix.into();
        config.validate().unwrap_err();
    }
    config.dfs.prefix = "cluster".into();
    config.dfs_gc.zero_ref_grace = ReadableDuration::hours(1);
    config.validate().unwrap_err();
    // A disabled GC never runs, so its settings do not block worker startup.
    config.dfs_gc.enabled = false;
    config.dfs.prefix.clear();
    config.validate().unwrap();
}

#[tokio::test]
async fn test_open_fails_without_starting_when_another_process_holds_the_lock() {
    let (store, _server) = root_server(StatusCode::OK, true, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let held = File::create(dir.path().join("LOCK")).unwrap();
    fs2::FileExt::lock_exclusive(&held).unwrap();
    let pd = Arc::new(TestPd {
        store,
        change_topology: false,
        calls: AtomicUsize::new(0),
    });
    let opened = Worker::open(
        DfsGcConfig::default(),
        pd,
        Arc::new(TestDfs::default()),
        dir.path(),
    );
    assert!(opened.is_err());
    assert!(!dir.path().join("candidates.json").exists());
}

#[tokio::test]
async fn test_round_summary_classifies_every_canonical_sst() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let eligible = object(&dfs, 11);
    let live = object(&dfs, 12);
    // Present before the first round, so its grace already elapsed.
    *dfs.objects.lock().unwrap() = vec![eligible.clone(), live.clone()];
    let (mut worker, _dir) = worker(dfs.clone(), store, false);
    // Observed for the first time in this round.
    let mut candidate = object(&dfs, 13);
    candidate.size = 70;
    let mut young = object(&dfs, 14);
    young.last_modified = Utc::now().to_rfc3339();
    young.size = 30;
    dfs.objects
        .lock()
        .unwrap()
        .extend([candidate.clone(), young.clone()]);

    let summary = worker.round().await.unwrap();

    assert_eq!(summary.stores, 1);
    assert_eq!(summary.store_file_ids, 1);
    assert_eq!(summary.scanned, 4);
    let usage = |bytes| Usage { objects: 1, bytes };
    assert_eq!(summary.store_ref, usage(50));
    assert_eq!(summary.backup_only_ref, Usage::default());
    assert_eq!(summary.too_young, usage(30));
    assert_eq!(summary.candidate, usage(70));
    assert_eq!(summary.eligible, usage(50));
    assert_eq!(summary.unreferenced_bytes, [70, 0, 50, 0]);
    assert!(summary.oldest_candidate_age_secs >= 4 * 24 * 3600);
    assert_eq!(summary.deleted, usage(50));
    assert_eq!(
        *dfs.deletes.lock().unwrap(),
        vec![(eligible.key, eligible.etag)]
    );
}
