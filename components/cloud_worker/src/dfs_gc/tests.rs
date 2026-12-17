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
use kvengine::dfs::{self, Options, Tagging, try_parse_sst_file_id};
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

/// A small object store: copies and deletes change the listing.
#[derive(Default)]
struct TestDfs {
    objects: Mutex<Vec<ListObjectContent>>,
    /// `(source, target, tags written to the target)` of every copy request.
    /// `None` keeps the source's tags.
    copies: Mutex<Vec<(String, String, Option<String>)>>,
    deletes: Mutex<Vec<String>>,
    fail_second_page: bool,
    fail_backup_listing: bool,
    fail_copy: bool,
    /// The source expires just before the copy reaches it.
    source_expires: bool,
    fail_delete: bool,
}

impl TestDfs {
    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.key.clone())
            .collect();
        keys.sort();
        keys
    }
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
        let objects = self.objects.lock().unwrap().clone();
        match prefix {
            Some("gc_deleted/") => {
                let recycled = objects
                    .into_iter()
                    .filter(|o| o.key.starts_with("cluster/gc_deleted/"))
                    .collect();
                return Ok((recycled, false, None));
            }
            Some(_) if self.fail_backup_listing => {
                return Err(dfs::Error::Other("backup listing failed".into()));
            }
            Some(_) => return Ok((vec![], false, None)),
            None => {}
        }
        if self.fail_second_page && !start_after.is_empty() {
            return Err(dfs::Error::Other("inventory page failed".into()));
        }
        Ok((
            objects,
            self.fail_second_page,
            self.fail_second_page.then(|| "next-page".into()),
        ))
    }

    async fn exist(&self, key: String, _: String) -> dfs::Result<bool> {
        Ok(self.objects.lock().unwrap().iter().any(|o| o.key == key))
    }

    async fn raw_copy_object(
        &self,
        source: &str,
        target: &str,
        tagging: Option<&Tagging>,
        _: Option<&str>,
    ) -> dfs::Result<()> {
        self.copies.lock().unwrap().push((
            source.into(),
            target.into(),
            tagging.map(Tagging::to_url_encoded),
        ));
        let mut objects = self.objects.lock().unwrap();
        if self.source_expires {
            objects.retain(|o| Some(o.key.as_str()) != source.strip_prefix("bucket/"));
        }
        if self.fail_copy || self.source_expires {
            return Err(dfs::Error::Other("copy failed".into()));
        }
        let mut copy = objects
            .iter()
            .find(|o| Some(o.key.as_str()) == source.strip_prefix("bucket/"))
            .expect("copy source exists")
            .clone();
        copy.key = target.into();
        objects.retain(|o| o.key != target);
        objects.push(copy);
        Ok(())
    }

    async fn delete_object(&self, key: String, _: String) -> dfs::Result<()> {
        if self.fail_delete {
            return Err(dfs::Error::Other("delete is not permitted".into()));
        }
        self.objects.lock().unwrap().retain(|o| o.key != key);
        self.deletes.lock().unwrap().push(key);
        Ok(())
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

/// An SST that the store roots of a test reference, so that the namespace is
/// seen to belong to the cluster.
const LIVE: u64 = 99;

fn object(dfs: &TestDfs, id: u64) -> ListObjectContent {
    ListObjectContent {
        key: dfs.file_key(id, FileType::Sst),
        last_modified: (Utc::now() - chrono::Duration::days(10)).to_rfc3339(),
        size: 50,
        ..Default::default()
    }
}

/// The object as GC leaves it in the recycle path.
fn recycled(dfs: &TestDfs, id: u64) -> ListObjectContent {
    let mut object = object(dfs, id);
    object.key = recycle_key(&dfs.get_prefix(), &object.key).unwrap();
    object
}

/// A worker whose history already holds every current canonical SST as a
/// candidate that lost its roots four days ago, last confirmed two hours ago.
fn worker(dfs: Arc<TestDfs>, store: Store, change_topology: bool) -> Worker {
    let candidates = dfs
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter_map(|object| {
            let (id, _) = try_parse_sst_file_id(&object.key)?;
            if dfs.file_key(id, FileType::Sst) != object.key {
                return None;
            }
            let candidate = state::Candidate {
                object: Object {
                    modified: DateTime::parse_from_rfc3339(&object.last_modified)
                        .unwrap()
                        .into(),
                    size: object.size,
                },
                first_zero_ref: Utc::now() - chrono::Duration::days(4),
            };
            Some(((FileType::Sst, id), candidate))
        })
        .collect();
    Worker {
        config: DfsGcConfig {
            mode: DfsGcMode::Move,
            ..Default::default()
        },
        pd: Arc::new(TestPd {
            store,
            change_topology,
            calls: AtomicUsize::new(0),
        }),
        cluster_id: 7,
        bucket: dfs.get_storage_name(),
        dfs,
        state: State {
            last_completed_at: Some(Utc::now() - chrono::Duration::hours(2)),
            candidates,
        },
        backups: RetainedRootCollector::default(),
        halted: false,
    }
}

#[tokio::test]
async fn test_incomplete_round_never_moves_or_changes_history() {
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
        let (store, _server) = root_server(status, complete, &[LIVE]).await;
        let dfs = Arc::new(TestDfs {
            fail_second_page,
            fail_backup_listing,
            ..Default::default()
        });
        *dfs.objects.lock().unwrap() = vec![object(&dfs, 11), object(&dfs, LIVE)];
        let mut worker = worker(dfs.clone(), store, change_topology);
        let before = format!("{:?}", worker.state);
        assert_eq!(worker.round().await.unwrap_err().0, stage);
        assert!(dfs.copies.lock().unwrap().is_empty());
        assert!(dfs.deletes.lock().unwrap().is_empty());
        assert_eq!(format!("{:?}", worker.state), before);
    }
}

#[tokio::test]
async fn test_complete_round_moves_only_canonical_unreferenced_ssts() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    let live = object(&dfs, 12);
    let mut foreign = object(&dfs, 13);
    foreign.key = format!("another-cluster/{}", foreign.key);
    let mut copied = object(&dfs, 14);
    copied.key = format!("cluster/packed_backup/{}", copied.key);
    *dfs.objects.lock().unwrap() =
        vec![dead.clone(), live.clone(), foreign.clone(), copied.clone()];
    let mut worker = worker(dfs.clone(), store, false);
    worker.round().await.unwrap();

    // The copy lands in the recycle path, without the original's tags,
    // before the original is deleted.
    let recycled = recycled(&dfs, 11);
    assert_eq!(
        *dfs.copies.lock().unwrap(),
        vec![(
            format!("bucket/{}", dead.key),
            recycled.key.clone(),
            Some(String::new())
        )]
    );
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
    let mut remaining = vec![live.key, foreign.key, copied.key, recycled.key];
    remaining.sort();
    assert_eq!(dfs.keys(), remaining);
}

#[tokio::test]
async fn test_failed_copy_keeps_the_original_and_its_candidate() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_copy: true,
        ..Default::default()
    });
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    let before = dfs.keys();
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 1);
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(dfs.keys(), before);
    assert!(worker.state.candidates.contains_key(&(FileType::Sst, 11)));
}

#[tokio::test]
async fn test_repeated_copy_failures_stop_the_round() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_copy: true,
        ..Default::default()
    });
    let dead = MAX_CONSECUTIVE_COPY_FAILURES + 5;
    *dfs.objects.lock().unwrap() = (0..dead).map(|id| object(&dfs, 1000 + id)).collect();
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.concurrency = 1;
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.eligible.objects, dead);
    assert_eq!(summary.delete_errors, MAX_CONSECUTIVE_COPY_FAILURES);
    assert_eq!(
        dfs.copies.lock().unwrap().len() as u64,
        MAX_CONSECUTIVE_COPY_FAILURES
    );
    assert!(dfs.deletes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_source_that_expired_after_listing_is_not_a_failure() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        source_expires: true,
        ..Default::default()
    });
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    let live = object(&dfs, LIVE);
    dfs.objects.lock().unwrap().push(live.clone());
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 0);
    assert_eq!(summary.deleted, Usage::default());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(dfs.keys(), vec![live.key]);
}

#[tokio::test]
async fn test_failed_delete_stops_copying_more_candidates() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_delete: true,
        ..Default::default()
    });
    let originals = vec![object(&dfs, 11), object(&dfs, 12), object(&dfs, 13)];
    *dfs.objects.lock().unwrap() = originals.clone();
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.concurrency = 1;
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 1);
    // One copy was made before the delete failed; every original is kept.
    assert_eq!(dfs.copies.lock().unwrap().len(), 1);
    for (id, original) in (11..).zip(originals) {
        assert!(dfs.keys().contains(&original.key));
        assert!(worker.state.candidates.contains_key(&(FileType::Sst, id)));
    }
}

#[tokio::test]
async fn test_rewritten_object_starts_a_new_grace_period() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));

    // The key was written again after the candidate was recorded.
    let rewritten = Utc::now() - chrono::Duration::days(1);
    dfs.objects.lock().unwrap()[0].last_modified = rewritten.to_rfc3339();
    worker.round().await.unwrap();
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    let candidate = &worker.state.candidates[&(FileType::Sst, 11)];
    assert_eq!(candidate.object.modified, rewritten);
    assert!(Utc::now() - candidate.first_zero_ref < chrono::Duration::minutes(1));
}

#[tokio::test]
async fn test_delete_mode_removes_the_sst_without_a_recycled_copy() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    let live = object(&dfs, 12);
    *dfs.objects.lock().unwrap() = vec![dead.clone(), live.clone()];
    let mut worker = worker(dfs.clone(), store, false);
    worker.config.mode = DfsGcMode::Delete;

    let summary = worker.round().await.unwrap();

    assert!(dfs.copies.lock().unwrap().is_empty());
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
    assert_eq!(dfs.keys(), vec![live.key]);
    assert_eq!(
        summary.deleted,
        Usage {
            objects: 1,
            bytes: 50
        }
    );
}

#[tokio::test]
async fn test_dryrun_round_records_candidates_without_moving() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.mode = DfsGcMode::Dryrun;
    let before = worker.state.last_completed_at;
    worker.round().await.unwrap();
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(worker.state.candidates.len(), 1);
    assert!(worker.state.last_completed_at > before);
}

#[tokio::test]
async fn test_referenced_sst_left_only_in_recycle_path_halts_gc_until_restart() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    dfs.objects.lock().unwrap().push(dead.clone());
    let mut restarted = worker(dfs.clone(), store.clone(), false);
    let mut worker = worker(dfs.clone(), store, false);

    // Store roots reference 12, but only its recycled copy exists.
    dfs.objects.lock().unwrap().push(recycled(&dfs, 12));
    let before = format!("{:?}", worker.state);
    assert_eq!(worker.round().await.unwrap_err().0, Stage::RecycledInUse);
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(format!("{:?}", worker.state), before);

    // Restoring the original does not resume this worker.
    dfs.objects.lock().unwrap().push(object(&dfs, 12));
    assert_eq!(worker.round().await.unwrap_err().0, Stage::RecycledInUse);
    assert!(dfs.deletes.lock().unwrap().is_empty());

    // A restarted worker runs again; the leftover copy is harmless.
    restarted.round().await.unwrap();
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
}

#[tokio::test]
async fn test_restore_recycled_puts_back_only_missing_originals() {
    let dfs = TestDfs::default();
    let lost = recycled(&dfs, 11);
    let kept = object(&dfs, 12);
    let mut unknown = object(&dfs, 13);
    unknown.key = format!("cluster/gc_deleted/packed_backup/{}", unknown.key);
    *dfs.objects.lock().unwrap() = vec![lost.clone(), recycled(&dfs, 12), kept, unknown];
    let before = dfs.keys();

    let summary = restore_recycled(&dfs, NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(
        summary,
        RestoreSummary {
            restored: 1,
            skipped: 1,
        }
    );
    // The restored object drops any tag carried by its recycled copy.
    let original = dfs.file_key(11, FileType::Sst);
    assert_eq!(
        *dfs.copies.lock().unwrap(),
        vec![(
            format!("bucket/{}", lost.key),
            original.clone(),
            Some(String::new())
        )]
    );
    let mut after = before;
    after.push(original);
    after.sort();
    assert_eq!(dfs.keys(), after);

    // Restoring again finds every original in place.
    let summary = restore_recycled(&dfs, NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(
        summary,
        RestoreSummary {
            restored: 0,
            skipped: 2,
        }
    );
}

#[test]
fn test_recycle_key_keeps_the_original_location() {
    let key = "cluster/3f/0000000000a1b2c3.sst";
    let recycled = recycle_key("cluster", key).unwrap();
    assert_eq!(recycled, "cluster/gc_deleted/3f/0000000000a1b2c3.sst");
    assert_eq!(original_key("cluster", &recycled).unwrap(), key);
    assert_eq!(
        recycle_key("cluster", "another/3f/0000000000a1b2c3.sst"),
        None
    );
    assert_eq!(
        recycle_key("cluster", "cluster2/3f/0000000000a1b2c3.sst"),
        None
    );
    assert_eq!(original_key("cluster", key), None);
    assert_eq!(
        original_key("cluster", "cluster/gc_deleted2/3f/x.sst"),
        None
    );
}

#[test]
fn test_mode_names_in_config() {
    for (name, mode) in [
        ("dryrun", DfsGcMode::Dryrun),
        ("move", DfsGcMode::Move),
        ("delete", DfsGcMode::Delete),
    ] {
        let config: DfsGcConfig = toml::from_str(&format!("mode = '{name}'")).unwrap();
        assert_eq!(config.mode, mode);
        assert_eq!(mode.as_str(), name);
    }
    toml::from_str::<DfsGcConfig>("mode = 'purge'").unwrap_err();
}

#[test]
fn test_enabled_config_requires_explicit_prefix_and_multi_day_grace() {
    let mut config: crate::Config =
        toml::from_str("[dfs]\nprefix = 'cluster'\n[dfs-gc]\nenabled = true\n").unwrap();
    assert_eq!(config.dfs_gc.mode, DfsGcMode::Dryrun);
    config.validate().unwrap();
    // Backup manifests are listed under the prefix as written, so a
    // slash-wrapped prefix would hide them.
    for prefix in ["", "/", "/cluster", "cluster/"] {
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
async fn test_round_summary_classifies_every_canonical_sst() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let eligible = object(&dfs, 11);
    let live = object(&dfs, 12);
    // Already candidates when the round starts, so their grace has elapsed.
    *dfs.objects.lock().unwrap() = vec![eligible.clone(), live.clone()];
    let mut worker = worker(dfs.clone(), store, false);
    // Observed for the first time in this round.
    let mut candidate = object(&dfs, 13);
    candidate.size = 70;
    let mut young = object(&dfs, 14);
    young.last_modified = Utc::now().to_rfc3339();
    young.size = 30;
    // Moved by an earlier round and not expired yet.
    let mut expiring = recycled(&dfs, 15);
    expiring.size = 20;
    dfs.objects
        .lock()
        .unwrap()
        .extend([candidate.clone(), young.clone(), expiring]);

    let summary = worker.round().await.unwrap();

    assert_eq!(summary.stores, 1);
    assert_eq!(summary.store_file_ids, 1);
    assert_eq!(summary.scanned, 5);
    let usage = |bytes| Usage { objects: 1, bytes };
    assert_eq!(summary.store_ref, usage(50));
    assert_eq!(summary.backup_only_ref, Usage::default());
    assert_eq!(summary.too_young, usage(30));
    assert_eq!(summary.candidate, usage(70));
    assert_eq!(summary.eligible, usage(50));
    assert_eq!(summary.unreferenced_bytes, [70, 0, 50, 0]);
    assert!(summary.oldest_candidate_age_secs >= 4 * 24 * 3600);
    assert_eq!(summary.recycled, usage(20));
    assert_eq!(summary.deleted, usage(50));
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![eligible.key]);
}

#[tokio::test]
async fn test_candidate_referenced_again_is_reported_by_its_state() {
    let (store, _server) = root_server(StatusCode::OK, true, &[11, 12, 13]).await;
    let dfs = Arc::new(TestDfs::default());
    let missed = object(&dfs, 11);
    *dfs.objects.lock().unwrap() = vec![missed.clone(), object(&dfs, 12), object(&dfs, 13)];
    let mut worker = worker(dfs.clone(), store, false);
    // The previous round, two hours ago, found 11 eligible. 12 had been a
    // candidate for a day, and 13 was one hour short of the grace period.
    for (id, unreferenced_for) in [(12, 24), (13, 73)] {
        worker
            .state
            .candidates
            .get_mut(&(FileType::Sst, id))
            .unwrap()
            .first_zero_ref = Utc::now() - chrono::Duration::hours(unreferenced_for);
    }

    let summary = worker.round().await.unwrap();

    assert_eq!(summary.rereferenced_eligible, 1);
    assert_eq!(summary.rereferenced_eligible_sample, vec![missed.key]);
    assert_eq!(summary.rereferenced_candidates, 2);
    assert!(worker.state.candidates.is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());

    // An SST that stays referenced is not reported again.
    worker.state.last_completed_at = Some(Utc::now() - chrono::Duration::hours(2));
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.rereferenced_eligible, 0);
    assert_eq!(summary.rereferenced_candidates, 0);
}

#[tokio::test]
async fn test_prefix_of_another_cluster_fails_the_round() {
    // The stores reference a file, but no SST under the prefix is theirs.
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    let before = format!("{:?}", worker.state);

    assert_eq!(
        worker.round().await.unwrap_err().0,
        Stage::NamespaceMismatch
    );
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(format!("{:?}", worker.state), before);

    // A namespace without unreferenced SSTs, as in a new cluster, completes.
    dfs.objects.lock().unwrap().clear();
    worker.round().await.unwrap();
}
