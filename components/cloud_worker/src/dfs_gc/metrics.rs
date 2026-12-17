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

//! DFS GC metrics. Gauges describe the last completed round; counters and the
//! duration histogram accumulate across rounds.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref DFS_GC_ENABLED: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_enabled",
        "1 when DFS GC runs in this process, labeled by its mode: dryrun, move or delete",
        &["mode"]
    )
    .unwrap();
    pub static ref DFS_GC_ROUND_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_dfs_gc_round_total",
        "DFS GC rounds by result; a failed round is labeled by its first failed step",
        &["result"]
    )
    .unwrap();
    pub static ref DFS_GC_LAST_SUCCESS_TIMESTAMP: IntGauge = register_int_gauge!(
        "tikv_worker_dfs_gc_last_success_timestamp_seconds",
        "Unix time of the last DFS GC round that completed without any failure"
    )
    .unwrap();
    pub static ref DFS_GC_ROUND_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_worker_dfs_gc_round_duration_seconds",
        "Duration of each completed DFS GC round phase",
        &["phase"],
        exponential_buckets(0.1, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref DFS_GC_OBJECTS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_objects",
        "SST objects in the last completed round: canonical ones by reference state, and `recycled` for the recycle path",
        &["state"]
    )
    .unwrap();
    pub static ref DFS_GC_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_bytes",
        "Bytes of the SST objects counted by tikv_worker_dfs_gc_objects",
        &["state"]
    )
    .unwrap();
    pub static ref DFS_GC_RAFT_LOG_OBJECTS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_raft_log_objects",
        "Raft-log segment data and metadata objects listed in the last completed round",
        &["kind", "state"]
    )
    .unwrap();
    pub static ref DFS_GC_RAFT_LOG_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_raft_log_bytes",
        "Bytes of the objects counted by tikv_worker_dfs_gc_raft_log_objects",
        &["kind", "state"]
    )
    .unwrap();
    pub static ref DFS_GC_ROOTS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_roots",
        "Root inventory size in the last completed round by source",
        &["source"]
    )
    .unwrap();
    pub static ref DFS_GC_STORES: IntGauge = register_int_gauge!(
        "tikv_worker_dfs_gc_stores",
        "Stores whose roots the last completed round collected"
    )
    .unwrap();
    pub static ref DFS_GC_UNREFERENCED_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_dfs_gc_unreferenced_bytes",
        "Bytes of unreferenced candidate SSTs by time since they first lost all roots",
        &["age"]
    )
    .unwrap();
    pub static ref DFS_GC_OLDEST_CANDIDATE_AGE: IntGauge = register_int_gauge!(
        "tikv_worker_dfs_gc_oldest_candidate_age_seconds",
        "Time since the oldest candidate SST first lost all roots"
    )
    .unwrap();
    pub static ref DFS_GC_REREFERENCED_OBJECTS: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_dfs_gc_rereferenced_objects_total",
        "Candidate objects that a root references again, by their state in the previous complete round: `candidate` or `eligible`",
        &["state"]
    )
    .unwrap();
    pub static ref DFS_GC_DELETED_OBJECTS: IntCounter = register_int_counter!(
        "tikv_worker_dfs_gc_deleted_objects_total",
        "Objects removed from their original keys by DFS GC: moved to the recycle path, or deleted in delete mode"
    )
    .unwrap();
    pub static ref DFS_GC_DELETED_BYTES: IntCounter = register_int_counter!(
        "tikv_worker_dfs_gc_deleted_bytes_total",
        "Bytes of the objects counted by tikv_worker_dfs_gc_deleted_objects_total"
    )
    .unwrap();
    pub static ref DFS_GC_DELETE_FAILURES: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_dfs_gc_delete_failures_total",
        "Objects DFS GC failed to move or delete, by the failed step: `copy` or `delete`",
        &["reason"]
    )
    .unwrap();
}
