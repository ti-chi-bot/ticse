# DFS GC

DFS GC reclaims ordinary row SST objects in one CSE DFS namespace. The code is
`cloud_worker::dfs_gc`. It runs on a dedicated thread of the long-running TiBR
worker (`tikv-worker`) when `[dfs-gc] enabled` is set; every other worker
deployment keeps it disabled. It shares that process's PD client, security
manager, and DFS, and also its failure domain: a panic in DFS GC exits TiBR.

The process reuses `/kvengine/files` on every TiKV store discovered through PD.
That endpoint includes applied files, persisted shard metadata, pending apply
files, and blacklist entries. The response must advertise
`x-cse-dfs-gc-roots: 1`; a mixed-version cluster cannot complete a GC round.

Packed backups protect their exact bucket and object keys; unpacked backups
protect rewritten shard snapshots. Every existing manifest is retained. Backup
expiration remains the backup owner's responsibility. Parsed manifests are
cached using their key, ETag, modification time and size.

Raft-group backup is not covered yet. After it lands, Store roots must also
include the active export state and the file references in committed Raft
entries that recovery or export still replays, and backup roots must include
`raft_group_backup/*.meta` manifests through
`native_br::raft_group_backup::collect_backup_references`. The corresponding
TODOs are in `collect_dfs_gc_file_ids` and `RetainedRootCollector::collect`.

## Run

Add a `[dfs-gc]` section to the TiBR worker configuration. DFS GC also uses that
configuration's `pd`, `security`, `dfs`, and `data-dir`. Changes require a
restart:

```toml
data-dir = "/var/lib/tikv-worker"

[pd]
endpoints = ["pd:2379"]

[security]
# ca-path = "/etc/tls/ca.crt"
# cert-path = "/etc/tls/tls.crt"
# key-path = "/etc/tls/tls.key"

[dfs]
prefix = "your-cluster-prefix"
s3-bucket = "your-bucket"
s3-region = "us-west-2"

[dfs-gc]
enabled = true
round-interval = "1h"
zero-ref-grace = "72h"
min-object-age = "1h"
round-timeout = "30m"
concurrency = 16
# Enable permanent reclamation after reviewing candidate records.
delete = false
```

DFS credentials and TLS come from the same environment overrides as the worker.
The bucket and cluster prefix must be explicit. Do not share a prefix among
independent clusters. With `delete = false` the process only records candidates.

## Monitoring

The `Cloud Worker - DFS GC` dashboard row plots the `tikv_worker_dfs_gc_*`
metrics. Gauges describe the last completed round; counters accumulate.

- `round_total{result}`: `success`, `delete_failed`, `timeout`, or the first
  failed step (`not_due`, `store_roots`, `lightweight_backup`, `backup_roots`,
  `listing`, `topology_changed`, `persist`). `last_success_timestamp_seconds`
  and `round_duration_seconds{phase}` show progress and slow phases.
- `objects{state}` and `bytes{state}` split canonical SSTs into `store_ref`
  (used by a Store, possibly also by a backup), `backup_only_ref` (pinned only
  by retained backups), and the unreferenced `too_young`, `candidate`, and
  `eligible`. The five states add up to every canonical SST.
- `unreferenced_bytes{age}` and `oldest_candidate_age_seconds` show the backlog
  by time since an object first lost all roots; with `delete = false` this is
  the reclaimable amount.
- `deleted_objects_total`, `deleted_bytes_total`, and
  `delete_failures_total{reason}` (`precondition` or `error`) report deletion.
- `roots{source}`, `stores`, and `enabled{delete}` describe the root inventory
  and whether deletion is on.

Per-object details stay in `candidates.json`; metrics carry no per-file labels.

## Grace period and ownership

DFS GC deliberately does not discover Cop, remote compaction, or background
job workers, and does not impose new task deadlines. The default and minimum
zero-reference grace is three days. This is an operational assumption: ordinary
reads, delayed compaction results, and restore/pack/copy/unpack work must finish
within that period after their source files lose all durable roots. Increase
the grace to cover the longest supported task and delivery delay. An indefinitely
stalled task is not protected merely because its process still exists.

Persistent references do not expire under this assumption: current shard data,
pending work, and retained backup manifests remain roots for as long as their
owners reference them.

Enable it in one process per namespace. A process that cannot take the lock
logs an error and keeps serving without DFS GC. Its lock and candidate history live in
`<data-dir>/dfs_gc`, which must be persistent and shared across replacement
instances; an exclusive file lock prevents concurrent processes using the same
directory. Distinct data directories do not provide distributed leader
election. Losing the candidate file starts a full new grace period. A malformed
state file or namespace mismatch stops the process.

## Round and deletion semantics

Each non-overlapping round collects every store, reads retained manifests, and
completes the entire object listing before it updates candidate history. Store
collection must finish within 30 seconds, and PD store membership is checked
again after listing. Missing stores, an old endpoint, malformed metadata,
incomplete pagination, or listing errors prevent history advancement and
deletion.

Only canonical `<prefix>/<hash>/<16-hex-id>.sst` keys are candidates. Objects
younger than `min-object-age` are ignored. An absent object must appear in at
least two complete rounds, separated by at least `round-interval`, and remain
unreferenced for `zero-ref-grace`. Becoming referenced again, disappearing from
the listing, or changing ETag/modification time/size restarts its history.
Failed rounds do not advance the history. There are no catch-up rounds after
downtime.

The entire candidate file is atomically persisted and synchronized before any
delete request. A crash or termination after this point still requires fresh
roots and another complete round before retrying deletion. Delete failures
remain candidates; HTTP precondition failures retain the changed object. Each
round logs its summary and updates the metrics above.
Candidate identities and first-observed times are available in
`<data-dir>/dfs_gc/candidates.json`.

Deletion currently requires AWS S3's conditional `DeleteObject` with `If-Match`.
Unsupported providers fail closed; there is no unconditional-delete fallback.
The ETag protects against content replacement, not resurrection of identical
content. Published SST identities must remain immutable; an old file cannot be
made live again merely by copying or retagging the same key. Disable the old
DFS GC deletion loop and ensure bucket lifecycle rules cannot delete these SSTs
before the new collector's grace and root checks.

Legacy lightweight backup manifests currently block the round: their physical
WAL can reference SSTs outside the packed manifest format. Keep the existing
retention policy until those restore points have expired normally; DFS GC does
not delete them or infer that they are expired. Archived packages, WAL, Raft
segments, blobs, columnar files and vector/FTS files are outside this SST
reclamation scope.
