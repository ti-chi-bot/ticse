# DFS GC

DFS GC reclaims row SSTs and Raft-log segment data and metadata in one CSE DFS namespace. The code is
`cloud_worker::dfs_gc`. It runs on a dedicated thread of the long-running TiBR
worker (`tikv-worker`) when `[dfs-gc] enabled` is set; every other worker
deployment keeps it disabled. It shares that process's PD client, security
manager, and DFS, and also its failure domain: a panic in DFS GC exits TiBR.

`dfs-gc.mode` selects what DFS GC does with an object that stayed unreferenced for
the grace period:

- `dryrun` (the default) only records candidates.
- `move` moves the object to the recycle path `<prefix>/gc_deleted/`, and a bucket
  lifecycle rule on that path deletes it later. If a bug ever moves a file that
  is still in use, readers fail on the missing key while the data can still be
  restored.
- `delete` deletes the object. Nothing can restore it, so use this mode only after
  `move` has run long enough to trust root collection.

The process reuses `/kvengine/files` on every TiKV store discovered through PD.
That endpoint includes applied files, persisted shard metadata, pending apply
files, and blacklist entries. The response must advertise
`x-cse-dfs-gc-roots: 1`; a mixed-version cluster cannot complete a GC round.

Packed backups protect their exact bucket and object keys; unpacked backups
protect rewritten shard snapshots. Every existing manifest is retained. Backup
expiration remains the backup owner's responsibility. Parsed manifests are
cached using their key, ETag, modification time and size.

Lightweight backups (`backup/*.meta`) are not roots. Their SST references are
only recoverable by replaying the WAL, which DFS GC does not do, so GC runs
alongside them. A restore to an old point in time may therefore need an SST that
GC has already moved; see
[Restoring an old restore point](#restoring-an-old-restore-point).

Published Raft-log backup manifests under `raft_log_backup/` protect their
SST references in this DFS namespace. GC retains every SegmentMeta from the
oldest initial snapshot onward and all data segments those publications reference.
An inline initial snapshot retains all publications. Without a Raft-log manifest,
GC skips both segment types and resets their candidate history. SST GC continues.
Data uploaded before its metadata becomes visible relies on the same minimum
age and grace period as other in-flight writes. Store roots for active export state
and committed Raft entries that recovery or export still replays remain a
TODO in `collect_dfs_gc_file_ids`.

## Run

Add a `[dfs-gc]` section to the TiBR worker configuration. DFS GC also uses that
configuration's `pd`, `security`, and `dfs`. Changes require a restart:

```toml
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
# "dryrun", "move" or "delete". Leave "dryrun" until the candidates are reviewed.
mode = "dryrun"
```

DFS credentials and TLS come from the same environment overrides as the worker.
The bucket and cluster prefix must be explicit, and the prefix must not start
or end with a slash: backup manifests are written under the prefix without
surrounding slashes, so GC would not find them. Do not share a prefix among
independent clusters. With `mode = "dryrun"` the process only records
candidates.

Before setting `mode = "move"`:

- run `dryrun` for longer than `zero-ref-grace` and check that
  `rereferenced_objects_total{state="eligible"}` stayed at zero. Every such object
  would have been moved while a root still needed it;
- make sure `cse-ctl archive` does not run in the namespace. It reads, at their
  original keys, the SSTs that one daily backup holds and the next one dropped,
  and it does so `--start-archive-duration` (91 days by default) later, long
  after GC has moved them. It does not look in the recycle path;

- configure a lifecycle rule that expires objects under
  `<prefix>/gc_deleted/`. Its retention is the recovery window; start long
  (30 days) and shorten it only after moves have proven safe. Where old
  lightweight restore points must stay usable, keep it at least as long as the
  PITR retention;
- alert on missing-SST read errors and on
  `round_total{result="recycled_in_use"}`;
- grant the worker `PutObject` and `DeleteObject` in addition to list and get;
- rehearse the recovery below once.

Before setting `mode = "delete"`, accept that the recycle path no longer
protects anything: a file missing from the roots is lost, and a lightweight
restore point older than `zero-ref-grace` cannot be restored. Objects already
in the recycle path stay there until their lifecycle rule expires them.

## Monitoring

The `Cloud Worker - DFS GC` dashboard row plots the `tikv_worker_dfs_gc_*`
metrics. Gauges describe the last completed round; counters accumulate.

- `round_total{result}`: `success`, `delete_failed`, `timeout`, or the first
  failed step (`not_due`, `store_roots`, `backup_roots`, `listing`,
  `namespace_mismatch`, `topology_changed`, `recycled_in_use`).
  `last_success_timestamp_seconds` and `round_duration_seconds{phase}` show
  progress and slow phases.
- `objects{state}` and `bytes{state}` split canonical SSTs into `store_ref`
  (used by a Store, possibly also by a backup), `backup_only_ref` (pinned only
  by retained backups), and the unreferenced `too_young`, `candidate`, and
  `eligible`. These five states add up to every canonical SST. `recycled`
  counts the SSTs in the recycle path that have not expired yet.
- `raft_log_objects{kind,state}` and `raft_log_bytes{kind,state}` split canonical
  `segment` and `segment_meta` objects into `skipped`, `retained`, `too_young`,
  `candidate` and `eligible`. Summing over states gives the inventory by kind.
- `unreferenced_bytes{age}` and `oldest_candidate_age_seconds` show the SST backlog
  by time since an object first lost all roots; in `dryrun` mode this is the
  reclaimable amount.
- `rereferenced_objects_total{state}` counts the objects that were unreferenced in
  the previous complete round and are referenced now. `candidate` ones were
  still within the grace period in that round: a file published late, such as
  a compaction result, or a peer that one scan missed. `eligible` ones had
  passed the grace period, so root collection missed a file in use; each round
  logs a sample of them. In `move` and `delete` mode an eligible object is reclaimed in the round
  that finds it eligible, so this state is mainly a `dryrun` signal.
- `deleted_objects_total`, `deleted_bytes_total`, and
  `delete_failures_total{reason}` (the failed step, `copy` or `delete`) report
  all objects removed from their original keys, by a move or a delete.
- `roots{source}`, `stores`, and `enabled{mode}` describe the root inventory
  and the mode.

Metrics carry no per-file labels. Each round logs its summary and a sample of
the ready candidates for spot checks.

## Grace period and ownership

DFS GC deliberately does not discover Cop, remote compaction, or background
job workers, and does not impose new task deadlines. The default and minimum
zero-reference grace is three days. This is an operational assumption: ordinary
reads, delayed compaction results, restore/pack/copy/unpack work, and online
snapshot branches or packs must finish within that period after their source
files lose all durable roots. The recycle retention does not extend this
period, because a moved object no longer exists at its original key. Increase
the grace to cover the longest supported task and delivery delay. An
indefinitely stalled task is not protected merely because its process still
exists.

Persistent references do not expire under this assumption: current shard data,
pending work, and retained backup manifests remain roots for as long as their
owners reference them. A file that such a task publishes after it was first
seen unreferenced simply stops being a candidate.

Candidate history lives only in memory. A restart starts a full new grace
period for every object. So does a gap of more than
`3 * round-interval + 2 * round-timeout` (four hours by default, about one
missed round) between complete rounds, because roots were unobserved in
between. The process must therefore
run longer than `zero-ref-grace` without a restart before anything is moved or
deleted;
`oldest_candidate_age_seconds` shows how far it has come. Enable GC in one
process per namespace. Nothing enforces that: overlapping processes are safe,
since each observes a full grace period and a move is idempotent, but they
duplicate the work.

## Round and move semantics

Each non-overlapping round collects every store, reads retained manifests, and
completes the entire object listing before it updates candidate history. Store
collection must finish within 30 seconds, and PD store membership is checked
again after listing. Missing stores, an old endpoint, malformed metadata,
incomplete pagination, or listing errors prevent history advancement and any
move. So does a listing in which unreferenced SSTs exist but no SST is
referenced by a store (`namespace_mismatch`): the DFS prefix then belongs to
another cluster than the PD endpoints. This check is best effort, because file
IDs of two clusters can coincide.

The listing is sequential and covers every object under the prefix. In a large
namespace, raise `round-timeout` until rounds stop ending with `timeout`;
`round_duration_seconds{phase="listing"}` shows how long a listing takes. The
history-reset gap grows with `round-timeout`.

Only canonical SST, RaftLogSegment and RaftLogSegmentMeta keys are candidates.
History is keyed by file type and ID. Objects
younger than `min-object-age` are ignored. An absent object must appear in at
least two complete rounds, separated by at least `round-interval`, and remain
unreferenced for `zero-ref-grace`. Becoming referenced again, disappearing from
the listing, or changing modification time or size restarts its history.
Failed rounds do not advance the history. There are no catch-up rounds after
downtime.

A move copies the object to `<prefix>/gc_deleted/<key without the prefix>` and
then deletes the original. Both steps are the plain copy and delete of the
object store, so a move works the same way on every provider. A failed copy
keeps the original, which stays a candidate; after 100 failed copies in a row
the round stops moving, so a role without `PutObject` on the recycle path does
not retry every candidate in every round. When a delete fails after its copy,
as with a role without `DeleteObject`, the round stops moving; the copy left in
the recycle path expires on its own. An object that disappeared after it was
listed is skipped. The copy drops the object's tags, so only the rule on the
recycle path expires it, and its retention counts from the copy, not from the
original object's creation.

The delete is unconditional. A key rewritten between two rounds starts a new
grace period, because its modification time changes. A key rewritten after the
last listing of a round is deleted with that round; the copy made just before
holds its content. Published object identities must remain immutable; an old file
cannot be made live again merely by copying or retagging the same key.

In `delete` mode the copy is skipped: an eligible object is deleted at its original
key under the same eligibility rules. A failed delete stops the round in both
modes.

Every round also checks the recycle path. A referenced object that is missing at
its original key and present in the recycle path fails the round with
`recycled_in_use` and halts GC: root collection missed a file in use, so no
candidate can be trusted. Every later round fails with the same result until
the object is restored and the worker is restarted. This catches a file that
was missing from the roots when it was moved and is reported later. A file that
the roots never report shows up only as read errors.

Disable the old DFS GC tagging loop in a namespace before enabling moves; it
does not read backup manifests. Keep the `deleted=true` lifecycle rule: other
file types still rely on it.

Archived packages, lightweight backup manifests, WAL, blobs,
columnar files and vector/FTS files are outside this reclamation scope; DFS
GC never moves them.

## Recovering a wrongly moved object

1. Disable the lifecycle rule on `<prefix>/gc_deleted/` first, so that nothing
   else expires.
2. Stop further moves: set `mode = "dryrun"` or `enabled = false` and restart
   the worker.
3. Run `cse-ctl dfs-gc-restore --config <worker config>`. It copies every
   recycled object whose original key is empty back to that key. Restoring more
   than necessary is safe: an unused object becomes a candidate again and waits
   another grace period.
4. Confirm that reads recover, and find the cause before re-enabling moves and
   the lifecycle rule.

A wrong move is noticed only if something reads the file within the recycle
retention. An object removed in `delete` mode cannot be recovered this way.

## Restoring an old restore point

A lightweight restore point needs the SSTs that were live at its time. GC moves
an SST once it has been unreferenced for `zero-ref-grace`, so a restore to a
point older than that can fail on a missing SST. Run the recovery above before
such a restore: it puts every recycled SST back, and the ones nothing uses
become candidates again. This works only in `move` mode and while the recycled
copies exist, that is, when the recycle retention is at least as long as the
PITR retention.
