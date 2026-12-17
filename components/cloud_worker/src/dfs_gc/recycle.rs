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

//! The recycle path of DFS GC.
//!
//! A reclaimed object moves from `<prefix>/<rest>` to
//! `<prefix>/gc_deleted/<rest>`. The recycle key keeps the original location,
//! so restoring needs no index. A bucket lifecycle rule on the recycle path
//! performs the final delete.

use std::num::NonZeroUsize;

use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream};
use kvengine::dfs::{Dfs, FileType, Tagging};

use super::state::FileId;

/// Directory under the cluster prefix that holds recycled objects. It cannot
/// collide with an SST directory, whose name is two hex digits.
const RECYCLE_DIR: &str = "gc_deleted";

/// Maps `<prefix>/<rest>` to its recycle key `<prefix>/gc_deleted/<rest>`.
pub fn recycle_key(prefix: &str, key: &str) -> Option<String> {
    let rest = key.strip_prefix(prefix)?.strip_prefix('/')?;
    Some(format!("{prefix}/{RECYCLE_DIR}/{rest}"))
}

/// Maps a recycle key back to the key the object was moved from.
pub fn original_key(prefix: &str, recycle_key: &str) -> Option<String> {
    let rest = recycle_key
        .strip_prefix(prefix)?
        .strip_prefix('/')?
        .strip_prefix(RECYCLE_DIR)?
        .strip_prefix('/')?;
    Some(format!("{prefix}/{rest}"))
}

/// Accept only canonical keys. Backup copies and other metadata may have
/// the same file name as an object in the live namespace.
pub fn canonical_file(dfs: &dyn Dfs, key: &str) -> Option<FileId> {
    let (name, suffix) = key.rsplit_once('/')?.1.rsplit_once('.')?;
    let kind = [
        FileType::Sst,
        FileType::RaftLogSegment,
        FileType::RaftLogSegmentMeta,
    ]
    .iter()
    .copied()
    .find(|kind| kind.suffix() == suffix)?;
    let id = u64::from_str_radix(name, 16).ok()?;
    (dfs.file_key(id, kind) == key).then_some((kind, id))
}

/// What [`restore_recycled`] did with the objects in the recycle path.
#[derive(Debug, Default, PartialEq)]
pub struct RestoreSummary {
    /// Copied back to their original keys.
    pub restored: u64,
    /// Left alone because the original key already holds an object.
    pub skipped: u64,
}

/// Copies every managed object in the recycle path back to its original key,
/// for recovery after GC moved a file that was still in use.
///
/// An original key that already holds an object is skipped, so repeating the
/// restore is safe. Restoring an object that nothing uses is also safe: it
/// becomes a GC candidate again. Recycled copies are left to the lifecycle
/// rule; disable that rule before restoring so that nothing expires meanwhile.
pub async fn restore_recycled(dfs: &dyn Dfs, concurrency: NonZeroUsize) -> Result<RestoreSummary> {
    let (bucket, prefix) = (dfs.get_storage_name(), dfs.get_prefix());
    ensure!(
        !bucket.is_empty() && !prefix.trim_matches('/').is_empty(),
        "restore requires an explicit bucket and nonempty cluster prefix"
    );
    let (bucket, prefix) = (bucket.as_str(), prefix.as_str());
    // A recycled copy may carry the `deleted=true` tag of the old DFS GC. The
    // restored object must not, or the tag's lifecycle rule would expire it.
    let untagged = Tagging::default();
    let untagged = &untagged;
    let mut summary = RestoreSummary::default();
    let mut cursor = String::new();
    loop {
        let (objects, truncated, next) = dfs
            .list(&cursor, Some(&format!("{RECYCLE_DIR}/")), None)
            .await?;
        ensure!(
            !truncated || next.is_some(),
            "truncated DFS listing has no continuation"
        );
        let mut restores = stream::iter(objects)
            .map(|recycled| async move {
                let Some(original) = original_key(prefix, &recycled.key)
                    .filter(|key| canonical_file(dfs, key).is_some())
                else {
                    return Ok(None);
                };
                if dfs.exist(original.clone(), original.clone()).await? {
                    return Ok(Some(false));
                }
                dfs.raw_copy_object(
                    &format!("{bucket}/{}", recycled.key),
                    &original,
                    Some(untagged),
                    None,
                )
                .await
                .with_context(|| format!("restore {original}"))?;
                Ok::<_, anyhow::Error>(Some(true))
            })
            .buffer_unordered(concurrency.get());
        while let Some(restored) = restores.next().await {
            match restored? {
                Some(true) => summary.restored += 1,
                Some(false) => summary.skipped += 1,
                None => {}
            }
        }
        match next {
            Some(next) => {
                ensure!(next > cursor, "DFS listing cursor did not advance");
                cursor = next;
            }
            None => break,
        }
    }
    Ok(summary)
}
