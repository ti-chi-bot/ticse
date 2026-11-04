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

use std::{collections::BTreeMap, fs::File, io::Write, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Object identity from a complete DFS listing. A replacement starts a new
/// grace period, even when it reuses a file name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Object {
    pub etag: String,
    pub modified: DateTime<Utc>,
    pub size: u64,
}

/// An unchanged object's first complete observation without any durable root.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Candidate {
    pub object: Object,
    pub first_zero_ref: DateTime<Utc>,
    pub first_round_id: String,
}

/// The scope prevents reusing candidate history for another cluster or bucket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub cluster_id: u64,
    pub bucket: String,
    pub prefix: String,
}

/// Candidate history published by the last complete inventory and root scan.
#[derive(Debug, Serialize, Deserialize)]
pub struct State {
    version: u32,
    pub scope: Scope,
    pub last_round_id: String,
    pub last_completed_at: Option<DateTime<Utc>>,
    pub candidates: BTreeMap<String, Candidate>,
}

impl State {
    /// Reads history for this namespace, starting fresh only when it is absent.
    pub fn load(path: &Path, scope: Scope) -> Result<Self> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self {
                    version: 1,
                    scope,
                    last_round_id: String::new(),
                    last_completed_at: None,
                    candidates: BTreeMap::new(),
                });
            }
            Err(e) => return Err(e).context("open DFS GC state"),
        };
        let state: Self = serde_json::from_reader(std::io::BufReader::new(file))
            .context("decode DFS GC state; refusing to discard unreadable history")?;
        ensure!(state.version == 1, "unsupported DFS GC state version");
        ensure!(
            state.scope == scope,
            "DFS GC state belongs to another namespace"
        );
        for candidate in state.candidates.values() {
            ensure!(
                !candidate.object.etag.is_empty()
                    && !candidate.first_round_id.is_empty()
                    && state.last_completed_at.is_some_and(|last| {
                        candidate.first_zero_ref <= last && candidate.object.modified <= last
                    }),
                "invalid DFS GC candidate history"
            );
        }
        Ok(state)
    }

    /// Build history only after every root provider and inventory page
    /// succeeded. `absent` contains only old enough, unreferenced,
    /// canonical SST objects. Missing objects and objects that regained a
    /// reference lose their history.
    pub fn complete_round(
        &self,
        round_id: String,
        now: DateTime<Utc>,
        absent: BTreeMap<String, Object>,
        round_interval: chrono::Duration,
        grace: chrono::Duration,
    ) -> Result<(Self, Vec<String>)> {
        ensure!(
            round_id != self.last_round_id,
            "GC round was already committed"
        );
        if let Some(last) = self.last_completed_at {
            ensure!(
                now - last >= round_interval,
                "GC round is too early or clock moved backwards"
            );
        }
        let mut candidates = BTreeMap::new();
        let mut ready = Vec::new();
        for (key, object) in absent {
            ensure!(!object.etag.is_empty(), "missing ETag for {key}");
            let previous = self.candidates.get(&key).filter(|c| c.object == object);
            let candidate = match previous {
                Some(previous) => {
                    if now - previous.first_zero_ref >= grace {
                        ready.push(key.clone());
                    }
                    previous.clone()
                }
                None => Candidate {
                    object,
                    first_zero_ref: now,
                    first_round_id: round_id.clone(),
                },
            };
            candidates.insert(key, candidate);
        }
        Ok((
            Self {
                version: 1,
                scope: self.scope.clone(),
                last_round_id: round_id,
                last_completed_at: Some(now),
                candidates,
            },
            ready,
        ))
    }

    /// Persist the whole completed round atomically before issuing any deletes.
    pub fn save(&self, path: &Path) -> Result<()> {
        let parent = path.parent().context("GC state path has no parent")?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        {
            let mut writer = std::io::BufWriter::new(tmp.as_file_mut());
            serde_json::to_writer(&mut writer, self)?;
            writer.flush()?;
        }
        tmp.as_file().sync_all()?;
        tmp.persist(path).context("publish DFS GC state")?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    fn scope() -> Scope {
        Scope {
            cluster_id: 7,
            bucket: "bucket".into(),
            prefix: "cluster".into(),
        }
    }

    fn now() -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000, 0).unwrap()
    }

    fn absent(etag: &str) -> BTreeMap<String, Object> {
        BTreeMap::from([(
            "cluster/00/0000000000000001.sst".into(),
            Object {
                etag: etag.into(),
                modified: now() - Duration::days(10),
                size: 50,
            },
        )])
    }

    #[test]
    fn test_gc_requires_repeated_observation_and_full_grace() {
        let dir = tempfile::tempdir().unwrap();
        let state = State::load(&dir.path().join("state"), scope()).unwrap();
        let (state, ready) = state
            .complete_round(
                "a".into(),
                now(),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert!(ready.is_empty());
        let (state, ready) = state
            .complete_round(
                "b".into(),
                now() + Duration::days(2),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert!(ready.is_empty());
        let (_, ready) = state
            .complete_round(
                "c".into(),
                now() + Duration::days(3),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert_eq!(ready.len(), 1);
    }

    #[test]
    fn test_gc_reappearance_and_replacement_restart_grace() {
        let dir = tempfile::tempdir().unwrap();
        let state = State::load(&dir.path().join("state"), scope()).unwrap();
        let (state, _) = state
            .complete_round(
                "a".into(),
                now(),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        let (replaced, ready) = state
            .complete_round(
                "b".into(),
                now() + Duration::days(4),
                absent("v2"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert!(ready.is_empty());
        assert_eq!(
            replaced.candidates.values().next().unwrap().first_zero_ref,
            now() + Duration::days(4)
        );
        let (referenced, _) = state
            .complete_round(
                "b".into(),
                now() + Duration::days(4),
                BTreeMap::new(),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        let (_, ready) = referenced
            .complete_round(
                "c".into(),
                now() + Duration::days(5),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert!(ready.is_empty());
    }

    #[test]
    fn test_gc_restart_preserves_history_and_rejects_wrong_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        let state = State::load(&path, scope()).unwrap();
        let (state, _) = state
            .complete_round(
                "a".into(),
                now(),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        state.save(&path).unwrap();
        let loaded = State::load(&path, scope()).unwrap();
        let (_, ready) = loaded
            .complete_round(
                "b".into(),
                now() + Duration::days(3),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        assert_eq!(ready.len(), 1);
        let mut other = scope();
        other.cluster_id += 1;
        State::load(&path, other).unwrap_err();
        std::fs::write(&path, "broken").unwrap();
        State::load(&path, scope()).unwrap_err();
    }

    #[test]
    fn test_gc_duplicate_round_and_clock_regression_do_not_advance_history() {
        let dir = tempfile::tempdir().unwrap();
        let state = State::load(&dir.path().join("state"), scope()).unwrap();
        let (state, _) = state
            .complete_round(
                "a".into(),
                now(),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap();
        state
            .complete_round(
                "a".into(),
                now() + Duration::days(4),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap_err();
        state
            .complete_round(
                "b".into(),
                now() - Duration::hours(1),
                absent("v1"),
                Duration::hours(1),
                Duration::days(3),
            )
            .unwrap_err();
        assert_eq!(state.last_round_id, "a");
    }
}
