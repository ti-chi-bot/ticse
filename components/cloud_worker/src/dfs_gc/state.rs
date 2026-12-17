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

use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use kvengine::dfs::FileType;

/// Canonical objects of different types can share a numeric ID.
pub type FileId = (FileType, u64);

/// Object identity from a complete DFS listing. A rewrite of the same key
/// changes the modification time and starts a new grace period.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub modified: DateTime<Utc>,
    pub size: u64,
}

/// An unchanged object's first complete observation without any durable root.
#[derive(Clone, Debug)]
pub struct Candidate {
    pub object: Object,
    pub first_zero_ref: DateTime<Utc>,
}

/// Candidate history built by complete inventory and root scans. It lives only
/// in memory: a restarted process observes every object anew, which delays
/// reclamation but never shortens a grace period.
///
/// Only canonical objects are candidates, so their type and ID suffice
/// to reconstruct the key without retaining a string per object.
#[derive(Debug, Default)]
pub struct State {
    pub last_completed_at: Option<DateTime<Utc>>,
    pub candidates: BTreeMap<FileId, Candidate>,
}

impl State {
    /// Build history only after every root provider and inventory page
    /// succeeded. `absent` contains only old enough, unreferenced,
    /// canonical objects. Missing objects and objects that regained a
    /// reference lose their history.
    ///
    /// Roots are unobserved between complete rounds. When the previous
    /// complete round is more than `max_round_gap` ago, a root could have
    /// appeared and expired unseen, so every object starts a new grace period.
    pub fn complete_round(
        &self,
        now: DateTime<Utc>,
        absent: BTreeMap<FileId, Object>,
        round_interval: chrono::Duration,
        max_round_gap: chrono::Duration,
        grace: chrono::Duration,
    ) -> Result<(Self, Vec<FileId>)> {
        let mut history = Some(&self.candidates);
        if let Some(last) = self.last_completed_at {
            ensure!(
                now - last >= round_interval,
                "GC round is too early or clock moved backwards"
            );
            if now - last > max_round_gap {
                history = None;
            }
        }
        let mut candidates = BTreeMap::new();
        let mut ready = Vec::new();
        for (id, object) in absent {
            let previous = history
                .and_then(|history| history.get(&id))
                .filter(|c| c.object == object);
            let candidate = match previous {
                Some(previous) => {
                    if now - previous.first_zero_ref >= grace {
                        ready.push(id);
                    }
                    previous.clone()
                }
                None => Candidate {
                    object,
                    first_zero_ref: now,
                },
            };
            candidates.insert(id, candidate);
        }
        Ok((
            Self {
                last_completed_at: Some(now),
                candidates,
            },
            ready,
        ))
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    fn now() -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000, 0).unwrap()
    }

    /// The single listed object, last written at `modified`.
    fn absent(modified: DateTime<Utc>) -> BTreeMap<FileId, Object> {
        BTreeMap::from([((FileType::Sst, 1), Object { modified, size: 50 })])
    }

    fn written() -> DateTime<Utc> {
        now() - Duration::days(10)
    }

    /// Completes a round with one-hour rounds, a three-day grace, and a gap
    /// limit that only `test_gc_long_round_gap_restarts_grace` exceeds.
    fn round(
        state: &State,
        at: DateTime<Utc>,
        absent: BTreeMap<FileId, Object>,
    ) -> Result<(State, Vec<FileId>)> {
        state.complete_round(
            at,
            absent,
            Duration::hours(1),
            Duration::days(30),
            Duration::days(3),
        )
    }

    #[test]
    fn test_gc_requires_repeated_observation_and_full_grace() {
        let (state, ready) = round(&State::default(), now(), absent(written())).unwrap();
        assert!(ready.is_empty());
        let (state, ready) = round(&state, now() + Duration::days(2), absent(written())).unwrap();
        assert!(ready.is_empty());
        let (_, ready) = round(&state, now() + Duration::days(3), absent(written())).unwrap();
        assert_eq!(ready.len(), 1);
    }

    #[test]
    fn test_gc_reappearance_and_replacement_restart_grace() {
        let (state, _) = round(&State::default(), now(), absent(written())).unwrap();
        let (replaced, ready) = round(
            &state,
            now() + Duration::days(4),
            absent(written() + Duration::days(1)),
        )
        .unwrap();
        assert!(ready.is_empty());
        assert_eq!(
            replaced.candidates.values().next().unwrap().first_zero_ref,
            now() + Duration::days(4)
        );
        let (referenced, _) = round(&state, now() + Duration::days(4), BTreeMap::new()).unwrap();
        let (_, ready) = round(&referenced, now() + Duration::days(5), absent(written())).unwrap();
        assert!(ready.is_empty());
    }

    #[test]
    fn test_gc_long_round_gap_restarts_grace() {
        let complete = |state: &State, at| {
            state
                .complete_round(
                    at,
                    absent(written()),
                    Duration::hours(1),
                    Duration::hours(3),
                    Duration::days(3),
                )
                .unwrap()
        };
        let (state, _) = complete(&State::default(), now());
        // One missed round keeps the history.
        let (state, _) = complete(&state, now() + Duration::hours(3));
        assert_eq!(
            state.candidates.values().next().unwrap().first_zero_ref,
            now()
        );
        // Roots were unobserved for too long: the object is timed again even
        // though its original grace period has elapsed.
        let resumed = now() + Duration::days(4);
        let (state, ready) = complete(&state, resumed);
        assert!(ready.is_empty());
        assert_eq!(
            state.candidates.values().next().unwrap().first_zero_ref,
            resumed
        );
    }

    #[test]
    fn test_gc_early_round_and_clock_regression_do_not_advance_history() {
        let (state, _) = round(&State::default(), now(), absent(written())).unwrap();
        round(&state, now() + Duration::minutes(30), absent(written())).unwrap_err();
        round(&state, now() - Duration::hours(1), absent(written())).unwrap_err();
        assert_eq!(state.last_completed_at, Some(now()));
    }
}
