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

use std::{num::NonZeroUsize, path::PathBuf};

use clap::Args;
use cloud_worker::dfs_gc::restore_recycled;
use kvengine::dfs::new_dfs_from_config;

use crate::common::CommonConfig;

/// Arguments for restoring the objects that DFS GC moved to the recycle path.
///
/// Disable the lifecycle rule on the recycle path and stop DFS GC moves
/// before running this command.
#[derive(Args)]
pub struct DfsGcRestoreArgs {
    /// The path of the config file. Only its `[dfs]` section is used.
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// Concurrent object-store requests.
    #[clap(long, default_value = "50")]
    pub concurrency: NonZeroUsize,
}

pub fn execute_dfsgc_restore(args: DfsGcRestoreArgs) {
    let config = CommonConfig::from_args(&args.config, "");
    let dfs = new_dfs_from_config(config.dfs);
    let restore = restore_recycled(dfs.as_ref(), args.concurrency);
    match dfs.get_runtime().block_on(restore) {
        Ok(summary) => println!(
            "restored {} objects; skipped {} whose original key already holds an object",
            summary.restored, summary.skipped
        ),
        Err(err) => {
            eprintln!("cse-ctl dfs-gc-restore failed: {err:?}");
            std::process::exit(1);
        }
    }
}
