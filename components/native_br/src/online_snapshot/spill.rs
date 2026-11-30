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

use std::{fs, io::Write, path::Path, sync::Arc};

use encryption::{AesGcmCrypter, Iv, PlainKey};
use rand::{RngCore, rngs::OsRng};
use tempfile::{Builder, TempDir, TempPath};
use tikv_util::box_try;

use crate::error::Result;

const WORK_DIR_PREFIX: &str = "online-pack-";

/// Removes abandoned online-pack directories before worker admission starts.
/// Other BR state and symlinks are retained.
///
/// NOTICE: The worker data directory must belong to one process. This cleanup
/// does not coordinate with other processes and would remove their active jobs.
pub fn cleanup_online_pack_work_dirs(parent: &Path) -> Result<usize> {
    if !box_try!(parent.try_exists()) {
        return Ok(0);
    }
    let mut removed = 0;
    for entry in box_try!(fs::read_dir(parent)) {
        let entry = box_try!(entry);
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(WORK_DIR_PREFIX))
            && box_try!(entry.file_type()).is_dir()
        {
            box_try!(fs::remove_dir_all(entry.path()));
            removed += 1;
        }
    }
    Ok(removed)
}

/// Creates an owner-only temporary directory for one online-pack job.
pub(super) fn create_online_pack_work_dir(parent: Option<&Path>) -> Result<TempDir> {
    let mut builder = Builder::new();
    builder.prefix(WORK_DIR_PREFIX);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let directory = box_try!(match parent {
        Some(parent) => builder.tempdir_in(parent),
        None => builder.tempdir(),
    });
    Ok(directory)
}

/// One ephemeral key shared by a job's captures, never serialized to disk.
pub(super) struct SpillCipher(PlainKey);

impl SpillCipher {
    /// Generates a fresh AES-256 key using the operating system RNG.
    pub fn new() -> Result<Self> {
        let mut key = vec![0; AesGcmCrypter::KEY_LEN];
        box_try!(OsRng.try_fill_bytes(&mut key));
        Ok(Self(box_try!(PlainKey::new(key))))
    }

    /// Encrypts a capture before writing it to an atomically created file.
    pub fn spill(
        self: &Arc<Self>,
        parent: &Path,
        shard_id: u64,
        data: Vec<u8>,
    ) -> Result<SpillFile> {
        let iv = Iv::new_gcm();
        let (ciphertext, tag) = box_try!(AesGcmCrypter::new(&self.0, iv).encrypt(&data));
        drop(data);
        // NamedTempFile atomically creates a fresh file with mode 0600 on Unix.
        let mut file = box_try!(
            Builder::new()
                .prefix(&format!("{shard_id}-"))
                .tempfile_in(parent)
        );
        box_try!(file.write_all(&ciphertext));
        Ok(SpillFile {
            // Close the descriptor: a job may retain thousands of captures.
            file: file.into_temp_path(),
            cipher: self.clone(),
            iv,
            tag: tag.as_slice().try_into().unwrap(),
        })
    }
}

/// Owns a private ciphertext file and its in-memory decryption context.
/// Dropping a failed or canceled capture removes the file automatically.
pub(crate) struct SpillFile {
    file: TempPath,
    cipher: Arc<SpillCipher>,
    iv: Iv,
    tag: [u8; 16],
}

impl SpillFile {
    /// Authenticates and decrypts the capture, then removes its spill file.
    pub fn read(self) -> Result<Vec<u8>> {
        let ciphertext = box_try!(fs::read(&self.file));
        let data = box_try!(
            AesGcmCrypter::new(&self.cipher.0, self.iv)
                .decrypt(&ciphertext, self.tag.as_slice().into())
        );
        box_try!(self.file.close());
        Ok(data)
    }

    #[cfg(test)]
    pub fn path(&self) -> &Path {
        &self.file
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_spill_encrypts_rows_and_rejects_tampering() {
        let parent = tempfile::tempdir().unwrap();
        let cipher = Arc::new(SpillCipher::new().unwrap());
        let row = b"recognizable-secret-row-value";
        let spill = cipher.spill(parent.path(), 1, row.to_vec()).unwrap();
        let path = spill.path().to_path_buf();
        let ciphertext = fs::read(&path).unwrap();
        assert!(!ciphertext.windows(row.len()).any(|bytes| bytes == row));
        assert_eq!(spill.read().unwrap(), row);
        assert!(!path.exists());

        for truncated in [false, true] {
            let spill = cipher.spill(parent.path(), 1, row.to_vec()).unwrap();
            let path = spill.path().to_path_buf();
            let mut ciphertext = fs::read(&path).unwrap();
            if truncated {
                ciphertext.pop();
            } else {
                ciphertext[0] ^= 1;
            }
            fs::write(&path, ciphertext).unwrap();
            spill
                .read()
                .expect_err("tampered spill must fail authentication");
            assert!(!path.exists());
        }
    }

    #[test]
    fn test_cleanup_removes_abandoned_jobs_and_preserves_other_br_state() {
        let parent = tempfile::tempdir().unwrap();
        let stale = parent.path().join("online-pack-abandoned");
        fs::create_dir(&stale).unwrap();
        fs::write(stale.join("spill"), b"orphan").unwrap();
        let other = parent.path().join("restore-task");
        fs::create_dir(&other).unwrap();
        assert_eq!(cleanup_online_pack_work_dirs(parent.path()).unwrap(), 1);
        assert!(!stale.exists());
        assert!(other.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_spill_permissions_and_cleanup_ignores_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let parent = tempfile::tempdir().unwrap();
        let job = create_online_pack_work_dir(Some(parent.path())).unwrap();
        let cipher = Arc::new(SpillCipher::new().unwrap());
        let spill = cipher
            .spill(job.path(), 1, b"private row".to_vec())
            .unwrap();
        assert_eq!(
            fs::metadata(job.path()).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(spill.path()).unwrap().permissions().mode() & 0o777,
            0o600
        );
        drop(spill);
        drop(job);
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("keep"), b"keep").unwrap();
        symlink(outside.path(), parent.path().join("online-pack-link")).unwrap();
        assert_eq!(cleanup_online_pack_work_dirs(parent.path()).unwrap(), 0);
        assert!(outside.path().join("keep").exists());
    }
}
