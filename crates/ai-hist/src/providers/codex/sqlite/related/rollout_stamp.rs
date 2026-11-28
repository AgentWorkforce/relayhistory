//! Keep content digests only while the cursor's filesystem change-time proof holds.
use super::*;
use crate::ingest::{transcript_cursor, transcript_file};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::sync::{LazyLock, Mutex};

#[derive(Clone, Copy, PartialEq)]
struct FileVersion {
    device: u64,
    inode: u64,
    ctime_ns: i64,
    stored_len: u64,
    compressed: bool,
}

impl FileVersion {
    fn settled(path: &Path, file: &transcript_file::TranscriptFile) -> Result<Option<Self>> {
        let metadata = file.metadata()?;
        let (Some(device), Some(inode)) = transcript_cursor::file_identity(&metadata) else {
            return Ok(None);
        };
        Ok(
            transcript_cursor::settled_change_time(path, &metadata).map(|ctime_ns| Self {
                device,
                inode,
                ctime_ns,
                stored_len: metadata.stored_len(),
                compressed: metadata.compressed(),
            }),
        )
    }
}

struct CachedDigest {
    version: FileVersion,
    digest: String,
    verified_ms: i64,
}

static DIGESTS: LazyLock<Mutex<HashMap<PathBuf, CachedDigest>>> = LazyLock::new(Mutex::default);

pub(super) fn rollout_content_stamp(path: &Path) -> Result<String> {
    let mut file = transcript_file::open(path)?;
    let before = FileVersion::settled(path, &file)?;
    if let Some(version) = &before {
        let cache = DIGESTS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(hit) = cache.get(path).filter(|hit| {
            hit.version == *version && transcript_cursor::settle_is_fresh(hit.verified_ms)
        }) {
            return Ok(hit.digest.clone());
        }
    }

    let mut hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let bytes = file.read(&mut buffer)?;
        if bytes == 0 {
            break;
        }
        hash.update(&buffer[..bytes]);
    }
    let digest = format!("sha256:{:x}", hash.finalize());
    if let Some(version) = before {
        if FileVersion::settled(path, &file)? == Some(version) {
            // Both stats were taken on the opened file. A path replacement has
            // its own identity and cannot reuse this digest.
            let mut cache = DIGESTS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if cache.len() >= MAX_RELATED_THREADS && !cache.contains_key(path) {
                cache.clear();
            }
            cache.insert(
                path.to_owned(),
                CachedDigest {
                    version,
                    digest: digest.clone(),
                    verified_ms: crate::relationship_capture::now_ms(),
                },
            );
        }
    }
    Ok(digest)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn stable_children_reuse_the_digest_and_rewrites_invalidate_it() {
        transcript_cursor::set_filesystem_keeps_change_time_for_test(Some(true));
        transcript_cursor::set_settle_window_for_test(Some(0));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl");
        fs::write(&path, b"first").unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let first = rollout_content_stamp(&path).unwrap();
        transcript_file::take_read_bytes();
        assert_eq!(rollout_content_stamp(&path).unwrap(), first);
        assert_eq!(transcript_file::take_read_bytes(), 0);

        transcript_cursor::wait_for_change_time_after(
            dir.path(),
            transcript_cursor::change_time_ns(&metadata).unwrap(),
        );
        fs::write(&path, b"other").unwrap();
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(metadata.modified().unwrap())
            .unwrap();
        let second = rollout_content_stamp(&path).unwrap();
        assert_ne!(second, first);
        assert_eq!(transcript_file::take_read_bytes(), 5);
        transcript_cursor::set_filesystem_keeps_change_time_for_test(Some(false));
        assert_eq!(rollout_content_stamp(&path).unwrap(), second);
        assert_eq!(transcript_file::take_read_bytes(), 5);
        transcript_cursor::set_filesystem_keeps_change_time_for_test(None);
        transcript_cursor::set_settle_window_for_test(None);
    }
}
