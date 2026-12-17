//! File metadata for shallow discovery. No provider contents are read here.
use super::Candidate;
use anyhow::Result;
use std::path::{Path, PathBuf};

/// One stat's worth of enumeration facts: the change stamp and the recency
/// hint in milliseconds.
type StampAndRecency = (String, Option<i64>);

pub(super) fn file_candidates(
    source: &'static str,
    files: impl AsRef<[PathBuf]>,
    stamp: fn(&Path) -> Result<StampAndRecency>,
) -> Result<Vec<Candidate>> {
    let files = files.as_ref();
    let mut out = Vec::with_capacity(files.len());
    for path in files {
        // A file that vanished between the walk and the stat is not an error;
        // the next run will simply not see it.
        let Ok((stamp, recency_hint_ms)) = stamp(path) else {
            continue;
        };
        out.push(Candidate {
            source,
            locator: path.to_string_lossy().into_owned(),
            session_id: None,
            recency_hint_ms,
            stamp,
        });
    }
    Ok(out)
}

// Stat independent paths in bounded batches. Join in enumeration order so
// missing files and equal recency hints behave like the serial walk.
pub(super) fn claude_transcripts(files: &[PathBuf]) -> Result<Vec<Candidate>> {
    let stamp =
        |paths: &[PathBuf]| file_candidates("claude", paths, crate::file_stamp_and_modified);
    // Keep small walks serial, and cap I/O concurrency even
    // on hosts with many cores. The calling thread handles one batch.
    let workers = (files.len() / 128).min(4);
    if workers < 2 {
        return stamp(files);
    }
    let workers = workers.min(std::thread::available_parallelism().map_or(1, |n| n.get()));
    let (first, rest) = files.split_at(files.len().div_ceil(workers));
    std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for batch in rest.chunks(first.len()) {
            let worker = std::thread::Builder::new().spawn_scoped(scope, move || stamp(batch));
            jobs.push((batch, worker));
        }
        let mut out = stamp(first)?;
        for (batch, worker) in jobs {
            let rows = match worker {
                Ok(job) => job
                    .join()
                    .map_err(|_| anyhow::anyhow!("Claude stamp worker panicked"))??,
                Err(_) => stamp(batch)?,
            };
            out.extend(rows);
        }
        Ok(out)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_discovery_preserves_order_and_file_stamps_across_batches() {
        let home = tempfile::tempdir().unwrap();
        let mut files = Vec::new();
        for n in 0..521 {
            let file = home.path().join(format!("{n}.jsonl"));
            if n % 37 != 0 {
                std::fs::write(&file, b"{}\n").unwrap();
            }
            files.push(file);
        }
        let expected = file_candidates("claude", &files, crate::file_stamp_and_modified).unwrap();
        assert_eq!(expected.len(), 506);
        assert_eq!(claude_transcripts(&files).unwrap(), expected);
    }
}
