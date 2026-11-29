//! Grok Build's per-session sidecars, beside each catalogued transcript.
//!
//! * `signals.json` `compactionCount`: how many times Grok compacted the
//!   session, its own running counter.
//! * `summary.json` `reasoning_effort`: the session's effort setting.
//!
//! The session directories are found through the catalog rather than walked:
//! a row's `raw_path` names a file in its session's directory. The reader's
//! stamp is the length and mtime of each catalogued session's two sidecars,
//! taken from the files themselves: the row's `source_stamp` is written by
//! discovery, which runs after this pass, so it would still describe the
//! sidecars as the previous sweep found them.

use super::{read_if_present, Plan, Reading};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub(super) fn plan(conn: &Connection) -> Result<Plan> {
    let mut stmt = conn.prepare(
        "SELECT session_id, raw_path FROM sessions \
         WHERE source = 'grok' AND raw_path IS NOT NULL ORDER BY session_id",
    )?;
    let mut digest = Sha256::new();
    let mut sessions = Vec::new();
    for row in stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })? {
        let (session_id, raw_path) = row?;
        crate::ingest::check_capture_cancelled()?;
        let directory = session_dir(Path::new(&raw_path));
        digest.update(format!("{session_id}\0"));
        for sidecar in SIDECARS {
            digest.update(file_stamp(&directory.join(sidecar)));
        }
        sessions.push((session_id, directory));
    }
    if sessions.is_empty() {
        return Ok(Plan::none());
    }
    Ok(Plan {
        stamp: Some(format!("{:x}", digest.finalize())),
        read: Box::new(move || Ok(read(&sessions))),
    })
}

const SIGNALS: &str = "signals.json";
const SUMMARY: &str = "summary.json";
const SIDECARS: [&str; 2] = [SIGNALS, SUMMARY];

/// The session directory a catalogued `raw_path` names or sits in.
fn session_dir(raw_path: &Path) -> PathBuf {
    if raw_path.is_dir() {
        raw_path.to_path_buf()
    } else {
        raw_path.parent().unwrap_or(raw_path).to_path_buf()
    }
}

/// One sidecar's length and mtime, or a marker for "not there".
fn file_stamp(path: &Path) -> String {
    let Ok(metadata) = std::fs::metadata(path) else {
        return "-;".to_string();
    };
    let modified = metadata
        .modified()
        .ok()
        .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |since| since.as_nanos());
    format!("{}:{modified};", metadata.len())
}

fn read(sessions: &[(String, PathBuf)]) -> Reading {
    let mut reading = Reading::default();
    for (session_id, directory) in sessions {
        let facts = facts(directory, &mut reading.unread);
        reading.facts.push((session_id.clone(), facts));
    }
    reading
}

/// A session's facts from its sidecars. A sidecar that is missing, or is not
/// JSON, says nothing; one that is there and cannot be read is counted in
/// `unread`, so it is tried again rather than taken for "says nothing".
fn facts(directory: &Path, unread: &mut usize) -> SessionLifecycle {
    let mut sidecar = |name: &str| -> Option<Value> {
        match read_if_present(&directory.join(name)) {
            Ok(bytes) => serde_json::from_slice(&bytes?).ok(),
            Err(_) => {
                *unread += 1;
                None
            }
        }
    };
    SessionLifecycle {
        compaction_count: sidecar(SIGNALS)
            .and_then(|signals| crate::ingest::grok::parse_signals(&signals).compaction_count)
            .and_then(|count| u32::try_from(count).ok()),
        reasoning_effort: sidecar(SUMMARY).and_then(|summary| {
            non_empty_id(summary.get("reasoning_effort").and_then(Value::as_str))
        }),
        ..Default::default()
    }
}
