//! Grok Build's per-session sidecars, beside each catalogued transcript.
//!
//! * `signals.json` `compactionCount`: how many times Grok compacted the
//!   session, its own running counter.
//! * `summary.json` `reasoning_effort`: the session's effort setting.
//!
//! The session directories are found through the catalog rather than walked:
//! a row's `raw_path` names a file in its session's directory, and its
//! `source_stamp` moves whenever that directory does, so the stamps of the
//! catalogued Grok rows are this reader's stamp.

use super::{Facts, Plan};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub(super) fn plan(conn: &Connection) -> Result<Plan> {
    let mut stmt = conn.prepare(
        "SELECT session_id, raw_path, COALESCE(source_stamp, '') FROM sessions \
         WHERE source = 'grok' AND raw_path IS NOT NULL ORDER BY session_id",
    )?;
    let mut digest = Sha256::new();
    let mut sessions = Vec::new();
    for row in stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })? {
        let (session_id, raw_path, stamp) = row?;
        digest.update(format!("{session_id}\0{stamp}\0"));
        sessions.push((session_id, PathBuf::from(raw_path)));
    }
    if sessions.is_empty() {
        return Ok(Plan::none());
    }
    Ok(Plan {
        stamp: Some(format!("{:x}", digest.finalize())),
        read: Box::new(move || Ok(read(&sessions))),
    })
}

fn read(sessions: &[(String, PathBuf)]) -> Facts {
    sessions
        .iter()
        .map(|(session_id, raw_path)| (session_id.clone(), facts(raw_path)))
        .collect()
}

fn facts(raw_path: &Path) -> SessionLifecycle {
    let directory = if raw_path.is_dir() {
        raw_path
    } else {
        raw_path.parent().unwrap_or(raw_path)
    };
    let sidecar = |name: &str| -> Option<Value> {
        serde_json::from_slice(&std::fs::read(directory.join(name)).ok()?).ok()
    };
    SessionLifecycle {
        compaction_count: sidecar("signals.json")
            .and_then(|signals| crate::ingest::grok::parse_signals(&signals).compaction_count)
            .and_then(|count| u32::try_from(count).ok()),
        reasoning_effort: sidecar("summary.json").and_then(|summary| {
            non_empty_id(summary.get("reasoning_effort").and_then(Value::as_str))
        }),
        ..Default::default()
    }
}
