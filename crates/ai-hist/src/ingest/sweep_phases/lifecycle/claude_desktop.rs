//! The Claude desktop app's record of the Claude Code sessions it runs:
//! `<app data>/Claude/claude-code-sessions/<account>/<organization>/<id>.json`.
//!
//! Claude Code's transcript has no archive flag; the app keeps one here. Each
//! file describes one app session and names the Claude Code session it drives
//! in `cliSessionId`, which is the catalog's `claude` session id.
//!
//! * `isArchived` (bool) and `archiveSetAtMs` (Unix ms).
//! * `effort`: the session's reasoning effort, verbatim.
//! * `spawnedFrom.sessionId`: the *app* session that spawned this one. It is
//!   resolved to that session's `cliSessionId` through its own file, and left
//!   unknown when that file is not there.
//!
//! A session started from the terminal has no file and so no facts.

use super::{files_stamp, read_if_present, Plan, Reading};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Where the desktop app keeps its data under `home` on each platform.
pub(super) fn app_dir(home: &Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        home.join("Library/Application Support/Claude")
    } else if cfg!(windows) {
        home.join("AppData/Roaming/Claude")
    } else {
        home.join(".config/Claude")
    }
}

pub(super) fn plan(home: &Path) -> Result<Plan> {
    let root = sessions_dir(home);
    if !root.is_dir() {
        return Ok(Plan::none());
    }
    let files = session_files(home);
    // The directory leads the list so the stamp exists for an empty store.
    let mut stamped = vec![root];
    stamped.extend(files.iter().cloned());
    Ok(Plan {
        stamp: files_stamp(&stamped),
        read: Box::new(move || Ok(read(&files))),
    })
}

fn sessions_dir(home: &Path) -> PathBuf {
    app_dir(home).join("claude-code-sessions")
}

/// Every session file the app keeps under `home`, in a stable order.
pub(super) fn session_files(home: &Path) -> Vec<PathBuf> {
    let mut files = json_files_below(&sessions_dir(home), 2);
    files.sort();
    files
}

/// The `.json` files exactly `depth` directories below `dir`.
fn json_files_below(dir: &Path, depth: usize) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut files = Vec::new();
    for path in entries.flatten().map(|entry| entry.path()) {
        if depth > 0 && path.is_dir() {
            files.extend(json_files_below(&path, depth - 1));
        } else if depth == 0 && path.extension().is_some_and(|ext| ext == "json") {
            files.push(path);
        }
    }
    files
}

/// Every file's facts. A file that has gone since it was listed has none; a
/// file that is not JSON has none either, and will not until it is rewritten
/// and its stamp moves. One that is there and cannot be read is counted
/// unread, so the facts of the others land and this one is tried again.
fn read(files: &[PathBuf]) -> Reading {
    let mut unread = 0;
    let sessions: Vec<Value> = files
        .iter()
        .filter_map(|path| match read_if_present(path) {
            Ok(bytes) => bytes,
            Err(_) => {
                unread += 1;
                None
            }
        })
        .filter_map(|bytes| serde_json::from_slice(&bytes).ok())
        .collect();
    let text = |session: &Value, key: &str| non_empty_id(session.get(key).and_then(Value::as_str));
    let cli_ids: HashMap<String, String> = sessions
        .iter()
        .filter_map(|session| Some((text(session, "sessionId")?, text(session, "cliSessionId")?)))
        .collect();
    let facts = sessions
        .iter()
        .filter_map(|session| {
            let cli_id = text(session, "cliSessionId")?;
            Some((cli_id, facts(session, &cli_ids)))
        })
        .collect();
    Reading { facts, unread }
}

fn facts(session: &Value, cli_ids: &HashMap<String, String>) -> SessionLifecycle {
    let archived = session.get("isArchived").and_then(Value::as_bool);
    SessionLifecycle {
        archived,
        archived_at_ms: session
            .get("archiveSetAtMs")
            .and_then(Value::as_i64)
            .filter(|at| *at > 0 && archived == Some(true)),
        parent_session_id: session
            .pointer("/spawnedFrom/sessionId")
            .and_then(Value::as_str)
            .and_then(|app_id| cli_ids.get(app_id).cloned()),
        reasoning_effort: non_empty_id(session.get("effort").and_then(Value::as_str)),
        ..Default::default()
    }
}
