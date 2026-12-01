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
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, OnceLock};

/// Where the desktop app keeps its data under `home` on each platform.
pub(crate) fn app_dir(home: &Path) -> PathBuf {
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
    // The directory leads the stamp so it exists for an empty store.
    let Some(mut stamp) = files_stamp(std::slice::from_ref(&root)) else {
        return Ok(Plan::none());
    };
    let files = stamped_session_files(home);
    for (_, file) in &files {
        stamp.push_str(file);
    }
    Ok(Plan {
        stamp: Some(stamp),
        read: Box::new(move || Ok(read(&root, &files))),
    })
}

fn stamped_session_files(home: &Path) -> Vec<(PathBuf, String)> {
    session_files(home)
        .into_iter()
        .map(|path| {
            let file = files_stamp(std::slice::from_ref(&path)).unwrap_or_else(|| "-;".into());
            (path, file)
        })
        .collect()
}

/// Native CLI session IDs of forks the Claude desktop app created.
pub(crate) fn fork_ids(home: &Path) -> HashSet<String> {
    let (sessions, _) = read_sessions(&sessions_dir(home), &stamped_session_files(home));
    sessions
        .into_iter()
        .filter(|session| session.is_fork)
        .filter_map(|session| session.cli_session_id)
        .collect()
}

fn sessions_dir(home: &Path) -> PathBuf {
    app_dir(home).join("claude-code-sessions")
}

/// Every session file the app keeps under `home`, in a stable order.
pub(crate) fn session_files(home: &Path) -> Vec<PathBuf> {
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

/// What one session file says, kept from the sweep that last read it.
#[derive(Clone)]
struct AppSession {
    session_id: Option<String>,
    cli_session_id: Option<String>,
    is_fork: bool,
    archived: Option<bool>,
    archive_set_at_ms: Option<i64>,
    spawned_from: Option<String>,
    effort: Option<String>,
}

impl AppSession {
    fn parse(bytes: &[u8]) -> Option<Self> {
        let session: Value = serde_json::from_slice(bytes).ok()?;
        let text = |key: &str| non_empty_id(session.get(key).and_then(Value::as_str));
        Some(Self {
            session_id: text("sessionId"),
            cli_session_id: text("cliSessionId"),
            is_fork: text("forkedFromSessionId").is_some(),
            archived: session.get("isArchived").and_then(Value::as_bool),
            archive_set_at_ms: session.get("archiveSetAtMs").and_then(Value::as_i64),
            spawned_from: non_empty_id(
                session
                    .pointer("/spawnedFrom/sessionId")
                    .and_then(Value::as_str),
            ),
            effort: text("effort"),
        })
    }
}

/// Each session file as last read, by path, with the stamp it was read at.
/// `None` is a file that is not JSON.
///
/// The app rewrites one session's file while that session runs, and the
/// facts of all of them are applied together, because a session's parent is
/// resolved through another's file. Without this every such write would read
/// and parse every file the app has ever kept; with it a watching process
/// reads the one that moved. A process that has just started reads them all
/// once.
type Parsed = HashMap<PathBuf, (String, Option<AppSession>)>;

fn parsed() -> MutexGuard<'static, Parsed> {
    static PARSED: OnceLock<Mutex<Parsed>> = OnceLock::new();
    PARSED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Every file's facts. A file that has gone since it was listed has none; a
/// file that is not JSON has none either, and will not until it is rewritten
/// and its stamp moves. One that is there and cannot be read is counted
/// unread, so the facts of the others land and this one is tried again.
fn read_sessions(root: &Path, files: &[(PathBuf, String)]) -> (Vec<AppSession>, usize) {
    let mut unread = 0;
    let mut parsed = parsed();
    // Files the app has removed, under this store only.
    let listed: HashSet<&Path> = files.iter().map(|(path, _)| path.as_path()).collect();
    parsed.retain(|path, _| !path.starts_with(root) || listed.contains(path.as_path()));
    let mut sessions = Vec::with_capacity(files.len());
    for (path, stamp) in files {
        if let Some((read_at, session)) = parsed.get(path) {
            if read_at == stamp {
                sessions.extend(session.clone());
                continue;
            }
        }
        match read_if_present(path) {
            Ok(bytes) => {
                let session = bytes.as_deref().and_then(AppSession::parse);
                parsed.insert(path.clone(), (stamp.clone(), session.clone()));
                sessions.extend(session);
            }
            Err(_) => {
                parsed.remove(path);
                unread += 1;
            }
        }
    }
    (sessions, unread)
}

fn read(root: &Path, files: &[(PathBuf, String)]) -> Reading {
    let (sessions, unread) = read_sessions(root, files);
    let cli_ids: HashMap<&str, &str> = sessions
        .iter()
        .filter_map(|session| {
            Some((
                session.session_id.as_deref()?,
                session.cli_session_id.as_deref()?,
            ))
        })
        .collect();
    let facts = sessions
        .iter()
        .filter_map(|session| Some((session.cli_session_id.clone()?, facts(session, &cli_ids))))
        .collect();
    Reading { facts, unread }
}

fn facts(session: &AppSession, cli_ids: &HashMap<&str, &str>) -> SessionLifecycle {
    SessionLifecycle {
        archived: session.archived,
        archived_at_ms: session
            .archive_set_at_ms
            .filter(|at| *at > 0 && session.archived == Some(true)),
        parent_session_id: session
            .spawned_from
            .as_deref()
            .and_then(|app_id| cli_ids.get(app_id).map(|id| id.to_string())),
        reasoning_effort: session.effort.clone(),
        ..Default::default()
    }
}
