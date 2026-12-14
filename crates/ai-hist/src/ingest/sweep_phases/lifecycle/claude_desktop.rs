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

use super::{files_stamp, Plan, Reading};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::io::{self, Read};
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
    let (paths, mut unread) = session_files(home);
    // The directory leads the stamp so it exists for an empty store.
    let mut stamp = match files_stamp(std::slice::from_ref(&root)) {
        Some(stamp) => stamp,
        None if unread == 0 && paths.is_empty() => return Ok(Plan::none()),
        None => {
            unread += 1;
            String::new()
        }
    };
    // Even a partial listing identical to an older complete one must run.
    if unread > 0 {
        stamp.push_str("incomplete;");
    }
    let files = stamp_paths(paths);
    for (_, file) in &files {
        stamp.push_str(file);
    }
    Ok(Plan {
        stamp: Some(stamp),
        read: Box::new(move || {
            let mut reading = read(&root, &files);
            reading.unread += unread;
            Ok(reading)
        }),
    })
}

fn stamp_paths(paths: Vec<PathBuf>) -> Vec<(PathBuf, String)> {
    paths
        .into_iter()
        .map(|path| {
            let file = files_stamp(std::slice::from_ref(&path)).unwrap_or_else(|| "-;".into());
            (path, file)
        })
        .collect()
}

pub(crate) fn stamped_session_files(home: &Path) -> Vec<(PathBuf, String)> {
    stamp_paths(session_files(home).0)
}

/// Whether the native record for this CLI session identifies a desktop fork.
/// Other sessions generally name their CLI id in the opening metadata.
pub(crate) fn is_fork(home: &Path, id: &str, files: Option<&[(PathBuf, String)]>) -> (bool, usize) {
    let fallback;
    let files = match files {
        Some(files) => files,
        None => {
            fallback = stamped_session_files(home);
            &fallback
        }
    };
    let (sessions, unread) = read_sessions(&sessions_dir(home), files, Some(id));
    (
        sessions
            .iter()
            .any(|s| s.is_fork && s.cli_session_id.as_deref() == Some(id)),
        unread,
    )
}

#[cfg(test)]
pub(crate) fn fully_read(path: &Path) -> Option<bool> {
    parsed()
        .get(path)
        .map(|(_, entry)| matches!(entry, SessionFile::Full(_)))
}

fn sessions_dir(home: &Path) -> PathBuf {
    app_dir(home).join("claude-code-sessions")
}

/// Every session file the app keeps under `home`, in a stable order.
pub(crate) fn session_files(home: &Path) -> (Vec<PathBuf>, usize) {
    let mut files = Vec::new();
    let root = sessions_dir(home);
    // Absence of the optional app is normal. Once listed, a missing
    // subdirectory is a race and should cause a retry.
    let unread = match std::fs::read_dir(&root) {
        Ok(entries) => json_files_below(entries, 2, &mut files),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(_) => 1,
    };
    files.sort();
    (files, unread)
}

/// Keep readable siblings even when opening a directory or enumerating
/// one of its entries failed.
fn json_files_below(entries: std::fs::ReadDir, depth: usize, files: &mut Vec<PathBuf>) -> usize {
    let mut unread = 0;
    for entry in entries {
        let Ok(entry) = entry else {
            unread += 1;
            continue;
        };
        let path = entry.path();
        if depth == 0 {
            if path.extension().is_some_and(|ext| ext == "json") {
                files.push(path);
            }
            continue;
        }
        match path.metadata() {
            Ok(meta) if meta.is_dir() => match std::fs::read_dir(&path) {
                Ok(children) => unread += json_files_below(children, depth - 1, files),
                Err(_) => unread += 1,
            },
            Ok(_) => {}
            Err(_) => unread += 1,
        }
    }
    unread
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

/// A lookup for one fork can rule out another CLI session from its header.
/// A lifecycle sweep needs the full record. Both reuse entries by path and
/// file stamp, so a change to one session only invalidates that entry.
enum SessionFile {
    OtherCli(String),
    Full(Option<AppSession>),
}

type Parsed = HashMap<PathBuf, (String, SessionFile)>;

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
fn read_sessions(
    root: &Path,
    files: &[(PathBuf, String)],
    wanted: Option<&str>,
) -> (Vec<AppSession>, usize) {
    let mut unread = 0;
    let mut parsed = parsed();
    let listed: HashSet<&Path> = files.iter().map(|(path, _)| path.as_path()).collect();
    parsed.retain(|path, _| !path.starts_with(root) || listed.contains(path.as_path()));
    let mut sessions = Vec::new();
    for (path, stamp) in files {
        if let Some((_, entry)) = parsed.get(path).filter(|(at, _)| at == stamp) {
            match entry {
                SessionFile::Full(session) => {
                    sessions.extend(session.clone());
                    continue;
                }
                SessionFile::OtherCli(id) if wanted.is_some_and(|wanted| wanted != id) => continue,
                _ => {}
            }
        }
        match read_session_file(path, wanted) {
            Ok(entry) => {
                if let SessionFile::Full(session) = &entry {
                    sessions.extend(session.clone());
                }
                parsed.insert(path.clone(), (stamp.clone(), entry));
            }
            Err(_) => {
                parsed.remove(path);
                unread += 1;
            }
        }
    }
    (sessions, unread)
}

fn read_session_file(path: &Path, wanted: Option<&str>) -> io::Result<SessionFile> {
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(SessionFile::Full(None))
        }
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    if let Some(wanted) = wanted {
        (&mut file).take(4096).read_to_end(&mut bytes)?;
        if let Some(id) = cli_id_prefix(&bytes).filter(|id| id != wanted) {
            return Ok(SessionFile::OtherCli(id));
        }
    }
    file.read_to_end(&mut bytes)?;
    Ok(SessionFile::Full(AppSession::parse(&bytes)))
}

// Read top-level JSON fields from a bounded prefix. An unfamiliar layout,
// a partial value or a missing id falls back to the ordinary full parser.
fn cli_id_prefix(prefix: &[u8]) -> Option<String> {
    fn value<T: serde::de::DeserializeOwned>(bytes: &mut &[u8]) -> Option<T> {
        let mut stream = serde_json::Deserializer::from_slice(bytes).into_iter::<T>();
        let result = stream.next()?.ok()?;
        *bytes = &bytes[stream.byte_offset()..];
        Some(result)
    }
    let mut bytes = prefix.trim_ascii_start().strip_prefix(b"{")?;
    loop {
        let key: String = value(&mut bytes)?;
        bytes = bytes.trim_ascii_start().strip_prefix(b":")?;
        if key == "cliSessionId" {
            let raw: String = value(&mut bytes)?;
            return non_empty_id(Some(&raw));
        }
        value::<serde::de::IgnoredAny>(&mut bytes)?;
        bytes = bytes.trim_ascii_start().strip_prefix(b",")?;
    }
}

fn read(root: &Path, files: &[(PathBuf, String)]) -> Reading {
    let (sessions, unread) = read_sessions(root, files, None);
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
