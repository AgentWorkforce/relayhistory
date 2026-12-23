//! `<root>/<account>/bayside.sqlite`: Aside's append-only event store. One
//! row per session in `bayside_sessions`; `bayside_events` holds the ordered
//! `(session, seq)` events whose `message`/`input` bodies carry pi-ai
//! messages. A session whose latest event is `delete` is a tombstone.
use super::*;
use crate::discover::WatchEntries;
use crate::ingest::check_capture_cancelled;
pub(super) use crate::providers::sqlite::in_scope;
use crate::providers::sqlite::{self, hex};
use anyhow::{ensure, Context};
use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};
const DATABASE: &str = "bayside.sqlite";
const MAX_ACCOUNTS: usize = 64;
const MAX_SESSIONS: usize = 100_000;
const MAX_EVENTS: usize = 1_000_000;

fn account_name(dir: &Path) -> Option<&str> {
    dir.file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty() && n.len() <= 9 && n.bytes().all(|b| b.is_ascii_digit()))
}

/// The configured root containing `<root>/<account>/bayside.sqlite`, if any.
fn location<'a>(roots: &'a ProviderRoots, path: &Path) -> Option<&'a Path> {
    let account = path.parent()?;
    account_name(account)?;
    if path.file_name()? != DATABASE {
        return None;
    }
    let root = account.parent()?;
    roots
        .for_provider(ID)
        .iter()
        .map(PathBuf::as_path)
        .find(|configured| *configured == root)
}

pub(super) fn namespace(roots: &ProviderRoots, path: &Path) -> Result<String> {
    let account = path
        .parent()
        .and_then(account_name)
        .with_context(|| format!("ASIDE_INVALID_PATH: {} has no account", path.display()))?;
    let root = location(roots, path).with_context(|| {
        format!(
            "ASIDE_INVALID_PATH: {} is outside the roots",
            path.display()
        )
    })?;
    if roots.default_for_provider(ID) == Some(root) {
        return Ok(format!("default:{account}"));
    }
    Ok(format!(
        "root:{:x}:{account}",
        Sha256::digest(root.as_os_str().as_encoded_bytes())
    ))
}

pub(super) fn identity(namespace: &str, native: &str) -> String {
    format!("{namespace}:{}", hex(native.as_bytes()))
}

fn native_id(id: &str) -> Result<String> {
    sqlite::native_id(id, "Aside")
}

pub(super) fn databases(roots: &ProviderRoots) -> Result<Vec<PathBuf>> {
    roots.ensure_provider_roots(ID)?;
    let context = AcquisitionContext::new(ID, roots);
    let mut paths = vec![];
    for root in roots.for_provider(ID) {
        check_capture_cancelled()?;
        match std::fs::metadata(root) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
            Ok(metadata) => {
                context.validate(root)?;
                ensure!(metadata.is_dir(), "Aside account root is not a directory");
            }
        }
        let mut accounts = 0;
        for entry in std::fs::read_dir(root)? {
            let entry = entry?;
            if account_name(&entry.path()).is_none() || !entry.file_type()?.is_dir() {
                continue;
            }
            accounts += 1;
            ensure!(
                accounts <= MAX_ACCOUNTS,
                "Aside account discovery exceeds safety limit"
            );
            let db = entry.path().join(DATABASE);
            if db.try_exists()? {
                context.validate(&db)?;
                paths.push(db);
            }
        }
    }
    paths.sort();
    paths.dedup();
    Ok(paths)
}

/// Watch only each account's event store and its sidecars, never the
/// account's settings, credentials or vault.
pub(super) fn watch_roots(roots: &ProviderRoots) -> Vec<WatchRoot> {
    let mut dirs: Vec<PathBuf> = databases(roots)
        .unwrap_or_default()
        .iter()
        .filter_map(|p| p.parent().map(Path::to_path_buf))
        .collect();
    dirs.sort();
    dirs.dedup();
    dirs.into_iter()
        .map(|p| {
            WatchRoot::directory_of(
                p,
                WatchEntries::OpencodeStores {
                    primary: DATABASE.into(),
                    channels: false,
                },
            )
        })
        .collect()
}

fn read<T>(
    context: &AcquisitionContext<'_>,
    path: &Path,
    f: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    check_capture_cancelled()?;
    context.validate(path)?;
    ensure!(
        location(context.roots, path).is_some(),
        "Aside locator must be an account bayside.sqlite under a configured root"
    );
    sqlite::visit_sidecars(context, path, |_| {})?;
    sqlite_snapshot(context, path, |conn| {
        conn.prepare("SELECT session,tree,last_seq,open FROM bayside_sessions LIMIT 0")
            .and_then(|_| {
                conn.prepare("SELECT session,seq,epoch,at,kind,body FROM bayside_events LIMIT 0")
            })
            .context("ASIDE_UNSUPPORTED_SCHEMA: expected bayside_sessions and bayside_events")?;
        f(conn)
    })
}

/// One live session row before its events are read.
struct Row {
    id: String,
    native: String,
    tree: String,
    first: i64,
    latest: i64,
}

fn rows(
    conn: &Connection,
    roots: &ProviderRoots,
    path: &Path,
    limit: usize,
    native: Option<&str>,
) -> Result<Vec<Row>> {
    let namespace = namespace(roots, path)?;
    let mut stmt = conn.prepare(
        "SELECT s.session,s.tree,\
         (SELECT min(at) FROM bayside_events e WHERE e.session=s.session),\
         (SELECT max(at) FROM bayside_events e WHERE e.session=s.session) AS latest \
         FROM bayside_sessions s \
         WHERE (?1 IS NULL OR s.session=?1) \
         AND (SELECT kind FROM bayside_events e WHERE e.session=s.session ORDER BY seq DESC LIMIT 1) IS NOT 'delete' \
         AND EXISTS (SELECT 1 FROM bayside_events e WHERE e.session=s.session AND e.kind IN ('message','input')) \
         ORDER BY latest DESC,s.session LIMIT ?2",
    )?;
    let mapped = stmt.query_map(rusqlite::params![native, limit as i64], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<i64>>(2)?,
            r.get::<_, Option<i64>>(3)?,
        ))
    })?;
    let mut result = vec![];
    for row in mapped {
        check_capture_cancelled()?;
        let (native, tree, first, latest) = row?;
        ensure!(
            !native.trim().is_empty() && !native.chars().any(char::is_control),
            "ASIDE_INVALID_RECORD: session identity"
        );
        let first = first.context("ASIDE_INVALID_RECORD: session has no events")?;
        result.push(Row {
            id: identity(&namespace, &native),
            native,
            tree,
            first,
            latest: latest.unwrap_or(first).max(first),
        });
    }
    Ok(result)
}

fn rfc3339(ms: i64) -> Result<String> {
    Ok(chrono::DateTime::from_timestamp_millis(ms)
        .context("ASIDE_INVALID_RECORD: event time")?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn object_string(value: &Value, field: &str) -> Option<String> {
    value[field]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// The latest `aside.session` metadata event: title, cwd, model, trigger.
fn metadata(events: &[(i64, i64, String, Value)]) -> Value {
    events
        .iter()
        .rev()
        .find(|(_, _, kind, body)| kind == "custom" && body["type"] == "aside.session")
        .map(|(_, _, _, body)| body["data"].clone())
        .filter(Value::is_object)
        .unwrap_or(Value::Null)
}

/// A marker kind that can never collide with a Pi v3 envelope type
/// (`message`, `session`): native `aside.*` custom types are kept, anything
/// else is namespaced under `aside.`.
pub(super) fn marker_type(kind: &str, body: &Value) -> String {
    let token = |t: &&str| {
        !t.is_empty()
            && t.len() <= 64
            && t.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    };
    if kind == "custom" {
        return match body["type"].as_str().filter(token) {
            Some(native) if native.starts_with("aside.") => native.to_owned(),
            _ => "aside.custom".to_owned(),
        };
    }
    match Some(kind).filter(token) {
        Some(kind) => format!("aside.{kind}"),
        None => "aside.event".to_owned(),
    }
}

/// Project native events onto the Pi v3 envelope the shared writer reads:
/// a header, then one entry per event keyed by its native sequence.
fn payload(row: &Row, namespace: &str, conn: &Connection) -> Result<Value> {
    let mut stmt = conn.prepare(
        "SELECT seq,at,kind,body FROM bayside_events WHERE session=?1 ORDER BY seq LIMIT ?2",
    )?;
    let mut events = vec![];
    for event in stmt.query_map(
        rusqlite::params![row.native, (MAX_EVENTS + 1) as i64],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        },
    )? {
        check_capture_cancelled()?;
        let (seq, at, kind, body) = event?;
        let body: Value =
            serde_json::from_str(&body).context("ASIDE_INVALID_RECORD: malformed event body")?;
        ensure!(body.is_object(), "ASIDE_INVALID_RECORD: event body");
        events.push((seq, at, kind, body));
    }
    ensure!(
        events.len() <= MAX_EVENTS,
        "Aside event capture exceeds safety limit"
    );
    let meta = metadata(&events);
    let created = meta["createdAt"].as_i64().unwrap_or(row.first);
    let mut header = serde_json::json!({
        "type": "session",
        "id": row.id,
        "timestamp": rfc3339(created.min(row.first))?,
        "aside": {
            "native_session_id": row.native,
            "namespace": namespace,
            "tree": row.tree,
            "title": object_string(&meta, "title"),
            "model": object_string(&meta, "model"),
            "trigger": object_string(&meta, "trigger"),
            "status": object_string(&meta, "status"),
            "project_id": object_string(&meta, "projectId"),
        },
    });
    if let Some(cwd) = object_string(&meta, "cwd") {
        header["cwd"] = Value::String(cwd);
    }
    let mut entries = vec![header];
    for (seq, at, kind, body) in events {
        let id = format!("e{seq}");
        let timestamp = rfc3339(at)?;
        let entry = match kind.as_str() {
            "message" | "input" => {
                let message = &body["message"];
                ensure!(
                    message.is_object() && message["role"].is_string(),
                    "ASIDE_INVALID_RECORD: {kind} event {seq} has no message"
                );
                serde_json::json!({
                    "type": "message",
                    "id": id,
                    "parentId": null,
                    "timestamp": timestamp,
                    "turnId": body["turnId"],
                    "message": message,
                })
            }
            _ => serde_json::json!({
                "type": marker_type(&kind, &body),
                "id": id,
                "parentId": null,
                "timestamp": timestamp,
                "body": body,
            }),
        };
        entries.push(entry);
    }
    let records = entries.len() - 1;
    Ok(serde_json::json!({"entries": entries, "tail": [], "records": records}))
}

pub(super) fn enumerate(roots: &ProviderRoots, limit: Option<usize>) -> Result<Vec<Candidate>> {
    let context = AcquisitionContext::new(ID, roots);
    let cap = limit.unwrap_or(MAX_SESSIONS).min(MAX_SESSIONS);
    let mut candidates = vec![];
    let mut failure = None;
    let mut readable = 0;
    for path in databases(roots)? {
        check_capture_cancelled()?;
        // One unreadable account (newer schema, lock, corruption) must not
        // hide the others; it fails discovery only when none is readable.
        let read_rows = sqlite::stamp(&context, &path).and_then(|stamp| {
            read(&context, &path, |c| rows(c, roots, &path, cap + 1, None)).map(|r| (stamp, r))
        });
        let (stamp, found) = match read_rows {
            Ok(found) => found,
            Err(error) => {
                check_capture_cancelled()?;
                eprintln!("Aside {}: {error:#}", path.display());
                failure.get_or_insert(error);
                continue;
            }
        };
        readable += 1;
        for row in found {
            candidates.push(Candidate {
                source: ID,
                locator: path.to_string_lossy().into_owned(),
                session_id: Some(row.id),
                recency_hint_ms: Some(row.latest),
                stamp: stamp.clone(),
            });
        }
    }
    if let (0, Some(error)) = (readable, failure) {
        return Err(error);
    }
    ensure!(
        candidates.len() <= MAX_SESSIONS,
        "Aside discovery exceeds safety limit"
    );
    candidates.sort_by(|a, b| {
        b.recency_hint_ms
            .cmp(&a.recency_hint_ms)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    candidates.truncate(cap);
    Ok(candidates)
}

/// Shallow reads never copy whole event bodies: SQLite extracts at most
/// `SHALLOW_TEXT` characters of the first user text.
const SHALLOW_TEXT: i64 = 4096;
fn first_prompt(conn: &Connection, native: &str) -> Result<Option<String>> {
    let mut stmt = conn.prepare(
        "SELECT substr(CASE json_type(body,'$.message.content') \
           WHEN 'text' THEN json_extract(body,'$.message.content') \
           ELSE (SELECT group_concat(json_extract(b.value,'$.text'),char(10)) \
                 FROM json_each(body,'$.message.content') b \
                 WHERE json_extract(b.value,'$.type')='text') END,1,?2) \
         FROM bayside_events WHERE session=?1 AND kind IN ('input','message') \
         AND json_extract(body,'$.message.role')='user' ORDER BY seq LIMIT 64",
    )?;
    for text in stmt.query_map(rusqlite::params![native, SHALLOW_TEXT], |r| {
        r.get::<_, Option<String>>(0)
    })? {
        if let Some(text) = text?.filter(|t| !t.is_empty()) {
            return Ok(Some(text));
        }
    }
    Ok(None)
}

pub(super) fn shallow(scan: &ScanEnv<'_>, c: &Candidate) -> Result<Option<ShallowSession>> {
    let context = AcquisitionContext::new(ID, scan.provider_roots);
    let path = Path::new(&c.locator);
    let Some(id) = c.session_id.as_deref() else {
        return Ok(None);
    };
    scan.note_open();
    scan.note_query();
    read(&context, path, |conn| {
        let native = native_id(id)?;
        let Some(row) = rows(conn, scan.provider_roots, path, 1, Some(&native))?
            .into_iter()
            .find(|row| row.id == id)
        else {
            return Ok(None);
        };
        scan.note_records(1);
        scan.note_query();
        let field = |r: &rusqlite::Row<'_>, i| r.get::<_, Option<String>>(i);
        let (title, cwd, model) = conn
            .query_row(
                "SELECT substr(json_extract(body,'$.data.title'),1,?2),substr(json_extract(body,'$.data.cwd'),1,?2),substr(json_extract(body,'$.data.model'),1,?2) FROM bayside_events WHERE session=?1 AND kind='custom' AND json_extract(body,'$.type')='aside.session' ORDER BY seq DESC LIMIT 1",
                rusqlite::params![row.native, SHALLOW_TEXT],
                |r| Ok((field(r, 0)?, field(r, 1)?, field(r, 2)?)),
            )
            .optional()?
            .unwrap_or_default();
        let meta = serde_json::json!({"title": title, "cwd": cwd, "model": model});
        scan.note_query();
        Ok(Some(ShallowSession {
            source: ID.into(),
            session_id: row.id,
            title: object_string(&meta, "title"),
            cwd: object_string(&meta, "cwd"),
            models: object_string(&meta, "model").into_iter().collect(),
            first_prompt: first_prompt(conn, &row.native)?,
            first_activity_ms: Some(row.first),
            last_activity_ms: Some(row.latest),
            raw_path: Some(c.locator.clone()),
            source_stamp: Some(c.stamp.clone()),
            discovery_state: "shallow".into(),
            ..Default::default()
        }))
    })
}

/// What one coherent snapshot of a database says about its sessions.
pub(super) struct Scanned {
    /// Every live session, including ones whose body failed to decode.
    pub live: Vec<String>,
    /// Sessions the snapshot holds as tombstones or message-less streams:
    /// positive proof they are not tasks, whenever they were admitted.
    pub dead: Vec<String>,
}

fn dead(conn: &Connection, roots: &ProviderRoots, path: &Path) -> Result<Vec<String>> {
    let namespace = namespace(roots, path)?;
    let mut stmt = conn.prepare(
        "SELECT s.session FROM bayside_sessions s \
         WHERE (SELECT kind FROM bayside_events e WHERE e.session=s.session ORDER BY seq DESC LIMIT 1) IS 'delete' \
         OR NOT EXISTS (SELECT 1 FROM bayside_events e WHERE e.session=s.session AND e.kind IN ('message','input')) \
         LIMIT ?1",
    )?;
    let ids = stmt
        .query_map([(MAX_SESSIONS + 1) as i64], |r| r.get::<_, String>(0))?
        .map(|native| native.map(|native| identity(&namespace, &native)))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(
        ids.len() <= MAX_SESSIONS,
        "Aside tombstone scan exceeds safety limit"
    );
    Ok(ids)
}

/// Enumerate every live session before decoding any, on one snapshot. A
/// malformed session is a per-session result; `live` still lists it, so a
/// read failure is never deletion proof.
pub(super) fn scan(
    context: &AcquisitionContext<'_>,
    path: &Path,
    mut visit: impl FnMut(&str, Result<Value>) -> Result<()>,
) -> Result<Scanned> {
    read(context, path, |conn| {
        let namespace = namespace(context.roots, path)?;
        let rows = rows(conn, context.roots, path, MAX_SESSIONS + 1, None)?;
        ensure!(
            rows.len() <= MAX_SESSIONS,
            "Aside session capture exceeds safety limit"
        );
        let live = rows.iter().map(|row| row.id.clone()).collect();
        let dead = dead(conn, context.roots, path)?;
        for row in rows {
            check_capture_cancelled()?;
            visit(&row.id, payload(&row, &namespace, conn))?;
        }
        Ok(Scanned { live, dead })
    })
}

pub(super) fn capture(
    context: &AcquisitionContext<'_>,
    path: &Path,
    id: &str,
) -> Result<AcquiredSession> {
    let payload = read(context, path, |conn| {
        let namespace = namespace(context.roots, path)?;
        let row = rows(conn, context.roots, path, 1, Some(&native_id(id)?))?
            .into_iter()
            .find(|row| row.id == id)
            .ok_or_else(|| {
                anyhow::anyhow!("SESSION_SOURCE_MISMATCH: Aside session not live in this database")
            })?;
        payload(&row, &namespace, conn)
    })?;
    let records = payload["records"].as_i64().unwrap_or(0);
    let mut read_paths = vec![path.to_path_buf()];
    sqlite::visit_sidecars(context, path, |p| read_paths.push(p))?;
    Ok(AcquiredSession::new(payload, 0, records, read_paths))
}

pub(super) fn fingerprint_inputs(roots: &ProviderRoots) -> Result<Vec<Candidate>> {
    sqlite::fingerprint_inputs(ID, roots, databases(roots)?, namespace)
}

pub(super) fn confirmed_missing(roots: &ProviderRoots, path: &Path) -> Result<bool> {
    sqlite::confirmed_missing(ID, roots, path, |relative| {
        let mut parts = relative.components();
        matches!(
            (parts.next(), parts.next(), parts.next()),
            (Some(account), Some(file), None)
                if account_name(Path::new(account.as_os_str())).is_some()
                    && file.as_os_str() == DATABASE
        )
    })
}
