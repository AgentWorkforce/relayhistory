//! Whole-store SQLite fallback loader for OpenCode v1/v2 schemas.

use super::*;

type V1MessageRow = (String, String, String, Option<i64>);
type V1PartRow = (String, String, String);
type V1MessagesBySession = BTreeMap<String, Vec<OpencodeMessage>>;
type V1SessionOfMessage = BTreeMap<String, String>;
type V1PartsBySession = BTreeMap<String, BTreeMap<String, Vec<OpencodePart>>>;

/// Read the whole store in one pass per table and group it in memory.
///
/// The fallback for a store whose provider indexes are missing. It trades
/// memory for scans, which is the right way round here: the alternative this
/// replaced copied the entire database to a temporary file first, so holding
/// the rows costs no more than that did and reads each one exactly once.
pub(crate) fn load_all_from_sqlite(src: &Connection) -> Result<OpencodeStoreLoad> {
    super::super::check_capture_cancelled()?;
    let load = OpencodeStoreLoad::default();
    // Sessions whose rows this pass could not map. Dropped from the output at
    // the end rather than as they are found, because a message can fail after
    // some of its session's rows have already been collected, and a session
    // read in part is not a session read.
    let mut failed: BTreeMap<String, String> = BTreeMap::new();
    let layout = v2::Layout::detect(src)?;
    let Some(sql) = layout.v1_sessions_sql(src)? else {
        return v2::load_all(src, layout, load);
    };

    let infos = load_v1_sessions(src, &sql, &mut failed)?;
    let (mut messages_by_session, session_of_message) =
        load_v1_messages(src, &layout, &infos, &mut failed)?;
    let mut parts_by_session = load_v1_parts(src, &session_of_message, &mut failed)?;
    let load = assemble_v1_load(
        infos,
        &mut messages_by_session,
        &mut parts_by_session,
        failed,
    )?;
    v2::load_all(src, layout, load)
}

fn load_v1_sessions(
    src: &Connection,
    sql: &str,
    failed: &mut BTreeMap<String, String>,
) -> Result<BTreeMap<String, OpencodeSessionInfo>> {
    // Mapped one row at a time. A value the mapping cannot take is one
    // session's problem; failing to *step* the statement is the store's, and
    // that still propagates.
    let mut infos = BTreeMap::new();
    let mut stmt = src.prepare(sql)?;
    let rows = stmt.query_map([], |row| {
        let id = row.get::<_, String>(0);
        let mapped = OpencodeSessionInfo::from_row(row);
        Ok((id, mapped))
    })?;
    for row in rows {
        super::super::check_capture_cancelled()?;
        let (id, mapped) = row?;
        match mapped {
            Ok(info) => {
                infos.insert(info.id.clone(), info);
            }
            Err(error) => {
                let id = id.unwrap_or_else(|_| "<unnamed session row>".into());
                failed.insert(id, error.to_string());
            }
        }
    }
    Ok(infos)
}

fn load_v1_messages(
    src: &Connection,
    layout: &v2::Layout,
    infos: &BTreeMap<String, OpencodeSessionInfo>,
    failed: &mut BTreeMap<String, String>,
) -> Result<(V1MessagesBySession, V1SessionOfMessage)> {
    // One scan of `message`, grouped by session, remembering which session
    // each message belongs to so the parts can be placed without a second
    // lookup per row.
    let message_columns = table_columns(src, "message")?;
    let mut messages_by_session: V1MessagesBySession = BTreeMap::new();
    let mut session_of_message: V1SessionOfMessage = BTreeMap::new();
    if !has_columns(&message_columns, &["id", "data", "session_id"]) {
        return Ok((messages_by_session, session_of_message));
    }
    let fallback = optional_column(&message_columns, "time_created");
    let sql = layout.v1_messages_sql(fallback);
    let rows = read_v1_message_rows(src, &sql, failed)?;
    for (id, session_id, data, fallback_ts) in rows {
        super::super::check_capture_cancelled()?;
        if !infos.contains_key(&session_id) {
            continue;
        }
        let Ok(Value::Object(object)) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        if let Some(message) = parse_message(&id, &object, fallback_ts) {
            session_of_message.insert(message.id.clone(), session_id.clone());
            messages_by_session
                .entry(session_id)
                .or_default()
                .push(message);
        }
    }
    Ok((messages_by_session, session_of_message))
}

fn read_v1_message_rows(
    src: &Connection,
    sql: &str,
    failed: &mut BTreeMap<String, String>,
) -> Result<Vec<V1MessageRow>> {
    let mut stmt = src.prepare(sql)?;
    let mapped = stmt.query_map([], |row| {
        // `session_id` first and on its own, because a row that fails is
        // only attributable to one session if it can still say which.
        let session_id = row.get::<_, String>(1);
        let rest = (|| -> rusqlite::Result<(String, String, Option<i64>)> {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<i64>>(3)?,
            ))
        })();
        Ok((session_id, rest))
    })?;
    let mut rows = Vec::new();
    for row in mapped {
        super::super::check_capture_cancelled()?;
        let (session_id, rest) = row?;
        match (session_id, rest) {
            (Ok(session_id), Ok((id, data, fallback_ts))) => {
                rows.push((id, session_id, data, fallback_ts));
            }
            (Ok(session_id), Err(error)) => {
                failed
                    .entry(session_id)
                    .or_insert_with(|| error.to_string());
            }
            // A row that cannot even name its session could belong to any
            // of them, so there is no session to exclude and no honest way
            // to call the rest of this pass complete.
            (Err(error), _) => return Err(error).context("reading an OpenCode `message` row"),
        }
    }
    Ok(rows)
}

fn load_v1_parts(
    src: &Connection,
    session_of_message: &V1SessionOfMessage,
    failed: &mut BTreeMap<String, String>,
) -> Result<V1PartsBySession> {
    // One scan of `part`, placed by the message map above.
    let part_columns = table_columns(src, "part")?;
    let mut parts_by_session: V1PartsBySession = BTreeMap::new();
    if !has_columns(&part_columns, &["id", "data", "message_id"]) {
        return Ok(parts_by_session);
    }
    let rows = read_v1_part_rows(src, session_of_message, failed)?;
    for (id, message_id, data) in rows {
        super::super::check_capture_cancelled()?;
        let Some(session_id) = session_of_message.get(&message_id) else {
            continue;
        };
        let Ok(Value::Object(object)) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        let kind = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        parts_by_session
            .entry(session_id.clone())
            .or_default()
            .entry(message_id)
            .or_default()
            .push(OpencodePart {
                id,
                kind,
                raw: object,
            });
    }
    Ok(parts_by_session)
}

fn read_v1_part_rows(
    src: &Connection,
    session_of_message: &V1SessionOfMessage,
    failed: &mut BTreeMap<String, String>,
) -> Result<Vec<V1PartRow>> {
    let mut stmt = src.prepare("SELECT id, message_id, data FROM part WHERE json_valid(data)")?;
    let mapped = stmt.query_map([], |row| {
        let message_id = row.get::<_, String>(1);
        let rest = (|| -> rusqlite::Result<(String, String)> {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(2)?))
        })();
        Ok((message_id, rest))
    })?;
    let mut rows = Vec::new();
    for row in mapped {
        super::super::check_capture_cancelled()?;
        let (message_id, rest) = row?;
        match (message_id, rest) {
            (Ok(message_id), Ok((id, data))) => rows.push((id, message_id, data)),
            (Ok(message_id), Err(error)) => {
                if let Some(session_id) = session_of_message.get(&message_id) {
                    failed
                        .entry(session_id.clone())
                        .or_insert_with(|| error.to_string());
                }
            }
            (Err(error), _) => return Err(error).context("reading an OpenCode `part` row"),
        }
    }
    Ok(rows)
}

fn assemble_v1_load(
    infos: BTreeMap<String, OpencodeSessionInfo>,
    messages_by_session: &mut V1MessagesBySession,
    parts_by_session: &mut V1PartsBySession,
    failed: BTreeMap<String, String>,
) -> Result<OpencodeStoreLoad> {
    let mut load = OpencodeStoreLoad::default();
    load.sessions.reserve(infos.len());
    for (id, info) in infos {
        super::super::check_capture_cancelled()?;
        if failed.contains_key(&id) {
            continue;
        }
        load.sessions.push(finish(
            info,
            messages_by_session.remove(&id).unwrap_or_default(),
            parts_by_session.remove(&id).unwrap_or_default(),
        ));
    }
    load.failures = failed
        .into_iter()
        .map(|(session_id, error)| OpencodeSessionFailure { session_id, error })
        .collect();
    Ok(load)
}
