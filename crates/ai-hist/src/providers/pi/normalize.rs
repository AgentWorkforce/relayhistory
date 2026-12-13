use super::*;
pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    let entries = payload["entries"]
        .as_array()
        .context("Pi entries missing")?;
    let complete = payload["tail"].as_array().is_some_and(Vec::is_empty);
    WRITER.write(conn, entries, path, complete, refresh_metadata)
}

fn refresh_metadata(
    conn: &Connection,
    sid: &str,
    _header: &Value,
    entries: &[Value],
) -> Result<()> {
    let title = entries
        .iter()
        .rev()
        .find(|e| e["type"] == "session_info")
        .and_then(|e| e["name"].as_str());
    crate::ingest::set_session_title(conn, ID, sid, title)?;
    let first_prompt = format::first_prompt(entries);
    conn.execute("UPDATE sessions SET first_prompt=?2 WHERE source='pi' AND session_id=?1 AND first_prompt IS NOT ?2", rusqlite::params![sid,first_prompt])?;
    Ok(())
}
