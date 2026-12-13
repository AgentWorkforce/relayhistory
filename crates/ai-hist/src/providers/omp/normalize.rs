use super::*;
pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    let entries = payload["entries"]
        .as_array()
        .context("OMP entries missing")?;
    let complete = payload["tail"].as_array().is_some_and(Vec::is_empty);
    WRITER.write(conn, entries, path, complete, refresh_metadata)
}

fn refresh_metadata(conn: &Connection, sid: &str, header: &Value, entries: &[Value]) -> Result<()> {
    let first_prompt = format::first_prompt(entries);
    conn.execute("UPDATE sessions SET title=?2,first_prompt=?3 WHERE source='omp' AND session_id=?1 AND (title IS NOT ?2 OR first_prompt IS NOT ?3)", rusqlite::params![sid,header["title"].as_str(),first_prompt])?;
    // The title slot's `source`: `user` for a rename, `auto` for a generated
    // name. Any other value is left unknown.
    let lifecycle = crate::SessionLifecycle {
        renamed: match header["titleSource"].as_str() {
            Some("user") => Some(true),
            Some("auto") => Some(false),
            _ => None,
        },
        ..Default::default()
    };
    crate::session_lifecycle::set_session_lifecycle(conn, ID, sid, &lifecycle)?;
    Ok(())
}
