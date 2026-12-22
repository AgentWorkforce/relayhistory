//! Whether the app's replica still holds everything stored for a session.
//!
//! The app keeps a bounded tail, so a replica hydration accepts can lack
//! entries earlier captures stored. Those exist nowhere else locally.
use super::*;
use std::collections::HashSet;

/// Whether hydrating from `replica` writes back every event and marker stored
/// for `session_id`. The adapter's own writer answers, on `scratch`, an empty
/// store whose transaction is rolled back, so the row ids are never derived a
/// second way. A row counts only when it is written to the same session: entry
/// ids repeat across sessions. A replica the writer refuses restores nothing; a store that
/// fails, or a cancelled run, is an error. Window markers are left out: they
/// describe a capture, not an entry, and the next capture records its own.
pub(crate) fn restores(
    conn: &Connection,
    scratch: &Connection,
    session_id: &str,
    replica: &AcquiredSession,
    path: &Path,
) -> Result<bool> {
    let tx = crate::store::immediate_transaction(scratch)?;
    if let Err(error) = normalize::write(&tx, &replica.payload, path) {
        // Dropping rolls back without hiding `error` behind a failed rollback.
        drop(tx);
        let refused = !error.chain().any(|cause| {
            cause.is::<rusqlite::Error>() || cause.is::<crate::ingest::CaptureCancelled>()
        });
        return if refused { Ok(false) } else { Err(error) };
    }
    let written = ids(&tx, &stored_ids("source=?1"), &[ID])?;
    tx.rollback()?;
    let held = ids(conn, &stored_ids(ONE_SESSION), &[ID, session_id])?;
    Ok(held.is_subset(&written))
}

/// Both tables have an index that seeks by these columns.
const ONE_SESSION: &str = "source=?1 AND session_id=?2";

/// The ids of the stored events and entry markers in `scope`, each with its
/// table and session.
fn stored_ids(scope: &str) -> String {
    format!(
        "SELECT 0, session_id, event_uid FROM session_events WHERE {scope} \
         UNION ALL \
         SELECT 1, session_id, marker_uid FROM session_markers WHERE {scope} \
           AND kind NOT IN ('truncated_tail','lost_tail')"
    )
}

type RowId = (bool, String, String);

fn ids(conn: &Connection, sql: &str, scope: &[&str]) -> Result<HashSet<RowId>> {
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement.query_map(rusqlite::params_from_iter(scope), |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::init_db(&conn).unwrap();
        conn
    }

    fn replica(bot: &str, entry: &str) -> AcquiredSession {
        let payload = serde_json::json!({"session_id":bot,"roster":null,"replica":{
            "schemaVersion":1,"value":{"entries":[{"kind":"message","id":entry,
            "role":"user","content":"Hello.","timestampMs":1_798_711_200_000_i64}]}}});
        AcquiredSession::new(payload, 0, 1, vec!["bot.blob".into()])
    }

    fn events(conn: &Connection) -> i64 {
        conn.query_row("SELECT count(*) FROM session_events", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn one_bots_check_leaves_nothing_for_the_next() {
        let (live, scratch) = (store(), store());
        let path = Path::new("bot.blob");
        // Entry ids repeat across bots, so a leftover row would vouch for one.
        normalize::write(&live, &replica("a", "tbs0").payload, path).unwrap();
        normalize::write(&live, &replica("b", "tbs0").payload, path).unwrap();
        let check = |bot: &str, entry: &str| {
            let restored = restores(&live, &scratch, bot, &replica(bot, entry), path).unwrap();
            assert_eq!(events(&scratch), 0);
            restored
        };
        assert!(check("a", "tbs0"));
        assert!(!check("b", "later"));
        assert!(check("b", "tbs0"));
        assert_eq!(events(&live), 2);
    }

    #[test]
    fn a_row_written_to_another_session_does_not_vouch() {
        let (live, scratch) = (store(), store());
        let path = Path::new("bot.blob");
        normalize::write(&live, &replica("a", "tbs0").payload, path).unwrap();
        // The same entry id, which this replica writes to "b".
        let other = replica("b", "tbs0");
        assert!(!restores(&live, &scratch, "a", &other, path).unwrap());
    }

    #[test]
    fn a_failing_scratch_store_is_an_error_not_a_skip() {
        let (live, scratch) = (store(), store());
        let (path, held) = (Path::new("bot.blob"), replica("a", "tbs0"));
        normalize::write(&live, &held.payload, path).unwrap();
        scratch
            .execute_batch(
                "CREATE TEMP TRIGGER fail BEFORE INSERT ON main.session_events \
                 BEGIN SELECT RAISE(ABORT, 'injected'); END",
            )
            .unwrap();
        let error = restores(&live, &scratch, "a", &held, path).unwrap_err();
        assert!(format!("{error:#}").contains("injected"), "{error:#}");
        assert!(scratch.is_autocommit(), "the failed write was rolled back");
        assert_eq!(events(&live), 1);
    }

    #[test]
    fn the_live_store_is_searched_by_session() {
        let live = store();
        let sql = format!("EXPLAIN QUERY PLAN {}", stored_ids(ONE_SESSION));
        let plan: Vec<String> = live
            .prepare(&sql)
            .unwrap()
            .query_map([ID, "a"], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for table in ["session_events", "session_markers"] {
            assert!(
                plan.iter()
                    .any(|step| step.starts_with(&format!("SEARCH {table} "))
                        && step.contains("source=? AND session_id=?")),
                "{table}: {plan:?}"
            );
        }
    }
}
