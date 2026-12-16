use super::*;

#[test]
fn failed_projection_replacement_keeps_evidence_digest_and_sweep_stamp() {
    let dir = tempfile::tempdir().unwrap();
    let codex = dir.path().join(".codex");
    install_fixture(&codex, "pruned-all-items");
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    let mut state = serde_json::Map::new();
    let repairs = crate::ingest::SweepRepairs::default();
    sync(&conn, &mut state, &codex, &repairs).unwrap();
    let stamps = state["codex_sqlite_v2"].clone();
    let digest = || -> String {
        conn.query_row(
            "SELECT json_extract(payload_json,'$.content_hash') FROM session_markers \
             WHERE session_id='sqlite-pruned-all-items' AND marker_uid='sqlite:thread'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let answer = || -> String {
        conn.query_row(
            "SELECT text FROM session_events WHERE session_id='sqlite-pruned-all-items' \
             AND event_uid='sqlite-sqlite-pruned-all-items-1'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let old_digest = digest();
    let old_answer = answer();
    Connection::open(codex.join("thread_history_1.sqlite")).unwrap().execute(
        "UPDATE thread_items SET item_json=?1 WHERE item_id='sqlite-sqlite-pruned-all-items-1'",
        [json!({"id":"sqlite-sqlite-pruned-all-items-1","type":"agentMessage","text":"Rewritten answer"}).to_string()],
    ).unwrap();
    Connection::open(codex.join("state_5.sqlite"))
        .unwrap()
        .execute(
            "UPDATE threads SET updated_at_ms=updated_at_ms+1 WHERE id='sqlite-pruned-all-items'",
            [],
        )
        .unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_projection BEFORE INSERT ON session_events \
         BEGIN SELECT RAISE(ABORT,'injected write failure'); END;",
    )
    .unwrap();

    let failed = sync(&conn, &mut state, &codex, &repairs).unwrap();
    assert!(failed.incomplete);
    assert_eq!(answer(), old_answer);
    assert_eq!(digest(), old_digest);
    assert_eq!(state["codex_sqlite_v2"], stamps);

    conn.execute_batch("DROP TRIGGER fail_projection").unwrap();
    sync(&conn, &mut state, &codex, &repairs).unwrap();
    assert_eq!(answer(), "Rewritten answer");
    assert_ne!(digest(), old_digest);
    assert_ne!(state["codex_sqlite_v2"], stamps);
}

#[test]
fn appending_items_keeps_prior_sqlite_rows_and_rewrites_replace_them() {
    let dir = tempfile::tempdir().unwrap();
    let codex = dir.path().join(".codex");
    install_fixture(&codex, "pruned-all-items");
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    let history = Connection::open(codex.join("thread_history_1.sqlite")).unwrap();
    let source_state = Connection::open(codex.join("state_5.sqlite")).unwrap();
    let mut state = serde_json::Map::new();
    let repairs = crate::ingest::SweepRepairs::default();
    let mut refresh = || {
        source_state
            .execute("UPDATE threads SET updated_at_ms=updated_at_ms+1", [])
            .unwrap();
        assert!(
            !sync(&conn, &mut state, &codex, &repairs)
                .unwrap()
                .incomplete
        );
    };
    refresh();
    let event_id = |uid: &str| -> i64 {
        conn.query_row("SELECT id FROM session_events WHERE session_id='sqlite-pruned-all-items' AND event_uid=?1", [uid], |row| row.get(0)).unwrap()
    };
    let answer = "sqlite-sqlite-pruned-all-items-1";
    let original = event_id(answer);
    // The rollout repeats the SQLite answer 1 ms later under a distinct native ID.
    crate::ingest::insert_session_event(
        &conn,
        &EventRow {
            source: "codex",
            session_id: "sqlite-pruned-all-items",
            message_id: "0:agent_message",
            event_uid: "0:agent_message",
            ts_ms: 1776643201001,
            role: "assistant",
            kind: "text",
            text: Some("I inspected the project and fixed it."),
            identity: crate::ingest::RequestIdentity {
                provider_message_id: Some("distinct-rollout-answer"),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let rollout_row = event_id("0:agent_message");
    history.execute("INSERT INTO thread_items VALUES ('sqlite-pruned-all-items','turn-1','appended-answer',99,1776643400000,'agentMessage',?1)",
        [json!({"id":"appended-answer","type":"agentMessage","text":"Later answer"}).to_string()]).unwrap();
    refresh();
    assert_eq!(event_id(answer), original);
    assert_eq!(event_id("0:agent_message"), rollout_row);
    assert!(event_id("appended-answer") > original);

    // An append accompanied by a same-ID rewrite cannot reuse the prefix.
    history.execute("UPDATE thread_items SET item_json=json_set(item_json,'$.text','Corrected') WHERE item_id=?1", [answer]).unwrap();
    history.execute("INSERT INTO thread_items VALUES ('sqlite-pruned-all-items','turn-1','last',100,1776643400001,'agentMessage',?1)",
        [json!({"id":"last","type":"agentMessage","text":"Final answer"}).to_string()]).unwrap();
    refresh();
    let text: String = conn
        .query_row(
            "SELECT text FROM session_events WHERE event_uid=?1",
            [answer],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(text, "Corrected");

    // A growing rollout now supplies this old SQLite item. Even if the
    // projection only appends, reconcile both sources before keeping rows.
    crate::ingest::insert_session_event(
        &conn,
        &EventRow {
            source: "codex",
            session_id: "sqlite-pruned-all-items",
            message_id: "1:agent_message",
            event_uid: "1:agent_message",
            ts_ms: 1776643400000,
            role: "assistant",
            kind: "text",
            text: Some("Later answer"),
            ..Default::default()
        },
    )
    .unwrap();
    history.execute("INSERT INTO thread_items VALUES ('sqlite-pruned-all-items','turn-1','next',101,1776643400002,'agentMessage',?1)",
        [json!({"id":"next","type":"agentMessage","text":"Next answer"}).to_string()]).unwrap();
    refresh();
    let retained: String = conn.query_row(
        "SELECT group_concat(event_uid) FROM session_events WHERE session_id='sqlite-pruned-all-items' AND text='Later answer'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(retained, "1:agent_message");
}
