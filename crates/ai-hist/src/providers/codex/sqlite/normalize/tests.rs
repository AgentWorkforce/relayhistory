use super::*;

#[test]
fn projection_digest_keeps_the_existing_canonical_representation() {
    // Recorded from this fixture's pre-streaming ai-hist 0.56.0 JSON bytes.
    const EXPECTED_HASH: &str = "1c12ae127115d9035a6b30cdfe88a0e0a75ecae17e4fa06f6d649cd4776e2020";
    let capture: Capture = serde_json::from_value(json!({
        "thread": {
            "id":"thread", "created":1, "updated":2, "archived":false,
            "next_ordinal":1, "next_offset":100, "source":"cli",
            "cwd":"/tmp/雪", "branch":"main", "model":"codex", "tokens_used":123
        },
        "items": [{
            "id":"item", "turn_id":"turn", "ts":2, "kind":"agentMessage",
            "value": {
                "id":"item", "type":"agentMessage",
                "text":"A quote: \" and a slash: \\ and a newline:\n雪",
                "nested":{"z":[1,null,true],"a":"first"}
            }
        }],
        "turns":[{"id":"turn","ts":1,"error":"{\"message\":\"failed\"}"}],
        "edges":[{"parent":"p","child":"c","status":"running"}]
    }))
    .unwrap();
    let t = &capture.thread;
    let previous = json!({
        "items":capture.items, "turns":capture.turns, "edges":capture.edges,
        "source":t.source, "thread_source":t.thread_source, "cwd":t.cwd,
        "branch":t.branch, "model":t.model, "tokens_used":t.tokens_used,
    });
    let previous_hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&previous).unwrap())
    );
    assert_eq!(previous_hash, EXPECTED_HASH);
    assert_eq!(content_hash(&capture).unwrap(), EXPECTED_HASH);
}

fn test_capture() -> Capture {
    serde_json::from_value(json!({
        "thread": {"id":"thread","created":1,"updated":2,"archived":false,
            "next_ordinal":1,"next_offset":100,"tokens_used":100},
        "items":[{"id":"answer","turn_id":"first","ts":2,"kind":"agentMessage",
            "value":{"id":"answer","type":"agentMessage","text":"First answer"}}],
        "turns":[{"id":"first","ts":1,"error":"{}"}],"edges":[]
    }))
    .unwrap()
}

fn append_answer(capture: &mut Capture, id: &str, turn: &str) {
    capture.items.push(Item {
        id: id.into(),
        turn_id: Some(turn.into()),
        ts: 3,
        kind: "agentMessage".into(),
        value: json!({"id":id,"type":"agentMessage","text":id}),
    });
}

fn apply(conn: &Connection, dir: &Path, capture: &Capture) {
    let tx = conn.unchecked_transaction().unwrap();
    reconcile(&tx, capture, &dir.join("state_5.sqlite"), true).unwrap();
    tx.commit().unwrap();
}

fn row_id(conn: &Connection, uid: &str) -> i64 {
    conn.query_row("SELECT id FROM session_events WHERE source='codex' AND session_id='thread' AND event_uid=?1",
        [uid], |row| row.get(0)).unwrap()
}

#[test]
fn a_rollout_call_and_sqlite_result_share_an_id_and_survive_an_append() {
    let dir = tempfile::tempdir().unwrap();
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    let mut capture = test_capture();
    let call = "tool-id";
    crate::ingest::insert_session_event(
        &conn,
        &EventRow {
            source: "codex",
            session_id: "thread",
            message_id: call,
            event_uid: "rollout-call",
            ts_ms: 2,
            role: "assistant",
            kind: "tool_use",
            raw_kind: Some("function_call"),
            ..Default::default()
        },
    )
    .unwrap();
    capture.items.push(Item {
        id:call.into(), turn_id:Some("first".into()), ts:2, kind:"commandExecution".into(),
        value:json!({"id":call,"type":"commandExecution","command":"pwd","aggregatedOutput":"/work"}),
    });
    apply(&conn, dir.path(), &capture);
    let result = row_id(&conn, "tool-id:result");
    let call_id = row_id(&conn, "rollout-call");
    append_answer(&mut capture, "append", "first");
    apply(&conn, dir.path(), &capture);
    assert_eq!(row_id(&conn, "tool-id:result"), result);
    assert_eq!(row_id(&conn, "rollout-call"), call_id);
}

#[test]
fn a_new_turn_and_usage_update_keep_events_and_reconcile_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    let mut capture = test_capture();
    apply(&conn, dir.path(), &capture);
    let original = row_id(&conn, "answer");
    let marker = |uid: &str| -> Option<String> {
        conn.query_row("SELECT payload_json FROM session_markers WHERE source='codex' AND session_id='thread' AND marker_uid=?1",
            [uid], |row| row.get(0)).optional().unwrap()
    };
    let edge_count = || -> i64 {
        conn.query_row("SELECT count(*) FROM session_relationships WHERE parent_session_id='thread' AND evidence_kind='codex_thread_spawn_edge'",
            [], |row| row.get(0)).unwrap()
    };
    assert!(marker("turn:first:error").is_some());
    capture.turns[0].error = None;
    capture.turns.push(Turn {
        id: "second".into(),
        ts: Some(3),
        error: Some("{}".into()),
    });
    capture.edges.push(Edge {
        parent: "thread".into(),
        child: "child".into(),
        status: Some("running".into()),
    });
    capture.thread.tokens_used = Some(150);
    append_answer(&mut capture, "second-answer", "second");
    apply(&conn, dir.path(), &capture);
    assert_eq!(row_id(&conn, "answer"), original);
    assert!(marker("turn:first:error").is_none());
    assert!(marker("turn:second:error").is_some());
    assert_eq!(
        serde_json::from_str::<Value>(&marker("sqlite:tokens_used").unwrap()).unwrap()
            ["tokens_used"],
        150
    );
    assert_eq!(edge_count(), 1);

    capture.turns.pop();
    capture.edges.clear();
    capture.thread.tokens_used = None;
    append_answer(&mut capture, "third-answer", "first");
    apply(&conn, dir.path(), &capture);
    assert_eq!(row_id(&conn, "answer"), original);
    assert!(marker("turn:second:error").is_none());
    assert!(marker("sqlite:tokens_used").is_none());
    assert_eq!(edge_count(), 0);
}

#[test]
fn a_legacy_marker_requires_full_reconciliation_before_trusting_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    let mut capture = test_capture();
    apply(&conn, dir.path(), &capture);
    let first = row_id(&conn, "answer");
    conn.execute("UPDATE session_markers SET payload_json=json_remove(payload_json,'$.item_hash') WHERE marker_uid='sqlite:thread'",[]).unwrap();
    append_answer(&mut capture, "second", "first");
    apply(&conn, dir.path(), &capture);
    let migrated = row_id(&conn, "answer");
    assert_ne!(migrated, first);
    append_answer(&mut capture, "third", "first");
    apply(&conn, dir.path(), &capture);
    assert_eq!(row_id(&conn, "answer"), migrated);
}
