use super::*;

fn target(source: &str) -> Target {
    Target {
        key: (source.into(), "batch".into()),
        child_locators: Vec::new(),
        invalidated_ancestors: Vec::new(),
        local_ancestors: Vec::new(),
    }
}
fn seed(conn: &Connection, source: &str) {
    conn.execute("INSERT INTO session_events(source,session_id,event_uid,ts_ms,role,kind,text) VALUES(?1,'batch','event',1,'user','text','body')",[source]).unwrap();
}

#[test]
fn batches_stop_before_the_source_changes_and_preserve_the_claude_fence() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("batch.db");
    let mut conn = open_db(&path).unwrap();
    seed(&conn, "codex");
    seed(&conn, "claude");
    let holder = open_db(&path).unwrap();
    let guard = crate::ingest::claude_write_fence::acquire(&holder, "claude").unwrap();
    let targets = [target("codex"), target("claude")];
    let mut pending = targets.iter().peekable();
    let mut report = ForgetReport::default();
    forget_batch(&mut conn, &mut pending, false, &mut report).unwrap();
    assert_eq!(report.events, 1);
    assert_eq!(pending.peek().unwrap().key.0, "claude");
    let before = crate::session_events(&conn, "batch", Some("claude")).unwrap();
    assert_eq!(before.len(), 1);
    assert!(forget_batch(&mut conn, &mut pending, false, &mut report)
        .unwrap_err()
        .to_string()
        .contains("Claude source is being captured"));
    assert_eq!(report.events, 1);
    assert_eq!(
        crate::session_events(&conn, "batch", Some("claude")).unwrap()[0].id,
        before[0].id
    );
    drop(guard);
    forget_batch(&mut conn, &mut pending, false, &mut report).unwrap();
    assert!(pending.peek().is_none());
    assert_eq!(report.events, 2);
}

#[test]
fn a_claude_lease_wait_does_not_consume_the_batch_write_budget() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("wait.db");
    let mut conn = open_db(&path).unwrap();
    seed(&conn, "claude");
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (wait_tx, wait_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let conn = open_db(&path).unwrap();
        let _guard = crate::ingest::claude_write_fence::acquire(&conn, "claude").unwrap();
        ready_tx.send(()).unwrap();
        wait_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        std::thread::sleep(BATCH_TIME + Duration::from_millis(50));
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    crate::store::busy_wait::observe_next_wait(wait_tx);
    let targets = [target("claude")];
    let mut pending = targets.iter().peekable();
    let mut report = ForgetReport::default();
    let started = Instant::now();
    forget_batch(&mut conn, &mut pending, false, &mut report).unwrap();
    holder.join().unwrap();
    assert!(started.elapsed() >= BATCH_TIME);
    assert_eq!(
        report.events, 1,
        "one batch must perform its write after waiting longer than its write budget"
    );
    assert!(pending.peek().is_none());
}

#[test]
fn forget_batch_revalidates_foreign_evidence_added_after_plan() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("toctou.db");
    let mut conn = open_db(&path).unwrap();
    conn.execute(
        "INSERT INTO sessions(source, session_id, discovery_state) VALUES('codex', 'batch', 'full')",
        [],
    )
    .unwrap();
    seed(&conn, "codex");
    // Simulate a remote connector attaching presence + observation AFTER plan()
    // selected `codex/batch` and BEFORE forget_batch() entered IMMEDIATE.
    conn.execute(
        "INSERT INTO session_presences(source, session_id, location, discovery_state) \
         VALUES('codex', 'batch', 'remote', 'full')",
        [],
    )
    .unwrap();
    let targets = [target("codex")];
    let mut pending = targets.iter().peekable();
    let mut report = ForgetReport::default();
    forget_batch(&mut conn, &mut pending, false, &mut report).unwrap();
    assert!(pending.peek().is_none());
    assert_eq!(report.sessions, 0);
    assert_eq!(report.events, 0);
    assert_eq!(report.skipped_unrecoverable, 1);
    assert_eq!(
        crate::session_events(&conn, "batch", Some("codex"))
            .unwrap()
            .len(),
        1
    );
    let state: String = conn
        .query_row(
            "SELECT discovery_state FROM session_presences \
             WHERE source='codex' AND session_id='batch' AND location='remote'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "full");
}

#[test]
fn forget_batch_skips_catalogless_child_when_ancestor_gains_foreign_evidence() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("toctou-child.db");
    let mut conn = open_db(&path).unwrap();
    conn.execute(
        "INSERT INTO sessions(source, session_id, discovery_state) VALUES('codex', 'parent', 'full')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_events(source, session_id, event_uid, ts_ms, role, kind, text) \
         VALUES('codex', 'child', 'ev-1', 1, 'user', 'text', 'child body')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_presences(source, session_id, location, discovery_state) \
         VALUES('codex', 'parent', 'remote', 'full')",
        [],
    )
    .unwrap();
    let child_target = Target {
        key: ("codex".into(), "child".into()),
        child_locators: Vec::new(),
        invalidated_ancestors: vec![("codex".into(), "parent".into())],
        local_ancestors: vec![("codex".into(), "parent".into())],
    };
    let targets = [child_target];
    let mut pending = targets.iter().peekable();
    let mut report = ForgetReport::default();
    forget_batch(&mut conn, &mut pending, false, &mut report).unwrap();
    assert_eq!(report.sessions, 0);
    assert_eq!(report.events, 0);
    assert_eq!(report.skipped_unrecoverable, 1);
    assert_eq!(
        crate::session_events(&conn, "child", Some("codex"))
            .unwrap()
            .len(),
        1
    );
    let parent_remote_state: String = conn
        .query_row(
            "SELECT discovery_state FROM session_presences \
             WHERE source='codex' AND session_id='parent' AND location='remote'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(parent_remote_state, "full");
}

#[test]
fn forget_batch_invalidates_planned_parent_checkpoint_when_child_forgets_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = crate::open_db(&dir.path().join("child-first.db")).unwrap();
    conn.execute(
        "INSERT INTO sessions(source, session_id, discovery_state) VALUES('codex', 'session-z', 'full')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_hydration_checkpoints(source, session_id, location, source_stamp, parser_version, updated_ms) \
         VALUES('codex', 'session-z', 'local', 'st-1', 1, 100)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_events(source, session_id, event_uid, ts_ms, role, kind, text) \
         VALUES('codex', 'agent-a', 'ev-a1', 10, 'user', 'text', 'child-only')",
        [],
    )
    .unwrap();
    // Simulate Batch 1 forgetting catalog-less child `agent-a` (which sorts before
    // `session-z`), while `session-z` is also in `forget` (so it appears in
    // `invalidated_ancestors`).
    let child_target = Target {
        key: ("codex".into(), "agent-a".into()),
        child_locators: Vec::new(),
        invalidated_ancestors: vec![("codex".into(), "session-z".into())],
        local_ancestors: vec![("codex".into(), "session-z".into())],
    };
    let batch1 = [child_target];
    let mut pending1 = batch1.iter().peekable();
    let mut report = ForgetReport::default();
    forget_batch(&mut conn, &mut pending1, false, &mut report).unwrap();
    assert_eq!(report.sessions, 1);
    assert_eq!(report.events, 1);

    // Parent's stale local checkpoint MUST already be gone and catalog demoted
    // atomically inside Batch 1 — even before Batch 2 runs (and even if remote
    // evidence arrives on parent before Batch 2).
    let checkpoints: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_hydration_checkpoints \
             WHERE source='codex' AND session_id='session-z'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(checkpoints, 0);
    let parent_state: String = conn
        .query_row(
            "SELECT discovery_state FROM sessions WHERE source='codex' AND session_id='session-z'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(parent_state, "shallow");
}
