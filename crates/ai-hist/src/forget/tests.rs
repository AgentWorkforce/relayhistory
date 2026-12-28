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
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
    assert_eq!(report.events, 1);
    assert_eq!(pending.peek().unwrap().key.0, "claude");
    let before = crate::session_events(&conn, "batch", Some("claude")).unwrap();
    assert_eq!(before.len(), 1);
    assert!(forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report
    )
    .unwrap_err()
    .to_string()
    .contains("Claude source is being captured"));
    assert_eq!(report.events, 1);
    assert_eq!(
        crate::session_events(&conn, "batch", Some("claude")).unwrap()[0].id,
        before[0].id
    );
    drop(guard);
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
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
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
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
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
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
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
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
    forget_batch(
        &mut conn,
        &mut pending1,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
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

#[test]
fn plan_only_tracks_vouching_local_ancestors_not_unrelated_remote_parents() {
    let dir = tempfile::tempdir().unwrap();
    let from = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/claude/sidecar-subagent/.claude/projects/corpus"
    ));
    let project = dir.path().join(".claude/projects/corpus");
    std::fs::create_dir_all(project.join("claude-sidecar-parent/subagents")).unwrap();
    std::fs::copy(
        from.join("claude-sidecar-parent.jsonl"),
        project.join("claude-sidecar-parent.jsonl"),
    )
    .unwrap();
    for file in ["agent-plan01.jsonl", "agent-plan01.meta.json"] {
        std::fs::copy(
            from.join("claude-sidecar-parent/subagents").join(file),
            project.join("claude-sidecar-parent/subagents").join(file),
        )
        .unwrap();
    }
    let db_path = dir.path().join("multi-parent.db");
    let roots = crate::ProviderRoots::from_home(
        dir.path().to_path_buf(),
        dir.path().join(".local/share/opencode/opencode.db"),
    );
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(db_path.clone())
            .roots(roots.clone()),
    )
    .unwrap();
    store.discover(crate::DiscoveryOptions::default()).unwrap();
    let parent_ref = crate::SessionRef::id(crate::Source::Claude, "claude-sidecar-parent");
    store
        .hydrate(&parent_ref, crate::HydrateOptions::default())
        .unwrap();

    // Add a second unrelated remote-backed catalogued parent `p2` pointing at the same child.
    let mut conn = crate::open_db(&db_path).unwrap();
    let (child_id, child_loc): (String, String) = conn
        .query_row(
            "SELECT child_session_id, evidence_locator FROM session_relationships \
             WHERE source='claude' AND parent_session_id='claude-sidecar-parent' AND relationship='delegated' LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    conn.execute(
        "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', 'p2', 'full')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_presences(source, session_id, location, discovery_state) \
         VALUES('claude', 'p2', 'remote', 'full')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_relationships(relationship_uid, source, parent_session_id, child_session_id, relationship, identity_status, evidence_kind, evidence_locator, created_ms, updated_ms) \
         VALUES('rel-p2', 'claude', 'p2', ?1, 'delegated', 'observed', 'sidecar', ?2, 1, 1)",
        params![child_id, child_loc],
    )
    .unwrap();

    let named =
        std::collections::BTreeSet::from([("claude".into(), "claude-sidecar-parent".into())]);
    let (targets, skipped) = plan(&conn, &roots, named, false, false).unwrap();
    assert_eq!(skipped, 0);
    let child_target = targets
        .iter()
        .find(|t| t.key == ("claude".into(), child_id.clone()))
        .expect("child must be selected via local vouching parent");
    assert!(
        !child_target
            .local_ancestors
            .contains(&("claude".into(), "p2".into())),
        "unrelated remote parent p2 must NOT be in local_ancestors"
    );

    // Running forget_batch MUST forget the child rather than false-skipping on p2.
    let mut pending = targets.iter().peekable();
    let mut report = ForgetReport::default();
    forget_batch(
        &mut conn,
        &mut pending,
        false,
        &mut |_| Ok(true),
        &mut report,
    )
    .unwrap();
    assert_eq!(report.skipped_unrecoverable, 0);
    assert_eq!(
        crate::session_events(&conn, &child_id, Some("claude"))
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn named_plan_seeks_only_the_target_family() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    crate::init_db(&conn)?;
    conn.execute_batch("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
      INSERT INTO sessions(source,session_id) SELECT 'codex',i FROM n;
      INSERT INTO session_relationships(source,parent_session_id,child_session_id,relationship_uid,relationship,identity_status,evidence_kind,created_ms,updated_ms)
      SELECT source,session_id,'child-'||session_id,session_id,'delegated','observed','sidecar',1,1 FROM sessions;")?;
    let target = ("codex".to_owned(), "999".to_owned());
    let named = BTreeSet::from([target.clone()]);
    // A full scan of either table exceeds this instruction budget.
    conn.progress_handler(1500, Some(|| true))?;
    let Selection {
        family,
        catalog,
        scope,
    } = select_scope(&conn, named, false)?;
    assert_eq!(catalog, HashSet::from([target.clone()]));
    assert_eq!(family.parents.len(), 1);
    assert_eq!(
        scope,
        BTreeSet::from([target, ("codex".into(), "child-999".into())])
    );
    Ok(())
}

#[path = "../../tests/provider_support/grok_bot_fixture.rs"]
mod grok_bot_fixture;

#[test]
fn a_tail_trimmed_after_planning_keeps_its_session() {
    const BOT: &str = "fixture-bot-complete";
    let home = tempfile::tempdir().unwrap();
    let blob = grok_bot_fixture::stage(home.path());
    let window = |ids: &[&str]| {
        let mut replica: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&blob).unwrap()).unwrap();
        replica["value"]["entries"] = ids
            .iter()
            .map(|id| {
                serde_json::json!({"kind":"message","id":id,"role":"user","content":id,
                    "timestampMs":1_798_711_200_000_i64})
            })
            .collect();
        std::fs::write(&blob, replica.to_string()).unwrap();
    };
    window(&["tbs0", "b"]);
    let db = home.path().join("trim.db");
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let store = SessionStore::open(
        crate::session_store::StoreOptions::default()
            .db_path(db.clone())
            .roots(roots.clone()),
    )
    .unwrap();
    store
        .sync(crate::session_store::SyncOptions::default().force(true))
        .unwrap();
    let mut conn = open_db(&db).unwrap();
    let key: Key = ("grok-bot".into(), BOT.into());
    let mut run = |trimmed: bool| {
        let (targets, skipped) =
            plan(&conn, &roots, BTreeSet::from([key.clone()]), false, false).unwrap();
        assert_eq!((targets.len(), skipped), (1, 0));
        if trimmed {
            window(&["b"]);
        }
        let keys = targets.iter().map(|target| &target.key);
        let mut recheck = recovery::Recheck::new(&conn, &db, &roots, keys).unwrap();
        let mut report = ForgetReport::default();
        forget_batch(
            &mut conn,
            &mut targets.iter().peekable(),
            false,
            &mut |key| recheck.still_recoverable(key),
            &mut report,
        )
        .unwrap();
        let held = crate::session_events(&conn, BOT, Some("grok-bot")).unwrap();
        (report.sessions, report.skipped_unrecoverable, held.len())
    };
    assert_eq!(run(true), (0, 1, 2));
    window(&["tbs0", "b"]);
    assert_eq!(run(false), (1, 0, 0));
}

/// Forget a Codex session, whose batch commits first, then two Grok Bot
/// sessions in one batch, with `fault` run just before the second is checked
/// again. Returns the result, what the store then holds, and whether all but
/// the Codex rows are as they were.
fn forget_two_with(
    fault: impl Fn(&StopToken, &Connection) + 'static,
) -> (Result<ForgetReport, Error>, Vec<String>, bool) {
    let home = tempfile::tempdir().unwrap();
    grok_bot_fixture::stage(home.path());
    let day = home.path().join(".codex/sessions/2026/04/20");
    std::fs::create_dir_all(&day).unwrap();
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codex/with-tool-call.jsonl"),
        day.join("rollout-2026-04-20T00-00-00-with-tool-call.jsonl"),
    )
    .unwrap();
    let db = home.path().join("fault.db");
    let store = SessionStore::open(
        crate::session_store::StoreOptions::default()
            .db_path(db.clone())
            .roots(ProviderRoots::from_home(
                home.path().into(),
                home.path().join("opencode.db"),
            )),
    )
    .unwrap();
    store
        .sync(crate::session_store::SyncOptions::default().force(true))
        .unwrap();
    // Everything a forget of these sessions writes.
    let dump = || {
        let conn = open_db(&db).unwrap();
        let mut rows = Vec::new();
        for sql in [
            "SELECT 'event ' || source || ' ' || session_id || ' ' || event_uid FROM session_events ORDER BY 1",
            "SELECT 'marker ' || source || ' ' || session_id || ' ' || marker_uid FROM session_markers ORDER BY 1",
            "SELECT 'session ' || source || ' ' || session_id || ' ' || discovery_state FROM sessions ORDER BY 1",
        ] {
            let mut statement = conn.prepare(sql).unwrap();
            let found = statement.query_map([], |row| row.get(0)).unwrap();
            rows.extend(found.collect::<rusqlite::Result<Vec<String>>>().unwrap());
        }
        rows
    };
    let before = dump();
    let stop = StopToken::new();
    let token = stop.clone();
    let mut checked = 0;
    recovery::before_recheck::set(Some(Box::new(move |_, reader| {
        checked += 1;
        if checked == 2 {
            fault(&token, reader);
        }
    })));
    let bots = ["fixture-bot-complete", "fixture-bot-second"];
    let mut refs = bots
        .map(|bot| SessionRef::id(crate::Source::GrokBot, bot))
        .to_vec();
    let codex: String = open_db(&db)
        .unwrap()
        .query_row(
            "SELECT session_id FROM sessions WHERE source='codex'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    refs.push(SessionRef::id(crate::Source::Codex, codex));
    let result = store.forget_evidence(
        ForgetScope::Sessions(refs),
        ForgetOptions::default().stop(stop),
    );
    recovery::before_recheck::set(None);
    let after = dump();
    let is_codex = |row: &&String| row.split(' ').nth(1) == Some("codex");
    assert!(before.iter().any(|row| row.starts_with("event codex ")));
    assert!(
        !after.iter().any(|row| row.starts_with("event codex ")),
        "the earlier batch stays committed"
    );
    let unchanged = before
        .iter()
        .filter(|row| !is_codex(row))
        .eq(after.iter().filter(|row| !is_codex(row)));
    (result, after, unchanged)
}

#[test]
fn a_batch_of_two_grok_bot_sessions_forgets_both() {
    let (result, after, _) = forget_two_with(|_, _| {});
    let report = result.unwrap();
    assert_eq!((report.sessions, report.skipped_unrecoverable), (3, 0));
    assert!(!after
        .iter()
        .any(|row| row.starts_with("event grok-bot fixture-bot-complete ")));
}

#[test]
fn a_store_failure_in_the_second_check_undoes_the_first_deletion() {
    // A temporary table hides the real one from the checking connection, so
    // its read of the stored entries fails inside SQLite.
    let (result, after, unchanged) = forget_two_with(|_, reader| {
        reader
            .execute_batch("CREATE TEMP TABLE session_events(unrelated)")
            .unwrap();
    });
    let error = result.unwrap_err();
    assert!(matches!(error, Error::Query(_)), "{error}");
    assert!(unchanged, "{after:?}");
}

#[test]
fn a_cancellation_in_the_second_check_undoes_the_first_deletion() {
    let (result, after, unchanged) = forget_two_with(|stop, _| stop.stop());
    let error = result.unwrap_err();
    assert!(matches!(error, Error::Cancelled(_)), "{error}");
    assert!(unchanged, "{after:?}");
}
