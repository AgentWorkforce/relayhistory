use super::super::{acquire, stage_complete};
use rusqlite::Connection;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
fn insert(conn: &Connection, session: &str, uid: &str, rank: Option<i64>) {
    conn.execute("INSERT INTO session_events(source,session_id,event_uid,role,kind,text,ts_ms,source_order) VALUES('claude',?1,?2,'user','text',?2,1,?3)",rusqlite::params![session,uid,rank]).unwrap();
}
#[test]
fn repeated_file_checks_inspect_only_revision_touched_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    conn.execute_batch("BEGIN; WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000) INSERT INTO session_events(source,session_id,event_uid,role,kind,text,ts_ms,source_order) SELECT 'claude','archive-'||i,'one','user','text','text',1,0 FROM n; COMMIT;").unwrap();
    let guard = acquire(&conn, "claude").unwrap();
    let instructions = Arc::new(AtomicUsize::new(0));
    let count = instructions.clone();
    conn.progress_handler(
        1,
        Some(move || {
            count.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    let archive_scan = instructions.swap(0, Ordering::Relaxed);
    insert(&conn, "new-file", "one", Some(0));
    instructions.store(0, Ordering::Relaxed);
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    let refresh = instructions.swap(0, Ordering::Relaxed);
    conn.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert!(archive_scan > 1000);
    assert!(
        refresh < archive_scan / 10,
        "archive scan={archive_scan}, one-file refresh={refresh}"
    );
    insert(&conn, "new-file", "two", Some(1));
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    conn.execute(
        "DELETE FROM session_events WHERE session_id='new-file' AND event_uid='one'",
        [],
    )
    .unwrap();
    assert!(
        stage_complete(&conn, None, &guard).unwrap(),
        "deleted native rank leaves a sparse bucket"
    );
    conn.execute(
        "UPDATE session_events SET source_order=0 WHERE session_id='new-file'",
        [],
    )
    .unwrap();
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    conn.execute(
        "UPDATE session_events SET source_order=NULL WHERE session_id='new-file'",
        [],
    )
    .unwrap();
    assert!(stage_complete(&conn, None, &guard).unwrap());
    conn.execute("DELETE FROM session_events WHERE session_id='new-file'", [])
        .unwrap();
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    conn.execute(
        "UPDATE session_events SET location='both' WHERE session_id='archive-1999'",
        [],
    )
    .unwrap();
    assert!(
        stage_complete(&conn, None, &guard).unwrap(),
        "mixed-ID constraints remain global"
    );
}
#[test]
fn rolled_back_write_units_cannot_reuse_obsolete_proofs() {
    let dir = tempfile::tempdir().unwrap();
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    insert(&conn, "constrained", "one", None);
    insert(&conn, "other", "one", Some(0));
    let guard = acquire(&conn, "claude").unwrap();
    let write = crate::ingest::SweepWrite::begin(&conn).unwrap();
    assert!(stage_complete(&conn, None, &guard).unwrap());
    conn.execute(
        "UPDATE session_events SET source_order=0 WHERE session_id='constrained'",
        [],
    )
    .unwrap();
    assert!(!stage_complete(&conn, None, &guard).unwrap());
    drop(write);
    let write = crate::ingest::SweepWrite::begin(&conn).unwrap();
    conn.execute(
        "UPDATE session_events SET text='rewritten' WHERE session_id='other'",
        [],
    )
    .unwrap();
    assert!(stage_complete(&conn, None, &guard).unwrap());
    write.commit().unwrap();
}

#[test]
fn a_real_multi_file_claude_sweep_loads_archive_eligibility_only_when_it_can_rotate() {
    let almost = "\n".repeat(crate::ingest::JSONL_CHUNK_LINES - 2);
    assert_eq!(archive_loads_for_sweep(""), 0);
    assert_eq!(archive_loads_for_sweep(&almost), 0);
    assert_eq!(archive_loads_for_sweep(&format!("{almost}\n")), 1);
    assert_eq!(archive_loads_for_sweep(&format!("{almost}{{}}")), 1);
}

fn archive_loads_for_sweep(tail: &str) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("claude/projects/app");
    std::fs::create_dir_all(&root).unwrap();
    for n in 0..8 {
        let session = format!("native-{n}");
        let record = serde_json::json!({"type":"user","uuid":"one","sessionId":session,"timestamp":"2026-10-22T12:00:00Z","message":{"role":"user","content":"prompt"}});
        std::fs::write(
            root.join(format!("{session}.jsonl")),
            format!("{record}\n{tail}"),
        )
        .unwrap();
    }
    let conn = crate::open_db(&dir.path().join("history.db")).unwrap();
    super::LOADS.with(|loads| loads.set(0));
    let mut state = serde_json::Map::new();
    crate::ingest::sync_claude_session_metadata_with_repairs_and_coverage(
        &conn,
        &mut state,
        &root,
        &crate::ingest::SweepRepairs::default(),
        &mut crate::ingest::SweepCoverage::default(),
        None,
    )
    .unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(DISTINCT session_id) FROM session_events WHERE source='claude'",
            [],
            |row| row.get::<_, usize>(0)
        )
        .unwrap(),
        8
    );
    super::LOADS.with(std::cell::Cell::get)
}

#[test]
fn exact_capture_of_a_new_claude_session_skips_archive_eligibility() {
    use crate::{ProviderRoots, SessionRef, SessionStore, Source, StoreOptions, SyncOptions};

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let project = home.join(".claude/projects/p");
    std::fs::create_dir_all(&project).unwrap();
    let path = project.join("new.jsonl");
    let record = serde_json::json!({"type":"user","uuid":"m1","sessionId":"new","timestamp":"2026-10-22T12:00:00Z","message":{"role":"user","content":"prompt"}});
    std::fs::write(&path, format!("{record}\n")).unwrap();
    let db = dir.path().join("history.db");
    let store = SessionStore::open(StoreOptions::default().db_path(&db).roots(
        ProviderRoots::from_home(home, dir.path().join("opencode.db")),
    ))
    .unwrap();
    let conn = crate::open_db(&db).unwrap();
    insert(&conn, "unrelated-legacy-session", "first", None);
    super::LOADS.with(|loads| loads.set(0));
    let report = store
        .reconcile()
        .unwrap()
        .capture_paths(
            SyncOptions::default()
                .sources([Source::Claude])
                .paths([path]),
        )
        .unwrap();
    assert_eq!(report.changed, vec![SessionRef::id(Source::Claude, "new")]);
    assert_eq!(super::LOADS.with(std::cell::Cell::get), 0);
    assert_eq!(
        conn.query_row(
            "SELECT source_order FROM session_events WHERE session_id='new' AND text='prompt'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}
