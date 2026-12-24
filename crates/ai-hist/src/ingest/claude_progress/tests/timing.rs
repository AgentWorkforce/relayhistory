//! Run in isolation with --release --ignored --nocapture. SQLite profile
//! callbacks run after statement completion. Time from completed BEGIN
//! IMMEDIATE through completed COMMIT, including FTS catch-up and WAL sync.
use super::*;
use std::time::{Duration, Instant};

thread_local! {
    static START: Cell<Option<Instant>> = const { Cell::new(None) };
    static HOLDS: RefCell<Vec<Duration>> = const { RefCell::new(Vec::new()) };
}

fn profile(event: rusqlite::trace::TraceEvent<'_>) {
    let rusqlite::trace::TraceEvent::Profile(statement, _) = event else {
        return;
    };
    let sql = statement.sql();
    match sql.trim_end_matches(';') {
        "BEGIN IMMEDIATE" => START.set(Some(Instant::now())),
        "COMMIT" | "END" => {
            if let Some(start) = START.take() {
                HOLDS.with_borrow_mut(|holds| holds.push(start.elapsed()));
            }
        }
        "ROLLBACK" => START.set(None),
        _ => {}
    }
}

fn measure(records: usize, payload: usize) -> (Duration, Vec<Duration>) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("probe.jsonl");
    let mut writer = BufWriter::new(fs::File::create(&path).unwrap());
    let text = "x".repeat(payload);
    for n in 0..records {
        let timestamp = chrono::DateTime::from_timestamp(1_700_000_000 + n as i64, 0)
            .unwrap()
            .to_rfc3339();
        let record = json!({"type":"user","uuid":format!("u-{n}"),"timestamp":timestamp,
            "sessionId":"probe","message":{"role":"user","content":format!("{n} {text}")}});
        writeln!(writer, "{record}").unwrap();
    }
    drop(writer);
    let mut conn = crate::store::open_db(&home.path().join("probe.db")).unwrap();
    conn.trace_v2(
        rusqlite::trace::TraceEventCodes::SQLITE_TRACE_PROFILE,
        Some(profile),
    )
    .unwrap();
    let start = Instant::now();
    sync_claude_session_metadata(&conn, &mut Map::new(), home.path()).unwrap();
    let elapsed = start.elapsed();
    let holds = HOLDS.take();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM session_events", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        records
    );
    if records > 2000 {
        let bytes = path.metadata().unwrap().len();
        assert!(bytes > cold_read::CAPTURE_MAX_BYTES && holds.len() > 3);
        eprintln!("{bytes} bytes, {records} records, total {elapsed:?}, writer holds {holds:?}");
    }
    (elapsed, holds)
}

#[test]
#[ignore = "isolated SQLite timing probe"]
fn acquisition_timing() {
    let mut short = Vec::new();
    let mut legacy = Vec::new();
    for _ in 0..11 {
        short.push(measure(24, 128).0);
        legacy.push(with_legacy(|| measure(24, 128)).0);
    }
    short.sort();
    legacy.sort();
    eprintln!(
        "24 records, 11 cold stores per reader, median {:?}, regular {:?}",
        short[5], legacy[5]
    );
    measure(4200, 2048);
}
