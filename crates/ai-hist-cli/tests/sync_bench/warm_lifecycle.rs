//! The optional final phase runs both workloads on one retained SessionStore.
use super::*;
use ai_hist::{SessionRef, Source};

const PAIRS: usize = 9;

// The ordinary cold fixture deliberately includes orphaned Desktop files.
// Give every one a real transcript here, after all the gated phases, so
// applying the facts exercises the catalog at the requested scale.
fn complete_transcripts(home: &Path, rows: usize) {
    let manifest = fs::read(env_path("AI_HIST_BENCH_MANIFEST")).unwrap();
    let manifest: Value = serde_json::from_slice(&manifest).unwrap();
    let known = manifest["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|session| session["source"] == "claude")
        .count();
    let projects = home.join(".claude/projects/warm");
    fs::create_dir_all(&projects).unwrap();
    for id in lifecycle_ids(&manifest, "claude", rows)
        .into_iter()
        .skip(known)
    {
        let record = json!({
            "type": "user", "uuid": id, "sessionId": id, "cwd": "/work/warm",
            "timestamp": "2026-09-20T00:00:00.000Z",
            "message": {"role": "user", "content": "warm lifecycle"}
        });
        fs::write(projects.join(format!("{id}.jsonl")), format!("{record}\n")).unwrap();
    }
}

fn samples(ms: &[f64]) -> Value {
    let mut sorted = ms.to_vec();
    sorted.sort_by(f64::total_cmp);
    json!({"p50Ms": sorted[PAIRS / 2], "maxMs": sorted[PAIRS - 1], "samplesMs": ms})
}

pub(super) fn measure(home: &Path, db_path: &Path) -> Measurement {
    let rows: usize = std::env::var("AI_HIST_BENCH_LIFECYCLE_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        rows > 0 && db_path.exists(),
        "warm_lifecycle needs cold_sync with lifecycle rows"
    );
    complete_transcripts(home, rows);
    let path = desktop_dir(home).join("local_000000.json");
    let mut session: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let id = session["cliSessionId"].as_str().unwrap().to_owned();
    let target = SessionRef::id(Source::Claude, &id);
    let store = SessionStore::open(StoreOptions::default().db_path(db_path).home(home)).unwrap();

    // Invalidate the persisted stamp even if every ID already had a
    // transcript. Otherwise the warmup can skip populating the file cache.
    let mut rewrite = |archived: bool| {
        session["isArchived"] = json!(archived);
        let bytes = serde_json::to_vec(&session).unwrap();
        fs::write(&path, &bytes).unwrap();
        bytes.len() as u64
    };
    rewrite(false);
    store.sync(SyncOptions::default()).unwrap();
    let conn = open_db_readonly(db_path).unwrap();
    let matched: usize = conn
        .query_row(
            "SELECT count(*) FROM sessions WHERE source = 'claude'
             AND json_extract(lifecycle_json, '$.archived') IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        matched, rows,
        "every Desktop file must have a catalog session"
    );
    let archived = || {
        conn.query_row(
            "SELECT json_extract(lifecycle_json, '$.archived') FROM sessions
             WHERE source = 'claude' AND session_id = ?1",
            [&id],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(!archived());

    let mut idle = Vec::new();
    let mut changed = Vec::new();
    let mut source_bytes = 0;
    for pair in 0..PAIRS {
        let started = Instant::now();
        let report = store.sync(SyncOptions::default()).unwrap();
        idle.push(started.elapsed().as_secs_f64() * 1000.0);
        assert!(!report.swept && report.changed.is_empty(), "{report:?}");

        // Switching true/false changes the length even on coarse mtime filesystems.
        let expected = pair % 2 == 0;
        source_bytes += rewrite(expected);
        let started = Instant::now();
        let report = store.sync(SyncOptions::default()).unwrap();
        changed.push(started.elapsed().as_secs_f64() * 1000.0);
        assert!(report.swept);
        assert_eq!(report.changed.as_slice(), std::slice::from_ref(&target));
        assert_eq!(archived(), expected);
    }
    Measurement {
        elapsed_ms: idle.iter().chain(&changed).sum(),
        records: PAIRS as u64,
        source_bytes,
        detail: json!({
            "matchedClaudeSessions": matched,
            "unchanged": samples(&idle),
            "desktopRewrite": samples(&changed),
        }),
    }
}
