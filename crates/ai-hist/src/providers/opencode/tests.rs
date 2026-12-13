use crate::session_usage::{session_requests_page, session_usage_summary};
use crate::{normalize_usage, UsageAccounting, UsageError, NORMALIZABLE_SOURCES};
use rusqlite::{params, Connection};
use serde_json::json;

#[test]
fn native_counters_preserve_zero_missing_and_invalid_values() {
    assert!(NORMALIZABLE_SOURCES.contains(&"opencode"));
    for value in [json!(null), json!({}), json!({"cache":{"read":null}})] {
        assert_eq!(normalize_usage("opencode", &value), Ok(None));
    }
    let tokens = json!({"input": 2, "cache":{"read":99,"write":0}, "reasoning":0, "total":123});
    let usage = normalize_usage("opencode", &tokens).unwrap().unwrap();
    assert_eq!((usage.input_tokens, usage.cache_read_tokens), (2, 99));
    assert_eq!(usage.reasoning_tokens, Some(0));
    assert_eq!(usage.provider_total_tokens, Some(123));
    assert!(usage.coverage.has_cache_write_tokens);
    assert!(!usage.coverage.has_output_tokens);
    assert!(matches!(
        normalize_usage("opencode", &json!({"cache":{"write":-1}})),
        Err(UsageError::NonIntegerCounter {
            field: "cache.write",
            ..
        })
    ));
    assert_eq!(
        normalize_usage("opencode", &json!({"input":1.5}))
            .unwrap_err()
            .code(),
        "USAGE_NON_INTEGER_COUNTER"
    );
}

#[test]
fn v2_repeated_part_usage_counts_once_per_native_message() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("opencode.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
            title TEXT, time_created INTEGER, time_updated INTEGER);
         CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT,
            seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
         INSERT INTO session_v2 VALUES ('s', NULL, '/w', 'Usage', 1, 200);",
    )
    .unwrap();

    // Synthetic distribution matching the observed message count, part count
    // and both raw and deduplicated sums. Equal payloads on distinct IDs count.
    let mut seq = 0;
    for (parts, messages, input, output) in [
        (1, 12, 12_000, 1_200),
        (2, 45, 65_207, 12_999),
        (3, 57, 171_990, 10_747),
    ] {
        let content = vec![json!({"type":"text","text":"part"}); parts];
        for i in 0..messages {
            seq += 1;
            let share = |total: i32| total / messages + i32::from(i < total % messages);
            let data = json!({
                "time":{"created":seq}, "content":content,
                "tokens":{"input":share(input),"output":share(output),
                    "reasoning":1,"cache":{"read":10,"write":2}}
            });
            db.execute(
                "INSERT INTO session_message VALUES (?1,'s','assistant',?2,?2,?2,?3)",
                params![format!("msg_{seq}"), seq, data.to_string()],
            )
            .unwrap();
        }
    }
    drop(db);
    let conn = Connection::open_in_memory().unwrap();
    crate::store::init_db(&conn).unwrap();
    crate::store::sync_opencode_db(&conn, &path).unwrap();
    let raw: (i64, i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), SUM(json_extract(token_json,'$.input')),
                    SUM(json_extract(token_json,'$.output'))
             FROM session_events WHERE source='opencode' AND role='assistant'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(raw, (273, 658_384, 59_439));

    let requests = session_requests_page(&conn, "opencode", "s", 200, None)
        .unwrap()
        .requests;
    assert_eq!(requests.len(), 114);
    assert_eq!(requests.iter().filter(|r| r.event_count > 1).count(), 102);
    assert!(requests
        .iter()
        .all(|r| r.usage.is_some() && r.diagnostics.is_empty()));
    let summary = session_usage_summary(&conn, "opencode", "s")
        .unwrap()
        .unwrap();
    assert_eq!(summary.request_count, 114);
    assert_eq!(summary.accounting, vec![UsageAccounting::PerMessage]);
    let usage = summary.usage.unwrap();
    assert_eq!((usage.input_tokens, usage.output_tokens), (249_197, 24_946));
    assert_eq!(usage.reasoning_tokens, Some(114));
    assert_eq!(
        (usage.cache_read_tokens, usage.cache_write_tokens),
        (1140, 228)
    );
    assert_eq!(usage.provider_total_tokens, None);
}
