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

#[test]
fn sqlite_fixture_attributes_tool_using_assistant_usage_to_parent_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("opencode.db");
    let db = Connection::open(&path).unwrap();
    let fixture = include_str!("../../../tests/fixtures/opencode/sqlite-store.sql");
    db.execute_batch(fixture).unwrap();
    drop(db);

    let conn = Connection::open_in_memory().unwrap();
    crate::store::init_db(&conn).unwrap();
    crate::store::sync_opencode_db(&conn, &path).unwrap();

    let session_id = "ses_sqlite_root";
    let events = crate::store::session_events(&conn, session_id, Some("opencode")).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.message_id.as_deref() == Some("msg_sqlite_a1") && e.role == "tool_result"),
        "fixture must exercise tool_result sharing the assistant message_id"
    );

    let attributed = crate::usage::attribute_usage_to_prompts(&events, "opencode");
    let prompt_usage = attributed
        .iter()
        .find(|(key, _)| key.1 == "add a retry to the client")
        .map(|(_, usage)| usage)
        .expect("msg_sqlite_a1 usage must be attributed to msg_sqlite_u1");
    assert_eq!(prompt_usage.input_tokens, 7);
    assert_eq!(prompt_usage.output_tokens, 120);

    let requests = session_requests_page(&conn, "opencode", session_id, 50, None)
        .unwrap()
        .requests;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests
            .iter()
            .find(|r| r.message_ids.iter().any(|id| id == "msg_sqlite_a1"))
            .unwrap()
            .usage
            .as_ref()
            .unwrap()
            .input_tokens,
        7
    );

    let summary = session_usage_summary(&conn, "opencode", session_id)
        .unwrap()
        .unwrap();
    assert_eq!(summary.request_count, 2);
    assert_eq!(summary.usage.unwrap().input_tokens, 16);

    // Genuinely contradictory roles sharing a message_id (e.g. user + assistant)
    // must still be rejected rather than attributed.
    let mut contradictory = events;
    let mut bogus = contradictory
        .iter()
        .find(|e| e.message_id.as_deref() == Some("msg_sqlite_a1") && e.role == "assistant")
        .unwrap()
        .clone();
    bogus.role = "user".to_string();
    contradictory.push(bogus);
    let after_contradiction = crate::usage::attribute_usage_to_prompts(&contradictory, "opencode");
    assert!(
        !after_contradiction
            .keys()
            .any(|key| key.1 == "add a retry to the client"),
        "contradictory user/assistant roles on the same message_id must be rejected"
    );
}
