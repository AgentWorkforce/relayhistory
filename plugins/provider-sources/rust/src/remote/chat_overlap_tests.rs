use super::*;
use serde_json::json;

const CHAT_UUID: &str = "11111111-1111-4111-8111-111111111111";
const OTHER_UUID: &str = "22222222-2222-4222-8222-222222222222";

fn chat_cache(rows: Value) -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{
            "queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
            "state":{"data":{"pages":[{"data":rows}]}}
        }]}
    }))
}

fn profile() -> (u16, String) {
    (200, json!({"organization":{"uuid":"org-test"}}).to_string())
}

fn chat_metadata(id: &str, uuid: &str, at: &str) -> (u16, String) {
    (
        200,
        json!({"id":id,"tags":[format!("bard-conversation:{uuid}")],"last_event_at":at})
            .to_string(),
    )
}

#[test]
fn listed_chat_refreshes_from_cache_and_detail_without_duplicate_candidates() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let listing = json!({"data":[
        {"id":"cse_chat","title":"Code title","created_at":"2026-12-01T08:00:00Z",
         "last_event_at":"2026-12-10T08:00:00Z",
         "config":{"sources":[{"type":"git_repository","url":"https://github.com/example/repo"}]}},
        {"id":"cse_code","title":"Code untouched","last_event_at":"2026-12-21T08:00:00Z"}
    ],"next_cursor":null})
    .to_string();
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let mut stamps = Vec::new();
    for (cached, detail, newest) in [
        (
            "2026-12-24T08:00:00Z",
            "2026-12-24T08:10:00Z",
            "2026-12-24T08:10:00Z",
        ),
        (
            "2026-12-24T08:20:00Z",
            "2026-12-24T08:10:00Z",
            "2026-12-24T08:20:00Z",
        ),
        (
            "2026-12-24T08:20:00Z",
            "2026-12-24T08:30:00Z",
            "2026-12-24T08:30:00Z",
        ),
        (
            "2026-12-24T08:20:00Z",
            "2026-12-24T08:30:00Z",
            "2026-12-24T08:30:00Z",
        ),
    ] {
        let app = chat_cache(json!([{"uuid":CHAT_UUID,"workspace_session_id":"cse_chat",
            "name":"Chat title","created_at":"2026-12-20T08:00:00Z","updated_at":cached}]));
        let transport = Arc::new(ScriptedTransport::new(vec![
            (200, listing.clone()),
            profile(),
            chat_metadata("cse_chat", CHAT_UUID, detail),
        ]));
        let provider = ClaudeWebProvider::new(
            credentials.clone(),
            "https://api.example.test".into(),
            transport.clone(),
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let candidates = provider.enumerate(&env, None).unwrap();
        assert_eq!(candidates.len(), 2);
        assert_eq!(
            candidates
                .iter()
                .filter(|c| c.locator == "cse_chat")
                .count(),
            1
        );
        let candidate = candidates.iter().find(|c| c.locator == "cse_chat").unwrap();
        assert_eq!(candidate.recency_hint_ms, crate::parse_iso_ms(newest));
        assert!(candidate
            .stamp
            .starts_with("web:2026-12-10T08:00:00Z|chat:"));
        stamps.push(candidate.stamp.clone());
        let row = provider
            .read_shallow(&env.scan(), None, candidate)
            .unwrap()
            .unwrap();
        assert_eq!(row.last_activity_ms, crate::parse_iso_ms(newest));
        assert_eq!(
            row.first_activity_ms,
            crate::parse_iso_ms("2026-12-01T08:00:00Z")
        );
        assert_eq!(row.title.as_deref(), Some("Chat title"));
        assert_eq!(
            row.repo_url.as_deref(),
            Some("https://github.com/example/repo")
        );
        assert_eq!(
            row.raw_path,
            Some(format!("https://claude.ai/chat/{CHAT_UUID}"))
        );
        let code = candidates.iter().find(|c| c.locator == "cse_code").unwrap();
        assert_eq!(code.stamp, "web:2026-12-21T08:00:00Z");
        let row = provider
            .read_shallow(&env.scan(), None, code)
            .unwrap()
            .unwrap();
        assert_eq!(row.first_prompt.as_deref(), Some("Code untouched"));
        assert_eq!(
            row.raw_path.as_deref(),
            Some("https://claude.ai/code/cse_code")
        );
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[2].url.ends_with("/v1/code/sessions/cse_chat"));
    }
    assert_ne!(
        stamps[0], stamps[1],
        "cache activity advances a static Code list"
    );
    assert_ne!(
        stamps[1], stamps[2],
        "verified detail activity advances a static cache"
    );
    assert_eq!(
        stamps[2], stamps[3],
        "unchanged source metadata has a stable stamp"
    );
}

#[test]
fn listed_chat_validation_preserves_fail_closed_binding_and_deleted_code_rows() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = chat_cache(json!([{"uuid":CHAT_UUID,"workspace_session_id":"cse_chat",
        "updated_at":"2026-12-24T08:00:00Z"}]));
    let listing = json!({"data":[{"id":"cse_chat","title":"Code title","last_event_at":"2026-12-10T08:00:00Z"}],"next_cursor":null}).to_string();
    let conn = catalog();
    let env = env_at(&conn, home.path());
    for response in [
        (404, "{}".into()),
        (
            200,
            json!({"id":"cse_other","tags":[format!("bard-conversation:{CHAT_UUID}")]}).to_string(),
        ),
        (
            200,
            json!({"id":"cse_chat","tags":[format!("bard-conversation:{OTHER_UUID}")]}).to_string(),
        ),
    ] {
        let deleted = response.0 == 404;
        let transport = Arc::new(ScriptedTransport::new(vec![
            (200, listing.clone()),
            profile(),
            response,
        ]));
        let provider = ClaudeWebProvider::new(
            credentials.clone(),
            "https://api.example.test".into(),
            transport,
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let result = provider.enumerate(&env, None);
        if deleted {
            let candidates = result.unwrap();
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].stamp, "web:2026-12-10T08:00:00Z");
            let row = provider
                .read_shallow(&env.scan(), None, &candidates[0])
                .unwrap()
                .unwrap();
            assert_eq!(row.first_prompt.as_deref(), Some("Code title"));
            assert_eq!(
                row.raw_path.as_deref(),
                Some("https://claude.ai/code/cse_chat")
            );
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .starts_with("PERMISSION_DENIED:"));
        }
    }
}

#[test]
fn listed_chat_refresh_after_new_chat_quota_can_change_final_recency_order() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = chat_cache(json!([
        {"uuid":CHAT_UUID,"workspace_session_id":"cse_new","updated_at":"2026-12-26T08:00:00Z"},
        {"uuid":OTHER_UUID,"workspace_session_id":"cse_listed","updated_at":"2026-12-24T08:00:00Z"}
    ]));
    let transport = Arc::new(ScriptedTransport::new(vec![
        (200, json!({"data":[{"id":"cse_listed","last_event_at":"2026-12-10T08:00:00Z"}],"next_cursor":null}).to_string()),
        profile(),
        chat_metadata("cse_new", CHAT_UUID, "2026-12-26T08:00:00Z"),
        chat_metadata("cse_listed", OTHER_UUID, "2026-12-27T08:00:00Z"),
    ]));
    let provider = ClaudeWebProvider::new(
        credentials,
        "https://api.example.test".into(),
        transport.clone(),
        Some(1),
    )
    .with_app_data(vec![app.path().into()]);
    let conn = catalog();
    let candidates = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].locator, "cse_listed");
    assert_eq!(
        candidates[0].recency_hint_ms,
        crate::parse_iso_ms("2026-12-27T08:00:00Z")
    );
    assert_eq!(transport.calls.lock().unwrap().len(), 4);
}

#[test]
fn listed_chat_stamp_preserves_each_independent_activity_source() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let mut stamps = Vec::new();
    for (cached, detail, title) in [
        ("08:00", "10:00", "Original title"),
        ("09:00", "10:00", "Renamed title"),
        ("12:00", "10:00", "Renamed title"),
        ("12:00", "11:00", "Renamed title"),
        ("12:00", "11:00", "Renamed title"),
    ] {
        let updated = format!("2026-12-24T{cached}:00Z");
        let detail = format!("2026-12-24T{detail}:00Z");
        let app = chat_cache(
            json!([{"uuid":CHAT_UUID,"workspace_session_id":"cse_chat","updated_at":updated,"name":title}]),
        );
        let transport = Arc::new(ScriptedTransport::new(vec![
            (200, json!({"data":[{"id":"cse_chat","last_event_at":"2026-12-25T08:00:00Z"}],"next_cursor":null}).to_string()),
            profile(),
            chat_metadata("cse_chat", CHAT_UUID, &detail),
        ]));
        let provider = ClaudeWebProvider::new(
            credentials.clone(),
            "https://api.example.test".into(),
            transport,
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let candidates = provider.enumerate(&env, None).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(
            candidates[0].recency_hint_ms,
            crate::parse_iso_ms("2026-12-25T08:00:00Z")
        );
        let row = provider
            .read_shallow(&env.scan(), None, &candidates[0])
            .unwrap()
            .unwrap();
        assert_eq!(row.title.as_deref(), Some(title));
        stamps.push(candidates[0].stamp.clone());
    }
    for (index, pair) in stamps[..4].windows(2).enumerate() {
        assert_ne!(
            pair[0], pair[1],
            "activity source change {index} must refresh the catalog"
        );
    }
    assert_eq!(
        stamps[3], stamps[4],
        "unchanged independent sources remain stable"
    );
}
