use super::*;
use serde_json::json;

const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";

fn cache() -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(json!({"clientState":{"queries":[{
        "queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":[
            {"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_a1"},
            {"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_a2"},
            {"uuid":HEALTHY_UUID,"workspace_session_id":"cse_b"}
        ]}]}}
    }]}}))
}

fn metadata() -> (u16, String) {
    (
        200,
        json!({"id":"cse_b","tags":[format!("bard-conversation:{HEALTHY_UUID}")]}).to_string(),
    )
}

#[test]
fn cache_conflict_preserves_unrelated_chat_discovery() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache();
    let transport = Arc::new(ScriptedTransport::new(vec![
        (200, json!({"data":[],"next_cursor":null}).to_string()),
        (200, json!({"organization":{"uuid":"org-test"}}).to_string()),
        metadata(),
    ]));
    let provider = ClaudeWebProvider::new(
        credentials,
        "https://api.example.test".into(),
        transport.clone(),
        None,
    )
    .with_app_data(vec![app.path().into()]);
    let conn = catalog();
    let rows = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].locator, "cse_b");
    let calls = transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls[2].url.ends_with("/cse_b"));
}

#[test]
fn cache_conflict_only_refuses_its_competing_hydration_targets() {
    let _credentials = without_credentials_override();
    let home = tempfile::tempdir().unwrap();
    write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache();
    for session in ["cse_b", "cse_a1", "cse_a2"] {
        let mut replies = vec![
            (200, json!({"organization":{"uuid":"org-test"}}).to_string()),
            (404, "{}".into()),
            (200, json!({"data":[{"sequence_num":1,"created_at":"2026-12-24T08:00:00Z",
                "payload":{"type":"user","uuid":"first","message":{"content":"healthy native turn"}}}],
                "resume_cursor":"terminal"}).to_string()),
        ];
        if session == "cse_b" {
            replies.push(metadata());
        }
        let transport = Arc::new(ScriptedTransport::new(replies));
        let evidence = super::super::claude_web::acquire_claude_with_cache(
            home.path(),
            session,
            "https://api.example.test",
            &transport,
            &[app.path().into()],
            true,
        );
        if session == "cse_b" {
            let RemoteSessionEvidence::Normalized(snapshot) = evidence.unwrap() else {
                panic!("expected native evidence")
            };
            assert!(serde_json::to_string(&snapshot)
                .unwrap()
                .contains("healthy native turn"));
        } else {
            assert!(evidence
                .unwrap_err()
                .to_string()
                .contains("conflicting equal-time"));
        }
    }
}
