use super::*;
use serde_json::json;
const UUID: &str = "11111111-1111-4111-8111-111111111111";

fn cache(rows: Value) -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":rows}]}}}]}
    }))
}
fn row() -> Value {
    json!({"uuid":UUID,"workspace_session_id":"cse_chat",
        "updated_at":"2010-01-01T00:00:00Z","name":"An idle Chat"})
}
fn profile(org: &str) -> (u16, String) {
    (200, json!({"organization":{"uuid":org}}).to_string())
}
fn metadata(id: &str, uuid: &str) -> (u16, String) {
    (
        200,
        json!({"id":id,"tags":[format!("bard-conversation:{uuid}")]}).to_string(),
    )
}
fn project(rows: Value, responses: Vec<(u16, String)>) -> Result<Vec<ValidatedClaudeChat>> {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let before = std::fs::read(&credentials).unwrap();
    let app = cache(rows);
    let mut listing = vec![(200, json!({"data":[],"next_cursor":null}).to_string())];
    listing.extend(responses);
    let transport = Arc::new(ScriptedTransport::new(listing));
    let provider = ClaudeWebProvider::new(
        credentials.clone(),
        "https://api.example.test".into(),
        transport.clone(),
        None,
    )
    .with_app_data(vec![app.path().into()]);
    assert!(provider.validated_chats().is_err());
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let result = match provider.enumerate(&env, None) {
        Ok(_) => provider.validated_chats(),
        Err(error) => {
            assert!(
                provider.validated_chats().is_err(),
                "failed enumeration retained a projection"
            );
            Err(error)
        }
    };
    let count = transport.calls.lock().unwrap().len();
    let _ = provider.validated_chats();
    assert_eq!(
        transport.calls.lock().unwrap().len(),
        count,
        "accessor must not perform I/O"
    );
    assert_eq!(std::fs::read(credentials).unwrap(), before);
    for call in transport.calls.lock().unwrap().iter().skip(2) {
        assert!(call
            .headers
            .iter()
            .any(|(key, value)| key == "x-organization-uuid" && value == "org-test"));
    }
    result
}

#[test]
fn projection_keeps_an_idle_chat_only_after_exact_provider_binding() {
    let result = project(
        json!([row()]),
        vec![profile("org-test"), metadata("cse_chat", UUID)],
    )
    .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].session_id(), "cse_chat");
    assert_eq!(result[0].organization_id(), "org-test");
}

#[test]
fn projection_excludes_wrong_org_missing_mapping_archived_temporary_and_conflicts() {
    assert!(project(json!([row()]), vec![profile("another-org")])
        .unwrap()
        .is_empty());
    for key in ["is_archived", "is_temporary"] {
        let mut excluded = row();
        excluded[key] = json!(true);
        assert!(project(json!([excluded]), vec![profile("org-test")])
            .unwrap()
            .is_empty());
    }
    let mut missing = row();
    missing
        .as_object_mut()
        .unwrap()
        .remove("workspace_session_id");
    missing["name"] = json!("cse_chat https://claude.ai/chat/11111111-1111-4111-8111-111111111111");
    assert!(project(json!([missing]), vec![profile("org-test")])
        .unwrap()
        .is_empty());
    let mut conflict = row();
    conflict["workspace_session_id"] = json!("cse_other");
    assert!(project(json!([row(), conflict]), vec![profile("org-test")])
        .unwrap()
        .is_empty());
    let mut invalid = row();
    invalid["uuid"] = json!("not-a-uuid");
    assert!(project(json!([invalid]), vec![profile("org-test")])
        .unwrap()
        .is_empty());
}

#[test]
fn projection_refuses_provider_mismatch_or_authentication_instead_of_returning_partial_authority() {
    for response in [
        metadata("cse_other", UUID),
        metadata("cse_chat", "22222222-2222-4222-8222-222222222222"),
    ] {
        assert!(project(json!([row()]), vec![profile("org-test"), response]).is_err());
    }
    assert!(project(json!([row()]), vec![(403, "{}".into())]).is_err());
    assert!(project(
        json!([row()]),
        vec![profile("org-test"), (404, "{}".into())]
    )
    .unwrap()
    .is_empty());
}

#[test]
fn failed_reenumeration_discards_the_previous_projection_without_an_accessor_request() {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache(json!([row()]));
    let transport = Arc::new(ScriptedTransport::new(vec![
        (200, json!({"data":[],"next_cursor":null}).to_string()),
        profile("org-test"),
        metadata("cse_chat", UUID),
        (403, "{}".into()),
    ]));
    let provider = ClaudeWebProvider::new(
        credentials,
        "https://api.example.test".into(),
        transport.clone(),
        None,
    )
    .with_app_data(vec![app.path().into()]);
    let conn = catalog();
    let env = env_at(&conn, home.path());
    provider.enumerate(&env, None).unwrap();
    assert_eq!(provider.validated_chats().unwrap().len(), 1);
    assert!(provider.enumerate(&env, None).is_err());
    let calls = transport.calls.lock().unwrap().len();
    assert!(provider.validated_chats().is_err());
    assert_eq!(transport.calls.lock().unwrap().len(), calls);
}

#[test]
fn projection_rejects_blank_organization_before_cache_or_native_validation() {
    for org in ["", " ", "\t\r\n", "\u{2003}"] {
        assert!(project(json!([row()]), vec![profile(org)]).is_err());
    }
}

#[test]
fn a_later_mapping_failure_cannot_publish_an_earlier_validated_chat() {
    let mut second = row();
    let second_uuid = "22222222-2222-4222-8222-222222222222";
    second["uuid"] = json!(second_uuid);
    second["workspace_session_id"] = json!("cse_second");
    assert!(project(
        json!([row(), second]),
        vec![
            profile("org-test"),
            metadata("cse_chat", UUID),
            metadata("cse_other", second_uuid),
        ]
    )
    .is_err());
}
