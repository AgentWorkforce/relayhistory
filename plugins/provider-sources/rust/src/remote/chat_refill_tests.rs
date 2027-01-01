use super::*;
use serde_json::json;

const CHAT_UUID: &str = "11111111-1111-4111-8111-111111111111";
const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";

fn cache(healthy: bool) -> tempfile::TempDir {
    let mut rows = vec![
        json!({"uuid":CHAT_UUID,"workspace_session_id":"cse_chat","updated_at":"2026-12-26T00:00:00Z"}),
    ];
    if healthy {
        rows.push(json!({"uuid":HEALTHY_UUID,"workspace_session_id":"cse_healthy","name":"Healthy Chat","updated_at":"2026-12-25T00:00:00Z"}));
    }
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":rows}]}}}]}
    }))
}

fn page(ids: &[&str], next: Option<&str>) -> (u16, String) {
    (200, json!({"data":ids.iter().map(|id|json!({"id":id,"title":"Code metadata"})).collect::<Vec<_>>(),"next_cursor":next}).to_string())
}

fn profile() -> (u16, String) {
    (200, json!({"organization":{"uuid":"org-test"}}).to_string())
}

fn healthy_metadata() -> (u16, String) {
    (
        200,
        json!({"id":"cse_healthy","tags":[format!("bard-conversation:{HEALTHY_UUID}")]})
            .to_string(),
    )
}

fn provider(
    home: &Path,
    app: &Path,
    transport: &Arc<ScriptedTransport>,
    limit: usize,
) -> ClaudeWebProvider {
    ClaudeWebProvider::new(
        write_claude_credentials(home, FAR_FUTURE_MS),
        "https://api.example.test".into(),
        transport.clone(),
        Some(limit),
    )
    .with_app_data(vec![app.into()])
}

fn code_page_calls(transport: &ScriptedTransport) -> usize {
    transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call.url.contains("/v1/code/sessions?"))
        .count()
}

fn detail_calls(transport: &ScriptedTransport, id: &str) -> usize {
    transport
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call.url.ends_with(&format!("/v1/code/sessions/{id}")))
        .count()
}

#[test]
fn vacated_limit_slot_resumes_the_existing_code_cursor() {
    let home = tempfile::tempdir().unwrap();
    let app = cache(false);
    let transport = Arc::new(ScriptedTransport::new(vec![
        page(&["cse_chat"], Some("next")),
        profile(),
        (503, "temporary".into()),
        page(&["cse_code"], None),
    ]));
    let provider = provider(home.path(), app.path(), &transport, 1);
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let candidates = provider
        .enumerate(&env, None)
        .expect("healthy Code row behind cursor must remain reachable");
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].locator, "cse_code");
    assert!(provider.validated_chats().unwrap().is_empty());
    assert_eq!(
        provider
            .read_shallow(&env.scan(), None, &candidates[0])
            .unwrap()
            .unwrap()
            .raw_path
            .as_deref(),
        Some("https://claude.ai/code/cse_code")
    );
    assert_eq!(code_page_calls(&transport), 2);
    assert_eq!(detail_calls(&transport, "cse_chat"), 1);
    assert!(transport.calls.lock().unwrap()[3]
        .url
        .contains("cursor=next"));
}

#[test]
fn repeated_withheld_id_is_not_reintroduced_or_revalidated_on_refill() {
    let home = tempfile::tempdir().unwrap();
    let app = cache(false);
    let transport = Arc::new(ScriptedTransport::new(vec![
        page(&["cse_chat"], Some("repeat")),
        profile(),
        (429, "temporary".into()),
        page(&["cse_chat"], Some("healthy")),
        page(&["cse_code"], None),
    ]));
    let provider = provider(home.path(), app.path(), &transport, 1);
    let conn = catalog();
    let candidates = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.locator.as_str())
            .collect::<Vec<_>>(),
        ["cse_code"]
    );
    assert!(provider.validated_chats().unwrap().is_empty());
    assert_eq!(code_page_calls(&transport), 3);
    assert_eq!(detail_calls(&transport, "cse_chat"), 1);
}

#[test]
fn empty_refill_page_exhausts_discovery_without_an_empty_success() {
    let home = tempfile::tempdir().unwrap();
    let app = cache(false);
    let transport = Arc::new(ScriptedTransport::new(vec![
        page(&["cse_chat"], Some("empty")),
        profile(),
        (503, "temporary".into()),
        page(&[], Some("ignored")),
    ]));
    let provider = provider(home.path(), app.path(), &transport, 1);
    let conn = catalog();
    assert!(provider
        .enumerate(&env_at(&conn, home.path()), None)
        .is_err());
    assert!(provider.validated_chats().is_err());
    assert_eq!(code_page_calls(&transport), 2);
    assert_eq!(detail_calls(&transport, "cse_chat"), 1);
}

#[test]
fn initial_and_refill_pages_share_the_global_page_bound() {
    let home = tempfile::tempdir().unwrap();
    let app = cache(false);
    let mut responses = vec![
        page(&["cse_chat"], Some("repeat")),
        profile(),
        (503, "temporary".into()),
    ];
    responses.extend((1..MAX_LIST_PAGES).map(|_| page(&["cse_chat"], Some("repeat"))));
    let transport = Arc::new(ScriptedTransport::new(responses));
    let provider = provider(home.path(), app.path(), &transport, 1);
    let conn = catalog();
    assert!(provider
        .enumerate(&env_at(&conn, home.path()), None)
        .is_err());
    assert!(provider.validated_chats().is_err());
    assert_eq!(code_page_calls(&transport), MAX_LIST_PAGES);
    assert_eq!(detail_calls(&transport, "cse_chat"), 1);
    assert_eq!(transport.calls.lock().unwrap().len(), MAX_LIST_PAGES + 2);
}

#[test]
fn refill_authentication_failure_cannot_publish_a_prior_validated_chat() {
    for status in [401, 403] {
        let home = tempfile::tempdir().unwrap();
        let app = cache(true);
        let transport = Arc::new(ScriptedTransport::new(vec![
            page(&["cse_chat", "cse_healthy"], Some("denied")),
            profile(),
            (503, "temporary".into()),
            healthy_metadata(),
            (status, "denied".into()),
        ]));
        let provider = provider(home.path(), app.path(), &transport, 2);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
        assert_eq!(code_page_calls(&transport), 2);
        assert_eq!(detail_calls(&transport, "cse_chat"), 1);
        assert_eq!(detail_calls(&transport, "cse_healthy"), 1);
    }
}

#[test]
fn refill_deduplicates_without_downgrading_validated_chat_metadata() {
    let home = tempfile::tempdir().unwrap();
    let app = cache(true);
    let transport = Arc::new(ScriptedTransport::new(vec![
        page(&["cse_chat", "cse_healthy"], Some("duplicate")),
        profile(),
        (503, "temporary".into()),
        healthy_metadata(),
        page(&["cse_healthy"], Some("next")),
        page(&["cse_code"], None),
    ]));
    let provider = provider(home.path(), app.path(), &transport, 2);
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let candidates = provider.enumerate(&env, None).unwrap();
    assert_eq!(candidates.len(), 2);
    let locators: std::collections::BTreeSet<_> = candidates
        .iter()
        .map(|candidate| candidate.locator.as_str())
        .collect();
    assert_eq!(locators, ["cse_code", "cse_healthy"].into_iter().collect());
    let chat = candidates
        .iter()
        .find(|candidate| candidate.locator == "cse_healthy")
        .unwrap();
    assert_eq!(
        provider
            .read_shallow(&env.scan(), None, chat)
            .unwrap()
            .unwrap()
            .raw_path,
        Some(format!("https://claude.ai/chat/{HEALTHY_UUID}"))
    );
    assert_eq!(
        provider.validated_chats().unwrap()[0].session_id(),
        "cse_healthy"
    );
    assert_eq!(code_page_calls(&transport), 3);
    assert_eq!(detail_calls(&transport, "cse_healthy"), 1);
}

#[test]
fn healthy_limited_listing_does_not_fetch_the_next_cursor() {
    let home = tempfile::tempdir().unwrap();
    let transport = Arc::new(ScriptedTransport::new(vec![page(
        &["cse_code"],
        Some("unused"),
    )]));
    let provider = ClaudeWebProvider::new(
        write_claude_credentials(home.path(), FAR_FUTURE_MS),
        "https://api.example.test".into(),
        transport.clone(),
        Some(1),
    );
    let conn = catalog();
    let candidates = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].locator, "cse_code");
    assert_eq!(transport.calls.lock().unwrap().len(), 1);
}

#[test]
fn healthy_cached_chat_limit_does_not_refill_the_unused_cursor() {
    let home = tempfile::tempdir().unwrap();
    let app = super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":[{"uuid":HEALTHY_UUID,"workspace_session_id":"cse_healthy","updated_at":"2026-12-25T00:00:00Z"}]}]}}}]}
    }));
    let transport = Arc::new(ScriptedTransport::new(vec![
        page(&["cse_healthy"], Some("unused")),
        profile(),
        healthy_metadata(),
    ]));
    let provider = provider(home.path(), app.path(), &transport, 1);
    let conn = catalog();
    let candidates = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].locator, "cse_healthy");
    assert_eq!(provider.validated_chats().unwrap().len(), 1);
    assert_eq!(code_page_calls(&transport), 1);
    assert_eq!(detail_calls(&transport, "cse_healthy"), 1);
    assert_eq!(transport.calls.lock().unwrap().len(), 3);
}
