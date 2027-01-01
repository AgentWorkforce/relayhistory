use super::*;
use serde_json::json;
use std::sync::mpsc;
use std::time::Duration;

const CHAT_UUID: &str = "11111111-1111-4111-8111-111111111111";
const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";

fn cache() -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":[
            {"uuid":CHAT_UUID,"workspace_session_id":"cse_chat","updated_at":"2026-12-26T00:00:00Z"},
            {"uuid":HEALTHY_UUID,"workspace_session_id":"cse_healthy","updated_at":"2026-12-25T00:00:00Z"}
        ]}]}}}]}
    }))
}

fn profile() -> (u16, String) {
    (200, json!({"organization":{"uuid":"org-test"}}).to_string())
}

fn metadata(id: &str, uuid: &str) -> (u16, String) {
    (
        200,
        json!({"id":id,"tags":[format!("bard-conversation:{uuid}")]}).to_string(),
    )
}

fn listing() -> (u16, String) {
    (
        200,
        json!({"data":[
        {"id":"cse_chat","title":"Listed Chat","last_event_at":"2026-12-01T00:00:00Z"},
        {"id":"cse_code","title":"Independent Code","last_event_at":"2026-12-02T00:00:00Z"}
    ],"next_cursor":null})
        .to_string(),
    )
}

#[test]
fn temporary_chat_detail_failures_withhold_chat_fallback_and_keep_healthy_sessions() {
    for status in [408, 429, 500, 502, 503, 504] {
        let home = tempfile::tempdir().unwrap();
        let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
        let app = cache();
        let transport = Arc::new(ScriptedTransport::new(vec![
            listing(),
            profile(),
            (status, "PRIVATE_UPSTREAM_BODY".into()),
            metadata("cse_healthy", HEALTHY_UUID),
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
        let candidates = provider.enumerate(&env, None).unwrap_or_else(|_| {
            panic!("temporary detail HTTP {status} discarded healthy discovery")
        });
        assert_eq!(candidates.len(), 2);
        assert!(!candidates.iter().any(|c| c.locator == "cse_chat"));
        let code = candidates.iter().find(|c| c.locator == "cse_code").unwrap();
        let row = provider
            .read_shallow(&env.scan(), None, code)
            .unwrap()
            .unwrap();
        assert_eq!(
            row.raw_path.as_deref(),
            Some("https://claude.ai/code/cse_code")
        );
        let projection = provider.validated_chats().unwrap();
        assert_eq!(projection.len(), 1);
        assert_eq!(projection[0].session_id(), "cse_healthy");
        assert_eq!(
            transport.calls.lock().unwrap().len(),
            4,
            "no implicit retries"
        );
    }
}

#[test]
fn permanent_detail_failures_do_not_publish_partial_projection() {
    for response in [
        (301, "{}".into()),
        (400, "{}".into()),
        (401, "{}".into()),
        (403, "{}".into()),
        (422, "{}".into()),
        (200, "not-json".into()),
        metadata("cse_wrong", CHAT_UUID),
        metadata("cse_chat", HEALTHY_UUID),
    ] {
        let home = tempfile::tempdir().unwrap();
        let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
        let app = cache();
        let transport = Arc::new(ScriptedTransport::new(vec![listing(), profile(), response]));
        let provider = ClaudeWebProvider::new(
            credentials,
            "https://api.example.test".into(),
            transport,
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
    }
}

struct FaultTransport {
    fault: Option<std::io::ErrorKind>,
    calls: AtomicUsize,
}

impl ClaudeSessionsTransport for Arc<FaultTransport> {
    fn get_with_headers(
        &self,
        url: &str,
        _: &str,
        _: &[(&str, &str)],
    ) -> Result<ClaudeHttpResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (status, body) = if url.contains("/v1/code/sessions?") {
            listing()
        } else if url.ends_with("/api/oauth/profile") {
            profile()
        } else if url.ends_with("/cse_chat") {
            return Err(match self.fault {
                Some(kind) => std::io::Error::new(kind, "PRIVATE_TRANSPORT_SENTINEL").into(),
                None => anyhow::anyhow!("timeout permission PRIVATE_TRANSPORT_SENTINEL"),
            });
        } else {
            metadata("cse_healthy", HEALTHY_UUID)
        };
        Ok(ClaudeHttpResponse { status, body })
    }
}

#[test]
fn typed_network_failures_skip_only_the_affected_chat_without_retrying() {
    for kind in [
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::WouldBlock,
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::ConnectionAborted,
        std::io::ErrorKind::ConnectionRefused,
        std::io::ErrorKind::NotConnected,
        std::io::ErrorKind::BrokenPipe,
        std::io::ErrorKind::UnexpectedEof,
    ] {
        let home = tempfile::tempdir().unwrap();
        let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
        let app = cache();
        let transport = Arc::new(FaultTransport {
            fault: Some(kind),
            calls: AtomicUsize::new(0),
        });
        let provider = ClaudeWebProvider::new(
            credentials,
            "https://api.example.test".into(),
            transport.clone(),
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let conn = catalog();
        let candidates = provider
            .enumerate(&env_at(&conn, home.path()), None)
            .unwrap();
        assert_eq!(candidates.len(), 2);
        let locators: std::collections::BTreeSet<_> = candidates
            .iter()
            .map(|candidate| candidate.locator.as_str())
            .collect();
        assert_eq!(locators, ["cse_code", "cse_healthy"].into_iter().collect());
        let projection = provider.validated_chats().unwrap();
        assert_eq!(projection.len(), 1);
        assert_eq!(projection[0].session_id(), "cse_healthy");
        assert_eq!(transport.calls.load(Ordering::SeqCst), 4);
    }
}

#[test]
fn unknown_permission_and_invalid_transport_failures_stay_fatal() {
    for fault in [
        None,
        Some(std::io::ErrorKind::PermissionDenied),
        Some(std::io::ErrorKind::InvalidData),
        Some(std::io::ErrorKind::Other),
    ] {
        let home = tempfile::tempdir().unwrap();
        let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
        let app = cache();
        let transport = Arc::new(FaultTransport {
            fault,
            calls: AtomicUsize::new(0),
        });
        let provider = ClaudeWebProvider::new(
            credentials,
            "https://api.example.test".into(),
            transport.clone(),
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
        assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
    }
}

#[test]
fn all_temporary_chat_failures_cannot_publish_an_empty_success() {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache();
    let transport = Arc::new(ScriptedTransport::new(vec![
        (200, json!({"data":[],"next_cursor":null}).to_string()),
        profile(),
        (503, "{}".into()),
        (429, "{}".into()),
    ]));
    let provider = ClaudeWebProvider::new(
        credentials,
        "https://api.example.test".into(),
        transport.clone(),
        None,
    )
    .with_app_data(vec![app.path().into()]);
    let conn = catalog();
    assert!(provider
        .enumerate(&env_at(&conn, home.path()), None)
        .is_err());
    assert!(provider.validated_chats().is_err());
    assert_eq!(transport.calls.lock().unwrap().len(), 4);
}

struct OverlapTransport {
    listings: AtomicUsize,
    first_entered: mpsc::SyncSender<()>,
    release_first: Mutex<mpsc::Receiver<()>>,
    second_entered: mpsc::SyncSender<()>,
}

impl ClaudeSessionsTransport for Arc<OverlapTransport> {
    fn get_with_headers(
        &self,
        url: &str,
        _: &str,
        _: &[(&str, &str)],
    ) -> Result<ClaudeHttpResponse> {
        let (status, body) = if url.contains("/v1/code/sessions?") {
            if self.listings.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_entered.send(())?;
                self.release_first
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))?;
                (200, json!({"data":[],"next_cursor":null}).to_string())
            } else {
                self.second_entered.send(())?;
                (403, "{}".into())
            }
        } else if url.ends_with("/api/oauth/profile") {
            profile()
        } else if url.ends_with("/cse_chat") {
            metadata("cse_chat", CHAT_UUID)
        } else {
            metadata("cse_healthy", HEALTHY_UUID)
        };
        Ok(ClaudeHttpResponse { status, body })
    }
}

#[test]
fn overlapping_failed_enumeration_cannot_restore_an_earlier_projection() {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache();
    let (first_tx, first_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let (second_tx, second_rx) = mpsc::sync_channel(1);
    let transport = Arc::new(OverlapTransport {
        listings: AtomicUsize::new(0),
        first_entered: first_tx,
        release_first: Mutex::new(release_rx),
        second_entered: second_tx,
    });
    let provider = Arc::new(
        ClaudeWebProvider::new(
            credentials,
            "https://api.example.test".into(),
            transport,
            None,
        )
        .with_app_data(vec![app.path().into()]),
    );
    let provider = provider.as_ref();
    let test_home = home.path();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let conn = catalog();
            provider.enumerate(&env_at(&conn, test_home), None)
        });
        first_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(
            provider.validated_chats().is_err(),
            "in-progress passes cannot expose previous mappings"
        );
        let (attempt_tx, attempt_rx) = mpsc::sync_channel(1);
        let second = scope.spawn(move || {
            let conn = catalog();
            attempt_tx.send(()).unwrap();
            provider.enumerate(&env_at(&conn, test_home), None)
        });
        attempt_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        // On the broken implementation the newer failure returns while the
        // older request is held. With serialization it waits behind that pass.
        let _ = second_rx.recv_timeout(Duration::from_secs(1));
        release_tx.send(()).unwrap();
        assert!(first.join().unwrap().is_ok());
        assert!(second.join().unwrap().is_err());
    });
    assert!(
        provider.validated_chats().is_err(),
        "older success restored a projection after newer failure"
    );
}
