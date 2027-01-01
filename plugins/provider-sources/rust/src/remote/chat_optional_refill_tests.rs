use super::*;
use serde_json::json;
use std::collections::VecDeque;
use std::io::ErrorKind;

const CHAT_UUID: &str = "11111111-1111-4111-8111-111111111111";
const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";

#[derive(Clone)]
enum Reply {
    Http(u16, String),
    Io(ErrorKind),
    Dns,
    Unknown,
}

struct RefillTransport {
    replies: Mutex<VecDeque<Reply>>,
    calls: AtomicUsize,
}

impl ClaudeSessionsTransport for Arc<RefillTransport> {
    fn get_with_headers(&self, _: &str, _: &str, _: &[(&str, &str)]) -> Result<ClaudeHttpResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("no implicit retries")
        {
            Reply::Http(status, body) => Ok(ClaudeHttpResponse { status, body }),
            Reply::Io(kind) => Err(std::io::Error::new(kind, "synthetic transport failure").into()),
            Reply::Unknown => anyhow::bail!("opaque timeout-like failure"),
            Reply::Dns => {
                // A resolver hook deterministically creates a real ureq DNS
                // error without a DNS lookup or network connection.
                let error = ureq::AgentBuilder::new()
                    .try_proxy_from_env(false)
                    .resolver(|_: &str| Err(std::io::Error::other("synthetic DNS failure")))
                    .build()
                    .get("http://unused.invalid")
                    .call()
                    .unwrap_err();
                assert!(
                    matches!(&error, ureq::Error::Transport(t) if t.kind() == ureq::ErrorKind::Dns)
                );
                Err(error.into())
            }
        }
    }
}

fn temporary_http() -> Vec<Reply> {
    [408, 429, 500, 502, 503, 504, 599]
        .into_iter()
        .map(|status| Reply::Http(status, "PRIVATE_UPSTREAM_BODY".into()))
        .collect()
}

fn temporary_network() -> Vec<Reply> {
    [
        ErrorKind::TimedOut,
        ErrorKind::WouldBlock,
        ErrorKind::ConnectionReset,
        ErrorKind::ConnectionAborted,
        ErrorKind::ConnectionRefused,
        ErrorKind::NotConnected,
        ErrorKind::BrokenPipe,
        ErrorKind::UnexpectedEof,
    ]
    .into_iter()
    .map(Reply::Io)
    .chain([Reply::Dns])
    .collect()
}

fn fixture(healthy: bool) -> tempfile::TempDir {
    let mut chats = vec![
        json!({"uuid":CHAT_UUID,"workspace_session_id":"cse_chat","updated_at":"2026-12-26T00:00:00Z"}),
    ];
    if healthy {
        chats.push(json!({"uuid":HEALTHY_UUID,"workspace_session_id":"cse_healthy","updated_at":"2026-12-25T00:00:00Z"}));
    }
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":chats}]}}}]}
    }))
}

fn replies(healthy: bool, failure: Reply) -> Vec<Reply> {
    let ids = if healthy {
        vec!["cse_chat", "cse_healthy", "cse_code"]
    } else {
        vec!["cse_chat"]
    };
    let mut replies = vec![
        Reply::Http(200, json!({"data":ids.iter().map(|id|json!({"id":id})).collect::<Vec<_>>(),"next_cursor":"refill"}).to_string()),
        Reply::Http(200, json!({"organization":{"uuid":"org-test"}}).to_string()),
        Reply::Http(503, "temporary detail failure".into()),
    ];
    if healthy {
        replies.push(Reply::Http(
            200,
            json!({"id":"cse_healthy","tags":[format!("bard-conversation:{HEALTHY_UUID}")]})
                .to_string(),
        ));
    }
    replies.push(failure);
    replies
}

fn provider(
    home: &Path,
    app: Option<&Path>,
    replies: Vec<Reply>,
    limit: usize,
) -> (ClaudeWebProvider, Arc<RefillTransport>) {
    let transport = Arc::new(RefillTransport {
        replies: Mutex::new(replies.into()),
        calls: AtomicUsize::new(0),
    });
    let mut provider = ClaudeWebProvider::new(
        write_claude_credentials(home, FAR_FUTURE_MS),
        "https://api.example.test".into(),
        transport.clone(),
        Some(limit),
    );
    if let Some(app) = app {
        provider = provider.with_app_data(vec![app.into()]);
    }
    (provider, transport)
}

fn assert_healthy_survives(failure: Reply) {
    let home = tempfile::tempdir().unwrap();
    let app = fixture(true);
    let (provider, transport) = provider(home.path(), Some(app.path()), replies(true, failure), 3);
    let conn = catalog();
    let env = env_at(&conn, home.path());
    let candidates = provider
        .enumerate(&env, None)
        .expect("optional transient refill must retain healthy discovery");
    assert_eq!(candidates.len(), 2);
    let ids: std::collections::BTreeSet<_> =
        candidates.iter().map(|c| c.locator.as_str()).collect();
    assert_eq!(ids, ["cse_code", "cse_healthy"].into_iter().collect());
    for candidate in &candidates {
        let row = provider
            .read_shallow(&env.scan(), None, candidate)
            .unwrap()
            .unwrap();
        let expected = if candidate.locator == "cse_healthy" {
            format!("https://claude.ai/chat/{HEALTHY_UUID}")
        } else {
            "https://claude.ai/code/cse_code".into()
        };
        assert_eq!(row.raw_path, Some(expected));
    }
    let projection = provider.validated_chats().unwrap();
    assert_eq!(projection.len(), 1);
    assert_eq!(projection[0].session_id(), "cse_healthy");
    assert_eq!(transport.calls.load(Ordering::SeqCst), 5);
    assert!(transport.replies.lock().unwrap().is_empty());
}

#[test]
fn known_http_refill_failures_preserve_healthy_results() {
    for failure in temporary_http() {
        assert_healthy_survives(failure);
    }
}

#[test]
fn typed_network_refill_failures_preserve_healthy_results() {
    for failure in temporary_network() {
        assert_healthy_survives(failure);
    }
}

#[test]
fn transient_refill_without_healthy_results_stays_fatal() {
    for failure in temporary_http().into_iter().chain(temporary_network()) {
        let home = tempfile::tempdir().unwrap();
        let app = fixture(false);
        let (provider, transport) =
            provider(home.path(), Some(app.path()), replies(false, failure), 1);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
        assert_eq!(transport.calls.load(Ordering::SeqCst), 4);
        assert!(transport.replies.lock().unwrap().is_empty());
    }
}

#[test]
fn initial_transient_list_failures_stay_fatal() {
    for failure in temporary_http().into_iter().chain(temporary_network()) {
        let home = tempfile::tempdir().unwrap();
        let (provider, transport) = provider(home.path(), None, vec![failure], 3);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn permanent_or_malformed_refill_failure_invalidates_healthy_projection() {
    let http = [301, 302, 400, 401, 403, 404, 407, 422, 600]
        .into_iter()
        .map(|status| Reply::Http(status, "permanent".into()));
    let failures = http.chain([
        Reply::Http(200, "not JSON".into()),
        Reply::Http(200, "{}".into()),
        Reply::Io(ErrorKind::PermissionDenied),
        Reply::Io(ErrorKind::InvalidData),
        Reply::Io(ErrorKind::Other),
        Reply::Unknown,
    ]);
    for failure in failures {
        let home = tempfile::tempdir().unwrap();
        let app = fixture(true);
        let (provider, transport) =
            provider(home.path(), Some(app.path()), replies(true, failure), 3);
        let conn = catalog();
        assert!(provider
            .enumerate(&env_at(&conn, home.path()), None)
            .is_err());
        assert!(provider.validated_chats().is_err());
        assert_eq!(transport.calls.load(Ordering::SeqCst), 5);
        assert!(transport.replies.lock().unwrap().is_empty());
    }
}

#[test]
fn initial_http_failure_keeps_its_existing_error_text() {
    let home = tempfile::tempdir().unwrap();
    let (provider, transport) = provider(
        home.path(),
        None,
        vec![Reply::Http(429, "synthetic body".into())],
        3,
    );
    let conn = catalog();
    let error = provider
        .enumerate(&env_at(&conn, home.path()), None)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "claude.ai session list failed (HTTP 429): synthetic body"
    );
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
}
