use super::*;
use serde_json::json;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

const CHAT_UUID: &str = "11111111-1111-4111-8111-111111111111";
const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";

fn cache() -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":[
            {"uuid":CHAT_UUID,"workspace_session_id":"cse_chat","name":"Retained Chat title","updated_at":"2026-12-26T00:00:00Z"},
            {"uuid":HEALTHY_UUID,"workspace_session_id":"cse_healthy","updated_at":"2026-12-25T00:00:00Z"}
        ]}]}}}]}
    }))
}

fn listing() -> Value {
    json!({"data":[
        {"id":"cse_chat","title":"Code fallback title","last_event_at":"2026-12-01T00:00:00Z"},
        {"id":"cse_code","title":"Genuine Code","last_event_at":"2026-12-02T00:00:00Z"}
    ],"next_cursor":null})
}

fn profile() -> Value {
    json!({"organization":{"uuid":"org-test"}})
}

fn metadata(id: &str, uuid: &str) -> Value {
    json!({"id":id,"tags":[format!("bard-conversation:{uuid}")]})
}

#[test]
fn temporary_detail_failure_does_not_overwrite_a_saved_chat_catalog_row() {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = cache();
    let conn = catalog();
    let options = DiscoverOptions {
        scope: SessionScope::Remote,
        ..Default::default()
    };
    let rows = || {
        list_session_catalog(
            &conn,
            &CatalogListOptions {
                scope: SessionScope::Remote,
                ..Default::default()
            },
        )
        .unwrap()
    };
    for detail in [
        (200, metadata("cse_chat", CHAT_UUID).to_string()),
        (503, "temporary".into()),
    ] {
        let transport = Arc::new(ScriptedTransport::new(vec![
            (200, listing().to_string()),
            (200, profile().to_string()),
            detail,
            (200, metadata("cse_healthy", HEALTHY_UUID).to_string()),
        ]));
        let provider = ClaudeWebProvider::new(
            credentials.clone(),
            "https://api.example.test".into(),
            transport.clone(),
            None,
        )
        .with_app_data(vec![app.path().into()]);
        let providers: Vec<Box<dyn ShallowSessionProvider>> = vec![Box::new(provider)];
        discover_sessions_with_providers(&env_at(&conn, home.path()), &options, &providers, |_| {})
            .unwrap();
        let saved = rows();
        assert_eq!(saved.len(), 3);
        let chat = saved
            .iter()
            .find(|row| row.session_id == "cse_chat")
            .unwrap();
        assert_eq!(
            chat.raw_path,
            Some(format!("https://claude.ai/chat/{CHAT_UUID}"))
        );
        assert_eq!(chat.title.as_deref(), Some("Retained Chat title"));
        assert_eq!(chat.first_prompt.as_deref(), Some("Retained Chat title"));
        let code = saved
            .iter()
            .find(|row| row.session_id == "cse_code")
            .unwrap();
        assert_eq!(
            code.raw_path.as_deref(),
            Some("https://claude.ai/code/cse_code")
        );
        let healthy = saved
            .iter()
            .find(|row| row.session_id == "cse_healthy")
            .unwrap();
        assert_eq!(
            healthy.raw_path,
            Some(format!("https://claude.ai/chat/{HEALTHY_UUID}"))
        );
        assert_eq!(transport.calls.lock().unwrap().len(), 4);
    }
}

fn request_path(stream: &mut TcpStream) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut bytes = Vec::new();
    let mut buffer = [0; 1024];
    while !bytes.windows(4).any(|part| part == b"\r\n\r\n") {
        let count = stream.read(&mut buffer).unwrap();
        assert!(count != 0 && bytes.len() + count <= 16_384);
        bytes.extend_from_slice(&buffer[..count]);
    }
    String::from_utf8(bytes)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .into()
}

fn truncated_denial_server(
    status: u16,
) -> (
    String,
    Arc<AtomicBool>,
    std::thread::JoinHandle<Vec<String>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let control = stop.clone();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut paths = Vec::new();
        while !control.load(Ordering::SeqCst) && Instant::now() < deadline {
            let mut stream = match listener.accept() {
                Ok((stream, _)) => stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                Err(error) => panic!("synthetic listener failed: {error}"),
            };
            let path = request_path(&mut stream);
            let (code, body, extra) = if path.starts_with("/v1/code/sessions?") {
                (200, listing().to_string(), 0)
            } else if path == "/api/oauth/profile" {
                (200, profile().to_string(), 0)
            } else if path.ends_with("/cse_chat") {
                (status, "{}".into(), 128)
            } else {
                (200, metadata("cse_healthy", HEALTHY_UUID).to_string(), 0)
            };
            let response = format!("HTTP/1.1 {code} Synthetic\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len() + extra);
            let _ = stream.write_all(response.as_bytes());
            paths.push(path);
        }
        paths
    });
    (base, stop, server)
}

#[test]
fn truncated_http_denials_remain_fatal_despite_healthy_sibling_candidates() {
    for status in [401, 403, 302] {
        let home = tempfile::tempdir().unwrap();
        let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
        let app = cache();
        let (base, stop, server) = truncated_denial_server(status);
        let provider = ClaudeWebProvider::new(credentials, base, UreqClaudeTransport, None)
            .with_app_data(vec![app.path().into()]);
        let conn = catalog();
        let result = provider.enumerate(&env_at(&conn, home.path()), None);
        stop.store(true, Ordering::SeqCst);
        let requests = server.join().unwrap();
        assert!(
            result.is_err(),
            "truncated HTTP {status} became a successful partial enumeration"
        );
        assert!(provider.validated_chats().is_err());
        let error = result.unwrap_err().to_string();
        let prefix = if status == 401 {
            "AUTHENTICATION_EXPIRED:"
        } else {
            "CONNECTOR_FAILURE:"
        };
        assert!(
            error.starts_with(prefix),
            "HTTP {status} lost its denial classification"
        );
        assert_eq!(requests.len(), 3, "no sibling validation after a denial");
    }
}

#[test]
fn a_temporary_failure_for_the_only_listed_chat_refuses_the_pass() {
    let home = tempfile::tempdir().unwrap();
    let credentials = write_claude_credentials(home.path(), FAR_FUTURE_MS);
    let app = super::super::claude_chat::snapshot_tests::cache(json!({
        "clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
        "state":{"data":{"pages":[{"data":[{"uuid":CHAT_UUID,"workspace_session_id":"cse_chat"}]}]}}}]}
    }));
    let transport = Arc::new(ScriptedTransport::new(vec![
        (
            200,
            json!({"data":[{"id":"cse_chat"}],"next_cursor":null}).to_string(),
        ),
        (200, profile().to_string()),
        (503, "temporary".into()),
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
    assert_eq!(transport.calls.lock().unwrap().len(), 3);
}
