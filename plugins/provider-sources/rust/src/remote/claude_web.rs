use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use ai_hist::SessionLocation;
use anyhow::{Context, Result};
use rusqlite::Connection;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::discover::{Candidate, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider};

#[cfg(test)]
use super::{acquire_codex_remote_session, codex_auth_path};
use super::{
    claude_credentials_path, excerpt, string_field, take_fetched, FetchedRows,
    RemoteSessionEvidence, CLAUDE_WEB_CONNECTOR, MAX_LIST_PAGES, MAX_REMOTE_EVIDENCE_BYTES,
};

/// Rows requested per claude.ai listing page (the endpoint's own maximum).
const CLAUDE_PAGE_LIMIT: usize = 100;
const CLAUDE_EVIDENCE_PAGE_LIMIT: usize = 1_000;

// ---------------------------------------------------------------------------
// claude-web
// ---------------------------------------------------------------------------

/// One HTTP response from the claude.ai session-list endpoint.
pub struct ClaudeHttpResponse {
    pub status: u16,
    pub body: String,
}

/// The HTTP side of the claude.ai session listing, abstracted so mapping and
/// pagination are testable without a network.
pub trait ClaudeSessionsTransport: Send + Sync {
    fn get_with_headers(
        &self,
        url: &str,
        bearer_token: &str,
        headers: &[(&str, &str)],
    ) -> Result<ClaudeHttpResponse>;
}

pub(super) struct UreqClaudeTransport;

impl ClaudeSessionsTransport for UreqClaudeTransport {
    fn get_with_headers(
        &self,
        url: &str,
        bearer_token: &str,
        headers: &[(&str, &str)],
    ) -> Result<ClaudeHttpResponse> {
        // Redirects are never followed: ureq would re-send the Authorization
        // header to the redirect target, so a redirecting endpoint could move
        // the stored OAuth token to a host the https-or-loopback guard never
        // saw. A 3xx therefore surfaces as a failed listing, not a hop.
        let agent = ureq::AgentBuilder::new().redirects(0).build();
        let mut request = agent
            .get(url)
            .timeout(std::time::Duration::from_secs(30))
            .set("Authorization", &format!("Bearer {bearer_token}"))
            .set("Content-Type", "application/json")
            .set("anthropic-version", "2023-06-01")
            .set("anthropic-beta", "oauth-2025-04-20");
        for (name, value) in headers {
            request = request.set(name, value);
        }
        match request.call() {
            Ok(response) => bounded_claude_response(response.status(), response),
            Err(ureq::Error::Status(status, response)) => bounded_claude_response(status, response),
            Err(error) => Err(anyhow::Error::from(error).context("claude.ai session list request")),
        }
    }
}

fn bounded_claude_response(status: u16, response: ureq::Response) -> Result<ClaudeHttpResponse> {
    let mut bytes = Vec::new();
    response
        .into_reader()
        .take((MAX_REMOTE_EVIDENCE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= MAX_REMOTE_EVIDENCE_BYTES,
        "Claude response exceeded the 16 MiB response-size limit"
    );
    Ok(ClaudeHttpResponse {
        status,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    })
}

#[cfg(test)]
pub(super) fn acquire_remote_session_at(
    home: &Path,
    source: &str,
    session_id: &str,
) -> Result<RemoteSessionEvidence> {
    match source {
        "claude" => acquire_claude_remote_session_at(
            home,
            session_id,
            &claude_api_base_url(),
            &UreqClaudeTransport,
        ),
        "codex" if codex_auth_path(home).is_file() => acquire_codex_remote_session(session_id),
        "codex" => Ok(RemoteSessionEvidence::CapabilityLimited {
            code: "CONNECTOR_NOT_CONFIGURED",
            message: "codex-cloud is not configured; run `codex login`".to_string(),
        }),
        _ => Ok(RemoteSessionEvidence::CapabilityLimited {
            code: "CONNECTOR_NOT_CONFIGURED",
            message: format!("no remote hydration connector exists for source '{source}'"),
        }),
    }
}

#[cfg(test)]
pub(super) fn acquire_claude_remote_session_at(
    home: &Path,
    session_id: &str,
    base_url: &str,
    transport: &dyn ClaudeSessionsTransport,
) -> Result<RemoteSessionEvidence> {
    acquire_claude_with_cache(home, session_id, base_url, transport, &[], true)
}

mod acquire;
#[cfg(test)]
pub(super) use acquire::acquire_claude_with_cache;
mod native;
#[cfg(not(test))]
use acquire::acquire_claude_with_cache;

/// The Claude OAuth profile response status, as the connector error it
/// stands for.
fn ensure_claude_profile_status(status: u16) -> Result<()> {
    match status {
        200 => Ok(()),
        401 | 403 => anyhow::bail!(
            "AUTHENTICATION_EXPIRED: claude.ai rejected the stored OAuth token (HTTP {})",
            status
        ),
        status => anyhow::bail!("CONNECTOR_FAILURE: Claude OAuth profile failed (HTTP {status})"),
    }
}

/// A Claude teleport-events response status, as the connector error it
/// stands for.
fn ensure_claude_teleport_status(status: u16) -> Result<()> {
    match status {
        200 => Ok(()),
        401 => anyhow::bail!(
            "AUTHENTICATION_EXPIRED: Claude teleport evidence was rejected (HTTP {})",
            status
        ),
        403 => anyhow::bail!(
            "CONNECTOR_FAILURE: Claude teleport evidence was denied; the session may require trusted-device enrollment"
        ),
        404 => anyhow::bail!("SESSION_NOT_FOUND: remote Claude session no longer exists"),
        status => anyhow::bail!(
            "CONNECTOR_FAILURE: Claude teleport evidence failed (HTTP {status})"
        ),
    }
}

pub(super) fn claude_api_base_url() -> String {
    // Deliberately NOT `ANTHROPIC_BASE_URL`: that variable redirects generic
    // Anthropic API traffic (LLM gateways, dev proxies), and following it here
    // would hand the claude.ai OAuth token to whatever host it happens to
    // name. Redirecting the session-list endpoint — and with it the stored
    // credential — must be its own explicit decision.
    let raw = std::env::var("RELAYHISTORY_CLAUDE_API_BASE_URL").unwrap_or_default();
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        "https://api.anthropic.com".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Reject a plaintext listing endpoint. Loopback is exempt so a local mock
/// (or proxy) works without ceremony — the same posture `cloud.rs` takes for
/// `wrangler dev`. Shared by every remote connector that sends a provider
/// credential.
pub(super) fn require_https_or_loopback(base_url: &str) -> Result<()> {
    if base_url.starts_with("https://") {
        return Ok(());
    }
    let rest = base_url
        .strip_prefix("http://")
        .with_context(|| format!("provider base URL must be http(s), got {base_url}"))?;
    let authority = rest.split('/').next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or_default();
    // A bracketed IPv6 authority keeps its colons inside the brackets, so the
    // port split must not run inside them: `[::1]:8787` names `[::1]`.
    let host = match host_port.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or_default(),
        None => host_port.split(':').next().unwrap_or_default(),
    };
    anyhow::ensure!(
        matches!(host, "localhost" | "127.0.0.1" | "::1"),
        "refusing to send a provider credential over plain http:// to {base_url}; use an https:// endpoint (plain http is accepted only for loopback)"
    );
    Ok(())
}

/// The claude.ai OAuth token as the Claude Code CLI stores it.
struct ClaudeOauth {
    access_token: String,
    expires_at_ms: Option<i64>,
}

fn load_claude_oauth(path: &Path) -> Result<ClaudeOauth> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("could not read claude.ai credentials at {}", path.display()))?;
    let value: Value = serde_json::from_str(&raw)
        .with_context(|| format!("claude.ai credentials at {} are not JSON", path.display()))?;
    let oauth = value
        .get("claudeAiOauth")
        .with_context(|| format!("no claudeAiOauth entry in {}", path.display()))?;
    let access_token = string_field(oauth, "accessToken")
        .with_context(|| format!("no claudeAiOauth.accessToken in {}", path.display()))?;
    Ok(ClaudeOauth {
        access_token,
        expires_at_ms: oauth.get("expiresAt").and_then(Value::as_i64),
    })
}

/// Is this a claude.ai code-session id (`session_…` / `cse_…`)?
pub(super) fn is_claude_web_session_id(id: &str) -> bool {
    let rest = id
        .strip_prefix("session_")
        .or_else(|| id.strip_prefix("cse_"));
    match rest {
        Some(rest) if !rest.is_empty() => rest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'),
        _ => false,
    }
}

/// Map one session object from `GET /v1/code/sessions` into a catalog row,
/// or `None` when the entry is not a remote coding session we should index
/// (a malformed id, or a Remote Control bridge mirroring a *local* session).
pub(super) fn map_claude_web_session(value: &Value) -> Option<(Candidate, ShallowSession)> {
    let id = string_field(value, "id").filter(|id| is_claude_web_session_id(id))?;
    // `environment_kind: "bridge"` is a Remote Control view of a session that
    // runs in a local terminal. Its evidence is local, not remote; the local
    // transcript adapter already covers it.
    if string_field(value, "environment_kind").as_deref() == Some("bridge") {
        return None;
    }
    let created_at = string_field(value, "created_at");
    let last_event_at = string_field(value, "last_event_at");
    let first_activity_ms = created_at.as_deref().and_then(crate::parse_iso_ms);
    let last_activity_ms = last_event_at
        .as_deref()
        .and_then(crate::parse_iso_ms)
        .or(first_activity_ms);
    let repo_url = value
        .pointer("/config/sources")
        .and_then(Value::as_array)
        .and_then(|sources| {
            sources
                .iter()
                .find(|source| string_field(source, "type").as_deref() == Some("git_repository"))
        })
        .and_then(|source| string_field(source, "url"));
    let stamp = format!(
        "web:{}",
        last_event_at
            .or(created_at)
            .unwrap_or_else(|| "unknown".to_string())
    );
    let session = ShallowSession {
        source: "claude".into(),
        session_id: id.clone(),
        // The listing's title is the only human-readable identifier the
        // endpoint offers; claude.ai derives it from the opening prompt.
        // Bounded like every stored excerpt.
        first_prompt: string_field(value, "title").map(|title| excerpt(&title)),
        first_activity_ms,
        last_activity_ms,
        repo_url,
        raw_path: Some(format!("https://claude.ai/code/{id}")),
        discovery_state: "shallow".into(),
        ..Default::default()
    };
    let candidate = Candidate {
        source: "claude",
        locator: id.clone(),
        session_id: Some(id),
        recency_hint_ms: last_activity_ms,
        stamp,
    };
    Some((candidate, session))
}

mod provider;
pub use provider::ClaudeWebProvider;

pub(super) fn urlencode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

pub(super) fn excerpt_one_line(raw: &str) -> String {
    let flattened = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = flattened.chars().take(200).collect();
    if flattened.chars().count() > 200 {
        out.push('…');
    }
    out
}

fn cached_chats(roots: &[PathBuf], organization: &str) -> Result<Vec<super::claude_chat::Chat>> {
    let mut chats = BTreeMap::<String, super::claude_chat::Chat>::new();
    for root in roots {
        for chat in super::claude_chat::read(root, organization)? {
            match chats.get(&chat.session_id) {
                Some(old) if old.uuid != chat.uuid => {
                    anyhow::bail!("EVIDENCE_PARTIAL: conflicting Claude Chat container mappings")
                }
                Some(old) if (old.updated_ms, old.excluded) >= (chat.updated_ms, chat.excluded) => {
                }
                _ => {
                    chats.insert(chat.session_id.clone(), chat);
                }
            }
        }
    }
    Ok(chats.into_values().filter(|chat| !chat.excluded).collect())
}
fn validate_chat(
    chat: &super::claude_chat::Chat,
    base: &str,
    transport: &dyn ClaudeSessionsTransport,
    token: &str,
    org: &str,
) -> Result<Option<Value>> {
    let response = transport.get_with_headers(
        &format!("{base}/v1/code/sessions/{}", chat.session_id),
        token,
        &[("x-organization-uuid", org)],
    )?;
    if response.status == 404 {
        return Ok(None);
    }
    ensure_claude_teleport_status(response.status)?;
    let payload: Value = serde_json::from_str(&response.body)?;
    let metadata = payload.get("response_shape").unwrap_or(&payload);
    anyhow::ensure!(
        metadata.get("id").and_then(Value::as_str) == Some(&chat.session_id),
        "PERMISSION_DENIED: Claude metadata names another native session"
    );
    let binding = format!("bard-conversation:{}", chat.uuid);
    anyhow::ensure!(
        metadata
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|tags| {
                let bindings: Vec<_> = tags
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|tag| tag.starts_with("bard-conversation:"))
                    .collect();
                bindings == [binding.as_str()]
            }),
        "PERMISSION_DENIED: Claude chat cache does not match the provider's native session binding"
    );
    // Intentionally retain only the non-secret metadata used for discovery.
    Ok(Some(
        serde_json::json!({"last_event_at":metadata.get("last_event_at")}),
    ))
}

#[cfg(test)]
mod desktop_integration_smoke {
    use super::*;
    /// Explicit opt-in only. Credentials are supplied in a caller-owned private
    /// temporary home; this test never reads an ambient provider login.
    #[test]
    #[ignore]
    fn authorized_chat_provider_roundtrip() {
        let home = PathBuf::from(
            std::env::var_os("CLAUDE_CHAT_TEST_HOME").expect("explicit credential home"),
        );
        let app = PathBuf::from(
            std::env::var_os("CLAUDE_CHAT_TEST_APP").expect("explicit app data root"),
        );
        let id = std::env::var("CLAUDE_CHAT_TEST_SESSION").expect("explicit session");
        let provider = ClaudeWebProvider::new(
            claude_credentials_path(&home),
            claude_api_base_url(),
            UreqClaudeTransport,
            None,
        )
        .with_app_data(vec![app.clone()]);
        let conn = Connection::open_in_memory().unwrap();
        let env = DiscoveryEnv::with_roots(&conn, home.clone(), home.join("unused.db"));
        let candidates = provider.enumerate(&env, None).unwrap();
        let c = candidates
            .iter()
            .find(|c| c.locator == id)
            .expect("chat must be discovered from Desktop and validated remotely");
        let shallow = provider
            .read_shallow(&env.scan(), None, c)
            .unwrap()
            .unwrap();
        assert!(shallow
            .raw_path
            .as_ref()
            .unwrap()
            .starts_with("https://claude.ai/chat/"));
        let evidence = acquire_claude_with_cache(
            &home,
            &id,
            &claude_api_base_url(),
            &UreqClaudeTransport,
            std::slice::from_ref(&app),
            true,
        )
        .unwrap();
        // Desktop adopts container UUIDs for a native tail; the completed cache
        // already carries the canonical cloud session ID.
        let RemoteSessionEvidence::Normalized(normalized) = &evidence else {
            panic!("Claude evidence expected")
        };
        println!(
            "Discovered Chat URL: {}; source records: {}",
            shallow.raw_path.as_ref().unwrap(),
            normalized.records.len()
        );
        let normalized =
            ai_hist::sources::normalize_source_evidence("claude", &id, evidence).unwrap();
        let serialized = serde_json::to_string(&normalized).unwrap();
        let expected = super::super::claude_chat::proof::visible(
            &app,
            &std::env::var("CLAUDE_CHAT_TEST_ORG").expect("explicit test organization"),
            shallow
                .raw_path
                .as_ref()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap(),
        )
        .unwrap();
        let captured = tempfile::tempdir_in(&home).unwrap();
        let read =
            super::native::proof::intake_and_read(&normalized, captured.path(), &id).unwrap();
        let observed = read
            .messages
            .iter()
            .flat_map(|message| &message.blocks)
            .filter(|block| block.kind == ai_hist::BlockKind::Text)
            .filter_map(|block| {
                let role = match &block.role {
                    ai_hist::Role::User => "user",
                    ai_hist::Role::Assistant => "assistant",
                    _ => return None,
                };
                Some((role.to_owned(), block.text.clone()?))
            })
            .collect();
        let matched = super::super::claude_chat::proof::verify(&expected, observed).unwrap();
        println!("Ordered visible/native public-read text turns matched: {matched}");
        assert!(serialized.contains("RELAY_CHAT_INJECTION_TEST_20261224_A"));
        assert!(serialized.contains("RELAY_CHAT_INJECTION_ACK_A"));
        assert!(serialized.contains("Agent Relay"));
        println!("Normalized history records: {}; normalized session events: {}; injection and acknowledgement preserved: true", normalized.records.iter().filter(|r|r.kind==ai_hist::EvidenceKind::History).count(), normalized.records.iter().filter(|r|r.kind==ai_hist::EvidenceKind::SessionEvent).count());
    }
}

#[cfg(test)]
mod exclusion_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn newer_exclusions_survive_union_before_discovery_filtering() {
        let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_excluded","updated_at":"2026-12-23T08:00:00Z"});
        for exclusion in ["is_archived", "is_temporary"] {
            let mut excluded = active.clone();
            excluded["updated_at"] = json!("2026-12-24T08:00:00Z");
            excluded[exclusion] = json!(true);
            let snapshot = |rows: Value| {
                super::super::claude_chat::snapshot_tests::cache(
                    json!({"clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org"}],"state":{"data":{"pages":[{"data":rows}]}}}]}}),
                )
            };
            let old = snapshot(json!([active]));
            let newer = snapshot(json!([excluded]));
            for roots in [
                vec![old.path().into(), newer.path().into()],
                vec![newer.path().into(), old.path().into()],
            ] {
                assert!(cached_chats(&roots, "org").unwrap().is_empty());
            }
            for rows in [json!([active, excluded]), json!([excluded, active])] {
                let joined = snapshot(rows);
                assert!(cached_chats(&[joined.path().into()], "org")
                    .unwrap()
                    .is_empty());
            }
        }
    }
}
