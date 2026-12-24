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
    acquire_claude_with_cache(home, session_id, base_url, transport, &[])
}

fn acquire_claude_with_cache(
    home: &Path,
    session_id: &str,
    base_url: &str,
    transport: &dyn ClaudeSessionsTransport,
    app_data: &[PathBuf],
) -> Result<RemoteSessionEvidence> {
    let credentials_path = claude_credentials_path(home);
    if !credentials_path.is_file() {
        return Ok(RemoteSessionEvidence::CapabilityLimited {
            code: "CONNECTOR_NOT_CONFIGURED",
            message: "claude-web is not configured; sign in with Claude Code or set RELAYHISTORY_CLAUDE_CREDENTIALS".to_string(),
        });
    }
    anyhow::ensure!(
        is_claude_web_session_id(session_id),
        "INVALID_ARGUMENT: remote Claude session id is malformed"
    );
    require_https_or_loopback(base_url)?;
    let oauth = load_claude_oauth(&credentials_path)?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if oauth.expires_at_ms.is_some_and(|expires| expires <= now_ms) {
        anyhow::bail!("AUTHENTICATION_EXPIRED: the stored claude.ai OAuth token has expired; run Claude Code once to refresh it");
    }

    // Claude Code itself resolves the organization this way before calling
    // teleport-events. Both interfaces are private implementation contracts,
    // so parser failures are explicit rather than treated as empty evidence.
    let profile_url = format!("{base_url}/api/oauth/profile");
    let profile = transport.get_with_headers(&profile_url, &oauth.access_token, &[])?;
    ensure_claude_profile_status(profile.status)?;
    anyhow::ensure!(
        profile.body.len() <= MAX_REMOTE_EVIDENCE_BYTES,
        "CONNECTOR_FAILURE: Claude OAuth profile exceeded the response-size limit"
    );
    let profile_json: Value = serde_json::from_str(&profile.body)
        .context("CONNECTOR_FAILURE: Claude OAuth profile returned malformed JSON")?;
    let org_uuid = profile_json
        .pointer("/organization/uuid")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .context("CONNECTOR_FAILURE: Claude OAuth profile omitted organization.uuid")?;

    let chat = cached_chats(app_data, org_uuid)?
        .into_iter()
        .find(|c| c.session_id == session_id);
    if let Some(chat) = &chat {
        validate_chat(chat, base_url, transport, &oauth.access_token, org_uuid)?;
    }
    let mut records = Vec::new();
    let mut native_sequences = Vec::new();
    let mut cursor: Option<String> = None;
    let mut source_bytes = profile.body.len();
    // Unified Claude Chat/Cowork sessions expose the native event stream,
    // but have no teleport transcript. Switch only on the first 404: an
    // authentication failure or a later missing page must never look like
    // a complete transcript from a different transport.
    let mut native_events = false;
    for _ in 0..MAX_LIST_PAGES {
        let endpoint = if native_events {
            "events"
        } else {
            "teleport-events"
        };
        let mut url = format!(
            "{base_url}/v1/code/sessions/{session_id}/{endpoint}?limit={CLAUDE_EVIDENCE_PAGE_LIMIT}"
        );
        if let Some(value) = cursor.as_deref() {
            url.push_str("&cursor=");
            url.push_str(&urlencode(value));
        }
        let mut response = transport.get_with_headers(
            &url,
            &oauth.access_token,
            &[("x-organization-uuid", org_uuid)],
        )?;
        if response.status == 404 && cursor.is_none() && !native_events {
            native_events = true;
            source_bytes = source_bytes.saturating_add(response.body.len());
            response = transport.get_with_headers(
                &format!("{base_url}/v1/code/sessions/{session_id}/events?limit={CLAUDE_EVIDENCE_PAGE_LIMIT}"),
                &oauth.access_token,
                &[("x-organization-uuid", org_uuid)],
            )?;
        }
        ensure_claude_teleport_status(response.status)?;
        source_bytes = source_bytes.saturating_add(response.body.len());
        anyhow::ensure!(
            source_bytes <= MAX_REMOTE_EVIDENCE_BYTES,
            "CONNECTOR_FAILURE: remote Claude evidence exceeded the 16 MiB response-size limit"
        );
        let payload: Value = serde_json::from_str(&response.body)
            .context("CONNECTOR_FAILURE: Claude teleport evidence returned malformed JSON")?;
        let page = payload
            .get("data")
            .and_then(Value::as_array)
            .context("CONNECTOR_FAILURE: Claude teleport evidence response has no data array")?;
        for entry in page {
            let record = entry
                .get("payload")
                .filter(|value| value.is_object())
                .context(
                    "CONNECTOR_FAILURE: Claude teleport evidence contains a malformed record",
                )?;
            let mut record = record.clone();
            if native_events && record.get("timestamp").is_none() {
                // Native user/tool messages can carry their only timestamp
                // in the event envelope. Preserve that provider time rather
                // than invent a capture-time timestamp for old messages.
                if let Some(timestamp) = entry.get("created_at").filter(|v| v.is_string()) {
                    record["timestamp"] = timestamp.clone();
                }
            }
            if native_events {
                native_sequences.push(
                    entry
                        .get("sequence_num")
                        .and_then(|v| {
                            v.as_u64().or_else(|| {
                                v.as_str()
                                    .filter(|s| {
                                        !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
                                    })
                                    .and_then(|s| s.parse().ok())
                            })
                        })
                        .context("CONNECTOR_FAILURE: Claude native event omitted sequence_num")?,
                );
            }
            records.push(record);
        }
        cursor = string_field(&payload, "next_cursor");
        if cursor.is_none() {
            if native_events {
                let mut ordered: Vec<_> = native_sequences.into_iter().zip(records).collect();
                ordered.sort_by_key(|(sequence, _)| *sequence);
                records = ordered.into_iter().map(|(_, record)| record).collect();
            }
            if let Some(chat) = &chat {
                records = super::claude_chat::merge(chat, records)?;
            }
            if chat.is_some() {
                for record in &mut records {
                    let named = record
                        .get("sessionId")
                        .or_else(|| record.get("session_id"))
                        .and_then(Value::as_str);
                    anyhow::ensure!(named.is_none_or(|id|id==session_id || super::claude_chat::valid_uuid(id)), "CONNECTOR_FAILURE: native Claude chat record names another cloud session");
                    if named.is_some() {
                        let object = record
                            .as_object_mut()
                            .context("malformed native Claude record")?;
                        object.remove("session_id");
                        object.insert("sessionId".into(), Value::String(session_id.into()));
                    }
                }
            }
            let encoded = serde_json::to_vec(&records)?;
            anyhow::ensure!(
                encoded.len() <= MAX_REMOTE_EVIDENCE_BYTES,
                "EVIDENCE_PARTIAL: combined Claude chat history exceeded the evidence-size limit"
            );
            let transport = if chat.is_some() {
                "chat"
            } else if native_events {
                "events"
            } else {
                "teleport"
            };
            let source_stamp = format!("{transport}:{:x}", Sha256::digest(&encoded));
            return Ok(RemoteSessionEvidence::ClaudeFull {
                records,
                source_stamp,
                source_bytes: source_bytes as i64,
            });
        }
    }
    anyhow::bail!("EVIDENCE_PARTIAL: Claude teleport evidence exceeded the 100-page bound")
}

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

/// Shallow adapter over the claude.ai/code session list.
pub struct ClaudeWebProvider {
    credentials_path: PathBuf,
    base_url: String,
    transport: Box<dyn ClaudeSessionsTransport>,
    limit: Option<usize>,
    fetched: FetchedRows,
    app_data: Vec<PathBuf>,
}

impl ClaudeWebProvider {
    pub fn new(
        credentials_path: PathBuf,
        base_url: String,
        transport: impl ClaudeSessionsTransport + 'static,
        limit: Option<usize>,
    ) -> Self {
        Self {
            credentials_path,
            base_url,
            transport: Box::new(transport),
            limit,
            fetched: FetchedRows::default(),
            app_data: Vec::new(),
        }
    }

    /// Include Claude Desktop chats from the explicitly shared app data roots.
    /// These contain conversation content; cookies and app credentials are never read.
    /// The native session mapping is checked with the authenticated provider API.
    pub fn with_app_data(mut self, roots: Vec<PathBuf>) -> Self {
        self.app_data = roots;
        self
    }
}

impl ShallowSessionProvider for ClaudeWebProvider {
    fn check_available(&self, _home: &Path) -> Result<()> {
        anyhow::ensure!(
            self.credentials_path.is_file(),
            "CONNECTOR_NOT_CONFIGURED: Claude credentials unavailable"
        );
        Ok(())
    }

    fn acquire(
        &self,
        home: &Path,
        observation: &ai_hist::observations::SessionObservation,
    ) -> Result<RemoteSessionEvidence> {
        acquire_claude_with_cache(
            home,
            &observation.key.session_id,
            &self.base_url,
            self.transport.as_ref(),
            &self.app_data,
        )
    }

    fn connector_id(&self) -> &str {
        CLAUDE_WEB_CONNECTOR
    }
    fn source(&self) -> &'static str {
        "claude"
    }

    fn location(&self) -> SessionLocation {
        SessionLocation::Remote
    }

    fn enumerate(
        &self,
        _env: &DiscoveryEnv<'_>,
        _requested_limit: Option<usize>,
    ) -> Result<Vec<Candidate>> {
        require_https_or_loopback(&self.base_url)?;
        let oauth = load_claude_oauth(&self.credentials_path)?;
        if let Some(expires_at_ms) = oauth.expires_at_ms {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis() as i64)
                .unwrap_or_default();
            anyhow::ensure!(
                expires_at_ms > now_ms,
                "the stored claude.ai OAuth token has expired; run the Claude Code CLI once to refresh it"
            );
        }
        let mut candidates = Vec::new();
        let mut rows = BTreeMap::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_LIST_PAGES {
            let page_limit = match self.limit {
                Some(limit) => limit
                    .saturating_sub(candidates.len())
                    .clamp(1, CLAUDE_PAGE_LIMIT),
                None => CLAUDE_PAGE_LIMIT,
            };
            let mut url = format!("{}/v1/code/sessions?limit={page_limit}", self.base_url);
            if let Some(cursor) = cursor.as_deref() {
                url.push_str("&cursor=");
                url.push_str(&urlencode(cursor));
            }
            let response = self
                .transport
                .get_with_headers(&url, &oauth.access_token, &[])?;
            match response.status {
                200 => {}
                401 | 403 => anyhow::bail!(
                    "claude.ai rejected the stored OAuth token (HTTP {}); run the Claude Code CLI once to refresh your sign-in",
                    response.status
                ),
                status => anyhow::bail!(
                    "claude.ai session list failed (HTTP {status}): {}",
                    excerpt_one_line(&response.body)
                ),
            }
            let payload: Value = serde_json::from_str(&response.body)
                .context("claude.ai session list returned unparseable JSON")?;
            let page = payload
                .get("data")
                .and_then(Value::as_array)
                .context("claude.ai session list response has no data array")?;
            for entry in page {
                if let Some((candidate, session)) = map_claude_web_session(entry) {
                    rows.insert(candidate.locator.clone(), session);
                    candidates.push(candidate);
                }
            }
            cursor = string_field(&payload, "next_cursor");
            let done = cursor.is_none()
                || page.is_empty()
                || self.limit.is_some_and(|limit| candidates.len() >= limit);
            if done {
                break;
            }
        }
        if !self.app_data.is_empty() {
            let response = self.transport.get_with_headers(
                &format!("{}/api/oauth/profile", self.base_url),
                &oauth.access_token,
                &[],
            )?;
            ensure_claude_profile_status(response.status)?;
            let profile: Value = serde_json::from_str(&response.body)?;
            let org = profile
                .pointer("/organization/uuid")
                .and_then(Value::as_str)
                .context("CONNECTOR_FAILURE: Claude profile omitted organization")?;
            for chat in cached_chats(&self.app_data, org)? {
                if rows.contains_key(&chat.session_id) {
                    continue;
                }
                let metadata = validate_chat(
                    &chat,
                    &self.base_url,
                    self.transport.as_ref(),
                    &oauth.access_token,
                    org,
                )?;
                let remote_updated = metadata
                    .get("last_event_at")
                    .and_then(Value::as_str)
                    .and_then(crate::parse_iso_ms);
                let at = chat.updated_ms.into_iter().chain(remote_updated).max();
                let locator = chat.session_id.clone();
                let title = chat.title.as_deref().map(excerpt);
                let stamp = format!("chat:{}:{}", chat.uuid, at.unwrap_or_default());
                rows.insert(
                    locator.clone(),
                    ShallowSession {
                        source: "claude".into(),
                        session_id: locator.clone(),
                        title: title.clone(),
                        first_prompt: title,
                        first_activity_ms: chat.created_ms,
                        last_activity_ms: at,
                        raw_path: Some(format!("https://claude.ai/chat/{}", chat.uuid)),
                        discovery_state: "shallow".into(),
                        ..Default::default()
                    },
                );
                candidates.push(Candidate {
                    source: "claude",
                    locator: locator.clone(),
                    session_id: Some(locator),
                    recency_hint_ms: at,
                    stamp,
                });
            }
        }
        if !self.app_data.is_empty() {
            candidates.sort_by(|a, b| {
                b.recency_hint_ms
                    .cmp(&a.recency_hint_ms)
                    .then(a.locator.cmp(&b.locator))
            });
            if let Some(limit) = self.limit {
                candidates.truncate(limit);
            }
        }
        *self
            .fetched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = rows;
        Ok(candidates)
    }

    fn read_shallow(
        &self,
        _scan: &ScanEnv<'_>,
        _catalog: Option<&Connection>,
        candidate: &Candidate,
    ) -> Result<Option<ShallowSession>> {
        Ok(take_fetched(&self.fetched, &candidate.locator))
    }
}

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
                Some(old) if old.updated_ms >= chat.updated_ms => {}
                _ => {
                    chats.insert(chat.session_id.clone(), chat);
                }
            }
        }
    }
    Ok(chats.into_values().collect())
}
fn validate_chat(
    chat: &super::claude_chat::Chat,
    base: &str,
    transport: &dyn ClaudeSessionsTransport,
    token: &str,
    org: &str,
) -> Result<Value> {
    let response = transport.get_with_headers(
        &format!("{base}/v1/code/sessions/{}", chat.session_id),
        token,
        &[("x-organization-uuid", org)],
    )?;
    ensure_claude_teleport_status(response.status)?;
    let payload: Value = serde_json::from_str(&response.body)?;
    let metadata = payload.get("response_shape").unwrap_or(&payload);
    let binding = format!("bard-conversation:{}", chat.uuid);
    anyhow::ensure!(
        metadata
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|tags| tags.iter().any(|tag| tag.as_str() == Some(&binding))),
        "PERMISSION_DENIED: Claude chat cache does not match the provider's native session binding"
    );
    // Intentionally retain only the non-secret metadata used for discovery.
    Ok(serde_json::json!({"last_event_at":metadata.get("last_event_at")}))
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
            &[app],
        )
        .unwrap();
        // Desktop adopts container UUIDs for a native tail; the completed cache
        // already carries the canonical cloud session ID.
        let RemoteSessionEvidence::ClaudeFull { records, .. } = &evidence else {
            panic!("Claude evidence expected")
        };
        println!(
            "Discovered Chat URL: {}; source records: {}",
            shallow.raw_path.unwrap(),
            records.len()
        );
        let normalized =
            ai_hist::sources::normalize_source_evidence("claude", &id, evidence).unwrap();
        let serialized = serde_json::to_string(&normalized).unwrap();
        assert!(serialized.contains("RELAY_CHAT_INJECTION_TEST_20261224_A"));
        assert!(serialized.contains("RELAY_CHAT_INJECTION_ACK_A"));
        assert!(serialized.contains("Agent Relay"));
        println!("Normalized history records: {}; normalized session events: {}; injection and acknowledgement preserved: true", normalized.records.iter().filter(|r|r.kind==ai_hist::EvidenceKind::History).count(), normalized.records.iter().filter(|r|r.kind==ai_hist::EvidenceKind::SessionEvent).count());
    }
}
