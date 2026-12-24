use super::*;

pub(crate) fn acquire_claude_with_cache(
    home: &Path,
    session_id: &str,
    base_url: &str,
    transport: &dyn ClaudeSessionsTransport,
    app_data: &[PathBuf],
    native_scope_allowed: bool,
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

    let (records, native_events, source_bytes) = fetch_records(
        base_url,
        session_id,
        transport,
        &oauth.access_token,
        org_uuid,
        profile.body.len(),
    )?;
    if native_events {
        anyhow::ensure!(native_scope_allowed, "EVIDENCE_PARTIAL: native container evidence cannot replace a previously full observation");
        // Read Desktop only after the complete teleport interface is unavailable.
        // Cache supplies discovery/binding, never history records or cutoffs.
        let chat = cached_chats(app_data, org_uuid)?
            .into_iter()
            .find(|c| c.session_id == session_id);
        if let Some(chat) = chat {
            anyhow::ensure!(
                validate_chat(&chat, base_url, transport, &oauth.access_token, org_uuid)?.is_some(),
                "SESSION_NOT_FOUND: remote Claude Chat no longer exists"
            );
        }
        return native::evidence(records, session_id, source_bytes);
    }
    let encoded = serde_json::to_vec(&records)?;
    Ok(RemoteSessionEvidence::ClaudeFull {
        records,
        source_stamp: format!("teleport:{:x}", Sha256::digest(&encoded)),
        source_bytes: source_bytes as i64,
    })
}

fn fetch_records(
    base: &str,
    session: &str,
    transport: &dyn ClaudeSessionsTransport,
    token: &str,
    org: &str,
    mut source_bytes: usize,
) -> Result<(Vec<Value>, bool, usize)> {
    let api = SessionApi {
        base,
        session,
        transport,
        token,
        org,
    };
    let mut records = Vec::new();
    let mut native_records = Vec::new();
    let mut seen_cursors = std::collections::BTreeSet::new();
    let mut cursor: Option<String> = None;
    let mut native = false;
    for _ in 0..MAX_LIST_PAGES {
        let response = api.event_page(cursor.as_deref(), &mut native, &mut source_bytes)?;
        let payload: Value = serde_json::from_str(&response.body)
            .context("CONNECTOR_FAILURE: Claude evidence returned malformed JSON")?;
        let page = payload
            .get("data")
            .and_then(Value::as_array)
            .context("CONNECTOR_FAILURE: Claude evidence response has no data array")?;
        for entry in page {
            let (record, sequence) = native::event_record(entry, native)?;
            if let Some(sequence) = sequence {
                native_records.push((sequence, entry.clone(), record));
            } else {
                records.push(record);
            }
        }
        cursor = if native {
            native::terminal_cursor(&payload, page.len())?
        } else {
            string_field(&payload, "next_cursor")
        };
        if let Some(cursor) = &cursor {
            anyhow::ensure!(
                seen_cursors.insert(cursor.clone()),
                "EVIDENCE_PARTIAL: repeated Claude pagination cursor"
            );
        }
        if cursor.is_none() {
            if native {
                records = native::ordered(native_records)?;
            }
            return Ok((records, native, source_bytes));
        }
    }
    anyhow::bail!("EVIDENCE_PARTIAL: Claude evidence exceeded the 100-page bound")
}

struct SessionApi<'a> {
    base: &'a str,
    session: &'a str,
    transport: &'a dyn ClaudeSessionsTransport,
    token: &'a str,
    org: &'a str,
}
impl SessionApi<'_> {
    fn event_page(
        &self,
        cursor: Option<&str>,
        native: &mut bool,
        source_bytes: &mut usize,
    ) -> Result<ClaudeHttpResponse> {
        let Self {
            base,
            session,
            transport,
            token,
            org,
        } = *self;
        let endpoint = if *native { "events" } else { "teleport-events" };
        let mut url = format!(
            "{base}/v1/code/sessions/{session}/{endpoint}?limit={CLAUDE_EVIDENCE_PAGE_LIMIT}"
        );
        if let Some(cursor) = cursor {
            url.push_str("&cursor=");
            url.push_str(&urlencode(cursor));
        }
        let mut response =
            transport.get_with_headers(&url, token, &[("x-organization-uuid", org)])?;
        // Only the first missing teleport page permits fallback, never auth failures or later missing pages.
        if response.status == 404 && cursor.is_none() && !*native {
            *native = true;
            *source_bytes = source_bytes.saturating_add(response.body.len());
            response = transport.get_with_headers(
                &format!(
                    "{base}/v1/code/sessions/{session}/events?limit={CLAUDE_EVIDENCE_PAGE_LIMIT}"
                ),
                token,
                &[("x-organization-uuid", org)],
            )?;
        }
        ensure_claude_teleport_status(response.status)?;
        *source_bytes = source_bytes.saturating_add(response.body.len());
        anyhow::ensure!(
            *source_bytes <= MAX_REMOTE_EVIDENCE_BYTES,
            "CONNECTOR_FAILURE: remote Claude evidence exceeded the 16 MiB response-size limit"
        );
        Ok(response)
    }
}
