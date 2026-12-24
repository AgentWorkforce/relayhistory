use super::*;

pub(super) fn acquire_claude_with_cache(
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
    let (records, native_events, source_bytes) = fetch_records(
        base_url,
        session_id,
        transport,
        &oauth.access_token,
        org_uuid,
        profile.body.len(),
    )?;
    complete_evidence(
        records,
        chat.as_ref(),
        session_id,
        native_events,
        source_bytes,
    )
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
    let mut sequences = Vec::new();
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
            let (record, sequence) = event_record(entry, native)?;
            records.push(record);
            if let Some(sequence) = sequence {
                sequences.push(sequence);
            }
        }
        cursor = string_field(&payload, "next_cursor");
        if cursor.is_none() {
            if native {
                let mut ordered: Vec<_> = sequences.into_iter().zip(records).collect();
                ordered.sort_by_key(|(sequence, _)| *sequence);
                records = ordered.into_iter().map(|(_, record)| record).collect();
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

fn event_record(entry: &Value, native: bool) -> Result<(Value, Option<u64>)> {
    let mut record = entry
        .get("payload")
        .filter(|value| value.is_object())
        .context("CONNECTOR_FAILURE: Claude evidence contains a malformed record")?
        .clone();
    if !native {
        return Ok((record, None));
    }
    if record.get("timestamp").is_none() {
        // Keep the provider's envelope time, never capture time.
        if let Some(timestamp) = entry.get("created_at").filter(|v| v.is_string()) {
            record["timestamp"] = timestamp.clone();
        }
    }
    let sequence = entry
        .get("sequence_num")
        .and_then(sequence_number)
        .context("CONNECTOR_FAILURE: Claude native event omitted sequence_num")?;
    Ok((record, Some(sequence)))
}
fn sequence_number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| {
        value
            .as_str()
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse().ok())
    })
}

fn complete_evidence(
    mut records: Vec<Value>,
    chat: Option<&super::super::claude_chat::Chat>,
    session_id: &str,
    native_events: bool,
    source_bytes: usize,
) -> Result<RemoteSessionEvidence> {
    if let Some(chat) = chat {
        records = super::super::claude_chat::merge(chat, records)?;
        canonicalize_chat_records(&mut records, session_id)?;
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
    Ok(RemoteSessionEvidence::ClaudeFull {
        records,
        source_stamp,
        source_bytes: source_bytes as i64,
    })
}
fn canonicalize_chat_records(records: &mut [Value], session_id: &str) -> Result<()> {
    for record in records {
        let named = record
            .get("sessionId")
            .or_else(|| record.get("session_id"))
            .and_then(Value::as_str);
        anyhow::ensure!(
            named.is_none_or(|id| id == session_id || super::super::claude_chat::valid_uuid(id)),
            "CONNECTOR_FAILURE: native Claude chat record names another cloud session"
        );
        if named.is_some() {
            let object = record
                .as_object_mut()
                .context("malformed native Claude record")?;
            object.remove("session_id");
            object.insert("sessionId".into(), Value::String(session_id.into()));
        }
    }
    Ok(())
}
