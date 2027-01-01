use super::*;
use std::collections::BTreeSet;

#[derive(Default)]
struct CodePager {
    cursor: Option<String>,
    used_pages: usize,
    done: bool,
}

#[derive(Debug, thiserror::Error)]
#[error("claude.ai session list failed (HTTP {status}): {excerpt}")]
struct CodeListFailure {
    status: u16,
    excerpt: String,
}

fn temporary_code_list(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<CodeListFailure>()
        .is_some_and(|failure| matches!(failure.status, 408 | 429 | 500..=599))
        || temporary_chat_transport(error)
}

/// Shallow adapter over the claude.ai/code session list.
pub struct ClaudeWebProvider {
    credentials_path: PathBuf,
    base_url: String,
    transport: Box<dyn ClaudeSessionsTransport>,
    limit: Option<usize>,
    fetched: FetchedRows,
    app_data: Vec<PathBuf>,
    enumeration: std::sync::Mutex<()>,
    projection: std::sync::Mutex<Option<Vec<ValidatedClaudeChat>>>,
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
            enumeration: std::sync::Mutex::new(()),
            projection: std::sync::Mutex::new(None),
        }
    }

    /// Metadata from the last successful enumeration, without I/O. No value
    /// exists before enumeration or after a failed enumeration. This grants
    /// no registration, activation, upload or native-send authority.
    pub fn validated_chats(&self) -> Result<Vec<ValidatedClaudeChat>> {
        self.projection
            .lock()
            .map_err(|_| anyhow::anyhow!("projection unavailable"))?
            .clone()
            .context("projection requires a successful enumeration")
    }

    /// Include Claude Desktop chats from the explicitly shared app data roots.
    /// These contain conversation content; cookies and app credentials are never read.
    /// The native session mapping is checked with the authenticated provider API.
    pub fn with_app_data(mut self, roots: Vec<PathBuf>) -> Self {
        self.app_data = roots;
        self
    }
}

impl ClaudeWebProvider {
    fn begin_enumeration(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        // Serialize writers without holding the projection lock over I/O.
        // An accessor during a pass sees no projection instead of old authority.
        let guard = self
            .enumeration
            .lock()
            .map_err(|_| anyhow::anyhow!("enumeration unavailable"))?;
        *self
            .projection
            .lock()
            .map_err(|_| anyhow::anyhow!("projection unavailable"))? = None;
        Ok(guard)
    }

    fn append_code_pages(
        &self,
        token: &str,
        pager: &mut CodePager,
        candidates: &mut Vec<Candidate>,
        rows: &mut BTreeMap<String, ShallowSession>,
        withheld: &BTreeSet<String>,
    ) -> Result<()> {
        while pager.used_pages < MAX_LIST_PAGES && !pager.done {
            if pager.used_pages > 0 && self.limit.is_some_and(|limit| candidates.len() >= limit) {
                break;
            }
            let page_limit = match self.limit {
                Some(limit) => limit
                    .saturating_sub(candidates.len())
                    .clamp(1, CLAUDE_PAGE_LIMIT),
                None => CLAUDE_PAGE_LIMIT,
            };
            let mut url = format!("{}/v1/code/sessions?limit={page_limit}", self.base_url);
            if let Some(cursor) = pager.cursor.as_deref() {
                url.push_str("&cursor=");
                url.push_str(&urlencode(cursor));
            }
            pager.used_pages += 1;
            let response = self.transport.get_with_headers(&url, token, &[])?;
            match response.status {
                200 => {}
                401 | 403 => anyhow::bail!(
                    "claude.ai rejected the stored OAuth token (HTTP {}); run the Claude Code CLI once to refresh your sign-in",
                    response.status
                ),
                status => {
                    return Err(CodeListFailure {
                        status,
                        excerpt: excerpt_one_line(&response.body),
                    }
                    .into())
                }
            }
            let payload: Value = serde_json::from_str(&response.body)
                .context("claude.ai session list returned unparseable JSON")?;
            let page = payload
                .get("data")
                .and_then(Value::as_array)
                .context("claude.ai session list response has no data array")?;
            for entry in page {
                if let Some((candidate, session)) = map_claude_web_session(entry) {
                    // Preserve an already validated Chat row and count only
                    // distinct, eligible sessions toward the host's limit.
                    if withheld.contains(&candidate.locator)
                        || rows.contains_key(&candidate.locator)
                    {
                        continue;
                    }
                    rows.insert(candidate.locator.clone(), session);
                    candidates.push(candidate);
                }
            }
            pager.cursor = string_field(&payload, "next_cursor");
            pager.done = pager.cursor.is_none() || page.is_empty();
        }
        Ok(())
    }

    fn append_optional_code_pages(
        &self,
        token: &str,
        pager: &mut CodePager,
        candidates: &mut Vec<Candidate>,
        rows: &mut BTreeMap<String, ShallowSession>,
        withheld: &BTreeSet<String>,
    ) -> Result<()> {
        match self.append_code_pages(token, pager, candidates, rows, withheld) {
            Err(error) if !candidates.is_empty() && temporary_code_list(&error) => {
                // The refill is best effort only after healthy discovery. Do
                // not retry or expose the upstream error body in the warning.
                eprintln!("Claude Desktop Chat discovery partial: optional session-list refill temporarily unavailable; authenticated Code sessions and validated chats remain available");
                Ok(())
            }
            result => result,
        }
    }

    fn append_cached_chats(
        &self,
        token: &str,
        candidates: &mut Vec<Candidate>,
        rows: &mut BTreeMap<String, ShallowSession>,
        projection: &mut Vec<ValidatedClaudeChat>,
    ) -> Result<BTreeSet<String>> {
        let limit = self
            .limit
            .unwrap_or(CLAUDE_PAGE_LIMIT)
            .min(CLAUDE_PAGE_LIMIT);
        if limit == 0 {
            return Ok(BTreeSet::new());
        }
        let response = self.transport.get_with_headers(
            &format!("{}/api/oauth/profile", self.base_url),
            token,
            &[],
        )?;
        ensure_claude_profile_status(response.status)?;
        let profile: Value = serde_json::from_str(&response.body)?;
        let org = profile
            .pointer("/organization/uuid")
            .and_then(Value::as_str)
            .filter(|org| !org.trim().is_empty())
            .context("CONNECTOR_FAILURE: Claude profile omitted organization")?;
        let mut chats = match cached_chats(&self.app_data, org) {
            Ok(chats) => chats,
            Err(error) if rows.is_empty() => return Err(error),
            Err(_) => {
                eprintln!("Claude Desktop Chat discovery unavailable: conversation cache is unreadable; authenticated Code sessions remain available");
                return Ok(BTreeSet::new());
            }
        };
        chats.sort_by_key(|chat| std::cmp::Reverse(chat.updated_ms));
        chats.truncate(CLAUDE_PAGE_LIMIT);
        let mut validated = 0;
        let mut withheld = BTreeSet::new();
        for chat in chats {
            let listed = rows.contains_key(&chat.session_id);
            // Refresh listed chats even after the quota for additional chats
            // is full. The Code list may retain an older activity stamp.
            if !listed && validated == limit {
                continue;
            }
            let metadata =
                match validate_chat(&chat, &self.base_url, self.transport.as_ref(), token, org) {
                    Ok(Some(metadata)) => metadata,
                    Ok(None) => continue,
                    Err(error) if error.is::<TemporaryChatValidation>() => {
                        // A known Chat must not downgrade to its Code-list
                        // fallback when its current binding is unverified.
                        rows.remove(&chat.session_id);
                        candidates.retain(|candidate| candidate.locator != chat.session_id);
                        withheld.insert(chat.session_id);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
            let remote_updated = metadata
                .get("last_event_at")
                .and_then(Value::as_str)
                .and_then(crate::parse_iso_ms);
            projection.push(super::projection::checked(&chat.session_id, org));
            merge_cached_chat(&chat, remote_updated, candidates, rows);
            if !listed {
                validated += 1;
            }
        }
        Ok(withheld)
    }
}

fn merge_cached_chat(
    chat: &super::super::claude_chat::Chat,
    remote_updated: Option<i64>,
    candidates: &mut Vec<Candidate>,
    rows: &mut BTreeMap<String, ShallowSession>,
) {
    let locator = chat.session_id.clone();
    let mut row = rows.remove(&locator).unwrap_or_default();
    let chat_at = chat.updated_ms.into_iter().chain(remote_updated).max();
    let at = row.last_activity_ms.into_iter().chain(chat_at).max();
    let chat_stamp = format!(
        "chat:{}:{:?}:{:?}",
        chat.uuid, chat.updated_ms, remote_updated
    );
    let stamp = candidates
        .iter()
        .find(|candidate| candidate.locator == locator)
        .map(|candidate| format!("{}|{chat_stamp}", candidate.stamp))
        .unwrap_or(chat_stamp);
    row.source = "claude".into();
    row.session_id = locator.clone();
    if let Some(title) = chat.title.as_deref().map(excerpt) {
        row.title = Some(title.clone());
        row.first_prompt = Some(title);
    }
    row.first_activity_ms = row
        .first_activity_ms
        .into_iter()
        .chain(chat.created_ms)
        .min();
    row.last_activity_ms = at;
    row.raw_path = Some(format!("https://claude.ai/chat/{}", chat.uuid));
    row.discovery_state = "shallow".into();
    rows.insert(locator.clone(), row);
    candidates.retain(|candidate| candidate.locator != locator);
    candidates.push(Candidate {
        source: "claude",
        locator: locator.clone(),
        session_id: Some(locator),
        recency_hint_ms: at,
        stamp,
    });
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
            observation.discovery_state != "full",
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
        let _enumeration = self.begin_enumeration()?;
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
        let mut pager = CodePager::default();
        self.append_code_pages(
            &oauth.access_token,
            &mut pager,
            &mut candidates,
            &mut rows,
            &BTreeSet::new(),
        )?;
        let mut projection = Vec::new();
        if !self.app_data.is_empty() {
            let withheld = self.append_cached_chats(
                &oauth.access_token,
                &mut candidates,
                &mut rows,
                &mut projection,
            )?;
            if !withheld.is_empty() {
                // Reuse only the remaining Code page budget. Cached Chats
                // have already had their single validation pass.
                self.append_optional_code_pages(
                    &oauth.access_token,
                    &mut pager,
                    &mut candidates,
                    &mut rows,
                    &withheld,
                )?;
                anyhow::ensure!(!candidates.is_empty(), TemporaryChatValidation);
                eprintln!("Claude Desktop Chat discovery partial: {} temporary metadata failures; authenticated Code sessions and validated chats remain available", withheld.len());
            }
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
        *self
            .projection
            .lock()
            .map_err(|_| anyhow::anyhow!("projection unavailable"))? = Some(projection);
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
