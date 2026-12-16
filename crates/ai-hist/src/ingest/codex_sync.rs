//! Codex rollout sync orchestration (walk, skip/backfill decisions, and state persistence).

use super::*;

struct CodexBackfillFlags {
    repair_user_messages: bool,
    fidelity: bool,
    raw_facts: bool,
    fork_replay: bool,
    state_markers: bool,
}

impl CodexBackfillFlags {
    fn from_state(state: &Map<String, Value>) -> Self {
        let has_v7 = state.contains_key("codex_rollouts_v7");
        let has_v6 = state.contains_key("codex_rollouts_v6");
        let has_v5 = state.contains_key("codex_rollouts_v5");
        let has_v4 = state.contains_key("codex_rollouts_v4");
        Self {
            repair_user_messages: !has_v7 && !has_v6 && !has_v5 && !has_v4,
            fidelity: fidelity_backfill_pending(state, CODEX_FIDELITY_GENERATION_KEY),
            raw_facts: raw_facts_backfill_pending(state, CODEX_RAW_MESSAGE_FACTS_KEY),
            fork_replay: state
                .get(CODEX_FORK_REPLAY_KEY)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                < CODEX_FORK_REPLAY_GENERATION,
            state_markers: state
                .get(CODEX_STATE_MARKER_KEY)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                < CODEX_STATE_MARKER_GENERATION,
        }
    }
}

struct CodexSyncCtx<'a> {
    conn: &'a Connection,
    repairs: &'a SweepRepairs,
    coverage: &'a mut SweepCoverage,
    touched: &'a mut HashSet<String>,
    flags: CodexBackfillFlags,
    cwds: HashMap<String, String>,
    branches: HashMap<String, String>,
    seen: Map<String, Value>,
    walked_every_known_root: bool,
    unreadable: Vec<String>,
    inserted: usize,
    scanned: usize,
    events: usize,
}

pub(super) fn sync_codex_rollouts_with_repairs_and_coverage(
    conn: &Connection,
    state: &mut Map<String, Value>,
    root: &Path,
    repairs: &SweepRepairs,
    coverage: &mut SweepCoverage,
    touched: &mut HashSet<String>,
    paths: Option<&path_scope::PathScope>,
) -> Result<CodexRolloutWalk> {
    let flags = CodexBackfillFlags::from_state(state);
    let cwds = load_state_string_map(state, "codex_session_cwds");
    let branches = load_state_string_map(state, "codex_session_branches");
    let seen = state
        .get("codex_rollouts_v7")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for retired in [
        "codex_rollouts",
        "codex_rollout_user_messages_v2",
        "codex_rollouts_v4",
        "codex_rollouts_v5",
    ] {
        state.remove(retired);
    }

    let roots = [root.join("sessions"), root.join("archived_sessions")];
    let known_roots: Vec<bool> = roots
        .iter()
        .map(|r| state_names_files_under(&seen, r))
        .collect();

    let mut ctx = CodexSyncCtx {
        conn,
        repairs,
        coverage,
        touched,
        flags,
        cwds,
        branches,
        seen,
        walked_every_known_root: true,
        unreadable: Vec::new(),
        inserted: 0,
        scanned: 0,
        events: 0,
    };

    for (index, root) in roots.into_iter().enumerate() {
        ctx.sync_root(state, &root, known_roots[index], paths)?;
    }
    ctx.finish(state)
}

impl CodexSyncCtx<'_> {
    fn sync_root(
        &mut self,
        state: &mut Map<String, Value>,
        root: &Path,
        known_here: bool,
        paths: Option<&path_scope::PathScope>,
    ) -> Result<()> {
        self.walked_every_known_root &= scoped_files::codex_root_complete(paths, root, known_here);
        if !root.exists() {
            if known_here {
                self.walked_every_known_root = false;
            }
            return Ok(());
        }
        let (rollouts, _complete) = scoped_files::codex_rollouts_for_root(root, paths)?;
        if known_here {
            let missing = scoped_files::codex_unobserved(&self.seen, root, &rollouts, paths);
            if !forget_unobserved_paths(state, &mut self.seen, "codex_rollouts_v7", missing) {
                self.walked_every_known_root = false;
            }
        }
        for rollout in capture_files("codex", rollouts) {
            check_capture_cancelled()?;
            self.process_rollout(&rollout)?;
        }
        Ok(())
    }

    fn process_rollout(&mut self, rollout: &Path) -> Result<()> {
        let key = rollout.to_string_lossy().to_string();
        let stamp = file_stamp(rollout)?;
        let record = self.seen.get(&key).and_then(Value::as_object).cloned();
        let stamp_unchanged = record
            .as_ref()
            .is_some_and(|r| r.get("stamp").and_then(Value::as_str) == Some(stamp.as_str()));
        if stamp_unchanged && self.try_skip_unchanged(rollout, &key, record.as_ref())? {
            return Ok(());
        }
        if !transcript_is_readable(rollout) {
            self.unreadable.push(key);
            return Ok(());
        }
        let Some(meta) = read_codex_session_meta(rollout)? else {
            self.seen.insert(key, json!({ "stamp": stamp }));
            return Ok(());
        };
        self.scanned += 1;
        self.ingest_rollout(rollout, &meta, record.as_ref(), stamp_unchanged)?;
        self.seen.insert(
            key,
            json!({
                "stamp": stamp,
                "session": meta.session_id,
                "subagent": meta.is_subagent,
                "state_markers": CODEX_STATE_MARKER_GENERATION,
                CODEX_IMAGE_CAPTURE_KEY: true,
            }),
        );
        Ok(())
    }

    fn try_skip_unchanged(
        &mut self,
        rollout: &Path,
        key: &str,
        record: Option<&Map<String, Value>>,
    ) -> Result<bool> {
        let recorded_session = record
            .and_then(|r| r.get("session"))
            .and_then(Value::as_str);
        let recorded_subagent = record
            .and_then(|r| r.get("subagent"))
            .and_then(Value::as_bool)
            == Some(true);
        let promoted_to_root = if recorded_subagent {
            if let Some(session_id) = recorded_session {
                codex_subagent::repair_recorded_codex_subagent(
                    self.conn,
                    rollout,
                    session_id,
                    &mut self.cwds,
                    &mut self.branches,
                )?
            } else {
                false
            }
        } else {
            false
        };
        let reclassified = self.backfill_unchanged_continuity(
            rollout,
            recorded_session.is_some(),
            recorded_subagent,
            promoted_to_root,
        )?;
        if reclassified || promoted_to_root {
            return Ok(false);
        }
        let Some(id) = recorded_session else {
            return Ok(true);
        };
        if self.repairs.contains("codex", id)
            || (self.flags.fork_replay
                && crate::continuity::codex_evidence_names_fork(self.conn, key)?)
            || images::rollout_owes_capture(record, self.flags.state_markers)
        {
            return Ok(false);
        }
        let has_evidence = codex_session_evidence_exists(self.conn, id)?;
        let lacks_fidelity =
            self.flags.fidelity && tool_results_lack_fidelity(self.conn, "codex", id)?;
        let lacks_raw_facts =
            self.flags.raw_facts && events_lack_raw_facts(self.conn, "codex", id)?;
        Ok(has_evidence && !lacks_fidelity && !lacks_raw_facts)
    }

    fn backfill_unchanged_continuity(
        &self,
        rollout: &Path,
        has_recorded_session: bool,
        recorded_subagent: bool,
        promoted_to_root: bool,
    ) -> Result<bool> {
        if !has_recorded_session || codex_continuity_evidence_exists(self.conn, rollout)? {
            return Ok(false);
        }
        let reclassified = !recorded_subagent
            && read_codex_session_meta(rollout)?.is_some_and(|meta| meta.is_subagent);
        if !reclassified && !promoted_to_root {
            crate::continuity::capture_codex_rollout(self.conn, rollout)?;
        }
        Ok(reclassified)
    }

    fn should_resume(
        &self,
        meta: &CodexSessionMeta,
        record: Option<&Map<String, Value>>,
        stamp_unchanged: bool,
    ) -> Result<bool> {
        if self.flags.repair_user_messages
            || stamp_unchanged
            || self.flags.fidelity
            || self.flags.raw_facts
            || self.flags.fork_replay
            || self.repairs.contains("codex", &meta.session_id)
        {
            return Ok(false);
        }
        let same_session = record
            .and_then(|r| r.get("session"))
            .and_then(Value::as_str)
            == Some(meta.session_id.as_str());
        let same_kind = record
            .and_then(|r| r.get("subagent"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
            == meta.is_subagent;
        Ok(
            same_session
                && same_kind
                && codex_session_evidence_exists(self.conn, &meta.session_id)?,
        )
    }

    fn ingest_rollout(
        &mut self,
        rollout: &Path,
        meta: &CodexSessionMeta,
        record: Option<&Map<String, Value>>,
        stamp_unchanged: bool,
    ) -> Result<()> {
        let write = SweepWrite::begin(self.conn)?;
        if meta.is_subagent {
            self.cwds.remove(&meta.session_id);
            self.branches.remove(&meta.session_id);
            cleanup_codex_subagent_history(self.conn, &meta.session_id)?;
        } else {
            self.cwds.insert(meta.session_id.clone(), meta.cwd.clone());
            if let Some(branch) = &meta.git_branch {
                self.branches
                    .insert(meta.session_id.clone(), branch.clone());
            }
            self.touched.insert(meta.session_id.clone());
        }
        let resume = self.should_resume(meta, record, stamp_unchanged)?;
        let outcome = if self.flags.repair_user_messages {
            repair_codex_rollout_user_messages(self.conn, rollout, meta)
        } else {
            ingest_codex_rollout_at_locator(self.conn, rollout, meta, resume)
        };
        let cleanup = meta
            .is_subagent
            .then(|| cleanup_codex_subagent_registration(self.conn, &meta.session_id));
        let outcome = match outcome {
            Ok(outcome) => {
                if let Some(cleanup) = cleanup {
                    cleanup?;
                }
                outcome
            }
            Err(error) => {
                drop(write);
                if meta.is_subagent {
                    let _ = cleanup_codex_subagent_history(self.conn, &meta.session_id);
                    let _ = cleanup_codex_subagent_registration(self.conn, &meta.session_id);
                }
                return Err(error);
            }
        };
        crate::continuity::capture_codex_rollout(self.conn, rollout)?;
        self.coverage
            .note_read("codex", &meta.session_id, outcome.from_start);
        self.inserted += outcome.prompts;
        self.events += outcome.events;
        if meta.is_subagent {
            if let Some(parent) = meta.parent_session_id.as_deref() {
                record_codex_delegation(self.conn, parent, meta, rollout)?;
            }
        } else {
            upsert_codex_root_catalog(self.conn, rollout, meta, &outcome)?;
        }
        write.commit()
    }

    fn finish(mut self, state: &mut Map<String, Value>) -> Result<CodexRolloutWalk> {
        state.insert(
            "codex_session_cwds".to_string(),
            Value::Object(
                self.cwds
                    .iter()
                    .map(|(k, v)| (k.clone(), json!(v)))
                    .collect::<Map<_, _>>(),
            ),
        );
        state.insert(
            "codex_session_branches".to_string(),
            Value::Object(
                self.branches
                    .iter()
                    .map(|(k, v)| (k.clone(), json!(v)))
                    .collect::<Map<_, _>>(),
            ),
        );
        state.remove("codex_rollouts_v3");
        self.unreadable.retain(|key| self.seen.contains_key(key));
        if !forget_unobserved_paths(state, &mut self.seen, "codex_rollouts_v7", self.unreadable) {
            self.walked_every_known_root = false;
        }
        state.insert("codex_rollouts_v7".to_string(), Value::Object(self.seen));
        if self.walked_every_known_root {
            record_fidelity_backfill(state, CODEX_FIDELITY_GENERATION_KEY);
        }
        crate::continuity::reconcile(self.conn, "codex")?;
        record_raw_facts_backfill(
            state,
            CODEX_RAW_MESSAGE_FACTS_KEY,
            self.walked_every_known_root,
        );
        if self.walked_every_known_root {
            state.insert(
                CODEX_FORK_REPLAY_KEY.to_string(),
                json!(CODEX_FORK_REPLAY_GENERATION),
            );
            state.insert(
                CODEX_STATE_MARKER_KEY.to_string(),
                json!(CODEX_STATE_MARKER_GENERATION),
            );
        }
        if self.repairs.repairs_all() && !self.walked_every_known_root {
            self.coverage.note_unread();
        }
        if self.scanned > 0 {
            output::note(format_args!(
                "  [codex-rollouts] scanned {} files; +{} prompts, +{} events",
                self.scanned, self.inserted, self.events
            ));
        }
        Ok((self.cwds, self.branches, self.inserted))
    }
}

fn upsert_codex_root_catalog(
    conn: &Connection,
    rollout: &Path,
    meta: &CodexSessionMeta,
    outcome: &CodexIngestOutcome,
) -> Result<()> {
    let Some(first) = outcome.first_ts else {
        return Ok(());
    };
    upsert_session_inner(
        conn,
        &SessionCatalogRow {
            session_id: &meta.session_id,
            source: "codex",
            cwd: Some(&meta.cwd),
            git_branch: meta.git_branch.as_deref(),
            first_ts: first,
            last_ts: outcome.last_ts.unwrap_or(first),
            last_assistant_text: outcome.last_assistant_text.as_deref(),
            raw_path: Some(&rollout.to_string_lossy()),
        },
        ActivityWindow::Expand,
        meta.repo_url.as_deref(),
    )?;
    if outcome.from_start && (outcome.first_prompt.is_some() || outcome.saw_fork_replay) {
        conn.execute(
            "UPDATE sessions SET first_prompt = ? \
             WHERE source = 'codex' AND session_id = ?",
            params![outcome.first_prompt, meta.session_id],
        )?;
    } else if !outcome.from_start && outcome.first_prompt.is_some() {
        conn.execute(
            "UPDATE sessions SET first_prompt = ? \
             WHERE source = 'codex' AND session_id = ? \
               AND first_prompt IS NULL",
            params![outcome.first_prompt, meta.session_id],
        )?;
    }
    if outcome.saw_fork_replay && outcome.last_assistant_text.is_none() {
        conn.execute(
            "UPDATE sessions SET last_assistant_text = NULL \
             WHERE source = 'codex' AND session_id = ?",
            params![meta.session_id],
        )?;
    }
    Ok(())
}
