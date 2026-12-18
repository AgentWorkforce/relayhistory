//! Claude transcript sweep orchestration (cursor maintenance, skip/backfill decisions, and ingestion).

use super::*;

#[cfg(test)]
thread_local! {
    static REMOVE_BEFORE_PROBE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct ClaudeBackfillFlags {
    fidelity: bool,
    raw_facts: bool,
    reclassify_sidecars: bool,
    attribution: bool,
    delegation: bool,
}

impl ClaudeBackfillFlags {
    fn from_state(state: &Map<String, Value>) -> Self {
        Self {
            fidelity: fidelity_backfill_pending(state, CLAUDE_FIDELITY_GENERATION_KEY),
            raw_facts: raw_facts_backfill_pending(state, CLAUDE_RAW_MESSAGE_FACTS_KEY),
            reclassify_sidecars: state
                .get(CLAUDE_SIDECAR_LAYOUT_KEY)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                < CLAUDE_SIDECAR_LAYOUT_GENERATION,
            attribution: state
                .get(CLAUDE_RECORD_ATTRIBUTION_KEY)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                < CLAUDE_RECORD_ATTRIBUTION_GENERATION,
            delegation: delegation_backfill_pending(state),
        }
    }
}

struct ClaudeSyncCtx<'a> {
    conn: &'a Connection,
    repairs: &'a SweepRepairs,
    flags: ClaudeBackfillFlags,
    read_error: Option<anyhow::Error>,
    walked_every_known_root: bool,
    scanned: usize,
    upserted: usize,
    holding_records: bool,
}

pub(super) fn sync_claude_session_metadata_with_repairs_and_coverage(
    conn: &Connection,
    state: &mut Map<String, Value>,
    root: &Path,
    repairs: &SweepRepairs,
    coverage: &mut SweepCoverage,
    paths: Option<&path_scope::PathScope>,
) -> Result<()> {
    if !claude_full_order::root_present(state, root, repairs, coverage, paths) {
        return Ok(());
    }
    let _claude_write = claude_write_fence::acquire_wait(conn, "claude")?;
    for retired in [
        "claude_sessions",
        "claude_sessions_v2",
        "claude_sessions_v3",
        "claude_sessions_v4",
    ] {
        state.remove(retired);
    }
    let flags = ClaudeBackfillFlags::from_state(state);
    let transcripts = scoped_files::claude_transcript_files_scoped(root, paths)?;
    let mut ctx = ClaudeSyncCtx {
        conn,
        repairs,
        flags,
        read_error: None,
        walked_every_known_root: path_scope::PathScope::walk_is_full(paths, root),
        scanned: 0,
        upserted: 0,
        holding_records: false,
    };
    ctx.retire_missing_cursors(root, paths, &transcripts)?;
    for path in capture_files("claude", transcripts) {
        check_capture_cancelled()?;
        ctx.process_transcript(&path)?;
    }
    ctx.finish(state, root, coverage, paths)
}

impl ClaudeSyncCtx<'_> {
    fn retire_missing_cursors(
        &mut self,
        root: &Path,
        paths: Option<&path_scope::PathScope>,
        transcripts: &[PathBuf],
    ) -> Result<()> {
        let observed: HashSet<String> = transcripts
            .iter()
            .map(|path| path.to_string_lossy().to_string())
            .collect();
        for missing in scoped_files::claude_missing_cursors(self.conn, paths, root, &observed)? {
            if is_claude_workflow_journal(root, Path::new(&missing)) {
                retract_claude_workflow_journal(self.conn, Path::new(&missing))?;
            } else {
                self.walked_every_known_root = false;
            }
            claude_progress::retire_locator(self.conn, &missing)?;
        }
        Ok(())
    }

    fn process_transcript(&mut self, path: &Path) -> Result<()> {
        let transcript_events = claude_transcript_events_exist(self.conn, path)?;
        let indexed = transcript_events || claude_sidecar_evidence_exists(self.conn, path)?;
        let misread_as_sidecar = self.is_misread_as_sidecar(path)?;
        let force_reread = !indexed
            || self.transcript_needs_backfill(path, indexed)?
            || claude_transcript_needs_repair(self.conn, path, self.repairs)?
            || misread_as_sidecar;
        if !force_reread {
            if let Some(skip) = incremental::claude_transcript_unchanged(self.conn, path)? {
                return self.capture_missing_continuity_for_skipped(path, transcript_events, skip);
            }
        }
        let known_before = transcript_cursor::locator_cursor_exists(self.conn, "claude", path)?;
        if !transcript_is_readable(path) {
            return self.handle_unreadable_transcript(path, known_before);
        }
        // A partial initial walk is owed even when its existing rows would
        // otherwise look like a backfill target or a complete transcript.
        let mut may_have_cursor = known_before;
        match claude_progress::retry_changes(|| {
            let result =
                self.try_acquire_primary(path, !indexed, misread_as_sidecar, may_have_cursor);
            // A failed attempt may have published earlier units, even if
            // the next version has shrunk below the acquisition threshold.
            may_have_cursor = true;
            result
        }) {
            Ok(Some(true)) => return Ok(()),
            Ok(Some(false)) => {}
            Ok(None) => {
                self.holding_records = true;
                self.walked_every_known_root = false;
                return Ok(());
            }
            Err(error) if is_acquisition_read_error(&error) => {
                self.note_read_error(path, known_before, error);
                return Ok(());
            }
            Err(error) => return Err(error),
        }
        if force_reread && known_before {
            claude_progress::retire_locator(self.conn, &path.to_string_lossy())?;
        }
        self.scanned += 1;
        self.scan_and_ingest(path, known_before, misread_as_sidecar)
    }

    fn try_acquire_primary(
        &mut self,
        path: &Path,
        new_candidate: bool,
        misread_as_sidecar: bool,
        known_before: bool,
    ) -> Result<bool> {
        #[cfg(test)]
        if REMOVE_BEFORE_PROBE.replace(false) {
            fs::remove_file(path)?;
        }
        if misread_as_sidecar
            || (!known_before
                && cold_read::small_file_len(path)
                    .context(claude_progress::scan::ReadFailure)?
                    .is_some())
        {
            return Ok(false);
        }
        let Some(mut acquired) = claude_progress::acquire(self.conn, path, None, new_candidate)?
        else {
            return Ok(false);
        };
        let (_claude_write, write) = claude_write_fence::begin_sweep(self.conn)?;
        acquired.finalize(self.conn, path, true)?;
        self.upsert_primary(path, &acquired.meta, false, misread_as_sidecar)?;
        self.holding_records |= !acquired.records.in_progress.is_empty();
        self.finish_primary(path, &acquired.meta, false, acquired.continuity)?;
        check_capture_cancelled()?;
        write.commit()?;
        self.scanned += 1;
        Ok(true)
    }

    fn is_misread_as_sidecar(&self, path: &Path) -> Result<bool> {
        Ok(self.flags.reclassify_sidecars
            && !is_claude_sidecar_file(path)
            && claude_delegation_cites(self.conn, path)?)
    }

    fn handle_unreadable_transcript(&mut self, path: &Path, known_before: bool) -> Result<()> {
        self.walked_every_known_root &= !known_before;
        if known_before {
            self.holding_records |= incremental::forget_unread_cursor_unless_held(self.conn, path)?;
        }
        output::note(format_args!(
            "  [claude-sessions] could not open {} (skipped)",
            path.display()
        ));
        Ok(())
    }

    fn transcript_needs_backfill(&self, path: &Path, indexed: bool) -> Result<bool> {
        if self.flags.fidelity && claude_transcript_lacks_tool_result_fidelity(self.conn, path)? {
            return Ok(true);
        }
        if self.flags.raw_facts && claude_transcript_lacks_raw_facts(self.conn, path)? {
            return Ok(true);
        }
        if self.flags.attribution
            && indexed
            && claude_transcript_lacks_signed_thinking(self.conn, path)?
        {
            return Ok(true);
        }
        Ok(self.flags.delegation
            && indexed
            && claude_transcript_lacks_delegation_capture(self.conn, path)?)
    }

    fn capture_missing_continuity_for_skipped(
        &self,
        path: &Path,
        transcript_events: bool,
        skip: incremental::UnchangedClaude,
    ) -> Result<()> {
        if !transcript_events {
            return Ok(());
        }
        let needs_capture = !skip.has_continuity
            || (self.flags.attribution
                && crate::continuity::claude_evidence_lacks_naming_times(self.conn, path)?);
        if needs_capture {
            crate::continuity::capture_claude_transcript(self.conn, path)?;
        }
        Ok(())
    }

    fn scan_and_ingest(
        &mut self,
        path: &Path,
        known_before: bool,
        misread_as_sidecar: bool,
    ) -> Result<()> {
        let locator = path.to_string_lossy().to_string();
        let scan_key = transcript_cursor::CursorKey::Locator {
            source: "claude",
            locator: &locator,
        };
        let mut scan_cursor = transcript_cursor::load_cursor(self.conn, &scan_key)?;
        let mut scan = scan_cursor.claude.clone().unwrap_or_default().scan;
        let scanned = match scan_claude_session_file_resumed(path, &mut scan) {
            Ok(scanned) if scanned.read_nothing_decodable() => {
                claude_progress::retire_locator(self.conn, &locator)?;
                self.note_read_error(path, known_before, anyhow::anyhow!("no record decoded"));
                return Ok(());
            }
            Ok(scanned) => scanned,
            Err(error) if error.is::<CaptureCancelled>() => return Err(error),
            Err(error) => {
                self.note_read_error(path, known_before, error);
                return Ok(());
            }
        };

        let (_claude_write, mut write) = claude_write_fence::begin_sweep(self.conn)?;
        scan_cursor.claude.get_or_insert_with(Default::default).scan = scan;
        transcript_cursor::store_cursor(self.conn, &scan_key, &scan_cursor)?;
        if let Some(meta) = scanned.meta {
            if meta.subagent {
                let (evidence, _) = hydrate::claude_subagent_evidence(path.to_path_buf(), &meta);
                let outcome = hydrate::ingest_claude_subagent_batched(
                    self.conn,
                    &meta.session_id,
                    &evidence,
                    Some(&mut || write.record()),
                )?;
                self.holding_records |= !outcome.in_progress.is_empty();
                write.commit()?;
                return Ok(());
            }
            self.ingest_primary_session(
                path,
                &meta,
                scanned.continuity,
                scanned.superseded,
                misread_as_sidecar,
                &mut write,
            )?;
        }
        write.commit()
    }

    fn note_read_error(&mut self, path: &Path, known_before: bool, error: anyhow::Error) {
        self.walked_every_known_root &= !known_before;
        provider_diagnostics::provider_diagnostic(provider_diagnostics::ProviderSkip {
            source: crate::Source::Claude,
            code: "CLAUDE_TRANSCRIPT_READ_FAILED",
            subject: None,
            what: format_args!("could not read Claude transcript {}", path.display()),
            detail: format_args!("{error:#}"),
        });
        self.read_error.get_or_insert_with(|| {
            error.context(format!(
                "could not read claude transcript {}",
                path.display()
            ))
        });
    }

    fn ingest_primary_session(
        &mut self,
        path: &Path,
        meta: &ClaudeSessionMeta,
        continuity: Option<crate::continuity::ContinuityEvidence>,
        scan_superseded: bool,
        misread_as_sidecar: bool,
        write: &mut SweepWrite<'_>,
    ) -> Result<()> {
        self.upsert_primary(path, meta, scan_superseded, misread_as_sidecar)?;
        let pass = incremental::ingest_claude_transcript_at_locator_batched(
            self.conn,
            path,
            None,
            Some(&mut || write.record()),
        )?;
        self.holding_records |= !pass.in_progress.is_empty();
        if scan_superseded {
            transcript_cursor::forget_locator_cursor(self.conn, "claude", path)?;
        }
        self.finish_primary(path, meta, scan_superseded, continuity)
    }

    fn upsert_primary(
        &self,
        path: &Path,
        meta: &ClaudeSessionMeta,
        scan_superseded: bool,
        misread_as_sidecar: bool,
    ) -> Result<()> {
        if misread_as_sidecar || claude_delegation_cites(self.conn, path)? {
            retract_claude_delegation_evidence(self.conn, path)?;
        }
        upsert_session(
            self.conn,
            &SessionCatalogRow {
                session_id: &meta.session_id,
                source: "claude",
                cwd: meta.cwd.as_deref(),
                git_branch: meta.git_branch.as_deref(),
                first_ts: meta.first_ts,
                last_ts: meta.last_ts,
                last_assistant_text: meta.last_assistant_text.as_deref(),
                raw_path: Some(&path.to_string_lossy()),
            },
        )?;
        if !scan_superseded {
            set_claude_first_prompt(self.conn, meta, path)?;
        }
        Ok(())
    }

    fn finish_primary(
        &mut self,
        path: &Path,
        meta: &ClaudeSessionMeta,
        scan_superseded: bool,
        continuity: Option<crate::continuity::ContinuityEvidence>,
    ) -> Result<()> {
        record_claude_remote_relationship(self.conn, meta, true)?;
        if !scan_superseded {
            crate::continuity::capture_folded(self.conn, path, continuity)?;
        }
        self.upserted += 1;
        Ok(())
    }

    fn finish(
        self,
        state: &mut Map<String, Value>,
        root: &Path,
        coverage: &mut SweepCoverage,
        paths: Option<&path_scope::PathScope>,
    ) -> Result<()> {
        state.insert(
            incremental::CLAUDE_HOLDING_RECORDS_KEY.into(),
            scoped_files::claude_holding_flag(paths, root, self.holding_records, state).into(),
        );
        if self.walked_every_known_root {
            record_fidelity_backfill(state, CLAUDE_FIDELITY_GENERATION_KEY);
            state.insert(
                CLAUDE_SIDECAR_LAYOUT_KEY.into(),
                CLAUDE_SIDECAR_LAYOUT_GENERATION.into(),
            );
            state.insert(CLAUDE_DELEGATION_CAPTURE_KEY.to_string(), json!(1));
        }
        crate::continuity::reconcile(self.conn, "claude")?;
        record_raw_facts_backfill(
            state,
            CLAUDE_RAW_MESSAGE_FACTS_KEY,
            self.walked_every_known_root,
        );
        if self.walked_every_known_root {
            state.insert(
                CLAUDE_RECORD_ATTRIBUTION_KEY.into(),
                CLAUDE_RECORD_ATTRIBUTION_GENERATION.into(),
            );
        }
        if self.repairs.repairs_all() && !self.walked_every_known_root {
            coverage.note_unread();
        }
        if self.scanned > 0 {
            output::note(format_args!(
                "  [claude-sessions] scanned {} files, {} sessions updated",
                self.scanned, self.upserted
            ));
        }
        match self.read_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn is_acquisition_read_error(error: &anyhow::Error) -> bool {
    error.is::<claude_progress::scan::ReadFailure>() || error.is::<std::io::Error>()
}

#[test]
fn vanished_size_probe_does_not_stop_healthy_sibling() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join(".claude/projects/p");
    fs::create_dir_all(&root).unwrap();
    for id in ["a", "b"] {
        let record = json!({"type":"user","sessionId":id,"uuid":"turn",
            "timestamp":"2020-01-01T00:00:00Z","message":{"role":"user","content":id}});
        fs::write(root.join(format!("{id}.jsonl")), format!("{record}\n")).unwrap();
    }
    let db = home.path().join("history.db");
    let store =
        crate::SessionStore::open(crate::StoreOptions::default().db_path(db.clone()).roots(
            crate::ProviderRoots::from_home(home.path().into(), home.path().join("unused.db")),
        ))
        .unwrap();
    REMOVE_BEFORE_PROBE.set(true);
    let report = store
        .sync(crate::SyncOptions::default().sources([crate::Source::Claude]))
        .unwrap();
    assert!(report
        .diagnostics
        .iter()
        .any(|d| d.code == "CLAUDE_TRANSCRIPT_READ_FAILED"
            && d.message.contains("reading Claude transcript metadata")));
    let conn = Connection::open(db).unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM session_events", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}
