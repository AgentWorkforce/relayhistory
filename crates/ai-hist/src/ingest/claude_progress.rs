//! Durable first acquisition of a large primary Claude transcript.

use super::transcript_cursor::{
    load_cursor, store_cursor, CursorKey, IncrementalPass, TranscriptCursorState,
};
use super::*;

mod abandon;
pub(super) use abandon::retire_locator;
mod generation;
mod identities;
use identities::{has_events, Identities};
mod order;
pub(super) mod prompts;
use generation::{Prefix, Version};
pub(super) mod scan;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Progress {
    version: Version,
    /// Authenticate every byte used by the metadata fold before reusing it.
    /// Earlier cursor documents used sampled windows alone.
    #[serde(default)]
    prefix: Prefix,
    restarting: bool,
    #[serde(default)]
    resetting_order: bool,
    #[serde(default)]
    abandonment: Option<abandon::Reason>,
    scan_done: bool,
    decoded: bool,
    undecodable: bool,
    records: i64,
    oversized_records: i64,
    deferral_overflowed: bool,
    identities: Option<Identities>,
    records_done: bool,
    complete_order: bool,
    /// Whether the first record transaction inherited canonical events.
    /// Older cursors fall back to their restart flag.
    #[serde(default)]
    order_constrained: Option<bool>,
    order: Option<order::Position>,
    #[serde(default)]
    order_repair: Option<order::Repair>,
    order_verified: bool,
    order_started: bool,
    order_done: bool,
    revision: i64,
    #[serde(default)]
    prompt_generation: i64,
}

pub(super) fn slice_limit(records: usize, bytes: u64) -> bool {
    records >= JSONL_CHUNK_LINES || bytes >= 4 * 1024 * 1024
}

pub(super) struct Acquired {
    pub meta: ClaudeSessionMeta,
    pub continuity: Option<crate::continuity::ContinuityEvidence>,
    pub records: IncrementalPass,
    pub cursor: TranscriptCursorState,
    version: Version,
}

impl Acquired {
    /// Called inside the caller's completion transaction. Cancellation before
    /// this transaction leaves the completed walks available for retry.
    pub(super) fn finalize(
        &mut self,
        conn: &Connection,
        path: &Path,
        keep_locator: bool,
    ) -> Result<()> {
        self.version.verify(path)?;
        let locator = path.to_string_lossy();
        if let Some(claude) = self.cursor.claude.as_mut() {
            claude.first_acquisition = None;
        }
        if keep_locator {
            store_cursor(conn, &locator_key(&locator), &self.cursor)
        } else {
            transcript_cursor::forget_locator_cursor(conn, "claude", path)
        }
    }
}

fn locator_key(locator: &str) -> CursorKey<'_> {
    CursorKey::Locator {
        source: "claude",
        locator,
    }
}

fn restart(
    conn: &Connection,
    path: &Path,
    key: &CursorKey<'_>,
    version: Version,
    prompt_generation: i64,
    measured: &mut IncrementalPass,
) -> Result<(TranscriptCursorState, Progress)> {
    let mut cursor = TranscriptCursorState::default();
    let mut progress = Progress::new(version, true);
    progress.prompt_generation = prompt_generation;
    let tx = crate::store::immediate_transaction(conn)?;
    progress.resetting_order = !order::clear_batch(&tx, &path.to_string_lossy())?;
    publish(&tx, key, &mut cursor, &progress, path)?;
    check_capture_cancelled()?;
    tx.commit()?;
    measured.rotated = true;
    Ok((cursor, progress))
}

fn head(conn: &Connection) -> Result<i64> {
    Ok(cached_query_row(
        conn,
        "SELECT version FROM observation_clock WHERE singleton=1",
        [],
        |row| row.get(0),
    )?)
}

fn publish(
    conn: &Connection,
    key: &CursorKey<'_>,
    cursor: &mut TranscriptCursorState,
    progress: &Progress,
    path: &Path,
) -> Result<()> {
    progress
        .prefix
        .current_version(&progress.version)
        .verify(path)?;
    save_position(conn, key, cursor, progress)
}

fn save_position(
    conn: &Connection,
    key: &CursorKey<'_>,
    cursor: &mut TranscriptCursorState,
    progress: &Progress,
) -> Result<()> {
    cursor
        .claude
        .get_or_insert_with(Default::default)
        .first_acquisition = Some(progress.clone());
    store_cursor(conn, key, cursor)
}

/// Run bounded metadata and record walks under the caller's Claude writer
/// fence. Callers still complete the catalog, continuity and hydration
/// checkpoints in their normal transactions. Small files, sidecars and
/// transcripts touching pre-existing evidence keep their normal acquisition
/// and order-conflict behavior.
pub(super) fn acquire(
    conn: &Connection,
    path: &Path,
    expected_session: Option<&str>,
    new_candidate: bool,
) -> Result<Option<Acquired>> {
    let Some(mut walk) = Acquisition::open(conn, path, expected_session, new_candidate)? else {
        return Ok(None);
    };
    loop {
        check_capture_cancelled()?;
        if let Some(reason) = walk.progress.abandonment {
            abandon::drain(
                conn,
                &path.to_string_lossy(),
                &mut walk.cursor,
                &walk.progress,
            )?;
            return walk.abandoned(reason);
        }
        if walk.refresh_version()? {
            continue;
        }
        if walk.progress.resetting_order {
            walk.reset_order()?;
            continue;
        }
        if !walk.progress.scan_done {
            walk.scan()?;
            continue;
        }
        if !walk.progress.decoded && walk.progress.undecodable {
            walk.progress.abandonment = Some(abandon::Reason::Undecodable);
            continue;
        }
        let Some((meta, identities)) = walk.eligible_meta(expected_session)? else {
            walk.progress.abandonment = Some(abandon::Reason::Fallback);
            continue;
        };
        if walk.progress.order_done {
            return walk.finish(meta).map(Some);
        }
        if walk.progress.records_done {
            walk.settle_order()?;
        } else {
            walk.read_records(meta, identities)?;
        }
    }
}

/// Older ordinary sweeps could commit a completed metadata fold and
/// canonical rows without a record position. Start a durable read for those
/// first acquisitions as well; idempotent record writes converge in place.
fn legacy_start(
    conn: &Connection,
    cursor: &TranscriptCursorState,
    version: &Version,
    expected_session: Option<&str>,
    new_candidate: bool,
) -> Result<Option<bool>> {
    if cursor.file.is_some() || version.size <= cold_read::CAPTURE_MAX_BYTES {
        return Ok(None);
    }
    let started = cursor
        .claude
        .as_ref()
        .and_then(|claude| claude.scan.as_ref())
        .is_some_and(|scan| scan.file.is_some());
    if !new_candidate && !started {
        return Ok(None);
    }
    if let Some(session) = expected_session {
        if has_events(conn, session, started)? {
            return Ok(None);
        }
    }
    Ok(Some(started))
}

struct Acquisition<'a> {
    conn: &'a Connection,
    path: &'a Path,
    cursor: TranscriptCursorState,
    progress: Progress,
    measured: IncrementalPass,
    eligible_identities: Option<Identities>,
}

impl<'a> Acquisition<'a> {
    fn open(
        conn: &'a Connection,
        path: &'a Path,
        expected_session: Option<&str>,
        new_candidate: bool,
    ) -> Result<Option<Self>> {
        #[cfg(test)]
        if USE_LEGACY.get() {
            return Ok(None);
        }
        if !conn.is_autocommit() || is_claude_sidecar_file(path) {
            return Ok(None);
        }
        let locator = path.to_string_lossy();
        let mut cursor = load_cursor(conn, &locator_key(&locator))?;
        let saved = cursor
            .claude
            .as_ref()
            .and_then(|claude| claude.first_acquisition.clone());
        let version = Version::read(path)?;
        let measured = IncrementalPass::default();
        let progress = match saved {
            Some(saved) => saved,
            None => {
                let Some(started) =
                    legacy_start(conn, &cursor, &version, expected_session, new_candidate)?
                else {
                    return Ok(None);
                };
                if let Some(claude) = cursor.claude.as_mut() {
                    claude.scan = None;
                }
                Progress::new(version.clone(), started)
            }
        };
        let mut walk = Self {
            conn,
            path,
            cursor,
            progress,
            measured,
            eligible_identities: None,
        };
        if walk.progress.abandonment.is_none() {
            walk.recheck_destination(version)?;
        }
        Ok(Some(walk))
    }

    fn recheck_destination(&mut self, version: Version) -> Result<()> {
        if let Some(identities) = &self.progress.identities {
            if identities.changed(self.conn, self.progress.revision)? {
                self.restart(version)?;
            }
        }
        Ok(())
    }

    /// True after a validation or restart unit. The loop checks cancellation
    /// again before starting another unit or resuming the transcript walk.
    fn refresh_version(&mut self) -> Result<bool> {
        let version = Version::read(self.path)?;
        if version == self.progress.version && self.progress.prefix.validation.is_none() {
            return Ok(false);
        }
        self.eligible_identities = None;
        if !version.can_validate_prefix_of(&self.progress.version)
            || self.progress.prefix.end() != self.scan_offset()
        {
            self.restart(version)?;
            return Ok(true);
        }
        match self
            .progress
            .prefix
            .validate_next(self.path, &version, &mut self.measured)?
        {
            generation::Validation::Mismatch => {
                self.progress.prompt_generation += 1;
                self.restart(version)?;
            }
            generation::Validation::Pending => self.commit_position()?,
            generation::Validation::Complete
                if !self.progress.order_started
                    && version.can_append_to(&self.progress.version) =>
            {
                self.progress.accept_append(version);
                self.commit_position()?;
            }
            generation::Validation::Complete => self.restart(version)?,
        }
        Ok(true)
    }

    fn scan_offset(&self) -> u64 {
        self.cursor
            .claude
            .as_ref()
            .and_then(|claude| claude.scan.as_ref())
            .and_then(|scan| scan.file.as_ref())
            .map_or(0, |file| file.offset)
    }

    fn restart(&mut self, version: Version) -> Result<()> {
        let locator = self.path.to_string_lossy();
        (self.cursor, self.progress) = restart(
            self.conn,
            self.path,
            &locator_key(&locator),
            version,
            self.progress.prompt_generation,
            &mut self.measured,
        )?;
        self.eligible_identities = None;
        Ok(())
    }

    fn scan(&mut self) -> Result<()> {
        let position = &mut self.cursor.claude.get_or_insert_with(Default::default).scan;
        let pass = scan::scan_slice(self.path, position, true).map_err(scan::file_error)?;
        anyhow::ensure!(
            !pass.superseded,
            "Claude transcript changed during metadata acquisition"
        );
        if pass.rotated {
            return self.restart(self.progress.version.clone());
        }
        self.progress.scan_done = !pass.partial;
        self.progress.decoded |= pass.decoded != 0;
        self.progress.undecodable |= pass.undecodable != 0;
        self.measured.bytes_read += pass.bytes_read;
        self.measured.validation_bytes += pass.validation_bytes;
        let offset = self.scan_offset();
        self.progress
            .prefix
            .record_through(self.path, offset, &mut self.measured)?;
        self.commit_position()
    }

    fn commit_position(&mut self) -> Result<()> {
        let tx = crate::store::immediate_transaction(self.conn)?;
        self.publish(&tx)?;
        check_capture_cancelled()?;
        tx.commit()?;
        Ok(())
    }

    fn reset_order(&mut self) -> Result<()> {
        let tx = crate::store::immediate_transaction(self.conn)?;
        self.progress.resetting_order = !order::clear_batch(&tx, &self.path.to_string_lossy())?;
        self.publish(&tx)?;
        check_capture_cancelled()?;
        tx.commit()?;
        Ok(())
    }

    fn fold(&self) -> Result<&ClaudeMetaFold> {
        Ok(&self
            .cursor
            .claude
            .as_ref()
            .and_then(|claude| claude.scan.as_ref())
            .context("missing Claude metadata walk")?
            .fold)
    }

    fn eligible_meta(
        &mut self,
        expected: Option<&str>,
    ) -> Result<Option<(ClaudeSessionMeta, Identities)>> {
        let fold = self.fold()?;
        let Some(meta) = fold.finish(self.path) else {
            return Ok(None);
        };
        anyhow::ensure!(
            expected.is_none_or(|expected| meta.session_id == expected),
            "SESSION_SOURCE_MISMATCH: Claude transcript identity does not match the catalog row"
        );
        let identities = Identities::read(fold, &meta);
        if self
            .progress
            .identities
            .as_ref()
            .is_some_and(|previous| *previous != identities)
        {
            return Ok(None);
        }
        if self.eligible_identities.as_ref() != Some(&identities) {
            let accept_local = self.progress.identities.is_some()
                || (self.progress.restarting && identities.observed.len() == 1);
            if identities.conflicts(self.conn, accept_local)? {
                return Ok(None);
            }
            self.eligible_identities = Some(identities.clone());
        }
        Ok(Some((meta, identities)))
    }

    fn read_records(&mut self, meta: ClaudeSessionMeta, identities: Identities) -> Result<()> {
        let write = SweepWrite::begin(self.conn)?;
        let locator = self.path.to_string_lossy();
        if self.progress.identities.is_none() {
            self.progress.order_constrained =
                Some(self.progress.restarting && identities.conflicts(self.conn, false)?);
            discover::upsert_shallow_session(
                self.conn,
                &discover::ShallowSession {
                    session_id: meta.session_id,
                    source: "claude".into(),
                    cwd: meta.cwd,
                    git_branch: meta.git_branch,
                    first_activity_ms: (meta.first_ts > 0).then_some(meta.first_ts),
                    last_activity_ms: (meta.last_ts > 0).then_some(meta.last_ts),
                    last_assistant_text: meta.last_assistant_text,
                    raw_path: Some(locator.to_string()),
                    discovery_state: "shallow".into(),
                    ..Default::default()
                },
            )?;
        }
        let journal = native_order::journal(self.conn)?;
        let pass =
            incremental::ingest_claude_transcript_slice(self.conn, self.path, &mut self.cursor)?;
        anyhow::ensure!(
            !pass.superseded,
            "Claude transcript changed during record acquisition"
        );
        if pass.rotated {
            drop(journal);
            drop(write);
            return self.restart(self.progress.version.clone());
        }
        self.progress.identities = Some(identities);
        self.progress.records_done = !pass.partial;
        self.progress.complete_order = pass.complete_order;
        self.progress.records += pass.records;
        self.progress.oversized_records += pass.oversized_records;
        self.progress.deferral_overflowed |= pass.deferral_overflowed;
        self.measured.bytes_read += pass.bytes_read;
        self.measured.validation_bytes += pass.validation_bytes;
        self.progress.revision = head(self.conn)?;
        self.publish(self.conn)?;
        journal.persist(&locator, self.progress.prompt_generation)?;
        check_capture_cancelled()?;
        write.commit()
    }

    fn settle_order(&mut self) -> Result<()> {
        let tx = crate::store::immediate_transaction(self.conn)?;
        order::settle(&tx, &self.path.to_string_lossy(), &mut self.progress)?;
        self.progress.order_started = true;
        self.progress.revision = head(&tx)?;
        self.publish(&tx)?;
        #[cfg(test)]
        run_order_hook(&BEFORE_ORDER_COMMIT);
        check_capture_cancelled()?;
        tx.commit()?;
        #[cfg(test)]
        run_order_hook(&AFTER_ORDER_COMMIT);
        Ok(())
    }

    fn publish(&mut self, conn: &Connection) -> Result<()> {
        let locator = self.path.to_string_lossy();
        publish(
            conn,
            &locator_key(&locator),
            &mut self.cursor,
            &self.progress,
            self.path,
        )
    }

    fn finish(mut self, meta: ClaudeSessionMeta) -> Result<Acquired> {
        let continuity = self.fold()?.finish_continuity(self.path);
        self.measured.records = self.progress.records;
        self.measured.oversized_records = self.progress.oversized_records;
        self.measured.deferral_overflowed = self.progress.deferral_overflowed;
        self.measured.in_progress = self
            .cursor
            .claude
            .as_ref()
            .map(|claude| claude.in_progress.clone())
            .unwrap_or_default();
        Ok(Acquired {
            meta,
            continuity,
            records: self.measured,
            cursor: self.cursor,
            version: self.progress.version,
        })
    }
}

#[cfg(test)]
use tests::{run_order_hook, AFTER_ORDER_COMMIT, BEFORE_ORDER_COMMIT};

#[cfg(test)]
thread_local! {
    static USE_LEGACY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
mod tests;
