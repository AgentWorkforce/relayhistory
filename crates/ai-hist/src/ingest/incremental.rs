//! Incremental transcript readers.
//!
//! A transcript is appended to while it is being read. These readers resume
//! from the byte offset whose database work committed, withhold a trailing
//! partial line, and defer the records of a message the provider has not
//! finished writing — so what a pass indexes is exactly what the provider has
//! finished saying, and what it reads is exactly what arrived since the last
//! pass.
//!
//! See [`super::cursor`] for the cursor's shape, its two key spaces, the
//! rotation rule and what the prefix hash covers.

use super::claude_standalone::claude_record_may_stand_alone;
use super::transcript_cursor::*;
use super::*;

mod walk;
use walk::ClaudeIncrementalWalk;

/// How many bytes of one held message a pass will keep before it indexes the
/// message as it stands.
///
/// Holding exists so a half-written message is not indexed as if it were
/// finished, not to make the reader hold a transcript in memory. Only the
/// file's trailing message can be held (see [`HeldMessage`]), so this ceiling
/// is only reached by one message whose blocks pass 8 MiB without a record
/// following them. When it is reached the message is indexed as it stands and
/// the pass continues, which keeps memory bounded *and* keeps the reader making
/// forward progress. Indexing an unfinished message early is recoverable: its
/// rows carry their own record identity and its usage settles across copies,
/// so the blocks that arrive later land as further rows rather than as
/// corrections to these.
pub(super) const CLAUDE_DEFERRED_BYTES_CAP: usize = 8 * 1024 * 1024;

/// Whether the last sweep left any Claude transcript holding a trailing
/// message back (see [`HeldMessage`]).
///
/// A held message is released by the record that follows it or, once its
/// writer stops, by the quiet-file rule — and both need a sweep to read the
/// file again. The source fingerprint cannot see either: a transcript that
/// stopped mid-message is byte-for-byte unchanged. So a sweep that left
/// records held does not license the next one to skip. A boolean, always
/// written and never removed: the sync-state merge only folds keys forward,
/// and it would read a number as a legacy offset and keep the larger.
pub(crate) const CLAUDE_HOLDING_RECORDS_KEY: &str = "claude_holding_records";

/// Whether the last sweep recorded [`CLAUDE_HOLDING_RECORDS_KEY`] as true.
pub(crate) fn sweep_left_records_held(state: &Map<String, Value>) -> bool {
    state.get(CLAUDE_HOLDING_RECORDS_KEY) == Some(&Value::Bool(true))
}

/// Forget the record cursor of a transcript the sweep could not open, unless
/// it is holding a trailing message; returns whether it is.
///
/// A holding cursor is kept because it is the only record that the message is
/// owed a pass: its offset stops short of the file's end, so the unchanged
/// skip never passes over it, and the caller keeps
/// [`CLAUDE_HOLDING_RECORDS_KEY`] set so the sweep keeps running until the file
/// can be read again. Any other cursor is dropped, so the next read starts from
/// zero rather than trusting a position over bytes it could not see.
pub(crate) fn forget_unread_cursor_unless_held(conn: &Connection, path: &Path) -> Result<bool> {
    let locator = path.to_string_lossy();
    let key = CursorKey::Locator {
        source: "claude",
        locator: &locator,
    };
    let held = load_cursor(conn, &key)?
        .claude
        .is_some_and(|claude| !claude.in_progress.is_empty() || claude.first_acquisition.is_some());
    if !held {
        forget_locator_cursor(conn, "claude", path)?;
    }
    Ok(held)
}

/// Whether this record belongs to an assistant message, and whether the record
/// itself says that message is finished.
///
/// Claude writes one assistant message as several JSONL records over time, one
/// per content block, and `message.id` is the identity that ties them
/// together. A filled-in `stop_reason` says the message is finished. A
/// `stop_reason` of `null` says nothing on its own: Claude Code's subagent
/// sidecars write `null` on nearly every record of every message, finished or
/// not, so the record that settles the question is the next one in the file
/// (see [`HeldMessage`]).
///
/// **An absent `stop_reason` is treated as finished.** Older record shapes in
/// this repository's own corpus omit the field entirely, and they carry no
/// signal to wait for.
///
/// A record with no `message.id` cannot be grouped and is never held.
pub(crate) fn claude_message_progress(obj: &Map<String, Value>) -> Option<(String, bool)> {
    let message = obj.get("message").and_then(Value::as_object)?;
    let role = message
        .get("role")
        .and_then(Value::as_str)
        .or_else(|| obj.get("type").and_then(Value::as_str))?;
    if role != "assistant" {
        return None;
    }
    let id = message
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    let streaming = matches!(message.get("stop_reason"), Some(Value::Null));
    Some((id.to_string(), !streaming))
}

/// The records of the transcript's trailing assistant message, held because
/// nothing after them says the message is finished.
///
/// A message is finished once its record says so (`stop_reason` filled in)
/// **or once any later record follows it** — a different message, a tool
/// result, a system row. Only the message at the end of the file can still be
/// streaming, so at most one is held at a time, and a pass that ends with one
/// commits before its first byte so the next pass reads it again.
///
/// A record that may stand alone (see [`claude_record_may_stand_alone`]) is
/// held the same way whatever its `stop_reason`, because whether it stands
/// alone is up to the record after it; the hold ends at the first record of
/// its message that stores rows (see [`claude_record_stores_no_event`]).
///
/// Claude can write another record between two blocks of one message (a tool
/// result for a parallel tool call), so a message released by a following
/// record may gain a further block later. That block is indexed when it
/// arrives under its own record identity -- retiring the empty thinking event
/// a standalone opening record stored -- and the request's usage settles
/// across every copy, so the early release neither drops nor double-counts
/// anything.
///
/// Nothing is indexed while a message is held -- any record that does not
/// continue it releases it first -- so the cursor state at the end of a pass
/// that still holds one is the state before it (see [`commit_point`]).
struct HeldMessage {
    message_id: String,
    offset: u64,
    line_index: usize,
    lines: Vec<String>,
    bytes: usize,
}

/// Read a Claude transcript from its cursor and index what is complete.
///
/// `cursor` is read for the resume position and rewritten with the new one.
/// On return, `cursor.file.offset` is the position through which this
/// transcript's database work is committed: the end of the last complete line,
/// or the first byte of the earliest message still in progress, whichever is
/// lower.
pub(crate) fn ingest_claude_transcript_incremental(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    cursor: &mut TranscriptCursorState,
) -> Result<IncrementalPass> {
    ingest_claude_transcript_incremental_batched(conn, path, attributed_session_id, cursor, None)
}

/// [`ingest_claude_transcript_incremental`], calling `between_records` before
/// each record is read.
///
/// Nothing is half-written at that point, so it is where a caller holding a
/// write transaction over the pass can commit and reopen it to keep the
/// transaction bounded -- the sweep's [`super::SweepWrite::record`]. A caller
/// whose transaction must stay whole (hydration) uses the plain form.
pub(crate) fn ingest_claude_transcript_incremental_batched(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    cursor: &mut TranscriptCursorState,
    between_records: Option<&mut dyn FnMut() -> Result<()>>,
) -> Result<IncrementalPass> {
    ingest_claude_transcript_inner(
        conn,
        path,
        attributed_session_id,
        cursor,
        between_records,
        None,
    )
}

pub(super) fn ingest_claude_transcript_slice(
    conn: &Connection,
    path: &Path,
    cursor: &mut TranscriptCursorState,
    oversized: &std::collections::BTreeMap<u64, Option<u64>>,
) -> Result<IncrementalPass> {
    ingest_claude_transcript_inner(conn, path, None, cursor, None, Some(oversized))
}

fn ingest_claude_transcript_inner(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    cursor: &mut TranscriptCursorState,
    between_records: Option<&mut dyn FnMut() -> Result<()>>,
    oversized: Option<&std::collections::BTreeMap<u64, Option<u64>>>,
) -> Result<IncrementalPass> {
    let bounded = oversized.is_some();
    let claude_write = super::claude_write_fence::acquire(conn, "claude")?;
    let saved_claude = cursor.claude.clone().unwrap_or_default();
    let mut reader = TranscriptReader::open(path, cursor.file.as_ref(), saved_claude.resume_from)?;
    let mut pass = IncrementalPass {
        rotated: reader.rotated,
        ..Default::default()
    };
    // A cursor that was rejected, or one that never existed, means this pass
    // re-reads from zero; the per-source state that went with the old position
    // describes bytes that are no longer there.
    let mut claude = saved_claude.pass_start(reader.start_offset());
    let start_offset = reader.start_offset();
    let order = native_order::optional(
        conn,
        "claude",
        attributed_session_id,
        !bounded && start_offset == 0,
    )?;
    // The source fence excludes concurrent Claude mutations across chunk
    // commits. Ordinary dense local reads can rotate; constrained rereads
    // remain atomic until their complete observed order is accepted.
    let mut staged = || Ok(());
    let between_records = super::claude_write_fence::boundaries(
        conn,
        attributed_session_id,
        order.is_some(),
        &reader,
        &claude_write,
        &mut staged,
        between_records,
    )?;
    // A rewound pass restarts at the unterminated record it saw last time, so
    // that record gets the index it had before rather than one past it.
    let rewound = saved_claude.resume_from == Some(start_offset);
    let line_index = if rewound {
        saved_claude
            .resume_line_index
            .unwrap_or(claude.next_line_index)
    } else {
        claude.next_line_index
    };
    if rewound {
        if let Some(rewound) = saved_claude.resume_tool_results.clone() {
            claude.tool_results = rewound;
        }
    }
    // The session this file belongs to. The sweep's metadata fold has already
    // read it from the head, so a resumed pass does not go looking for it
    // again. A pass with no fold -- a hydration reading the transcript from
    // zero -- learns it from the first record that names one, as the fold
    // does. The sessionless records ahead of that line (Claude's
    // `file-history-snapshot`s, summaries) are kept under the same session a
    // sweep keeps them under: only where they begin is remembered, and the
    // span is read again, a capped record at a time, once the id is known,
    // so a long prefix costs nothing to hold.
    // Nothing has been appended since the last pass, so whatever was still
    // being written then is not going to be finished. Holding it back again
    // would hold it back forever.
    let defer_unfinished = bounded || !reader.quiesced();
    let prefix_bytes = super::claude_untimed::fold_prefix_times(
        &mut reader,
        start_offset,
        attributed_session_id,
        &mut claude,
    )?;
    let (
        line_index,
        reread_bytes,
        skipped_bytes,
        mut held,
        unterminated_tool_results,
        unterminated,
        file_session_id,
    ) = {
        let file_session_id = claude
            .scan
            .as_ref()
            .and_then(|scan| scan.fold.file_session_id());
        let mut walk = ClaudeIncrementalWalk {
            oversized,
            conn,
            path,
            attributed_session_id,
            reader: &mut reader,
            pass: &mut pass,
            claude: &mut claude,
            between_records,
            file_session_id,
            sessionless_from: None,
            reread_bytes: 0,
            skipped_bytes: 0,
            defer_unfinished,
            held: None,
            unterminated_tool_results: None,
            unterminated: None,
            line_index,
        };
        walk.read_lines()?;
        (
            walk.line_index,
            walk.reread_bytes,
            walk.skipped_bytes,
            walk.held,
            walk.unterminated_tool_results,
            walk.unterminated,
            walk.file_session_id,
        )
    };

    // A file nobody has written to since the last pass has nothing more to
    // say about a record held only for what follows it.
    if !defer_unfinished {
        release_any(
            conn,
            path,
            attributed_session_id,
            file_session_id.as_deref(),
            &mut held,
            &mut claude,
        )?;
    }
    let (commit_offset, commit_line_index) =
        commit_point(held.as_ref(), unterminated, &reader, line_index);
    if pass.partial {
        pass.records -= held.as_ref().map_or(0, |entry| entry.lines.len() as i64);
    }
    let in_progress: Vec<String> = held
        .filter(|_| !pass.partial)
        .map(|entry| entry.message_id)
        .into_iter()
        .collect();
    pass.in_progress = in_progress.clone();

    claude.next_line_index = commit_line_index;
    claude.in_progress = in_progress;
    // Only meaningful when the pass committed past the record; a pass that
    // backed up for a held message will re-read it anyway.
    let (resume_from, resume_line_index) = match unterminated {
        Some((start, index)) if claude.in_progress.is_empty() => (Some(start), Some(index)),
        _ => (None, None),
    };
    claude.resume_from = resume_from;
    claude.resume_line_index = resume_line_index;
    claude.resume_tool_results = resume_from.and(unterminated_tool_results);
    // A pass whose file was rewritten under it records nothing at all — not
    // the position, not the parser state. Its rows came from bytes that are no
    // longer there, and the next pass reads the same region again and upserts
    // over them.
    let publication = reader.commit(commit_offset)?;
    pass.complete_order = complete_order(
        &pass,
        &publication,
        unterminated.is_none(),
        commit_offset == reader.position(),
    );
    if let Some(order) = order {
        if pass.complete_order {
            order.finish()?;
        } else {
            order.discard()?;
        }
    }
    match publication {
        CommitOutcome::Published(file) => {
            cursor.file = Some(file);
            cursor.claude = Some(claude);
        }
        CommitOutcome::Superseded => pass.superseded = true,
    }
    // Counted after the commit, because validating the cursor is the last
    // provider read a pass makes and `bytesRead` is every provider read.
    pass.validation_bytes = reader.validation_bytes();
    pass.bytes_read = reader
        .position()
        .saturating_sub(start_offset)
        .saturating_sub(skipped_bytes)
        .saturating_add(reader.tail_bytes())
        .saturating_add(reread_bytes)
        .saturating_add(prefix_bytes)
        .saturating_add(pass.validation_bytes);
    Ok(pass)
}

fn complete_order(
    pass: &IncrementalPass,
    publication: &CommitOutcome,
    terminated: bool,
    consumed: bool,
) -> bool {
    !pass.partial
        && matches!(publication, CommitOutcome::Published(_))
        && pass.in_progress.is_empty()
        && terminated
        && consumed
}

impl ClaudeCursorState {
    /// The state a pass starting at `start_offset` walks with.
    ///
    /// The metadata walk keeps its own position and its own fold, and
    /// rotation is something it detects for itself. Dropping its state here
    /// because *this* walk restarted left the global sync re-deriving a
    /// transcript's identity from byte zero on every append: it stored the
    /// scan, then this reloaded the same row and wrote a default over it.
    ///
    /// A walk from byte zero is this parser's own, so it names this
    /// generation; a resumed walk keeps the generation that committed the
    /// position it resumes from.
    fn pass_start(&self, start_offset: u64) -> Self {
        if start_offset != 0 {
            return self.clone();
        }
        Self {
            scan: self.scan.clone(),
            records_parser: super::hydrate::HYDRATION_PARSER_VERSION,
            record_ts_from_start: true,
            ..Default::default()
        }
    }

    /// The transcript state this cursor carries, lent to the record indexer
    /// for one file.
    fn file_parse<'a>(
        &'a mut self,
        path: &'a Path,
        attributed_session_id: Option<&'a str>,
        file_session_id: Option<&'a str>,
    ) -> ClaudeFileParse<'a> {
        ClaudeFileParse {
            path,
            attributed_session_id,
            file_session_id,
            indexer: &mut self.tool_results,
            last_assistant_cache_read: &mut self.cache_reads,
            last_record_ts: &mut self.record_ts,
            triads: &mut self.slash_commands,
        }
    }
}

/// Where a pass's database work is committed through, and the line index
/// that goes with it.
///
/// Before the message still in progress, so the next pass reads it again from
/// its first byte and can see what follows it when that arrives; nothing is
/// indexed while a message is held, so the cursor state at the end of the pass
/// is the state that belongs with that offset. With an unterminated record
/// indexed, past it, so a file nobody has touched compares equal to its cursor
/// and is skipped outright (`resume_from` brings the reader back to it if the
/// file ever grows). Otherwise the end of the last complete line.
fn commit_point(
    held: Option<&HeldMessage>,
    unterminated: Option<(u64, usize)>,
    reader: &TranscriptReader,
    line_index: usize,
) -> (u64, usize) {
    match (held, unterminated) {
        (Some(entry), _) => (entry.offset, entry.line_index),
        (None, Some((start, _))) => (start + reader.tail_bytes(), line_index),
        (None, None) => (reader.position(), line_index),
    }
}

/// One parsed record and where it sits in the file.
struct Placement<'a> {
    /// Whether an unfinished message may be held at all: false once the file
    /// has gone quiet, when nothing more is coming to finish it.
    hold: bool,
    offset: u64,
    index: usize,
    line: &'a str,
    record: &'a str,
    obj: &'a Map<String, Value>,
}

/// Send one record onto the held message, into a new hold, or straight to the
/// indexer, releasing first whatever message it follows. Returns whether the
/// held message passed [`CLAUDE_DEFERRED_BYTES_CAP`] and was released early.
fn place_claude_record(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    file_session_id: Option<&str>,
    held: &mut Option<HeldMessage>,
    claude: &mut ClaudeCursorState,
    at: Placement<'_>,
) -> Result<bool> {
    let progress = claude_message_progress(at.obj);
    let stores_no_event = progress.is_some() && claude_record_stores_no_event(at.obj);
    let may_stand_alone = stores_no_event && claude_record_may_stand_alone(at.obj);
    // Any record that is not another block of the held message follows it,
    // and a message something follows is finished.
    let continues_held = matches!(
        (&*held, &progress),
        (Some(entry), Some((id, _))) if entry.message_id == *id
    );
    let release = |held: &mut Option<HeldMessage>, claude: &mut ClaudeCursorState| {
        release_any(
            conn,
            path,
            attributed_session_id,
            file_session_id,
            held,
            claude,
        )
    };
    if !continues_held {
        release(held, claude)?;
    }
    match progress {
        Some((_, complete)) if continues_held => {
            if let Some(entry) = held.as_mut() {
                entry.bytes += at.line.len();
                entry.lines.push(at.line.to_string());
            }
            // A finished block that stores rows settles the message; one that
            // stores no event waits on the record after it.
            if complete && !stores_no_event {
                release(held, claude)?;
            }
        }
        Some((message_id, complete)) if (at.hold && !complete) || may_stand_alone => {
            *held = Some(HeldMessage {
                message_id,
                offset: at.offset,
                line_index: at.index,
                lines: vec![at.line.to_string()],
                bytes: at.line.len(),
            });
        }
        _ => ingest_claude_record(
            conn,
            &mut claude.file_parse(path, attributed_session_id, file_session_id),
            at.record,
            at.obj,
            false,
        )?,
    }
    let overflowed = held
        .as_ref()
        .is_some_and(|entry| entry.bytes > CLAUDE_DEFERRED_BYTES_CAP);
    if overflowed {
        release(held, claude)?;
    }
    Ok(overflowed)
}

/// Release the held message, if there is one.
fn release_any(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    file_session_id: Option<&str>,
    held: &mut Option<HeldMessage>,
    claude: &mut ClaudeCursorState,
) -> Result<()> {
    match held.take() {
        Some(entry) => release_held(
            conn,
            path,
            attributed_session_id,
            file_session_id,
            entry,
            claude,
        ),
        None => Ok(()),
    }
}

/// Index a held message's records in file order.
///
/// A record that stores no event stands alone when no record after it in the
/// held run stores rows: nothing more of its message followed it.
fn release_held(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    file_session_id: Option<&str>,
    entry: HeldMessage,
    claude: &mut ClaudeCursorState,
) -> Result<()> {
    let records: Vec<(&str, Map<String, Value>)> = entry
        .lines
        .iter()
        .filter_map(|text| {
            let record = text.trim_end_matches(['\n', '\r']);
            match serde_json::from_str::<Value>(record) {
                Ok(Value::Object(obj)) => Some((record, obj)),
                _ => None,
            }
        })
        .collect();
    let mut stands_alone = vec![false; records.len()];
    let mut rows_follow = false;
    for (alone, (_, obj)) in stands_alone.iter_mut().zip(&records).rev() {
        let stores_no_event = claude_record_stores_no_event(obj);
        *alone = stores_no_event && !rows_follow;
        rows_follow |= !stores_no_event;
    }
    for ((record, obj), stands_alone) in records.iter().zip(stands_alone) {
        ingest_claude_record(
            conn,
            &mut claude.file_parse(path, attributed_session_id, file_session_id),
            record,
            obj,
            stands_alone,
        )?;
    }
    Ok(())
}

pub(super) struct UnchangedClaude {
    pub has_continuity: bool,
}

// Keep the three indexed probes on one SQLite snapshot. Finish the read
// before validating files: a successful proof can write a settled cursor.
const CLAUDE_SKIP_SQL: &str = "
    SELECT parser_state_json,
           EXISTS(SELECT 1 FROM transcript_cursors WHERE source=?2 AND locator=?3),
           EXISTS(SELECT 1 FROM session_continuity_evidence WHERE source='claude' AND locator=?1)
    FROM transcript_cursors WHERE source='claude' AND locator=?1";

pub(super) fn claude_transcript_unchanged(
    conn: &Connection,
    path: &Path,
) -> Result<Option<UnchangedClaude>> {
    let metadata = super::hydrate::claude_subagent_meta_path(path);
    let observation = conn
        .prepare_cached(CLAUDE_SKIP_SQL)?
        .query_row(
            params![
                path.to_string_lossy(),
                CLAUDE_SUBAGENT_META_SOURCE,
                metadata.to_string_lossy()
            ],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get(2)?,
                ))
            },
        )
        .optional()?;
    let Some((Some(raw), indexed_metadata, has_continuity)) = observation else {
        return Ok(None);
    };
    let cursor = TranscriptCursorState::decode(Some(&raw));
    if !transcript_cursor::check_document(conn, "claude", path, &cursor, Some(&raw), true)? {
        return Ok(None);
    }
    // A deleted sidecar still needs a reread to retract its relationship.
    if (indexed_metadata || metadata.is_file())
        && !transcript_cursor::transcript_unchanged(conn, CLAUDE_SUBAGENT_META_SOURCE, &metadata)?
    {
        return Ok(None);
    }
    Ok(Some(UnchangedClaude { has_continuity }))
}

/// Read a Claude transcript through a locator-keyed cursor, loading and
/// storing it around the pass. Used for sidecars and for the global sync walk,
/// both of which now go through the batched form.
#[cfg(test)]
pub(crate) fn ingest_claude_transcript_at_locator(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
) -> Result<IncrementalPass> {
    ingest_claude_transcript_at_locator_batched(conn, path, attributed_session_id, None)
}

/// [`ingest_claude_transcript_at_locator`] with the record-boundary callback
/// of [`ingest_claude_transcript_incremental_batched`].
pub(crate) fn ingest_claude_transcript_at_locator_batched(
    conn: &Connection,
    path: &Path,
    attributed_session_id: Option<&str>,
    between_records: Option<&mut dyn FnMut() -> Result<()>>,
) -> Result<IncrementalPass> {
    let locator = path.to_string_lossy().to_string();
    let key = CursorKey::Locator {
        source: "claude",
        locator: &locator,
    };
    let mut cursor = load_cursor(conn, &key)?;
    let pass = ingest_claude_transcript_incremental_batched(
        conn,
        path,
        attributed_session_id,
        &mut cursor,
        between_records,
    )?;
    store_cursor(conn, &key, &cursor)?;
    Ok(pass)
}
