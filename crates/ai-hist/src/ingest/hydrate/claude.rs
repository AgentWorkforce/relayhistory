//! Primary Claude acquisition for selected and exact-path capture.

use super::*;
use crate::ingest::{check_capture_cancelled, claude_progress};

pub(super) fn prepare_first_exact(
    conn: &Connection,
    options: &HydrateSessionOptions,
    snapshot: &SourceSnapshot,
    previous_parser: Option<i64>,
) -> Result<Option<claude_progress::Acquired>> {
    if options.source != "claude"
        || !super::super::path_capture::capturing_exact_paths()
        || snapshot.claude_transcript.is_some()
        || previous_parser.is_some()
    {
        return Ok(None);
    }
    match snapshot.path.as_deref() {
        Some(path) => claude_progress::acquire(conn, path, Some(&options.session_id), true),
        None => Ok(None),
    }
}

pub(super) fn ingest(ctx: SelectedIngest<'_>) -> Result<IngestOutcome> {
    let path = ctx.file()?;
    let SelectedIngest {
        conn,
        options,
        claude_subagents: subagents,
        claude_snapshot: snapshot,
        cursor,
        parser_upgrade,
        first_claude,
        ..
    } = ctx;
    let exact = super::super::path_capture::capturing_exact_paths()
        .then(|| crate::continuity::CaptureScope::begin(conn, "claude", path))
        .transpose()?;

    // Resumed from the same cursor document the record walk uses, so a
    // hydration of a transcript that grew by a kilobyte reads a kilobyte in
    // total. Skipped entirely when the hook already handed over the bytes:
    // there is nothing to resume from and nothing to read.
    let mut scan = cursor.claude.clone().unwrap_or_default().scan;
    let mut outcome = IngestOutcome::default();
    let prepared = first_claude.is_some();
    let (meta, scan_superseded, scan_continuity) = match (first_claude, snapshot) {
        (Some(mut acquired), _) => {
            acquired.finalize(conn, path, false)?;
            outcome.absorb(acquired.records);
            *cursor = acquired.cursor;
            (Some(acquired.meta), false, acquired.continuity)
        }
        (None, Some(snapshot)) => (snapshot.meta(), false, None),
        (None, None) => {
            let pass = scan_claude_session_file_resumed(path, &mut scan)?;
            outcome.bytes_read = pass.bytes_read as i64;
            outcome.validation_bytes = pass.validation_bytes as i64;
            (pass.meta, pass.superseded, pass.continuity)
        }
    };
    outcome.superseded = scan_superseded;
    let meta = claude_catalog_identity(meta, &options.session_id)?;
    // The selected transcript is the session's own, so it is no delegation's
    // evidence; see `retract_claude_delegation_evidence`. One indexed probe
    // when nothing cites it, which is every transcript the current build read.
    if crate::ingest::claude_delegation_cites(conn, path)? {
        crate::ingest::retract_claude_delegation_evidence(conn, path)?;
    }
    upsert_session(
        conn,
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
    // The fold above walked the whole transcript, so its first prompt is the
    // catalog's, null included -- unless the file was rewritten under the
    // walk, in which case the fold describes no generation that exists and
    // the next pass, which rescans, settles it.
    if !scan_superseded {
        crate::ingest::set_claude_first_prompt(conn, &meta, path)?;
    }
    if !prepared {
        ingest_primary_records(conn, path, cursor, snapshot, scan, &mut outcome)?;
    }
    continuity::capture_claude(
        conn,
        options,
        path,
        &meta,
        exact,
        snapshot,
        (scan_superseded, scan_continuity),
    )?;
    // The snapshot already walked and parsed these sidecars to stamp them, so
    // this pass indexes that evidence instead of finding it a second time.
    // Each sidecar carries its own locator-keyed cursor, so one that grows
    // does not drag the parent transcript through a re-parse. A parser
    // upgrade re-reads each sidecar from byte zero like the parent: a cursor
    // the older parser committed would skip the records the new one stores.
    // The sidecar's own cursor says which generation committed it, so a
    // sidecar a root-only hydration left unread after the upgrade restarts
    // too, on whichever later pass reaches it.
    for evidence in subagents {
        check_capture_cancelled()?;
        restart_stale_claude_sidecar_record_walk(conn, &evidence.path, parser_upgrade)?;
        outcome.absorb_outcome(ingest_claude_subagent(conn, &options.session_id, evidence)?);
    }
    Ok(outcome)
}

fn ingest_primary_records(
    conn: &Connection,
    path: &Path,
    cursor: &mut TranscriptCursorState,
    snapshot: Option<&ClaudeTranscriptSnapshot>,
    scan: Option<crate::ingest::transcript_cursor::ClaudeScanState>,
    outcome: &mut IngestOutcome,
) -> Result<()> {
    match snapshot {
        // The hook's bytes, parsed once — and a cursor recorded over exactly
        // them. Writing none left the file looking never-read: the sweep and
        // the next hook both decide "unchanged" from the cursor, so every one
        // of them re-read a transcript the hook had already indexed. The
        // offset is the snapshot's length, not the file's: if the file grew
        // after the hook captured it, the next pass resumes at the tail rather
        // than claiming bytes nobody parsed.
        Some(snapshot) => ingest_claude_hook_snapshot(conn, path, snapshot, cursor)?,
        None => {
            // The record walk reads the file's session from this pass's fold
            // and keeps it on the `cursor.claude` it rewrites.
            cursor.claude.get_or_insert_with(Default::default).scan = scan;
            outcome.absorb(incremental::ingest_claude_transcript_incremental(
                conn, path, None, cursor,
            )?);
        }
    }
    Ok(())
}

/// The transcript's session identity, which must be the catalog row's.
fn claude_catalog_identity(
    meta: Option<ClaudeSessionMeta>,
    session_id: &str,
) -> Result<ClaudeSessionMeta> {
    let meta = meta.ok_or_else(|| {
        hydration_error(
            "SESSION_SOURCE_MISMATCH",
            "Claude transcript has no session identity",
        )
    })?;
    if meta.session_id != session_id {
        return Err(hydration_error(
            "SESSION_SOURCE_MISMATCH",
            "Claude transcript identity does not match the catalog row",
        ));
    }
    Ok(meta)
}
