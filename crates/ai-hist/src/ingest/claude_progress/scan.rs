//! Claude metadata and continuity fold with a resumable source position.

use super::*;

/// Walk only the records that have arrived since `state` was written.
///
/// Returns the metadata and the bytes this call read. `state` is updated in
/// place and must be persisted by the caller; a rejected or absent cursor
/// reads the file from the start, which is the same answer at a higher price.
/// What one resumable metadata walk found, cost, and whether it could record
/// where it got to.
pub(crate) struct ClaudeScanPass {
    pub meta: Option<ClaudeSessionMeta>,
    pub(super) oversized: std::collections::BTreeMap<u64, Option<u64>>,
    /// Records read, plus the bounded windows hashed to validate the cursor.
    pub bytes_read: u64,
    /// The validation part of `bytes_read`.
    pub validation_bytes: u64,
    /// The file was rewritten under the walk, so no position was recorded.
    /// Reported for the same reason the record walk reports it: a transcript
    /// that moved under a reader is news, and the walk that noticed is an
    /// implementation detail.
    pub superseded: bool,
    pub(in crate::ingest) partial: bool,
    pub(in crate::ingest) rotated: bool,
    /// Records this pass decoded as UTF-8, and records it could not. A pass
    /// that decoded none of the records it read did not read the file.
    pub decoded: u64,
    pub undecodable: u64,
    /// Continuity evidence folded by the same walk, ready to record.
    pub continuity: Option<crate::continuity::ContinuityEvidence>,
}

impl ClaudeScanPass {
    /// Whether this pass read records and could decode none of them.
    ///
    /// One undecodable record is a malformed record, skipped like any other.
    /// A file that yielded nothing else is not a transcript holding no
    /// session — it is a file the walk could not read, and stamping it as
    /// seen would drop it for as long as its size and mtime stood still.
    pub(in crate::ingest) fn read_nothing_decodable(&self) -> bool {
        self.decoded == 0 && self.undecodable > 0
    }
}

pub(crate) fn scan_claude_session_file_resumed(
    path: &Path,
    state: &mut Option<transcript_cursor::ClaudeScanState>,
) -> Result<ClaudeScanPass> {
    scan_slice(path, state, false)
}

pub(super) fn scan_slice(
    path: &Path,
    state: &mut Option<transcript_cursor::ClaudeScanState>,
    bounded: bool,
) -> Result<ClaudeScanPass> {
    let saved = state.clone().unwrap_or_default();
    let mut reader =
        transcript_cursor::TranscriptReader::open(path, saved.file.as_ref(), saved.resume_from)?;
    let mut fold = if reader.start_offset() == 0 {
        ClaudeMetaFold::for_path(path)
    } else {
        saved.fold.clone()
    };
    // A fold saved before ownership was recorded resumes owned by the stem;
    // `observe` splits the owner's records off only from the next foreign one.
    if fold.owner.is_none() {
        fold.owner = claude_primary_stem(path);
    }
    let start_offset = reader.start_offset();
    let mut resume_from = None;
    let mut line = String::new();
    let mut lines = 0;
    let mut partial = false;
    let mut oversized = std::collections::BTreeMap::new();
    loop {
        check_capture_cancelled()?;
        if bounded && claude_progress::slice_limit(lines, reader.position() - start_offset) {
            partial = true;
            break;
        }
        lines += 1;
        let line_start = reader.position();
        let Some(kind) = reader.next_line(&mut line)? else {
            break;
        };
        if let transcript_cursor::ReadRecord::Oversized { terminated } = kind {
            if bounded {
                oversized.insert(line_start, terminated.then_some(reader.position()));
            }
            if !terminated {
                break;
            }
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(line.trim_end()) else {
            if kind == transcript_cursor::ReadRecord::Unterminated {
                break;
            }
            continue;
        };
        fold.observe(&value);
        if kind == transcript_cursor::ReadRecord::Unterminated {
            // Counted, because it is a complete record as far as anything can
            // tell; re-read next time in case the writer had more to say.
            resume_from = Some(line_start);
            break;
        }
    }
    let committed = match resume_from {
        Some(start) => start + reader.tail_bytes(),
        None => reader.position(),
    };
    // The metadata walk keeps its own position in the same document, and the
    // same rule applies to it: a fold over bytes that were rewritten during
    // the walk is not a fold anyone should resume from.
    let mut superseded = false;
    match reader.commit(committed)? {
        transcript_cursor::CommitOutcome::Published(file) => {
            *state = Some(transcript_cursor::ClaudeScanState {
                file: Some(file),
                resume_from,
                fold: fold.clone(),
            });
        }
        transcript_cursor::CommitOutcome::Superseded => {
            superseded = true;
            // Forget the position *and* the fold. Leaving the previous state
            // in place looked harmless — the next pass would resume from it —
            // but the bytes that moved are behind that position, so resuming
            // would never re-read them. Worse, the record walk goes on to
            // publish a cursor over the new bytes, and both skip paths consult
            // that cursor: the transcript would be skipped from then on with
            // the stale fold standing. `None` is the honest state, and it is
            // what makes the next pass fold the file again from zero.
            *state = None;
        }
    }
    let validation_bytes = reader.validation_bytes();
    let bytes_read = reader
        .position()
        .saturating_sub(start_offset)
        .saturating_add(reader.tail_bytes())
        .saturating_add(validation_bytes);
    anyhow::ensure!(
        partial || !fold.has_conflicting_identity(),
        "conflicting sessionId values in Claude transcript {}",
        path.display()
    );
    Ok(ClaudeScanPass {
        oversized,
        meta: (!partial).then(|| fold.finish(path)).flatten(),
        bytes_read,
        validation_bytes,
        superseded,
        partial,
        rotated: reader.rotated,
        decoded: reader.decoded(),
        undecodable: reader.undecodable(),
        continuity: (!partial).then(|| fold.finish_continuity(path)).flatten(),
    })
}

/// Isolate transcript decode and metadata reads in an ordinary source walk.
#[derive(Debug)]
pub(in crate::ingest) struct ReadFailure;

impl std::fmt::Display for ReadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("reading Claude transcript metadata")
    }
}

pub(super) fn file_error(error: anyhow::Error) -> anyhow::Error {
    if error.is::<CaptureCancelled>() {
        error
    } else {
        error.context(ReadFailure)
    }
}

/// Re-verify the next cached oversized-record span outside `SweepWrite` on
/// targets without reliable inode/change-time proof, so weak stats cannot
/// skip past a same-size rewrite without holding the writer lock during drain.
pub(super) fn verify_oversized_spans(
    path: &Path,
    cursor: &TranscriptCursorState,
    oversized: &std::collections::BTreeMap<u64, Option<u64>>,
) -> Result<()> {
    let start = cursor.file.as_ref().map_or(0, |f| f.offset);
    let Some((&span_start, &expected_end)) = oversized.range(start..).next() else {
        return Ok(());
    };
    let mut file = std::fs::File::open(path).map_err(generation::source_error)?;
    std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(span_start))
        .map_err(generation::source_error)?;
    let mut reader = std::io::BufReader::new(file);
    let mut bytes = 0u64;
    let mut terminated = false;
    loop {
        check_capture_cancelled()?;
        let chunk = std::io::BufRead::fill_buf(&mut reader).map_err(generation::source_error)?;
        if chunk.is_empty() {
            break;
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            bytes += take as u64;
            std::io::BufRead::consume(&mut reader, take);
            terminated = true;
            break;
        }
        let len = chunk.len();
        bytes += len as u64;
        std::io::BufRead::consume(&mut reader, len);
    }
    let observed_end = terminated.then_some(span_start + bytes);
    if bytes <= transcript_cursor::MAX_RECORD_BYTES || observed_end != expected_end {
        return Err(Changed.into());
    }
    Ok(())
}
