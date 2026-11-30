//! Durable cleanup before handing a transcript back to the regular reader.

use super::*;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) enum Reason {
    Fallback,
    Undecodable,
}

/// Retire a locator under the Claude writer fence, even if its file is gone.
pub(in crate::ingest) fn retire_locator(conn: &Connection, locator: &str) -> Result<()> {
    check_capture_cancelled()?;
    let mut cursor = load_cursor(conn, &locator_key(locator))?;
    let Some(mut progress) = cursor
        .claude
        .as_mut()
        .and_then(|claude| claude.first_acquisition.take())
    else {
        return transcript_cursor::forget_locator(conn, "claude", locator);
    };
    progress.abandonment = Some(Reason::Fallback);
    drain(conn, locator, &mut cursor, &progress)
}

pub(super) fn drain(
    conn: &Connection,
    locator: &str,
    cursor: &mut TranscriptCursorState,
    progress: &Progress,
) -> Result<()> {
    while !drain_batch(conn, locator, cursor, progress)? {}
    Ok(())
}

fn drain_batch(
    conn: &Connection,
    locator: &str,
    cursor: &mut TranscriptCursorState,
    progress: &Progress,
) -> Result<bool> {
    check_capture_cancelled()?;
    let tx = crate::store::immediate_transaction(conn)?;
    let drained = order::clear_batch(&tx, locator)? && prompts::settle(&tx, locator, None)?;
    if drained {
        transcript_cursor::forget_locator(&tx, "claude", locator)?;
    } else {
        // Keep the abandonment marker with the remaining work so a
        // reopened sweep can finish cleanup without the source file.
        save_position(&tx, &locator_key(locator), cursor, progress)?;
    }
    #[cfg(test)]
    tests::run_order_hook(&tests::BEFORE_ABANDON_COMMIT);
    check_capture_cancelled()?;
    tx.commit()?;
    #[cfg(test)]
    tests::run_order_hook(&tests::AFTER_ABANDON_COMMIT);
    check_capture_cancelled()?;
    Ok(drained)
}

impl Acquisition<'_> {
    pub(super) fn abandoned(&self, reason: Reason) -> Result<Option<Acquired>> {
        if reason == Reason::Undecodable
            && Version::read(self.path).is_ok_and(|current| current == self.progress.version)
        {
            return Err(scan::file_error(anyhow::anyhow!("no record decoded")));
        }
        Ok(None)
    }
}
