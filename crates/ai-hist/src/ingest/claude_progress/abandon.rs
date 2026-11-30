//! Durable cleanup before handing a transcript back to the regular reader.

use super::*;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) enum Reason {
    Fallback,
    Undecodable,
}

impl Acquisition<'_> {
    pub(super) fn abandon_batch(&mut self) -> Result<bool> {
        let tx = crate::store::immediate_transaction(self.conn)?;
        let locator = self.path.to_string_lossy();
        let drained = order::clear_batch(&tx, &locator)? && prompts::settle(&tx, &locator, None)?;
        if drained {
            transcript_cursor::forget_locator_cursor(&tx, "claude", self.path)?;
        } else {
            // Keep the abandonment marker with the remaining work so a
            // reopened sweep cannot resume ingestion with a partial journal.
            save_position(
                &tx,
                &locator_key(&locator),
                &mut self.cursor,
                &self.progress,
            )?;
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

    pub(super) fn abandoned(&self, reason: Reason) -> Result<Option<Acquired>> {
        if reason == Reason::Undecodable
            && Version::read(self.path).is_ok_and(|current| current == self.progress.version)
        {
            return Err(scan::file_error(anyhow::anyhow!("no record decoded")));
        }
        Ok(None)
    }
}
