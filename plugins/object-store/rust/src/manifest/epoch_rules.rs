//! Validator rules for the `backfill`, `resumed` and `adopted` epochs
//! (`docs/manifest-v1.md`, "Backfill" and "Cold exports").

use super::types::{EpochReason, Manifest, Raw, MIGRATION_ID_PREFIX};
use super::validate::Checker;
use crate::layout::RawFormat;
use crate::{Error, Result};

impl Checker {
    /// Check migration identities and which epochs may follow one another.
    pub(super) fn epoch_reasons(&mut self, m: &Manifest) {
        let raw = &m.raw;
        let backfills = raw
            .epochs
            .iter()
            .filter(|e| e.reason == EpochReason::Backfill)
            .count();
        if backfills > 1 {
            self.issue("raw.epochs", "at most one epoch is \"backfill\"");
        }
        let adopted = raw
            .epochs
            .iter()
            .filter(|e| e.reason == EpochReason::Adopted)
            .count();
        if adopted > 1 {
            self.issue("raw.epochs", "at most one epoch is \"adopted\"");
        }
        for (i, e) in raw.epochs.iter().enumerate() {
            let at = format!("raw.epochs[{i}]");
            if e.reason != EpochReason::Resumed && e.resumes_epoch.is_some() {
                self.issue(
                    format!("{at}.resumes_epoch"),
                    "is only valid on a \"resumed\" epoch",
                );
            }
            match e.reason {
                EpochReason::Backfill => self.backfill_epoch(raw, &at, i),
                EpochReason::Resumed => self.resumed_epoch(raw, &at, i),
                EpochReason::Adopted => self.adopted_epoch(raw, &at, i),
                _ => {}
            }
        }
    }

    fn backfill_epoch(&mut self, raw: &Raw, at: &str, i: usize) {
        let e = &raw.epochs[i];
        if !is_migration_id(&e.opened_by) {
            self.issue(
                format!("{at}.opened_by"),
                format!("a backfill epoch is opened by {MIGRATION_ID_PREFIX}{{grant_id}}"),
            );
        }
        if raw.format != RawFormat::Ndjson {
            self.issue(
                "raw.format",
                "a backfill epoch needs ndjson: exported records share the live stream's format",
            );
        }
        if !raw.chunks.iter().any(|c| c.epoch == e.epoch) {
            self.issue(at.to_string(), "a backfill epoch lists at least one chunk");
        }
    }

    /// `adopted` ends a cold export's ownership: exporter before, client after.
    fn adopted_epoch(&mut self, raw: &Raw, at: &str, i: usize) {
        let e = &raw.epochs[i];
        if !raw.epochs[0].opened_by.starts_with(MIGRATION_ID_PREFIX) {
            self.issue(format!("{at}.reason"), "only a cold export is adopted");
        }
        if e.opened_by.starts_with(MIGRATION_ID_PREFIX) {
            self.issue(format!("{at}.opened_by"), "an exporter does not adopt");
        }
        if raw.owner.starts_with(MIGRATION_ID_PREFIX) {
            self.issue("raw.owner", "an adopted session belongs to its client");
        }
    }

    /// A `resumed` epoch directly follows the backfill epoch and continues
    /// the newest live epoch before it.
    fn resumed_epoch(&mut self, raw: &Raw, at: &str, i: usize) {
        let before = &raw.epochs[..i];
        if before.last().map(|e| e.reason) != Some(EpochReason::Backfill) {
            self.issue(
                format!("{at}.reason"),
                "a \"resumed\" epoch directly follows the backfill epoch",
            );
        }
        let live = before
            .iter()
            .rev()
            .find(|e| e.reason != EpochReason::Backfill)
            .map(|e| e.epoch);
        if raw.epochs[i].resumes_epoch != live {
            self.issue(
                format!("{at}.resumes_epoch"),
                format!("must name the newest live epoch before it ({live:?})"),
            );
        }
    }
}

/// `migration:{grant_id}`, the shape the ingest boundary mints.
fn is_migration_id(s: &str) -> bool {
    s.strip_prefix(MIGRATION_ID_PREFIX).is_some_and(|grant| {
        (1..=255).contains(&grant.len())
            && grant
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    })
}

/// Document validation cannot tell whether an otherwise valid chunk was
/// inserted into a sealed epoch. Compare complete records, including metadata
/// outside the hash chain, after the merge has restored unknown fields.
pub(super) fn check_transition(before: Option<&Raw>, after: &Raw) -> Result<()> {
    let mut new_epochs = after.epochs.as_slice();
    if let Some(before) = before {
        new_epochs = after
            .epochs
            .strip_prefix(before.epochs.as_slice())
            .ok_or_else(|| {
                Error::InvalidArgument("an existing epoch changed or was removed".into())
            })?;
        let added = after
            .chunks
            .strip_prefix(before.chunks.as_slice())
            .ok_or_else(|| {
                Error::InvalidArgument("an existing chunk changed or was removed".into())
            })?;
        if added.iter().any(|c| {
            c.epoch < before.epoch || (c.epoch == before.epoch && before.at_backfill_tail())
        }) {
            return Err(Error::InvalidArgument(
                "cannot append to a sealed epoch".into(),
            ));
        }
        if before.owner.starts_with(MIGRATION_ID_PREFIX) && after.owner != before.owner {
            return Err(Error::InvalidArgument(
                "cannot take over a cold export".into(),
            ));
        }
    }
    if new_epochs.iter().any(|e| e.reason == EpochReason::Adopted) {
        return Err(Error::InvalidArgument(
            "adopted epochs are read-only".into(),
        ));
    }
    Ok(())
}
