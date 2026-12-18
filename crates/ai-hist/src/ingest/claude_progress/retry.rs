//! Retry outside the write unit so its transaction, order journal and
//! speculative cursor have all been dropped before reopening the locator.
use super::*;

const ATTEMPTS: usize = 3;

#[derive(Debug)]
pub(super) struct Changed;

impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Claude transcript changed during acquisition")
    }
}
impl std::error::Error for Changed {}

pub(in crate::ingest) fn retry_changes<T>(mut run: impl FnMut() -> Result<T>) -> Result<Option<T>> {
    for _ in 0..ATTEMPTS {
        match run() {
            Err(error) if error.is::<Changed>() => check_capture_cancelled()?,
            result => return result.map(Some),
        }
    }
    Ok(None)
}

/// Bound churn between units too. Validating multiple ranges against a
/// single newer version counts as just one change.
pub(super) struct Changes {
    last: Version,
    count: usize,
}

impl Changes {
    pub(super) fn new(last: Version) -> Self {
        Self { last, count: 0 }
    }

    pub(super) fn observe(&mut self, version: &Version) -> Result<()> {
        if self.last != *version {
            self.count += 1;
            if self.count > ATTEMPTS {
                return Err(Changed.into());
            }
            self.last = version.clone();
        }
        Ok(())
    }
}
