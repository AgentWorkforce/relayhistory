//! Stat and content proofs for a provisional transcript generation.

use super::transcript_cursor::{change_time_ns, file_identity};
use super::*;
use sha2::{Digest, Sha256};
use std::io::{Read, Seek, SeekFrom};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Version {
    pub(super) size: u64,
    mtime_ns: u64,
    ctime_ns: Option<i64>,
    pub(super) identity: (Option<u64>, Option<u64>),
}

#[cfg(test)]
thread_local! {
    pub(super) static WEAK_STATS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Version {
    pub(super) fn read(path: &Path) -> Result<Self> {
        let metadata = transcript_file::metadata(path).map_err(source_error)?;
        #[cfg(test)]
        if WEAK_STATS.get() {
            return Ok(Self {
                size: metadata.len(),
                mtime_ns: metadata_mtime_ns(&metadata),
                ctime_ns: None,
                identity: (None, None),
            });
        }
        Ok(Self {
            size: metadata.len(),
            mtime_ns: metadata_mtime_ns(&metadata),
            ctime_ns: change_time_ns(&metadata),
            identity: file_identity(&metadata),
        })
    }

    pub(super) fn has_strong_identity(&self) -> bool {
        matches!(
            (self.identity, self.ctime_ns),
            ((Some(_), Some(_)), Some(_))
        )
    }

    pub(super) fn trusted(&self, path: &Path) -> Result<bool> {
        let ((Some(_), Some(_)), Some(ctime)) = (self.identity, self.ctime_ns) else {
            return Ok(false);
        };
        let metadata = transcript_file::metadata(path).map_err(source_error)?;
        Ok(transcript_cursor::settled_change_time(path, &metadata) == Some(ctime))
    }

    pub(super) fn verify(&self, path: &Path) -> Result<()> {
        if *self != Self::read(path)? {
            return Err(Changed.into());
        }
        Ok(())
    }

    pub(super) fn can_append_to(&self, previous: &Self) -> bool {
        self.identity == previous.identity
            && self.size > previous.size
            && self.mtime_ns >= previous.mtime_ns
    }

    pub(super) fn can_validate_prefix_of(&self, previous: &Self) -> bool {
        self.identity == previous.identity && self.size >= previous.size
    }
}

impl Progress {
    /// A weak stat cannot authenticate even a previously validated range
    /// across opens. Arm one full check per resume, never per record slice.
    pub(super) fn prepare_resume(&mut self, path: &Path, observed: &Version) -> Result<()> {
        if !observed.trusted(path)? {
            self.prefix.validation = Some(AppendProof {
                observed: observed.clone(),
                next: 0,
            });
        }
        Ok(())
    }

    pub(super) fn new(version: Version, restarting: bool) -> Self {
        Self {
            version,
            prefix: Prefix::default(),
            restarting,
            resetting_order: false,
            abandonment: None,
            scan_done: false,
            decoded: false,
            undecodable: false,
            records: 0,
            oversized_records: 0,
            oversized: Default::default(),
            deferral_overflowed: false,
            identities: None,
            records_done: false,
            complete_order: false,
            order_constrained: None,
            order: None,
            order_repair: None,
            order_verified: false,
            order_started: false,
            order_done: false,
            revision: 0,
            eviction_generation: 0,
        }
    }

    pub(super) fn accept_append(&mut self, version: Version) {
        self.version = version;
        self.prefix.validation = None;
        // The uncommitted tail will be scanned again after growth.
        self.oversized.retain(|_, end| end.is_some());
        self.scan_done = false;
        self.records_done = false;
    }
}

const RANGE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Prefix {
    ranges: Vec<Range>,
    pub(super) validation: Option<AppendProof>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Range {
    end: u64,
    digest: [u8; 32],
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct AppendProof {
    observed: Version,
    next: usize,
}

pub(super) enum Validation {
    Pending,
    Complete,
    Mismatch,
}

impl Prefix {
    pub(super) fn end(&self) -> u64 {
        self.ranges.last().map_or(0, |range| range.end)
    }

    pub(super) fn current_version<'a>(&'a self, saved: &'a Version) -> &'a Version {
        self.validation
            .as_ref()
            .map_or(saved, |proof| &proof.observed)
    }

    pub(super) fn record_through(
        &mut self,
        path: &Path,
        offset: u64,
        measured: &mut IncrementalPass,
    ) -> Result<()> {
        let mut start = self.end();
        while start < offset {
            let end = start.saturating_add(RANGE_BYTES).min(offset);
            let digest = hash_range(path, start, end, measured)?;
            self.ranges.push(Range { end, digest });
            start = end;
        }
        Ok(())
    }

    pub(super) fn validate_next(
        &mut self,
        path: &Path,
        observed: &Version,
        measured: &mut IncrementalPass,
    ) -> Result<Validation> {
        let next = self
            .validation
            .as_ref()
            .filter(|proof| proof.observed == *observed)
            .map_or(0, |proof| proof.next);
        let Some(range) = self.ranges.get(next) else {
            return Ok(Validation::Complete);
        };
        let start = next
            .checked_sub(1)
            .map_or(0, |prior| self.ranges[prior].end);
        if hash_range(path, start, range.end, measured)? != range.digest {
            return Ok(Validation::Mismatch);
        }
        self.validation = Some(AppendProof {
            observed: observed.clone(),
            next: next + 1,
        });
        Ok(Validation::Pending)
    }
}

// Rotation may briefly unlink a file, or truncate it under a prefix read.
pub(super) fn source_error(error: std::io::Error) -> anyhow::Error {
    match error.kind() {
        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::NotFound => Changed.into(),
        _ => error.into(),
    }
}

fn hash_range(
    path: &Path,
    start: u64,
    end: u64,
    measured: &mut IncrementalPass,
) -> Result<[u8; 32]> {
    let mut file = transcript_file::open(path).map_err(source_error)?;
    file.seek(SeekFrom::Start(start))?;
    let mut remaining = end - start;
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    while remaining > 0 {
        check_capture_cancelled()?;
        let size = remaining.min(buffer.len() as u64) as usize;
        file.read_exact(&mut buffer[..size]).map_err(source_error)?;
        hash.update(&buffer[..size]);
        remaining -= size as u64;
    }
    measured.bytes_read += end - start;
    measured.validation_bytes += end - start;
    Ok(hash.finalize().into())
}

impl Acquisition<'_> {
    /// True after a validation or restart unit. The loop checks cancellation
    /// again before starting another unit or resuming the transcript walk.
    pub(super) fn refresh_version(&mut self, changes: &mut retry::Changes) -> Result<bool> {
        let version = Version::read(self.path)?;
        changes.observe(&version)?;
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
            Validation::Mismatch => {
                self.restart(version)?;
            }
            Validation::Pending => self.commit_position()?,
            Validation::Complete if version == self.progress.version => {
                self.progress.prefix.validation = None;
            }
            Validation::Complete
                if !self.progress.order_started
                    && version.can_append_to(&self.progress.version) =>
            {
                self.progress.accept_append(version);
                self.commit_position()?;
            }
            Validation::Complete => self.restart(version)?,
        }
        Ok(true)
    }

    pub(super) fn scan_offset(&self) -> u64 {
        // An oversized tail has no committable newline, but its classification
        // still depends on every byte through the observed end of file.
        if self
            .progress
            .oversized
            .last_key_value()
            .is_some_and(|(_, end)| end.is_none())
        {
            return self.progress.version.size;
        }
        self.cursor
            .claude
            .as_ref()
            .and_then(|claude| claude.scan.as_ref())
            .and_then(|scan| scan.file.as_ref())
            .map_or(0, |file| file.offset)
    }
}
