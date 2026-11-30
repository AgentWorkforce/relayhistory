//! Stat and content proofs for a provisional transcript generation.

use super::transcript_cursor::{change_time_ns, file_identity, whole_file_cursor};
use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Version {
    pub(super) size: u64,
    mtime_ns: u64,
    ctime_ns: Option<i64>,
    pub(super) identity: (Option<u64>, Option<u64>),
}

impl Version {
    pub(super) fn read(path: &Path) -> Result<Self> {
        let metadata = transcript_file::metadata(path)?;
        Ok(Self {
            size: metadata.len(),
            mtime_ns: metadata_mtime_ns(&metadata),
            ctime_ns: change_time_ns(&metadata),
            identity: file_identity(&metadata),
        })
    }

    pub(super) fn verify(&self, path: &Path) -> Result<()> {
        anyhow::ensure!(
            *self == Self::read(path)?,
            "Claude transcript changed during acquisition: {}",
            path.display()
        );
        Ok(())
    }

    pub(super) fn can_append_to(&self, previous: &Self) -> bool {
        self.identity == previous.identity
            && self.size > previous.size
            && self.mtime_ns >= previous.mtime_ns
    }
}

pub(super) fn anchor(
    path: &Path,
    version: &Version,
    measured: &mut IncrementalPass,
) -> Result<TranscriptFileCursor> {
    let (file, bytes) = whole_file_cursor(path)?;
    version.verify(path)?;
    measured.bytes_read += bytes;
    measured.validation_bytes += bytes;
    Ok(file)
}
