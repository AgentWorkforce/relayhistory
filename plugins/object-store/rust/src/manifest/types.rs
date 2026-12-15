//! Serde types for `manifest.json` schema v1 (`docs/manifest-v1.md`).
//!
//! Every struct keeps fields it does not know in `extra`, so a writer that
//! round-trips a section preserves fields added by newer writers. Timestamps
//! stay RFC 3339 strings, exactly as written.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::layout::RawFormat;

pub const MANIFEST_SCHEMA_VERSION: u32 = 1;

/// `opened_by` of a backfill epoch, and `raw.owner` of a cold export, start
/// with this: `migration:{grant_id}`.
pub const MIGRATION_ID_PREFIX: &str = "migration:";

/// Unknown fields, preserved on round trip.
pub type Extra = Map<String, Value>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_v: u32,
    pub layout: String,
    pub trace_id: String,
    pub revision: u64,
    pub created_at: String,
    pub updated_at: String,
    pub session: Session,
    pub writer: Writer,
    pub raw: Raw,
    /// Server-owned section; absent or `null` until the server first writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<Server>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Map<String, Value>>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Session {
    pub workspace_id: String,
    pub machine_id: String,
    pub harness: String,
    pub session_id: String,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Repository evidence for a stable repo identity, derived offline by
    /// the client. Absent when the session's directory is not in a git repo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<SessionRepo>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// `session.repo`: what the server needs to give a session a repo identity
/// that survives renames, transfers and remote URL changes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionRepo {
    /// The `origin` remote canonicalized to `host/path`, exactly as
    /// `ai_hist::project_identity::canonicalize_remote_url` returns it:
    /// lowercase host, no scheme, no credentials, no port, no `.git`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_url: Option<String>,
    /// The repository's root commit (lowercase hex, SHA-1 or SHA-256).
    /// Omitted for shallow clones, whose oldest commit is not the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_commit: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Writer {
    pub delivery_instance_id: String,
    pub plugin_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_version: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RawState {
    Open,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    Zstd,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Raw {
    pub owner: String,
    pub state: RawState,
    pub updated_at: String,
    #[serde(with = "raw_format")]
    pub format: RawFormat,
    pub compression: Compression,
    pub chunk_count: u64,
    pub raw_bytes: u64,
    pub stored_bytes: u64,
    pub content_sha256: String,
    pub epoch: u32,
    pub epochs: Vec<EpochRecord>,
    pub next_offset: u64,
    pub chunks: Vec<ChunkEntry>,
    /// Which scrub rule set the stored chunks went through. Absent means the
    /// chunks are **unscrubbed**: readers quarantine such a manifest (no
    /// transform, no index content) instead of trusting it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrub: Option<ScrubMarker>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// `raw.scrub`: the rule set applied to stored chunks before upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScrubMarker {
    /// Rule set name, e.g. `relayhistory-scrub`.
    pub ruleset: String,
    /// The **lowest** rule set version applied to any listed chunk, so readers
    /// always see the weakest scrub in the session.
    pub version: u32,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EpochReason {
    Initial,
    Truncated,
    Rewritten,
    /// Pre-cutover records appended by a server-side exporter.
    Backfill,
    /// The raw owner continuing its source after a backfill epoch.
    Resumed,
    /// A client took over a cold export outside this adapter (reader only).
    Adopted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EpochRecord {
    pub epoch: u32,
    pub opened_at: String,
    pub reason: EpochReason,
    pub first_seq: u64,
    pub opened_by: String,
    /// The live epoch a `resumed` epoch continues. Absent on every other
    /// reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumes_epoch: Option<u32>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkEntry {
    pub seq: u64,
    pub epoch: u32,
    /// Offset of the chunk in the epoch's **source** stream (unscrubbed).
    pub start_offset: u64,
    /// Length of the source range (unscrubbed), which keeps resume and offset
    /// continuity independent of scrubbing.
    pub bytes: u64,
    pub stored_bytes: u64,
    /// SHA-256 of the source range (unscrubbed), for rewrite detection.
    pub sha256: String,
    pub sha256_8: String,
    /// SHA-256 of the stored (compressed) object.
    pub stored_sha256: String,
    /// Length of the stored object once decompressed (the scrubbed records).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_raw_bytes: Option<u64>,
    /// SHA-256 of the stored object once decompressed (the scrubbed records).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_sha256: Option<String>,
    pub compression: Compression,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_ts: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ts: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Lifecycle {
    Active,
    Idle,
    Abandoned,
    Archived,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Server {
    pub updated_at: String,
    pub normalized: Option<Normalized>,
    pub lifecycle: Lifecycle,
    pub lifecycle_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<Retention>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Normalized {
    pub version: u32,
    pub source_content_sha256: String,
    pub source_epoch: u32,
    pub built_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_key: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Retention {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legal_hold: Option<bool>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// `closed` if the client closed the session, otherwise the server's view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EffectiveState {
    Closed,
    Active,
    Idle,
    Abandoned,
    Archived,
}

impl Raw {
    /// The newest epoch the client's source wrote: `raw.epoch`, unless that
    /// is a backfill epoch.
    pub fn live_epoch(&self) -> u32 {
        self.epochs
            .iter()
            .rev()
            .find(|e| e.reason != EpochReason::Backfill)
            .map_or(0, |e| e.epoch)
    }

    /// `start_offset` of epoch `epoch`'s first chunk: `0`, or for a `resumed`
    /// epoch the end of the live epoch it continues.
    pub fn epoch_base(&self, epoch: u32) -> u64 {
        self.epochs
            .get(epoch as usize)
            .and_then(|e| e.resumes_epoch)
            .filter(|&resumed| resumed < epoch)
            // Only one backfill is valid, so its predecessor always starts
            // at zero. Never recurse through unvalidated resumes_epoch links.
            .and_then(|resumed| self.last_chunk_end(resumed))
            .unwrap_or(0)
    }

    /// The source offset just past epoch `epoch`.
    pub fn epoch_end(&self, epoch: u32) -> u64 {
        self.last_chunk_end(epoch)
            .unwrap_or_else(|| self.epoch_base(epoch))
    }

    fn last_chunk_end(&self, epoch: u32) -> Option<u64> {
        self.chunks
            .iter()
            .rev()
            .find(|c| c.epoch == epoch)
            .map(|c| c.start_offset.saturating_add(c.bytes))
    }

    /// Where the client resumes reading its source. Use this, not
    /// `next_offset`: after a backfill `next_offset` is the end of the
    /// exporter's stream.
    pub fn live_next_offset(&self) -> u64 {
        self.epoch_end(self.live_epoch())
    }

    /// The current epoch is a backfill epoch, which is sealed: the client
    /// must call `client::resume_epoch` (or open a new epoch) to append.
    pub fn at_backfill_tail(&self) -> bool {
        self.epochs
            .last()
            .is_some_and(|e| e.reason == EpochReason::Backfill)
    }
}

impl Manifest {
    pub fn lifecycle(&self) -> Lifecycle {
        self.server
            .as_ref()
            .map_or(Lifecycle::Active, |s| s.lifecycle)
    }

    pub fn effective_state(&self) -> EffectiveState {
        if self.raw.state == RawState::Closed {
            return EffectiveState::Closed;
        }
        match self.lifecycle() {
            Lifecycle::Active => EffectiveState::Active,
            Lifecycle::Idle => EffectiveState::Idle,
            Lifecycle::Abandoned => EffectiveState::Abandoned,
            Lifecycle::Archived => EffectiveState::Archived,
        }
    }

    /// Whether the stored chunks were scrubbed (`raw.scrub` present). An
    /// unscrubbed manifest is quarantined by every reader.
    pub fn is_scrubbed(&self) -> bool {
        self.raw.scrub.is_some()
    }

    /// Whether normalized output exists and was built from the current raw
    /// content **and** epoch. Opening an epoch adds no chunk, so the content
    /// digest alone would not show that the output is for the previous epoch.
    pub fn normalized_is_current(&self) -> bool {
        self.server
            .as_ref()
            .and_then(|s| s.normalized.as_ref())
            .is_some_and(|n| {
                n.source_content_sha256 == self.raw.content_sha256
                    && n.source_epoch == self.raw.epoch
            })
    }
}

/// `RawFormat` as its file extension (`jsonl`, `ndjson`, `sqlite-rows`).
mod raw_format {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::layout::RawFormat;

    pub fn serialize<S: Serializer>(f: &RawFormat, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(f.extension())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<RawFormat, D::Error> {
        let s = String::deserialize(d)?;
        [RawFormat::Jsonl, RawFormat::Ndjson, RawFormat::SqliteRows]
            .into_iter()
            .find(|f| f.extension() == s)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown raw format {s:?}")))
    }
}
