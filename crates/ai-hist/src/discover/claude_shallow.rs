//! A Claude shallow read: the head and tail folds over a bounded transcript.

use super::{
    claude_substantive_prompt, claude_timestamp, parse_record, push_unique, records, BoundedJsonl,
    Candidate, ShallowSession,
};
use anyhow::{Context, Result};
use std::collections::BTreeSet;
use std::path::Path;
use crate::ingest::claude_title::ClaudeTitles;
use serde_json::Value;

struct ClaudeHeadFold {
    pub(super) primary_record_seen: bool,
    pub(super) sidechain_records: usize,
    pub(super) identified_records: usize,
    pub(super) parsed_records: usize,
    pub(super) head_records_seen: usize,
}

fn claude_entrypoint(value: &Value, owner: Option<&str>) -> Option<String> {
    if owner.is_some() && value.get("sessionId").and_then(Value::as_str) != owner {
        return None;
    }
    value
        .get("entrypoint")?
        .as_str()
        .filter(|entrypoint| !entrypoint.is_empty())
        .map(str::to_owned)
}

/// One head record. `false` once every catalog field is settled and reading
/// further head lines cannot change the row.
fn fold_claude_head_line(
    session: &mut ShallowSession,
    models: &mut Vec<String>,
    fold: &mut ClaudeHeadFold,
    line: &[u8],
    sidecar_layout: bool,
    owner: Option<&str>,
) -> bool {
    fold.head_records_seen += 1;
    let Some(value) = parse_record(line) else {
        return true;
    };
    fold.parsed_records += 1;
    if is_inherited(&value, owner) {
        return true;
    }
    if value
        .get("sessionId")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.is_empty())
    {
        fold.identified_records += 1;
        if value.get("isSidechain").and_then(Value::as_bool) == Some(true) {
            fold.sidechain_records += 1;
        } else {
            fold.primary_record_seen = true;
        }
    }
    if session.cwd.is_none() {
        session.cwd = value.get("cwd").and_then(Value::as_str).map(str::to_string);
    }
    if let Some(branch) = value.get("gitBranch").and_then(Value::as_str) {
        session.git_branch = Some(branch.to_string());
    }
    if let Some(version) = value.get("version").and_then(Value::as_str) {
        session.agent_version = Some(version.to_string());
    }
    // Claude Code records the client (`cli` for the terminal,
    // `claude-desktop` for the Claude app, `sdk-ts` for an SDK run) on the
    // same records as `version`, so the head settles only after reading it.
    if session.originator.is_none() {
        session.originator = claude_entrypoint(&value, owner);
    }
    // `<synthetic>` is the placeholder on a notice Claude Code wrote
    // itself; no model by that name ran in the session.
    push_unique(
        models,
        value
            .pointer("/message/model")
            .and_then(Value::as_str)
            .filter(|model| !crate::ingest::is_claude_synthetic_placeholder_model(model)),
    );
    if let Some(ts) = claude_timestamp(&value) {
        session.first_activity_ms.get_or_insert(ts);
        session.last_activity_ms = Some(ts);
    }
    if session.first_prompt.is_none() {
        session.first_prompt = claude_substantive_prompt(&value);
    }
    // Every observed field is settled, a model has been seen, and the
    // file is not a sidecar -- by its layout, or by a primary record
    // in one laid out as a sidecar: nothing further in the head can
    // change the row (additional models stay best-effort), so stop
    // paying to parse it.
    let settled = (fold.primary_record_seen || !sidecar_layout)
        && !models.is_empty()
        && session.cwd.is_some()
        && session.git_branch.is_some()
        && session.agent_version.is_some()
        && session.first_activity_ms.is_some()
        && session.first_prompt.is_some();
    !settled
}

/// A record of the session a resumed or forked transcript inherited its
/// history from, when `owner` is the session the file belongs to.
fn is_inherited(value: &Value, owner: Option<&str>) -> bool {
    owner.is_some_and(|owner| {
        value
            .get("sessionId")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty() && id != owner)
    })
}

fn fold_claude_shallow_tail(
    session: &mut ShallowSession,
    bounded: &BoundedJsonl,
    owner: Option<&str>,
) {
    let mut need_last_activity = true;
    let mut need_branch = true;
    for line in bounded.tail_records_rev() {
        if !need_last_activity && !need_branch {
            break;
        }
        let Some(value) = parse_record(line) else {
            continue;
        };
        if is_inherited(&value, owner) {
            continue;
        }
        if need_last_activity {
            if let Some(ts) = claude_timestamp(&value) {
                session.last_activity_ms = Some(ts);
                need_last_activity = false;
            }
        }
        if need_branch {
            if let Some(branch) = value.get("gitBranch").and_then(Value::as_str) {
                session.git_branch = Some(branch.to_string());
                need_branch = false;
            }
        }
    }
}

/// Whether `line` could be a title record, without parsing it: whether it
/// names one of the title types anywhere. No length cap — a title record
/// carrying a long title and extra fields is still a title record.
fn may_hold_title(line: &[u8]) -> bool {
    let text = String::from_utf8_lossy(line);
    ["\"custom-title\"", "\"ai-title\"", "\"agent-name\""]
        .iter()
        .any(|needle| text.contains(needle))
}

/// The session's title from the bounded read: every title record in the head
/// and the tail, in file order, so the latest one wins (see
/// [`ClaudeTitles`]). For a file inside the head budget the tail walk is the
/// whole file. For a larger one, a rename recorded only between the two
/// regions is missed here and filled in by the full ingest.
fn fold_claude_shallow_title(
    session: &mut ShallowSession,
    bounded: &BoundedJsonl,
    owner: Option<&str>,
) {
    let mut titles = ClaudeTitles::default();
    if !bounded.tail.is_empty() {
        for value in records(&bounded.head)
            .filter(|line| may_hold_title(line))
            .filter_map(parse_record)
            .filter(|value| !is_inherited(value, owner))
        {
            titles.observe(&value);
        }
    }
    let tail: Vec<&[u8]> = bounded
        .tail_records_rev()
        .filter(|line| may_hold_title(line))
        .collect();
    for value in tail
        .into_iter()
        .rev()
        .filter_map(parse_record)
        .filter(|value| !is_inherited(value, owner))
    {
        titles.observe(&value);
    }
    session.title = titles.best();
    session.agent_name = titles.agent_name;
}

// Settled openings depend only on the transcript. An unresolved fork also
// depends on the native store. A failed native read must be retried.
pub(super) type NativeFiles = std::sync::Arc<[(std::path::PathBuf, String)]>;

const NATIVE_STORE: &str = ":claude-store:";
const SETTLED: &str = ":claude-opening";
const RETRY: &str = ":claude-retry";
const VERIFIED_FORK: &str = ":claude-native-opening";

pub(super) fn transcripts(env: &super::DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
    super::file_candidates(
        "claude",
        crate::ingest::scoped_files::claude_transcript_files_scoped(
            &env.claude_config_dir.join("projects"),
            env.path_scope(),
        )?,
        crate::file_stamp_and_modified,
    )
}

pub(super) fn fingerprint_inputs(env: &super::DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
    let mut inputs = transcripts(env)?;
    inputs.extend(super::file_candidates(
        "claude",
        crate::collect_matching_files(&env.claude_config_dir.join("projects"), "", "json")?,
        crate::file_stamp_and_modified,
    )?);
    inputs.extend(super::file_candidates(
        "claude",
        crate::ingest::sweep_phases::lifecycle::claude_desktop::session_files(&env.home),
        crate::file_stamp_and_modified,
    )?);
    Ok(inputs)
}

pub(super) fn candidates(env: &super::DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
    let mut candidates = transcripts(env)?;
    if !candidates.is_empty() {
        let files: NativeFiles =
            crate::ingest::sweep_phases::lifecycle::claude_desktop::stamped_session_files(&env.home).into();
        env.claude_files.replace(Some(files.clone()));
        if files.is_empty() {
            return Ok(candidates);
        }
        let hash = files.iter().fold(0u64, |acc, (path, stamp)| {
            acc.wrapping_add(super::fingerprint_hash("claude", &path.to_string_lossy(), stamp))
        });
        let stamp = format!("{}:{hash:016x}", files.len());
        for candidate in &mut candidates {
            if crate::ingest::is_claude_sidecar_file(Path::new(&candidate.locator)) {
                continue;
            }
            candidate.stamp.push_str(NATIVE_STORE);
            candidate.stamp.push_str(&stamp);
        }
    }
    Ok(candidates)
}

pub(super) fn read_file(
    scan: &super::ScanEnv<'_>,
    candidate: &Candidate,
) -> Result<Option<ShallowSession>> {
    let path = Path::new(&candidate.locator);
    let bounded = super::read_bounded_jsonl(scan, path)?;
    let identity = claude_session_id_from_bounded(&bounded, path, None);
    let mut row = identity.and_then(|id| read_claude_shallow(candidate, path, &bounded, id));
    let Some(stem) = crate::ingest::claude_primary_stem(path) else {
        return row;
    };

    // Most transcripts settle their owner and client without opening any
    // native files. Only an ambiguous primary transcript needs that index.
    let needs_native = match &row {
        Ok(Some(row)) => row.session_id != stem || row.originator.is_none(),
        Ok(None) => false,
        Err(_) => true,
    };
    let mut stamp_kind = SETTLED;
    if needs_native {
        let (is_fork, unread) =
            crate::ingest::sweep_phases::lifecycle::claude_desktop::is_fork(scan.home, &stem, scan.claude_files);
        if is_fork {
            stamp_kind = VERIFIED_FORK;
            row = read_claude_shallow(candidate, path, &bounded, (Some(stem), true));
            if let Ok(Some(row)) = &mut row {
                row.originator.get_or_insert_with(|| "claude-desktop".into());
            }
        } else if unread > 0 {
            stamp_kind = RETRY;
        } else {
            // Keep the native store stamp. New evidence rechecks this row.
            return row;
        }
    }
    if let Ok(Some(row)) = &mut row {
        let base = transcript_stamp(&candidate.stamp);
        row.source_stamp = Some(super::stored_stamp(&format!("{base}{stamp_kind}")));
    }
    row
}

fn transcript_stamp(stamp: &str) -> &str {
    stamp.split_once(NATIVE_STORE).map_or(stamp, |(raw, _)| raw)
}

pub(super) fn local_provider(provider: &dyn super::ShallowSessionProvider) -> bool {
    provider.source() == "claude"
        && provider.connector_id() == "claude"
        && provider.location() == super::SessionLocation::Local
        && provider.connector_instance() == "default"
}

// The source stamp of a settled row can be reused by discovery and hooks
// as long as the transcript itself is unchanged.
pub(super) fn same_transcript(stored: &str, expected: &str) -> bool {
    stored.strip_suffix(SETTLED).or_else(|| stored.strip_suffix(VERIFIED_FORK))
        == Some(transcript_stamp(expected))
}

pub(super) fn stamp_for_row(
    conn: &rusqlite::Connection,
    provider: &dyn super::ShallowSessionProvider,
    row: &ShallowSession,
    expected: &str,
) -> Result<String> {
    if local_provider(provider) {
        if let Some(stamp) = &row.source_stamp {
            let base = transcript_stamp(expected);
            if stamp.strip_suffix(VERIFIED_FORK) == Some(base) {
                retire_inherited_locator(conn, provider, row, base)?;
                return Ok(stamp.clone());
            }
            if same_transcript(stamp, expected) || stamp.strip_suffix(RETRY) == Some(base) {
                return Ok(stamp.clone());
            }
        }
    }
    Ok(expected.to_owned())
}

// Before native evidence arrived, the only visible id may have been the
// parent's. Retire that binding in this window's transaction while retaining
// the parent's historical session and observations from any other source.
fn retire_inherited_locator(
    conn: &rusqlite::Connection,
    provider: &dyn super::ShallowSessionProvider,
    row: &ShallowSession,
    base: &str,
) -> Result<()> {
    let Some(path) = row.raw_path.as_deref() else {
        return Ok(());
    };
    let mut query = conn.prepare_cached(
        "SELECT session_id, source_stamp FROM session_observations
         WHERE source='claude' AND location='local' AND connector_id='claude'
           AND connector_instance='default' AND access_state='available'
           AND raw_locator=?1 AND session_id<>?2 AND source_stamp IS NOT NULL",
    )?;
    let rows = query.query_map(rusqlite::params![path, row.session_id], |record| {
        Ok((record.get::<_, String>(0)?, record.get::<_, String>(1)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, previous) in rows {
        // Scanner versions describe how the bytes were read. A previous
        // scanner can have bound the exact same file to its inherited id.
        let previous = transcript_stamp(&previous);
        let previous = previous.strip_suffix(RETRY)
            .or_else(|| previous.strip_suffix(SETTLED))
            .or_else(|| previous.strip_suffix(VERIFIED_FORK))
            .unwrap_or(previous);
        let Some((_, old_file)) = previous.split_once(':') else { continue };
        if !base.split_once(':').is_some_and(|(_, file)| file == old_file) {
            continue;
        }
        let key = super::observation_key(provider, "claude", &id);
        crate::observations::set_access(conn, &key, "unavailable")?;
        conn.execute(
            "UPDATE sessions SET raw_path=NULL WHERE source='claude' AND session_id=?1 AND raw_path=?2",
            rusqlite::params![id, path],
        )?;
        super::observed_stamps::note_observation(conn, provider, "claude", &id, path);
    }
    Ok(())
}

pub(crate) fn claude_shallow_session_from_bytes(
    candidate: &Candidate,
    bytes: &[u8],
) -> Result<Option<ShallowSession>> {
    let bounded = super::bounded_jsonl_from_bytes(bytes);
    let path = Path::new(&candidate.locator);
    let identity = claude_session_id_from_bounded(&bounded, path, candidate.session_id.as_deref())?;
    let mut row = read_claude_shallow(candidate, path, &bounded, identity)?;
    if let Some(row) = &mut row {
        if row.originator.is_none() {
            row.originator = first_owned_client(records(bytes), &row.session_id);
        }
        if row.originator.is_some() && candidate.session_id.is_some() {
            row.source_stamp = Some(super::stored_stamp(&format!("{}{SETTLED}", candidate.stamp)));
        }
    }
    Ok(row)
}

fn first_owned_client<'a>(lines: impl Iterator<Item = &'a [u8]>, owner: &str) -> Option<String> {
    lines
        .filter_map(parse_record)
        .find_map(|value| claude_entrypoint(&value, Some(owner)))
}

fn read_claude_shallow(
    candidate: &Candidate,
    path: &Path,
    bounded: &BoundedJsonl,
    identity: (Option<String>, bool),
) -> Result<Option<ShallowSession>> {
    let mut session = ShallowSession {
        source: "claude".into(),
        raw_path: Some(candidate.locator.clone()),
        ..Default::default()
    };
    let mut models = Vec::new();
    let (session_id, inherits) = identity;
    let owner = session_id.as_deref().filter(|_| inherits);
    // A subagent sidecar transcript is its own file whose records carry the
    // *parent's* sessionId (see `ingest_claude_transcript`). Enumerating it
    // as a session would emit the parent twice per run and let the two
    // files fight over one row's raw_path/source_stamp, so the stamp never
    // matched again and one of them was re-read forever.
    let sidecar_layout = crate::ingest::is_claude_sidecar_file(path);
    let mut head = ClaudeHeadFold {
        primary_record_seen: false,
        sidechain_records: 0,
        identified_records: 0,
        parsed_records: 0,
        head_records_seen: 0,
    };
    for line in bounded.head_records() {
        if !fold_claude_head_line(
            &mut session,
            &mut models,
            &mut head,
            line,
            sidecar_layout,
            owner,
        ) {
            break;
        }
    }
    // The head bytes can contain more lines than the general metadata fold.
    // Only this contiguous prefix can still reveal the fork's opening client.
    if let Some(owner) = owner.filter(|_| session.originator.is_none()) {
        session.originator =
            first_owned_client(records(&bounded.head).skip(head.head_records_seen), owner);
    }
    fold_claude_shallow_tail(&mut session, bounded, owner);
    fold_claude_shallow_title(&mut session, bounded, owner);
    // A file laid out as a sidecar whose every identified head record is a
    // sidechain row is a subagent's transcript, for a session whose own
    // transcript is enumerated separately. A primary transcript of only
    // sidechain rows -- inline Task traffic from Claude Code versions that
    // wrote it there -- is still that session's transcript.
    if sidecar_layout
        && crate::ingest::claude_records_are_all_sidechain(
            head.identified_records,
            head.sidechain_records,
        )
    {
        return Ok(None);
    }
    // A file with complete records that parse as nothing is corrupt, not a
    // session. Publishing it under its file stem would put a fabricated
    // row in the catalog and hide the corruption; a diagnostic names it.
    // A file with no complete records at all is merely empty (a session
    // that has just started) and is simply not a session yet.
    if head.parsed_records == 0 {
        anyhow::ensure!(
            head.head_records_seen == 0,
            "no parseable JSON records in the first {} record(s)",
            head.head_records_seen
        );
        return Ok(None);
    }
        let Some(session_id) = session_id.or_else(|| {
            path.file_stem()
                .and_then(|s| s.to_str())
                .map(str::to_string)
                .filter(|s| !s.is_empty())
        }) else {
            return Ok(None);
        };
        session.session_id = session_id;
        session.models = models;
        Ok(Some(session))
}

/// The session a bounded Claude transcript belongs to, and whether its
/// records also name another session.
///
/// One id is the session. Several are accepted only when one is the file's
/// stem: a resumed or forked conversation copies its origin's records into a
/// new file named after itself, and those records are inherited history.
fn claude_session_id_from_bounded(
    bounded: &BoundedJsonl,
    path: &Path,
    verified_owner: Option<&str>,
) -> Result<(Option<String>, bool)> {
    let session_ids = bounded
        .head_records()
        .chain(bounded.tail_records_rev())
        .filter_map(parse_record)
        .filter_map(|value| {
            value
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
        .collect::<BTreeSet<_>>();
    // A complete hook snapshot or a native fork record can prove the owner
    // even when only inherited records appear in the two bounded regions.
    if let Some(owner) = verified_owner {
        return Ok((Some(owner.into()), session_ids.iter().any(|id| id != owner)));
    }
    if session_ids.len() <= 1 {
        return Ok((session_ids.into_iter().next(), false));
    }
    let owner = crate::ingest::claude_primary_stem(path)
        .filter(|stem| session_ids.contains(stem))
        .context("conflicting sessionId values in Claude transcript")?;
    Ok((Some(owner), true))
}
