//! Passive local Grok Bot transcript replicas. The Electron store is a bounded
//! tail, so every capture adds native entry IDs without retiring older rows.
use super::acquisition::read_window;
use super::*;
use crate::discover::{Candidate, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider};
use crate::hydrate::{IngestOutcome, SelectedIngest, SelectedIngestResult};
use crate::sources::catalog::{Discovery, Fixtures, Hydration, LocalSource, Relationships};
use crate::EvidenceKind;
use anyhow::Context;

mod format;
mod normalize;
pub(crate) mod profile;
pub(crate) mod recovery;
mod roster;
mod weekly;
mod weekly_write;
mod window;

const ID: &str = "grok-bot";
const GENERATION: &str = "grok_bot_v3";
const HEAD_LIMIT: u64 = 8 * 1024;
const TAIL_LIMIT: u64 = 32 * 1024;
const REPLICA_LIMIT: u64 = 2 * 1024 * 1024;
const ROSTER_LIMIT: u64 = 512 * 1024;

pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: ID,
    discovery: Discovery::Provider(|| Box::<Provider>::default()),
    hydration: Hydration::Parser(ingest),
    transcript_roots: |roots| roots.for_provider(ID).to_vec(),
    relationships: Relationships {
        stable_child_identity: "always",
        records_agent_type: true,
        records_spawn_time: true,
        records_evidence_locator: true,
    },
    resume: None,
    fixtures: Fixtures::Dir(ID),
};
pub(crate) const METADATA: ProviderMetadata = ProviderMetadata {
    markers: true,
    message_ids: MessageIdOrigin::Mixed,
    usage: None,
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter {
    generation: GENERATION,
    acquire,
    sweep: super::Sweep::Snapshot(sweep),
    resolve_roots,
    watch_roots: |roots| {
        roots
            .for_provider(ID)
            .iter()
            .cloned()
            .map(WatchRoot::tree)
            .collect()
    },
});

#[derive(Clone, Copy)]
enum DesktopPlatform {
    Macos,
    Windows,
    Linux,
}

fn resolve_roots(home: &Path, use_env: bool) -> ResolvedProviderRoots {
    // `cfg!` rather than `#[cfg]`, so every variant is built on every target
    // and the cross-platform root test exercises the same code.
    let platform = if cfg!(target_os = "macos") {
        DesktopPlatform::Macos
    } else if cfg!(target_os = "windows") {
        DesktopPlatform::Windows
    } else {
        DesktopPlatform::Linux
    };
    resolve_roots_for_platform(home, use_env, platform)
}

fn resolve_roots_for_platform(
    home: &Path,
    use_env: bool,
    platform: DesktopPlatform,
) -> ResolvedProviderRoots {
    let override_dir = use_env
        .then(|| std::env::var("GROK_BOT_USER_DATA").ok())
        .flatten()
        .filter(|value| !value.is_empty());
    let user_data = match override_dir {
        Some(value) if value == "~" => home.to_path_buf(),
        Some(value) if value.starts_with("~/") => home.join(&value[2..]),
        Some(value) => PathBuf::from(value),
        None => default_user_data(home, use_env, platform),
    };
    vec![user_data.join("sand-client-persistence")].into()
}

fn default_user_data(home: &Path, use_env: bool, platform: DesktopPlatform) -> PathBuf {
    match platform {
        DesktopPlatform::Macos => home.join("Library/Application Support/Grok Bot"),
        DesktopPlatform::Windows => use_env
            .then(|| std::env::var_os("APPDATA"))
            .flatten()
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData/Roaming"))
            .join("Grok Bot"),
        DesktopPlatform::Linux => use_env
            .then(|| std::env::var_os("XDG_CONFIG_HOME"))
            .flatten()
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or_else(|| home.join(".config"))
            .join("Grok Bot"),
    }
}

fn candidate_stamp(path: &Path, slot: &str) -> Result<(String, Option<i64>)> {
    let (mut stamp, modified) = crate::file_stamp_and_modified(path)?;
    let roster = format::roster_path(path, slot);
    // The roster is optional title metadata; an unreadable one never hides
    // the transcript it describes.
    if let Ok((roster_stamp, _)) = crate::file_stamp_and_modified(&roster) {
        stamp.push(':');
        stamp.push_str(&roster_stamp);
    }
    // The mode changes which sessions a file yields, so it is part of the stamp.
    if weekly::enabled() {
        stamp.push_str(":weekly");
    }
    Ok((stamp, modified))
}

#[derive(Default)]
struct Provider {
    rosters: roster::RosterCache,
}
impl ShallowSessionProvider for Provider {
    fn begin_discovery_pass(
        &self,
    ) -> Result<Option<Box<dyn crate::discover::DiscoveryPassGuard + '_>>> {
        Ok(Some(Box::new(self.rosters.begin())))
    }
    fn source(&self) -> &'static str {
        ID
    }
    fn evidence_kinds(&self) -> &'static [EvidenceKind] {
        &[
            EvidenceKind::History,
            EvidenceKind::SessionEvent,
            EvidenceKind::SessionMarker,
            EvidenceKind::Relationship,
        ]
    }
    fn enumerate(&self, env: &DiscoveryEnv<'_>, _: Option<usize>) -> Result<Vec<Candidate>> {
        let mut out = Vec::new();
        for root in env.provider_roots.for_provider(ID) {
            if env.path_scope().is_some_and(|scope| !scope.mentions(root)) {
                continue;
            }
            match std::fs::read_dir(root) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error).with_context(|| format!("Grok Bot root {}", root.display()))
                }
                Ok(entries) => {
                    for entry in entries {
                        crate::ingest::check_capture_cancelled()?;
                        let path = entry?.path();
                        let Some((slot, _)) = format::replica_identity(&path) else {
                            continue;
                        };
                        if !path.is_file() {
                            continue;
                        }
                        let (stamp, recency_hint_ms) = candidate_stamp(&path, &slot)?;
                        out.push(Candidate {
                            source: ID,
                            locator: path.to_string_lossy().into_owned(),
                            session_id: None,
                            recency_hint_ms,
                            stamp,
                        });
                    }
                }
            }
        }
        out.sort_by(|a, b| a.locator.cmp(&b.locator));
        out.dedup_by(|a, b| a.locator == b.locator);
        Ok(out)
    }
    fn read_access(&self) -> crate::discover::ShallowReadAccess {
        crate::discover::ShallowReadAccess::Catalog
    }
    fn read_shallow(
        &self,
        scan: &ScanEnv<'_>,
        conn: Option<&Connection>,
        candidate: &Candidate,
    ) -> Result<Option<ShallowSession>> {
        let path = Path::new(&candidate.locator);
        let (_, sid) = format::replica_identity(path).context("GROK_BOT_INVALID_KEY")?;
        let (head, tail) = read_window(
            &AcquisitionContext::new(ID, scan.provider_roots),
            path,
            HEAD_LIMIT,
            TAIL_LIMIT,
        )?;
        scan.note_open();
        scan.note_bytes((head.len() + tail.len()) as u64);
        scan.note_records(1);
        anyhow::ensure!(
            format::number_hint(&head, "schemaVersion") == Some(1),
            "GROK_BOT_UNSUPPORTED_SCHEMA: transcript replica version 1 required"
        );
        if let Some(conn) = conn {
            weekly_write::check_identity(conn, &sid, path)?;
        }
        let last = if tail.is_empty() { &head } else { &tail };
        let persisted = format::number_hint(last, "persistedAt");
        let has_weeks = match conn {
            Some(conn) => weekly_write::has_weeks(conn, &sid)?,
            None => false,
        };
        let mut last_entry = format::last_entry(last);
        if last_entry.is_none() && (weekly::enabled() || has_weeks) {
            // A final entry longer than the tail, such as a long call, keeps
            // its id and time outside it. They choose the session, so read the
            // whole replica rather than list one the entry may not belong to.
            let context = AcquisitionContext::new(ID, scan.provider_roots);
            last_entry = replica_last_entry(&context, path, scan)?;
            if last_entry.is_none() {
                return Ok(None);
            }
        }
        let last_activity_ms = last_entry
            .as_ref()
            .and_then(format::last_activity)
            .or_else(|| format::number_hint(last, "timestampMs"));
        let mut first_activity_ms = format::first_number_hint(&head, "timestampMs");
        let mut title = self.rosters.title(path, scan);
        // The session that holds the tail's last entry, else (switch on) the
        // week of its own time. Older weeks appear once a sweep or hydration
        // writes them.
        let listed = weekly_write::listed_session(
            conn,
            &sid,
            last_entry.as_ref().and_then(|entry| entry["id"].as_str()),
            last_entry
                .as_ref()
                .and_then(|entry| entry["timestampMs"].as_i64())
                .or_else(|| format::number_hint(last, "timestampMs")),
        )?;
        // With several sessions the window's head may be another one's entry:
        // it dates the listed session only when it belongs there, else full
        // capture sets the start.
        if listed != sid || has_weeks {
            first_activity_ms = match format::first_entry(&head) {
                Some((id, ts))
                    if weekly_write::listed_session(conn, &sid, Some(&id), Some(ts))? == listed =>
                {
                    Some(ts)
                }
                _ => None,
            };
        }
        if let Some(week) = weekly::week_in(&sid, &listed) {
            title = title.map(|name| format!("{name} · {week}"));
        }
        Ok(Some(ShallowSession {
            source: ID.into(),
            session_id: listed,
            title,
            first_activity_ms,
            last_activity_ms,
            raw_path: Some(candidate.locator.clone()),
            source_stamp: Some(format!("{}:{persisted:?}", candidate.stamp)),
            discovery_state: "shallow".into(),
            ..Default::default()
        }))
    }
}

/// The last keyable entry of a whole replica, or `None` when it has none. A
/// failed read is an error, not `None`: discovery remembers a file that is no
/// session until it changes, but reads one that failed again.
fn replica_last_entry(
    context: &AcquisitionContext<'_>,
    path: &Path,
    scan: &ScanEnv<'_>,
) -> Result<Option<Value>> {
    anyhow::ensure!(
        std::fs::metadata(path)?.len() <= REPLICA_LIMIT,
        "GROK_BOT_REPLICA_TOO_LARGE"
    );
    let bytes = context.read(path)?;
    scan.note_open();
    scan.note_bytes(bytes.len() as u64);
    let replica: Value =
        serde_json::from_slice(&bytes).context("GROK_BOT_INVALID_REPLICA: JSON")?;
    let entries = format::valid_replica(&replica)?;
    Ok(entries.last().map(|entry| (*entry).clone()))
}

fn snapshot(path: &Path, context: &AcquisitionContext<'_>) -> Result<AcquiredSession> {
    let (slot, sid) = format::replica_identity(path).context("GROK_BOT_INVALID_KEY")?;
    context.validate(path)?;
    anyhow::ensure!(
        std::fs::metadata(path)?.len() <= REPLICA_LIMIT,
        "GROK_BOT_REPLICA_TOO_LARGE"
    );
    let bytes = context.read(path)?;
    let replica: Value =
        serde_json::from_slice(&bytes).context("GROK_BOT_INVALID_REPLICA: JSON")?;
    let count = format::valid_replica(&replica)?.len() as i64;
    let roster_path = format::roster_path(path, &slot);
    let mut paths = vec![path.to_path_buf()];
    // The roster only supplies titles: one this adapter cannot read, or rows
    // in a newer schema, leave the transcript readable without a title.
    let (roster, roster_bytes) = match read_roster(&roster_path, context) {
        Some((roster, bytes)) => {
            paths.push(roster_path);
            (Some(roster), bytes)
        }
        None => (None, 0),
    };
    let mut payload = serde_json::json!({"session_id":sid,"replica":replica,"roster":roster});
    if weekly::enabled() {
        payload["weekly"] = Value::Bool(true);
    }
    Ok(AcquiredSession::new(
        payload,
        (bytes.len() + roster_bytes) as i64,
        count,
        paths,
    ))
}

fn read_roster(path: &Path, context: &AcquisitionContext<'_>) -> Option<(Value, usize)> {
    read_roster_observed(path, context, |_| {})
}

fn read_roster_observed(
    path: &Path,
    context: &AcquisitionContext<'_>,
    observed: impl FnOnce(usize),
) -> Option<(Value, usize)> {
    let metadata = std::fs::metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() > ROSTER_LIMIT {
        return None;
    }
    let bytes = context.read(path).ok()?;
    observed(bytes.len());
    let roster = serde_json::from_slice(&bytes).ok()?;
    Some((roster, bytes.len()))
}

fn acquire(
    options: &HydrateSessionOptions,
    path: &Path,
    context: &AcquisitionContext<'_>,
) -> Result<AcquiredSession> {
    let snapshot = snapshot(path, context)?;
    // A week session hydrates through its bot's file, which writes every
    // session the window's entries belong to. `ingest` checks the week.
    let bot = snapshot.payload["session_id"].as_str();
    let requested = options.session_id.as_str();
    anyhow::ensure!(
        bot == Some(requested) || bot == Some(weekly::bot_of(requested)),
        "SESSION_SOURCE_MISMATCH: Grok Bot native identity changed"
    );
    Ok(snapshot)
}

fn ingest(ctx: SelectedIngest<'_>) -> Result<SelectedIngestResult> {
    let snapshot = ctx
        .provider_session
        .context("Grok Bot acquisition snapshot missing")?;
    normalize::write(
        ctx.conn,
        &snapshot.payload,
        ctx.path.context("Grok Bot path missing")?,
    )?;
    // The window's entries go to the sessions they belong to, which need not
    // include the requested one: the tail may have moved past its week, or
    // belong to weeks when the per-bot session was asked for. Failing rolls
    // the writes back rather than marking an empty session hydrated. A
    // replica with no entries at all is the per-bot session's own.
    let bot = format::string(&snapshot.payload, "session_id")?;
    let requested = &ctx.options.session_id;
    anyhow::ensure!(
        (requested == bot && snapshot.records == 0)
            || weekly_write::holds_entries(ctx.conn, requested)?,
        "GROK_BOT_WEEK_NOT_STORED: the app's local tail has no entries of this session and none are stored"
    );
    Ok((
        IngestOutcome {
            records: snapshot.records,
            ..Default::default()
        },
        Vec::new(),
        None,
    ))
}

fn unchanged(ctx: &SweepContext<'_>, cached: Option<&Value>, stamp: &str) -> Result<bool> {
    let Some(cached) = cached else {
        return Ok(false);
    };
    let Some(sid) = cached["sid"].as_str() else {
        return Ok(false);
    };
    if cached["stamp"].as_str() != Some(stamp) || cached["generation"].as_str() != Some(GENERATION)
    {
        return Ok(false);
    }
    // Re-read the file when the bot has no session yet, or when the sweep
    // must repair any of them: the bot's own or one of its weeks.
    let sessions = weekly_write::bot_sessions(ctx.conn, sid)?;
    Ok(!sessions.is_empty()
        && !sessions
            .iter()
            .any(|session| ctx.repairs.contains(ID, session)))
}

fn sweep(ctx: SweepContext<'_>) -> Result<SweepResult> {
    let env = DiscoveryEnv::with_provider_roots(ctx.conn, ctx.roots.clone())
        .with_path_scope(ctx.paths.cloned());
    let mut result = SweepResult::default();
    let cache_key = "grok_bot_file_stamps";
    let mut cache = ctx
        .state
        .get(cache_key)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let candidates = Provider::default().enumerate(&env, None)?;
    if ctx.paths.is_none() {
        let visited: std::collections::BTreeSet<_> =
            candidates.iter().map(|c| c.locator.as_str()).collect();
        cache.retain(|path, _| visited.contains(path.as_str()));
    }
    for candidate in candidates {
        crate::ingest::check_capture_cancelled()?;
        let path = Path::new(&candidate.locator);
        let stamp = match read_window(
            &AcquisitionContext::new(ID, ctx.roots),
            path,
            HEAD_LIMIT,
            TAIL_LIMIT,
        ) {
            // candidate.stamp already carries the weekly mode tag.
            Ok((head, tail)) => format!(
                "{}:{:?}",
                candidate.stamp,
                format::number_hint(if tail.is_empty() { &head } else { &tail }, "persistedAt")
            ),
            Err(error) => {
                eprintln!("Grok Bot {}: {error:#}", path.display());
                result.unread += 1;
                continue;
            }
        };
        if unchanged(&ctx, cache.get(&candidate.locator), &stamp)? {
            continue;
        }
        let ingest = || -> Result<(usize, String)> {
            let snapshot = snapshot(path, &AcquisitionContext::new(ID, ctx.roots))?;
            let tx = crate::store::immediate_transaction(ctx.conn)?;
            let inserted = normalize::write(&tx, &snapshot.payload, path)?;
            tx.commit()?;
            Ok((
                inserted,
                format::string(&snapshot.payload, "session_id")?.to_owned(),
            ))
        };
        match ingest() {
            Ok((inserted, sid)) => {
                result.inserted += inserted;
                cache.insert(
                    candidate.locator.clone(),
                    serde_json::json!({"stamp":stamp,"generation":GENERATION,"sid":sid}),
                );
            }
            Err(error) => {
                crate::ingest::check_capture_cancelled()?;
                eprintln!("Grok Bot {}: {error:#}", path.display());
                cache.remove(&candidate.locator);
                result.unread += 1;
            }
        }
    }
    ctx.state.insert(cache_key.into(), Value::Object(cache));
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_roots_covers_desktop_platforms() {
        let home = Path::new("/fixture-home");
        for (platform, relative) in [
            (
                DesktopPlatform::Macos,
                "Library/Application Support/Grok Bot/sand-client-persistence",
            ),
            (
                DesktopPlatform::Windows,
                "AppData/Roaming/Grok Bot/sand-client-persistence",
            ),
            (
                DesktopPlatform::Linux,
                ".config/Grok Bot/sand-client-persistence",
            ),
        ] {
            let roots = resolve_roots_for_platform(home, false, platform);
            assert_eq!(roots.paths, vec![home.join(relative)]);
        }
    }
}
