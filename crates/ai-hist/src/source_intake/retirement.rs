//! Proof of remote support captured before a direct local source retires.
//! This is local ownership state, never a rewrite of acquired snapshots or
//! their optimistic revision fences.
use super::*;

pub(crate) struct Retained(Vec<EvidenceRecord>);

pub(crate) fn capture(conn: &Connection, source: &str, sid: &str) -> Result<Retained> {
    capture_matching(conn, source, sid, |record| retired_kind(record.kind))
}

/// A native rewrite retires only one anonymous projection. Leave the
/// matching canonical row in place and hand management to its connector.
pub(crate) fn retain_claude_prompt(
    conn: &Connection,
    sid: &str,
    ts: i64,
    prompt: &str,
) -> Result<bool> {
    let retained = capture_matching(conn, "claude", sid, |record| {
        record.kind == EvidenceKind::History
            && record.payload.get("event_uid").is_none_or(Value::is_null)
            && record.payload.get("timestamp_ms").and_then(Value::as_i64) == Some(ts)
            && record.payload.get("prompt").and_then(Value::as_str) == Some(prompt)
    })?;
    let Some(record) = retained.0.first() else {
        return Ok(false);
    };
    record_support(conn, "claude", sid, record)?;
    Ok(true)
}

/// A local reader has supplied the anonymous prompt again. Invalidate
/// the handoff even when deduplication left the canonical row untouched.
pub(crate) fn reclaim_claude_prompt(
    conn: &Connection,
    ts: i64,
    prompt: &str,
) -> Result<Option<i64>> {
    use rusqlite::OptionalExtension;
    if !conn
        .prepare_cached("SELECT 1 FROM local_retirement_support WHERE source='claude' LIMIT 1")?
        .exists([])?
    {
        return Ok(None);
    }
    let record = EvidenceRecord {
        kind: EvidenceKind::History,
        payload: serde_json::Map::from_iter([
            ("source".into(), "claude".into()),
            ("timestamp_ms".into(), ts.into()),
            ("prompt".into(), prompt.into()),
        ]),
        record_id: None,
        revision_id: None,
    };
    let removed = conn
        .prepare_cached(
            "DELETE FROM local_retirement_support WHERE source='claude' AND record_identity=?1",
        )?
        .execute([record.identity()])?;
    if removed == 0 {
        return Ok(None);
    }
    Ok(conn.query_row("SELECT id FROM history WHERE source='claude' AND timestamp_ms=?1 AND prompt=?2 AND event_uid IS NULL",
        rusqlite::params![ts,prompt], |row| row.get(0)).optional()?)
}

fn capture_matching(
    conn: &Connection,
    source: &str,
    sid: &str,
    include: impl Fn(&EvidenceRecord) -> bool,
) -> Result<Retained> {
    let mut retained = BTreeMap::new();
    let mut conflicts = BTreeMap::new();
    for observation in observations::list(conn, source, sid)? {
        if observation.key.location != SessionLocation::Remote {
            continue;
        }
        for item in read_snapshot(conn, &observation.key)?.records {
            if !include(&item.record) {
                continue;
            }
            let identity = item.record.identity();
            if item.record.matches_canonical(conn)? {
                let mut record = item.record;
                preserve_canonical_order(conn, &mut record)?;
                retained.entry(identity).or_insert(record);
            } else {
                // A conflicting retained snapshot is not authority to replace
                // the retiring source's data now or on a later replay.
                observations::protect_canonical_evidence(conn, &observation.key, &identity)?;
                conflicts.insert(identity, item.record);
            }
        }
    }
    for (identity, record) in conflicts {
        if !retained.contains_key(&identity) {
            record.revoke_unmatched_remote_share(conn)?;
        }
    }
    Ok(Retained(retained.into_values().collect()))
}

// Enrich only the transient retirement projection. A legacy observation does
// not assert order, but a matching canonical row already recorded it. Keep
// that evidence across deletion without changing the acquired snapshot.
fn preserve_canonical_order(conn: &Connection, record: &mut EvidenceRecord) -> Result<()> {
    use rusqlite::OptionalExtension;
    if record.kind != EvidenceKind::SessionEvent
        || record
            .payload
            .get("source_order")
            .is_some_and(|value| !value.is_null())
    {
        return Ok(());
    }
    let rank = conn.query_row(
        "SELECT source_order FROM session_events WHERE source=?1 AND session_id=?2 AND event_uid=?3 AND ts_ms=?4",
        rusqlite::params![record.payload["source"].as_str(),record.payload["session_id"].as_str(),record.payload["event_uid"].as_str(),record.payload["ts_ms"].as_i64()],
        |row| row.get::<_, Option<i64>>(0),
    ).optional()?.flatten();
    if let Some(rank) = rank {
        record
            .payload
            .insert("source_order".into(), serde_json::json!(rank));
    }
    Ok(())
}

fn retired_kind(kind: EvidenceKind) -> bool {
    matches!(
        kind,
        EvidenceKind::History
            | EvidenceKind::SessionEvent
            | EvidenceKind::ToolCall
            | EvidenceKind::FileEdit
            | EvidenceKind::SessionMarker
    )
}

fn record_support(
    conn: &Connection,
    source: &str,
    sid: &str,
    record: &EvidenceRecord,
) -> Result<()> {
    let identity = record.identity();
    conn.execute("INSERT OR IGNORE INTO local_retirement_support(source,session_id,record_identity) VALUES(?1,?2,?3)", rusqlite::params![source,sid,identity])?;
    conn.execute("DELETE FROM canonical_evidence_protection WHERE source=?1 AND session_id=?2 AND record_identity=?3", rusqlite::params![source,sid,identity])?;
    Ok(())
}

impl Retained {
    pub(crate) fn restore(self, conn: &Connection, source: &str, sid: &str) -> Result<()> {
        let restored = !self.0.is_empty();
        for record in self.0 {
            // Retirement may retain a row another side backs. Never overwrite
            // an intervening conflicting row, even within the caller's transaction.
            if record.exists(conn)? && !record.matches_canonical(conn)? {
                continue;
            }
            record.write(conn, SessionLocation::Remote)?;
            record_support(conn, source, sid, &record)?;
        }
        if restored {
            crate::store::refresh_project_identity(conn)?;
        }
        Ok(())
    }
}

pub(super) fn restore_management(
    conn: &Connection,
    key: &ObservationKey,
    mut snapshot: RecordSnapshot,
) -> Result<RecordSnapshot> {
    let supported = conn.prepare("SELECT record_identity FROM local_retirement_support WHERE source=?1 AND session_id=?2")?
        .query_map(rusqlite::params![key.source,key.session_id], |row| row.get::<_,String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    for item in &mut snapshot.records {
        if supported.contains(&item.record.identity()) && item.record.matches_canonical(conn)? {
            item.managed = true;
        }
    }
    Ok(snapshot)
}

// A managed winner must be compared before an unmanaged conflicting sibling;
// the latter is retained evidence, not authority over the canonical payload.
pub(super) fn previous_winners<'a>(
    conn: &Connection,
    snapshots: &'a BTreeMap<(u8, String, String), RecordSnapshot>,
) -> Result<BTreeMap<String, &'a EvidenceRecord>> {
    let mut previous_winners = BTreeMap::new();
    for snapshot in snapshots.values() {
        for item in &snapshot.records {
            let entry = previous_winners.entry(item.record.identity());
            if item.managed && item.record.matches_canonical(conn)? {
                entry
                    .and_modify(|record| *record = &item.record)
                    .or_insert(&item.record);
            } else {
                entry.or_insert(&item.record);
            }
        }
    }
    Ok(previous_winners)
}

// Do not let an old ownership proof authorize an unrelated later row that
// reuses an identity after every supporting connector withdrew it.
pub(super) fn retain_support<'a>(
    conn: &Connection,
    key: &ObservationKey,
    retained: impl Iterator<Item = &'a String>,
) -> Result<()> {
    let identities = serde_json::to_string(&retained.collect::<Vec<_>>())?;
    conn.execute("DELETE FROM local_retirement_support WHERE source=?1 AND session_id=?2 AND record_identity NOT IN (SELECT value FROM json_each(?3))", rusqlite::params![key.source,key.session_id,identities])?;
    Ok(())
}

// Retirement proved a particular payload, not permission for a conflicting
// sibling to inherit another connector's ownership of the same identity.
pub(super) fn may_inherit(
    conn: &Connection,
    record: &EvidenceRecord,
    prior: &[ManagedRecord],
) -> Result<bool> {
    let identity = record.identity();
    let supported = has_support(conn, record, &identity)?;
    Ok(!supported
        || prior
            .iter()
            .any(|item| item.managed && item.record.identity() == identity)
        || record.matches_canonical(conn)?)
}

fn has_support(conn: &Connection, record: &EvidenceRecord, identity: &str) -> Result<bool> {
    let supported: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM local_retirement_support WHERE record_identity=?1 AND source=?2 AND session_id=?3)",
        rusqlite::params![identity,record.payload.get("source").and_then(Value::as_str),record.payload.get("session_id").and_then(Value::as_str)],
        |row| row.get(0),
    )?;
    Ok(supported)
}

pub(super) fn management_allowed(
    conn: &Connection,
    record: &EvidenceRecord,
    prior: &[ManagedRecord],
    revoked: &BTreeSet<String>,
    previously_managed: &BTreeMap<String, EvidenceRecord>,
) -> Result<bool> {
    Ok(!revoked.contains(&record.identity())
        && may_inherit(conn, record, prior)?
        && (previously_managed.contains_key(&record.identity()) || !record.exists(conn)?))
}

pub(super) struct PriorEvidence {
    pub(super) snapshots: BTreeMap<(u8, String, String), RecordSnapshot>,
    pub(super) revoked: BTreeSet<String>,
    pub(super) previously_managed: BTreeMap<String, EvidenceRecord>,
}

pub(super) fn prior_evidence(tx: &Connection, key: &ObservationKey) -> Result<PriorEvidence> {
    let mut snapshots = BTreeMap::new();
    let mut ambiguous_local = false;
    for observed in observations::list(tx, &key.source, &key.session_id)? {
        let snapshot = read_snapshot(tx, &observed.key)?;
        // Direct local parsers and legacy rows do not yet prove per-record
        // ownership. Preserve canonical rows, even if byte-identical to remote
        // evidence, while retaining each remote snapshot separately.
        ambiguous_local |=
            observed.key.location == SessionLocation::Local && snapshot.covered_kinds.is_empty();
        let snapshot = restore_management(tx, &observed.key, snapshot)?;
        snapshots.insert(owner(&observed.key), snapshot);
    }
    let revoked = revoke_unproven(tx, key, &snapshots, ambiguous_local)?;
    let previously_managed = snapshots
        .values_mut()
        .flat_map(|snapshot| snapshot.records.iter_mut())
        .filter_map(|item| {
            let identity = item.record.identity();
            // Only the reconciliation view loses management. Other
            // connectors retain their snapshots and revision fences.
            if revoked.contains(&identity) {
                item.managed = false;
            }
            item.managed.then(|| (identity, item.record.clone()))
        })
        .collect();
    Ok(PriorEvidence {
        snapshots,
        revoked,
        previously_managed,
    })
}

fn revoke_unproven(
    tx: &Connection,
    key: &ObservationKey,
    snapshots: &BTreeMap<(u8, String, String), RecordSnapshot>,
    ambiguous_local: bool,
) -> Result<BTreeSet<String>> {
    let previous_winners = previous_winners(tx, snapshots)?;
    let mut revoked = observations::protected_canonical_evidence(tx, key)?;
    for (identity, record) in previous_winners {
        // A direct Claude session can remain present after one prompt has
        // explicitly retired. Its other local rows are still ambiguous.
        let retired_prompt = key.source == "claude"
            && record.kind == EvidenceKind::History
            && record.payload.get("event_uid").is_none_or(Value::is_null)
            && has_support(tx, record, &identity)?;
        if (ambiguous_local && !retired_prompt && record.exists(tx)?)
            || !record.matches_canonical(tx)?
        {
            observations::protect_canonical_evidence(tx, key, &identity)?;
            revoked.insert(identity);
        }
    }
    Ok(revoked)
}
