use super::*;
use crate::observations::{self, ObservationKey, SessionObservation};
use crate::{EvidenceKind, EvidenceRecord, NormalizedSourceEvidence};

fn rewrite(f: &Fixture, store: &SessionStore, from: &str, to: &str) {
    let contents = fs::read_to_string(&f.path).unwrap();
    assert!(contents.contains(from));
    fs::write(&f.path, contents.replacen(from, to, 1)).unwrap();
    store.sync(f.options(false)).unwrap();
}

#[test]
fn regular_reader_tracks_successive_replacements() {
    let f = large();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    rewrite(&f, &store, "old-0", "replacement");
    rewrite(&f, &store, "replacement", "final");
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt IN ('old-0','replacement')"
        ),
        0
    );
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='final'"),
        1
    );
}

#[test]
fn same_session_prompt_survives_until_last_contributor_changes() {
    let f = large();
    let contents = fs::read_to_string(&f.path)
        .unwrap()
        .replacen("old-1\"", "old-0\"", 1);
    fs::write(&f.path, &contents).unwrap();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    let mut lines = contents.lines().map(str::to_owned).collect::<Vec<_>>();
    lines[0] = lines[0].replace("old-0", "changed");
    lines.swap(0, 1);
    fs::write(&f.path, lines.join("\n") + "\n").unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='old-0'"),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='changed'"
        ),
        1
    );
    rewrite(&f, &store, "old-0", "last");
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='old-0'"),
        0
    );
}

#[test]
fn local_rewrite_preserves_matching_connector_prompt() {
    let f = large();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    let mut conn = crate::open_db(store.db_path()).unwrap();
    let key = ObservationKey {
        source: "claude".into(),
        session_id: SESSION.into(),
        location: SessionLocation::Remote,
        connector_id: "remote".into(),
        connector_instance: "default".into(),
    };
    observations::upsert(
        &conn,
        &SessionObservation {
            key: key.clone(),
            raw_locator: Some("remote".into()),
            source_stamp: Some("one".into()),
            discovery_state: "full".into(),
            access_state: "available".into(),
            updated_ms: 1,
            first_prompt: None,
            last_assistant_text: None,
        },
    )
    .unwrap();
    let record = EvidenceRecord {
        kind: EvidenceKind::History,
        payload: json!({
            "source":"claude", "session_id":SESSION, "timestamp_ms":parse_iso_ms(OLD_TIME).unwrap(),
            "prompt":"old-0", "prompt_hash":prompt_hash("old-0")
        })
        .as_object()
        .unwrap()
        .clone(),
        record_id: None,
        revision_id: None,
    };
    assert!(record.matches_canonical(&conn).unwrap());
    let submit = |conn: &mut Connection, records| {
        let revision = observations::revision(conn, &key).unwrap().unwrap();
        crate::source_intake::apply_normalized(
            conn,
            &key,
            &revision,
            NormalizedSourceEvidence {
                source_stamp: "one".into(),
                source_bytes: 1,
                covered_kinds: vec![EvidenceKind::History],
                records,
            },
            false,
            std::time::Instant::now(),
        )
        .unwrap();
    };
    let mut restored = record.clone();
    restored.payload.insert("prompt".into(), "old-1".into());
    restored
        .payload
        .insert("prompt_hash".into(), prompt_hash("old-1").into());
    submit(&mut conn, vec![record.clone(), restored.clone()]);
    let snapshot = observations::evidence(&conn, &key).unwrap();
    rewrite(&f, &store, "old-0", "changed");
    rewrite(&f, &store, "old-1\"", "second\"");
    rewrite(&f, &store, "second", "old-1");
    assert!(record.matches_canonical(&conn).unwrap());
    assert_eq!(observations::evidence(&conn, &key).unwrap(), snapshot);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='changed'"
        ),
        1
    );
    let claims = "SELECT count(*) FROM claude_project_prompts p
                  JOIN history h ON h.id=p.history_id WHERE h.prompt='old-0'";
    assert_eq!(count(&store, claims), 0);
    submit(&mut conn, vec![]);
    assert!(!record.exists(&conn).unwrap());
    assert!(restored.matches_canonical(&conn).unwrap());
}

#[test]
fn multiblock_survivor_keeps_shared_prompt_and_block_prefix_does_not() {
    let f = large();
    let base = fs::read_to_string(&f.path).unwrap();
    let multi_blocks = |uuid: &str, ts: &str| {
        json!({
            "type": "user", "sessionId": SESSION, "uuid": uuid, "timestamp": ts,
            "cwd": "/work/proj",
            "message": { "role": "user", "content": [
                { "type": "text", "text": "alpha" },
                { "type": "text", "text": "beta" }
            ]}
        })
        .to_string()
    };
    let single = |uuid: &str, ts: &str, text: &str| {
        json!({
            "type": "user", "sessionId": SESSION, "uuid": uuid, "timestamp": ts,
            "cwd": "/work/proj",
            "message": { "role": "user", "content": text }
        })
        .to_string()
    };
    let ts_same = "2026-09-01T00:00:01Z";
    let ts_prefix = "2026-09-01T00:00:02Z";
    let initial = format!(
        "{}\n{}\n{}\n{}\n{base}",
        single("mb-u1", ts_same, "alpha\nbeta"),
        multi_blocks("mb-u2", ts_same),
        single("mb-u3", ts_prefix, "alpha"),
        multi_blocks("mb-u4", ts_prefix),
    );
    fs::write(&f.path, &initial).unwrap();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    // Replay unchanged multi-block records BEFORE edited single-string records.
    let replayed = format!(
        "{}\n{}\n{}\n{}\n{base}",
        multi_blocks("mb-u2", ts_same),
        single("mb-u1", ts_same, "gamma"),
        multi_blocks("mb-u4", ts_prefix),
        single("mb-u3", ts_prefix, "delta"),
    );
    fs::write(&f.path, replayed).unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='alpha\nbeta' AND timestamp_ms=1788220801000"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='alpha' AND timestamp_ms=1788220802000"
        ),
        0
    );
}

#[test]
fn cross_session_handoff_transfers_claim_so_second_session_can_retire() {
    let f = large();
    let sibling = f.path.parent().unwrap().join("session-b.jsonl");
    let ts = "2026-09-01T00:00:03Z";
    let line = |sid: &str, uuid: &str, text: &str| {
        json!({
            "type": "user", "sessionId": sid, "uuid": uuid, "timestamp": ts,
            "cwd": "/work/proj",
            "message": { "role": "user", "content": text }
        })
        .to_string()
    };
    let base = fs::read_to_string(&f.path).unwrap();
    fs::write(
        &f.path,
        format!("{}\n{base}", line(SESSION, "xs-a", "shared-x")),
    )
    .unwrap();
    fs::write(
        &sibling,
        format!("{}\n", line("session-b", "xs-b", "shared-x")),
    )
    .unwrap();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='shared-x'"
        ),
        1
    );
    // First session rewrites: history row transfers to session-b with claim intact.
    fs::write(
        &f.path,
        format!("{}\n{base}", line(SESSION, "xs-a", "a-new")),
    )
    .unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='shared-x' AND session_id='session-b'"
        ),
        1
    );
    // Second session rewrites: claim retires shared-x completely.
    fs::write(
        &sibling,
        format!("{}\n", line("session-b", "xs-b", "b-new")),
    )
    .unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='shared-x'"
        ),
        0
    );
}

#[test]
fn late_flat_log_updates_attribution_after_connector_retention() {
    let f = large();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    let mut conn = crate::open_db(store.db_path()).unwrap();
    let key = ObservationKey {
        source: "claude".into(),
        session_id: SESSION.into(),
        location: SessionLocation::Remote,
        connector_id: "remote".into(),
        connector_instance: "default".into(),
    };
    observations::upsert(
        &conn,
        &SessionObservation {
            key: key.clone(),
            raw_locator: Some("remote".into()),
            source_stamp: Some("one".into()),
            discovery_state: "full".into(),
            access_state: "available".into(),
            updated_ms: 1,
            first_prompt: None,
            last_assistant_text: None,
        },
    )
    .unwrap();
    let ts_ms = parse_iso_ms(OLD_TIME).unwrap();
    let record = EvidenceRecord {
        kind: EvidenceKind::History,
        payload: json!({
            "source":"claude", "session_id":SESSION, "timestamp_ms":ts_ms,
            "prompt":"old-0", "prompt_hash":prompt_hash("old-0")
        })
        .as_object()
        .unwrap()
        .clone(),
        record_id: None,
        revision_id: None,
    };
    let revision = observations::revision(&conn, &key).unwrap().unwrap();
    crate::source_intake::apply_normalized(
        &mut conn,
        &key,
        &revision,
        NormalizedSourceEvidence {
            source_stamp: "one".into(),
            source_bytes: 1,
            covered_kinds: vec![EvidenceKind::History],
            records: vec![record],
        },
        false,
        std::time::Instant::now(),
    )
    .unwrap();
    // Local rewrite retires native claim while connector retains the row.
    rewrite(&f, &store, "old-0", "changed");
    // Late flat history arrives for the same prompt & timestamp under /flat.
    let flat = f.home.path().join(".claude/history.jsonl");
    fs::write(
        &flat,
        format!(
            "{}\n",
            json!({
                "display": "old-0", "timestamp": ts_ms,
                "project": "/flat", "sessionId": "flat-session"
            })
        ),
    )
    .unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM history WHERE prompt='old-0' AND project='/flat' AND session_id='flat-session'"
        ),
        1
    );
}

#[test]
fn legacy_survivor_preserves_same_session_compacted_and_ignores_shortened_or_null_ids() {
    let f = large();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    let ts_ms = parse_iso_ms(OLD_TIME).unwrap();

    // Case 1: Pre-EO183 same-session legacy survivor (no claims) survives control reclassification.
    conn.execute("DELETE FROM claude_project_prompts", [])
        .unwrap();
    conn.execute(
        "INSERT INTO session_events(source, session_id, ts_ms, message_id, role, kind, text, event_uid)
         VALUES ('claude', ?1, ?2, 'legacy-compacted', 'user', 'text', 'old-0\n', 'uid-legacy-compacted')",
        params![SESSION, ts_ms],
    )
    .unwrap();
    retire_claude_history_row(&conn, SESSION, "old-uuid-0", ts_ms, "old-0").unwrap();
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='old-0'"),
        1
    );

    // Case 2: Null message_id rows from unrelated events are NOT grouped into one synthetic prompt.
    conn.execute(
        "INSERT INTO history(source, session_id, timestamp_ms, prompt, prompt_hash)
         VALUES ('claude', ?1, ?2, 'a\nb', ?3)",
        params![SESSION, ts_ms + 50, prompt_hash("a\nb")],
    )
    .unwrap();
    for (idx, txt) in ["a", "b"].iter().enumerate() {
        conn.execute(
            "INSERT INTO session_events(source, session_id, ts_ms, message_id, role, kind, text, event_uid)
             VALUES ('claude', 'other-s', ?1, NULL, 'user', 'text', ?2, ?3)",
            params![ts_ms + 50, txt, format!("uid-null-{idx}")],
        )
        .unwrap();
    }
    retire_claude_history_row(&conn, SESSION, "u-ab", ts_ms + 50, "a\nb").unwrap();
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='a\nb'"),
        0
    );
}
