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
