mod provider_support;
#[cfg(feature = "export")]
use ai_hist::export::{ExportLimits, ExportSelection, ExportSnapshot, SessionIdentity};
use ai_hist::{
    BlockKind, DiscoveryOptions, HydrateOptions, ProviderRoots, Role, SessionLocation,
    SessionQuery, SessionRef, SessionStore, ShallowSession, Source, SourceObservation,
    SourceObservationBatch, StoreOptions, SyncOptions,
};
#[cfg(feature = "export")]
use ai_hist::{
    EvidenceKind, EvidenceRecord, NormalizedSourceEvidence, ObservationKey,
    SourceEvidenceSubmission,
};
use provider_support::{assert_history_conformance, HistoryCase};

const SID: &str = "default:32303236313032325f31";

fn open(home: &std::path::Path) -> SessionStore {
    SessionStore::open(
        StoreOptions::default()
            .db_path(home.join("ledger.db"))
            .roots(ProviderRoots::from_home(
                home.into(),
                home.join("opencode.db"),
            )),
    )
    .unwrap()
}

fn native_path(home: &std::path::Path) -> std::path::PathBuf {
    if cfg!(windows) {
        home.join("AppData/Roaming/Block/goose/data/sessions/sessions.db")
    } else {
        home.join(".local/share/goose/sessions/sessions.db")
    }
}

fn stage(home: &std::path::Path, sql: &str) {
    let path = native_path(home);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    if path.exists() {
        std::fs::remove_file(&path).unwrap();
    }
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(sql).unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
}

fn hydrate(store: &SessionStore) -> ai_hist::SessionEvidence {
    store
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    let reference = SessionRef::id(Source::Goose, SID);
    store
        .hydrate(&reference, HydrateOptions::default())
        .unwrap();
    store
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap()
}

fn mixed_native_suffix(text: &str) -> &str {
    text.rsplit_once("\n\n[Native Goose result JSON]\n")
        .unwrap()
        .1
}

#[test]
fn goose_native_schema17_public_history_conformance() {
    let home = tempfile::tempdir().unwrap();
    let parent = native_path(home.path()).parent().unwrap().to_path_buf();
    std::fs::create_dir_all(&parent).unwrap();
    let native = rusqlite::Connection::open(parent.join("sessions.db")).unwrap();
    native
        .execute_batch(include_str!("fixtures/goose/schema17.sql"))
        .unwrap();
    let violations: i64 = native
        .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        violations, 0,
        "native fixture must have no broken foreign keys"
    );
    drop(native);
    let evidence = assert_history_conformance(
        home.path(),
        HistoryCase {
            source: Source::Goose,
            session_id: SID,
            messages: &[
                (Role::User, "Find the Goose fixture needle"),
                (Role::Assistant, "Found the Goose fixture needle."),
                (Role::User, "Continue after restart."),
                (Role::Assistant, "The historical answer is still available."),
            ],
        },
    );
    assert_eq!(evidence.tool_calls.len(), 1);
    assert_eq!(evidence.tool_calls[0].tool_use_id, "call-native-1");
    assert_eq!(evidence.tool_results.len(), 1);
    assert_eq!(
        evidence.tool_results[0].tool_use_id.as_deref(),
        Some("call-native-1")
    );
    assert!(evidence
        .requests
        .iter()
        .all(|request| request.usage.is_none()));
    let oracle: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/goose/schema17-official-export.json")).unwrap();
    assert_eq!(oracle["conversation"].as_array().unwrap().len(), 6);
    assert_eq!(oracle["id"], "20261022_1");
}

#[test]
fn goose_interleaved_native_blocks_keep_order_and_stable_ids_after_reopen() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    // Derived format variant: Goose persists an ordered content_json array.
    // Put a tool between two text runs and thinking before both, while keeping
    // the native writer's message ID and tool-request identity.
    let blocks = serde_json::json!([
        {"type":"thinking","thinking":"Inspect first."},
        {"type":"text","text":"Before the tool."},
        {"type":"toolRequest","id":"call-native-1","toolCall":{"status":"success","value":{"name":"read_file"}}},
        {"type":"text","text":"After the tool."}
    ]);
    let interleaved = blocks.to_string();
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native
        .execute(
            "UPDATE messages SET content_json=?1 WHERE message_id='assistant-native-1'",
            [&interleaved],
        )
        .unwrap();
    drop(native);
    let reference = SessionRef::id(Source::Goose, SID);
    let store = open(home.path());
    let first = hydrate(&store);
    let target = first
        .messages
        .iter()
        .find(|message| message.message_id.as_deref() == Some("assistant-native-1"))
        .unwrap();
    let kinds = target
        .blocks
        .iter()
        .map(|block| block.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            BlockKind::Thinking,
            BlockKind::Text,
            BlockKind::ToolUse,
            BlockKind::Text
        ]
    );
    let ids = target
        .blocks
        .iter()
        .map(|block| block.event_uid.clone())
        .collect::<Vec<_>>();
    assert_eq!(ids.len(), 4);
    drop(store);
    let reopened = open(home.path());
    reopened
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    reopened
        .hydrate(&reference, HydrateOptions::default())
        .unwrap();
    let second = reopened
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    let target = second
        .messages
        .iter()
        .find(|message| message.message_id.as_deref() == Some("assistant-native-1"))
        .unwrap();
    assert_eq!(
        target
            .blocks
            .iter()
            .map(|block| block.kind)
            .collect::<Vec<_>>(),
        kinds
    );
    assert_eq!(
        target
            .blocks
            .iter()
            .map(|block| block.event_uid.clone())
            .collect::<Vec<_>>(),
        ids
    );
    drop(reopened);
    // The captured upstream replace_conversation changes SQLite row IDs while
    // keeping this message ID. Reapply only the derived interleaved content.
    stage(home.path(), include_str!("fixtures/goose/rewritten.sql"));
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native
        .execute(
            "UPDATE messages SET content_json=?1 WHERE message_id='assistant-native-1'",
            [&interleaved],
        )
        .unwrap();
    drop(native);
    let rewritten = open(home.path());
    let after = hydrate(&rewritten);
    let target = after
        .messages
        .iter()
        .find(|message| message.message_id.as_deref() == Some("assistant-native-1"))
        .unwrap();
    assert_eq!(
        target
            .blocks
            .iter()
            .map(|block| block.kind)
            .collect::<Vec<_>>(),
        kinds
    );
    assert_eq!(
        target
            .blocks
            .iter()
            .map(|block| block.event_uid.clone())
            .collect::<Vec<_>>(),
        ids
    );
    let retained_tools = after.tool_calls.clone();
    let reordered = serde_json::json!([
        {"type":"thinking","thinking":"Inspect first."},
        {"type":"toolRequest","id":"call-native-1","toolCall":{"status":"success","value":{"name":"read_file"}}},
        {"type":"text","text":"After the tool."}
    ]);
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native
        .execute(
            "UPDATE messages SET content_json=?1 WHERE message_id='assistant-native-1'",
            [reordered.to_string()],
        )
        .unwrap();
    drop(native);
    let changed = hydrate(&rewritten);
    let target = changed
        .messages
        .iter()
        .find(|message| message.message_id.as_deref() == Some("assistant-native-1"))
        .unwrap();
    assert_eq!(
        target
            .blocks
            .iter()
            .map(|block| block.kind)
            .collect::<Vec<_>>(),
        [BlockKind::Thinking, BlockKind::ToolUse, BlockKind::Text]
    );
    assert_eq!(target.blocks[0].text.as_deref(), Some("Inspect first."));
    assert_eq!(
        target.blocks[1].tool_use_id.as_deref(),
        Some("call-native-1")
    );
    assert_eq!(target.blocks[2].text.as_deref(), Some("After the tool."));
    assert_eq!(changed.tool_calls, retained_tools);
}

#[test]
fn goose_multiblock_user_prompt_survives_reopen_and_retires_on_rewrite() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let native_path = native_path(home.path());
    let first = serde_json::json!([
        {"type":"text","text":"First part of prompt"},
        {"type":"image","mimeType":"image/png"},
        {"type":"text","text":"Second part of prompt"}
    ]);
    let write_user = |content: &serde_json::Value| {
        let native = rusqlite::Connection::open(&native_path).unwrap();
        native
            .execute(
                "UPDATE messages SET content_json=?1 WHERE message_id='user-native-1'",
                [content.to_string()],
            )
            .unwrap();
    };
    let prompts =
        || {
            let conn = rusqlite::Connection::open(home.path().join("ledger.db")).unwrap();
            let mut stmt = conn.prepare(
            "SELECT prompt FROM history WHERE source='goose' AND session_id=?1 ORDER BY prompt",
        ).unwrap();
            stmt.query_map([SID], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
    write_user(&first);
    let store = open(home.path());
    let evidence = hydrate(&store);
    assert_eq!(
        evidence
            .messages
            .iter()
            .find(|message| message.message_id.as_deref() == Some("user-native-1"))
            .unwrap()
            .blocks
            .iter()
            .map(|block| block.text.as_deref())
            .collect::<Vec<_>>(),
        [Some("First part of prompt"), Some("Second part of prompt")]
    );
    assert!(prompts().contains(&"First part of prompt\nSecond part of prompt".into()));
    #[cfg(feature = "unstable-internal")]
    {
        let conn = rusqlite::Connection::open(home.path().join("ledger.db")).unwrap();
        let hits = ai_hist::search(
            &conn,
            &["Second".into()],
            false,
            &ai_hist::QueryFilter {
                source: Some("goose".into()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(hits
            .iter()
            .any(|hit| hit.prompt == "First part of prompt\nSecond part of prompt"));
    }
    drop(store);
    let reopened = open(home.path());
    reopened
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    reopened
        .hydrate(
            &SessionRef::id(Source::Goose, SID),
            HydrateOptions::default(),
        )
        .unwrap();
    assert!(prompts().contains(&"First part of prompt\nSecond part of prompt".into()));
    drop(reopened);
    stage(home.path(), include_str!("fixtures/goose/rewritten.sql"));
    write_user(&first);
    let rewritten = open(home.path());
    hydrate(&rewritten);
    assert!(prompts().contains(&"First part of prompt\nSecond part of prompt".into()));
    let removed = serde_json::json!([{"type":"text","text":"First part of prompt"}]);
    write_user(&removed);
    hydrate(&rewritten);
    let current = prompts();
    assert!(current.contains(&"First part of prompt".into()));
    assert!(!current.contains(&"First part of prompt\nSecond part of prompt".into()));
    let many = serde_json::Value::Array(
        (0..12)
            .map(|index| serde_json::json!({"type":"text","text":format!("part-{index}")}))
            .collect(),
    );
    write_user(&many);
    hydrate(&rewritten);
    assert!(prompts().contains(
        &(0..12)
            .map(|index| format!("part-{index}"))
            .collect::<Vec<_>>()
            .join("\n")
    ));
}

#[cfg(feature = "export")]
#[test]
fn goose_remote_opaque_event_uid_does_not_abort_local_prompt_reconciliation() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    let ts: i64 = native
        .query_row(
            "SELECT created_timestamp * 1000 FROM messages WHERE message_id='user-native-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(native);
    let store = open(home.path());
    let remote_sid = "unrelated-remote-goose";
    store
        .apply_source_observations(SourceObservationBatch::new(
            "opaque-connector",
            "fixture",
            SessionLocation::Remote,
            vec![SourceObservation {
                session: ShallowSession {
                    source: "goose".into(),
                    session_id: remote_sid.into(),
                    source_stamp: Some("opaque-stamp".into()),
                    ..Default::default()
                },
                raw_locator: None,
            }],
        ))
        .unwrap();
    let key = ObservationKey {
        source: "goose".into(),
        session_id: remote_sid.into(),
        location: SessionLocation::Remote,
        connector_id: "opaque-connector".into(),
        connector_instance: "fixture".into(),
    };
    let revision = store.source_observation(&key).unwrap().revision.unwrap();
    let payload = serde_json::json!({
        "source":"goose", "session_id":remote_sid, "event_uid":"connector:opaque",
        "role":"user", "kind":"text", "ts_ms":ts, "text":"Unrelated remote prompt"
    });
    let null_text = serde_json::json!({
        "source":"goose", "session_id":remote_sid, "event_uid":"connector:null-text",
        "role":"user", "kind":"text", "ts_ms":ts
    });
    store
        .apply_source_evidence(
            SourceEvidenceSubmission::new(
                key,
                revision,
                NormalizedSourceEvidence {
                    source_stamp: "opaque-stamp".into(),
                    source_bytes: 0,
                    covered_kinds: vec![EvidenceKind::SessionEvent],
                    records: vec![
                        EvidenceRecord {
                            kind: EvidenceKind::SessionEvent,
                            payload: payload.as_object().unwrap().clone(),
                            record_id: Some("remote:opaque".into()),
                            revision_id: Some("remote:1".into()),
                        },
                        EvidenceRecord {
                            kind: EvidenceKind::SessionEvent,
                            payload: null_text.as_object().unwrap().clone(),
                            record_id: Some("remote:null-text".into()),
                            revision_id: Some("remote:1".into()),
                        },
                    ],
                },
            )
            .include_related(false),
        )
        .unwrap();
    let native = hydrate(&store);
    assert!(native.messages.iter().any(|message| message
        .blocks
        .iter()
        .any(|block| block.text.as_deref() == Some("Find the Goose fixture needle"))));
    let remote = store
        .session(
            &SessionRef::id(Source::Goose, remote_sid),
            SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert!(remote.messages.iter().any(|message| message
        .blocks
        .iter()
        .any(|block| block.text.as_deref() == Some("Unrelated remote prompt"))));
}

#[test]
fn goose_native_replace_reorders_stable_ids_and_retires_removed_result() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let store = open(home.path());
    let before = hydrate(&store);
    assert_eq!(before.tool_results.len(), 1);
    // Native replace_conversation retains message IDs but deletes and reinserts
    // SQLite rows. Align its recorded seconds with the original writer to
    // exercise same-millisecond order repair independently of clock drift.
    stage(home.path(), include_str!("fixtures/goose/rewritten.sql"));
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native.execute("UPDATE messages SET created_timestamp=1792642821 WHERE message_id IN ('user-native-1','assistant-native-1','assistant-native-2')", []).unwrap();
    native.execute("UPDATE messages SET created_timestamp=1792642824 WHERE message_id IN ('user-native-2','assistant-native-3')", []).unwrap();
    drop(native);
    let after = hydrate(&store);
    assert_eq!(after.tool_calls.len(), 1);
    assert_eq!(after.tool_calls[0].is_error, None);
    assert!(after.tool_results.is_empty());
    let ids: Vec<_> = after
        .messages
        .iter()
        .map(|message| message.message_id.as_deref().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "user-native-1",
            "assistant-native-2",
            "assistant-native-1",
            "user-native-2",
            "assistant-native-3"
        ]
    );
    let oracle: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/goose/rewritten-official-export.json"
    ))
    .unwrap();
    let official_ids: Vec<_> = oracle["conversation"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, official_ids);
    assert!(after
        .messages
        .iter()
        .flat_map(|message| &message.blocks)
        .any(|block| block.text.as_deref() == Some("The revised historical answer is available.")));
    drop(store);
    let reopened = open(home.path());
    let again = reopened
        .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(after.messages, again.messages);
    assert_eq!(after.tool_calls, again.tool_calls);
    assert_eq!(after.tool_results, again.tool_results);
}

#[test]
fn goose_rewrite_cannot_replace_remote_owned_evidence() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let store = open(home.path());
    let prior = hydrate(&store);
    let ledger = rusqlite::Connection::open(home.path().join("ledger.db")).unwrap();
    ledger
        .execute(
            "UPDATE session_events SET location='remote' WHERE source='goose' AND session_id=?1 AND message_id='assistant-native-2'",
            [SID],
        )
        .unwrap();
    drop(ledger);
    stage(home.path(), include_str!("fixtures/goose/rewritten.sql"));
    store
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    let reference = SessionRef::id(Source::Goose, SID);
    let error = store
        .hydrate(&reference, HydrateOptions::default())
        .unwrap_err();
    assert!(error.to_string().contains("SHARED"), "{error}");
    let after = store
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(after.messages, prior.messages);
    assert_eq!(after.tool_calls, prior.tool_calls);
    assert_eq!(after.tool_results, prior.tool_results);
}

#[test]
fn goose_native_deletion_retires_local_observation_and_keeps_remote_catalog() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let store = open(home.path());
    hydrate(&store);
    store
        .apply_source_observations(SourceObservationBatch::new(
            "goose-remote",
            "fixture",
            SessionLocation::Remote,
            vec![SourceObservation {
                session: ShallowSession {
                    source: "goose".into(),
                    session_id: SID.into(),
                    title: Some("Remote Goose title".into()),
                    first_prompt: Some("Remote Goose prompt".into()),
                    source_stamp: Some("remote-stamp".into()),
                    ..Default::default()
                },
                raw_locator: Some("remote-goose-locator".into()),
            }],
        ))
        .unwrap();
    std::fs::remove_file(native_path(home.path())).unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    let conn = rusqlite::Connection::open(home.path().join("ledger.db")).unwrap();
    let local: i64 = conn
        .query_row("SELECT count(*) FROM session_observations WHERE source='goose' AND session_id=?1 AND location='local'", [SID], |r| r.get(0))
        .unwrap();
    assert_eq!(local, 0);
    let remote: i64 = conn
        .query_row("SELECT count(*) FROM session_observations WHERE source='goose' AND session_id=?1 AND location='remote'", [SID], |r| r.get(0))
        .unwrap();
    assert_eq!(remote, 1);
    let path: Option<String> = conn
        .query_row(
            "SELECT raw_path FROM sessions WHERE source='goose' AND session_id=?1",
            [SID],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(path.as_deref(), Some("remote-goose-locator"));
    let remaining = store
        .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    assert!(remaining.messages.is_empty());
    assert!(remaining.tool_calls.is_empty());
    assert!(remaining.tool_results.is_empty());
}

#[test]
fn goose_success_envelope_with_error_result_is_errored() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native.execute("UPDATE messages SET content_json=json_set(content_json,'$[0].toolResult.value.isError',json('true')) WHERE message_id='tool-native-1'", []).unwrap();
    drop(native);
    let store = open(home.path());
    let evidence = hydrate(&store);
    assert_eq!(evidence.tool_calls[0].is_error, Some(true));
    assert_eq!(
        evidence.tool_results[0].result_status.as_deref(),
        Some("errored")
    );
}

#[test]
fn goose_mixed_tool_result_keeps_native_nontext_content_and_retires_it_on_rewrite() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let original = serde_json::json!([{
        "type":"toolResponse", "id":"call-native-1",
        "toolResult":{"status":"success","value":{"resultType":"complete","isError":false,
            "content":[
                {"type":"text","text":"alphaunique\nneedleunique ".to_owned() + &"x".repeat(200)},
                {"type":"resource","uri":"synthetic://goose/report"}
            ]}}
    }]);
    let write_result = |content: &serde_json::Value| {
        let conn = rusqlite::Connection::open(native_path(home.path())).unwrap();
        conn.execute(
            "UPDATE messages SET content_json=?1 WHERE message_id='tool-native-1'",
            [content.to_string()],
        )
        .unwrap();
    };
    write_result(&original);
    let store = open(home.path());
    let before = hydrate(&store);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(mixed_native_suffix(
            before.tool_results[0].text.as_deref().unwrap()
        ))
        .unwrap(),
        original[0]
    );
    let search_count = |path: &std::path::Path, query: &str| -> i64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        let indexed: i64 = conn.query_row(
            "SELECT count(*) FROM session_events_fts f JOIN session_events e ON e.id=f.rowid WHERE session_events_fts MATCH ?1 AND e.source='goose' AND e.session_id=?2 AND e.kind='tool_result'",
            rusqlite::params![query, SID], |r| r.get(0),
        ).unwrap();
        #[cfg(feature = "unstable-internal")]
        {
            let found = ai_hist::history_search::search_all(
                &conn,
                &[query.to_owned()],
                true,
                &ai_hist::QueryFilter {
                    source: Some("goose".into()),
                    scope: ai_hist::SessionScope::All,
                    ..Default::default()
                },
                ai_hist::history_search::SearchRole::All,
            )
            .unwrap();
            let public = found
                .iter()
                .filter(|hit| {
                    hit.match_source == ai_hist::history_search::MATCH_SOURCE_SESSION_EVENT
                        && hit.session_id.as_deref() == Some(SID)
                        && hit.kind == "tool_result"
                })
                .count() as i64;
            assert_eq!(
                public, indexed,
                "public search must return indexed Goose tool results"
            );
        }
        indexed
    };
    let ledger = home.path().join("ledger.db");
    assert_eq!(search_count(&ledger, "needleunique"), 1);
    assert_eq!(search_count(&ledger, "\"alphaunique needleunique\""), 1);
    #[cfg(feature = "export")]
    {
        let mut snapshot = ExportSnapshot::open(
            rusqlite::Connection::open(home.path().join("ledger.db")).unwrap(),
            &ExportSelection {
                sessions: vec![SessionIdentity {
                    source: "goose".into(),
                    session_id: SID.into(),
                }],
                kinds: vec!["session_event".into()],
                ..Default::default()
            },
            &ExportLimits::default(),
            60_000,
            1_000,
        )
        .unwrap();
        let page = snapshot.page(&snapshot.handle().cursor, 1_000).unwrap();
        let exported = page
            .records
            .into_iter()
            .find(|record| {
                record.kind == "session_event"
                    && record.payload["kind"] == "tool_result"
                    && record.payload["text"]
                        .as_str()
                        .is_some_and(|raw| raw.contains("synthetic://goose/report"))
            })
            .unwrap();
        let receiver_home = tempfile::tempdir().unwrap();
        let receiver = open(receiver_home.path());
        receiver
            .apply_source_observations(SourceObservationBatch::new(
                "mixed-result",
                "fixture",
                SessionLocation::Remote,
                vec![SourceObservation {
                    session: ShallowSession {
                        source: "goose".into(),
                        session_id: SID.into(),
                        source_stamp: Some("mixed-result".into()),
                        ..Default::default()
                    },
                    raw_locator: None,
                }],
            ))
            .unwrap();
        let key = ObservationKey {
            source: "goose".into(),
            session_id: SID.into(),
            location: SessionLocation::Remote,
            connector_id: "mixed-result".into(),
            connector_instance: "fixture".into(),
        };
        let revision = receiver.source_observation(&key).unwrap().revision.unwrap();
        let mut payload = exported.payload.as_object().unwrap().clone();
        payload.remove("id");
        payload.remove("location");
        receiver
            .apply_source_evidence(
                SourceEvidenceSubmission::new(
                    key,
                    revision,
                    NormalizedSourceEvidence {
                        source_stamp: "mixed-result".into(),
                        source_bytes: 0,
                        covered_kinds: vec![EvidenceKind::SessionEvent],
                        records: vec![EvidenceRecord {
                            kind: EvidenceKind::SessionEvent,
                            payload,
                            record_id: Some(exported.record_id),
                            revision_id: Some(exported.revision_id),
                        }],
                    },
                )
                .include_related(false),
            )
            .unwrap();
        let imported = receiver
            .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(mixed_native_suffix(
                imported.tool_results[0].text.as_deref().unwrap()
            ))
            .unwrap(),
            original[0]
        );
        let remote_ledger = receiver_home.path().join("ledger.db");
        assert_eq!(search_count(&remote_ledger, "needleunique"), 1);
        assert_eq!(
            search_count(&remote_ledger, "\"alphaunique needleunique\""),
            1
        );
    }
    let revised = serde_json::json!([{
        "type":"toolResponse", "id":"call-native-1",
        "toolResult":{"status":"success","value":{"resultType":"complete","isError":false,
            "content":[{"type":"text","text":"Rewritten text only"}]}}
    }]);
    write_result(&revised);
    let after = hydrate(&store);
    assert_eq!(
        after.tool_results[0].text.as_deref(),
        Some("Rewritten text only")
    );
    assert!(!after.tool_results[0]
        .text
        .as_deref()
        .unwrap()
        .contains("synthetic://goose/report"));
    assert_eq!(search_count(&ledger, "needleunique"), 0);
}

#[test]
#[cfg(feature = "export")]
fn goose_escaped_mixed_result_exports_honest_projection() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let native = serde_json::json!([{
        "type":"toolResponse", "id":"call-native-1",
        "toolResult":{"status":"success","value":{"resultType":"complete","isError":false,
            "content":[
                {"type":"text","text":"\"".repeat(190_000)},
                {"type":"resource","uri":"synthetic://goose/huge-report"}
            ]}}
    }]);
    let native_text = native[0].to_string();
    assert!(native_text.len() < 512 * 1024);
    assert!(serde_json::Value::String(native_text).to_string().len() > 512 * 1024);
    let conn = rusqlite::Connection::open(native_path(home.path())).unwrap();
    conn.execute(
        "UPDATE messages SET content_json=?1 WHERE message_id='tool-native-1'",
        [native.to_string()],
    )
    .unwrap();
    drop(conn);
    let store = open(home.path());
    let before = hydrate(&store);
    let projected_text = before.tool_results[0].text.as_deref().unwrap();
    let projected: serde_json::Value = serde_json::from_str(
        projected_text
            .rsplit_once("\n\n[Native Goose result projection]\n")
            .unwrap()
            .1,
    )
    .unwrap();
    assert_eq!(projected["truncated"], true);
    assert_eq!(projected["projection"], "goose-mixed-result-v1");
    assert_eq!(
        projected["content"][1]["uri"],
        "synthetic://goose/huge-report"
    );
    assert!(projected["native_payload_bytes"].as_i64().unwrap() > 190_000);
    assert_eq!(
        projected["native_payload_hash"].as_str(),
        before.tool_results[0].payload_hash.as_deref()
    );
    let mut snapshot = ExportSnapshot::open(
        rusqlite::Connection::open(home.path().join("ledger.db")).unwrap(),
        &ExportSelection {
            sessions: vec![SessionIdentity {
                source: "goose".into(),
                session_id: SID.into(),
            }],
            kinds: vec!["session_event".into()],
            ..Default::default()
        },
        &ExportLimits::default(),
        60_000,
        1_000,
    )
    .unwrap();
    let page = snapshot.page(&snapshot.handle().cursor, 1_000).unwrap();
    let record = page
        .records
        .into_iter()
        .find(|r| r.kind == "session_event" && r.payload["kind"] == "tool_result")
        .unwrap();
    let receiver_home = tempfile::tempdir().unwrap();
    let receiver = open(receiver_home.path());
    receiver
        .apply_source_observations(SourceObservationBatch::new(
            "huge-result",
            "fixture",
            SessionLocation::Remote,
            vec![SourceObservation {
                session: ShallowSession {
                    source: "goose".into(),
                    session_id: SID.into(),
                    source_stamp: Some("huge-result".into()),
                    ..Default::default()
                },
                raw_locator: None,
            }],
        ))
        .unwrap();
    let key = ObservationKey {
        source: "goose".into(),
        session_id: SID.into(),
        location: SessionLocation::Remote,
        connector_id: "huge-result".into(),
        connector_instance: "fixture".into(),
    };
    let revision = receiver.source_observation(&key).unwrap().revision.unwrap();
    let mut payload = record.payload.as_object().unwrap().clone();
    payload.remove("id");
    payload.remove("location");
    receiver
        .apply_source_evidence(
            SourceEvidenceSubmission::new(
                key,
                revision,
                NormalizedSourceEvidence {
                    source_stamp: "huge-result".into(),
                    source_bytes: 0,
                    covered_kinds: vec![EvidenceKind::SessionEvent],
                    records: vec![EvidenceRecord {
                        kind: EvidenceKind::SessionEvent,
                        payload,
                        record_id: Some(record.record_id),
                        revision_id: Some(record.revision_id),
                    }],
                },
            )
            .include_related(false),
        )
        .unwrap();
    let imported = receiver
        .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    let imported_text = imported.tool_results[0].text.as_deref().unwrap();
    assert_eq!(imported_text, projected_text);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(
            imported_text
                .rsplit_once("\n\n[Native Goose result projection]\n")
                .unwrap()
                .1
        )
        .unwrap(),
        projected,
    );
}

#[test]
fn goose_malformed_native_rewrite_keeps_prior_public_evidence() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let store = open(home.path());
    let prior = hydrate(&store);
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native
        .execute(
            "UPDATE messages SET content_json='{' WHERE message_id='assistant-native-2'",
            [],
        )
        .unwrap();
    drop(native);
    store
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    let reference = SessionRef::id(Source::Goose, SID);
    assert!(store
        .hydrate(&reference, HydrateOptions::default())
        .is_err());
    let after = store
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(after.messages, prior.messages);
    assert_eq!(after.tool_calls, prior.tool_calls);
    assert_eq!(after.tool_results, prior.tool_results);
}

#[test]
fn goose_sweep_isolates_bad_siblings_and_keeps_deletion_accounting() {
    let home = tempfile::tempdir().unwrap();
    let later = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    stage(later.path(), include_str!("fixtures/goose/schema17.sql"));
    let mut roots = serde_json::to_value(ProviderRoots::from_home(
        home.path().into(),
        home.path().join("opencode.db"),
    ))
    .unwrap();
    roots["provider_roots"]["goose"] = serde_json::json!([
        native_path(home.path()).parent().unwrap().parent().unwrap(),
        native_path(later.path())
            .parent()
            .unwrap()
            .parent()
            .unwrap(),
    ]);
    let roots: ProviderRoots = serde_json::from_value(roots).unwrap();
    let store = SessionStore::open(
        StoreOptions::default()
            .db_path(home.path().join("ledger.db"))
            .roots(roots),
    )
    .unwrap();
    let original = hydrate(&store);
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native.execute_batch(
        "INSERT INTO sessions(id,name,working_dir,created_at,updated_at) VALUES
         ('20261022_2','Unsupported sibling','/synthetic/goose/workspace','2026-10-22 04:20:21','2026-10-22 04:20:24'),
         ('20261022_3','Healthy sibling','/synthetic/goose/workspace','2026-10-22 04:20:21','2026-10-22 04:20:24');
         INSERT INTO messages(message_id,session_id,role,content_json,created_timestamp) VALUES
         ('unsupported','20261022_2','user','[{\"type\":\"text\",\"text\":\"Do not commit me\"},{\"type\":\"unsupported\"}]',1792642821),
         ('healthy','20261022_3','user','[{\"type\":\"text\",\"text\":\"Healthy sibling prompt\"}]',1792642821);
         UPDATE messages SET content_json='{' WHERE message_id='assistant-native-2';"
    ).unwrap();
    drop(native);
    store.sync(SyncOptions::default().force(true)).unwrap();
    let encode = |native: &str| {
        format!(
            "default:{}",
            native
                .bytes()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        )
    };
    let healthy_id = encode("20261022_3");
    let healthy = store
        .session(
            &SessionRef::id(Source::Goose, &healthy_id),
            SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert!(healthy
        .messages
        .iter()
        .flat_map(|m| &m.blocks)
        .any(|block| block.text.as_deref() == Some("Healthy sibling prompt")));
    let after_bad = store
        .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(after_bad.messages, original.messages);
    let unsupported_id = encode("20261022_2");
    let unsupported = store
        .session(
            &SessionRef::id(Source::Goose, &unsupported_id),
            SessionQuery::default(),
        )
        .unwrap();
    assert!(unsupported.is_none_or(|session| session.messages.is_empty()));
    let conn = rusqlite::Connection::open(home.path().join("ledger.db")).unwrap();
    let partial_events: i64 = conn
        .query_row(
            "SELECT count(*) FROM session_events WHERE source='goose' AND session_id=?1",
            [&unsupported_id],
            |r| r.get(0),
        )
        .unwrap();
    let partial_markers: i64 = conn
        .query_row(
            "SELECT count(*) FROM session_markers WHERE source='goose' AND session_id=?1",
            [&unsupported_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        (partial_events, partial_markers),
        (0, 0),
        "failed normalization must roll back partial writes"
    );
    let later_count: i64 = conn
        .query_row(
            "SELECT count(*) FROM sessions WHERE source='goose' AND raw_path=?1",
            [native_path(later.path()).to_string_lossy().as_ref()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(later_count, 1, "a later database must still be swept");
    drop(conn);
    let native = rusqlite::Connection::open(native_path(home.path())).unwrap();
    native
        .execute("DELETE FROM messages WHERE session_id='20261022_3'", [])
        .unwrap();
    native
        .execute("DELETE FROM sessions WHERE id='20261022_3'", [])
        .unwrap();
    drop(native);
    store.sync(SyncOptions::default().force(true)).unwrap();
    let retired = store
        .session(
            &SessionRef::id(Source::Goose, &healthy_id),
            SessionQuery::default(),
        )
        .unwrap();
    assert!(retired.is_none_or(|session| session.messages.is_empty()));
    let still_bad = store
        .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(still_bad.messages, original.messages);
}

#[cfg(feature = "export")]
#[test]
fn goose_native_export_remote_intake_preserves_native_order() {
    let origin = tempfile::tempdir().unwrap();
    stage(origin.path(), include_str!("fixtures/goose/schema17.sql"));
    let original_store = open(origin.path());
    let original = hydrate(&original_store);
    let kinds = vec![
        EvidenceKind::History,
        EvidenceKind::SessionEvent,
        EvidenceKind::ToolCall,
        EvidenceKind::SessionMarker,
    ];
    let mut snapshot = ExportSnapshot::open(
        rusqlite::Connection::open(origin.path().join("ledger.db")).unwrap(),
        &ExportSelection {
            sessions: vec![SessionIdentity {
                source: "goose".into(),
                session_id: SID.into(),
            }],
            kinds: kinds.iter().map(|kind| kind.as_str().into()).collect(),
            ..Default::default()
        },
        &ExportLimits {
            max_batch_records: 1,
            ..Default::default()
        },
        60_000,
        1_000,
    )
    .unwrap();
    let mut cursor = Some(snapshot.handle().cursor);
    let mut records = Vec::new();
    while let Some(value) = cursor {
        let page = snapshot.page(&value, 1).unwrap();
        cursor = page.next_cursor;
        records.extend(page.records);
    }
    assert!(!records.is_empty());
    let records: Vec<EvidenceRecord> = records
        .into_iter()
        .map(|record| {
            let mut payload = record.payload.as_object().unwrap().clone();
            payload.remove("id");
            payload.remove("location");
            EvidenceRecord {
                kind: serde_json::from_value(serde_json::json!(record.kind)).unwrap(),
                payload,
                record_id: Some(record.record_id),
                revision_id: Some(record.revision_id),
            }
        })
        .collect();
    let receiver_home = tempfile::tempdir().unwrap();
    let receiver = open(receiver_home.path());
    receiver
        .apply_source_observations(SourceObservationBatch::new(
            "goose-transport",
            "fixture",
            SessionLocation::Remote,
            vec![SourceObservation {
                session: ShallowSession {
                    source: "goose".into(),
                    session_id: SID.into(),
                    source_stamp: Some("goose-native-archive".into()),
                    ..Default::default()
                },
                raw_locator: None,
            }],
        ))
        .unwrap();
    let key = ObservationKey {
        source: "goose".into(),
        session_id: SID.into(),
        location: SessionLocation::Remote,
        connector_id: "goose-transport".into(),
        connector_instance: "fixture".into(),
    };
    let revision = receiver.source_observation(&key).unwrap().revision.unwrap();
    let evidence = NormalizedSourceEvidence {
        source_stamp: "goose-native-archive".into(),
        source_bytes: 0,
        covered_kinds: kinds,
        records,
    };
    receiver
        .apply_source_evidence(
            SourceEvidenceSubmission::new(key.clone(), revision, evidence.clone())
                .include_related(false),
        )
        .unwrap();
    let reference = SessionRef::id(Source::Goose, SID);
    let remote = receiver
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    // Exact conversation order must survive transport, not just the event set.
    let mut imported_blocks: Vec<_> = remote
        .messages
        .iter()
        .flat_map(|message| {
            message.blocks.iter().map(|block| {
                (
                    message.message_id.clone(),
                    serde_json::to_string(block).unwrap(),
                )
            })
        })
        .collect();
    let mut native_blocks: Vec<_> = original
        .messages
        .iter()
        .flat_map(|message| {
            message.blocks.iter().map(|block| {
                (
                    message.message_id.clone(),
                    serde_json::to_string(block).unwrap(),
                )
            })
        })
        .collect();
    imported_blocks.sort();
    native_blocks.sort();
    assert_eq!(imported_blocks, native_blocks);
    assert_eq!(remote.messages.len(), original.messages.len());
    assert_eq!(remote.tool_calls, original.tool_calls);
    assert_eq!(remote.tool_results, original.tool_results);
    let revision = receiver.source_observation(&key).unwrap().revision.unwrap();
    let repeated = receiver
        .apply_source_evidence(
            SourceEvidenceSubmission::new(key, revision, evidence).include_related(false),
        )
        .unwrap();
    assert_eq!(repeated.status, "unchanged");
    assert_eq!(
        receiver
            .session(&reference, SessionQuery::default())
            .unwrap()
            .unwrap()
            .messages,
        remote.messages
    );
    drop(receiver);
    let receiver = open(receiver_home.path());
    stage(
        receiver_home.path(),
        include_str!("fixtures/goose/schema17.sql"),
    );
    receiver
        .discover(DiscoveryOptions::default().sources([Source::Goose]))
        .unwrap();
    assert_eq!(remote.messages, original.messages);
    receiver
        .hydrate(&reference, HydrateOptions::default())
        .unwrap();
    let retained = receiver
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(retained.messages, remote.messages);
    assert_eq!(retained.tool_calls, remote.tool_calls);
    assert_eq!(retained.tool_results, remote.tool_results);
}

/// `sessions.parent_session_id` names the spawning session by its native id;
/// the catalog carries it in its own id space.
#[test]
fn goose_parent_session_reaches_the_lifecycle_in_catalog_id_space() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), include_str!("fixtures/goose/schema17.sql"));
    let store = open(home.path());
    store.sync(SyncOptions::default()).unwrap();
    let lifecycle = |store: &SessionStore| {
        store
            .session(&SessionRef::id(Source::Goose, SID), SessionQuery::default())
            .unwrap()
            .unwrap()
            .session
            .lifecycle
    };
    assert_eq!(lifecycle(&store).parent_session_id, None);

    rusqlite::Connection::open(native_path(home.path()))
        .unwrap()
        .execute(
            "UPDATE sessions SET parent_session_id = '20261022_0', updated_at = datetime(updated_at, '+1 second')",
            [],
        )
        .unwrap();
    store.sync(SyncOptions::default()).unwrap();
    assert_eq!(
        lifecycle(&store).parent_session_id.as_deref(),
        Some("default:32303236313032325f30")
    );
}
