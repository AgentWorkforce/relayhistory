//! The durable state a harness keeps about a thread reaches the catalog's
//! `lifecycle`, and what no store says stays unknown rather than `false`.

use ai_hist::{
    ChangeKind, ChangeQuery, ProviderRoots, SessionLifecycle, SessionQuery, SessionRef,
    SessionStore, Source, StoreOptions, Watermark,
};
use rusqlite::Connection;
use std::fs;
use std::path::{Path, PathBuf};

const CODEX_ID: &str = "sess_simple_1";
const CLAUDE_ID: &str = "11111111-1111-1111-1111-111111111111";

fn fixture(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(path)
}

fn store(home: &Path) -> SessionStore {
    let options = StoreOptions::default()
        .db_path(home.join("ai-history.db"))
        .roots(ProviderRoots::from_home(
            home.to_path_buf(),
            home.join(".local/share/opencode/opencode.db"),
        ));
    SessionStore::open(options).expect("open")
}

fn lifecycle(store: &SessionStore, source: Source, id: &str) -> SessionLifecycle {
    store
        .session(&SessionRef::id(source, id), SessionQuery::default())
        .unwrap()
        .expect("catalogued")
        .session
        .lifecycle
}

fn codex_rollout(home: &Path) {
    let day = home.join(".codex/sessions/2026/04/20");
    fs::create_dir_all(&day).unwrap();
    fs::copy(
        fixture("codex/simple-turn.jsonl"),
        day.join(format!("rollout-2026-04-20T00-00-00-{CODEX_ID}.jsonl")),
    )
    .unwrap();
}

/// A thread table shaped like Codex's `state_5.sqlite`, holding one thread.
fn codex_state(home: &Path) -> Connection {
    let db = Connection::open(home.join(".codex/state_5.sqlite")).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE threads (id TEXT PRIMARY KEY, source TEXT NOT NULL,
            archived INTEGER NOT NULL DEFAULT 0, archived_at INTEGER,
            reasoning_effort TEXT, is_pinned INTEGER NOT NULL DEFAULT 0);
         INSERT INTO threads (id, source, reasoning_effort, is_pinned)
            VALUES ('{CODEX_ID}', 'cli', 'medium', 1);"
    ))
    .unwrap();
    db
}

#[test]
fn a_session_whose_harness_keeps_no_state_has_an_empty_lifecycle() {
    let home = tempfile::tempdir().unwrap();
    let project = home.path().join(".claude/projects/-tmp-project");
    fs::create_dir_all(&project).unwrap();
    fs::copy(
        fixture("claude/simple-turn.jsonl"),
        project.join(format!("{CLAUDE_ID}.jsonl")),
    )
    .unwrap();
    codex_rollout(home.path());
    let store = store(home.path());
    store.sync(Default::default()).unwrap();
    for (source, id) in [(Source::Claude, CLAUDE_ID), (Source::Codex, CODEX_ID)] {
        let facts = lifecycle(&store, source, id);
        assert!(facts.is_empty(), "{source}: {facts:?}");
        assert_eq!(facts.archived, None, "unknown, not false");
    }
    // Unknown serializes as no key at all.
    assert_eq!(
        serde_json::to_string(&lifecycle(&store, Source::Codex, CODEX_ID)).unwrap(),
        "{}"
    );
}

#[test]
fn codex_thread_state_is_catalogued_and_an_archive_alone_is_a_change() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    let state = codex_state(home.path());
    let store = store(home.path());
    store.sync(Default::default()).unwrap();
    let facts = lifecycle(&store, Source::Codex, CODEX_ID);
    assert_eq!(facts.archived, Some(false));
    assert_eq!(facts.pinned, Some(true));
    assert_eq!(facts.reasoning_effort.as_deref(), Some("medium"));
    assert_eq!(facts.archived_at_ms, None);
    assert_eq!(facts.parent_session_id, None);

    // Only the thread table moves when a thread is archived in place; the
    // sweep must still notice and report the session as changed.
    state
        .execute(
            "UPDATE threads SET archived = 1, archived_at = 1800000000, source = source || ''",
            [],
        )
        .unwrap();
    drop(state);
    let report = store.sync(Default::default()).unwrap();
    let facts = lifecycle(&store, Source::Codex, CODEX_ID);
    assert_eq!(facts.archived, Some(true));
    assert_eq!(facts.archived_at_ms, Some(1_800_000_000_000));
    assert_eq!(facts.pinned, Some(true), "the other facts stay");
    assert!(
        report
            .changed
            .contains(&SessionRef::id(Source::Codex, CODEX_ID)),
        "an archive is a catalog change: {:?}",
        report.changed
    );
}

#[test]
fn listing_and_the_change_feed_carry_the_lifecycle() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    drop(codex_state(home.path()));
    let store = store(home.path());
    store.sync(Default::default()).unwrap();

    let listed: Vec<_> = store
        .sessions(Default::default())
        .map(|session| session.unwrap())
        .filter(|session| session.session_id == CODEX_ID)
        .collect();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].lifecycle.pinned, Some(true));

    let records: Vec<serde_json::Value> = store
        .changes_since(
            Watermark::START,
            ChangeQuery::default().kinds([ChangeKind::Session]),
        )
        .unwrap()
        .map(|change| change.unwrap())
        .filter(|change| change.session_id == CODEX_ID)
        .filter_map(|change| change.columns)
        .map(|columns| serde_json::to_value(columns).unwrap())
        .collect();
    assert!(
        records.iter().any(|row| {
            // The feed carries the stored column, a JSON object as text.
            row["lifecycle_json"]
                .as_str()
                .map(|raw| serde_json::from_str::<SessionLifecycle>(raw).unwrap())
                == Some(lifecycle(&store, Source::Codex, CODEX_ID))
        }),
        "session record carries lifecycle: {records:?}"
    );
}

#[test]
fn grok_sidecars_reach_the_catalog_through_a_sync() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".grok/sessions/%2Fwork%2Fapp/grok-facts");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("chat_history.jsonl"),
        "{\"type\":\"user\",\"content\":\"Tidy the build\"}\n",
    )
    .unwrap();
    fs::write(
        dir.join("summary.json"),
        serde_json::json!({
            "info": {"id": "grok-facts", "cwd": "/work/app"},
            "reasoning_effort": "high",
            "created_at": "2026-10-19T15:39:08.995237Z"
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        dir.join("signals.json"),
        serde_json::json!({"turnCount": 4, "compactionCount": 3}).to_string(),
    )
    .unwrap();
    let store = store(home.path());
    store.sync(Default::default()).unwrap();
    let facts = lifecycle(&store, Source::Grok, "grok-facts");
    assert_eq!(facts.compaction_count, Some(3));
    assert_eq!(facts.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(facts.archived, None, "Grok records no archive state");
}

/// A database written before the column existed gains it on open, and its
/// rows read as "nothing known".
#[test]
fn a_database_from_before_lifecycle_migrates_and_reads_as_unknown() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    let db = home.path().join("ai-history.db");
    {
        let store = store(home.path());
        store.sync(Default::default()).unwrap();
    }
    Connection::open(&db)
        .unwrap()
        .execute_batch(
            "DROP TRIGGER change_feed_sessions_update;
             ALTER TABLE sessions DROP COLUMN lifecycle_json;",
        )
        .unwrap();
    let store = store(home.path());
    assert!(lifecycle(&store, Source::Codex, CODEX_ID).is_empty());
    let columns: Vec<String> = Connection::open(&db)
        .unwrap()
        .prepare("SELECT name FROM pragma_table_info('sessions')")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(columns.iter().any(|column| column == "lifecycle_json"));
}

/// A consumer holding a catalog row serialized before `lifecycle` existed
/// reads it back as "nothing known" rather than failing on the missing key.
#[test]
fn a_catalog_row_serialized_before_lifecycle_still_deserializes() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    let store = store(home.path());
    store.sync(Default::default()).unwrap();
    let session = store
        .session(
            &SessionRef::id(Source::Codex, CODEX_ID),
            SessionQuery::default(),
        )
        .unwrap()
        .expect("catalogued")
        .session;
    let mut older = serde_json::to_value(&session).unwrap();
    assert!(older.as_object_mut().unwrap().remove("lifecycle").is_some());
    let read: ai_hist::CatalogSession = serde_json::from_value(older).unwrap();
    assert!(read.lifecycle.is_empty());
    assert_eq!(read, session);
}

fn sync_until_settled(store: &SessionStore) {
    // A sweep that wrote while it ran earns one more pass before the
    // fingerprint holds.
    for _ in 0..4 {
        if !store.sync(Default::default()).unwrap().swept {
            return;
        }
    }
    panic!("the sweep never settled");
}

/// A lifecycle store the sweep counted but could not read keeps the sweep's
/// fingerprint unsealed, so the read is retried instead of skipped for good.
#[test]
fn a_lifecycle_store_that_could_not_be_read_keeps_the_sweep_retrying() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    let state = home.path().join(".codex/state_5.sqlite");
    fs::write(&state, b"this is not a database").unwrap();
    let store = store(home.path());
    for attempt in 0..3 {
        let report = store.sync(Default::default()).unwrap();
        assert!(report.swept, "attempt {attempt} skipped the unread store");
    }
    assert!(lifecycle(&store, Source::Codex, CODEX_ID).is_empty());

    // Readable again: its facts land, and only then does the sweep rest.
    fs::remove_file(&state).unwrap();
    drop(codex_state(home.path()));
    store.sync(Default::default()).unwrap();
    assert_eq!(
        lifecycle(&store, Source::Codex, CODEX_ID).pinned,
        Some(true)
    );
    sync_until_settled(&store);
}

/// Unarchiving in the harness takes the archive time with it.
#[test]
fn unarchiving_a_thread_clears_when_it_was_archived() {
    let home = tempfile::tempdir().unwrap();
    codex_rollout(home.path());
    let state = codex_state(home.path());
    state
        .execute(
            "UPDATE threads SET archived = 1, archived_at = 1800000000",
            [],
        )
        .unwrap();
    let store = store(home.path());
    store.sync(Default::default()).unwrap();
    assert_eq!(
        lifecycle(&store, Source::Codex, CODEX_ID).archived_at_ms,
        Some(1_800_000_000_000)
    );
    state
        .execute(
            "UPDATE threads SET archived = 0, archived_at = NULL, source = source || ''",
            [],
        )
        .unwrap();
    drop(state);
    store.sync(Default::default()).unwrap();
    let facts = lifecycle(&store, Source::Codex, CODEX_ID);
    assert_eq!((facts.archived, facts.archived_at_ms), (Some(false), None));
    assert_eq!(facts.pinned, Some(true), "the other facts stay");
}

/// A sync of one source cannot seal the full sweep's fingerprint, and the
/// one already sealed must not outlive what that sync changed. The Cursor
/// editor's place in the fingerprint is a digest of its archive flags, so a
/// chat archived and then unarchived digests as it did when the full sweep
/// sealed: without the sealed fingerprint giving way, the full sweep was
/// skipped and the chat stayed archived.
#[test]
fn an_unarchive_after_a_one_source_sync_is_not_skipped() {
    const CHAT: &str = "3b7f6a52-9f0e-4d0a-a2c5-6f6f1d2a9e10";
    let home = tempfile::tempdir().unwrap();
    let transcript = home.path().join(format!(
        ".cursor/projects/app/agent-transcripts/{CHAT}/{CHAT}.jsonl"
    ));
    fs::create_dir_all(transcript.parent().unwrap()).unwrap();
    let line = |role: &str, text: &str| {
        serde_json::json!({"role": role, "message": {"content": [{"type": "text", "text": text}]}})
            .to_string()
    };
    fs::write(
        &transcript,
        format!(
            "{}\n{}\n",
            line("user", "<user_query>\nhello\n</user_query>"),
            line("assistant", "hi")
        ),
    )
    .unwrap();
    let editor = if cfg!(target_os = "macos") {
        home.path()
            .join("Library/Application Support/Cursor/User/globalStorage")
    } else if cfg!(windows) {
        home.path()
            .join("AppData/Roaming/Cursor/User/globalStorage")
    } else {
        home.path().join(".config/Cursor/User/globalStorage")
    };
    fs::create_dir_all(&editor).unwrap();
    let state = Connection::open(editor.join("state.vscdb")).unwrap();
    state
        .execute_batch(&format!(
            "CREATE TABLE composerHeaders (composerId TEXT PRIMARY KEY, isArchived INTEGER);
             INSERT INTO composerHeaders VALUES ('{CHAT}', 0);"
        ))
        .unwrap();
    let archive = |flag: i64| {
        state
            .execute("UPDATE composerHeaders SET isArchived = ?1", [flag])
            .unwrap();
    };
    let store = store(home.path());
    sync_until_settled(&store);
    assert_eq!(
        lifecycle(&store, Source::Cursor, CHAT).archived,
        Some(false)
    );

    archive(1);
    store
        .sync(ai_hist::SyncOptions::default().sources([Source::Cursor]))
        .unwrap();
    assert_eq!(lifecycle(&store, Source::Cursor, CHAT).archived, Some(true));

    archive(0);
    store.sync(Default::default()).unwrap();
    assert_eq!(
        lifecycle(&store, Source::Cursor, CHAT).archived,
        Some(false)
    );
    sync_until_settled(&store);
}
