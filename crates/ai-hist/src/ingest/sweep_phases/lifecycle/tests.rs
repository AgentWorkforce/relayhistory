//! Each reader against a synthetic store shaped like the harness's own.

use super::*;
use serde_json::json;

struct Home {
    dir: tempfile::TempDir,
    conn: Connection,
    state: Map<String, Value>,
}

impl Home {
    fn new() -> Self {
        let conn = Connection::open_in_memory().unwrap();
        crate::init_db(&conn).unwrap();
        Self {
            dir: tempfile::tempdir().unwrap(),
            conn,
            state: Map::new(),
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn roots(&self) -> crate::ProviderRoots {
        crate::ProviderRoots::from_home(
            self.path().to_path_buf(),
            self.path().join(".local/share/opencode/opencode.db"),
        )
    }

    fn catalog(&self, source: &str, session_id: &str) {
        self.conn
            .execute(
                "INSERT INTO sessions (session_id, source) VALUES (?1, ?2)",
                [session_id, source],
            )
            .unwrap();
    }

    /// Runs the pass; whether the reader ran (and so recorded its stamp).
    fn apply(&mut self, source: &str) -> bool {
        self.pass(source).checkpoint
    }

    fn pass(&mut self, source: &str) -> Pass {
        let roots = self.roots();
        apply_for_source(&self.conn, &mut self.state, &roots, source, true)
    }

    fn facts(&self, source: &str, session_id: &str) -> SessionLifecycle {
        SessionLifecycle::from_column(
            self.conn
                .query_row(
                    "SELECT lifecycle_json FROM sessions WHERE source = ?1 AND session_id = ?2",
                    [source, session_id],
                    |row| row.get(0),
                )
                .unwrap(),
        )
    }
}

fn harness_db(path: &Path, sql: &str) -> Connection {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = Connection::open(path).unwrap();
    db.execute_batch(sql).unwrap();
    db
}

const CODEX_THREADS: &str = "CREATE TABLE threads (
    id TEXT PRIMARY KEY, source TEXT NOT NULL,
    archived INTEGER NOT NULL DEFAULT 0, archived_at INTEGER,
    reasoning_effort TEXT, name TEXT, is_pinned INTEGER NOT NULL DEFAULT 0,
    attached_thread_parent_id TEXT);
INSERT INTO threads (id, source, archived, archived_at, reasoning_effort, is_pinned) VALUES
    ('thread-lead', 'vscode', 0, NULL, 'high', 1),
    ('thread-old', 'cli', 1, 1700000000, NULL, 0),
    ('thread-worker', '{\"subagent\":{\"thread_spawn\":{\"parent_thread_id\":\"thread-lead\",\"depth\":1}}}', 0, NULL, 'low', 0),
    ('thread-guardian', '{\"subagent\":{\"other\":\"guardian\"}}', 0, NULL, NULL, 0);";

#[test]
fn codex_threads_set_archive_pin_parent_and_effort() {
    let mut home = Home::new();
    let db = home.path().join(".codex/state_5.sqlite");
    let codex = harness_db(&db, CODEX_THREADS);
    for id in [
        "thread-lead",
        "thread-old",
        "thread-worker",
        "thread-guardian",
    ] {
        home.catalog("codex", id);
    }
    assert!(home.apply("codex"));

    let lead = home.facts("codex", "thread-lead");
    assert_eq!(
        (lead.archived, lead.pinned, lead.archived_at_ms),
        (Some(false), Some(true), None)
    );
    assert_eq!(lead.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(lead.parent_session_id, None);

    let old = home.facts("codex", "thread-old");
    assert_eq!(old.archived, Some(true));
    assert_eq!(old.archived_at_ms, Some(1_700_000_000_000));
    assert_eq!(old.reasoning_effort, None);

    let worker = home.facts("codex", "thread-worker");
    assert_eq!(worker.parent_session_id.as_deref(), Some("thread-lead"));
    // A subagent kind that names no parent has none.
    assert_eq!(
        home.facts("codex", "thread-guardian").parent_session_id,
        None
    );

    // Nothing moved: the store is not read again.
    assert!(!home.apply("codex"));
    // Unarchiving moves the store, and is a fact in its own right.
    codex
        .execute(
            "UPDATE threads SET archived = 0, archived_at = NULL WHERE id = 'thread-old'",
            [],
        )
        .unwrap();
    drop(codex);
    touch(&db);
    assert!(home.apply("codex"));
    let old = home.facts("codex", "thread-old");
    assert_eq!(old.archived, Some(false));
}

/// Moves a file's mtime, for filesystems whose clock is coarser than the test.
fn touch(path: &Path) {
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
    std::fs::File::options()
        .append(true)
        .open(path)
        .unwrap()
        .set_modified(later)
        .unwrap();
}

#[test]
fn a_codex_store_from_before_pinning_leaves_pinned_unknown() {
    let mut home = Home::new();
    harness_db(
        &home.path().join(".codex/state_5.sqlite"),
        "CREATE TABLE threads (id TEXT PRIMARY KEY, source TEXT NOT NULL, archived INTEGER NOT NULL DEFAULT 0, archived_at INTEGER);
         INSERT INTO threads (id, source) VALUES ('thread-a', 'cli');",
    );
    home.catalog("codex", "thread-a");
    home.catalog("codex", "thread-not-in-store");
    assert!(home.apply("codex"));
    let facts = home.facts("codex", "thread-a");
    assert_eq!(facts.archived, Some(false));
    assert_eq!(facts.pinned, None, "no column is unknown, not false");
    assert!(home.facts("codex", "thread-not-in-store").is_empty());
    // A thread the catalog has no row for does not get one.
    let rows: i64 = home
        .conn
        .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 2);
}

#[test]
fn a_session_catalogued_after_its_store_was_read_still_gets_its_facts() {
    let mut home = Home::new();
    harness_db(&home.path().join(".codex/state_5.sqlite"), CODEX_THREADS);
    home.catalog("codex", "thread-lead");
    assert!(home.apply("codex"));
    home.catalog("codex", "thread-old");
    assert!(home.apply("codex"), "a new row re-applies an unmoved store");
    assert_eq!(home.facts("codex", "thread-old").archived, Some(true));
}

#[test]
fn opencode_two_sessions_set_archive_parent_fork_and_share() {
    let mut home = Home::new();
    harness_db(
        &home.path().join(".local/share/opencode/opencode.db"),
        "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT, fork_session_id TEXT,
            share_url TEXT, time_archived INTEGER, time_compacting INTEGER, time_suspended INTEGER);
         INSERT INTO session_v2 (id, parent_id, fork_session_id, share_url, time_archived) VALUES
            ('ses_root', NULL, NULL, 'https://share.example/s/abc', NULL),
            ('ses_child', 'ses_root', NULL, NULL, 1700000001234),
            ('ses_fork', NULL, 'ses_root', '', NULL);
         CREATE TABLE session (id TEXT PRIMARY KEY, parent_id TEXT);
         INSERT INTO session (id, parent_id) VALUES ('ses_v1_child', 'ses_v1_root'), ('ses_v1_root', '');",
    );
    for id in [
        "ses_root",
        "ses_child",
        "ses_fork",
        "ses_v1_child",
        "ses_v1_root",
    ] {
        home.catalog("opencode", id);
    }
    assert!(home.apply("opencode"));

    let root = home.facts("opencode", "ses_root");
    assert_eq!((root.shared, root.archived), (Some(true), Some(false)));
    let child = home.facts("opencode", "ses_child");
    assert_eq!(child.parent_session_id.as_deref(), Some("ses_root"));
    assert_eq!(child.archived, Some(true));
    assert_eq!(child.archived_at_ms, Some(1_700_000_001_234));
    assert_eq!(child.shared, Some(false));
    let fork = home.facts("opencode", "ses_fork");
    assert_eq!(fork.forked_from_session_id.as_deref(), Some("ses_root"));
    assert_eq!(fork.shared, Some(false), "an empty share URL is not shared");

    // OpenCode 1 rows say who their parent is and nothing else.
    let v1 = home.facts("opencode", "ses_v1_child");
    assert_eq!(v1.parent_session_id.as_deref(), Some("ses_v1_root"));
    assert_eq!((v1.archived, v1.shared), (None, None));
    assert!(home.facts("opencode", "ses_v1_root").is_empty());
}

#[test]
fn cursor_composer_headers_set_archived() {
    let mut home = Home::new();
    harness_db(
        &crate::ingest::cursor_store::editor::state_db_path(home.path()),
        "CREATE TABLE composerHeaders (composerId TEXT PRIMARY KEY, isArchived INTEGER, isSubagent INTEGER);
         INSERT INTO composerHeaders VALUES ('composer-kept', 0, 0), ('composer-archived', 1, 0), ('composer-unset', NULL, 0);",
    );
    for id in ["composer-kept", "composer-archived", "composer-unset"] {
        home.catalog("cursor", id);
    }
    assert!(home.apply("cursor"));
    assert_eq!(home.facts("cursor", "composer-kept").archived, Some(false));
    assert_eq!(
        home.facts("cursor", "composer-archived").archived,
        Some(true)
    );
    assert_eq!(home.facts("cursor", "composer-unset").archived, None);
}

#[test]
fn an_editor_without_the_header_table_says_nothing() {
    let mut home = Home::new();
    harness_db(
        &crate::ingest::cursor_store::editor::state_db_path(home.path()),
        "CREATE TABLE ItemTable (key TEXT, value BLOB);",
    );
    home.catalog("cursor", "composer-kept");
    assert!(home.apply("cursor"));
    assert!(home.facts("cursor", "composer-kept").is_empty());
}

fn desktop_session(home: &Home, name: &str, session: &Value) {
    let dir = claude_desktop::app_dir(home.path()).join("claude-code-sessions/account-1/org-1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), session.to_string()).unwrap();
}

#[test]
fn claude_desktop_sessions_set_archive_effort_and_spawning_session() {
    let mut home = Home::new();
    desktop_session(
        &home,
        "local_lead",
        &json!({"sessionId": "local_lead", "cliSessionId": "cli-lead", "isArchived": false,
                "effort": "medium", "spawnedFrom": null}),
    );
    desktop_session(
        &home,
        "local_side",
        &json!({"sessionId": "local_side", "cliSessionId": "cli-side", "isArchived": true,
                "archiveSetAtMs": 1_700_000_002_000_i64,
                "spawnedFrom": {"sessionId": "local_lead", "sideSession": true}}),
    );
    desktop_session(
        &home,
        "local_orphan",
        &json!({"sessionId": "local_orphan", "cliSessionId": "cli-orphan",
                "spawnedFrom": {"sessionId": "local_gone"}}),
    );
    // No Claude Code session to describe, and not JSON at all.
    desktop_session(&home, "local_draft", &json!({"sessionId": "local_draft"}));
    desktop_session(&home, "local_torn", &json!("half a file"));
    for id in ["cli-lead", "cli-side", "cli-orphan", "cli-terminal"] {
        home.catalog("claude", id);
    }
    assert!(home.apply("claude"));

    let lead = home.facts("claude", "cli-lead");
    assert_eq!(lead.archived, Some(false));
    assert_eq!(lead.reasoning_effort.as_deref(), Some("medium"));
    assert_eq!(lead.parent_session_id, None);
    let side = home.facts("claude", "cli-side");
    assert_eq!(side.archived, Some(true));
    assert_eq!(side.archived_at_ms, Some(1_700_000_002_000));
    assert_eq!(side.parent_session_id.as_deref(), Some("cli-lead"));
    // The app session that spawned it has no file: unknown, not guessed.
    let orphan = home.facts("claude", "cli-orphan");
    assert_eq!((orphan.archived, orphan.parent_session_id), (None, None));
    // A session the app never ran has no facts at all.
    assert!(home.facts("claude", "cli-terminal").is_empty());

    // A path-scoped tick does not walk the app's directory.
    let roots = home.roots();
    let mut state = Map::new();
    let scoped = apply_for_source(&home.conn, &mut state, &roots, "claude", false);
    assert_eq!((scoped.checkpoint, scoped.unread), (false, false));
}

#[test]
fn a_rewritten_desktop_file_is_the_only_one_read_again() {
    let mut home = Home::new();
    let session = |id: &str, archived: bool| json!({"sessionId": format!("local_{id}"), "cliSessionId": format!("cli-{id}"), "isArchived": archived});
    desktop_session(&home, "local_still", &session("still", false));
    desktop_session(&home, "local_moved", &session("moved", false));
    home.catalog("claude", "cli-still");
    home.catalog("claude", "cli-moved");
    assert!(home.apply("claude"));

    // Different bytes under the stamp the file was read at: a second read of
    // it would show, and nothing but this test writes a file that way.
    let dir = claude_desktop::app_dir(home.path()).join("claude-code-sessions/account-1/org-1");
    let still = dir.join("local_still.json");
    let read_at = std::fs::metadata(&still).unwrap().modified().unwrap();
    let before = std::fs::read(&still).unwrap();
    let swapped = String::from_utf8(before)
        .unwrap()
        .replace("cli-still", "cli-other");
    std::fs::write(&still, swapped).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&still)
        .unwrap()
        .set_modified(read_at)
        .unwrap();
    desktop_session(&home, "local_moved", &session("moved", true));
    home.catalog("claude", "cli-other");

    assert!(home.apply("claude"));
    assert_eq!(home.facts("claude", "cli-moved").archived, Some(true));
    assert_eq!(home.facts("claude", "cli-still").archived, Some(false));
    assert!(home.facts("claude", "cli-other").is_empty());
}

#[test]
fn an_unreadable_desktop_file_keeps_its_siblings_and_is_retried() {
    let mut home = Home::new();
    desktop_session(
        &home,
        "local_ok",
        &json!({"sessionId": "local_ok", "cliSessionId": "cli-ok", "isArchived": true}),
    );
    // Listed like a session file, and not readable as one.
    let blocked = claude_desktop::app_dir(home.path())
        .join("claude-code-sessions/account-1/org-1/local_blocked.json");
    std::fs::create_dir_all(&blocked).unwrap();
    // Not JSON: nothing to learn, and nothing a retry would change.
    let dir = blocked.parent().unwrap();
    std::fs::write(dir.join("local_torn.json"), b"{\"sessionId\": ").unwrap();
    home.catalog("claude", "cli-ok");

    let pass = home.pass("claude");
    assert!(pass.unread, "the sweep must not seal over the unread file");
    assert!(!pass.checkpoint, "and its stamp is not recorded");
    assert_eq!(home.facts("claude", "cli-ok").archived, Some(true));
    assert!(home.pass("claude").unread, "still unread, so read again");

    std::fs::remove_dir(&blocked).unwrap();
    let pass = home.pass("claude");
    assert_eq!((pass.checkpoint, pass.unread), (true, false));
    assert!(!home.apply("claude"), "read in full: not read again");
}

#[test]
fn grok_sidecars_set_compaction_count_and_effort() {
    let mut home = Home::new();
    let dir = home.path().join(".grok/sessions/%2Fwork%2Fapp/grok-1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("signals.json"),
        json!({"turnCount": 9, "compactionCount": 2}).to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("summary.json"),
        json!({"info": {"id": "grok-1"}, "reasoning_effort": "high"}).to_string(),
    )
    .unwrap();
    let bare = home.path().join(".grok/sessions/%2Fwork%2Fapp/grok-2");
    std::fs::create_dir_all(&bare).unwrap();
    for (id, dir) in [("grok-1", &dir), ("grok-2", &bare)] {
        home.conn
            .execute(
                "INSERT INTO sessions (session_id, source, raw_path, source_stamp) VALUES (?1, 'grok', ?2, 'v1')",
                [id, dir.join("chat_history.jsonl").to_str().unwrap()],
            )
            .unwrap();
    }
    assert!(home.apply("grok"));
    let facts = home.facts("grok", "grok-1");
    assert_eq!(facts.compaction_count, Some(2));
    assert_eq!(facts.reasoning_effort.as_deref(), Some("high"));
    assert!(home.facts("grok", "grok-2").is_empty());
    assert!(!home.apply("grok"), "unmoved sidecars are not re-read");

    // The sidecars are stamped from the files, not from the catalog row:
    // discovery restamps the row only after this pass has run.
    std::fs::write(
        dir.join("signals.json"),
        json!({"turnCount": 12, "compactionCount": 13}).to_string(),
    )
    .unwrap();
    assert!(home.apply("grok"), "a moved sidecar is read on this sweep");
    assert_eq!(home.facts("grok", "grok-1").compaction_count, Some(13));

    // A sidecar that is there and cannot be read is not "says nothing".
    std::fs::create_dir_all(bare.join("summary.json")).unwrap();
    let pass = home.pass("grok");
    assert_eq!((pass.checkpoint, pass.unread), (false, true));
    assert_eq!(home.facts("grok", "grok-1").compaction_count, Some(13));
    assert!(home.pass("grok").unread, "still unread, so read again");
    // Gone again, the sidecars are as the last complete read left them.
    std::fs::remove_dir(bare.join("summary.json")).unwrap();
    let pass = home.pass("grok");
    assert_eq!((pass.checkpoint, pass.unread), (false, false));
}

#[test]
fn a_missing_or_unreadable_store_is_not_an_error_and_is_retried() {
    let mut home = Home::new();
    home.catalog("codex", "thread-a");
    assert!(!home.apply("codex"), "no store, nothing recorded");
    let db = home.path().join(".codex/state_5.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    std::fs::write(&db, b"this is not a database").unwrap();
    let pass = home.pass("codex");
    assert!(!pass.checkpoint, "an unreadable store records no stamp");
    assert!(pass.unread, "and leaves the sweep's coverage incomplete");
    assert!(home.facts("codex", "thread-a").is_empty());
    let pass = home.pass("devin");
    assert_eq!(
        (pass.checkpoint, pass.unread),
        (false, false),
        "a source with no reader does nothing"
    );
}

#[test]
fn a_session_replacing_another_re_applies_an_unmoved_store() {
    let mut home = Home::new();
    harness_db(&home.path().join(".codex/state_5.sqlite"), CODEX_THREADS);
    home.catalog("codex", "thread-lead");
    assert!(home.apply("codex"));
    // Same number of rows, different sessions.
    home.conn
        .execute("DELETE FROM sessions WHERE session_id = 'thread-lead'", [])
        .unwrap();
    home.catalog("codex", "thread-old");
    assert!(home.apply("codex"));
    assert_eq!(home.facts("codex", "thread-old").archived, Some(true));
}

#[test]
fn unarchiving_in_the_harness_clears_the_archive_time() {
    let mut home = Home::new();
    let db = home.path().join(".codex/state_5.sqlite");
    let threads = harness_db(&db, CODEX_THREADS);
    home.catalog("codex", "thread-old");
    assert!(home.apply("codex"));
    assert_eq!(
        home.facts("codex", "thread-old").archived_at_ms,
        Some(1_700_000_000_000)
    );
    threads
        .execute(
            "UPDATE threads SET archived = 0, archived_at = NULL, reasoning_effort = 'high' \
             WHERE id = 'thread-old'",
            [],
        )
        .unwrap();
    drop(threads);
    touch(&db);
    assert!(home.apply("codex"));
    let facts = home.facts("codex", "thread-old");
    assert_eq!((facts.archived, facts.archived_at_ms), (Some(false), None));
    assert_eq!(facts.reasoning_effort.as_deref(), Some("high"));
}

#[test]
fn an_opencode_session_in_two_stores_takes_its_facts_from_the_first() {
    let mut home = Home::new();
    let schema = "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT,
        fork_session_id TEXT, share_url TEXT, time_archived INTEGER);";
    let dir = home.path().join(".local/share/opencode");
    harness_db(
        &dir.join("opencode.db"),
        &format!("{schema} INSERT INTO session_v2 (id) VALUES ('ses_both');"),
    );
    // A later release channel's copy, archived there and with another parent.
    harness_db(
        &dir.join("opencode-dev.db"),
        &format!(
            "{schema} INSERT INTO session_v2 (id, parent_id, time_archived) VALUES
                ('ses_both', 'ses_elsewhere', 1700000001234), ('ses_dev', NULL, 1700000001234);"
        ),
    );
    home.catalog("opencode", "ses_both");
    home.catalog("opencode", "ses_dev");
    assert!(home.apply("opencode"));
    let both = home.facts("opencode", "ses_both");
    assert_eq!((both.archived, both.archived_at_ms), (Some(false), None));
    assert_eq!(both.parent_session_id, None);
    assert_eq!(home.facts("opencode", "ses_dev").archived, Some(true));
}

#[test]
fn an_opencode_session_copied_to_v2_is_described_by_its_v2_row_alone() {
    let mut home = Home::new();
    harness_db(
        &home.path().join(".local/share/opencode/opencode.db"),
        "CREATE TABLE session (id TEXT PRIMARY KEY, parent_id TEXT);
         CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT,
            fork_session_id TEXT, share_url TEXT, time_archived INTEGER);
         INSERT INTO session VALUES ('ses_moved', 'ses_old_parent'), ('ses_v1_only', 'ses_parent');
         INSERT INTO session_v2 (id) VALUES ('ses_moved');",
    );
    home.catalog("opencode", "ses_moved");
    home.catalog("opencode", "ses_v1_only");
    assert!(home.apply("opencode"));
    // OpenCode 2 records no parent for it: the OpenCode 1 row's is not kept.
    assert_eq!(home.facts("opencode", "ses_moved").parent_session_id, None);
    assert_eq!(
        home.facts("opencode", "ses_v1_only")
            .parent_session_id
            .as_deref(),
        Some("ses_parent")
    );
}

#[test]
fn an_unreadable_opencode_store_keeps_the_others_and_is_retried() {
    let mut home = Home::new();
    let dir = home.path().join(".local/share/opencode");
    harness_db(
        &dir.join("opencode.db"),
        "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT,
            fork_session_id TEXT, share_url TEXT, time_archived INTEGER);
         INSERT INTO session_v2 (id, time_archived) VALUES ('ses_ok', 1700000001234);",
    );
    std::fs::write(dir.join("opencode-dev.db"), b"this is not a database").unwrap();
    home.catalog("opencode", "ses_ok");
    let pass = home.pass("opencode");
    assert!(pass.unread, "the sweep must not seal over the unread store");
    assert!(!pass.checkpoint, "and its stamp is not recorded");
    assert_eq!(home.facts("opencode", "ses_ok").archived, Some(true));
    assert!(home.pass("opencode").unread, "still unread, so read again");
    std::fs::remove_file(dir.join("opencode-dev.db")).unwrap();
    let pass = home.pass("opencode");
    assert_eq!((pass.checkpoint, pass.unread), (true, false));
}

#[test]
fn an_opencode_store_without_parent_ids_still_owns_its_sessions() {
    let mut home = Home::new();
    let dir = home.path().join(".local/share/opencode");
    // An OpenCode 1 table from before `parent_id`: it says nothing of the
    // session, and it is still the store the session was indexed from.
    harness_db(
        &dir.join("opencode.db"),
        "CREATE TABLE session (id TEXT PRIMARY KEY); INSERT INTO session VALUES ('ses_first');",
    );
    harness_db(
        &dir.join("opencode-dev.db"),
        "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT,
            fork_session_id TEXT, share_url TEXT, time_archived INTEGER);
         INSERT INTO session_v2 (id, parent_id, time_archived) VALUES ('ses_first', 'ses_elsewhere', 1700000001234);",
    );
    home.catalog("opencode", "ses_first");
    assert!(home.apply("opencode"));
    assert!(home.facts("opencode", "ses_first").is_empty());
}

#[test]
fn the_cursor_fingerprint_stamp_moves_with_archive_flags_and_nothing_else() {
    let home = Home::new();
    let roots = home.roots();
    assert!(store_stamps(&roots).is_empty(), "no editor, no input");
    let path = crate::ingest::cursor_store::editor::state_db_path(home.path());
    let db = harness_db(
        &path,
        "CREATE TABLE composerHeaders (composerId TEXT PRIMARY KEY, isArchived INTEGER);
         CREATE TABLE ItemTable (key TEXT PRIMARY KEY, value BLOB);
         INSERT INTO composerHeaders VALUES ('composer-a', 0), ('composer-b', 1);",
    );
    let before = store_stamps(&roots);
    assert_eq!(before.len(), 1);
    assert!(
        !store_paths(&roots).unwrap().contains(&path),
        "the file is not stamped"
    );

    // The editor remembering something else is not a lifecycle change.
    db.execute("INSERT INTO ItemTable VALUES ('workbench.panel', 'x')", [])
        .unwrap();
    touch(&path);
    assert_eq!(store_stamps(&roots), before);

    db.execute(
        "UPDATE composerHeaders SET isArchived = 1 WHERE composerId = 'composer-a'",
        [],
    )
    .unwrap();
    let archived = store_stamps(&roots);
    assert_ne!(archived, before);
    db.execute("INSERT INTO composerHeaders VALUES ('composer-c', 0)", [])
        .unwrap();
    assert_ne!(store_stamps(&roots), archived);
}

#[test]
fn failed_desktop_enumeration_prevents_both_stamps() {
    let mut home = Home::new();
    let root = claude_desktop::app_dir(home.path()).join("claude-code-sessions");
    std::fs::create_dir_all(root.parent().unwrap()).unwrap();
    // ENOTDIR is deterministic even when running with elevated permissions.
    std::fs::write(&root, b"blocked").unwrap();
    assert!(store_paths(&home.roots()).is_none());
    let plan = claude_desktop::plan(home.path()).unwrap();
    assert!((plan.read)().unwrap().unread > 0);
    let pass = home.pass("claude");
    assert!(pass.unread && !pass.checkpoint);
    assert!(!home.state.contains_key(STATE_KEY));
    std::fs::remove_file(&root).unwrap();
    std::fs::create_dir(&root).unwrap();
    assert!(home.apply("claude"));
    assert!(!home.apply("claude"));
}

#[test]
fn idle_lifecycle_seeks_changes_and_detects_in_place_replacement() {
    let mut home = Home::new();
    harness_db(&home.path().join(".codex/state_5.sqlite"), CODEX_THREADS);
    home.conn
        .execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
        INSERT INTO sessions(source,session_id) SELECT 'codex',i FROM n;",
        )
        .unwrap();
    assert!(home.apply("codex"));
    home.catalog("claude", "unrelated");
    home.conn.progress_handler(5000, Some(|| true)).unwrap();
    let pass = home.pass("codex");
    // Unrelated source moved the feed head: stamp advances without re-reading
    // the Codex store, so subsequent idle checks short-circuit on head equality.
    assert!(pass.checkpoint && !pass.changed && !pass.unread);
    let second = home.pass("codex");
    assert!(!second.checkpoint && !second.changed && !second.unread);
    home.conn.progress_handler(0, None::<fn() -> bool>).unwrap();
    home.conn
        .execute(
            "UPDATE sessions SET session_id='thread-old' WHERE session_id='1'",
            [],
        )
        .unwrap();
    assert!(home.apply("codex"));
    assert_eq!(home.facts("codex", "thread-old").archived, Some(true));
    home.conn
        .execute("DELETE FROM sessions WHERE session_id='thread-old'", [])
        .unwrap();
    assert!(home.apply("codex"));
    assert!(!home.apply("codex"));
}
