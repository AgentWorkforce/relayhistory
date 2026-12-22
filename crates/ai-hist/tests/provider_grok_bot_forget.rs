//! `SessionStore::forget_evidence` on Grok Bot sessions, whose app keeps only
//! a bounded tail of each transcript.
#[path = "provider_support/grok_bot_fixture.rs"]
mod grok_bot_fixture;

use ai_hist::{
    DiscoveryOptions, ForgetOptions, ForgetReport, ForgetScope, HydrateOptions, Marker,
    ProviderRoots, SessionEvidence, SessionQuery, SessionRef, SessionStore, Source, StopToken,
    StoreOptions, SyncOptions,
};
use serde_json::{json, Value};
use std::path::Path;

const BOT: &str = "fixture-bot-complete";
const START: i64 = 1_798_711_200_000;

fn open(home: &Path) -> SessionStore {
    SessionStore::open(
        StoreOptions::default()
            .db_path(home.join("forget.db"))
            .roots(ProviderRoots::from_home(
                home.into(),
                home.join("opencode.db"),
            )),
    )
    .unwrap()
}

fn bot() -> SessionRef {
    SessionRef::id(Source::GrokBot, BOT)
}

fn capture(store: &SessionStore) {
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
}

fn message(id: &str, minute: i64) -> Value {
    json!({"kind":"message","id":id,"role":"user","content":format!("Say {id}."),
        "timestampMs":START + minute * 60_000})
}

/// Replace the app's window; `cut` is the time of the newest entry it dropped.
fn write_window(path: &Path, entries: Value, cut: Option<i64>) {
    let mut replica: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let value = replica["value"].as_object_mut().unwrap();
    value.insert("entries".into(), entries);
    value.insert("persistedAt".into(), (START + 86_400_000).into());
    value.remove("precedingTimestampMs");
    if let Some(minute) = cut {
        value.insert(
            "precedingTimestampMs".into(),
            (START + minute * 60_000).into(),
        );
    }
    std::fs::write(path, serde_json::to_vec(&replica).unwrap()).unwrap();
}

fn evidence(store: &SessionStore) -> SessionEvidence {
    store
        .session(&bot(), SessionQuery::default())
        .unwrap()
        .expect("catalogued")
}

fn texts(store: &SessionStore) -> Vec<String> {
    evidence(store)
        .messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.text.clone())
        .collect()
}

/// Whole records, so a changed id or payload shows, in a stable order.
fn markers(store: &SessionStore) -> Vec<Marker> {
    let mut markers = evidence(store).markers;
    markers.sort_by(|a, b| a.marker_uid.cmp(&b.marker_uid));
    markers
}

fn marker_kinds(store: &SessionStore) -> Vec<String> {
    let mut kinds: Vec<_> = markers(store)
        .into_iter()
        .map(|marker| marker.kind)
        .collect();
    kinds.sort();
    kinds
}

fn forget(store: &SessionStore, options: ForgetOptions) -> ForgetReport {
    store
        .forget_evidence(ForgetScope::Sessions(vec![bot()]), options)
        .unwrap()
}

fn assert_forgotten_and_restored(store: &SessionStore) {
    let (before, marked) = (texts(store), markers(store));
    assert!(!before.is_empty());
    let report = forget(store, ForgetOptions::default());
    assert_eq!((report.sessions, report.skipped_unrecoverable), (1, 0));
    assert!(texts(store).is_empty());
    store.hydrate(&bot(), HydrateOptions::default()).unwrap();
    assert_eq!(texts(store), before);
    assert_eq!(markers(store), marked);
}

#[test]
fn a_session_with_entries_the_app_dropped_is_kept_and_reported() {
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    write_window(&path, json!([message("tbs0", 0), message("b", 1)]), None);
    capture(&store);
    // The tail overlaps what is stored, but the first entry is gone from it.
    write_window(&path, json!([message("b", 1), message("c", 2)]), Some(0));
    capture(&store);
    let held = ["Say tbs0.", "Say b.", "Say c."];
    assert_eq!(texts(&store), held);

    let report = forget(&store, ForgetOptions::default());
    assert_eq!((report.sessions, report.events), (0, 0));
    assert_eq!(report.skipped_unrecoverable, 1);
    assert_eq!(texts(&store), held);

    // The same through the scope an embedder evicts with.
    let report = store
        .forget_evidence(ForgetScope::AllExcept(vec![]), ForgetOptions::default())
        .unwrap();
    // The fixture's two other bots still have everything in their tails.
    assert_eq!((report.sessions, report.skipped_unrecoverable), (2, 1));
    assert_eq!(texts(&store), held);

    let report = forget(&store, ForgetOptions::default().include_unrecoverable(true));
    assert_eq!((report.sessions, report.skipped_unrecoverable), (1, 0));
    assert!(texts(&store).is_empty());
}

#[test]
fn a_dropped_entry_stored_only_as_a_marker_keeps_its_session() {
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    let event = json!({"kind":"event","id":"tbs0","event":{"type":"renamed"},"timestampMs":START});
    write_window(&path, json!([event, message("b", 1)]), None);
    capture(&store);
    write_window(&path, json!([message("b", 1)]), Some(0));

    let report = forget(&store, ForgetOptions::default());
    assert_eq!((report.sessions, report.skipped_unrecoverable), (0, 1));
    assert!(marker_kinds(&store).contains(&"renamed".to_string()));
}

#[test]
fn a_session_whose_entries_are_all_in_the_window_is_forgotten_and_restored() {
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    // Every entry kind the fixture has: text, widgets, voice turns, markers.
    capture(&store);
    assert_forgotten_and_restored(&store);

    // A window that was already trimmed at the first capture holds everything
    // stored; its own window markers do not count as entries.
    let home = tempfile::tempdir().unwrap();
    let trimmed = grok_bot_fixture::stage(home.path());
    assert_ne!(path, trimmed);
    let store = open(home.path());
    write_window(&trimmed, json!([message("m", 5), message("n", 6)]), Some(4));
    capture(&store);
    assert_eq!(marker_kinds(&store), ["lost_tail", "truncated_tail"]);
    assert_forgotten_and_restored(&store);
}

#[test]
fn a_replica_the_writer_refuses_is_skipped_and_other_sessions_proceed() {
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let day = home.path().join(".codex/sessions/2026/04/20");
    std::fs::create_dir_all(&day).unwrap();
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codex/with-tool-call.jsonl"),
        day.join("rollout-2026-04-20T00-00-00-with-tool-call.jsonl"),
    )
    .unwrap();
    let store = open(home.path());
    capture(&store);
    let held = (texts(&store), markers(&store));
    assert!(!held.0.is_empty() && !held.1.is_empty());
    // The app clears the chat and its roster: the replica still parses, but
    // the writer finds no time in it.
    std::fs::write(&path, r#"{"schemaVersion":1,"value":{"entries":[]}}"#).unwrap();
    for blob in std::fs::read_dir(path.parent().unwrap()).unwrap() {
        let blob = blob.unwrap().path();
        if blob != path {
            std::fs::remove_file(blob).unwrap();
        }
    }

    let report = store
        .forget_evidence(ForgetScope::AllExcept(vec![]), ForgetOptions::default())
        .unwrap();
    assert_eq!((texts(&store), markers(&store)), held);
    let codex = store
        .sessions(ai_hist::CatalogQuery::default())
        .map(Result::unwrap)
        .find(|row| row.source == Source::Codex)
        .unwrap();
    assert_eq!(codex.discovery_state, ai_hist::DiscoveryState::Shallow);
    // The Codex session goes; this bot and the two whose files are gone stay.
    assert_eq!((report.sessions, report.skipped_unrecoverable), (1, 3));
    assert_eq!(
        forget(&store, ForgetOptions::default()).skipped_unrecoverable,
        1
    );
}

#[test]
fn a_cancelled_forget_deletes_nothing_and_is_not_a_skip() {
    let home = tempfile::tempdir().unwrap();
    grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    capture(&store);
    let held = (texts(&store), markers(&store));
    let stop = StopToken::new();
    stop.stop();
    let error = store
        .forget_evidence(
            ForgetScope::Sessions(vec![bot()]),
            ForgetOptions::default().stop(stop),
        )
        .unwrap_err();
    assert!(matches!(error, ai_hist::Error::Cancelled(_)), "{error}");
    assert_eq!((texts(&store), markers(&store)), held);
}

/// The URI is relative, so the test runs again in a child whose directory is
/// the store's.
#[test]
fn a_store_opened_with_a_writable_uri_forgets_grok_bot_sessions() {
    const CHILD: &str = "AI_HIST_FORGET_URI_CHILD";
    let Some(path) = std::env::var_os(CHILD) else {
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        write_window(&path, json!([message("tbs0", 0), message("b", 1)]), None);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_store_opened_with_a_writable_uri_forgets_grok_bot_sessions",
                "--nocapture",
            ])
            .env(CHILD, &path)
            .current_dir(home.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let home = std::env::current_dir().unwrap();
    // Reads need a store opened by path: they refuse a writable URI.
    let store = open(&home);
    capture(&store);
    let held = texts(&store);
    assert!(!held.is_empty());
    let addressed = |db: &str| {
        let roots = ProviderRoots::from_home(home.clone(), home.join("opencode.db"));
        SessionStore::open(StoreOptions::default().db_path(db).roots(roots)).unwrap()
    };
    let addresses = [
        "forget.db",
        "file:forget.db?mode=rw",
        "file:forget.db?mode=rwc",
    ];
    for db in addresses {
        for include in [false, true] {
            let options = ForgetOptions::default().include_unrecoverable(include);
            let report = forget(&addressed(db), options);
            let counts = (report.sessions, report.skipped_unrecoverable);
            assert_eq!(counts, (1, 0), "{db} {include}");
            assert!(texts(&store).is_empty());
            store.hydrate(&bot(), HydrateOptions::default()).unwrap();
            assert_eq!(texts(&store), held);
        }
    }
    // Entries the app has dropped are still kept, however the store is named.
    write_window(
        Path::new(&path),
        json!([message("b", 1), message("c", 2)]),
        Some(0),
    );
    capture(&store);
    let held = texts(&store);
    for db in addresses {
        let report = forget(&addressed(db), ForgetOptions::default());
        let counts = (report.sessions, report.skipped_unrecoverable);
        assert_eq!(counts, (0, 1), "{db}");
        assert_eq!(texts(&store), held);
    }
}
