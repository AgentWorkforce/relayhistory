//! Public acquisition of the synthetic Aside fixture. Aside is off by
//! default, so these cases name its root explicitly instead of using the
//! shared `from_home` conformance store, which never enables it.
use ai_hist::{
    CatalogQuery, DiscoveryOptions, HydrateOptions, HydrateStatus, ProviderRoots, Role,
    SessionQuery, SessionRef, SessionStore, Source, StoreOptions, SyncOptions,
};
use std::path::Path;

const SID: &str = "default:0:53796e746841736964655461736b3031";

fn stage(home: &Path) {
    let path = home.join(".aside/u/0/bayside.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL").unwrap();
    conn.execute_batch(include_str!("fixtures/aside/bayside-v1.sql"))
        .unwrap();
}

fn roots(home: &Path, enabled: bool) -> ProviderRoots {
    let roots = ProviderRoots::from_home(home.into(), home.join("opencode.db"));
    if !enabled {
        return roots;
    }
    let mut wire = serde_json::to_value(roots).unwrap();
    wire["provider_roots"]["aside"] = serde_json::json!([home.join(".aside/u")]);
    serde_json::from_value(wire).unwrap()
}

fn open(home: &Path, enabled: bool) -> SessionStore {
    SessionStore::open(
        StoreOptions::default()
            .db_path(home.join("ledger.db"))
            .roots(roots(home, enabled)),
    )
    .unwrap()
}

fn ids(store: &SessionStore) -> Vec<String> {
    let mut query = CatalogQuery::default();
    query.sources = Some(vec![Source::Aside]);
    store
        .sessions(query)
        .map(|row| row.unwrap().session_id)
        .collect()
}

fn texts(store: &SessionStore) -> Vec<(Role, String)> {
    store
        .session(&SessionRef::id(Source::Aside, SID), SessionQuery::default())
        .unwrap()
        .expect("fixture session is present")
        .messages
        .into_iter()
        .flat_map(|m| {
            let role = m.role;
            m.blocks
                .into_iter()
                .filter_map(move |b| b.text.map(|t| (role, t)))
        })
        .collect()
}

#[test]
fn aside_is_not_read_without_an_opt_in() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path());
    let store = open(home.path(), false);
    store
        .discover(DiscoveryOptions::default().sources([Source::Aside]))
        .unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert!(ids(&store).is_empty());
}

#[test]
fn aside_bayside_public_history() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path());
    let store = open(home.path(), true);
    store
        .discover(DiscoveryOptions::default().sources([Source::Aside]))
        .unwrap();
    assert_eq!(ids(&store), vec![SID.to_string()], "tombstones are skipped");
    let report = store
        .hydrate(
            &SessionRef::id(Source::Aside, SID),
            HydrateOptions::default(),
        )
        .unwrap();
    assert_eq!(report.status, HydrateStatus::Hydrated);
    let evidence = store
        .session(&SessionRef::id(Source::Aside, SID), SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(evidence.tool_calls.len(), 1);
    assert_eq!(evidence.tool_calls[0].tool_use_id, "call_asideSynth001");
    assert_eq!(evidence.tool_results.len(), 1);
    let original = texts(&store);
    for wanted in [
        (Role::User, "Find the synthetic Aside needle"),
        (Role::Assistant, "Found the synthetic Aside needle."),
    ] {
        assert!(
            original
                .iter()
                .any(|(role, text)| *role == wanted.0 && text == wanted.1),
            "missing {wanted:?}"
        );
    }
    drop(store);

    let store = open(home.path(), true);
    assert_eq!(texts(&store), original, "restart");
    let report = store
        .hydrate(
            &SessionRef::id(Source::Aside, SID),
            HydrateOptions::default(),
        )
        .unwrap();
    assert_eq!(report.status, HydrateStatus::Unchanged);
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(texts(&store), original, "full sync parity");
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(texts(&store), original, "idempotent full sync");

    // Deleting the task in Aside retires its local evidence on the next sweep.
    rusqlite::Connection::open(home.path().join(".aside/u/0/bayside.sqlite"))
        .unwrap()
        .execute(
            "INSERT INTO bayside_events VALUES ('SynthAsideTask01',11,2,1797000009000,'delete','{\"kind\":\"delete\"}')",
            [],
        )
        .unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    let after = store
        .session(&SessionRef::id(Source::Aside, SID), SessionQuery::default())
        .unwrap();
    assert!(after.is_none_or(|e| e.messages.is_empty()));
}
