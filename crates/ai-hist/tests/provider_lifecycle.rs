//! Adapter-owned providers set the lifecycle facts their session header
//! already carries, from the same synthetic fixtures their own suites read.

use ai_hist::{CatalogQuery, ProviderRoots, SessionLifecycle, SessionStore, Source, StoreOptions};
use std::path::Path;

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// Syncs one fixture home and returns the lifecycle of each catalogued
/// session of `source`.
fn synced(fixture: &str, source: Source) -> Vec<SessionLifecycle> {
    let home = tempfile::tempdir().unwrap();
    copy_tree(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(fixture),
        home.path(),
    );
    let store = SessionStore::open(
        StoreOptions::default()
            .db_path(home.path().join("db"))
            .roots(ProviderRoots::from_home(
                home.path().into(),
                home.path().join("opencode.db"),
            )),
    )
    .unwrap();
    store.sync(Default::default()).unwrap();
    let mut query = CatalogQuery::default();
    query.sources = Some(vec![source]);
    let sessions: Vec<_> = store
        .sessions(query)
        .map(|session| session.unwrap().lifecycle)
        .collect();
    assert!(
        !sessions.is_empty(),
        "{fixture} catalogued no {source} session"
    );
    sessions
}

#[test]
fn kimi_state_sets_archived_and_renamed() {
    for facts in synced("kimi/ordinary", Source::Kimi) {
        assert_eq!(facts.archived, Some(false));
        assert_eq!(facts.renamed, Some(false));
        assert_eq!(facts.pinned, None, "Kimi records no pin");
    }
}

#[test]
fn droid_session_start_sets_renamed_where_the_build_writes_it() {
    for facts in synced("droid/v2-native-writer", Source::Droid) {
        assert_eq!(facts.renamed, Some(false));
    }
    // A build that does not write the flag leaves it unknown.
    for facts in synced("droid/v2-synthetic", Source::Droid) {
        assert_eq!(facts.renamed, None);
    }
}

#[test]
fn omp_title_slot_source_sets_renamed() {
    for facts in synced("omp/writer-v3", Source::Omp) {
        assert_eq!(facts.renamed, Some(true));
    }
}

#[test]
fn qwen_manual_title_sets_renamed() {
    let sessions = synced("qwen-code/metadata", Source::QwenCode);
    assert!(
        sessions.iter().any(|facts| facts.renamed == Some(true)),
        "{sessions:?}"
    );
    // A session with no title row says nothing about renaming.
    for facts in synced("qwen-code/ordinary", Source::QwenCode) {
        assert_eq!(facts.renamed, None);
    }
}
