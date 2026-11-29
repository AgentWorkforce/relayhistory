//! Public acceptance for official SDK-native Antigravity transcript fixtures.
mod provider_support;
use ai_hist::{
    DiscoveryOptions, HydrateOptions, ProviderRoots, Role, SessionEvidence, SessionQuery,
    SessionRef, SessionStore, Source, StoreOptions, SyncOptions,
};
use std::path::{Path, PathBuf};
const NATIVE: &str = "00000000000000000000000000000001";
fn sid(native: &str) -> String {
    native.to_owned()
}
fn stage(home: &Path, case: &str) -> PathBuf {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let dest = to.join(entry.file_name());
            if entry.path().is_dir() {
                copy(&entry.path(), &dest)
            } else {
                std::fs::copy(entry.path(), dest).unwrap();
            }
        }
    }
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/antigravity")
        .join(case);
    copy(&fixture, home);
    let brain = home.join(".gemini/antigravity/brain");
    std::fs::read_dir(brain)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .join(".system_generated/logs/transcript_full.jsonl")
}
fn open(home: &Path) -> SessionStore {
    SessionStore::open(
        StoreOptions::default()
            .db_path(home.join("conformance.db"))
            .roots(ProviderRoots::from_home(
                home.into(),
                home.join("opencode.db"),
            )),
    )
    .unwrap()
}
fn reference() -> SessionRef {
    SessionRef::id(Source::Antigravity, sid(NATIVE))
}
fn hydrate(store: &SessionStore) {
    store
        .hydrate(&reference(), HydrateOptions::default())
        .unwrap();
}
fn read(store: &SessionStore) -> SessionEvidence {
    store
        .session(&reference(), SessionQuery::default())
        .unwrap()
        .unwrap()
}
#[test]
fn antigravity_discover_hydrate_reopen_export_and_sync() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path(), "ordinary");
    let evidence = provider_support::assert_history_conformance(
        home.path(),
        provider_support::HistoryCase {
            source: Source::Antigravity,
            session_id: &sid(NATIVE),
            messages: &[
                (Role::User, "Remember the synthetic fixture color blue."),
                (Role::Assistant, "The synthetic fixture answer is blue."),
            ],
        },
    );
    assert!(evidence.tool_calls.is_empty());
    assert_eq!(evidence.markers.len(), 2);
    assert_eq!(Source::Antigravity.capabilities().usage_accounting, None);
}
#[test]
fn antigravity_full_projection_wins_without_duplicate_sessions() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
        .unwrap();
    hydrate(&store);
    assert_eq!(read(&store).session.raw_path, Some(full));
    assert_eq!(read(&store).messages.len(), 2);
    assert!(Source::parse("gemini").is_none());
    assert!(Source::parse("gemini-cli").is_none());
}
#[test]
fn antigravity_append_partial_rewrite_and_repeat_preserve_correct_evidence() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let original = std::fs::read_to_string(&full).unwrap();
    let store = open(home.path());
    store.sync(SyncOptions::default().force(true)).unwrap();
    let initial = read(&store);
    std::fs::write(&full, format!("{original}{{\"step_index\":")).unwrap();
    hydrate(&store);
    assert_eq!(read(&store).messages, initial.messages);
    std::fs::write(
        &full,
        original.replace(
            "The synthetic fixture answer is blue.",
            "Rewritten synthetic answer.",
        ),
    )
    .unwrap();
    hydrate(&store);
    let rewritten = read(&store);
    assert!(rewritten
        .messages
        .iter()
        .flat_map(|m| &m.blocks)
        .any(|b| b.text.as_deref() == Some("Rewritten synthetic answer.")));
    assert!(!rewritten
        .messages
        .iter()
        .flat_map(|m| &m.blocks)
        .any(|b| b.text.as_deref() == Some("The synthetic fixture answer is blue.")));
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(read(&store).messages, rewritten.messages);
    std::fs::write(&full, "{broken}\n").unwrap();
    assert!(store
        .hydrate(&reference(), HydrateOptions::default())
        .is_err());
    assert_eq!(read(&store).messages, rewritten.messages);
}
#[test]
fn antigravity_compact_to_full_then_compact_fallback_keeps_identity() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let original = std::fs::read(&full).unwrap();
    let compact = full.with_file_name("transcript.jsonl");
    std::fs::remove_file(&full).unwrap();
    let store = open(home.path());
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(read(&store).session.raw_path, Some(compact.clone()));
    std::fs::write(&full, &original).unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    let before = read(&store);
    assert_eq!(before.session.raw_path, Some(full.clone()));
    std::fs::remove_file(&full).unwrap();
    // The common hydration gate validates the catalog locator before capture.
    // A sweep repairs a disappeared full projection to its surviving compact.
    assert!(store
        .hydrate(&reference(), HydrateOptions::default())
        .is_err());
    for _ in 0..2 {
        store.sync(SyncOptions::default().force(true)).unwrap();
        let after = read(&store);
        assert_eq!(after.session.raw_path, Some(compact.clone()));
        assert_eq!(after.messages, before.messages);
    }
}
#[test]
fn antigravity_variant_roots_index_native_ids_and_reject_collisions() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let cli_id = "00000000000000000000000000000099";
    let cli_distinct = home
        .path()
        .join(".gemini/antigravity-cli/brain")
        .join(cli_id)
        .join(".system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(cli_distinct.parent().unwrap()).unwrap();
    std::fs::copy(&full, &cli_distinct).unwrap();
    let store = open(home.path());
    store.sync(SyncOptions::default().force(true)).unwrap();
    for id in [NATIVE, cli_id] {
        assert!(store
            .session(
                &SessionRef::id(Source::Antigravity, sid(id)),
                SessionQuery::default()
            )
            .unwrap()
            .is_some());
    }
    // A second live root reusing an already-owned native ID fails closed
    // instead of silently overwriting the first conversation.
    let colliding = home
        .path()
        .join(".gemini/antigravity-ide/brain")
        .join(NATIVE)
        .join(".system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(colliding.parent().unwrap()).unwrap();
    std::fs::copy(&full, &colliding).unwrap();
    let discover_report = store
        .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
        .unwrap();
    assert!(
        !discover_report.diagnostics.is_empty(),
        "cross-root native ID collision must surface a discovery diagnostic"
    );
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(read(&store).session.raw_path, Some(full));
}
#[test]
#[cfg(unix)]
fn antigravity_symlink_outside_roots_is_rejected() {
    use std::os::unix::fs::symlink;
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let outside = tempfile::tempdir().unwrap();
    let file = outside.path().join("private.jsonl");
    std::fs::rename(&full, &file).unwrap();
    symlink(&file, &full).unwrap();
    let store = open(home.path());
    assert!(store
        .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
        .is_err());
    assert!(store
        .session(&reference(), SessionQuery::default())
        .unwrap()
        .is_none());
}

#[test]
fn antigravity_truncated_compact_is_observable_without_destroying_full_text() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "long");
    let store = open(home.path());
    let reference = SessionRef::id(Source::Antigravity, sid("00000000000000000000000000000005"));
    store.sync(SyncOptions::default().force(true)).unwrap();
    let before = store
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert!(before
        .messages
        .iter()
        .flat_map(|m| &m.blocks)
        .any(|b| b.text.as_ref().is_some_and(|t| t.len() > 20_000)));
    std::fs::remove_file(full).unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    let after = store
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(after.messages, before.messages);
    let report = store
        .hydrate(&reference, HydrateOptions::default())
        .unwrap();
    assert!(report
        .diagnostics
        .iter()
        .any(|d| d.code == "ANTIGRAVITY_INCOMPLETE_TRANSCRIPT"));
    let fresh = tempfile::tempdir().unwrap();
    let path = stage(fresh.path(), "long");
    std::fs::remove_file(path).unwrap();
    let fresh = open(fresh.path());
    fresh.sync(SyncOptions::default().force(true)).unwrap();
    let compact = fresh
        .session(&reference, SessionQuery::default())
        .unwrap()
        .unwrap();
    assert_eq!(compact.messages.len(), 1);
    assert!(compact.markers.iter().any(|m| m
        .raw_payload()
        .is_some_and(|p| p.contains("truncated_fields"))));
}

#[test]
fn antigravity_long_first_prompt_uses_bounded_recorded_tail_for_discovery() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let mut rows = std::fs::read_to_string(&full)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .collect::<Vec<_>>();
    rows[0]["content"] = "Long native-shaped regression prompt ".repeat(4000).into();
    let bytes = rows
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&full, bytes).unwrap();
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
        .unwrap();
    hydrate(&store);
    assert_eq!(read(&store).messages.len(), 2);
}

#[test]
fn antigravity_deleted_conversation_retires_after_complete_accessible_sweep() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let store = open(home.path());
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert!(!read(&store).messages.is_empty());
    std::fs::remove_file(full.with_file_name("transcript.jsonl")).unwrap();
    std::fs::remove_file(full).unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert!(store
        .session(&reference(), SessionQuery::default())
        .unwrap()
        .is_none());
}

#[test]
fn antigravity_single_oversized_step_is_discoverable_without_invented_metadata() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let bytes = std::fs::read_to_string(&full).unwrap();
    let mut row: serde_json::Value = serde_json::from_str(bytes.lines().next().unwrap()).unwrap();
    let prompt = "Oversized single native-shaped request. ".repeat(4000);
    row["content"] = prompt.clone().into();
    std::fs::write(&full, format!("{row}\n")).unwrap();
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
        .unwrap();
    let shallow = read(&store);
    assert!(shallow.session.first_activity_ms.is_none());
    assert!(shallow.session.last_activity_ms.is_none());
    assert!(shallow.session.first_prompt.is_none());
    hydrate(&store);
    let hydrated = read(&store);
    assert!(hydrated
        .messages
        .iter()
        .flat_map(|m| &m.blocks)
        .any(|b| b.text.as_deref() == Some(&prompt)));
}

#[test]
fn antigravity_partial_survivor_allows_unrelated_retirement_but_failed_capture_does_not() {
    let home = tempfile::tempdir().unwrap();
    let full = stage(home.path(), "ordinary");
    let original = std::fs::read_to_string(&full).unwrap();
    let deleted = full
        .ancestors()
        .nth(3)
        .unwrap()
        .parent()
        .unwrap()
        .join("deleted-native/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(deleted.parent().unwrap()).unwrap();
    std::fs::write(&deleted, &original).unwrap();
    let store = open(home.path());
    let other = SessionRef::id(Source::Antigravity, sid("deleted-native"));
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert!(store
        .session(&other, SessionQuery::default())
        .unwrap()
        .is_some());
    let before = read(&store);
    std::fs::remove_file(&deleted).unwrap();
    std::fs::write(&full, "{malformed}\n").unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert!(
        store
            .session(&other, SessionQuery::default())
            .unwrap()
            .is_some(),
        "failed capture must keep incomplete-source retirement guard"
    );
    std::fs::write(&full, format!("{original}{{\"step_index\":")).unwrap();
    for _ in 0..2 {
        store.sync(SyncOptions::default().force(true)).unwrap();
        assert_eq!(read(&store).messages, before.messages);
        assert!(
            store
                .session(&other, SessionQuery::default())
                .unwrap()
                .is_none(),
            "successfully captured partial survivor cannot suppress unrelated confirmed deletion"
        );
    }
}

#[test]
fn antigravity_empty_or_short_incomplete_transcript_is_diagnostic_not_shallow_success() {
    for bytes in [b"".as_slice(), b"{".as_slice()] {
        let home = tempfile::tempdir().unwrap();
        let full = stage(home.path(), "ordinary");
        std::fs::write(&full, bytes).unwrap();
        let store = open(home.path());
        let report = store
            .discover(DiscoveryOptions::default().sources([Source::Antigravity]))
            .unwrap();
        assert!(
            !report.diagnostics.is_empty(),
            "short invalid input needs a diagnostic"
        );
        assert!(store
            .session(&reference(), SessionQuery::default())
            .unwrap()
            .is_none());
    }
}
