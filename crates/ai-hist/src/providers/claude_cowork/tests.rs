use super::*;
use std::fs;

const MANIFEST: &str =
    include_str!("../../../tests/fixtures/claude-cowork/local/org/user/local_demo.json");
const CHAT:&str=include_str!("../../../tests/fixtures/claude-cowork/local/org/user/local_demo/.claude/projects/-demo/cli-demo.jsonl");

fn stage(home: &Path) -> (ProviderRoots, PathBuf, PathBuf) {
    let roots = ProviderRoots::from_home(home.into(), home.join("opencode.db"));
    let user = roots.for_provider(ID)[0].join("org/user");
    let path = user.join("local_demo/.claude/projects/-demo/cli-demo.jsonl");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let manifest = user.join("local_demo.json");
    fs::write(&manifest, MANIFEST).unwrap();
    fs::write(&path, CHAT).unwrap();
    (roots, manifest, path)
}

#[test]
fn account_fields_are_absent_even_from_the_content_stamp() {
    let home = tempfile::tempdir().unwrap();
    let (roots, manifest, path) = stage(home.path());
    let ctx = AcquisitionContext::new(ID, &roots);
    let first = snapshot(&path, &ctx).unwrap();
    assert_eq!(first.records, 2);
    let data = first.payload.to_string();
    for field in [
        "emailAddress",
        "accountName",
        "excluded@example.invalid",
        "Excluded Account",
    ] {
        assert!(!data.contains(field));
    }
    let mut m: Value = serde_json::from_str(MANIFEST).unwrap();
    m["emailAddress"] = "another@example.invalid".into();
    m["accountName"] = "Different".into();
    fs::write(&manifest, m.to_string()).unwrap();
    assert_eq!(first.stamp, snapshot(&path, &ctx).unwrap().stamp);
    m["title"] = "New title".into();
    fs::write(&manifest, m.to_string()).unwrap();
    assert_ne!(first.stamp, snapshot(&path, &ctx).unwrap().stamp);
}

#[test]
fn only_the_owned_transcript_is_selected_even_on_manifest_only_ticks() {
    let home = tempfile::tempdir().unwrap();
    let (roots, manifest, path) = stage(home.path());
    let conn = Connection::open_in_memory().unwrap();
    let user = manifest.parent().unwrap();
    fs::write(user.join("local_demo/audit.jsonl"), CHAT).unwrap();
    fs::write(path.with_file_name("unrelated.jsonl"), CHAT).unwrap();
    fs::write(user.join("local_bad.json"), "{").unwrap();
    fs::create_dir_all(user.join("skills-plugin")).unwrap();
    fs::write(user.join("skills-plugin/local_demo.json"), MANIFEST).unwrap();
    let env = DiscoveryEnv::with_provider_roots(&conn, roots.clone());
    let all = Provider.enumerate(&env, None).unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].locator, path.to_string_lossy());
    let scope = crate::ingest::path_scope::PathScope::from_paths([manifest.clone()]);
    let env = env.with_path_scope(scope);
    fs::write(&manifest, MANIFEST.replace("Synthetic plan", "Renamed")).unwrap();
    let changed = Provider.enumerate(&env, None).unwrap();
    assert_eq!(changed.len(), 1);
    assert_ne!(all[0].stamp, changed[0].stamp);
    fs::write(&manifest, MANIFEST.replace("cli-demo", "../audit")).unwrap();
    assert!(Provider.enumerate(&env, None).unwrap().is_empty());
    assert!(snapshot(&path, &AcquisitionContext::new(ID, &roots)).is_err());
}

#[test]
fn partial_tail_preserves_messages_and_mismatched_records_are_excluded() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let ctx = AcquisitionContext::new(ID, &roots);
    let other = CHAT.replace("cli-demo", "foreign");
    fs::write(&path, format!("{other}{CHAT}{{")).unwrap();
    let session = snapshot(&path, &ctx).unwrap();
    assert_eq!(session.records, 2);
    assert_eq!(session.payload["partial"], true);
    fs::write(&path, other).unwrap();
    assert!(snapshot(&path, &ctx).is_err());
}
