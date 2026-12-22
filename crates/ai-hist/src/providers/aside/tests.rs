use super::*;
const FIXTURE: &str = include_str!("../../../tests/fixtures/aside/bayside-v1.sql");

fn disabled(home: &Path) -> ProviderRoots {
    ProviderRoots::from_home(home.into(), home.join("opencode.db"))
}

/// Explicit provider roots: the embedder opt-in, with no environment read.
fn enabled(home: &Path) -> ProviderRoots {
    let mut wire = serde_json::to_value(disabled(home)).unwrap();
    wire["provider_roots"][ID] = serde_json::json!([home.join(".aside/u")]);
    serde_json::from_value(wire).unwrap()
}

fn stage(home: &Path) -> PathBuf {
    let path = home.join(".aside/u/0/bayside.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL").unwrap();
    conn.execute_batch(FIXTURE).unwrap();
    // Secrets beside the store must never be read or watched.
    for secret in ["settings.json", "credentials.json"] {
        std::fs::write(home.join(".aside/u/0").join(secret), "SENTINEL").unwrap();
    }
    path
}

fn sid() -> String {
    storage::identity("default:0", "SynthAsideTask01")
}

#[test]
fn default_off_and_explicit_opt_in() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    let conn = Connection::open_in_memory().unwrap();
    for (roots, on) in [(disabled(home.path()), false), (enabled(home.path()), true)] {
        let env = DiscoveryEnv::with_provider_roots(&conn, roots.clone());
        assert_eq!(
            Provider.enumerate(&env, None).unwrap().len(),
            usize::from(on)
        );
        assert_eq!(
            storage::capture(&AcquisitionContext::new(ID, &roots), &path, &sid()).is_ok(),
            on
        );
        assert_eq!(!(ADAPTER.unwrap().watch_roots)(&roots).is_empty(), on);
    }
}

#[test]
fn discovery_skips_tombstones_and_message_less_streams() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path());
    let roots = enabled(home.path());
    let conn = Connection::open_in_memory().unwrap();
    let env = DiscoveryEnv::with_provider_roots(&conn, roots);
    let found = Provider.enumerate(&env, None).unwrap();
    assert_eq!(
        found
            .iter()
            .map(|c| c.session_id.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![sid()]
    );
    let shallow = Provider
        .read_shallow(&env.scan(), None, &found[0])
        .unwrap()
        .unwrap();
    assert_eq!(
        shallow.title.as_deref(),
        Some("Synthetic Aside pricing check")
    );
    assert_eq!(shallow.cwd.as_deref(), Some("/synthetic/aside/task"));
    assert_eq!(
        shallow.first_prompt.as_deref(),
        Some("Find the synthetic Aside needle")
    );
    assert_eq!(shallow.first_activity_ms, Some(1797000000000));
    assert_eq!(shallow.last_activity_ms, Some(1797000004030));
}

#[test]
fn capture_projects_messages_tools_usage_and_markers() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    let roots = enabled(home.path());
    let captured = storage::capture(&AcquisitionContext::new(ID, &roots), &path, &sid()).unwrap();
    assert!(!captured.payload.to_string().contains("SENTINEL"));
    assert_eq!(captured.records, 10);
    assert!(captured.read_paths.iter().all(|p| p
        .file_name()
        .unwrap()
        .to_string_lossy()
        .starts_with("bayside.sqlite")));
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    normalize::write(&conn, &captured.payload, &path).unwrap();
    let count = |sql: &str| -> i64 { conn.query_row(sql, [ID], |r| r.get(0)).unwrap() };
    assert_eq!(
        count("SELECT count(*) FROM tool_calls WHERE source=?1 AND tool_use_id='call_asideSynth001' AND name='repl' AND is_error=0"),
        1
    );
    assert_eq!(
        count("SELECT count(*) FROM history WHERE source=?1 AND prompt='Find the synthetic Aside needle'"),
        1
    );
    // The site-skill system message is a marker, never a prompt.
    assert_eq!(
        count("SELECT count(*) FROM history WHERE source=?1 AND prompt LIKE '%skill%'"),
        0
    );
    assert_eq!(
        count("SELECT count(*) FROM session_markers WHERE source=?1 AND kind IN ('aside.session','aside.message','aside.turnStart','aside.turnEnd','aside.profile')"),
        6
    );
    assert_eq!(
        count("SELECT count(*) FROM session_events WHERE source=?1 AND role='assistant' AND token_json IS NOT NULL"),
        3
    );
    let (title, first_prompt): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT title,first_prompt FROM sessions WHERE source=?1",
            [ID],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(title.as_deref(), Some("Synthetic Aside pricing check"));
    assert_eq!(
        first_prompt.as_deref(),
        Some("Find the synthetic Aside needle")
    );
}

#[test]
fn deleted_session_is_not_captured_and_is_retired() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    let roots = enabled(home.path());
    let context = AcquisitionContext::new(ID, &roots);
    let gone = storage::identity("default:0", "SynthAsideGone01");
    assert!(storage::capture(&context, &path, &gone)
        .unwrap_err()
        .to_string()
        .contains("SESSION_SOURCE_MISMATCH"));
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let captured = storage::capture(&context, &path, &sid()).unwrap();
    normalize::write(&conn, &captured.payload, &path).unwrap();
    // Delete the live task natively, then retire against the new snapshot.
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO bayside_events VALUES ('SynthAsideTask01',11,2,1797000009000,'delete','{\"kind\":\"delete\"}')",
            [],
        )
        .unwrap();
    let live = storage::scan(&context, &path, |_, _| Ok(())).unwrap();
    assert!(live.is_empty());
    normalize::retire_absent(&conn, &path, &live).unwrap();
    let events: i64 = conn
        .query_row(
            "SELECT count(*) FROM session_events WHERE source=?1 AND location='local'",
            [ID],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(events, 0);
}

#[test]
fn unsupported_schema_is_a_diagnostic_not_an_empty_import() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(".aside/u/0/bayside.sqlite");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (x)")
        .unwrap();
    let roots = enabled(home.path());
    let error = storage::enumerate(&roots, None).unwrap_err();
    assert!(format!("{error:#}").contains("ASIDE_UNSUPPORTED_SCHEMA"));
}

#[test]
fn locator_outside_an_account_database_is_rejected() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path());
    let roots = enabled(home.path());
    let context = AcquisitionContext::new(ID, &roots);
    let stray = home.path().join(".aside/u/0/state.db");
    Connection::open(&stray)
        .unwrap()
        .execute_batch(FIXTURE)
        .unwrap();
    assert!(storage::capture(&context, &stray, &sid()).is_err());
    let named = home.path().join(".aside/u/profile/bayside.sqlite");
    std::fs::create_dir_all(named.parent().unwrap()).unwrap();
    Connection::open(&named)
        .unwrap()
        .execute_batch(FIXTURE)
        .unwrap();
    assert_eq!(storage::databases(&roots).unwrap().len(), 1);
}
