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
    let candidates = normalize::recorded(&conn, &path).unwrap();
    assert_eq!(candidates, vec![sid()]);
    let scanned = storage::scan(&context, &path, |_, _| Ok(())).unwrap();
    assert!(scanned.live.is_empty());
    assert!(scanned.dead.contains(&sid()));
    normalize::retire_absent(&conn, &path, &candidates, &scanned).unwrap();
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

#[test]
fn custom_types_cannot_collide_with_envelope_types() {
    for (kind, native, expected) in [
        ("custom", "aside.session", "aside.session"),
        ("custom", "message", "aside.custom"),
        ("custom", "session", "aside.custom"),
        ("custom", "bad type", "aside.custom"),
        ("turnEnd", "", "aside.turnEnd"),
        ("bad kind", "", "aside.event"),
    ] {
        let body = serde_json::json!({"kind": kind, "type": native});
        assert_eq!(
            storage::marker_type(kind, &body),
            expected,
            "{kind}/{native}"
        );
    }
}

#[test]
fn reasoning_is_reported_without_changing_totals() {
    let base = serde_json::json!({"input": 10, "output": 4, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 14, "cost": {"total": 0.5}});
    for (reasoning, expected) in [(Some(5), Some(5)), (Some(0), Some(0)), (None, None)] {
        let mut v = base.clone();
        if let Some(r) = reasoning {
            v["reasoning"] = r.into();
        }
        let usage = usage(&v).unwrap().unwrap();
        assert_eq!(usage.reasoning_tokens, expected);
        assert_eq!(usage.coverage.has_reasoning_tokens, expected.is_some());
        assert_eq!(usage.output_tokens, 4);
        assert_eq!(usage.provider_total_tokens, Some(14));
    }
}

#[test]
fn one_unreadable_account_does_not_hide_the_others() {
    let home = tempfile::tempdir().unwrap();
    stage(home.path());
    let bad = home.path().join(".aside/u/1/bayside.sqlite");
    std::fs::create_dir_all(bad.parent().unwrap()).unwrap();
    Connection::open(&bad)
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (x)")
        .unwrap();
    let found = storage::enumerate(&enabled(home.path()), None).unwrap();
    assert_eq!(
        found
            .iter()
            .map(|c| c.session_id.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![sid()]
    );
}

#[test]
fn complete_snapshot_clears_a_removed_cwd() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    let roots = enabled(home.path());
    let context = AcquisitionContext::new(ID, &roots);
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let write = |conn: &Connection| {
        let captured = storage::capture(&context, &path, &sid()).unwrap();
        normalize::write(conn, &captured.payload, &path).unwrap();
    };
    let cwd = |conn: &Connection| -> Option<String> {
        conn.query_row("SELECT cwd FROM sessions WHERE source=?1", [ID], |r| {
            r.get(0)
        })
        .unwrap()
    };
    write(&conn);
    assert_eq!(cwd(&conn).as_deref(), Some("/synthetic/aside/task"));
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO bayside_events VALUES ('SynthAsideTask01',11,1,1797000009000,'custom','{\"kind\":\"custom\",\"type\":\"aside.session\",\"data\":{\"id\":\"SynthAsideTask01\",\"title\":\"Renamed\"}}')",
            [],
        )
        .unwrap();
    write(&conn);
    assert_eq!(cwd(&conn), None);
    let key: (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT project_key,project_key_method FROM sessions WHERE source=?1",
            [ID],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(key, (None, None));
    let stale: i64 = conn
        .query_row(
            "SELECT count(*) FROM session_events WHERE source=?1 AND project_key='/synthetic/aside/task'",
            [ID],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stale, 0);
}

#[test]
fn retirement_spares_unknown_late_admissions_but_not_late_tombstones() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    let roots = enabled(home.path());
    let context = AcquisitionContext::new(ID, &roots);
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let events = |conn: &Connection| -> i64 {
        conn.query_row(
            "SELECT count(*) FROM session_events WHERE source=?1 AND location='local'",
            [ID],
            |r| r.get(0),
        )
        .unwrap()
    };
    // The sweep reads its candidates and snapshot before the task exists
    // there; another caller then admits it. It must survive.
    let before = normalize::recorded(&conn, &path).unwrap();
    let unknown = storage::Scanned {
        live: vec![],
        dead: vec![],
    };
    let captured = storage::capture(&context, &path, &sid()).unwrap();
    normalize::write(&conn, &captured.payload, &path).unwrap();
    normalize::retire_absent(&conn, &path, &before, &unknown).unwrap();
    assert!(events(&conn) > 0);
    // A discovery that read the task before its delete publishes late; the
    // sweep's snapshot holds the tombstone, so the task is still retired.
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO bayside_events VALUES ('SynthAsideTask01',11,2,1797000009000,'delete','{\"kind\":\"delete\"}')",
            [],
        )
        .unwrap();
    let scanned = storage::scan(&context, &path, |_, _| Ok(())).unwrap();
    normalize::retire_absent(&conn, &path, &before, &scanned).unwrap();
    assert_eq!(events(&conn), 0);
}

#[test]
fn equal_time_events_keep_native_sequence_order() {
    let home = tempfile::tempdir().unwrap();
    let path = stage(home.path());
    // Lexical order of e10/e9 differs from native order 9, 10.
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "UPDATE bayside_events SET at=1797000003000 WHERE session='SynthAsideTask01' AND seq IN (6,7);
         UPDATE bayside_events SET body=json_set(body,'$.message.timestamp',1797000003000) WHERE session='SynthAsideTask01' AND seq IN (6,7);
         UPDATE bayside_events SET seq=seq+100 WHERE session='SynthAsideTask01' AND seq>=7;
         UPDATE bayside_events SET seq=10 WHERE session='SynthAsideTask01' AND seq=107;
         UPDATE bayside_events SET seq=9 WHERE session='SynthAsideTask01' AND seq=6;",
    )
    .unwrap();
    let roots = enabled(home.path());
    let captured = storage::capture(&AcquisitionContext::new(ID, &roots), &path, &sid()).unwrap();
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    normalize::write(&conn, &captured.payload, &path).unwrap();
    let order: Vec<(String, Option<i64>)> = conn
        .prepare("SELECT message_id,source_order FROM session_events WHERE source=?1 AND ts_ms=1797000003000 ORDER BY source_order")
        .unwrap()
        .query_map([ID], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        order.iter().map(|(m, _)| m.as_str()).collect::<Vec<_>>(),
        vec!["e9", "e10"]
    );
    assert!(order.iter().all(|(_, o)| o.is_some()));
}

/// Reaching a custom Aside home through `ASIDE_HOME` must not change task IDs
/// from reaching the same database through an explicit provider root.
#[test]
fn aside_home_and_an_explicit_root_give_one_namespace() {
    let isolated = tempfile::tempdir().unwrap();
    let home = isolated.path().join("home");
    let custom = isolated.path().join("custom-aside");
    let path = custom.join("u/0/bayside.sqlite");
    let base = serde_json::to_value(disabled(&home)).unwrap();
    let explicit = {
        let mut wire = base.clone();
        wire["provider_roots"][ID] = serde_json::json!([custom.join("u")]);
        serde_json::from_value::<ProviderRoots>(wire).unwrap()
    };
    let from_env = {
        let resolved = roots::resolve_with(&home, true, |key| match key {
            roots::HOME_OVERRIDE => Some(custom.clone().into()),
            roots::OPT_IN => Some("1".into()),
            _ => None,
        });
        let mut wire = base;
        wire["provider_roots"][ID] = serde_json::json!(resolved.paths);
        wire["provider_default_roots"][ID] = serde_json::json!(resolved.default_root);
        serde_json::from_value::<ProviderRoots>(wire).unwrap()
    };
    let explicit = storage::namespace(&explicit, &path).unwrap();
    assert_eq!(storage::namespace(&from_env, &path).unwrap(), explicit);
    assert!(explicit.starts_with("root:"), "{explicit}");
}
