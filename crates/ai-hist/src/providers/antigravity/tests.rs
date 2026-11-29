use super::*;

#[test]
fn roots_are_frozen_and_use_native_conversation_ids() {
    let home = Path::new("/fixture-home");
    let resolved = roots::resolve(home, false);
    assert_eq!(resolved.paths.len(), 3);
    let mut roots = ProviderRoots::from_home(home.into(), home.join("opencode.db"));
    roots
        .provider_roots
        .insert(ID.into(), resolved.paths.clone());
    for root in &resolved.paths {
        let sid = roots::identity(
            &roots,
            &root.join("native-id/.system_generated/logs/transcript_full.jsonl"),
        )
        .unwrap();
        assert_eq!(sid, "native-id");
    }
    let legacy_ids = resolved
        .paths
        .iter()
        .map(|root| roots::legacy_root_identity(&roots, root, "native-id").unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(legacy_ids.len(), 3);
    let restored: ProviderRoots =
        serde_json::from_value(serde_json::to_value(&roots).unwrap()).unwrap();
    assert_eq!(restored.for_provider(ID), roots.for_provider(ID));
}
#[test]
fn incomplete_and_malformed_records_are_distinct() {
    assert!(format::parse(b"{\"step_index\":", false).unwrap().1);
    assert!(format::parse(b"{broken}", false).is_err());
    assert!(format::parse(b"{\"step_index\":\n", false).is_err());
}

#[test]
fn native_transcript_projection_matches_independent_sdk_reader_all_cases() {
    let oracle: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/antigravity/official-reader.json"
    ))
    .unwrap();
    for case in ["ordinary", "tool", "resumed", "literal-tags", "long"] {
        let home = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/antigravity")
            .join(case);
        let roots = ProviderRoots::from_home(home.clone(), home.join("opencode.db"));
        let brain = home.join(".gemini/antigravity/brain");
        let path = std::fs::read_dir(brain)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path()
            .join(".system_generated/logs/transcript_full.jsonl");
        let captured = storage::capture(&path, &AcquisitionContext::new(ID, &roots)).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let store = crate::SessionStore::open(
            crate::StoreOptions::default()
                .db_path(temp.path().join("db"))
                .roots(roots),
        )
        .unwrap();
        let conn = crate::open_db(store.db_path()).unwrap();
        normalize::write(&conn, &captured.payload).unwrap();
        let evidence = store
            .session(
                &crate::SessionRef::id(
                    crate::Source::Antigravity,
                    captured.payload["sid"].as_str().unwrap(),
                ),
                crate::SessionQuery::default(),
            )
            .unwrap()
            .unwrap();
        let actual = evidence
            .messages
            .iter()
            .flat_map(|m| {
                m.blocks.iter().filter_map(move |b| {
                    b.text.as_ref().map(|t| {
                        (
                            if m.role == crate::Role::User {
                                "user".to_owned()
                            } else {
                                "assistant".to_owned()
                            },
                            t.clone(),
                        )
                    })
                })
            })
            .collect::<Vec<_>>();
        let expected = oracle[case]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| {
                if r["type"] != "TEXT_RESPONSE" {
                    return None;
                }
                let text = r["content"].as_str().filter(|s| !s.is_empty())?;
                let role = match r["source"].as_str()? {
                    "USER" => "user",
                    "MODEL" => "assistant",
                    _ => return None,
                };
                Some((role.to_owned(), text.to_owned()))
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual, expected,
            "{case}: native SDK restart-reader text projection"
        );
        assert!(evidence.tool_calls.is_empty());
        assert!(evidence
            .markers
            .iter()
            .any(|m| m.raw_payload().is_some_and(|p| p.contains("USER_REQUEST"))));
    }
}

#[test]
fn exact_source_stamp_changes_for_whitespace_and_nonterminal_steps_defer_retirement() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let path = home
        .path()
        .join(".gemini/antigravity/brain/native/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let original=include_bytes!("../../../tests/fixtures/antigravity/ordinary/.gemini/antigravity/brain/00000000000000000000000000000001/.system_generated/logs/transcript_full.jsonl");
    std::fs::write(&path, original).unwrap();
    let context = AcquisitionContext::new(ID, &roots);
    let first = storage::capture(&path, &context).unwrap();
    let mut changed = original.to_vec();
    changed.push(b' ');
    std::fs::write(&path, changed).unwrap();
    let second = storage::capture(&path, &context).unwrap();
    assert_ne!(first.stamp, second.stamp);
    assert_eq!(first.payload["rows"], second.payload["rows"]);
    std::fs::write(
        &path,
        String::from_utf8_lossy(original).replace("\"status\":\"DONE\"", "\"status\":\"ACTIVE\""),
    )
    .unwrap();
    assert_eq!(
        storage::capture(&path, &context).unwrap().payload["partial"],
        true
    );
}

#[test]
fn source_stamp_is_home_independent_but_tracks_projection_and_identity() {
    let original=include_bytes!("../../../tests/fixtures/antigravity/ordinary/.gemini/antigravity/brain/00000000000000000000000000000001/.system_generated/logs/transcript_full.jsonl");
    let capture = |home: &Path, variant: &str, name: &str| {
        let roots = ProviderRoots::from_home(home.into(), home.join("opencode.db"));
        let path = home
            .join(".gemini")
            .join(variant)
            .join("brain/native/.system_generated/logs")
            .join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, original).unwrap();
        storage::capture(&path, &AcquisitionContext::new(ID, &roots)).unwrap()
    };
    let first_home = tempfile::tempdir().unwrap();
    let second_home = tempfile::tempdir().unwrap();
    let first = capture(first_home.path(), "antigravity", "transcript_full.jsonl");
    let relocated = capture(second_home.path(), "antigravity", "transcript_full.jsonl");
    assert_ne!(first.payload["path"], relocated.payload["path"]);
    assert_eq!(first.payload["sid"], relocated.payload["sid"]);
    assert_eq!(
        first.stamp, relocated.stamp,
        "temporary HOME relocation is not an evidence revision"
    );
    std::fs::remove_file(first.payload["path"].as_str().unwrap()).unwrap();
    let compact = capture(first_home.path(), "antigravity", "transcript.jsonl");
    assert_eq!(first.payload["bytesSha256"], compact.payload["bytesSha256"]);
    assert_ne!(
        first.stamp, compact.stamp,
        "projection handoff must trigger hydration even for equal bytes"
    );
    let other = capture(
        second_home.path(),
        "antigravity-cli",
        "transcript_full.jsonl",
    );
    assert_ne!(first.stamp, other.stamp, "root namespaces remain separate");
}

#[test]
fn user_request_unwraps_with_trailing_settings_change_block() {
    let row = serde_json::json!({
        "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
        "content": "<USER_REQUEST>\nPlease review the repo.\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-19T21:00:34-08:00.\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection`.\n</USER_SETTINGS_CHANGE>"
    });
    assert_eq!(format::text(&row), Some("Please review the repo."));
    let unknown = serde_json::json!({
        "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
        "content": "<USER_REQUEST>\nhi\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-19T21:00:34-08:00.\n</ADDITIONAL_METADATA>\ntrailing prose"
    });
    assert!(format::text(&unknown)
        .unwrap()
        .starts_with("<USER_REQUEST>"));
}

#[test]
fn user_request_unwraps_with_multiline_additional_metadata() {
    let mentions = serde_json::json!({
        "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
        "content": "<USER_REQUEST>\nFix PR merge conflicts @[relayhistory#580]\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-20T06:37:44-08:00.\n\nThe user has mentioned some items in the form @[ITEM].\n@[relayhistory#580] is a [Link]:\nURL: https://github.com/AgentWorkforce/relayhistory/pull/580\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection`.\n</USER_SETTINGS_CHANGE>"
    });
    assert_eq!(
        format::text(&mentions),
        Some("Fix PR merge conflicts @[relayhistory#580]")
    );
    let uploads = serde_json::json!({
        "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
        "content": "<USER_REQUEST>\nCheck these screenshots\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-26T09:42:49-08:00.\n\nThe user has uploaded 2 image(s):\n- /tmp/a.png\n</ADDITIONAL_METADATA>"
    });
    assert_eq!(format::text(&uploads), Some("Check these screenshots"));
    let bad_timestamp = serde_json::json!({
        "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
        "content": "<USER_REQUEST>\nhi\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nNot a timestamp.\nMore lines.\n</ADDITIONAL_METADATA>"
    });
    assert!(format::text(&bad_timestamp)
        .unwrap()
        .starts_with("<USER_REQUEST>"));
}

#[test]
fn titles_are_read_from_conversation_summaries_db_and_track_updates() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    let logs = variant.join("brain/conv-1/.system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript_full.jsonl");
    let body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-20T06:37:44-08:00","content":"<USER_REQUEST>\nFix PR\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-20T06:37:44-08:00.\n\nExtra context\n</ADDITIONAL_METADATA>"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-20T06:37:50-08:00","content":"Done."}),
    );
    std::fs::write(&transcript, body).unwrap();
    let summary_db = variant.join("conversation_summaries.db");
    let summary_conn = Connection::open(&summary_db).unwrap();
    summary_conn
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '');
             INSERT INTO conversation_summaries (conversation_id, title) VALUES ('conv-1', '  Fix PR Merge Conflicts  '), ('blank-conv', '   ');",
        )
        .unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    let provider = Provider::default();
    let env = crate::discover::DiscoveryEnv::with_provider_roots(&conn, roots.clone());
    let candidates =
        <Provider as ShallowSessionProvider>::enumerate(&provider, &env, None).unwrap();
    assert_eq!(candidates.len(), 1);
    let scan = env.scan();
    let shallow = <Provider as ShallowSessionProvider>::read_shallow(
        &provider,
        &scan,
        Some(&conn),
        &candidates[0],
    )
    .unwrap()
    .unwrap();
    assert_eq!(shallow.title.as_deref(), Some("Fix PR Merge Conflicts"));
    assert_eq!(shallow.first_prompt.as_deref(), Some("Fix PR"));

    // Full capture + normalization persists the title and stamps it.
    let context = AcquisitionContext::new(ID, &roots);
    let first = storage::capture(&transcript, &context).unwrap();
    assert_eq!(
        first.payload["title"].as_str(),
        Some("Fix PR Merge Conflicts")
    );
    assert!(first.read_paths.iter().any(|p| p == &summary_db));
    normalize::write(&conn, &first.payload).unwrap();
    let stored_title: Option<String> = conn
        .query_row(
            "SELECT title FROM sessions WHERE source='antigravity' AND session_id=?1",
            [first.payload["sid"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored_title.as_deref(), Some("Fix PR Merge Conflicts"));

    // Updating only conversation_summaries.db changes capture stamp, candidate stamp,
    // fingerprint inputs, and scoped enumeration.
    summary_conn
        .execute(
            "UPDATE conversation_summaries SET title = 'Renamed Title' WHERE conversation_id = 'conv-1'",
            [],
        )
        .unwrap();
    let second = storage::capture(&transcript, &context).unwrap();
    assert_ne!(first.stamp, second.stamp);
    assert_eq!(second.payload["title"].as_str(), Some("Renamed Title"));
    let scoped_env = crate::discover::DiscoveryEnv::with_provider_roots(&conn, roots.clone())
        .with_path_scope(crate::path_scope::PathScope::from_paths([
            summary_db.clone()
        ]));
    let scoped_candidates =
        <Provider as ShallowSessionProvider>::enumerate(&provider, &scoped_env, None).unwrap();
    assert_eq!(scoped_candidates.len(), 1);
    assert_ne!(candidates[0].stamp, scoped_candidates[0].stamp);
    let fp = <Provider as ShallowSessionProvider>::fingerprint_inputs(&provider, &env).unwrap();
    assert!(fp
        .iter()
        .any(|c| c.locator.ends_with("conversation_summaries.db")));

    // Corrupt summary DB never breaks discovery or capture.
    drop(summary_conn);
    std::fs::write(&summary_db, b"not a sqlite db").unwrap();
    let degraded = storage::capture(&transcript, &context).unwrap();
    assert!(degraded.payload["title"].is_null());
}

#[test]
fn shallow_discovery_updates_full_session_title_on_rename_and_retains_when_db_missing() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    let logs = variant.join("brain/conv-1/.system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript_full.jsonl");
    let body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-20T06:37:44-08:00","content":"hello"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-20T06:37:50-08:00","content":"hi"}),
    );
    std::fs::write(&transcript, body).unwrap();
    let summary_db = variant.join("conversation_summaries.db");
    let summary_conn = Connection::open(&summary_db).unwrap();
    summary_conn
        .execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '');
             INSERT INTO conversation_summaries (conversation_id, title) VALUES ('conv-1', 'Draft');",
        )
        .unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots),
    )
    .unwrap();
    store
        .sync(crate::SyncOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();

    summary_conn
        .execute(
            "UPDATE conversation_summaries SET title = 'Final' WHERE conversation_id = 'conv-1'",
            [],
        )
        .unwrap();
    for pass in 0..2 {
        let report = store
            .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
            .unwrap();
        assert!(report.diagnostics.is_empty());
        if pass == 0 {
            assert_eq!(report.discovered, 1);
        } else {
            assert_eq!(report.skipped_unchanged, 1);
        }
        let sessions: Vec<_> = store
            .sessions(crate::CatalogQuery {
                sources: Some(vec![crate::Source::Antigravity]),
                ..Default::default()
            })
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0].title.as_deref(),
            Some("Final"),
            "pass {pass} must return the renamed title on a full row"
        );
    }

    drop(summary_conn);
    std::fs::remove_file(&summary_db).unwrap();
    store
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let after_removal: Vec<_> = store
        .sessions(crate::CatalogQuery {
            sources: Some(vec![crate::Source::Antigravity]),
            ..Default::default()
        })
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(after_removal[0].title.as_deref(), Some("Final"));
}

#[test]
fn untitled_pre_upgrade_cached_shallow_prompt_is_refreshed_and_empty_uploads_skipped() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let logs = home
        .path()
        .join(".gemini/antigravity/brain/conv-untitled/.system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript_full.jsonl");
    let image_only = "<USER_REQUEST>\n\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-26T09:42:49-08:00.\n\nThe user has uploaded 1 image(s):\n- /tmp/a.png\n</ADDITIONAL_METADATA>";
    let real_prompt = "<USER_REQUEST>\nReal follow-up prompt\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-11-26T09:43:00-08:00.\n\nExtra context\n</ADDITIONAL_METADATA>";
    let body = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T09:42:49-08:00","content":image_only}),
        serde_json::json!({"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T09:43:00-08:00","content":real_prompt}),
        serde_json::json!({"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-26T09:43:10-08:00","content":"ok"}),
    );
    std::fs::write(&transcript, body).unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots),
    )
    .unwrap();
    store
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let initial: Vec<_> = store
        .sessions(crate::CatalogQuery {
            sources: Some(vec![crate::Source::Antigravity]),
            ..Default::default()
        })
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(
        initial[0].first_prompt.as_deref(),
        Some("Real follow-up prompt")
    );

    // Seed the pre-upgrade plain file stamp and leaked XML preview on an untitled session.
    let (plain_stamp, _) = crate::file_stamp_and_modified(&transcript).unwrap();
    let pre_upgrade_stamp = format!(
        "v{}:{plain_stamp}",
        crate::discover::SHALLOW_SCANNER_VERSION
    );
    let conn = crate::open_db(store.db_path()).unwrap();
    conn.execute(
        "UPDATE sessions SET first_prompt = ?1, source_stamp = ?2 WHERE source = 'antigravity'",
        rusqlite::params![image_only, &pre_upgrade_stamp],
    )
    .unwrap();
    conn.execute(
        "UPDATE session_observations SET source_stamp = ?1, first_prompt = ?2 WHERE source = 'antigravity'",
        rusqlite::params![&pre_upgrade_stamp, image_only],
    )
    .unwrap();

    let refresh_report = store
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    assert_eq!(refresh_report.discovered, 1);
    let refreshed: Vec<_> = store
        .sessions(crate::CatalogQuery {
            sources: Some(vec![crate::Source::Antigravity]),
            ..Default::default()
        })
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(refreshed.len(), 1);
    assert_eq!(
        refreshed[0].first_prompt.as_deref(),
        Some("Real follow-up prompt")
    );

    store
        .sync(crate::SyncOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let stored_prompt: Option<String> = conn
        .query_row(
            "SELECT first_prompt FROM sessions WHERE source = 'antigravity'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored_prompt.as_deref(), Some("Real follow-up prompt"));
}

#[test]
fn summary_db_only_reconciliation_updates_titles_without_replaying_transcripts() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    let write_conv = |id: &str, prompt: &str| {
        let logs = variant
            .join("brain")
            .join(id)
            .join(".system_generated/logs");
        std::fs::create_dir_all(&logs).unwrap();
        let path = logs.join("transcript_full.jsonl");
        let body = format!(
            "{}\n{}\n",
            serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-20T06:37:44-08:00","content":prompt}),
            serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-20T06:37:50-08:00","content":"ok"}),
        );
        std::fs::write(&path, body).unwrap();
        path
    };
    let _conv_a = write_conv("conv-a", "first");
    let conv_b = write_conv("conv-b", "second");
    let summary_db = variant.join("conversation_summaries.db");
    let summary_conn = Connection::open(&summary_db).unwrap();
    summary_conn
        .execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '');
             INSERT INTO conversation_summaries (conversation_id, title) VALUES ('conv-a', 'Alpha'), ('conv-b', 'Beta');",
        )
        .unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    store
        .sync(crate::SyncOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();

    // Fingerprint inputs stay stat-only: transcript stamps omit `:title:` while
    // `conversation_summaries.db` is fingerprinted by its own file stat.
    let conn = crate::open_db(store.db_path()).unwrap();
    let env = crate::discover::DiscoveryEnv::with_provider_roots(&conn, roots);
    let fp = <Provider as ShallowSessionProvider>::fingerprint_inputs(&Provider::default(), &env)
        .unwrap();
    assert!(fp
        .iter()
        .any(|c| c.locator.ends_with("conversation_summaries.db")));
    assert!(fp
        .iter()
        .filter(|c| c.locator.ends_with("transcript_full.jsonl"))
        .all(|c| !c.stamp.contains(":title:")));

    // Break conv-b's transcript so any unintended full replay would fail, then
    // rename conv-a and run a summary-DB-only scoped sync (as reconciliation
    // issues for a 1-path batch on `conversation_summaries.db`).
    std::fs::write(&conv_b, b"{not valid json}\n").unwrap();
    summary_conn
        .execute(
            "UPDATE conversation_summaries SET title = 'Alpha Renamed' WHERE conversation_id = 'conv-a'",
            [],
        )
        .unwrap();

    let report = store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([summary_db]),
        )
        .unwrap();
    assert!(report.diagnostics.is_empty());
    assert_eq!(report.changed.len(), 1);
    let titles: std::collections::BTreeMap<String, Option<String>> = conn
        .prepare("SELECT session_id, title FROM sessions WHERE source = 'antigravity'")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        titles.get("conv-a").and_then(|t| t.as_deref()),
        Some("Alpha Renamed")
    );
    assert_eq!(
        titles.get("conv-b").and_then(|t| t.as_deref()),
        Some("Beta")
    );
}

#[test]
fn spawned_subagents_are_delegated_children_of_their_parent() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let brain = home.path().join(".gemini/antigravity/brain");
    let transcript = |conv: &str, first: &str| {
        let logs = brain.join(conv).join(".system_generated/logs");
        std::fs::create_dir_all(&logs).unwrap();
        let rows = [
            serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-20T05:00:34Z","content":first}),
            serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-20T05:00:40Z","content":"ok"}),
        ];
        let body = rows.iter().map(|r| format!("{r}\n")).collect::<String>();
        let path = logs.join("transcript.jsonl");
        std::fs::write(&path, body).unwrap();
        path
    };
    let parent = transcript("parent", "review it");
    let child = transcript("child", "subtask");
    let subagents = brain.join("parent/.system_generated/subagents");
    std::fs::create_dir_all(&subagents).unwrap();
    std::fs::write(
        subagents.join("child.json"),
        r#"{"conversationId":"child","subagentDescriptor":{"typeName":"research","role":"Reviewer"},"state":"SUBAGENT_STATE_ALIVE","spawnStepIndex":1}"#,
    )
    .unwrap();
    // Not evidence of a link: no usable id, or a path-shaped one.
    std::fs::write(subagents.join("bad.json"), r#"{"conversationId":"../x"}"#).unwrap();
    std::fs::write(subagents.join("broken.json"), "{").unwrap();

    let context = AcquisitionContext::new(ID, &roots);
    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    // Parent first: the child is not indexed yet.
    let p = storage::capture(&parent, &context).unwrap();
    normalize::write(&conn, &p.payload).unwrap();
    let c = storage::capture(&child, &context).unwrap();
    normalize::write(&conn, &c.payload).unwrap();
    let edges: Vec<(String, String, String, String, bool, i64)> = conn
        .prepare("SELECT parent_session_id, child_session_id, relationship, child_agent_name, child_has_events, spawned_at_ms FROM session_relationships WHERE source='antigravity'")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        edges,
        vec![(
            p.payload["sid"].as_str().unwrap().to_owned(),
            c.payload["sid"].as_str().unwrap().to_owned(),
            "delegated".to_owned(),
            "Reviewer".to_owned(),
            true,
            chrono::DateTime::parse_from_rfc3339("2026-11-20T05:00:40Z")
                .unwrap()
                .timestamp_millis(),
        )]
    );
    assert!(p.read_paths.iter().any(|p| p.ends_with("child.json")));
    // Session reads expose the edge, since the provider declares it.
    let evidence = store
        .session(
            &crate::SessionRef::id(
                crate::Source::Antigravity,
                p.payload["sid"].as_str().unwrap(),
            ),
            crate::SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(evidence.relationships.len(), 1);
    // A sync fingerprint sees the sidecars, not only the transcripts.
    let env = crate::discover::DiscoveryEnv::with_provider_roots(&conn, roots.clone());
    let inputs =
        <Provider as ShallowSessionProvider>::fingerprint_inputs(&Provider::default(), &env)
            .unwrap();
    assert!(inputs
        .iter()
        .any(|c| c.locator.ends_with("subagents/child.json")));
    let count = |conn: &Connection| -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM session_relationships WHERE source='antigravity'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    // A sidecar caught mid-rewrite is not an absence: the capture still
    // succeeds, and the link it evidenced stays.
    std::fs::write(subagents.join("child.json"), b"{\"conversationId\":").unwrap();
    let p = storage::capture(&parent, &context).unwrap();
    normalize::write(&conn, &p.payload).unwrap();
    assert_eq!(count(&conn), 1);
    // A recapture without the sidecar retires the edge it evidenced.
    std::fs::remove_file(subagents.join("child.json")).unwrap();
    let p = storage::capture(&parent, &context).unwrap();
    normalize::write(&conn, &p.payload).unwrap();
    let remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_relationships WHERE source='antigravity'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn lifecycle_is_read_from_the_summary_db_and_its_search_index() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    let conn = Connection::open_in_memory().unwrap();
    crate::init_db(&conn).unwrap();
    let context = AcquisitionContext::new(ID, &roots);
    let mut sids = Vec::new();
    for native in ["conv-lead", "conv-child", "conv-unindexed"] {
        let logs = variant.join(format!("brain/{native}/.system_generated/logs"));
        std::fs::create_dir_all(&logs).unwrap();
        let transcript = logs.join("transcript_full.jsonl");
        let step = serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-20T06:37:44-08:00","content":"<USER_REQUEST>\nTidy up\n</USER_REQUEST>"});
        std::fs::write(&transcript, format!("{step}\n")).unwrap();
        let captured = storage::capture(&transcript, &context).unwrap();
        normalize::write(&conn, &captured.payload).unwrap();
        sids.push(captured.payload["sid"].as_str().unwrap().to_string());
    }
    Connection::open(variant.join("conversation_summaries.db"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '',
                parent_conversation_id TEXT NOT NULL DEFAULT '', killed NUMERIC NOT NULL DEFAULT false);
             INSERT INTO conversation_summaries (conversation_id, parent_conversation_id) VALUES
                ('conv-lead', ''), ('conv-child', 'conv-lead'), ('conv-unindexed', '');
             CREATE VIRTUAL TABLE conversations_fts USING fts5(conversation_id UNINDEXED, chunk_index UNINDEXED, archived UNINDEXED, title);
             INSERT INTO conversations_fts (conversation_id, chunk_index, archived, title) VALUES
                ('conv-lead', 0, 0, 'lead'), ('conv-lead', 1, 0, 'lead'), ('conv-child', 0, 1, 'child');",
        )
        .unwrap();
    let mut updated = 0;
    for root in roots.for_provider(ID) {
        updated += summary::reconcile_lifecycle(&conn, root, &context)
            .unwrap()
            .expect("the summary store was read");
    }
    assert_eq!(updated, 2);
    let facts = |sid: &str| {
        crate::SessionLifecycle::from_column(
            conn.query_row(
                "SELECT lifecycle_json FROM sessions WHERE source='antigravity' AND session_id=?1",
                [sid],
                |r| r.get(0),
            )
            .unwrap(),
        )
    };
    let lead = facts(&sids[0]);
    assert_eq!((lead.archived, lead.parent_session_id), (Some(false), None));
    let child = facts(&sids[1]);
    assert_eq!(child.archived, Some(true));
    assert_eq!(child.parent_session_id.as_deref(), Some(sids[0].as_str()));
    // Not in the search index and no parent: nothing is known.
    assert!(facts(&sids[2]).is_empty());
}

#[test]
fn an_unreadable_summary_db_is_unread_lifecycle_not_an_empty_one() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    std::fs::create_dir_all(variant.join("brain")).unwrap();
    let conn = Connection::open_in_memory().unwrap();
    crate::init_db(&conn).unwrap();
    let context = AcquisitionContext::new(ID, &roots);
    let read = |conn: &Connection| -> Vec<Option<usize>> {
        roots
            .for_provider(ID)
            .iter()
            .map(|root| summary::reconcile_lifecycle(conn, root, &context).unwrap())
            .collect()
    };
    // No store: nothing to read, and nothing unread.
    assert!(read(&conn).iter().all(|read| *read == Some(0)));
    std::fs::write(variant.join("conversation_summaries.db"), b"not a database").unwrap();
    assert!(read(&conn).contains(&None));
}

#[test]
fn legacy_root_namespaced_sessions_are_retired_on_upgrade() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let brain = home.path().join(".gemini/antigravity/brain");
    let native_id = "7f657d11-b145-477f-a76b-28408ec8cbb1";
    let logs = brain.join(native_id).join(".system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript_full.jsonl");
    let body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"hello"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T15:00:05Z","content":"world"}),
    );
    std::fs::write(&transcript, body).unwrap();

    let legacy_sid = roots::legacy_root_identity(&roots, &brain, native_id).unwrap();
    assert!(legacy_sid.starts_with("root:"));

    // Seed a pre-v5 store holding the legacy root:<sha256>:<uuid> row (even
    // pointing at the sibling compact transcript path) and verify both shallow
    // discovery and full sync retire it cleanly with zero duplicate rows.
    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    let compact_path = logs.join("transcript.jsonl");
    crate::ingest::upsert_session_rebuilt(
        &conn,
        &crate::ingest::SessionCatalogRow {
            source: ID,
            session_id: &legacy_sid,
            cwd: None,
            git_branch: None,
            first_ts: 1_795_878_000_000,
            last_ts: 1_795_878_005_000,
            last_assistant_text: Some("world"),
            raw_path: Some(&compact_path.to_string_lossy()),
        },
    )
    .unwrap();
    store
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let sids_after_discover: Vec<String> = conn
        .prepare("SELECT session_id FROM sessions WHERE source='antigravity' ORDER BY session_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sids_after_discover, vec![native_id.to_owned()]);

    // Also verify full sync retires a pre-existing legacy row cleanly.
    crate::ingest::upsert_session_rebuilt(
        &conn,
        &crate::ingest::SessionCatalogRow {
            source: ID,
            session_id: &legacy_sid,
            cwd: None,
            git_branch: None,
            first_ts: 1_795_878_000_000,
            last_ts: 1_795_878_005_000,
            last_assistant_text: Some("world"),
            raw_path: Some(&compact_path.to_string_lossy()),
        },
    )
    .unwrap();
    store
        .sync(crate::SyncOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let sids_after_sync: Vec<String> = conn
        .prepare("SELECT session_id FROM sessions WHERE source='antigravity' ORDER BY session_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sids_after_sync, vec![native_id.to_owned()]);
}

#[test]
fn legacy_upgrade_preserves_full_evidence_metadata_and_handles_truncated_compact() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let brain = home.path().join(".gemini/antigravity/brain");
    let native_id = "conv-long-upgrade";
    let logs = brain.join(native_id).join(".system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let full_path = logs.join("transcript_full.jsonl");
    let compact_path = logs.join("transcript.jsonl");
    let full_text = "Complete long assistant explanation that cannot be recovered from compact.";
    let full_body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"Explain the migration"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T15:00:05Z","content":full_text}),
    );
    let compact_body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"Explain the migration"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T15:00:05Z","content":"Complete long...","is_truncated":true,"truncated_fields":["content"]}),
    );
    std::fs::write(&full_path, &full_body).unwrap();
    std::fs::write(&compact_path, &compact_body).unwrap();

    let legacy_sid = roots::legacy_root_identity(&roots, &brain, native_id).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    // Index full conversation, then rewrite its ID to the pre-v5 legacy ID and
    // attach user-owned metadata (tag, commit link, registered agent name).
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    for table in [
        "sessions",
        "session_events",
        "session_markers",
        "history",
        "session_presences",
        "session_observations",
    ] {
        conn.execute(
            &format!(
                "UPDATE {table} SET session_id=?2 WHERE source='antigravity' AND session_id=?1"
            ),
            [native_id, legacy_sid.as_str()],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO tags (name, display_name, created_ms, updated_ms) VALUES ('important', 'Important', 1, 1)",
        [],
    )
    .unwrap();
    let tag_id: i64 = conn
        .query_row("SELECT id FROM tags WHERE name='important'", [], |r| {
            r.get(0)
        })
        .unwrap();
    conn.execute(
        "INSERT INTO session_tags (source, session_id, tag_id, created_ms) VALUES ('antigravity', ?1, ?2, 1)",
        rusqlite::params![legacy_sid, tag_id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_commit_links (source, session_id, repo, commit_sha, match_method, confidence, created_at_ms) \
         VALUES ('antigravity', ?1, 'org/repo', 'deadbeef', 'explicit', 1.0, 1)",
        [legacy_sid.as_str()],
    )
    .unwrap();
    store
        .set_registered_agent_name(crate::Source::Antigravity, &legacy_sid, Some("architect"))
        .unwrap();

    // Remove the full projection so only the truncated compact file survives.
    std::fs::remove_file(&full_path).unwrap();

    // Discovery must migrate in place without deleting retained full text or
    // downgrading discovery_state.
    store
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let sids: Vec<String> = conn
        .prepare("SELECT session_id FROM sessions WHERE source='antigravity'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sids, vec![native_id.to_owned()]);
    let (state, agent_name): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT discovery_state, agent_name FROM sessions WHERE source='antigravity' AND session_id=?1",
            [native_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state.as_deref(), Some("full"));
    assert_eq!(agent_name.as_deref(), Some("architect"));
    let evidence = store
        .session(
            &crate::SessionRef::id(crate::Source::Antigravity, native_id),
            crate::SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(evidence.messages.len(), 2);
    assert_eq!(
        evidence.messages[1].blocks[0].text.as_deref(),
        Some(full_text)
    );

    // User metadata migrated cleanly with no orphans under the legacy ID.
    let migrated_tags: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_tags WHERE source='antigravity' AND session_id=?1",
            [native_id],
            |r| r.get(0),
        )
        .unwrap();
    let migrated_commits: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_commit_links WHERE source='antigravity' AND session_id=?1",
            [native_id],
            |r| r.get(0),
        )
        .unwrap();
    let migrated_agent: String = conn
        .query_row(
            "SELECT name FROM registered_agent_names WHERE source='antigravity' AND session_id=?1",
            [native_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(migrated_tags, 1);
    assert_eq!(migrated_commits, 1);
    assert_eq!(migrated_agent, "architect");

    // Subsequent forced sync against the truncated compact transcript must
    // still retain the full message.
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();
    let after_sync = store
        .session(
            &crate::SessionRef::id(crate::Source::Antigravity, native_id),
            crate::SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        after_sync.messages[1].blocks[0].text.as_deref(),
        Some(full_text)
    );
}

#[test]
fn legacy_upgrade_migrates_active_running_session_without_duplicates() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let brain = home.path().join(".gemini/antigravity/brain");
    let native_id = "conv-running";
    let logs = brain.join(native_id).join(".system_generated/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript_full.jsonl");
    let body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"Start work"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"RUNNING","created_at":"2026-11-28T15:00:05Z","content":"Thinking..."}),
    );
    std::fs::write(&transcript, body).unwrap();
    let legacy_sid = roots::legacy_root_identity(&roots, &brain, native_id).unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots),
    )
    .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    crate::ingest::upsert_session_rebuilt(
        &conn,
        &crate::ingest::SessionCatalogRow {
            source: ID,
            session_id: &legacy_sid,
            cwd: None,
            git_branch: None,
            first_ts: 1_795_878_000_000,
            last_ts: 1_795_878_005_000,
            last_assistant_text: None,
            raw_path: Some(&transcript.to_string_lossy()),
        },
    )
    .unwrap();

    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();
    let sids: Vec<String> = conn
        .prepare("SELECT session_id FROM sessions WHERE source='antigravity' ORDER BY session_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sids, vec![native_id.to_owned()]);
}

#[test]
fn legacy_upgrade_preserves_unreadable_subagent_relationship_edge() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let brain = home.path().join(".gemini/antigravity/brain");
    let parent_logs = brain.join("parent-1/.system_generated/logs");
    let child_logs = brain.join("child-1/.system_generated/logs");
    let subagents = brain.join("parent-1/.system_generated/subagents");
    std::fs::create_dir_all(&parent_logs).unwrap();
    std::fs::create_dir_all(&child_logs).unwrap();
    std::fs::create_dir_all(&subagents).unwrap();
    let step = serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"run"}).to_string() + "\n";
    let parent_path = parent_logs.join("transcript_full.jsonl");
    let child_path = child_logs.join("transcript_full.jsonl");
    std::fs::write(&parent_path, &step).unwrap();
    std::fs::write(&child_path, &step).unwrap();
    let sidecar = subagents.join("child-1.json");
    // Unreadable mid-rewrite JSON sidecar.
    std::fs::write(&sidecar, "{truncated").unwrap();

    let legacy_parent = roots::legacy_root_identity(&roots, &brain, "parent-1").unwrap();
    let legacy_child = roots::legacy_root_identity(&roots, &brain, "child-1").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots),
    )
    .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    for (sid, path) in [(&legacy_parent, &parent_path), (&legacy_child, &child_path)] {
        crate::ingest::upsert_session_rebuilt(
            &conn,
            &crate::ingest::SessionCatalogRow {
                source: ID,
                session_id: sid,
                cwd: None,
                git_branch: None,
                first_ts: 1_795_878_000_000,
                last_ts: 1_795_878_000_000,
                last_assistant_text: None,
                raw_path: Some(&path.to_string_lossy()),
            },
        )
        .unwrap();
    }
    crate::relationship_capture::record_relationship(
        &conn,
        &crate::relationship_capture::ObservedRelationship {
            source: ID,
            parent_session_id: &legacy_parent,
            child_session_id: Some(&legacy_child),
            child_agent_type: Some("research"),
            spawn_depth: Some(1),
            evidence_kind: "antigravity_subagent_file",
            evidence_locator: Some(&sidecar.to_string_lossy()),
            child_has_events: true,
            ..Default::default()
        },
    )
    .unwrap();

    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();
    let edges: Vec<(String, Option<String>, String)> = conn
        .prepare(
            "SELECT parent_session_id, child_session_id, relationship_uid \
             FROM session_relationships WHERE source='antigravity'",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        edges,
        vec![(
            "parent-1".to_owned(),
            Some("child-1".to_owned()),
            "child:child-1".to_owned(),
        )]
    );
}

#[test]
fn cross_root_full_projection_loss_still_blocks_collision_while_same_root_falls_back() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let app_logs = home
        .path()
        .join(".gemini/antigravity/brain/shared-id/.system_generated/logs");
    let ide_logs = home
        .path()
        .join(".gemini/antigravity-ide/brain/shared-id/.system_generated/logs");
    std::fs::create_dir_all(&app_logs).unwrap();
    let app_full = app_logs.join("transcript_full.jsonl");
    let app_compact = app_logs.join("transcript.jsonl");
    let app_body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"App prompt"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T15:00:05Z","content":"App full reply"}),
    );
    let app_compact_body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"App prompt"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T15:00:05Z","content":"App...","is_truncated":true,"truncated_fields":["content"]}),
    );
    std::fs::write(&app_full, &app_body).unwrap();
    std::fs::write(&app_compact, &app_compact_body).unwrap();

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();

    // App's full transcript disappears while its compact sibling survives.
    std::fs::remove_file(&app_full).unwrap();

    // IDE writes a distinct conversation reusing the same native ID.
    std::fs::create_dir_all(&ide_logs).unwrap();
    let ide_full = ide_logs.join("transcript_full.jsonl");
    let ide_body = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T16:00:00Z","content":"IDE prompt"}),
        serde_json::json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-28T16:00:05Z","content":"IDE reply"}),
    );
    std::fs::write(&ide_full, &ide_body).unwrap();

    // A scoped sync of IDE's colliding file must be rejected rather than
    // overwriting App's session.
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([ide_full.clone()])
                .force(true),
        )
        .unwrap();
    let session = store
        .session(
            &crate::SessionRef::id(crate::Source::Antigravity, "shared-id"),
            crate::SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        session.messages[1].blocks[0].text.as_deref(),
        Some("App full reply")
    );
    assert!(session
        .session
        .raw_path
        .as_deref()
        .unwrap()
        .to_string_lossy()
        .contains(".gemini/antigravity/brain/shared-id"));

    // Normal full-to-compact fallback in the SAME root still succeeds and
    // updates raw_path to the compact sibling while keeping the full reply.
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([app_compact.clone()])
                .force(true),
        )
        .unwrap();
    let after_fallback = store
        .session(
            &crate::SessionRef::id(crate::Source::Antigravity, "shared-id"),
            crate::SessionQuery::default(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        after_fallback.messages[1].blocks[0].text.as_deref(),
        Some("App full reply")
    );
    assert_eq!(
        after_fallback.session.raw_path.as_deref(),
        Some(app_compact.as_path())
    );
}

#[test]
fn cross_root_subagent_links_do_not_misattribute_other_root_conversation() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let app_child_logs = home
        .path()
        .join(".gemini/antigravity/brain/child-x/.system_generated/logs");
    let ide_parent_logs = home
        .path()
        .join(".gemini/antigravity-ide/brain/ide-parent/.system_generated/logs");
    let ide_subagents = home
        .path()
        .join(".gemini/antigravity-ide/brain/ide-parent/.system_generated/subagents");
    std::fs::create_dir_all(&app_child_logs).unwrap();
    std::fs::create_dir_all(&ide_parent_logs).unwrap();
    std::fs::create_dir_all(&ide_subagents).unwrap();
    let step = serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"hello"}).to_string() + "\n";
    let app_child = app_child_logs.join("transcript_full.jsonl");
    let ide_parent = ide_parent_logs.join("transcript_full.jsonl");
    std::fs::write(&app_child, &step).unwrap();
    std::fs::write(&ide_parent, &step).unwrap();
    std::fs::write(
        ide_subagents.join("child-x.json"),
        serde_json::json!({"conversationId":"child-x","subagentDescriptor":{"typeName":"research","role":"helper"},"spawnStepIndex":0}).to_string(),
    )
    .unwrap();

    // Case 1: Child in App root indexed first, IDE parent indexed second.
    let db1 = tempfile::tempdir().unwrap();
    let store1 = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(db1.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    store1
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([app_child.clone()])
                .force(true),
        )
        .unwrap();
    store1
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([ide_parent.clone()])
                .force(true),
        )
        .unwrap();
    let conn1 = crate::open_db(store1.db_path()).unwrap();
    let count1: i64 = conn1
        .query_row(
            "SELECT COUNT(*) FROM session_relationships WHERE source='antigravity' AND child_session_id='child-x'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count1, 0, "IDE parent must not link to App's child-x");

    // Case 2: IDE parent indexed first, App child discovered/synced second.
    let db2 = tempfile::tempdir().unwrap();
    let store2 = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(db2.path().join("db"))
            .roots(roots),
    )
    .unwrap();
    store2
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([ide_parent])
                .force(true),
        )
        .unwrap();
    store2
        .discover(crate::DiscoveryOptions::default().sources([crate::Source::Antigravity]))
        .unwrap();
    let conn2 = crate::open_db(store2.db_path()).unwrap();
    let count2: i64 = conn2
        .query_row(
            "SELECT COUNT(*) FROM session_relationships WHERE source='antigravity' AND child_session_id='child-x'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        count2, 0,
        "App claiming child-x must prune premature cross-root edge from IDE parent"
    );
}

#[test]
fn cross_root_summary_title_reconciliation_ignores_other_root_sessions() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let app_variant = home.path().join(".gemini/antigravity");
    let ide_variant = home.path().join(".gemini/antigravity-ide");
    let app_logs = app_variant.join("brain/conv-same/.system_generated/logs");
    std::fs::create_dir_all(&app_logs).unwrap();
    std::fs::create_dir_all(ide_variant.join("brain")).unwrap();
    let step = serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"hello"}).to_string() + "\n";
    std::fs::write(app_logs.join("transcript_full.jsonl"), &step).unwrap();

    for (variant, title) in [(&app_variant, "App Title"), (&ide_variant, "IDE Title")] {
        let db = variant.join("conversation_summaries.db");
        let summary_conn = Connection::open(&db).unwrap();
        summary_conn
            .execute_batch(&format!(
                "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '');
                 INSERT INTO conversation_summaries (conversation_id, title) VALUES ('conv-same', '{title}');"
            ))
            .unwrap();
    }

    let temp = tempfile::tempdir().unwrap();
    let store = crate::SessionStore::open(
        crate::StoreOptions::default()
            .db_path(temp.path().join("db"))
            .roots(roots.clone()),
    )
    .unwrap();
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .force(true),
        )
        .unwrap();

    // Scoped summary reconciliation on IDE's summary DB must not overwrite
    // App's title for `conv-same`.
    let ide_summary = ide_variant.join("conversation_summaries.db");
    store
        .sync(
            crate::SyncOptions::default()
                .sources([crate::Source::Antigravity])
                .paths([ide_summary])
                .force(true),
        )
        .unwrap();
    let conn = crate::open_db(store.db_path()).unwrap();
    let title: Option<String> = conn
        .query_row(
            "SELECT title FROM sessions WHERE source='antigravity' AND session_id='conv-same'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(title.as_deref(), Some("App Title"));
}

#[test]
fn cross_root_lifecycle_reconciliation_ignores_other_root_sessions() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let app_variant = home.path().join(".gemini/antigravity");
    let ide_variant = home.path().join(".gemini/antigravity-ide");
    let app_logs = app_variant.join("brain/conv-same/.system_generated/logs");
    std::fs::create_dir_all(&app_logs).unwrap();
    std::fs::create_dir_all(ide_variant.join("brain")).unwrap();
    let step = serde_json::json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-28T15:00:00Z","content":"hello"}).to_string() + "\n";
    std::fs::write(app_logs.join("transcript_full.jsonl"), &step).unwrap();
    // The app has the conversation unarchived; the IDE's store, which the
    // session was not catalogued from, has it archived under a parent.
    for (variant, archived, parent) in [(&app_variant, 0, ""), (&ide_variant, 1, "conv-ide-parent")]
    {
        Connection::open(variant.join("conversation_summaries.db"))
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '',
                    parent_conversation_id TEXT NOT NULL DEFAULT '');
                 INSERT INTO conversation_summaries (conversation_id, parent_conversation_id) VALUES ('conv-same', '{parent}');
                 CREATE VIRTUAL TABLE conversations_fts USING fts5(conversation_id UNINDEXED, chunk_index UNINDEXED, archived UNINDEXED, title);
                 INSERT INTO conversations_fts (conversation_id, chunk_index, archived, title) VALUES ('conv-same', 0, {archived}, 't');"
            ))
            .unwrap();
    }
    let conn = Connection::open_in_memory().unwrap();
    crate::init_db(&conn).unwrap();
    let context = AcquisitionContext::new(ID, &roots);
    let captured = storage::capture(&app_logs.join("transcript_full.jsonl"), &context).unwrap();
    normalize::write(&conn, &captured.payload).unwrap();
    let sid = captured.payload["sid"].as_str().unwrap().to_string();
    for root in roots.for_provider(ID) {
        summary::reconcile_lifecycle(&conn, root, &context).unwrap();
    }
    let facts = crate::SessionLifecycle::from_column(
        conn.query_row(
            "SELECT lifecycle_json FROM sessions WHERE source='antigravity' AND session_id=?1",
            [&sid],
            |r| r.get(0),
        )
        .unwrap(),
    );
    assert_eq!(
        (facts.archived, facts.parent_session_id),
        (Some(false), None)
    );
}

#[test]
fn an_archive_row_that_cannot_be_read_is_unread_lifecycle() {
    let home = tempfile::tempdir().unwrap();
    let roots = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let variant = home.path().join(".gemini/antigravity");
    std::fs::create_dir_all(variant.join("brain")).unwrap();
    // A store whose index holds the flag as text: its facts cannot be read.
    Connection::open(variant.join("conversation_summaries.db"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, parent_conversation_id TEXT NOT NULL DEFAULT '');
             CREATE TABLE conversations_fts (conversation_id TEXT, archived);
             INSERT INTO conversations_fts VALUES ('conv-1', 'yes');",
        )
        .unwrap();
    let conn = Connection::open_in_memory().unwrap();
    crate::init_db(&conn).unwrap();
    let context = AcquisitionContext::new(ID, &roots);
    let read: Vec<Option<usize>> = roots
        .for_provider(ID)
        .iter()
        .map(|root| summary::reconcile_lifecycle(&conn, root, &context).unwrap())
        .collect();
    assert!(read.contains(&None), "{read:?}");
}
