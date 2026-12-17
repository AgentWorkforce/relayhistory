use super::*;
use std::fs;

const MANIFEST: &str =
    include_str!("../../../tests/fixtures/claude-cowork/local/org/user/local_demo.json");
const CHAT:&str=include_str!("../../../tests/fixtures/claude-cowork/local/org/user/local_demo/.claude/projects/-demo/cli-demo.jsonl");

fn stage(home: &Path) -> (ProviderRoots, PathBuf, PathBuf) {
    let mut roots = ProviderRoots::from_home(home.into(), home.join("opencode.db"));
    assert!(roots.for_provider(ID).is_empty());
    roots = roots.with_claude_cowork(true);
    assert_eq!(roots.for_provider(ID), &[resolve_roots(home, false).default_root.unwrap()]);
    assert!(roots.clone().with_claude_cowork(false).for_provider(ID).is_empty());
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

#[test]
fn controls_are_evidence_but_never_prompts_or_user_turns() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let ctx = AcquisitionContext::new(ID, &roots);
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let chat = r#"{"type":"user","uuid":"side","isSidechain":true,"sessionId":"cli-demo","timestamp":"2026-04-20T00:00:00Z","message":{"role":"user","content":"harnessnote"}}
{"type":"user","uuid":"task","sessionId":"cli-demo","timestamp":"2026-04-20T00:00:00Z","message":{"role":"user","content":"<task-notification>harnessnote</task-notification>"}}
{"type":"user","uuid":"meta","sessionId":"cli-demo","timestamp":"2026-04-20T00:01:00Z","isMeta":true,"message":{"role":"user","content":"harnessnote"}}
{"type":"user","uuid":"only","sessionId":"cli-demo","timestamp":"2026-04-20T00:02:00Z","message":{"role":"user","content":"<system-reminder>harnessnote</system-reminder>"}}
{"type":"user","uuid":"human","sessionId":"cli-demo","timestamp":"2026-04-20T00:03:00Z","message":{"role":"user","content":[{"type":"text","text":"<system-reminder>harnessnote</system-reminder>"},{"type":"text","text":"Real question <system-reminder>harnessnote</system-reminder>"}]}}
"#;
    let filter = crate::QueryFilter {
        limit: 10,
        ..Default::default()
    };
    for tail in ["{", "", ""] {
        fs::write(&path, format!("{chat}{tail}")).unwrap();
        let acquired = snapshot(&path, &ctx).unwrap();
        assert_eq!(acquired.payload["firstPrompt"], "Real question");
        let tx = conn.unchecked_transaction().unwrap();
        normalize::write(&tx, &acquired.payload, &path).unwrap();
        tx.commit().unwrap();

        if tail.is_empty() {
            let preview: String = conn
                .query_row(
                    "SELECT first_prompt FROM sessions WHERE source=? AND session_id='cli-demo'",
                    [ID],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(preview, "Real question");
        }
        assert!(
            crate::store::search(&conn, &["harnessnote".into()], false, &filter)
                .unwrap()
                .is_empty()
        );
        let hits = crate::store::search(&conn, &["question".into()], false, &filter).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].prompt, "Real question");
        let turns = crate::store::session_user_turns_page(&conn, ID, "cli-demo", 10, None)
            .unwrap()
            .user_turns;
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].message_id.as_deref(), Some("human"));
        assert_eq!(turns[0].blocks.len(), 1);
        assert_eq!(turns[0].blocks[0].byte_len, 14);
        let counts: (i64, i64) = conn
            .query_row(
                "SELECT SUM(control_kind IN ('meta','task_notification')), SUM(control_kind='system_reminder')
                 FROM session_events WHERE source=?",
                [ID],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(counts, (2, 3));
    }
}

#[test]
fn default_off_and_explicit_opt_in() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let off = ProviderRoots::from_home(home.path().into(), home.path().join("opencode.db"));
    let conn = Connection::open_in_memory().unwrap();
    for (roots, enabled) in [(off, false), (roots, true)] {
        let env = DiscoveryEnv::with_provider_roots(&conn, roots.clone());
        assert_eq!(
            Provider.enumerate(&env, None).unwrap().len(),
            usize::from(enabled)
        );
        assert_eq!(
            snapshot(&path, &AcquisitionContext::new(ID, &roots)).is_ok(),
            enabled
        );
        assert_eq!(!(ADAPTER.unwrap().watch_roots)(&roots).is_empty(), enabled);
    }
}

#[test]
fn unrelated_record_fields_do_not_change_content_stamp() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let ctx = AcquisitionContext::new(ID, &roots);
    let baseline = snapshot(&path, &ctx).unwrap();
    let changed = CHAT
        .replace(
            "\"uuid\":",
            r#""emailAddress":"SENTINEL","cwd":"SENTINEL","uuid":"#,
        )
        .replace("\"role\":", r#""accountName":"SENTINEL","role":"#)
        .replace("\"text\":", r#""extra":"SENTINEL","text":"#);
    fs::write(&path, changed).unwrap();
    let captured = snapshot(&path, &ctx).unwrap();
    assert!(!captured.payload.to_string().contains("SENTINEL"));
    assert_eq!(captured.stamp, baseline.stamp);
}

#[test]
fn mixed_blocks_preserve_bytes_and_cross_block_reminders() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let original = "    keep indentation  \n";
    for (first, second) in [
        ("<system-reminder>x</system-reminder>", original),
        ("<system-reminder>x", "y</system-reminder>    human  \n"),
    ] {
        let chat = serde_json::json!({"type":"user","uuid":"mixed","sessionId":"cli-demo","timestamp":1776643260000_i64,"message":{"role":"user","content":[{"type":"text","text":first},{"type":"text","text":second}]}});
        fs::write(&path, chat.to_string()).unwrap();
        let snapshot = snapshot(&path, &AcquisitionContext::new(ID, &roots)).unwrap();
        write_snapshot(&conn, &snapshot.payload, &path).unwrap();
        let text: String = conn
            .query_row(
                "SELECT text FROM session_events WHERE control_kind IS NULL AND message_id='mixed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            text,
            if second == original {
                original
            } else {
                "    human  \n"
            }
        );
        let n: i64 = conn
            .query_row(
                "SELECT count(*) FROM session_events WHERE control_kind='system_reminder'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1 + i64::from(second != original));
    }
}

#[test]
fn stale_and_missing_transcripts_preserve_newer_evidence() {
    let home = tempfile::tempdir().unwrap();
    let (roots, manifest, path) = stage(home.path());
    let ctx = AcquisitionContext::new(ID, &roots);
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let old = snapshot(&path, &ctx).unwrap();
    fs::write(
        &manifest,
        MANIFEST.replace("Synthetic plan", "Updated plan"),
    )
    .unwrap();
    assert!(write_snapshot(&conn, &old.payload, &path).is_err());
    let old = snapshot(&path, &ctx).unwrap();
    let extra = r#"{"type":"assistant","uuid":"new","sessionId":"cli-demo","timestamp":1888000000000,"message":{"role":"assistant","content":"new answer"}}
{"type":"assistant","uuid":"notice","sessionId":"cli-demo","timestamp":1888000000001,"message":{"role":"assistant","model":"<synthetic>","content":"notice"}}
{"type":"assistant","uuid":"child","isSidechain":true,"sessionId":"cli-demo","timestamp":1888000000002,"message":{"role":"assistant","content":"side answer"}}"#;
    fs::write(&path, format!("{CHAT}\n{extra}")).unwrap();
    let run = || {
        sweep(SweepContext {
            conn: &conn,
            roots: &roots,
            state: &mut Default::default(),
            paths: None,
            repairs: &Default::default(),
        })
        .unwrap()
    };
    assert_eq!(run().unread, 0);
    assert!(write_snapshot(&conn, &old.payload, &path).is_err());
    fs::remove_file(&path).unwrap();
    run();
    let row:(String,i64,i64)=conn.query_row("SELECT last_assistant_text,last_activity_ms,(SELECT count(*) FROM session_events) FROM sessions",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(row, ("new answer".into(), 1888000000001, 4));
}

#[test]
fn tool_results_and_image_markers_survive_reconciliation() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let tools = r#"{"type":"assistant","uuid":"calls","sessionId":"cli-demo","timestamp":1776643260000,"message":{"role":"assistant","content":[{"type":"tool_use","id":"ok","name":"read","input":{}},{"type":"tool_use","id":"bad","name":"read","input":{}}]}}
{"type":"user","uuid":"results","sessionId":"cli-demo","timestamp":1776643260001,"message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"ok","content":[{"type":"text","text":"done","extra":"SENTINEL"}],"is_error":false},{"type":"tool_result","tool_use_id":"bad","content":"failed","is_error":true},{"type":"image","source":{"data":"SENTINEL"}}]}}"#;
    fs::write(&path, format!("{CHAT}\n{tools}")).unwrap();
    let captured = snapshot(&path, &AcquisitionContext::new(ID, &roots)).unwrap();
    assert!(!captured.payload.to_string().contains("SENTINEL"));
    for _ in 0..2 {
        write_snapshot(&conn, &captured.payload, &path).unwrap();
        for (id, text, status, error) in [
            ("ok", "done", "completed", false),
            ("bad", "failed", "errored", true),
        ] {
            let row:(String,String,bool)=conn.query_row("SELECT e.text,e.result_status,t.is_error FROM session_events e JOIN tool_calls t USING(tool_use_id) WHERE e.kind='tool_result' AND e.tool_use_id=?",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
            assert_eq!(row, (text.into(), status.into(), error));
        }
        let n: i64 = conn
            .query_row(
                "SELECT count(*) FROM session_markers WHERE subkind='image'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
    }
}

fn write_snapshot(conn: &Connection, payload: &Value, path: &Path) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    normalize::write(&tx, payload, path)?;
    tx.commit()?;
    Ok(())
}

#[test]
fn native_image_measurements_survive_projection() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let mut hashes = std::collections::HashSet::new();
    for data in ["SENTINEL_RED", "SENTINEL_BLUE"] {
        let native = serde_json::json!([{"type":"image","source":{"type":"base64","data":data}}]);
        let facts = crate::ingest::ToolResultFacts::from_payload(&native);
        let result = serde_json::json!({"type":"user","sessionId":"cli-demo","uuid":"photo","timestamp":1776643260001_i64,
            "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"screenshot","content":native}]}});
        fs::write(&path, format!("{CHAT}\n{result}")).unwrap();
        let snap = snapshot(&path, &AcquisitionContext::new(ID, &roots)).unwrap();
        assert!(!snap.payload.to_string().contains("SENTINEL"));
        write_snapshot(&conn, &snap.payload, &path).unwrap();
        let row:(i64,String,bool)=conn.query_row("SELECT payload_bytes,payload_hash,payload_truncated FROM session_events WHERE message_id='photo'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(Some(row.0), facts.payload_bytes);
        assert_eq!(Some(&row.1), facts.payload_hash.as_ref());
        assert_eq!(Some(row.2), facts.payload_truncated);
        assert!(hashes.insert(row.1));
    }
}

#[test]
fn omitted_private_fields_preserve_native_block_indices() {
    let home = tempfile::tempdir().unwrap();
    let (roots, _, path) = stage(home.path());
    let db = home.path().join("index.db");
    let store = crate::SessionStore::open(crate::StoreOptions {
        db_path: Some(db.clone()),
        ..Default::default()
    })
    .unwrap();
    let conn = crate::store::open_db(&db).unwrap();
    let chat = CHAT.replace(
        r#"{"type":"text","text":"Blue."}"#,
        r#"{"type":"thinking","thinking":"SENTINEL","signature":"SENTINEL"},{"type":"other","private":"SENTINEL"},{"type":"text","text":"Blue."},{"type":"tool_use","name":"read","id":"call1","input":{"nested":[{"emailAddress":"SENTINEL","accountName":"SENTINEL"}]}}"#,
    );
    let ctx = AcquisitionContext::new(ID, &roots);
    fs::write(&path, chat.replace("SENTINEL", "changed")).unwrap();
    let baseline = snapshot(&path, &ctx).unwrap();
    fs::write(&path, chat).unwrap();
    let snap = snapshot(&path, &AcquisitionContext::new(ID, &roots)).unwrap();
    assert_eq!(snap.stamp, baseline.stamp);
    assert!(!snap.payload.to_string().contains("SENTINEL"));
    for _ in 0..2 {
        write_snapshot(&conn, &snap.payload, &path).unwrap();
        let uid: String = conn
            .query_row(
                "SELECT event_uid FROM session_events WHERE text='Blue.'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(uid, "a1:2");
        let tool: (String, String) = conn
            .query_row(
                "SELECT event_uid,tool_use_id FROM session_events WHERE kind='tool_use'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(tool, ("a1:3".into(), "call1".into()));
        assert_private_fields_absent_from_serialized_feed(&store);
    }
}

// Serialize complete changes, including both typed evidence and stored columns.
// Replaying from START also covers reconciliation that emitted no new revisions.
fn assert_private_fields_absent_from_serialized_feed(store: &crate::SessionStore) {
    use crate::{ChangeKind, ChangeQuery, Watermark};
    let changes = store
        .changes_since(Watermark::START, ChangeQuery::default())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    for (kind, key) in [
        (ChangeKind::SessionEvent, "a1:0"),
        (ChangeKind::SessionEvent, "a1:3"),
        (ChangeKind::ToolCall, "call1"),
    ] {
        assert!(changes.iter().any(|change| change.kind == kind
            && change.record_key == key
            && change.columns.is_some()));
    }
    let wire = serde_json::to_string(&changes).unwrap();
    assert!(wire.contains("Blue."));
    assert!(wire.contains("call1"));
    assert!(!wire.contains("SENTINEL"));
}

#[test]
fn discovery_only_ignores_missing_files() {
    use std::io::{Error, ErrorKind};
    let failure = |kind| Err::<(), _>(anyhow::Error::from(Error::from(kind)).context("stat"));
    let mut out = Vec::new();
    let file = Path::new("local_denied.json");
    storage::readable(file, failure(ErrorKind::NotFound), &mut out).unwrap();
    assert!(out.is_empty());
    storage::readable(file, failure(ErrorKind::PermissionDenied), &mut out).unwrap();
    assert_eq!(out.len(), 1);
    assert!(out[0].session_id.is_none());
    assert!(out[0].stamp.contains("PermissionDenied"));
}

#[test]
fn unreadable_sibling_does_not_block_sync() {
    let home = tempfile::tempdir().unwrap();
    let (roots, manifest, _) = stage(home.path());
    let conn = crate::store::open_db(&home.path().join("index.db")).unwrap();
    let user = manifest.parent().unwrap();
    fs::write(user.join("local_bad.json"), MANIFEST).unwrap();
    // A regular file in place of a directory produces an I/O error even as root.
    fs::write(user.join("local_bad"), "not a directory").unwrap();
    let result = sweep(SweepContext {
        conn: &conn,
        roots: &roots,
        state: &mut Default::default(),
        paths: None,
        repairs: &Default::default(),
    })
    .unwrap();
    assert_eq!(result.unread, 1);
    assert_eq!(result.inserted, 1);
}

#[test]
fn root_listing_failure_requires_a_readable_store() {
    let home = tempfile::tempdir().unwrap();
    let (mut roots, _, path) = stage(home.path());
    let valid = roots.for_provider(ID)[0].clone();
    let missing = home.path().join("absent");
    let bad = home.path().join("not-a-directory");
    fs::write(&bad, "fixture").unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let mut scan = |paths| {
        roots.provider_roots.insert(ID.into(), paths);
        Provider.enumerate(
            &DiscoveryEnv::with_provider_roots(&conn, roots.clone()),
            None,
        )
    };
    assert!(scan(vec![missing.clone()]).unwrap().is_empty());
    assert!(scan(vec![bad.clone()]).is_err());
    assert!(scan(vec![missing, bad.clone()]).is_err());
    let candidates = scan(vec![bad, valid]).unwrap();
    assert_eq!(candidates.len(), 2);
    assert!(candidates.iter().any(|c| c.session_id.is_none()));
    assert!(candidates
        .iter()
        .any(|c| c.locator == path.to_string_lossy()));
}
