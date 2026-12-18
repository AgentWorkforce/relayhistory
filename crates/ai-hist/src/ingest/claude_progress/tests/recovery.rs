use super::*;
use crate::{ForgetOptions, ForgetScope, SessionRef};

mod prompts;

const OLD_TIME: &str = "2020-01-01T00:00:00Z";

// Three metadata units, then three record units. Pad an ignored field to
// exercise the real file-size boundary without thousands of SQLite rows.
fn large() -> Fixture {
    let home = tempfile::tempdir().unwrap();
    let project = home.path().join(".claude/projects/p");
    fs::create_dir_all(&project).unwrap();
    let path = project.join(format!("{SESSION}.jsonl"));
    let mut file = BufWriter::new(fs::File::create(&path).unwrap());
    let padding = "x".repeat(110_000);
    for n in 0..80 {
        let line = json!({"sessionId":SESSION,"timestamp":OLD_TIME,"uuid":format!("u-{n}"),
            "type":"user","message":{"role":"user","content":format!("old-{n}")},"padding":padding});
        writeln!(file, "{line}").unwrap();
    }
    drop(file);
    assert!(path.metadata().unwrap().len() > cold_read::CAPTURE_MAX_BYTES);
    Fixture { home, path }
}

fn paused(f: &Fixture) -> SessionStore {
    let store = f.store("actual");
    cancel(&store, f.options(true), 5);
    let state = checkpoint(&store, &f.path);
    assert!(
        state.events > 5 && state.events < 80 && !state.completed,
        "{state:?}"
    );
    store
}

fn count(store: &SessionStore, sql: &str) -> i64 {
    Connection::open(store.db_path())
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

#[test]
fn cancel_prune_resume_complete_lines() {
    let f = large();
    let store = paused(&f);
    let before = checkpoint(&store, &f.path);
    store
        .set_retention_policy(crate::retention::RetentionPolicy::from_days(1))
        .unwrap();
    let generation = store.retention_generation().unwrap();
    let batch = store
        .prune_expired(crate::retention::RetentionOptions {
            max_rows: 5,
            allow_unuploaded: true,
            min_interval_ms: 0,
        })
        .unwrap();
    assert!(batch.rows > 0, "{batch:?}");
    assert!(store.retention_generation().unwrap() > generation);
    let pruned = checkpoint(&store, &f.path);
    assert!(pruned.events > 0 && pruned.events < before.events);
    assert_eq!(pruned.records, before.records);
    let store = f.store("actual");
    store.sync(f.options(true)).unwrap();
    assert_eq!(checkpoint(&store, &f.path).events, 80);
    assert_eq!(
        count(&store, "SELECT count(*) FROM claude_pending_order"),
        0
    );
    assert!(checkpoint(&store, &f.path).completed);
}

fn flat(f: &Fixture) {
    let line = json!({"timestamp":parse_iso_ms(OLD_TIME).unwrap(), "display":"old-1",
        "sessionId":"flat-owner","project":"/independent"});
    fs::write(
        f.home.path().join(".claude/history.jsonl"),
        format!("{line}\n"),
    )
    .unwrap();
}

#[test]
fn forget_restores_pending_flat_before_cursor_removal() {
    let f = large();
    let store = paused(&f);
    flat(&f);
    cancel(&store, f.options(false), 1);
    assert_eq!(
        count(&store, "SELECT count(*) FROM claude_pending_flat_prompts"),
        1
    );
    let report = store
        .forget_evidence(
            ForgetScope::Sessions(vec![SessionRef::id(Source::Claude, SESSION)]),
            ForgetOptions::default().include_unrecoverable(true),
        )
        .unwrap();
    assert_eq!(report.sessions, 1);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM transcript_cursors WHERE source='claude'"
        ),
        0
    );
    assert_eq!(
        count(&store, "SELECT count(*) FROM claude_pending_flat_prompts"),
        0
    );
    assert_eq!(
        count(&store, "SELECT count(*) FROM claude_pending_order"),
        0
    );
    assert_eq!(prompt_observation(&store, "old-1").0, "flat-owner");
    store.sync(f.options(true)).unwrap();
    assert_eq!(prompt_observation(&store, "old-1").1, "/independent");
}

#[test]
fn compact_then_regrow_keeps_omitted_project_turn() {
    let f = large();
    let store = paused(&f);
    let before = Version::read(&f.path).unwrap();
    let contents = fs::read_to_string(&f.path).unwrap();
    fs::write(&f.path, contents.split_once('\n').unwrap().1).unwrap();
    append_user(&f.path, "regrowth", &"a".repeat(120_000));
    let after = Version::read(&f.path).unwrap();
    assert_eq!(before.identity, after.identity);
    assert!(after.size >= before.size);
    store.sync(f.options(true)).unwrap();
    assert_eq!(
        count(&store, "SELECT count(*) FROM history WHERE prompt='old-0'"),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE text='old-0'"
        ),
        1
    );
}

#[test]
fn replacement_reclassifies_only_matching_record() {
    for replace_inode in [false, true] {
        let f = large();
        let store = paused(&f);
        flat(&f);
        let mut lines = fs::read_to_string(&f.path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        for (n, line) in lines.iter_mut().enumerate().take(3) {
            if n == 2 {
                *line = line.replace("\"user\"", "\"assistant\"");
            } else {
                *line = line.replace("old-", "new-");
            }
        }
        let new = f.path.with_extension("tmp");
        fs::write(
            if replace_inode { &new } else { &f.path },
            lines.join("\n") + "\n",
        )
        .unwrap();
        if replace_inode {
            fs::rename(new, &f.path).unwrap();
        }
        store.sync(f.options(false)).unwrap();
        assert_replaced(&store);
        assert_eq!(
            count(&store, "SELECT count(*) FROM history WHERE prompt='old-2'"),
            0
        );
    }
}

fn assert_replaced(store: &SessionStore) {
    assert_eq!(
        count(store, "SELECT count(*) FROM history WHERE prompt='old-0'"),
        0
    );
    assert_eq!(
        count(
            store,
            "SELECT count(*) FROM history WHERE prompt IN ('new-0','new-1')"
        ),
        2
    );
    assert_eq!(prompt_observation(store, "old-1").0, "flat-owner");
}

#[test]
fn regular_reader_retires_only_replayed_project_prompt_after_abandonment() {
    let f = large();
    let store = paused(&f);
    flat(&f);
    append_inherited(&f);
    stop_at_order(&store, &f.options(false), &AFTER_ABANDON_COMMIT);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM transcript_cursors WHERE source='claude'"
        ),
        0
    );
    let contents = fs::read_to_string(&f.path)
        .unwrap()
        .replacen("old-", "new-", 2);
    fs::write(&f.path, contents).unwrap();
    let store = f.store("actual");
    store.sync(f.options(false)).unwrap();
    assert_replaced(&store);
}

#[test]
fn live_append_during_scan_records_and_finalize() {
    for (ordinal, exact) in [(1, false), (4, false), (0, false), (0, true)] {
        let f = large();
        let store = f.store("actual");
        let path = f.path.clone();
        let append = move || append_user(&path, "live", "added during capture");
        let _hook = if ordinal == 0 {
            BEFORE_FINALIZE.with(|slot| *slot.borrow_mut() = Some(Box::new(append)));
            None
        } else {
            Some(StopAtCommit::install(append, ordinal))
        };
        store.sync(f.options(exact)).unwrap();
        assert_eq!(
            count(
                &store,
                "SELECT count(*) FROM history WHERE prompt='added during capture'"
            ),
            1
        );
        assert_eq!(checkpoint(&store, &f.path).events, 81);
        assert!(checkpoint(&store, &f.path).completed);
    }
}

#[test]
fn continuous_growth_defers_only_busy_transcript() {
    let f = large();
    let sibling = f.path.with_file_name("zzz.jsonl");
    let line = json!({"type":"user","sessionId":"zzz","timestamp":OLD_TIME,
        "uuid":"healthy","message":{"role":"user","content":"healthy"}});
    fs::write(sibling, format!("{line}\n")).unwrap();
    let store = f.store("actual");
    let path = f.path.clone();
    let calls = std::rc::Rc::new(Cell::new(0));
    let observed = calls.clone();
    transcript_cursor::set_before_commit_hook_for_test(Some(Box::new(move |candidate| {
        if candidate == path {
            observed.set(observed.get() + 1);
            append_user(&path, &format!("live-{}", observed.get()), "still writing");
        }
    })));
    let reset = StopAtCommit;
    store.sync(f.options(false)).unwrap();
    drop(reset);
    assert_eq!(calls.get(), 3);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='zzz'"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='synthetic'"
        ),
        0
    );
    store.sync(f.options(false)).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='synthetic'"
        ),
        83
    );
}

#[test]
fn same_session_flat_observation_survives_control_reclassification() {
    let f = large();
    let store = paused(&f);
    let flat = json!({"timestamp":parse_iso_ms(OLD_TIME).unwrap(), "display":"old-0",
        "sessionId":SESSION,"project":"/flat"});
    fs::write(
        f.home.path().join(".claude/history.jsonl"),
        format!("{flat}\n"),
    )
    .unwrap();
    let rewritten = fs::read_to_string(&f.path)
        .unwrap()
        .replacen('{', "{\"isMeta\":true,", 1);
    fs::write(&f.path, rewritten).unwrap();
    store.sync(f.options(false)).unwrap();
    assert_eq!(prompt_observation(&store, "old-0").1, "/flat");
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE control_kind='meta'"
        ),
        1
    );
}

#[test]
fn reconciliation_retries_only_the_growing_transcript() {
    let f = large();
    let sibling = f.path.with_file_name("zzz.jsonl");
    let line = json!({"type":"user","sessionId":"zzz","timestamp":OLD_TIME,
        "uuid":"healthy","message":{"role":"user","content":"healthy"}});
    fs::write(sibling, format!("{line}\n")).unwrap();
    let store = f.store("actual");
    let mut round = store.reconcile().unwrap().sources([Source::Claude]);
    let path = f.path.clone();
    let calls = std::rc::Rc::new(Cell::new(0));
    let observed = calls.clone();
    transcript_cursor::set_before_commit_hook_for_test(Some(Box::new(move |candidate| {
        if candidate == path {
            observed.set(observed.get() + 1);
            append_user(&path, &format!("live-{}", observed.get()), "still writing");
        }
    })));
    let reset = StopAtCommit;
    let step = round.step(100, 10, SyncOptions::default()).unwrap();
    drop(reset);
    assert_eq!(step.paths, 2);
    assert_eq!(calls.get(), 3);
    assert!(!step.complete);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='zzz'"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='synthetic'"
        ),
        0
    );
    let retry = round.step(100, 10, SyncOptions::default()).unwrap();
    assert_eq!(retry.paths, 1);
    assert!(retry.complete);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE session_id='synthetic'"
        ),
        83
    );
}

#[test]
fn weak_stats_revalidate_middle_rewrite_on_exact_and_ordinary_resume() {
    for exact in [true, false] {
        let f = large();
        generation::WEAK_STATS.set(true);
        let store = paused(&f);
        let before = Version::read(&f.path).unwrap();
        assert_eq!(before.identity, (None, None));
        let modified = f.path.metadata().unwrap().modified().unwrap();
        let contents = fs::read_to_string(&f.path).unwrap();
        overwrite(&f.path, contents.find("old-17").unwrap(), b"new-17");
        fs::OpenOptions::new()
            .write(true)
            .open(&f.path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        assert_eq!(Version::read(&f.path).unwrap(), before);
        store.sync(f.options(exact)).unwrap();
        generation::WEAK_STATS.set(false);
        assert_eq!(
            count(
                &store,
                "SELECT count(*) FROM session_events WHERE text='new-17'"
            ),
            1
        );
        assert_eq!(
            count(&store, "SELECT count(*) FROM history WHERE prompt='old-17'"),
            0
        );
    }
}

#[test]
fn oversized_boundary_survives_cancel_and_skips_once() {
    let f = large();
    let mut file = fs::File::create(&f.path).unwrap();
    writeln!(
        file,
        "{}",
        "x".repeat(transcript_cursor::MAX_RECORD_BYTES as usize + 100_000)
    )
    .unwrap();
    drop(file);
    append_user(&f.path, "after", "after oversize");
    let store = f.store("actual");
    cancel(&store, f.options(false), 3);
    let conn = crate::open_db(store.db_path()).unwrap();
    let key = locator_key(f.path.to_str().unwrap());
    let progress = load_cursor(&conn, &key)
        .unwrap()
        .claude
        .unwrap()
        .first_acquisition
        .unwrap();
    assert_eq!(
        progress.oversized.get(&0),
        Some(&Some(transcript_cursor::MAX_RECORD_BYTES + 100_001))
    );
    let acquired = acquire(&conn, &f.path, None, false).unwrap().unwrap();
    assert_eq!(acquired.records.oversized_records, 1);
    assert_eq!(acquired.records.records, 1);
    assert!(acquired.records.bytes_read - acquired.records.validation_bytes < 1024);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM session_events WHERE text='after oversize'"
        ),
        1
    );
}
