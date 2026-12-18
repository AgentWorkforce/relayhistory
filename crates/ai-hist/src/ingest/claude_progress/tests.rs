use super::*;
use crate::{Error, ProviderRoots, SessionStore, Source, StopToken, StoreOptions, SyncOptions};
use std::cell::{Cell, RefCell};
use std::io::{BufWriter, Seek, SeekFrom, Write};

type OrderHook = RefCell<Option<Box<dyn FnOnce()>>>;
thread_local! {
    pub(super) static BEFORE_FINALIZE: OrderHook = const { RefCell::new(None) };
    pub(super) static BEFORE_ORDER_COMMIT: OrderHook = const { RefCell::new(None) };
    pub(super) static AFTER_ORDER_COMMIT: OrderHook = const { RefCell::new(None) };
    pub(super) static BEFORE_ABANDON_COMMIT: OrderHook = const { RefCell::new(None) };
    pub(super) static AFTER_ABANDON_COMMIT: OrderHook = const { RefCell::new(None) };
}

pub(super) fn run_order_hook(hook: &'static std::thread::LocalKey<OrderHook>) {
    hook.with(|hook| {
        if let Some(action) = hook.borrow_mut().take() {
            action();
        }
    });
}

const SESSION: &str = "synthetic";
const LINES: usize = 8_200;
const SAME_TIME: &str = "2026-11-29T18:16:00.000Z";

struct Fixture {
    home: tempfile::TempDir,
    path: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let project = home.path().join(".claude/projects/p");
        fs::create_dir_all(&project).unwrap();
        let path = project.join(format!("{SESSION}.jsonl"));
        write_transcript(&path, LINES, "original");
        assert!(fs::metadata(&path).unwrap().len() > cold_read::CAPTURE_MAX_BYTES);
        Self { home, path }
    }

    fn store(&self, name: &str) -> SessionStore {
        open_store(self.home.path(), name)
    }

    fn options(&self, exact: bool) -> SyncOptions {
        options(&self.path, exact)
    }
}

fn open_store(home: &Path, name: &str) -> SessionStore {
    // Keep full-sweep state sidecars isolated between actual and oracle.
    let dir = home.join(name);
    fs::create_dir_all(&dir).unwrap();
    SessionStore::open(
        StoreOptions::default()
            .db_path(dir.join("history.db"))
            .roots(ProviderRoots::from_home(
                home.to_path_buf(),
                home.join("opencode.db"),
            )),
    )
    .unwrap()
}

fn options(path: &Path, exact: bool) -> SyncOptions {
    let opts = SyncOptions::default().sources([Source::Claude]);
    if exact {
        opts.paths([path.to_path_buf()])
    } else {
        opts
    }
}

fn write_transcript(path: &Path, count: usize, label: &str) {
    let mut file = BufWriter::new(fs::File::create(path).unwrap());
    let payload = "x".repeat(920);
    for n in 0..count {
        let session = if label == "mixed" && n < 2_400 {
            "parent"
        } else {
            SESSION
        };
        let uid = if n == 2_010 { 1_990 } else { n };
        let timestamp = if n == 2_010 || (label == "rank-repair" && n == 0) {
            "2026-11-29T18:17:00.000Z"
        } else {
            SAME_TIME
        };
        let record = match n {
            // A signature-only opening at the slice boundary needs the
            // next record before the parser can decide whether it stands alone.
            1_999 => json!({
                "type":"assistant","sessionId":session,"uuid":"stream-opening","timestamp":timestamp,
                "message":{"id":"stream","role":"assistant","model":"claude-opus-4",
                           "stop_reason":null,"content":[{"type":"thinking","signature":"signed"}]}
            }),
            2_000 => json!({
                "type":"assistant","sessionId":session,"uuid":"stream-text","timestamp":timestamp,
                "message":{"id":"stream","role":"assistant","model":"claude-opus-4",
                           "stop_reason":"end_turn","content":[{"type":"text","text":"stream text"}]}
            }),
            3_999 | 4_001 => json!({
                "type":"user","sessionId":session,"uuid":format!("result-{n}"),"timestamp":timestamp,
                "message":{"role":"user","content":[{"type":"tool_result",
                            "tool_use_id":"repeat-call","content":format!("result {n}")}]}
            }),
            _ => json!({
                "type":"user","sessionId":session,"uuid":format!("turn-{uid}"),
                "timestamp":timestamp,"cwd":"/synthetic/project",
                "message":{"role":"user","content":format!("{label} {n} {payload}")}
            }),
        };
        writeln!(file, "{record}").unwrap();
    }
}

struct StopAtCommit;

impl StopAtCommit {
    fn install(action: impl FnOnce() + 'static, ordinal: usize) -> Self {
        let remaining = Cell::new(ordinal);
        let action = std::cell::RefCell::new(Some(action));
        transcript_cursor::set_before_commit_hook_for_test(Some(Box::new(move |candidate| {
            if candidate.file_stem().is_none_or(|stem| stem != SESSION) {
                return;
            }
            let left = remaining.get().saturating_sub(1);
            remaining.set(left);
            if left == 0 {
                if let Some(action) = action.borrow_mut().take() {
                    action();
                }
            }
        })));
        Self
    }
}

impl Drop for StopAtCommit {
    fn drop(&mut self) {
        transcript_cursor::set_before_commit_hook_for_test(None);
    }
}

fn cancel(store: &SessionStore, opts: SyncOptions, ordinal: usize) {
    let token = StopToken::new();
    let observer = token.clone();
    let _stop = StopAtCommit::install(move || observer.stop(), ordinal);
    assert!(matches!(
        store.sync(opts.stop(token)),
        Err(Error::Cancelled(_))
    ));
}

#[derive(Debug)]
struct Checkpoint {
    metadata: u64,
    records: u64,
    events: i64,
    completed: bool,
}

fn checkpoint(store: &SessionStore, path: &Path) -> Checkpoint {
    let conn = Connection::open(store.db_path()).unwrap();
    let cursor = load_cursor(&conn, &locator_key(&path.to_string_lossy())).unwrap();
    let metadata = cursor
        .claude
        .and_then(|claude| claude.scan)
        .and_then(|scan| scan.file)
        .map_or(0, |file| file.offset);
    let (events, completed) = conn
        .query_row(
            "SELECT (SELECT count(*) FROM session_events WHERE source='claude'),
                EXISTS(SELECT 1 FROM session_hydration_checkpoints WHERE source='claude')
                OR EXISTS(SELECT 1 FROM session_observations WHERE source='claude'
                          AND discovery_state='full')
                OR EXISTS(SELECT 1 FROM session_presences WHERE source='claude'
                          AND discovery_state='full')
                OR EXISTS(SELECT 1 FROM sessions WHERE source='claude'
                          AND COALESCE(discovery_state,'full')='full')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let indexed: i64 = conn
        .query_row(
            "SELECT count(*) FROM session_events_fts_docsize",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        events, indexed,
        "WAL units must publish the events and FTS together"
    );
    Checkpoint {
        metadata,
        records: cursor.file.map_or(0, |file| file.offset),
        events,
        completed,
    }
}

fn evidence(store: &SessionStore) -> Vec<Vec<rusqlite::types::Value>> {
    let conn = Connection::open(store.db_path()).unwrap();
    let mut all = Vec::new();
    for sql in [
        "SELECT session_id, event_uid, ts_ms, source_order, text,
                call_index, event_index FROM session_events
         ORDER BY session_id, ts_ms, COALESCE(source_order,id), id",
        "SELECT session_id, marker_uid, kind, ts_ms, message_id, payload_json FROM session_markers
         ORDER BY session_id, marker_uid, kind",
        "SELECT session_id, timestamp_ms, prompt FROM history ORDER BY timestamp_ms, prompt",
    ] {
        let mut statement = conn.prepare(sql).unwrap();
        let columns = statement.column_count();
        all.extend(
            statement
                .query_map([], |row| {
                    (0..columns).map(|column| row.get(column)).collect()
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap(),
        );
    }
    all
}

fn assert_same_evidence(actual: &SessionStore, oracle: &SessionStore) {
    let actual = evidence(actual);
    let expected = evidence(oracle);
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(&expected) {
        assert_eq!(actual, expected);
    }
}

fn with_legacy<T>(run: impl FnOnce() -> T) -> T {
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            USE_LEGACY.set(false);
        }
    }
    let _restore = Restore;
    USE_LEGACY.set(true);
    run()
}

fn legacy_sync(store: &SessionStore, opts: SyncOptions) {
    with_legacy(|| store.sync(opts).unwrap());
}

#[test]
fn first_acquisition_advances_across_cancellation_and_reopen() {
    for exact in [false, true] {
        let fixture = Fixture::new();
        let opts = fixture.options(exact);
        let mut previous_metadata = 0;
        for _ in 0..3 {
            let store = fixture.store("interrupted");
            cancel(&store, opts.clone(), 2);
            let state = checkpoint(&store, &fixture.path);
            assert!(state.metadata > previous_metadata, "{exact}: {state:?}");
            assert_eq!(state.records, 0, "{exact}: {state:?}");
            assert_eq!(state.events, 0);
            assert!(!state.completed);
            previous_metadata = state.metadata;
        }

        let store = fixture.store("interrupted");
        cancel(&store, opts.clone(), 4);
        let first = checkpoint(&store, &fixture.path);
        assert!(first.records > 0 && first.events > 0, "{exact}: {first:?}");
        assert!(!first.completed);
        let store = fixture.store("interrupted");
        cancel(&store, opts.clone(), 2);
        let second = checkpoint(&store, &fixture.path);
        assert!(
            second.records > first.records && second.events > first.events,
            "{exact}: {second:?}"
        );
        assert!(!second.completed);

        let report = store.sync(opts.clone()).unwrap();
        assert!(report.swept);
        let oracle = fixture.store("oracle");
        legacy_sync(&oracle, opts.clone());
        assert_same_evidence(&store, &oracle);

        // Finished, resumed and exact acquisition must all append the same
        // native record (including an equal-time event and its order state).
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&fixture.path)
            .unwrap();
        writeln!(
            file,
            "{}",
            json!({"type":"user","sessionId":SESSION,
            "uuid":"appended","timestamp":SAME_TIME,
            "message":{"role":"user","content":"appended"}})
        )
        .unwrap();
        store.sync(opts.clone()).unwrap();
        legacy_sync(&oracle, opts);
        assert_same_evidence(&store, &oracle);
    }
}

#[test]
fn first_acquisition_can_resume_a_cancelled_order_batch() {
    let fixture = Fixture::new();
    let store = fixture.store("order");
    let opts = fixture.options(true);
    for expected in [2_000, 4_000] {
        let token = StopToken::new();
        let observer = token.clone();
        AFTER_ORDER_COMMIT
            .with(|hook| *hook.borrow_mut() = Some(Box::new(move || observer.stop())));
        assert!(matches!(
            store.sync(opts.clone().stop(token)),
            Err(Error::Cancelled(_))
        ));

        let conn = Connection::open(store.db_path()).unwrap();
        let cursor = load_cursor(&conn, &locator_key(&fixture.path.to_string_lossy())).unwrap();
        let state = cursor.claude.unwrap().first_acquisition.unwrap();
        let position = state.order.unwrap();
        assert_eq!(position.last_rank, expected);
        assert!(!state.order_done);
        assert!(!checkpoint(&store, &fixture.path).completed);
    }
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn first_acquisition_resumes_after_append_then_truncation() {
    let fixture = Fixture::new();
    let opts = fixture.options(false);
    let store = fixture.store("interrupted");
    cancel(&store, opts.clone(), 7);
    let first = checkpoint(&store, &fixture.path);
    assert!(first.records > 0 && first.events > 0, "{first:?}");

    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&fixture.path)
        .unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"user","sessionId":SESSION,
        "uuid":"appended","timestamp":SAME_TIME,
        "message":{"role":"user","content":"appended"}})
    )
    .unwrap();
    drop(file);
    cancel(&store, opts.clone(), 3);
    let appended = checkpoint(&store, &fixture.path);
    assert!(appended.records > first.records, "{appended:?}");

    // Cut through the unacquired suffix. Bytes recorded before the cut
    // are still genuine historical events, but the old fold described a
    // length that no longer exists and must not certify this generation.
    let truncated = fs::read(&fixture.path)
        .unwrap()
        .split_inclusive(|byte| *byte == b'\n')
        .take(6_000)
        .map(<[u8]>::len)
        .sum::<usize>();
    fs::OpenOptions::new()
        .write(true)
        .open(&fixture.path)
        .unwrap()
        .set_len(truncated as u64)
        .unwrap();
    cancel(&store, opts.clone(), 2);
    let restarted = checkpoint(&store, &fixture.path);
    assert!(
        restarted.metadata > 0 && restarted.metadata < appended.metadata,
        "{restarted:?}"
    );
    assert_eq!(restarted.records, 0);
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn first_acquisition_restarts_after_a_process_exits_mid_transaction() {
    const CHILD_HOME: &str = "AI_HIST_TEST_CLAUDE_PROGRESS_CRASH_HOME";
    const EXITED_DURING_WRITE: i32 = 47;
    if let Some(home) = std::env::var_os(CHILD_HOME) {
        let home = PathBuf::from(home);
        let path = home.join(format!(".claude/projects/p/{SESSION}.jsonl"));
        let store = open_store(&home, "crash");
        let _stop = StopAtCommit::install(|| std::process::exit(EXITED_DURING_WRITE), 7);
        store.sync(options(&path, true)).unwrap();
        panic!("child reached full capture without crashing");
    }

    let fixture = Fixture::new();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name =
        format!("{module}::first_acquisition_restarts_after_a_process_exits_mid_transaction");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name])
        .env(CHILD_HOME, fixture.home.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(EXITED_DURING_WRITE));
    let store = fixture.store("crash");
    let before = checkpoint(&store, &fixture.path);
    assert!(before.records > 0 && before.events > 0, "{before:?}");
    assert!(!before.completed);
    let conn = Connection::open(store.db_path()).unwrap();
    let pending: i64 = conn
        .query_row("SELECT count(*) FROM claude_pending_order", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(
        pending, before.events,
        "the open SQL chunk must roll back with its order"
    );
    drop(conn);

    let opts = fixture.options(true);
    cancel(&store, opts.clone(), 2);
    let after_crash = checkpoint(&store, &fixture.path);
    assert!(after_crash.records > before.records, "{after_crash:?}");
    assert!(after_crash.events > before.events, "{after_crash:?}");
    assert!(!after_crash.completed);

    // Rotate to a new inode without losing the committed historical prefix.
    // The replacement retains all already acquired lines, with additional
    // records after them. No cursor for the old inode may certify the new one.
    let old_inode = Version::read(&fixture.path).unwrap().identity;
    let replacement = fixture.path.with_extension("replacement");
    fs::copy(&fixture.path, &replacement).unwrap();
    fs::File::open(&replacement)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    fs::rename(&replacement, &fixture.path).unwrap();
    #[cfg(unix)]
    assert_ne!(Version::read(&fixture.path).unwrap().identity, old_inode);
    #[cfg(not(unix))]
    let _ = old_inode;

    cancel(&store, opts.clone(), 2);
    let restarted = checkpoint(&store, &fixture.path);
    assert!(
        restarted.metadata > 0 && restarted.metadata < before.metadata,
        "{restarted:?}"
    );
    assert_eq!(restarted.records, 0);
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn first_acquisition_recovers_an_interrupted_older_sweep() {
    let fixture = Fixture::new();
    let opts = fixture.options(false);
    let store = fixture.store("legacy-interrupted");
    let after_metadata = std::rc::Rc::new(Cell::new(false));
    {
        let scanned = after_metadata.clone();
        let _stop = StopAtCommit::install(move || scanned.set(true), 1);
        let checks = Cell::new(0);
        let result = with_legacy(|| {
            with_capture_stop(
                move || {
                    if !after_metadata.get() {
                        return false;
                    }
                    checks.set(checks.get() + 1);
                    checks.get() > 2_100
                },
                || Ok(store.sync(opts.clone())),
            )
        });
        assert!(result.unwrap_err().is::<CaptureCancelled>());
    }
    let older = checkpoint(&store, &fixture.path);
    assert!(
        older.metadata > 0 && older.events > 0 && older.records == 0,
        "{older:?}"
    );
    cancel(&store, opts.clone(), 7);
    let current = checkpoint(&store, &fixture.path);
    assert!(current.records > 0, "{current:?}");
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn first_acquisition_preserves_inherited_session_order() {
    let fixture = Fixture::new();
    write_transcript(&fixture.path, LINES, "mixed");
    let opts = fixture.options(true);
    let store = fixture.store("mixed");
    cancel(&store, opts.clone(), 7);
    let state = checkpoint(&store, &fixture.path);
    assert!(state.records > 0 && state.events > 0, "{state:?}");
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

fn append_user(path: &Path, uid: &str, text: &str) {
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    writeln!(
        file,
        "{}",
        json!({
            "type":"user","sessionId":SESSION, "uuid":uid, "timestamp":SAME_TIME,
            "message":{"role":"user","content":text}
        })
    )
    .unwrap();
}

#[test]
fn first_acquisition_detects_a_middle_rewrite_followed_by_growth() {
    for exact in [false, true] {
        let fixture = Fixture::new();
        let opts = fixture.options(exact);
        let store = fixture.store("rewritten");
        cancel(&store, opts.clone(), 7);
        let before = checkpoint(&store, &fixture.path);
        let text = fs::read(&fixture.path).unwrap();
        let old = b"original 600 ";
        let offset = text
            .windows(old.len())
            .position(|bytes| bytes == old)
            .unwrap();
        assert!(offset as u64 > 2 * transcript_cursor::PREFIX_WINDOW_BYTES);
        assert!(before.records - offset as u64 > 2 * transcript_cursor::PREFIX_WINDOW_BYTES);
        let original = Version::read(&fixture.path).unwrap();
        {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .open(&fixture.path)
                .unwrap();
            file.seek(SeekFrom::Start(offset as u64)).unwrap();
            file.write_all(b"rewritten600 ").unwrap();
        }
        append_user(&fixture.path, "appended", "new suffix");
        let modified = Version::read(&fixture.path).unwrap();
        assert_eq!(original.identity, modified.identity);
        assert!(modified.size > original.size);
        let store = fixture.store("rewritten");
        store.sync(opts.clone()).unwrap();
        let oracle = fixture.store("oracle");
        legacy_sync(&oracle, opts);
        assert_same_evidence(&store, &oracle);
    }
}

#[test]
fn project_rewrite_preserves_a_colliding_flat_prompt_on_retry() {
    flat_prompt_survives_project_rewrite(true);
}

#[test]
fn same_size_project_rewrite_preserves_a_colliding_flat_prompt_on_retry() {
    flat_prompt_survives_project_rewrite(false);
}

fn flat_prompt_survives_project_rewrite(grow: bool) {
    let fixture = Fixture::new();
    let opts = fixture.options(false);
    let store = fixture.store("flat-collision");
    cancel(&store, opts.clone(), 7);
    let original = Version::read(&fixture.path).unwrap();
    let contents = fs::read_to_string(&fixture.path).unwrap();
    let offset = contents.find("original 600 ").unwrap();
    assert!(checkpoint(&store, &fixture.path).records > offset as u64);
    let line: Value = serde_json::from_str(contents.lines().nth(600).unwrap()).unwrap();
    let prompt = line["message"]["content"].as_str().unwrap();
    let flat = json!({
        "timestamp":parse_iso_ms(SAME_TIME).unwrap(), "display":prompt,
        "sessionId":"flat-log-origin", "project":"/independent-flat-project"
    });
    fs::write(
        fixture.home.path().join(".claude/history.jsonl"),
        format!("{flat}\n"),
    )
    .unwrap();
    overwrite(&fixture.path, offset, b"rewritten600 ");
    if grow {
        append_user(&fixture.path, "appended", "new suffix");
    }
    let rewritten = Version::read(&fixture.path).unwrap();
    assert_eq!(original.identity, rewritten.identity);
    assert_eq!(rewritten.size > original.size, grow);
    assert_ne!(original, rewritten);

    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts.clone());
    let expected = prompt_observation(&oracle, prompt);
    assert_eq!(expected.0, "flat-log-origin");
    assert_eq!(expected.1, "/independent-flat-project");
    for _ in 0..2 {
        store.sync(opts.clone()).unwrap();
        assert_eq!(prompt_observation(&store, prompt), expected);
        assert_same_evidence(&store, &oracle);
    }
}

fn prompt_observation(store: &SessionStore, prompt: &str) -> (String, String, String) {
    Connection::open(store.db_path())
        .unwrap()
        .query_row(
            "SELECT session_id,project,prompt_hash FROM history WHERE source='claude' AND prompt=?1",
            [prompt],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

fn overwrite(path: &Path, offset: usize, replacement: &[u8]) {
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset as u64)).unwrap();
    file.write_all(replacement).unwrap();
}

#[test]
fn a_large_undecodable_transcript_preserves_the_ordinary_sibling_walk() {
    let fixture = Fixture::new();
    let broken = fixture.path.with_file_name("000-broken.jsonl");
    let mut file = BufWriter::new(fs::File::create(&broken).unwrap());
    let mut line = vec![0xff; 2_048];
    line.push(b'\n');
    for _ in 0..4_200 {
        file.write_all(&line).unwrap();
    }
    drop(file);
    let healthy = fixture.path.with_file_name("zzz-healthy.jsonl");
    fs::rename(&fixture.path, &healthy).unwrap();

    let opts = fixture.options(false);
    let store = fixture.store("damaged");
    let token = StopToken::new();
    let stopped = token.clone();
    let name = broken.clone();
    transcript_cursor::set_before_commit_hook_for_test(Some(Box::new(move |path| {
        if path == name {
            stopped.stop();
        }
    })));
    let reset = StopAtCommit;
    let result = store.sync(opts.clone().stop(token));
    drop(reset);
    assert!(matches!(result, Err(Error::Cancelled(_))), "{result:?}");

    let result = store.sync(opts.clone());
    let oracle = fixture.store("oracle");
    let expected = with_legacy(|| oracle.sync(opts));
    assert_eq!(result.is_ok(), expected.is_ok());
    for report in [result.unwrap(), expected.unwrap()] {
        assert!(
            report
                .diagnostics
                .iter()
                .any(|diagnostic| { format!("{diagnostic:?}").contains("000-broken.jsonl") }),
            "{:?}",
            report.diagnostics
        );
    }
    assert!(evidence(&store).len() > 1_000);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn exact_first_acquisition_stays_shallow_across_reopen_and_order_cancellation() {
    let fixture = Fixture::new();
    let opts = fixture.options(true);
    let store = fixture.store("shallow");
    cancel(&store, opts.clone(), 7);
    let state = checkpoint(&store, &fixture.path);
    assert!(state.records > 0 && !state.completed, "{state:?}");
    drop(store);
    let reopened = fixture.store("shallow");
    assert!(!checkpoint(&reopened, &fixture.path).completed);
    let token = StopToken::new();
    let cancel = token.clone();
    AFTER_ORDER_COMMIT.with(|hook| *hook.borrow_mut() = Some(Box::new(move || cancel.stop())));
    let result = reopened.sync(opts.clone().stop(token));
    assert!(matches!(result, Err(Error::Cancelled(_))), "{result:?}");
    assert!(!checkpoint(&reopened, &fixture.path).completed);
    reopened.sync(opts).unwrap();
    assert!(checkpoint(&reopened, &fixture.path).completed);
}

#[test]
fn fresh_local_order_repair_is_bounded_and_resumable() {
    let fixture = Fixture::new();
    write_transcript(&fixture.path, LINES, "rank-repair");
    append_user(
        &fixture.path,
        "turn-0",
        "moved the first record into the large bucket",
    );
    let opts = fixture.options(true);
    let store = fixture.store("ranks");
    // One verifier unit, five clearing units, then an assigning unit.
    let mut bucket_size = 0;
    for phase in 0..7 {
        let token = StopToken::new();
        let cancel = token.clone();
        AFTER_ORDER_COMMIT.with(|hook| *hook.borrow_mut() = Some(Box::new(move || cancel.stop())));
        let report = store.sync(opts.clone().stop(token));
        assert!(matches!(report, Err(Error::Cancelled(_))), "{report:?}");
        let conn = Connection::open(store.db_path()).unwrap();
        let (total, unknown, duplicates): (i64, i64, i64) = conn
            .query_row(
                "SELECT count(*), count(*) FILTER (WHERE source_order IS NULL),
                count(source_order) - count(DISTINCT source_order)
             FROM session_events
             WHERE source='claude' AND ts_ms=(SELECT min(ts_ms) FROM session_events)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        if phase == 0 {
            bucket_size = total;
            assert!(bucket_size > 8_000 && bucket_size < 10_000);
        }
        assert_eq!(total, bucket_size);
        let expected = if phase < 6 {
            (phase * 2_000).min(bucket_size)
        } else {
            bucket_size - 2_000
        };
        assert_eq!(unknown, expected, "order phase {phase}");
        assert_eq!(duplicates, 0);
        assert!(!checkpoint(&store, &fixture.path).completed);
    }
    store.sync(opts.clone()).unwrap();
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

#[test]
fn metadata_restart_bounds_rank_writes_and_order_journal_cleanup() {
    let fixture = Fixture::new();
    write_transcript(&fixture.path, 8_400, "rank-repair");
    append_user(&fixture.path, "turn-0", "moved into the large bucket");
    let opts = fixture.options(true);
    let store = fixture.store("metadata-restart");
    cancel(&store, opts.clone(), 2);
    let initial = checkpoint(&store, &fixture.path);
    assert!(initial.metadata > 0 && initial.records == 0 && initial.events == 0);
    drop(store);

    let previous = Version::read(&fixture.path).unwrap();
    let contents = fs::read_to_string(&fixture.path).unwrap();
    let old = "rank-repair 600 ";
    let new = b"edited-rank 600 ";
    assert_eq!(old.len(), new.len());
    overwrite(&fixture.path, contents.find(old).unwrap(), new);
    let edited = Version::read(&fixture.path).unwrap();
    assert_eq!(previous.size, edited.size);
    assert_eq!(previous.identity, edited.identity);
    assert_ne!(previous, edited);

    let store = fixture.store("metadata-restart");
    let conn = Connection::open(store.db_path()).unwrap();
    conn.execute_batch(
        "CREATE TABLE order_repair_audit(writes INTEGER NOT NULL);
         INSERT INTO order_repair_audit VALUES (0);
         CREATE TRIGGER audit_rank_write AFTER UPDATE OF source_order ON session_events
         WHEN OLD.source_order IS NOT NEW.source_order
         BEGIN UPDATE order_repair_audit SET writes=writes+1; END;",
    )
    .unwrap();
    stop_at_order(&store, &opts, &AFTER_ORDER_COMMIT);
    let saved = load_cursor(&conn, &locator_key(&fixture.path.to_string_lossy())).unwrap();
    let saved = saved.claude.unwrap().first_acquisition.unwrap();
    assert!(saved.restarting);
    assert_eq!(saved.order_constrained, Some(false));

    let mut previous = order_repair_counts(&conn);
    assert!(previous.1 > 8_000);
    stop_at_order(&store, &opts, &BEFORE_ORDER_COMMIT);
    assert_eq!(order_repair_counts(&conn), previous);

    let mut rank_units = 0;
    let mut cleanup_units = 0;
    for _ in 0..20 {
        stop_at_order(&store, &opts, &AFTER_ORDER_COMMIT);
        let current = order_repair_counts(&conn);
        let rank_writes = current.0 - previous.0;
        let journal_deletes = previous.1 - current.1;
        assert!((0..=2_000).contains(&rank_writes));
        assert!((0..=2_000).contains(&journal_deletes));
        rank_units += usize::from(rank_writes > 0);
        cleanup_units += usize::from(journal_deletes > 0);
        assert!(!checkpoint(&store, &fixture.path).completed);
        previous = current;
        if current.1 == 0 {
            break;
        }
    }
    assert_eq!(previous.1, 0);
    assert!(rank_units >= 10 && cleanup_units >= 5);
    store.sync(opts.clone()).unwrap();
    assert!(checkpoint(&store, &fixture.path).completed);
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
}

fn stop_at_order(
    store: &SessionStore,
    opts: &SyncOptions,
    hook: &'static std::thread::LocalKey<OrderHook>,
) {
    let token = StopToken::new();
    let cancel = token.clone();
    hook.with(|slot| *slot.borrow_mut() = Some(Box::new(move || cancel.stop())));
    let report = store.sync(opts.clone().stop(token));
    assert!(matches!(report, Err(Error::Cancelled(_))), "{report:?}");
}

fn order_repair_counts(conn: &Connection) -> (i64, i64) {
    conn.query_row(
        "SELECT writes,(SELECT count(*) FROM claude_pending_order) FROM order_repair_audit",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

#[test]
fn identity_fallback_drains_its_journal_across_cancellation_and_reopen() {
    let fixture = identity_fallback_fixture();
    let opts = fixture.options(true);
    let store = fixture.store("abandon");
    cancel(&store, opts.clone(), 8);
    let initial = checkpoint(&store, &fixture.path);
    assert_eq!(initial.events, 4_000);
    assert!(!initial.completed);
    let conn = Connection::open(store.db_path()).unwrap();
    audit_abandonment(&conn);
    assert_eq!(abandonment_counts(&conn), (0, 4_000, 4_000));
    append_inherited(&fixture);

    stop_at_order(&store, &opts, &BEFORE_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (0, 4_000, 4_000));
    stop_at_order(&store, &opts, &AFTER_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (2_000, 2_000, 4_000));
    let key = locator_key(fixture.path.to_str().unwrap());
    let saved = load_cursor(&conn, &key).unwrap().claude.unwrap();
    assert_eq!(
        saved.first_acquisition.unwrap().abandonment,
        Some(abandon::Reason::Fallback)
    );
    drop((conn, store));

    let store = fixture.store("abandon");
    let conn = Connection::open(store.db_path()).unwrap();
    stop_at_order(&store, &opts, &AFTER_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (4_000, 0, 4_000));
    assert!(load_cursor(&conn, &key).unwrap().claude.is_some());
    let held = checkpoint(&store, &fixture.path);
    assert_eq!(held.events, initial.events);
    assert_eq!(held.records, initial.records);
    assert!(!held.completed);

    store.sync(opts.clone()).unwrap();
    assert_eq!(abandonment_counts(&conn), (4_000, 0, 0));
    assert!(load_cursor(&conn, &key).unwrap().claude.is_none());
    assert!(checkpoint(&store, &fixture.path).completed);
    let oracle = fixture.store("oracle");
    legacy_sync(&oracle, opts);
    assert_same_evidence(&store, &oracle);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM session_events WHERE source='claude' AND session_id='inherited-late'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        1
    );
}

#[test]
fn missing_transcript_retirement_resumes_and_preserves_flat_prompt_ownership() {
    let fixture = identity_fallback_fixture();
    let exact = fixture.options(true);
    let store = fixture.store("retire");
    cancel(&store, exact.clone(), 8);
    let conn = Connection::open(store.db_path()).unwrap();
    audit_abandonment(&conn);
    append_inherited(&fixture);
    stop_at_order(&store, &exact, &AFTER_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (2_000, 2_000, 4_000));
    let locator = fixture.path.to_str().unwrap();
    assert!(transcript_cursor::forget_locator(&conn, "claude", locator).is_err());
    assert!(locator_removals(&conn).is_empty());
    drop((conn, store));

    let moved = fixture.home.path().join("parked.jsonl");
    fs::rename(&fixture.path, &moved).unwrap();
    let contents = fs::read_to_string(&moved).unwrap();
    let line: Value = serde_json::from_str(contents.lines().nth(600).unwrap()).unwrap();
    let prompt = line["message"]["content"].as_str().unwrap();
    let flat = json!({
        "timestamp":parse_iso_ms(SAME_TIME).unwrap(), "display":prompt,
        "sessionId":"flat-log-origin", "project":"/independent-flat-project"
    });
    fs::write(
        fixture.home.path().join(".claude/history.jsonl"),
        format!("{flat}\n"),
    )
    .unwrap();
    let ordinary = fixture.options(false);
    let store = fixture.store("retire");
    let conn = Connection::open(store.db_path()).unwrap();

    stop_at_order(&store, &ordinary, &BEFORE_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (2_000, 2_000, 4_000));
    assert!(locator_removals(&conn).is_empty());
    stop_at_order(&store, &ordinary, &AFTER_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (4_000, 0, 4_000));
    stop_at_order(&store, &ordinary, &AFTER_ABANDON_COMMIT);
    assert_eq!(abandonment_counts(&conn), (4_000, 0, 2_000));
    assert!(locator_removals(&conn).is_empty());
    assert!(transcript_cursor::locator_cursor_exists(&conn, "claude", &fixture.path).unwrap());
    drop((conn, store));

    let store = fixture.store("retire");
    let conn = Connection::open(store.db_path()).unwrap();
    let oracle = fixture.store("retire-oracle");
    legacy_sync(&oracle, ordinary.clone());
    let expected_prompt = prompt_observation(&oracle, prompt);
    assert_eq!(expected_prompt.0, "flat-log-origin");
    assert_eq!(expected_prompt.1, "/independent-flat-project");
    store.sync(ordinary.clone()).unwrap();
    assert_eq!(abandonment_counts(&conn), (4_000, 0, 0));
    assert_eq!(locator_removals(&conn), [(0, 0, 0)]);
    assert_eq!(prompt_observation(&store, prompt), expected_prompt);
    let retained = evidence(&store);
    store.sync(ordinary).unwrap();
    assert_eq!(locator_removals(&conn), [(0, 0, 0)]);
    assert_eq!(prompt_observation(&store, prompt), expected_prompt);
    assert_eq!(evidence(&store), retained);
}

fn identity_fallback_fixture() -> Fixture {
    let fixture = Fixture::new();
    let payload = "x".repeat(920);
    let mut writer = BufWriter::new(fs::File::create(&fixture.path).unwrap());
    for n in 0..LINES {
        writeln!(
            writer,
            "{}",
            json!({
                "type":"user", "sessionId":SESSION, "uuid":format!("turn-{n}"),
                "timestamp":SAME_TIME,
                "message":{"role":"user","content":format!("original {n} {payload}")}
            })
        )
        .unwrap();
    }
    fixture
}

fn append_inherited(fixture: &Fixture) {
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&fixture.path)
            .unwrap(),
        "{}",
        json!({
            "type":"user", "sessionId":"inherited-late", "uuid":"inherited-turn",
            "timestamp":SAME_TIME, "message":{"role":"user","content":"inherited prompt"}
        }),
    )
    .unwrap();
}

fn audit_abandonment(conn: &Connection) {
    conn.execute_batch(
        "CREATE TABLE abandonment_audit(deleted INTEGER NOT NULL);
         INSERT INTO abandonment_audit VALUES(0);
         CREATE TRIGGER audit_order_delete AFTER DELETE ON claude_pending_order
         BEGIN UPDATE abandonment_audit SET deleted=deleted+1; END;
         CREATE TABLE locator_retirement(ranks INTEGER, prompts INTEGER, flat INTEGER);
         CREATE TRIGGER audit_locator_delete BEFORE DELETE ON transcript_cursors
         WHEN OLD.source='claude'
         BEGIN
             INSERT INTO locator_retirement VALUES(
                 (SELECT count(*) FROM claude_pending_order WHERE locator=OLD.locator),
                 (SELECT count(*) FROM claude_project_prompts WHERE locator=OLD.locator),
                 (SELECT count(*) FROM claude_pending_flat_prompts JOIN claude_project_prompts USING(history_id) WHERE locator=OLD.locator));
         END;",
    )
    .unwrap();
}

fn locator_removals(conn: &Connection) -> Vec<(i64, i64, i64)> {
    conn.prepare("SELECT ranks,prompts,flat FROM locator_retirement")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn abandonment_counts(conn: &Connection) -> (i64, i64, i64) {
    conn.query_row(
        "SELECT deleted,(SELECT count(*) FROM claude_pending_order),
                       (SELECT count(*) FROM claude_project_prompts WHERE locator IS NOT NULL) FROM abandonment_audit",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .unwrap()
}

mod recovery;
mod timing;
