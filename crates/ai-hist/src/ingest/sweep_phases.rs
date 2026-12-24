//! Which local sources one sweep reads, and the per-source phases it runs.
//!
//! A full sweep walks every provider. A live watch used to run one for every
//! filesystem event — a Claude session appending every couple of seconds
//! re-walked Codex, Cursor, Grok, Muse, OpenCode and Devin each time. A [`SweepScope`] names the sources an event actually fell
//! under, and the sweep runs only their phases.
//!
//! What a scoped sweep must never do is claim more than it read. The stored
//! source fingerprint and destination marker are statements about *every*
//! source, so a scoped sweep neither consults nor writes them: the next
//! unforced full sweep still compares against the last full one and sees
//! whatever moved in the sources the scoped sweep left alone. Everything a
//! phase stores — cursors, stamps, per-source generations — belongs to its own
//! source, so running only some phases leaves the others' state exactly as the
//! last sweep that ran them left it.

use super::*;
use crate::providers::{sweep_adapter, Sweep, SweepContext};

pub(crate) mod lifecycle;

/// The single files a sweep reads that no discovery adapter enumerates: the
/// flat per-harness logs, Codex's thread-name index, and the stores the
/// lifecycle pass reads. Each is one stat in the sweep's fingerprint, so a
/// change confined to one of them still runs the sweep.
pub(super) fn sweep_only_paths(roots: &crate::ProviderRoots) -> Option<Vec<PathBuf>> {
    let mut paths = vec![
        roots.claude.join("history.jsonl"),
        roots.codex.join("history.jsonl"),
        codex_thread_names::session_index_path(&roots.codex),
        grok_unified_log_path(&roots.grok),
    ];
    paths.extend(lifecycle::store_paths(roots)?);
    Some(paths)
}

/// The lifecycle stores the fingerprint counts by a stamp of their facts
/// rather than of their file, as fingerprint inputs.
pub(super) fn sweep_only_stamped(roots: &crate::ProviderRoots) -> Vec<Candidate> {
    let input = |(locator, stamp)| Candidate {
        source: "sweep",
        locator,
        session_id: None,
        recency_hint_ms: None,
        stamp,
    };
    lifecycle::store_stamps(roots)
        .into_iter()
        .map(input)
        .collect()
}

/// What the sealed fingerprint is replaced with when a sweep that cannot
/// seal one changed what it vouches for. No real fingerprint equals it, so
/// the next full sweep runs and seals again.
const UNSEALED: &str = "unsealed:lifecycle";

fn unseal(state: &mut Map<String, Value>) {
    if state.contains_key(super::SOURCE_FINGERPRINT_KEY) {
        state.insert(
            super::SOURCE_FINGERPRINT_KEY.to_string(),
            Value::from(UNSEALED),
        );
    }
}

/// The local sources a sweep reads. `None` is every one of them.
///
/// `paths` narrows a source to the transcripts under those paths. `None`
/// walks each included source the way a full sweep does, which is also what
/// an event the loop could not place under a file asks for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SweepScope {
    only: Option<Vec<&'static str>>,
    paths: Option<super::path_scope::PathScope>,
}

impl SweepScope {
    pub(super) fn note_missing_configured_roots(&self, roots: &crate::ProviderRoots) {
        if roots.use_env_roots {
            for (source, var, root) in [
                ("claude", "CLAUDE_CONFIG_DIR", &roots.claude),
                ("codex", "CODEX_HOME", &roots.codex),
                ("grok", "GROK_HOME", &roots.grok),
            ] {
                if self.includes(source)
                    && std::env::var_os(var)
                        .is_some_and(|value| !value.to_string_lossy().trim().is_empty())
                    && !root.exists()
                {
                    sync_note!(
                        "  [{var}] configured root not found: {} (skipped)",
                        root.display()
                    );
                }
            }
        }
    }

    /// Every local source: a full sweep.
    pub(crate) fn everything() -> Self {
        Self::default()
    }

    /// Only these sources, by their ledger names. A name this build does not
    /// know reads nothing; an empty list is a sweep that reads nothing.
    pub(crate) fn only<'a>(sources: impl IntoIterator<Item = &'a str>) -> Self {
        let mut only: Vec<&'static str> = sources
            .into_iter()
            .filter_map(|source| {
                crate::store::SOURCE_CHOICES
                    .iter()
                    .copied()
                    .find(|known| *known == source)
            })
            .collect();
        only.sort_unstable();
        only.dedup();
        Self {
            only: Some(only),
            paths: None,
        }
    }

    /// Keep reading `sources`, and only the transcripts under `paths`.
    pub(crate) fn with_paths(mut self, paths: Option<super::path_scope::PathScope>) -> Self {
        self.paths = paths;
        self
    }

    /// The changed paths, when this tick has them.
    pub(crate) fn paths(&self) -> Option<&super::path_scope::PathScope> {
        self.paths.as_ref()
    }

    /// Whether this is a full sweep.
    pub(crate) fn is_everything(&self) -> bool {
        self.only.is_none() && self.paths.is_none()
    }

    /// Whether the sweep reads `source`.
    pub(crate) fn includes(&self, source: &str) -> bool {
        self.only.as_ref().is_none_or(|only| only.contains(&source))
    }

    /// Whether a scoped sweep has no phase to run at all: an empty list, or
    /// only names this build does not know.
    pub(crate) fn reads_nothing(&self) -> bool {
        !crate::store::SOURCE_CHOICES
            .iter()
            .any(|source| self.includes(source))
    }
}

/// The sweep's shallow discovery pass over `providers`, the in-scope ones.
///
/// Discovery fails outright when every provider it was handed fails, which
/// for a full sweep means no provider on the machine could enumerate. A
/// scoped sweep hands it only its own providers — often one — so the same
/// rule would turn one adapter's hiccup into a failed tick, where a full
/// sweep records it as a diagnostic beside the adapters that did enumerate.
/// A scoped sweep keeps it the diagnostic it is in a full sweep; the sweep
/// still notes it as an unread source.
pub(super) fn discover_for_sweep(
    env: &DiscoveryEnv<'_>,
    providers: &[Box<dyn ShallowSessionProvider>],
    scope: &SweepScope,
) -> Result<DiscoverySummary> {
    match discover::discover_sessions_for_sweep(env, &DiscoverOptions::default(), providers) {
        Err(error) if !scope.is_everything() => error
            .downcast::<AllProvidersFailed>()
            .map(|failed| failed.summary),
        result => result,
    }
}

/// Count history only when its total will actually be printed.
pub(super) fn note_total(conn: &Connection) -> Result<()> {
    sync_note!(
        "  Total: {} entries",
        conn.query_row("SELECT COUNT(*) FROM history", [], |row| row
            .get::<_, i64>(0))?
    );
    Ok(())
}

/// One sweep's per-source phases and the state they share. Each phase
/// reports its own outcome through `report`, checkpoints `state` when it
/// advanced it, and adds what it inserted to `inserted`.
pub(super) struct SweepPhases<'s, 'c> {
    pub(super) conn: &'s Connection,
    pub(super) state: &'s mut Map<String, Value>,
    pub(super) roots: &'s crate::ProviderRoots,
    pub(super) repairs: &'s SweepRepairs,
    pub(super) coverage: &'s mut SweepCoverage,
    pub(super) report: &'s mut SyncSourceReport,
    pub(super) checkpoints: &'s mut SweepCheckpoints<'c>,
    pub(super) inserted: usize,
}

impl SweepPhases<'_, '_> {
    /// Run uncatalogued sources first, then every remaining source in registry
    /// order. A new adapter therefore gets its first row before a large
    /// backlog in an established source can delay it.
    pub(super) fn run(&mut self, scope: &SweepScope) -> Result<()> {
        for source in source_order(self.conn, scope)? {
            self.run_source(source, scope)?;
            // After the phase, so the rows its facts describe exist.
            let full = scope.paths().is_none();
            let pass = lifecycle::apply_for_source(self.conn, self.state, self.roots, source, full);
            // A sweep that is not a full one cannot seal the fingerprint, and
            // the one already sealed says the catalog holds what the stores
            // held then. Facts it has just changed break that: a flag put
            // back to its old value (a chat archived, then unarchived) would
            // match the sealed fingerprint and never be read again.
            if pass.changed && *scope != SweepScope::everything() {
                unseal(self.state);
                self.checkpoints.save(self.state);
            } else if pass.checkpoint {
                self.checkpoints.save(self.state);
            }
            // Its stores are in the fingerprint; sealing it over a store that
            // was not read would skip the sweep that retries the read.
            if pass.unread {
                self.coverage.note_unread();
            }
        }
        check_capture_cancelled()
    }

    fn run_source(&mut self, source: &'static str, scope: &SweepScope) -> Result<()> {
        let Some(adapter) = sweep_adapter(source) else {
            return Ok(());
        };
        let paths = scope.paths();
        let ctx = SweepContext {
            conn: self.conn,
            state: self.state,
            roots: self.roots,
            repairs: self.repairs,
            paths,
        };
        let result = match adapter.sweep {
            Sweep::Snapshot(run) => {
                check_capture_cancelled()?;
                run(ctx).map(|pass| {
                    if pass.unread > 0 {
                        self.coverage.note_unread();
                    }
                    pass.inserted
                })
            }
            Sweep::Parser(run) => {
                capture_progress(source, 0, None);
                check_capture_cancelled()?;
                run(ctx, self.coverage)
            }
            // Each phase owns its progress, cancellation and checkpoint boundary.
            Sweep::Phased(run) => return run(self, paths),
        };
        self.counted(source, result);
        Ok(())
    }

    /// Count a phase that returns rows inserted, checkpointing its state.
    pub(super) fn counted(&mut self, source: &str, result: Result<usize>) {
        if let Some(inserted) = self.report.capture(source, result) {
            self.inserted += inserted;
            self.checkpoints.save(self.state);
        }
    }
}

fn source_order(conn: &Connection, scope: &SweepScope) -> Result<Vec<&'static str>> {
    let occupied: HashSet<String> = conn
        .prepare("SELECT DISTINCT source FROM sessions")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let (mut fresh, known): (Vec<_>, Vec<_>) = crate::store::SOURCE_CHOICES
        .iter()
        .copied()
        .filter(|source| scope.includes(source))
        .partition(|source| !occupied.contains(*source));
    fresh.extend(known);
    Ok(fresh)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_names_only_sources_this_build_knows() {
        let scope = SweepScope::only(["codex", "claude", "codex", "nonsense"]);
        assert_eq!(scope, SweepScope::only(["claude", "codex"]));
        assert!(scope.includes("claude") && !scope.includes("devin"));
        assert!(!scope.is_everything() && !scope.reads_nothing());
        assert!(SweepScope::everything().includes("devin"));
        assert!(SweepScope::only([]).reads_nothing());
        assert!(SweepScope::only(["trajectory"]).reads_nothing());
    }

    #[test]
    fn every_local_source_has_exactly_one_phase() {
        for source in crate::store::SOURCE_CHOICES {
            // Capy transcripts are uploaded to hosted History. This computer
            // has no files for a sweep to read.
            assert_eq!(
                sweep_adapter(source).is_some(),
                *source != "capy",
                "unexpected sweep registration for {source}"
            );
        }
    }

    #[test]
    fn sources_without_catalog_rows_run_before_registry_order() {
        let conn = Connection::open_in_memory().unwrap();
        crate::init_db(&conn).unwrap();
        conn.execute(
            "INSERT INTO sessions (source, session_id, discovery_state) VALUES ('claude', 'known', 'full')",
            [],
        )
        .unwrap();
        let order = source_order(&conn, &SweepScope::everything()).unwrap();
        assert_eq!(order.last(), Some(&"claude"));
        assert_eq!(order[..order.len() - 1], crate::store::SOURCE_CHOICES[1..]);
    }

    fn append(path: &Path, line: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        std::io::Write::write_all(&mut file, format!("{line}\n").as_bytes()).unwrap();
    }

    fn history_rows(conn: &Connection, source: &str) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM history WHERE source = ?1",
            [source],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn stored_state(db: &Path) -> Map<String, Value> {
        let state = fs::read_to_string(db.parent().unwrap().join(".sync-state.json")).unwrap();
        serde_json::from_str(&state).unwrap()
    }

    struct Fixture {
        _home: tempfile::TempDir,
        db: PathBuf,
        roots: crate::ProviderRoots,
        claude_log: PathBuf,
        codex_log: PathBuf,
        conn: Connection,
    }

    fn fixture() -> Fixture {
        let home = tempfile::tempdir().unwrap();
        let db = home.path().join("store/ai-history.db");
        fs::create_dir_all(db.parent().unwrap()).unwrap();
        let roots = crate::ProviderRoots::from_home(
            home.path().to_path_buf(),
            home.path().join("opencode.db"),
        );
        let claude_log = roots.claude.join("history.jsonl");
        let codex_log = roots.codex.join("history.jsonl");
        append(
            &claude_log,
            r#"{"display":"first claude prompt","sessionId":"c-1","timestamp":1}"#,
        );
        append(
            &codex_log,
            r#"{"session_id":"x-1","ts":1.0,"text":"first codex prompt"}"#,
        );
        let conn = crate::open_db(&db).unwrap();
        Fixture {
            _home: home,
            db,
            roots,
            claude_log,
            codex_log,
            conn,
        }
    }

    #[test]
    fn claude_history_is_checkpointed_before_metadata_can_be_cancelled() {
        use std::{cell::RefCell, rc::Rc};
        let mut f = fixture();
        let scope = SweepScope::only(["claude"]);
        let progress = Rc::new(RefCell::new(Vec::new()));
        let observed = progress.clone();
        let stop = progress.clone();
        let error = with_capture_observer(
            move |p| observed.borrow_mut().push(p.source),
            || {
                with_capture_stop(
                    move || stop.borrow().last().is_some_and(|s| s == "claude"),
                    || sync_basic(&mut f.conn, &f.db, &f.roots, true, &scope),
                )
            },
        )
        .unwrap_err();
        assert!(error.is::<CaptureCancelled>());
        assert_eq!(*progress.borrow(), ["claude-history", "claude"]);
        assert_eq!(history_rows(&f.conn, "claude"), 1);
        assert_eq!(
            stored_state(&f.db)["claude"]["offset"],
            fs::metadata(f.claude_log).unwrap().len()
        );
    }

    #[test]
    fn claude_reports_history_and_metadata_failures_independently() {
        let f = fixture();
        // Make the log unreadable and the transcript cursor lookup fail.
        fs::remove_file(&f.claude_log).unwrap();
        fs::create_dir(&f.claude_log).unwrap();
        fs::create_dir(f.roots.claude.join("projects")).unwrap();
        f.conn
            .execute_batch("DROP TABLE transcript_cursors")
            .unwrap();
        let mut report = SyncSourceReport::new(&f.db);
        let path = f.db.with_file_name(".sync-state.json");
        let mut state = Map::new();
        let mut checkpoints = SweepCheckpoints::new(&path, &state, None);
        SweepPhases {
            conn: &f.conn,
            state: &mut state,
            roots: &f.roots,
            repairs: &SweepRepairs::default(),
            coverage: &mut SweepCoverage::default(),
            report: &mut report,
            checkpoints: &mut checkpoints,
            inserted: 0,
        }
        .run_source("claude", &SweepScope::everything())
        .unwrap();
        assert_eq!(report.succeeded, 0);
        let keys: Vec<_> = report.failures.iter().map(|f| f.source.as_str()).collect();
        assert_eq!(keys, ["claude", "claude-metadata"]);
    }

    /// A scoped sweep reads its sources and nothing else, and leaves every
    /// statement about the other sources — their cursors, the fingerprint
    /// and the destination marker the last full sweep stored — exactly where
    /// that sweep left them, so the next unforced full sweep still sees what
    /// moved in them.
    #[test]
    fn a_scoped_sweep_reads_only_its_sources_and_leaves_the_full_stamp() {
        let mut f = fixture();
        assert!(sync_basic(
            &mut f.conn,
            &f.db,
            &f.roots,
            false,
            &SweepScope::everything()
        )
        .unwrap());
        let stamped = stored_state(&f.db);
        assert!(stamped.contains_key(SOURCE_FINGERPRINT_KEY));
        append(
            &f.claude_log,
            r#"{"display":"second claude prompt","sessionId":"c-1","timestamp":2}"#,
        );
        append(
            &f.codex_log,
            r#"{"session_id":"x-1","ts":2.0,"text":"second codex prompt"}"#,
        );

        let claude_only = SweepScope::only(["claude"]);
        assert!(sync_basic(&mut f.conn, &f.db, &f.roots, true, &claude_only).unwrap());
        assert_eq!(history_rows(&f.conn, "claude"), 2);
        assert_eq!(history_rows(&f.conn, "codex"), 1, "codex was not read");
        let after = stored_state(&f.db);
        for key in [
            SOURCE_FINGERPRINT_KEY,
            DESTINATION_GENERATION_KEY,
            DESTINATION_HEAD_KEY,
            "codex",
        ] {
            assert_eq!(after.get(key), stamped.get(key), "{key} moved");
        }
        assert_ne!(after.get("claude"), stamped.get("claude"));

        // The full sweep's stamp still describes the sources before both
        // appends, so an unforced full sweep cannot skip the codex one.
        assert!(sync_basic(
            &mut f.conn,
            &f.db,
            &f.roots,
            false,
            &SweepScope::everything()
        )
        .unwrap());
        assert_eq!(history_rows(&f.conn, "codex"), 2);
        assert!(!sync_basic(
            &mut f.conn,
            &f.db,
            &f.roots,
            false,
            &SweepScope::everything()
        )
        .unwrap());
    }

    #[test]
    fn a_scope_with_no_local_source_reads_nothing() {
        let mut f = fixture();
        for scope in [SweepScope::only([]), SweepScope::only(["trajectory"])] {
            assert!(!sync_basic(&mut f.conn, &f.db, &f.roots, true, &scope).unwrap());
        }
        assert_eq!(history_rows(&f.conn, "claude"), 0);
        assert!(!f.db.parent().unwrap().join(".sync-state.json").exists());
    }

    /// One in-scope adapter failing is a diagnostic, as it is in a full
    /// sweep; every adapter of a full sweep failing is still an error.
    #[test]
    fn a_scoped_sweeps_lone_failing_adapter_is_a_diagnostic_not_an_error() {
        let home = tempfile::tempdir().unwrap();
        fs::write(home.path().join("opencode.db"), "definitely not sqlite").unwrap();
        let conn = crate::open_db(&home.path().join("store.db")).unwrap();
        let roots = crate::ProviderRoots::from_home(
            home.path().to_path_buf(),
            home.path().join("opencode.db"),
        );
        let env = DiscoveryEnv::with_provider_roots(&conn, roots);
        let mut failing = shallow_providers();
        failing.retain(|provider| provider.source() == "opencode");

        let scoped = discover_for_sweep(&env, &failing, &SweepScope::only(["opencode"])).unwrap();
        assert_eq!(scoped.diagnostics.len(), 1);
        assert_eq!(scoped.diagnostics[0].source, "opencode");

        let error = discover_for_sweep(&env, &failing, &SweepScope::everything()).unwrap_err();
        assert!(error.is::<AllProvidersFailed>(), "{error:#}");
    }

    /// The tick the finding was about: a Claude event tick whose Claude
    /// discovery fails still completes, with the failure recorded as an
    /// unread source rather than a failed sweep.
    #[cfg(unix)]
    #[test]
    fn a_claude_tick_survives_a_claude_discovery_failure() {
        let mut f = fixture();
        // A projects directory this process may not list: the transcript
        // walk and Claude discovery both fail to enumerate it, while the
        // prompt log beside it still reads.
        let projects = f.roots.claude.join("projects");
        fs::create_dir_all(projects.join("app")).unwrap();
        let unlistable = std::os::unix::fs::PermissionsExt::from_mode(0o000);
        fs::set_permissions(&projects, unlistable).unwrap();
        struct Relist(PathBuf);
        impl Drop for Relist {
            fn drop(&mut self) {
                let listable = std::os::unix::fs::PermissionsExt::from_mode(0o755);
                let _ = fs::set_permissions(&self.0, listable);
            }
        }
        let _relist = Relist(projects.clone());
        // A process that may read past the mode (root, or a capability such
        // as CAP_DAC_READ_SEARCH) has no failure to survive here: the test
        // would fail for the wrong reason, so it stands aside.
        if fs::read_dir(&projects).is_ok() {
            eprintln!("skipped: this process can list a mode 000 directory");
            return;
        }
        append(
            &f.claude_log,
            r#"{"display":"second claude prompt","sessionId":"c-1","timestamp":2}"#,
        );
        let claude_only = SweepScope::only(["claude"]);
        let env = DiscoveryEnv::with_provider_roots(&f.conn, f.roots.clone());
        let mut claude = shallow_providers();
        claude.retain(|provider| provider.source() == "claude");
        let discovered = discover_for_sweep(&env, &claude, &claude_only).unwrap();
        assert_eq!(
            discovered.diagnostics.len(),
            1,
            "{:?}",
            discovered.diagnostics
        );

        assert!(sync_basic(&mut f.conn, &f.db, &f.roots, true, &claude_only).unwrap());
        assert_eq!(history_rows(&f.conn, "claude"), 2);
    }
}
