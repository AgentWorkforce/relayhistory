use ai_hist::{
    default_db_path, import_json, insert_history, latest_resumable_match, normalize_tag_name,
    open_db, open_db_readonly, prompt_hash, recent, resume_command, schema_is_current, search,
    session, session_events, session_file_edits, session_markers_page, session_tool_calls,
    session_usage_summary, untag_session, HistoryEntry, ProjectGrouping, QueryFilter,
    SessionEvidenceCursor, SessionMarkerPage, SessionUsageSummary,
    SESSION_EVIDENCE_CONTRACT_VERSION, SESSION_USAGE_CONTRACT_VERSION, SOURCE_CHOICES,
};
pub use ai_hist::{SessionLocation, SessionScope};
use anyhow::{Context, Result};
use chrono::{Local, TimeZone};
use clap::{Args, Parser, Subcommand};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ai_hist::diagnostics::{
    compact_database, doctor_report, human_bytes, CompactReport, DoctorReport,
};
use ai_hist::git_helpers::*;
use ai_hist::history_search::{search_all, SearchRole};
use ai_hist::paths::{default_opencode_db_path, home_dir};
use ai_hist::{discover, remote, *};
mod early_command;
mod export;
mod history_entries;
mod import;
use history_entries::{get_entry, load_sqlite_entries, query_entries, row_to_entry};
mod retention_cli;
mod search_output;
use import::import_history;
use search_output::print_search_rows;

use export::export_history;
#[cfg(test)]
use export::{
    install_sqlite_export, parked_sidecar, persist_export, sqlite_sidecar, DEFAULT_SQLITE_EXPORT,
};
mod cli_args;
mod doctor_watch_cmd;
mod git_cmd;
mod query_cmd;
mod sessions_cmd;
mod stats_pack_cmd;
mod tags_cmd;
use cli_args::{
    is_read_only, Cli, Command, LinkAction, SessionScopeArgs, SessionsAction, SetupAction,
};
use doctor_watch_cmd::*;
use git_cmd::*;
use query_cmd::*;
use sessions_cmd::*;
use stats_pack_cmd::*;
use tags_cmd::*;

/// A non-contending handle for this command, or `None` to open writably.
///
/// `None` covers three cases: the command writes, the database does not exist
/// yet, or its schema predates this build. That last one matters because a
/// read-only handle skips `init_db`: serving queries over a database missing
/// tables `init_db` would have added turns a silent migration into `no such
/// table` on the user's first search.
fn read_only_connection(command: &Command, db_path: &Path) -> Option<Connection> {
    if !is_read_only(command) || !db_path.exists() {
        return None;
    }
    let conn = open_db_readonly(db_path).ok()?;
    match schema_is_current(&conn) {
        Ok(true) => Some(conn),
        _ => None,
    }
}

fn resolve_connectors(cli: &Cli) -> Result<remote::SourceConnectorSelection> {
    if cli.no_source_connectors {
        remote::SourceConnectorSelection::new(Vec::new())
    } else if cli.source_connectors.is_empty() {
        Ok(remote::SourceConnectorSelection::default())
    } else {
        remote::SourceConnectorSelection::new(cli.source_connectors.clone())
    }
}

/// CLI entry point. `src/main.rs` is a thin wrapper that calls this so the same
/// code is available as a library (for the napi binding).
pub fn run() -> Result<()> {
    let cli = Cli::parse();
    let connectors = resolve_connectors(&cli)?;
    let db_path = cli.db.unwrap_or_else(default_db_path);
    if early_command::run(&cli.command, &db_path, &connectors)?.is_some() {
        return Ok(());
    }
    let conn = match read_only_connection(&cli.command, &db_path) {
        Some(conn) => conn,
        None => open_db(&db_path)?,
    };
    dispatch_command(cli.command, &conn, &db_path, &connectors)
}

fn dispatch_command(
    command: Command,
    conn: &Connection,
    db_path: &Path,
    connectors: &remote::SourceConnectorSelection,
) -> Result<()> {
    match command {
        Command::Search {
            scope,
            query,
            source,
            project,
            tag,
            role,
            agent,
            human,
            since_ms,
            until_ms,
            after_ms,
            after_id,
            after_match_source,
            limit,
            fts,
            json,
        } => run_search(
            conn,
            SearchRequest {
                scope,
                query,
                source,
                project,
                tag,
                role,
                agent,
                human,
                since_ms,
                until_ms,
                after_ms,
                after_id,
                after_match_source,
                limit,
                fts,
                json,
            },
        ),
        Command::Recent {
            scope,
            n,
            source,
            project,
            tag,
            since_ms,
            until_ms,
            after_ms,
            after_id,
            json,
        } => run_recent(
            conn,
            RecentRequest {
                scope,
                n,
                source,
                project,
                tag,
                since_ms,
                until_ms,
                after_ms,
                after_id,
                json,
            },
        ),
        Command::Session {
            session_id,
            source,
            tag,
            full,
            json,
        } => run_session(conn, session_id, source, tag, full, json),
        Command::Events {
            session_id,
            source,
            width,
            json,
        } => run_events(conn, session_id, source, width, json),
        Command::Show { id, json } => show_entry(conn, id, json),
        Command::Context { id, window } => show_context(conn, id, window),
        Command::Doctor { json } => doctor(db_path, json),
        Command::Pack {
            scope,
            query,
            source,
            project,
            tag,
            limit,
            tokens,
            fts,
            json,
        } => {
            validate_source(source.as_deref())?;
            pack_entries(
                conn,
                query,
                QueryFilter {
                    scope: scope.resolve(),
                    source,
                    project,
                    tag,
                    limit,
                    ..Default::default()
                },
                tokens,
                fts,
                json,
            )
        }
        Command::Stats {
            scope,
            tag,
            by_cwd,
            json,
        } => {
            let grouping = if by_cwd {
                ProjectGrouping::Cwd
            } else {
                ProjectGrouping::ProjectKey
            };
            print_stats(conn, scope.resolve(), tag.as_deref(), grouping, json)
        }
        Command::Tag {
            session_id,
            tag_name,
            source,
            color,
            json,
        } => run_tag(conn, session_id, tag_name, source, color, json),
        Command::Untag {
            session_id,
            tag_name,
            source,
            json,
        } => run_untag(conn, session_id, tag_name, source, json),
        Command::Tags {
            tag,
            sessions,
            json,
        } => print_tags(conn, tag.as_deref(), sessions, json),
        Command::Resume {
            scope,
            query,
            fts,
            json,
        } => run_resume(conn, scope, query, fts, json),
        Command::Export {
            output,
            format,
            source,
            project,
            repo,
            since,
            jsonl,
        } => run_export(
            conn,
            db_path,
            ExportRequest {
                output,
                format,
                source,
                project,
                repo,
                since,
                jsonl,
            },
        ),
        Command::Import {
            file,
            dry_run,
            watch,
            interval,
        } => run_import(conn, db_path, file, dry_run, watch, interval),
        Command::Setup {
            action: SetupAction::Git { repo, uninstall },
        } => setup_git_hook(db_path, &repo, uninstall),
        Command::Link {
            action:
                LinkAction::Commit {
                    repo,
                    commit,
                    match_method,
                    no_note,
                    json,
                    quiet,
                },
        } => link_git_commit(conn, &repo, &commit, &match_method, !no_note, json, quiet),
        Command::Sessions { action } => run_sessions_action(conn, action, connectors),
        Command::Compact { .. }
        | Command::Retention { .. }
        | Command::SyncOpencode { .. }
        | Command::Sync { .. }
        | Command::Watch { .. }
        | Command::Ingest { .. } => {
            anyhow::bail!("command is dispatched before a shared database connection opens")
        }
    }
}

struct ExportRequest {
    output: Option<PathBuf>,
    format: String,
    source: Option<String>,
    project: Option<String>,
    repo: Option<String>,
    since: Option<String>,
    jsonl: bool,
}

fn run_export(conn: &Connection, db_path: &Path, req: ExportRequest) -> Result<()> {
    validate_source(req.source.as_deref())?;
    if req.output.as_deref() == Some(Path::new("commit-links")) {
        export_commit_links(
            conn,
            req.source.as_deref(),
            req.repo.as_deref().or(req.project.as_deref()),
            req.since.as_deref(),
            req.jsonl,
        )
    } else {
        export_history(
            conn,
            db_path,
            req.output.as_deref(),
            &req.format,
            req.source.as_deref(),
            req.project.as_deref(),
            req.since.as_deref(),
        )
    }
}

fn run_import(
    conn: &Connection,
    db_path: &Path,
    file: Option<PathBuf>,
    dry_run: bool,
    watch: bool,
    interval: u64,
) -> Result<()> {
    if watch {
        anyhow::ensure!(
            file.is_none(),
            "`ai-hist import --watch` does not accept an import file"
        );
        anyhow::ensure!(
            !dry_run,
            "`ai-hist import --watch` cannot be combined with --dry-run"
        );
        watch_loop(db_path, interval, SessionScope::Local)
    } else {
        let file = file.context("`ai-hist import` requires FILE unless --watch is set")?;
        import_history(conn, &file, dry_run)
    }
}

fn strip_url_credentials(url: &str) -> String {
    if let Some(scheme_end) = url.find("://") {
        let after = scheme_end + 3;
        let rest = &url[after..];
        if let Some(at) = rest.find('@') {
            let host_start = rest.find('/').unwrap_or(rest.len());
            if at < host_start {
                return format!("{}{}", &url[..after], &rest[at + 1..]);
            }
        }
    }
    url.to_string()
}

fn parse_date_ms(date: &str) -> Result<i64> {
    let parsed = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")?;
    Ok(parsed
        .and_time(chrono::NaiveTime::MIN)
        .and_utc()
        .timestamp_millis())
}

fn format_date(ts_ms: i64) -> String {
    Local
        .timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

fn format_datetime(ts_ms: i64) -> String {
    Local
        .timestamp_millis_opt(ts_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_hist::{init_db, insert_history, open_db, prompt_hash, HistoryEntry};
    use rusqlite::Connection;
    use serde_json::{json, Value};
    use std::fs;

    fn staged_with(dir: &Path, body: &[u8]) -> tempfile::NamedTempFile {
        let mut staged = tempfile::NamedTempFile::new_in(dir).unwrap();
        std::io::Write::write_all(&mut staged, body).unwrap();
        staged
    }

    /// A replacement that fails must leave the old database's committed WAL
    /// beside it, not deleted ahead of the rename.
    #[test]
    fn a_failed_sqlite_export_keeps_the_old_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.db");
        fs::write(&dest, b"old main").unwrap();
        fs::write(sqlite_sidecar(&dest, "-wal"), b"old wal").unwrap();

        let error = install_sqlite_export(staged_with(dir.path(), b"new"), &dest, |_, _| {
            anyhow::bail!("simulated rename failure")
        })
        .unwrap_err();

        assert!(error.to_string().contains("simulated rename failure"));
        assert_eq!(fs::read(&dest).unwrap(), b"old main");
        assert_eq!(fs::read(sqlite_sidecar(&dest, "-wal")).unwrap(), b"old wal");
        assert!(!parked_sidecar(&dest, "-wal").exists());
    }

    /// A sidecar that cannot be moved aside fails the export instead of
    /// leaving it to pair with the new file.
    #[test]
    fn an_immovable_sidecar_fails_the_sqlite_export() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.db");
        fs::write(&dest, b"old main").unwrap();
        fs::write(sqlite_sidecar(&dest, "-wal"), b"old wal").unwrap();
        fs::write(sqlite_sidecar(&dest, "-shm"), b"old shm").unwrap();
        // A non-empty directory where -shm would be parked: the rename fails.
        let blocker = parked_sidecar(&dest, "-shm");
        fs::create_dir(&blocker).unwrap();
        fs::write(blocker.join("keep"), b"x").unwrap();

        let mut persisted = false;
        let result = install_sqlite_export(staged_with(dir.path(), b"new"), &dest, |_, _| {
            persisted = true;
            Ok(())
        });

        assert!(result.is_err(), "a stuck sidecar must fail the export");
        assert!(
            !persisted,
            "the new file was installed beside a stale sidecar"
        );
        assert_eq!(fs::read(&dest).unwrap(), b"old main");
        assert_eq!(fs::read(sqlite_sidecar(&dest, "-wal")).unwrap(), b"old wal");
        assert_eq!(fs::read(sqlite_sidecar(&dest, "-shm")).unwrap(), b"old shm");
    }

    #[test]
    fn a_successful_sqlite_export_drops_the_old_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.db");
        fs::write(&dest, b"old main").unwrap();
        fs::write(sqlite_sidecar(&dest, "-wal"), b"old wal").unwrap();

        install_sqlite_export(staged_with(dir.path(), b"new"), &dest, persist_export).unwrap();

        assert_eq!(fs::read(&dest).unwrap(), b"new");
        assert!(!sqlite_sidecar(&dest, "-wal").exists());
        assert!(!parked_sidecar(&dest, "-wal").exists());
    }

    /// A remote-scoped watch must install no local roots. If it did, the
    /// filesystem-event driver would be selected by local writes the run is
    /// not even collecting, and every one of them would fire the remote
    /// connectors — plus the 30s backstop, instead of the requested interval.
    #[test]
    fn a_remote_watch_installs_no_local_roots() {
        assert!(
            watch_roots_for_scope(SessionScope::Remote).is_empty(),
            "remote scope must not watch local provider roots"
        );
        for scope in [SessionScope::Local, SessionScope::All] {
            assert!(
                !watch_roots_for_scope(scope).is_empty(),
                "{scope:?} must still watch local provider roots"
            );
        }
    }

    /// `sessions markers` and `sessions usage` are cache-only reads over the
    /// evidence tables, so they must not take the write lock any more than
    /// `sessions list` does; `sessions discover` upserts and must.
    #[test]
    fn session_evidence_reads_get_a_read_only_handle() {
        assert!(super::is_read_only(&super::Command::Sessions {
            action: super::SessionsAction::Markers {
                source: "claude".into(),
                session_id: "s".into(),
                limit: None,
                after_id: None,
                after_ms: None,
                json: false,
            }
        }));
        assert!(super::is_read_only(&super::Command::Sessions {
            action: super::SessionsAction::Usage {
                source: "claude".into(),
                session_id: "s".into(),
                json: false,
            }
        }));
        assert!(!super::is_read_only(&super::Command::Sessions {
            action: super::SessionsAction::Discover {
                scope: super::SessionScopeArgs::default(),
                source: Vec::new(),
                limit: None,
                json: false,
            }
        }));
    }

    #[test]
    fn only_non_mutating_commands_get_a_read_only_handle() {
        // Reads must not take the write lock...
        assert!(super::is_read_only(&super::Command::Stats {
            scope: super::SessionScopeArgs::default(),
            tag: None,
            by_cwd: false,
            json: false
        }));
        assert!(super::is_read_only(&super::Command::Show {
            id: 1,
            json: false
        }));
        // ...and anything that writes must not get a read-only handle, or it
        // fails at runtime with "attempt to write a readonly database".
        assert!(!super::is_read_only(&super::Command::Sync {
            scope: super::SessionScopeArgs::default(),
        }));
        assert!(!super::is_read_only(&super::Command::Tag {
            session_id: "s".into(),
            tag_name: "t".into(),
            source: None,
            color: None,
            json: false,
        }));
    }

    #[test]
    fn resume_requires_local_or_legacy_local_evidence() {
        let conn = Connection::open_in_memory().unwrap();
        init_db(&conn).unwrap();
        let entry = HistoryEntry {
            event_uid: None,
            id: 1,
            source: "codex".into(),
            session_id: Some("cloud-session".into()),
            project: None,
            prompt: "continue".into(),
            prompt_hash: None,
            timestamp_ms: 1,
        };

        // Legacy rows without a presence retain the old local resume behavior,
        // while output truthfully reports no observed location.
        let (locations, command) = super::local_resume_details(&conn, &entry).unwrap();
        assert!(locations.is_empty());
        assert!(command.is_some());

        ai_hist::mark_session_presence(
            &conn,
            "codex",
            "cloud-session",
            super::SessionLocation::Remote,
        )
        .unwrap();
        let (locations, command) = super::local_resume_details(&conn, &entry).unwrap();
        assert_eq!(locations, vec!["remote"]);
        assert!(command.is_none());

        ai_hist::mark_session_presence(
            &conn,
            "codex",
            "cloud-session",
            super::SessionLocation::Local,
        )
        .unwrap();
        let (locations, command) = super::local_resume_details(&conn, &entry).unwrap();
        assert_eq!(locations, vec!["local", "remote"]);
        assert!(command.is_some());
    }

    #[test]
    fn shell_single_quote_survives_spaces_and_quotes() {
        assert_eq!(sh_single_quote("/opt/ai hist/bin"), "'/opt/ai hist/bin'");
        assert_eq!(sh_single_quote("a'b"), "'a'\\''b'");
    }

    #[test]
    fn strips_embedded_token_from_https_remote() {
        // C3: gh-cli/CI token helper form must never egress the token.
        assert_eq!(
            strip_url_credentials("https://x-access-token:ghp_secret123@github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
        assert_eq!(
            strip_url_credentials("https://user:pass@gitlab.com/org/repo.git"),
            "https://gitlab.com/org/repo.git"
        );
        assert_eq!(
            strip_url_credentials("ssh://git@github.com/org/repo.git"),
            "ssh://github.com/org/repo.git"
        );
    }

    #[test]
    fn strips_token_without_user_prefix() {
        // gh-cli `x-access-token` can also appear without a `user:` prefix — keyed on `@`.
        assert_eq!(
            strip_url_credentials("https://ghp_secret123@github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
    }

    #[test]
    fn does_not_strip_at_in_path_or_ref() {
        // The subtle case: an `@` in the path/ref must not be treated as userinfo
        // (guarded by `at < host_start`).
        assert_eq!(
            strip_url_credentials("https://github.com/org/repo@v2"),
            "https://github.com/org/repo@v2"
        );
    }

    #[test]
    fn leaves_clean_remotes_unchanged() {
        // Plain https, and scp-style (no scheme) — no secret, untouched.
        assert_eq!(
            strip_url_credentials("https://github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
        assert_eq!(
            strip_url_credentials("git@github.com:org/repo.git"),
            "git@github.com:org/repo.git"
        );
    }

    #[test]
    fn links_git_commit_to_recent_session_with_evidence() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("src")).unwrap();
        run_git_for_test(&repo, &["init"]);
        run_git_for_test(&repo, &["config", "user.email", "test@example.com"]);
        run_git_for_test(&repo, &["config", "user.name", "ai-hist test"]);
        run_git_for_test(&repo, &["checkout", "-b", "feat/link-test"]);
        fs::write(repo.join("src/lib.rs"), "pub fn demo() {}\n").unwrap();
        run_git_for_test(&repo, &["add", "src/lib.rs"]);
        run_git_for_test(&repo, &["commit", "-m", "demo"]);
        let commit = git_stdout(&repo, &["rev-parse", "HEAD"]).unwrap();
        let commit = commit.trim();
        let commit_ms = git_commit_time_ms(&repo, commit).unwrap();

        let conn = Connection::open_in_memory().unwrap();
        init_db(&conn).unwrap();
        conn.execute(
            "INSERT INTO sessions (session_id, source, cwd, git_branch, first_activity_ms, last_activity_ms, parser_version) VALUES (?, ?, ?, ?, ?, ?, 1)",
            rusqlite::params![
                "s-link",
                "claude",
                repo.display().to_string(),
                "feat/link-test",
                commit_ms - 60_000,
                commit_ms + 60_000
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO file_edits (source, session_id, tool_use_id, file_path, tool_name) VALUES (?, ?, ?, ?, ?)",
            rusqlite::params!["claude", "s-link", "toolu_1", "src/lib.rs", "Edit"],
        )
        .unwrap();

        link_git_commit(&conn, &repo, commit, "manual", false, false, true).unwrap();

        let (session_id, commit_sha, match_method, confidence, evidence): (
            String,
            String,
            String,
            f64,
            String,
        ) = conn
            .query_row(
                "SELECT session_id, commit_sha, match_method, confidence, evidence_json FROM session_commit_links",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .unwrap();
        assert_eq!(session_id, "s-link");
        assert_eq!(commit_sha, commit);
        assert_eq!(match_method, "manual");
        assert!(confidence >= 0.90);
        let evidence: Value = serde_json::from_str(&evidence).unwrap();
        assert_eq!(evidence["candidate"]["branch_match"], true);
        assert_eq!(evidence["candidate"]["file_overlap"], 1);
        let local_presence: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM session_presences \
                 WHERE source = 'claude' AND session_id = 's-link' AND location = 'local'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(local_presence, 1);
    }

    #[test]
    fn path_overlap_requires_separator_boundary() {
        assert!(paths_overlap("/repo/src/main.rs", "src/main.rs"));
        assert!(paths_overlap("/repo/src/main.rs", "main.rs"));
        assert!(paths_overlap("src/main.rs", "/repo/src/main.rs"));
        assert!(!paths_overlap("src/remain.rs", "main.rs"));
        assert!(!paths_overlap("src/main.rs.bak", "main.rs"));
    }

    fn run_git_for_test(repo: &std::path::Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .current_dir(repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {} failed", args.join(" "));
    }

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvVarGuard {
        key: &'static str,
        previous: Option<std::ffi::OsString>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
            let previous = std::env::var_os(key);
            std::env::set_var(key, value);
            Self { key, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            if let Some(value) = &self.previous {
                std::env::set_var(self.key, value);
            } else {
                std::env::remove_var(self.key);
            }
        }
    }

    fn seed_exportable_history(conn: &Connection) {
        for (source, session, project, prompt, ts) in [
            (
                "claude",
                "s1",
                Some("/tmp/p"),
                "tag the release",
                1_700_000_000_000i64,
            ),
            (
                "codex",
                "s2",
                Some("/tmp/q"),
                "fix the importer",
                1_700_000_001_000,
            ),
            // A row with no project at all: the JSON round-trip has to keep the
            // null rather than inventing a directory.
            (
                "cursor",
                "s3",
                None,
                "write the changelog",
                1_700_000_002_000,
            ),
        ] {
            insert_history(
                conn,
                &HistoryEntry {
                    event_uid: (source == "claude").then(|| "native-prompt".into()),
                    id: 0,
                    source: source.into(),
                    session_id: Some(session.into()),
                    project: project.map(str::to_string),
                    prompt: prompt.into(),
                    prompt_hash: Some(prompt_hash(prompt)),
                    timestamp_ms: ts,
                },
            )
            .unwrap();
        }
    }

    type ExportedRow = (
        String,
        Option<String>,
        Option<String>,
        String,
        i64,
        Option<String>,
    );

    fn history_rows(conn: &Connection) -> Vec<ExportedRow> {
        conn.prepare(
            "SELECT source, session_id, project, prompt, timestamp_ms, event_uid FROM history \
             ORDER BY timestamp_ms",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    fn history_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM history", [], |row| row.get(0))
            .unwrap()
    }

    fn fresh_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        init_db(&conn).unwrap();
        conn
    }

    #[test]
    fn a_jsonl_export_round_trips_every_row_into_a_fresh_database() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let path = dir.path().join("history.jsonl");

        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&path),
            "jsonl",
            None,
            None,
            None,
        )
        .unwrap();

        // One self-describing JSON object per row, oldest first.
        let body = fs::read_to_string(&path).unwrap();
        let lines: Vec<Value> = body
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0]["source"], "claude");
        assert_eq!(lines[0]["prompt"], "tag the release");
        assert_eq!(lines[0]["event_uid"], "native-prompt");
        assert_eq!(lines[0]["prompt_hash"], prompt_hash("tag the release"));
        assert_eq!(lines[2]["project"], Value::Null);

        let restored = fresh_db();
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_rows(&restored), history_rows(&exported_from));
    }

    #[test]
    fn a_gzipped_export_round_trips_every_row_into_a_fresh_database() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let path = dir.path().join("history.jsonl.gz");

        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&path),
            "jsonl",
            None,
            None,
            None,
        )
        .unwrap();

        // Really gzip, not JSONL that happens to be named .gz.
        assert_eq!(&fs::read(&path).unwrap()[..2], &[0x1f, 0x8b]);

        let restored = fresh_db();
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_rows(&restored), history_rows(&exported_from));
    }

    #[test]
    fn a_sqlite_export_is_a_readable_searchable_database_of_the_same_rows() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let dest = dir.path().join("history-export.db");

        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&dest),
            "sqlite",
            None,
            None,
            None,
        )
        .unwrap();

        let exported = Connection::open(&dest).unwrap();
        assert_eq!(history_rows(&exported), history_rows(&exported_from));
        // The export carries the full schema, so search still works on it.
        let hits: i64 = exported
            .query_row(
                "SELECT COUNT(*) FROM history_fts WHERE history_fts MATCH 'release'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(hits, 1);

        // And it imports back like any other export.
        let restored = fresh_db();
        import_history(&restored, &dest, false).unwrap();
        assert_eq!(history_rows(&restored), history_rows(&exported_from));
    }

    /// Every destination spelling that reaches the live database, or one of
    /// its sidecars, is refused for every format, whether the database was
    /// picked by `--db` or `AI_HIST_DB`, and the live file is left intact.
    #[test]
    fn an_export_refuses_every_destination_that_names_the_active_database() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let dir = tempfile::tempdir().unwrap();
        // `--db` selects a database the default path knows nothing about.
        let _db_env = EnvVarGuard::set("AI_HIST_DB", dir.path().join("default.db"));
        let active = dir.path().join("mine.db");
        let conn = open_db(&active).unwrap();
        seed_exportable_history(&conn);
        let before = fs::read(&active).unwrap();

        let nested = dir.path().join("nested");
        fs::create_dir(&nested).unwrap();
        let mut destinations = vec![
            active.clone(),
            nested.join("..").join("mine.db"),
            sqlite_sidecar(&active, "-wal"),
            sqlite_sidecar(&active, "-shm"),
        ];
        #[cfg(unix)]
        {
            let symlink = dir.path().join("alias.db");
            std::os::unix::fs::symlink(&active, &symlink).unwrap();
            destinations.push(symlink);
            let hard_link = dir.path().join("hard.db");
            fs::hard_link(&active, &hard_link).unwrap();
            destinations.push(hard_link);
        }

        for format in ["sqlite", "jsonl"] {
            for dest in &destinations {
                let error = export_history(&conn, &active, Some(dest), format, None, None, None)
                    .expect_err("exporting over the live database must fail");
                assert!(
                    error
                        .to_string()
                        .contains("Refusing to export over the active database"),
                    "{format} to {}: unexpected error: {error}",
                    dest.display()
                );
            }
            let journal = sqlite_sidecar(&active, "-journal");
            assert!(
                export_history(&conn, &active, Some(&journal), format, None, None, None).is_err(),
                "{format} over the rollback journal must fail"
            );
        }

        assert_eq!(fs::read(&active).unwrap(), before);
        assert_eq!(history_count(&conn), 3);
        assert_eq!(history_count(&open_db(&active).unwrap()), 3);
    }

    #[test]
    fn the_default_sqlite_export_destination_is_guarded_too() {
        let conn = fresh_db();
        seed_exportable_history(&conn);
        let error = export_history(
            &conn,
            Path::new(DEFAULT_SQLITE_EXPORT),
            None,
            "sqlite",
            None,
            None,
            None,
        )
        .expect_err("the default export file is the active database here");
        assert!(error
            .to_string()
            .contains("Refusing to export over the active database"));
    }

    #[test]
    fn an_export_replaces_an_existing_destination_without_leaving_staging_files() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let active = dir.path().join("ai-history.db");

        for (format, name) in [
            ("sqlite", "out.db"),
            ("jsonl", "out.jsonl"),
            ("jsonl", "out.jsonl.gz"),
        ] {
            let dest = dir.path().join(name);
            fs::write(&dest, b"previous contents").unwrap();
            // A stale sidecar from whatever used to live at the destination.
            fs::write(sqlite_sidecar(&dest, "-wal"), b"stale").unwrap();
            export_history(
                &exported_from,
                &active,
                Some(&dest),
                format,
                None,
                None,
                None,
            )
            .unwrap();

            let restored = fresh_db();
            import_history(&restored, &dest, false).unwrap();
            assert_eq!(history_rows(&restored), history_rows(&exported_from));
        }
        assert!(!sqlite_sidecar(&dir.path().join("out.db"), "-wal").exists());
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".partial"))
            .collect();
        assert!(leftovers.is_empty(), "staging files left: {leftovers:?}");
    }

    #[test]
    fn a_failed_export_leaves_the_existing_destination_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let empty = fresh_db();
        let dest = dir.path().join("keep.db");
        fs::write(&dest, b"previous contents").unwrap();
        let active = dir.path().join("ai-history.db");

        for format in ["sqlite", "jsonl", "parquet"] {
            assert!(
                export_history(&empty, &active, Some(&dest), format, None, None, None).is_err()
            );
            assert_eq!(fs::read(&dest).unwrap(), b"previous contents");
        }
    }

    #[test]
    fn reimporting_the_same_export_adds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let path = dir.path().join("history.jsonl");
        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&path),
            "jsonl",
            None,
            None,
            None,
        )
        .unwrap();

        let restored = fresh_db();
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_count(&restored), 3);
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_count(&restored), 3);
        assert_eq!(history_rows(&restored), history_rows(&exported_from));
    }

    /// An export from an earlier release can carry prompts under a source this
    /// one retired; they are skipped, and the rest import as usual.
    #[test]
    fn an_import_skips_retired_source_prompts() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        exported_from
            .execute(
                "INSERT INTO history (source, session_id, prompt, timestamp_ms) \
                 VALUES ('relay', 'ch:general', 'a relaycast turn', 1), \
                        ('trajectory', 't1', 'a trajectory', 2)",
                [],
            )
            .unwrap();
        let path = dir.path().join("history.jsonl");
        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&path),
            "jsonl",
            None,
            None,
            None,
        )
        .unwrap();

        let restored = fresh_db();
        import_history(&restored, &path, true).unwrap();
        assert_eq!(history_count(&restored), 0);
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_count(&restored), 3);
        let retired: i64 = restored
            .query_row(
                "SELECT COUNT(*) FROM history WHERE source IN ('relay', 'trajectory')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retired, 0);
    }

    #[test]
    fn a_dry_run_import_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let exported_from = fresh_db();
        seed_exportable_history(&exported_from);
        let path = dir.path().join("history.jsonl");
        export_history(
            &exported_from,
            Path::new(":memory:"),
            Some(&path),
            "jsonl",
            None,
            None,
            None,
        )
        .unwrap();

        let restored = fresh_db();
        import_history(&restored, &path, true).unwrap();
        assert_eq!(history_count(&restored), 0);

        // The same file without --dry-run does write.
        import_history(&restored, &path, false).unwrap();
        assert_eq!(history_count(&restored), 3);
    }

    #[test]
    fn imported_rows_missing_a_prompt_hash_get_one_backfilled() {
        let dir = tempfile::tempdir().unwrap();

        // A hand-written or pre-hash JSONL export.
        let jsonl = dir.path().join("legacy.jsonl");
        fs::write(
            &jsonl,
            "{\"source\":\"claude\",\"session_id\":\"s1\",\"project\":\"/tmp/p\",\
             \"prompt\":\"tag the release\",\"timestamp_ms\":1700000000000}\n",
        )
        .unwrap();
        let from_jsonl = fresh_db();
        import_history(&from_jsonl, &jsonl, false).unwrap();
        let hash: Option<String> = from_jsonl
            .query_row("SELECT prompt_hash FROM history", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            hash.as_deref(),
            Some(prompt_hash("tag the release").as_str())
        );

        // A SQLite export taken before the prompt_hash column existed.
        let legacy_db = dir.path().join("legacy.db");
        let legacy = Connection::open(&legacy_db).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE history (id INTEGER PRIMARY KEY, source TEXT, session_id TEXT, \
                 project TEXT, prompt TEXT, timestamp_ms INTEGER); \
                 INSERT INTO history VALUES (1, 'codex', 's2', '/tmp/q', 'fix the importer', 1700000001000);",
            )
            .unwrap();
        drop(legacy);
        let from_sqlite = fresh_db();
        import_history(&from_sqlite, &legacy_db, false).unwrap();
        let hash: Option<String> = from_sqlite
            .query_row("SELECT prompt_hash FROM history", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            hash.as_deref(),
            Some(prompt_hash("fix the importer").as_str())
        );
    }

    #[test]
    fn compact_keeps_the_history_and_reports_what_it_did() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ai-history.db");
        let conn = open_db(&db_path).unwrap();
        seed_exportable_history(&conn);
        let rows = |conn: &Connection| -> i64 {
            conn.query_row("SELECT COUNT(*) FROM history", [], |row| row.get(0))
                .unwrap()
        };
        let before = rows(&conn);
        drop(conn);

        let report = compact_report_json(&compact_database(&db_path).unwrap(), &db_path);
        for field in [
            "db_bytes_before",
            "wal_bytes_before",
            "db_bytes_after",
            "wal_bytes_after",
            "reclaimable_bytes_before",
        ] {
            assert!(report[field].is_u64(), "{field}: {report}");
        }
        assert_eq!(report["wal_bytes_after"], json!(0));
        assert_eq!(report["wal_truncated"], json!(true));
        assert!(report["saved_bytes"].is_i64(), "{report}");
        assert_eq!(rows(&open_db(&db_path).unwrap()), before);
    }

    #[test]
    fn doctor_reports_a_healthy_database_with_every_field_it_promises() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ai-history.db");
        let conn = open_db(&db_path).unwrap();
        seed_exportable_history(&conn);
        drop(conn);

        let report = doctor_report_json(&doctor_report(&db_path), &db_path);
        assert_eq!(report["db_path"], db_path.display().to_string());
        assert!(report["db_bytes"].as_u64().unwrap() > 0, "{report}");
        assert!(report["wal_bytes"].as_u64().is_some(), "{report}");
        assert!(report["reclaimable_bytes"].is_u64(), "{report}");
        assert!(
            report["free_bytes"].is_u64() || report["free_bytes"].is_null(),
            "{report}"
        );
        assert_eq!(report["write_lock"], json!("available"));
        assert_eq!(report["write_capable"], json!(true));
        assert!(report["holders"].is_array(), "{report}");
        // Nothing is holding the write lock, so nothing is reported as blocking it.
        let problems = report["problems"].as_array().expect("problems array");
        assert!(
            !problems
                .iter()
                .any(|problem| problem.as_str().unwrap_or("").contains("write lock")),
            "{problems:?}"
        );
    }
}
