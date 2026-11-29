//! `setup git`, `link commit`, and `export commit-links` commands.

use super::*;

pub(crate) const GIT_HOOK_MARKER_BEGIN: &str = "# ai-hist session commit link (managed begin)";

pub(crate) const GIT_HOOK_MARKER_END: &str = "# ai-hist session commit link (managed end)";

pub(crate) const AI_HIST_NOTE_REF: &str = "ai-hist";

#[derive(Debug, Clone)]
pub(crate) struct SessionCandidate {
    source: String,
    session_id: String,
    confidence: f64,
    evidence: Value,
}

pub(crate) fn setup_git_hook(db_path: &Path, repo: &Path, uninstall: bool) -> Result<()> {
    let root = git_repo_root(repo)?;
    let hook_path = git_path(&root, "hooks/post-commit")?;
    if uninstall {
        uninstall_git_hook(&hook_path)?;
        return Ok(());
    }
    if let Some(parent) = hook_path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let existing = fs::read_to_string(&hook_path).unwrap_or_default();
    anyhow::ensure!(
        existing.trim().is_empty() || existing.contains(GIT_HOOK_MARKER_BEGIN),
        "{} already exists and is not managed by ai-hist; install manually or remove it first",
        hook_path.display()
    );
    let bin = hook_binary()?;
    let block = format!(
        r#"#!/bin/sh
{begin}
AI_HIST_DB={db} {bin} link commit --repo {repo} --commit HEAD --match-method git_note --quiet >/dev/null 2>>/tmp/ai-hist-git-link.err || true
{end}
"#,
        begin = GIT_HOOK_MARKER_BEGIN,
        end = GIT_HOOK_MARKER_END,
        db = sh_single_quote(&db_path.display().to_string()),
        bin = sh_single_quote(&bin.display().to_string()),
        repo = sh_single_quote(&root.display().to_string()),
    );
    fs::write(&hook_path, block).with_context(|| format!("writing {}", hook_path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&hook_path)?.permissions();
        perms.set_mode(perms.mode() | 0o755);
        fs::set_permissions(&hook_path, perms)?;
    }
    println!("Installed ai-hist post-commit hook.");
    println!("  repo: {}", root.display());
    println!("  hook: {}", hook_path.display());
    println!("  rows: session_commit_links");
    println!("  notes: refs/notes/{AI_HIST_NOTE_REF}");
    Ok(())
}

pub(crate) fn uninstall_git_hook(hook_path: &Path) -> Result<()> {
    if !hook_path.exists() {
        println!("No ai-hist post-commit hook installed.");
        return Ok(());
    }
    let existing = fs::read_to_string(hook_path)?;
    anyhow::ensure!(
        existing.contains(GIT_HOOK_MARKER_BEGIN),
        "{} is not managed by ai-hist; refusing to remove it",
        hook_path.display()
    );
    fs::remove_file(hook_path)?;
    println!("Removed ai-hist post-commit hook: {}", hook_path.display());
    Ok(())
}

pub(crate) fn link_git_commit(
    conn: &Connection,
    repo: &Path,
    commit: &str,
    match_method: &str,
    write_note: bool,
    as_json: bool,
    quiet: bool,
) -> Result<()> {
    let root = git_repo_root(repo)?;
    let commit_sha = git_stdout(&root, &["rev-parse", commit])?;
    let commit_sha = commit_sha.trim();
    let commit_ms = git_commit_time_ms(&root, commit_sha)?;
    let branch = git_branch(&root).ok();
    let repo_remote = git_remote(&root).ok();
    let files = git_commit_files(&root, commit_sha)?;
    let numstat = git_commit_numstat(&root, commit_sha)?;
    let candidate = find_session_for_commit(conn, &root, branch.as_deref(), commit_ms, &files)?;
    let Some(candidate) = candidate else {
        if as_json {
            println!(
                "{}",
                json!({
                    "linked": false,
                    "repo": root,
                    "commit_sha": commit_sha,
                    "reason": "no matching session"
                })
            );
        } else if !quiet {
            println!(
                "No matching session found for {commit_sha} in {}",
                root.display()
            );
        }
        return Ok(());
    };
    let files_json = serde_json::to_string(&files)?;
    let numstat_json = serde_json::to_string(&numstat)?;
    let created_at_ms = chrono::Utc::now().timestamp_millis();
    let mut note_ref = None;
    let evidence = json!({
        "repo_path": root,
        "repo_remote": repo_remote,
        "branch": branch,
        "commit_time_ms": commit_ms,
        "candidate": candidate.evidence,
        "files": files,
        "numstat": numstat,
    });
    if write_note {
        let note = json!({
            "schema": "ai-hist.session_commit_link.v1",
            "source": candidate.source,
            "session_id": candidate.session_id,
            "repo": root,
            "branch": branch,
            "commit_sha": commit_sha,
            "match_method": match_method,
            "confidence": candidate.confidence,
            "created_at_ms": created_at_ms,
        });
        let note_string = serde_json::to_string(&note)?;
        let note_status = git_status(
            &root,
            &[
                "notes",
                &format!("--ref={AI_HIST_NOTE_REF}"),
                "add",
                "-f",
                "-m",
                &note_string,
                commit_sha,
            ],
        );
        match note_status {
            Ok(()) => note_ref = Some(format!("refs/notes/{AI_HIST_NOTE_REF}")),
            Err(err) if !quiet => eprintln!("ai-hist: could not write git note: {err}"),
            Err(_) => {}
        }
    }
    ai_hist::mark_session_presence(
        conn,
        &candidate.source,
        &candidate.session_id,
        SessionLocation::Local,
    )?;
    conn.execute(
        "INSERT INTO session_commit_links \
         (source, session_id, repo, branch, commit_sha, note_ref, match_method, confidence, files_json, numstat_json, evidence_json, created_at_ms) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(source, session_id, commit_sha, match_method) DO UPDATE SET \
           repo=excluded.repo, branch=excluded.branch, note_ref=excluded.note_ref, confidence=excluded.confidence, \
           files_json=excluded.files_json, numstat_json=excluded.numstat_json, evidence_json=excluded.evidence_json, created_at_ms=excluded.created_at_ms",
        params![
            candidate.source,
            candidate.session_id,
            root.display().to_string(),
            branch,
            commit_sha,
            note_ref,
            match_method,
            candidate.confidence,
            files_json,
            numstat_json,
            serde_json::to_string(&evidence)?,
            created_at_ms,
        ],
    )?;
    let out = json!({
        "linked": true,
        "source": candidate.source,
        "session_id": candidate.session_id,
        "repo": root,
        "branch": branch,
        "commit_sha": commit_sha,
        "note_ref": note_ref,
        "match_method": match_method,
        "confidence": candidate.confidence,
        "files": files,
        "numstat": numstat,
        "evidence": evidence,
        "created_at_ms": created_at_ms,
    });
    if as_json {
        println!("{}", serde_json::to_string(&out)?);
    } else if !quiet {
        println!(
            "Linked {}:{} → {} ({match_method}, confidence {:.2})",
            out["source"].as_str().unwrap_or(""),
            out["session_id"].as_str().unwrap_or(""),
            commit_sha,
            out["confidence"].as_f64().unwrap_or(0.0)
        );
    }
    Ok(())
}

pub(crate) fn find_session_for_commit(
    conn: &Connection,
    repo_root: &Path,
    branch: Option<&str>,
    commit_ms: i64,
    files: &[String],
) -> Result<Option<SessionCandidate>> {
    let repo = repo_root.display().to_string();
    let repo_canonical = fs::canonicalize(repo_root).unwrap_or_else(|_| repo_root.to_path_buf());
    let min_ms = commit_ms - 36 * 60 * 60 * 1000;
    let max_ms = commit_ms + 6 * 60 * 60 * 1000;
    let mut stmt = conn.prepare(
        "SELECT source, session_id, cwd, git_branch, first_activity_ms, last_activity_ms \
         FROM sessions \
         WHERE session_id IS NOT NULL \
           AND COALESCE(last_activity_ms, first_activity_ms, 0) BETWEEN ? AND ?",
    )?;
    let rows = stmt
        .query_map(params![min_ms, max_ms], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, Option<i64>>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut best: Option<SessionCandidate> = None;
    for (source, session_id, cwd, git_branch, first_activity_ms, last_activity_ms) in rows {
        let cwd_match = cwd
            .as_deref()
            .is_some_and(|cwd| cwd_matches_repo(cwd, &repo, &repo_canonical));
        let branch_match = match (branch, git_branch.as_deref()) {
            (Some(branch), Some(session_branch)) => branch == session_branch,
            _ => false,
        };
        if !cwd_match && !branch_match {
            continue;
        }
        let time_distance_ms =
            commit_time_distance_ms(commit_ms, first_activity_ms, last_activity_ms);
        let file_overlap = session_file_overlap(conn, &source, &session_id, files)?;
        let confidence =
            commit_session_confidence(cwd_match, branch_match, time_distance_ms, file_overlap);
        let evidence = json!({
            "cwd": cwd,
            "git_branch": git_branch,
            "first_activity_ms": first_activity_ms,
            "last_activity_ms": last_activity_ms,
            "cwd_match": cwd_match,
            "branch_match": branch_match,
            "time_distance_ms": time_distance_ms,
            "file_overlap": file_overlap,
        });
        let candidate = SessionCandidate {
            source,
            session_id,
            confidence,
            evidence,
        };
        if best
            .as_ref()
            .is_none_or(|current| candidate.confidence > current.confidence)
        {
            best = Some(candidate);
        }
    }
    Ok(best)
}

/// How far `commit_ms` falls outside a session's activity window; zero when
/// it falls inside.
pub(crate) fn commit_time_distance_ms(
    commit_ms: i64,
    first_activity_ms: Option<i64>,
    last_activity_ms: Option<i64>,
) -> i64 {
    let last = last_activity_ms.or(first_activity_ms).unwrap_or(commit_ms);
    let first = first_activity_ms.unwrap_or(last);
    if commit_ms < first {
        first - commit_ms
    } else if commit_ms > last {
        commit_ms - last
    } else {
        0
    }
}

/// How confidently the evidence ties a session to a commit.
pub(crate) fn commit_session_confidence(
    cwd_match: bool,
    branch_match: bool,
    time_distance_ms: i64,
    file_overlap: usize,
) -> f64 {
    let mut confidence: f64 = 0.45;
    if cwd_match {
        confidence += 0.20;
    }
    if branch_match {
        confidence += 0.20;
    }
    if time_distance_ms == 0 {
        confidence += 0.10;
    } else if time_distance_ms <= 2 * 60 * 60 * 1000 {
        confidence += 0.05;
    }
    if file_overlap > 0 {
        confidence += 0.05;
    }
    confidence.min(0.98)
}

pub(crate) fn cwd_matches_repo(cwd: &str, repo: &str, repo_canonical: &Path) -> bool {
    if cwd == repo || cwd.starts_with(&(repo.to_string() + "/")) {
        return true;
    }
    let cwd_path = PathBuf::from(cwd);
    if let Ok(cwd_canonical) = fs::canonicalize(&cwd_path) {
        return cwd_canonical == repo_canonical || cwd_canonical.starts_with(repo_canonical);
    }
    false
}

pub(crate) fn session_file_overlap(
    conn: &Connection,
    source: &str,
    session_id: &str,
    files: &[String],
) -> Result<usize> {
    if files.is_empty() {
        return Ok(0);
    }
    let mut stmt = conn
        .prepare("SELECT DISTINCT file_path FROM file_edits WHERE source = ? AND session_id = ?")?;
    let session_files = stmt
        .query_map(params![source, session_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut overlap = 0;
    for file in files {
        if session_files
            .iter()
            .any(|session_file| paths_overlap(session_file, file))
        {
            overlap += 1;
        }
    }
    Ok(overlap)
}

pub(crate) fn paths_overlap(a: &str, b: &str) -> bool {
    fn normalize(path: &str) -> String {
        path.replace('\\', "/").trim_matches('/').to_string()
    }
    fn matches_suffix(path: &str, suffix: &str) -> bool {
        path == suffix || path.ends_with(&format!("/{suffix}"))
    }
    let a = normalize(a);
    let b = normalize(b);
    if a.is_empty() || b.is_empty() {
        return false;
    }
    matches_suffix(&a, &b) || matches_suffix(&b, &a)
}

pub(crate) fn export_commit_links(
    conn: &Connection,
    source: Option<&str>,
    repo: Option<&str>,
    since: Option<&str>,
    jsonl: bool,
) -> Result<()> {
    anyhow::ensure!(
        jsonl,
        "commit-link export is JSONL-only; pass `ai-hist export commit-links --jsonl`"
    );
    let since_ms = since.map(parse_date_ms).transpose()?;
    let mut sql = "SELECT source, session_id, repo, branch, commit_sha, note_ref, match_method, confidence, files_json, numstat_json, evidence_json, created_at_ms FROM session_commit_links WHERE 1=1".to_string();
    let mut params_vec = Vec::new();
    if let Some(source) = source {
        sql.push_str(" AND source = ?");
        params_vec.push(source.to_string());
    }
    if let Some(repo) = repo {
        sql.push_str(" AND repo LIKE ?");
        params_vec.push(format!("%{repo}%"));
    }
    if let Some(since_ms) = since_ms {
        sql.push_str(" AND created_at_ms >= ?");
        params_vec.push(since_ms.to_string());
    }
    sql.push_str(" ORDER BY created_at_ms ASC, id ASC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(params_vec), |row| {
        let files_json: Option<String> = row.get(8)?;
        let numstat_json: Option<String> = row.get(9)?;
        let evidence_json: Option<String> = row.get(10)?;
        Ok(json!({
            "source": row.get::<_, String>(0)?,
            "session_id": row.get::<_, String>(1)?,
            "repo": row.get::<_, String>(2)?,
            "branch": row.get::<_, Option<String>>(3)?,
            "commit_sha": row.get::<_, String>(4)?,
            "note_ref": row.get::<_, Option<String>>(5)?,
            "match_method": row.get::<_, String>(6)?,
            "confidence": row.get::<_, f64>(7)?,
            "files_json": files_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()),
            "numstat_json": numstat_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()),
            "evidence_json": evidence_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()),
            "created_at_ms": row.get::<_, i64>(11)?,
        }))
    })?;
    for row in rows {
        println!("{}", serde_json::to_string(&row?)?);
    }
    Ok(())
}

pub(crate) fn git_remote(repo: &Path) -> Result<String> {
    let out = git_stdout(repo, &["remote", "get-url", "origin"])?;
    Ok(strip_url_credentials(out.trim()))
}

pub(crate) fn git_status(repo: &Path, args: &[&str]) -> Result<()> {
    let status = std::process::Command::new("git")
        .current_dir(repo)
        .args(args)
        .status()
        .with_context(|| format!("running git {}", args.join(" ")))?;
    anyhow::ensure!(status.success(), "git {} failed", args.join(" "));
    Ok(())
}
