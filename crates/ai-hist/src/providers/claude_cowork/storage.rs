use super::*;
use std::fs;

// Only these fields may enter an acquisition snapshot or its content stamp.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    cli_session_id: String,
    title: Option<String>,
    #[serde(default, deserialize_with = "date")]
    created_at: Option<i64>,
    #[serde(default, deserialize_with = "date")]
    last_activity_at: Option<i64>,
}
fn date<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    let v = <Value as serde::Deserialize>::deserialize(d)?;
    Ok(time(&v))
}
pub(super) fn time(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(crate::parse_iso_ms))
}

// Report per-path failures through discovery and the sweep without losing
// healthy siblings. A concurrent removal is ordinary absence.
pub(super) fn readable<T>(
    path: &Path,
    result: Result<T>,
    out: &mut Vec<Candidate>,
) -> Result<Option<T>> {
    let Err(error) = result else {
        return result.map(Some);
    };
    crate::ingest::check_capture_cancelled()?;
    let Some(io) = error.downcast_ref::<std::io::Error>() else {
        return Err(error);
    };
    if io.kind() != std::io::ErrorKind::NotFound {
        out.push(Candidate {
            source: ID,
            locator: path.to_string_lossy().into_owned(),
            session_id: None,
            recency_hint_ms: None,
            stamp: format!("unreadable:{:?}", io.kind()),
        });
    }
    Ok(None)
}

fn children(dir: &Path, dirs: bool, out: &mut Vec<Candidate>) -> Result<Vec<PathBuf>> {
    let Some(entries) = readable(dir, fs::read_dir(dir).map_err(Into::into), out)? else {
        return Ok(Vec::new());
    };
    collect_paths(dir, entries, dirs, out)
}

fn collect_paths(
    dir: &Path,
    entries: fs::ReadDir,
    dirs: bool,
    out: &mut Vec<Candidate>,
) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in entries {
        crate::ingest::check_capture_cancelled()?;
        let Some(entry) = readable(dir, entry.map_err(Into::into), out)? else {
            continue;
        };
        let Some(ty) = readable(&entry.path(), entry.file_type().map_err(Into::into), out)? else {
            continue;
        };
        if (dirs && ty.is_dir() && entry.file_name() != "skills-plugin") || (!dirs && ty.is_file())
        {
            paths.push(entry.path());
        }
    }
    Ok(paths)
}

// Missing roots are normal on machines without Cowork. A failure to list
// every available store is a provider failure, not an empty discovery.
fn organizations(roots: &[PathBuf], out: &mut Vec<Candidate>) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let mut listed = false;
    let mut failure = None;
    for root in roots {
        match fs::read_dir(root) {
            Ok(entries) => {
                listed = true;
                paths.extend(collect_paths(root, entries, true, out)?);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                let error = anyhow::Error::from(e).context("Cannot list Cowork root");
                failure = Some(format!("{error:#}"));
                readable::<()>(root, Err(error), out)?;
            }
        }
    }
    if !listed {
        if let Some(reason) = failure {
            anyhow::bail!(reason);
        }
    }
    Ok(paths)
}

pub(super) fn enumerate(env: &DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
    env.provider_roots.ensure_provider_roots(ID)?;
    let mut out = Vec::new();
    for org in organizations(env.provider_roots.for_provider(ID), &mut out)? {
        for user in children(&org, true, &mut out)? {
            if env.path_scope().is_some_and(|s| !s.mentions(&user)) {
                continue;
            }
            enumerate_user(env, &user, &mut out)?;
        }
    }
    out.sort_by(|a, b| a.locator.cmp(&b.locator));
    Ok(out)
}

fn candidates_for_manifest(file: &Path, session: &Path, out: &mut Vec<Candidate>) -> Result<()> {
    // A manifest can be mid-write. Retry it on the next watch tick or sweep.
    let Ok(m) = serde_json::from_slice::<Manifest>(&fs::read(file)?) else {
        return Ok(());
    };
    let projects = session.join(".claude/projects");
    if session.is_symlink() || session.join(".claude").is_symlink() || projects.is_symlink() {
        return Ok(());
    }
    // Compare a basename rather than joining an untrusted manifest value.
    let expected = format!("{}.jsonl", m.cli_session_id);
    let (manifest_stamp, _) = crate::file_stamp_and_modified(file)?;
    for project in children(&projects, true, out)? {
        for path in children(&project, false, out)? {
            if path.file_name().and_then(|n| n.to_str()) != Some(expected.as_str()) {
                continue;
            }
            let Some((stamp, modified)) =
                readable(&path, crate::file_stamp_and_modified(&path), out)?
            else {
                continue;
            };
            out.push(Candidate {
                source: ID,
                locator: path.to_string_lossy().into_owned(),
                session_id: Some(m.cli_session_id.clone()),
                recency_hint_ms: m.last_activity_at.or(modified),
                stamp: format!("{stamp}:{manifest_stamp}"),
            });
        }
    }
    Ok(())
}

fn manifest(ctx: &AcquisitionContext<'_>, path: &Path) -> Result<(Manifest, PathBuf, usize)> {
    ctx.validate(path)?;
    let session = path
        .ancestors()
        .nth(4)
        .context("Missing Cowork directory")?;
    anyhow::ensure!(
        ctx.roots
            .for_provider(ID)
            .iter()
            .any(|root| session.ancestors().nth(3) == Some(root.as_path()))
            && session
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("local_"))
            && path.ancestors().nth(2) == Some(session.join(".claude/projects").as_path())
            && !path.ancestors().take(7).any(Path::is_symlink),
        "Invalid Cowork layout"
    );
    let file = session.with_extension("json");
    anyhow::ensure!(!file.is_symlink(), "Invalid Cowork manifest");
    let bytes = ctx.read(&file)?;
    let m: Manifest = serde_json::from_slice(&bytes)?;
    anyhow::ensure!(
        path.file_name().and_then(|s| s.to_str()) == Some(&format!("{}.jsonl", m.cli_session_id)),
        "SESSION_SOURCE_MISMATCH: Cowork manifest changed"
    );
    Ok((m, file, bytes.len()))
}

pub(super) fn shallow(scan: &ScanEnv<'_>, c: &Candidate) -> Result<ShallowSession> {
    anyhow::ensure!(
        c.session_id.is_some(),
        "Cowork discovery failed: {}",
        c.stamp
    );
    let (m, _, size) = manifest(
        &AcquisitionContext::new(ID, scan.provider_roots),
        Path::new(&c.locator),
    )?;
    scan.note_bytes(size as u64);
    scan.note_records(1);
    Ok(ShallowSession {
        source: ID.into(),
        session_id: m.cli_session_id,
        title: m.title,
        first_activity_ms: m.created_at,
        last_activity_ms: m.last_activity_at,
        source_stamp: Some(c.stamp.clone()),
        raw_path: Some(c.locator.clone()),
        discovery_state: "shallow".into(),
        ..Default::default()
    })
}

pub(super) fn snapshot(path: &Path, ctx: &AcquisitionContext<'_>) -> Result<AcquiredSession> {
    ctx.validate(path)?;
    let before = revision(path)?;
    let (m, file, size) = manifest(ctx, path)?;
    let bytes = ctx.read(path)?;
    anyhow::ensure!(
        before == revision(path)?,
        "Cowork files changed during capture"
    );
    let mut fold = crate::ingest::ClaudeMetaFold::for_path(path);
    let mut entries = Vec::new();
    let mut partial = false;
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        crate::ingest::check_capture_cancelled()?;
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let entry: Value = match serde_json::from_slice(line) {
            Err(_) if !line.ends_with(b"\n") => {
                partial = true;
                break;
            }
            other => other?,
        };
        if !matches!(entry["type"].as_str(), Some("user" | "assistant")) {
            continue;
        }
        if entry["sessionId"]
            .as_str()
            .is_some_and(|id| id != m.cli_session_id)
        {
            continue;
        }
        if entry["isSidechain"] == true {
            continue;
        }
        fold.observe(&entry);
        entries.push(project(&entry));
    }
    anyhow::ensure!(!entries.is_empty(), "No Cowork messages");
    let meta = fold.finish(path).context("Missing Cowork identity")?;
    anyhow::ensure!(
        meta.session_id == m.cli_session_id,
        "Cowork identity mismatch"
    );
    let count = entries.len();
    let payload = serde_json::json!({
        "manifest": m,
        "entries": entries,
        "partial": partial,
        "firstPrompt": meta.first_prompt,
        "lastAssistant": meta.last_assistant_text,
    });
    let mut acquired = AcquiredSession::new(
        payload,
        (bytes.len() + size) as i64,
        count as i64,
        vec![path.into(), file],
    );
    // Local concurrency token, deliberately outside the content hash.
    acquired.payload["revision"] = before.into();
    Ok(acquired)
}

pub(super) fn revision(path: &Path) -> Result<String> {
    let file = path
        .ancestors()
        .nth(4)
        .context("Missing Cowork directory")?
        .with_extension("json");
    let manifest = crate::file_stamp_and_modified(&file)?.0;
    let transcript = crate::file_stamp_and_modified(path)?.0;
    Ok(format!("{transcript}:{manifest}"))
}

fn project(entry: &Value) -> Value {
    let message = &entry["message"];
    serde_json::json!({
        "type": entry["type"].as_str(),
        "uuid": entry["uuid"].as_str(),
        "parentUuid": entry["parentUuid"].as_str(),
        "timestamp": time(&entry["timestamp"]),
        "isMeta": entry["isMeta"].as_bool(),
        "origin": {"kind": crate::ingest::control::origin_kind(entry.as_object().unwrap()).filter(|k| *k=="task-notification")},
        "attachment": {"commandMode": crate::ingest::control::command_mode(entry.as_object().unwrap()).filter(|k| *k=="task-notification")},
        "message": {
            "role": message["role"].as_str(),
            "model": message["model"].as_str(),
            "content": content(&message["content"],true)
        }
    })
}

fn content(value: &Value, tools: bool) -> Value {
    use serde_json::json;
    let Some(blocks) = value.as_array() else {
        return json!(value.as_str());
    };
    Value::Array(
        blocks
            .iter()
            .filter_map(|b| match b["type"].as_str().unwrap_or_default() {
                "text" => Some(json!({"type":"text","text":b["text"].as_str()})),
                "image" => Some(json!({"type":"image"})),
                // Tool arguments have no bounded schema and can contain account metadata.
                "tool_use" if tools => Some(json!({
                    "type":"tool_use", "id":b["id"].as_str(),
                    "name":b["name"].as_str()
                })),
                "tool_result" if tools => Some(tool_result(b)),
                // Preserve native indices without carrying private reasoning,
                // signatures or arbitrary unknown fields into the snapshot.
                "thinking" if tools => Some(json!({"type":"thinking"})),
                _ if tools => Some(json!({"type":"unknown"})),
                _ => None,
            })
            .collect(),
    )
}

// Measure the native output before dropping opaque data. Never retain the
// screenshot itself or derive a native hash from an image placeholder.
fn tool_result(block: &Value) -> Value {
    let facts = crate::ingest::ToolResultFacts::from_payload(&block["content"]);
    serde_json::json!({
        "type":"tool_result",
        "tool_use_id":block["tool_use_id"].as_str(),
        "is_error":block["is_error"].as_bool(),
        "content":content(&block["content"],false),
        "payload_bytes":facts.payload_bytes,
        "payload_hash":facts.payload_hash,
        "payload_truncated":facts.payload_truncated
    })
}

fn enumerate_user(env: &DiscoveryEnv<'_>, user: &Path, out: &mut Vec<Candidate>) -> Result<()> {
    for file in children(user, false, out)? {
        if file.extension().is_none_or(|e| e != "json")
            || !file
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with("local_"))
        {
            continue;
        }
        let session = file.with_extension("");
        if env
            .path_scope()
            .is_some_and(|s| !s.mentions(&file) && !s.mentions(&session))
        {
            continue;
        }
        readable(&file, candidates_for_manifest(&file, &session, out), out)?;
    }
    Ok(())
}
