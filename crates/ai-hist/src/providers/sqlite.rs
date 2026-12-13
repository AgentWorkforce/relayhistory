//! SQLite file handling shared by adapters with related layouts. The adapter
//! supplies its native layout, namespace and schema checks.
use super::{AcquisitionContext, ProviderRoots};
use crate::discover::Candidate;
use anyhow::{ensure, Result};
use std::path::{Path, PathBuf};

const SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];
const STAMP_FILES: [&str; 3] = ["", "-wal", "-journal"];

pub(super) fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

pub(super) fn in_scope(path: &Path, scope: Option<&crate::ingest::path_scope::PathScope>) -> bool {
    scope.is_none_or(|scope| {
        scope.paths().iter().any(|changed| {
            path.starts_with(changed)
                || SIDECARS
                    .iter()
                    .any(|suffix| *changed == sidecar(path, suffix))
        })
    })
}

/// A WAL, shm, or rollback sidecar that is present and inside the provider
/// root. A file that disappears between the exists check and `canonicalize`
/// is absent: another connection can unlink it while this one reads.
fn acknowledge_sidecar(context: &AcquisitionContext<'_>, path: &Path) -> Result<bool> {
    if !path.try_exists()? {
        return Ok(false);
    }
    match context.validate(path) {
        Ok(()) => Ok(true),
        Err(error) if is_not_found(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

fn is_not_found(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
    })
}

/// Check before opening, then collect the surviving sidecars after reading.
pub(super) fn visit_sidecars(
    context: &AcquisitionContext<'_>,
    path: &Path,
    mut visit: impl FnMut(PathBuf),
) -> Result<()> {
    for suffix in SIDECARS {
        let file = sidecar(path, suffix);
        if acknowledge_sidecar(context, &file)? {
            visit(file);
        }
    }
    Ok(())
}

pub(super) fn stamp(context: &AcquisitionContext<'_>, path: &Path) -> Result<String> {
    let mut stamps = vec![];
    for suffix in STAMP_FILES {
        let file = sidecar(path, suffix);
        if file.try_exists()? {
            context.validate(&file)?;
            stamps.push(crate::file_stamp_and_modified(&file)?.0);
        }
    }
    Ok(stamps.join("|"))
}

pub(super) fn fingerprint_inputs(
    source: &'static str,
    roots: &ProviderRoots,
    databases: Vec<PathBuf>,
    namespace: impl Fn(&ProviderRoots, &Path) -> Result<String>,
) -> Result<Vec<Candidate>> {
    let context = AcquisitionContext::new(source, roots);
    let mut result = vec![];
    for db in databases {
        for suffix in STAMP_FILES {
            let path = sidecar(&db, suffix);
            if path.try_exists()? {
                context.validate(&path)?;
                let (stamp, modified) = crate::file_stamp_and_modified(&path)?;
                result.push(Candidate {
                    source,
                    locator: path.to_string_lossy().into_owned(),
                    session_id: None,
                    recency_hint_ms: modified,
                    // Namespace is frozen acquisition metadata: identical files
                    // can project different ledger IDs. Keep the stat length last.
                    stamp: format!("{}/{stamp}", namespace(roots, &db)?),
                });
            }
        }
    }
    Ok(result)
}

// Goose and Hermes namespace a hex-encoded UTF-8 native ID.
pub(super) fn hex(text: &[u8]) -> String {
    text.iter().map(|b| format!("{b:02x}")).collect()
}

pub(super) fn native_id(id: &str, provider: &str) -> Result<String> {
    let encoded = id.rsplit(':').next().unwrap_or("");
    ensure!(
        encoded.len().is_multiple_of(2),
        "invalid {provider} identity encoding"
    );
    let bytes = encoded
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            let text = std::str::from_utf8(pair)?;
            Ok(u8::from_str_radix(text, 16)?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(String::from_utf8(bytes)?)
}

// Absence is authoritative only inside an accessible configured root. Validate
// existing ancestors; unavailable roots and escaped symlinks do not prove deletion.
pub(super) fn confirmed_missing(
    source: &str,
    roots: &ProviderRoots,
    path: &Path,
    native_database_path: impl Fn(&Path) -> bool,
) -> Result<bool> {
    let context = AcquisitionContext::new(source, roots);
    for root in roots.for_provider(source) {
        let Ok(relative) = path.strip_prefix(root) else {
            continue;
        };
        if !native_database_path(relative) || !root.try_exists()? {
            continue;
        }
        match std::fs::symlink_metadata(path) {
            Ok(_) => {
                context.validate(path)?;
                return Ok(false);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        context.validate(root)?;
        // Reading the root distinguishes accessible absence from denied roots.
        for entry in std::fs::read_dir(root)? {
            entry?;
        }
        let mut parent = path.parent();
        while let Some(dir) = parent {
            if dir == root {
                break;
            }
            super::file_history::validate_directory(&context, dir)?;
            parent = dir.parent();
        }
        return Ok(!path.try_exists()?);
    }
    Ok(false)
}
