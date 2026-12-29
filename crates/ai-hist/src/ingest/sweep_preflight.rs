//! Sweep preflight free-space check and post-sweep WAL/statistics finalization.

use super::*;

pub(super) fn preflight_free_space(db_path: &Path, state_path: &Path) -> Result<()> {
    let state_dir = match state_path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    for written in [db_path, state_dir] {
        if let Some(free) = free_bytes(written) {
            if free < FREE_SPACE_FLOOR_BYTES {
                anyhow::bail!(
                    "only {} free on the volume holding {} (need {}). \
                     Free space before syncing: a write that fails partway can leave torn state.",
                    human_bytes(free),
                    written.display(),
                    human_bytes(FREE_SPACE_FLOOR_BYTES)
                );
            }
        }
    }
    Ok(())
}

pub(super) fn finish_sweep_wal_and_stats(
    conn: &mut Connection,
    db_path: &Path,
    total_inserted: usize,
) -> Result<()> {
    if let Err(error) = crate::store::refresh_planner_statistics(conn) {
        sync_note!("  [sync] planner statistics not refreshed: {error:#}");
    }
    let checkpoint = checkpoint_after_sweep(conn, db_path, WAL_TRUNCATE_BYTES);
    if checkpoint.wal_bytes > WAL_WARN_BYTES {
        eprintln!(
            "ai-hist: WAL is {} after checkpointing -- a long-lived reader is \
             pinning an old snapshot; run `ai-hist doctor`",
            human_bytes(checkpoint.wal_bytes)
        );
    }
    sync_note!("  [rust-sync] +{total_inserted} rows");
    sweep_phases::note_total(conn)?;
    Ok(())
}
