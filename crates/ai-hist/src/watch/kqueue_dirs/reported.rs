//! The files kqueue reported, so the FSEvents callback can drop its own,
//! later report of the same write. See [`Reported`].

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// What a file's `stat` said when kqueue reported it: enough to tell that
/// nothing has written to, truncated or replaced it since.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::watch) struct Fingerprint {
    len: u64,
    modified: Option<SystemTime>,
    /// Change time and inode: an mtime can be set back from user space, a
    /// ctime cannot, and a file replaced under the same name has a new inode.
    #[cfg(unix)]
    ctime_ns: (i64, i64),
    #[cfg(unix)]
    ino: (u64, u64),
}

impl Fingerprint {
    pub(in crate::watch) fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        meta.is_file().then(|| Self {
            len: meta.len(),
            modified: meta.modified().ok(),
            #[cfg(unix)]
            ctime_ns: (meta.ctime(), meta.ctime_nsec()),
            #[cfg(unix)]
            ino: (meta.dev(), meta.ino()),
        })
    }
}

/// How long kqueue's report of a file stands in for FSEvents' own report of
/// the same write. FSEvents delivers it 14-19 ms later on an idle machine;
/// the margin is for a loaded one.
pub(in crate::watch) const REPORTED_TTL: Duration = Duration::from_secs(2);
/// Most files the ledger remembers; a burst past it just goes unsuppressed.
const MAX_REPORTED: usize = 256;

/// The files kqueue reported, shared with the FSEvents callback so it can
/// drop its own, later report of the same write.
///
/// Without this every new file costs two forced sweeps: kqueue's, which
/// captures it, and FSEvents', which re-reads it and finds nothing new. The
/// second is not only wasted work. Exact-path capture treats a dirty path as
/// evidence of a write and runs a resume pass, whose checkpoint write moves
/// the change feed, so that tick does not count as having changed nothing and
/// leaves the debounce window armed -- and the *next* new session waited out
/// what was left of it. On the latency runner that was every other sample:
/// p50 36 ms, p99 162 ms against FSEvents alone at 40 / 46 ms.
///
/// A report is dropped only when it cannot be news. kqueue recorded the
/// file's fingerprint *before* it signalled the loop, and the sweep that
/// signal guarantees starts after it, so it reads at least those bytes. If
/// the fingerprint still matches when FSEvents' event arrives -- which is
/// after whatever write it describes -- that write is one the sweep already
/// covers. Anything that moved the stat, any removal or rename, any rescan
/// notice, or a path kqueue never reported goes through as before.
#[derive(Debug)]
struct ReportedFile {
    print: Fingerprint,
    at: std::time::Instant,
    roots: BTreeSet<PathBuf>,
}

#[derive(Debug, Default)]
pub(in crate::watch) struct Reported {
    /// Each reported file's fingerprint, when it was recorded, and the roots
    /// kqueue's report named for it.
    files: std::sync::Mutex<HashMap<PathBuf, ReportedFile>>,
    /// How many reports kqueue recorded, and how many FSEvents events were
    /// dropped as their repeats: what a test or trace can tell the two
    /// sources apart by.
    pub(in crate::watch) recorded: std::sync::atomic::AtomicUsize,
    pub(in crate::watch) dropped: std::sync::atomic::AtomicUsize,
}

impl Reported {
    /// Remember that `path` was reported with this `stat`, for these `roots`.
    /// Called before the loop is signalled.
    pub(in crate::watch) fn record(&self, path: &Path, roots: &BTreeSet<PathBuf>) {
        let Some(print) = Fingerprint::of(path) else {
            return;
        };
        let now = std::time::Instant::now();
        let mut files = self.files.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if files.len() >= MAX_REPORTED {
            files.retain(|_, file| now.duration_since(file.at) < REPORTED_TTL);
            if files.len() >= MAX_REPORTED {
                return;
            }
        }
        files.insert(
            crate::discover::watch_path(path),
            ReportedFile {
                print,
                at: now,
                roots: roots.clone(),
            },
        );
        self.recorded.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether `event`, delivered as `scope`, only repeats reports kqueue
    /// already made: a create or a content change, naming only files kqueue
    /// reported within [`REPORTED_TTL`] whose fingerprint has not moved since,
    /// for every root `scope` names. A root added since kqueue's report -- an
    /// alias of the same directory -- was never signalled, so it is news.
    pub(in crate::watch) fn repeats(&self, event: &notify::Event, scope: &crate::watch::ChangeScope) -> bool {
        use notify::event::{EventKind, ModifyKind};
        let repeatable = matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Modify(ModifyKind::Data(_) | ModifyKind::Any)
        );
        let crate::watch::ChangeScope::Roots { roots, .. } = scope else {
            return false;
        };
        if !repeatable || event.need_rescan() || event.paths.is_empty() {
            return false;
        }
        let mut files = self.files.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if files.is_empty() {
            return false;
        }
        let repeat = event.paths.iter().all(|path| {
            let key = crate::discover::watch_path(path);
            let Some(file) = files.get(&key) else {
                return false;
            };
            if file.at.elapsed() < REPORTED_TTL && Fingerprint::of(&key) == Some(file.print) {
                // Still a repeat for the roots kqueue named; a root it did not
                // name keeps the entry for a later, matching callback.
                return roots.is_subset(&file.roots);
            }
            // Moved or expired: this report is news, and so is every later one.
            files.remove(&key);
            false
        });
        if repeat {
            self.dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        repeat
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn event(kind: notify::EventKind, paths: &[&Path]) -> notify::Event {
        paths
            .iter()
            .fold(notify::Event::new(kind), |event, path| event.add_path(path.to_path_buf()))
    }

    /// The roots a report under `root` names, and the scope FSEvents would
    /// deliver for it.
    fn scope_of(root: &Path) -> (BTreeSet<PathBuf>, crate::watch::ChangeScope) {
        let roots = BTreeSet::from([root.to_path_buf()]);
        let scope = crate::watch::ChangeScope::Roots {
            roots: roots.clone(),
            paths: BTreeSet::new(),
        };
        (roots, scope)
    }

    #[test]
    fn a_callback_for_a_root_kqueue_did_not_name_is_news() {
        use notify::event::{CreateKind, EventKind};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        fs::write(&file, "{}\n").unwrap();
        let reported = Reported::default();
        let (roots, scope) = scope_of(dir.path());
        reported.record(&file, &roots);
        let create = event(EventKind::Create(CreateKind::File), &[&file]);
        // An alias root added after kqueue's report: FSEvents names both.
        let crate::watch::ChangeScope::Roots { roots: mut both, paths } = scope.clone() else {
            unreachable!()
        };
        both.insert(PathBuf::from("/alias"));
        let wider = crate::watch::ChangeScope::Roots { roots: both, paths };
        assert!(!reported.repeats(&create, &wider), "the alias root was never signalled");
        assert!(reported.repeats(&create, &scope), "the entry survives for a matching callback");
        assert!(!reported.repeats(&create, &crate::watch::ChangeScope::Everything));
    }

    #[test]
    fn a_repeat_of_a_reported_file_is_recognised_until_its_stat_moves() {
        use notify::event::{CreateKind, DataChange, EventKind, ModifyKind, RemoveKind};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let other = dir.path().join("other.jsonl");
        fs::write(&file, "{}\n").unwrap();
        fs::write(&other, "{}\n").unwrap();
        let reported = Reported::default();
        let (roots, scope) = scope_of(dir.path());
        let create = event(EventKind::Create(CreateKind::File), &[&file]);
        assert!(!reported.repeats(&create, &scope), "nothing reported yet");

        reported.record(&file, &roots);
        assert!(reported.repeats(&create, &scope));
        let modify = event(EventKind::Modify(ModifyKind::Data(DataChange::Content)), &[&file]);
        assert!(reported.repeats(&modify, &scope), "a second callback for the same write");
        assert!(
            !reported.repeats(&event(EventKind::Create(CreateKind::File), &[&file, &other]), &scope),
            "a path kqueue never reported makes the event news"
        );
        assert!(!reported.repeats(&event(EventKind::Remove(RemoveKind::File), &[&file]), &scope));
        assert!(!reported.repeats(&event(
            EventKind::Modify(ModifyKind::Name(notify::event::RenameMode::Any)),
            &[&file]
        ), &scope));
        assert!(!reported.repeats(&create.clone().set_flag(notify::event::Flag::Rescan), &scope));

        // An append after kqueue's report is a write its sweep may not
        // have read, so FSEvents' report of it goes through -- and so does
        // every later one, even once the stat stops moving.
        fs::write(&file, "{}\n{}\n").unwrap();
        assert!(!reported.repeats(&modify, &scope));
        assert!(!reported.repeats(&modify, &scope));
    }

    /// Unix only: Windows' fingerprint has no inode or change time, so a
    /// same-size replacement within the volume's mtime resolution matches.
    #[cfg(unix)]
    #[test]
    fn a_file_replaced_under_the_same_name_and_size_is_news() {
        use notify::event::{CreateKind, EventKind};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        fs::write(&file, "{}\n").unwrap();
        let reported = Reported::default();
        let (roots, scope) = scope_of(dir.path());
        reported.record(&file, &roots);
        let replacement = dir.path().join("next.jsonl");
        fs::write(&replacement, "[]\n").unwrap();
        fs::rename(&replacement, &file).unwrap();
        assert!(!reported.repeats(&event(EventKind::Create(CreateKind::File), &[&file]), &scope));
    }

    #[test]
    fn the_ledger_stays_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let reported = Reported::default();
        let (roots, _) = scope_of(dir.path());
        for n in 0..MAX_REPORTED + 10 {
            let file = dir.path().join(format!("{n}.jsonl"));
            fs::write(&file, "{}\n").unwrap();
            reported.record(&file, &roots);
        }
        assert_eq!(reported.files.lock().unwrap().len(), MAX_REPORTED);
    }
}
