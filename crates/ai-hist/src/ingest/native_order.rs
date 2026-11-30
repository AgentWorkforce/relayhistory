//! Source order learned only while a caller replays a complete native source.
use super::EventRow;
use anyhow::Result;
use rusqlite::{Connection, Transaction};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

#[derive(Default)]
struct Events {
    positions: HashMap<String, usize>,
    ordered: Vec<(i64, String)>,
}
struct Frame {
    id: Rc<()>,
    conn: usize,
    source: String,
    session: Option<String>,
    groups: BTreeMap<String, Events>,
    complete: bool,
    journal: Option<Vec<OrderChange>>,
    prompts: Vec<super::claude_progress::prompts::Note>,
}

enum OrderChange {
    Note {
        session: String,
        uid: String,
        ts_ms: i64,
    },
    Forget {
        session: String,
        uid: String,
    },
}
thread_local! {
    static FRAMES: RefCell<Vec<Frame>> = const { RefCell::new(Vec::new()) };
}

pub(crate) struct Capture<'a> {
    id: Rc<()>,
    conn: &'a Connection,
    source: String,
    session: Option<String>,
    transaction: Option<Transaction<'a>>,
    settled: bool,
    _claude_write: super::claude_write_fence::Guard,
}

/// Arm only for complete source reads, before any payload is normalized.
/// An existing caller transaction is reused; otherwise this scope owns one.
pub(crate) fn begin<'a>(
    conn: &'a Connection,
    source: &str,
    session: Option<&str>,
) -> Result<Capture<'a>> {
    begin_capture(conn, source, session, false)
}

pub(super) fn journal(conn: &Connection) -> Result<Capture<'_>> {
    anyhow::ensure!(
        !conn.is_autocommit(),
        "Claude order journal requires a write unit"
    );
    begin_capture(conn, "claude", None, true)
}

fn begin_capture<'a>(
    conn: &'a Connection,
    source: &str,
    session: Option<&str>,
    journal: bool,
) -> Result<Capture<'a>> {
    let claude_write = super::claude_write_fence::acquire(conn, source)?;
    let transaction = crate::store::immediate_transaction_if_autocommit(conn)?;
    let id = Rc::new(());
    FRAMES.with(|frames| {
        frames.borrow_mut().push(Frame {
            id: id.clone(),
            conn: std::ptr::from_ref(conn) as usize,
            source: source.into(),
            session: session.map(str::to_owned),
            groups: BTreeMap::new(),
            complete: true,
            journal: journal.then(Vec::new),
            prompts: Vec::new(),
        })
    });
    Ok(Capture {
        id,
        conn,
        source: source.into(),
        session: session.map(str::to_owned),
        transaction,
        settled: false,
        _claude_write: claude_write,
    })
}

pub(super) struct CodexRead<'a> {
    pub reader: super::transcript_cursor::TranscriptReader,
    pub gate: super::codex::ForkReplayGate,
    pub probe_bytes: u64,
    pub order: Option<Capture<'a>>,
}

pub(super) fn codex_read<'a>(
    conn: &'a Connection,
    path: &std::path::Path,
    cursor: &mut super::transcript_cursor::TranscriptCursorState,
    meta: &super::CodexSessionMeta,
) -> Result<CodexRead<'a>> {
    let (reader, gate, probe_bytes) =
        super::rollout_head::open_codex_walk(conn, path, cursor, meta)?;
    let order = optional(
        conn,
        "codex",
        Some(&meta.session_id),
        reader.start_offset() == 0,
    )?;
    Ok(CodexRead {
        reader,
        gate,
        probe_bytes,
        order,
    })
}

pub(super) fn optional<'a>(
    conn: &'a Connection,
    source: &str,
    session: Option<&str>,
    complete: bool,
) -> Result<Option<Capture<'a>>> {
    complete.then(|| begin(conn, source, session)).transpose()
}

pub(super) fn finish_codex(
    capture: Option<Capture<'_>>,
    pass: &super::transcript_cursor::IncrementalPass,
    committed: u64,
    read: u64,
    tail: u64,
) -> Result<()> {
    if let Some(capture) = capture {
        if !pass.superseded && committed == read && tail == 0 {
            capture.finish()?;
        } else {
            capture.discard()?;
        }
    }
    Ok(())
}

/// Called only after a normalized event write succeeded. Repeated upserts of
/// the same canonical event retain its first native position, while its last
/// recorded timestamp follows the canonical payload.
pub(super) fn note(conn: &Connection, event: &EventRow<'_>) {
    FRAMES.with(|frames| {
        for frame in frames.borrow_mut().iter_mut().filter(|frame| {
            frame.conn == std::ptr::from_ref(conn) as usize
                && frame.source == event.source
                && frame
                    .session
                    .as_deref()
                    .is_none_or(|sid| sid == event.session_id)
        }) {
            if let Some(journal) = &mut frame.journal {
                journal.push(OrderChange::Note {
                    session: event.session_id.into(),
                    uid: event.event_uid.into(),
                    ts_ms: event.ts_ms,
                });
                continue;
            }
            let group = frame.groups.entry(event.session_id.into()).or_default();
            if let Some(&index) = group.positions.get(event.event_uid) {
                group.ordered[index].0 = event.ts_ms;
            } else {
                group
                    .positions
                    .insert(event.event_uid.into(), group.ordered.len());
                group.ordered.push((event.ts_ms, event.event_uid.into()));
            }
        }
    });
}

/// Forget only a parser's explicitly retired local event share. Do not filter
/// against database membership at finish: an unexplained disappearance or a
/// moved timestamp must still reject the complete-read observation.
pub(super) fn forget(conn: &Connection, source: &str, session: &str, uids: &[String]) {
    if uids.is_empty() {
        return;
    }
    FRAMES.with(|frames| {
        for frame in frames.borrow_mut().iter_mut().filter(|frame| {
            frame.conn == std::ptr::from_ref(conn) as usize
                && frame.source == source
                && frame.session.as_deref().is_none_or(|sid| sid == session)
        }) {
            if let Some(journal) = &mut frame.journal {
                journal.extend(uids.iter().map(|uid| OrderChange::Forget {
                    session: session.into(),
                    uid: uid.clone(),
                }));
                continue;
            }
            if let Some(group) = frame.groups.get_mut(session) {
                group.ordered.retain(|(_, uid)| !uids.contains(uid));
                group.positions = group
                    .ordered
                    .iter()
                    .enumerate()
                    .map(|(index, (_, uid))| (uid.clone(), index))
                    .collect();
            }
        }
    });
}

/// Record a transcript's own prompt insert while its file is provisional.
pub(super) fn note_claude_prompt(conn: &Connection, timestamp: i64, prompt: &str, inserted: bool) {
    FRAMES.with(|frames| {
        if let Some(frame) = frames.borrow_mut().iter_mut().rev().find(|frame| {
            frame.conn == std::ptr::from_ref(conn) as usize && frame.journal.is_some()
        }) {
            let note = if inserted {
                super::claude_progress::prompts::Note::Inserted(conn.last_insert_rowid())
            } else {
                super::claude_progress::prompts::Note::Retained(timestamp, prompt.to_owned())
            };
            frame.prompts.push(note);
        }
    });
}

impl Capture<'_> {
    fn take(&self) -> Option<Frame> {
        FRAMES.with(|frames| {
            let mut frames = frames.borrow_mut();
            let index = frames
                .iter()
                .position(|frame| Rc::ptr_eq(&frame.id, &self.id))?;
            Some(frames.remove(index))
        })
    }

    /// Save this slice's changes in the same transaction as its evidence and
    /// byte cursor. The first observation of a UID keeps its position, even
    /// when a later record moves its timestamp.
    pub(super) fn persist(mut self, locator: &str, generation: i64) -> Result<()> {
        let frame = self
            .take()
            .ok_or_else(|| anyhow::anyhow!("Claude journal disappeared"))?;
        let journal = frame.journal.unwrap_or_default();
        super::claude_progress::prompts::record(self.conn, locator, generation, frame.prompts)?;
        let mut note = self.conn.prepare_cached(
            "INSERT INTO claude_pending_order(locator,session_id,event_uid,ts_ms)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(locator,session_id,event_uid) DO UPDATE SET ts_ms=excluded.ts_ms",
        )?;
        let mut forget = self.conn.prepare_cached(
            "DELETE FROM claude_pending_order
             WHERE locator=?1 AND session_id=?2 AND event_uid=?3",
        )?;
        for change in journal {
            match change {
                OrderChange::Note {
                    session,
                    uid,
                    ts_ms,
                } => {
                    note.execute(rusqlite::params![locator, session, uid, ts_ms])?;
                }
                OrderChange::Forget { session, uid } => {
                    forget.execute(rusqlite::params![locator, session, uid])?;
                }
            }
        }
        self.settled = true;
        Ok(())
    }
    fn poison(&self) {
        // A complete outer wrapper must not certify a nested partial read.
        FRAMES.with(|frames| {
            for frame in frames.borrow_mut().iter_mut().filter(|frame| {
                frame.conn == std::ptr::from_ref(self.conn) as usize
                    && frame.source == self.source
                    && frame
                        .session
                        .as_deref()
                        .zip(self.session.as_deref())
                        .is_none_or(|(left, right)| left == right)
            }) {
                frame.complete = false;
            }
        });
    }
    pub(crate) fn discard(mut self) -> Result<()> {
        self.poison();
        self.take();
        if let Some(transaction) = self.transaction.take() {
            transaction.commit()?;
        }
        self.settled = true;
        Ok(())
    }
    pub(crate) fn finish(mut self) -> Result<()> {
        if let Some(frame) = self.take().filter(|frame| frame.complete) {
            for (sid, events) in frame.groups {
                crate::providers::file_history::reconcile_event_order(
                    self.conn,
                    &self.source,
                    &sid,
                    &events.ordered,
                )?;
            }
        }
        if let Some(transaction) = self.transaction.take() {
            transaction.commit()?;
        }
        self.settled = true;
        Ok(())
    }
}
impl Drop for Capture<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.poison();
        }
        self.take();
    }
}

#[cfg(test)]
mod tests;
