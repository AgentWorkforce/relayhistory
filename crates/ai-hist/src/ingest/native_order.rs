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
    prompt_locator: Option<String>,
    check_prompts: bool,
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
    begin_capture(conn, source, session, None)
}

pub(super) fn journal<'a>(conn: &'a Connection, locator: &str) -> Result<Capture<'a>> {
    anyhow::ensure!(
        !conn.is_autocommit(),
        "Claude order journal requires a write unit"
    );
    begin_capture(conn, "claude", None, Some(locator))
}

fn begin_capture<'a>(
    conn: &'a Connection,
    source: &str,
    session: Option<&str>,
    locator: Option<&str>,
) -> Result<Capture<'a>> {
    let claude_write = super::claude_write_fence::acquire(conn, source)?;
    let transaction = crate::store::immediate_transaction_if_autocommit(conn)?;
    // For ordinary short reads one empty-index probe avoids a lookup per
    // record. No competing Claude writer can add claims under the fence.
    let check_prompts = locator.is_some()
        || (source == "claude"
            && conn
                .prepare_cached("SELECT 1 FROM claude_project_prompts LIMIT 1")?
                .exists([])?);
    let id = Rc::new(());
    FRAMES.with(|frames| {
        frames.borrow_mut().push(Frame {
            id: id.clone(),
            conn: std::ptr::from_ref(conn) as usize,
            source: source.into(),
            session: session.map(str::to_owned),
            groups: BTreeMap::new(),
            complete: true,
            journal: locator.map(|_| Vec::new()),
            prompt_locator: locator.map(str::to_owned),
            check_prompts,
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

/// Suffix reads without an order frame must still check prior claims.
pub(super) fn check_claude_prompts(conn: &Connection) -> bool {
    FRAMES.with_borrow(|frames| {
        frames
            .iter()
            .rev()
            .find(|frame| {
                frame.conn == std::ptr::from_ref(conn) as usize && frame.source == "claude"
            })
            .is_none_or(|frame| frame.check_prompts)
    })
}

/// Make a new projection visible even to a replacement in the same slice.
pub(super) fn note_claude_prompt(conn: &Connection, message_uuid: &str) -> Result<()> {
    FRAMES.with_borrow(|frames| {
        if let Some(locator) = frames
            .iter()
            .rev()
            .filter(|frame| frame.conn == std::ptr::from_ref(conn) as usize)
            .find_map(|frame| frame.prompt_locator.as_deref())
        {
            super::claude_progress::prompts::record(conn, locator, message_uuid)?;
        }
        Ok(())
    })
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
    pub(super) fn persist(mut self, locator: &str) -> Result<()> {
        let frame = self
            .take()
            .ok_or_else(|| anyhow::anyhow!("Claude journal disappeared"))?;
        let journal = frame.journal.unwrap_or_default();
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
