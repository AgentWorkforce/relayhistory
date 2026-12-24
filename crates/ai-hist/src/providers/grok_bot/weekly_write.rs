//! Writing a bot that has week sessions, or whose capture has the weekly
//! switch on (see [`super::weekly`]).
//!
//! An entry is routed by its native id first: one the store already holds in
//! any session of the bot is written to that session again, so an entry the
//! app updates later (a widget answered after it was captured) or a recapture
//! lands where it lives, whichever way the switch moved since. One whose
//! session was forgotten goes back to that session. Any other entry
//! goes where the switch says: the session of its own UTC ISO week, or the
//! per-bot session with the switch off. Only sessions that receive an entry
//! are written, and the window's markers go with its first routed entry.
use super::normalize::{self, SessionWrite};
use super::window::{captured_through, Held, Window};
use super::*;
use crate::relationship_capture::{record_relationship, ObservedRelationship};
use crate::relationship_graph::RELATIONSHIP_CONTINUATION;
use rusqlite::{params, OptionalExtension};
use std::collections::BTreeMap;

/// A `sessions` row of the bot `?2` (source `?1`): the bot id itself or a
/// `<bot>@YYYY-Www` session, not another bot whose native id only starts so.
/// The range keeps the lookup on the catalog's key; the rest makes it exact.
const BOT_SESSION: &str = "source=?1 AND session_id>=?2 AND session_id<?2||'A' \
     AND (session_id=?2 OR (substr(session_id,1,length(?2))=?2 \
       AND substr(session_id,length(?2)+1) GLOB '@[0-9][0-9][0-9][0-9]-W[0-9][0-9]'))";

/// The evidence kind of a continuation edge between a bot's sessions.
const WEEK_EVIDENCE: &str = "grok_bot_iso_week";

/// `session_id IN` the bot's sessions, with the bot bound to `?2`.
pub(super) fn in_bot_sessions() -> String {
    format!("session_id IN (SELECT session_id FROM sessions WHERE {BOT_SESSION})")
}

/// Every catalogued session of the bot, in id order: the per-bot session
/// first, then its weeks oldest first.
pub(super) fn bot_sessions(conn: &Connection, bot: &str) -> Result<Vec<String>> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT session_id FROM sessions WHERE {BOT_SESSION} ORDER BY session_id"
    ))?;
    let rows = statement.query_map(params![ID, bot], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn has_weeks(conn: &Connection, bot: &str) -> Result<bool> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM sessions WHERE {BOT_SESSION} AND session_id<>?2)"),
        params![ID, bot],
        |row| row.get(0),
    )?)
}

/// Refuses a replica whose bot already has a session bound to another replica
/// file that still exists, such as the same bot id in another account slot,
/// checking every session of the bot as `file_history::check_identity` does.
pub(super) fn check_identity(conn: &Connection, bot: &str, path: &Path) -> Result<()> {
    for sid in bot_sessions(conn, bot)? {
        normalize::check_identity(conn, &sid, path)?;
    }
    Ok(())
}

/// The session of the bot that already holds entry `id`. Every entry kind
/// writes one event or marker keyed by its own id with no parent; rows it
/// adds under itself (voice turns, a widget's answer) name it as parent.
pub(super) fn held_by(conn: &Connection, bot: &str, id: &str) -> Result<Option<String>> {
    let scope = in_bot_sessions();
    Ok(conn
        .prepare_cached(&format!(
            "SELECT session_id FROM (\
               SELECT session_id FROM session_events WHERE source=?1 AND {scope} \
                 AND message_id=?3 AND parent_id IS NULL \
               UNION ALL \
               SELECT session_id FROM session_markers WHERE source=?1 AND {scope} \
                 AND marker_uid=?3 AND parent_id IS NULL \
                 AND kind NOT IN ('truncated_tail','lost_tail')) \
             ORDER BY session_id LIMIT 1"
        ))?
        .query_row(params![ID, bot, id], |row| row.get(0))
        .optional()?)
}

/// The session of the bot that an entry belongs to already: the one holding
/// it, else the forgotten one that held it.
fn owner(conn: &Connection, bot: &str, id: &str, ts: Option<i64>) -> Result<Option<String>> {
    if let Some(sid) = held_by(conn, bot, id)? {
        return Ok(Some(sid));
    }
    match ts {
        Some(ts) => forgotten_owner(conn, bot, ts),
        None => Ok(None),
    }
}

/// The session whose evidence was forgotten that held entries around `ts`, so
/// a recapture restores them there whichever way the switch has moved since.
/// Forgetting deletes the entry ids but keeps the catalog row: its activity
/// window says which entries it held. It must have been written, not only
/// listed (see [`was_written`]). A week takes only entries of its own week, and is preferred to the per-bot
/// session, whose window is wider. Entries that come back only
/// after others restored the session go where the switch says.
fn forgotten_owner(conn: &Connection, bot: &str, ts: i64) -> Result<Option<String>> {
    let sql = format!(
        "SELECT session_id FROM sessions WHERE {BOT_SESSION} \
           AND ?3 BETWEEN first_activity_ms AND last_activity_ms \
         ORDER BY session_id DESC"
    );
    let candidates = conn
        .prepare_cached(&sql)?
        .query_map(params![ID, bot, ts], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    let own_week = weekly::week_of(ts);
    for sid in candidates {
        let week = weekly::week_in(bot, &sid);
        if (week.is_none() || week == own_week.as_deref())
            && !holds_entries(conn, &sid)?
            && was_written(conn, bot, &sid)?
        {
            return Ok(Some(sid));
        }
    }
    Ok(None)
}

/// Whether a capture ever wrote a session that may hold no evidence now. Forgetting
/// keeps its prompt or reply excerpt and its continuation edges, and discovery
/// sets neither on a session it only lists.
fn was_written(conn: &Connection, bot: &str, sid: &str) -> Result<bool> {
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE source=?1 AND session_id=?3 \
             AND (first_prompt IS NOT NULL OR last_assistant_text IS NOT NULL)) \
           OR EXISTS(SELECT 1 FROM session_relationships WHERE source=?1 \
             AND parent_session_id IN (SELECT session_id FROM sessions WHERE {BOT_SESSION}) \
             AND relationship=?4 AND evidence_kind=?5 \
             AND (parent_session_id=?3 OR child_session_id=?3))"
    );
    Ok(conn.prepare_cached(&sql)?.query_row(
        params![ID, bot, sid, RELATIONSHIP_CONTINUATION, WEEK_EVIDENCE],
        |row| row.get(0),
    )?)
}

/// The session shallow discovery lists for a bot: the one that already owns
/// the tail's last entry, else with the switch on the week of that entry's
/// own time (not a voice call's later turns, which stay with the call), else
/// the bot itself.
pub(super) fn listed_session(
    conn: Option<&Connection>,
    bot: &str,
    last_id: Option<&str>,
    last_ts: Option<i64>,
) -> Result<String> {
    if let (Some(conn), Some(id)) = (conn, last_id) {
        if let Some(sid) = owner(conn, bot, id, last_ts)? {
            return Ok(sid);
        }
    }
    Ok(
        match last_ts
            .filter(|_| weekly::enabled())
            .and_then(weekly::week_of)
        {
            Some(week) => weekly::session_id(bot, &week),
            None => bot.to_owned(),
        },
    )
}

pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    let bot = format::string(payload, "session_id")?;
    check_identity(conn, bot, path)?;
    let replica = &payload["replica"];
    let entries = format::valid_replica(replica)?;
    let roster = normalize::roster_row(payload, bot);
    let window = Window {
        replica,
        entries: &entries,
        first: normalize::first_ts(replica, roster, &entries)?,
        // What every session of the bot held before this capture wrote.
        captured_through: captured_through(conn, bot, Held::Bot)?,
    };
    let routes = route(conn, bot, &entries, payload["weekly"] == true)?;
    let mut inserted = 0;
    for (sid, session_entries) in &routes.sessions {
        inserted += normalize::write_session(
            conn,
            &SessionWrite {
                id: sid,
                path,
                roster,
                entries: session_entries,
                first: normalize::first_ts(replica, roster, session_entries)?,
                title_suffix: weekly::week_in(bot, sid),
                pinned: None,
                window: (routes.markers.as_deref() == Some(sid.as_str())).then_some(window),
            },
        )?;
    }
    let chain = Chain {
        conn,
        bot,
        path,
        sessions: written_sessions(conn, bot)?,
    };
    for sid in routes.sessions.keys() {
        chain.link(sid)?;
    }
    if routes.sessions.contains_key(bot) {
        // An older entry may have moved the per-bot session's start before the
        // first week, which then continues it.
        if let Some(first) = chain.sessions.iter().find(|sid| *sid != bot) {
            chain.link(first)?;
        }
    }
    pin(conn, bot, roster)?;
    Ok(inserted)
}

/// One capture's entries by the session each goes to.
struct Routes<'a> {
    sessions: BTreeMap<String, Vec<&'a Value>>,
    /// The session of the window's first routed entry, which takes its markers.
    markers: Option<String>,
}

fn route<'a>(
    conn: &Connection,
    bot: &str,
    entries: &[&'a Value],
    weekly: bool,
) -> Result<Routes<'a>> {
    let mut routes = Routes {
        sessions: BTreeMap::new(),
        markers: None,
    };
    for &entry in entries {
        crate::ingest::check_capture_cancelled()?;
        let sid = target(conn, bot, entry, weekly)?;
        routes.markers.get_or_insert_with(|| sid.clone());
        routes.sessions.entry(sid).or_default().push(entry);
    }
    Ok(routes)
}

/// Where one entry goes: the session that already owns it, else its own
/// week (switch on) or the per-bot session (switch off, or a time with no ISO
/// week, outside years 1-9999).
fn target(conn: &Connection, bot: &str, entry: &Value, weekly: bool) -> Result<String> {
    let ts = entry["timestampMs"].as_i64();
    if let Some(sid) = owner(conn, bot, format::string(entry, "id")?, ts)? {
        return Ok(sid);
    }
    Ok(match ts.filter(|_| weekly).and_then(weekly::week_of) {
        Some(week) => weekly::session_id(bot, &week),
        None => bot.to_owned(),
    })
}

/// The bot's sessions after a capture wrote, for its continuation edges.
struct Chain<'a> {
    conn: &'a Connection,
    bot: &'a str,
    path: &'a Path,
    /// In id order: the per-bot session, then weeks oldest first.
    sessions: Vec<String>,
}

impl Chain<'_> {
    /// Recomputes the edges around a week session this capture wrote: its
    /// predecessor (the latest earlier week, else the per-bot session when
    /// that starts no later) continues into it, and it continues into the
    /// earliest later week, so a late week takes its place in the chain.
    fn link(&self, week: &str) -> Result<()> {
        if weekly::week_in(self.bot, week).is_none() {
            return Ok(());
        }
        let weeks: Vec<&str> = self
            .sessions
            .iter()
            .map(String::as_str)
            .filter(|sid| *sid != self.bot)
            .collect();
        let Some(at) = weeks.iter().position(|sid| *sid == week) else {
            return Ok(());
        };
        let previous = match at.checked_sub(1) {
            Some(index) => Some(weeks[index]),
            None => self.per_bot_before(week)?,
        };
        if let Some(previous) = previous {
            self.continuation(previous, week)?;
        }
        if let Some(next) = weeks.get(at + 1) {
            self.continuation(week, next)?;
        }
        Ok(())
    }

    /// The per-bot session, when it exists and starts no later than `week`:
    /// one created after the bot's weeks (the switch turned off) precedes none.
    fn per_bot_before(&self, week: &str) -> Result<Option<&str>> {
        if self.sessions.first().map(String::as_str) != Some(self.bot) {
            return Ok(None);
        }
        let bot_start = session_start(self.conn, self.bot)?;
        let week_start = session_start(self.conn, week)?;
        Ok(match (bot_start, week_start) {
            (Some(bot), Some(week)) if bot > week => None,
            _ => Some(self.bot),
        })
    }

    /// The entry the stored continuation edge `uid` cites: its id and time.
    fn cited_entry(&self, uid: &str) -> Result<Option<(String, Option<i64>)>> {
        Ok(self
            .conn
            .query_row(
                &format!(
                    "SELECT evidence_ref, spawned_at_ms FROM session_relationships WHERE source=?1 \
                       AND parent_session_id IN (SELECT session_id FROM sessions WHERE {BOT_SESSION}) \
                       AND relationship_uid=?3 AND evidence_ref IS NOT NULL LIMIT 1"
                ),
                params![ID, self.bot, uid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    /// Records `parent` → `child`, first dropping any other parent's edge
    /// into `child`, so each week keeps exactly one incoming continuation. Its
    /// time and evidence are the child's earliest stored entry, not the first
    /// one of the current window.
    fn continuation(&self, parent: &str, child: &str) -> Result<()> {
        let uid = continuation_uid(child);
        let start = earliest_entry(self.conn, child)?;
        // A forgotten child has no entry to cite; the edge it has still does.
        // Its id and time stay together: the catalog's start can be that of an
        // earlier entry discovery saw and no capture stored.
        let (evidence_ref, spawned_at_ms) = match &start {
            Some((ts, id)) => (Some(id.clone()), Some(*ts)),
            None => match self.cited_entry(&uid)? {
                Some((id, ts)) => (Some(id), ts),
                None => (None, session_start(self.conn, child)?),
            },
        };
        self.conn.execute(
            &format!(
                "DELETE FROM session_relationships WHERE source=?1 \
                   AND parent_session_id IN (SELECT session_id FROM sessions WHERE {BOT_SESSION}) \
                   AND relationship_uid=?3 AND parent_session_id<>?4"
            ),
            params![ID, self.bot, uid, parent],
        )?;
        record_relationship(
            self.conn,
            &ObservedRelationship {
                source: ID,
                parent_session_id: parent,
                child_session_id: Some(child),
                relationship: RELATIONSHIP_CONTINUATION,
                evidence_kind: WEEK_EVIDENCE,
                evidence_locator: Some(&self.path.to_string_lossy()),
                evidence_ref: evidence_ref.as_deref(),
                child_has_events: start.is_some(),
                spawned_at_ms,
                relationship_uid: Some(&uid),
                ..ObservedRelationship::default()
            },
        )
    }
}

/// The one uid every continuation edge into `child` has.
fn continuation_uid(child: &str) -> String {
    format!("{RELATIONSHIP_CONTINUATION}:{child}")
}

/// The links of the bot's continuation chain, in id order: the sessions that
/// hold an entry, and those that were written and then forgotten, whose edges
/// forgetting keeps. A session discovery only listed is no link.
fn written_sessions(conn: &Connection, bot: &str) -> Result<Vec<String>> {
    let mut written = Vec::new();
    for sid in bot_sessions(conn, bot)? {
        if holds_entries(conn, &sid)? || was_written(conn, bot, &sid)? {
            written.push(sid);
        }
    }
    Ok(written)
}

pub(super) fn holds_entries(conn: &Connection, sid: &str) -> Result<bool> {
    let sql = format!("SELECT EXISTS({})", entry_rows("session_id=?2"));
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![ID, sid], |row| row.get(0))?)
}

/// The rows native entries wrote (`session_id`, `ts`, `uid`) in `scope`, with
/// `?1` the source. Rows an entry adds under itself (voice turns, widget
/// answers) and window markers are not entries.
fn entry_rows(scope: &str) -> String {
    format!(
        "SELECT session_id, ts_ms AS ts, event_uid AS uid FROM session_events \
           WHERE source=?1 AND {scope} AND parent_id IS NULL \
             AND raw_kind IS NOT 'voice-call/turn' \
         UNION ALL \
         SELECT session_id, ts_ms, marker_uid FROM session_markers \
           WHERE source=?1 AND {scope} AND parent_id IS NULL AND ts_ms IS NOT NULL \
             AND kind NOT IN ('truncated_tail','lost_tail')"
    )
}

/// A session's earliest stored native entry: its time and id.
fn earliest_entry(conn: &Connection, sid: &str) -> Result<Option<(i64, String)>> {
    let sql = format!(
        "SELECT ts, uid FROM ({}) ORDER BY ts, uid LIMIT 1",
        entry_rows("session_id=?2")
    );
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![ID, sid], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?)
}

/// When a session starts: its earliest stored entry, else (forgotten) the start
/// its catalog row keeps.
fn session_start(conn: &Connection, sid: &str) -> Result<Option<i64>> {
    if let Some((ts, _)) = earliest_entry(conn, sid)? {
        return Ok(Some(ts));
    }
    Ok(conn
        .query_row(
            "SELECT first_activity_ms FROM sessions WHERE source=?1 AND session_id=?2",
            params![ID, sid],
            |row| row.get(0),
        )
        .optional()?
        .flatten())
}

/// The roster's `pinned` goes to the bot's newest session, the one holding
/// its latest entry, and every other session of the bot is explicitly not
/// pinned, including weeks no longer in the window. A roster that does not
/// carry `pinned` changes nothing.
fn pin(conn: &Connection, bot: &str, roster: Option<&Value>) -> Result<()> {
    let Some(pinned) = roster.and_then(|row| row["pinned"].as_bool()) else {
        return Ok(());
    };
    let newest: Option<String> = conn
        .query_row(
            &format!(
                "SELECT session_id FROM ({}) ORDER BY ts DESC, session_id DESC LIMIT 1",
                entry_rows(&in_bot_sessions())
            ),
            params![ID, bot],
            |row| row.get(0),
        )
        .optional()?;
    for sid in bot_sessions(conn, bot)? {
        let lifecycle = crate::SessionLifecycle {
            pinned: Some(pinned && newest.as_deref() == Some(sid.as_str())),
            ..Default::default()
        };
        crate::session_lifecycle::set_session_lifecycle(conn, ID, &sid, &lifecycle)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bots_sessions_leave_out_another_bot_whose_id_starts_the_same() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE sessions (source TEXT, session_id TEXT)")
            .unwrap();
        for sid in [
            "bot",
            "bot@2026-W53",
            "bot@x",
            "bot@x@2026-W53",
            "bot@2026-W5",
            "bot2",
        ] {
            conn.execute("INSERT INTO sessions VALUES (?1, ?2)", params![ID, sid])
                .unwrap();
        }
        assert_eq!(bot_sessions(&conn, "bot").unwrap(), ["bot", "bot@2026-W53"]);
        assert_eq!(
            bot_sessions(&conn, "bot@x").unwrap(),
            ["bot@x", "bot@x@2026-W53"]
        );
        assert!(has_weeks(&conn, "bot").unwrap());
        assert!(!has_weeks(&conn, "bot2").unwrap());
    }
}
