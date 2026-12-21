//! A capture window's gap markers. The app keeps only a bounded tail, so a
//! window that starts after entries the app cut gets a `truncated_tail`
//! marker, and a `lost_tail` one when no earlier capture held what was cut.
use super::normalize::marker;
use super::*;

/// A whole capture window, for its `truncated_tail` and `lost_tail` markers.
#[derive(Clone, Copy)]
pub(super) struct Window<'a> {
    pub(super) replica: &'a Value,
    /// Every valid entry of the window, the first being its head.
    pub(super) entries: &'a [&'a Value],
    pub(super) first: i64,
    /// What earlier captures held, read before this capture wrote anything.
    pub(super) captured_through: Option<i64>,
}

impl Window<'_> {
    /// A trimmed window's markers: `truncated_tail` for every trimmed window, and
    /// `lost_tail` when the store never held the entries the app cut before it.
    /// Truncation is judged from the native first entry, so a malformed `tbs0`
    /// that was skipped does not read as a trimmed window.
    pub(super) fn markers(&self, conn: &Connection, sid: &str) -> Result<()> {
        let Window {
            replica,
            entries,
            first,
            captured_through,
        } = *self;
        let Some(head) = entries.first() else {
            return Ok(());
        };
        let native_head = &replica["value"]["entries"][0]["id"];
        if native_head == "tbs0" && !replica["value"]["precedingTimestampMs"].is_number() {
            return Ok(());
        }
        let uid = format!("window:{}", format::string(head, "id")?);
        let details = serde_json::json!({
            "firstEntryId": head["id"],
            "precedingTimestampMs": replica["value"]["precedingTimestampMs"]
        });
        marker(
            conn,
            sid,
            &uid,
            "truncated_tail",
            Some(first),
            None,
            &details,
        )?;
        let preceding = replica["value"]["precedingTimestampMs"].as_i64();
        let Some(reason) = lost_tail(captured_through, preceding, first) else {
            return Ok(());
        };
        let details = serde_json::json!({
            "firstEntryId": head["id"],
            "precedingTimestampMs": preceding,
            "capturedThroughMs": captured_through,
            "reason": reason,
            "basis": if preceding.is_some() { "preceding_timestamp" } else { "window_overlap" },
        });
        marker(
            conn,
            sid,
            &format!("lost:{}", format::string(head, "id")?),
            "lost_tail",
            Some(preceding.unwrap_or(first)),
            None,
            &details,
        )
    }
}

/// Which sessions `captured_through` reads.
#[derive(Clone, Copy)]
pub(super) enum Held {
    /// Exactly the session named.
    Session,
    /// The bot named and every one of its week sessions.
    Bot,
}

/// The newest native entry time this store already holds, from the events
/// and markers its entries wrote. Window markers are left out: they describe
/// a window, not an entry. So are a voice call's turn events: their times are
/// the call's own later turns (its marker keeps the entry's native time), and
/// they do not show that other entries up to them were captured.
pub(super) fn captured_through(conn: &Connection, sid: &str, held: Held) -> Result<Option<i64>> {
    let scope = match held {
        Held::Session => "session_id=?2".to_owned(),
        Held::Bot => weekly_write::in_bot_sessions(),
    };
    Ok(conn.query_row(
        &format!(
            "SELECT max(ts) FROM (\
               SELECT max(ts_ms) AS ts FROM session_events WHERE source=?1 AND {scope} \
                 AND raw_kind IS NOT 'voice-call/turn' \
               UNION ALL \
               SELECT max(ts_ms) FROM session_markers WHERE source=?1 AND {scope} \
                 AND kind NOT IN ('truncated_tail','lost_tail'))"
        ),
        rusqlite::params![ID, sid],
        |row| row.get(0),
    )?)
}

/// Why entries before a trimmed window are missing from the store, or `None`
/// when an earlier capture reaches the window. The app sets
/// `precedingTimestampMs` to the time of the newest entry it cut; without it,
/// only an earlier entry at or after the window's first one proves the
/// captures overlap. An entry the store never held because it was unkeyable
/// counts as lost, so the check errs towards reporting a gap. Times are the
/// app's milliseconds: a cut entry sharing its millisecond with a captured one
/// reads as captured, since the cut entries' ids are not in the window.
fn lost_tail(
    captured_through: Option<i64>,
    preceding: Option<i64>,
    window_start: i64,
) -> Option<&'static str> {
    match captured_through {
        None => Some("before_first_capture"),
        Some(held) if held < preceding.unwrap_or(window_start) => Some("between_captures"),
        Some(_) => None,
    }
}
