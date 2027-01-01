//! Weekly Grok Bot sessions (default off).
//!
//! A Grok Bot keeps one conversation that never ends, so one session per bot
//! grows without bound. With `AI_HIST_GROK_BOT_WEEKLY=1`, each entry is
//! stored in the session of its own UTC ISO week, `<bot id>@<YYYY>-W<ww>`,
//! and each week is linked to the bot's previous session by a `continuation`
//! edge. The week comes from the entry's own native timestamp, so a recaptured
//! or late entry always lands in the same session.
//!
//! Sessions captured before the switch keep the bot id and are never
//! re-split: the app keeps only a sliding tail, so re-splitting them would
//! lose entries no longer on disk. An entry the store already holds stays in
//! the session holding it, in either switch direction (see `weekly_write`).
use chrono::{DateTime, Datelike};

/// The switch. Exactly `1` turns weekly sessions on.
pub(crate) const WEEKLY_ENV: &str = "AI_HIST_GROK_BOT_WEEKLY";

pub(super) fn enabled() -> bool {
    std::env::var(WEEKLY_ENV).is_ok_and(|value| value == "1")
}

/// The UTC ISO week of `ts_ms` as `YYYY-Www`, or `None` outside years 1-9999.
pub(super) fn week_of(ts_ms: i64) -> Option<String> {
    let week = DateTime::from_timestamp_millis(ts_ms)?.iso_week();
    (1..=9999)
        .contains(&week.year())
        .then(|| format!("{:04}-W{:02}", week.year(), week.week()))
}

pub(super) fn session_id(bot: &str, week: &str) -> String {
    format!("{bot}@{week}")
}

/// The week of a session of `bot`: `YYYY-Www` for `<bot>@YYYY-Www`, `None`
/// for the per-bot session or another bot's.
pub(super) fn week_in<'a>(bot: &str, session_id: &'a str) -> Option<&'a str> {
    session_id
        .strip_prefix(bot)?
        .strip_prefix('@')
        .filter(|week| is_week(week))
}

/// The bot a session id belongs to: a week session's id without its
/// `@YYYY-Www` suffix, any other id unchanged.
pub(super) fn bot_of(session_id: &str) -> &str {
    match session_id.rsplit_once('@') {
        Some((bot, week)) if !bot.is_empty() && is_week(week) => bot,
        _ => session_id,
    }
}

fn is_week(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 8
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && &bytes[4..6] == b"-W"
        && bytes[6..].iter().all(u8::is_ascii_digit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weeks_follow_iso_rules_across_year_ends() {
        // 2026-12-31 is a Thursday in ISO week 53 of 2026; 2027-01-04 starts W01.
        assert_eq!(week_of(1_798_675_200_000).as_deref(), Some("2026-W53"));
        assert_eq!(week_of(1_799_020_800_000).as_deref(), Some("2027-W01"));
        // 2024-12-30 belongs to ISO year 2025.
        assert_eq!(week_of(1_735_516_800_000).as_deref(), Some("2025-W01"));
        assert_eq!(week_of(1_700_000_000_000).as_deref(), Some("2023-W46"));
        assert_eq!(week_of(i64::MAX), None);
    }

    #[test]
    fn bot_of_strips_only_a_week_suffix() {
        assert_eq!(bot_of("bot-1@2026-W51"), "bot-1");
        assert_eq!(bot_of("bot-1"), "bot-1");
        assert_eq!(bot_of("a@b@2026-W01"), "a@b");
        assert_eq!(bot_of("bot@x"), "bot@x");
        assert_eq!(bot_of("@2026-W01"), "@2026-W01");
        assert_eq!(session_id("bot-1", "2026-W05"), "bot-1@2026-W05");
        assert_eq!(week_in("bot-1", "bot-1@2026-W05"), Some("2026-W05"));
        assert_eq!(week_in("bot-1", "bot-1"), None);
        assert_eq!(week_in("bot", "bot-1@2026-W05"), None);
        // Week ids order chronologically as plain strings.
        assert!(session_id("b", "2026-W53") < session_id("b", "2027-W01"));
        assert!(session_id("b", "2026-W09") < session_id("b", "2026-W10"));
    }
}
