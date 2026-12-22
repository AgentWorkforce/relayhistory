//! Grok Bot weekly sessions (AI_HIST_GROK_BOT_WEEKLY=1), using only invented local blobs.
//!
//! The switch is process-wide, so every test here holds one lock for its whole
//! run and sets the switch itself.
#[path = "provider_support/grok_bot_fixture.rs"]
mod grok_bot_fixture;

use ai_hist::{
    CatalogQuery, DiscoveryOptions, ForgetOptions, ForgetScope, HydrateOptions, ProviderRoots,
    SessionQuery, SessionRef, SessionStore, Source, StoreOptions, SyncOptions,
};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};

const BOT: &str = "fixture-bot-complete";
const SWITCH: &str = "AI_HIST_GROK_BOT_WEEKLY";
static LOCK: Mutex<()> = Mutex::new(());

fn exclusive() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

fn weekly(on: bool) {
    if on {
        std::env::set_var(SWITCH, "1");
    } else {
        std::env::remove_var(SWITCH);
    }
}

fn open(home: &Path) -> SessionStore {
    SessionStore::open(
        StoreOptions::default()
            .db_path(home.join("weekly.db"))
            .roots(ProviderRoots::from_home(
                home.into(),
                home.join("opencode.db"),
            )),
    )
    .unwrap()
}

fn write_replica(path: &Path, entries: Value, preceding: Option<i64>) {
    let mut replica: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let persisted = entries
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["timestampMs"].as_i64())
        .max()
        .unwrap()
        + 1_000;
    replica["value"]["entries"] = entries;
    replica["value"]["persistedAt"] = persisted.into();
    match preceding {
        Some(ts) => replica["value"]["precedingTimestampMs"] = ts.into(),
        None => {
            replica["value"]
                .as_object_mut()
                .unwrap()
                .remove("precedingTimestampMs");
        }
    }
    std::fs::write(path, serde_json::to_vec(&replica).unwrap()).unwrap();
}

fn bot_sessions(store: &SessionStore) -> Vec<(String, Option<String>)> {
    let mut rows: Vec<_> = store
        .sessions(CatalogQuery::default())
        .map(Result::unwrap)
        .filter(|row| row.session_id == BOT || row.session_id.starts_with(&format!("{BOT}@")))
        .map(|row| (row.session_id, row.title))
        .collect();
    rows.sort();
    rows
}

fn evidence(store: &SessionStore, id: &str) -> ai_hist::SessionEvidence {
    store
        .session(
            &SessionRef::id(Source::GrokBot, id),
            SessionQuery::default(),
        )
        .unwrap()
        .unwrap_or_else(|| panic!("missing Grok Bot session {id}"))
}

fn texts(evidence: &ai_hist::SessionEvidence) -> Vec<String> {
    evidence
        .messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.text.clone())
        .collect()
}

// 2026-12-31T10:00Z is in ISO week 2026-W53; 2027-01-04T10:00Z starts 2027-W01.
const W53: i64 = 1_798_711_200_000;
const W01: i64 = 1_799_056_800_000;
// 2026-12-24T10:00Z, ISO week 2026-W52.
const W52: i64 = W53 - 7 * 86_400_000;

fn week(name: &str) -> String {
    format!("{BOT}@{name}")
}

fn ids(store: &SessionStore) -> Vec<String> {
    bot_sessions(store).into_iter().map(|(id, _)| id).collect()
}

fn text(id: &str, role: &str, content: &str, ts: i64) -> Value {
    json!({"kind":"message","id":id,"role":role,"content":content,"timestampMs":ts})
}

fn widget(id: &str, ts: i64, answer: Option<&str>) -> Value {
    let mut entry = json!({"kind":"send-message","id":id,"timestampMs":ts,
        "message":{"type":"widget","widget":{"prompt":"Pick a park","options":[{"label":"North"}]}}});
    if let Some(answer) = answer {
        entry["respondedValue"] = answer.into();
    }
    entry
}

/// Every continuation edge into `child`, as (parent, evidence ref, start).
fn continued_from(store: &SessionStore, child: &str) -> Vec<(String, Option<String>, Option<i64>)> {
    evidence(store, child)
        .relationships
        .into_iter()
        .filter(|edge| {
            edge.relationship == "continuation" && edge.child_session_id.as_deref() == Some(child)
        })
        .map(|edge| {
            (
                edge.parent_session_id,
                edge.evidence_ref,
                edge.spawned_at_ms,
            )
        })
        .collect()
}

fn discover(store: &SessionStore) {
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
}

fn sync(store: &SessionStore) {
    store.sync(SyncOptions::default().force(true)).unwrap();
}

#[test]
fn weekly_mode_splits_a_bot_by_iso_week_and_links_each_week_to_the_last() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            {"kind":"message","id":"tbs0","role":"user","content":"Week one prompt.","timestampMs":W53,"seq":0},
            {"kind":"send-message","id":"t0s1","message":{"type":"text","content":"Week one answer."},"timestampMs":W53 + 1_000,"seq":1},
            {"kind":"message","id":"t1u","role":"user","content":"Week two prompt.","timestampMs":W01,"seq":2},
            {"kind":"send-message","id":"t1s1","message":{"type":"text","content":"Week two answer."},"timestampMs":W01 + 1_000,"seq":3}
        ]),
        None,
    );
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    let w53 = format!("{BOT}@2026-W53");
    let w01 = format!("{BOT}@2027-W01");
    assert_eq!(
        bot_sessions(&store),
        vec![
            (w53.clone(), Some("Fixture Research Bot · 2026-W53".into())),
            (w01.clone(), Some("Fixture Research Bot · 2027-W01".into())),
        ]
    );
    assert_eq!(
        texts(&evidence(&store, &w53)),
        ["Week one prompt.", "Week one answer."]
    );
    assert_eq!(
        texts(&evidence(&store, &w01)),
        ["Week two prompt.", "Week two answer."]
    );
    let second = evidence(&store, &w01);
    let edge = second
        .relationships
        .iter()
        .find(|edge| edge.relationship == "continuation")
        .expect("continuation edge");
    assert_eq!(edge.parent_session_id, w53);
    assert_eq!(edge.child_session_id.as_deref(), Some(w01.as_str()));
    assert_eq!(edge.evidence_kind, "grok_bot_iso_week");
    assert_eq!(edge.evidence_ref.as_deref(), Some("t1u"));
    assert_eq!(edge.spawned_at_ms, Some(W01));
    // The first week continues nothing, and a week's profile is its bot's.
    assert!(!evidence(&store, &w53)
        .relationships
        .iter()
        .any(|edge| edge.relationship == "continuation"
            && edge.child_session_id.as_deref() == Some(w53.as_str())));
    let profile = store
        .session_profile(&SessionRef::id(Source::GrokBot, w01.as_str()))
        .unwrap()
        .unwrap();
    assert_eq!(profile.name.as_deref(), Some("Fixture Research Bot"));
    // Hydrating a week id goes through its bot's file and changes nothing.
    store
        .hydrate(
            &SessionRef::id(Source::GrokBot, w01.as_str()),
            HydrateOptions::default(),
        )
        .unwrap();
    assert_eq!(
        texts(&evidence(&store, &w01)),
        ["Week two prompt.", "Week two answer."]
    );
    // A recapture of the same window writes no second copy.
    store.sync(SyncOptions::default().force(true)).unwrap();
    assert_eq!(
        texts(&evidence(&store, &w53)),
        ["Week one prompt.", "Week one answer."]
    );
    weekly(false);
}

#[test]
fn switching_on_keeps_the_per_bot_session_and_continues_it_in_week_sessions() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
    store
        .hydrate(
            &SessionRef::id(Source::GrokBot, BOT),
            HydrateOptions::default(),
        )
        .unwrap();
    let before = texts(&evidence(&store, BOT));
    assert!(before.contains(&"Plan a fixture picnic.".to_owned()));

    // The window moves on: one entry the per-bot session already holds
    // (2023-W46) and one new entry a week later (2023-W47).
    weekly(true);
    let next_week: i64 = 1_700_604_800_000; // 2023-11-21T22:13:20Z, ISO week 2023-W47
    write_replica(
        &path,
        json!([
            {"kind":"send-message","id":"t0s8","message":{"type":"auto-review-approval","approval":{"summary":"Review a fixture command","surface":"terminal","status":"approved","command":"printf fixture"}},"timestampMs":1_700_000_008_000_i64,"seq":9},
            {"kind":"message","id":"t2u","role":"user","content":"A new week begins.","timestampMs":next_week,"seq":10}
        ]),
        Some(1_700_000_007_500),
    );
    store.sync(SyncOptions::default().force(true)).unwrap();
    let w47 = format!("{BOT}@2023-W47");
    assert_eq!(
        bot_sessions(&store)
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        [BOT, w47.as_str()]
    );
    // The per-bot session is unchanged, and the week holds only the new entry.
    assert_eq!(texts(&evidence(&store, BOT)), before);
    let week = evidence(&store, &w47);
    assert_eq!(texts(&week), ["A new week begins."]);
    let edge = week
        .relationships
        .iter()
        .find(|edge| edge.relationship == "continuation")
        .expect("continuation edge");
    assert_eq!(edge.parent_session_id, BOT);
    assert_eq!(edge.child_session_id.as_deref(), Some(w47.as_str()));
    // The window overlaps what the per-bot session holds, so nothing was lost;
    // its truncation marker goes with its first entry, which the per-bot
    // session holds.
    let per_bot = evidence(&store, BOT);
    assert!(!week.markers.iter().any(|marker| marker.kind == "lost_tail"));
    assert!(!per_bot
        .markers
        .iter()
        .any(|marker| marker.kind == "lost_tail"));
    assert!(!week
        .markers
        .iter()
        .any(|marker| marker.kind == "truncated_tail"));
    assert!(per_bot
        .markers
        .iter()
        .any(|marker| marker.kind == "truncated_tail"));
    weekly(false);
}

#[test]
fn a_gap_between_weekly_captures_is_reported_in_the_first_week_written() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            {"kind":"message","id":"tbs0","role":"user","content":"Week one prompt.","timestampMs":W53,"seq":0}
        ]),
        None,
    );
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
    store.sync(SyncOptions::default().force(true)).unwrap();
    // The app cut entries up to W01 + 5s that no capture saw.
    write_replica(
        &path,
        json!([
            {"kind":"message","id":"t9u","role":"user","content":"After the gap.","timestampMs":W01 + 10_000,"seq":90}
        ]),
        Some(W01 + 5_000),
    );
    store.sync(SyncOptions::default().force(true)).unwrap();
    let week = evidence(&store, &format!("{BOT}@2027-W01"));
    let lost: Vec<_> = week
        .markers
        .iter()
        .filter(|marker| marker.kind == "lost_tail")
        .collect();
    assert_eq!(lost.len(), 1, "{:?}", week.markers);
    let details = lost[0].payload.clone().unwrap();
    assert_eq!(details["reason"], "between_captures");
    assert_eq!(details["capturedThroughMs"], W53);
    assert_eq!(details["precedingTimestampMs"], W01 + 5_000);
    weekly(false);
}

#[test]
fn with_the_switch_off_a_week_the_store_does_not_list_does_not_hydrate() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    store
        .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
        .unwrap();
    let week = format!("{BOT}@2023-W46");
    assert!(store
        .hydrate(
            &SessionRef::id(Source::GrokBot, week.as_str()),
            HydrateOptions::default()
        )
        .is_err());
    assert_eq!(
        bot_sessions(&store)
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        [BOT]
    );
}

#[test]
fn a_widget_answered_after_switching_on_is_stored_with_its_question() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "Pick for me.", W53),
            widget("w1", W53 + 1_000, None)
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    sync(&store);
    weekly(true);
    write_replica(
        &path,
        json!([
            widget("w1", W53 + 1_000, Some("North")),
            text("u2", "user", "Next week.", W01)
        ]),
        Some(W53),
    );
    sync(&store);
    // The answer lands with its question in the per-bot session; only the new
    // entry starts a week.
    assert_eq!(ids(&store), [BOT.to_owned(), week("2027-W01")]);
    assert_eq!(
        texts(&evidence(&store, BOT)),
        ["Pick for me.", "Pick a park", "North"]
    );
    assert_eq!(texts(&evidence(&store, &week("2027-W01"))), ["Next week."]);
    weekly(false);
}

#[test]
fn a_widget_answered_after_switching_off_stays_in_its_week_without_an_empty_per_bot_session() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "Pick for me.", W53),
            widget("w1", W53 + 1_000, None)
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    sync(&store);
    weekly(false);
    write_replica(
        &path,
        json!([widget("w1", W53 + 1_000, Some("North"))]),
        Some(W53),
    );
    discover(&store);
    sync(&store);
    assert_eq!(ids(&store), [week("2026-W53")]);
    assert_eq!(
        texts(&evidence(&store, &week("2026-W53"))),
        ["Pick for me.", "Pick a park", "North"]
    );
}

#[test]
fn a_late_entry_older_than_the_per_bot_capture_gets_its_own_week() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let early = text("tbs0", "user", "Early.", W53);
    let late = text("u3", "user", "Later.", W01);
    write_replica(&path, json!([early, late]), None);
    let store = open(home.path());
    discover(&store);
    sync(&store);
    weekly(true);
    // An entry the app delivered late, older than the newest one captured.
    write_replica(
        &path,
        json!([
            early,
            text("u2", "user", "Delivered late.", W53 + 5_000),
            late
        ]),
        None,
    );
    sync(&store);
    assert_eq!(ids(&store), [BOT.to_owned(), week("2026-W53")]);
    assert_eq!(texts(&evidence(&store, BOT)), ["Early.", "Later."]);
    assert_eq!(
        texts(&evidence(&store, &week("2026-W53"))),
        ["Delivered late."]
    );
    weekly(false);
}

#[test]
fn switching_on_lists_no_week_for_a_tail_the_per_bot_session_holds() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    discover(&store);
    sync(&store);
    weekly(true);
    // The switch is part of the stamp, so discovery reads the bot again.
    discover(&store);
    assert_eq!(ids(&store), [BOT]);
    weekly(false);
}

#[test]
fn a_voice_call_running_past_a_week_boundary_is_listed_and_stored_in_its_own_week() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    // Sunday 2027-01-03T23:30Z (2026-W53); its last turn is Monday 00:30Z (2027-W01).
    let call = W01 - 37_800_000;
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "Call me.", call - 1_000),
            {"kind":"voice-call","id":"v1","timestampMs":call,"conversation":{"turns":[
                {"id":"v1-u","speaker":"user","text":"Hello.","atMs":call + 100},
                {"id":"v1-a","speaker":"assistant","text":"Good night.","atMs":W01 - 34_200_000}
            ]}}
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    assert_eq!(ids(&store), [week("2026-W53")]);
    sync(&store);
    assert_eq!(ids(&store), [week("2026-W53")]);
    weekly(false);
}

#[test]
fn only_the_newest_session_keeps_the_roster_pin() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let roster = grok_bot_fixture::persistence(home.path()).join(format!(
        "{}.blob",
        grok_bot_fixture::encode_key("sand.client.slice.account.fixture%7Cp.roster.last-roster")
    ));
    let pinned = |pinned: Option<bool>| {
        let mut row = json!({"id":BOT,"name":"Fixture Research Bot"});
        if let Some(pinned) = pinned {
            row["pinned"] = pinned.into();
        }
        std::fs::write(
            &roster,
            json!({"schemaVersion":4,"value":{"rows":[row]}}).to_string(),
        )
        .unwrap();
    };
    let pins = |store: &SessionStore| -> Vec<(String, Option<bool>)> {
        let mut rows: Vec<_> = store
            .sessions(CatalogQuery::default())
            .map(Result::unwrap)
            .filter(|row| row.session_id.starts_with(&format!("{BOT}@")))
            .map(|row| (row.session_id, row.lifecycle.pinned))
            .collect();
        rows.sort();
        rows
    };
    pinned(Some(true));
    write_replica(&path, json!([text("tbs0", "user", "One.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    sync(&store);
    assert_eq!(pins(&store), [(week("2026-W53"), Some(true))]);
    // The window moves into the next week and no longer holds the first.
    write_replica(&path, json!([text("u2", "user", "Two.", W01)]), Some(W53));
    sync(&store);
    assert_eq!(
        pins(&store),
        [
            (week("2026-W53"), Some(false)),
            (week("2027-W01"), Some(true))
        ]
    );
    // A roster that does not carry the pin changes nothing.
    pinned(None);
    sync(&store);
    assert_eq!(
        pins(&store),
        [
            (week("2026-W53"), Some(false)),
            (week("2027-W01"), Some(true))
        ]
    );
    weekly(false);
}

#[test]
fn a_late_week_takes_its_place_in_the_continuation_chain() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "W52.", W52),
            text("c", "user", "W01.", W01)
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    sync(&store);
    assert_eq!(
        continued_from(&store, &week("2027-W01")),
        [(week("2026-W52"), Some("c".into()), Some(W01))]
    );
    // An entry for the week between arrives late.
    write_replica(&path, json!([text("b", "user", "W53.", W53)]), Some(W52));
    sync(&store);
    assert_eq!(
        continued_from(&store, &week("2026-W53")),
        [(week("2026-W52"), Some("b".into()), Some(W53))]
    );
    assert_eq!(
        continued_from(&store, &week("2027-W01")),
        [(week("2026-W53"), Some("c".into()), Some(W01))]
    );
    assert_eq!(continued_from(&store, &week("2026-W52")), []);
    weekly(false);
}

#[test]
fn a_continuation_starts_at_the_weeks_earliest_stored_entry() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "W53.", W53),
            text("e1", "user", "First.", W01),
            text("e2", "user", "Second.", W01 + 1_000)
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    sync(&store);
    // The window no longer holds the week's first entry.
    write_replica(
        &path,
        json!([
            text("e2", "user", "Second.", W01 + 1_000),
            text("e3", "user", "Third.", W01 + 2_000)
        ]),
        Some(W01),
    );
    sync(&store);
    assert_eq!(
        continued_from(&store, &week("2027-W01")),
        [(week("2026-W53"), Some("e1".into()), Some(W01))]
    );
    weekly(false);
}

#[test]
fn sync_restores_a_forgotten_week_from_the_replica() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "W53.", W53),
            text("u2", "user", "W01.", W01)
        ]),
        None,
    );
    let store = open(home.path());
    store.sync(SyncOptions::default()).unwrap();
    let w53 = week("2026-W53");
    assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
    store
        .forget_evidence(
            ForgetScope::Sessions(vec![SessionRef::id(Source::GrokBot, w53.as_str())]),
            ForgetOptions::default(),
        )
        .unwrap();
    assert!(texts(&evidence(&store, &w53)).is_empty());
    // The file is unchanged; the sweep re-reads it because a week of its bot
    // lost evidence.
    store.sync(SyncOptions::default()).unwrap();
    assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
    assert_eq!(texts(&evidence(&store, &week("2027-W01"))), ["W01."]);
    weekly(false);
}

#[test]
fn a_second_live_replica_of_the_same_bot_cannot_write_into_its_weeks() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("tbs0", "user", "Mine.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    sync(&store);
    // The same bot id in another account slot, with an entry for a new week.
    let other = grok_bot_fixture::persistence(home.path()).join(format!(
        "{}.blob",
        grok_bot_fixture::encode_key(&format!(
            "sand.client.slice.account.fixture%7Cs.transcript.replicas.{BOT}"
        ))
    ));
    std::fs::copy(&path, &other).unwrap();
    write_replica(&other, json!([text("x1", "user", "Not mine.", W01)]), None);
    discover(&store);
    sync(&store);
    assert_eq!(ids(&store), [week("2026-W53")]);
    assert_eq!(texts(&evidence(&store, &week("2026-W53"))), ["Mine."]);
    weekly(false);
}

#[test]
fn a_week_listed_but_never_written_takes_no_pin_and_no_place_in_the_chain() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let roster = grok_bot_fixture::persistence(home.path()).join(format!(
        "{}.blob",
        grok_bot_fixture::encode_key("sand.client.slice.account.fixture%7Cp.roster.last-roster")
    ));
    std::fs::write(
        &roster,
        json!({"schemaVersion":4,"value":{"rows":[{"id":BOT,"name":"Fixture Research Bot","pinned":true}]}})
            .to_string(),
    )
    .unwrap();
    let first = text("tbs0", "user", "One.", W53);
    write_replica(&path, json!([first]), None);
    let store = open(home.path());
    // Discovery lists the tail's week, then the switch goes off before a sync.
    discover(&store);
    weekly(false);
    sync(&store);
    let pins = |store: &SessionStore| -> Vec<(String, Option<bool>)> {
        let mut rows: Vec<_> = store
            .sessions(CatalogQuery::default())
            .map(Result::unwrap)
            .map(|row| (row.session_id, row.lifecycle.pinned))
            .filter(|(id, _)| id.starts_with(BOT))
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(
        pins(&store),
        [
            (BOT.to_owned(), Some(true)),
            (week("2026-W53"), Some(false))
        ]
    );
    weekly(true);
    write_replica(&path, json!([first, text("u2", "user", "Two.", W01)]), None);
    sync(&store);
    assert_eq!(
        continued_from(&store, &week("2027-W01")),
        [(BOT.to_owned(), Some("u2".into()), Some(W01))]
    );
    assert_eq!(
        pins(&store),
        [
            (BOT.to_owned(), Some(false)),
            (week("2026-W53"), Some(false)),
            (week("2027-W01"), Some(true))
        ]
    );
    weekly(false);
}

fn forget(store: &SessionStore, id: &str) {
    store
        .forget_evidence(
            ForgetScope::Sessions(vec![SessionRef::id(Source::GrokBot, id)]),
            ForgetOptions::default(),
        )
        .unwrap();
    assert!(texts(&evidence(store, id)).is_empty());
}

#[test]
fn a_week_forgotten_before_switching_off_is_restored_to_its_week() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("tbs0", "user", "W53.", W53),
            text("t1", "user", "W01.", W01)
        ]),
        None,
    );
    let store = open(home.path());
    discover(&store);
    sync(&store);
    let (w53, w01) = (week("2026-W53"), week("2027-W01"));
    // The older week, then the one the tail is in.
    for forgotten in [&w53, &w01] {
        weekly(true);
        forget(&store, forgotten);
        weekly(false);
        discover(&store);
        sync(&store);
        assert_eq!(ids(&store), [w53.clone(), w01.clone()]);
        weekly(true);
        sync(&store);
        assert_eq!(ids(&store), [w53.clone(), w01.clone()]);
        assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
        assert_eq!(texts(&evidence(&store, &w01)), ["W01."]);
    }
    weekly(false);
}

#[test]
fn a_per_bot_session_forgotten_before_switching_on_is_restored_whole() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let before = [
        text("tbs0", "user", "W53.", W53),
        text("t1", "user", "W01.", W01),
    ];
    write_replica(&path, json!(before), None);
    let store = open(home.path());
    discover(&store);
    sync(&store);
    forget(&store, BOT);
    weekly(true);
    let [first, second] = before;
    write_replica(
        &path,
        json!([first, second, text("t2", "user", "After.", W01 + 1_000)]),
        None,
    );
    discover(&store);
    sync(&store);
    let w01 = week("2027-W01");
    assert_eq!(ids(&store), [BOT.to_owned(), w01.clone()]);
    assert_eq!(texts(&evidence(&store, BOT)), ["W53.", "W01."]);
    assert_eq!(texts(&evidence(&store, &w01)), ["After."]);
    weekly(false);
}

#[test]
fn a_per_bot_session_listed_but_never_written_does_not_take_weekly_entries() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("tbs0", "user", "W53.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    weekly(true);
    sync(&store);
    assert_eq!(texts(&evidence(&store, &week("2026-W53"))), ["W53."]);
    assert!(texts(&evidence(&store, BOT)).is_empty());
    weekly(false);
}

#[test]
fn discovery_dates_a_session_only_from_an_entry_it_owns() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let sunday = text("tbs0", "user", "W53.", W53);
    let monday = text("t1", "user", "Per bot.", W01);
    write_replica(&path, json!([sunday]), None);
    let store = open(home.path());
    discover(&store);
    sync(&store);
    weekly(false);
    write_replica(&path, json!([sunday, monday]), None);
    discover(&store);
    sync(&store);
    assert_eq!(start(&store, BOT), Some(W01));
    weekly(true);
    discover(&store);
    assert_eq!(start(&store, BOT), Some(W01));
    // The per-bot session's entry heads the window of a later week entry.
    let tuesday = text("t2", "user", "Week.", W01 + 1_000);
    write_replica(&path, json!([monday, tuesday]), Some(W53));
    discover(&store);
    sync(&store);
    discover(&store);
    assert_eq!(start(&store, &week("2027-W01")), Some(W01 + 1_000));
    assert_eq!(start(&store, BOT), Some(W01));
    weekly(false);
}

fn start(store: &SessionStore, id: &str) -> Option<i64> {
    store
        .sessions(CatalogQuery::default())
        .map(Result::unwrap)
        .find(|row| row.session_id == id)
        .unwrap()
        .first_activity_ms
}

#[test]
fn a_call_longer_than_the_discovery_head_still_dates_its_own_week_only() {
    let _guard = exclusive();
    weekly(true);
    for (call_ts, expected) in [(W01, Some(W01)), (W53, None)] {
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        let after = text("t1", "user", "Short.", W01 + 60_000);
        write_with_long_call(&path, &[], ("tbs0", call_ts, W01), 400, &[after]);
        let store = open(home.path());
        discover(&store);
        assert_eq!(start(&store, &week("2027-W01")), expected);
    }
    weekly(false);
}

/// Writes a replica whose call, between `before` and `after`, has `turns`
/// turns from `turns_at`, with its header before its body as the app writes it.
fn write_with_long_call(
    path: &Path,
    before: &[Value],
    (id, ts, turns_at): (&str, i64, i64),
    turns: i64,
    after: &[Value],
) {
    let header = json!({"kind":"voice-call","id":id,"timestampMs":ts});
    let mut entries = before.to_vec();
    entries.push(header.clone());
    entries.extend_from_slice(after);
    write_replica(path, json!(entries), None);
    let turns: Vec<Value> = (0..turns)
        .map(|n| json!({"speaker":"user","text":"A long invented call turn.","atMs":turns_at + n}))
        .collect();
    let turns = json!(turns);
    // `json!` sorts keys, which would put the body first.
    let call = format!(
        r#"{{"kind":"voice-call","id":"{id}","timestampMs":{ts},"conversation":{{"turns":{turns}}}}}"#
    );
    let replica = std::fs::read_to_string(path).unwrap();
    assert!(replica.contains(&header.to_string()));
    std::fs::write(path, replica.replace(&header.to_string(), &call)).unwrap();
}

#[test]
fn a_final_call_longer_than_the_discovery_tail_is_listed_in_the_session_that_stores_it() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    // The first entry fills the head, so the call's header is in neither window.
    let first = text("tbs0", "user", &"Long opening. ".repeat(1_000), W53);
    write_with_long_call(&path, &[first], ("call", W01, W01 + 1), 2_000, &[]);
    let store = open(home.path());
    discover(&store);
    let w01 = week("2027-W01");
    assert_eq!(ids(&store), [week("2027-W01")]);
    assert_eq!(start(&store, &w01), None);
    sync(&store);
    discover(&store);
    assert_eq!(ids(&store), [week("2026-W53"), w01.clone()]);
    assert_eq!(texts(&evidence(&store, &w01)).len(), 2_000);
    assert_eq!(start(&store, &w01), Some(W01));
    // Off, the call still belongs to the week that holds it.
    weekly(false);
    discover(&store);
    assert_eq!(ids(&store), [week("2026-W53"), w01]);
}

#[test]
fn a_late_per_bot_entry_before_the_first_week_becomes_its_predecessor() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("t1", "user", "Week.", W01)]), None);
    let store = open(home.path());
    sync(&store);
    let w01 = week("2027-W01");
    assert!(continued_from(&store, &w01).is_empty());
    // Off, a late older entry is all the window holds: the week is not written.
    weekly(false);
    write_replica(&path, json!([text("t0", "user", "Late.", W53)]), None);
    sync(&store);
    assert_eq!(ids(&store), [BOT.to_owned(), w01.clone()]);
    assert_eq!(
        continued_from(&store, &w01),
        [(BOT.to_owned(), Some("t1".into()), Some(W01))]
    );
}

#[test]
fn a_per_bot_write_keeps_the_links_from_forgotten_weeks() {
    let _guard = exclusive();
    let weeks = [week("2026-W52"), week("2026-W53"), week("2027-W01")];
    // A forgotten middle week, then a forgotten first week.
    for (forgotten, late_ts) in [(&weeks[1], W01 + 1_000), (&weeks[0], W52 - 1_000)] {
        weekly(true);
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        let entries = [
            text("t1", "user", "W52.", W52),
            text("t2", "user", "W53.", W53),
            text("t3", "user", "W01.", W01),
        ];
        write_replica(&path, json!(entries), None);
        let store = open(home.path());
        sync(&store);
        let links = || {
            [&weeks[1], &weeks[2]].map(|child| {
                continued_from(&store, child)
                    .into_iter()
                    .map(|(parent, ..)| parent)
                    .collect::<Vec<_>>()
            })
        };
        let before = links();
        assert_eq!(before, [[weeks[0].clone()], [weeks[1].clone()]]);
        forget(&store, forgotten);
        weekly(false);
        write_replica(
            &path,
            json!([text("t4", "user", "Per bot.", late_ts)]),
            None,
        );
        sync(&store);
        assert_eq!(texts(&evidence(&store, BOT)), ["Per bot."]);
        assert_eq!(links(), before);
    }
}

#[test]
fn a_replica_discovery_cannot_read_whole_is_reported_and_tried_again() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let first = text("tbs0", "user", &"Long opening. ".repeat(1_000), W53);
    write_with_long_call(&path, &[first], ("call", W01, W01 + 1), 2_000, &[]);
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let store = open(home.path());
    // The file does not change between the two passes.
    for _ in 0..2 {
        let report = store
            .discover(DiscoveryOptions::default().sources([Source::GrokBot]))
            .unwrap();
        assert!(!report.diagnostics.is_empty());
        assert!(ids(&store).is_empty());
    }
    std::fs::write(&path, &bytes).unwrap();
    discover(&store);
    assert_eq!(ids(&store), [week("2027-W01")]);
    weekly(false);
}

fn parents(store: &SessionStore, child: &str) -> Vec<String> {
    continued_from(store, child)
        .into_iter()
        .map(|(parent, ..)| parent)
        .collect()
}

#[test]
fn writing_the_week_after_a_forgotten_one_keeps_its_link() {
    let _guard = exclusive();
    let (w52, w53, w01) = (week("2026-W52"), week("2026-W53"), week("2027-W01"));
    let entries = [
        text("t1", "user", "W52.", W52),
        text("t2", "user", "W53.", W53),
        text("t3", "user", "W01.", W01),
    ];
    // Weekly throughout, and with W52 in a per-bot session from before the switch.
    for per_bot_first in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        let store = open(home.path());
        weekly(!per_bot_first);
        write_replica(&path, json!(entries[..1]), None);
        sync(&store);
        weekly(true);
        write_replica(&path, json!(entries), None);
        sync(&store);
        let first = if per_bot_first {
            BOT.to_owned()
        } else {
            w52.clone()
        };
        assert_eq!(parents(&store, &w53), std::slice::from_ref(&first));
        assert_eq!(parents(&store, &w01), std::slice::from_ref(&w53));
        // W53 is forgotten and out of the window; the bot keeps talking in W01.
        forget(&store, &w53);
        write_replica(
            &path,
            json!([entries[2], text("t4", "user", "More.", W01 + 1_000)]),
            Some(W53),
        );
        sync(&store);
        assert_eq!(texts(&evidence(&store, &w01)), ["W01.", "More."]);
        assert_eq!(parents(&store, &w01), std::slice::from_ref(&w53));
        assert_eq!(parents(&store, &w53), std::slice::from_ref(&first));
    }
    weekly(false);
}

#[test]
fn writing_the_week_after_a_forgotten_first_week_keeps_its_link() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    let (w53, w01) = (week("2026-W53"), week("2027-W01"));
    let last = text("t3", "user", "W01.", W01);
    write_replica(&path, json!([text("t2", "user", "W53.", W53), last]), None);
    sync(&store);
    forget(&store, &w53);
    // A late entry gives the bot a per-bot session older than both weeks.
    weekly(false);
    write_replica(&path, json!([text("t0", "user", "Old.", W52)]), None);
    sync(&store);
    weekly(true);
    write_replica(&path, json!([last]), Some(W53));
    sync(&store);
    assert_eq!(parents(&store, &w01), std::slice::from_ref(&w53));
    assert_eq!(parents(&store, &w53), [BOT.to_owned()]);
    weekly(false);
}

#[test]
fn a_forgotten_week_of_only_markers_is_restored_by_its_link() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let event = json!({"kind":"event","id":"tbs0","timestampMs":W53,"event":{"type":"approval"}});
    write_replica(&path, json!([event, text("t1", "user", "W01.", W01)]), None);
    let store = open(home.path());
    sync(&store);
    let w53 = week("2026-W53");
    assert_eq!(evidence(&store, &w53).markers.len(), 1);
    forget(&store, &w53);
    assert!(evidence(&store, &w53).markers.is_empty());
    weekly(false);
    sync(&store);
    assert_eq!(evidence(&store, &w53).markers.len(), 1);
    assert_eq!(ids(&store), [w53, week("2027-W01")]);
}

#[test]
fn an_entry_with_no_iso_week_is_stored_in_the_per_bot_session() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    // 10000-01-11: the year's first two days are still in ISO week 9999-W52.
    let far = 253_402_300_800_000 + 10 * 86_400_000;
    write_replica(
        &path,
        json!([
            text("t1", "user", "W01.", W01),
            text("t2", "user", "Far.", far)
        ]),
        None,
    );
    let store = open(home.path());
    sync(&store);
    let w01 = week("2027-W01");
    assert_eq!(ids(&store), [BOT.to_owned(), w01.clone()]);
    assert_eq!(texts(&evidence(&store, BOT)), ["Far."]);
    assert_eq!(texts(&evidence(&store, &w01)), ["W01."]);
    weekly(false);
}

#[test]
fn with_the_switch_off_a_forgotten_week_hydrates() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(
        &path,
        json!([
            text("t1", "user", "W53.", W53),
            text("t2", "user", "W01.", W01)
        ]),
        None,
    );
    let store = open(home.path());
    sync(&store);
    let w53 = week("2026-W53");
    forget(&store, &w53);
    weekly(false);
    store
        .hydrate(
            &SessionRef::id(Source::GrokBot, w53.as_str()),
            HydrateOptions::default(),
        )
        .unwrap();
    assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
    assert_eq!(ids(&store), [w53, week("2027-W01")]);
}

#[test]
fn with_the_switch_off_a_week_only_listed_does_not_hydrate_or_count_as_hydrated() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("t1", "user", "W53.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    let w53 = week("2026-W53");
    assert_eq!(ids(&store), std::slice::from_ref(&w53));
    let hydrate = || {
        store.hydrate(
            &SessionRef::id(Source::GrokBot, w53.as_str()),
            HydrateOptions::default(),
        )
    };
    weekly(false);
    assert!(hydrate().is_err());
    // Nothing was written under the bot, and the week can still be captured.
    assert_eq!(ids(&store), std::slice::from_ref(&w53));
    weekly(true);
    hydrate().unwrap();
    assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
    assert_eq!(ids(&store), std::slice::from_ref(&w53));
    weekly(false);
}

#[test]
fn a_late_week_before_a_forgotten_one_keeps_the_entry_its_link_cites() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let first = text("t1", "user", "W52.", W52);
    write_replica(&path, json!([first, text("t3", "user", "W01.", W01)]), None);
    let store = open(home.path());
    sync(&store);
    let w01 = week("2027-W01");
    let cited = (Some("t3".to_owned()), Some(W01));
    assert_eq!(
        continued_from(&store, &w01),
        [(week("2026-W52"), cited.0.clone(), cited.1)]
    );
    forget(&store, &w01);
    write_replica(
        &path,
        json!([first, text("t2", "user", "Late.", W53)]),
        None,
    );
    sync(&store);
    assert!(texts(&evidence(&store, &w01)).is_empty());
    assert_eq!(
        continued_from(&store, &w01),
        [(week("2026-W53"), cited.0, cited.1)]
    );
    weekly(false);
}

#[test]
fn a_relinked_forgotten_week_keeps_the_time_of_the_entry_its_link_cites() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let store = open(home.path());
    let w01 = week("2027-W01");
    let stored_ts = W01 + 86_400_000;
    // Discovery sees an entry that leaves the window before any capture.
    write_replica(&path, json!([text("seen", "user", "Seen.", W01)]), None);
    discover(&store);
    let first = text("t1", "user", "W52.", W52);
    write_replica(
        &path,
        json!([first, text("t3", "user", "Stored.", stored_ts)]),
        None,
    );
    sync(&store);
    assert_eq!(start(&store, &w01), Some(W01));
    let cited = |parent: &str| [(week(parent), Some("t3".to_owned()), Some(stored_ts))];
    assert_eq!(continued_from(&store, &w01), cited("2026-W52"));
    forget(&store, &w01);
    write_replica(
        &path,
        json!([first, text("t2", "user", "Late.", W53)]),
        None,
    );
    // The second sync relinks a week whose edge already has the right parent.
    for _ in 0..2 {
        sync(&store);
        assert_eq!(continued_from(&store, &w01), cited("2026-W53"));
    }
    weekly(false);
}

fn hydrate(store: &SessionStore, id: &str) -> Result<(), String> {
    store
        .hydrate(
            &SessionRef::id(Source::GrokBot, id),
            HydrateOptions::default(),
        )
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[test]
fn a_week_the_tail_moved_past_is_not_forgotten_by_default() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let first = text("tbs0", "user", "W53.", W53);
    let second = text("t2", "user", "W01.", W01);
    write_replica(&path, json!([first, second]), None);
    let store = open(home.path());
    sync(&store);
    let (w53, w01) = (week("2026-W53"), week("2027-W01"));
    write_replica(&path, json!([second]), Some(W53));
    sync(&store);
    let forget = |id: &str| {
        let report = store
            .forget_evidence(
                ForgetScope::Sessions(vec![SessionRef::id(Source::GrokBot, id)]),
                ForgetOptions::default(),
            )
            .unwrap();
        (report.sessions, report.skipped_unrecoverable)
    };
    assert_eq!(forget(&w53), (0, 1));
    assert_eq!(texts(&evidence(&store, &w53)), ["W53."]);
    // The week still in the tail is forgotten and comes back.
    assert_eq!(forget(&w01), (1, 0));
    assert!(texts(&evidence(&store, &w01)).is_empty());
    hydrate(&store, &w01).unwrap();
    assert_eq!(texts(&evidence(&store, &w01)), ["W01."]);
    weekly(false);
}

#[test]
fn a_week_the_tail_no_longer_holds_does_not_count_as_hydrated() {
    let _guard = exclusive();
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("t1", "user", "W53.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    let (w53, w01) = (week("2026-W53"), week("2027-W01"));
    write_replica(&path, json!([text("t2", "user", "W01.", W01)]), Some(W53));
    // Repeating the request must not find the empty week marked complete.
    for _ in 0..2 {
        let error = hydrate(&store, &w53).unwrap_err();
        assert!(error.contains("GROK_BOT_WEEK_NOT_STORED"), "{error}");
        assert_eq!(ids(&store), std::slice::from_ref(&w53));
    }
    // The week the tail does hold hydrates.
    discover(&store);
    hydrate(&store, &w01).unwrap();
    assert_eq!(texts(&evidence(&store, &w01)), ["W01."]);
    weekly(false);
}

#[test]
fn an_empty_per_bot_session_whose_tail_belongs_to_weeks_does_not_count_as_hydrated() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!([text("t1", "user", "W53.", W53)]), None);
    let store = open(home.path());
    discover(&store);
    assert_eq!(ids(&store), [BOT]);
    weekly(true);
    for _ in 0..2 {
        let error = hydrate(&store, BOT).unwrap_err();
        assert!(error.contains("GROK_BOT_WEEK_NOT_STORED"), "{error}");
    }
    // With the switch off the same entries are the bot's own.
    weekly(false);
    hydrate(&store, BOT).unwrap();
    assert_eq!(texts(&evidence(&store, BOT)), ["W53."]);
}

#[test]
fn a_frozen_per_bot_session_is_kept_while_a_week_in_the_tail_is_forgotten() {
    let _guard = exclusive();
    weekly(false);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    let first = text("tbs0", "user", "Before.", W53);
    write_replica(&path, json!([first]), None);
    let store = open(home.path());
    sync(&store);
    weekly(true);
    write_replica(
        &path,
        json!([first, text("t2", "user", "After.", W01)]),
        None,
    );
    sync(&store);
    let w01 = week("2027-W01");
    assert_eq!(ids(&store), [BOT.to_owned(), w01.clone()]);
    let forget = |id: &str| {
        let report = store
            .forget_evidence(
                ForgetScope::Sessions(vec![SessionRef::id(Source::GrokBot, id)]),
                ForgetOptions::default(),
            )
            .unwrap();
        let held = texts(&evidence(&store, id));
        println!(
            "COMPARE {id}: forgot={} skipped={} retained={held:?}",
            report.sessions, report.skipped_unrecoverable
        );
        (report.sessions, report.skipped_unrecoverable, held.len())
    };
    // The populated week first, then the session frozen at the switch.
    assert_eq!(forget(&w01), (1, 0, 0));
    hydrate(&store, &w01).unwrap();
    assert_eq!(texts(&evidence(&store, &w01)), ["After."]);
    assert_eq!(forget(BOT), (0, 1, 1));
    weekly(false);
    assert_eq!(forget(BOT).1, 0);
    weekly(false);
}

/// Entries capture skips: an id or kind that is empty or holds a control
/// character.
fn skipped(ts: i64, content: &str) -> Vec<Value> {
    [
        ("", "message"),
        ("a\u{1}b", "message"),
        ("s", ""),
        ("s", "\n"),
    ]
    .into_iter()
    .map(|(id, kind)| json!({"kind":kind,"id":id,"role":"user","content":content,"timestampMs":ts}))
    .collect()
}

fn last_activity(store: &SessionStore, id: &str) -> Option<i64> {
    store
        .sessions(CatalogQuery::default())
        .map(Result::unwrap)
        .find(|row| row.session_id == id)
        .unwrap()
        .last_activity_ms
}

/// Discovery lists only `id`, it hydrates to `held`, and a sweep adds nothing.
fn assert_listed_and_stored(home: &Path, id: &str, held: &[&str], context: &str) {
    let store = open(home);
    discover(&store);
    assert_eq!(ids(&store), [id], "{context}");
    hydrate(&store, id).unwrap();
    assert_eq!(texts(&evidence(&store, id)), held, "{context}");
    sync(&store);
    discover(&store);
    assert_eq!(ids(&store), [id], "{context}");
}

#[test]
fn a_final_entry_capture_skips_does_not_choose_the_listed_week() {
    let _guard = exclusive();
    for on in [true, false] {
        weekly(on);
        let id = if on { week("2026-W53") } else { BOT.into() };
        for bad in skipped(W01, "Skipped.") {
            let home = tempfile::tempdir().unwrap();
            let path = grok_bot_fixture::stage(home.path());
            write_replica(&path, json!([text("tbs0", "user", "W53.", W53), bad]), None);
            let context = format!("weekly {on}: {bad}");
            assert_listed_and_stored(home.path(), &id, &["W53."], &context);
            let store = open(home.path());
            assert_eq!(last_activity(&store, &id), Some(W53), "{context}");
        }
    }
    weekly(false);
}

#[test]
fn a_discovery_tail_of_only_skipped_entries_lists_the_week_capture_stores() {
    let _guard = exclusive();
    // More than the tail discovery reads, each short enough to parse in it.
    let bad = skipped(W01, &"Skipped. ".repeat(1_500));
    for on in [true, false] {
        weekly(on);
        let id = if on { week("2026-W53") } else { BOT.into() };
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        let mut entries = vec![text("tbs0", "user", "W53.", W53)];
        entries.extend(bad.clone());
        write_replica(&path, json!(entries), None);
        let context = format!("weekly {on}");
        assert_listed_and_stored(home.path(), &id, &["W53."], &context);
    }
    // With no entry capture would store, there is no week to list.
    weekly(true);
    let home = tempfile::tempdir().unwrap();
    let path = grok_bot_fixture::stage(home.path());
    write_replica(&path, json!(bad), None);
    let store = open(home.path());
    discover(&store);
    assert_eq!(ids(&store), Vec::<String>::new());
    weekly(false);
}

#[test]
fn a_first_entry_capture_skips_does_not_date_the_listed_week() {
    let _guard = exclusive();
    weekly(true);
    for bad in skipped(W01, "Skipped.") {
        let home = tempfile::tempdir().unwrap();
        let path = grok_bot_fixture::stage(home.path());
        let held = text("a", "user", "W01.", W01 + 5_000);
        write_replica(&path, json!([bad, held]), None);
        let store = open(home.path());
        discover(&store);
        let w01 = week("2027-W01");
        assert_eq!(start(&store, &w01), Some(W01 + 5_000), "{bad}");
        hydrate(&store, &w01).unwrap();
        assert_eq!(start(&store, &w01), Some(W01 + 5_000), "{bad}");
    }
    weekly(false);
}
