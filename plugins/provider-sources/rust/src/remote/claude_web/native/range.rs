//! Evidence validation for the authenticated native container range. This does
//! not vouch for pre-container Chat history or other conversation branches.
use anyhow::{Context, Result};
use serde_json::Value;
const CLAUDE_EVIDENCE_PAGE_LIMIT: usize = 1_000;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn terminal_cursor(payload: &Value, count: usize) -> Result<Option<String>> {
    let resume = payload.get("resume_cursor").and_then(Value::as_str);
    anyhow::ensure!(
        resume.is_some_and(|s| !s.trim().is_empty()),
        "EVIDENCE_PARTIAL: native Claude page omitted its resume cursor"
    );
    match payload.get("next_cursor") {
        Some(Value::String(cursor)) if !cursor.trim().is_empty() => Ok(Some(cursor.clone())),
        None | Some(Value::Null) if count < CLAUDE_EVIDENCE_PAGE_LIMIT => Ok(None),
        _ => anyhow::bail!("EVIDENCE_PARTIAL: invalid or truncated native Claude pagination"),
    }
}

pub(crate) fn ordered(records: Vec<(u64, Value, Value)>) -> Result<Vec<Value>> {
    let mut unique = BTreeMap::new();
    for (sequence, envelope, record) in records {
        match unique.entry(sequence) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert((envelope, record));
            }
            std::collections::btree_map::Entry::Occupied(slot) => {
                anyhow::ensure!(
                    slot.get().0 == envelope,
                    "EVIDENCE_PARTIAL: conflicting native Claude event sequence"
                );
            }
        }
    }
    anyhow::ensure!(
        !unique.is_empty(),
        "EVIDENCE_PARTIAL: empty native Claude range"
    );
    let mut out = Vec::with_capacity(unique.len());
    for (index, (sequence, (_, record))) in unique.into_iter().enumerate() {
        anyhow::ensure!(
            sequence == index as u64 + 1,
            "EVIDENCE_PARTIAL: native Claude range has a missing prefix or gap"
        );
        out.push(record);
    }
    Ok(out)
}

pub(crate) fn canonicalize(records: &mut [Value], session: &str) -> Result<()> {
    let mut containers = BTreeSet::new();
    for record in records {
        let object = record
            .as_object_mut()
            .context("malformed native Claude record")?;
        for key in ["sessionId", "session_id"] {
            if let Some(value) = object.get(key) {
                let id = value
                    .as_str()
                    .context("EVIDENCE_PARTIAL: malformed native Claude identity")?;
                if id != session {
                    anyhow::ensure!(
                        valid_uuid(id),
                        "EVIDENCE_PARTIAL: native Claude record names another cloud session"
                    );
                    containers.insert(id.to_owned());
                }
            }
        }
        object.remove("session_id");
        object.insert("sessionId".into(), Value::String(session.into()));
    }
    anyhow::ensure!(
        containers.len() <= 1,
        "EVIDENCE_PARTIAL: native Claude records contain ambiguous container identities"
    );
    Ok(())
}

fn valid_uuid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}
pub(crate) fn event_record(entry: &Value, native: bool) -> Result<(Value, Option<u64>)> {
    let mut record = entry
        .get("payload")
        .filter(|value| value.is_object())
        .context("CONNECTOR_FAILURE: Claude evidence contains a malformed record")?
        .clone();
    if !native {
        return Ok((record, None));
    }
    if record.get("timestamp").is_none() {
        // Keep the provider's envelope time, never capture time.
        if let Some(timestamp) = entry.get("created_at").filter(|v| v.is_string()) {
            record["timestamp"] = timestamp.clone();
        }
    }
    anyhow::ensure!(
        record
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(crate::parse_iso_ms)
            .is_some(),
        "EVIDENCE_PARTIAL: native Claude event has a missing or malformed timestamp"
    );
    if record.get("uuid").is_none() {
        let event_id = entry
            .get("event_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .context("EVIDENCE_PARTIAL: native Claude event has no provider identity")?;
        record["uuid"] = Value::String(event_id.into());
    }
    let sequence = entry
        .get("sequence_num")
        .and_then(sequence_number)
        .context("CONNECTOR_FAILURE: Claude native event omitted sequence_num")?;
    Ok((record, Some(sequence)))
}
fn sequence_number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| {
        value
            .as_str()
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse().ok())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn pages_require_provider_termination_evidence() {
        for payload in [
            json!({}),
            json!({"resume_cursor":""}),
            json!({"resume_cursor":"r","next_cursor":7}),
            json!({"resume_cursor":"r","next_cursor":""}),
        ] {
            assert!(terminal_cursor(&payload, 1).is_err());
        }
        assert!(
            terminal_cursor(&json!({"resume_cursor":"r"}), CLAUDE_EVIDENCE_PAGE_LIMIT).is_err()
        );
        assert_eq!(
            terminal_cursor(&json!({"resume_cursor":"r"}), 1).unwrap(),
            None
        );
        assert_eq!(
            terminal_cursor(&json!({"resume_cursor":"r","next_cursor":"older"}), 2).unwrap(),
            Some("older".into())
        );
    }
    fn entry(n: u64, text: &str) -> (u64, Value, Value) {
        let record = json!({"uuid":format!("event-{n}"),"timestamp":"2026-12-24T08:00:00Z","message":{"content":text}});
        (n, json!({"sequence_num":n,"payload":record}), record)
    }
    #[test]
    fn contiguous_multi_page_range_preserves_every_record_and_exact_duplicates() {
        let records = ordered(vec![
            entry(3, "reply"),
            entry(2, "middle"),
            entry(2, "middle"),
            entry(1, "prompt"),
        ])
        .unwrap();
        assert_eq!(
            records
                .iter()
                .map(|r| r["message"]["content"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["prompt", "middle", "reply"]
        );
    }
    #[test]
    fn missing_prefix_gaps_conflicting_duplicates_and_empty_ranges_are_partial() {
        for records in [
            vec![],
            vec![entry(2, "late")],
            vec![entry(1, "first"), entry(3, "last")],
            vec![entry(1, "first"), entry(1, "conflict")],
        ] {
            assert!(ordered(records)
                .unwrap_err()
                .to_string()
                .starts_with("EVIDENCE_PARTIAL:"));
        }
    }
    #[test]
    fn canonicalization_changes_only_container_identity() {
        let original = json!({"session_id":"11111111-1111-4111-8111-111111111111","uuid":"native-id","parentUuid":"native-parent","timestamp":"2026-12-24T08:00:00Z","message":{"content":[{"type":"tool_use","id":"native-tool"}]}});
        let mut records = vec![original.clone()];
        canonicalize(&mut records, "cse_chat").unwrap();
        let mut expected = original;
        expected.as_object_mut().unwrap().remove("session_id");
        expected["sessionId"] = json!("cse_chat");
        assert_eq!(records, vec![expected]);
        assert!(canonicalize(&mut [json!({"session_id":"cse_someone_else"})], "cse_chat").is_err());
        assert!(canonicalize(&mut [json!({"session_id":"11111111-1111-4111-8111-111111111111","sessionId":"22222222-2222-4222-8222-222222222222"})],"cse_chat").is_err());
    }
}
