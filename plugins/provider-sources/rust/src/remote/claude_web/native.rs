use super::*;
mod order;
#[cfg(test)]
pub(crate) mod proof;
mod range;
use range::canonicalize;
pub(super) use range::{event_record, ordered, terminal_cursor};

pub(super) fn evidence(
    mut records: Vec<Value>,
    session: &str,
    source_bytes: usize,
) -> Result<RemoteSessionEvidence> {
    let positions = order::positions(&records)?;
    canonicalize(&mut records, session)?;
    // The native transport also carries SDK control/authentication traffic.
    // Validate the entire range first, but never publish that private channel
    // as conversation history or parser fallback text.
    records.retain(conversation_record);
    let encoded = serde_json::to_vec(&records)?;
    anyhow::ensure!(
        encoded.len() <= MAX_REMOTE_EVIDENCE_BYTES,
        "EVIDENCE_PARTIAL: native Claude history exceeded the evidence-size limit"
    );
    let raw = RemoteSessionEvidence::ClaudeFull {
        records,
        source_stamp: format!("native-container:v1:{:x}", Sha256::digest(&encoded)),
        source_bytes: source_bytes as i64,
    };
    let mut normalized = ai_hist::sources::normalize_source_evidence("claude", session, raw)?;
    order::apply(&mut normalized, &positions)?;
    // Coverage describes complete sets for this provider-named container,
    // including authoritative empty tools/edits on a later refresh.
    anyhow::ensure!(
        !normalized
            .records
            .iter()
            .any(|record| record.kind == ai_hist::EvidenceKind::Relationship),
        "EVIDENCE_PARTIAL: native Claude container has unproved related-session evidence"
    );
    normalized
        .covered_kinds
        .retain(|kind| *kind != ai_hist::EvidenceKind::Relationship);
    Ok(RemoteSessionEvidence::Normalized(normalized))
}

fn conversation_record(record: &Value) -> bool {
    let kind = record
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    !kind.starts_with("control_")
        && !matches!(
            kind,
            "auth_status" | "rate_limit_event" | "autocompact_state"
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ai_hist::{
        observations::ObservationKey, source_intake::*, EvidenceKind, SessionLocation,
        ShallowSession,
    };
    use serde_json::json;
    #[test]
    fn refreshed_container_clears_empty_tools_but_preserves_unsupported_relationships() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("history.db");
        let session = "cse_test";
        let key = ObservationKey {
            source: "claude".into(),
            session_id: session.into(),
            location: SessionLocation::Remote,
            connector_id: "claude-web".into(),
            connector_instance: "test".into(),
        };
        apply_source_observations(ApplyObservationsRequest {
            db_path: Some(path.clone()),
            connector_id: key.connector_id.clone(),
            connector_instance: key.connector_instance.clone(),
            location: key.location,
            skip_protected_folder_identity: false,
            observations: vec![ShallowSession {
                source: "claude".into(),
                session_id: session.into(),
                raw_path: Some("https://claude.ai/chat/test".into()),
                ..Default::default()
            }
            .into()],
        })
        .unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("INSERT INTO session_relationships(source,parent_session_id,relationship_uid,child_session_id,relationship,identity_status,evidence_kind,created_ms,updated_ms) VALUES ('claude',?1,'outside','child','delegated','observed','transcript',1,1)",[session]).unwrap();
        let base = json!({"session_id":"11111111-1111-4111-8111-111111111111","uuid":"assistant","type":"assistant","timestamp":"2026-12-24T08:00:00Z","message":{"role":"assistant","content":[{"type":"tool_use","id":"tool","name":"Read","input":{"file_path":"test.rs"}}]}});
        for populated in [true, false] {
            let mut record = base.clone();
            if !populated {
                record["message"]["content"] = json!([{"type":"text","text":"done"}]);
            }
            let RemoteSessionEvidence::Normalized(snapshot) =
                evidence(vec![record], session, 20).unwrap()
            else {
                panic!("normalized expected")
            };
            assert!(snapshot.covered_kinds.contains(&EvidenceKind::ToolCall));
            assert!(!snapshot.covered_kinds.contains(&EvidenceKind::Relationship));
            let revision = get_source_observation(ObservationRequest {
                db_path: Some(path.clone()),
                key: key.clone(),
            })
            .unwrap()
            .revision
            .unwrap();
            let result = apply_source_evidence(ApplyEvidenceRequest {
                db_path: Some(path.clone()),
                key: key.clone(),
                expected_revision: revision,
                include_related: None,
                evidence: snapshot,
            })
            .unwrap();
            assert_eq!(result.capability, "partial");
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM tool_calls WHERE source='claude' AND session_id=?1",
                    [session],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                i64::from(populated)
            );
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM session_relationships WHERE relationship_uid='outside'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
        }
    }
}

#[cfg(test)]
mod order_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn eleven_mixed_blocks_keep_parser_order_through_public_reads() {
        let home = tempfile::tempdir().unwrap();
        let mut blocks: Vec<_> = (0..12)
            .map(|n| json!({"type":"text","text":format!("block {n}")}))
            .collect();
        blocks.insert(
            3,
            json!({"type":"tool_use","id":"call","name":"Read","input":{"file_path":"test.rs"}}),
        );
        blocks.insert(8, json!({"type":"thinking","thinking":"reasoning"}));
        let raw = vec![
            json!({"type":"assistant","uuid":"mixed","timestamp":"2026-12-24T08:01:00Z","message":{"role":"assistant","content":blocks}}),
        ];
        let RemoteSessionEvidence::Normalized(snapshot) = evidence(raw, "cse_order", 20).unwrap()
        else {
            panic!("normalized expected")
        };
        let read = proof::intake_and_read(&snapshot, home.path(), "cse_order").unwrap();
        let texts: Vec<_> = read
            .messages
            .iter()
            .flat_map(|message| &message.blocks)
            .filter(|block| block.kind == ai_hist::BlockKind::Text)
            .filter_map(|block| block.text.clone())
            .collect();
        assert_eq!(
            texts,
            (0..12).map(|n| format!("block {n}")).collect::<Vec<_>>()
        );
        let mut rows: Vec<_> = snapshot
            .records
            .iter()
            .filter(|row| row.kind == ai_hist::EvidenceKind::SessionEvent)
            .collect();
        rows.sort_by_key(|row| row.payload["source_order"].as_i64().unwrap());
        let ids: Vec<_> = rows
            .iter()
            .map(|row| row.payload["event_uid"].as_str().unwrap())
            .collect();
        for pair in ids.windows(2) {
            let index = |id: &str| id.rsplit(':').next().unwrap().parse::<usize>().unwrap();
            assert!(
                index(pair[0]) < index(pair[1]),
                "native block indices must stay ordered: {pair:?}"
            );
        }
    }
    #[test]
    fn native_order_breaks_equal_time_ties_after_public_intake_and_read() {
        for reversed_clocks in [false, true] {
            let home = tempfile::tempdir().unwrap();
            let user_time = if reversed_clocks {
                "2026-12-24T08:02:00Z"
            } else {
                "2026-12-24T08:01:00Z"
            };
            let raw = vec![
                json!({"type":"user","uuid":"first","timestamp":user_time,"message":{"role":"user","content":[{"type":"text","text":"first block"},{"type":"text","text":"second block"}]}}),
                json!({"type":"assistant","uuid":"reply","timestamp":"2026-12-24T08:01:00Z","message":{"role":"assistant","content":[{"type":"text","text":"reply"}]}}),
            ];
            let RemoteSessionEvidence::Normalized(snapshot) =
                evidence(raw, "cse_order", 20).unwrap()
            else {
                panic!("normalized expected")
            };
            let read = proof::intake_and_read(&snapshot, home.path(), "cse_order").unwrap();
            let blocks: Vec<_> = read
                .messages
                .iter()
                .flat_map(|message| &message.blocks)
                .filter(|block| block.kind == ai_hist::BlockKind::Text)
                .collect();
            let texts: Vec<_> = blocks
                .iter()
                .map(|block| block.text.as_deref().unwrap())
                .collect();
            let expected = if reversed_clocks {
                vec!["reply", "first block", "second block"]
            } else {
                vec!["first block", "second block", "reply"]
            };
            assert_eq!(texts, expected);
            assert!(blocks.windows(2).all(|pair| pair[0].ts_ms <= pair[1].ts_ms));
            assert_eq!(
                blocks
                    .iter()
                    .find(|block| block.text.as_deref() == Some("first block"))
                    .unwrap()
                    .ts_ms,
                crate::parse_iso_ms(user_time).unwrap()
            );
        }
    }
}

#[cfg(test)]
mod control_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn control_channel_credentials_and_text_never_enter_normalized_history() {
        let raw = vec![
            json!({"type":"control_request","uuid":"control","timestamp":"2026-12-24T08:00:00Z","message":{"content":"PRIVATE_CONTROL_CREDENTIAL"},"request":{"headers":{"Authorization":"PRIVATE_CONTROL_CREDENTIAL"}}}),
            json!({"type":"user","uuid":"human","timestamp":"2026-12-24T08:01:00Z","message":{"role":"user","content":"visible prompt"}}),
        ];
        let RemoteSessionEvidence::Normalized(snapshot) =
            evidence(raw, "cse_controls", 20).unwrap()
        else {
            panic!("normalized expected")
        };
        let text = serde_json::to_string(&snapshot).unwrap();
        assert!(text.contains("visible prompt"));
        assert!(!text.contains("PRIVATE_CONTROL_CREDENTIAL"));
    }
}
