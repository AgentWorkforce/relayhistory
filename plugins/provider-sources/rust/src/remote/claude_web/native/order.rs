//! Carry the provider sequence through the parser's unordered canonical output.
//! Message identity and block indices establish order; text and clocks do not.
use super::*;
use std::collections::BTreeMap;

pub(super) fn positions(records: &[Value]) -> Result<BTreeMap<String, usize>> {
    let mut positions = BTreeMap::new();
    for (index, record) in records.iter().enumerate() {
        let id = record
            .get("uuid")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .context("EVIDENCE_PARTIAL: native Claude record has no stable identity")?;
        anyhow::ensure!(
            positions.insert(id.into(), index).is_none(),
            "EVIDENCE_PARTIAL: native Claude records reuse a payload identity"
        );
    }
    Ok(positions)
}

pub(super) fn apply(
    snapshot: &mut ai_hist::NormalizedSourceEvidence,
    positions: &BTreeMap<String, usize>,
) -> Result<()> {
    let mut ordered = Vec::new();
    for (index, record) in snapshot
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| record.kind == ai_hist::EvidenceKind::SessionEvent)
    {
        let id = record
            .payload
            .get("message_id")
            .and_then(Value::as_str)
            .context("EVIDENCE_PARTIAL: normalized native event has no message identity")?;
        let position = positions
            .get(id)
            .context("EVIDENCE_PARTIAL: normalized event does not bind to a native record")?;
        let number = |key| {
            record
                .payload
                .get(key)
                .and_then(Value::as_i64)
                .unwrap_or_default()
        };
        ordered.push((
            *position,
            number("event_index"),
            number("call_index"),
            index,
        ));
    }
    ordered.sort_unstable();
    for (ordinal, (_, _, _, index)) in ordered.into_iter().enumerate() {
        snapshot.records[index]
            .payload
            .insert("source_order".into(), serde_json::json!(ordinal));
    }
    Ok(())
}
