use super::*;
pub(super) use file_history::pi_v3::first_prompt;
pub(super) fn time(value: &Value) -> Result<i64> {
    WRITER.time(value)
}
pub(super) fn parse(bytes: &[u8], shallow: bool) -> Result<Vec<Value>> {
    let end = bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .context("OMP_INCOMPLETE_HEADER: no terminated header within read limit")?;
    let first_end = bytes
        .iter()
        .position(|b| *b == b'\n')
        .context("OMP_INCOMPLETE_HEADER")?;
    let slot: Value =
        serde_json::from_slice(&bytes[..first_end]).context("OMP_INVALID_RECORD: first line")?;
    if slot["type"] == "session" && slot["version"] == 3 {
        WRITER.string(&slot, "id")?;
        WRITER.string(&slot, "cwd")?;
        time(&slot)?;
        anyhow::bail!("OMP_AMBIGUOUS_LEGACY: title slot required to distinguish OMP from Pi");
    }
    anyhow::ensure!(
        first_end == 255,
        "OMP_INVALID_TITLE_SLOT: expected 256-byte title slot"
    );
    anyhow::ensure!(
        slot["type"] == "title" && slot["v"] == 1,
        "OMP_INVALID_TITLE_SLOT"
    );
    anyhow::ensure!(end > first_end, "OMP_INCOMPLETE_HEADER");
    anyhow::ensure!(
        slot["title"].is_string() && slot["updatedAt"].is_string() && slot["pad"].is_string(),
        "OMP_INVALID_TITLE_SLOT"
    );
    anyhow::ensure!(
        slot.get("source")
            .is_none_or(|s| s == "auto" || s == "user"),
        "OMP_INVALID_TITLE_SLOT: source"
    );
    WRITER.parse(
        &bytes[first_end + 1..end],
        shallow,
        |entry| {
            let header = entry
                .as_object_mut()
                .filter(|h| {
                    h.get("type").is_some_and(|t| *t == "session")
                        && h.get("version").is_some_and(|v| *v == 3)
                })
                .context("OMP_UNSUPPORTED_SCHEMA: expected OMP session version 3")?;
            overlay_title(header, &slot);
            Ok(())
        },
        |role| matches!(role, "user" | "assistant" | "toolResult"),
    )
}

fn overlay_title(header: &mut serde_json::Map<String, Value>, slot: &Value) {
    if slot["title"].as_str().is_some_and(|s| !s.is_empty()) {
        header.insert("title".into(), slot["title"].clone());
    } else {
        header.remove("title");
    }
    if let Some(source) = slot.get("source") {
        header.insert("titleSource".into(), source.clone());
    } else {
        header.remove("titleSource");
    }
}
