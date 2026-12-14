use super::*;
pub(super) use file_history::pi_v3::first_prompt;
pub(super) fn time(value: &Value) -> Result<i64> {
    WRITER.time(value)
}
pub(super) fn parse(bytes: &[u8], shallow: bool) -> Result<Vec<Value>> {
    let end = bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .context("PI_INCOMPLETE_HEADER: no terminated header within read limit")?;
    WRITER.parse(
        &bytes[..end],
        shallow,
        |entry| {
            anyhow::ensure!(
                entry["type"] == "session" && entry["version"] == 3,
                "PI_UNSUPPORTED_SCHEMA: expected Pi session version 3"
            );
            Ok(())
        },
        |_| true,
    )
}
