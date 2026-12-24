use super::*;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::collections::HashSet;

const PREFIX: &str = "sand.client.slice.account.";
const REPLICA: &str = ".transcript.replicas.";

pub(super) fn decode_key(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?.strip_suffix(".blob")?;
    let mut bits = 0u32;
    let mut width = 0u8;
    let mut bytes = Vec::with_capacity(name.len() * 5 / 8);
    for ch in name.bytes() {
        let digit = match ch {
            b'a'..=b'z' => ch - b'a',
            b'2'..=b'7' => ch - b'2' + 26,
            _ => return None,
        };
        bits = (bits << 5) | u32::from(digit);
        width += 5;
        if width >= 8 {
            width -= 8;
            bytes.push((bits >> width) as u8);
            bits &= (1 << width) - 1;
        }
    }
    if width >= 5 || bits != 0 {
        return None;
    }
    String::from_utf8(bytes).ok()
}

pub(super) fn encode_key(key: &str) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::new();
    let mut bits = 0u32;
    let mut width = 0u8;
    for byte in key.bytes() {
        bits = (bits << 8) | u32::from(byte);
        width += 8;
        while width >= 5 {
            width -= 5;
            out.push(ALPHABET[((bits >> width) & 31) as usize] as char);
            bits &= (1 << width) - 1;
        }
    }
    if width > 0 {
        out.push(ALPHABET[(bits << (5 - width)) as usize] as char);
    }
    out
}

pub(super) fn replica_identity(path: &Path) -> Option<(String, String)> {
    let key = decode_key(path)?;
    let suffix = key.strip_prefix(PREFIX)?;
    let (slot, sid) = suffix.split_once(REPLICA)?;
    if slot.is_empty() || sid.is_empty() || sid.contains('.') || sid.chars().any(char::is_control) {
        return None;
    }
    Some((slot.to_owned(), sid.to_owned()))
}

pub(super) fn roster_path(path: &Path, slot: &str) -> PathBuf {
    path.with_file_name(format!(
        "{}.blob",
        encode_key(&format!("{PREFIX}{slot}.roster.last-roster"))
    ))
}

/// The replica's keyable entries. The app's entry union grows between
/// releases, so an entry without a usable kind, id and time, or a repeated id,
/// is skipped instead of failing every other entry in the session.
pub(super) fn valid_replica(value: &Value) -> Result<Vec<&Value>> {
    anyhow::ensure!(
        value["schemaVersion"] == 1,
        "GROK_BOT_UNSUPPORTED_SCHEMA: transcript replica version 1 required"
    );
    let entries = value["value"]["entries"]
        .as_array()
        .context("GROK_BOT_INVALID_REPLICA: entries missing")?;
    let mut ids = HashSet::new();
    Ok(entries
        .iter()
        .filter(|entry| keyable(entry) && string(entry, "id").is_ok_and(|id| ids.insert(id)))
        .collect())
}

/// Parse the final native entry when its opening brace fits in the bounded
/// tail. Nested widget and call objects are skipped because they lack the
/// entry's required kind, id and timestampMs trio.
pub(super) fn last_entry(tail: &[u8]) -> Option<Value> {
    (0..tail.len())
        .rev()
        .find_map(|index| entry_at(tail, index))
}

/// The id and time of the first native entry in the bounded head. Its body
/// may run past the head, as a long voice call's does.
pub(super) fn first_entry(head: &[u8]) -> Option<(String, i64)> {
    (0..head.len())
        .filter(|index| head[*index] == b'{')
        .find_map(|index| {
            let mut header = EntryHeader::default();
            // An object cut off by the window errors after its leading fields
            // were read, and those are all this needs.
            let _ =
                serde_json::Deserializer::from_slice(&head[index..]).deserialize_map(&mut header);
            header.kind.filter(|kind| usable(kind))?;
            let id = header.id.filter(|id| usable(id))?;
            Some((id, header.timestamp_ms?))
        })
}

/// An object's own `kind`, `id` and `timestampMs`, kept as they are read.
#[derive(Default)]
struct EntryHeader {
    kind: Option<String>,
    id: Option<String>,
    timestamp_ms: Option<i64>,
}

impl<'de> Visitor<'de> for &mut EntryHeader {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        // A number cut off by the window still parses, as its visible digits, so
        // the time counts only once the parser has read on past it.
        let mut timestamp_ms = None;
        while let Some(key) = map.next_key::<String>()? {
            self.timestamp_ms = timestamp_ms;
            match key.as_str() {
                "kind" => self.kind = map.next_value::<Value>()?.as_str().map(str::to_owned),
                "id" => self.id = map.next_value::<Value>()?.as_str().map(str::to_owned),
                "timestampMs" => timestamp_ms = map.next_value::<Value>()?.as_i64(),
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        self.timestamp_ms = timestamp_ms;
        Ok(())
    }
}

fn entry_at(bytes: &[u8], index: usize) -> Option<Value> {
    if bytes[index] != b'{' {
        return None;
    }
    let mut stream = serde_json::Deserializer::from_slice(&bytes[index..]);
    let entry = Value::deserialize(&mut stream).ok()?;
    keyable(&entry).then_some(entry)
}

/// Whether capture can store an entry. Discovery applies the same rule, so an
/// entry without a usable key never chooses or dates the session it lists.
/// Capture also skips a repeated id, which only the whole replica can show.
fn keyable(entry: &Value) -> bool {
    string(entry, "kind").is_ok() && string(entry, "id").is_ok() && timestamp(entry).is_ok()
}

fn usable(text: &str) -> bool {
    !text.is_empty() && !text.chars().any(char::is_control)
}

pub(super) fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value[field]
        .as_str()
        .filter(|s| usable(s))
        .with_context(|| format!("GROK_BOT_INVALID_RECORD: missing/invalid {field}"))
}

pub(super) fn timestamp(value: &Value) -> Result<i64> {
    value["timestampMs"]
        .as_i64()
        .context("GROK_BOT_INVALID_RECORD: timestampMs")
}

pub(super) fn last_activity(entry: &Value) -> Option<i64> {
    let ts = entry["timestampMs"].as_i64()?;
    if entry["kind"] != "voice-call" {
        return Some(ts);
    }
    Some(
        entry["conversation"]["turns"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|turn| matches!(turn["speaker"].as_str(), Some("user" | "assistant")))
            .filter_map(|turn| turn["atMs"].as_i64())
            .fold(ts, i64::max),
    )
}

/// First entry time in the bounded head, for discovery before hydration.
pub(super) fn first_number_hint(bytes: &[u8], field: &str) -> Option<i64> {
    let needle = format!("\"{field}\"");
    let index = bytes
        .windows(needle.len())
        .position(|w| w == needle.as_bytes())?;
    decimal_hint(&bytes[index + needle.len()..])
}

/// Read a decimal field in a bounded JSON head/tail window. This is a hint,
/// never a substitute for full JSON validation during acquisition.
pub(super) fn number_hint(bytes: &[u8], field: &str) -> Option<i64> {
    let needle = format!("\"{field}\"");
    let index = bytes
        .windows(needle.len())
        .rposition(|w| w == needle.as_bytes())?;
    decimal_hint(&bytes[index + needle.len()..])
}

fn decimal_hint(rest: &[u8]) -> Option<i64> {
    let rest = rest.strip_prefix(b":").or_else(|| {
        rest.iter()
            .position(|b| *b == b':')
            .and_then(|i| rest.get(i + 1..))
    })?;
    let start = rest.iter().position(|b| !b.is_ascii_whitespace())?;
    let digits: Vec<u8> = rest[start..]
        .iter()
        .copied()
        .take_while(|b| b.is_ascii_digit())
        .collect();
    std::str::from_utf8(&digits).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_entry_cut_off_by_the_window_never_yields_part_of_its_time() {
        let head = br#"{"schemaVersion":1,"value":{"entries":[{"kind":"message","id":"a","timestampMs":1700000006000,"content":"Hi"}"#;
        let whole = Some(("a".to_owned(), 1_700_000_006_000));
        assert_eq!(first_entry(head), whole);
        for end in 0..head.len() {
            let found = first_entry(&head[..end]);
            assert!(found.is_none() || found == whole, "cut at {end}: {found:?}");
        }
        let body = head.windows(4).position(|w| w == b"\"Hi\"").unwrap();
        assert_eq!(first_entry(&head[..body]), whole);
    }

    #[test]
    fn a_bounded_window_yields_only_entries_capture_keeps() {
        // The tail opens inside an entry and ends with entries capture skips.
        let tail = br#"cut","timestampMs":1},{"kind":"message","id":"a","timestampMs":2},{"kind":"message","id":"","timestampMs":3},{"kind":"\n","id":"b","timestampMs":4}]}}"#;
        assert_eq!(last_entry(tail).unwrap()["id"], "a");
        let head = br#"[{"kind":"message","id":"\u0001","timestampMs":1},{"kind":"","id":"b","timestampMs":2},{"kind":"message","id":"a","timestampMs":3},{"#;
        assert_eq!(first_entry(head), Some(("a".to_owned(), 3)));
        // None usable: the caller reads the whole replica instead.
        assert_eq!(
            last_entry(br#"{"kind":"message","id":"","timestampMs":3}]}}"#),
            None
        );
    }
}
