//! The opt-in Claude Desktop conversation cache. This is content evidence,
//! never a credential source. Only chats belonging to the API-authenticated
//! organization and bound to a verified native session can be published.
mod leveldb;
mod v8;
use anyhow::{bail, ensure, Context, Result};
use leveldb::{take, varint};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};
use v8::V8Value;
const MAX_VALUE: usize = 16 * 1024 * 1024;
#[derive(Clone, Debug)]
pub(super) struct Chat {
    pub uuid: String,
    pub session_id: String,
    pub title: Option<String>,
    pub created_ms: Option<i64>,
    pub updated_ms: Option<i64>,
    pub transcript: Option<Value>,
    pub settled_ms: Option<i64>,
}

/// Platform locations are supplied by Desktop, separately from the private
/// home holding a temporary Keychain credential. No ambient cookie reads.
pub(super) fn read(app: &Path, organization: &str) -> Result<Vec<Chat>> {
    let db = app.join("IndexedDB/https_claude.ai_0.indexeddb.leveldb");
    if !db.exists() {
        return Ok(Vec::new());
    }
    let rows = leveldb::read(&db)
        .context("CONNECTOR_FAILURE: reading Claude Desktop conversation cache")?;
    let suffix: Vec<u8> = "react-query-cache"
        .encode_utf16()
        .flat_map(u16::to_be_bytes)
        .collect();
    let root_key = rows
        .keys()
        .filter(|key| {
            key.len() >= 6
                && key[0] == 0
                && key[3] == 1
                && key[4] == 1
                && key[5] == 17
                && key[6..] == suffix
        })
        .max_by_key(|key| rows[*key].seq);
    let Some(key) = root_key else {
        return Ok(Vec::new());
    };
    let root = data_record(app, &rows, key)?;
    let queries = root
        .pointer("/clientState/queries")
        .and_then(Value::as_array)
        .context("unsupported Claude Desktop query cache")?;
    let mut chats = chat_mappings(queries, organization);
    attach_transcripts(&mut chats, queries, organization);
    read_saved_trees(app, &rows, &mut chats, organization)?;
    Ok(chats.into_values().collect())
}

fn query_key<'a>(query: &'a Value, kind: &str, organization: &str) -> Option<&'a [Value]> {
    let key = query.get("queryKey")?.as_array()?.as_slice();
    (key.first()?.as_str()? == kind && key.get(1)?.get("orgUuid")?.as_str()? == organization)
        .then_some(key)
}

fn chat_mappings(queries: &[Value], organization: &str) -> BTreeMap<String, Chat> {
    let mut chats = BTreeMap::new();
    for query in queries {
        if query_key(query, "chat_conversation_list", organization).is_none() {
            continue;
        }
        let pages = query.pointer("/state/data/pages").and_then(Value::as_array);
        for row in pages
            .into_iter()
            .flatten()
            .filter_map(|page| page.get("data").and_then(Value::as_array))
            .flatten()
        {
            if let Some(chat) = chat_mapping(row) {
                chats.insert(chat.uuid.clone(), chat);
            }
        }
    }
    chats
}

fn chat_mapping(row: &Value) -> Option<Chat> {
    let uuid = row.get("uuid")?.as_str()?;
    let session_id = row.get("workspace_session_id")?.as_str()?;
    if !super::claude_web::is_claude_web_session_id(session_id) || !valid_uuid(uuid) {
        return None;
    }
    if row.get("is_temporary").and_then(Value::as_bool) == Some(true)
        || row.get("is_archived").and_then(Value::as_bool) == Some(true)
    {
        return None;
    }
    let time = |key| {
        row.get(key)
            .and_then(Value::as_str)
            .and_then(crate::parse_iso_ms)
    };
    Some(Chat {
        uuid: uuid.into(),
        session_id: session_id.into(),
        title: row.get("name").and_then(Value::as_str).map(str::to_owned),
        created_ms: time("created_at"),
        updated_ms: time("updated_at"),
        settled_ms: time("last_settled_at"),
        transcript: None,
    })
}

fn attach_transcripts(chats: &mut BTreeMap<String, Chat>, queries: &[Value], organization: &str) {
    for query in queries {
        let Some(key) = query_key(query, "hub_transcript", organization) else {
            continue;
        };
        let Some(chat) = key
            .get(2)
            .and_then(|v| v.get("uuid"))
            .and_then(Value::as_str)
            .and_then(|id| chats.get_mut(id))
        else {
            continue;
        };
        chat.transcript = query.pointer("/state/data").cloned();
    }
}

fn read_saved_trees(
    app: &Path,
    rows: &BTreeMap<Vec<u8>, leveldb_core::Record>,
    chats: &mut BTreeMap<String, Chat>,
    organization: &str,
) -> Result<()> {
    // Durable trees can fill an evicted recent transcript, only for the same account and conversation.
    for chat in chats.values_mut() {
        if chat
            .transcript
            .as_ref()
            .and_then(|t| t.pointer("/historyWindow/mode"))
            .and_then(Value::as_str)
            == Some("full")
        {
            continue;
        }
        let mut key = vec![0, 1, 1, 1, 1, 36];
        key.extend(chat.uuid.encode_utf16().flat_map(u16::to_be_bytes));
        if !rows.contains_key(&key) {
            continue;
        }
        let saved = data_record(app, rows, &key)?;
        if saved.get("orgUuid").and_then(Value::as_str) == Some(organization)
            && saved.get("conversationUuid").and_then(Value::as_str) == Some(&chat.uuid)
            && saved
                .pointer("/tree/conversationUuid")
                .and_then(Value::as_str)
                == Some(&chat.uuid)
        {
            chat.transcript = saved.get("tree").cloned();
        }
    }
    Ok(())
}
fn data_record(
    app: &Path,
    rows: &BTreeMap<Vec<u8>, leveldb_core::Record>,
    key: &Vec<u8>,
) -> Result<Value> {
    let raw = &rows[key].value;
    let mut s = raw.as_slice();
    varint(&mut s)?; // IndexedDB record version
    let mut value = s.to_vec();
    if value.starts_with(&[255, 17, 1]) {
        let mut wrapper = &value[3..];
        let size = usize::try_from(varint(&mut wrapper)?)?;
        let index = varint(&mut wrapper)?;
        ensure!(
            index == 0 && wrapper.is_empty() && size <= MAX_VALUE,
            "unsupported Claude cache blob wrapper"
        );
        let mut blob_key = key.clone();
        blob_key[3] = 3;
        let mut metadata = rows
            .get(&blob_key)
            .context("Claude cache blob metadata missing")?
            .value
            .as_slice();
        ensure!(
            take(&mut metadata, 1)? == [0],
            "unsupported Claude cache blob type"
        );
        let number = varint(&mut metadata)?;
        let mime_len = usize::try_from(varint(&mut metadata)?)?;
        let mime_bytes = take(
            &mut metadata,
            mime_len
                .checked_mul(2)
                .context("cache MIME length overflow")?,
        )?;
        let mime = utf16(mime_bytes)?;
        ensure!(
            mime == "application/vnd.blink-idb-value-wrapper",
            "unsupported Claude cache blob MIME"
        );
        let blob_size = usize::try_from(varint(&mut metadata)?)?;
        ensure!(
            metadata.is_empty() && blob_size == size,
            "Claude cache blob size mismatch"
        );
        let blob = app
            .join("IndexedDB/https_claude.ai_0.indexeddb.blob")
            .join(key[1].to_string())
            .join(format!("{:02x}", number >> 8))
            .join(format!("{number:x}"));
        value = leveldb::bounded(&blob, MAX_VALUE)?;
        ensure!(value.len() == size, "incomplete Claude cache blob");
    }
    decode(&value)
}

pub(super) fn valid_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}
fn utf16(s: &[u8]) -> Result<String> {
    ensure!(s.len().is_multiple_of(2), "odd Claude cache UTF-16 string");
    Ok(String::from_utf16(
        &s.chunks_exact(2)
            .map(|p| u16::from_be_bytes([p[0], p[1]]))
            .collect::<Vec<_>>(),
    )?)
}
fn decode(raw: &[u8]) -> Result<Value> {
    ensure!(
        raw.len() <= MAX_VALUE,
        "Claude cache value-size limit exceeded"
    );
    let expanded;
    let data = if raw.starts_with(&[255, 17, 2]) {
        let compressed = &raw[3..];
        ensure!(
            snap::raw::decompress_len(compressed)? <= MAX_VALUE,
            "Claude cache expanded-size limit exceeded"
        );
        expanded = snap::raw::Decoder::new().decompress_vec(compressed)?;
        expanded.as_slice()
    } else {
        raw
    };
    let parsed = v8::deserialize_blink_with_limits(
        data,
        v8::V8Limits {
            max_depth: 128,
            max_nodes: 250_000,
        },
    )?;
    json_value(parsed)
}
fn json_value(value: V8Value) -> Result<Value> {
    Ok(match value {
        V8Value::Undefined | V8Value::Null | V8Value::Hole => Value::Null,
        V8Value::Bool(b) => json!(b),
        V8Value::Int(n) => json!(n),
        V8Value::Double(n) => json!(n),
        V8Value::String(s) => json!(s),
        V8Value::Array(v) => Value::Array(v.into_iter().map(json_value).collect::<Result<_>>()?),
        V8Value::Object(v) => Value::Object(
            v.into_iter()
                .map(|(k, v)| Ok((k, json_value(v)?)))
                .collect::<Result<_>>()?,
        ),
        _ => bail!("unsupported Claude cache JavaScript value"),
    })
}

pub(super) fn records(chat: &Chat) -> Result<Vec<Value>> {
    let t = chat.transcript.as_ref().context(
        "EVIDENCE_PARTIAL: open this Claude chat in Claude Desktop to cache its full history",
    )?;
    ensure!(
        t.pointer("/historyWindow/mode").and_then(Value::as_str) == Some("full"),
        "EVIDENCE_PARTIAL: Claude Desktop cached only a window of this chat"
    );
    let messages = t
        .get("messages")
        .and_then(Value::as_array)
        .context("EVIDENCE_PARTIAL: Claude Desktop transcript has no messages")?;
    messages.iter().map(|m| {
        let sender = m.get("sender").and_then(Value::as_str).context("unsupported Claude chat sender")?;
        let role = match sender { "human" => "user", "assistant" => "assistant", _ => bail!("unsupported Claude chat sender") };
        let id = m.get("uuid").and_then(Value::as_str).context("Claude chat message ID missing")?;
        let timestamp = m.get("created_at").and_then(Value::as_str).context("EVIDENCE_PARTIAL: Claude chat message time missing")?;
        let content = m.get("content").filter(|v|v.is_array()).context("Claude chat message content missing")?;
        Ok(json!({"type":role,"uuid":id,"parentUuid":m.get("parent_message_uuid"),"sessionId":chat.session_id,"timestamp":timestamp,"message":{"id":id,"role":role,"content":content}}))
    }).collect()
}

/// Completed Chat turns use conversation UUIDs, whereas native events use
/// different UUIDs and split assistant/tool blocks. The provider's settled
/// watermark separates them without guessing identities from equal text.
pub(super) fn merge(chat: &Chat, native: Vec<Value>) -> Result<Vec<Value>> {
    let settled = chat
        .settled_ms
        .context("EVIDENCE_PARTIAL: Claude chat has not cached a settled history watermark")?;
    let mut out = Vec::new();
    for record in records(chat)? {
        if record_time(&record)? <= settled {
            out.push(record);
        }
    }
    for record in native {
        let timestamp = record_time(&record)?;
        // The two streams use unrelated message IDs. A boundary event cannot
        // be proven to belong to either side at millisecond precision.
        ensure!(
            timestamp != settled,
            "EVIDENCE_PARTIAL: native Claude event is exactly at the settled history boundary"
        );
        if timestamp > settled {
            out.push(record);
        }
    }
    Ok(out)
}

fn record_time(record: &Value) -> Result<i64> {
    record
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(crate::parse_iso_ms)
        .context("EVIDENCE_PARTIAL: Claude history record has a missing or malformed timestamp")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    #[test]
    fn v8_padding_is_only_consumed_between_values() {
        // Object with padded two-byte string containing a literal NUL.
        let raw = [
            255, 21, 255, 16, b'o', b'"', 1, b'x', 0, b'c', 4, b'A', 0, 0, 0, b'{', 1,
        ];
        assert_eq!(decode(&raw).unwrap(), json!({"x":"A\u{0}"}));
    }
    #[test]
    fn partial_cache_is_never_reported_as_full_history() {
        let mut c = Chat {
            uuid: "".into(),
            session_id: "cse_abc".into(),
            title: None,
            created_ms: None,
            updated_ms: None,
            settled_ms: None,
            transcript: Some(json!({"historyWindow":{"mode":"window"},"messages":[]})),
        };
        assert!(records(&c)
            .unwrap_err()
            .to_string()
            .starts_with("EVIDENCE_PARTIAL:"));
        c.transcript = Some(
            json!({"historyWindow":{"mode":"full"},"messages":[{"sender":"human","uuid":"message-a","created_at":"2026-12-24T09:00:00Z","content":[{"type":"text","text":"hello"}]}]}),
        );
        let r = records(&c).unwrap();
        assert_eq!(r[0]["uuid"], "message-a");
        assert_eq!(r[0]["message"]["content"][0]["text"], "hello");
    }
    /// Explicit manual read-only smoke test. Never reads a real profile in CI.
    #[test]
    #[ignore]
    fn authorized_desktop_cache_smoke() {
        let app = PathBuf::from(
            std::env::var_os("CLAUDE_CHAT_TEST_APP").expect("explicit test app directory"),
        );
        let org = std::env::var("CLAUDE_CHAT_TEST_ORG").expect("explicit test organization");
        let target = std::env::var("CLAUDE_CHAT_TEST_ID").expect("explicit test chat ID");
        let db = app.join("IndexedDB/https_claude.ai_0.indexeddb.leveldb");
        let suffix: Vec<u8> = target.encode_utf16().flat_map(u16::to_be_bytes).collect();
        for (key, row) in leveldb::read(&db).unwrap() {
            if key.starts_with(&[0, 1, 1, 1]) && key.ends_with(&suffix) {
                let mut raw = row.value.as_slice();
                varint(&mut raw).unwrap();
                let value = decode(raw).unwrap();
                println!(
                    "Direct conversation keys: {:?}",
                    value.as_object().unwrap().keys().collect::<Vec<_>>()
                );
                for (key, v) in value.as_object().unwrap() {
                    println!(
                        "Direct field {}: {}",
                        key,
                        match v {
                            Value::Array(a) => format!("array {}", a.len()),
                            Value::Object(o) =>
                                format!("object keys {:?}", o.keys().collect::<Vec<_>>()),
                            Value::Number(n) => n.to_string(),
                            _ => "scalar".into(),
                        }
                    );
                }
            }
        }
        let chats = read(&app, &org).unwrap();
        println!("Discovered native chats: {}", chats.len());
        let c = chats
            .iter()
            .find(|c| c.uuid == target)
            .expect("test chat discovered");
        let r = records(c).unwrap();
        println!(
            "Native session: {}; complete cached messages: {}",
            c.session_id,
            r.len()
        );
        println!(
            "Message IDs: {:?}",
            r.iter().map(|v| v["uuid"].as_str()).collect::<Vec<_>>()
        );
        println!("Settled at {:?}", c.settled_ms);
        println!(
            "Message times: {:?}",
            c.transcript.as_ref().unwrap()["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| (&m["sender"], &m["created_at"], &m["updated_at"]))
                .collect::<Vec<_>>()
        );
        println!(
            "Branch scope: {:?}",
            c.transcript.as_ref().unwrap().pointer("/facts/branchScope")
        );
        println!(
            "Withheld evidence: {:?}",
            c.transcript.as_ref().unwrap().pointer("/facts/withheld")
        );
        assert!(!r.is_empty());
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    fn n(mut n: usize, out: &mut Vec<u8>) {
        while n >= 128 {
            out.push((n as u8 & 127) | 128);
            n >>= 7;
        }
        out.push(n as u8);
    }
    fn encode(v: &Value, out: &mut Vec<u8>) {
        match v {
            Value::Null => out.push(b'0'),
            Value::Bool(b) => out.push(if *b { b'T' } else { b'F' }),
            Value::String(s) => {
                out.push(b'S');
                n(s.len(), out);
                out.extend(s.as_bytes());
            }
            Value::Array(a) => {
                out.push(b'A');
                n(a.len(), out);
                for v in a {
                    encode(v, out);
                }
                out.push(b'$');
                out.push(0);
                n(a.len(), out);
            }
            Value::Object(o) => {
                out.push(b'o');
                for (k, v) in o {
                    encode(&json!(k), out);
                    encode(v, out);
                }
                out.push(b'{');
                n(o.len(), out);
            }
            _ => panic!("fixture uses only string-valued metadata"),
        }
    }
    fn frame(data: &[u8]) -> Vec<u8> {
        let crc = crc32c::crc32c_append(crc32c::crc32c(&[1]), data)
            .rotate_left(17)
            .wrapping_add(0xa282_ead8);
        [
            crc.to_le_bytes().as_slice(),
            &(data.len() as u16).to_le_bytes(),
            &[1],
            data,
        ]
        .concat()
    }
    fn cache(root: Value) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let db = dir
            .path()
            .join("IndexedDB/https_claude.ai_0.indexeddb.leveldb");
        std::fs::create_dir_all(&db).unwrap();
        std::fs::write(db.join("CURRENT"), "MANIFEST-000001\n").unwrap();
        std::fs::write(db.join("MANIFEST-000001"), frame(&[2, 2])).unwrap();
        let mut key = vec![0, 5, 1, 1, 1, 17];
        key.extend(
            "react-query-cache"
                .encode_utf16()
                .flat_map(u16::to_be_bytes),
        );
        let mut value = vec![1, 255, 21, 255, 16];
        encode(&root, &mut value);
        let mut batch = 1u64.to_le_bytes().to_vec();
        batch.extend(1u32.to_le_bytes());
        batch.push(1);
        n(key.len(), &mut batch);
        batch.extend(key);
        n(value.len(), &mut batch);
        batch.extend(value);
        std::fs::write(db.join("000002.log"), frame(&batch)).unwrap();
        dir
    }
    #[test]
    fn cache_discovery_scopes_accounts_and_keeps_only_native_non_temporary_chats() {
        let id = "11111111-1111-4111-8111-111111111111";
        let row = json!({"uuid":id,"workspace_session_id":"cse_valid","name":"Test","created_at":"2026-12-24T08:00:00Z","updated_at":"2026-12-24T09:00:00Z","last_settled_at":"2026-12-24T09:00:00Z"});
        let mut temporary = row.clone();
        temporary["uuid"] = json!("22222222-2222-4222-8222-222222222222");
        temporary["is_temporary"] = json!(true);
        let mut local = row.clone();
        local["workspace_session_id"] = json!("not-a-native-id");
        let dir = cache(json!({"clientState":{"queries":[
            {"queryKey":["chat_conversation_list",{"orgUuid":"org-a"}],"state":{"data":{"pages":[{"data":[row,temporary,local]}]}}},
            {"queryKey":["chat_conversation_list",{"orgUuid":"org-b"}],"state":{"data":{"pages":[{"data":[{"uuid":id,"workspace_session_id":"cse_other_account"}]}]}}},
            {"queryKey":["hub_transcript",{"orgUuid":"org-a"},{"uuid":id}],"state":{"data":{"historyWindow":{"mode":"full"},"messages":[]}}}
        ]}}));
        let found = read(dir.path(), "org-a").unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].session_id, "cse_valid");
        assert!(found[0].transcript.is_some());
        assert!(read(dir.path(), "org-absent").unwrap().is_empty());
    }
    #[test]
    fn durable_saved_tree_recovers_an_evicted_query_only_for_the_same_organization() {
        let id = "11111111-1111-4111-8111-111111111111";
        let dir = cache(
            json!({"clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org-a"}],"state":{"data":{"pages":[{"data":[{"uuid":id,"workspace_session_id":"cse_valid"}]}]}}}]}}),
        );
        let log = dir
            .path()
            .join("IndexedDB/https_claude.ai_0.indexeddb.leveldb/000002.log");
        for (seq, org) in [(2u64, "org-b"), (3, "org-a")] {
            let saved = json!({"orgUuid":org,"conversationUuid":id,"tree":{"conversationUuid":id,"historyWindow":{"mode":"full"},"messages":[{"sender":"human","uuid":"old-user","created_at":"2026-12-24T08:00:00Z","content":[{"type":"text","text":"cached older history"}]}]}});
            let mut key = vec![0, 1, 1, 1, 1, 36];
            key.extend(id.encode_utf16().flat_map(u16::to_be_bytes));
            let mut value = vec![1, 255, 21, 255, 16];
            encode(&saved, &mut value);
            let mut batch = seq.to_le_bytes().to_vec();
            batch.extend(1u32.to_le_bytes());
            batch.push(1);
            n(key.len(), &mut batch);
            batch.extend(key);
            n(value.len(), &mut batch);
            batch.extend(value);
            use std::io::Write;
            std::fs::OpenOptions::new()
                .append(true)
                .open(&log)
                .unwrap()
                .write_all(&frame(&batch))
                .unwrap();
            let chats = read(dir.path(), "org-a").unwrap();
            assert_eq!(chats[0].transcript.is_some(), org == "org-a");
            if org == "org-a" {
                assert_eq!(records(&chats[0]).unwrap().len(), 1);
            }
        }
    }

    fn settled_chat() -> Chat {
        Chat {
            uuid: "test".into(),
            session_id: "cse_test".into(),
            title: None,
            created_ms: None,
            updated_ms: None,
            settled_ms: Some(1798102800000),
            transcript: Some(json!({"historyWindow":{"mode":"full"},"messages":[
                {"sender":"human","uuid":"cached","created_at":"2026-12-24T08:59:00Z","content":[]}
            ]})),
        }
    }

    #[test]
    fn malformed_or_missing_timestamps_never_silently_drop_evidence() {
        for timestamp in [Value::Null, json!("not-a-timestamp"), json!(27)] {
            let mut chat = settled_chat();
            chat.transcript.as_mut().unwrap()["messages"][0]["created_at"] = timestamp.clone();
            assert!(merge(&chat, vec![])
                .unwrap_err()
                .to_string()
                .starts_with("EVIDENCE_PARTIAL:"));
            let native = json!({"uuid":"native-only","timestamp":timestamp});
            assert!(merge(&settled_chat(), vec![native])
                .unwrap_err()
                .to_string()
                .starts_with("EVIDENCE_PARTIAL:"));
        }
        assert!(merge(&settled_chat(), vec![json!({"uuid":"missing-time"})])
            .unwrap_err()
            .to_string()
            .starts_with("EVIDENCE_PARTIAL:"));
    }

    #[test]
    fn native_only_event_at_settled_millisecond_is_explicitly_partial() {
        let native = json!({"uuid":"native-only","timestamp":"2026-12-24T09:00:00.000Z"});
        let error = merge(&settled_chat(), vec![native])
            .unwrap_err()
            .to_string();
        assert!(error.starts_with("EVIDENCE_PARTIAL:"));
        assert!(error.contains("settled history boundary"));
    }

    #[test]
    fn native_tail_starts_after_the_settled_watermark_without_guessing_ids() {
        let chat = Chat {
            uuid: "test".into(),
            session_id: "cse_test".into(),
            title: None,
            created_ms: None,
            updated_ms: None,
            settled_ms: Some(1798102800000),
            transcript: Some(json!({"historyWindow":{"mode":"full"},"messages":[
                {"sender":"human","uuid":"conversation-user","created_at":"2026-12-24T08:59:00Z","content":[{"type":"text","text":"repeated"}]},
                {"sender":"assistant","uuid":"conversation-reply","created_at":"2026-12-24T08:59:01Z","content":[{"type":"text","text":"reply"}]},
                {"sender":"human","uuid":"not-settled","created_at":"2026-12-24T09:01:00Z","content":[{"type":"text","text":"repeated"}]}
            ]})),
        };
        let native = vec![
            json!({"uuid":"different-runtime-id","timestamp":"2026-12-24T08:59:02Z"}),
            json!({"uuid":"next-runtime-id","timestamp":"2026-12-24T09:01:00Z","message":{"content":"repeated"}}),
        ];
        let out = merge(&chat, native).unwrap();
        assert_eq!(out.len(), 3);
        assert_eq!(out[0]["uuid"], "conversation-user");
        assert_eq!(out[2]["uuid"], "next-runtime-id");
    }
}
