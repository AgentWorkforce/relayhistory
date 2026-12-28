//! The opt-in Claude Desktop conversation cache supplies discovery metadata,
//! never transcript evidence or credentials. Only chats belonging to the API-authenticated
//! organization and bound to a verified native session can be published.
mod leveldb;
mod prefix;
#[cfg(test)]
pub(crate) mod proof;
mod v8;
use anyhow::{ensure, Context, Result};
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
}

/// An exclusion is meaningful even when Claude removes its native session ID.
/// Retain UUID metadata until every cache root has been reconciled.
pub(super) struct CachedChat {
    pub uuid: String,
    pub updated_ms: Option<i64>,
    pub excluded: bool,
    pub chat: Option<Chat>,
    pub conflicting_ids: std::collections::BTreeSet<String>,
}

pub(super) fn reconcile(chats: &mut BTreeMap<String, CachedChat>, chat: CachedChat) {
    if let Some(old) = chats.get_mut(&chat.uuid) {
        let rank = old.updated_ms.cmp(&chat.updated_ms);
        if rank.is_gt() {
            return;
        }
        if rank.is_eq() {
            // Every equal-time row contributes its native IDs, including an
            // active row tied with an ID-less exclusion. Exclusion wins.
            old.conflicting_ids.extend(chat.conflicting_ids);
            if old.chat.as_ref().map(|c| &c.session_id) != chat.chat.as_ref().map(|c| &c.session_id)
            {
                for mapping in old.chat.iter().chain(chat.chat.iter()) {
                    old.conflicting_ids.insert(mapping.session_id.clone());
                }
            }
            if chat.excluded {
                old.excluded = true;
                old.chat = chat.chat;
            }
            return;
        }
    }
    chats.insert(chat.uuid.clone(), chat);
}

/// Platform locations are supplied by Desktop, separately from the private
/// home holding a temporary Keychain credential. No ambient cookie reads.
pub(super) fn read(app: &Path, organization: &str) -> Result<Vec<CachedChat>> {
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
    let roots: Vec<_> = rows
        .keys()
        .filter(|key| prefix::Prefix::read(key).is_some_and(|p| p.named(key, &suffix)))
        .collect();
    ensure!(
        roots.len() <= 8,
        "Claude cache database-count limit exceeded"
    );
    let mut all = BTreeMap::<String, CachedChat>::new();
    for key in roots {
        let root = data_record(app, &rows, key)?;
        let queries = root
            .pointer("/clientState/queries")
            .and_then(Value::as_array)
            .context("unsupported Claude Desktop query cache")?;
        let chats = chat_mappings(queries, organization);
        for chat in chats.into_values() {
            reconcile(&mut all, chat);
        }
    }
    Ok(all.into_values().collect())
}

fn query_key<'a>(query: &'a Value, kind: &str, organization: &str) -> Option<&'a [Value]> {
    let key = query.get("queryKey")?.as_array()?.as_slice();
    (key.first()?.as_str()? == kind && key.get(1)?.get("orgUuid")?.as_str()? == organization)
        .then_some(key)
}

fn chat_mappings(queries: &[Value], organization: &str) -> BTreeMap<String, CachedChat> {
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
                reconcile(&mut chats, chat);
            }
        }
    }
    chats
}

fn chat_mapping(row: &Value) -> Option<CachedChat> {
    let uuid = row.get("uuid")?.as_str()?;
    if !valid_uuid(uuid) {
        return None;
    }
    let excluded = row.get("is_temporary").and_then(Value::as_bool) == Some(true)
        || row.get("is_archived").and_then(Value::as_bool) == Some(true);
    let time = |key| {
        row.get(key)
            .and_then(Value::as_str)
            .and_then(crate::parse_iso_ms)
    };
    let updated_ms = time("updated_at");
    let chat = row
        .get("workspace_session_id")
        .and_then(Value::as_str)
        .filter(|id| super::claude_web::is_claude_web_session_id(id))
        .map(|session_id| Chat {
            uuid: uuid.into(),
            session_id: session_id.into(),
            title: row.get("name").and_then(Value::as_str).map(str::to_owned),
            created_ms: time("created_at"),
            updated_ms,
        });
    if chat.is_none() && !excluded {
        return None;
    }
    Some(CachedChat {
        conflicting_ids: Default::default(),
        excluded,
        uuid: uuid.into(),
        updated_ms,
        chat,
    })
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
        let prefix = prefix::Prefix::read(key).context("invalid Claude cache database prefix")?;
        let blob_key = prefix.blob_key(key);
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
            .join(format!("{:x}", prefix.database))
            .join(format!("{:02x}", (number & 0xff00) >> 8))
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
        &s.as_chunks::<2>()
            .0
            .iter()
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
    json_value(&parsed)
}
fn json_value(value: &V8Value) -> Result<Value> {
    Ok(match value {
        V8Value::Undefined | V8Value::Null | V8Value::Hole => Value::Null,
        V8Value::Bool(b) => json!(b),
        V8Value::Int(n) => json!(n),
        V8Value::Double(n) => json!(n),
        V8Value::String(s) => json!(s),
        V8Value::Shared(shared) => return json_value(&shared.value),
        V8Value::Array { values, properties } => {
            ensure!(
                properties.is_empty(),
                "unsupported named properties on a Claude cache array"
            );
            Value::Array(values.iter().map(json_value).collect::<Result<_>>()?)
        }
        V8Value::Object(values) => {
            let mut object = serde_json::Map::new();
            for (key, value) in values {
                ensure!(
                    !object.contains_key(key),
                    "duplicate Claude cache object property"
                );
                object.insert(key.clone(), json_value(value)?);
            }
            Value::Object(object)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn v8_integer(mut value: usize) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (value & 127) as u8;
            value >>= 7;
            out.push(byte | if value > 0 { 128 } else { 0 });
            if value == 0 {
                return out;
            }
        }
    }
    #[test]
    fn raw_v8_and_long_strings_keep_their_content() {
        assert_eq!(
            decode(&[255, 15, b'o', b'"', 1, b'x', b'"', 1, b'y', b'{', 1]).unwrap(),
            json!({"x":"y"})
        );
        let mut bytes = vec![255, 15, b'S'];
        bytes.extend(v8_integer(300_000));
        bytes.extend(vec![b'x'; 300_000]);
        assert_eq!(decode(&bytes).unwrap().as_str().unwrap().len(), 300_000);
    }
    #[test]
    fn nested_objects_do_not_retain_deep_copies_of_strings() {
        let mut bytes = vec![255, 15];
        for _ in 0..16 {
            bytes.extend([b'o', b'"', 1, b'x']);
        }
        bytes.push(b'S');
        bytes.extend(v8_integer(5_000_000));
        bytes.extend(vec![b'x'; 5_000_000]);
        for _ in 0..16 {
            bytes.extend([b'{', 1]);
        }
        assert!(decode(&bytes).is_ok());
    }
    #[test]
    fn non_json_bigints_are_refused_before_conversion_work() {
        let error = decode(&[255, 15, b'Z', 255, 255, 255, 255])
            .unwrap_err()
            .to_string();
        assert!(error.contains("unsupported V8 tag"));
    }
    #[test]
    fn sparse_array_requires_canonical_index_keys() {
        for key in ["01", "+1", "-0"] {
            let mut bytes = vec![255, 15, b'a', 3, b'"', key.len() as u8];
            bytes.extend(key.as_bytes());
            bytes.extend([b'T', b'@', 1, 3]);
            assert!(decode(&bytes)
                .unwrap_err()
                .to_string()
                .contains("named properties"));
        }
        assert_eq!(
            decode(&[255, 15, b'a', 2, b'"', 1, b'1', b'T', b'@', 1, 2]).unwrap(),
            json!([null, true])
        );
    }
    #[test]
    fn dense_array_named_properties_are_read_but_never_silently_discarded() {
        let error = decode(&[255, 15, b'A', 1, b'T', b'"', 1, b'x', b'I', 2, b'$', 1, 1])
            .unwrap_err()
            .to_string();
        assert!(error.contains("named properties"));
    }
    #[test]
    fn back_references_obey_materialized_depth_and_node_limits() {
        let mut bytes = vec![255, 15, b'A', 16, b'o', b'{', 0];
        for id in 1..16 {
            bytes.extend([b'o', b'"', 1, b'x', b'^', id, b'{', 1]);
        }
        bytes.extend([b'$', 0, 16]);
        let error = v8::deserialize_blink_with_limits(
            &bytes,
            v8::V8Limits {
                max_depth: 8,
                max_nodes: 1000,
            },
        )
        .unwrap_err();
        assert!(matches!(error, v8::V8Error::DepthCap { .. }));
        let mut bytes = vec![255, 15, b'A', 16, b'o', b'{', 0];
        for id in 1..16 {
            bytes.extend([
                b'o', b'"', 1, b'x', b'^', id, b'"', 1, b'y', b'^', id, b'{', 2,
            ]);
        }
        bytes.extend([b'$', 0, 16]);
        let error = v8::deserialize_blink_with_limits(
            &bytes,
            v8::V8Limits {
                max_depth: 128,
                max_nodes: 1000,
            },
        )
        .unwrap_err();
        assert!(matches!(error, v8::V8Error::NodeCap { .. }));
    }

    #[test]
    fn v8_padding_is_only_consumed_between_values() {
        // Object with padded two-byte string containing a literal NUL.
        let raw = [
            255, 21, 255, 16, b'o', b'"', 1, b'x', 0, b'c', 4, b'A', 0, 0, 0, b'{', 1,
        ];
        assert_eq!(decode(&raw).unwrap(), json!({"x":"A\u{0}"}));
    }
}

#[cfg(test)]
pub(crate) mod snapshot_tests {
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
    pub(crate) fn cache(root: Value) -> tempfile::TempDir {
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
        temporary["workspace_session_id"] = json!("cse_temporary");
        let mut local = row.clone();
        local["workspace_session_id"] = json!("not-a-native-id");
        let dir = cache(json!({"clientState":{"queries":[
            {"queryKey":["chat_conversation_list",{"orgUuid":"org-a"}],"state":{"data":{"pages":[{"data":[row,temporary,local]}]}}},
            {"queryKey":["chat_conversation_list",{"orgUuid":"org-b"}],"state":{"data":{"pages":[{"data":[{"uuid":id,"workspace_session_id":"cse_other_account"}]}]}}},
            {"queryKey":["hub_transcript",{"orgUuid":"org-a"},{"uuid":id}],"state":{"data":{"historyWindow":{"mode":"full"},"messages":[]}}}
        ]}}));
        let found: Vec<_> = read(dir.path(), "org-a")
            .unwrap()
            .into_iter()
            .filter(|cached| !cached.excluded)
            .filter_map(|cached| cached.chat)
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].session_id, "cse_valid");
        assert!(read(dir.path(), "org-absent").unwrap().is_empty());
    }
}
