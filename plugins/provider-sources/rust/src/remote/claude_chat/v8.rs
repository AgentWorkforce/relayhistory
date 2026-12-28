// Adapted from blob-decoder 0.2.2, Albert Hui, Apache-2.0. See V8-LICENSE.
//! Bounded V8/Blink decoding for JSON-shaped conversation caches. Unsupported
//! JavaScript objects fail before conversion or allocation. The ID table shares
//! immutable nodes; expanded node, byte and depth budgets also apply to references.
mod types;
mod value;
use std::sync::Arc;
use types::SharedValue;
pub use types::{V8Error, V8Limits, V8Value};
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_STRING: usize = 16 * 1024 * 1024;

pub fn deserialize_blink_with_limits(data: &[u8], limits: V8Limits) -> Result<V8Value, V8Error> {
    let mut reader = Reader {
        data,
        pos: 0,
        limits,
        ids: Vec::new(),
        nodes: limits.max_nodes,
        bytes: MAX_BYTES,
    };
    let outer = reader.header()?;
    // After a Blink header, framing precedes another V8 header. Otherwise
    // the header already consumed was a raw V8 header; do not consume it twice.
    let envelope = matches!(reader.peek(), Some(0xff | 0xfe));
    if envelope && !(16..=21).contains(&outer) {
        return Err(reader.invalid("unsupported Blink version"));
    }
    while reader.peek() == Some(0xfe) {
        reader.pos += 1;
        reader.take(12)?;
    }
    let version = if envelope { reader.header()? } else { outer };
    if !(13..=16).contains(&version) {
        return Err(reader.invalid("unsupported V8 version"));
    }
    let value = reader.value(0)?;
    reader.validate(value::metrics(&value), 0)?;
    Ok(value)
}
struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
    limits: V8Limits,
    ids: Vec<Option<Arc<SharedValue>>>,
    nodes: usize,
    bytes: usize,
}
impl<'a> Reader<'a> {
    fn invalid(&self, reason: &'static str) -> V8Error {
        V8Error::Invalid {
            offset: self.pos,
            reason,
        }
    }
    fn peek(&self) -> Option<u8> {
        self.data.get(self.pos).copied()
    }
    fn padding(&mut self) {
        while self.peek() == Some(0) {
            self.pos += 1;
        }
    }
    fn byte(&mut self) -> Result<u8, V8Error> {
        let value = self.peek().ok_or(V8Error::Truncated { offset: self.pos })?;
        self.pos += 1;
        Ok(value)
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], V8Error> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| self.invalid("length overflow"))?;
        let value = self
            .data
            .get(self.pos..end)
            .ok_or(V8Error::Truncated { offset: self.pos })?;
        self.pos = end;
        Ok(value)
    }
    fn integer(&mut self) -> Result<u64, V8Error> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.byte()?;
            if shift == 63 && byte > 1 {
                return Err(self.invalid("integer overflow"));
            }
            value |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(value);
            }
        }
        Err(self.invalid("unterminated integer"))
    }
    fn header(&mut self) -> Result<u64, V8Error> {
        if self.byte()? != 0xff {
            return Err(self.invalid("version header missing"));
        }
        self.integer()
    }
    fn charge_bytes(&mut self, bytes: usize) -> Result<(), V8Error> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or(V8Error::ByteCap { cap: MAX_BYTES })?;
        Ok(())
    }
    fn charge_nodes(&mut self, nodes: usize) -> Result<(), V8Error> {
        self.nodes = self.nodes.checked_sub(nodes).ok_or(V8Error::NodeCap {
            cap: self.limits.max_nodes,
        })?;
        Ok(())
    }
    fn length(&mut self, cap: usize) -> Result<usize, V8Error> {
        let len = usize::try_from(self.integer()?).map_err(|_| self.invalid("length overflow"))?;
        if len > cap {
            return Err(self.invalid("declared length exceeds limit"));
        }
        Ok(len)
    }
    fn reserve(&mut self) -> Result<usize, V8Error> {
        self.charge_bytes(2 * std::mem::size_of::<Option<Arc<SharedValue>>>())?;
        let id = self.ids.len();
        self.ids.push(None);
        Ok(id)
    }
    fn validate(&self, metrics: types::Metrics, depth: usize) -> Result<(), V8Error> {
        if metrics.nodes > self.limits.max_nodes {
            return Err(V8Error::NodeCap {
                cap: self.limits.max_nodes,
            });
        }
        if metrics.bytes > MAX_BYTES {
            return Err(V8Error::ByteCap { cap: MAX_BYTES });
        }
        if depth.saturating_add(metrics.depth) > self.limits.max_depth {
            return Err(V8Error::DepthCap {
                offset: self.pos,
                cap: self.limits.max_depth,
            });
        }
        Ok(())
    }
    fn fill(&mut self, id: usize, value: V8Value, depth: usize) -> Result<V8Value, V8Error> {
        let metrics = value::metrics(&value);
        self.validate(metrics, depth)?;
        self.charge_bytes(std::mem::size_of::<SharedValue>())?;
        let shared = Arc::new(SharedValue { value, metrics });
        let slot = self.ids.get_mut(id).ok_or(V8Error::BadReference {
            offset: self.pos,
            id: id as u64,
        })?;
        *slot = Some(shared.clone());
        Ok(V8Value::Shared(shared))
    }
    fn reference(&mut self, depth: usize) -> Result<V8Value, V8Error> {
        let id = self.integer()?;
        let index = usize::try_from(id).map_err(|_| V8Error::BadReference {
            offset: self.pos,
            id,
        })?;
        let shared = self
            .ids
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(V8Error::BadReference {
                offset: self.pos,
                id,
            })?;
        self.validate(shared.metrics, depth)?;
        Ok(V8Value::Shared(shared.clone()))
    }
    fn value(&mut self, depth: usize) -> Result<V8Value, V8Error> {
        if depth > self.limits.max_depth {
            return Err(V8Error::DepthCap {
                offset: self.pos,
                cap: self.limits.max_depth,
            });
        }
        self.charge_nodes(1)?;
        self.padding();
        let tag = self.byte()?;
        match tag {
            b'_' => Ok(V8Value::Undefined),
            b'0' => Ok(V8Value::Null),
            b'-' => Ok(V8Value::Hole),
            b'T' => Ok(V8Value::Bool(true)),
            b'F' => Ok(V8Value::Bool(false)),
            b'I' | b'U' | b'N' => self.number(tag),
            b'S' | b'"' | b'c' => self.string(tag).map(V8Value::String),
            b'o' => self.object(depth),
            b'A' => self.dense(depth),
            b'a' => self.sparse(depth),
            b'^' => self.reference(depth),
            // BigInt conversion, host objects and other non-JSON values are
            // rejected here, before their declared work or size is allocated.
            _ => Err(V8Error::UnsupportedTag {
                offset: self.pos - 1,
                tag,
            }),
        }
    }
    fn number(&mut self, tag: u8) -> Result<V8Value, V8Error> {
        if tag == b'N' {
            let bytes: [u8; 8] = self
                .take(8)?
                .try_into()
                .map_err(|_| self.invalid("double width"))?;
            let value = f64::from_le_bytes(bytes);
            if !value.is_finite() {
                return Err(self.invalid("non-finite JSON number"));
            }
            return Ok(V8Value::Double(value));
        }
        let raw = self.integer()?;
        let raw = u32::try_from(raw).map_err(|_| self.invalid("32-bit integer overflow"))?;
        Ok(V8Value::Int(if tag == b'I' {
            i64::from((raw >> 1) as i32 ^ -((raw & 1) as i32))
        } else {
            i64::from(raw)
        }))
    }
    fn string(&mut self, tag: u8) -> Result<String, V8Error> {
        let len = self.length(MAX_STRING)?;
        self.charge_bytes(len.saturating_mul(3))?;
        let bytes = self.take(len)?;
        match tag {
            b'S' => String::from_utf8(bytes.to_vec()).map_err(|_| self.invalid("invalid UTF-8")),
            b'"' => Ok(bytes.iter().map(|byte| char::from(*byte)).collect()),
            b'c' => {
                if !len.is_multiple_of(2) {
                    return Err(self.invalid("odd UTF-16 length"));
                }
                let units: Vec<_> = bytes
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
                    .collect();
                String::from_utf16(&units).map_err(|_| self.invalid("invalid UTF-16"))
            }
            _ => Err(self.invalid("string encoding")),
        }
    }
    fn key(&mut self, depth: usize) -> Result<String, V8Error> {
        match self.value(depth)? {
            V8Value::String(key) => Ok(key),
            V8Value::Int(key) => Ok(key.to_string()),
            _ => Err(self.invalid("unsupported property key")),
        }
    }
    fn properties(&mut self, depth: usize, end: u8) -> Result<Vec<(String, V8Value)>, V8Error> {
        let mut values = Vec::new();
        loop {
            self.padding();
            if self.peek() == Some(end) {
                self.pos += 1;
                break;
            }
            let key = self.key(depth + 1)?;
            let value = self.value(depth + 1)?;
            self.charge_bytes(2 * std::mem::size_of::<(String, V8Value)>())?;
            values.push((key, value));
        }
        if self.integer()? != values.len() as u64 {
            return Err(self.invalid("property count mismatch"));
        }
        Ok(values)
    }
    fn object(&mut self, depth: usize) -> Result<V8Value, V8Error> {
        let id = self.reserve()?;
        let properties = self.properties(depth, b'{')?;
        self.fill(id, V8Value::Object(properties), depth)
    }
    fn array_storage(&mut self, len: usize) -> Result<Vec<V8Value>, V8Error> {
        self.charge_bytes(len.saturating_mul(2 * std::mem::size_of::<V8Value>()))?;
        Ok(Vec::with_capacity(len))
    }
    fn dense(&mut self, depth: usize) -> Result<V8Value, V8Error> {
        let id = self.reserve()?;
        let len = self.length(self.limits.max_nodes)?;
        let mut values = self.array_storage(len)?;
        for _ in 0..len {
            values.push(self.value(depth + 1)?);
        }
        // Named properties precede the end tag in V8's dense array format.
        let properties = self.properties(depth, b'$')?;
        if self.integer()? != len as u64 {
            return Err(self.invalid("array length mismatch"));
        }
        self.fill(id, V8Value::Array { values, properties }, depth)
    }
    fn sparse(&mut self, depth: usize) -> Result<V8Value, V8Error> {
        let id = self.reserve()?;
        let len = self.length(self.limits.max_nodes)?;
        let properties = self.properties(depth, b'@')?;
        if self.integer()? != len as u64 {
            return Err(self.invalid("array length mismatch"));
        }
        self.charge_nodes(len)?;
        let mut values = self.array_storage(len)?;
        values.resize(len, V8Value::Hole);
        let mut named = Vec::new();
        for (key, value) in properties {
            match key.parse::<usize>() {
                Ok(index) if index < len && key == index.to_string() => {
                    let slot = values
                        .get_mut(index)
                        .ok_or_else(|| self.invalid("array index out of range"))?;
                    if !matches!(slot, V8Value::Hole) {
                        return Err(self.invalid("duplicate array index"));
                    }
                    *slot = value;
                }
                _ => named.push((key, value)),
            }
        }
        self.fill(
            id,
            V8Value::Array {
                values,
                properties: named,
            },
            depth,
        )
    }
}
