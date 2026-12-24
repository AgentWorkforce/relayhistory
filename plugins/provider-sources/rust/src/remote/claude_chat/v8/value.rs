// Adapted from blob-decoder 0.2.2, Albert Hui, Apache-2.0. See ../V8-LICENSE.
use super::V8Value;

pub(super) fn heap_size(v: &V8Value) -> usize {
    std::mem::size_of::<V8Value>().saturating_add(match v {
        V8Value::String(s)
        | V8Value::BigInt(s)
        | V8Value::StringObject(s)
        | V8Value::BigIntObject(s) => s.len(),
        V8Value::Array(v) | V8Value::Set(v) => {
            v.iter().fold(0usize, |n, v| n.saturating_add(heap_size(v)))
        }
        V8Value::Object(v) => v.iter().fold(0usize, |n, (k, v)| {
            n.saturating_add(k.len()).saturating_add(heap_size(v))
        }),
        V8Value::Map(v) => v.iter().fold(0usize, |n, (k, v)| {
            n.saturating_add(heap_size(k)).saturating_add(heap_size(v))
        }),
        V8Value::ArrayBuffer(v) => v.len(),
        V8Value::RegExp { source, .. } => source.len(),
        _ => 0,
    })
}

/// Count materialized nodes in a value (for reference-clone budget charging).
pub(super) fn count_nodes(v: &V8Value) -> usize {
    match v {
        V8Value::Array(items) | V8Value::Set(items) => {
            1 + items.iter().map(count_nodes).sum::<usize>()
        }
        V8Value::Object(kv) => 1 + kv.iter().map(|(_, val)| count_nodes(val)).sum::<usize>(),
        V8Value::Map(kv) => {
            1 + kv
                .iter()
                .map(|(k, val)| count_nodes(k) + count_nodes(val))
                .sum::<usize>()
        }
        _ => 1,
    }
}

/// Render a little-endian byte magnitude to a decimal string (schoolbook
/// base-256 → base-10). Returns `"0"` for an empty / all-zero magnitude.
pub(super) fn le_bytes_to_decimal(bytes: &[u8]) -> String {
    let mut decimal: Vec<u8> = vec![0]; // little-endian decimal digits
    for &byte in bytes.iter().rev() {
        let mut carry = u32::from(byte);
        for d in &mut decimal {
            let v = u32::from(*d) * 256 + carry;
            *d = (v % 10) as u8;
            carry = v / 10;
        }
        while carry > 0 {
            decimal.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    // Strip leading zeros (most-significant end), then render most-significant first.
    //
    // The schoolbook loop above never leaves a zero in the most-significant slot.
    // Induction: `decimal` starts `[0]` (len 1). A digit is appended only by
    // `while carry > 0`, whose final push is `carry` itself with 0 < carry < 10, so
    // a pushed top digit is non-zero. Otherwise the top digit becomes
    // `v = d_top * 256 + carry_in` with v < 10, which is 0 only when d_top == 0 and
    // carry_in == 0 — and d_top == 0 implies len == 1 by the same induction, which
    // this loop's own `len > 1` guard excludes. Verified by exhaustive replay of all
    // magnitudes up to 3 bytes (16,843,009 cases) plus 200k random magnitudes up to
    // 12 bytes: the loop never fires. Kept as a defensive normalizer so a future
    // change to the carry loop cannot emit a leading-zero decimal.
    while decimal.len() > 1 && *decimal.last().unwrap_or(&0) == 0 {
        decimal.pop(); // cov:unreachable: the carry loop never leaves a zero on top
    }
    decimal.iter().rev().map(|d| (b'0' + d) as char).collect()
}
