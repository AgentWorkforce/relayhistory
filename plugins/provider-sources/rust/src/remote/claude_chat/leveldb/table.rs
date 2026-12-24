//! Read only the active SSTable's index and data blocks, bounding decompression
//! and reconstructed keys before allocating them. No engine open or recovery.
use super::{take, varint, SnapshotBudget};
use anyhow::{ensure, Context, Result};
use leveldb_core::Record;
use std::path::Path;
const MAGIC: u64 = 0xdb47_7524_8b80_fb57;
#[derive(Clone, Copy)]
struct Handle {
    offset: usize,
    size: usize,
}
impl Handle {
    fn read(bytes: &mut &[u8]) -> Result<Self> {
        Ok(Self {
            offset: usize::try_from(varint(bytes)?)?,
            size: usize::try_from(varint(bytes)?)?,
        })
    }
}
pub(super) fn read(data: &[u8], path: &Path, budget: &mut SnapshotBudget) -> Result<Vec<Record>> {
    ensure!(data.len() >= 48, "truncated Claude cache table footer");
    let footer = &data[data.len() - 48..];
    ensure!(
        u64::from_le_bytes(footer[40..].try_into()?) == MAGIC,
        "invalid Claude cache table magic"
    );
    let mut handles = &footer[..40];
    Handle::read(&mut handles)?;
    let index = Handle::read(&mut handles)?;
    let content = &data[..data.len() - 48];
    let index_data = block(content, index, budget)?;
    let index_entries = entries(&index_data, budget)?;
    let mut rows = Vec::new();
    for (_, value) in index_entries {
        let mut raw = value.as_slice();
        let handle = Handle::read(&mut raw)?;
        ensure!(raw.is_empty(), "trailing Claude table block handle bytes");
        let decoded = block(content, handle, budget)?;
        for (key, value) in entries(&decoded, budget)? {
            ensure!(key.len() >= 8, "truncated Claude cache internal key");
            let split = key.len() - 8;
            let tag = u64::from_le_bytes(key[split..].try_into()?);
            ensure!(
                tag & 255 <= 1,
                "unsupported Claude cache internal value type"
            );
            budget.metadata(path.as_os_str().len().saturating_mul(2).saturating_add(128))?;
            rows.push(Record {
                key: key[..split].to_vec(),
                value,
                seq: tag >> 8,
                deleted: tag & 255 == 0,
                origin_file: path.into(),
            });
        }
    }
    Ok(rows)
}
fn block(data: &[u8], handle: Handle, budget: &mut SnapshotBudget) -> Result<Vec<u8>> {
    let end = handle
        .offset
        .checked_add(handle.size)
        .and_then(|n| n.checked_add(5))
        .context("Claude cache block extent overflow")?;
    let region = data
        .get(handle.offset..end)
        .context("Claude cache block outside table")?;
    let compressed = &region[..handle.size];
    let kind = region[handle.size];
    let crc = u32::from_le_bytes(region[handle.size + 1..].try_into()?);
    let expected = crc32c::crc32c(&region[..=handle.size])
        .rotate_left(17)
        .wrapping_add(0xa282_ead8);
    ensure!(crc == expected, "Claude cache table checksum mismatch");
    match kind {
        0 => {
            budget.expand(compressed.len())?;
            Ok(compressed.to_vec())
        }
        1 => {
            let size = snap::raw::decompress_len(compressed)?;
            budget.expand(size)?;
            Ok(snap::raw::Decoder::new().decompress_vec(compressed)?)
        }
        _ => anyhow::bail!("unsupported Claude cache table compression"),
    }
}
fn entries(data: &[u8], budget: &mut SnapshotBudget) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    ensure!(data.len() >= 8, "truncated Claude cache restart array");
    let count = u32::from_le_bytes(data[data.len() - 4..].try_into()?) as usize;
    let bytes = count
        .checked_add(1)
        .and_then(|n| n.checked_mul(4))
        .context("Claude restart count overflow")?;
    ensure!(
        count > 0 && bytes <= data.len(),
        "invalid Claude cache restart count"
    );
    let end = data.len() - bytes;
    let restarts = &data[end..data.len() - 4];
    validate_restarts(restarts, end)?;
    let mut raw = &data[..end];
    let mut previous = Vec::<u8>::new();
    let mut rows = Vec::new();
    while !raw.is_empty() {
        let shared = usize::try_from(varint(&mut raw)?)?;
        let suffix = usize::try_from(varint(&mut raw)?)?;
        let size = usize::try_from(varint(&mut raw)?)?;
        ensure!(
            shared <= previous.len(),
            "invalid Claude cache shared prefix"
        );
        let key_len = shared
            .checked_add(suffix)
            .context("Claude cache key overflow")?;
        let key_tail = take(&mut raw, suffix)?;
        let value = take(&mut raw, size)?;
        budget.record(key_len, size)?;
        let mut key = Vec::with_capacity(key_len);
        key.extend_from_slice(&previous[..shared]);
        key.extend_from_slice(key_tail);
        rows.push((key.clone(), value.to_vec()));
        previous = key;
    }
    Ok(rows)
}
fn validate_restarts(data: &[u8], end: usize) -> Result<()> {
    let mut last = 0;
    for (index, offset) in data.chunks_exact(4).enumerate() {
        let offset = u32::from_le_bytes(offset.try_into()?) as usize;
        ensure!(
            (index != 0 || offset == 0) && offset >= last && offset <= end,
            "invalid Claude cache restart offset"
        );
        last = offset;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn encoded(data: &[u8], compressed: bool) -> Vec<u8> {
        let mut out = if compressed {
            snap::raw::Encoder::new().compress_vec(data).unwrap()
        } else {
            data.to_vec()
        };
        out.push(u8::from(compressed));
        let crc = crc32c::crc32c(&out)
            .rotate_left(17)
            .wrapping_add(0xa282_ead8);
        out.extend(crc.to_le_bytes());
        out
    }
    #[test]
    fn compressed_blocks_share_one_expansion_budget_and_require_checksums() {
        let data = encoded(&[b'x'; 128], true);
        let handle = Handle {
            offset: 0,
            size: data.len() - 5,
        };
        let mut budget = SnapshotBudget {
            expanded: 200,
            ..Default::default()
        };
        assert_eq!(block(&data, handle, &mut budget).unwrap().len(), 128);
        assert!(block(&data, handle, &mut budget)
            .unwrap_err()
            .to_string()
            .contains("expanded snapshot"));
        let mut corrupt = data;
        corrupt[0] ^= 1;
        assert!(block(&corrupt, handle, &mut SnapshotBudget::default())
            .unwrap_err()
            .to_string()
            .contains("checksum"));
    }
    #[test]
    fn prefix_reconstruction_and_record_count_are_bounded_before_copying() {
        // First key `abc`, then two keys sharing the entire previous key.
        let mut bytes = vec![0, 3, 0, b'a', b'b', b'c', 3, 0, 0, 3, 0, 0];
        bytes.extend(0u32.to_le_bytes());
        bytes.extend(1u32.to_le_bytes());
        let mut budget = SnapshotBudget {
            materialized: 267,
            ..Default::default()
        };
        assert!(entries(&bytes, &mut budget)
            .unwrap_err()
            .to_string()
            .contains("materialized"));
        let mut budget = SnapshotBudget {
            records: 2,
            ..Default::default()
        };
        assert!(entries(&bytes, &mut budget)
            .unwrap_err()
            .to_string()
            .contains("record-count"));
    }
}
