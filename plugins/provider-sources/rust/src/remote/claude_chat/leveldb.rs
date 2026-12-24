//! Read a live LevelDB without opening its engine, locking it or recovering it.
//! Replay CURRENT's manifest first: scanning every table would resurrect deleted
//! chats from obsolete files. Only complete, checksummed WAL batches are applied.
use anyhow::{bail, ensure, Context, Result};
use leveldb_core::Record;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
};
const MAX_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn read(dir: &Path) -> Result<BTreeMap<Vec<u8>, Record>> {
    for _ in 0..3 {
        let current = bounded(&dir.join("CURRENT"), 256)?;
        let name = std::str::from_utf8(&current)?.trim();
        ensure!(
            name.starts_with("MANIFEST-")
                && name.len() > 9
                && name[9..].bytes().all(|b| b.is_ascii_digit()),
            "invalid Claude cache manifest name"
        );
        let manifest = bounded(&dir.join(name), MAX_BYTES)?;
        let mut tables = BTreeSet::new();
        let (mut log, mut previous) = (0, 0);
        for edit in logical_records(&manifest)? {
            let mut s = edit.as_slice();
            while !s.is_empty() {
                match varint(&mut s)? {
                    1 => {
                        bytes(&mut s)?;
                    }
                    2 => log = varint(&mut s)?,
                    3 | 4 => {
                        varint(&mut s)?;
                    }
                    5 => {
                        varint(&mut s)?;
                        bytes(&mut s)?;
                    }
                    6 => {
                        varint(&mut s)?;
                        tables.remove(&varint(&mut s)?);
                    }
                    7 => {
                        varint(&mut s)?;
                        let n = varint(&mut s)?;
                        varint(&mut s)?;
                        bytes(&mut s)?;
                        bytes(&mut s)?;
                        tables.insert(n);
                    }
                    9 => previous = varint(&mut s)?,
                    _ => bail!("unsupported Claude cache manifest edit"),
                }
            }
        }
        let mut budget = MAX_BYTES.saturating_sub(manifest.len());
        let mut rows = BTreeMap::new();
        let attempt = (|| -> Result<()> {
            for n in tables {
                let mut path = dir.join(format!("{n:06}.ldb"));
                if !path.exists() {
                    path = dir.join(format!("{n:06}.sst"));
                }
                let data = bounded(&path, budget)?;
                budget = budget.saturating_sub(data.len());
                for row in leveldb_core::parse_table_bytes(&data, &path)? {
                    keep(&mut rows, row);
                }
            }
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if path.extension().and_then(|s| s.to_str()) != Some("log") {
                    continue;
                }
                let Some(n) = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.parse::<u64>().ok())
                else {
                    continue;
                };
                if n < log && n != previous {
                    continue;
                }
                let data = bounded(&path, budget)?;
                budget = budget.saturating_sub(data.len());
                for batch in logical_records(&data)? {
                    ensure!(batch.len() >= 12, "truncated Claude cache write batch");
                    let seq = u64::from_le_bytes(batch[..8].try_into()?);
                    let count = u32::from_le_bytes(batch[8..12].try_into()?);
                    ensure!(
                        count as usize <= batch.len(),
                        "invalid Claude cache write count"
                    );
                    let mut s = &batch[12..];
                    for i in 0..count {
                        let kind = take(&mut s, 1)?[0];
                        ensure!(kind <= 1, "unsupported Claude cache write");
                        let key = bytes(&mut s)?.to_vec();
                        let value = if kind == 1 {
                            bytes(&mut s)?.to_vec()
                        } else {
                            Vec::new()
                        };
                        keep(
                            &mut rows,
                            Record {
                                key,
                                value,
                                seq: seq
                                    .checked_add(i.into())
                                    .context("cache sequence overflow")?,
                                deleted: kind == 0,
                                origin_file: path.clone(),
                            },
                        );
                    }
                    ensure!(s.is_empty(), "trailing Claude cache write bytes");
                }
            }
            Ok(())
        })();
        // Compaction can retire a table during the read. Retry the complete
        // snapshot rather than mixing generations or falling back to old files.
        if bounded(&dir.join("CURRENT"), 256)? != current
            || bounded(&dir.join(name), MAX_BYTES)? != manifest
        {
            continue;
        }
        attempt?;
        rows.retain(|_, row| !row.deleted);
        return Ok(rows);
    }
    bail!("Claude cache changed during capture; retry on the next pass")
}
fn keep(rows: &mut BTreeMap<Vec<u8>, Record>, row: Record) {
    if rows.get(&row.key).is_none_or(|old| old.seq < row.seq) {
        rows.insert(row.key.clone(), row);
    }
}
pub(super) fn bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    std::fs::File::open(path)?
        .take((limit + 1) as u64)
        .read_to_end(&mut out)?;
    ensure!(
        out.len() <= limit,
        "Claude cache exceeded its capture-size limit"
    );
    Ok(out)
}
pub(super) fn take<'a>(s: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    ensure!(n <= s.len(), "truncated Claude cache value");
    let (v, rest) = s.split_at(n);
    *s = rest;
    Ok(v)
}
pub(super) fn varint(s: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for shift in (0..70).step_by(7) {
        let b = take(s, 1)?[0];
        ensure!(shift != 63 || b <= 1, "Claude cache integer overflow");
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    bail!("invalid Claude cache integer")
}
fn bytes<'a>(s: &mut &'a [u8]) -> Result<&'a [u8]> {
    let n = usize::try_from(varint(s)?)?;
    take(s, n)
}
fn logical_records(data: &[u8]) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    let mut fragment: Option<Vec<u8>> = None;
    for block in data.chunks(32768) {
        let mut p = 0;
        while p + 7 <= block.len() {
            let h = &block[p..p + 7];
            let crc = u32::from_le_bytes(h[..4].try_into()?);
            let n = u16::from_le_bytes(h[4..6].try_into()?) as usize;
            let kind = h[6];
            if h.iter().all(|b| *b == 0) {
                break;
            }
            if p + 7 + n > block.len() {
                // A writer may have appended the header before its payload.
                ensure!(block.len() < 32768, "corrupt Claude cache log frame");
                break;
            }
            let payload = &block[p + 7..p + 7 + n];
            let actual = crc32c::crc32c_append(crc32c::crc32c(&[kind]), payload)
                .rotate_left(17)
                .wrapping_add(0xa282_ead8);
            ensure!(crc == actual, "Claude cache log checksum mismatch");
            match kind {
                1 => {
                    ensure!(fragment.is_none(), "interrupted Claude cache log record");
                    out.push(payload.to_vec());
                }
                2 => {
                    ensure!(fragment.is_none(), "interrupted Claude cache log record");
                    fragment = Some(payload.to_vec());
                }
                3 | 4 => {
                    let f = fragment
                        .as_mut()
                        .context("orphan Claude cache log fragment")?;
                    f.extend_from_slice(payload);
                    if kind == 4 {
                        out.push(fragment.take().unwrap());
                    }
                }
                _ => bail!("unsupported Claude cache log frame"),
            }
            p += 7 + n;
        }
    }
    // An unfinished final logical record has not committed.
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn frame(kind: u8, data: &[u8]) -> Vec<u8> {
        let crc = crc32c::crc32c_append(crc32c::crc32c(&[kind]), data)
            .rotate_left(17)
            .wrapping_add(0xa282_ead8);
        [
            crc.to_le_bytes().as_slice(),
            &(data.len() as u16).to_le_bytes(),
            &[kind],
            data,
        ]
        .concat()
    }
    #[test]
    fn committed_writes_only_and_corruption_is_explicit() {
        let mut data = frame(1, b"first");
        data.extend(frame(2, b"uncommitted"));
        assert_eq!(logical_records(&data).unwrap(), vec![b"first".to_vec()]);
        data[7] ^= 1;
        assert!(logical_records(&data).is_err());
    }
    #[test]
    fn manifest_excludes_obsolete_tables_and_tombstones_win() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("CURRENT"), "MANIFEST-000001\n").unwrap();
        // add table 8, then retire it; nonexistent obsolete table must not be opened.
        std::fs::write(
            d.path().join("MANIFEST-000001"),
            frame(1, &[2, 9, 7, 0, 8, 0, 0, 0, 6, 0, 8]),
        )
        .unwrap();
        let mut batch = 1u64.to_le_bytes().to_vec();
        batch.extend(2u32.to_le_bytes());
        batch.extend([1, 1, b'x', 1, b'y', 0, 1, b'x']);
        std::fs::write(d.path().join("000009.log"), frame(1, &batch)).unwrap();
        assert!(read(d.path()).unwrap().is_empty());
        std::fs::write(
            d.path().join("MANIFEST-000001"),
            frame(1, &[2, 9, 7, 0, 8, 0, 0, 0]),
        )
        .unwrap();
        assert!(read(d.path()).is_err());
    }
}
