//! Chromium IndexedDB key prefixes carry variable-width little-endian IDs.
use super::leveldb::varint;
#[derive(Clone, Copy)]
pub(super) struct Prefix {
    pub database: u64,
    pub store: u64,
    pub index: u64,
    pub len: usize,
    index_start: usize,
}
impl Prefix {
    pub fn read(key: &[u8]) -> Option<Self> {
        let header = *key.first()?;
        let db = usize::from(header >> 5) + 1;
        let store = usize::from((header >> 2) & 7) + 1;
        let index = usize::from(header & 3) + 1;
        let len = 1 + db + store + index;
        let bytes = key.get(..len)?;
        let number = |start, len| {
            bytes.get(start..start + len).map(|part| {
                part.iter()
                    .enumerate()
                    .fold(0u64, |n, (i, b)| n | (u64::from(*b) << (8 * i)))
            })
        };
        Some(Self {
            database: number(1, db)?,
            store: number(1 + db, store)?,
            index: number(1 + db + store, index)?,
            len,
            index_start: 1 + db + store,
        })
    }
    pub fn named(&self, key: &[u8], utf16: &[u8]) -> bool {
        if self.store != 1 || self.index != 1 {
            return false;
        }
        let Some(mut tail) = key.get(self.len..) else {
            return false;
        };
        if tail.first() != Some(&1) {
            return false;
        }
        tail = &tail[1..];
        varint(&mut tail).ok() == Some((utf16.len() / 2) as u64) && tail == utf16
    }
    pub fn blob_key(&self, key: &[u8]) -> Vec<u8> {
        let mut out = key.to_vec();
        out[self.index_start..self.len].fill(0);
        out[self.index_start] = 3;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn variable_width_prefix_keeps_database_and_string_key_boundaries() {
        let mut key = vec![32, 0x23, 0x01, 1, 1, 1, 17];
        let text: Vec<_> = "react-query-cache"
            .encode_utf16()
            .flat_map(u16::to_be_bytes)
            .collect();
        key.extend(&text);
        let prefix = Prefix::read(&key).unwrap();
        assert_eq!(prefix.database, 0x123);
        assert!(prefix.named(&key, &text));
        let blob = prefix.blob_key(&key);
        assert_eq!(blob[4], 3);
        assert_eq!(&blob[..4], &key[..4]);
        key[6] = 16;
        assert!(!prefix.named(&key, &text));
        assert!(Prefix::read(&[255, 0, 0]).is_none());
    }
}
