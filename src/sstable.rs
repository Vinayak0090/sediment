//! Immutable, sorted on-disk tables (SSTables).
//!
//! Layout of a file:
//!
//! ```text
//! [data]    sorted records (see `record`)
//! [index]   sparse: (key, offset) for every Nth record, plus the last key
//! [bloom]   encoded Bloom filter over all keys
//! [footer]  fixed 40 bytes: index_off,index_len,bloom_off,bloom_len,count,MAGIC
//! ```
//!
//! Reads use positioned `read_at`, so many threads can share one open table
//! through an `Arc<File>` without contending on a file cursor.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use crate::bloom::Bloom;
use crate::error::{Error, Result};
use crate::record::{decode_at, encode_into, Value};

const MAGIC: u64 = 0x5345_4449_4D54; // "SEDIMT"
const FOOTER_LEN: u64 = 48;
const INDEX_INTERVAL: usize = 16; // index every 16th record

/// Streams sorted records into a new SSTable file, building the sparse index
/// and Bloom filter as it goes. Keys must be supplied in ascending order.
pub struct Writer {
    out: BufWriter<File>,
    offset: u64,
    count: u64,
    since_index: usize,
    index: Vec<(Vec<u8>, u64)>,
    bloom: Bloom,
    last: Option<(Vec<u8>, u64)>,
    prev_key: Option<Vec<u8>>,
}

impl Writer {
    pub fn create(path: &Path, expected_entries: usize) -> Result<Writer> {
        let file = File::create(path)?;
        Ok(Writer {
            out: BufWriter::new(file),
            offset: 0,
            count: 0,
            since_index: 0,
            index: Vec::new(),
            bloom: Bloom::new(expected_entries, 0.01),
            last: None,
            prev_key: None,
        })
    }

    /// Appends one record. Panics in debug builds if keys are out of order,
    /// which would be a bug in the caller (the memtable and merge iterator both
    /// yield sorted keys).
    pub fn add(&mut self, key: &[u8], value: &Value) -> Result<()> {
        debug_assert!(
            self.prev_key.as_deref().map_or(true, |p| p < key),
            "SSTable keys must be strictly ascending"
        );
        if self.since_index == 0 {
            self.index.push((key.to_vec(), self.offset));
        }
        self.bloom.add(key);

        let mut buf = Vec::with_capacity(value.encoded_len(key));
        encode_into(&mut buf, key, value);
        self.out.write_all(&buf)?;

        self.last = Some((key.to_vec(), self.offset));
        self.offset += buf.len() as u64;
        self.count += 1;
        self.since_index = (self.since_index + 1) % INDEX_INTERVAL;
        self.prev_key = Some(key.to_vec());
        Ok(())
    }

    /// Finalises the file, writing the index, Bloom filter, and footer.
    pub fn finish(mut self) -> Result<()> {
        // Guarantee the last key is indexed so the reader knows the exact max.
        if let Some((k, off)) = self.last.take() {
            if self.index.last().map(|(ik, _)| ik != &k).unwrap_or(true) {
                self.index.push((k, off));
            }
        }

        let index_off = self.offset;
        let mut index_buf = Vec::new();
        for (k, off) in &self.index {
            index_buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
            index_buf.extend_from_slice(k);
            index_buf.extend_from_slice(&off.to_le_bytes());
        }
        self.out.write_all(&index_buf)?;

        let bloom_off = index_off + index_buf.len() as u64;
        let bloom_buf = self.bloom.encode();
        self.out.write_all(&bloom_buf)?;

        let mut footer = Vec::with_capacity(FOOTER_LEN as usize);
        footer.extend_from_slice(&index_off.to_le_bytes());
        footer.extend_from_slice(&(index_buf.len() as u64).to_le_bytes());
        footer.extend_from_slice(&bloom_off.to_le_bytes());
        footer.extend_from_slice(&(bloom_buf.len() as u64).to_le_bytes());
        footer.extend_from_slice(&self.count.to_le_bytes());
        footer.extend_from_slice(&MAGIC.to_le_bytes());
        self.out.write_all(&footer)?;

        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        Ok(())
    }
}

/// An open SSTable. Cheap to clone (shares the file handle and in-memory index).
#[derive(Clone)]
pub struct Reader {
    file: Arc<File>,
    index: Arc<Vec<(Vec<u8>, u64)>>,
    bloom: Arc<Bloom>,
    data_end: u64,
    count: u64,
}

impl Reader {
    pub fn open(path: &Path) -> Result<Reader> {
        let file = File::open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < FOOTER_LEN {
            return Err(Error::Corrupt("file shorter than footer".into()));
        }

        let mut footer = [0u8; FOOTER_LEN as usize];
        file.read_exact_at(&mut footer, file_len - FOOTER_LEN)?;
        let index_off = u64::from_le_bytes(footer[0..8].try_into().unwrap());
        let index_len = u64::from_le_bytes(footer[8..16].try_into().unwrap());
        let bloom_off = u64::from_le_bytes(footer[16..24].try_into().unwrap());
        let bloom_len = u64::from_le_bytes(footer[24..32].try_into().unwrap());
        let count = u64::from_le_bytes(footer[32..40].try_into().unwrap());
        let magic = u64::from_le_bytes(footer[40..48].try_into().unwrap());
        if magic != MAGIC {
            return Err(Error::Corrupt("bad magic; not an SSTable".into()));
        }

        let mut index_buf = vec![0u8; index_len as usize];
        file.read_exact_at(&mut index_buf, index_off)?;
        let index = parse_index(&index_buf)?;

        let mut bloom_buf = vec![0u8; bloom_len as usize];
        file.read_exact_at(&mut bloom_buf, bloom_off)?;
        let bloom = Bloom::decode(&bloom_buf).ok_or_else(|| Error::Corrupt("bad bloom".into()))?;

        Ok(Reader {
            file: Arc::new(file),
            index: Arc::new(index),
            bloom: Arc::new(bloom),
            data_end: index_off,
            count,
        })
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    /// The smallest key in the table.
    pub fn min_key(&self) -> &[u8] {
        &self.index.first().expect("non-empty table").0
    }

    /// The largest key in the table.
    pub fn max_key(&self) -> &[u8] {
        &self.index.last().expect("non-empty table").0
    }

    /// Looks up `key`. `Ok(None)` means the key is not in this table; a
    /// tombstone is returned as `Some(Value::Delete)`.
    pub fn get(&self, key: &[u8]) -> Result<Option<Value>> {
        if !self.bloom.maybe_contains(key) {
            return Ok(None);
        }
        // Largest index entry whose key is <= the target.
        let i = self.index.partition_point(|(k, _)| k.as_slice() <= key);
        if i == 0 {
            return Ok(None); // target precedes the first key
        }
        let start = self.index[i - 1].1;
        let end = self.index.get(i).map(|(_, o)| *o).unwrap_or(self.data_end);

        let mut block = vec![0u8; (end - start) as usize];
        self.file.read_exact_at(&mut block, start)?;

        let mut pos = 0;
        while pos < block.len() {
            let (k, v, next) = decode_at(&block, pos)
                .ok_or_else(|| Error::Corrupt("bad record in block".into()))?;
            match k.as_slice().cmp(key) {
                std::cmp::Ordering::Equal => return Ok(Some(v)),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => pos = next,
            }
        }
        Ok(None)
    }

    /// Iterates all records in ascending key order. Reads go through the shared
    /// file handle, so iteration is unaffected if the file is unlinked by a
    /// concurrent compaction while a scan is in flight.
    pub fn iter(&self) -> Iter {
        Iter {
            file: Arc::clone(&self.file),
            file_off: 0,
            end: self.data_end,
            buf: Vec::new(),
            bpos: 0,
        }
    }
}

/// A streaming forward iterator over an SSTable's records, used by compaction
/// and scans. It reads the data region in chunks through the shared file
/// handle, buffering just enough to decode the next record.
pub struct Iter {
    file: Arc<File>,
    file_off: u64,
    end: u64,
    buf: Vec<u8>,
    bpos: usize,
}

impl Iter {
    fn remaining(&self) -> usize {
        self.buf.len() - self.bpos
    }

    /// Ensures at least `need` undecoded bytes are buffered, pulling more from
    /// the file as required. Returns false at a clean end of data.
    fn ensure(&mut self, need: usize) -> Result<bool> {
        if self.remaining() >= need {
            return Ok(true);
        }
        if self.bpos > 0 {
            self.buf.drain(0..self.bpos);
            self.bpos = 0;
        }
        while self.remaining() < need && self.file_off < self.end {
            let chunk = std::cmp::min(64 * 1024, (self.end - self.file_off) as usize);
            let mut tmp = vec![0u8; chunk];
            self.file.read_exact_at(&mut tmp, self.file_off)?;
            self.file_off += chunk as u64;
            self.buf.extend_from_slice(&tmp);
        }
        Ok(self.remaining() >= need)
    }
}

impl Iterator for Iter {
    type Item = Result<(Vec<u8>, Value)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining() == 0 && self.file_off >= self.end {
            return None;
        }
        macro_rules! need {
            ($n:expr) => {
                match self.ensure($n) {
                    Ok(true) => {}
                    Ok(false) => return Some(Err(Error::Corrupt("truncated record".into()))),
                    Err(e) => return Some(Err(e)),
                }
            };
        }
        need!(4);
        let b = self.bpos;
        let klen = u32::from_le_bytes(self.buf[b..b + 4].try_into().unwrap()) as usize;
        let header = 4 + klen + 1;
        need!(header);
        // ensure() may have compacted the buffer (resetting bpos), so the record
        // base must be re-read after every call that can pull more bytes.
        let b = self.bpos;
        let key = self.buf[b + 4..b + 4 + klen].to_vec();
        let tag = self.buf[b + 4 + klen];
        match tag {
            0 => {
                need!(header + 4);
                let b = self.bpos;
                let vlen =
                    u32::from_le_bytes(self.buf[b + header..b + header + 4].try_into().unwrap())
                        as usize;
                let total = header + 4 + vlen;
                need!(total);
                let b = self.bpos;
                let val = self.buf[b + header + 4..b + total].to_vec();
                self.bpos = b + total;
                Some(Ok((key, Value::Put(val))))
            }
            1 => {
                self.bpos = b + header;
                Some(Ok((key, Value::Delete)))
            }
            _ => Some(Err(Error::Corrupt("bad record tag".into()))),
        }
    }
}

fn parse_index(buf: &[u8]) -> Result<Vec<(Vec<u8>, u64)>> {
    let mut out = Vec::new();
    let mut p = 0;
    while p < buf.len() {
        let klen = u32::from_le_bytes(
            buf.get(p..p + 4)
                .ok_or_else(|| Error::Corrupt("index truncated".into()))?
                .try_into()
                .unwrap(),
        ) as usize;
        p += 4;
        let key = buf
            .get(p..p + klen)
            .ok_or_else(|| Error::Corrupt("index key truncated".into()))?
            .to_vec();
        p += klen;
        let off = u64::from_le_bytes(
            buf.get(p..p + 8)
                .ok_or_else(|| Error::Corrupt("index offset truncated".into()))?
                .try_into()
                .unwrap(),
        );
        p += 8;
        out.push((key, off));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_table(path: &Path, pairs: &[(&str, Option<&str>)]) {
        let mut w = Writer::create(path, pairs.len()).unwrap();
        for (k, v) in pairs {
            let value = match v {
                Some(s) => Value::Put(s.as_bytes().to_vec()),
                None => Value::Delete,
            };
            w.add(k.as_bytes(), &value).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn point_lookups_hits_misses_and_tombstones() {
        let dir = std::env::temp_dir().join(format!("sed-sst-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.sst");

        // 200 keys so the sparse index has many blocks.
        let mut pairs: Vec<(String, Option<String>)> = (0..200)
            .map(|i| (format!("key{i:04}"), Some(format!("val{i}"))))
            .collect();
        pairs[100].1 = None; // a tombstone
        let refs: Vec<(&str, Option<&str>)> = pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_deref()))
            .collect();
        write_table(&path, &refs);

        let r = Reader::open(&path).unwrap();
        assert_eq!(r.count(), 200);
        assert_eq!(r.min_key(), b"key0000");
        assert_eq!(r.max_key(), b"key0199");

        assert_eq!(
            r.get(b"key0000").unwrap(),
            Some(Value::Put(b"val0".to_vec()))
        );
        assert_eq!(
            r.get(b"key0050").unwrap(),
            Some(Value::Put(b"val50".to_vec()))
        );
        assert_eq!(
            r.get(b"key0199").unwrap(),
            Some(Value::Put(b"val199".to_vec()))
        );
        assert_eq!(r.get(b"key0100").unwrap(), Some(Value::Delete));
        assert_eq!(r.get(b"absent").unwrap(), None);
        assert_eq!(r.get(b"key9999").unwrap(), None);

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn iterates_in_order() {
        let dir = std::env::temp_dir().join(format!("sed-sst-iter-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("i.sst");
        write_table(&path, &[("a", Some("1")), ("b", None), ("c", Some("3"))]);

        let r = Reader::open(&path).unwrap();
        let got: Vec<_> = r.iter().map(|e| e.unwrap()).collect();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0], (b"a".to_vec(), Value::Put(b"1".to_vec())));
        assert_eq!(got[1], (b"b".to_vec(), Value::Delete));
        assert_eq!(got[2], (b"c".to_vec(), Value::Put(b"3".to_vec())));
        std::fs::remove_file(&path).ok();
    }
}
