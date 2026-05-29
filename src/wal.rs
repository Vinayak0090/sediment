//! The write-ahead log. Every mutation is appended here and (optionally)
//! fsynced before it is acknowledged, so a crash can be recovered by replaying
//! the log into a fresh memtable.
//!
//! Each frame is `len:u32 | crc:u32 | payload`, where the payload is a
//! `record`-encoded key/value. On replay a short read or a CRC mismatch is
//! treated as a torn tail (a write interrupted by a crash) and stops recovery
//! cleanly, keeping every fully-written record before it.

use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use crate::crc::crc32;
use crate::error::Result;
use crate::record::{decode_at, encode_into, Value};

/// An append-only log file.
pub struct Wal {
    out: BufWriter<File>,
}

impl Wal {
    /// Opens (creating if needed) a log for appending.
    pub fn open(path: &Path) -> Result<Wal> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Wal {
            out: BufWriter::new(file),
        })
    }

    /// Appends one record. Call [`Wal::sync`] to make it durable.
    pub fn append(&mut self, key: &[u8], value: &Value) -> Result<()> {
        let mut payload = Vec::with_capacity(value.encoded_len(key));
        encode_into(&mut payload, key, value);
        let crc = crc32(&payload);
        self.out.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.out.write_all(&crc.to_le_bytes())?;
        self.out.write_all(&payload)?;
        Ok(())
    }

    /// Flushes buffered writes and fsyncs the file.
    pub fn sync(&mut self) -> Result<()> {
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        Ok(())
    }

    /// Replays a log file, returning every intact record in write order.
    /// Stops at the first torn or corrupt frame.
    pub fn replay(path: &Path) -> Result<Vec<(Vec<u8>, Value)>> {
        let file = match File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut reader = BufReader::new(file);
        let mut out = Vec::new();

        loop {
            let mut header = [0u8; 8];
            if !read_full(&mut reader, &mut header)? {
                break; // clean end of log
            }
            let len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
            let want_crc = u32::from_le_bytes(header[4..8].try_into().unwrap());

            let mut payload = vec![0u8; len];
            if !read_full(&mut reader, &mut payload)? {
                break; // torn tail: payload shorter than its header promised
            }
            if crc32(&payload) != want_crc {
                break; // corrupt frame
            }
            match decode_at(&payload, 0) {
                Some((key, value, _)) => out.push((key, value)),
                None => break,
            }
        }
        Ok(out)
    }
}

/// Reads exactly `buf.len()` bytes, returning `Ok(false)` if the stream ends
/// before any byte of this frame (a clean end) and erroring only on real I/O
/// failures. A partial read is reported as `Ok(false)` so callers treat it as a
/// torn tail.
fn read_full<R: Read>(r: &mut R, buf: &mut [u8]) -> Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) => return Ok(false),
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("sed-wal-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join(name)
    }

    #[test]
    fn append_then_replay() {
        let path = tmp("a.wal");
        let _ = std::fs::remove_file(&path);
        let mut w = Wal::open(&path).unwrap();
        w.append(b"a", &Value::Put(b"1".to_vec())).unwrap();
        w.append(b"b", &Value::Delete).unwrap();
        w.append(b"c", &Value::Put(b"3".to_vec())).unwrap();
        w.sync().unwrap();

        let got = Wal::replay(&path).unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0], (b"a".to_vec(), Value::Put(b"1".to_vec())));
        assert_eq!(got[1], (b"b".to_vec(), Value::Delete));
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn torn_tail_recovers_prior_records() {
        let path = tmp("torn.wal");
        let _ = std::fs::remove_file(&path);
        let mut w = Wal::open(&path).unwrap();
        w.append(b"a", &Value::Put(b"1".to_vec())).unwrap();
        w.append(b"b", &Value::Put(b"2".to_vec())).unwrap();
        w.sync().unwrap();

        // Simulate a crash mid-write by chopping the last few bytes.
        let len = std::fs::metadata(&path).unwrap().len();
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(len - 3).unwrap();

        let got = Wal::replay(&path).unwrap();
        assert_eq!(got.len(), 1, "only the fully-written record should survive");
        assert_eq!(got[0], (b"a".to_vec(), Value::Put(b"1".to_vec())));
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn replay_missing_file_is_empty() {
        let got = Wal::replay(&tmp("nope.wal")).unwrap();
        assert!(got.is_empty());
    }
}
