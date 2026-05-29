//! The manifest records the durable state of the database: which SSTables are
//! live, the next generation number to hand out, and the next WAL id. It is the
//! source of truth on startup.
//!
//! It is rewritten in full on every change and installed atomically (write to a
//! temp file, fsync, rename), so a crash leaves either the old manifest or the
//! new one intact, never a half-written mix. A CRC guards against corruption.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use crate::crc::crc32;
use crate::error::{Error, Result};

const NAME: &str = "MANIFEST";
const TMP: &str = "MANIFEST.tmp";

/// The persisted catalogue of the database.
#[derive(Debug, Default, Clone)]
pub struct Manifest {
    /// Next SSTable generation to assign (monotonic).
    pub next_gen: u64,
    /// Next WAL id to assign (monotonic).
    pub next_wal: u64,
    /// Generations of the live SSTables, newest (largest) last.
    pub tables: Vec<u64>,
}

impl Manifest {
    pub fn path(dir: &Path) -> PathBuf {
        dir.join(NAME)
    }

    /// Loads the manifest, returning a fresh empty one if none exists yet.
    pub fn load(dir: &Path) -> Result<Manifest> {
        let path = Self::path(dir);
        let mut file = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Manifest::default()),
            Err(e) => return Err(e.into()),
        };
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        if buf.len() < 4 {
            return Err(Error::Corrupt("manifest too short".into()));
        }
        let want = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let payload = &buf[4..];
        if crc32(payload) != want {
            return Err(Error::Corrupt("manifest checksum mismatch".into()));
        }
        Self::decode(payload)
    }

    /// Atomically replaces the on-disk manifest with this one.
    pub fn save(&self, dir: &Path) -> Result<()> {
        let payload = self.encode();
        let mut buf = Vec::with_capacity(payload.len() + 4);
        buf.extend_from_slice(&crc32(&payload).to_le_bytes());
        buf.extend_from_slice(&payload);

        let tmp = dir.join(TMP);
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&buf)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, Self::path(dir))?;
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(20 + self.tables.len() * 8);
        out.extend_from_slice(&self.next_gen.to_le_bytes());
        out.extend_from_slice(&self.next_wal.to_le_bytes());
        out.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for g in &self.tables {
            out.extend_from_slice(&g.to_le_bytes());
        }
        out
    }

    fn decode(buf: &[u8]) -> Result<Manifest> {
        let corrupt = || Error::Corrupt("manifest truncated".into());
        let next_gen = u64::from_le_bytes(buf.get(0..8).ok_or_else(corrupt)?.try_into().unwrap());
        let next_wal = u64::from_le_bytes(buf.get(8..16).ok_or_else(corrupt)?.try_into().unwrap());
        let n =
            u32::from_le_bytes(buf.get(16..20).ok_or_else(corrupt)?.try_into().unwrap()) as usize;
        let mut tables = Vec::with_capacity(n);
        let mut p = 20;
        for _ in 0..n {
            let g = u64::from_le_bytes(buf.get(p..p + 8).ok_or_else(corrupt)?.try_into().unwrap());
            tables.push(g);
            p += 8;
        }
        Ok(Manifest {
            next_gen,
            next_wal,
            tables,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_load_roundtrip() {
        let dir = std::env::temp_dir().join(format!(
            "sed-man-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let m = Manifest {
            next_gen: 42,
            next_wal: 7,
            tables: vec![3, 5, 8],
        };
        m.save(&dir).unwrap();

        let loaded = Manifest::load(&dir).unwrap();
        assert_eq!(loaded.next_gen, 42);
        assert_eq!(loaded.next_wal, 7);
        assert_eq!(loaded.tables, vec![3, 5, 8]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn missing_manifest_is_empty() {
        let dir = std::env::temp_dir().join(format!("sed-man-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::remove_file(Manifest::path(&dir)).ok();
        let m = Manifest::load(&dir).unwrap();
        assert_eq!(m.next_gen, 0);
        assert!(m.tables.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn detects_corruption() {
        let dir = std::env::temp_dir().join(format!("sed-man-corrupt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Manifest {
            next_gen: 1,
            next_wal: 1,
            tables: vec![1],
        }
        .save(&dir)
        .unwrap();
        // Flip a byte in the payload.
        let path = Manifest::path(&dir);
        let mut data = std::fs::read(&path).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();
        assert!(Manifest::load(&dir).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
