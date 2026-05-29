//! `sediment` is an LSM-tree storage engine built from scratch in safe Rust with
//! no external dependencies.
//!
//! ```no_run
//! use sediment::Db;
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let db = Db::open("/tmp/sediment-doctest")?;
//! db.put(b"hello", b"world")?;
//! assert_eq!(db.get(b"hello")?, Some(b"world".to_vec()));
//! db.delete(b"hello")?;
//! assert_eq!(db.get(b"hello")?, None);
//! # Ok(())
//! # }
//! ```

mod bloom;
mod crc;
mod db;
mod error;
mod iterator;
mod manifest;
mod memtable;
mod record;
mod sstable;
mod wal;

pub use db::{Db, Options, Scan, Stats};
pub use error::{Error, Result};
