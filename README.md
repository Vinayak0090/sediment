# sediment

An LSM-tree storage engine, written from scratch in safe Rust with **zero
dependencies**. It is the durable key/value core that databases are built on:
write-ahead logging, sorted on-disk tables with Bloom filters, background
compaction, ordered range scans, and crash recovery.

```rust
use sediment::Db;

let db = Db::open("data")?;
db.put(b"user:1", b"alice")?;
db.put(b"user:2", b"bob")?;

assert_eq!(db.get(b"user:1")?, Some(b"alice".to_vec()));

for entry in db.scan_prefix(b"user:")? {
    let (key, value) = entry?;
    println!("{} = {}", String::from_utf8_lossy(&key), String::from_utf8_lossy(&value));
}
```

## Performance

From `cargo run --release --bin sediment-bench` on an Apple Silicon laptop,
500,000 operations with 100-byte values:

| Workload          | Throughput          |
| ----------------- | ------------------- |
| Sequential write  | ~740,000 ops/s (86 MB/s) |
| Random read       | ~770,000 ops/s (90 MB/s) |
| Ordered scan      | ~3.8M keys/s        |

Writes are fast because they are an append to the log plus an in-memory insert.
Reads stay fast as data grows because every SSTable carries a Bloom filter, so a
lookup touches the disk only for tables that can actually hold the key. The
engine has been exercised with millions of keys; throughput holds because the
hot paths never scan the whole dataset.

## How it works

sediment is a log-structured merge-tree. The write and read paths are designed
so neither degrades as the data set grows.

```
            put / delete
                 |
                 v
   write-ahead log (durability)
                 |
                 v
        memtable  (sorted, in RAM)
                 |  full?  freeze + flush (background)
                 v
   ┌──────────  SSTables on disk  ──────────┐
   │  each: sorted data + sparse index +     │
   │        Bloom filter + checksummed footer│
   └──────────────────┬──────────────────────┘
                       │  too many?  compact (background)
                       v
            fewer, larger SSTables
```

- **Write-ahead log.** Every mutation is appended (and optionally fsynced)
  before it is acknowledged. Each record is checksummed, so a write interrupted
  by a crash is detected as a torn tail on recovery and discarded cleanly while
  every record before it is kept.
- **Memtable.** Recent writes live in a sorted in-memory map. Sorted order means
  a flush streams straight into an SSTable with no re-sorting.
- **SSTables.** Immutable sorted files with a sparse index (binary search to the
  right block, then a short linear scan), a Bloom filter to skip tables that
  cannot contain a key, and a CRC-checked footer. Reads use positioned `pread`,
  so many threads share one open file with no cursor contention.
- **Background worker.** A dedicated thread flushes frozen memtables to SSTables
  and merges them once there are too many, so writers are not blocked on disk
  work. Compaction discards overwritten values and purges tombstones.
- **Concurrency.** Reads clone the in-memory table handles under a brief lock and
  then hit the disk lock-free, so many readers run in parallel with writes.

## Durability and recovery

On startup, sediment loads the SSTables named in an atomically-written,
checksummed manifest, then replays every write-ahead log into the memtable
(newest write wins) to recover anything not yet flushed. A crash at any point
leaves the database readable and consistent: partially written records are
discarded, a half-written manifest is never observed (it is installed by an
atomic rename), and orphaned files from an interrupted compaction are ignored.

## API

| Method | Description |
| --- | --- |
| `Db::open(path)` / `open_with(path, opts)` | Open or create a database |
| `put(key, value)` | Insert or overwrite |
| `get(key)` | Look up a value |
| `delete(key)` | Remove a key |
| `scan(start, end)` | Ordered iterator over a key range |
| `scan_prefix(prefix)` | Ordered iterator over a key prefix |
| `flush()` | Force the memtable to disk |
| `stats()` | Inspect SSTable count and memtable size |

`Options` tunes the memtable flush size, the compaction trigger, write
back-pressure, and whether each write is fsynced.

## Building

```sh
cargo build --release
cargo test            # unit + integration tests
cargo run --release --bin sediment-bench 1000000
cargo run --example basic
```

## Design notes and limits

These are deliberate v1 tradeoffs, not hidden surprises:

- **Compaction is a full merge.** When there are too many SSTables they are
  merged into one. Reads and tombstone purging stay correct and simple, at the
  cost of write amplification as the data set grows. Multi-level (tiered or
  leveled) compaction, which bounds write amplification, is the natural next
  step.
- **Single process.** A database is owned by one process at a time; there is no
  cross-process locking.
- **Unix only.** Reads rely on positioned `pread` (`FileExt::read_at`).
- **Values fit in memory.** A value is returned as an owned `Vec<u8>`.

## License

MIT. See [LICENSE](LICENSE).
