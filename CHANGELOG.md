# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/) and the
project aims to follow semantic versioning.

## [0.1.0]

First release.

### Added
- LSM-tree key/value engine with `put`, `get`, `delete`, ordered `scan`, and
  `scan_prefix`.
- Durable write-ahead log with per-record CRC and torn-tail recovery.
- Immutable SSTables with a sparse index, a Bloom filter, and a checksummed
  footer; reads use positioned `pread` for lock-free concurrency.
- Background flushing and full-merge compaction on a dedicated worker thread.
- Crash-safe startup: atomically-written, checksummed manifest plus WAL replay.
- Zero external dependencies. Benchmark binary and usage example included.
