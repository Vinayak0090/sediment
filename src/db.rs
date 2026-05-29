//! The database: ties the memtable, WAL, SSTables, and a background worker into
//! a durable, concurrent key/value store.
//!
//! Writes go to the WAL then an in-memory memtable. When the memtable fills it
//! is frozen and a background thread flushes it to an SSTable, then merges
//! SSTables once there are too many. Reads check the memtable, any frozen
//! memtables, then the SSTables newest-first, using each table's Bloom filter to
//! skip the ones that cannot hold the key. Disk reads happen without holding the
//! lock, so many readers run concurrently.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::error::Result;
use crate::iterator::Merge;
use crate::manifest::Manifest;
use crate::memtable::MemTable;
use crate::record::Value;
use crate::sstable::{Reader, Writer};
use crate::wal::Wal;

/// Tuning knobs for a database.
#[derive(Clone, Debug)]
pub struct Options {
    /// Approximate memtable size, in bytes, that triggers a flush.
    pub memtable_bytes: usize,
    /// Number of SSTables that triggers a compaction.
    pub compaction_trigger: usize,
    /// How many frozen memtables may queue before writes apply back-pressure.
    pub max_immutable: usize,
    /// fsync the WAL on every write (durable but slower). Off by default.
    pub sync_writes: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            memtable_bytes: 4 * 1024 * 1024,
            compaction_trigger: 8,
            max_immutable: 2,
            sync_writes: false,
        }
    }
}

/// A snapshot of internal state, useful for tests, benchmarks, and tuning.
#[derive(Debug, Clone)]
pub struct Stats {
    /// Number of SSTables currently on disk.
    pub sstables: usize,
    /// Approximate size of the active memtable in bytes.
    pub memtable_bytes: usize,
    /// Frozen memtables waiting to be flushed.
    pub immutable: usize,
}

struct Table {
    gen: u64,
    reader: Reader,
}

impl Clone for Table {
    fn clone(&self) -> Table {
        Table {
            gen: self.gen,
            reader: self.reader.clone(),
        }
    }
}

struct FlushJob {
    mem: Arc<MemTable>,
    wal_id: u64,
}

struct State {
    mem: MemTable,
    imm: VecDeque<FlushJob>,
    tables: Vec<Table>, // ordered oldest..newest
    next_gen: u64,
    next_wal: u64,
    wal: Wal,
    wal_id: u64,
    shutdown: bool,
}

struct Core {
    state: Mutex<State>,
    flush_cv: Condvar, // wakes the worker when there is something to do
    space_cv: Condvar, // wakes writers/closers when a flush frees a slot
    dir: PathBuf,
    opts: Options,
}

impl Core {
    fn save_manifest(&self, st: &State) -> Result<()> {
        Manifest {
            next_gen: st.next_gen,
            next_wal: st.next_wal,
            tables: st.tables.iter().map(|t| t.gen).collect(),
        }
        .save(&self.dir)
    }

    /// Freezes the active memtable, starts a fresh one on a new WAL, and signals
    /// the worker. The caller holds the state lock.
    fn rotate(&self, st: &mut State) -> Result<()> {
        st.wal.sync()?; // the frozen memtable's data must be durable in its WAL
        let new_wal_id = st.next_wal;
        st.next_wal += 1;
        let new_wal = Wal::open(&wal_path(&self.dir, new_wal_id))?;
        let frozen = std::mem::take(&mut st.mem);
        st.imm.push_back(FlushJob {
            mem: Arc::new(frozen),
            wal_id: st.wal_id,
        });
        st.wal = new_wal;
        st.wal_id = new_wal_id;
        self.save_manifest(st)?; // persist the bumped wal/gen counters
        self.flush_cv.notify_one();
        Ok(())
    }
}

/// An open database. Cloning is not provided; share it behind an `Arc`.
pub struct Db {
    core: Arc<Core>,
    worker: Option<JoinHandle<()>>,
}

impl Db {
    /// Opens (creating if needed) a database at `path` with default options.
    pub fn open(path: impl AsRef<Path>) -> Result<Db> {
        Db::open_with(path, Options::default())
    }

    /// Opens a database with explicit options.
    pub fn open_with(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let man = Manifest::load(&dir)?;
        let mut tables = Vec::new();
        let mut max_gen = 0u64;
        for &g in &man.tables {
            tables.push(Table {
                gen: g,
                reader: Reader::open(&sst_path(&dir, g))?,
            });
            max_gen = max_gen.max(g);
        }
        tables.sort_by_key(|t| t.gen);
        let mut next_gen = man.next_gen.max(max_gen + 1);

        // Recover unflushed writes: replay every WAL in id order into a memtable,
        // newest writes last so they win.
        let mut mem = MemTable::new();
        let wal_ids = list_wal_ids(&dir)?;
        let mut max_wal = 0u64;
        for &id in &wal_ids {
            max_wal = max_wal.max(id);
            for (k, v) in Wal::replay(&wal_path(&dir, id))? {
                mem.insert(k, v);
            }
        }
        let mut next_wal = man.next_wal.max(max_wal + 1);

        // Persist recovered data as an SSTable, then drop the replayed WALs, so a
        // fresh start always begins with a single active WAL.
        if !mem.is_empty() {
            let gen = next_gen;
            next_gen += 1;
            write_sstable(&dir, &mem, gen)?;
            tables.push(Table {
                gen,
                reader: Reader::open(&sst_path(&dir, gen))?,
            });
            for &id in &wal_ids {
                fs::remove_file(wal_path(&dir, id)).ok();
            }
            mem = MemTable::new();
        }

        let wal_id = next_wal;
        next_wal += 1;
        let wal = Wal::open(&wal_path(&dir, wal_id))?;

        let state = State {
            mem,
            imm: VecDeque::new(),
            tables,
            next_gen,
            next_wal,
            wal,
            wal_id,
            shutdown: false,
        };
        let core = Arc::new(Core {
            state: Mutex::new(state),
            flush_cv: Condvar::new(),
            space_cv: Condvar::new(),
            dir,
            opts,
        });
        core.save_manifest(&core.state.lock().unwrap())?;

        let worker_core = Arc::clone(&core);
        let worker = std::thread::Builder::new()
            .name("sediment-compactor".into())
            .spawn(move || run_worker(worker_core))
            .expect("spawn worker");

        Ok(Db {
            core,
            worker: Some(worker),
        })
    }

    /// Stores `value` under `key`, overwriting any previous value.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.write(key, Value::Put(value.to_vec()))
    }

    /// Removes `key`. Reads will then see it as absent.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.write(key, Value::Delete)
    }

    fn write(&self, key: &[u8], value: Value) -> Result<()> {
        let mut st = self.core.state.lock().unwrap();
        st.wal.append(key, &value)?;
        if self.core.opts.sync_writes {
            st.wal.sync()?;
        }
        st.mem.insert(key.to_vec(), value);
        if st.mem.approximate_size() >= self.core.opts.memtable_bytes {
            self.core.rotate(&mut st)?;
        }
        while st.imm.len() > self.core.opts.max_immutable && !st.shutdown {
            st = self.core.space_cv.wait(st).unwrap();
        }
        Ok(())
    }

    /// Looks up `key`, returning its value or `None` if absent or deleted.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let tables = {
            let st = self.core.state.lock().unwrap();
            if let Some(v) = st.mem.get(key) {
                return Ok(into_opt(v));
            }
            for job in st.imm.iter().rev() {
                if let Some(v) = job.mem.get(key) {
                    return Ok(into_opt(v));
                }
            }
            st.tables.clone()
        };
        for t in tables.iter().rev() {
            if let Some(v) = t.reader.get(key)? {
                return Ok(into_opt(&v));
            }
        }
        Ok(None)
    }

    /// Returns a snapshot of internal counters.
    pub fn stats(&self) -> Stats {
        let st = self.core.state.lock().unwrap();
        Stats {
            sstables: st.tables.len(),
            memtable_bytes: st.mem.approximate_size(),
            immutable: st.imm.len(),
        }
    }

    /// Returns an ordered iterator over key/value pairs in `[start, end)`.
    /// The snapshot of the memtable is taken immediately; SSTables are streamed
    /// lazily as the iterator is consumed.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Scan> {
        self.scan_inner(start, Some(end))
    }

    /// Returns an ordered iterator over every key beginning with `prefix`.
    pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Scan> {
        let end = prefix_successor(prefix);
        self.scan_inner(prefix, end.as_deref())
    }

    fn scan_inner(&self, start: &[u8], end: Option<&[u8]>) -> Result<Scan> {
        let (mem_pairs, imm_pairs, tables) = {
            let st = self.core.state.lock().unwrap();
            let mem = st.mem.range(start, end);
            let imm: Vec<Vec<(Vec<u8>, Value)>> = st
                .imm
                .iter()
                .rev()
                .map(|j| j.mem.range(start, end))
                .collect();
            (mem, imm, st.tables.clone())
        };

        let mut srcs: Vec<crate::iterator::Source> = Vec::new();
        srcs.push(Box::new(mem_pairs.into_iter().map(Ok)));
        for chunk in imm_pairs {
            srcs.push(Box::new(chunk.into_iter().map(Ok)));
        }
        for t in tables.iter().rev() {
            if t.reader.max_key() < start {
                continue;
            }
            if let Some(e) = end {
                if t.reader.min_key() >= e {
                    continue;
                }
            }
            let s = start.to_vec();
            let e = end.map(|x| x.to_vec());
            let it = t.reader.iter().filter(move |res| match res {
                Ok((k, _)) => {
                    k.as_slice() >= s.as_slice()
                        && e.as_ref().map_or(true, |e| k.as_slice() < e.as_slice())
                }
                Err(_) => true,
            });
            srcs.push(Box::new(it));
        }
        Ok(Scan {
            merge: Merge::new(srcs),
        })
    }

    /// Freezes and flushes the active memtable, blocking until it (and anything
    /// already queued) has been written to disk.
    pub fn flush(&self) -> Result<()> {
        let mut st = self.core.state.lock().unwrap();
        if !st.mem.is_empty() {
            self.core.rotate(&mut st)?;
        }
        while !st.imm.is_empty() && !st.shutdown {
            st = self.core.space_cv.wait(st).unwrap();
        }
        Ok(())
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        {
            let mut st = self.core.state.lock().unwrap();
            if !st.mem.is_empty() {
                let _ = self.core.rotate(&mut st);
            }
            while !st.imm.is_empty() {
                st = self.core.space_cv.wait(st).unwrap();
            }
            st.shutdown = true;
            self.core.flush_cv.notify_all();
        }
        if let Some(w) = self.worker.take() {
            let _ = w.join();
        }
    }
}

enum Action {
    Flush,
    Compact,
}

fn run_worker(core: Arc<Core>) {
    loop {
        let action = {
            let mut st = core.state.lock().unwrap();
            loop {
                if !st.imm.is_empty() {
                    break Action::Flush;
                }
                if st.shutdown {
                    return;
                }
                if st.tables.len() > core.opts.compaction_trigger {
                    break Action::Compact;
                }
                st = core.flush_cv.wait(st).unwrap();
            }
        };
        let result = match action {
            Action::Flush => do_flush(&core),
            Action::Compact => do_compact(&core),
        };
        if let Err(e) = result {
            eprintln!("sediment: background task failed: {e}");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

fn do_flush(core: &Arc<Core>) -> Result<()> {
    let (mem, gen, wal_id) = {
        let mut st = core.state.lock().unwrap();
        let Some(job) = st.imm.front() else {
            return Ok(());
        };
        let mem = Arc::clone(&job.mem);
        let wal_id = job.wal_id;
        let gen = st.next_gen;
        st.next_gen += 1;
        (mem, gen, wal_id)
    };

    write_sstable(&core.dir, &mem, gen)?;

    {
        let mut st = core.state.lock().unwrap();
        let reader = Reader::open(&sst_path(&core.dir, gen))?;
        st.tables.push(Table { gen, reader });
        st.imm.pop_front();
        core.save_manifest(&st)?;
    }
    fs::remove_file(wal_path(&core.dir, wal_id)).ok();
    core.space_cv.notify_all();
    Ok(())
}

fn do_compact(core: &Arc<Core>) -> Result<()> {
    let (inputs, gen) = {
        let mut st = core.state.lock().unwrap();
        if st.tables.len() <= core.opts.compaction_trigger {
            return Ok(());
        }
        let inputs: Vec<(Reader, u64)> = st
            .tables
            .iter()
            .map(|t| (t.reader.clone(), t.gen))
            .collect();
        let gen = st.next_gen;
        st.next_gen += 1;
        (inputs, gen)
    };

    let total: u64 = inputs.iter().map(|(r, _)| r.count()).sum();
    // Newest-first so the merge keeps the freshest value for each key.
    let mut srcs: Vec<crate::iterator::Source> = Vec::new();
    for (reader, _) in inputs.iter().rev() {
        srcs.push(Box::new(reader.iter()));
    }

    let path = sst_path(&core.dir, gen);
    let mut writer = Writer::create(&path, total as usize)?;
    let mut written = 0u64;
    for item in Merge::new(srcs) {
        let (key, value) = item?;
        if matches!(value, Value::Delete) {
            continue; // a full merge can safely drop tombstones
        }
        writer.add(&key, &value)?;
        written += 1;
    }

    let input_gens: Vec<u64> = inputs.iter().map(|(_, g)| *g).collect();
    if written == 0 {
        drop(writer);
        fs::remove_file(&path).ok();
    } else {
        writer.finish()?;
    }

    {
        let mut st = core.state.lock().unwrap();
        st.tables.retain(|t| !input_gens.contains(&t.gen));
        if written > 0 {
            let reader = Reader::open(&path)?;
            st.tables.push(Table { gen, reader });
            st.tables.sort_by_key(|t| t.gen);
        }
        core.save_manifest(&st)?;
    }
    for g in &input_gens {
        fs::remove_file(sst_path(&core.dir, *g)).ok();
    }
    Ok(())
}

fn write_sstable(dir: &Path, mem: &MemTable, gen: u64) -> Result<()> {
    let mut writer = Writer::create(&sst_path(dir, gen), mem.len())?;
    for (key, value) in mem.iter() {
        writer.add(key, value)?;
    }
    writer.finish()
}

fn into_opt(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::Put(v) => Some(v.clone()),
        Value::Delete => None,
    }
}

fn sst_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("{gen:020}.sst"))
}

fn wal_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.wal"))
}

fn list_wal_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(".wal") {
            if let Ok(id) = stem.parse::<u64>() {
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

/// An ordered iterator over key/value pairs produced by [`Db::scan`].
pub struct Scan {
    merge: Merge,
}

impl Iterator for Scan {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.merge.next()? {
                Ok((key, Value::Put(val))) => return Some(Ok((key, val))),
                Ok((_, Value::Delete)) => continue, // shadowed/deleted; skip
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

/// The smallest key that is greater than every key starting with `prefix`,
/// or `None` if `prefix` is empty or all `0xFF` (an unbounded upper end).
fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut p = prefix.to_vec();
    while let Some(&b) = p.last() {
        if b < 0xFF {
            *p.last_mut().unwrap() = b + 1;
            return Some(p);
        }
        p.pop();
    }
    None
}
