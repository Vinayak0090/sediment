//! End-to-end tests against the public API: durability across reopen,
//! flush/compaction under load, tombstone purging, concurrency, and WAL
//! recovery after an unclean shutdown.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sediment::{Db, Options};

/// A scratch directory that cleans itself up.
struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Dir {
        let p = std::env::temp_dir().join(format!(
            "sediment-it-{tag}-{}-{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn small_opts() -> Options {
    // Tiny thresholds so tests exercise flush and compaction quickly.
    Options {
        memtable_bytes: 4 * 1024,
        compaction_trigger: 4,
        max_immutable: 8,
        sync_writes: false,
    }
}

#[test]
fn put_get_delete() {
    let dir = Dir::new("basic");
    let db = Db::open(&dir.0).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get(b"missing").unwrap(), None);

    db.put(b"a", b"updated").unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"updated".to_vec()));

    db.delete(b"a").unwrap();
    assert_eq!(db.get(b"a").unwrap(), None);
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn persists_across_reopen() {
    let dir = Dir::new("reopen");
    {
        let db = Db::open(&dir.0).unwrap();
        for i in 0..500u32 {
            db.put(format!("k{i:04}").as_bytes(), format!("v{i}").as_bytes())
                .unwrap();
        }
        db.delete(b"k0001").unwrap();
    } // dropped: clean shutdown flushes

    let db = Db::open(&dir.0).unwrap();
    assert_eq!(db.get(b"k0000").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(db.get(b"k0499").unwrap(), Some(b"v499".to_vec()));
    assert_eq!(db.get(b"k0001").unwrap(), None);
}

fn wait_until<F: Fn() -> bool>(cond: F) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    cond()
}

#[test]
fn flush_and_compaction_keep_data_correct() {
    let dir = Dir::new("compact");
    let db = Db::open_with(&dir.0, small_opts()).unwrap();

    let n = 5000u32;
    for i in 0..n {
        db.put(
            format!("key{i:06}").as_bytes(),
            format!("value-{i}").as_bytes(),
        )
        .unwrap();
    }
    db.flush().unwrap();

    // Compaction should bound the number of SSTables.
    assert!(
        wait_until(|| db.stats().sstables <= small_opts().compaction_trigger),
        "compaction did not bound table count; stats = {:?}",
        db.stats()
    );

    for i in 0..n {
        assert_eq!(
            db.get(format!("key{i:06}").as_bytes()).unwrap(),
            Some(format!("value-{i}").into_bytes()),
            "wrong value for key {i}"
        );
    }

    // Overwrite and delete a slice, then confirm.
    for i in 0..1000u32 {
        db.put(format!("key{i:06}").as_bytes(), b"NEW").unwrap();
    }
    for i in 1000..2000u32 {
        db.delete(format!("key{i:06}").as_bytes()).unwrap();
    }
    db.flush().unwrap();

    assert_eq!(db.get(b"key000000").unwrap(), Some(b"NEW".to_vec()));
    assert_eq!(db.get(b"key001500").unwrap(), None);
    assert_eq!(db.get(b"key003000").unwrap(), Some(b"value-3000".to_vec()));
}

#[test]
fn deletes_survive_compaction() {
    let dir = Dir::new("tombstone");
    let db = Db::open_with(&dir.0, small_opts()).unwrap();
    for i in 0..2000u32 {
        db.put(format!("k{i:05}").as_bytes(), b"v").unwrap();
    }
    for i in 0..2000u32 {
        if i % 2 == 0 {
            db.delete(format!("k{i:05}").as_bytes()).unwrap();
        }
    }
    db.flush().unwrap();
    wait_until(|| db.stats().sstables <= small_opts().compaction_trigger);

    for i in 0..2000u32 {
        let got = db.get(format!("k{i:05}").as_bytes()).unwrap();
        if i % 2 == 0 {
            assert_eq!(got, None, "deleted key {i} reappeared");
        } else {
            assert_eq!(got, Some(b"v".to_vec()), "live key {i} missing");
        }
    }
}

#[test]
fn concurrent_readers_and_writers() {
    let dir = Dir::new("concurrent");
    let db = Arc::new(Db::open_with(&dir.0, small_opts()).unwrap());

    let writers = 4u32;
    let per = 500u32;
    let mut handles = Vec::new();
    for w in 0..writers {
        let db = Arc::clone(&db);
        handles.push(std::thread::spawn(move || {
            for i in 0..per {
                let key = format!("w{w}-{i:04}");
                db.put(key.as_bytes(), key.as_bytes()).unwrap();
            }
        }));
    }
    // Readers run concurrently; they must never error or panic.
    for _ in 0..4 {
        let db = Arc::clone(&db);
        handles.push(std::thread::spawn(move || {
            for _ in 0..2000 {
                let _ = db.get(b"w0-0000").unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    for w in 0..writers {
        for i in 0..per {
            let key = format!("w{w}-{i:04}");
            assert_eq!(
                db.get(key.as_bytes()).unwrap(),
                Some(key.as_bytes().to_vec()),
                "lost key {key}"
            );
        }
    }
}

#[test]
fn recovers_from_wal_after_unclean_shutdown() {
    let dir = Dir::new("wal-recover");
    let opts = Options {
        sync_writes: true,
        ..small_opts()
    };
    {
        let db = Db::open_with(&dir.0, opts.clone()).unwrap();
        db.put(b"durable", b"yes").unwrap();
        db.put(b"also", b"here").unwrap();
        // Skip Drop entirely to mimic a crash: data lives only in the synced WAL.
        std::mem::forget(db);
    }

    let db = Db::open_with(&dir.0, opts).unwrap();
    assert_eq!(db.get(b"durable").unwrap(), Some(b"yes".to_vec()));
    assert_eq!(db.get(b"also").unwrap(), Some(b"here".to_vec()));
}

#[test]
fn scan_is_ordered_and_respects_deletes() {
    let dir = Dir::new("scan");
    let db = Db::open_with(&dir.0, small_opts()).unwrap();
    for i in 0..2000u32 {
        db.put(format!("k{i:05}").as_bytes(), format!("v{i}").as_bytes())
            .unwrap();
    }
    db.delete(b"k00100").unwrap();
    db.flush().unwrap();

    let got: Vec<_> = db
        .scan(b"k00050", b"k00060")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let keys: Vec<String> = got
        .iter()
        .map(|(k, _)| String::from_utf8(k.clone()).unwrap())
        .collect();
    let expected: Vec<String> = (50..60).map(|i| format!("k{i:05}")).collect();
    assert_eq!(keys, expected, "range scan must be ordered and complete");
    assert_eq!(got[0].1, b"v50".to_vec());

    let around: Vec<_> = db
        .scan(b"k00098", b"k00103")
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert!(
        !around.contains(&b"k00100".to_vec()),
        "deleted key leaked into scan"
    );
    assert_eq!(around.len(), 4);
}

#[test]
fn scan_prefix_matches_only_the_prefix() {
    let dir = Dir::new("prefix");
    let db = Db::open(&dir.0).unwrap();
    db.put(b"user:alice", b"1").unwrap();
    db.put(b"user:bob", b"2").unwrap();
    db.put(b"user:carol", b"3").unwrap();
    db.put(b"post:1", b"x").unwrap();
    db.put(b"zzz", b"y").unwrap();

    let users: Vec<_> = db
        .scan_prefix(b"user:")
        .unwrap()
        .map(|r| String::from_utf8(r.unwrap().0).unwrap())
        .collect();
    assert_eq!(users, vec!["user:alice", "user:bob", "user:carol"]);
}
