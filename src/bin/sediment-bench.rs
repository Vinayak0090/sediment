//! A small, dependency-free benchmark for sediment.
//!
//! Usage: `cargo run --release --bin sediment-bench [num_ops]`

use std::time::Instant;

use sediment::{Db, Options};

fn main() {
    let n: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500_000);
    let val_size = 100usize;

    let dir = std::env::temp_dir().join(format!("sediment-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Db::open_with(&dir, Options::default()).unwrap();
    let value = vec![b'x'; val_size];

    println!("sediment benchmark  ({n} ops, {val_size}-byte values)\n");

    let t = Instant::now();
    for i in 0..n {
        db.put(key(i).as_bytes(), &value).unwrap();
    }
    db.flush().unwrap();
    report("sequential write", n, val_size, t.elapsed().as_secs_f64());

    let mut rng = Rng::new(0x9E37_79B9_7F4A_7C15);
    let t = Instant::now();
    let mut hits = 0u64;
    for _ in 0..n {
        if db.get(key(rng.next() % n).as_bytes()).unwrap().is_some() {
            hits += 1;
        }
    }
    report("random read", n, val_size, t.elapsed().as_secs_f64());
    println!(
        "                   (hit rate {:.1}%)",
        hits as f64 / n as f64 * 100.0
    );

    let t = Instant::now();
    let mut scanned = 0u64;
    for item in db.scan(key(0).as_bytes(), key(n / 5).as_bytes()).unwrap() {
        item.unwrap();
        scanned += 1;
    }
    let secs = t.elapsed().as_secs_f64();
    println!(
        "{:18} {scanned} keys in {secs:.3}s  =>  {:.0} keys/s",
        "range scan",
        scanned as f64 / secs
    );

    println!("\nlive SSTables after load: {}", db.stats().sstables);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn key(i: u64) -> String {
    format!("key{i:013}")
}

fn report(name: &str, n: u64, val: usize, secs: f64) {
    let ops = n as f64 / secs;
    let mb = (n as usize * (val + 16)) as f64 / 1.0e6 / secs;
    println!("{name:18} {n} ops in {secs:6.3}s  =>  {ops:>10.0} ops/s  ({mb:6.1} MB/s)");
}

/// A tiny xorshift64 PRNG, so the benchmark needs no dependencies.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}
