//! Minimal usage example: `cargo run --example basic`.

use sediment::Db;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("sediment-example");
    let db = Db::open(&dir)?;

    db.put(b"name", b"sediment")?;
    db.put(b"kind", b"lsm-tree storage engine")?;

    println!(
        "name = {:?}",
        db.get(b"name")?
            .map(|v| String::from_utf8_lossy(&v).into_owned())
    );

    db.delete(b"kind")?;
    println!("kind after delete = {:?}", db.get(b"kind")?);

    db.put(b"user:1", b"alice")?;
    db.put(b"user:2", b"bob")?;
    for entry in db.scan_prefix(b"user:")? {
        let (k, v) = entry?;
        println!(
            "{} = {}",
            String::from_utf8_lossy(&k),
            String::from_utf8_lossy(&v)
        );
    }

    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
