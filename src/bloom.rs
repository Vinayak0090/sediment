//! A Bloom filter so a point lookup can skip SSTables that definitely do not
//! contain a key, which is what keeps reads cheap as data grows.
//!
//! Uses the Kirsch-Mitzenmacher technique: two FNV-1a hashes are combined as
//! `h1 + i*h2` to synthesise `k` probes, so each key costs only two real hashes.

/// A fixed-capacity Bloom filter.
pub struct Bloom {
    bits: Vec<u8>,
    k: u32,
    nbits: u64,
}

impl Bloom {
    /// Builds a filter sized for `expected` entries at false-positive rate `p`.
    pub fn new(expected: usize, p: f64) -> Bloom {
        let n = expected.max(1) as f64;
        let p = p.clamp(1e-6, 0.5);
        let ln2 = std::f64::consts::LN_2;
        let m = (-(n) * p.ln() / (ln2 * ln2)).ceil().max(64.0) as u64;
        let k = (((m as f64 / n) * ln2).round() as u32).clamp(1, 30);
        let nbytes = m.div_ceil(8) as usize;
        Bloom {
            bits: vec![0u8; nbytes],
            k,
            nbits: (nbytes as u64) * 8,
        }
    }

    fn probes(&self, key: &[u8]) -> impl Iterator<Item = u64> {
        let h1 = fnv1a(key, 0xcbf2_9ce4_8422_2325);
        let h2 = fnv1a(key, 0x9e37_79b9_7f4a_7c15) | 1; // keep odd so probes spread
        let nbits = self.nbits;
        (0..self.k as u64).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % nbits)
    }

    /// Records `key` as present.
    pub fn add(&mut self, key: &[u8]) {
        for bit in self.probes(key) {
            self.bits[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }

    /// Returns false if `key` is definitely absent, true if it may be present.
    pub fn maybe_contains(&self, key: &[u8]) -> bool {
        self.probes(key)
            .all(|bit| self.bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }

    /// Serialises the filter for storage in an SSTable footer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.bits.len() + 4);
        out.extend_from_slice(&self.k.to_le_bytes());
        out.extend_from_slice(&self.bits);
        out
    }

    /// Reconstructs a filter written by [`Bloom::encode`].
    pub fn decode(buf: &[u8]) -> Option<Bloom> {
        if buf.len() < 4 {
            return None;
        }
        let k = u32::from_le_bytes(buf[0..4].try_into().ok()?);
        let bits = buf[4..].to_vec();
        let nbits = (bits.len() as u64) * 8;
        if nbits == 0 {
            return None;
        }
        Some(Bloom { bits, k, nbits })
    }
}

fn fnv1a(data: &[u8], seed: u64) -> u64 {
    let mut h = seed;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives() {
        let mut b = Bloom::new(1000, 0.01);
        for i in 0..1000u32 {
            b.add(format!("key-{i}").as_bytes());
        }
        for i in 0..1000u32 {
            assert!(
                b.maybe_contains(format!("key-{i}").as_bytes()),
                "missing {i}"
            );
        }
    }

    #[test]
    fn false_positive_rate_is_bounded() {
        let mut b = Bloom::new(1000, 0.01);
        for i in 0..1000u32 {
            b.add(format!("key-{i}").as_bytes());
        }
        let mut fp = 0;
        for i in 0..10_000u32 {
            if b.maybe_contains(format!("absent-{i}").as_bytes()) {
                fp += 1;
            }
        }
        let rate = fp as f64 / 10_000.0;
        assert!(rate < 0.05, "false-positive rate too high: {rate}");
    }

    #[test]
    fn survives_roundtrip() {
        let mut b = Bloom::new(100, 0.01);
        b.add(b"alpha");
        b.add(b"beta");
        let restored = Bloom::decode(&b.encode()).unwrap();
        assert!(restored.maybe_contains(b"alpha"));
        assert!(restored.maybe_contains(b"beta"));
    }
}
