//! The in-memory write buffer: a sorted map of the most recent writes that has
//! not yet been flushed to disk. Sorted order means a flush can stream straight
//! into an SSTable without re-sorting.

use std::collections::BTreeMap;

use crate::record::Value;

/// Rough per-entry bookkeeping overhead, so the size estimate that triggers a
/// flush stays in the right ballpark without measuring the allocator.
const ENTRY_OVERHEAD: usize = 24;

/// A sorted, in-memory collection of pending writes.
#[derive(Default)]
pub struct MemTable {
    map: BTreeMap<Vec<u8>, Value>,
    bytes: usize,
}

impl MemTable {
    pub fn new() -> MemTable {
        MemTable::default()
    }

    /// Inserts or overwrites a key, keeping the size estimate current.
    pub fn insert(&mut self, key: Vec<u8>, value: Value) {
        let added = entry_size(&key, &value);
        if let Some(old) = self.map.get(&key) {
            self.bytes = self.bytes.saturating_sub(entry_size(&key, old));
        }
        self.bytes += added;
        self.map.insert(key, value);
    }

    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        self.map.get(key)
    }

    /// Approximate heap footprint, used to decide when to flush.
    pub fn approximate_size(&self) -> usize {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Iterates entries in ascending key order.
    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Value)> {
        self.map.iter()
    }

    /// Collects entries in `[start, end)` as owned pairs. `end` of `None` means
    /// no upper bound. Used to snapshot the memtable into a scan.
    pub fn range(&self, start: &[u8], end: Option<&[u8]>) -> Vec<(Vec<u8>, Value)> {
        use std::ops::Bound;
        let upper = match end {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        self.map
            .range::<[u8], _>((Bound::Included(start), upper))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

fn entry_size(key: &[u8], value: &Value) -> usize {
    key.len()
        + match value {
            Value::Put(v) => v.len(),
            Value::Delete => 0,
        }
        + ENTRY_OVERHEAD
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overwrite_replaces_and_adjusts_size() {
        let mut m = MemTable::new();
        m.insert(b"k".to_vec(), Value::Put(b"small".to_vec()));
        let after_first = m.approximate_size();
        m.insert(b"k".to_vec(), Value::Put(b"a much larger value".to_vec()));
        assert_eq!(m.len(), 1);
        assert!(m.approximate_size() > after_first);
        assert_eq!(
            m.get(b"k"),
            Some(&Value::Put(b"a much larger value".to_vec()))
        );
    }

    #[test]
    fn delete_is_stored_as_tombstone() {
        let mut m = MemTable::new();
        m.insert(b"k".to_vec(), Value::Put(b"v".to_vec()));
        m.insert(b"k".to_vec(), Value::Delete);
        assert_eq!(m.get(b"k"), Some(&Value::Delete));
    }

    #[test]
    fn iterates_sorted() {
        let mut m = MemTable::new();
        for k in ["c", "a", "b"] {
            m.insert(k.as_bytes().to_vec(), Value::Put(b"x".to_vec()));
        }
        let keys: Vec<_> = m.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }
}
