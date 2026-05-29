//! A k-way merge over several key-sorted sources.
//!
//! Sources are supplied newest-first. When a key appears in more than one
//! source, the value from the newest wins; older duplicates are discarded.
//! Tombstones pass through unchanged so callers can decide whether to keep them
//! (a scan drops them; a full compaction also drops them).

use crate::error::{Error, Result};
use crate::record::Value;

/// One merged record, or an error from an underlying source.
pub type Item = Result<(Vec<u8>, Value)>;

/// A boxed source iterator feeding [`Merge`].
pub type Source = Box<dyn Iterator<Item = Item>>;

/// Iterator yielding merged, de-duplicated `(key, value)` pairs in key order.
pub struct Merge {
    srcs: Vec<Source>,
    heads: Vec<Option<(Vec<u8>, Value)>>,
    err: Option<Error>,
}

impl Merge {
    /// Builds a merge over `srcs`, ordered newest-to-oldest.
    pub fn new(mut srcs: Vec<Source>) -> Merge {
        let mut err = None;
        let heads = srcs.iter_mut().map(|s| pull(s, &mut err)).collect();
        Merge { srcs, heads, err }
    }
}

fn pull(src: &mut Source, err: &mut Option<Error>) -> Option<(Vec<u8>, Value)> {
    match src.next() {
        Some(Ok(pair)) => Some(pair),
        Some(Err(e)) => {
            if err.is_none() {
                *err = Some(e);
            }
            None
        }
        None => None,
    }
}

impl Iterator for Merge {
    type Item = Item;

    fn next(&mut self) -> Option<Item> {
        if let Some(e) = self.err.take() {
            return Some(Err(e));
        }
        // Find the smallest key; on ties the lowest index (newest source) wins.
        let mut min_i: Option<usize> = None;
        for i in 0..self.heads.len() {
            if let Some((k, _)) = &self.heads[i] {
                let better = match min_i {
                    None => true,
                    Some(mi) => k.as_slice() < self.heads[mi].as_ref().unwrap().0.as_slice(),
                };
                if better {
                    min_i = Some(i);
                }
            }
        }
        let min_i = min_i?;
        let key = self.heads[min_i].as_ref().unwrap().0.clone();
        let value = self.heads[min_i].as_ref().unwrap().1.clone();

        // Advance every source positioned on this key, discarding stale copies.
        for i in 0..self.heads.len() {
            let same = matches!(&self.heads[i], Some((k, _)) if *k == key);
            if same {
                self.heads[i] = pull(&mut self.srcs[i], &mut self.err);
            }
        }
        Some(Ok((key, value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src(pairs: Vec<(&str, Option<&str>)>) -> Source {
        let v: Vec<Item> = pairs
            .into_iter()
            .map(|(k, val)| {
                let value = match val {
                    Some(s) => Value::Put(s.as_bytes().to_vec()),
                    None => Value::Delete,
                };
                Ok((k.as_bytes().to_vec(), value))
            })
            .collect();
        Box::new(v.into_iter())
    }

    fn collect(m: Merge) -> Vec<(String, Option<String>)> {
        m.map(|r| {
            let (k, v) = r.unwrap();
            let key = String::from_utf8(k).unwrap();
            let val = match v {
                Value::Put(x) => Some(String::from_utf8(x).unwrap()),
                Value::Delete => None,
            };
            (key, val)
        })
        .collect()
    }

    #[test]
    fn newest_source_wins_on_conflict() {
        // newest first: b is overwritten, c is deleted in the newer source.
        let newer = src(vec![("b", Some("new")), ("c", None)]);
        let older = src(vec![("a", Some("1")), ("b", Some("old")), ("c", Some("3"))]);
        let got = collect(Merge::new(vec![newer, older]));
        assert_eq!(
            got,
            vec![
                ("a".into(), Some("1".into())),
                ("b".into(), Some("new".into())),
                ("c".into(), None), // tombstone passes through
            ]
        );
    }

    #[test]
    fn merges_disjoint_sources_in_order() {
        let a = src(vec![("a", Some("1")), ("d", Some("4"))]);
        let b = src(vec![("b", Some("2")), ("c", Some("3"))]);
        let got: Vec<_> = collect(Merge::new(vec![a, b]))
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(got, vec!["a", "b", "c", "d"]);
    }
}
