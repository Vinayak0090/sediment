//! The on-disk encoding of a single key/value record, shared by the WAL and
//! SSTables so both speak the same format.
//!
//! Layout: `key_len:u32 | key | tag:u8 | [val_len:u32 | val]`, little-endian.
//! `tag` is 0 for a value and 1 for a tombstone (a delete).

/// A value associated with a key, or a tombstone marking it deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Put(Vec<u8>),
    Delete,
}

impl Value {
    /// The number of bytes this record will occupy on disk for `key`.
    pub fn encoded_len(&self, key: &[u8]) -> usize {
        let base = 4 + key.len() + 1;
        match self {
            Value::Put(v) => base + 4 + v.len(),
            Value::Delete => base,
        }
    }
}

/// Appends the encoding of `(key, value)` to `buf`.
pub fn encode_into(buf: &mut Vec<u8>, key: &[u8], value: &Value) {
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    match value {
        Value::Put(v) => {
            buf.push(0);
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v);
        }
        Value::Delete => buf.push(1),
    }
}

/// Decodes the record beginning at `buf[pos..]`, returning the key, value, and
/// the position just past it. Returns `None` if the buffer is truncated or the
/// tag is invalid (used to detect a torn write at the tail of a file).
pub fn decode_at(buf: &[u8], pos: usize) -> Option<(Vec<u8>, Value, usize)> {
    let mut p = pos;
    let klen = read_u32(buf, &mut p)? as usize;
    let key = buf.get(p..p + klen)?.to_vec();
    p += klen;
    let tag = *buf.get(p)?;
    p += 1;
    let value = match tag {
        0 => {
            let vlen = read_u32(buf, &mut p)? as usize;
            let v = buf.get(p..p + vlen)?.to_vec();
            p += vlen;
            Value::Put(v)
        }
        1 => Value::Delete,
        _ => return None,
    };
    Some((key, value, p))
}

fn read_u32(buf: &[u8], p: &mut usize) -> Option<u32> {
    let bytes = buf.get(*p..*p + 4)?;
    *p += 4;
    Some(u32::from_le_bytes(bytes.try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_put_and_delete() {
        let mut buf = Vec::new();
        encode_into(&mut buf, b"alpha", &Value::Put(b"one".to_vec()));
        encode_into(&mut buf, b"beta", &Value::Delete);

        let (k1, v1, p1) = decode_at(&buf, 0).unwrap();
        assert_eq!(k1, b"alpha");
        assert_eq!(v1, Value::Put(b"one".to_vec()));
        let (k2, v2, p2) = decode_at(&buf, p1).unwrap();
        assert_eq!(k2, b"beta");
        assert_eq!(v2, Value::Delete);
        assert_eq!(p2, buf.len());
    }

    #[test]
    fn truncated_input_is_rejected() {
        let mut buf = Vec::new();
        encode_into(&mut buf, b"key", &Value::Put(b"value".to_vec()));
        buf.truncate(buf.len() - 2); // chop the tail
        assert!(decode_at(&buf, 0).is_none());
    }
}
