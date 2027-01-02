//! Inbound wire format encoder (host -> djs `wire::decode`), transcribed from
//! the shipped `dist/wire.js` (format version 1): header `DJW\x01`, then a
//! tagged value. Key interning (first use: 0 + string; repeats: varint index)
//! is preserved. Minor deviation: string byte-length varints are minimal
//! LEB128 rather than JS's zero-padded varints — the decoder reads ordinary
//! varints, so the bytes differ but the decoded value is identical.

use super::value::Value;
use std::collections::HashMap;

pub const TAG_UNDEFINED: u8 = 0x00;
pub const TAG_NULL: u8 = 0x01;
pub const TAG_FALSE: u8 = 0x02;
pub const TAG_TRUE: u8 = 0x03;
pub const TAG_INT32: u8 = 0x04;
pub const TAG_FLOAT64: u8 = 0x05;
pub const TAG_HOLE: u8 = 0x06;
pub const TAG_INT8: u8 = 0x07;
pub const TAG_STR_UTF8: u8 = 0x10;
pub const TAG_ARRAY: u8 = 0x20;
pub const TAG_OBJECT: u8 = 0x21;
pub const TAG_BYTES: u8 = 0x30;

struct Enc {
    buf: Vec<u8>,
    keys: HashMap<String, u32>,
    depth: usize,
}

impl Enc {
    fn varint(&mut self, mut v: u64) {
        loop {
            if v < 0x80 {
                self.buf.push(v as u8);
                return;
            }
            self.buf.push(((v & 0x7f) | 0x80) as u8);
            v >>= 7;
        }
    }
    fn string(&mut self, s: &str) {
        self.buf.push(TAG_STR_UTF8);
        // JS `s.length` counts UTF-16 code units.
        self.varint(s.encode_utf16().count() as u64);
        self.varint(s.len() as u64);
        self.buf.extend_from_slice(s.as_bytes());
    }
    fn value(&mut self, v: &Value, path: &str) -> Result<(), String> {
        self.depth += 1;
        if self.depth > 512 {
            self.depth -= 1;
            return Err(format!("cannot encode value nested too deep at {path}"));
        }
        let r = self.value_inner(v, path);
        self.depth -= 1;
        r
    }
    fn value_inner(&mut self, v: &Value, path: &str) -> Result<(), String> {
        match v {
            Value::Undefined => self.buf.push(TAG_UNDEFINED),
            Value::Hole => self.buf.push(TAG_HOLE),
            Value::Null => self.buf.push(TAG_NULL),
            Value::Bool(b) => self.buf.push(if *b { TAG_TRUE } else { TAG_FALSE }),
            Value::Int(i) => {
                if (-128..=127).contains(i) {
                    self.buf.push(TAG_INT8);
                    self.buf.push(*i as u8);
                } else {
                    self.buf.push(TAG_INT32);
                    self.buf.extend_from_slice(&i.to_le_bytes());
                }
            }
            Value::Float(f) => {
                let i = *f as i32 as f64;
                if i == *f
                    && (i != 0.0 || 1.0 / *f > 0.0)
                    && *f >= i32::MIN as f64
                    && *f <= i32::MAX as f64
                {
                    return self.value_inner(&Value::Int(*f as i32), path);
                }
                self.buf.push(TAG_FLOAT64);
                self.buf.extend_from_slice(&f.to_le_bytes());
            }
            Value::Str(s) => self.string(s),
            Value::Bytes(b) => {
                self.buf.push(TAG_BYTES);
                self.varint(b.len() as u64);
                self.buf.extend_from_slice(b);
            }
            Value::Array(items) => {
                self.buf.push(TAG_ARRAY);
                self.varint(items.len() as u64);
                for (i, x) in items.iter().enumerate() {
                    self.value(x, &format!("{path}[{i}]"))?;
                }
            }
            Value::Object(pairs) => {
                self.buf.push(TAG_OBJECT);
                self.varint(pairs.len() as u64);
                for (k, x) in pairs {
                    if let Some(id) = self.keys.get(k) {
                        let id = *id;
                        self.varint(id as u64);
                    } else {
                        let id = self.keys.len() as u32 + 1;
                        self.keys.insert(k.clone(), id);
                        self.buf.push(0);
                        self.string(k);
                    }
                    self.value(x, &format!("{path}.{k}"))?;
                }
            }
            other => {
                return Err(format!("cannot encode {} at {path}", describe(other)));
            }
        }
        Ok(())
    }
}

fn describe(v: &Value) -> String {
    match v {
        Value::BigInt(_) => "a BigInt".into(),
        Value::Date(_) => "an object with a custom prototype (Date)".into(),
        Value::Map(_) | Value::Set(_) | Value::Error { .. } | Value::Opaque { .. } => {
            "a non-plain object".into()
        }
        _ => format!("a {}", v.type_name()),
    }
}

pub fn encode_wire(v: &Value) -> Result<Vec<u8>, String> {
    let mut e = Enc {
        buf: vec![0x44, 0x4a, 0x57, 0x01],
        keys: HashMap::new(),
        depth: 0,
    };
    e.value(v, "$")?;
    Ok(e.buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encodings() {
        assert_eq!(
            encode_wire(&Value::Undefined).unwrap(),
            vec![0x44, 0x4a, 0x57, 1, 0]
        );
        assert_eq!(
            encode_wire(&Value::Int(5)).unwrap(),
            vec![0x44, 0x4a, 0x57, 1, 7, 5]
        );
        assert_eq!(
            encode_wire(&Value::Int(300)).unwrap(),
            vec![0x44, 0x4a, 0x57, 1, 4, 0x2c, 0x01, 0, 0]
        );
        // "é" is one UTF-16 unit, two UTF-8 bytes.
        assert_eq!(
            encode_wire(&Value::Str("é".into())).unwrap(),
            vec![0x44, 0x4a, 0x57, 1, 0x10, 1, 2, 0xc3, 0xa9]
        );
    }
}
