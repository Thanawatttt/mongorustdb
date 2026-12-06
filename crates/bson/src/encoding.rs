//! BSON encoding and decoding.

use crate::document::Document;
use crate::error::{Error, Result};
use crate::value::{Binary, Regex, Timestamp, Value};
use crate::oid::ObjectId;
use crate::decimal::Decimal128;

/// Maximum size of a single BSON document accepted or produced (MongoDB limit).
pub const MAX_DOCUMENT_SIZE: usize = 16 * 1024 * 1024;
const MAX_DEPTH: usize = 100;

const T_DOUBLE: u8 = 0x01;
const T_STRING: u8 = 0x02;
const T_DOCUMENT: u8 = 0x03;
const T_ARRAY: u8 = 0x04;
const T_BINARY: u8 = 0x05;
const T_UNDEFINED: u8 = 0x06;
const T_OBJECT_ID: u8 = 0x07;
const T_BOOL: u8 = 0x08;
const T_DATETIME: u8 = 0x09;
const T_NULL: u8 = 0x0a;
const T_REGEX: u8 = 0x0b;
const T_DB_POINTER: u8 = 0x0c;
const T_JAVASCRIPT: u8 = 0x0d;
const T_SYMBOL: u8 = 0x0e;
const T_JS_SCOPE: u8 = 0x0f;
const T_INT32: u8 = 0x10;
const T_TIMESTAMP: u8 = 0x11;
const T_INT64: u8 = 0x12;
const T_DECIMAL128: u8 = 0x13;
const T_MAXKEY: u8 = 0x7f;
const T_MINKEY: u8 = 0xff;

/// Encode a document into a fresh buffer.
pub fn to_vec(doc: &Document) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(doc.size_hint());
    encode_document(doc, &mut buf)?;
    Ok(buf)
}

/// Encode a document, appending to `buf`.
pub fn encode_document(doc: &Document, buf: &mut Vec<u8>) -> Result<()> {
    let start = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    for (key, value) in doc.iter() {
        encode_element(key, value, buf)?;
    }
    buf.push(0);
    finish_document(buf, start)?;
    Ok(())
}

fn finish_document(buf: &mut Vec<u8>, start: usize) -> Result<()> {
    let len = buf.len() - start;
    if len > MAX_DOCUMENT_SIZE {
        return Err(Error::DocumentTooLarge {
            size: len,
            max: MAX_DOCUMENT_SIZE,
        });
    }
    if len > i32::MAX as usize {
        return Err(Error::DocumentTooLarge {
            size: len,
            max: i32::MAX as usize,
        });
    }
    buf[start..start + 4].copy_from_slice(&(len as i32).to_le_bytes());
    Ok(())
}

fn encode_element(key: &str, value: &Value, buf: &mut Vec<u8>) -> Result<()> {
    buf.push(value_type_byte(value));
    encode_cstring(key, buf)?;
    encode_value(value, buf)
}

fn value_type_byte(value: &Value) -> u8 {
    match value {
        Value::Double(_) => T_DOUBLE,
        Value::String(_) => T_STRING,
        Value::Document(_) => T_DOCUMENT,
        Value::Array(_) => T_ARRAY,
        Value::Binary(_) => T_BINARY,
        Value::Undefined => T_UNDEFINED,
        Value::ObjectId(_) => T_OBJECT_ID,
        Value::Boolean(_) => T_BOOL,
        Value::DateTime(_) => T_DATETIME,
        Value::Null => T_NULL,
        Value::Regex(_) => T_REGEX,
        Value::DbPointer { .. } => T_DB_POINTER,
        Value::JavaScript(_) => T_JAVASCRIPT,
        Value::Symbol(_) => T_SYMBOL,
        Value::JavaScriptWithScope { .. } => T_JS_SCOPE,
        Value::Int32(_) => T_INT32,
        Value::Timestamp(_) => T_TIMESTAMP,
        Value::Int64(_) => T_INT64,
        Value::Decimal128(_) => T_DECIMAL128,
        Value::MinKey => T_MINKEY,
        Value::MaxKey => T_MAXKEY,
    }
}

fn encode_cstring(s: &str, buf: &mut Vec<u8>) -> Result<()> {
    if s.as_bytes().contains(&0) {
        return Err(Error::InvalidKey);
    }
    buf.extend_from_slice(s.as_bytes());
    buf.push(0);
    Ok(())
}

fn write_string(s: &str, buf: &mut Vec<u8>) -> Result<()> {
    let len = s.len() + 1;
    if len > i32::MAX as usize {
        return Err(Error::Malformed("string too long"));
    }
    buf.extend_from_slice(&(len as i32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
    buf.push(0);
    Ok(())
}

fn encode_value(value: &Value, buf: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Double(v) => buf.extend_from_slice(&v.to_le_bytes()),
        Value::String(s) | Value::Symbol(s) | Value::JavaScript(s) => write_string(s, buf)?,
        Value::Document(doc) => encode_document(doc, buf)?,
        Value::Array(items) => {
            let start = buf.len();
            buf.extend_from_slice(&[0u8; 4]);
            for (i, item) in items.iter().enumerate() {
                encode_element(&i.to_string(), item, buf)?;
            }
            buf.push(0);
            finish_document(buf, start)?;
        }
        Value::Binary(b) => {
            let len = b.bytes.len();
            if len > i32::MAX as usize {
                return Err(Error::Malformed("binary value too long"));
            }
            if b.subtype == 2 {
                // Old binary format carries an extra inner length.
                buf.extend_from_slice(&((len + 4) as i32).to_le_bytes());
                buf.push(2);
                buf.extend_from_slice(&(len as i32).to_le_bytes());
            } else {
                buf.extend_from_slice(&(len as i32).to_le_bytes());
                buf.push(b.subtype);
            }
            buf.extend_from_slice(&b.bytes);
        }
        Value::Undefined | Value::Null | Value::MinKey | Value::MaxKey => {}
        Value::ObjectId(oid) => buf.extend_from_slice(oid.bytes()),
        Value::Boolean(b) => buf.push(if *b { 1 } else { 0 }),
        Value::DateTime(ms) => buf.extend_from_slice(&ms.to_le_bytes()),
        Value::Regex(r) => {
            encode_cstring(&r.pattern, buf)?;
            encode_cstring(&r.options, buf)?;
        }
        Value::DbPointer { namespace, id } => {
            write_string(namespace, buf)?;
            buf.extend_from_slice(id.bytes());
        }
        Value::JavaScriptWithScope { code, scope } => {
            let start = buf.len();
            buf.extend_from_slice(&[0u8; 4]);
            write_string(code, buf)?;
            encode_document(scope, buf)?;
            let len = buf.len() - start;
            if len > MAX_DOCUMENT_SIZE {
                return Err(Error::DocumentTooLarge {
                    size: len,
                    max: MAX_DOCUMENT_SIZE,
                });
            }
            buf[start..start + 4].copy_from_slice(&(len as i32).to_le_bytes());
        }
        Value::Int32(v) => buf.extend_from_slice(&v.to_le_bytes()),
        Value::Timestamp(t) => buf.extend_from_slice(&t.to_u64().to_le_bytes()),
        Value::Int64(v) => buf.extend_from_slice(&v.to_le_bytes()),
        Value::Decimal128(d) => buf.extend_from_slice(d.bytes()),
    }
    Ok(())
}

/// Decode a complete document, rejecting trailing bytes.
pub fn from_slice(bytes: &[u8]) -> Result<Document> {
    let (doc, used) = decode_document(bytes)?;
    if used != bytes.len() {
        return Err(Error::TrailingBytes {
            count: bytes.len() - used,
        });
    }
    Ok(doc)
}

/// Decode a document and report how many bytes were consumed.
pub fn decode_document(bytes: &[u8]) -> Result<(Document, usize)> {
    let mut decoder = Decoder::new(bytes);
    let doc = decoder.read_document(0)?;
    Ok((doc, decoder.pos))
}

struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    fn new(data: &'a [u8]) -> Self {
        Decoder { data, pos: 0 }
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos.checked_add(n).map_or(true, |end| end > self.data.len()) {
            return Err(Error::UnexpectedEof);
        }
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_i32(&mut self) -> Result<i32> {
        let b = self.read_exact(4)?;
        Ok(i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i64(&mut self) -> Result<i64> {
        let b = self.read_exact(8)?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_cstring(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.data.len() {
            if self.data[self.pos] == 0 {
                let s = std::str::from_utf8(&self.data[start..self.pos])
                    .map_err(|_| Error::InvalidUtf8)?
                    .to_string();
                self.pos += 1;
                return Ok(s);
            }
            self.pos += 1;
        }
        Err(Error::UnexpectedEof)
    }

    fn read_string(&mut self) -> Result<String> {
        let len = self.read_i32()?;
        if len <= 0 {
            return Err(Error::Malformed("negative string length"));
        }
        let len = len as usize;
        let bytes = self.read_exact(len)?;
        if bytes.last() != Some(&0) {
            return Err(Error::MissingNullTerminator);
        }
        let s = std::str::from_utf8(&bytes[..len - 1])
            .map_err(|_| Error::InvalidUtf8)?
            .to_string();
        Ok(s)
    }

    fn read_document(&mut self, depth: usize) -> Result<Document> {
        if depth > MAX_DEPTH {
            return Err(Error::DepthLimitExceeded { max: MAX_DEPTH });
        }
        let start = self.pos;
        let len = self.read_i32()?;
        if len < 5 {
            return Err(Error::InvalidLength {
                expected: 5,
                actual: len as i64,
            });
        }
        let len = len as usize;
        if len > MAX_DOCUMENT_SIZE {
            return Err(Error::DocumentTooLarge {
                size: len,
                max: MAX_DOCUMENT_SIZE,
            });
        }
        let end = start
            .checked_add(len)
            .ok_or(Error::Malformed("document length overflow"))?;
        if end > self.data.len() {
            return Err(Error::UnexpectedEof);
        }
        let mut doc = Document::with_capacity(8);
        while self.pos < end - 1 {
            let type_byte = self.read_u8()?;
            if type_byte == 0 {
                return Err(Error::Malformed("early document terminator"));
            }
            let key = self.read_cstring()?;
            let value = self.read_value(type_byte, depth + 1)?;
            if self.pos > end - 1 {
                return Err(Error::InvalidElement);
            }
            doc.push(key, value);
        }
        if self.pos != end - 1 || self.data[self.pos] != 0 {
            return Err(Error::Malformed("document is missing its terminator"));
        }
        self.pos = end;
        Ok(doc)
    }

    fn read_value(&mut self, type_byte: u8, depth: usize) -> Result<Value> {
        match type_byte {
            T_DOUBLE => {
                let b = self.read_exact(8)?;
                Ok(Value::Double(f64::from_le_bytes([
                    b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                ])))
            }
            T_STRING => Ok(Value::String(self.read_string()?)),
            T_DOCUMENT => Ok(Value::Document(self.read_document(depth)?)),
            T_ARRAY => {
                let doc = self.read_document(depth)?;
                Ok(Value::Array(doc.into_iter().map(|(_, v)| v).collect()))
            }
            T_BINARY => {
                let len = self.read_i32()?;
                if len < 0 {
                    return Err(Error::Malformed("negative binary length"));
                }
                let subtype = self.read_u8()?;
                if subtype == 2 {
                    let inner = self.read_i32()?;
                    if inner < 0 || inner as i64 != len as i64 - 4 {
                        return Err(Error::InvalidBinary);
                    }
                    let bytes = self.read_exact(inner as usize)?.to_vec();
                    Ok(Value::Binary(Binary { subtype, bytes }))
                } else {
                    let bytes = self.read_exact(len as usize)?.to_vec();
                    Ok(Value::Binary(Binary { subtype, bytes }))
                }
            }
            T_UNDEFINED => Ok(Value::Undefined),
            T_OBJECT_ID => {
                let b = self.read_exact(12)?;
                let mut bytes = [0u8; 12];
                bytes.copy_from_slice(b);
                Ok(Value::ObjectId(ObjectId::from_bytes(bytes)))
            }
            T_BOOL => match self.read_u8()? {
                0 => Ok(Value::Boolean(false)),
                1 => Ok(Value::Boolean(true)),
                other => Err(Error::InvalidBoolean(other)),
            },
            T_DATETIME => Ok(Value::DateTime(self.read_i64()?)),
            T_NULL => Ok(Value::Null),
            T_REGEX => {
                let pattern = self.read_cstring()?;
                let options = self.read_cstring()?;
                Ok(Value::Regex(Regex::new(pattern, options)))
            }
            T_DB_POINTER => {
                let namespace = self.read_string()?;
                let b = self.read_exact(12)?;
                let mut bytes = [0u8; 12];
                bytes.copy_from_slice(b);
                Ok(Value::DbPointer {
                    namespace,
                    id: ObjectId::from_bytes(bytes),
                })
            }
            T_JAVASCRIPT => Ok(Value::JavaScript(self.read_string()?)),
            T_SYMBOL => Ok(Value::Symbol(self.read_string()?)),
            T_JS_SCOPE => {
                let start = self.pos;
                let total = self.read_i32()?;
                if total < 14 {
                    return Err(Error::Malformed("invalid code-with-scope length"));
                }
                let code = self.read_string()?;
                let scope = self.read_document(depth)?;
                let consumed = self.pos - start;
                if consumed != total as usize {
                    return Err(Error::Malformed("code-with-scope length mismatch"));
                }
                Ok(Value::JavaScriptWithScope { code, scope })
            }
            T_INT32 => Ok(Value::Int32(self.read_i32()?)),
            T_TIMESTAMP => Ok(Value::Timestamp(Timestamp::from_u64(
                u64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()),
            ))),
            T_INT64 => Ok(Value::Int64(self.read_i64()?)),
            T_DECIMAL128 => {
                let b = self.read_exact(16)?;
                let mut bytes = [0u8; 16];
                bytes.copy_from_slice(b);
                Ok(Value::Decimal128(Decimal128::from_bytes(bytes)))
            }
            T_MAXKEY => Ok(Value::MaxKey),
            T_MINKEY => Ok(Value::MinKey),
            other => Err(Error::InvalidType(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bson;
    use crate::doc;
    use crate::value::Timestamp;

    #[test]
    fn simple_document_layout() {
        let d = doc! { "hello" => "world" };
        let bytes = d.to_vec().unwrap();
        let expected = [
            22, 0, 0, 0, // length
            0x02, // string
            b'h', b'e', b'l', b'l', b'o', 0, // key
            6, 0, 0, 0, // string length
            b'w', b'o', b'r', b'l', b'd', 0, // value
            0, // terminator
        ];
        assert_eq!(bytes, expected);
        assert_eq!(Document::from_slice(&bytes).unwrap(), d);
    }

    #[test]
    fn roundtrip_all_types() {
        let d = doc! {
            "double" => 1.5f64,
            "string" => "héllo",
            "doc" => doc! { "x" => 1i32 },
            "array" => bson!([1i32, "two", bson!([3.0f64])]),
            "binary" => Binary::generic(vec![0, 255, 1]),
            "old_binary" => Binary::new(2, vec![9, 8]),
            "undefined" => Value::Undefined,
            "oid" => ObjectId::from_bytes([7; 12]),
            "bool" => true,
            "date" => 1_700_000_000_000i64,
            "null" => Value::Null,
            "regex" => Regex::new("^a.*z$", "im"),
            "js" => Value::JavaScript("function(){}".into()),
            "symbol" => Value::Symbol("sym".into()),
            "scope" => Value::JavaScriptWithScope {
                code: "x".into(),
                scope: doc! { "y" => 2i32 },
            },
            "i32" => 42i32,
            "ts" => Timestamp::new(100, 7),
            "i64" => 9_000_000_000i64,
            "dec" => Decimal128::from_parts(false, 1234, -3).unwrap(),
            "min" => Value::MinKey,
            "max" => Value::MaxKey,
        };
        let bytes = d.to_vec().unwrap();
        let decoded = Document::from_slice(&bytes).unwrap();
        assert_eq!(decoded, d);
        // Also ensure re-encoding is byte-identical.
        assert_eq!(decoded.to_vec().unwrap(), bytes);
    }

    #[test]
    fn empty_document() {
        let d = Document::new();
        assert_eq!(d.to_vec().unwrap(), vec![5, 0, 0, 0, 0]);
        assert_eq!(Document::from_slice(&[5, 0, 0, 0, 0]).unwrap(), d);
    }

    #[test]
    fn reject_bad_lengths() {
        assert!(Document::from_slice(&[4, 0, 0, 0, 0]).is_err());
        assert!(Document::from_slice(&[6, 0, 0, 0, 0]).is_err());
        assert!(Document::from_slice(&[5, 0, 0, 0]).is_err());
        assert!(Document::from_slice(&[5, 0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn reject_embedded_null_key() {
        let mut d = Document::new();
        d.push("a\0b", 1i32);
        assert!(d.to_vec().is_err());
    }

    #[test]
    fn duplicate_keys_roundtrip() {
        let mut d = Document::new();
        d.push("a", 1i32);
        d.push("a", 2i32);
        let bytes = d.to_vec().unwrap();
        let decoded = Document::from_slice(&bytes).unwrap();
        assert_eq!(decoded.entries().len(), 2);
        assert_eq!(decoded.entries()[0].1, Value::Int32(1));
        assert_eq!(decoded.entries()[1].1, Value::Int32(2));
    }

    #[test]
    fn invalid_type_byte_rejected() {
        let mut bytes = vec![12, 0, 0, 0, 0x42, b'a', 0, 0, 0, 0, 0, 0];
        bytes[0] = 12;
        assert!(matches!(
            Document::from_slice(&bytes),
            Err(Error::InvalidType(0x42))
        ));
    }
}
