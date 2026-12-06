//! A dependency-free, MongoDB-compatible BSON 1.1 implementation.
//!
//! The crate provides:
//! * [`Document`] — an insertion-ordered BSON document.
//! * [`Value`] — every BSON type including Decimal128, ObjectId, Timestamp and
//!   the deprecated DBPointer/code-with-scope types.
//! * Encoding and decoding with strict validation and 16 MB document limits.
//! * [`compare_values`] implementing MongoDB's canonical cross-type sort order.
//!
//! ```
//! use bson::{doc, Document};
//! let d = doc! { "name" => "Ada", "score" => 42i32 };
//! let bytes = d.to_vec().unwrap();
//! assert_eq!(Document::from_slice(&bytes).unwrap(), d);
//! ```

pub mod decimal;
pub mod document;
pub mod encoding;
pub mod error;
pub mod oid;
pub mod value;

pub use decimal::Decimal128;
pub use document::Document;
pub use encoding::{decode_document, encode_document, from_slice, to_vec, MAX_DOCUMENT_SIZE};
pub use error::{Error, Result};
pub use oid::ObjectId;
pub use value::{compare_values, Binary, Regex, Timestamp, Value};

/// Build a [`Document`] from key/value pairs.
///
/// ```
/// use bson::doc;
/// let d = doc! { "a" => 1i32, "nested" => doc! { "b" => true } };
/// assert_eq!(d.len(), 2);
/// ```
#[macro_export]
macro_rules! doc {
    () => { $crate::Document::new() };
    ($($key:expr => $value:expr),+ $(,)?) => {{
        let mut document = $crate::Document::with_capacity(0);
        $( document.insert($key, $crate::bson!($value)); )+
        document
    }};
}

/// Build a [`Value`] from a Rust-like literal. Supports arrays, nested document
/// literals, `null`, and any type implementing `Into<Value>`.
///
/// ```
/// use bson::{bson, doc, Value};
/// let v = bson!([1i32, "two", doc! { "three" => 3i32 }]);
/// assert!(matches!(v, Value::Array(_)));
/// ```
#[macro_export]
macro_rules! bson {
    ([]) => { $crate::Value::Array(vec![]) };
    ([$($item:expr),+ $(,)?]) => {
        $crate::Value::Array(vec![$($crate::bson!($item)),+])
    };
    ({$($key:expr => $value:expr),* $(,)?}) => {
        $crate::Value::Document($crate::doc!{ $($key => $value),* })
    };
    (null) => { $crate::Value::Null };
    ($value:expr) => { $crate::Value::from($value) };
}

#[cfg(test)]
mod macro_tests {
    use super::*;

    #[test]
    fn doc_macro_supports_arrays_and_nested_docs() {
        let d = doc! {
            "_id" => 1i32,
            "tags" => bson!(["a", "b"]),
            "nested" => doc! { "x" => 2i64 },
            "empty" => bson!([]),
            "nothing" => bson!(null),
        };
        assert_eq!(d.len(), 5);
        assert_eq!(d.get("_id"), Some(&Value::Int32(1)));
    }
}
