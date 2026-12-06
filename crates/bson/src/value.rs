//! BSON values and their MongoDB type information.

use crate::decimal::Decimal128;
use crate::document::Document;
use crate::oid::ObjectId;
use std::cmp::Ordering;
use std::fmt;

/// Binary data with a BSON subtype.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Binary {
    pub subtype: u8,
    pub bytes: Vec<u8>,
}

impl Binary {
    pub fn new(subtype: u8, bytes: impl Into<Vec<u8>>) -> Self {
        Binary {
            subtype,
            bytes: bytes.into(),
        }
    }

    pub fn generic(bytes: impl Into<Vec<u8>>) -> Self {
        Self::new(0, bytes)
    }

    pub fn uuid(bytes: impl Into<Vec<u8>>) -> Self {
        Self::new(4, bytes)
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

impl fmt::Debug for Binary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Binary(subtype={}, len={})", self.subtype, self.bytes.len())
    }
}

impl fmt::Display for Binary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Binary(subtype={}, {} bytes)", self.subtype, self.bytes.len())
    }
}

/// A BSON regular expression with MongoDB option flags.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Regex {
    pub pattern: String,
    /// Canonical options: sorted, de-duplicated characters from `imsuxl`.
    pub options: String,
}

impl Regex {
    pub fn new(pattern: impl Into<String>, options: impl Into<String>) -> Self {
        let mut opts: Vec<char> = options.into().chars().collect();
        opts.sort_unstable();
        opts.dedup();
        Regex {
            pattern: pattern.into(),
            options: opts.into_iter().collect(),
        }
    }

    pub fn contains_option(&self, c: char) -> bool {
        self.options.contains(c)
    }
}

impl fmt::Debug for Regex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "/{}/{}", self.pattern, self.options)
    }
}

/// BSON timestamp: seconds since the Unix epoch plus an ordinal.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Timestamp {
    pub time: u32,
    pub increment: u32,
}

impl Timestamp {
    pub const fn new(time: u32, increment: u32) -> Self {
        Timestamp { time, increment }
    }

    /// Pack into the unsigned 64-bit representation used on the wire.
    pub fn to_u64(self) -> u64 {
        ((self.time as u64) << 32) | self.increment as u64
    }

    pub fn from_u64(v: u64) -> Self {
        Timestamp {
            time: (v >> 32) as u32,
            increment: v as u32,
        }
    }
}

impl fmt::Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Timestamp({}, {})", self.time, self.increment)
    }
}

/// A BSON value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Double(f64),
    String(String),
    Document(Document),
    Array(Vec<Value>),
    Binary(Binary),
    Undefined,
    ObjectId(ObjectId),
    Boolean(bool),
    DateTime(i64),
    Null,
    Regex(Regex),
    DbPointer { namespace: String, id: ObjectId },
    JavaScript(String),
    Symbol(String),
    JavaScriptWithScope { code: String, scope: Document },
    Int32(i32),
    Timestamp(Timestamp),
    Int64(i64),
    Decimal128(Decimal128),
    MinKey,
    MaxKey,
}

impl Value {
    /// Canonical BSON sort order rank used by MongoDB comparisons.
    pub fn type_rank(&self) -> u8 {
        match self {
            Value::MinKey => 1,
            Value::Undefined | Value::Null => 2,
            Value::Double(_)
            | Value::Int32(_)
            | Value::Int64(_)
            | Value::Decimal128(_) => 3,
            Value::String(_) | Value::Symbol(_) => 4,
            Value::Document(_) => 5,
            Value::Array(_) => 6,
            Value::Binary(_) => 7,
            Value::ObjectId(_) => 8,
            Value::Boolean(_) => 9,
            Value::DateTime(_) => 10,
            Value::Timestamp(_) => 11,
            Value::Regex(_) => 12,
            Value::DbPointer { .. } => 13,
            Value::JavaScript(_) => 14,
            Value::JavaScriptWithScope { .. } => 15,
            Value::MaxKey => 16,
        }
    }

    /// The canonical `$type` alias for this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Double(_) => "double",
            Value::String(_) => "string",
            Value::Document(_) => "object",
            Value::Array(_) => "array",
            Value::Binary(_) => "binData",
            Value::Undefined => "undefined",
            Value::ObjectId(_) => "objectId",
            Value::Boolean(_) => "bool",
            Value::DateTime(_) => "date",
            Value::Null => "null",
            Value::Regex(_) => "regex",
            Value::DbPointer { .. } => "dbPointer",
            Value::JavaScript(_) => "javascript",
            Value::Symbol(_) => "symbol",
            Value::JavaScriptWithScope { .. } => "javascriptWithScope",
            Value::Int32(_) => "int",
            Value::Timestamp(_) => "timestamp",
            Value::Int64(_) => "long",
            Value::Decimal128(_) => "decimal",
            Value::MinKey => "minKey",
            Value::MaxKey => "maxKey",
        }
    }

    /// Numeric `$type` code, matching MongoDB's canonical type numbers.
    pub fn type_code(&self) -> i32 {
        match self {
            Value::Double(_) => 1,
            Value::String(_) => 2,
            Value::Document(_) => 3,
            Value::Array(_) => 4,
            Value::Binary(_) => 5,
            Value::Undefined => 6,
            Value::ObjectId(_) => 7,
            Value::Boolean(_) => 8,
            Value::DateTime(_) => 9,
            Value::Null => 10,
            Value::Regex(_) => 11,
            Value::DbPointer { .. } => 12,
            Value::JavaScript(_) => 13,
            Value::Symbol(_) => 14,
            Value::JavaScriptWithScope { .. } => 15,
            Value::Int32(_) => 16,
            Value::Timestamp(_) => 17,
            Value::Int64(_) => 18,
            Value::Decimal128(_) => 19,
            Value::MinKey => -1,
            Value::MaxKey => 127,
        }
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            Value::Double(_) | Value::Int32(_) | Value::Int64(_) | Value::Decimal128(_)
        )
    }

    pub fn is_number_like(&self) -> bool {
        self.is_numeric()
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Double(v) => Some(*v),
            Value::Int32(v) => Some(*v as f64),
            Value::Int64(v) => Some(*v as f64),
            Value::Decimal128(v) => Some(v.to_f64()),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int32(v) => Some(*v as i64),
            Value::Int64(v) => Some(*v),
            Value::Double(v) if v.fract() == 0.0 && v.is_finite() => {
                if *v >= i64::MIN as f64 && *v <= i64::MAX as f64 {
                    Some(*v as i64)
                } else {
                    None
                }
            }
            Value::Decimal128(v) => v.to_i128_exact().and_then(|v| i64::try_from(v).ok()),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(s) | Value::Symbol(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_document(&self) -> Option<&Document> {
        match self {
            Value::Document(d) => Some(d),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(a) => Some(a),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_object_id(&self) -> Option<ObjectId> {
        match self {
            Value::ObjectId(o) => Some(*o),
            _ => None,
        }
    }

    /// True for values MongoDB treats as null-or-missing during matching.
    pub fn is_nullish(&self) -> bool {
        matches!(self, Value::Null | Value::Undefined)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::String(s) => f.write_str(s),
            Value::Int32(v) => write!(f, "{v}"),
            Value::Int64(v) => write!(f, "{v}"),
            Value::Double(v) => write!(f, "{v}"),
            Value::Boolean(v) => write!(f, "{v}"),
            Value::Null => f.write_str("null"),
            Value::ObjectId(o) => write!(f, "{o}"),
            Value::DateTime(ms) => write!(f, "Date({ms})"),
            Value::Array(a) => {
                f.write_str("[")?;
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{v}")?;
                }
                f.write_str("]")
            }
            Value::Document(d) => write!(f, "{d}"),
            Value::Binary(b) => write!(f, "{b}"),
            Value::Timestamp(t) => write!(f, "Timestamp({}, {})", t.time, t.increment),
            Value::Decimal128(d) => write!(f, "{d}"),
            Value::Regex(r) => write!(f, "/{}/{}", r.pattern, r.options),
            other => f.write_str(other.type_name()),
        }
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Value::Int32(v)
    }
}
impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Int64(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Double(v)
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Boolean(v)
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::String(v.to_string())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::String(v)
    }
}
impl From<&String> for Value {
    fn from(v: &String) -> Self {
        Value::String(v.clone())
    }
}
impl From<Document> for Value {
    fn from(v: Document) -> Self {
        Value::Document(v)
    }
}
impl From<ObjectId> for Value {
    fn from(v: ObjectId) -> Self {
        Value::ObjectId(v)
    }
}
impl From<Binary> for Value {
    fn from(v: Binary) -> Self {
        Value::Binary(v)
    }
}
impl From<Regex> for Value {
    fn from(v: Regex) -> Self {
        Value::Regex(v)
    }
}
impl From<Timestamp> for Value {
    fn from(v: Timestamp) -> Self {
        Value::Timestamp(v)
    }
}
impl From<Decimal128> for Value {
    fn from(v: Decimal128) -> Self {
        Value::Decimal128(v)
    }
}
impl From<()> for Value {
    fn from(_: ()) -> Self {
        Value::Null
    }
}
impl<T: Into<Value>> From<Vec<T>> for Value {
    fn from(v: Vec<T>) -> Self {
        Value::Array(v.into_iter().map(Into::into).collect())
    }
}
impl<T: Into<Value>, const N: usize> From<[T; N]> for Value {
    fn from(v: [T; N]) -> Self {
        Value::Array(v.into_iter().map(Into::into).collect())
    }
}
impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(v) => v.into(),
            None => Value::Null,
        }
    }
}

/// MongoDB's canonical cross-type comparison. Numeric types compare by numeric
/// value; every other type group compares structurally.
pub fn compare_values(a: &Value, b: &Value) -> Ordering {
    let ra = a.type_rank();
    let rb = b.type_rank();
    if ra != rb {
        return ra.cmp(&rb);
    }
    if ra == 2 {
        return match (a, b) {
            (Value::Undefined, Value::Null) => Ordering::Less,
            (Value::Null, Value::Undefined) => Ordering::Greater,
            _ => Ordering::Equal,
        };
    }
    if ra == 3 {
        return compare_numbers(a, b);
    }
    match (a, b) {
        (Value::String(x), Value::String(y)) | (Value::Symbol(x), Value::Symbol(y)) => {
            x.as_bytes().cmp(y.as_bytes())
        }
        // Symbol and String live in the same type bracket when compared.
        (Value::String(x), Value::Symbol(y)) | (Value::Symbol(x), Value::String(y)) => {
            x.as_bytes().cmp(y.as_bytes())
        }
        (Value::Document(x), Value::Document(y)) => compare_documents(x, y),
        (Value::Array(x), Value::Array(y)) => compare_arrays(x, y),
        (Value::Binary(x), Value::Binary(y)) => x
            .bytes
            .len()
            .cmp(&y.bytes.len())
            .then(x.subtype.cmp(&y.subtype))
            .then(x.bytes.cmp(&y.bytes)),
        (Value::ObjectId(x), Value::ObjectId(y)) => x.bytes().cmp(y.bytes()),
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        (Value::DateTime(x), Value::DateTime(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.to_u64().cmp(&y.to_u64()),
        (Value::Regex(x), Value::Regex(y)) => x
            .pattern
            .as_bytes()
            .cmp(y.pattern.as_bytes())
            .then(x.options.as_bytes().cmp(y.options.as_bytes())),
        (
            Value::DbPointer {
                namespace: n1,
                id: i1,
            },
            Value::DbPointer {
                namespace: n2,
                id: i2,
            },
        ) => n1.as_bytes().cmp(n2.as_bytes()).then(i1.bytes().cmp(i2.bytes())),
        (Value::JavaScript(x), Value::JavaScript(y)) => x.as_bytes().cmp(y.as_bytes()),
        (
            Value::JavaScriptWithScope { code: c1, scope: s1 },
            Value::JavaScriptWithScope { code: c2, scope: s2 },
        ) => c1.as_bytes().cmp(c2.as_bytes()).then(compare_documents(s1, s2)),
        (Value::MinKey, Value::MinKey) | (Value::MaxKey, Value::MaxKey) => Ordering::Equal,
        _ => Ordering::Equal,
    }
}

fn compare_numbers(a: &Value, b: &Value) -> Ordering {
    if let (Some(x), Some(y)) = (as_int(a), as_int(b)) {
        return x.cmp(&y);
    }
    let x = a.as_f64().unwrap_or(f64::NAN);
    let y = b.as_f64().unwrap_or(f64::NAN);
    // MongoDB orders NaN equal to itself and before every other number.
    if x.is_nan() {
        if y.is_nan() {
            return Ordering::Equal;
        }
        return Ordering::Less;
    }
    if y.is_nan() {
        return Ordering::Greater;
    }
    if let (Some(xi), Value::Double(_)) = (as_int(a), b) {
        return int_double_cmp(xi, y);
    }
    if let (Value::Double(_), Some(yi)) = (a, as_int(b)) {
        return int_double_cmp(yi, x).reverse();
    }
    x.partial_cmp(&y).unwrap_or(Ordering::Equal)
}

fn as_int(v: &Value) -> Option<i128> {
    match v {
        Value::Int32(i) => Some(*i as i128),
        Value::Int64(i) => Some(*i as i128),
        Value::Decimal128(d) => d.to_i128_exact(),
        _ => None,
    }
}

fn int_double_cmp(i: i128, d: f64) -> Ordering {
    if d.is_nan() {
        return Ordering::Greater;
    }
    if d == f64::INFINITY {
        return Ordering::Less;
    }
    if d == f64::NEG_INFINITY {
        return Ordering::Greater;
    }
    // Integral part of the double as i128 where representable.
    if d >= 1.7014118346046923e38 {
        return Ordering::Less;
    }
    if d <= -1.7014118346046923e38 {
        return Ordering::Greater;
    }
    let trunc = d.trunc();
    let di = trunc as i128;
    let cmp = i.cmp(&di);
    if cmp != Ordering::Equal {
        return cmp;
    }
    if d.fract() > 0.0 {
        Ordering::Less
    } else if d.fract() < 0.0 {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

fn compare_documents(a: &Document, b: &Document) -> Ordering {
    let mut ai = a.iter();
    let mut bi = b.iter();
    loop {
        match (ai.next(), bi.next()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some((ka, va)), Some((kb, vb))) => {
                let c = ka.as_bytes().cmp(kb.as_bytes());
                if c != Ordering::Equal {
                    return c;
                }
                let c = compare_values(va, vb);
                if c != Ordering::Equal {
                    return c;
                }
            }
        }
    }
}

fn compare_arrays(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let c = compare_values(x, y);
        if c != Ordering::Equal {
            return c;
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doc;

    #[test]
    fn numeric_comparison_across_types() {
        assert_eq!(compare_values(&Value::Int32(1), &Value::Double(1.0)), Ordering::Equal);
        assert_eq!(compare_values(&Value::Int64(2), &Value::Int32(1)), Ordering::Greater);
        assert_eq!(compare_values(&Value::Double(1.5), &Value::Int64(1)), Ordering::Greater);
        assert_eq!(compare_values(&Value::Double(-0.0), &Value::Int32(0)), Ordering::Equal);
    }

    #[test]
    fn nan_ordering() {
        assert_eq!(compare_values(&Value::Double(f64::NAN), &Value::Double(f64::NAN)), Ordering::Equal);
        assert_eq!(compare_values(&Value::Double(f64::NAN), &Value::Double(f64::NEG_INFINITY)), Ordering::Less);
    }

    #[test]
    fn canonical_type_order() {
        let ordered = vec![
            Value::MinKey,
            Value::Null,
            Value::Int32(7),
            Value::String("a".into()),
            Value::Document(doc! {}),
            Value::Array(vec![]),
            Value::Binary(Binary::generic(vec![1])),
            Value::ObjectId(ObjectId::from_bytes([0; 12])),
            Value::Boolean(false),
            Value::DateTime(0),
            Value::Timestamp(Timestamp::new(0, 0)),
            Value::Regex(Regex::new("", "")),
            Value::JavaScript("".into()),
            Value::MaxKey,
        ];
        for pair in ordered.windows(2) {
            assert_eq!(
                compare_values(&pair[0], &pair[1]),
                Ordering::Less,
                "{:?} should sort before {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn documents_compare_field_names_then_values() {
        let a = doc! { "a" => 1 };
        let b = doc! { "b" => 0 };
        assert_eq!(compare_values(&Value::Document(a), &Value::Document(b)), Ordering::Less);
    }

    #[test]
    fn value_conversions() {
        assert_eq!(Value::from(3i32), Value::Int32(3));
        assert_eq!(Value::from("x"), Value::String("x".into()));
        assert_eq!(Value::from(vec![1i32, 2]), Value::Array(vec![Value::Int32(1), Value::Int32(2)]));
        assert_eq!(Value::from(Some(1i32)), Value::Int32(1));
        assert_eq!(Value::from(None::<i32>), Value::Null);
    }
}
