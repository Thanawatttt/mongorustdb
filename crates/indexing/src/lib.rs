//! MongoDB-compatible B-tree indexes.
//!
//! Backed by ordered maps (`BTreeMap`) with MongoDB's BSON comparison order,
//! compound key support, descending keys, multikey (array) key generation,
//! uniqueness, sparse and partial indexes, and TTL metadata.

use bson::{compare_values, doc, Document, Value};
use query_engine::{matcher, paths};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

pub type DocId = u64;

#[derive(Debug, Clone)]
pub enum IndexError {
    DuplicateKey {
        index: String,
        key: Document,
    },
    BadValue(String),
    Unsupported(String),
    TooManyKeys,
}

impl IndexError {
    pub fn code(&self) -> i32 {
        match self {
            IndexError::DuplicateKey { .. } => 11000,
            IndexError::Unsupported(_) => 115,
            IndexError::BadValue(_) | IndexError::TooManyKeys => 2,
        }
    }

    pub fn code_name(&self) -> &'static str {
        match self {
            IndexError::DuplicateKey { .. } => "DuplicateKey",
            IndexError::Unsupported(_) => "CommandNotSupported",
            IndexError::BadValue(_) | IndexError::TooManyKeys => "BadValue",
        }
    }
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexError::DuplicateKey { index, key } => {
                write!(f, "E11000 duplicate key error index: {index} dup key: {key}")
            }
            IndexError::BadValue(msg) => f.write_str(msg),
            IndexError::Unsupported(msg) => f.write_str(msg),
            IndexError::TooManyKeys => f.write_str("index key generation produced too many keys"),
        }
    }
}

impl std::error::Error for IndexError {}

pub type Result<T> = std::result::Result<T, IndexError>;

/// A stored index definition.
#[derive(Debug, Clone)]
pub struct IndexSpec {
    pub name: String,
    pub key: Document,
    pub unique: bool,
    pub sparse: bool,
    pub expire_after_seconds: Option<i64>,
    pub partial_filter_expression: Option<Document>,
    pub collation: Option<Document>,
    pub hidden: bool,
}

static UNSUPPORTED_INDEX_OPTIONS: &[&str] = &[
    "weights",
    "default_language",
    "language_override",
    "wildcardProjection",
    "2dsphereIndexVersion",
    "bits",
    "min",
    "max",
    "bucketSize",
    "storageEngine",
    "columnstoreProjection",
    "prepareUnique",
];

impl IndexSpec {
    pub fn from_create_spec(spec: &Document) -> Result<Self> {
        let key = spec
            .get("key")
            .and_then(|v| v.as_document())
            .ok_or_else(|| IndexError::BadValue("createIndexes requires a 'key' document".into()))?;
        if key.is_empty() {
            return Err(IndexError::BadValue("index key pattern cannot be empty".into()));
        }
        let mut normalized = Document::new();
        for (field, direction) in key.iter() {
            if field.is_empty() || field.as_bytes().contains(&0) {
                return Err(IndexError::BadValue("invalid index field name".into()));
            }
            let dir = match direction {
                Value::Int32(1) | Value::Int64(1) => 1,
                Value::Int32(-1) | Value::Int64(-1) => -1,
                Value::Double(d) if *d == 1.0 => 1,
                Value::Double(d) if *d == -1.0 => -1,
                Value::String(s) => {
                    return Err(IndexError::Unsupported(format!(
                        "index type '{s}' is not supported"
                    )))
                }
                _ => {
                    return Err(IndexError::BadValue(
                        "index key direction must be 1 or -1".into(),
                    ))
                }
            };
            normalized.insert(field, Value::Int32(dir));
        }
        let name = match spec.get("name") {
            Some(v) => v
                .as_str()
                .ok_or_else(|| IndexError::BadValue("index name must be a string".into()))?
                .to_string(),
            None => default_index_name(&normalized),
        };
        if name.is_empty() || name.len() > 127 {
            return Err(IndexError::BadValue(
                "index name must be between 1 and 127 bytes".into(),
            ));
        }
        for option in UNSUPPORTED_INDEX_OPTIONS {
            if spec.contains_key(*option) {
                return Err(IndexError::Unsupported(format!(
                    "index option '{option}' is not supported"
                )));
            }
        }
        if let Some(collation) = spec.get("collation") {
            let collation = collation
                .as_document()
                .ok_or_else(|| IndexError::BadValue("collation must be an object".into()))?;
            let locale = collation.get("locale").and_then(|v| v.as_str());
            if locale != Some("simple") {
                return Err(IndexError::Unsupported(
                    "only the 'simple' collation is supported".into(),
                ));
            }
        }
        let unique = read_bool(spec, "unique")?;
        let sparse = read_bool(spec, "sparse")?;
        let hidden = read_bool(spec, "hidden")?;
        let expire_after_seconds = match spec.get("expireAfterSeconds") {
            None => None,
            Some(value) => {
                let seconds = match value {
                    Value::Int32(v) => *v as i64,
                    Value::Int64(v) => *v,
                    Value::Double(v) if v.fract() == 0.0 => *v as i64,
                    _ => {
                        return Err(IndexError::BadValue(
                            "expireAfterSeconds must be an integer".into(),
                        ))
                    }
                };
                if seconds < 0 {
                    return Err(IndexError::BadValue(
                        "expireAfterSeconds must be non-negative".into(),
                    ));
                }
                Some(seconds)
            }
        };
        if expire_after_seconds.is_some() && normalized.len() != 1 {
            return Err(IndexError::BadValue(
                "TTL indexes must be single-field indexes".into(),
            ));
        }
        let partial_filter_expression = match spec.get("partialFilterExpression") {
            None => None,
            Some(value) => Some(
                value
                    .as_document()
                    .ok_or_else(|| {
                        IndexError::BadValue("partialFilterExpression must be an object".into())
                    })?
                    .clone(),
            ),
        };
        let collation = spec
            .get("collation")
            .and_then(|v| v.as_document())
            .cloned();
        Ok(IndexSpec {
            name,
            key: normalized,
            unique,
            sparse,
            expire_after_seconds,
            partial_filter_expression,
            collation,
            hidden,
        })
    }

    pub fn directions(&self) -> Arc<Vec<i32>> {
        Arc::new(
            self.key
                .values()
                .map(|v| v.as_i64().unwrap_or(1) as i32)
                .collect(),
        )
    }

    /// The `listIndexes` representation.
    pub fn to_document(&self) -> Document {
        let mut out = doc! {
            "v" => 2i32,
            "key" => self.key.clone(),
            "name" => self.name.clone(),
        };
        if self.unique {
            out.insert("unique", true);
        }
        if self.sparse {
            out.insert("sparse", true);
        }
        if self.hidden {
            out.insert("hidden", true);
        }
        if let Some(seconds) = self.expire_after_seconds {
            out.insert("expireAfterSeconds", seconds);
        }
        if let Some(filter) = &self.partial_filter_expression {
            out.insert("partialFilterExpression", filter.clone());
        }
        if let Some(collation) = &self.collation {
            out.insert("collation", collation.clone());
        }
        out
    }

    pub fn fields(&self) -> impl Iterator<Item = &str> {
        self.key.keys()
    }
}

fn read_bool(spec: &Document, field: &str) -> Result<bool> {
    match spec.get(field) {
        None => Ok(false),
        Some(Value::Boolean(b)) => Ok(*b),
        Some(Value::Int32(v)) if *v == 0 || *v == 1 => Ok(*v == 1),
        Some(Value::Int64(v)) if *v == 0 || *v == 1 => Ok(*v == 1),
        Some(_) => Err(IndexError::BadValue(format!("{field} must be a boolean"))),
    }
}

pub fn default_index_name(key: &Document) -> String {
    let mut parts = Vec::with_capacity(key.len());
    for (field, direction) in key.iter() {
        let dir = direction.as_i64().unwrap_or(1);
        parts.push(format!("{field}_{dir}"));
    }
    parts.join("_")
}

/// An ordered compound index key. Directions make descending keys sort naturally
/// inside the same B-tree.
#[derive(Clone)]
pub struct IndexKey {
    pub values: Vec<Value>,
    directions: Arc<Vec<i32>>,
}

impl IndexKey {
    pub fn new(values: Vec<Value>, directions: Arc<Vec<i32>>) -> Self {
        IndexKey { values, directions }
    }

    pub fn prefix(&self) -> &[Value] {
        &self.values
    }

    /// BSON representation for error messages and catalog storage.
    pub fn to_document(&self) -> Document {
        self.directions
            .iter()
            .enumerate()
            .map(|(i, _)| (i.to_string(), self.values[i].clone()))
            .collect()
    }
}

impl fmt::Debug for IndexKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IndexKey({:?})", self.values)
    }
}

impl PartialEq for IndexKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for IndexKey {}

impl PartialOrd for IndexKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for i in 0..self.values.len().min(other.values.len()) {
            let dir = *self.directions.get(i).unwrap_or(&1);
            let mut ord = compare_values(&self.values[i], &other.values[i]);
            if dir < 0 {
                ord = ord.reverse();
            }
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.values.len().cmp(&other.values.len())
    }
}

/// An in-memory B-tree index over documents identified by `DocId`.
pub struct Index {
    pub spec: IndexSpec,
    directions: Arc<Vec<i32>>,
    entries: BTreeMap<IndexKey, BTreeSet<DocId>>,
    multikey: bool,
    pub keys_count: u64,
}

impl Index {
    pub fn new(spec: IndexSpec) -> Self {
        let directions = spec.directions();
        Index {
            spec,
            directions,
            entries: BTreeMap::new(),
            multikey: false,
            keys_count: 0,
        }
    }

    pub fn name(&self) -> &str {
        &self.spec.name
    }

    pub fn is_multikey(&self) -> bool {
        self.multikey
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn doc_count(&self) -> usize {
        self.scan_all().len()
    }

    pub fn expired_field(&self) -> Option<(&str, i64)> {
        let seconds = self.spec.expire_after_seconds?;
        let field = self.spec.key.keys().next()?;
        Some((field, seconds))
    }

    /// Compute every index key for a document. Empty result means the document
    /// is not indexed (sparse/partial index).
    pub fn keys_for_doc(&self, document: &Document) -> Result<Vec<IndexKey>> {
        if let Some(filter) = &self.spec.partial_filter_expression {
            match matcher::matches(document, filter) {
                Ok(true) => {}
                Ok(false) => return Ok(Vec::new()),
                Err(err) => return Err(IndexError::BadValue(format!("{err}"))),
            }
        }
        let mut per_field: Vec<Vec<Value>> = Vec::new();
        for field in self.spec.key.keys() {
            let values = paths::resolve(document, field);
            let mut collected: Vec<Value> = Vec::new();
            if values.is_empty() {
                if self.spec.sparse {
                    return Ok(Vec::new());
                }
                collected.push(Value::Null);
            } else {
                for value in values {
                    match value {
                        Value::Array(items) => {
                            if items.is_empty() {
                                if !self.spec.sparse {
                                    collected.push(Value::Null);
                                }
                            } else {
                                for item in items {
                                    collected.push(item.clone());
                                }
                            }
                        }
                        other => collected.push(other.clone()),
                    }
                }
                if collected.is_empty() {
                    if self.spec.sparse {
                        return Ok(Vec::new());
                    }
                    collected.push(Value::Null);
                }
            }
            // Deduplicate equal keys within a field.
            let mut unique: Vec<Value> = Vec::new();
            for value in collected {
                if !unique
                    .iter()
                    .any(|existing| compare_values(existing, &value) == Ordering::Equal)
                {
                    unique.push(value);
                }
            }
            per_field.push(unique);
        }

        let mut combinations: Vec<Vec<Value>> = vec![Vec::with_capacity(per_field.len())];
        for values in per_field {
            let mut next = Vec::new();
            for combo in &combinations {
                for value in &values {
                    let mut extended = combo.clone();
                    extended.push(value.clone());
                    next.push(extended);
                    if next.len() > 100_000 {
                        return Err(IndexError::TooManyKeys);
                    }
                }
            }
            combinations = next;
        }
        let mut keys: Vec<IndexKey> = Vec::new();
        for values in combinations {
            let key = IndexKey::new(values, self.directions.clone());
            if !keys.iter().any(|existing| existing == &key) {
                if key.values.iter().any(|v| matches!(v, Value::Array(_))) {
                    // Arrays as leaf key values still make the index multikey.
                }
                keys.push(key);
            }
        }
        Ok(keys)
    }

    fn key_document(&self, key: &IndexKey) -> Document {
        self.spec
            .key
            .keys()
            .zip(key.values.iter())
            .map(|(field, value)| (field.to_string(), value.clone()))
            .collect()
    }

    fn document_is_multikey(&self, document: &Document) -> bool {
        for field in self.spec.key.keys() {
            for value in paths::resolve(document, field) {
                if value.as_array().is_some() {
                    return true;
                }
            }
        }
        false
    }

    /// Insert a document. Returns whether any keys were written.
    pub fn insert_doc(&mut self, id: DocId, document: &Document) -> Result<bool> {
        let keys = self.keys_for_doc(document)?;
        if keys.is_empty() {
            return Ok(false);
        }
        if keys.len() > 1 || self.document_is_multikey(document) {
            self.multikey = true;
        }
        if self.spec.unique {
            for key in &keys {
                if let Some(existing) = self.entries.get(key) {
                    if existing.iter().any(|other| *other != id) {
                        return Err(IndexError::DuplicateKey {
                            index: self.spec.name.clone(),
                            key: self.key_document(key),
                        });
                    }
                }
            }
        }
        for key in keys {
            let ids = self.entries.entry(key).or_default();
            let was_empty = ids.is_empty();
            ids.insert(id);
            if was_empty {
                self.keys_count += 1;
            }
        }
        Ok(true)
    }

    /// Remove a document using the document's current key values.
    pub fn remove_doc(&mut self, id: DocId, document: &Document) {
        let keys = match self.keys_for_doc(document) {
            Ok(keys) => keys,
            Err(_) => Vec::new(),
        };
        for key in keys {
            if let Some(ids) = self.entries.get_mut(&key) {
                ids.remove(&id);
                if ids.is_empty() {
                    self.entries.remove(&key);
                    self.keys_count = self.keys_count.saturating_sub(1);
                }
            }
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.keys_count = 0;
        self.multikey = false;
    }

    /// True when a unique conflict exists for `key` ignoring documents in
    /// `ignore` (used for atomic multi-document batches).
    pub fn unique_conflict(&self, key: &IndexKey, ignore: &BTreeSet<DocId>) -> bool {
        self.entries
            .get(key)
            .map(|ids| ids.iter().any(|id| !ignore.contains(id)))
            .unwrap_or(false)
    }

    /// Insert pre-computed keys. Unique validation must have been performed.
    pub fn insert_keys(&mut self, id: DocId, keys: Vec<IndexKey>) {
        if keys.len() > 1 {
            self.multikey = true;
        }
        for key in keys {
            let ids = self.entries.entry(key).or_default();
            let was_empty = ids.is_empty();
            ids.insert(id);
            if was_empty {
                self.keys_count += 1;
            }
        }
    }

    /// Remove pre-computed keys.
    pub fn remove_keys(&mut self, id: DocId, keys: &[IndexKey]) {
        for key in keys {
            if let Some(ids) = self.entries.get_mut(key) {
                ids.remove(&id);
                if ids.is_empty() {
                    self.entries.remove(key);
                    self.keys_count = self.keys_count.saturating_sub(1);
                }
            }
        }
    }

    /// Replace a document's index entries. Returns `false` if the document is
    /// not indexed by this (sparse/partial) index.
    pub fn replace_doc(&mut self, id: DocId, old: &Document, new: &Document) -> Result<bool> {
        let new_keys = self.keys_for_doc(new)?;
        if self.spec.unique {
            for key in &new_keys {
                if let Some(existing) = self.entries.get(key) {
                    if existing.iter().any(|other| *other != id) {
                        return Err(IndexError::DuplicateKey {
                            index: self.spec.name.clone(),
                            key: self.key_document(key),
                        });
                    }
                }
            }
        }
        self.remove_doc(id, old);
        if new_keys.is_empty() {
            return Ok(false);
        }
        if new_keys.len() > 1 || self.document_is_multikey(new) {
            self.multikey = true;
        }
        for key in new_keys {
            let ids = self.entries.entry(key).or_default();
            let was_empty = ids.is_empty();
            ids.insert(id);
            if was_empty {
                self.keys_count += 1;
            }
        }
        Ok(true)
    }

    /// All document ids in index order (deduplicated for multikey indexes).
    pub fn scan_all(&self) -> Vec<DocId> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for ids in self.entries.values() {
            for id in ids {
                if seen.insert(*id) {
                    out.push(*id);
                }
            }
        }
        out
    }

    /// Document ids whose leading key fields equal `values`.
    pub fn equality_ids(&self, values: &[Value]) -> Vec<DocId> {
        if values.is_empty() || values.len() > self.directions.len() {
            return Vec::new();
        }
        let (low, high) = self.prefix_bounds(values);
        self.collect_range(&low, &high)
    }

    /// Document ids in the range of a key field, given equality on preceding
    /// fields. Bounds are inclusive; callers re-check filters, so a superset is
    /// always safe.
    pub fn range_ids(
        &self,
        equality_prefix: &[Value],
        field_index: usize,
        low: Option<&Value>,
        high: Option<&Value>,
    ) -> Vec<DocId> {
        if field_index != equality_prefix.len() || field_index >= self.directions.len() {
            return Vec::new();
        }
        // For descending key fields the natural key order is reversed, so the
        // logical low bound becomes the key's upper bound.
        let dir = self.directions[field_index];
        let (low_bound, high_bound) = if dir < 0 { (high, low) } else { (low, high) };
        let low_key = self.bound_key(equality_prefix, field_index, low_bound, BoundSide::Low);
        let high_key = self.bound_key(equality_prefix, field_index, high_bound, BoundSide::High);
        self.collect_range(&low_key, &high_key)
    }

    fn bound_key(
        &self,
        prefix: &[Value],
        field_index: usize,
        bound: Option<&Value>,
        side: BoundSide,
    ) -> IndexKey {
        let mut values = prefix.to_vec();
        match bound {
            Some(value) => values.push(value.clone()),
            None => {
                let dir = self.directions.get(field_index).copied().unwrap_or(1);
                let extreme = match (side, dir) {
                    (BoundSide::Low, d) if d > 0 => Value::MinKey,
                    (BoundSide::Low, _) => Value::MaxKey,
                    (BoundSide::High, d) if d > 0 => Value::MaxKey,
                    (BoundSide::High, _) => Value::MinKey,
                };
                values.push(extreme);
            }
        }
        for i in (field_index + 1)..self.directions.len() {
            let dir = self.directions[i];
            let extreme = match (side, dir) {
                (BoundSide::Low, d) if d > 0 => Value::MinKey,
                (BoundSide::Low, _) => Value::MaxKey,
                (BoundSide::High, d) if d > 0 => Value::MaxKey,
                (BoundSide::High, _) => Value::MinKey,
            };
            values.push(extreme);
        }
        IndexKey::new(values, self.directions.clone())
    }

    fn prefix_bounds(&self, prefix: &[Value]) -> (IndexKey, IndexKey) {
        let mut low = prefix.to_vec();
        let mut high = prefix.to_vec();
        for i in prefix.len()..self.directions.len() {
            let dir = self.directions[i];
            if dir > 0 {
                low.push(Value::MinKey);
                high.push(Value::MaxKey);
            } else {
                low.push(Value::MaxKey);
                high.push(Value::MinKey);
            }
        }
        (
            IndexKey::new(low, self.directions.clone()),
            IndexKey::new(high, self.directions.clone()),
        )
    }

    fn collect_range(&self, low: &IndexKey, high: &IndexKey) -> Vec<DocId> {
        let mut seen = BTreeSet::new();
        if low > high {
            return Vec::new();
        }
        for (_, ids) in self.entries.range(low.clone()..=high.clone()) {
            for id in ids {
                seen.insert(*id);
            }
        }
        seen.into_iter().collect()
    }

    /// TTL-expired document ids for a given wall-clock time in milliseconds.
    pub fn expired_ids(&self, now_ms: i64) -> Vec<DocId> {
        let Some((field, seconds)) = self.expired_field() else {
            return Vec::new();
        };
        let cutoff = now_ms.saturating_sub(seconds.saturating_mul(1000));
        let mut expired = Vec::new();
        for (key, ids) in &self.entries {
            let value = match key.values.first() {
                Some(v) => v,
                None => continue,
            };
            let timestamp = match value {
                Value::DateTime(ms) => *ms,
                _ => continue,
            };
            if timestamp < cutoff {
                expired.extend(ids.iter().copied());
            }
        }
        // Silence unused field warning; `field` documents the index shape.
        let _ = field;
        expired
    }
}

#[derive(Clone, Copy)]
enum BoundSide {
    Low,
    High,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    fn index(key: bson::Document) -> Index {
        Index::new(
            IndexSpec::from_create_spec(&doc! { "key" => key, "name" => "test_idx" }).unwrap(),
        )
    }

    #[test]
    fn parses_spec_and_default_name() {
        let spec = IndexSpec::from_create_spec(
            &doc! { "key" => doc! { "a" => 1i32, "b" => -1i32 }, "unique" => true },
        )
        .unwrap();
        assert_eq!(spec.name, "a_1_b_-1");
        assert!(spec.unique);
        assert_eq!(
            IndexSpec::from_create_spec(&doc! { "key" => doc! { "a" => 1i32 }, "name" => "x", "sparse" => true })
                .unwrap()
                .sparse,
            true
        );
    }

    #[test]
    fn rejects_invalid_specs() {
        assert!(IndexSpec::from_create_spec(&doc! { "key" => doc! { "a" => 2i32 } }).is_err());
        assert!(IndexSpec::from_create_spec(&doc! { "key" => doc! { "a" => "text" } }).is_err());
        assert!(IndexSpec::from_create_spec(&doc! { "name" => "x" }).is_err());
        assert!(IndexSpec::from_create_spec(
            &doc! { "key" => doc! { "a" => 1i32, "b" => 1i32 }, "expireAfterSeconds" => 10i32 }
        )
        .is_err());
    }

    #[test]
    fn equality_lookup_and_multikey() {
        let mut idx = index(doc! { "a" => 1i32 });
        idx.insert_doc(1, &doc! { "a" => 5i32 }).unwrap();
        idx.insert_doc(2, &doc! { "a" => 7i32 }).unwrap();
        idx.insert_doc(3, &doc! { "a" => bson!([5i32, 9i32]) }).unwrap();
        assert_eq!(idx.equality_ids(&[Value::Int32(5)]), vec![1, 3]);
        assert!(idx.is_multikey());
        assert_eq!(idx.scan_all(), vec![1, 3, 2]);
        idx.remove_doc(3, &doc! { "a" => bson!([5i32, 9i32]) });
        assert_eq!(idx.equality_ids(&[Value::Int32(5)]), vec![1]);
    }

    #[test]
    fn unique_index_enforced() {
        let mut idx = Index::new(
            IndexSpec::from_create_spec(
                &doc! { "key" => doc! { "a" => 1i32 }, "name" => "u", "unique" => true },
            )
            .unwrap(),
        );
        idx.insert_doc(1, &doc! { "a" => 5i32 }).unwrap();
        let err = idx.insert_doc(2, &doc! { "a" => 5i32 }).unwrap_err();
        assert_eq!(err.code(), 11000);
        // Same document can be replaced without violating uniqueness.
        idx.replace_doc(1, &doc! { "a" => 5i32 }, &doc! { "a" => 6i32 })
            .unwrap();
        idx.insert_doc(2, &doc! { "a" => 5i32 }).unwrap();
    }

    #[test]
    fn sparse_and_partial_indexes() {
        let mut sparse = Index::new(
            IndexSpec::from_create_spec(
                &doc! { "key" => doc! { "a" => 1i32 }, "name" => "s", "sparse" => true },
            )
            .unwrap(),
        );
        sparse.insert_doc(1, &doc! { "b" => 1i32 }).unwrap();
        assert!(sparse.scan_all().is_empty());
        sparse.insert_doc(2, &doc! { "a" => Value::Null }).unwrap();
        assert_eq!(sparse.scan_all(), vec![2]);

        let mut partial = Index::new(
            IndexSpec::from_create_spec(
                &doc! {
                    "key" => doc! { "a" => 1i32 },
                    "name" => "p",
                    "partialFilterExpression" => doc! { "a" => bson!({ "$gt" => 5i32 }) }
                },
            )
            .unwrap(),
        );
        partial.insert_doc(1, &doc! { "a" => 3i32 }).unwrap();
        partial.insert_doc(2, &doc! { "a" => 9i32 }).unwrap();
        assert_eq!(partial.scan_all(), vec![2]);
    }

    #[test]
    fn range_scans_compound_and_descending() {
        let mut idx = index(doc! { "a" => 1i32, "b" => -1i32 });
        idx.insert_doc(1, &doc! { "a" => 1i32, "b" => 1i32 }).unwrap();
        idx.insert_doc(2, &doc! { "a" => 1i32, "b" => 5i32 }).unwrap();
        idx.insert_doc(3, &doc! { "a" => 2i32, "b" => 5i32 }).unwrap();
        assert_eq!(
            idx.equality_ids(&[Value::Int32(1)]),
            vec![1, 2]
        );
        let ids = idx.range_ids(&[Value::Int32(1)], 1, Some(&Value::Int32(1)), Some(&Value::Int32(5)));
        assert_eq!(ids, vec![1, 2]);

        let mut desc = index(doc! { "x" => -1i32 });
        for (id, x) in [(1, 1), (2, 2), (3, 3)] {
            desc.insert_doc(id, &doc! { "x" => x }).unwrap();
        }
        assert_eq!(desc.scan_all(), vec![3, 2, 1]);
        assert_eq!(desc.equality_ids(&[Value::Int32(2)]), vec![2]);
    }

    #[test]
    fn ttl_detection() {
        let mut idx = Index::new(
            IndexSpec::from_create_spec(
                &doc! { "key" => doc! { "at" => 1i32 }, "name" => "ttl", "expireAfterSeconds" => 10i32 },
            )
            .unwrap(),
        );
        idx.insert_doc(1, &doc! { "at" => Value::DateTime(1_000) }).unwrap();
        idx.insert_doc(2, &doc! { "at" => Value::DateTime(100_000) }).unwrap();
        assert_eq!(idx.expired_ids(50_000), vec![1]);
    }
}
