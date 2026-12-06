//! Change events, resume tokens and the cursor used by `$changeStream`.

use crate::oplog::{Namespace, OplogEntry, Operation};
use bson::{doc, Binary, Document, Timestamp, Value};
use std::collections::VecDeque;

/// Opaque resume token. Single-node deployments only need an oplog timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResumeToken {
    pub time: u32,
    pub increment: u32,
}

impl ResumeToken {
    pub fn from_timestamp(timestamp: Timestamp) -> Self {
        Self {
            time: timestamp.time,
            increment: timestamp.increment,
        }
    }

    pub fn timestamp(self) -> Timestamp {
        Timestamp::new(self.time, self.increment)
    }

    /// Binary token placed in `_id._data`. Drivers treat it as opaque.
    pub fn to_value(self) -> Value {
        let bytes = self.timestamp().to_u64().to_be_bytes().to_vec();
        Value::Binary(Binary::new(0, bytes))
    }

    pub fn to_document(self) -> Document {
        doc! { "_data" => self.to_value() }
    }

    /// Accept the token shapes drivers echo back: `{_data: BinData}`,
    /// `{_data: hex-or-base64 string}`, or a bare timestamp.
    pub fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Binary(binary) if binary.bytes.len() == 8 => {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&binary.bytes);
                Some(Self::from_timestamp(Timestamp::from_u64(u64::from_be_bytes(
                    bytes,
                ))))
            }
            Value::Timestamp(timestamp) => Some(Self::from_timestamp(*timestamp)),
            Value::Document(document) => document
                .get("_data")
                .and_then(Self::from_value),
            Value::String(text) if text.len() == 16 => {
                let packed = u64::from_str_radix(text, 16).ok()?;
                Some(Self::from_timestamp(Timestamp::from_u64(packed)))
            }
            _ => None,
        }
    }
}

/// How much of the changed document to include.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FullDocumentOption {
    /// Omit `fullDocument` on updates (MongoDB's default).
    Default,
    /// Look up the current document for updates.
    UpdateLookup,
    /// Include it when the oplog entry carries it.
    WhenAvailable,
    /// Require it for updates.
    Required,
}

/// Options accepted by a change-stream cursor.
#[derive(Clone, Debug)]
pub struct ChangeStreamOptions {
    pub resume_after: Option<ResumeToken>,
    pub full_document: FullDocumentOption,
    pub operation_types: Option<Vec<String>>,
    /// Restrict to one database when set.
    pub db: Option<String>,
    /// Restrict to one collection when set.
    pub collection: Option<String>,
}

impl Default for ChangeStreamOptions {
    fn default() -> Self {
        Self {
            resume_after: None,
            full_document: FullDocumentOption::Default,
            operation_types: None,
            db: None,
            collection: None,
        }
    }
}

impl ChangeStreamOptions {
    pub fn matches(&self, namespace: &Namespace) -> bool {
        if let Some(db) = &self.db {
            if &namespace.db != db {
                return false;
            }
        }
        if let Some(collection) = &self.collection {
            if &namespace.collection != collection {
                return false;
            }
        }
        true
    }
}

/// A rendered change event.
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeEvent {
    pub token: ResumeToken,
    pub cluster_time: Timestamp,
    pub wall_time_ms: i64,
    pub operation_type: &'static str,
    pub namespace: Namespace,
    pub document_key: Document,
    pub full_document: Option<Document>,
    pub updated_fields: Option<Document>,
    pub removed_fields: Option<Vec<String>>,
}

impl ChangeEvent {
    pub fn to_document(&self) -> Document {
        let mut document = doc! {
            "_id" => self.token.to_document(),
            "operationType" => self.operation_type,
            "clusterTime" => Value::Timestamp(self.cluster_time),
            "wallTime" => Value::DateTime(self.wall_time_ms),
            "ns" => self.namespace.to_document(),
            "documentKey" => self.document_key.clone(),
        };
        if let Some(full_document) = &self.full_document {
            document.insert("fullDocument", full_document.clone());
        }
        if let Some(updated_fields) = &self.updated_fields {
            let removed: Vec<Value> = self
                .removed_fields
                .clone()
                .unwrap_or_default()
                .into_iter()
                .map(Value::String)
                .collect();
            document.insert(
                "updateDescription",
                doc! {
                    "updatedFields" => updated_fields.clone(),
                    "removedFields" => removed,
                    "truncatedArrays" => Value::Array(Vec::new()),
                },
            );
        }
        document
    }
}

/// Build a change event from an oplog entry. `lookup` is consulted for
/// updates when `UpdateLookup` is selected.
pub fn event_from_entry(
    entry: &OplogEntry,
    options: &ChangeStreamOptions,
    lookup: Option<&mut dyn FnMut(&Namespace, &Document) -> Option<Document>>,
) -> Option<ChangeEvent> {
    let token = ResumeToken::from_timestamp(entry.ts);
    let (operation_type, document_key, mut full_document, updated_fields, removed_fields) =
        match &entry.operation {
            Operation::Insert { document, .. } => (
                "insert",
                key_of(document),
                Some(document.clone()),
                None,
                None,
            ),
            Operation::Replace {
                document_key,
                document,
                ..
            } => (
                "replace",
                document_key.clone(),
                Some(document.clone()),
                None,
                None,
            ),
            Operation::Update {
                document_key,
                updated_fields,
                removed_fields,
                ..
            } => (
                "update",
                document_key.clone(),
                None,
                Some(updated_fields.clone()),
                Some(removed_fields.clone()),
            ),
            Operation::Delete { document_key, .. } => {
                ("delete", document_key.clone(), None, None, None)
            }
        };
    if operation_type == "update" {
        match options.full_document {
            FullDocumentOption::UpdateLookup => {
                if let Some(lookup) = lookup {
                    full_document = lookup(&entry.operation.namespace().clone(), &document_key);
                }
            }
            FullDocumentOption::Required if full_document.is_none() => return None,
            _ => {}
        }
    }
    Some(ChangeEvent {
        token,
        cluster_time: entry.ts,
        wall_time_ms: entry.wall_time_ms,
        operation_type,
        namespace: entry.operation.namespace().clone(),
        document_key,
        full_document,
        updated_fields,
        removed_fields,
    })
}

fn key_of(document: &Document) -> Document {
    match document.get("_id") {
        Some(id) => doc! { "_id" => id.clone() },
        None => Document::new(),
    }
}

/// Buffered change-stream cursor. The server feeds it new oplog entries; the
/// cursor filters, renders and batches them.
#[derive(Debug)]
pub struct ChangeStreamCursor {
    options: ChangeStreamOptions,
    pending: VecDeque<Document>,
    last_token: Option<ResumeToken>,
}

impl ChangeStreamCursor {
    pub fn new(options: ChangeStreamOptions) -> Self {
        let last_token = options.resume_after;
        Self {
            options,
            pending: VecDeque::new(),
            last_token,
        }
    }

    pub fn options(&self) -> &ChangeStreamOptions {
        &self.options
    }

    /// Ingest newly read oplog entries in timestamp order. Entries at or before
    /// `resume_after` are skipped. `last_token` advances even for filtered-out
    /// namespaces so `postBatchResumeToken` reflects scan progress.
    pub fn push_entries(
        &mut self,
        entries: &[OplogEntry],
        mut lookup: Option<&mut dyn FnMut(&Namespace, &Document) -> Option<Document>>,
    ) {
        let starting = self.options.resume_after;
        for entry in entries {
            if let Some(after) = starting {
                if entry.ts.to_u64() <= after.timestamp().to_u64() {
                    continue;
                }
            }
            self.last_token = Some(ResumeToken::from_timestamp(entry.ts));
            if !self.options.matches(entry.operation.namespace()) {
                continue;
            }
            let lookup_ref: Option<&mut dyn FnMut(&Namespace, &Document) -> Option<Document>> =
                match lookup {
                    Some(ref mut function) => Some(&mut **function),
                    None => None,
                };
            let Some(event) = event_from_entry(entry, &self.options, lookup_ref) else {
                continue;
            };
            if let Some(types) = &self.options.operation_types {
                if !types.iter().any(|kind| kind == event.operation_type) {
                    continue;
                }
            }
            self.pending.push_back(event.to_document());
        }
        self.options.resume_after = self.last_token;
    }

    pub fn next_batch(&mut self, max: usize) -> Vec<Document> {
        let take = max.min(self.pending.len());
        self.pending.drain(..take).collect()
    }

    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn resume_token(&self) -> Option<ResumeToken> {
        self.last_token
    }

    pub fn post_batch_resume_token(&self) -> Option<Document> {
        self.last_token.map(ResumeToken::to_document)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(ts: u32, op: Operation) -> OplogEntry {
        OplogEntry::new(Timestamp::new(ts, 1), 1_700_000_000_000 + ts as i64, op)
    }

    fn insert(db: &str, coll: &str, id: i32) -> OplogEntry {
        entry(
            1,
            Operation::Insert {
                ns: Namespace::new(db, coll),
                document: doc! { "_id" => id, "v" => id },
            },
        )
    }

    #[test]
    fn resume_token_binary_roundtrip() {
        let token = ResumeToken {
            time: 1_700_000,
            increment: 9,
        };
        assert_eq!(ResumeToken::from_value(&token.to_value()), Some(token));
        assert_eq!(
            ResumeToken::from_value(&Value::Document(token.to_document())),
            Some(token)
        );
        assert_eq!(
            ResumeToken::from_value(&Value::String(format!("{:016x}", token.timestamp().to_u64()))),
            Some(token)
        );
    }

    #[test]
    fn insert_event_has_expected_shape() {
        let options = ChangeStreamOptions::default();
        let event = event_from_entry(&insert("app", "users", 5), &options, None).unwrap();
        let document = event.to_document();
        assert_eq!(
            document.get("operationType"),
            Some(&Value::String("insert".into()))
        );
        assert_eq!(document.get("fullDocument"), Some(&Value::Document(doc! { "_id" => 5i32, "v" => 5i32 })));
        let Value::Document(id) = document.get("_id").unwrap() else {
            panic!("_id must be a document");
        };
        assert!(id.contains_key("_data"));
        let Value::Document(ns) = document.get("ns").unwrap() else {
            panic!("ns must be a document");
        };
        assert_eq!(ns.get("coll"), Some(&Value::String("users".into())));
    }

    #[test]
    fn cursor_filters_namespaces_and_honours_batching() {
        let mut cursor = ChangeStreamCursor::new(ChangeStreamOptions {
            db: Some("app".into()),
            collection: Some("users".into()),
            ..ChangeStreamOptions::default()
        });
        let entries = vec![
            insert("app", "users", 1),
            insert("app", "other", 2),
            insert("app", "users", 3),
        ];
        cursor.push_entries(&entries, None);
        assert_eq!(cursor.pending(), 2);
        let first = cursor.next_batch(1);
        assert_eq!(first.len(), 1);
        let second = cursor.next_batch(10);
        assert_eq!(second.len(), 1);
        assert!(cursor.is_empty());
        assert!(cursor.post_batch_resume_token().is_some());
    }

    #[test]
    fn resume_after_skips_already_seen_entries() {
        let first = insert("app", "users", 1);
        let second = entry(
            2,
            Operation::Insert {
                ns: Namespace::new("app", "users"),
                document: doc! { "_id" => 2i32, "v" => 2i32 },
            },
        );
        let token = ResumeToken::from_timestamp(first.ts);
        let mut cursor = ChangeStreamCursor::new(ChangeStreamOptions {
            resume_after: Some(token),
            ..ChangeStreamOptions::default()
        });
        cursor.push_entries(&[first, second], None);
        let batch = cursor.next_batch(10);
        assert_eq!(batch.len(), 1);
        let Value::Document(full) = batch[0].get("fullDocument").unwrap() else {
            panic!("fullDocument must be a document");
        };
        assert_eq!(full.get("_id"), Some(&Value::Int32(2)));
    }

    #[test]
    fn update_lookup_fills_full_document() {
        let update = entry(
            5,
            Operation::Update {
                ns: Namespace::new("app", "users"),
                document_key: doc! { "_id" => 9i32 },
                updated_fields: doc! { "name" => "new" },
                removed_fields: vec!["old".into()],
                full_document: None,
            },
        );
        let mut cursor = ChangeStreamCursor::new(ChangeStreamOptions {
            full_document: FullDocumentOption::UpdateLookup,
            ..ChangeStreamOptions::default()
        });
        let mut lookup = |_ns: &Namespace, _key: &Document| {
            Some(doc! { "_id" => 9i32, "name" => "new" })
        };
        cursor.push_entries(&[update], Some(&mut lookup));
        let batch = cursor.next_batch(10);
        let event = &batch[0];
        assert_eq!(
            event.get("operationType"),
            Some(&Value::String("update".into()))
        );
        assert_eq!(
            event.get("fullDocument"),
            Some(&Value::Document(doc! { "_id" => 9i32, "name" => "new" }))
        );
        let Value::Document(description) = event.get("updateDescription").unwrap() else {
            panic!("updateDescription must be a document");
        };
        assert_eq!(
            description.get("updatedFields"),
            Some(&Value::Document(doc! { "name" => "new" }))
        );
    }

    #[test]
    fn operation_type_filter_applies() {
        let delete = entry(
            7,
            Operation::Delete {
                ns: Namespace::new("app", "users"),
                document_key: doc! { "_id" => 3i32 },
            },
        );
        let mut cursor = ChangeStreamCursor::new(ChangeStreamOptions {
            operation_types: Some(vec!["insert".into()]),
            ..ChangeStreamOptions::default()
        });
        cursor.push_entries(&[insert("app", "users", 1), delete], None);
        assert_eq!(cursor.next_batch(10).len(), 1);
    }
}
