//! Oplog entry format matching MongoDB's `local.oplog.rs` documents.

use bson::{doc, Document, Timestamp, Value};

pub const OPLOG_DB: &str = "local";
pub const OPLOG_COLLECTION: &str = "oplog.rs";
pub const OPLOG_NAMESPACE: &str = "local.oplog.rs";

/// Database and collection pair.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Namespace {
    pub db: String,
    pub collection: String,
}

impl Namespace {
    pub fn new(db: impl Into<String>, collection: impl Into<String>) -> Self {
        Self {
            db: db.into(),
            collection: collection.into(),
        }
    }

    /// Split at the first dot, so collection names may contain dots.
    pub fn parse(value: &str) -> Option<Self> {
        let (db, collection) = value.split_once('.')?;
        if db.is_empty() || collection.is_empty() {
            return None;
        }
        Some(Self::new(db, collection))
    }

    pub fn to_string(&self) -> String {
        format!("{}.{}", self.db, self.collection)
    }

    pub fn to_document(&self) -> Document {
        doc! { "db" => self.db.clone(), "coll" => self.collection.clone() }
    }
}

/// A parsed oplog operation.
#[derive(Clone, Debug, PartialEq)]
pub enum Operation {
    Insert { ns: Namespace, document: Document },
    Update {
        ns: Namespace,
        document_key: Document,
        updated_fields: Document,
        removed_fields: Vec<String>,
        full_document: Option<Document>,
    },
    Replace {
        ns: Namespace,
        document_key: Document,
        document: Document,
    },
    Delete { ns: Namespace, document_key: Document },
}

impl Operation {
    pub fn namespace(&self) -> &Namespace {
        match self {
            Operation::Insert { ns, .. }
            | Operation::Update { ns, .. }
            | Operation::Replace { ns, .. }
            | Operation::Delete { ns, .. } => ns,
        }
    }
}

/// One oplog record.
#[derive(Clone, Debug, PartialEq)]
pub struct OplogEntry {
    pub ts: Timestamp,
    pub wall_time_ms: i64,
    pub operation: Operation,
}

impl OplogEntry {
    pub fn new(ts: Timestamp, wall_time_ms: i64, operation: Operation) -> Self {
        Self {
            ts,
            wall_time_ms,
            operation,
        }
    }

    /// Render the `local.oplog.rs` document.
    pub fn to_document(&self) -> Document {
        let ns = self.operation.namespace().to_string();
        let (op, o, o2) = match &self.operation {
            Operation::Insert { document, .. } => ("i", document.clone(), None),
            Operation::Update {
                document_key,
                updated_fields,
                removed_fields,
                ..
            } => {
                let mut diff = Document::new();
                if !updated_fields.is_empty() {
                    diff.insert("u", updated_fields.clone());
                }
                if !removed_fields.is_empty() {
                    let fields: Vec<Value> = removed_fields
                        .iter()
                        .map(|field| Value::String(field.clone()))
                        .collect();
                    diff.insert("d", fields);
                }
                let update = doc! { "$v" => 2i32, "diff" => Value::Document(diff) };
                ("u", update, Some(document_key.clone()))
            }
            Operation::Replace {
                document_key,
                document,
                ..
            } => ("u", document.clone(), Some(document_key.clone())),
            Operation::Delete { document_key, .. } => ("d", document_key.clone(), None),
        };
        let mut document = doc! {
            "ts" => Value::Timestamp(self.ts),
            "t" => Value::Int64(self.wall_time_ms),
            "op" => op,
            "ns" => ns,
            "o" => Value::Document(o),
        };
        if let Some(o2) = o2 {
            document.insert("o2", Value::Document(o2));
        }
        document
    }

    pub fn from_document(document: &Document) -> Option<Self> {
        let ts = match document.get("ts") {
            Some(Value::Timestamp(ts)) => *ts,
            _ => return None,
        };
        let wall_time_ms = match document.get("t") {
            Some(Value::Int64(value)) => *value,
            Some(Value::Int32(value)) => i64::from(*value),
            Some(Value::Double(value)) => *value as i64,
            _ => 0,
        };
        let ns = Namespace::parse(string_value(document.get("ns")?)?)?;
        let op = string_value(document.get("op")?)?;
        let o = match document.get("o") {
            Some(Value::Document(document)) => document.clone(),
            _ => Document::new(),
        };
        let o2 = match document.get("o2") {
            Some(Value::Document(document)) => Some(document.clone()),
            _ => None,
        };
        let operation = match op {
            "i" => Operation::Insert { ns, document: o },
            "d" => Operation::Delete {
                document_key: o2.unwrap_or(o),
                ns,
            },
            "u" => {
                let document_key = o2.unwrap_or_else(|| match o.get("_id") {
                    Some(id) => doc! { "_id" => id.clone() },
                    None => Document::new(),
                });
                if o.contains_key("$v") || o.contains_key("diff") {
                    let diff = match o.get("diff") {
                        Some(Value::Document(diff)) => diff.clone(),
                        _ => Document::new(),
                    };
                    let updated_fields = match diff.get("u") {
                        Some(Value::Document(fields)) => fields.clone(),
                        _ => Document::new(),
                    };
                    let removed_fields = match diff.get("d") {
                        Some(Value::Array(fields)) => fields
                            .iter()
                            .filter_map(|field| match field {
                                Value::String(field) => Some(field.clone()),
                                _ => None,
                            })
                            .collect(),
                        _ => Vec::new(),
                    };
                    Operation::Update {
                        ns,
                        document_key,
                        updated_fields,
                        removed_fields,
                        full_document: None,
                    }
                } else {
                    Operation::Replace {
                        ns,
                        document_key,
                        document: o,
                    }
                }
            }
            _ => return None,
        };
        Some(Self {
            ts,
            wall_time_ms,
            operation,
        })
    }
}

fn string_value(value: &Value) -> Option<&str> {
    match value {
        Value::String(value) => Some(value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(time: u32, increment: u32) -> Timestamp {
        Timestamp::new(time, increment)
    }

    #[test]
    fn insert_roundtrips_through_the_oplog_document() {
        let entry = OplogEntry::new(
            ts(100, 1),
            1_700_000_000_000,
            Operation::Insert {
                ns: Namespace::new("app", "users"),
                document: doc! { "_id" => 1i32, "name" => "ada" },
            },
        );
        let document = entry.to_document();
        assert_eq!(document.get("op"), Some(&Value::String("i".into())));
        assert_eq!(document.get("ns"), Some(&Value::String("app.users".into())));
        assert!(!document.contains_key("o2"));
        assert_eq!(OplogEntry::from_document(&document), Some(entry));
    }

    #[test]
    fn update_diff_and_delete_shapes_parse() {
        let update = OplogEntry::new(
            ts(101, 1),
            1,
            Operation::Update {
                ns: Namespace::new("app", "users"),
                document_key: doc! { "_id" => 7i32 },
                updated_fields: doc! { "name" => "grace" },
                removed_fields: vec!["old".into()],
                full_document: None,
            },
        );
        let parsed = OplogEntry::from_document(&update.to_document()).unwrap();
        let Operation::Update {
            updated_fields,
            removed_fields,
            document_key,
            ..
        } = parsed.operation
        else {
            panic!("expected update");
        };
        assert_eq!(
            updated_fields.get("name"),
            Some(&Value::String("grace".into()))
        );
        assert_eq!(removed_fields, ["old"]);
        assert_eq!(document_key.get("_id"), Some(&Value::Int32(7)));

        let delete = OplogEntry::new(
            ts(102, 1),
            2,
            Operation::Delete {
                ns: Namespace::new("app", "users"),
                document_key: doc! { "_id" => 7i32 },
            },
        );
        assert_eq!(OplogEntry::from_document(&delete.to_document()), Some(delete));
    }

    #[test]
    fn replace_is_distinguished_from_update_diff() {
        let replace = OplogEntry::new(
            ts(103, 1),
            3,
            Operation::Replace {
                ns: Namespace::new("app", "users"),
                document_key: doc! { "_id" => 7i32 },
                document: doc! { "_id" => 7i32, "name" => "new" },
            },
        );
        let parsed = OplogEntry::from_document(&replace.to_document()).unwrap();
        assert!(matches!(parsed.operation, Operation::Replace { .. }));
    }

    #[test]
    fn namespace_parsing_splits_only_the_first_dot() {
        assert_eq!(
            Namespace::parse("app.users.archive"),
            Some(Namespace::new("app", "users.archive"))
        );
        assert_eq!(Namespace::parse("nodots"), None);
        assert_eq!(Namespace::parse(".x"), None);
    }
}
