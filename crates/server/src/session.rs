use auth::Role;
use bson::{Document, Value};
use std::collections::{BTreeMap, BTreeSet};
use indexing::DocId;

/// The authenticated principal on a connection.
#[derive(Clone, Debug, PartialEq)]
pub struct AuthIdentity {
    pub user: String,
    pub db: String,
    pub roles: Vec<Role>,
}

/// Per-connection state: authentication, logical session and transaction.
#[derive(Clone, Debug, Default)]
pub struct SessionState {
    pub connection_id: i32,
    pub authenticated: Option<AuthIdentity>,
    pub lsid: Option<Document>,
    pub txn_number: Option<i64>,
    pub transaction: Option<Transaction>,
}

impl SessionState {
    pub fn new(connection_id: i32) -> Self {
        Self {
            connection_id,
            ..Self::default()
        }
    }
}

/// Transaction-local working set. Writes are validated and applied as one
/// storage batch on commit; reads observe the staged state.
#[derive(Clone, Debug, Default)]
pub struct Transaction {
    pub txn_number: i64,
    pub collections: BTreeMap<(String, String), TxnCollection>,
    pub oplog: Vec<replication::OplogEntry>,
}

#[derive(Clone, Debug, Default)]
pub struct TxnCollection {
    pub inserts: Vec<Document>,
    pub updates: BTreeMap<DocId, TxnUpdate>,
    pub deletes: BTreeSet<DocId>,
}

#[derive(Clone, Debug)]
pub struct TxnUpdate {
    pub old: Document,
    pub new: Document,
}

impl Transaction {
    pub fn new(txn_number: i64) -> Self {
        Self {
            txn_number,
            collections: BTreeMap::new(),
            oplog: Vec::new(),
        }
    }

    pub fn collection(&mut self, db: &str, collection: &str) -> &mut TxnCollection {
        self.collections
            .entry((db.to_string(), collection.to_string()))
            .or_default()
    }

    pub fn collection_ref(&self, db: &str, collection: &str) -> Option<&TxnCollection> {
        self.collections
            .get(&(db.to_string(), collection.to_string()))
    }

    /// Apply staged inserts/updates/deletes on top of a stored snapshot.
    pub fn apply_overlay(
        &self,
        db: &str,
        collection: &str,
        documents: &mut Vec<(Option<DocId>, Document)>,
    ) {
        let Some(staged) = self.collection_ref(db, collection) else {
            return;
        };
        if !staged.deletes.is_empty() {
            documents.retain(|(id, _)| id.map_or(true, |id| !staged.deletes.contains(&id)));
        }
        for (id, document) in documents.iter_mut() {
            if let Some(id) = id {
                if let Some(update) = staged.updates.get(id) {
                    *document = update.new.clone();
                }
            }
        }
        for insert in &staged.inserts {
            documents.push((None, insert.clone()));
        }
    }
}

/// Session identifiers are opaque to the engine; only their presence matters.
pub fn lsid_document(value: &Value) -> Option<Document> {
    match value {
        Value::Document(document) => Some(document.clone()),
        _ => None,
    }
}

/// Remove empty transactions so a commit failure cannot leave half-state.
pub fn clear_collection_if_empty(collection: &TxnCollection) -> bool {
    collection.inserts.is_empty() && collection.updates.is_empty() && collection.deletes.is_empty()
}

