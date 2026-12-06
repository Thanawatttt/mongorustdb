//! MongoDB-compatible command server.
//!
//! [`Server`] is transport-agnostic: it takes decoded [`wire_protocol::Message`]
//! values and returns reply documents. The `mongod` binary owns the socket loop.

pub mod commands;
mod crud;
mod admin;
pub mod cursor;
pub mod error;
pub mod lookup;
pub mod session;

pub use commands::{dispatch, handle_message, handle_query};
pub use cursor::CursorRegistry;
pub use error::CommandError;
pub use session::{AuthIdentity, SessionState, Transaction};

use auth::{Authenticator, UserStore};
use bson::{doc, Document, Timestamp, Value};
use cursor::CursorRegistry as Registry;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Instant;
use storage::{Storage, StorageConfig};

/// Server configuration.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub auth_required: bool,
    pub max_incoming_connections: usize,
    pub cache_size_bytes: usize,
    pub sync_on_commit: bool,
    pub maintenance: bool,
}

impl ServerConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            auth_required: false,
            max_incoming_connections: 1_000,
            cache_size_bytes: 64 * 1024 * 1024,
            sync_on_commit: true,
            maintenance: true,
        }
    }

    pub fn with_auth(mut self, required: bool) -> Self {
        self.auth_required = required;
        self
    }
}

/// Shared server state. Cheap to wrap in `Arc`.
pub struct Server {
    pub(crate) storage: Storage,
    pub(crate) users: UserStore,
    pub(crate) authenticator: Authenticator,
    pub(crate) cursors: Registry,
    pub(crate) config: ServerConfig,
    pub(crate) started: Instant,
    pub(crate) connection_ids: AtomicI64,
    pub(crate) connections: AtomicU64,
    pub(crate) oplog_clock: Mutex<Timestamp>,
    pub(crate) process_id: bson::ObjectId,
    pub(crate) collection_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl Server {
    pub fn open(config: ServerConfig) -> Result<Self, storage::Error> {
        let storage_config = StorageConfig::new(config.data_dir.clone())
            .with_cache_size(config.cache_size_bytes)
            .with_sync_on_commit(config.sync_on_commit)
            .with_maintenance(config.maintenance);
        let storage = Storage::open(storage_config)?;
        let users = UserStore::new();
        let authenticator = Authenticator::new(users.clone());
        let server = Self {
            storage,
            users,
            authenticator,
            cursors: Registry::new(),
            config,
            started: Instant::now(),
            connection_ids: AtomicI64::new(0),
            connections: AtomicU64::new(0),
            oplog_clock: Mutex::new(Timestamp::new(0, 0)),
            process_id: bson::ObjectId::new(),
            collection_locks: Mutex::new(HashMap::new()),
        };
        server.load_users();
        Ok(server)
    }

    /// Load users persisted in `admin.system.users` at startup.
    pub fn load_users(&self) {
        let Some(collection) = self.storage.collection("admin", "system.users") else {
            return;
        };
        for id in collection.scan_ids() {
            let Ok(Some(document)) = collection.get_document(id) else {
                continue;
            };
            if let Ok(user) = auth::User::from_document(&document) {
                let _ = self.users.insert_user(user);
            }
        }
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn users(&self) -> &UserStore {
        &self.users
    }

    pub fn cursors(&self) -> &Registry {
        &self.cursors
    }

    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    pub fn next_connection_id(&self) -> i32 {
        self.connection_ids.fetch_add(1, Ordering::Relaxed) as i32 + 1
    }

    pub fn connection_opened(&self) {
        self.connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn connection_closed(&self) {
        self.connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn active_connections(&self) -> u64 {
        self.connections.load(Ordering::Relaxed)
    }

    /// Serializes read-modify-write commands for one collection. Storage
    /// already serializes individual batch writes, but an update must hold the
    /// lock from the snapshot read through its write or concurrent `$inc`s
    /// would lose increments.
    pub(crate) fn collection_lock(&self, db: &str, collection: &str) -> Arc<Mutex<()>> {
        let key = format!("{db}.{collection}");
        let mut locks = self.collection_locks.lock();
        locks
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub fn uptime_seconds(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    pub fn process_id(&self) -> bson::ObjectId {
        self.process_id
    }

    /// Allocate a strictly increasing oplog timestamp.
    pub fn next_oplog_timestamp(&self) -> Timestamp {
        let mut clock = self.oplog_clock.lock();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as u32)
            .unwrap_or(0);
        if now > clock.time {
            clock.time = now;
            clock.increment = 0;
        } else {
            clock.increment = clock.increment.wrapping_add(1);
        }
        *clock
    }

    pub(crate) fn ensure_oplog_collection(&self) -> Result<(), storage::Error> {
        if self.storage.collection("local", "oplog.rs").is_none() {
            self.storage.ensure_collection(
                "local",
                "oplog.rs",
                doc! { "capped" => true, "size" => 64i64 * 1024 * 1024 },
            )?;
        }
        Ok(())
    }

    /// Read every oplog entry, oldest first.
    pub(crate) fn read_oplog(&self) -> Vec<replication::OplogEntry> {
        let Some(collection) = self.storage.collection("local", "oplog.rs") else {
            return Vec::new();
        };
        let ids = collection.scan_ids();
        let Ok(documents) = collection.fetch_documents(&ids) else {
            return Vec::new();
        };
        let mut entries: Vec<replication::OplogEntry> = documents
            .iter()
            .filter_map(|(_, document)| replication::OplogEntry::from_document(document))
            .collect();
        entries.sort_by_key(|entry| entry.ts.to_u64());
        entries
    }

    /// Load a collection fully, applying transaction-local changes when present.
    pub(crate) fn visible_documents(
        &self,
        session: &SessionState,
        db: &str,
        collection: &str,
    ) -> Vec<Document> {
        self.visible_documents_with_ids(session, db, collection)
            .into_iter()
            .map(|(_, document)| document)
            .collect()
    }

    pub(crate) fn visible_documents_with_ids(
        &self,
        session: &SessionState,
        db: &str,
        collection: &str,
    ) -> Vec<(Option<indexing::DocId>, Document)> {
        let mut documents = self.load_stored_documents_with_ids(db, collection);
        if let Some(transaction) = &session.transaction {
            transaction.apply_overlay(db, collection, &mut documents);
        }
        documents
    }

    pub(crate) fn load_stored_documents(&self, db: &str, collection: &str) -> Vec<Document> {
        self.load_stored_documents_with_ids(db, collection)
            .into_iter()
            .map(|(_, document)| document)
            .collect()
    }

    pub(crate) fn load_stored_documents_with_ids(
        &self,
        db: &str,
        collection: &str,
    ) -> Vec<(Option<indexing::DocId>, Document)> {
        let Some(collection) = self.storage.collection(db, collection) else {
            return Vec::new();
        };
        let ids = collection.scan_ids();
        collection
            .fetch_documents(&ids)
            .map(|documents| {
                documents
                    .into_iter()
                    .map(|(id, doc)| (Some(id), (*doc).clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn status_input(&self) -> monitoring::ServerStatusInput {
        let metrics = self.storage.metrics();
        monitoring::ServerStatusInput {
            host: "localhost".into(),
            version: "6.0.0".into(),
            process: "mongod".into(),
            pid: std::process::id() as u64,
            uptime_seconds: self.uptime_seconds(),
            local_time_ms: now_millis(),
            connections: monitoring::ConnectionSummary {
                current: self.active_connections(),
                available: self.config.max_incoming_connections as u64
                    - self.active_connections().min(self.config.max_incoming_connections as u64),
                total_created: self.connection_ids.load(Ordering::Relaxed) as u64,
            },
            op_counters: monitoring::OpCounters {
                insert: metrics.inserts,
                query: metrics.reads,
                update: metrics.updates,
                delete: metrics.deletes,
                ..Default::default()
            },
            memory: monitoring::MemorySummary::default(),
            logical_session_timeout_minutes: Some(30),
            storage_engine: "rust-btree".into(),
        }
    }
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Int32(value) => Some(i64::from(*value)),
        Value::Int64(value) => Some(*value),
        Value::Double(value) => Some(*value as i64),
        _ => None,
    }
}
