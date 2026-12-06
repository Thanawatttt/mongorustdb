//! Native Rust storage engine for the MongoDB-compatible server.
//!
//! # Design
//!
//! * Each collection is an append-only, CRC-protected record log
//!   (`data.NNNNNN.log`) with an in-memory `BTreeMap<DocId, (offset, size)>`
//!   locator. Documents are read with positional I/O and cached in a bounded
//!   byte-budget cache, never all held in RAM.
//! * A global write-ahead log records every multi-document batch before it is
//!   applied. Commits fsync the WAL (configurable); recovery replays WAL records
//!   newer than each collection's applied-LSN watermark, making crash recovery
//!   and batch atomicity work across collections.
//! * Index definitions live in an atomically replaced catalog; B-tree index
//!   entries are rebuilt from the log on startup.
//! * Background maintenance checkpoints (syncs data + truncates the WAL),
//!   compacts collections with high garbage ratios, and expires TTL documents.
//!
//! This module exposes the storage primitives used by the server crate; it does
//! not contain MongoDB command semantics.

mod cache;
mod catalog;
mod error;
mod record;
mod wal;

use bson::{compare_values, doc, Document, ObjectId, Value};
use cache::{CacheStats, DocCache};
use error::{Result, StorageError};
use indexing::{DocId, Index, IndexError, IndexKey, IndexSpec};
use monitoring::{CounterRegistry};
use parking_lot::{Condvar, Mutex, RwLock, RwLockWriteGuard};
use record::{DocLoc, FileScanner, KIND_DELETE, KIND_PUT};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use wal::{Wal, WalOp, WalRecord};

pub use error::StorageError as Error;
pub use indexing::IndexSpec as PublicIndexSpec;

const CATALOG_FILE: &str = "catalog.bin";
const WAL_FILE: &str = "wal.log";
const META_FILE: &str = "meta.bin";
const META_MAGIC: &[u8; 8] = b"RMMETA01";

/// Storage engine configuration.
#[derive(Clone, Debug)]
pub struct StorageConfig {
    pub data_dir: PathBuf,
    /// Upper bound on cached document bytes.
    pub cache_size_bytes: usize,
    /// fsync the WAL before acknowledging a commit.
    pub sync_on_commit: bool,
    /// Enable WAL-backed durability (WAL is always used for batch atomicity;
    /// disabling it skips WAL fsyncs and crash replay).
    pub journal: bool,
    pub checkpoint_interval_ms: u64,
    pub compaction_interval_ms: u64,
    pub compaction_min_file_bytes: u64,
    pub compaction_garbage_ratio: f64,
    pub maintenance_enabled: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        StorageConfig {
            data_dir: PathBuf::from("data"),
            cache_size_bytes: 64 * 1024 * 1024,
            sync_on_commit: true,
            journal: true,
            checkpoint_interval_ms: 1_000,
            compaction_interval_ms: 5_000,
            compaction_min_file_bytes: 1024 * 1024,
            compaction_garbage_ratio: 0.4,
            maintenance_enabled: true,
        }
    }
}

impl StorageConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        StorageConfig {
            data_dir: data_dir.into(),
            ..StorageConfig::default()
        }
    }

    pub fn with_cache_size(mut self, bytes: usize) -> Self {
        self.cache_size_bytes = bytes;
        self
    }

    pub fn with_sync_on_commit(mut self, sync: bool) -> Self {
        self.sync_on_commit = sync;
        self
    }

    pub fn with_maintenance(mut self, enabled: bool) -> Self {
        self.maintenance_enabled = enabled;
        self
    }
}

/// A write operation applied atomically as part of a batch.
#[derive(Clone, Debug)]
pub enum WriteOp {
    Insert {
        database: String,
        collection: String,
        document: Document,
    },
    Replace {
        database: String,
        collection: String,
        docid: DocId,
        document: Document,
    },
    Delete {
        database: String,
        collection: String,
        docid: DocId,
    },
}

impl WriteOp {
    fn namespace(&self) -> (&str, &str) {
        match self {
            WriteOp::Insert {
                database, collection, ..
            }
            | WriteOp::Replace {
                database, collection, ..
            }
            | WriteOp::Delete {
                database, collection, ..
            } => (database, collection),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct WriteOutcome {
    pub inserted_ids: Vec<DocId>,
}

#[derive(Clone, Debug)]
pub struct DatabaseInfo {
    pub name: String,
    pub size_on_disk: u64,
    pub collections: usize,
    pub empty: bool,
}

#[derive(Clone, Debug)]
pub struct CollectionInfo {
    pub name: String,
    pub options: Document,
    pub kind: &'static str,
}

#[derive(Clone, Debug)]
pub struct CollectionStats {
    pub namespace: String,
    pub count: u64,
    pub live_bytes: u64,
    pub storage_bytes: u64,
    pub garbage_bytes: u64,
    pub index_count: usize,
    pub index_keys: u64,
    pub generation: u64,
    pub applied_lsn: u64,
}

#[derive(Clone, Debug, Default)]
pub struct MetricsSnapshot {
    pub inserts: u64,
    pub updates: u64,
    pub deletes: u64,
    pub reads: u64,
    pub wal_bytes: u64,
    pub wal_syncs: u64,
    pub checkpoints: u64,
    pub compactions: u64,
    pub ttl_deletes: u64,
    pub failed_writes: u64,
}

#[derive(Default)]
struct Metrics {
    counters: CounterRegistry,
}

impl Metrics {
    fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            inserts: self.counters.get("inserts"),
            updates: self.counters.get("updates"),
            deletes: self.counters.get("deletes"),
            reads: self.counters.get("reads"),
            wal_bytes: self.counters.get("wal_bytes"),
            wal_syncs: self.counters.get("wal_syncs"),
            checkpoints: self.counters.get("checkpoints"),
            compactions: self.counters.get("compactions"),
            ttl_deletes: self.counters.get("ttl_deletes"),
            failed_writes: self.counters.get("failed_writes"),
        }
    }

    fn add(&self, name: &str, amount: u64) {
        self.counters.add(name, amount);
    }
}

#[derive(Clone, Debug)]
pub struct StorageStats {
    pub data_dir: String,
    pub databases: usize,
    pub collections: usize,
    pub documents: u64,
    pub live_bytes: u64,
    pub garbage_bytes: u64,
    pub wal_bytes: u64,
    pub cache: CacheStats,
    pub metrics: MetricsSnapshot,
}

struct CollectionEntry {
    uid: u64,
    options: Document,
    index_specs: Vec<IndexSpec>,
    collection: Arc<CollectionShared>,
}

#[derive(Default)]
struct CatalogState {
    databases: BTreeMap<String, BTreeMap<String, CollectionEntry>>,
}

impl CatalogState {
    fn get(&self, db: &str, collection: &str) -> Option<&Arc<CollectionShared>> {
        self.databases
            .get(db)
            .and_then(|c| c.get(collection))
            .map(|e| &e.collection)
    }

    #[allow(dead_code)]
    fn entry(&self, db: &str, collection: &str) -> Option<&CollectionEntry> {
        self.databases.get(db).and_then(|c| c.get(collection))
    }

    fn entry_mut(&mut self, db: &str, collection: &str) -> Option<&mut CollectionEntry> {
        self.databases
            .get_mut(db)
            .and_then(|c| c.get_mut(collection))
    }

    fn insert(&mut self, db: &str, collection: &str, entry: CollectionEntry) {
        self.databases
            .entry(db.to_string())
            .or_default()
            .insert(collection.to_string(), entry);
    }

    fn remove(&mut self, db: &str, collection: &str) -> Option<CollectionEntry> {
        let removed = self
            .databases
            .get_mut(db)
            .and_then(|c| c.remove(collection));
        if let Some(collections) = self.databases.get(db) {
            if collections.is_empty() {
                self.databases.remove(db);
            }
        }
        removed
    }

    fn remove_database(&mut self, db: &str) -> BTreeMap<String, CollectionEntry> {
        self.databases.remove(db).unwrap_or_default()
    }

    fn collection_list(&self) -> Vec<Arc<CollectionShared>> {
        let mut out = Vec::new();
        for collections in self.databases.values() {
            for entry in collections.values() {
                out.push(entry.collection.clone());
            }
        }
        out
    }

    fn to_persisted(&self) -> catalog::Catalog {
        let mut out = catalog::Catalog::default();
        for (db, collections) in &self.databases {
            for (name, entry) in collections {
                out.insert(
                    db,
                    name,
                    catalog::CatalogCollection {
                        uid: entry.uid,
                        options: entry.options.clone(),
                        indexes: entry.index_specs.clone(),
                    },
                );
            }
        }
        out
    }
}

struct CollectionState {
    file: Arc<File>,
    path: PathBuf,
    generation: u64,
    file_len: u64,
    offsets: BTreeMap<DocId, DocLoc>,
    next_docid: u64,
    applied_lsn: u64,
    garbage_bytes: u64,
    live_bytes: u64,
    indexes: Vec<Index>,
}

struct CollectionShared {
    storage: Weak<StorageInner>,
    uid: u64,
    db: String,
    name: String,
    options: Document,
    state: RwLock<CollectionState>,
}

/// A handle to a collection.
#[derive(Clone)]
pub struct Collection {
    shared: Arc<CollectionShared>,
}

impl std::fmt::Debug for Collection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Collection({}.{})", self.shared.db, self.shared.name)
    }
}

impl Collection {
    pub fn database(&self) -> &str {
        &self.shared.db
    }

    pub fn name(&self) -> &str {
        &self.shared.name
    }

    pub fn namespace(&self) -> String {
        format!("{}.{}", self.shared.db, self.shared.name)
    }

    pub fn uid(&self) -> u64 {
        self.shared.uid
    }

    pub fn options(&self) -> Document {
        self.shared.options.clone()
    }

    pub fn count(&self) -> u64 {
        self.shared.state.read().offsets.len() as u64
    }

    pub fn generation(&self) -> u64 {
        self.shared.state.read().generation
    }

    pub fn stats(&self) -> CollectionStats {
        let state = self.shared.state.read();
        CollectionStats {
            namespace: self.namespace(),
            count: state.offsets.len() as u64,
            live_bytes: state.live_bytes,
            storage_bytes: state.file_len,
            garbage_bytes: state.garbage_bytes,
            index_count: state.indexes.len(),
            index_keys: state.indexes.iter().map(|i| i.keys_count).sum(),
            generation: state.generation,
            applied_lsn: state.applied_lsn,
        }
    }

    /// Insert a document, generating `_id` if needed. Returns the stored
    /// document with its `_id` field first.
    pub fn insert_document(&self, document: Document) -> Result<Document> {
        let (_, document) = self.insert_document_with_id(document)?;
        Ok(document)
    }

    pub fn insert_document_with_id(&self, document: Document) -> Result<(DocId, Document)> {
        let storage = self.storage()?;
        let document = ensure_document_id(document)?;
        let outcome = storage.write_batch(vec![WriteOp::Insert {
            database: self.shared.db.clone(),
            collection: self.shared.name.clone(),
            document: document.clone(),
        }])?;
        let docid = outcome
            .inserted_ids
            .first()
            .copied()
            .ok_or_else(|| StorageError::Corruption("insert returned no doc id".into()))?;
        Ok((docid, document))
    }

    pub fn replace_document(&self, docid: DocId, document: Document) -> Result<()> {
        let storage = self.storage()?;
        storage.write_batch(vec![WriteOp::Replace {
            database: self.shared.db.clone(),
            collection: self.shared.name.clone(),
            docid,
            document,
        }])?;
        Ok(())
    }

    pub fn delete_document(&self, docid: DocId) -> Result<bool> {
        if !self.shared.state.read().offsets.contains_key(&docid) {
            return Ok(false);
        }
        let storage = self.storage()?;
        storage.write_batch(vec![WriteOp::Delete {
            database: self.shared.db.clone(),
            collection: self.shared.name.clone(),
            docid,
        }])?;
        Ok(true)
    }

    fn storage(&self) -> Result<Arc<StorageInner>> {
        self.shared.storage.upgrade().ok_or(StorageError::Closed)
    }

    pub fn get_document(&self, docid: DocId) -> Result<Option<Arc<Document>>> {
        let mut found = self.fetch_documents(&[docid])?;
        Ok(found.pop().map(|(_, doc)| doc))
    }

    /// Fetch documents by internal id, preserving requested order and skipping
    /// ids that no longer exist. Uses the bounded cache for hot documents.
    pub fn fetch_documents(&self, ids: &[DocId]) -> Result<Vec<(DocId, Arc<Document>)>> {
        let storage = self.storage()?;
        let (file, locs) = {
            let state = self.shared.state.read();
            let file = state.file.clone();
            let mut locs = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(loc) = state.offsets.get(id) {
                    locs.push((*id, *loc));
                }
            }
            (file, locs)
        };
        let mut out = Vec::with_capacity(locs.len());
        for (id, loc) in locs {
            if let Some(doc) = storage.cache.get(self.shared.uid, id) {
                out.push((id, doc));
                continue;
            }
            let doc = read_doc_at(&file, &loc, id)?;
            let doc = Arc::new(doc);
            storage.cache.insert(self.shared.uid, id, doc.clone());
            out.push((id, doc));
        }
        storage.metrics.add("reads", out.len() as u64);
        Ok(out)
    }

    /// All live document ids in insertion (doc id) order.
    pub fn scan_ids(&self) -> Vec<DocId> {
        self.shared.state.read().offsets.keys().copied().collect()
    }

    pub fn list_indexes(&self) -> Vec<Document> {
        self.shared
            .state
            .read()
            .indexes
            .iter()
            .map(|idx| idx.spec.to_document())
            .collect()
    }

    pub fn index_specs(&self) -> Vec<IndexSpec> {
        self.shared
            .state
            .read()
            .indexes
            .iter()
            .map(|idx| idx.spec.clone())
            .collect()
    }

    pub fn create_indexes(&self, specs: Vec<Document>) -> Result<Vec<IndexSpec>> {
        let storage = self.storage()?;
        storage.create_indexes(&self.shared, specs)
    }

    pub fn drop_index(&self, name: &str) -> Result<()> {
        let storage = self.storage()?;
        storage.drop_index(&self.shared, name)
    }

    /// Choose candidate document ids for a filter using available B-tree
    /// indexes. The result is always a superset of matching documents; callers
    /// re-check the filter.
    pub fn candidate_ids(&self, filter: &Document) -> Vec<DocId> {
        self.candidate_ids_hinted(filter, None, None)
    }

    pub fn candidate_ids_hinted(
        &self,
        filter: &Document,
        hint: Option<&Document>,
        hint_name: Option<&str>,
    ) -> Vec<DocId> {
        let state = self.shared.state.read();
        let (chosen, best) = choose_index(&state, filter, hint, hint_name);
        let Some(index) = chosen.and_then(|i| state.indexes.get(i)) else {
            return state.offsets.keys().copied().collect();
        };
        let plan = best
            .or_else(|| plan_for_index(index, filter))
            .unwrap_or_else(|| Plan {
                equality: Vec::new(),
                in_values: None,
                range: None,
                field_index: 0,
            });
        let ids = if let Some(values) = &plan.in_values {
            let mut out = BTreeSet::new();
            for value in values {
                let mut prefix = plan.equality.clone();
                prefix.push(value.clone());
                for id in index.equality_ids(&prefix) {
                    out.insert(id);
                }
            }
            out.into_iter().collect()
        } else if let Some((low, high)) = &plan.range {
            index.range_ids(
                &plan.equality,
                plan.field_index,
                low.as_ref(),
                high.as_ref(),
            )
        } else if !plan.equality.is_empty() {
            index.equality_ids(&plan.equality)
        } else {
            index.scan_all()
        };
        ids
    }

    /// Return the index the planner would use for a filter, if any.
    pub fn explain_index(
        &self,
        filter: &Document,
        hint: Option<&Document>,
        hint_name: Option<&str>,
    ) -> Option<IndexSpec> {
        let state = self.shared.state.read();
        let (chosen, _) = choose_index(&state, filter, hint, hint_name);
        chosen
            .and_then(|i| state.indexes.get(i))
            .map(|index| index.spec.clone())
    }

    pub fn expired_ids(&self, now_ms: i64) -> Vec<DocId> {
        let state = self.shared.state.read();
        let mut out = BTreeSet::new();
        for index in &state.indexes {
            if index.spec.expire_after_seconds.is_some() {
                for id in index.expired_ids(now_ms) {
                    out.insert(id);
                }
            }
        }
        out.into_iter().collect()
    }
}

#[derive(Clone, Debug)]
struct Plan {
    equality: Vec<Value>,
    in_values: Option<Vec<Value>>,
    range: Option<(Option<Value>, Option<Value>)>,
    field_index: usize,
}

impl Plan {
    fn score(&self) -> usize {
        self.equality.len() * 10
            + if self.in_values.is_some() { 5 } else { 0 }
            + if self.range.is_some() { 2 } else { 0 }
    }
}

fn choose_index(
    state: &CollectionState,
    filter: &Document,
    hint: Option<&Document>,
    hint_name: Option<&str>,
) -> (Option<usize>, Option<Plan>) {
    let mut chosen: Option<usize> = None;
    if let Some(name) = hint_name {
        chosen = state
            .indexes
            .iter()
            .position(|idx| idx.spec.name == name && !idx.spec.hidden);
    } else if let Some(hint_doc) = hint {
        if !hint_doc.is_empty() && !hint_doc.contains_key("$natural") {
            chosen = state
                .indexes
                .iter()
                .position(|idx| idx.spec.key == *hint_doc && !idx.spec.hidden);
        }
    }
    let mut best: Option<(usize, Plan)> = None;
    if chosen.is_none() {
        for (i, index) in state.indexes.iter().enumerate() {
            if index.spec.hidden || index.spec.partial_filter_expression.is_some() {
                continue;
            }
            if let Some(plan) = plan_for_index(index, filter) {
                let score = plan.score();
                if score > 0 && best.as_ref().map_or(true, |(_, b)| score > b.score()) {
                    best = Some((i, plan));
                }
            }
        }
        chosen = best.as_ref().map(|(i, _)| *i);
    }
    (chosen, best.map(|(_, plan)| plan))
}

fn field_condition<'a>(filter: &'a Document, field: &str) -> Option<&'a Value> {
    if let Some(value) = filter.get(field) {
        return Some(value);
    }
    if let Some(clauses) = filter.get("$and").and_then(|v| v.as_array()) {
        for clause in clauses {
            if let Some(sub) = clause.as_document() {
                if let Some(value) = field_condition(sub, field) {
                    return Some(value);
                }
            }
        }
    }
    None
}

fn plan_for_index(index: &Index, filter: &Document) -> Option<Plan> {
    let mut equality = Vec::new();
    let mut in_values = None;
    let mut range = None;
    let mut field_index = 0usize;
    for (i, field) in index.spec.key.keys().enumerate() {
        let Some(condition) = field_condition(filter, field) else {
            break;
        };
        field_index = i;
        match analyze_condition(condition) {
            ConditionPlan::Eq(value) => equality.push(value),
            ConditionPlan::In(values) => {
                in_values = Some(values);
                break;
            }
            ConditionPlan::Range(low, high) => {
                range = Some((low, high));
                break;
            }
            ConditionPlan::None => break,
        }
    }
    if equality.is_empty() && in_values.is_none() && range.is_none() {
        return None;
    }
    Some(Plan {
        equality,
        in_values,
        range,
        field_index,
    })
}

enum ConditionPlan {
    Eq(Value),
    In(Vec<Value>),
    Range(Option<Value>, Option<Value>),
    None,
}

fn analyze_condition(condition: &Value) -> ConditionPlan {
    let operators = match condition {
        Value::Document(doc) if doc.keys().any(|k| k.starts_with('$')) => doc,
        other => return ConditionPlan::Eq(other.clone()),
    };
    if let Some(eq) = operators.get("$eq") {
        return ConditionPlan::Eq(eq.clone());
    }
    if let Some(values) = operators.get("$in").and_then(|v| v.as_array()) {
        let usable: Vec<Value> = values
            .iter()
            .filter(|v| !matches!(v, Value::Regex(_)) && v.as_document().is_none())
            .cloned()
            .collect();
        if !usable.is_empty() {
            return ConditionPlan::In(usable);
        }
    }
    let mut low = None;
    let mut high = None;
    for (op, value) in operators.iter() {
        match op {
            "$gt" | "$gte" => low = Some(value.clone()),
            "$lt" | "$lte" => high = Some(value.clone()),
            _ => {}
        }
    }
    if low.is_some() || high.is_some() {
        return ConditionPlan::Range(low, high);
    }
    ConditionPlan::None
}

struct StorageInner {
    config: StorageConfig,
    catalog: RwLock<CatalogState>,
    wal: Wal,
    write_gate: Mutex<()>,
    cache: DocCache,
    last_lsn: AtomicU64,
    shutdown: AtomicBool,
    skip_clean_shutdown: AtomicBool,
    wake_mutex: Mutex<()>,
    wake_cv: Condvar,
    metrics: Metrics,
    started_ms: i64,
}

/// The storage engine handle.
pub struct Storage {
    inner: Arc<StorageInner>,
    maintenance: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Storage({:?})", self.inner.config.data_dir)
    }
}

impl Storage {
    pub fn open(config: StorageConfig) -> Result<Storage> {
        fs::create_dir_all(&config.data_dir)?;
        fs::create_dir_all(config.data_dir.join("data"))?;
        let catalog_path = config.data_dir.join(CATALOG_FILE);
        let persisted = catalog::load(&catalog_path)?;
        let (wal, wal_records) = Wal::open(&config.data_dir.join(WAL_FILE))?;
        let inner = Arc::new(StorageInner {
            config: config.clone(),
            catalog: RwLock::new(CatalogState::default()),
            wal,
            write_gate: Mutex::new(()),
            cache: DocCache::new(config.cache_size_bytes),
            last_lsn: AtomicU64::new(0),
            shutdown: AtomicBool::new(false),
            skip_clean_shutdown: AtomicBool::new(false),
            wake_mutex: Mutex::new(()),
            wake_cv: Condvar::new(),
            metrics: Metrics::default(),
            started_ms: now_millis(),
        });

        // Load collections named by the catalog.
        let mut max_lsn = 0u64;
        let mut max_docid = 0u64;
        for (db, collections) in &persisted.databases {
            for (name, entry) in collections {
                let shared = load_collection(&inner, db, name, entry.uid, &entry.options, &entry.indexes)?;
                {
                    let state = shared.state.read();
                    max_lsn = max_lsn.max(state.applied_lsn);
                    max_docid = max_docid.max(state.next_docid.saturating_sub(1));
                }
                inner.catalog.write().insert(
                    db,
                    name,
                    CollectionEntry {
                        uid: entry.uid,
                        options: entry.options.clone(),
                        index_specs: entry.indexes.clone(),
                        collection: shared,
                    },
                );
            }
        }
        for record in &wal_records {
            max_lsn = max_lsn.max(record.lsn);
            for op in &record.ops {
                max_docid = max_docid.max(op.doc_id);
            }
        }
        inner
            .last_lsn
            .store(max_lsn, AtomicOrdering::SeqCst);

        // Replay WAL records into data files, then rebuild affected indexes.
        let mut touched: BTreeSet<u64> = BTreeSet::new();
        for record in &wal_records {
            for op in &record.ops {
                let collection = {
                    let catalog = inner.catalog.read();
                    catalog
                        .databases
                        .values()
                        .flat_map(|c| c.values())
                        .find(|entry| entry.uid == op.collection_uid)
                        .map(|entry| entry.collection.clone())
                };
                let Some(collection) = collection else {
                    continue;
                };
                let mut state = collection.state.write();
                if record.lsn <= state.applied_lsn {
                    continue;
                }
                apply_replay_op(&mut state, op, record.lsn)?;
                touched.insert(collection.uid);
            }
        }
        for collection in inner.catalog.read().collection_list() {
            if !touched.contains(&collection.uid) {
                continue;
            }
            let mut state = collection.state.write();
            rebuild_indexes(&mut state)?;
        }

        let storage = Storage {
            inner: inner.clone(),
            maintenance: Mutex::new(None),
        };
        // Make replayed data durable, persist watermarks, and clear the WAL.
        storage.checkpoint()?;

        if config.maintenance_enabled {
            let weak = Arc::downgrade(&inner);
            let handle = std::thread::Builder::new()
                .name("mongo-storage-maintenance".into())
                .spawn(move || maintenance_loop(weak))
                .map_err(StorageError::Io)?;
            *storage.maintenance.lock() = Some(handle);
        }
        Ok(storage)
    }

    pub fn config(&self) -> &StorageConfig {
        &self.inner.config
    }

    pub fn data_dir(&self) -> &Path {
        &self.inner.config.data_dir
    }

    pub fn is_closed(&self) -> bool {
        self.inner.shutdown.load(AtomicOrdering::SeqCst)
    }

    fn ensure_open(&self) -> Result<()> {
        if self.is_closed() {
            Err(StorageError::Closed)
        } else {
            Ok(())
        }
    }

    pub fn collection(&self, db: &str, collection: &str) -> Option<Collection> {
        self.inner
            .catalog
            .read()
            .get(db, collection)
            .map(|shared| Collection {
                shared: shared.clone(),
            })
    }

    pub fn ensure_collection(
        &self,
        db: &str,
        collection: &str,
        options: Document,
    ) -> Result<Collection> {
        if let Some(existing) = self.collection(db, collection) {
            return Ok(existing);
        }
        self.create_collection(db, collection, options)
    }

    pub fn create_collection(
        &self,
        db: &str,
        collection: &str,
        options: Document,
    ) -> Result<Collection> {
        self.ensure_open()?;
        if db.is_empty() || collection.is_empty() {
            return Err(StorageError::InvalidArgument(
                "database and collection names must not be empty".into(),
            ));
        }
        if db.contains('\0') || collection.contains('\0') {
            return Err(StorageError::InvalidArgument(
                "names must not contain NUL bytes".into(),
            ));
        }
        if db.len() > 200 || collection.len() > 200 {
            return Err(StorageError::InvalidArgument("name too long".into()));
        }
        let _gate = self.inner.write_gate.lock();
        if self.inner.catalog.read().get(db, collection).is_some() {
            return Err(StorageError::CollectionExists(format!("{db}.{collection}")));
        }
        let uid = new_uid(&self.inner.catalog.read());
        let dir = collection_dir(&self.inner.config.data_dir, db, collection);
        fs::create_dir_all(&dir)?;
        let generation = 1u64;
        let path = data_file(&dir, generation);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        let id_spec = id_index_spec();
        let index = Index::new(id_spec.clone());
        let shared = Arc::new(CollectionShared {
            storage: Arc::downgrade(&self.inner),
            uid,
            db: db.to_string(),
            name: collection.to_string(),
            options: options.clone(),
            state: RwLock::new(CollectionState {
                file: Arc::new(file),
                path,
                generation,
                file_len: 0,
                offsets: BTreeMap::new(),
                next_docid: 1,
                applied_lsn: 0,
                garbage_bytes: 0,
                live_bytes: 0,
                indexes: vec![index],
            }),
        });
        {
            let mut catalog = self.inner.catalog.write();
            catalog.insert(
                db,
                collection,
                CollectionEntry {
                    uid,
                    options,
                    index_specs: vec![id_spec],
                    collection: shared.clone(),
                },
            );
            let snapshot = catalog.to_persisted();
            drop(catalog);
            catalog::save(&self.inner.config.data_dir.join(CATALOG_FILE), &snapshot)?;
        }
        Ok(Collection { shared })
    }

    pub fn drop_collection(&self, db: &str, collection: &str) -> Result<()> {
        self.ensure_open()?;
        let _gate = self.inner.write_gate.lock();
        let mut catalog = self.inner.catalog.write();
        let Some(entry) = catalog.remove(db, collection) else {
            return Err(StorageError::CollectionNotFound(format!(
                "{db}.{collection}"
            )));
        };
        let snapshot = catalog.to_persisted();
        drop(catalog);
        catalog::save(&self.inner.config.data_dir.join(CATALOG_FILE), &snapshot)?;
        drop(entry);
        let dir = collection_dir(&self.inner.config.data_dir, db, collection);
        let _ = fs::remove_dir_all(dir);
        Ok(())
    }

    pub fn drop_database(&self, db: &str) -> Result<u64> {
        self.ensure_open()?;
        let _gate = self.inner.write_gate.lock();
        let mut catalog = self.inner.catalog.write();
        let removed = catalog.remove_database(db);
        if removed.is_empty() {
            return Err(StorageError::DatabaseNotFound(db.to_string()));
        }
        let snapshot = catalog.to_persisted();
        drop(catalog);
        catalog::save(&self.inner.config.data_dir.join(CATALOG_FILE), &snapshot)?;
        let count = removed.len() as u64;
        drop(removed);
        let db_dir = self.inner.config.data_dir.join("data").join(hex_name(db));
        let _ = fs::remove_dir_all(db_dir);
        Ok(count)
    }

    pub fn list_databases(&self) -> Vec<DatabaseInfo> {
        let catalog = self.inner.catalog.read();
        let mut out = Vec::new();
        for (name, collections) in &catalog.databases {
            let dir = self.inner.config.data_dir.join("data").join(hex_name(name));
            out.push(DatabaseInfo {
                name: name.clone(),
                size_on_disk: dir_size(&dir),
                collections: collections.len(),
                empty: collections.is_empty(),
            });
        }
        out
    }

    pub fn list_collections(&self, db: &str) -> Vec<CollectionInfo> {
        let catalog = self.inner.catalog.read();
        let mut out = Vec::new();
        if let Some(collections) = catalog.databases.get(db) {
            for (name, entry) in collections {
                out.push(CollectionInfo {
                    name: name.clone(),
                    options: entry.options.clone(),
                    kind: "collection",
                });
            }
        }
        out
    }

    pub fn has_database(&self, db: &str) -> bool {
        self.inner.catalog.read().databases.contains_key(db)
    }

    pub fn collection_names(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (db, collections) in &self.inner.catalog.read().databases {
            for name in collections.keys() {
                out.push((db.clone(), name.clone()));
            }
        }
        out
    }

    pub fn stats(&self) -> StorageStats {
        let catalog = self.inner.catalog.read();
        let collections = catalog.collection_list();
        let databases = catalog.databases.len();
        drop(catalog);
        let mut documents = 0u64;
        let mut live_bytes = 0u64;
        let mut garbage_bytes = 0u64;
        for collection in &collections {
            let state = collection.state.read();
            documents += state.offsets.len() as u64;
            live_bytes += state.live_bytes;
            garbage_bytes += state.garbage_bytes;
        }
        StorageStats {
            data_dir: self.inner.config.data_dir.display().to_string(),
            databases,
            collections: collections.len(),
            documents,
            live_bytes,
            garbage_bytes,
            wal_bytes: self.inner.wal.len(),
            cache: self.inner.cache.stats(),
            metrics: self.inner.metrics.snapshot(),
        }
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    /// Clonable handle to the shared counter registry. The server layer reads
    /// these counters directly so there is a single set of definitions.
    pub fn metrics_registry(&self) -> CounterRegistry {
        self.inner.metrics.counters.clone()
    }

    pub fn cache_stats(&self) -> CacheStats {
        self.inner.cache.stats()
    }

    pub fn started_ms(&self) -> i64 {
        self.inner.started_ms
    }

    /// Apply a batch of writes atomically. A single WAL record is written for
    /// the whole batch; index validation happens before any mutation.
    pub fn write_batch(&self, ops: Vec<WriteOp>) -> Result<WriteOutcome> {
        self.ensure_open()?;
        self.inner.write_batch(ops)
    }

    pub fn insert_one(&self, db: &str, collection: &str, document: Document) -> Result<Document> {
        self.ensure_open()?;
        let coll = self
            .collection(db, collection)
            .ok_or_else(|| StorageError::CollectionNotFound(format!("{db}.{collection}")))?;
        coll.insert_document(document)
    }

    /// Force a checkpoint: sync data files and metadata, then truncate the WAL.
    pub fn checkpoint(&self) -> Result<()> {
        self.inner.checkpoint()
    }

    /// Compact every collection whose garbage ratio warrants it.
    pub fn compact_all(&self) -> Result<u64> {
        self.inner.compact_candidates(true)
    }

    /// Run TTL expiration immediately. Returns the number of documents deleted.
    pub fn expire_ttl_now(&self) -> Result<u64> {
        self.inner.expire_ttl()
    }

    /// Simulate a crash: shut down background work without checkpointing or
    /// fsyncing so the next `open` must recover from the WAL.
    pub fn crash(self) {
        self.inner.skip_clean_shutdown.store(true, AtomicOrdering::SeqCst);
        self.inner.shutdown.store(true, AtomicOrdering::SeqCst);
        self.inner.wake_cv.notify_all();
        if let Some(handle) = self.maintenance.lock().take() {
            let _ = handle.join();
        }
    }

    pub fn close(&self) {
        if self.inner.shutdown.swap(true, AtomicOrdering::SeqCst) {
            return;
        }
        self.inner.wake_cv.notify_all();
        if let Some(handle) = self.maintenance.lock().take() {
            let _ = handle.join();
        }
        if self.inner.skip_clean_shutdown.load(AtomicOrdering::SeqCst) {
            return;
        }
        let _ = self.inner.checkpoint();
    }
}

impl Drop for Storage {
    fn drop(&mut self) {
        self.close();
    }
}

impl StorageInner {
    fn write_batch(&self, ops: Vec<WriteOp>) -> Result<WriteOutcome> {
        if ops.is_empty() {
            return Ok(WriteOutcome::default());
        }
        let _gate = self.write_gate.lock();

        // Resolve all target collections.
        let mut resolved: Vec<Arc<CollectionShared>> = Vec::with_capacity(ops.len());
        {
            let catalog = self.catalog.read();
            for op in &ops {
                let (db, collection) = op.namespace();
                let shared = catalog
                    .get(db, collection)
                    .ok_or_else(|| StorageError::CollectionNotFound(format!("{db}.{collection}")))?;
                resolved.push(shared.clone());
            }
        }

        // Acquire write locks in uid order to keep a global lock ordering.
        let mut by_uid: BTreeMap<u64, Arc<CollectionShared>> = BTreeMap::new();
        for shared in &resolved {
            by_uid.insert(shared.uid, shared.clone());
        }
        let mut guards: Vec<(u64, RwLockWriteGuard<'_, CollectionState>)> = by_uid
            .iter()
            .map(|(uid, shared)| (*uid, shared.state.write()))
            .collect();
        let mut positions: HashMap<u64, usize> = HashMap::new();
        for (i, (uid, _)) in guards.iter().enumerate() {
            positions.insert(*uid, i);
        }

        struct PlannedOp {
            uid: u64,
            kind: u8,
            docid: DocId,
            doc: Option<Document>,
            bson: Option<Vec<u8>>,
            insert_seq: Option<usize>,
            old_doc: Option<Document>,
        }

        let mut planned: Vec<PlannedOp> = Vec::with_capacity(ops.len());
        let mut next_ids: HashMap<u64, u64> = HashMap::new();
        let mut seen: HashMap<u64, BTreeSet<DocId>> = HashMap::new();
        let mut insert_counter = 0usize;

        for (i, op) in ops.iter().enumerate() {
            let uid = resolved[i].uid;
            let pos = positions[&uid];
            let state = &mut guards[pos].1;
            match op {
                WriteOp::Insert { document, .. } => {
                    let document = ensure_document_id(document.clone())?;
                    let next = *next_ids.entry(uid).or_insert(state.next_docid);
                    *next_ids.get_mut(&uid).unwrap() = next + 1;
                    let bson = document.to_vec()?;
                    let seq = insert_counter;
                    insert_counter += 1;
                    planned.push(PlannedOp {
                        uid,
                        kind: KIND_PUT,
                        docid: next,
                        doc: Some(document),
                        bson: Some(bson),
                        insert_seq: Some(seq),
                        old_doc: None,
                    });
                    state.next_docid = next + 1;
                }
                WriteOp::Replace { docid, document, .. } => {
                    let set = seen.entry(uid).or_default();
                    if !set.insert(*docid) {
                        return Err(StorageError::InvalidArgument(format!(
                            "duplicate document id {docid} in batch"
                        )));
                    }
                    let loc = *state.offsets.get(docid).ok_or_else(|| {
                        StorageError::DocumentNotFound(format!("docid {docid}"))
                    })?;
                    let old_doc = read_doc_at(&state.file, &loc, *docid)?;
                    let document = ensure_replacement_id(&old_doc, document.clone())?;
                    let bson = document.to_vec()?;
                    planned.push(PlannedOp {
                        uid,
                        kind: KIND_PUT,
                        docid: *docid,
                        doc: Some(document),
                        bson: Some(bson),
                        insert_seq: None,
                        old_doc: Some(old_doc),
                    });
                }
                WriteOp::Delete { docid, .. } => {
                    let set = seen.entry(uid).or_default();
                    if !set.insert(*docid) {
                        return Err(StorageError::InvalidArgument(format!(
                            "duplicate document id {docid} in batch"
                        )));
                    }
                    let loc = *state.offsets.get(docid).ok_or_else(|| {
                        StorageError::DocumentNotFound(format!("docid {docid}"))
                    })?;
                    let old_doc = read_doc_at(&state.file, &loc, *docid)?;
                    planned.push(PlannedOp {
                        uid,
                        kind: KIND_DELETE,
                        docid: *docid,
                        doc: None,
                        bson: None,
                        insert_seq: None,
                        old_doc: Some(old_doc),
                    });
                }
            }
        }

        // Compute index keys and validate unique indexes for the whole batch.
        let mut new_keys: Vec<Vec<Vec<IndexKey>>> = vec![Vec::new(); planned.len()];
        let mut old_keys: Vec<Vec<Vec<IndexKey>>> = vec![Vec::new(); planned.len()];
        for (i, planned_op) in planned.iter().enumerate() {
            let pos = positions[&planned_op.uid];
            let state = &guards[pos].1;
            if let Some(doc) = &planned_op.doc {
                let mut keys = Vec::with_capacity(state.indexes.len());
                for index in &state.indexes {
                    keys.push(index.keys_for_doc(doc)?);
                }
                new_keys[i] = keys;
            }
            if let Some(old) = &planned_op.old_doc {
                let mut keys = Vec::with_capacity(state.indexes.len());
                for index in &state.indexes {
                    keys.push(index.keys_for_doc(old)?);
                }
                old_keys[i] = keys;
            }
        }

        // Removed document ids per collection (replaced or deleted docs are
        // ignored while checking uniqueness for this batch).
        let mut removed: HashMap<u64, BTreeSet<DocId>> = HashMap::new();
        for planned_op in &planned {
            if planned_op.old_doc.is_some() {
                removed
                    .entry(planned_op.uid)
                    .or_default()
                    .insert(planned_op.docid);
            }
        }
        for (uid, shared) in &by_uid {
            let pos = positions[uid];
            let state = &guards[pos].1;
            let removed_ids = removed.get(uid).cloned().unwrap_or_default();
            for (index_idx, index) in state.indexes.iter().enumerate() {
                if !index.spec.unique {
                    continue;
                }
                let mut pending: BTreeMap<IndexKey, DocId> = BTreeMap::new();
                for (i, planned_op) in planned.iter().enumerate() {
                    if planned_op.uid != *uid || planned_op.kind == KIND_DELETE {
                        continue;
                    }
                    for key in &new_keys[i][index_idx] {
                        if let Some(other) = pending.get(key) {
                            if *other != planned_op.docid {
                                return Err(duplicate_key_error(index, key));
                            }
                        }
                        if index.unique_conflict(key, &removed_ids) {
                            return Err(duplicate_key_error(index, key));
                        }
                        pending.insert(key.clone(), planned_op.docid);
                    }
                }
                let _ = shared;
            }
        }

        // Allocate an LSN and write the batch to the WAL before applying.
        let lsn = self.next_lsn();
        let wal_ops: Vec<WalOp> = planned
            .iter()
            .map(|op| WalOp {
                kind: op.kind,
                collection_uid: op.uid,
                doc_id: op.docid,
                bson: if op.kind == KIND_PUT {
                    op.bson.clone()
                } else {
                    None
                },
            })
            .collect();
        let wal_record = WalRecord {
            lsn,
            ops: wal_ops,
        };
        if self.config.journal {
            self.wal
                .append(&wal_record, self.config.sync_on_commit)?;
            self.metrics
                .add("wal_bytes", wal::encode_record(&wal_record).len() as u64);
            if self.config.sync_on_commit {
                self.metrics.add("wal_syncs", 1);
            }
        }

        // Apply data records and update in-memory state/indexes.
        let mut inserted_ids = Vec::new();
        for (i, planned_op) in planned.iter().enumerate() {
            let pos = positions[&planned_op.uid];
            let state = &mut guards[pos].1;
            let size = match planned_op.kind {
                KIND_PUT => append_record(
                    state,
                    lsn,
                    planned_op.docid,
                    KIND_PUT,
                    planned_op.bson.as_deref(),
                )?,
                _ => append_record(state, lsn, planned_op.docid, KIND_DELETE, None)?,
            };
            match planned_op.kind {
                KIND_PUT => {
                    let offset = state.file_len - size as u64;
                    let old_loc = state.offsets.insert(
                        planned_op.docid,
                        DocLoc { offset, lsn, size },
                    );
                    if let Some(old_loc) = old_loc {
                        state.garbage_bytes += old_loc.size as u64;
                        state.live_bytes = state.live_bytes.saturating_sub(old_loc.size as u64);
                    }
                    state.live_bytes += size as u64;
                    if planned_op.old_doc.is_some() {
                        for (index_idx, index) in state.indexes.iter_mut().enumerate() {
                            index.remove_keys(planned_op.docid, &old_keys[i][index_idx]);
                        }
                    }
                    for (index_idx, index) in state.indexes.iter_mut().enumerate() {
                        index.insert_keys(planned_op.docid, new_keys[i][index_idx].clone());
                    }
                    if planned_op.insert_seq.is_some() {
                        inserted_ids.push(planned_op.docid);
                    }
                    self.metrics.add("inserts", 1);
                }
                _ => {
                    if let Some(old_loc) = state.offsets.remove(&planned_op.docid) {
                        state.garbage_bytes += old_loc.size as u64;
                        state.live_bytes = state.live_bytes.saturating_sub(old_loc.size as u64);
                    }
                    for (index_idx, index) in state.indexes.iter_mut().enumerate() {
                        index.remove_keys(planned_op.docid, &old_keys[i][index_idx]);
                    }
                    self.metrics.add("deletes", 1);
                }
            }
            state.applied_lsn = lsn;
            self.cache.invalidate(planned_op.uid, planned_op.docid);
        }
        for (uid, next) in next_ids {
            let pos = positions[&uid];
            guards[pos].1.next_docid = next;
        }
        if planned.iter().any(|op| op.old_doc.is_some() && op.kind == KIND_PUT) {
            self.metrics.add("updates", 1);
        }

        if !self.config.journal && self.config.sync_on_commit {
            for (_, guard) in &guards {
                guard.file.sync_data()?;
            }
        }
        Ok(WriteOutcome { inserted_ids })
    }

    fn next_lsn(&self) -> u64 {
        self.last_lsn.fetch_add(1, AtomicOrdering::SeqCst) + 1
    }

    fn checkpoint(&self) -> Result<()> {
        let _gate = self.write_gate.lock();
        self.checkpoint_locked()
    }

    fn checkpoint_locked(&self) -> Result<()> {
        for collection in self.catalog.read().collection_list() {
            let state = collection.state.read();
            state.file.sync_data()?;
            if let Some(parent) = state.path.parent() {
                write_meta(
                    parent,
                    CollectionMeta {
                        applied_lsn: state.applied_lsn,
                        next_docid: state.next_docid,
                        generation: state.generation,
                    },
                )?;
            }
        }
        if self.wal.is_dirty() {
            self.wal.sync()?;
        }
        self.wal.truncate()?;
        self.metrics.add("checkpoints", 1);
        Ok(())
    }

    fn compact_candidates(&self, force: bool) -> Result<u64> {
        let collections = self.catalog.read().collection_list();
        let mut compacted = 0u64;
        for collection in collections {
            let should = {
                let state = collection.state.read();
                if state.file_len < self.config.compaction_min_file_bytes && !force {
                    false
                } else {
                    state.garbage_bytes as f64
                        >= state.file_len as f64 * self.config.compaction_garbage_ratio
                        && state.garbage_bytes > 0
                }
            };
            if !should {
                continue;
            }
            if let Err(err) = self.compact_collection(&collection) {
                eprintln!("storage: compaction of {} failed: {err}", collection.name);
            } else {
                compacted += 1;
            }
        }
        Ok(compacted)
    }

    fn compact_collection(&self, collection: &Arc<CollectionShared>) -> Result<()> {
        let _gate = self.write_gate.lock();
        let mut state = collection.state.write();
        if state.offsets.is_empty() || state.garbage_bytes == 0 {
            return Ok(());
        }
        let dir = state
            .path
            .parent()
            .ok_or_else(|| StorageError::Corruption("collection path has no parent".into()))?
            .to_path_buf();
        let new_generation = state.generation + 1;
        let new_path = data_file(&dir, new_generation);
        if new_path.exists() {
            let _ = fs::remove_file(&new_path);
        }
        let new_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&new_path)?;
        let mut new_offsets = BTreeMap::new();
        let mut offset = 0u64;
        for (id, loc) in state.offsets.clone() {
            let record = record::read_record_at(&state.file, &loc)?;
            let doc = record
                .document
                .ok_or_else(|| StorageError::Corruption("live record is a delete".into()))?;
            let bson = doc.to_vec()?;
            let bytes = record::encode_record(record.lsn, id, KIND_PUT, Some(&bson));
            record::pwrite_all(&new_file, &bytes, offset)?;
            new_offsets.insert(
                id,
                DocLoc {
                    offset,
                    lsn: record.lsn,
                    size: bytes.len() as u32,
                },
            );
            offset += bytes.len() as u64;
        }
        new_file.sync_data()?;
        let old_path = state.path.clone();
        state.file = Arc::new(new_file);
        state.path = new_path;
        state.generation = new_generation;
        state.file_len = offset;
        state.offsets = new_offsets;
        state.garbage_bytes = 0;
        state.live_bytes = offset;
        self.cache.invalidate_collection(collection.uid);
        write_meta(
            &dir,
            CollectionMeta {
                applied_lsn: state.applied_lsn,
                next_docid: state.next_docid,
                generation: new_generation,
            },
        )?;
        drop(state);
        let _ = fs::remove_file(&old_path);
        self.metrics.add("compactions", 1);
        self.checkpoint_locked()?;
        Ok(())
    }

    fn expire_ttl(&self) -> Result<u64> {
        let now = now_millis();
        let collections = self.catalog.read().collection_list();
        let mut deleted = 0u64;
        for collection in collections {
            let expired = {
                let state = collection.state.read();
                let mut out = BTreeSet::new();
                for index in &state.indexes {
                    if index.spec.expire_after_seconds.is_some() {
                        for id in index.expired_ids(now) {
                            out.insert(id);
                        }
                    }
                }
                out.into_iter().take(1000).collect::<Vec<_>>()
            };
            if expired.is_empty() {
                continue;
            }
            let ops: Vec<WriteOp> = expired
                .iter()
                .map(|docid| WriteOp::Delete {
                    database: collection.db.clone(),
                    collection: collection.name.clone(),
                    docid: *docid,
                })
                .collect();
            match self.write_batch(ops) {
                Ok(_) => {
                    deleted += expired.len() as u64;
                    self.metrics.add("ttl_deletes", expired.len() as u64);
                }
                Err(err) => {
                    eprintln!("storage: TTL deletion failed: {err}");
                    break;
                }
            }
        }
        Ok(deleted)
    }

    fn create_indexes(
        &self,
        collection: &Arc<CollectionShared>,
        specs: Vec<Document>,
    ) -> Result<Vec<IndexSpec>> {
        let _gate = self.write_gate.lock();
        let mut parsed = Vec::with_capacity(specs.len());
        for spec in &specs {
            parsed.push(IndexSpec::from_create_spec(spec)?);
        }
        let mut state = collection.state.write();
        let mut accepted: Vec<IndexSpec> = Vec::new();
        for spec in parsed {
            if let Some(existing) = state.indexes.iter().find(|i| i.spec.name == spec.name) {
                if existing.spec.key == spec.key
                    && existing.spec.unique == spec.unique
                    && existing.spec.sparse == spec.sparse
                {
                    accepted.push(existing.spec.clone());
                    continue;
                }
                return Err(StorageError::IndexOptionsConflict(format!(
                    "Index already exists with a different name or options: {}",
                    spec.name
                )));
            }
            let mut index = Index::new(spec.clone());
            for (id, loc) in state.offsets.clone() {
                let doc = read_doc_at(&state.file, &loc, id)?;
                index.insert_doc(id, &doc)?;
            }
            accepted.push(spec.clone());
            state.indexes.push(index);
        }
        let all_specs: Vec<IndexSpec> = state.indexes.iter().map(|i| i.spec.clone()).collect();
        drop(state);
        {
            let mut catalog = self.catalog.write();
            if let Some(entry) = catalog.entry_mut(&collection.db, &collection.name) {
                entry.index_specs = all_specs;
            }
            let snapshot = catalog.to_persisted();
            drop(catalog);
            catalog::save(&self.config.data_dir.join(CATALOG_FILE), &snapshot)?;
        }
        Ok(accepted)
    }

    fn drop_index(&self, collection: &Arc<CollectionShared>, name: &str) -> Result<()> {
        if name == "_id_" {
            return Err(StorageError::InvalidArgument(
                "cannot drop the _id index".into(),
            ));
        }
        let _gate = self.write_gate.lock();
        let mut state = collection.state.write();
        let position = state
            .indexes
            .iter()
            .position(|i| i.spec.name == name)
            .ok_or_else(|| StorageError::IndexNotFound(name.to_string()))?;
        state.indexes.remove(position);
        let all_specs: Vec<IndexSpec> = state.indexes.iter().map(|i| i.spec.clone()).collect();
        drop(state);
        {
            let mut catalog = self.catalog.write();
            if let Some(entry) = catalog.entry_mut(&collection.db, &collection.name) {
                entry.index_specs = all_specs;
            }
            let snapshot = catalog.to_persisted();
            drop(catalog);
            catalog::save(&self.config.data_dir.join(CATALOG_FILE), &snapshot)?;
        }
        Ok(())
    }
}

fn maintenance_loop(weak: Weak<StorageInner>) {
    let mut last_checkpoint = std::time::Instant::now();
    let mut last_compaction = std::time::Instant::now();
    loop {
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if inner.shutdown.load(AtomicOrdering::SeqCst) {
            break;
        }
        let interval = inner
            .config
            .checkpoint_interval_ms
            .min(inner.config.compaction_interval_ms)
            .max(50);
        {
            let mut guard = inner.wake_mutex.lock();
            let _ = inner
                .wake_cv
                .wait_for(&mut guard, Duration::from_millis(interval));
        }
        if inner.shutdown.load(AtomicOrdering::SeqCst) {
            break;
        }
        if last_checkpoint.elapsed() >= Duration::from_millis(inner.config.checkpoint_interval_ms)
            && inner.wal.is_dirty()
        {
            if let Err(err) = inner.checkpoint() {
                eprintln!("storage: checkpoint failed: {err}");
            }
            last_checkpoint = std::time::Instant::now();
        }
        if last_compaction.elapsed() >= Duration::from_millis(inner.config.compaction_interval_ms) {
            if let Err(err) = inner.compact_candidates(false) {
                eprintln!("storage: compaction failed: {err}");
            }
            last_compaction = std::time::Instant::now();
        }
        if let Err(err) = inner.expire_ttl() {
            eprintln!("storage: TTL sweep failed: {err}");
        }
    }
}

// ---------------------------------------------------------------------------
// Collection loading and recovery helpers
// ---------------------------------------------------------------------------

fn load_collection(
    storage: &Arc<StorageInner>,
    db: &str,
    name: &str,
    uid: u64,
    options: &Document,
    specs: &[IndexSpec],
) -> Result<Arc<CollectionShared>> {
    let dir = collection_dir(&storage.config.data_dir, db, name);
    fs::create_dir_all(&dir)?;
    let mut generations = list_generations(&dir)?;
    if generations.is_empty() {
        let path = data_file(&dir, 1);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;
        drop(file);
        generations.push((1, path));
    }
    generations.sort_by_key(|(gen, _)| *gen);
    let (generation, path) = generations.last().cloned().unwrap();
    let file = OpenOptions::new().read(true).write(true).open(&path)?;
    let scanner = FileScanner::new(file.try_clone()?)?;
    let mut offsets: BTreeMap<DocId, DocLoc> = BTreeMap::new();
    let mut garbage_bytes = 0u64;
    let mut live_bytes = 0u64;
    let mut max_lsn = 0u64;
    let mut max_docid = 0u64;
    let valid_len = scanner.scan(|offset, record| {
        max_lsn = max_lsn.max(record.lsn);
        max_docid = max_docid.max(record.doc_id);
        let doc_len = match &record.document {
            Some(doc) => doc.to_vec()?.len(),
            None => 0,
        };
        let size = (record::RECORD_HEADER_SIZE + record::RECORD_META_SIZE + doc_len) as u32;
        if record.kind == KIND_PUT {
            if let Some(old) = offsets.insert(
                record.doc_id,
                DocLoc {
                    offset,
                    lsn: record.lsn,
                    size,
                },
            ) {
                garbage_bytes += old.size as u64;
                live_bytes = live_bytes.saturating_sub(old.size as u64);
            }
            live_bytes += size as u64;
        } else if let Some(old) = offsets.remove(&record.doc_id) {
            garbage_bytes += old.size as u64;
            live_bytes = live_bytes.saturating_sub(old.size as u64);
        }
        Ok(())
    })?;
    if valid_len < scanner.len() {
        file.set_len(valid_len)?;
        file.sync_all()?;
    }
    let meta = read_meta(&dir)?;
    let applied_lsn = meta.map_or(0, |m| m.applied_lsn).max(max_lsn);
    let next_docid = meta
        .map_or(0, |m| m.next_docid)
        .max(max_docid.saturating_add(1))
        .max(1);
    let mut index_specs: Vec<IndexSpec> = specs.to_vec();
    if !index_specs.iter().any(|s| s.name == "_id_") {
        index_specs.push(id_index_spec());
    }
    let mut indexes: Vec<Index> = index_specs.iter().map(|s| Index::new(s.clone())).collect();
    for (id, loc) in &offsets {
        let doc = read_doc_at(&file, loc, *id)?;
        for index in &mut indexes {
            index.insert_doc(*id, &doc)?;
        }
    }
    // Clean up obsolete generations now that the current one is loaded.
    for (gen, old_path) in &generations {
        if *gen != generation {
            let _ = fs::remove_file(old_path);
        }
    }
    Ok(Arc::new(CollectionShared {
        storage: Arc::downgrade(storage),
        uid,
        db: db.to_string(),
        name: name.to_string(),
        options: options.clone(),
        state: RwLock::new(CollectionState {
            file: Arc::new(file),
            path,
            generation,
            file_len: valid_len,
            offsets,
            next_docid,
            applied_lsn,
            garbage_bytes,
            live_bytes,
            indexes,
        }),
    }))
}

fn apply_replay_op(state: &mut CollectionState, op: &WalOp, lsn: u64) -> Result<()> {
    if op.kind == KIND_PUT {
        let bson = op
            .bson
            .as_deref()
            .ok_or_else(|| StorageError::Corruption("WAL put without document".into()))?;
        let size = append_record(state, lsn, op.doc_id, KIND_PUT, Some(bson))?;
        if let Some(old) = state.offsets.insert(
            op.doc_id,
            DocLoc {
                offset: state.file_len - size as u64,
                lsn,
                size,
            },
        ) {
            state.garbage_bytes += old.size as u64;
            state.live_bytes = state.live_bytes.saturating_sub(old.size as u64);
        }
        state.live_bytes += size as u64;
    } else {
        let size = append_record(state, lsn, op.doc_id, KIND_DELETE, None)?;
        if let Some(old) = state.offsets.remove(&op.doc_id) {
            state.garbage_bytes += old.size as u64;
            state.live_bytes = state.live_bytes.saturating_sub(old.size as u64);
        }
        state.garbage_bytes += size as u64;
    }
    state.applied_lsn = state.applied_lsn.max(lsn);
    state.next_docid = state.next_docid.max(op.doc_id.saturating_add(1));
    Ok(())
}

fn rebuild_indexes(state: &mut CollectionState) -> Result<()> {
    let mut indexes: Vec<Index> = state
        .indexes
        .iter()
        .map(|index| Index::new(index.spec.clone()))
        .collect();
    for (id, loc) in state.offsets.clone() {
        let doc = read_doc_at(&state.file, &loc, id)?;
        for index in &mut indexes {
            index.insert_doc(id, &doc)?;
        }
    }
    state.indexes = indexes;
    Ok(())
}

fn append_record(
    state: &mut CollectionState,
    lsn: u64,
    docid: DocId,
    kind: u8,
    bson: Option<&[u8]>,
) -> Result<u32> {
    let bytes = record::encode_record(lsn, docid, kind, bson);
    record::pwrite_all(&state.file, &bytes, state.file_len)?;
    state.file_len += bytes.len() as u64;
    Ok(bytes.len() as u32)
}

fn read_doc_at(file: &File, loc: &DocLoc, expected: DocId) -> Result<Document> {
    let record = record::read_record_at(file, loc)?;
    if record.doc_id != expected {
        return Err(StorageError::Corruption(format!(
            "record id {} does not match locator {expected}",
            record.doc_id
        )));
    }
    if record.kind != KIND_PUT {
        return Err(StorageError::Corruption("locator points at a delete record".into()));
    }
    record
        .document
        .ok_or_else(|| StorageError::Corruption("put record missing document".into()))
}

// ---------------------------------------------------------------------------
// Metadata, ids and helpers
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
struct CollectionMeta {
    applied_lsn: u64,
    next_docid: u64,
    generation: u64,
}

fn write_meta(dir: &Path, meta: CollectionMeta) -> Result<()> {
    let payload = doc! {
        "applied_lsn" => meta.applied_lsn as i64,
        "next_docid" => meta.next_docid as i64,
        "generation" => meta.generation as i64,
    }
    .to_vec()?;
    let mut out = Vec::with_capacity(16 + payload.len());
    out.extend_from_slice(META_MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    let path = dir.join(META_FILE);
    let tmp = dir.join("meta.tmp");
    {
        use std::io::Write;
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(&out)?;
        file.sync_all()?;
    }
    catalog::replace_file(&tmp, &path)?;
    catalog::sync_parent(&path);
    Ok(())
}

fn read_meta(dir: &Path) -> Result<Option<CollectionMeta>> {
    let path = dir.join(META_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(&path)?;
    if bytes.len() < 16 || &bytes[0..8] != META_MAGIC {
        return Ok(None);
    }
    let len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    if bytes.len() != 16 + len {
        return Ok(None);
    }
    let payload = &bytes[16..];
    if crc32fast::hash(payload) != crc {
        return Ok(None);
    }
    let doc = Document::from_slice(payload)?;
    Ok(Some(CollectionMeta {
        applied_lsn: doc.get("applied_lsn").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
        next_docid: doc.get("next_docid").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
        generation: doc.get("generation").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
    }))
}

fn id_index_spec() -> IndexSpec {
    IndexSpec::from_create_spec(&doc! {
        "key" => doc! { "_id" => 1i32 },
        "name" => "_id_",
        "unique" => true,
    })
    .expect("_id index spec is valid")
}

fn duplicate_key_error(index: &Index, key: &IndexKey) -> StorageError {
    let key_doc: Document = index
        .spec
        .key
        .keys()
        .zip(key.prefix().iter())
        .map(|(field, value)| (field.to_string(), value.clone()))
        .collect();
    StorageError::Index(IndexError::DuplicateKey {
        index: index.spec.name.clone(),
        key: key_doc,
    })
}

fn ensure_document_id(document: Document) -> Result<Document> {
    match document.get("_id") {
        Some(Value::Array(_)) => Err(StorageError::InvalidArgument(
            "_id fields cannot be arrays".into(),
        )),
        Some(_) => Ok(document),
        None => {
            let mut out = Document::new();
            out.insert("_id", Value::ObjectId(ObjectId::new()));
            for (key, value) in document.into_iter() {
                out.insert(key, value);
            }
            Ok(out)
        }
    }
}

fn ensure_replacement_id(old: &Document, document: Document) -> Result<Document> {
    let old_id = old
        .get("_id")
        .ok_or_else(|| StorageError::Corruption("existing document has no _id".into()))?;
    match document.get("_id") {
        Some(Value::Array(_)) => Err(StorageError::InvalidArgument(
            "_id fields cannot be arrays".into(),
        )),
        Some(new_id) => {
            if compare_values(old_id, new_id) != Ordering::Equal {
                return Err(StorageError::InvalidArgument(
                    "the _id field is immutable".into(),
                ));
            }
            Ok(document)
        }
        None => {
            let mut out = Document::new();
            out.insert("_id", old_id.clone());
            for (key, value) in document.into_iter() {
                out.insert(key, value);
            }
            Ok(out)
        }
    }
}

fn new_uid(catalog: &CatalogState) -> u64 {
    loop {
        let bytes = ObjectId::new().into_bytes();
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&bytes[..8]);
        let uid = u64::from_le_bytes(raw);
        if uid != 0 && !catalog.databases.values().any(|c| c.values().any(|e| e.uid == uid)) {
            return uid;
        }
    }
}

fn hex_name(name: &str) -> String {
    hex::encode(name.as_bytes())
}

fn collection_dir(root: &Path, db: &str, collection: &str) -> PathBuf {
    root.join("data").join(hex_name(db)).join(hex_name(collection))
}

fn data_file(dir: &Path, generation: u64) -> PathBuf {
    dir.join(format!("data.{generation:06}.log"))
}

fn list_generations(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(rest) = name.strip_prefix("data.") {
            if let Some(number) = rest.strip_suffix(".log") {
                if let Ok(generation) = number.parse::<u64>() {
                    out.push((generation, entry.path()));
                }
            }
        }
    }
    Ok(out)
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            if let Ok(metadata) = entry.metadata() {
                if metadata.is_dir() {
                    total += dir_size(&entry.path());
                } else {
                    total += metadata.len();
                }
            }
        }
    }
    total
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod test_util;
#[cfg(test)]
mod tests;
