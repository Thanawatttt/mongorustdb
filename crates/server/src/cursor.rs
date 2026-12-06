use bson::{doc, Document};
use parking_lot::Mutex;
use replication::ChangeStreamCursor;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};

/// A server cursor. Static cursors drain a materialized result; change-stream
/// cursors poll the oplog on every `getMore`.
#[derive(Debug)]
pub struct Cursor {
    pub id: i64,
    pub db: String,
    pub namespace: String,
    pub collection: String,
    pub batch_size: usize,
    pub kind: CursorKind,
    pub created_ms: i64,
}

#[derive(Debug)]
pub enum CursorKind {
    Static { remaining: VecDeque<Document> },
    ChangeStream { stream: ChangeStreamCursor },
}

impl Cursor {
    pub fn is_change_stream(&self) -> bool {
        matches!(self.kind, CursorKind::ChangeStream { .. })
    }

    pub fn next_batch(&mut self, max: usize) -> Vec<Document> {
        match &mut self.kind {
            CursorKind::Static { remaining } => {
                let take = max.min(remaining.len());
                remaining.drain(..take).collect()
            }
            CursorKind::ChangeStream { stream } => stream.next_batch(max),
        }
    }

    pub fn remaining(&self) -> usize {
        match &self.kind {
            CursorKind::Static { remaining } => remaining.len(),
            CursorKind::ChangeStream { stream } => stream.pending(),
        }
    }

    pub fn reply_document(&self, batch: Vec<Document>) -> Document {
        let mut cursor = doc! {
            "id" => self.id,
            "ns" => self.namespace.clone(),
        };
        if self.is_change_stream() {
            cursor.insert("nextBatch", batch);
            if let CursorKind::ChangeStream { stream } = &self.kind {
                if let Some(token) = stream.post_batch_resume_token() {
                    cursor.insert("postBatchResumeToken", token);
                }
            }
        } else {
            cursor.insert("nextBatch", batch);
        }
        doc! { "cursor" => cursor, "ok" => 1.0f64 }
    }
}

/// Global cursor table shared by all connections.
#[derive(Debug, Default)]
pub struct CursorRegistry {
    cursors: Mutex<HashMap<i64, Cursor>>,
    next_id: AtomicI64,
}

impl CursorRegistry {
    pub fn new() -> Self {
        Self {
            cursors: Mutex::new(HashMap::new()),
            next_id: AtomicI64::new(1),
        }
    }

    pub fn allocate_id(&self) -> i64 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id > 0 && !self.cursors.lock().contains_key(&id) {
                return id;
            }
        }
    }

    pub fn insert(&self, cursor: Cursor) -> i64 {
        let id = cursor.id;
        self.cursors.lock().insert(id, cursor);
        id
    }

    pub fn take(&self, id: i64) -> Option<Cursor> {
        self.cursors.lock().remove(&id)
    }

    pub fn put_back(&self, cursor: Cursor) {
        self.cursors.lock().insert(cursor.id, cursor);
    }

    pub fn remove(&self, id: i64) -> bool {
        self.cursors.lock().remove(&id).is_some()
    }

    pub fn kill(&self, ids: &[i64]) -> (Vec<i64>, Vec<i64>) {
        let mut cursors = self.cursors.lock();
        let mut killed = Vec::new();
        let mut not_found = Vec::new();
        for id in ids {
            if cursors.remove(id).is_some() {
                killed.push(*id);
            } else {
                not_found.push(*id);
            }
        }
        (killed, not_found)
    }

    pub fn len(&self) -> usize {
        self.cursors.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.cursors.lock().is_empty()
    }

    pub fn clear(&self) {
        self.cursors.lock().clear();
    }
}
