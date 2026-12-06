//! Bounded document cache.
//!
//! Documents are cached by `(collection_uid, doc_id)` up to a configurable byte
//! budget. Eviction is FIFO over a deque, skipping stale entries; this keeps the
//! hot path allocation-free while strictly bounding RAM usage.

use bson::Document;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
    pub used_bytes: usize,
    pub capacity_bytes: usize,
}

#[derive(Clone)]
struct Entry {
    doc: Arc<Document>,
    size: usize,
    seq: u64,
}

#[derive(Default)]
struct Inner {
    map: HashMap<(u64, u64), Entry>,
    order: VecDeque<((u64, u64), u64)>,
    used: usize,
    seq: u64,
    hits: u64,
    misses: u64,
}

pub struct DocCache {
    capacity: usize,
    inner: Mutex<Inner>,
}

impl DocCache {
    pub fn new(capacity_bytes: usize) -> Self {
        DocCache {
            capacity: capacity_bytes,
            inner: Mutex::new(Inner::default()),
        }
    }

    pub fn get(&self, collection: u64, doc_id: u64) -> Option<Arc<Document>> {
        if self.capacity == 0 {
            return None;
        }
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.map.get(&(collection, doc_id)) {
            let doc = entry.doc.clone();
            inner.hits += 1;
            Some(doc)
        } else {
            inner.misses += 1;
            None
        }
    }

    pub fn insert(&self, collection: u64, doc_id: u64, doc: Arc<Document>) {
        if self.capacity == 0 {
            return;
        }
        let size = doc.size_hint() + 64;
        if size > self.capacity {
            return;
        }
        let mut inner = self.inner.lock();
        inner.seq += 1;
        let seq = inner.seq;
        if let Some(old) = inner.map.insert(
            (collection, doc_id),
            Entry {
                doc,
                size,
                seq,
            },
        ) {
            inner.used = inner.used.saturating_sub(old.size);
        }
        inner.used += size;
        inner.order.push_back(((collection, doc_id), seq));
        self.evict(&mut inner);
    }

    fn evict(&self, inner: &mut Inner) {
        while inner.used > self.capacity {
            let Some((key, seq)) = inner.order.pop_front() else {
                break;
            };
            if let Some(entry) = inner.map.get(&key) {
                if entry.seq == seq {
                    inner.used = inner.used.saturating_sub(entry.size);
                    inner.map.remove(&key);
                }
            }
        }
    }

    pub fn invalidate(&self, collection: u64, doc_id: u64) {
        if self.capacity == 0 {
            return;
        }
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.map.remove(&(collection, doc_id)) {
            inner.used = inner.used.saturating_sub(entry.size);
        }
    }

    pub fn invalidate_collection(&self, collection: u64) {
        if self.capacity == 0 {
            return;
        }
        let mut inner = self.inner.lock();
        let keys: Vec<(u64, u64)> = inner
            .map
            .keys()
            .filter(|(coll, _)| *coll == collection)
            .copied()
            .collect();
        for key in keys {
            if let Some(entry) = inner.map.remove(&key) {
                inner.used = inner.used.saturating_sub(entry.size);
            }
        }
    }

    #[allow(dead_code)]
    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.map.clear();
        inner.order.clear();
        inner.used = 0;
    }

    pub fn stats(&self) -> CacheStats {
        let inner = self.inner.lock();
        CacheStats {
            hits: inner.hits,
            misses: inner.misses,
            entries: inner.map.len(),
            used_bytes: inner.used,
            capacity_bytes: self.capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    #[test]
    fn evicts_to_stay_within_budget() {
        let cache = DocCache::new(400);
        for id in 0..10u64 {
            cache.insert(1, id, Arc::new(doc! { "id" => id as i64, "pad" => "xxxxxxxx" }));
        }
        let stats = cache.stats();
        assert!(stats.used_bytes <= 400, "used {} bytes", stats.used_bytes);
        assert!(stats.entries < 10);
        cache.invalidate_collection(1);
        assert_eq!(cache.stats().entries, 0);
    }

    #[test]
    fn hits_and_misses_are_tracked() {
        let cache = DocCache::new(1024);
        let doc = Arc::new(doc! { "a" => 1i32 });
        cache.insert(1, 1, doc.clone());
        assert!(cache.get(1, 1).is_some());
        assert!(cache.get(1, 2).is_none());
        let stats = cache.stats();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
    }
}
