use bson::Document;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A clonable handle to a monotonic unsigned counter.
///
/// Addition saturates at `u64::MAX` rather than wrapping to zero. Clones refer
/// to the same atomic value.
#[derive(Clone, Debug)]
pub struct Counter {
    value: Arc<AtomicU64>,
}

impl Counter {
    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }

    pub fn increment(&self) {
        self.add(1);
    }

    pub fn add(&self, amount: u64) {
        // A compare-exchange loop avoids the wraparound behaviour of fetch_add.
        let mut current = self.value.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_add(amount);
            match self.value.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

/// A thread-safe registry of named counters.
///
/// Cloning the registry clones its handle, not its contents: all clones observe
/// and update the same counters. Snapshots are ordered by counter name.
#[derive(Clone, Debug, Default)]
pub struct CounterRegistry {
    counters: Arc<RwLock<BTreeMap<String, Counter>>>,
}

impl CounterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the named counter, creating it with value zero if necessary.
    pub fn counter(&self, name: impl Into<String>) -> Counter {
        let name = name.into();
        if let Some(counter) = self.counters.read().get(&name) {
            return counter.clone();
        }
        self.counters
            .write()
            .entry(name)
            .or_insert_with(|| Counter {
                value: Arc::new(AtomicU64::new(0)),
            })
            .clone()
    }

    pub fn get(&self, name: &str) -> u64 {
        self.counters
            .read()
            .get(name)
            .map_or(0, Counter::get)
    }

    pub fn increment(&self, name: &str) {
        self.add(name, 1);
    }

    pub fn add(&self, name: &str, amount: u64) {
        // Avoid allocating a String for counters which already exist.
        if let Some(counter) = self.counters.read().get(name) {
            counter.add(amount);
            return;
        }
        self.counter(name).add(amount);
    }

    pub fn len(&self) -> usize {
        self.counters.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.counters.read().is_empty()
    }

    pub fn snapshot(&self) -> BTreeMap<String, u64> {
        self.counters
            .read()
            .iter()
            .map(|(name, counter)| (name.clone(), counter.get()))
            .collect()
    }

    /// Return a flat BSON document. Counter names are preserved verbatim,
    /// including dots; nesting them is the responsibility of the command layer.
    pub fn to_document(&self) -> Document {
        let mut document = Document::new();
        for (name, value) in self.snapshot() {
            document.insert(name, u64_value(value));
        }
        document
    }
}

pub(crate) fn u64_value(value: u64) -> bson::Value {
    bson::Value::Int64(i64::try_from(value).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn missing_counters_read_as_zero_and_snapshot_is_ordered() {
        let registry = CounterRegistry::new();
        assert_eq!(registry.get("missing"), 0);
        assert!(registry.is_empty());

        registry.add("z", 2);
        registry.increment("a");
        assert_eq!(registry.counter("z").get(), 2);
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.snapshot().keys().collect::<Vec<_>>(), ["a", "z"]);
        assert_eq!(registry.to_document().get("z"), Some(&bson::Value::Int64(2)));
    }

    #[test]
    fn cloned_registries_and_counters_share_values() {
        let registry = CounterRegistry::new();
        let clone = registry.clone();
        let counter = registry.counter("requests");
        clone.add("requests", 4);
        counter.increment();

        assert_eq!(registry.get("requests"), 5);
        assert_eq!(counter.get(), 5);
    }

    #[test]
    fn addition_saturates_instead_of_wrapping() {
        let counter = CounterRegistry::new().counter("bytes");
        counter.add(u64::MAX);
        counter.add(1);
        assert_eq!(counter.get(), u64::MAX);
    }

    #[test]
    fn concurrent_updates_are_not_lost() {
        let registry = CounterRegistry::new();
        let counter = registry.counter("operations");
        let mut threads = Vec::new();
        for _ in 0..4 {
            let registry = registry.clone();
            let counter = counter.clone();
            threads.push(thread::spawn(move || {
                for _ in 0..1_000 {
                    counter.increment();
                    registry.increment("operations");
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(registry.get("operations"), 8_000);
    }

    #[test]
    fn empty_document_is_a_document() {
        assert_eq!(CounterRegistry::new().to_document(), bson::doc! {});
    }
}
