use super::*;
use crate::test_util::TestDir;
use bson::{bson, doc};
use std::sync::Arc;

fn open(dir: &TestDir) -> Storage {
    Storage::open(
        StorageConfig::new(dir.path())
            .with_sync_on_commit(true)
            .with_maintenance(false),
    )
    .unwrap()
}

fn open_cached(dir: &TestDir, cache: usize) -> Storage {
    Storage::open(
        StorageConfig::new(dir.path())
            .with_cache_size(cache)
            .with_sync_on_commit(true)
            .with_maintenance(false),
    )
    .unwrap()
}

#[test]
fn metrics_are_surfaced_through_the_shared_registry() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("metrics", "docs", Document::new())
        .unwrap();
    coll.insert_document(doc! { "_id" => 1i32 }).unwrap();
    let ids = coll.scan_ids();
    coll.fetch_documents(&ids).unwrap();

    let registry = storage.metrics_registry();
    assert_eq!(registry.get("inserts"), 1);
    assert_eq!(registry.get("reads"), 1);
    assert_eq!(storage.metrics().inserts, 1);
    assert_eq!(storage.metrics().reads, 1);
}

#[test]
fn insert_read_and_reopen() {
    let dir = TestDir::new();
    let inserted;
    {
        let storage = open(&dir);
        let coll = storage
            .create_collection("shop", "widgets", Document::new())
            .unwrap();
        inserted = coll
            .insert_document(doc! { "name" => "bolt", "qty" => 5i32 })
            .unwrap();
        assert!(inserted.contains_key("_id"));
        assert_eq!(coll.count(), 1);
        let ids = coll.scan_ids();
        let docs = coll.fetch_documents(&ids).unwrap();
        assert_eq!(docs[0].1.get("name"), Some(&Value::String("bolt".into())));
        assert_eq!(storage.list_databases().len(), 1);
        assert_eq!(storage.list_collections("shop").len(), 1);
    }
    let storage = open(&dir);
    let coll = storage.collection("shop", "widgets").unwrap();
    assert_eq!(coll.count(), 1);
    let ids = coll.scan_ids();
    let docs = coll.fetch_documents(&ids).unwrap();
    assert_eq!(docs[0].1.get("_id"), inserted.get("_id"));
    assert_eq!(storage.stats().documents, 1);
}

#[test]
fn update_and_delete() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "docs", Document::new())
        .unwrap();
    let (id, _) = coll.insert_document_with_id(doc! { "n" => 1i32 }).unwrap();
    coll.replace_document(id, doc! { "n" => 2i32 }).unwrap();
    let doc = coll.get_document(id).unwrap().unwrap();
    assert_eq!(doc.get("n"), Some(&Value::Int32(2)));
    assert!(coll.delete_document(id).unwrap());
    assert!(!coll.delete_document(id).unwrap());
    assert_eq!(coll.count(), 0);
    assert_eq!(coll.stats().garbage_bytes > 0, true);
}

#[test]
fn unique_index_and_duplicate_errors() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "users", Document::new())
        .unwrap();
    coll.create_indexes(vec![doc! {
        "key" => doc! { "email" => 1i32 },
        "name" => "email_unique",
        "unique" => true,
    }])
    .unwrap();
    coll.insert_document(doc! { "email" => "a@example.com" }).unwrap();
    let err = coll
        .insert_document(doc! { "email" => "a@example.com" })
        .unwrap_err();
    assert_eq!(err.code(), 11000);
    let indexes = coll.list_indexes();
    assert_eq!(indexes.len(), 2);
    assert!(indexes.iter().any(|i| i.get("name").and_then(|v| v.as_str()) == Some("email_unique")));

    drop(storage);
    let storage = open(&dir);
    let coll = storage.collection("test", "users").unwrap();
    assert_eq!(coll.count(), 1);
    assert_eq!(coll.list_indexes().len(), 2);
}

#[test]
fn atomic_batch_rejects_duplicate_keys() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "u", Document::new())
        .unwrap();
    coll.create_indexes(vec![doc! {
        "key" => doc! { "k" => 1i32 },
        "name" => "k_unique",
        "unique" => true,
    }])
    .unwrap();
    let result = storage.write_batch(vec![
        WriteOp::Insert {
            database: "test".into(),
            collection: "u".into(),
            document: doc! { "k" => 1i32 },
        },
        WriteOp::Insert {
            database: "test".into(),
            collection: "u".into(),
            document: doc! { "k" => 1i32 },
        },
    ]);
    assert!(result.is_err());
    assert_eq!(coll.count(), 0);
}

#[test]
fn batch_is_atomic_across_collections_and_survives_crash() {
    let dir = TestDir::new();
    {
        let storage = open(&dir);
        storage
            .create_collection("test", "a", Document::new())
            .unwrap();
        storage
            .create_collection("test", "b", Document::new())
            .unwrap();
        storage
            .write_batch(vec![
                WriteOp::Insert {
                    database: "test".into(),
                    collection: "a".into(),
                    document: doc! { "x" => 1i32 },
                },
                WriteOp::Insert {
                    database: "test".into(),
                    collection: "b".into(),
                    document: doc! { "y" => 2i32 },
                },
            ])
            .unwrap();
        storage.crash();
    }
    let storage = open(&dir);
    assert_eq!(storage.collection("test", "a").unwrap().count(), 1);
    assert_eq!(storage.collection("test", "b").unwrap().count(), 1);
}

#[test]
fn crash_recovery_replays_wal_for_updates_and_deletes() {
    let dir = TestDir::new();
    {
        let storage = open(&dir);
        let coll = storage
            .create_collection("test", "c", Document::new())
            .unwrap();
        let (id1, _) = coll.insert_document_with_id(doc! { "v" => 1i32 }).unwrap();
        let (id2, _) = coll.insert_document_with_id(doc! { "v" => 2i32 }).unwrap();
        coll.replace_document(id1, doc! { "v" => 10i32 }).unwrap();
        coll.delete_document(id2).unwrap();
        storage.crash();
    }
    let storage = open(&dir);
    let coll = storage.collection("test", "c").unwrap();
    assert_eq!(coll.count(), 1);
    let docs = coll.fetch_documents(&coll.scan_ids()).unwrap();
    assert_eq!(docs[0].1.get("v"), Some(&Value::Int32(10)));
}

#[test]
fn torn_data_tail_is_truncated() {
    let dir = TestDir::new();
    {
        let storage = open(&dir);
        let coll = storage
            .create_collection("test", "t", Document::new())
            .unwrap();
        coll.insert_document(doc! { "a" => 1i32 }).unwrap();
        coll.insert_document(doc! { "a" => 2i32 }).unwrap();
    }
    let coll_dir = collection_dir(dir.path(), "test", "t");
    let generations = list_generations(&coll_dir).unwrap();
    let (_, path) = generations.last().unwrap();
    {
        use std::io::Write;
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&[9, 9, 9, 9, 9, 9, 9]).unwrap();
    }
    let storage = open(&dir);
    let coll = storage.collection("test", "t").unwrap();
    assert_eq!(coll.count(), 2);
}

#[test]
fn torn_wal_tail_is_ignored() {
    let dir = TestDir::new();
    {
        let storage = open(&dir);
        let coll = storage
            .create_collection("test", "w", Document::new())
            .unwrap();
        coll.insert_document(doc! { "a" => 1i32 }).unwrap();
        coll.insert_document(doc! { "a" => 2i32 }).unwrap();
        storage.crash();
    }
    {
        use std::io::Write;
        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.path().join(WAL_FILE))
            .unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
    }
    let storage = open(&dir);
    assert_eq!(storage.collection("test", "w").unwrap().count(), 2);
}

#[test]
fn index_planner_uses_btree_ranges() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "p", Document::new())
        .unwrap();
    coll.create_indexes(vec![doc! {
        "key" => doc! { "n" => 1i32 },
        "name" => "n_1",
    }])
    .unwrap();
    for n in 0..50i32 {
        coll.insert_document(doc! { "n" => n }).unwrap();
    }
    let filter = doc! { "n" => bson!({ "$gte" => 10i32, "$lt" => 12i32 }) };
    let ids = coll.candidate_ids(&filter);
    let docs = coll.fetch_documents(&ids).unwrap();
    let matching: Vec<_> = docs
        .into_iter()
        .filter(|(_, doc)| query_engine::matches(doc, &filter).unwrap())
        .collect();
    assert_eq!(matching.len(), 2);
    for (_, doc) in matching {
        let n = doc.get("n").unwrap().as_i64().unwrap();
        assert!((10..12).contains(&n));
    }
    let ids = coll.candidate_ids(&doc! { "$and" => bson!([doc! { "n" => bson!({ "$eq" => 7i32 }) }]) });
    assert_eq!(ids.len(), 1);
}

#[test]
fn hidden_indexes_are_maintained_and_listed() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "hidden", Document::new())
        .unwrap();
    coll.create_indexes(vec![doc! {
        "key" => doc! { "email" => 1i32 },
        "name" => "email_hidden",
        "unique" => true,
        "hidden" => true,
    }])
    .unwrap();
    coll.insert_document(doc! { "email" => "a@example.com" }).unwrap();
    assert!(coll.insert_document(doc! { "email" => "a@example.com" }).is_err());
    let index = coll
        .list_indexes()
        .into_iter()
        .find(|index| index.get("name") == Some(&Value::String("email_hidden".into())))
        .expect("hidden index listed");
    assert_eq!(index.get("hidden"), Some(&Value::Boolean(true)));
}

#[test]
fn cache_is_bounded() {
    let dir = TestDir::new();
    let storage = open_cached(&dir, 512);
    let coll = storage
        .create_collection("test", "cache", Document::new())
        .unwrap();
    for i in 0..50i64 {
        coll.insert_document(doc! { "i" => i, "pad" => "xxxxxxxxxxxxxxxx" })
            .unwrap();
    }
    let ids = coll.scan_ids();
    let _ = coll.fetch_documents(&ids).unwrap();
    let stats = storage.cache_stats();
    assert!(stats.used_bytes <= 512, "used {}", stats.used_bytes);
    assert!(stats.entries < 50);
    assert!(stats.hits + stats.misses >= 50);
}

#[test]
fn compaction_reclaims_garbage_and_preserves_data() {
    let dir = TestDir::new();
    let mut config = StorageConfig::new(dir.path())
        .with_sync_on_commit(true)
        .with_maintenance(false);
    config.compaction_min_file_bytes = 0;
    config.compaction_garbage_ratio = 0.1;
    let storage = Storage::open(config).unwrap();
    let coll = storage
        .create_collection("test", "c", Document::new())
        .unwrap();
    let (id, _) = coll.insert_document_with_id(doc! { "v" => 0i32 }).unwrap();
    for i in 1..50i32 {
        coll.replace_document(id, doc! { "v" => i }).unwrap();
    }
    assert!(coll.stats().garbage_bytes > 0);
    let compacted = storage.compact_all().unwrap();
    assert_eq!(compacted, 1);
    let stats = coll.stats();
    assert_eq!(stats.garbage_bytes, 0);
    assert_eq!(stats.count, 1);
    assert_eq!(
        coll.get_document(id).unwrap().unwrap().get("v"),
        Some(&Value::Int32(49))
    );
    drop(storage);
    let storage = open(&dir);
    let coll = storage.collection("test", "c").unwrap();
    assert_eq!(
        coll.get_document(id).unwrap().unwrap().get("v"),
        Some(&Value::Int32(49))
    );
}

#[test]
fn ttl_index_expires_documents() {
    let dir = TestDir::new();
    let storage = open(&dir);
    let coll = storage
        .create_collection("test", "ttl", Document::new())
        .unwrap();
    coll.create_indexes(vec![doc! {
        "key" => doc! { "at" => 1i32 },
        "name" => "at_ttl",
        "expireAfterSeconds" => 1i32,
    }])
    .unwrap();
    coll.insert_document(doc! { "at" => Value::DateTime(1_000) }).unwrap();
    coll.insert_document(doc! { "at" => Value::DateTime(now_millis()) }).unwrap();
    let deleted = storage.expire_ttl_now().unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(coll.count(), 1);
}

#[test]
fn concurrent_inserts_and_reads() {
    let dir = TestDir::new();
    let storage = Arc::new(open(&dir));
    let coll = storage
        .create_collection("test", "concurrent", Document::new())
        .unwrap();
    let mut handles = Vec::new();
    for t in 0..4 {
        let coll = coll.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..25i32 {
                coll.insert_document(doc! { "t" => t, "i" => i }).unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(coll.count(), 100);
    let ids = coll.scan_ids();
    let docs = coll.fetch_documents(&ids).unwrap();
    assert_eq!(docs.len(), 100);
}

#[test]
fn drop_collection_and_database() {
    let dir = TestDir::new();
    let storage = open(&dir);
    storage
        .create_collection("db1", "a", Document::new())
        .unwrap();
    storage
        .create_collection("db1", "b", Document::new())
        .unwrap();
    storage
        .create_collection("db2", "c", Document::new())
        .unwrap();
    storage.drop_collection("db1", "a").unwrap();
    assert!(storage.collection("db1", "a").is_none());
    assert_eq!(storage.drop_database("db1").unwrap(), 1);
    assert!(!storage.has_database("db1"));
    assert!(storage.has_database("db2"));
}
