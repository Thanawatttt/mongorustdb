//! Durable collection/index catalog, persisted atomically as a CRC-protected
//! BSON document.

use crate::error::{Result, StorageError};
use bson::{doc, Document, Value};
use indexing::IndexSpec;
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

const MAGIC: &[u8; 8] = b"RMCAT001";
const HEADER_LEN: usize = 16;

#[derive(Clone, Debug)]
pub struct CatalogCollection {
    pub uid: u64,
    pub options: Document,
    pub indexes: Vec<IndexSpec>,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub databases: BTreeMap<String, BTreeMap<String, CatalogCollection>>,
}

#[allow(dead_code)]
impl Catalog {
    pub fn get(&self, db: &str, collection: &str) -> Option<&CatalogCollection> {
        self.databases.get(db).and_then(|c| c.get(collection))
    }

    pub fn get_mut(&mut self, db: &str, collection: &str) -> Option<&mut CatalogCollection> {
        self.databases
            .get_mut(db)
            .and_then(|c| c.get_mut(collection))
    }

    pub fn insert(&mut self, db: &str, collection: &str, entry: CatalogCollection) {
        self.databases
            .entry(db.to_string())
            .or_default()
            .insert(collection.to_string(), entry);
    }

    pub fn remove(&mut self, db: &str, collection: &str) -> Option<CatalogCollection> {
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

    pub fn remove_database(&mut self, db: &str) -> BTreeMap<String, CatalogCollection> {
        self.databases.remove(db).unwrap_or_default()
    }

    pub fn by_uid(&self, uid: u64) -> Option<(&str, &str, &CatalogCollection)> {
        for (db, collections) in &self.databases {
            for (name, entry) in collections {
                if entry.uid == uid {
                    return Some((db, name, entry));
                }
            }
        }
        None
    }

    pub fn to_document(&self) -> Document {
        let mut databases = Vec::new();
        for (db_name, collections) in &self.databases {
            let mut colls = Vec::new();
            for (coll_name, entry) in collections {
                let indexes: Vec<Value> = entry
                    .indexes
                    .iter()
                    .map(|spec| Value::Document(spec.to_document()))
                    .collect();
                colls.push(Value::Document(doc! {
                    "name" => coll_name.clone(),
                    "uid" => entry.uid as i64,
                    "options" => entry.options.clone(),
                    "indexes" => Value::Array(indexes),
                }));
            }
            databases.push(Value::Document(doc! {
                "name" => db_name.clone(),
                "collections" => Value::Array(colls),
            }));
        }
        doc! {
            "version" => 1i32,
            "databases" => Value::Array(databases),
        }
    }

    pub fn from_document(doc: &Document) -> Result<Catalog> {
        let mut catalog = Catalog::default();
        let databases = doc
            .get("databases")
            .and_then(|v| v.as_array())
            .ok_or_else(|| StorageError::Catalog("missing databases array".into()))?;
        for db_value in databases {
            let db = db_value
                .as_document()
                .ok_or_else(|| StorageError::Catalog("invalid database entry".into()))?;
            let db_name = db
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| StorageError::Catalog("database missing name".into()))?
                .to_string();
            let colls = db
                .get("collections")
                .and_then(|v| v.as_array())
                .ok_or_else(|| StorageError::Catalog("database missing collections".into()))?;
            for coll_value in colls {
                let coll = coll_value
                    .as_document()
                    .ok_or_else(|| StorageError::Catalog("invalid collection entry".into()))?;
                let coll_name = coll
                    .get("name")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| StorageError::Catalog("collection missing name".into()))?
                    .to_string();
                let uid = coll
                    .get("uid")
                    .and_then(|v| v.as_i64())
                    .ok_or_else(|| StorageError::Catalog("collection missing uid".into()))?
                    as u64;
                let options = coll
                    .get("options")
                    .and_then(|v| v.as_document())
                    .cloned()
                    .unwrap_or_default();
                let mut indexes = Vec::new();
                if let Some(index_values) = coll.get("indexes").and_then(|v| v.as_array()) {
                    for index_value in index_values {
                        let spec_doc = index_value.as_document().ok_or_else(|| {
                            StorageError::Catalog("invalid index entry".into())
                        })?;
                        let spec = IndexSpec::from_create_spec(spec_doc)?;
                        indexes.push(spec);
                    }
                }
                catalog.insert(
                    &db_name,
                    &coll_name,
                    CatalogCollection {
                        uid,
                        options,
                        indexes,
                    },
                );
            }
        }
        Ok(catalog)
    }
}

pub fn load(path: &Path) -> Result<Catalog> {
    if !path.exists() {
        return Ok(Catalog::default());
    }
    let bytes = fs::read(path)?;
    if bytes.len() < HEADER_LEN {
        return Err(StorageError::Catalog("catalog file is too short".into()));
    }
    if &bytes[0..8] != MAGIC {
        return Err(StorageError::Catalog("invalid catalog magic".into()));
    }
    let payload_len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    if bytes.len() != HEADER_LEN + payload_len {
        return Err(StorageError::Catalog("catalog length mismatch".into()));
    }
    let payload = &bytes[HEADER_LEN..];
    if crc32fast::hash(payload) != crc {
        return Err(StorageError::Catalog("catalog checksum mismatch".into()));
    }
    let doc = Document::from_slice(payload)?;
    Catalog::from_document(&doc)
}

pub fn save(path: &Path, catalog: &Catalog) -> Result<()> {
    let payload = catalog.to_document().to_vec()?;
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);

    let tmp = path.with_extension("tmp");
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(&out)?;
        file.sync_all()?;
    }
    replace_file(&tmp, path)?;
    sync_parent(path);
    Ok(())
}

pub fn replace_file(tmp: &Path, target: &Path) -> Result<()> {
    match fs::rename(tmp, target) {
        Ok(()) => Ok(()),
        Err(err) if cfg!(windows) => {
            // Windows can refuse to replace an existing file if another handle
            // is open; fall back to a best-effort replacement.
            let _ = fs::remove_file(target);
            fs::rename(tmp, target).map_err(|_| StorageError::Io(err))
        }
        Err(err) => Err(StorageError::Io(err)),
    }
}

pub fn sync_parent(path: &Path) {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use crate::test_util::TestDir;

    #[test]
    fn roundtrip_catalog() {
        let dir = TestDir::new();
        let path = dir.path().join("catalog.bin");
        let mut catalog = Catalog::default();
        let spec = IndexSpec::from_create_spec(&doc! {
            "key" => doc! { "_id" => 1i32 },
            "name" => "_id_",
            "unique" => true,
        })
        .unwrap();
        catalog.insert(
            "shop",
            "widgets",
            CatalogCollection {
                uid: 42,
                options: doc! { "capped" => false },
                indexes: vec![spec],
            },
        );
        save(&path, &catalog).unwrap();
        let loaded = load(&path).unwrap();
        let entry = loaded.get("shop", "widgets").unwrap();
        assert_eq!(entry.uid, 42);
        assert_eq!(entry.indexes.len(), 1);
        assert_eq!(entry.indexes[0].name, "_id_");
        assert!(entry.indexes[0].unique);
    }

    #[test]
    fn corrupt_catalog_is_rejected() {
        let dir = TestDir::new();
        let path = dir.path().join("catalog.bin");
        save(&path, &Catalog::default()).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        assert!(load(&path).is_err());
    }
}
