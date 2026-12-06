//! Builders for the MongoDB diagnostic reply documents.
//!
//! Every builder is pure: it takes a plain snapshot of values and returns a
//! BSON document. Callers decide when to sample.

use crate::counters::u64_value;
use bson::{doc, Document, Value};

/// Connection counts as reported in `serverStatus.connections`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionSummary {
    pub current: u64,
    pub available: u64,
    pub total_created: u64,
}

impl ConnectionSummary {
    pub fn to_document(&self) -> Document {
        doc! {
            "current" => u64_value(self.current),
            "available" => u64_value(self.available),
            "totalCreated" => u64_value(self.total_created),
        }
    }
}

/// Per-operation counters as reported in `serverStatus.opcounters`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OpCounters {
    pub insert: u64,
    pub query: u64,
    pub update: u64,
    pub delete: u64,
    pub get_more: u64,
    pub command: u64,
}

impl OpCounters {
    pub fn to_document(&self) -> Document {
        doc! {
            "insert" => u64_value(self.insert),
            "query" => u64_value(self.query),
            "update" => u64_value(self.update),
            "delete" => u64_value(self.delete),
            "getmore" => u64_value(self.get_more),
            "command" => u64_value(self.command),
        }
    }
}

/// Memory usage in bytes as reported in `serverStatus.mem`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemorySummary {
    pub resident: u64,
    pub virtual_bytes: u64,
    pub supported: bool,
}

impl MemorySummary {
    pub fn to_document(&self) -> Document {
        doc! {
            "resident" => u64_value(self.resident),
            "virtual" => u64_value(self.virtual_bytes),
            "supported" => self.supported,
        }
    }
}

/// Inputs for a `serverStatus` reply.
#[derive(Clone, Debug)]
pub struct ServerStatusInput {
    pub host: String,
    pub version: String,
    pub process: String,
    pub pid: u64,
    pub uptime_seconds: u64,
    pub local_time_ms: i64,
    pub connections: ConnectionSummary,
    pub op_counters: OpCounters,
    pub memory: MemorySummary,
    pub logical_session_timeout_minutes: Option<i64>,
    pub storage_engine: String,
}

impl Default for ServerStatusInput {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            process: "mongod".into(),
            pid: std::process::id() as u64,
            uptime_seconds: 0,
            local_time_ms: 0,
            connections: ConnectionSummary::default(),
            op_counters: OpCounters::default(),
            memory: MemorySummary::default(),
            logical_session_timeout_minutes: Some(30),
            storage_engine: "rust-btree".into(),
        }
    }
}

/// Render a `serverStatus` document.
pub fn server_status(input: &ServerStatusInput) -> Document {
    let uptime_millis = input.uptime_seconds.saturating_mul(1_000);
    let mut document = doc! {
        "host" => input.host.clone(),
        "version" => input.version.clone(),
        "process" => input.process.clone(),
        "pid" => u64_value(input.pid),
        "uptime" => u64_value(input.uptime_seconds),
        "uptimeMillis" => u64_value(uptime_millis),
        "localTime" => Value::DateTime(input.local_time_ms),
        "connections" => input.connections.to_document(),
        "opcounters" => input.op_counters.to_document(),
        "mem" => input.memory.to_document(),
        "storageEngine" => doc! {
            "name" => input.storage_engine.clone(),
            "supportsCommittedReads" => true,
            "supportsSnapshotReadConcern" => true,
            "persistent" => true,
        },
        "ok" => 1.0f64,
    };
    if let Some(minutes) = input.logical_session_timeout_minutes {
        document.insert("logicalSessionTimeoutMinutes", Value::Int32(minutes as i32));
    }
    document
}

/// Inputs for a `dbStats` reply. Sizes are in bytes, unscaled.
#[derive(Clone, Debug, Default)]
pub struct DbStatsInput {
    pub db: String,
    pub collections: u64,
    pub views: u64,
    pub objects: u64,
    pub data_size: u64,
    pub storage_size: u64,
    pub free_storage_size: u64,
    pub indexes: u64,
    pub index_size: u64,
    pub fs_used_size: u64,
    pub fs_total_size: u64,
    pub scale_factor: f64,
}

fn scaled(bytes: u64, scale: f64) -> Value {
    if scale <= 0.0 || scale == 1.0 {
        Value::Double(bytes as f64)
    } else {
        Value::Double(bytes as f64 / scale)
    }
}

fn average(total: u64, count: u64) -> Value {
    if count == 0 {
        Value::Double(0.0)
    } else {
        Value::Double(total as f64 / count as f64)
    }
}

/// Render a `dbStats` document.
pub fn db_stats(input: &DbStatsInput) -> Document {
    let scale = if input.scale_factor > 0.0 {
        input.scale_factor
    } else {
        1.0
    };
    let total_size = input.data_size.saturating_add(input.index_size);
    doc! {
        "db" => input.db.clone(),
        "collections" => u64_value(input.collections),
        "views" => u64_value(input.views),
        "objects" => u64_value(input.objects),
        "avgObjSize" => average(input.data_size, input.objects),
        "dataSize" => scaled(input.data_size, scale),
        "storageSize" => scaled(input.storage_size, scale),
        "freeStorageSize" => scaled(input.free_storage_size, scale),
        "indexes" => u64_value(input.indexes),
        "indexSize" => scaled(input.index_size, scale),
        "totalSize" => scaled(total_size, scale),
        "scaleFactor" => scale,
        "fsUsedSize" => scaled(input.fs_used_size, scale),
        "fsTotalSize" => scaled(input.fs_total_size, scale),
        "ok" => 1.0f64,
    }
}

/// Inputs for a `collStats` reply. Sizes are in bytes, unscaled.
#[derive(Clone, Debug, Default)]
pub struct CollStatsInput {
    pub namespace: String,
    pub count: u64,
    pub size: u64,
    pub storage_size: u64,
    pub free_storage_size: u64,
    pub capped: bool,
    pub index_sizes: Vec<(String, u64)>,
    pub scale_factor: f64,
}

/// Render a `collStats` document.
pub fn coll_stats(input: &CollStatsInput) -> Document {
    let scale = if input.scale_factor > 0.0 {
        input.scale_factor
    } else {
        1.0
    };
    let total_index_size: u64 = input
        .index_sizes
        .iter()
        .map(|(_, size)| *size)
        .fold(0u64, u64::saturating_add);
    let mut index_sizes = Document::new();
    for (name, size) in &input.index_sizes {
        index_sizes.insert(name.clone(), scaled(*size, scale));
    }
    doc! {
        "ns" => input.namespace.clone(),
        "size" => scaled(input.size, scale),
        "count" => u64_value(input.count),
        "avgObjSize" => average(input.size, input.count),
        "storageSize" => scaled(input.storage_size, scale),
        "freeStorageSize" => scaled(input.free_storage_size, scale),
        "capped" => input.capped,
        "nindexes" => u64_value(input.index_sizes.len() as u64),
        "indexSizes" => Value::Document(index_sizes),
        "totalIndexSize" => scaled(total_index_size, scale),
        "scaleFactor" => scale,
        "ok" => 1.0f64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_status_has_required_fields_without_a_replica_set() {
        let input = ServerStatusInput {
            uptime_seconds: 7,
            local_time_ms: 1_700_000_000_000,
            connections: ConnectionSummary {
                current: 2,
                available: 100,
                total_created: 5,
            },
            op_counters: OpCounters {
                insert: 1,
                query: 2,
                update: 3,
                delete: 4,
                get_more: 5,
                command: 6,
            },
            ..ServerStatusInput::default()
        };
        let status = server_status(&input);
        assert_eq!(status.get("ok"), Some(&Value::Double(1.0)));
        assert_eq!(status.get("uptime"), Some(&Value::Int64(7)));
        assert_eq!(status.get("uptimeMillis"), Some(&Value::Int64(7_000)));
        assert_eq!(
            status.get("localTime"),
            Some(&Value::DateTime(1_700_000_000_000))
        );
        assert!(!status.contains_key("setName"));
        assert!(!status.contains_key("hosts"));
        assert_eq!(
            status.get("logicalSessionTimeoutMinutes"),
            Some(&Value::Int32(30))
        );

        let Value::Document(connections) = status.get("connections").unwrap() else {
            panic!("connections must be a document");
        };
        assert_eq!(connections.get("totalCreated"), Some(&Value::Int64(5)));

        let Value::Document(opcounters) = status.get("opcounters").unwrap() else {
            panic!("opcounters must be a document");
        };
        assert_eq!(opcounters.get("getmore"), Some(&Value::Int64(5)));
    }

    #[test]
    fn server_status_omits_session_timeout_when_disabled() {
        let input = ServerStatusInput {
            logical_session_timeout_minutes: None,
            ..ServerStatusInput::default()
        };
        assert!(!server_status(&input).contains_key("logicalSessionTimeoutMinutes"));
    }

    #[test]
    fn db_stats_applies_scale_and_reports_totals() {
        let input = DbStatsInput {
            db: "app".into(),
            collections: 2,
            views: 0,
            objects: 4,
            data_size: 4_000,
            storage_size: 8_000,
            free_storage_size: 1_000,
            indexes: 3,
            index_size: 2_000,
            fs_used_size: 100_000,
            fs_total_size: 1_000_000,
            scale_factor: 1_000.0,
        };
        let stats = db_stats(&input);
        assert_eq!(stats.get("db"), Some(&Value::String("app".into())));
        assert_eq!(stats.get("objects"), Some(&Value::Int64(4)));
        assert_eq!(stats.get("avgObjSize"), Some(&Value::Double(1_000.0)));
        assert_eq!(stats.get("dataSize"), Some(&Value::Double(4.0)));
        assert_eq!(stats.get("storageSize"), Some(&Value::Double(8.0)));
        assert_eq!(stats.get("indexSize"), Some(&Value::Double(2.0)));
        assert_eq!(stats.get("totalSize"), Some(&Value::Double(6.0)));
        assert_eq!(stats.get("scaleFactor"), Some(&Value::Double(1_000.0)));
        assert_eq!(stats.get("ok"), Some(&Value::Double(1.0)));
    }

    #[test]
    fn db_stats_with_no_objects_has_zero_average() {
        let stats = db_stats(&DbStatsInput {
            db: "empty".into(),
            ..DbStatsInput::default()
        });
        assert_eq!(stats.get("avgObjSize"), Some(&Value::Double(0.0)));
        assert_eq!(stats.get("totalSize"), Some(&Value::Double(0.0)));
    }

    #[test]
    fn coll_stats_lists_each_index_and_sums_sizes() {
        let input = CollStatsInput {
            namespace: "app.users".into(),
            count: 10,
            size: 500,
            storage_size: 2_000,
            free_storage_size: 100,
            capped: false,
            index_sizes: vec![("_id_".into(), 128), ("email_1".into(), 256)],
            scale_factor: 1.0,
        };
        let stats = coll_stats(&input);
        assert_eq!(stats.get("ns"), Some(&Value::String("app.users".into())));
        assert_eq!(stats.get("count"), Some(&Value::Int64(10)));
        assert_eq!(stats.get("nindexes"), Some(&Value::Int64(2)));
        assert_eq!(stats.get("totalIndexSize"), Some(&Value::Double(384.0)));
        assert_eq!(stats.get("avgObjSize"), Some(&Value::Double(50.0)));
        let Value::Document(index_sizes) = stats.get("indexSizes").unwrap() else {
            panic!("indexSizes must be a document");
        };
        assert_eq!(index_sizes.get("email_1"), Some(&Value::Double(256.0)));
    }

    #[test]
    fn coll_stats_with_no_indexes_has_empty_sizes() {
        let stats = coll_stats(&CollStatsInput {
            namespace: "app.empty".into(),
            ..CollStatsInput::default()
        });
        assert_eq!(stats.get("nindexes"), Some(&Value::Int64(0)));
        assert_eq!(stats.get("totalIndexSize"), Some(&Value::Double(0.0)));
    }
}
