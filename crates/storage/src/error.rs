//! Storage errors with MongoDB error codes where applicable.

use std::fmt;

#[derive(Debug)]
pub enum StorageError {
    Io(std::io::Error),
    Bson(bson::Error),
    Index(indexing::IndexError),
    Query(query_engine::QueryError),
    CollectionNotFound(String),
    CollectionExists(String),
    DatabaseNotFound(String),
    DocumentNotFound(String),
    IndexNotFound(String),
    IndexOptionsConflict(String),
    Catalog(String),
    Corruption(String),
    InvalidArgument(String),
    Closed,
}

impl StorageError {
    pub fn code(&self) -> i32 {
        match self {
            StorageError::Io(_) | StorageError::Corruption(_) | StorageError::Catalog(_) => 8,
            StorageError::Bson(_) => 22,
            StorageError::Index(err) => err.code(),
            StorageError::Query(err) => err.code,
            StorageError::CollectionNotFound(_) => 26,
            StorageError::CollectionExists(_) => 48,
            StorageError::DatabaseNotFound(_) => 26,
            StorageError::DocumentNotFound(_) => 27,
            StorageError::IndexNotFound(_) => 27,
            StorageError::IndexOptionsConflict(_) => 85,
            StorageError::InvalidArgument(_) => 2,
            StorageError::Closed => 91,
        }
    }

    pub fn code_name(&self) -> &'static str {
        match self {
            StorageError::Io(_) => "HostUnreachable",
            StorageError::Bson(_) => "InvalidBSON",
            StorageError::Index(err) => err.code_name(),
            StorageError::Query(err) => err.code_name,
            StorageError::CollectionNotFound(_) | StorageError::DatabaseNotFound(_) => {
                "NamespaceNotFound"
            }
            StorageError::CollectionExists(_) => "NamespaceExists",
            StorageError::DocumentNotFound(_) => "PathNotViable",
            StorageError::IndexNotFound(_) => "IndexNotFound",
            StorageError::IndexOptionsConflict(_) => "IndexOptionsConflict",
            StorageError::Catalog(_) | StorageError::Corruption(_) => "InternalError",
            StorageError::InvalidArgument(_) => "BadValue",
            StorageError::Closed => "ShutdownInProgress",
        }
    }

    pub fn message(&self) -> String {
        match self {
            StorageError::Io(err) => format!("I/O error: {err}"),
            StorageError::Bson(err) => format!("BSON error: {err}"),
            StorageError::Index(err) => err.to_string(),
            StorageError::Query(err) => err.to_string(),
            StorageError::CollectionNotFound(name) => format!("ns not found: {name}"),
            StorageError::CollectionExists(name) => format!("collection already exists: {name}"),
            StorageError::DatabaseNotFound(name) => format!("database not found: {name}"),
            StorageError::DocumentNotFound(name) => format!("document not found: {name}"),
            StorageError::IndexNotFound(name) => {
                format!("index not found with name [{name}]")
            }
            StorageError::IndexOptionsConflict(msg) => msg.clone(),
            StorageError::Catalog(msg) => format!("catalog error: {msg}"),
            StorageError::Corruption(msg) => format!("storage corruption: {msg}"),
            StorageError::InvalidArgument(msg) => msg.clone(),
            StorageError::Closed => "storage engine is closed".to_string(),
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for StorageError {}

impl From<std::io::Error> for StorageError {
    fn from(value: std::io::Error) -> Self {
        StorageError::Io(value)
    }
}

impl From<bson::Error> for StorageError {
    fn from(value: bson::Error) -> Self {
        StorageError::Bson(value)
    }
}

impl From<indexing::IndexError> for StorageError {
    fn from(value: indexing::IndexError) -> Self {
        StorageError::Index(value)
    }
}

impl From<query_engine::QueryError> for StorageError {
    fn from(value: query_engine::QueryError) -> Self {
        StorageError::Query(value)
    }
}

pub type Result<T> = std::result::Result<T, StorageError>;
