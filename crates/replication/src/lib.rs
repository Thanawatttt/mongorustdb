//! Oplog and change-stream support.
//!
//! The oplog is a normal engine collection (`local.oplog.rs`); this crate owns
//! the entry format, change-event rendering and resume tokens. The server is
//! responsible for appending entries through storage and feeding them to
//! [`ChangeStreamCursor`].

pub mod change;
pub mod oplog;

pub use change::{ChangeStreamCursor, ChangeStreamOptions, FullDocumentOption, ResumeToken};
pub use oplog::{
    Namespace, OplogEntry, Operation, OPLOG_COLLECTION, OPLOG_DB, OPLOG_NAMESPACE,
};
