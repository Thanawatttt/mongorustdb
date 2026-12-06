//! MongoDB query language semantics: matching, projection, sorting, updates.

pub mod error;
pub mod matcher;
pub mod paths;
pub mod projection;
pub mod regex_util;
pub mod sort;
pub mod update;

pub use error::{QueryError, Result};
pub use matcher::{matches, matches_value_filter};
pub use projection::apply_projection;
pub use sort::{compare_documents, parse_sort, sort_documents};
pub use update::{
    apply_update, build_upsert_document, is_replacement, UpdateOutcome,
};
