//! Query language errors mapped to MongoDB error codes.

use std::fmt;

#[derive(Debug, Clone)]
pub struct QueryError {
    pub code: i32,
    pub code_name: &'static str,
    pub message: String,
}

impl QueryError {
    pub fn new(code: i32, code_name: &'static str, message: impl Into<String>) -> Self {
        QueryError {
            code,
            code_name,
            message: message.into(),
        }
    }

    pub fn bad_value(message: impl Into<String>) -> Self {
        Self::new(2, "BadValue", message)
    }

    pub fn failed_to_parse(message: impl Into<String>) -> Self {
        Self::new(9, "FailedToParse", message)
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(14, "TypeMismatch", message)
    }

    pub fn immutable_field(field: &str) -> Self {
        Self::new(
            66,
            "ImmutableField",
            format!("Performing an update on the path '{field}' would modify the immutable field '{field}'"),
        )
    }

    pub fn conflicting_update(path: &str, other: &str) -> Self {
        Self::new(
            40,
            "ConflictingUpdateOperators",
            format!("Updating the path '{path}' would create a conflict at '{other}'"),
        )
    }

    pub fn unknown_operator(op: &str) -> Self {
        Self::new(2, "BadValue", format!("unknown operator: {op}"))
    }

    pub fn unsupported(feature: &str) -> Self {
        Self::new(
            115,
            "CommandNotSupported",
            format!("{feature} is not supported by this server"),
        )
    }

    pub fn invalid_regex(message: impl Into<String>) -> Self {
        Self::new(51091, "InvalidRegex", message)
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code_name, self.message)
    }
}

impl std::error::Error for QueryError {}

pub type Result<T> = std::result::Result<T, QueryError>;
