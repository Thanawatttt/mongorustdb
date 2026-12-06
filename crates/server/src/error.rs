use bson::{doc, Document};
use std::fmt;

/// A MongoDB command error with the code/codeName pair drivers expect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandError {
    pub code: i32,
    pub code_name: &'static str,
    pub message: String,
}

impl CommandError {
    pub fn new(code: i32, code_name: &'static str, message: impl Into<String>) -> Self {
        Self {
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

    pub fn command_not_found(name: &str) -> Self {
        Self::new(59, "CommandNotFound", format!("no such command: '{name}'"))
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(13, "Unauthorized", message)
    }

    pub fn namespace_not_found(name: &str) -> Self {
        Self::new(26, "NamespaceNotFound", format!("ns not found: {name}"))
    }

    pub fn duplicate_key(message: impl Into<String>) -> Self {
        Self::new(11000, "DuplicateKey", message)
    }

    pub fn illegal_operation(message: impl Into<String>) -> Self {
        Self::new(20, "IllegalOperation", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(6, "InternalError", message)
    }

    pub fn to_document(&self) -> Document {
        doc! {
            "ok" => 0.0f64,
            "errmsg" => self.message.clone(),
            "code" => self.code,
            "codeName" => self.code_name,
        }
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for CommandError {}

impl From<storage::Error> for CommandError {
    fn from(error: storage::Error) -> Self {
        Self::new(error.code(), error.code_name(), error.message())
    }
}

impl From<query_engine::QueryError> for CommandError {
    fn from(error: query_engine::QueryError) -> Self {
        Self::new(error.code, error.code_name, error.message)
    }
}

impl From<auth::AuthError> for CommandError {
    fn from(error: auth::AuthError) -> Self {
        match error {
            auth::AuthError::UserNotFound => Self::new(11, "UserNotFound", "User not found"),
            auth::AuthError::UserExists => {
                Self::new(51003, "Location51003", "User already exists")
            }
            auth::AuthError::AuthenticationFailed => {
                Self::new(18, "AuthenticationFailed", "Authentication failed.")
            }
            auth::AuthError::ConversationNotFound => {
                Self::new(18, "AuthenticationFailed", "No such SASL conversation")
            }
            auth::AuthError::UnsupportedMechanism(mechanism) => Self::new(
                2,
                "BadValue",
                format!("Unsupported authentication mechanism: {mechanism}"),
            ),
            auth::AuthError::Protocol(message) => Self::new(18, "AuthenticationFailed", message),
            auth::AuthError::InvalidRole(role) => {
                Self::new(2, "BadValue", format!("Unknown role: {role}"))
            }
            auth::AuthError::InvalidArgument(message) => Self::bad_value(message),
            auth::AuthError::AuthorizationFailed => Self::new(
                13,
                "Unauthorized",
                "not authorized on the requested resource",
            ),
        }
    }
}
