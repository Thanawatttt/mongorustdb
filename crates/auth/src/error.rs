use std::fmt;

/// Authentication and authorization failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthError {
    UserNotFound,
    UserExists,
    AuthenticationFailed,
    ConversationNotFound,
    UnsupportedMechanism(String),
    Protocol(String),
    InvalidRole(String),
    InvalidArgument(String),
    AuthorizationFailed,
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AuthError::UserNotFound => write!(f, "User not found"),
            AuthError::UserExists => write!(f, "User already exists"),
            AuthError::AuthenticationFailed => write!(f, "Authentication failed"),
            AuthError::ConversationNotFound => write!(f, "No such SASL conversation"),
            AuthError::UnsupportedMechanism(mechanism) => {
                write!(f, "Unsupported authentication mechanism: {mechanism}")
            }
            AuthError::Protocol(message) => write!(f, "SASL protocol error: {message}"),
            AuthError::InvalidRole(role) => write!(f, "Unknown role: {role}"),
            AuthError::InvalidArgument(message) => write!(f, "Invalid argument: {message}"),
            AuthError::AuthorizationFailed => write!(f, "not authorized"),
        }
    }
}

impl std::error::Error for AuthError {}
