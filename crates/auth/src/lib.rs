//! Authentication and authorization for the MongoDB-compatible engine.
//!
//! Supports SCRAM-SHA-1 and SCRAM-SHA-256 exactly as MongoDB derives them:
//! SCRAM-SHA-1 hashes `md5("<user>:mongo:<password>")`, SCRAM-SHA-256 hashes
//! the password bytes. Users are stored in the same shape as
//! `admin.system.users` so the server can persist them through the normal
//! storage engine.

pub mod error;
pub mod rbac;
pub mod scram;
pub mod user;

pub use error::AuthError;
pub use rbac::{authorize, role_privileges, Action, Privilege, Resource};
pub use scram::{Authenticator, Mechanism, SaslReply};
pub use user::{users_info_document, Credential, Role, User, UserStore};
