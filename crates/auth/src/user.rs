use crate::error::AuthError;
use crate::rbac::role_privileges;
use crate::scram::{derive_credentials, Mechanism};
use bson::{doc, Binary, Document, Value};
use parking_lot::RwLock;
use rand::RngCore;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A role granted to a user, optionally scoped to another database.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Role {
    pub role: String,
    pub db: String,
}

impl Role {
    pub fn new(role: impl Into<String>, db: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            db: db.into(),
        }
    }

    pub fn to_document(&self) -> Document {
        doc! { "role" => self.role.clone(), "db" => self.db.clone() }
    }

    pub fn from_document(document: &Document) -> Result<Self, AuthError> {
        let role = string_field(document, "role")?;
        let db = string_field(document, "db")?;
        Ok(Self { role, db })
    }
}

/// The stored verifier for one SCRAM mechanism.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    pub salt: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
    pub iterations: u32,
}

impl Credential {
    pub fn to_document(&self) -> Document {
        doc! {
            "salt" => Value::Binary(Binary::new(0, self.salt.clone())),
            "storedKey" => Value::Binary(Binary::new(0, self.stored_key.clone())),
            "serverKey" => Value::Binary(Binary::new(0, self.server_key.clone())),
            "iterationCount" => Value::Int32(self.iterations as i32),
        }
    }

    pub fn from_document(document: &Document) -> Result<Self, AuthError> {
        let iterations = match document.get("iterationCount") {
            Some(Value::Int32(value)) if *value > 0 => *value as u32,
            Some(Value::Int64(value)) if *value > 0 && *value <= u32::MAX as i64 => {
                *value as u32
            }
            _ => {
                return Err(AuthError::InvalidArgument(
                    "iterationCount must be a positive integer".into(),
                ))
            }
        };
        Ok(Self {
            salt: binary_field(document, "salt")?,
            stored_key: binary_field(document, "storedKey")?,
            server_key: binary_field(document, "serverKey")?,
            iterations,
        })
    }
}

/// A stored user. Credentials are keyed by SCRAM mechanism name.
#[derive(Clone, Debug, PartialEq)]
pub struct User {
    pub user: String,
    pub db: String,
    pub credentials: BTreeMap<String, Credential>,
    pub roles: Vec<Role>,
    pub custom_data: Option<Document>,
}

impl User {
    pub fn id(&self) -> String {
        format!("{}.{}", self.db, self.user)
    }

    pub fn credential(&self, mechanism: Mechanism) -> Option<&Credential> {
        self.credentials.get(mechanism.name())
    }

    pub fn mechanisms(&self) -> Vec<Value> {
        self.credentials
            .keys()
            .map(|name| Value::String(name.clone()))
            .collect()
    }

    /// MongoDB-shaped `system.users` document, including verifiers.
    pub fn to_document(&self) -> Document {
        let mut credentials = Document::new();
        for (name, credential) in &self.credentials {
            credentials.insert(name.clone(), credential.to_document());
        }
        let roles: Vec<Value> = self
            .roles
            .iter()
            .map(|role| Value::Document(role.to_document()))
            .collect();
        let mut document = doc! {
            "_id" => self.id(),
            "user" => self.user.clone(),
            "db" => self.db.clone(),
            "credentials" => Value::Document(credentials),
            "roles" => roles,
        };
        if let Some(custom_data) = &self.custom_data {
            document.insert("customData", custom_data.clone());
        }
        document
    }

    /// Public projection used by `usersInfo` (never exposes verifiers).
    pub fn to_info_document(&self) -> Document {
        let roles: Vec<Value> = self
            .roles
            .iter()
            .map(|role| Value::Document(role.to_document()))
            .collect();
        let mut document = doc! {
            "_id" => self.id(),
            "userId" => self.id(),
            "user" => self.user.clone(),
            "db" => self.db.clone(),
            "roles" => roles,
            "mechanisms" => self.mechanisms(),
        };
        if let Some(custom_data) = &self.custom_data {
            document.insert("customData", custom_data.clone());
        }
        document
    }

    pub fn from_document(document: &Document) -> Result<Self, AuthError> {
        let user = string_field(document, "user")?;
        let db = string_field(document, "db")?;
        let Value::Document(credentials_doc) = document
            .get("credentials")
            .ok_or_else(|| AuthError::InvalidArgument("credentials missing".into()))?
        else {
            return Err(AuthError::InvalidArgument(
                "credentials must be a document".into(),
            ));
        };
        let mut credentials = BTreeMap::new();
        for (name, value) in credentials_doc.iter() {
            let Value::Document(credential) = value else {
                return Err(AuthError::InvalidArgument(format!(
                    "credential {name} must be a document"
                )));
            };
            credentials.insert(name.to_string(), Credential::from_document(credential)?);
        }
        if credentials.is_empty() {
            return Err(AuthError::InvalidArgument(
                "user has no credentials".into(),
            ));
        }
        let roles = match document.get("roles") {
            Some(Value::Array(roles)) => roles
                .iter()
                .map(|role| match role {
                    Value::Document(role) => Role::from_document(role),
                    _ => Err(AuthError::InvalidArgument(
                        "role must be a document".into(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
            None => Vec::new(),
            _ => {
                return Err(AuthError::InvalidArgument(
                    "roles must be an array".into(),
                ))
            }
        };
        let custom_data = match document.get("customData") {
            Some(Value::Document(custom)) => Some(custom.clone()),
            None => None,
            _ => {
                return Err(AuthError::InvalidArgument(
                    "customData must be a document".into(),
                ))
            }
        };
        Ok(Self {
            user,
            db,
            credentials,
            roles,
            custom_data,
        })
    }
}

/// Thread-safe in-memory user directory. Clones share the same storage.
#[derive(Clone, Debug, Default)]
pub struct UserStore {
    users: Arc<RwLock<BTreeMap<(String, String), User>>>,
}

impl UserStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_user(
        &self,
        db: &str,
        user: &str,
        password: &str,
        roles: Vec<Role>,
        custom_data: Option<Document>,
        mechanisms: &[Mechanism],
    ) -> Result<User, AuthError> {
        if db.is_empty() {
            return Err(AuthError::InvalidArgument("db must not be empty".into()));
        }
        if user.is_empty() {
            return Err(AuthError::InvalidArgument(
                "user must not be empty".into(),
            ));
        }
        if password.is_empty() {
            return Err(AuthError::InvalidArgument(
                "password must not be empty".into(),
            ));
        }
        for role in &roles {
            if role_privileges(&role.role, &role.db).is_none() {
                return Err(AuthError::InvalidRole(role.role.clone()));
            }
        }
        let key = (db.to_string(), user.to_string());
        if self.users.read().contains_key(&key) {
            return Err(AuthError::UserExists);
        }
        let mechanisms = if mechanisms.is_empty() {
            &[Mechanism::ScramSha1, Mechanism::ScramSha256][..]
        } else {
            mechanisms
        };
        let mut credentials = BTreeMap::new();
        for mechanism in mechanisms {
            credentials.insert(
                mechanism.name().to_string(),
                new_credential(*mechanism, user, password),
            );
        }
        let user_document = User {
            user: user.to_string(),
            db: db.to_string(),
            credentials,
            roles,
            custom_data,
        };
        let mut users = self.users.write();
        if users.contains_key(&key) {
            return Err(AuthError::UserExists);
        }
        users.insert(key, user_document.clone());
        Ok(user_document)
    }

    /// Insert a user that was previously serialized (for startup restore).
    pub fn insert_user(&self, user: User) -> Result<(), AuthError> {
        let key = (user.db.clone(), user.user.clone());
        let mut users = self.users.write();
        if users.contains_key(&key) {
            return Err(AuthError::UserExists);
        }
        users.insert(key, user);
        Ok(())
    }

    pub fn drop_user(&self, db: &str, user: &str) -> Result<(), AuthError> {
        let removed = self
            .users
            .write()
            .remove(&(db.to_string(), user.to_string()));
        removed.map(|_| ()).ok_or(AuthError::UserNotFound)
    }

    pub fn lookup(&self, db: &str, user: &str) -> Option<User> {
        self.users
            .read()
            .get(&(db.to_string(), user.to_string()))
            .cloned()
    }

    pub fn contains(&self, db: &str, user: &str) -> bool {
        self.users
            .read()
            .contains_key(&(db.to_string(), user.to_string()))
    }

    pub fn users(&self, db: &str, user_filter: Option<&str>) -> Vec<User> {
        self.users
            .read()
            .values()
            .filter(|user| user.db == db)
            .filter(|user| user_filter.map_or(true, |name| user.user == name))
            .cloned()
            .collect()
    }

    pub fn all_users(&self) -> Vec<User> {
        self.users.read().values().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.users.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.users.read().is_empty()
    }

    /// Direct password check used for tests and non-SASL administrative flows.
    /// It reuses the SCRAM verifier rather than storing plaintext.
    pub fn verify_password(&self, db: &str, user: &str, mechanism: Mechanism, password: &str) -> bool {
        let Some(user) = self.lookup(db, user) else {
            return false;
        };
        let Some(credential) = user.credential(mechanism) else {
            return false;
        };
        let derived = derive_credentials(mechanism, user_password_bytes(mechanism, &user.user, password), &credential.salt, credential.iterations);
        constant_time_eq(&derived.stored_key, &credential.stored_key)
    }
}

/// `usersInfo` reply document for one database.
pub fn users_info_document(store: &UserStore, db: &str, user_filter: Option<&str>) -> Document {
    let users: Vec<Value> = store
        .users(db, user_filter)
        .iter()
        .map(|user| Value::Document(user.to_info_document()))
        .collect();
    doc! { "users" => users, "ok" => 1.0f64 }
}

pub(crate) fn user_password_bytes(mechanism: Mechanism, user: &str, password: &str) -> Vec<u8> {
    match mechanism {
        Mechanism::ScramSha1 => {
            use md5::{Digest, Md5};
            let digest = Md5::digest(format!("{user}:mongo:{password}").as_bytes());
            let mut hex = String::with_capacity(32);
            for byte in digest {
                use std::fmt::Write;
                let _ = write!(hex, "{byte:02x}");
            }
            hex.into_bytes()
        }
        Mechanism::ScramSha256 => password.as_bytes().to_vec(),
    }
}

fn new_credential(mechanism: Mechanism, user: &str, password: &str) -> Credential {
    let mut salt = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt);
    let iterations = match mechanism {
        Mechanism::ScramSha1 => 10_000,
        Mechanism::ScramSha256 => 15_000,
    };
    let derived = derive_credentials(
        mechanism,
        user_password_bytes(mechanism, user, password),
        &salt,
        iterations,
    );
    Credential {
        salt: salt.to_vec(),
        stored_key: derived.stored_key,
        server_key: derived.server_key,
        iterations,
    }
}

fn string_field(document: &Document, key: &str) -> Result<String, AuthError> {
    match document.get(key) {
        Some(Value::String(value)) => Ok(value.clone()),
        _ => Err(AuthError::InvalidArgument(format!(
            "{key} must be a string"
        ))),
    }
}

fn binary_field(document: &Document, key: &str) -> Result<Vec<u8>, AuthError> {
    match document.get(key) {
        Some(Value::Binary(binary)) => Ok(binary.bytes.clone()),
        _ => Err(AuthError::InvalidArgument(format!(
            "{key} must be binary"
        ))),
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_both_mechanisms_by_default_and_roundtrips_documents() {
        let store = UserStore::new();
        let user = store
            .create_user(
                "app",
                "alice",
                "secret",
                vec![Role::new("readWrite", "app")],
                Some(doc! { "team" => "blue" }),
                &[],
            )
            .unwrap();
        assert_eq!(user.credentials.len(), 2);
        assert!(user.credential(Mechanism::ScramSha1).is_some());
        assert!(user.credential(Mechanism::ScramSha256).is_some());
        assert!(store.verify_password("app", "alice", Mechanism::ScramSha256, "secret"));
        assert!(!store.verify_password("app", "alice", Mechanism::ScramSha256, "wrong"));

        let document = user.to_document();
        assert_eq!(document.get("_id"), Some(&Value::String("app.alice".into())));
        let restored = User::from_document(&document).unwrap();
        assert_eq!(restored, user);

        store.insert_user(restored).unwrap_err();
        let other = UserStore::new();
        other.insert_user(User::from_document(&document).unwrap()).unwrap();
        assert_eq!(other.len(), 1);
    }

    #[test]
    fn rejects_duplicate_and_unknown_roles_and_unknown_users() {
        let store = UserStore::new();
        store
            .create_user("app", "bob", "pw", vec![], None, &[])
            .unwrap();
        assert_eq!(
            store.create_user("app", "bob", "pw", vec![], None, &[]),
            Err(AuthError::UserExists)
        );
        assert_eq!(
            store.create_user("app", "eve", "pw", vec![Role::new("nope", "app")], None, &[]),
            Err(AuthError::InvalidRole("nope".into()))
        );
        assert_eq!(store.drop_user("app", "missing"), Err(AuthError::UserNotFound));
        assert!(store.drop_user("app", "bob").is_ok());
        assert!(store.is_empty());
    }

    #[test]
    fn users_info_never_leaks_verifiers() {
        let store = UserStore::new();
        store
            .create_user("app", "carol", "pw", vec![Role::new("read", "app")], None, &[])
            .unwrap();
        let info = users_info_document(&store, "app", Some("carol"));
        let Some(Value::Array(users)) = info.get("users") else {
            panic!("users must be an array");
        };
        assert_eq!(users.len(), 1);
        let Value::Document(user) = &users[0] else {
            panic!("user must be a document");
        };
        assert!(!user.contains_key("credentials"));
        assert_eq!(user.get("user"), Some(&Value::String("carol".into())));
    }
}
