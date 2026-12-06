//! Built-in MongoDB role privileges and command authorization.
//!
//! Custom roles are not implemented; roles named here are the only ones the
//! server accepts. Unknown roles are rejected when a user is created.

use crate::error::AuthError;
use crate::user::Role;

/// A database action the server can authorize.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Find,
    Insert,
    Update,
    Remove,
    KillCursors,
    CreateCollection,
    DropCollection,
    CreateIndex,
    DropIndex,
    ListCollections,
    ListIndexes,
    CollStats,
    DbStats,
    CreateUser,
    DropUser,
    ViewUser,
    GrantRole,
    RevokeRole,
    Any,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Find => "find",
            Action::Insert => "insert",
            Action::Update => "update",
            Action::Remove => "remove",
            Action::KillCursors => "killCursors",
            Action::CreateCollection => "createCollection",
            Action::DropCollection => "dropCollection",
            Action::CreateIndex => "createIndex",
            Action::DropIndex => "dropIndex",
            Action::ListCollections => "listCollections",
            Action::ListIndexes => "listIndexes",
            Action::CollStats => "collStats",
            Action::DbStats => "dbStats",
            Action::CreateUser => "createUser",
            Action::DropUser => "dropUser",
            Action::ViewUser => "viewUser",
            Action::GrantRole => "grantRole",
            Action::RevokeRole => "revokeRole",
            Action::Any => "anyAction",
        }
    }
}

/// A privilege resource, mirroring MongoDB's `{ db, collection }` pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resource {
    /// Applies everywhere (the `root` role).
    Cluster,
    /// Applies to every database (unused by built-in roles, supported for growth).
    AnyDatabase,
    /// Applies to one database, including all its collections.
    Database(String),
    /// Applies to exactly one collection.
    Collection { db: String, collection: String },
}

impl Resource {
    fn matches(&self, target: &Resource) -> bool {
        match (self, target) {
            (Resource::Cluster, _) => true,
            (Resource::AnyDatabase, Resource::Database(_)) => true,
            (Resource::AnyDatabase, Resource::Collection { .. }) => true,
            (Resource::Database(db), Resource::Database(target_db)) => db == target_db,
            (Resource::Database(db), Resource::Collection { db: target_db, .. }) => {
                db == target_db
            }
            (
                Resource::Collection { db, collection },
                Resource::Collection {
                    db: target_db,
                    collection: target_collection,
                },
            ) => db == target_db && collection == target_collection,
            _ => false,
        }
    }
}

/// One resource together with the actions it allows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Privilege {
    pub resource: Resource,
    pub actions: Vec<&'static str>,
}

impl Privilege {
    fn new(resource: Resource, actions: &[&'static str]) -> Self {
        Self {
            resource,
            actions: actions.to_vec(),
        }
    }
}

const READ_ACTIONS: &[&str] = &["find", "killCursors", "listCollections", "listIndexes", "collStats"];
const WRITE_ACTIONS: &[&str] = &[
    "insert",
    "update",
    "remove",
    "createCollection",
    "dropCollection",
    "createIndex",
    "dropIndex",
];
const DB_ADMIN_ACTIONS: &[&str] = &[
    "dbStats",
    "collStats",
    "listCollections",
    "listIndexes",
    "createCollection",
    "dropCollection",
    "createIndex",
    "dropIndex",
];
const USER_ADMIN_ACTIONS: &[&str] = &[
    "createUser",
    "dropUser",
    "viewUser",
    "grantRole",
    "revokeRole",
];

/// Return the privileges of a built-in role scoped to `db`, or `None` when the
/// role is not a recognized built-in.
pub fn role_privileges(role: &str, db: &str) -> Option<Vec<Privilege>> {
    let database = Resource::Database(db.to_string());
    match role {
        "read" => Some(vec![Privilege::new(database, READ_ACTIONS)]),
        "readWrite" => {
            let mut actions = Vec::from(READ_ACTIONS);
            actions.extend_from_slice(WRITE_ACTIONS);
            Some(vec![Privilege::new(database, &actions)])
        }
        "dbAdmin" => Some(vec![Privilege::new(database, DB_ADMIN_ACTIONS)]),
        "userAdmin" => Some(vec![Privilege::new(database, USER_ADMIN_ACTIONS)]),
        "root" => Some(vec![Privilege::new(Resource::Cluster, &["anyAction"])]),
        _ => None,
    }
}

/// Check whether any role grants `action` on `db` / `collection`.
///
/// `collection == None` means a database-level command (for example `dbStats`);
/// collection-scoped privileges do not satisfy it.
pub fn authorize(
    roles: &[Role],
    action: Action,
    db: &str,
    collection: Option<&str>,
) -> Result<(), AuthError> {
    let target = match collection {
        Some(collection) => Resource::Collection {
            db: db.to_string(),
            collection: collection.to_string(),
        },
        None => Resource::Database(db.to_string()),
    };
    for role in roles {
        let Some(privileges) = role_privileges(&role.role, &role.db) else {
            continue;
        };
        for privilege in privileges {
            if privilege.resource.matches(&target)
                && (privilege.actions.contains(&action.as_str())
                    || privilege.actions.contains(&"anyAction"))
            {
                return Ok(());
            }
        }
    }
    Err(AuthError::AuthorizationFailed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_and_write_roles_have_expected_scope() {
        let read = vec![Role::new("read", "app")];
        assert!(authorize(&read, Action::Find, "app", Some("users")).is_ok());
        assert_eq!(
            authorize(&read, Action::Insert, "app", Some("users")),
            Err(AuthError::AuthorizationFailed)
        );
        assert_eq!(
            authorize(&read, Action::Find, "other", Some("users")),
            Err(AuthError::AuthorizationFailed)
        );

        let read_write = vec![Role::new("readWrite", "app")];
        assert!(authorize(&read_write, Action::Insert, "app", Some("users")).is_ok());
        assert!(authorize(&read_write, Action::CreateIndex, "app", Some("users")).is_ok());
        assert!(authorize(&read_write, Action::DropCollection, "app", Some("users")).is_ok());
    }

    #[test]
    fn database_level_commands_require_database_privilege() {
        let db_admin = vec![Role::new("dbAdmin", "app")];
        assert!(authorize(&db_admin, Action::DbStats, "app", None).is_ok());
        let read = vec![Role::new("read", "app")];
        assert_eq!(
            authorize(&read, Action::DbStats, "app", None),
            Err(AuthError::AuthorizationFailed)
        );
    }

    #[test]
    fn user_admin_and_root_behave_as_documented() {
        let user_admin = vec![Role::new("userAdmin", "app")];
        assert!(authorize(&user_admin, Action::CreateUser, "app", None).is_ok());
        assert_eq!(
            authorize(&user_admin, Action::Insert, "app", Some("users")),
            Err(AuthError::AuthorizationFailed)
        );

        let root = vec![Role::new("root", "admin")];
        for action in [Action::Insert, Action::CreateUser, Action::DbStats] {
            assert!(authorize(&root, action, "anywhere", Some("anything")).is_ok());
        }
        assert!(authorize(&root, Action::CreateUser, "anywhere", None).is_ok());
    }

    #[test]
    fn unknown_roles_grant_nothing() {
        let roles = vec![Role::new("made-up", "app")];
        assert_eq!(
            authorize(&roles, Action::Find, "app", Some("users")),
            Err(AuthError::AuthorizationFailed)
        );
        assert!(role_privileges("made-up", "app").is_none());
    }
}
