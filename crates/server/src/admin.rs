//! Administrative, diagnostic and index commands.

use crate::commands::{command_db, string_field};
use crate::{CommandError, Server, SessionState};
use auth::{Action, Mechanism, Role};
use bson::{doc, Document, Value};

impl Server {
    pub(crate) fn server_status(
        &self,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        self.require_root(session)?;
        Ok(monitoring::server_status(&self.status_input()))
    }

    pub(crate) fn db_stats(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        self.authorize_action(session, Action::DbStats, &db, None)?;
        let scale = command
            .get("scale")
            .and_then(crate::value_as_i64)
            .filter(|scale| *scale > 0)
            .unwrap_or(1) as f64;
        let mut collections = 0u64;
        let mut objects = 0u64;
        let mut data_size = 0u64;
        let mut storage_size = 0u64;
        let mut indexes = 0u64;
        let mut index_size = 0u64;
        for info in self.storage.list_collections(&db) {
            let Some(collection) = self.storage.collection(&db, &info.name) else {
                continue;
            };
            let stats = collection.stats();
            collections += 1;
            objects += stats.count;
            data_size = data_size.saturating_add(stats.live_bytes);
            storage_size = storage_size.saturating_add(stats.storage_bytes);
            indexes += stats.index_count as u64;
            index_size = index_size.saturating_add(stats.index_keys.saturating_mul(16));
        }
        Ok(monitoring::db_stats(&monitoring::DbStatsInput {
            db,
            collections,
            views: 0,
            objects,
            data_size,
            storage_size,
            free_storage_size: 0,
            indexes,
            index_size,
            fs_used_size: 0,
            fs_total_size: 0,
            scale_factor: scale,
        }))
    }

    pub(crate) fn coll_stats(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "collStats")?;
        self.authorize_action(session, Action::CollStats, &db, Some(&name))?;
        let collection = self
            .storage
            .collection(&db, &name)
            .ok_or_else(|| CommandError::namespace_not_found(&format!("{db}.{name}")))?;
        let stats = collection.stats();
        let scale = command
            .get("scale")
            .and_then(crate::value_as_i64)
            .filter(|scale| *scale > 0)
            .unwrap_or(1) as f64;
        let index_names: Vec<String> = collection
            .list_indexes()
            .iter()
            .filter_map(|index| index.get("name").and_then(|name| name.as_str()).map(str::to_string))
            .collect();
        let total_index_size = stats.index_keys.saturating_mul(16);
        let per_index = if index_names.is_empty() {
            0
        } else {
            total_index_size / index_names.len() as u64
        };
        let index_sizes = index_names
            .into_iter()
            .map(|name| (name, per_index))
            .collect();
        Ok(monitoring::coll_stats(&monitoring::CollStatsInput {
            namespace: stats.namespace,
            count: stats.count,
            size: stats.live_bytes,
            storage_size: stats.storage_bytes,
            free_storage_size: stats.garbage_bytes,
            capped: collection
                .options()
                .get("capped")
                .and_then(|value| value.as_bool())
                .unwrap_or(false),
            index_sizes,
            scale_factor: scale,
        }))
    }

    pub(crate) fn list_databases(
        &self,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        self.require_root(session)?;
        let mut databases = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut total_size = 0u64;
        for info in self.storage.list_databases() {
            total_size = total_size.saturating_add(info.size_on_disk);
            seen.insert(info.name.clone());
            databases.push(doc! {
                "name" => info.name,
                "sizeOnDisk" => info.size_on_disk as i64,
                "empty" => info.empty,
            });
        }
        for name in ["admin", "local", "config"] {
            if seen.insert(name.to_string()) {
                databases.push(doc! {
                    "name" => name,
                    "sizeOnDisk" => 0i64,
                    "empty" => true,
                });
            }
        }
        Ok(doc! {
            "databases" => Value::Array(databases.into_iter().map(Value::Document).collect()),
            "totalSize" => total_size as i64,
            "totalSizeMb" => (total_size / (1024 * 1024)) as i64,
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn list_collections(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        self.authorize_action(session, Action::ListCollections, &db, None)?;
        let name_only = command
            .get("nameOnly")
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        let filter = match command.get("filter") {
            Some(Value::Document(filter)) => Some(filter.clone()),
            _ => None,
        };
        let mut batch = Vec::new();
        for info in self.storage.list_collections(&db) {
            let document = if name_only {
                doc! { "name" => info.name.clone(), "type" => info.kind }
            } else {
                doc! {
                    "name" => info.name.clone(),
                    "type" => info.kind,
                    "options" => info.options.clone(),
                    "info" => doc! { "readOnly" => false },
                    "idIndex" => doc! {
                        "v" => 2i32,
                        "key" => doc! { "_id" => 1i32 },
                        "name" => "_id_",
                    },
                }
            };
            if filter
                .as_ref()
                .map_or(true, |filter| query_engine::matches(&document, filter).unwrap_or(false))
            {
                batch.push(Value::Document(document));
            }
        }
        Ok(doc! {
            "cursor" => doc! {
                "id" => 0i64,
                "ns" => format!("{db}.$cmd.listCollections"),
                "firstBatch" => Value::Array(batch),
            },
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn list_indexes(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "listIndexes")?;
        self.authorize_action(session, Action::ListIndexes, &db, Some(&name))?;
        let collection = self
            .storage
            .collection(&db, &name)
            .ok_or_else(|| CommandError::namespace_not_found(&format!("{db}.{name}")))?;
        let batch: Vec<Value> = collection
            .list_indexes()
            .into_iter()
            .map(Value::Document)
            .collect();
        Ok(doc! {
            "cursor" => doc! {
                "id" => 0i64,
                "ns" => format!("{db}.{name}"),
                "firstBatch" => Value::Array(batch),
            },
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn create_indexes(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "createIndexes")?;
        self.authorize_action(session, Action::CreateIndex, &db, Some(&name))?;
        let indexes = match command.get("indexes") {
            Some(Value::Array(values)) => values
                .iter()
                .map(|value| match value {
                    Value::Document(document) => Ok(document.clone()),
                    _ => Err(CommandError::bad_value("indexes entries must be documents")),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => return Err(CommandError::bad_value("createIndexes requires an indexes array")),
        };
        if indexes.is_empty() {
            return Err(CommandError::bad_value("createIndexes requires at least one index"));
        }
        let created_collection_automatically = self.storage.collection(&db, &name).is_none();
        if created_collection_automatically {
            self.storage.ensure_collection(&db, &name, Document::new())?;
        }
        let collection = self
            .storage
            .collection(&db, &name)
            .ok_or_else(|| CommandError::internal("collection vanished"))?;
        let before = collection.list_indexes().len();
        collection.create_indexes(indexes)?;
        let after = collection.list_indexes().len();
        Ok(doc! {
            "numIndexesBefore" => before as i32,
            "numIndexesAfter" => after as i32,
            "createdCollectionAutomatically" => created_collection_automatically,
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn drop_indexes(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "dropIndexes")?;
        self.authorize_action(session, Action::DropIndex, &db, Some(&name))?;
        let collection = self
            .storage
            .collection(&db, &name)
            .ok_or_else(|| CommandError::namespace_not_found(&format!("{db}.{name}")))?;
        let before = collection.list_indexes().len();
        let target = command
            .get("index")
            .ok_or_else(|| CommandError::bad_value("dropIndexes requires 'index'"))?;
        match target {
            Value::String(target) if target == "*" => {
                let names: Vec<String> = collection
                    .list_indexes()
                    .iter()
                    .filter_map(|index| index.get("name").and_then(|name| name.as_str()).map(str::to_string))
                    .filter(|name| name != "_id_")
                    .collect();
                for name in names {
                    collection.drop_index(&name)?;
                }
            }
            Value::String(target) => collection.drop_index(target)?,
            Value::Document(key) => {
                let found = collection
                    .list_indexes()
                    .into_iter()
                    .find(|index| index.get("key") == Some(&Value::Document(key.clone())))
                    .and_then(|index| index.get("name").and_then(|name| name.as_str()).map(str::to_string))
                    .ok_or_else(|| CommandError::new(27, "IndexNotFound", "index not found"))?;
                collection.drop_index(&found)?;
            }
            _ => return Err(CommandError::bad_value("'index' must be a name or key pattern")),
        }
        Ok(doc! {
            "nIndexesWas" => before as i32,
            "msg" => "non-_id indexes dropped for collection",
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn create_collection(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "create")?;
        self.authorize_action(session, Action::CreateCollection, &db, Some(&name))?;
        let mut options = Document::new();
        for key in [
            "capped",
            "size",
            "max",
            "validator",
            "validationLevel",
            "validationAction",
            "collation",
            "timeseries",
            "expireAfterSeconds",
            "changeStreamPreAndPostImages",
        ] {
            if let Some(value) = command.get(key) {
                options.insert(key, value.clone());
            }
        }
        self.storage.create_collection(&db, &name, options)?;
        Ok(doc! { "ok" => 1.0f64 })
    }

    pub(crate) fn drop_collection(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        let name = string_field(command, "drop")?;
        self.authorize_action(session, Action::DropCollection, &db, Some(&name))?;
        self.storage.drop_collection(&db, &name)?;
        Ok(doc! { "ns" => format!("{db}.{name}"), "nIndexesWas" => 1i32, "ok" => 1.0f64 })
    }

    pub(crate) fn drop_database(
        &self,
        command: &Document,
        session: &SessionState,
    ) -> Result<Document, CommandError> {
        let db = command_db(command);
        self.require_root(session)?;
        let exists = self
            .storage
            .list_databases()
            .iter()
            .any(|database| database.name == db);
        if !exists {
            return Ok(doc! { "ok" => 1.0f64 });
        }
        self.storage.drop_database(&db)?;
        Ok(doc! { "dropped" => db, "ok" => 1.0f64 })
    }

    pub(crate) fn create_user(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let bootstrap = self.config.auth_required && self.users.is_empty();
        if !bootstrap {
            self.authorize_action(session, Action::CreateUser, db, None)?;
        }
        let user = string_field(command, "createUser")?;
        let password = string_field(command, "pwd")?;
        let roles = parse_roles(command, db)?;
        let custom_data = match command.get("customData") {
            Some(Value::Document(document)) => Some(document.clone()),
            None => None,
            _ => return Err(CommandError::bad_value("customData must be a document")),
        };
        let mechanisms = parse_mechanisms(command)?;
        let created = self
            .users
            .create_user(db, &user, &password, roles, custom_data, &mechanisms)?;
        let stored = self.persist_user(&created);
        if let Err(error) = stored {
            let _ = self.users.drop_user(db, &user);
            return Err(error);
        }
        Ok(doc! { "ok" => 1.0f64 })
    }

    fn persist_user(&self, user: &auth::User) -> Result<(), CommandError> {
        self.storage
            .ensure_collection("admin", "system.users", Document::new())?;
        let collection = self
            .storage
            .collection("admin", "system.users")
            .ok_or_else(|| CommandError::internal("system.users missing"))?;
        collection.insert_document(user.to_document())?;
        Ok(())
    }

    pub(crate) fn drop_user(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        self.authorize_action(session, Action::DropUser, db, None)?;
        let user = string_field(command, "dropUser")?;
        self.users.drop_user(db, &user)?;
        if let Some(collection) = self.storage.collection("admin", "system.users") {
            let target_id = format!("{db}.{user}");
            let ids = collection.scan_ids();
            if let Ok(documents) = collection.fetch_documents(&ids) {
                for (docid, document) in documents {
                    if document.get("_id") == Some(&Value::String(target_id.clone())) {
                        let _ = collection.delete_document(docid);
                        break;
                    }
                }
            }
        }
        Ok(doc! { "ok" => 1.0f64 })
    }

    pub(crate) fn users_info(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        self.authorize_action(session, Action::ViewUser, db, None)?;
        let filter = match command.get("usersInfo") {
            Some(Value::String(user)) => Some(user.as_str()),
            Some(Value::Document(spec)) => spec.get("user").and_then(|value| value.as_str()),
            _ => None,
        };
        Ok(auth::users_info_document(&self.users, db, filter))
    }
}

fn parse_roles(command: &Document, default_db: &str) -> Result<Vec<Role>, CommandError> {
    let mut roles = Vec::new();
    match command.get("roles") {
        Some(Value::Array(values)) => {
            for value in values {
                match value {
                    Value::Document(document) => {
                        let role = string_field(document, "role")?;
                        let db = match document.get("db") {
                            Some(Value::String(db)) => db.clone(),
                            _ => default_db.to_string(),
                        };
                        roles.push(Role::new(role, db));
                    }
                    Value::String(role) => roles.push(Role::new(role.clone(), default_db)),
                    _ => return Err(CommandError::bad_value("role must be a string or document")),
                }
            }
        }
        None => {}
        _ => return Err(CommandError::bad_value("roles must be an array")),
    }
    Ok(roles)
}

fn parse_mechanisms(command: &Document) -> Result<Vec<Mechanism>, CommandError> {
    match command.get("mechanisms") {
        None => Ok(Vec::new()),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| match value {
                Value::String(name) => Mechanism::from_name(name).ok_or_else(|| {
                    CommandError::bad_value(format!("unsupported mechanism: {name}"))
                }),
                _ => Err(CommandError::bad_value("mechanisms must be strings")),
            })
            .collect(),
        _ => Err(CommandError::bad_value("mechanisms must be an array")),
    }
}
