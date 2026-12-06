//! Command dispatch, handshake, authentication, sessions and cursors.

use crate::session::{AuthIdentity, Transaction};
use crate::{now_millis, value_as_i64, CommandError, Server, SessionState};
use auth::{Action, Mechanism};
use bson::{doc, Binary, Document, ObjectId, Value};
use storage::WriteOp;
use wire_protocol::{Message, Query, Section};

const PRE_AUTH_COMMANDS: &[&str] = &[
    "hello",
    "isMaster",
    "ismaster",
    "ping",
    "buildInfo",
    "getParameter",
    "saslStart",
    "saslContinue",
    "authenticate",
    "endSessions",
];

/// Decode a wire message and run it.
pub fn handle_message(server: &Server, message: &Message, session: &mut SessionState) -> Document {
    match message {
        Message::Msg(message) => {
            let Some(body) = message.body() else {
                return CommandError::failed_to_parse("OP_MSG has no body").to_document();
            };
            let mut command = body.clone();
            for section in &message.sections {
                if let Section::DocumentSequence {
                    identifier,
                    documents,
                } = section
                {
                    let values: Vec<Value> = documents
                        .iter()
                        .map(|document| Value::Document(document.clone()))
                        .collect();
                    command.insert(identifier.clone(), Value::Array(values));
                }
            }
            dispatch(server, &command, session)
        }
        Message::Query(query) => handle_query(server, query, session),
        Message::Reply(_) => {
            CommandError::failed_to_parse("cannot execute a reply message").to_document()
        }
    }
}

/// Handle the legacy `OP_QUERY` handshake. Only the command namespace is
/// supported, which is all drivers use this opcode for.
pub fn handle_query(server: &Server, query: &Query, session: &mut SessionState) -> Document {
    if !query.namespace.ends_with(".$cmd") {
        return CommandError::failed_to_parse(
            "OP_QUERY is only supported for commands ($cmd namespace)",
        )
        .to_document();
    }
    let mut command = match query.query.get("$query") {
        Some(Value::Document(inner)) => inner.clone(),
        _ => query.query.clone(),
    };
    let db = query
        .namespace
        .split_once('.')
        .map(|(db, _)| db.to_string())
        .unwrap_or_else(|| "admin".to_string());
    if !command.contains_key("$db") {
        command.insert("$db", db);
    }
    dispatch(server, &command, session)
}

/// Execute one command document and always return a reply document.
pub fn dispatch(server: &Server, command: &Document, session: &mut SessionState) -> Document {
    match server.route(command, session) {
        Ok(document) => document,
        Err(error) => error.to_document(),
    }
}

impl Server {
    fn route(
        &self,
        command: &Document,
        session: &mut SessionState,
    ) -> Result<Document, CommandError> {
        let name = command_name(command)?;
        if let Some(lsid) = command.get("lsid").and_then(|value| match value {
            Value::Document(document) => Some(document.clone()),
            _ => None,
        }) {
            session.lsid = Some(lsid);
        }
        if let Some(txn_number) = command.get("txnNumber").and_then(value_as_i64) {
            if let Some(active) = &session.transaction {
                if active.txn_number != txn_number {
                    return Err(CommandError::illegal_operation(
                        "txnNumber does not match the active transaction",
                    ));
                }
            }
        }
        self.enforce_connection_auth(name, session)?;
        if command
            .get("startTransaction")
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
        {
            self.begin_transaction(command, session)?;
        }
        let db = command_db(command);
        match name {
            "hello" | "isMaster" | "ismaster" => Ok(self.hello(command, session, &db)),
            "ping" => Ok(doc! { "ok" => 1.0f64 }),
            "buildInfo" => Ok(self.build_info()),
            "getParameter" => self.get_parameter(command),
            "endSessions" => Ok(doc! { "ok" => 1.0f64 }),
            "saslStart" => self.sasl_start(command, session),
            "saslContinue" => self.sasl_continue(command, session),
            "authenticate" => self.authenticate(command, session),
            "connectionStatus" => Ok(self.connection_status(session)),
            "whatsmyuri" => Ok(doc! { "you" => "127.0.0.1:0", "ok" => 1.0f64 }),
            "getCmdLineOpts" => Ok(doc! { "argv" => Value::Array(Vec::new()), "parsed" => Value::Document(Document::new()), "ok" => 1.0f64 }),
            "hostInfo" => Ok(self.host_info()),
            "serverStatus" => self.server_status(session),
            "dbStats" => self.db_stats(command, session),
            "collStats" => self.coll_stats(command, session),
            "listDatabases" => self.list_databases(session),
            "listCollections" => self.list_collections(command, session),
            "listIndexes" => self.list_indexes(command, session),
            "createIndexes" => self.create_indexes(command, session),
            "dropIndexes" => self.drop_indexes(command, session),
            "create" => self.create_collection(command, session),
            "drop" => self.drop_collection(command, session),
            "dropDatabase" => self.drop_database(command, session),
            "createUser" => self.create_user(command, session, &db),
            "dropUser" => self.drop_user(command, session, &db),
            "usersInfo" => self.users_info(command, session, &db),
            "find" => self.find(command, session, &db),
            "explain" => self.explain(command, session, &db),
            "getMore" => self.get_more(command, session, &db),
            "killCursors" => self.kill_cursors(command, session, &db),
            "insert" => self.insert(command, session, &db),
            "update" => self.update(command, session, &db),
            "delete" => self.delete(command, session, &db),
            "findAndModify" => self.find_and_modify(command, session, &db),
            "bulkWrite" => self.bulk_write(command, session, &db),
            "count" => self.count(command, session, &db),
            "distinct" => self.distinct(command, session, &db),
            "aggregate" => self.aggregate(command, session, &db),
            "startTransaction" => self.start_transaction_command(command, session),
            "commitTransaction" => self.commit_transaction(session),
            "abortTransaction" => self.abort_transaction(session),
            "getLastError" => Ok(doc! { "ok" => 1.0f64, "err" => Value::Null, "n" => 0i32 }),
            other => Err(CommandError::command_not_found(other)),
        }
    }

    fn enforce_connection_auth(
        &self,
        name: &str,
        session: &SessionState,
    ) -> Result<(), CommandError> {
        if !self.config.auth_required
            || session.authenticated.is_some()
            || PRE_AUTH_COMMANDS.contains(&name)
            || (name == "createUser" && self.users.is_empty())
        {
            return Ok(());
        }
        Err(CommandError::unauthorized(
            "command requires authentication".to_string(),
        ))
    }

    pub(crate) fn authorize_action(
        &self,
        session: &SessionState,
        action: Action,
        db: &str,
        collection: Option<&str>,
    ) -> Result<(), CommandError> {
        if !self.config.auth_required {
            return Ok(());
        }
        let Some(identity) = &session.authenticated else {
            return Err(CommandError::unauthorized("not authenticated"));
        };
        auth::authorize(&identity.roles, action, db, collection).map_err(Into::into)
    }

    pub(crate) fn require_root(&self, session: &SessionState) -> Result<(), CommandError> {
        if !self.config.auth_required {
            return Ok(());
        }
        let Some(identity) = &session.authenticated else {
            return Err(CommandError::unauthorized("not authenticated"));
        };
        if identity
            .roles
            .iter()
            .any(|role| role.role == "root" && (role.db == "admin" || role.db.is_empty()))
        {
            Ok(())
        } else {
            Err(CommandError::unauthorized(
                "requires the root role on admin",
            ))
        }
    }

    fn hello(&self, command: &Document, session: &SessionState, db: &str) -> Document {
        let mut reply = doc! {
            "isWritablePrimary" => true,
            "ismaster" => true,
            "helloOk" => true,
            "maxBsonObjectSize" => 16_777_216i32,
            "maxMessageSizeBytes" => 48_000_000i32,
            "maxWriteBatchSize" => 100_000i32,
            "localTime" => Value::DateTime(now_millis()),
            "logicalSessionTimeoutMinutes" => 30i32,
            "connectionId" => session.connection_id,
            "minWireVersion" => 0i32,
            "maxWireVersion" => 17i32,
            "readOnly" => false,
            "ok" => 1.0f64,
            "compression" => Value::Array(Vec::new()),
            "topologyVersion" => doc! {
                "processId" => Value::ObjectId(self.process_id()),
                "counter" => 0i64,
            },
        };
        if let Some(Value::String(target)) = command.get("saslSupportedMechs") {
            if let Some((user_db, user)) = target.split_once('.') {
                if let Some(user) = self.users.lookup(user_db, user) {
                    reply.insert(
                        "saslSupportedMechs",
                        Value::Array(user.mechanisms()),
                    );
                }
            }
        }
        let _ = db;
        reply
    }

    fn build_info(&self) -> Document {
        doc! {
            "version" => "6.0.0",
            "versionArray" => Value::Array(vec![Value::Int32(6), Value::Int32(0), Value::Int32(0), Value::Int32(0)]),
            "gitVersion" => "rust-mongo",
            "modules" => Value::Array(Vec::new()),
            "allocator" => "system",
            "javascriptEngine" => "none",
            "bits" => 64i32,
            "debug" => false,
            "maxBsonObjectSize" => 16_777_216i32,
            "storageEngines" => Value::Array(vec![Value::String("rust-btree".into())]),
            "ok" => 1.0f64,
        }
    }

    fn get_parameter(&self, command: &Document) -> Result<Document, CommandError> {
        let known = parameter_table();
        let request = command.get("getParameter");
        let named_fields: Vec<String> = command
            .keys()
            .filter(|key| {
                *key != "getParameter"
                    && *key != "lsid"
                    && *key != "comment"
                    && *key != "maxTimeMS"
                    && !key.starts_with('$')
            })
            .map(str::to_string)
            .collect();
        let wants_all = match request {
            Some(Value::String(name)) => name == "*",
            Some(value) => value.as_i64().is_some() && named_fields.is_empty(),
            None => true,
        };
        let mut reply = Document::new();
        if wants_all {
            reply = known;
        } else if let Some(Value::String(name)) = request {
            insert_parameter(&mut reply, &known, name)?;
        } else {
            for name in &named_fields {
                insert_parameter(&mut reply, &known, name)?;
            }
        }
        reply.insert("ok", 1.0f64);
        Ok(reply)
    }

    fn sasl_start(
        &self,
        command: &Document,
        _session: &mut SessionState,
    ) -> Result<Document, CommandError> {
        let mechanism = string_field(command, "mechanism")?;
        let payload = payload_field(command)?;
        let db = command_db(command);
        let reply = self.authenticator.sasl_start(&db, &mechanism, &payload)?;
        Ok(doc! {
            "conversationId" => reply.conversation_id,
            "done" => reply.done,
            "payload" => Value::Binary(Binary::new(0, reply.payload)),
            "ok" => 1.0f64,
        })
    }

    fn sasl_continue(
        &self,
        command: &Document,
        session: &mut SessionState,
    ) -> Result<Document, CommandError> {
        let conversation_id = match command.get("conversationId") {
            Some(Value::Int32(value)) => *value,
            Some(Value::Int64(value)) if *value <= i32::MAX as i64 && *value >= i32::MIN as i64 => {
                *value as i32
            }
            _ => return Err(CommandError::bad_value("conversationId must be an integer")),
        };
        let payload = payload_field(command)?;
        let reply = self
            .authenticator
            .sasl_continue(conversation_id, &payload)?;
        if reply.done {
            let user_db = reply.db.clone().unwrap_or_else(|| command_db(command));
            let username = reply.user.clone().unwrap_or_default();
            if let Some(user) = self.users.lookup(&user_db, &username) {
                session.authenticated = Some(AuthIdentity {
                    user: user.user,
                    db: user.db,
                    roles: user.roles,
                });
            }
        }
        Ok(doc! {
            "conversationId" => reply.conversation_id,
            "done" => reply.done,
            "payload" => Value::Binary(Binary::new(0, reply.payload)),
            "ok" => 1.0f64,
        })
    }

    fn authenticate(
        &self,
        command: &Document,
        session: &mut SessionState,
    ) -> Result<Document, CommandError> {
        let user = string_field(command, "user")?;
        let password = string_field(command, "pwd")?;
        let db = command_db(command);
        let Some(stored) = self.users.lookup(&db, &user) else {
            return Err(CommandError::new(18, "AuthenticationFailed", "Authentication failed."));
        };
        let verified = stored
            .credentials
            .keys()
            .filter_map(|name| Mechanism::from_name(name))
            .any(|mechanism| self.users.verify_password(&db, &user, mechanism, &password));
        if !verified {
            return Err(CommandError::new(18, "AuthenticationFailed", "Authentication failed."));
        }
        session.authenticated = Some(AuthIdentity {
            user: stored.user,
            db: stored.db,
            roles: stored.roles,
        });
        Ok(doc! { "ok" => 1.0f64 })
    }

    fn connection_status(&self, session: &SessionState) -> Document {
        let users: Vec<Value> = session
            .authenticated
            .iter()
            .map(|identity| {
                doc! {
                    "user" => identity.user.clone(),
                    "db" => identity.db.clone(),
                    "roles" => Value::Array(identity.roles.iter().map(|role| Value::Document(role.to_document())).collect()),
                }
                .into()
            })
            .collect();
        doc! {
            "authInfo" => doc! { "authenticatedUsers" => users, "authenticatedUserRoles" => Value::Array(Vec::new()) },
            "ok" => 1.0f64,
        }
    }

    fn host_info(&self) -> Document {
        doc! {
            "system" => doc! {
                "currentTime" => Value::DateTime(now_millis()),
                "hostname" => "localhost",
                "cpuAddrSize" => 64i32,
                "numCores" => std::thread::available_parallelism().map(|value| value.get() as i32).unwrap_or(1),
                "cpuArch" => "x86_64",
                "numaEnabled" => false,
            },
            "os" => doc! { "type" => "Windows", "name" => "Windows", "version" => "10" },
            "extra" => doc! {},
            "ok" => 1.0f64,
        }
    }

    fn begin_transaction(
        &self,
        command: &Document,
        session: &mut SessionState,
    ) -> Result<(), CommandError> {
        let txn_number = command
            .get("txnNumber")
            .and_then(value_as_i64)
            .ok_or_else(|| CommandError::bad_value("startTransaction requires txnNumber"))?;
        if let Some(active) = &session.transaction {
            if active.txn_number == txn_number {
                return Ok(());
            }
            return Err(CommandError::new(
                251,
                "NoSuchTransaction",
                "a different transaction is already in progress",
            ));
        }
        if let Some(previous) = session.txn_number {
            if txn_number <= previous {
                return Err(CommandError::illegal_operation(
                    "txnNumber must increase monotonically",
                ));
            }
        }
        session.txn_number = Some(txn_number);
        session.transaction = Some(Transaction::new(txn_number));
        Ok(())
    }

    fn start_transaction_command(
        &self,
        command: &Document,
        session: &mut SessionState,
    ) -> Result<Document, CommandError> {
        self.begin_transaction(command, session)?;
        Ok(doc! { "ok" => 1.0f64 })
    }

    fn abort_transaction(&self, session: &mut SessionState) -> Result<Document, CommandError> {
        if session.transaction.take().is_none() {
            return Err(CommandError::new(
                251,
                "NoSuchTransaction",
                "no transaction in progress",
            ));
        }
        Ok(doc! { "ok" => 1.0f64 })
    }

    fn commit_transaction(&self, session: &mut SessionState) -> Result<Document, CommandError> {
        let Some(transaction) = session.transaction.take() else {
            return Err(CommandError::new(
                251,
                "NoSuchTransaction",
                "no transaction in progress",
            ));
        };
        let mut ops = Vec::new();
        for ((database, collection), staged) in &transaction.collections {
            for document in &staged.inserts {
                ops.push(WriteOp::Insert {
                    database: database.clone(),
                    collection: collection.clone(),
                    document: document.clone(),
                });
            }
            for (docid, update) in &staged.updates {
                ops.push(WriteOp::Replace {
                    database: database.clone(),
                    collection: collection.clone(),
                    docid: *docid,
                    document: update.new.clone(),
                });
            }
            for docid in &staged.deletes {
                ops.push(WriteOp::Delete {
                    database: database.clone(),
                    collection: collection.clone(),
                    docid: *docid,
                });
            }
        }
        self.commit_ops(ops, transaction.oplog)?;
        Ok(doc! { "ok" => 1.0f64 })
    }

    pub(crate) fn commit_ops(
        &self,
        mut ops: Vec<WriteOp>,
        entries: Vec<replication::OplogEntry>,
    ) -> Result<storage::WriteOutcome, CommandError> {
        let mut seen = std::collections::HashSet::new();
        for op in &ops {
            let (database, collection, creatable) = match op {
                WriteOp::Insert {
                    database,
                    collection,
                    ..
                }
                | WriteOp::Replace {
                    database,
                    collection,
                    ..
                } => (database, collection, true),
                WriteOp::Delete {
                    database,
                    collection,
                    ..
                } => (database, collection, false),
            };
            if !seen.insert((database.clone(), collection.clone())) {
                continue;
            }
            if creatable && self.storage.collection(database, collection).is_none() {
                self.storage
                    .create_collection(database, collection, Document::new())?;
            }
        }
        if !entries.is_empty() {
            self.ensure_oplog_collection()?;
            for entry in entries {
                ops.push(WriteOp::Insert {
                    database: replication::OPLOG_DB.to_string(),
                    collection: replication::OPLOG_COLLECTION.to_string(),
                    document: entry.to_document(),
                });
            }
        }
        Ok(self.storage.write_batch(ops)?)
    }

    /// Oplog entry either staged in the active transaction or returned for
    /// immediate inclusion in the write batch.
    pub(crate) fn record_operation(
        &self,
        session: &mut SessionState,
        operation: replication::Operation,
    ) -> Option<replication::OplogEntry> {
        let entry = replication::OplogEntry::new(
            self.next_oplog_timestamp(),
            now_millis(),
            operation,
        );
        if let Some(transaction) = session.transaction.as_mut() {
            transaction.oplog.push(entry);
            None
        } else {
            Some(entry)
        }
    }

    /// Drop any staged oplog events for one document, so a transaction that
    /// updates a document twice (or deletes after updating) produces exactly one
    /// final change event.
    pub(crate) fn clear_staged_events(
        &self,
        session: &mut SessionState,
        db: &str,
        collection: &str,
        id: &Value,
    ) {
        if let Some(transaction) = session.transaction.as_mut() {
            transaction.oplog.retain(|entry| {
                let namespace = entry.operation.namespace();
                if namespace.db != db || namespace.collection != collection {
                    return true;
                }
                operation_id(&entry.operation) != Some(id)
            });
        }
    }

    fn get_more(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let id = command
            .get("getMore")
            .and_then(value_as_i64)
            .ok_or_else(|| CommandError::bad_value("getMore requires a cursor id"))?;
        let collection = string_field(command, "collection")?;
        let batch_size = command
            .get("batchSize")
            .and_then(value_as_i64)
            .filter(|size| *size > 0)
            .unwrap_or(101) as usize;
        let Some(mut cursor) = self.cursors.take(id) else {
            return Err(CommandError::new(
                43,
                "CursorNotFound",
                format!("cursor id {id} not found"),
            ));
        };
        if cursor.collection != collection || cursor.db != db {
            self.cursors.put_back(cursor);
            return Err(CommandError::bad_value(
                "getMore namespace does not match the cursor",
            ));
        }
        if cursor.is_change_stream() {
            self.replenish_change_stream(&mut cursor);
        }
        let batch = cursor.next_batch(batch_size);
        let exhausted = cursor.remaining() == 0 && !cursor.is_change_stream();
        let reply = if exhausted {
            cursor.id = 0;
            cursor.reply_document(batch)
        } else {
            let reply = cursor.reply_document(batch);
            self.cursors.put_back(cursor);
            reply
        };
        let _ = session;
        Ok(reply)
    }

    fn replenish_change_stream(&self, cursor: &mut crate::cursor::Cursor) {
        let entries = self.read_oplog();
        let session = SessionState::default();
        let server = self;
        let mut lookup = |namespace: &replication::Namespace, key: &Document| {
            server
                .visible_documents(&session, &namespace.db, &namespace.collection)
                .into_iter()
                .find(|document| match (document.get("_id"), key.get("_id")) {
                    (Some(left), Some(right)) => left == right,
                    _ => false,
                })
        };
        if let crate::cursor::CursorKind::ChangeStream { stream } = &mut cursor.kind {
            stream.push_entries(&entries, Some(&mut lookup));
        }
    }

    fn kill_cursors(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let collection = string_field(command, "killCursors")?;
        let _ = collection;
        let ids: Vec<i64> = match command.get("cursors") {
            Some(Value::Array(values)) => values.iter().filter_map(value_as_i64).collect(),
            _ => return Err(CommandError::bad_value("killCursors requires a cursors array")),
        };
        let (killed, not_found) = self.cursors.kill(&ids);
        let _ = (session, db);
        Ok(doc! {
            "cursorsKilled" => Value::Array(killed.into_iter().map(Value::Int64).collect()),
            "cursorsNotFound" => Value::Array(not_found.into_iter().map(Value::Int64).collect()),
            "cursorsAlive" => Value::Array(Vec::new()),
            "cursorsUnknown" => Value::Array(Vec::new()),
            "ok" => 1.0f64,
        })
    }
}

pub(crate) fn command_name(command: &Document) -> Result<&str, CommandError> {
    command
        .keys()
        .find(|key| !key.starts_with('$'))
        .ok_or_else(|| CommandError::failed_to_parse("command document is empty"))
}

pub(crate) fn command_db(command: &Document) -> String {
    match command.get("$db") {
        Some(Value::String(db)) => db.clone(),
        _ => "test".to_string(),
    }
}

fn parameter_table() -> Document {
    doc! {
        "featureCompatibilityVersion" => doc! { "version" => "6.0" },
        "authenticationMechanisms" => Value::Array(vec![
            Value::String("SCRAM-SHA-1".into()),
            Value::String("SCRAM-SHA-256".into()),
        ]),
        "maxTransactionLockRequestTimeoutMillis" => 5i32,
        "transactionLifetimeLimitSeconds" => 60i32,
        "maxSessions" => 1_000_000i32,
        "enableTestCommands" => false,
        "logLevel" => 0i32,
        "quiet" => false,
        "notablescan" => false,
        "javascriptEnabled" => true,
        "disableJavaScriptJIT" => false,
        "allowDiskUseByDefault" => true,
        "ttlMonitorEnabled" => true,
        "diagnosticDataCollectionEnabled" => true,
        "storageEngine" => "rust-btree",
    }
}

fn insert_parameter(
    reply: &mut Document,
    known: &Document,
    name: &str,
) -> Result<(), CommandError> {
    match known.get(name) {
        Some(value) => {
            reply.insert(name.to_string(), value.clone());
            Ok(())
        }
        None => Err(CommandError::new(
            72,
            "InvalidOptions",
            format!("no option found to get: {name}"),
        )),
    }
}

pub(crate) fn string_field(command: &Document, field: &str) -> Result<String, CommandError> {
    match command.get(field) {
        Some(Value::String(value)) => Ok(value.clone()),
        _ => Err(CommandError::bad_value(format!(
            "{field} must be a string"
        ))),
    }
}

fn payload_field(command: &Document) -> Result<Vec<u8>, CommandError> {
    match command.get("payload") {
        Some(Value::Binary(binary)) => Ok(binary.bytes.clone()),
        Some(Value::String(value)) => Ok(value.as_bytes().to_vec()),
        _ => Err(CommandError::bad_value("payload must be binary")),
    }
}

pub(crate) fn ensure_document_id(mut document: Document) -> Document {
    if document.contains_key("_id") {
        return document;
    }
    let mut with_id = Document::new();
    with_id.insert("_id", Value::ObjectId(ObjectId::new()));
    for (key, value) in document.iter() {
        with_id.insert(key.to_string(), value.clone());
    }
    document.clear();
    with_id
}

fn operation_id(operation: &replication::Operation) -> Option<&Value> {
    match operation {
        replication::Operation::Insert { document, .. } => document.get("_id"),
        replication::Operation::Update { document_key, .. }
        | replication::Operation::Replace { document_key, .. }
        | replication::Operation::Delete { document_key, .. } => document_key.get("_id"),
    }
}
