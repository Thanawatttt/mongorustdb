use auth::scram::client_proof;
use base64::Engine;
use bson::{doc, Document, Value};
use server::{dispatch, Server, ServerConfig, SessionState};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new() -> Self {
        let base = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&base).unwrap();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let counter = COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = base.join(format!("server-{}-{}-{}", std::process::id(), counter, nanos));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn open(dir: &TestDir, auth_required: bool) -> Server {
    let mut config = ServerConfig::new(dir.path()).with_auth(auth_required);
    config.maintenance = false;
    Server::open(config).unwrap()
}

fn session() -> SessionState {
    SessionState::new(1)
}

fn ok(document: &Document) -> bool {
    document.get("ok") == Some(&Value::Double(1.0))
}

fn batch(document: &Document) -> Vec<Value> {
    let Value::Document(cursor) = document.get("cursor").expect("cursor") else {
        panic!("cursor must be a document");
    };
    match cursor
        .get("firstBatch")
        .or_else(|| cursor.get("nextBatch"))
        .expect("batch")
    {
        Value::Array(values) => values.clone(),
        _ => panic!("batch must be an array"),
    }
}

fn cursor_id(document: &Document) -> i64 {
    let Value::Document(cursor) = document.get("cursor").unwrap() else {
        panic!("cursor must be a document");
    };
    match cursor.get("id").unwrap() {
        Value::Int64(id) => *id,
        Value::Int32(id) => i64::from(*id),
        _ => panic!("cursor id"),
    }
}

#[test]
fn get_parameter_returns_feature_compatibility_version_document() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    let reply = dispatch(
        &server,
        &doc! {
            "getParameter" => 1i32,
            "featureCompatibilityVersion" => 1i32,
            "$db" => "admin",
        },
        &mut session,
    );
    assert!(ok(&reply), "{reply:?}");
    let version = reply
        .get("featureCompatibilityVersion")
        .and_then(|value| value.as_document())
        .expect("featureCompatibilityVersion document");
    assert_eq!(version.get("version"), Some(&Value::String("6.0".into())));
    assert_eq!(reply.get("authenticationMechanisms"), None);

    let all = dispatch(
        &server,
        &doc! { "getParameter" => 1i32, "$db" => "admin" },
        &mut session,
    );
    assert!(ok(&all), "{all:?}");
    assert!(all.get("featureCompatibilityVersion").is_some());
    assert!(all.get("authenticationMechanisms").is_some());

    let unknown = dispatch(
        &server,
        &doc! { "getParameter" => 1i32, "noSuchParameter" => 1i32, "$db" => "admin" },
        &mut session,
    );
    assert_eq!(unknown.get("code"), Some(&Value::Int32(72)));
    assert_eq!(unknown.get("codeName"), Some(&Value::String("InvalidOptions".into())));
}

#[test]
fn handshake_advertises_mongodb_6_and_standalone_topology() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    let reply = dispatch(&server, &doc! { "hello" => 1i32, "$db" => "admin" }, &mut session);
    assert!(ok(&reply), "{reply:?}");
    assert_eq!(reply.get("maxWireVersion"), Some(&Value::Int32(17)));
    assert_eq!(reply.get("isWritablePrimary"), Some(&Value::Boolean(true)));
    assert!(!reply.contains_key("hosts"));
    assert!(!reply.contains_key("setName"));
    assert_eq!(reply.get("compression"), Some(&Value::Array(Vec::new())));
    let Value::Document(topology) = reply.get("topologyVersion").unwrap() else {
        panic!("topologyVersion");
    };
    assert!(topology.contains_key("processId"));
    assert!(topology.contains_key("counter"));
}

#[test]
fn insert_find_update_delete_roundtrip() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();

    let inserted = dispatch(
        &server,
        &doc! {
            "insert" => "people",
            "documents" => [
                doc! { "_id" => 1i32, "name" => "ada", "age" => 36i32 },
                doc! { "_id" => 2i32, "name" => "grace", "age" => 40i32 },
            ],
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&inserted), "{inserted:?}");
    assert_eq!(inserted.get("n"), Some(&Value::Int64(2)), "{inserted:?}");

    let found = dispatch(
        &server,
        &doc! { "find" => "people", "filter" => doc! { "name" => "grace" }, "$db" => "app" },
        &mut session,
    );
    assert_eq!(batch(&found).len(), 1);

    let updated = dispatch(
        &server,
        &doc! {
            "update" => "people",
            "updates" => [doc! { "q" => doc! { "_id" => 1i32 }, "u" => doc! { "$set" => doc! { "name" => "Ada" }, "$inc" => doc! { "age" => 1i32 } } }],
            "$db" => "app",
        },
        &mut session,
    );
    assert_eq!(updated.get("n"), Some(&Value::Int64(1)));
    assert_eq!(updated.get("nModified"), Some(&Value::Int64(1)));

    let found = dispatch(
        &server,
        &doc! { "find" => "people", "filter" => doc! { "_id" => 1i32 }, "$db" => "app" },
        &mut session,
    );
    let Value::Document(person) = &batch(&found)[0] else {
        panic!("person");
    };
    assert_eq!(person.get("name"), Some(&Value::String("Ada".into())));
    assert_eq!(person.get("age"), Some(&Value::Int32(37)));

    let deleted = dispatch(
        &server,
        &doc! {
            "delete" => "people",
            "deletes" => [doc! { "q" => doc! { "_id" => 2i32 }, "limit" => 1i32 }],
            "$db" => "app",
        },
        &mut session,
    );
    assert_eq!(deleted.get("n"), Some(&Value::Int64(1)));
    let remaining = dispatch(&server, &doc! { "count" => "people", "$db" => "app" }, &mut session);
    assert_eq!(remaining.get("n"), Some(&Value::Int64(1)));
}

#[test]
fn sort_projection_skip_limit_and_get_more() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    let documents: Vec<Value> = (0..6)
        .map(|value| Value::Document(doc! { "_id" => value, "n" => value }))
        .collect();
    dispatch(
        &server,
        &doc! { "insert" => "numbers", "documents" => documents, "$db" => "app" },
        &mut session,
    );

    let first = dispatch(
        &server,
        &doc! {
            "find" => "numbers",
            "filter" => doc! { "_id" => doc! { "$gte" => 1i32 } },
            "sort" => doc! { "n" => -1i32 },
            "projection" => doc! { "n" => 1i32, "_id" => 0i32 },
            "limit" => 4i32,
            "batchSize" => 2i32,
            "$db" => "app",
        },
        &mut session,
    );
    assert_eq!(batch(&first).len(), 2);
    let id = cursor_id(&first);
    assert_ne!(id, 0);
    let Value::Document(first_doc) = &batch(&first)[0] else {
        panic!("first");
    };
    assert_eq!(first_doc.get("n"), Some(&Value::Int32(5)));
    assert!(!first_doc.contains_key("_id"));

    let more = dispatch(
        &server,
        &doc! { "getMore" => id, "collection" => "numbers", "batchSize" => 10i32, "$db" => "app" },
        &mut session,
    );
    assert_eq!(batch(&more).len(), 2);
    assert_eq!(cursor_id(&more), 0);
}

#[test]
fn unique_index_rejects_duplicates_with_write_error() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    dispatch(
        &server,
        &doc! { "insert" => "users", "documents" => [doc! { "_id" => 1i32, "email" => "a@b" }], "$db" => "app" },
        &mut session,
    );
    let created = dispatch(
        &server,
        &doc! {
            "createIndexes" => "users",
            "indexes" => [doc! { "key" => doc! { "email" => 1i32 }, "name" => "email_1", "unique" => true }],
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&created), "{created:?}");
    let duplicate = dispatch(
        &server,
        &doc! { "insert" => "users", "documents" => [doc! { "_id" => 2i32, "email" => "a@b" }], "$db" => "app" },
        &mut session,
    );
    assert!(ok(&duplicate));
    let Some(Value::Array(errors)) = duplicate.get("writeErrors") else {
        panic!("expected writeErrors: {duplicate:?}");
    };
    let Value::Document(error) = &errors[0] else {
        panic!("write error");
    };
    assert_eq!(error.get("code"), Some(&Value::Int32(11000)));

    let listed = dispatch(
        &server,
        &doc! { "listIndexes" => "users", "$db" => "app" },
        &mut session,
    );
    let names: Vec<String> = batch(&listed)
        .iter()
        .filter_map(|value| match value {
            Value::Document(index) => index
                .get("name")
                .and_then(|name| name.as_str())
                .map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(names.contains(&"_id_".to_string()));
    assert!(names.contains(&"email_1".to_string()));
}

#[test]
fn explain_reports_index_scan_and_execution_stats() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    dispatch(
        &server,
        &doc! {
            "insert" => "metrics",
            "documents" => [
                doc! { "_id" => 1i32, "age" => 25i32 },
                doc! { "_id" => 2i32, "age" => 35i32 },
                doc! { "_id" => 3i32, "age" => 45i32 },
            ],
            "$db" => "app",
        },
        &mut session,
    );
    let created = dispatch(
        &server,
        &doc! {
            "createIndexes" => "metrics",
            "indexes" => [doc! { "key" => doc! { "age" => 1i32 }, "name" => "age_1" }],
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&created), "{created:?}");

    let explained = dispatch(
        &server,
        &doc! {
            "explain" => doc! {
                "find" => "metrics",
                "filter" => doc! { "age" => doc! { "$gte" => 30i32 } },
                "sort" => doc! { "age" => 1i32 },
                "skip" => 1i32,
                "limit" => 1i32,
                "hint" => "age_1",
            },
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&explained), "{explained:?}");
    let planner = explained.get("queryPlanner").unwrap().as_document().unwrap();
    assert_eq!(
        planner.get("namespace"),
        Some(&Value::String("app.metrics".into()))
    );
    let limit_stage = planner
        .get("winningPlan")
        .unwrap()
        .as_document()
        .unwrap();
    assert_eq!(limit_stage.get("stage"), Some(&Value::String("LIMIT".into())));
    let skip_stage = limit_stage
        .get("inputStage")
        .unwrap()
        .as_document()
        .unwrap();
    assert_eq!(skip_stage.get("stage"), Some(&Value::String("SKIP".into())));
    let sort_stage = skip_stage
        .get("inputStage")
        .unwrap()
        .as_document()
        .unwrap();
    assert_eq!(sort_stage.get("stage"), Some(&Value::String("SORT".into())));
    let scan_stage = sort_stage
        .get("inputStage")
        .unwrap()
        .as_document()
        .unwrap();
    assert_eq!(scan_stage.get("stage"), Some(&Value::String("IXSCAN".into())));
    assert_eq!(
        scan_stage.get("indexName"),
        Some(&Value::String("age_1".into()))
    );

    let stats = explained.get("executionStats").unwrap().as_document().unwrap();
    assert_eq!(stats.get("nReturned"), Some(&Value::Int64(1)));
    assert_eq!(stats.get("totalKeysExamined"), Some(&Value::Int64(2)));
    assert_eq!(stats.get("totalDocsExamined"), Some(&Value::Int64(2)));

    let scanned = dispatch(
        &server,
        &doc! {
            "explain" => doc! { "find" => "metrics", "filter" => doc! { "unindexed" => 1i32 } },
            "$db" => "app",
        },
        &mut session,
    );
    let planner = scanned.get("queryPlanner").unwrap().as_document().unwrap();
    let plan = planner.get("winningPlan").unwrap().as_document().unwrap();
    assert_eq!(plan.get("stage"), Some(&Value::String("COLLSCAN".into())));
    let stats = scanned.get("executionStats").unwrap().as_document().unwrap();
    assert_eq!(stats.get("totalKeysExamined"), Some(&Value::Int64(0)));
    assert_eq!(stats.get("totalDocsExamined"), Some(&Value::Int64(3)));
}

#[test]
fn aggregation_shapes_results_and_uses_lookup_resolver() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    dispatch(
        &server,
        &doc! {
            "insert" => "orders",
            "documents" => [
                doc! { "_id" => 1i32, "customer" => 10i32, "total" => 30i32 },
                doc! { "_id" => 2i32, "customer" => 10i32, "total" => 12i32 },
                doc! { "_id" => 3i32, "customer" => 11i32, "total" => 4i32 },
            ],
            "$db" => "app",
        },
        &mut session,
    );
    let grouped = dispatch(
        &server,
        &doc! {
            "aggregate" => "orders",
            "pipeline" => [
                doc! { "$group" => doc! { "_id" => "$customer", "total" => doc! { "$sum" => "$total" } } },
                doc! { "$sort" => doc! { "_id" => 1i32 } },
            ],
            "$db" => "app",
        },
        &mut session,
    );
    let values = batch(&grouped);
    assert_eq!(values.len(), 2);
    let Value::Document(first) = &values[0] else {
        panic!("group");
    };
    assert_eq!(first.get("total"), Some(&Value::Int32(42)));

    dispatch(
        &server,
        &doc! { "insert" => "customers", "documents" => [doc! { "_id" => 10i32, "name" => "acme" }], "$db" => "app" },
        &mut session,
    );
    let joined = dispatch(
        &server,
        &doc! {
            "aggregate" => "orders",
            "pipeline" => [
                doc! { "$match" => doc! { "_id" => 1i32 } },
                doc! { "$lookup" => doc! { "from" => "customers", "localField" => "customer", "foreignField" => "_id", "as" => "customer_doc" } },
            ],
            "$db" => "app",
        },
        &mut session,
    );
    let Value::Document(order) = &batch(&joined)[0] else {
        panic!("order");
    };
    let Some(Value::Array(customers)) = order.get("customer_doc") else {
        panic!("lookup result");
    };
    assert_eq!(customers.len(), 1);
}

fn scram_login(server: &Server, session: &mut SessionState, user: &str, password: &str) -> Document {
    let client_nonce = "testClientNonce";
    let client_first_bare = format!("n={user},r={client_nonce}");
    let start = dispatch(
        server,
        &doc! {
            "saslStart" => 1i32,
            "mechanism" => "SCRAM-SHA-256",
            "payload" => Value::Binary(bson::Binary::new(0, format!("n,,{client_first_bare}").into_bytes())),
            "$db" => "admin",
        },
        session,
    );
    assert!(ok(&start), "{start:?}");
    let Value::Binary(payload) = start.get("payload").unwrap() else {
        panic!("payload");
    };
    let server_first = String::from_utf8(payload.bytes.clone()).unwrap();
    let mut attributes = std::collections::HashMap::new();
    for part in server_first.split(',') {
        let (key, value) = part.split_once('=').unwrap();
        attributes.insert(key.to_string(), value.to_string());
    }
    let combined = attributes.get("r").unwrap();
    let salt = base64::engine::general_purpose::STANDARD
        .decode(attributes.get("s").unwrap())
        .unwrap();
    let iterations: u32 = attributes.get("i").unwrap().parse().unwrap();
    let client_final = format!("c=biws,r={combined}");
    let auth_message = format!("{client_first_bare},{server_first},{client_final}");
    let proof = client_proof(
        auth::Mechanism::ScramSha256,
        password.as_bytes().to_vec(),
        &salt,
        iterations,
        auth_message.as_bytes(),
    );
    let final_message = format!("{client_final},p={}", base64::engine::general_purpose::STANDARD.encode(proof));
    let conversation_id = match start.get("conversationId").unwrap() {
        Value::Int32(id) => *id,
        _ => panic!("conversation id"),
    };
    dispatch(
        server,
        &doc! {
            "saslContinue" => 1i32,
            "conversationId" => conversation_id,
            "payload" => Value::Binary(bson::Binary::new(0, final_message.into_bytes())),
            "$db" => "admin",
        },
        session,
    )
}

#[test]
fn auth_requires_login_and_scram_grants_role_access() {
    let dir = TestDir::new();
    let server = open(&dir, true);
    let mut admin_session = session();

    let denied = dispatch(&server, &doc! { "find" => "c", "$db" => "app" }, &mut admin_session);
    assert!(!ok(&denied));
    assert_eq!(denied.get("code"), Some(&Value::Int32(13)));

    let created = dispatch(
        &server,
        &doc! {
            "createUser" => "root",
            "pwd" => "correct horse",
            "roles" => [doc! { "role" => "root", "db" => "admin" }],
            "$db" => "admin",
        },
        &mut admin_session,
    );
    assert!(ok(&created), "{created:?}");

    let mut client = session();
    let login = scram_login(&server, &mut client, "root", "correct horse");
    assert!(ok(&login), "{login:?}");
    let Value::Binary(payload) = login.get("payload").unwrap() else {
        panic!("payload");
    };
    assert!(String::from_utf8_lossy(&payload.bytes).starts_with("v="));

    let allowed = dispatch(
        &server,
        &doc! { "insert" => "c", "documents" => [doc! { "_id" => 1i32 }], "$db" => "app" },
        &mut client,
    );
    assert!(ok(&allowed), "{allowed:?}");

    let info = dispatch(
        &server,
        &doc! { "usersInfo" => "root", "$db" => "admin" },
        &mut client,
    );
    assert!(ok(&info));
    let Some(Value::Array(users)) = info.get("users") else {
        panic!("users");
    };
    assert_eq!(users.len(), 1);
}

#[test]
fn transactions_are_isolated_until_commit_and_abort_discards() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut writer = session();

    dispatch(
        &server,
        &doc! {
            "insert" => "tx",
            "documents" => [doc! { "_id" => 1i32, "value" => "original" }],
            "$db" => "app",
        },
        &mut writer,
    );

    let begun = dispatch(
        &server,
        &doc! { "startTransaction" => 1i32, "txnNumber" => 1i64, "lsid" => doc! { "id" => "s1" }, "$db" => "app" },
        &mut writer,
    );
    assert!(ok(&begun), "{begun:?}");
    dispatch(
        &server,
        &doc! { "insert" => "tx", "documents" => [doc! { "_id" => 2i32, "value" => "pending" }], "txnNumber" => 1i64, "$db" => "app" },
        &mut writer,
    );
    let inside = dispatch(
        &server,
        &doc! { "find" => "tx", "filter" => doc! {}, "$db" => "app" },
        &mut writer,
    );
    assert_eq!(batch(&inside).len(), 2);
    let aborted = dispatch(&server, &doc! { "abortTransaction" => 1i32, "$db" => "app" }, &mut writer);
    assert!(ok(&aborted));
    let mut other = session();
    let after_abort = dispatch(&server, &doc! { "find" => "tx", "filter" => doc! {}, "$db" => "app" }, &mut other);
    assert_eq!(batch(&after_abort).len(), 1);

    dispatch(
        &server,
        &doc! { "startTransaction" => 1i32, "txnNumber" => 2i64, "$db" => "app" },
        &mut writer,
    );
    dispatch(
        &server,
        &doc! { "update" => "tx", "updates" => [doc! { "q" => doc! { "_id" => 1i32 }, "u" => doc! { "$set" => doc! { "value" => "changed" } } }], "txnNumber" => 2i64, "$db" => "app" },
        &mut writer,
    );
    let committed = dispatch(&server, &doc! { "commitTransaction" => 1i32, "$db" => "app" }, &mut writer);
    assert!(ok(&committed), "{committed:?}");
    let visible = dispatch(
        &server,
        &doc! { "find" => "tx", "filter" => doc! { "_id" => 1i32 }, "$db" => "app" },
        &mut other,
    );
    let Value::Document(document) = &batch(&visible)[0] else {
        panic!("document");
    };
    assert_eq!(document.get("value"), Some(&Value::String("changed".into())));
}

#[test]
fn change_stream_reports_inserts_and_supports_resume() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    dispatch(
        &server,
        &doc! { "insert" => "events", "documents" => [doc! { "_id" => 1i32 }], "$db" => "app" },
        &mut session,
    );
    let started = dispatch(
        &server,
        &doc! {
            "aggregate" => "events",
            "pipeline" => [doc! { "$changeStream" => doc! {} }],
            "batchSize" => 10i32,
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&started), "{started:?}");
    let first = batch(&started);
    assert_eq!(first.len(), 1);
    let Value::Document(event) = &first[0] else {
        panic!("event");
    };
    assert_eq!(event.get("operationType"), Some(&Value::String("insert".into())));
    let id = cursor_id(&started);
    assert_ne!(id, 0);

    dispatch(
        &server,
        &doc! { "insert" => "events", "documents" => [doc! { "_id" => 2i32 }], "$db" => "app" },
        &mut session,
    );
    let more = dispatch(
        &server,
        &doc! { "getMore" => id, "collection" => "$cmd.aggregate", "batchSize" => 10i32, "$db" => "app" },
        &mut session,
    );
    let second = batch(&more);
    assert_eq!(second.len(), 1);
    let Value::Document(event) = &second[0] else {
        panic!("event");
    };
    let Value::Document(full) = event.get("fullDocument").unwrap() else {
        panic!("fullDocument");
    };
    assert_eq!(full.get("_id"), Some(&Value::Int32(2)));
    let Value::Document(cursor) = more.get("cursor").unwrap() else {
        panic!("cursor");
    };
    assert!(cursor.contains_key("postBatchResumeToken"));
}

#[test]
fn errors_use_mongodb_shape_and_stats_are_reported() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();
    let unknown = dispatch(&server, &doc! { "notACommand" => 1i32, "$db" => "app" }, &mut session);
    assert!(!ok(&unknown));
    assert_eq!(unknown.get("code"), Some(&Value::Int32(59)));
    assert_eq!(unknown.get("codeName"), Some(&Value::String("CommandNotFound".into())));
    assert!(unknown.contains_key("errmsg"));

    dispatch(
        &server,
        &doc! { "insert" => "stats", "documents" => [doc! { "_id" => 1i32, "x" => 1i32 }], "$db" => "app" },
        &mut session,
    );
    let coll = dispatch(&server, &doc! { "collStats" => "stats", "$db" => "app" }, &mut session);
    assert!(ok(&coll));
    assert_eq!(coll.get("count"), Some(&Value::Int64(1)));
    let db = dispatch(&server, &doc! { "dbStats" => 1i32, "$db" => "app" }, &mut session);
    assert!(ok(&db));
    assert_eq!(db.get("collections"), Some(&Value::Int64(1)));
    let collections = dispatch(&server, &doc! { "listCollections" => 1i32, "$db" => "app" }, &mut session);
    assert_eq!(batch(&collections).len(), 1);
}

#[test]
fn bulk_write_distinct_and_cursor_kill_commands_work() {
    let dir = TestDir::new();
    let server = open(&dir, false);
    let mut session = session();

    let bulk = dispatch(
        &server,
        &doc! {
            "bulkWrite" => "bulk",
            "ops" => [
                doc! { "insertOne" => doc! { "document" => doc! { "_id" => 1i32, "v" => 1i32, "tags" => ["a", "b"] } } },
                doc! { "updateOne" => doc! { "filter" => doc! { "_id" => 1i32 }, "update" => doc! { "$inc" => doc! { "v" => 1i32 } } } },
                doc! { "insertOne" => doc! { "document" => doc! { "_id" => 2i32, "v" => 2i32 } } },
                doc! { "deleteOne" => doc! { "filter" => doc! { "_id" => 2i32 } } },
            ],
            "ordered" => true,
            "$db" => "app",
        },
        &mut session,
    );
    assert!(ok(&bulk), "{bulk:?}");
    assert_eq!(bulk.get("insertedCount"), Some(&Value::Int64(2)));
    assert_eq!(bulk.get("matchedCount"), Some(&Value::Int64(1)));
    assert_eq!(bulk.get("modifiedCount"), Some(&Value::Int64(1)));
    assert_eq!(bulk.get("deletedCount"), Some(&Value::Int64(1)));
    let remaining = dispatch(
        &server,
        &doc! { "find" => "bulk", "filter" => doc! {}, "$db" => "app" },
        &mut session,
    );
    assert_eq!(batch(&remaining).len(), 1);

    let distinct = dispatch(
        &server,
        &doc! { "distinct" => "bulk", "key" => "v", "$db" => "app" },
        &mut session,
    );
    assert!(ok(&distinct), "{distinct:?}");
    assert_eq!(distinct.get("values"), Some(&Value::Array(vec![Value::Int32(2)])));
    let tags = dispatch(
        &server,
        &doc! { "distinct" => "bulk", "key" => "tags", "$db" => "app" },
        &mut session,
    );
    assert_eq!(
        tags.get("values"),
        Some(&Value::Array(vec![
            Value::String("a".into()),
            Value::String("b".into()),
        ]))
    );

    dispatch(
        &server,
        &doc! {
            "insert" => "cursor",
            "documents" => [doc! { "_id" => 1i32 }, doc! { "_id" => 2i32 }, doc! { "_id" => 3i32 }],
            "$db" => "app",
        },
        &mut session,
    );
    let found = dispatch(
        &server,
        &doc! { "find" => "cursor", "filter" => doc! {}, "batchSize" => 1i32, "$db" => "app" },
        &mut session,
    );
    assert_eq!(batch(&found).len(), 1);
    let id = cursor_id(&found);
    assert_ne!(id, 0);
    let killed = dispatch(
        &server,
        &doc! { "killCursors" => "cursor", "cursors" => [id], "$db" => "app" },
        &mut session,
    );
    assert!(ok(&killed), "{killed:?}");
    assert_eq!(
        killed.get("cursorsKilled"),
        Some(&Value::Array(vec![Value::Int64(id)]))
    );
    let gone = dispatch(
        &server,
        &doc! { "getMore" => id, "collection" => "cursor", "$db" => "app" },
        &mut session,
    );
    assert_eq!(gone.get("code"), Some(&Value::Int32(43)));
}
