//! CRUD, query, index-backed reads and aggregation commands.

use crate::commands::{ensure_document_id, string_field};
use crate::cursor::{Cursor, CursorKind};
use crate::lookup::ServerLookup;
use crate::session::TxnUpdate;
use crate::{value_as_i64, CommandError, Server, SessionState};
use aggregation::PipelineContext;
use auth::Action;
use bson::{compare_values, doc, Document, Value};
use query_engine::{apply_projection, apply_update, build_upsert_document, is_replacement, matches};
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::time::Instant;
use storage::WriteOp;

type DocPair = (Option<indexing::DocId>, Document);

impl Server {
    pub(crate) fn find(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "find")?;
        self.authorize_action(session, Action::Find, db, Some(&name))?;
        let filter = document_field(command, "filter")?.unwrap_or_default();
        let sort = document_field(command, "sort")?;
        let projection = document_field(command, "projection")?;
        let hint = self.parse_hint(db, &name, command.get("hint"))?;
        let skip = non_negative(command, "skip")? as usize;
        let raw_limit = command.get("limit").and_then(value_as_i64).unwrap_or(0);
        let mut single_batch = command
            .get("singleBatch")
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        let limit = if raw_limit < 0 {
            single_batch = true;
            (-raw_limit) as usize
        } else {
            raw_limit as usize
        };
        let batch_size = batch_size(command, 101);

        let mut documents = self.matching_documents(session, db, &name, &filter, hint.as_ref())?;
        if let Some(sort) = &sort {
            sort_pairs(&mut documents, sort)?;
        }
        if skip > 0 {
            documents = documents.into_iter().skip(skip).collect();
        }
        if limit > 0 {
            documents.truncate(limit);
        }
        let mut projected: Vec<Document> = documents
            .into_iter()
            .map(|(_, document)| apply_projection(&document, projection.as_ref()))
            .collect::<Result<_, _>>()?;
        let take = batch_size.min(projected.len());
        let remaining: Vec<Document> = projected.drain(take..).collect();
        let first_batch: Vec<Value> = projected.into_iter().map(Value::Document).collect();
        let id = if remaining.is_empty() || single_batch {
            if let Some(collection) = self.storage.collection(db, &name) {
                let _ = collection;
            }
            0
        } else {
            let cursor_id = self.cursors.allocate_id();
            self.cursors.insert(Cursor {
                id: cursor_id,
                db: db.to_string(),
                namespace: format!("{db}.{name}"),
                collection: name.clone(),
                batch_size,
                kind: CursorKind::Static {
                    remaining: VecDeque::from(remaining),
                },
                created_ms: crate::now_millis(),
            });
            cursor_id
        };
        Ok(doc! {
            "cursor" => doc! {
                "firstBatch" => Value::Array(first_batch),
                "id" => id,
                "ns" => format!("{db}.{name}"),
            },
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn explain(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let spec = match command.get("explain") {
            Some(Value::Document(spec)) => spec.clone(),
            _ => return Err(CommandError::bad_value("explain requires a document")),
        };
        let name = string_field(&spec, "find")?;
        self.authorize_action(session, Action::Find, db, Some(&name))?;
        let filter = document_field(&spec, "filter")?.unwrap_or_default();
        let sort = document_field(&spec, "sort")?;
        let hint = self.parse_hint(db, &name, spec.get("hint"))?;
        let skip = non_negative(&spec, "skip")? as usize;
        let limit = spec
            .get("limit")
            .and_then(value_as_i64)
            .unwrap_or(0)
            .unsigned_abs() as usize;
        let started = Instant::now();
        let (mut documents, examined) =
            self.matching_documents_stats(session, db, &name, &filter, hint.as_ref())?;
        if let Some(sort) = &sort {
            sort_pairs(&mut documents, sort)?;
        }
        if skip > 0 {
            documents = documents.into_iter().skip(skip).collect();
        }
        if limit > 0 {
            documents.truncate(limit);
        }
        let n_returned = documents.len() as i64;
        let elapsed = started.elapsed().as_millis() as i64;
        let index = if session.transaction.is_none() {
            self.storage
                .collection(db, &name)
                .and_then(|collection| collection.explain_index(&filter, hint.as_ref(), None))
        } else {
            None
        };
        let mut stage = match &index {
            Some(spec) => doc! {
                "stage" => "IXSCAN",
                "keyPattern" => spec.key.clone(),
                "indexName" => spec.name.clone(),
                "direction" => "forward",
            },
            None => doc! { "stage" => "COLLSCAN", "direction" => "forward" },
        };
        if let Some(sort) = &sort {
            stage = doc! {
                "stage" => "SORT",
                "sortPattern" => sort.clone(),
                "inputStage" => Value::Document(stage),
            };
        }
        if skip > 0 {
            stage = doc! {
                "stage" => "SKIP",
                "skipAmount" => skip as i64,
                "inputStage" => Value::Document(stage),
            };
        }
        if limit > 0 {
            stage = doc! {
                "stage" => "LIMIT",
                "limitAmount" => limit as i64,
                "inputStage" => Value::Document(stage),
            };
        }
        let total_keys = if index.is_some() { examined as i64 } else { 0 };
        Ok(doc! {
            "explainVersion" => "1",
            "command" => Value::Document(spec),
            "queryPlanner" => doc! {
                "namespace" => format!("{db}.{name}"),
                "indexFilterSet" => false,
                "parsedQuery" => filter,
                "winningPlan" => stage.clone(),
                "rejectedPlans" => Value::Array(Vec::new()),
            },
            "executionStats" => doc! {
                "executionSuccess" => true,
                "nReturned" => n_returned,
                "executionTimeMillis" => elapsed,
                "totalKeysExamined" => total_keys,
                "totalDocsExamined" => examined as i64,
                "executionStages" => Value::Document(stage),
            },
            "ok" => 1.0f64,
        })
    }

    fn parse_hint(
        &self,
        db: &str,
        collection_name: &str,
        value: Option<&Value>,
    ) -> Result<Option<Document>, CommandError> {
        match value {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Document(document)) => Ok(Some(document.clone())),
            Some(Value::String(index_name)) => {
                let collection = self
                    .storage
                    .collection(db, collection_name)
                    .ok_or_else(|| {
                        CommandError::bad_value(format!("hint index {index_name} not found"))
                    })?;
                match collection.explain_index(&Document::new(), None, Some(index_name)) {
                    Some(spec) => Ok(Some(spec.key)),
                    None => Err(CommandError::bad_value(format!(
                        "hint index {index_name} not found"
                    ))),
                }
            }
            _ => Err(CommandError::bad_value(
                "hint must be a document or index name",
            )),
        }
    }

    pub(crate) fn insert(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "insert")?;
        self.authorize_action(session, Action::Insert, db, Some(&name))?;
        let documents = array_field(command, "documents")?;
        if documents.is_empty() {
            return Err(CommandError::bad_value("insert requires at least one document"));
        }
        let ordered = command
            .get("ordered")
            .and_then(|value| value.as_bool())
            .unwrap_or(true);
        let documents: Vec<Document> = documents
            .into_iter()
            .map(|value| match value {
                Value::Document(document) => Ok(ensure_document_id(document)),
                _ => Err(CommandError::bad_value("documents entries must be documents")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if session.transaction.is_some() {
            let mut count = 0u64;
            for document in &documents {
                self.record_operation(
                    session,
                    replication::Operation::Insert {
                        ns: replication::Namespace::new(db, &name),
                        document: document.clone(),
                    },
                );
                if let Some(transaction) = session.transaction.as_mut() {
                    transaction.collection(db, &name).inserts.push(document.clone());
                }
                count += 1;
            }
            return Ok(doc! { "n" => count as i64, "ok" => 1.0f64 });
        }
        if ordered {
            let mut ops = Vec::with_capacity(documents.len());
            let mut entries = Vec::with_capacity(documents.len());
            let count = documents.len() as i64;
            for document in documents {
                ops.push(WriteOp::Insert {
                    database: db.to_string(),
                    collection: name.clone(),
                    document: document.clone(),
                });
                entries.push(replication::OplogEntry::new(
                    self.next_oplog_timestamp(),
                    crate::now_millis(),
                    replication::Operation::Insert {
                        ns: replication::Namespace::new(db, &name),
                        document,
                    },
                ));
            }
            return match self.commit_ops(ops, entries) {
                Ok(_) => Ok(doc! { "n" => count, "ok" => 1.0f64 }),
                Err(error) => Ok(write_error(error, 0)),
            };
        }
        let mut inserted = 0u64;
        let mut errors = Vec::new();
        for (index, document) in documents.into_iter().enumerate() {
            let entry = replication::OplogEntry::new(
                self.next_oplog_timestamp(),
                crate::now_millis(),
                replication::Operation::Insert {
                    ns: replication::Namespace::new(db, &name),
                    document: document.clone(),
                },
            );
            match self.commit_ops(
                vec![WriteOp::Insert {
                    database: db.to_string(),
                    collection: name.clone(),
                    document,
                }],
                vec![entry],
            ) {
                Ok(_) => inserted += 1,
                Err(error) => errors.push(Value::Document(doc! {
                    "index" => index as i32,
                    "code" => error.code,
                    "errmsg" => error.message,
                })),
            }
        }
        let mut reply = doc! { "n" => inserted as i64, "ok" => 1.0f64 };
        if !errors.is_empty() {
            reply.insert("writeErrors", Value::Array(errors));
        }
        Ok(reply)
    }

    pub(crate) fn update(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "update")?;
        self.authorize_action(session, Action::Update, db, Some(&name))?;
        let updates = array_field(command, "updates")?;
        if updates.is_empty() {
            return Err(CommandError::bad_value("update requires at least one update"));
        }
        let collection_lock = self.collection_lock(db, &name);
        let _write_guard = collection_lock.lock();
        let ordered = command
            .get("ordered")
            .and_then(|value| value.as_bool())
            .unwrap_or(true);
        let mut total_matched = 0i64;
        let mut total_modified = 0i64;
        let mut upserted: Vec<Value> = Vec::new();
        let mut operations = Vec::new();
        let mut oplog = Vec::new();
        let mut write_errors: Vec<Value> = Vec::new();

        for (index, spec) in updates.iter().enumerate() {
            let Value::Document(spec) = spec else {
                return Err(CommandError::bad_value("update entries must be documents"));
            };
            if spec.contains_key("arrayFilters") {
                return Err(CommandError::failed_to_parse(
                    "arrayFilters are not supported by this engine",
                ));
            }
            let filter = document_field(spec, "q")?.unwrap_or_default();
            let update = match spec.get("u") {
                Some(Value::Document(update)) => update.clone(),
                Some(Value::Array(_)) => {
                    return Err(CommandError::failed_to_parse(
                        "pipeline updates are not supported",
                    ))
                }
                _ => return Err(CommandError::bad_value("update 'u' must be a document")),
            };
            let multi = spec.get("multi").and_then(|value| value.as_bool()).unwrap_or(false);
            let upsert = spec.get("upsert").and_then(|value| value.as_bool()).unwrap_or(false);
            let hint = self.parse_hint(
                db,
                &name,
                spec.get("hint").or_else(|| command.get("hint")),
            )?;
            let replacement = is_replacement(&update)?;

            if session.transaction.is_some() {
                let matches_list = self.matching_documents(session, db, &name, &filter, hint.as_ref())?;
                let mut modified_here = 0;
                if matches_list.is_empty() && upsert {
                    let document = ensure_document_id(build_upsert_document(&filter, &update)?);
                    self.record_operation(
                        session,
                        replication::Operation::Insert {
                            ns: replication::Namespace::new(db, &name),
                            document: document.clone(),
                        },
                    );
                    if let Some(transaction) = session.transaction.as_mut() {
                        transaction.collection(db, &name).inserts.push(document.clone());
                    }
                    total_matched += 1;
                    upserted.push(Value::Document(doc! {
                        "index" => index as i32,
                        "_id" => document.get("_id").cloned().unwrap_or(Value::Null),
                    }));
                } else {
                    for (id, base) in matches_list.into_iter().take(if multi { usize::MAX } else { 1 }) {
                        let outcome = apply_update(&base, &update, false)?;
                        if let Some(id) = id {
                            let original = self
                                .transaction_original(session, db, &name, id)
                                .unwrap_or_else(|| base.clone());
                            let transaction = session.transaction.as_mut().unwrap();
                            let staged = transaction.collection(db, &name);
                            staged.updates.insert(
                                id,
                                TxnUpdate {
                                    old: original.clone(),
                                    new: outcome.document.clone(),
                                },
                            );
                            if outcome.changed {
                                let key = key_of(&original);
                                if let Some(id_value) = key.get("_id") {
                                    self.clear_staged_events(session, db, &name, id_value);
                                }
                                self.record_operation(
                                    session,
                                    update_operation(db, &name, id, &original, &outcome.document, replacement),
                                );
                            }
                        } else if let Some(transaction) = session.transaction.as_mut() {
                            let inserts = &mut transaction.collection(db, &name).inserts;
                            if let Some(position) = inserts.iter().position(|document| document == &base) {
                                inserts[position] = outcome.document.clone();
                            }
                        }
                        if outcome.changed {
                            modified_here += 1;
                        }
                        total_matched += 1;
                    }
                }
                total_modified += modified_here;
                continue;
            }

            let matches_list = self.matching_documents(session, db, &name, &filter, hint.as_ref())?;
            if matches_list.is_empty() && upsert {
                let mut document = ensure_document_id(build_upsert_document(&filter, &update)?);
                document = ensure_document_id(document);
                operations.push(WriteOp::Insert {
                    database: db.to_string(),
                    collection: name.clone(),
                    document: document.clone(),
                });
                oplog.push(replication::OplogEntry::new(
                    self.next_oplog_timestamp(),
                    crate::now_millis(),
                    replication::Operation::Insert {
                        ns: replication::Namespace::new(db, &name),
                        document: document.clone(),
                    },
                ));
                total_matched += 1;
                upserted.push(Value::Document(doc! {
                    "index" => index as i32,
                    "_id" => document.get("_id").cloned().unwrap_or(Value::Null),
                }));
                continue;
            }
            for (id, base) in matches_list.into_iter().take(if multi { usize::MAX } else { 1 }) {
                let Some(id) = id else {
                    continue;
                };
                let outcome = apply_update(&base, &update, false)?;
                operations.push(WriteOp::Replace {
                    database: db.to_string(),
                    collection: name.clone(),
                    docid: id,
                    document: outcome.document.clone(),
                });
                oplog.push(replication::OplogEntry::new(
                    self.next_oplog_timestamp(),
                    crate::now_millis(),
                    update_operation(db, &name, id, &base, &outcome.document, replacement),
                ));
                if outcome.changed {
                    total_modified += 1;
                }
                total_matched += 1;
            }
            let _ = ordered;
        }

        if session.transaction.is_none() && (!operations.is_empty() || !oplog.is_empty()) {
            if let Err(error) = self.commit_ops(operations, oplog) {
                write_errors.push(Value::Document(doc! {
                    "index" => 0i32,
                    "code" => error.code,
                    "errmsg" => error.message,
                }));
                total_matched = 0;
                total_modified = 0;
                upserted.clear();
            }
        }
        let mut reply = doc! {
            "n" => total_matched,
            "nModified" => total_modified,
            "ok" => 1.0f64,
        };
        if !upserted.is_empty() {
            reply.insert("upserted", Value::Array(upserted));
        }
        if !write_errors.is_empty() {
            reply.insert("writeErrors", Value::Array(write_errors));
        }
        Ok(reply)
    }

    pub(crate) fn delete(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "delete")?;
        self.authorize_action(session, Action::Remove, db, Some(&name))?;
        let deletes = array_field(command, "deletes")?;
        if deletes.is_empty() {
            return Err(CommandError::bad_value("delete requires at least one statement"));
        }
        let collection_lock = self.collection_lock(db, &name);
        let _write_guard = collection_lock.lock();
        let mut deleted = 0i64;
        let mut operations = Vec::new();
        let mut oplog = Vec::new();
        for spec in deletes {
            let Value::Document(spec) = spec else {
                return Err(CommandError::bad_value("delete entries must be documents"));
            };
            let filter = document_field(&spec, "q")?.unwrap_or_default();
            let limit = spec.get("limit").and_then(value_as_i64).unwrap_or(0);
            let hint = self.parse_hint(
                db,
                &name,
                spec.get("hint").or_else(|| command.get("hint")),
            )?;
            let targets = self.matching_documents(session, db, &name, &filter, hint.as_ref())?;
            let take = if limit == 1 { 1 } else { usize::MAX };
            for (id, base) in targets.into_iter().take(take) {
                if session.transaction.is_some() {
                    let staged_key = base.get("_id").cloned();
                    if let Some(id) = id {
                        if let Some(transaction) = session.transaction.as_mut() {
                            let staged = transaction.collection(db, &name);
                            staged.updates.remove(&id);
                            staged.deletes.insert(id);
                        }
                    } else if let Some(transaction) = session.transaction.as_mut() {
                        let inserts = &mut transaction.collection(db, &name).inserts;
                        if let Some(position) = inserts.iter().position(|document| document == &base) {
                            inserts.remove(position);
                        }
                    }
                    if let Some(key) = staged_key {
                        self.clear_staged_events(session, db, &name, &key);
                    }
                    if id.is_some() {
                        self.record_operation(
                            session,
                            replication::Operation::Delete {
                                ns: replication::Namespace::new(db, &name),
                                document_key: key_of(&base),
                            },
                        );
                    }
                } else if let Some(id) = id {
                    operations.push(WriteOp::Delete {
                        database: db.to_string(),
                        collection: name.clone(),
                        docid: id,
                    });
                    oplog.push(replication::OplogEntry::new(
                        self.next_oplog_timestamp(),
                        crate::now_millis(),
                        replication::Operation::Delete {
                            ns: replication::Namespace::new(db, &name),
                            document_key: key_of(&base),
                        },
                    ));
                }
                deleted += 1;
            }
        }
        if session.transaction.is_none() && !operations.is_empty() {
            self.commit_ops(operations, oplog)?;
        }
        Ok(doc! { "n" => deleted, "ok" => 1.0f64 })
    }

    pub(crate) fn find_and_modify(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let command_key = command
            .keys()
            .find(|key| key.eq_ignore_ascii_case("findAndModify") || key.eq_ignore_ascii_case("findandmodify"))
            .ok_or_else(|| CommandError::failed_to_parse("findAndModify is required"))?;
        let name = match command.get(command_key) {
            Some(Value::String(name)) => name.clone(),
            _ => return Err(CommandError::bad_value("findAndModify requires a collection")),
        };
        let remove = command.get("remove").and_then(|value| value.as_bool()).unwrap_or(false);
        let action = if remove { Action::Remove } else { Action::Update };
        self.authorize_action(session, action, db, Some(&name))?;
        let collection_lock = self.collection_lock(db, &name);
        let _write_guard = collection_lock.lock();
        let filter = document_field(command, "query")?.unwrap_or_default();
        let sort = document_field(command, "sort")?;
        let projection = document_field(command, "fields")?;
        let want_new = command.get("new").and_then(|value| value.as_bool()).unwrap_or(false);
        let upsert = command.get("upsert").and_then(|value| value.as_bool()).unwrap_or(false);

        let mut matches_list = self.matching_documents(session, db, &name, &filter, None)?;
        if let Some(sort) = &sort {
            sort_pairs(&mut matches_list, sort)?;
        }
        let selected = matches_list.into_iter().next();
        if remove {
            let Some((id, base)) = selected else {
                return Ok(doc! {
                    "value" => Value::Null,
                    "lastErrorObject" => doc! { "n" => 0i32, "updatedExisting" => false },
                    "ok" => 1.0f64,
                });
            };
            self.delete_one_selected(session, db, &name, id, &base)?;
            let value = apply_projection(&base, projection.as_ref())?;
            return Ok(doc! {
                "value" => Value::Document(value),
                "lastErrorObject" => doc! { "n" => 1i32, "updatedExisting" => true },
                "ok" => 1.0f64,
            });
        }
        let update = match command.get("update") {
            Some(Value::Document(update)) => update.clone(),
            Some(Value::Array(_)) => {
                return Err(CommandError::failed_to_parse("pipeline updates are not supported"))
            }
            _ => return Err(CommandError::bad_value("findAndModify requires 'update'")),
        };
        let replacement = is_replacement(&update)?;
        let Some((id, base)) = selected else {
            if !upsert {
                return Ok(doc! {
                    "value" => Value::Null,
                    "lastErrorObject" => doc! { "n" => 0i32, "updatedExisting" => false },
                    "ok" => 1.0f64,
                });
            }
            let document = ensure_document_id(build_upsert_document(&filter, &update)?);
            let returned = if want_new { document.clone() } else { Document::new() };
            if session.transaction.is_some() {
                self.record_operation(
                    session,
                    replication::Operation::Insert {
                        ns: replication::Namespace::new(db, &name),
                        document: document.clone(),
                    },
                );
                if let Some(transaction) = session.transaction.as_mut() {
                    transaction.collection(db, &name).inserts.push(document.clone());
                }
            } else {
                self.commit_ops(
                    vec![WriteOp::Insert {
                        database: db.to_string(),
                        collection: name.clone(),
                        document: document.clone(),
                    }],
                    vec![replication::OplogEntry::new(
                        self.next_oplog_timestamp(),
                        crate::now_millis(),
                        replication::Operation::Insert {
                            ns: replication::Namespace::new(db, &name),
                            document: document.clone(),
                        },
                    )],
                )?;
            }
            return Ok(doc! {
                "value" => if want_new { Value::Document(apply_projection(&returned, projection.as_ref())?) } else { Value::Null },
                "lastErrorObject" => doc! {
                    "n" => 1i32,
                    "updatedExisting" => false,
                    "upserted" => document.get("_id").cloned().unwrap_or(Value::Null),
                },
                "ok" => 1.0f64,
            });
        };
        let outcome = apply_update(&base, &update, false)?;
        if session.transaction.is_some() {
            if let Some(id) = id {
                if let Some(transaction) = session.transaction.as_mut() {
                    let staged = transaction.collection(db, &name);
                    staged.updates.insert(
                        id,
                        TxnUpdate {
                            old: base.clone(),
                            new: outcome.document.clone(),
                        },
                    );
                }
                if outcome.changed {
                    if let Some(id_value) = base.get("_id") {
                        self.clear_staged_events(session, db, &name, id_value);
                    }
                    self.record_operation(
                        session,
                        update_operation(db, &name, id, &base, &outcome.document, replacement),
                    );
                }
            } else if let Some(transaction) = session.transaction.as_mut() {
                let inserts = &mut transaction.collection(db, &name).inserts;
                if let Some(position) = inserts.iter().position(|document| document == &base) {
                    inserts[position] = outcome.document.clone();
                }
            }
        } else if let Some(id) = id {
            self.record_operation_direct(
                db,
                &name,
                id,
                &base,
                &outcome.document,
                replacement,
            )?;
        }
        let returned = if want_new { &outcome.document } else { &base };
        Ok(doc! {
            "value" => Value::Document(apply_projection(returned, projection.as_ref())?),
            "lastErrorObject" => doc! { "n" => 1i32, "updatedExisting" => true },
            "ok" => 1.0f64,
        })
    }

    fn delete_one_selected(
        &self,
        session: &mut SessionState,
        db: &str,
        name: &str,
        id: Option<indexing::DocId>,
        base: &Document,
    ) -> Result<(), CommandError> {
        if session.transaction.is_some() {
            let staged_key = base.get("_id").cloned();
            if let Some(id) = id {
                if let Some(transaction) = session.transaction.as_mut() {
                    let staged = transaction.collection(db, name);
                    staged.updates.remove(&id);
                    staged.deletes.insert(id);
                }
            } else if let Some(transaction) = session.transaction.as_mut() {
                let inserts = &mut transaction.collection(db, name).inserts;
                if let Some(position) = inserts.iter().position(|document| document == base) {
                    inserts.remove(position);
                }
            }
            if let Some(key) = staged_key {
                self.clear_staged_events(session, db, name, &key);
            }
            if id.is_some() {
                self.record_operation(
                    session,
                    replication::Operation::Delete {
                        ns: replication::Namespace::new(db, name),
                        document_key: key_of(base),
                    },
                );
            }
            return Ok(());
        }
        if let Some(id) = id {
            self.commit_ops(
                vec![WriteOp::Delete {
                    database: db.to_string(),
                    collection: name.to_string(),
                    docid: id,
                }],
                vec![replication::OplogEntry::new(
                    self.next_oplog_timestamp(),
                    crate::now_millis(),
                    replication::Operation::Delete {
                        ns: replication::Namespace::new(db, name),
                        document_key: key_of(base),
                    },
                )],
            )?;
        }
        Ok(())
    }

    fn record_operation_direct(
        &self,
        db: &str,
        name: &str,
        id: indexing::DocId,
        old: &Document,
        new: &Document,
        replacement: bool,
    ) -> Result<(), CommandError> {
        self.commit_ops(
            vec![WriteOp::Replace {
                database: db.to_string(),
                collection: name.to_string(),
                docid: id,
                document: new.clone(),
            }],
            vec![replication::OplogEntry::new(
                self.next_oplog_timestamp(),
                crate::now_millis(),
                update_operation(db, name, id, old, new, replacement),
            )],
        )?;
        Ok(())
    }

    pub(crate) fn bulk_write(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "bulkWrite")?;
        self.authorize_action(session, Action::Update, db, Some(&name))?;
        let ops = array_field(command, "ops")?;
        let ordered = command
            .get("ordered")
            .and_then(|value| value.as_bool())
            .unwrap_or(true);
        let mut inserted = 0i64;
        let mut matched = 0i64;
        let mut modified = 0i64;
        let mut deleted = 0i64;
        let mut upserted = 0i64;
        let mut write_errors = Vec::new();
        for (index, op) in ops.iter().enumerate() {
            let Value::Document(op) = op else {
                return Err(CommandError::bad_value("bulkWrite ops must be documents"));
            };
            let Some((kind, spec)) = op.iter().next() else {
                return Err(CommandError::bad_value("bulkWrite op is empty"));
            };
            let Value::Document(spec) = spec else {
                return Err(CommandError::bad_value("bulkWrite op payload must be a document"));
            };
            let outcome: Result<Document, CommandError> = match kind {
                "insertOne" => {
                    let document = spec
                        .get("document")
                        .and_then(|value| value.as_document())
                        .ok_or_else(|| CommandError::bad_value("insertOne.document is required"))?;
                    self.insert(
                        &doc! { "insert" => name.clone(), "documents" => Value::Array(vec![Value::Document(document.clone())]), "$db" => db },
                        session,
                        db,
                    )
                }
                "updateOne" | "updateMany" => {
                    let filter = spec
                        .get("filter")
                        .and_then(|value| value.as_document())
                        .cloned()
                        .unwrap_or_default();
                    let update = spec
                        .get("update")
                        .and_then(|value| value.as_document())
                        .ok_or_else(|| CommandError::bad_value("update payload is required"))?;
                    self.update(
                        &doc! {
                            "update" => name.clone(),
                            "updates" => Value::Array(vec![Value::Document(doc! {
                                "q" => filter,
                                "u" => update.clone(),
                                "multi" => kind == "updateMany",
                                "upsert" => spec.get("upsert").and_then(|value| value.as_bool()).unwrap_or(false),
                            })]),
                            "$db" => db,
                        },
                        session,
                        db,
                    )
                }
                "replaceOne" => {
                    let filter = spec
                        .get("filter")
                        .and_then(|value| value.as_document())
                        .cloned()
                        .unwrap_or_default();
                    let replacement = spec
                        .get("replacement")
                        .and_then(|value| value.as_document())
                        .ok_or_else(|| CommandError::bad_value("replacement is required"))?;
                    self.update(
                        &doc! {
                            "update" => name.clone(),
                            "updates" => Value::Array(vec![Value::Document(doc! {
                                "q" => filter,
                                "u" => replacement.clone(),
                                "multi" => false,
                                "upsert" => spec.get("upsert").and_then(|value| value.as_bool()).unwrap_or(false),
                            })]),
                            "$db" => db,
                        },
                        session,
                        db,
                    )
                }
                "deleteOne" | "deleteMany" => {
                    let filter = spec
                        .get("filter")
                        .and_then(|value| value.as_document())
                        .cloned()
                        .unwrap_or_default();
                    self.delete(
                        &doc! {
                            "delete" => name.clone(),
                            "deletes" => Value::Array(vec![Value::Document(doc! {
                                "q" => filter,
                                "limit" => if kind == "deleteOne" { 1i32 } else { 0i32 },
                            })]),
                            "$db" => db,
                        },
                        session,
                        db,
                    )
                }
                other => Err(CommandError::bad_value(format!("unsupported bulkWrite op: {other}"))),
            };
            match outcome {
                Ok(reply) => {
                    if reply.get("writeErrors").is_some() {
                        if let Some(Value::Array(errors)) = reply.get("writeErrors") {
                            for error in errors {
                                if let Value::Document(error) = error {
                                    let mut error = error.clone();
                                    error.insert("index", index as i32);
                                    write_errors.push(Value::Document(error));
                                }
                            }
                        }
                    }
                    inserted += reply.get("n").and_then(value_as_i64).unwrap_or(0).max(0)
                        * if kind == "insertOne" { 1 } else { 0 };
                    if kind.starts_with("update") || kind == "replaceOne" {
                        matched += reply.get("n").and_then(value_as_i64).unwrap_or(0);
                        modified += reply.get("nModified").and_then(value_as_i64).unwrap_or(0);
                        if let Some(Value::Array(values)) = reply.get("upserted") {
                            upserted += values.len() as i64;
                        }
                    }
                    if kind.starts_with("delete") {
                        deleted += reply.get("n").and_then(value_as_i64).unwrap_or(0);
                    }
                }
                Err(error) => {
                    write_errors.push(Value::Document(doc! {
                        "index" => index as i32,
                        "code" => error.code,
                        "errmsg" => error.message,
                    }));
                    if ordered {
                        break;
                    }
                }
            }
        }
        let mut reply = doc! {
            "acknowledged" => true,
            "insertedCount" => inserted,
            "matchedCount" => matched,
            "modifiedCount" => modified,
            "deletedCount" => deleted,
            "upsertedCount" => upserted,
            "ok" => 1.0f64,
        };
        if !write_errors.is_empty() {
            reply.insert("writeErrors", Value::Array(write_errors));
        }
        Ok(reply)
    }

    pub(crate) fn count(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "count")?;
        self.authorize_action(session, Action::Find, db, Some(&name))?;
        let filter = document_field(command, "query")?.unwrap_or_default();
        let hint = self.parse_hint(db, &name, command.get("hint"))?;
        let skip = non_negative(command, "skip")? as usize;
        let limit = non_negative(command, "limit")? as usize;
        let mut documents = self.matching_documents(session, db, &name, &filter, hint.as_ref())?;
        let count = documents
            .len()
            .saturating_sub(skip)
            .min(if limit == 0 { usize::MAX } else { limit });
        documents.clear();
        Ok(doc! { "n" => count as i64, "ok" => 1.0f64 })
    }

    pub(crate) fn distinct(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let name = string_field(command, "distinct")?;
        self.authorize_action(session, Action::Find, db, Some(&name))?;
        let field = string_field(command, "key")?;
        let filter = document_field(command, "query")?.unwrap_or_default();
        let documents = self.matching_documents(session, db, &name, &filter, None)?;
        let mut values: Vec<Value> = Vec::new();
        let mut push = |value: &Value| {
            if !values
                .iter()
                .any(|seen| compare_values(seen, value) == Ordering::Equal)
            {
                values.push(value.clone());
            }
        };
        for (_, document) in documents {
            for value in query_engine::paths::resolve(&document, &field) {
                match value {
                    Value::Array(items) => {
                        for item in items {
                            push(item);
                        }
                    }
                    other => push(other),
                }
            }
        }
        values.sort_by(compare_values);
        Ok(doc! {
            "values" => Value::Array(values),
            "ok" => 1.0f64,
        })
    }

    pub(crate) fn aggregate(
        &self,
        command: &Document,
        session: &mut SessionState,
        db: &str,
    ) -> Result<Document, CommandError> {
        let target = command
            .get("aggregate")
            .ok_or_else(|| CommandError::bad_value("aggregate is required"))?;
        let pipeline = match command.get("pipeline") {
            Some(Value::Array(stages)) => stages
                .iter()
                .map(|stage| match stage {
                    Value::Document(stage) => Ok(stage.clone()),
                    _ => Err(CommandError::bad_value("pipeline stages must be documents")),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => return Err(CommandError::bad_value("pipeline must be an array")),
        };
        let batch_size = batch_size(command, 101);
        if let Some(first) = pipeline.first() {
            if first.contains_key("$changeStream") {
                return self.change_stream_cursor(command, session, db, &pipeline, batch_size);
            }
            for stage in &pipeline {
                if stage.contains_key("$out") || stage.contains_key("$merge") {
                    return Err(CommandError::new(
                        40324,
                        "Location40324",
                        "$out and $merge are not supported",
                    ));
                }
            }
        }
        let name = match target {
            Value::String(name) => name.clone(),
            _ => return Err(CommandError::bad_value("collection aggregation is required")),
        };
        self.authorize_action(session, Action::Find, db, Some(&name))?;
        let input = if session.transaction.is_some() {
            self.visible_documents(session, db, &name)
        } else if let Some(first_filter) = pipeline
            .first()
            .and_then(|stage| stage.get("$match"))
            .and_then(|value| value.as_document())
        {
            let pairs = self.matching_documents(session, db, &name, first_filter, None)?;
            pairs.into_iter().map(|(_, document)| document).collect()
        } else {
            self.load_stored_documents(db, &name)
        };
        let lookup = ServerLookup {
            server: self,
            session: Some(session),
        };
        let context = PipelineContext::new(db).with_resolver(&lookup);
        let mut documents = aggregation::run_with(&pipeline, input, &context)?;
        let take = batch_size.min(documents.len());
        let remaining: Vec<Document> = documents.drain(take..).collect();
        let first_batch: Vec<Value> = documents.into_iter().map(Value::Document).collect();
        let id = if remaining.is_empty() {
            0
        } else {
            let cursor_id = self.cursors.allocate_id();
            self.cursors.insert(Cursor {
                id: cursor_id,
                db: db.to_string(),
                namespace: format!("{db}.{name}"),
                collection: name.clone(),
                batch_size,
                kind: CursorKind::Static {
                    remaining: VecDeque::from(remaining),
                },
                created_ms: crate::now_millis(),
            });
            cursor_id
        };
        Ok(doc! {
            "cursor" => doc! {
                "firstBatch" => Value::Array(first_batch),
                "id" => id,
                "ns" => format!("{db}.{name}"),
            },
            "ok" => 1.0f64,
        })
    }

    fn change_stream_cursor(
        &self,
        command: &Document,
        session: &SessionState,
        db: &str,
        pipeline: &[Document],
        batch_size: usize,
    ) -> Result<Document, CommandError> {
        self.authorize_action(session, Action::Find, db, None)?;
        let spec = pipeline[0]
            .get("$changeStream")
            .and_then(|value| value.as_document())
            .cloned()
            .unwrap_or_default();
        let resume_after = spec
            .get("resumeAfter")
            .or_else(|| spec.get("startAfter"))
            .and_then(replication::ResumeToken::from_value);
        let full_document = match spec.get("fullDocument").and_then(|value| value.as_str()) {
            Some("updateLookup") => replication::FullDocumentOption::UpdateLookup,
            Some("whenAvailable") => replication::FullDocumentOption::WhenAvailable,
            Some("required") => replication::FullDocumentOption::Required,
            _ => replication::FullDocumentOption::Default,
        };
        let operation_types = match spec.get("operationTypes") {
            Some(Value::Array(values)) => Some(
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect(),
            ),
            _ => None,
        };
        let collection_filter = match command.get("aggregate") {
            Some(Value::String(name)) => Some(name.clone()),
            _ => None,
        };
        let options = replication::ChangeStreamOptions {
            resume_after,
            full_document,
            operation_types,
            db: Some(db.to_string()),
            collection: collection_filter,
        };
        let mut cursor = Cursor {
            id: self.cursors.allocate_id(),
            db: db.to_string(),
            namespace: format!("{db}.$cmd.aggregate"),
            collection: "$cmd.aggregate".to_string(),
            batch_size,
            kind: CursorKind::ChangeStream {
                stream: replication::ChangeStreamCursor::new(options),
            },
            created_ms: crate::now_millis(),
        };
        self.replenish_change_stream_for(&mut cursor, session);
        let batch = cursor.next_batch(batch_size);
        let token = match &cursor.kind {
            CursorKind::ChangeStream { stream } => stream.post_batch_resume_token(),
            _ => None,
        };
        let reply = doc! {
            "cursor" => {
                let mut cursor_doc = doc! {
                    "firstBatch" => Value::Array(batch.into_iter().map(Value::Document).collect()),
                    "id" => cursor.id,
                    "ns" => cursor.namespace.clone(),
                };
                if let Some(token) = token {
                    cursor_doc.insert("postBatchResumeToken", token);
                }
                cursor_doc
            },
            "ok" => 1.0f64,
        };
        self.cursors.insert(cursor);
        Ok(reply)
    }

    fn replenish_change_stream_for(&self, cursor: &mut Cursor, session: &SessionState) {
        let entries = self.read_oplog();
        let server = self;
        let mut lookup = |namespace: &replication::Namespace, key: &Document| {
            server
                .visible_documents(session, &namespace.db, &namespace.collection)
                .into_iter()
                .find(|document| match (document.get("_id"), key.get("_id")) {
                    (Some(left), Some(right)) => left == right,
                    _ => false,
                })
        };
        if let CursorKind::ChangeStream { stream } = &mut cursor.kind {
            stream.push_entries(&entries, Some(&mut lookup));
        }
    }

    fn transaction_original(
        &self,
        session: &SessionState,
        db: &str,
        name: &str,
        id: indexing::DocId,
    ) -> Option<Document> {
        session
            .transaction
            .as_ref()
            .and_then(|transaction| transaction.collection_ref(db, name))
            .and_then(|collection| collection.updates.get(&id))
            .map(|update| update.old.clone())
    }

    pub(crate) fn matching_documents(
        &self,
        session: &SessionState,
        db: &str,
        name: &str,
        filter: &Document,
        hint: Option<&Document>,
    ) -> Result<Vec<DocPair>, CommandError> {
        self.matching_documents_stats(session, db, name, filter, hint)
            .map(|(documents, _)| documents)
    }

    pub(crate) fn matching_documents_stats(
        &self,
        session: &SessionState,
        db: &str,
        name: &str,
        filter: &Document,
        hint: Option<&Document>,
    ) -> Result<(Vec<DocPair>, usize), CommandError> {
        let candidates = if session.transaction.is_some() {
            self.visible_documents_with_ids(session, db, name)
        } else {
            let Some(collection) = self.storage.collection(db, name) else {
                return Ok((Vec::new(), 0));
            };
            let ids = collection.candidate_ids_hinted(filter, hint, None);
            collection
                .fetch_documents(&ids)?
                .into_iter()
                .map(|(id, document)| (Some(id), (*document).clone()))
                .collect()
        };
        let examined = candidates.len();
        let mut matched = Vec::new();
        for (id, document) in candidates {
            if matches(&document, filter)? {
                matched.push((id, document));
            }
        }
        Ok((matched, examined))
    }
}

fn document_field(command: &Document, field: &str) -> Result<Option<Document>, CommandError> {
    match command.get(field) {
        None => Ok(None),
        Some(Value::Document(document)) => Ok(Some(document.clone())),
        _ => Err(CommandError::bad_value(format!("{field} must be a document"))),
    }
}

fn array_field(command: &Document, field: &str) -> Result<Vec<Value>, CommandError> {
    match command.get(field) {
        Some(Value::Array(values)) => Ok(values.clone()),
        _ => Err(CommandError::bad_value(format!("{field} must be an array"))),
    }
}

fn non_negative(command: &Document, field: &str) -> Result<i64, CommandError> {
    let value = command.get(field).and_then(value_as_i64).unwrap_or(0);
    if value < 0 {
        return Err(CommandError::bad_value(format!("{field} must be non-negative")));
    }
    Ok(value)
}

fn batch_size(command: &Document, default: usize) -> usize {
    command
        .get("batchSize")
        .and_then(value_as_i64)
        .filter(|size| *size > 0)
        .map(|size| size as usize)
        .unwrap_or(default)
}

fn sort_pairs(documents: &mut Vec<DocPair>, spec: &Document) -> Result<(), CommandError> {
    query_engine::sort::parse_sort(spec)?;
    documents.sort_by(|(_, left), (_, right)| {
        query_engine::sort::compare_documents(left, right, spec).unwrap_or(Ordering::Equal)
    });
    Ok(())
}

fn key_of(document: &Document) -> Document {
    match document.get("_id") {
        Some(id) => doc! { "_id" => id.clone() },
        None => Document::new(),
    }
}

fn update_operation(
    db: &str,
    name: &str,
    _id: indexing::DocId,
    old: &Document,
    new: &Document,
    replacement: bool,
) -> replication::Operation {
    if replacement {
        return replication::Operation::Replace {
            ns: replication::Namespace::new(db, name),
            document_key: key_of(old),
            document: new.clone(),
        };
    }
    let (updated_fields, removed_fields) = flatten_diff(old, new);
    replication::Operation::Update {
        ns: replication::Namespace::new(db, name),
        document_key: key_of(old),
        updated_fields,
        removed_fields,
        full_document: None,
    }
}

fn flatten_diff(old: &Document, new: &Document) -> (Document, Vec<String>) {
    let mut updated = Document::new();
    let mut removed = Vec::new();
    flatten_diff_inner(old, new, "", &mut updated, &mut removed);
    (updated, removed)
}

fn flatten_diff_inner(
    old: &Document,
    new: &Document,
    prefix: &str,
    updated: &mut Document,
    removed: &mut Vec<String>,
) {
    for key in old.keys() {
        let path = if prefix.is_empty() {
            key.to_string()
        } else {
            format!("{prefix}.{key}")
        };
        match (old.get(key), new.get(key)) {
            (_, None) => removed.push(path),
            (Some(Value::Document(old_inner)), Some(Value::Document(new_inner))) => {
                flatten_diff_inner(old_inner, new_inner, &path, updated, removed);
            }
            (Some(old_value), Some(new_value)) => {
                if compare_values(old_value, new_value) != Ordering::Equal {
                    updated.insert(path, new_value.clone());
                }
            }
            (None, Some(new_value)) => {
                updated.insert(path, new_value.clone());
            }
        }
    }
    for key in new.keys() {
        if !old.contains_key(key) {
            let path = if prefix.is_empty() {
                key.to_string()
            } else {
                format!("{prefix}.{key}")
            };
            if let Some(value) = new.get(key) {
                updated.insert(path, value.clone());
            }
        }
    }
}

fn write_error(error: CommandError, index: i32) -> Document {
    doc! {
        "n" => 0i32,
        "writeErrors" => Value::Array(vec![Value::Document(doc! {
            "index" => index,
            "code" => error.code,
            "errmsg" => error.message,
        })]),
        "ok" => 1.0f64,
    }
}
