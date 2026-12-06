//! Aggregation pipeline execution.

use crate::expr::{eval, is_truthy, resolve_field, EvalCtx};
use bson::{compare_values, doc, Document, Value};
use query_engine::{apply_projection, matches, paths, sort, QueryError};
use std::cmp::Ordering;
use std::collections::BTreeMap;

pub type Result<T> = std::result::Result<T, QueryError>;

/// Resolves `$lookup` stages against a collection store.
pub trait LookupResolver {
    fn lookup(
        &self,
        database: &str,
        collection: &str,
        pipeline: &[Document],
        variables: &Document,
    ) -> Result<Vec<Document>>;
}

pub struct PipelineContext<'a> {
    pub database: &'a str,
    pub resolver: Option<&'a dyn LookupResolver>,
}

impl<'a> PipelineContext<'a> {
    pub fn new(database: &'a str) -> Self {
        PipelineContext {
            database,
            resolver: None,
        }
    }

    pub fn with_resolver(mut self, resolver: &'a dyn LookupResolver) -> Self {
        self.resolver = Some(resolver);
        self
    }
}

pub fn run(pipeline: &[Document], input: Vec<Document>) -> Result<Vec<Document>> {
    let context = PipelineContext::new("test");
    run_with(pipeline, input, &context)
}

pub fn run_with(
    pipeline: &[Document],
    input: Vec<Document>,
    context: &PipelineContext<'_>,
) -> Result<Vec<Document>> {
    run_with_variables(pipeline, input, context, &Document::new())
}

pub fn run_with_variables(
    pipeline: &[Document],
    input: Vec<Document>,
    context: &PipelineContext<'_>,
    variables: &Document,
) -> Result<Vec<Document>> {
    let mut documents = input;
    for stage in pipeline {
        if stage.len() != 1 {
            return Err(QueryError::new(
                40323,
                "Location40323",
                "A pipeline stage specification object must contain exactly one field",
            ));
        }
        let (name, spec) = stage.iter().next().unwrap();
        documents = match name {
            "$match" => stage_match(documents, spec, variables)?,
            "$project" => stage_project(documents, spec, variables)?,
            "$group" => stage_group(documents, spec, variables)?,
            "$sort" => stage_sort(documents, spec)?,
            "$limit" => stage_skip_limit(documents, spec, false)?,
            "$skip" => stage_skip_limit(documents, spec, true)?,
            "$unwind" => stage_unwind(documents, spec)?,
            "$lookup" => stage_lookup(documents, spec, context, variables)?,
            "$count" => stage_count(documents, spec)?,
            "$addFields" | "$set" => stage_add_fields(documents, spec, variables)?,
            "$unset" => stage_unset(documents, spec)?,
            "$replaceRoot" | "$replaceWith" => stage_replace_root(documents, spec, variables, name == "$replaceRoot")?,
            "$sortByCount" => stage_sort_by_count(documents, spec, variables)?,
            other => {
                return Err(QueryError::new(
                    40324,
                    "Location40324",
                    format!("Unrecognized pipeline stage name: '{other}'"),
                ))
            }
        };
    }
    Ok(documents)
}

fn make_ctx<'a>(document: &'a Document, variables: &Document) -> EvalCtx<'a> {
    let mut ctx = EvalCtx::new(document);
    for (key, value) in variables.iter() {
        ctx.vars.insert(key.to_string(), value.clone());
    }
    ctx
}

fn stage_match(documents: Vec<Document>, spec: &Value, variables: &Document) -> Result<Vec<Document>> {
    let filter = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$match requires an object"))?;
    let mut residual = filter.clone();
    let expr_filter = residual.remove("$expr");
    let mut out = Vec::with_capacity(documents.len());
    for document in documents {
        if !matches(&document, &residual)? {
            continue;
        }
        if let Some(expr) = &expr_filter {
            let ctx = make_ctx(&document, variables);
            if !is_truthy(&eval(expr, &ctx)?) {
                continue;
            }
        }
        out.push(document);
    }
    Ok(out)
}

fn is_zero(value: &Value) -> bool {
    match value {
        Value::Int32(v) => *v == 0,
        Value::Int64(v) => *v == 0,
        Value::Double(v) => *v == 0.0,
        Value::Boolean(v) => !*v,
        _ => false,
    }
}

fn is_one(value: &Value) -> bool {
    match value {
        Value::Int32(v) => *v == 1,
        Value::Int64(v) => *v == 1,
        Value::Double(v) => *v == 1.0,
        Value::Boolean(v) => *v,
        _ => false,
    }
}

fn stage_project(
    documents: Vec<Document>,
    spec: &Value,
    variables: &Document,
) -> Result<Vec<Document>> {
    let projection = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$project requires an object"))?;
    if projection.is_empty() {
        return Err(QueryError::bad_value("$project requires at least one field"));
    }
    let mut has_include = false;
    let mut has_exclude = false;
    for (field, value) in projection.iter() {
        if field == "_id" {
            continue;
        }
        if is_zero(value) {
            has_exclude = true;
        } else {
            has_include = true;
        }
    }
    if has_include && has_exclude {
        return Err(QueryError::new(
            31254,
            "Location31254",
            "Cannot do exclusion on field in inclusion projection",
        ));
    }
    if has_exclude {
        return documents
            .into_iter()
            .map(|document| {
                apply_projection(&document, Some(projection))
            })
            .collect();
    }
    let mut out = Vec::with_capacity(documents.len());
    for document in documents {
        let ctx = make_ctx(&document, variables);
        let mut projected = Document::new();
        match projection.get("_id") {
            Some(value) if is_zero(value) => {}
            Some(value) if is_one(value) => {
                if let Some(id) = document.get("_id") {
                    projected.insert("_id", id.clone());
                }
            }
            Some(expression) => {
                let value = eval(expression, &ctx)?;
                if !matches!(value, Value::Undefined) {
                    projected.insert("_id", value);
                }
            }
            None => {
                if let Some(id) = document.get("_id") {
                    projected.insert("_id", id.clone());
                }
            }
        }
        for (field, expression) in projection.iter() {
            if field == "_id" {
                continue;
            }
            let value = if is_one(expression) {
                match resolve_field(&document, field) {
                    Some(value) => value,
                    None => continue,
                }
            } else {
                eval(expression, &ctx)?
            };
            if matches!(value, Value::Undefined) {
                continue;
            }
            paths::set_path(&mut projected, field, value).map_err(QueryError::bad_value)?;
        }
        out.push(projected);
    }
    Ok(out)
}

fn stage_sort(documents: Vec<Document>, spec: &Value) -> Result<Vec<Document>> {
    let spec = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$sort requires an object"))?;
    let mut documents = documents;
    sort::sort_documents(&mut documents, spec)?;
    Ok(documents)
}

fn stage_skip_limit(documents: Vec<Document>, spec: &Value, skip: bool) -> Result<Vec<Document>> {
    let amount = match spec {
        Value::Int32(v) => *v as i64,
        Value::Int64(v) => *v,
        Value::Double(v) if v.fract() == 0.0 => *v as i64,
        _ => {
            return Err(QueryError::bad_value(format!(
                "{} requires an integer",
                if skip { "$skip" } else { "$limit" }
            )))
        }
    };
    if amount < 0 {
        return Err(QueryError::bad_value(format!(
            "{} requires a non-negative integer",
            if skip { "$skip" } else { "$limit" }
        )));
    }
    let amount = amount as usize;
    Ok(if skip {
        documents.into_iter().skip(amount).collect()
    } else {
        documents.into_iter().take(amount).collect()
    })
}

fn stage_unwind(documents: Vec<Document>, spec: &Value) -> Result<Vec<Document>> {
    let (path, include_index, preserve) = match spec {
        Value::String(path) => (path.clone(), None, false),
        Value::Document(doc) => {
            let path = doc
                .get("path")
                .and_then(|v| v.as_str())
                .ok_or_else(|| QueryError::bad_value("$unwind requires a path"))?
                .to_string();
            let include = doc
                .get("includeArrayIndex")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let preserve = doc
                .get("preserveNullAndEmptyArrays")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            (path, include, preserve)
        }
        _ => return Err(QueryError::bad_value("$unwind requires a path string or object")),
    };
    let field = path
        .strip_prefix('$')
        .ok_or_else(|| QueryError::bad_value("$unwind path must start with '$'"))?;
    let index_field = include_index
        .as_deref()
        .map(|s| s.strip_prefix('$').unwrap_or(s).to_string());
    let mut out = Vec::new();
    for document in documents {
        match paths::get_path(&document, field).cloned() {
            Some(Value::Array(items)) => {
                if items.is_empty() {
                    if preserve {
                        let mut preserved = document;
                        if let Some(index_field) = &index_field {
                            paths::set_path(&mut preserved, index_field, Value::Null)
                                .map_err(QueryError::bad_value)?;
                        }
                        out.push(preserved);
                    }
                } else {
                    for (index, item) in items.into_iter().enumerate() {
                        let mut expanded = document.clone();
                        paths::set_path(&mut expanded, field, item)
                            .map_err(QueryError::bad_value)?;
                        if let Some(index_field) = &index_field {
                            paths::set_path(
                                &mut expanded,
                                index_field,
                                Value::Int32(index as i32),
                            )
                            .map_err(QueryError::bad_value)?;
                        }
                        out.push(expanded);
                    }
                }
            }
            Some(value) if value.is_nullish() => {
                if preserve {
                    let mut preserved = document;
                    if let Some(index_field) = &index_field {
                        paths::set_path(&mut preserved, index_field, Value::Null)
                            .map_err(QueryError::bad_value)?;
                    }
                    out.push(preserved);
                }
            }
            Some(_) => {
                let mut preserved = document;
                if let Some(index_field) = &index_field {
                    paths::set_path(&mut preserved, index_field, Value::Null)
                        .map_err(QueryError::bad_value)?;
                }
                out.push(preserved);
            }
            None => {
                if preserve {
                    let mut preserved = document;
                    if let Some(index_field) = &index_field {
                        paths::set_path(&mut preserved, index_field, Value::Null)
                            .map_err(QueryError::bad_value)?;
                    }
                    out.push(preserved);
                }
            }
        }
    }
    Ok(out)
}

fn stage_count(documents: Vec<Document>, spec: &Value) -> Result<Vec<Document>> {
    let field = match spec {
        Value::String(name) => {
            if name.is_empty() {
                return Err(QueryError::bad_value("$count output field cannot be empty"));
            }
            name.clone()
        }
        Value::Document(doc) => {
            if doc.len() != 1 {
                return Err(QueryError::bad_value(
                    "$count requires exactly one output field",
                ));
            }
            let (name, value) = doc.iter().next().unwrap();
            if !value
                .as_str()
                .map(|s| !s.is_empty())
                .unwrap_or(false)
            {
                return Err(QueryError::bad_value("$count output field must be a string"));
            }
            name.to_string()
        }
        _ => return Err(QueryError::bad_value("$count requires a string or object")),
    };
    if documents.is_empty() {
        return Ok(Vec::new());
    }
    let count = documents.len() as i64;
    Ok(vec![doc! { field => count }])
}

fn stage_add_fields(
    documents: Vec<Document>,
    spec: &Value,
    variables: &Document,
) -> Result<Vec<Document>> {
    let fields = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$addFields requires an object"))?;
    let mut out = Vec::with_capacity(documents.len());
    for document in documents {
        let ctx = make_ctx(&document, variables);
        let mut updated = document.clone();
        for (field, expression) in fields.iter() {
            let value = eval(expression, &ctx)?;
            if matches!(value, Value::Undefined) {
                paths::unset_path(&mut updated, field);
            } else {
                paths::set_path(&mut updated, field, value).map_err(QueryError::bad_value)?;
            }
        }
        out.push(updated);
    }
    Ok(out)
}

fn stage_unset(documents: Vec<Document>, spec: &Value) -> Result<Vec<Document>> {
    let fields: Vec<String> = match spec {
        Value::String(s) => vec![s.clone()],
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(
                    item.as_str()
                        .ok_or_else(|| QueryError::bad_value("$unset fields must be strings"))?
                        .to_string(),
                );
            }
            out
        }
        Value::Document(doc) => doc.keys().map(|k| k.to_string()).collect(),
        _ => return Err(QueryError::bad_value("$unset requires a string or array")),
    };
    let mut out = Vec::with_capacity(documents.len());
    for mut document in documents {
        for field in &fields {
            let field = field.strip_prefix('$').unwrap_or(field);
            paths::unset_path(&mut document, field);
        }
        out.push(document);
    }
    Ok(out)
}

fn stage_replace_root(
    documents: Vec<Document>,
    spec: &Value,
    variables: &Document,
    is_root_stage: bool,
) -> Result<Vec<Document>> {
    let expression = if is_root_stage {
        let doc = spec
            .as_document()
            .ok_or_else(|| QueryError::bad_value("$replaceRoot requires an object"))?;
        doc.get("newRoot")
            .ok_or_else(|| QueryError::bad_value("$replaceRoot requires newRoot"))?
    } else {
        spec
    };
    let mut out = Vec::with_capacity(documents.len());
    for document in documents {
        let ctx = make_ctx(&document, variables);
        match eval(expression, &ctx)? {
            Value::Document(new_root) => out.push(new_root),
            Value::Null | Value::Undefined => {
                return Err(QueryError::new(
                    40228,
                    "Location40228",
                    "the new root must be an object",
                ))
            }
            other => {
                return Err(QueryError::new(
                    40228,
                    "Location40228",
                    format!("the new root must be an object, got {}", other.type_name()),
                ))
            }
        }
    }
    Ok(out)
}

fn stage_lookup(
    documents: Vec<Document>,
    spec: &Value,
    context: &PipelineContext<'_>,
    variables: &Document,
) -> Result<Vec<Document>> {
    let spec = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$lookup requires an object"))?;
    let resolver = context
        .resolver
        .ok_or_else(|| QueryError::unsupported("$lookup in this context"))?;
    let from = spec
        .get("from")
        .and_then(|v| v.as_str())
        .ok_or_else(|| QueryError::bad_value("$lookup requires 'from'"))?;
    let as_field = spec
        .get("as")
        .and_then(|v| v.as_str())
        .ok_or_else(|| QueryError::bad_value("$lookup requires 'as'"))?;
    let (from_db, from_coll) = match from.split_once('.') {
        Some((db, coll)) => (db, coll),
        None => (context.database, from),
    };
    let mut out = Vec::with_capacity(documents.len());
    for document in documents {
        let ctx = make_ctx(&document, variables);
        let results = if let (Some(local), Some(foreign)) =
            (spec.get("localField"), spec.get("foreignField"))
        {
            let local = local
                .as_str()
                .ok_or_else(|| QueryError::bad_value("localField must be a string"))?;
            let foreign = foreign
                .as_str()
                .ok_or_else(|| QueryError::bad_value("foreignField must be a string"))?;
            let mut values: Vec<Value> = Vec::new();
            for value in paths::resolve(&document, local) {
                match value {
                    Value::Array(items) => {
                        for item in items {
                            if !values
                                .iter()
                                .any(|v| compare_values(v, item) == Ordering::Equal)
                            {
                                values.push(item.clone());
                            }
                        }
                    }
                    other => {
                        if !values
                            .iter()
                            .any(|v| compare_values(v, other) == Ordering::Equal)
                        {
                            values.push(other.clone());
                        }
                    }
                }
            }
            if values.is_empty() {
                Vec::new()
            } else {
                let filter = doc! { foreign => doc! { "$in" => Value::Array(values) } };
                resolver.lookup(
                    from_db,
                    from_coll,
                    &[doc! { "$match" => filter }],
                    &Document::new(),
                )?
            }
        } else if let Some(pipeline_value) = spec.get("pipeline") {
            let pipeline_items = pipeline_value
                .as_array()
                .ok_or_else(|| QueryError::bad_value("$lookup pipeline must be an array"))?;
            let mut pipeline = Vec::with_capacity(pipeline_items.len());
            for item in pipeline_items {
                pipeline.push(
                    item.as_document()
                        .ok_or_else(|| QueryError::bad_value("pipeline stages must be objects"))?
                        .clone(),
                );
            }
            let mut evaluated_vars = Document::new();
            if let Some(let_doc) = spec.get("let").and_then(|v| v.as_document()) {
                for (key, expression) in let_doc.iter() {
                    evaluated_vars.insert(key, eval(expression, &ctx)?);
                }
            }
            resolver.lookup(from_db, from_coll, &pipeline, &evaluated_vars)?
        } else {
            return Err(QueryError::bad_value(
                "$lookup requires localField/foreignField or pipeline",
            ));
        };
        let mut document = document;
        let field_value = Value::Array(results.into_iter().map(Value::Document).collect());
        paths::set_path(&mut document, as_field, field_value)
            .map_err(QueryError::bad_value)?;
        out.push(document);
    }
    Ok(out)
}

fn stage_sort_by_count(
    documents: Vec<Document>,
    spec: &Value,
    variables: &Document,
) -> Result<Vec<Document>> {
    let expr = spec;
    let mut groups: BTreeMap<GroupKey, (Value, i64)> = BTreeMap::new();
    for document in documents {
        let ctx = make_ctx(&document, variables);
        let key = eval(expr, &ctx)?;
        groups
            .entry(GroupKey(key.clone()))
            .and_modify(|(_, count)| *count += 1)
            .or_insert((key, 1));
    }
    let mut out: Vec<Document> = groups
        .into_iter()
        .map(|(_, (key, count))| doc! { "_id" => key, "count" => count })
        .collect();
    out.sort_by(|a, b| {
        let ca = a.get("count").and_then(|v| v.as_i64()).unwrap_or(0);
        let cb = b.get("count").and_then(|v| v.as_i64()).unwrap_or(0);
        cb.cmp(&ca)
    });
    Ok(out)
}

// --- $group ---------------------------------------------------------------

#[derive(Clone, Debug)]
struct GroupKey(Value);

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        compare_values(&self.0, &other.0) == Ordering::Equal
    }
}
impl Eq for GroupKey {}
impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_values(&self.0, &other.0)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AccKind {
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    Push,
    AddToSet,
    Count,
    MergeObjects,
}

#[derive(Clone)]
struct AccField {
    name: String,
    expression: Value,
    kind: AccKind,
    int_sum: i128,
    double_sum: f64,
    has_double: bool,
    count: u64,
    value: Option<Value>,
    initialized: bool,
    list: Vec<Value>,
    object: Document,
}

impl AccField {
    fn new(name: &str, kind: AccKind, expression: Value) -> Self {
        AccField {
            name: name.to_string(),
            expression,
            kind,
            int_sum: 0,
            double_sum: 0.0,
            has_double: false,
            count: 0,
            value: None,
            initialized: false,
            list: Vec::new(),
            object: Document::new(),
        }
    }

    fn update(&mut self, value: Value) -> Result<()> {
        match self.kind {
            AccKind::Sum => match &value {
                Value::Int32(v) => self.int_sum += *v as i128,
                Value::Int64(v) => self.int_sum += *v as i128,
                Value::Double(v) => {
                    self.has_double = true;
                    self.double_sum += *v;
                }
                Value::Decimal128(v) => {
                    self.has_double = true;
                    self.double_sum += v.to_f64();
                }
                _ => {}
            },
            AccKind::Avg => {
                if let Some(number) = value.as_f64() {
                    if !matches!(value, Value::Decimal128(_)) || value.as_f64().is_some() {
                        self.double_sum += number;
                        self.count += 1;
                    }
                }
            }
            AccKind::Min => {
                if value.is_nullish() {
                    return Ok(());
                }
                let replace = match &self.value {
                    None => true,
                    Some(current) => compare_values(&value, current) == Ordering::Less,
                };
                if replace {
                    self.value = Some(value);
                }
            }
            AccKind::Max => {
                if value.is_nullish() {
                    return Ok(());
                }
                let replace = match &self.value {
                    None => true,
                    Some(current) => compare_values(&value, current) == Ordering::Greater,
                };
                if replace {
                    self.value = Some(value);
                }
            }
            AccKind::First => {
                if !self.initialized {
                    self.value = Some(value);
                    self.initialized = true;
                }
            }
            AccKind::Last => {
                self.value = Some(value);
                self.initialized = true;
            }
            AccKind::Push => self.list.push(value),
            AccKind::AddToSet => {
                if !self
                    .list
                    .iter()
                    .any(|existing| compare_values(existing, &value) == Ordering::Equal)
                {
                    self.list.push(value);
                }
            }
            AccKind::Count => self.count += 1,
            AccKind::MergeObjects => match value {
                Value::Document(doc) => {
                    for (key, value) in doc.iter() {
                        self.object.insert(key, value.clone());
                    }
                }
                Value::Null | Value::Undefined => {}
                other => {
                    return Err(QueryError::new(
                        40400,
                        "Location40400",
                        format!(
                            "$mergeObjects accumulator requires objects, got {}",
                            other.type_name()
                        ),
                    ))
                }
            },
        }
        Ok(())
    }

    fn finish(&self) -> Value {
        match self.kind {
            AccKind::Sum => {
                if self.has_double {
                    Value::Double(self.double_sum + self.int_sum as f64)
                } else if i32::try_from(self.int_sum).is_ok() {
                    Value::Int32(self.int_sum as i32)
                } else {
                    Value::Int64(self.int_sum as i64)
                }
            }
            AccKind::Avg => {
                if self.count == 0 {
                    Value::Null
                } else {
                    Value::Double(self.double_sum / self.count as f64)
                }
            }
            AccKind::Min | AccKind::Max | AccKind::First | AccKind::Last => {
                self.value.clone().unwrap_or(Value::Null)
            }
            AccKind::Push | AccKind::AddToSet => Value::Array(self.list.clone()),
            AccKind::Count => Value::Int64(self.count as i64),
            AccKind::MergeObjects => Value::Document(self.object.clone()),
        }
    }
}

fn stage_group(
    documents: Vec<Document>,
    spec: &Value,
    variables: &Document,
) -> Result<Vec<Document>> {
    let spec = spec
        .as_document()
        .ok_or_else(|| QueryError::bad_value("$group requires an object"))?;
    let id_expression = spec.get("_id").cloned().unwrap_or(Value::Null);
    let mut templates: Vec<AccField> = Vec::new();
    for (field, accumulator) in spec.iter() {
        if field == "_id" {
            continue;
        }
        let accumulator = accumulator.as_document().ok_or_else(|| {
            QueryError::bad_value(format!("The field '{field}' must be an accumulator object"))
        })?;
        if accumulator.len() != 1 {
            return Err(QueryError::new(
                40234,
                "Location40234",
                format!("The field '{field}' must specify one accumulator"),
            ));
        }
        let (op, expression) = accumulator.iter().next().unwrap();
        let kind = match op {
            "$sum" => AccKind::Sum,
            "$avg" => AccKind::Avg,
            "$min" => AccKind::Min,
            "$max" => AccKind::Max,
            "$first" => AccKind::First,
            "$last" => AccKind::Last,
            "$push" => AccKind::Push,
            "$addToSet" => AccKind::AddToSet,
            "$count" => AccKind::Count,
            "$mergeObjects" => AccKind::MergeObjects,
            other => {
                return Err(QueryError::new(
                    15952,
                    "Location15952",
                    format!("Unknown group operator '{other}'"),
                ))
            }
        };
        templates.push(AccField::new(field, kind, expression.clone()));
    }
    let mut groups: BTreeMap<GroupKey, Vec<AccField>> = BTreeMap::new();
    for document in documents {
        let ctx = make_ctx(&document, variables);
        let key = GroupKey(eval(&id_expression, &ctx)?);
        let accumulators = groups
            .entry(key)
            .or_insert_with(|| templates.clone());
        for (index, template) in templates.iter().enumerate() {
            let value = if template.kind == AccKind::Count {
                Value::Int32(1)
            } else {
                eval(&template.expression, &ctx)?
            };
            accumulators[index].update(value)?;
        }
    }
    let field_names: Vec<&str> = templates.iter().map(|t| t.name.as_str()).collect();
    let mut out = Vec::with_capacity(groups.len());
    for (key, accumulators) in groups {
        let mut document = Document::new();
        document.insert("_id", key.0);
        for (name, accumulator) in field_names.iter().zip(accumulators.iter()) {
            document.insert(*name, accumulator.finish());
        }
        out.push(document);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::{eval, is_truthy, EvalCtx};
    use bson::{bson, doc};

    fn docs() -> Vec<Document> {
        vec![
            doc! { "_id" => 1i32, "name" => "Ada", "score" => 90i32, "tags" => bson!(["a", "b"]) },
            doc! { "_id" => 2i32, "name" => "Bob", "score" => 70i32, "tags" => bson!(["b"]) },
            doc! { "_id" => 3i32, "name" => "Cyd", "score" => 80i32, "tags" => bson!([]) },
        ]
    }

    #[test]
    fn matches_filters_sorts_skips_limits() {
        let pipeline = vec![
            doc! { "$match" => doc! { "score" => bson!({ "$gte" => 75i32 }) } },
            doc! { "$sort" => doc! { "score" => -1i32 } },
            doc! { "$skip" => 0i32 },
            doc! { "$limit" => 1i32 },
        ];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].get("name"), Some(&Value::String("Ada".into())));
    }

    #[test]
    fn match_supports_expr() {
        let pipeline = vec![doc! { "$match" => doc! { "$expr" => bson!({ "$gt" => bson!(["$score", 75i32]) }) } }];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn project_inclusion_computed_and_remove() {
        let pipeline = vec![doc! {
            "$project" => doc! {
                "_id" => 0i32,
                "name" => 1i32,
                "doubled" => bson!({ "$multiply" => bson!(["$score", 2i32]) }),
                "missing" => "$$REMOVE",
            }
        }];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out[0].get("doubled"), Some(&Value::Int32(180)));
        assert!(!out[0].contains_key("missing"));
        assert!(out[0].contains_key("name"));
        assert!(!out[0].contains_key("_id"));
    }

    #[test]
    fn project_exclusion() {
        let pipeline = vec![doc! { "$project" => doc! { "tags" => 0i32, "_id" => 0i32 } }];
        let out = run(&pipeline, docs()).unwrap();
        assert!(!out[0].contains_key("tags"));
        assert!(!out[0].contains_key("_id"));
        assert!(out[0].contains_key("name"));
    }

    #[test]
    fn group_accumulators() {
        let pipeline = vec![
            doc! { "$unwind" => "$tags" },
            doc! { "$group" => doc! {
                "_id" => "$tags",
                "count" => bson!({ "$sum" => 1i32 }),
                "total" => bson!({ "$sum" => "$score" }),
                "avg" => bson!({ "$avg" => "$score" }),
                "names" => bson!({ "$push" => "$name" }),
            } },
            doc! { "$sort" => doc! { "_id" => 1i32 } },
        ];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].get("_id"), Some(&Value::String("a".into())));
        assert_eq!(out[0].get("count"), Some(&Value::Int32(1)));
        assert_eq!(out[1].get("_id"), Some(&Value::String("b".into())));
        assert_eq!(out[1].get("count"), Some(&Value::Int32(2)));
        assert_eq!(out[1].get("total"), Some(&Value::Int32(160)));
    }

    #[test]
    fn unwind_preserve_and_index() {
        let pipeline = vec![doc! { "$unwind" => doc! {
            "path" => "$tags",
            "includeArrayIndex" => "i",
            "preserveNullAndEmptyArrays" => true,
        } }];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out.len(), 4);
        assert_eq!(out[0].get("i"), Some(&Value::Int32(0)));
        // Empty arrays are preserved unchanged, including the array field.
        assert_eq!(out[3].get("tags"), Some(&Value::Array(Vec::new())));
        assert_eq!(out[3].get("i"), Some(&Value::Null));
    }

    #[test]
    fn add_fields_replace_root_unset_and_count() {
        let pipeline = vec![
            doc! { "$addFields" => doc! { "grade" => bson!({ "$cond" => bson!([bson!({ "$gte" => bson!(["$score", 85i32]) }), "A", "B"]) }) } },
            doc! { "$unset" => bson!(["tags", "score"]) },
            doc! { "$count" => "n" },
        ];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out, vec![doc! { "n" => 3i64 }]);
        let pipeline = vec![doc! { "$replaceRoot" => doc! { "newRoot" => doc! { "name" => "$name" } } }];
        let out = run(&pipeline, docs()).unwrap();
        assert_eq!(out[0].get("name"), Some(&Value::String("Ada".into())));
    }

    #[test]
    fn expressions_arithmetic_strings_arrays_dates() {
        let d = doc! {
            "a" => 10i32,
            "s" => "Hello",
            "arr" => bson!([1i32, 2i32, 3i32]),
            "when" => Value::DateTime(1_700_000_000_000i64),
        };
        let ctx = EvalCtx::new(&d);
        assert_eq!(
            eval(&bson!({ "$add" => bson!(["$a", 5i32]) }), &ctx).unwrap(),
            Value::Int32(15)
        );
        assert_eq!(
            eval(&bson!({ "$concat" => bson!(["$s", "!"] ) }), &ctx).unwrap(),
            Value::String("Hello!".into())
        );
        assert_eq!(
            eval(&bson!({ "$arrayElemAt" => bson!(["$arr", -1i32]) }), &ctx).unwrap(),
            Value::Int32(3)
        );
        assert_eq!(
            eval(&bson!({ "$size" => "$arr" }), &ctx).unwrap(),
            Value::Int32(3)
        );
        let year = eval(&bson!({ "$year" => "$when" }), &ctx).unwrap();
        assert_eq!(year, Value::Int32(2023));
        assert_eq!(
            eval(&bson!({ "$toUpper" => "$s" }), &ctx).unwrap(),
            Value::String("HELLO".into())
        );
        assert!(is_truthy(&Value::Boolean(true)));
    }

    #[test]
    fn map_filter_reduce() {
        let d = doc! { "arr" => bson!([1i32, 2i32, 3i32, 4i32]) };
        let ctx = EvalCtx::new(&d);
        let mapped = eval(
            &bson!({ "$map" => doc! { "input" => "$arr", "as" => "x", "in" => bson!({ "$multiply" => bson!(["$$x", 2i32]) }) } }),
            &ctx,
        )
        .unwrap();
        assert_eq!(mapped, bson!([2i32, 4i32, 6i32, 8i32]));
        let filtered = eval(
            &bson!({ "$filter" => doc! { "input" => "$arr", "as" => "x", "cond" => bson!({ "$gt" => bson!(["$$x", 2i32]) }) } }),
            &ctx,
        )
        .unwrap();
        assert_eq!(filtered, bson!([3i32, 4i32]));
        let reduced = eval(
            &bson!({ "$reduce" => doc! { "input" => "$arr", "initialValue" => 0i32, "in" => bson!({ "$add" => bson!(["$$value", "$$this"]) }) } }),
            &ctx,
        )
        .unwrap();
        assert_eq!(reduced, Value::Int32(10));
    }

    struct MemoryResolver(Vec<Document>);

    impl LookupResolver for MemoryResolver {
        fn lookup(
            &self,
            _database: &str,
            _collection: &str,
            pipeline: &[Document],
            variables: &Document,
        ) -> Result<Vec<Document>> {
            let context = PipelineContext::new("test");
            run_with_variables(pipeline, self.0.clone(), &context, variables)
        }
    }

    #[test]
    fn lookup_local_foreign_and_pipeline() {
        let resolver = MemoryResolver(vec![
            doc! { "pid" => 1i32, "label" => "one" },
            doc! { "pid" => 2i32, "label" => "two" },
        ]);
        let context = PipelineContext::new("test").with_resolver(&resolver);
        let out = run_with(
            &[doc! { "$lookup" => doc! {
                "from" => "parents",
                "localField" => "_id",
                "foreignField" => "pid",
                "as" => "parents",
            } }],
            docs(),
            &context,
        )
        .unwrap();
        assert_eq!(
            out[0].get("parents").unwrap().as_array().unwrap().len(),
            1
        );
        let out = run_with(
            &[doc! { "$lookup" => doc! {
                "from" => "parents",
                "let" => doc! { "sid" => "$_id" },
                "pipeline" => bson!([doc! { "$match" => doc! { "$expr" => bson!({ "$eq" => bson!(["$pid", "$$sid"]) }) } }]),
                "as" => "parent",
            } }],
            docs(),
            &context,
        )
        .unwrap();
        assert_eq!(
            out[1].get("parent").unwrap().as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn unknown_stage_errors() {
        let err = run(&[doc! { "$frobnicate" => 1i32 }], docs()).unwrap_err();
        assert_eq!(err.code, 40324);
    }
}
