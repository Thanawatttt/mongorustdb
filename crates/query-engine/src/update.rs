//! MongoDB update operators and upsert document construction.

use crate::error::{QueryError, Result};
use crate::matcher;
use crate::paths::{self, paths_conflict, rename_path, set_path, unset_path};
use crate::regex_util;
use crate::sort;
use bson::{compare_values, Decimal128, Document, Timestamp, Value};
use std::cmp::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub struct UpdateOutcome {
    pub document: Document,
    pub changed: bool,
    pub replacement: bool,
}

const UPDATE_OPERATORS: &[&str] = &[
    "$set",
    "$setOnInsert",
    "$unset",
    "$inc",
    "$mul",
    "$min",
    "$max",
    "$rename",
    "$push",
    "$addToSet",
    "$pop",
    "$pull",
    "$currentDate",
    "$bit",
];

/// Determine whether an update document is a replacement or an operator update.
pub fn is_replacement(update: &Document) -> Result<bool> {
    if update.is_empty() {
        return Err(QueryError::bad_value(
            "update document must have at least one element",
        ));
    }
    let has_operator = update.keys().any(|k| k.starts_with('$'));
    let has_plain = update.keys().any(|k| !k.starts_with('$'));
    if has_operator && has_plain {
        return Err(QueryError::failed_to_parse(
            "update document cannot mix operator keys and replacement fields",
        ));
    }
    if has_operator {
        for key in update.keys() {
            if !UPDATE_OPERATORS.contains(&key) {
                return Err(QueryError::unknown_operator(key));
            }
        }
        Ok(false)
    } else {
        Ok(true)
    }
}

/// Apply an update document to `original`.
pub fn apply_update(
    original: &Document,
    update: &Document,
    is_insert: bool,
) -> Result<UpdateOutcome> {
    if is_replacement(update)? {
        let mut new = Document::new();
        match original.get("_id") {
            Some(old_id) => {
                if let Some(new_id) = update.get("_id") {
                    if !values_equal(old_id, new_id) {
                        return Err(QueryError::immutable_field("_id"));
                    }
                }
                new.insert("_id", old_id.clone());
            }
            None => {
                if let Some(new_id) = update.get("_id") {
                    new.insert("_id", new_id.clone());
                }
            }
        }
        for (key, value) in update.iter() {
            if key == "_id" {
                continue;
            }
            new.insert(key, value.clone());
        }
        let changed = new != *original;
        Ok(UpdateOutcome {
            document: new,
            changed,
            replacement: true,
        })
    } else {
        let mut new = original.clone();
        apply_operators(&mut new, update, is_insert)?;
        let changed = new != *original;
        Ok(UpdateOutcome {
            document: new,
            changed,
            replacement: false,
        })
    }
}

/// Build the document to insert for an upsert, seeding equality clauses from the
/// filter before applying the update expressions.
pub fn build_upsert_document(filter: &Document, update: &Document) -> Result<Document> {
    if is_replacement(update)? {
        return Ok(update.clone());
    }
    let mut doc = Document::new();
    seed_equality_fields(&mut doc, filter)?;
    apply_operators(&mut doc, update, true)?;
    Ok(doc)
}

fn seed_equality_fields(doc: &mut Document, filter: &Document) -> Result<()> {
    for (key, value) in filter.iter() {
        if key == "$and" {
            if let Some(items) = value.as_array() {
                for item in items {
                    if let Some(sub) = item.as_document() {
                        seed_equality_fields(doc, sub)?;
                    }
                }
            }
            continue;
        }
        if key.starts_with('$') || key.is_empty() {
            continue;
        }
        let parts: Vec<&str> = key.split('.').collect();
        if parts.iter().any(|p| p.is_empty() || *p == "$" || p.starts_with("$[")) {
            continue;
        }
        match value {
            Value::Document(condition) => {
                if condition.len() == 1 {
                    if let Some(eq) = condition.get("$eq") {
                        set_path(doc, key, eq.clone()).map_err(QueryError::bad_value)?;
                    }
                }
            }
            Value::Regex(_) => {}
            other => {
                set_path(doc, key, other.clone()).map_err(QueryError::bad_value)?;
            }
        }
    }
    Ok(())
}

fn apply_operators(doc: &mut Document, ops: &Document, is_insert: bool) -> Result<()> {
    // Validate every operator's operand shape before mutating anything.
    for (operator, operand) in ops.iter() {
        if !UPDATE_OPERATORS.contains(&operator) {
            return Err(QueryError::unknown_operator(operator));
        }
        if operator != "$currentDate" && operator != "$bit" {
            operand.as_document().ok_or_else(|| {
                QueryError::failed_to_parse(format!("{operator} requires an object argument"))
            })?;
        }
    }
    check_update_conflicts(ops)?;

    for (operator, operand) in ops.iter() {
        match operator {
            "$set" => {
                let fields = operand.as_document().unwrap();
                for (path, value) in fields.iter() {
                    if path == "_id" {
                        if let Some(existing) = doc.get("_id") {
                            if !values_equal(existing, value) {
                                return Err(QueryError::immutable_field("_id"));
                            }
                            continue;
                        }
                    } else if path.starts_with("_id.") {
                        return Err(QueryError::immutable_field("_id"));
                    }
                    set_path(doc, path, value.clone()).map_err(QueryError::bad_value)?;
                }
            }
            "$setOnInsert" => {
                if is_insert {
                    let fields = operand.as_document().unwrap();
                    for (path, value) in fields.iter() {
                        if path.starts_with("_id") {
                            return Err(QueryError::immutable_field("_id"));
                        }
                        set_path(doc, path, value.clone()).map_err(QueryError::bad_value)?;
                    }
                }
            }
            "$unset" => {
                let fields = operand.as_document().unwrap();
                for (path, _) in fields.iter() {
                    check_immutable(path)?;
                    unset_path(doc, path);
                }
            }
            "$inc" => numeric_update(doc, operand.as_document().unwrap(), NumericOp::Inc)?,
            "$mul" => numeric_update(doc, operand.as_document().unwrap(), NumericOp::Mul)?,
            "$min" => min_max_update(doc, operand.as_document().unwrap(), true)?,
            "$max" => min_max_update(doc, operand.as_document().unwrap(), false)?,
            "$rename" => rename_update(doc, operand.as_document().unwrap())?,
            "$push" => push_update(doc, operand.as_document().unwrap())?,
            "$addToSet" => add_to_set_update(doc, operand.as_document().unwrap())?,
            "$pop" => pop_update(doc, operand.as_document().unwrap())?,
            "$pull" => pull_update(doc, operand.as_document().unwrap())?,
            "$currentDate" => current_date_update(doc, operand.as_document().unwrap())?,
            "$bit" => bit_update(doc, operand.as_document().unwrap())?,
            other => return Err(QueryError::unknown_operator(other)),
        }
    }
    Ok(())
}

fn check_immutable(path: &str) -> Result<()> {
    if path == "_id" || path.starts_with("_id.") {
        return Err(QueryError::immutable_field("_id"));
    }
    Ok(())
}

fn check_update_conflicts(ops: &Document) -> Result<()> {
    let mut paths: Vec<String> = Vec::new();
    for (operator, operand) in ops.iter() {
        if operator == "$rename" {
            let fields = operand.as_document().unwrap();
            for (from, to) in fields.iter() {
                let target = to.as_str().ok_or_else(|| {
                    QueryError::failed_to_parse("$rename target must be a string")
                })?;
                paths.push(from.to_string());
                paths.push(target.to_string());
            }
        } else if let Some(fields) = operand.as_document() {
            paths.extend(fields.keys().map(|k| k.to_string()));
        }
    }
    for path in &paths {
        if path.is_empty() {
            return Err(QueryError::bad_value("update path cannot be empty"));
        }
        let parts: Vec<&str> = path.split('.').collect();
        for part in parts {
            if part.is_empty() {
                return Err(QueryError::bad_value(format!(
                    "update path '{path}' has an empty component"
                )));
            }
            if part == "$" || part.starts_with("$[") {
                return Err(QueryError::unsupported("positional update operators ($ / $[...])"));
            }
        }
    }
    for i in 0..paths.len() {
        for j in (i + 1)..paths.len() {
            if paths_conflict(&paths[i], &paths[j]) {
                return Err(QueryError::conflicting_update(&paths[i], &paths[j]));
            }
        }
    }
    Ok(())
}

fn values_equal(a: &Value, b: &Value) -> bool {
    if a.is_nullish() && b.is_nullish() {
        return true;
    }
    compare_values(a, b) == Ordering::Equal
}

#[derive(Clone, Copy)]
enum NumericOp {
    Inc,
    Mul,
}

fn numeric_update(doc: &mut Document, fields: &Document, op: NumericOp) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        if !operand.is_numeric() {
            return Err(QueryError::type_mismatch(format!(
                "Cannot apply {} to a value of non-numeric type {}",
                if matches!(op, NumericOp::Inc) { "$inc" } else { "$mul" },
                operand.type_name()
            )));
        }
        let current = paths::get_path(doc, path).cloned();
        let result = match current {
            None => match op {
                NumericOp::Inc => operand.clone(),
                NumericOp::Mul => zero_like(operand)?,
            },
            Some(current) => {
                if !current.is_numeric() {
                    return Err(QueryError::type_mismatch(format!(
                        "Cannot apply update operator to non-numeric field '{path}' of type {}",
                        current.type_name()
                    )));
                }
                match op {
                    NumericOp::Inc => add_numbers(&current, operand)?,
                    NumericOp::Mul => multiply_numbers(&current, operand)?,
                }
            }
        };
        set_path(doc, path, result).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn zero_like(value: &Value) -> Result<Value> {
    match value {
        Value::Int32(_) => Ok(Value::Int32(0)),
        Value::Int64(_) => Ok(Value::Int64(0)),
        Value::Double(_) => Ok(Value::Double(0.0)),
        Value::Decimal128(_) => Ok(Value::Decimal128(
            Decimal128::from_parts(false, 0, 0).unwrap(),
        )),
        _ => Err(QueryError::type_mismatch("$mul requires a numeric operand")),
    }
}

fn add_numbers(a: &Value, b: &Value) -> Result<Value> {
    match (a, b) {
        (Value::Decimal128(_), _) | (_, Value::Decimal128(_)) => Err(QueryError::unsupported(
            "Decimal128 arithmetic in $inc/$mul",
        )),
        (Value::Double(_), _) | (_, Value::Double(_)) => {
            Ok(Value::Double(a.as_f64().unwrap() + b.as_f64().unwrap()))
        }
        _ => {
            let ai = a.as_i64().unwrap();
            let bi = b.as_i64().unwrap();
            if matches!(a, Value::Int32(_)) && matches!(b, Value::Int32(_)) {
                let sum = ai + bi;
                if i32::try_from(sum).is_ok() {
                    Ok(Value::Int32(sum as i32))
                } else {
                    Ok(Value::Int64(sum))
                }
            } else {
                ai.checked_add(bi)
                    .map(Value::Int64)
                    .ok_or_else(|| QueryError::bad_value("integer overflow in $inc"))
            }
        }
    }
}

fn multiply_numbers(a: &Value, b: &Value) -> Result<Value> {
    match (a, b) {
        (Value::Decimal128(_), _) | (_, Value::Decimal128(_)) => Err(QueryError::unsupported(
            "Decimal128 arithmetic in $inc/$mul",
        )),
        (Value::Double(_), _) | (_, Value::Double(_)) => {
            Ok(Value::Double(a.as_f64().unwrap() * b.as_f64().unwrap()))
        }
        _ => {
            let ai = a.as_i64().unwrap();
            let bi = b.as_i64().unwrap();
            let product = ai
                .checked_mul(bi)
                .ok_or_else(|| QueryError::bad_value("integer overflow in $mul"))?;
            if matches!(a, Value::Int32(_))
                && matches!(b, Value::Int32(_))
                && i32::try_from(product).is_ok()
            {
                Ok(Value::Int32(product as i32))
            } else {
                Ok(Value::Int64(product))
            }
        }
    }
}

fn min_max_update(doc: &mut Document, fields: &Document, is_min: bool) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        let replace = match paths::get_path(doc, path) {
            None => true,
            Some(current) => {
                let ord = compare_values(operand, current);
                if is_min {
                    ord == Ordering::Less
                } else {
                    ord == Ordering::Greater
                }
            }
        };
        if replace {
            set_path(doc, path, operand.clone()).map_err(QueryError::bad_value)?;
        }
    }
    Ok(())
}

fn rename_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (from, to) in fields.iter() {
        let target = to
            .as_str()
            .ok_or_else(|| QueryError::failed_to_parse("$rename target must be a string"))?;
        check_immutable(from)?;
        check_immutable(target)?;
        if from == target {
            return Err(QueryError::bad_value(
                "The source and target field for $rename must differ",
            ));
        }
        if paths_conflict(from, target) {
            return Err(QueryError::bad_value(format!(
                "The source and target field for $rename must not overlap: {from} -> {target}"
            )));
        }
        rename_path(doc, from, target).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

struct PushOperand {
    values: Vec<Value>,
    position: Option<i64>,
    slice: Option<i64>,
    sort: Option<Value>,
}

fn parse_push_operand(operand: &Value) -> Result<PushOperand> {
    if let Value::Document(doc) = operand {
        if let Some(each) = doc.get("$each") {
            let values = each
                .as_array()
                .ok_or_else(|| QueryError::bad_value("$each must be an array"))?
                .to_vec();
            let mut out = PushOperand {
                values,
                position: None,
                slice: None,
                sort: None,
            };
            for (key, value) in doc.iter() {
                match key {
                    "$each" => {}
                    "$position" => {
                        out.position = Some(integer_arg(value, "$position")?);
                    }
                    "$slice" => {
                        out.slice = Some(integer_arg(value, "$slice")?);
                    }
                    "$sort" => out.sort = Some(value.clone()),
                    other => {
                        return Err(QueryError::bad_value(format!(
                            "Unrecognized clause in $push: {other}"
                        )))
                    }
                }
            }
            return Ok(out);
        }
    }
    Ok(PushOperand {
        values: vec![operand.clone()],
        position: None,
        slice: None,
        sort: None,
    })
}

fn integer_arg(value: &Value, op: &str) -> Result<i64> {
    match value {
        Value::Int32(v) => Ok(*v as i64),
        Value::Int64(v) => Ok(*v),
        Value::Double(v) if v.fract() == 0.0 => Ok(*v as i64),
        _ => Err(QueryError::bad_value(format!("{op} requires an integer"))),
    }
}

fn push_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        let mut array = match paths::get_path(doc, path) {
            None => Vec::new(),
            Some(Value::Array(items)) => items.clone(),
            Some(other) => {
                return Err(QueryError::type_mismatch(format!(
                    "The field '{path}' must be an array but is of type {}",
                    other.type_name()
                )))
            }
        };
        let PushOperand {
            values,
            position,
            slice,
            sort,
        } = parse_push_operand(operand)?;
        let mut insert_at = match position {
            Some(pos) if pos < 0 => {
                let from_end = array.len() as i64 + pos;
                from_end.max(0) as usize
            }
            Some(pos) => (pos as usize).min(array.len()),
            None => array.len(),
        };
        for value in values {
            array.insert(insert_at.min(array.len()), value);
            insert_at += 1;
        }
        if let Some(sort_value) = sort {
            match &sort_value {
                Value::Int32(1) | Value::Int64(1) => sort::sort_values(&mut array, 1),
                Value::Int32(-1) | Value::Int64(-1) => sort::sort_values(&mut array, -1),
                Value::Double(d) if *d == 1.0 => sort::sort_values(&mut array, 1),
                Value::Double(d) if *d == -1.0 => sort::sort_values(&mut array, -1),
                Value::Document(spec) => sort::sort_array_with_spec(&mut array, spec)?,
                _ => {
                    return Err(QueryError::bad_value(
                        "$sort requires 1, -1, or a sort specification",
                    ))
                }
            }
        }
        if let Some(n) = slice {
            apply_array_slice(&mut array, n);
        }
        set_path(doc, path, Value::Array(array)).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn apply_array_slice(array: &mut Vec<Value>, n: i64) {
    let len = array.len() as i64;
    if n == 0 {
        array.clear();
    } else if n > 0 {
        if n < len {
            array.truncate(n as usize);
        }
    } else if -n < len {
        let drop = (len + n) as usize;
        array.drain(..drop);
    }
}

fn add_to_set_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        let values = match operand {
            Value::Document(doc) if doc.contains_key("$each") => {
                let each = doc.get("$each").unwrap().as_array().ok_or_else(|| {
                    QueryError::bad_value("$each must be an array for $addToSet")
                })?;
                for key in doc.keys() {
                    if key != "$each" {
                        return Err(QueryError::bad_value(format!(
                            "Unrecognized clause in $addToSet: {key}"
                        )));
                    }
                }
                each.to_vec()
            }
            other => vec![other.clone()],
        };
        let mut array = match paths::get_path(doc, path) {
            None => Vec::new(),
            Some(Value::Array(items)) => items.clone(),
            Some(other) => {
                return Err(QueryError::type_mismatch(format!(
                    "The field '{path}' must be an array but is of type {}",
                    other.type_name()
                )))
            }
        };
        for value in values {
            if !array.iter().any(|existing| values_equal(existing, &value)) {
                array.push(value);
            }
        }
        set_path(doc, path, Value::Array(array)).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn pop_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        let direction = integer_arg(operand, "$pop")?;
        if direction != 1 && direction != -1 {
            return Err(QueryError::bad_value("$pop expects 1 or -1"));
        }
        let Some(current) = paths::get_path(doc, path) else {
            continue;
        };
        let mut array = match current {
            Value::Array(items) => items.clone(),
            other => {
                return Err(QueryError::type_mismatch(format!(
                    "The field '{path}' must be an array but is of type {}",
                    other.type_name()
                )))
            }
        };
        if !array.is_empty() {
            if direction == 1 {
                array.pop();
            } else {
                array.remove(0);
            }
        }
        set_path(doc, path, Value::Array(array)).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn pull_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, condition) in fields.iter() {
        check_immutable(path)?;
        let Some(current) = paths::get_path(doc, path) else {
            continue;
        };
        let array = match current {
            Value::Array(items) => items.clone(),
            other => {
                return Err(QueryError::type_mismatch(format!(
                    "The field '{path}' must be an array but is of type {}",
                    other.type_name()
                )))
            }
        };
        let mut kept = Vec::with_capacity(array.len());
        for item in array {
            if !pull_matches(&item, condition)? {
                kept.push(item);
            }
        }
        set_path(doc, path, Value::Array(kept)).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn pull_matches(item: &Value, condition: &Value) -> Result<bool> {
    match condition {
        Value::Document(doc) => {
            let all_operators = !doc.is_empty() && doc.keys().all(|k| k.starts_with('$'));
            if all_operators {
                return matcher::matches_value_filter(item, doc);
            }
            let is_query = doc
                .values()
                .any(|v| matches!(v, Value::Regex(_)) || v.as_document().map_or(false, |d| d.keys().any(|k| k.starts_with('$'))));
            if is_query {
                if let Value::Document(item_doc) = item {
                    matcher::matches(item_doc, doc)
                } else {
                    Ok(false)
                }
            } else {
                Ok(values_equal(item, condition))
            }
        }
        Value::Regex(r) => {
            let re = regex_util::compile(&r.pattern, &r.options)?;
            Ok(regex_util::matches_value(item, &re))
        }
        other => Ok(values_equal(item, other)),
    }
}

fn current_date_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, value) in fields.iter() {
        check_immutable(path)?;
        let replacement = match value {
            Value::Boolean(true) => Value::DateTime(now_millis()),
            Value::Document(doc) => {
                let kind = doc
                    .get("$type")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        QueryError::bad_value(
                            "$currentDate requires {$type: 'date'|'timestamp'}",
                        )
                    })?;
                match kind {
                    "date" => Value::DateTime(now_millis()),
                    "timestamp" => {
                        let secs = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.as_secs() as u32)
                            .unwrap_or(0);
                        Value::Timestamp(Timestamp::new(secs, 1))
                    }
                    other => {
                        return Err(QueryError::bad_value(format!(
                            "$currentDate type must be 'date' or 'timestamp', got '{other}'"
                        )))
                    }
                }
            }
            _ => {
                return Err(QueryError::bad_value(
                    "$currentDate expects true or {$type: ...}",
                ))
            }
        };
        set_path(doc, path, replacement).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn bit_update(doc: &mut Document, fields: &Document) -> Result<()> {
    for (path, operand) in fields.iter() {
        check_immutable(path)?;
        let operations = operand
            .as_document()
            .ok_or_else(|| QueryError::bad_value("$bit requires an object"))?;
        let current = paths::get_path(doc, path).cloned();
        let (mut value, is_int32) = match current {
            None => (0i64, true),
            Some(Value::Int32(v)) => (v as i64, true),
            Some(Value::Int64(v)) => (v, false),
            Some(other) => {
                return Err(QueryError::type_mismatch(format!(
                    "Cannot apply $bit to a value of type {}",
                    other.type_name()
                )))
            }
        };
        for (operation, bits) in operations.iter() {
            let bits = bits
                .as_i64()
                .ok_or_else(|| QueryError::bad_value("$bit operand must be an integer"))?;
            value = match operation {
                "and" => value & bits,
                "or" => value | bits,
                "xor" => value ^ bits,
                other => {
                    return Err(QueryError::bad_value(format!(
                        "Unknown $bit operation: {other}"
                    )))
                }
            };
        }
        let result = if is_int32 {
            if let Ok(v) = i32::try_from(value) {
                Value::Int32(v)
            } else {
                Value::Int64(value)
            }
        } else {
            Value::Int64(value)
        };
        set_path(doc, path, result).map_err(QueryError::bad_value)?;
    }
    Ok(())
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    fn apply(original: bson::Document, update: bson::Document) -> bson::Document {
        apply_update(&original, &update, false).unwrap().document
    }

    #[test]
    fn set_unset_and_nested_paths() {
        let out = apply(
            doc! { "_id" => 1i32, "a" => 1i32 },
            doc! { "$set" => doc! { "a" => 2i32, "b.c" => 3i32 } },
        );
        assert_eq!(out, doc! { "_id" => 1i32, "a" => 2i32, "b" => doc! { "c" => 3i32 } });
        let out = apply(out, doc! { "$unset" => doc! { "b.c" => "" } });
        assert_eq!(out, doc! { "_id" => 1i32, "a" => 2i32, "b" => doc! {} });
    }

    #[test]
    fn inc_and_mul_types() {
        let out = apply(
            doc! { "a" => 1i32, "b" => 2i64, "c" => 1.5f64 },
            doc! { "$inc" => doc! { "a" => 2i32, "b" => 3i64, "c" => 0.5f64, "d" => 7i32 } },
        );
        assert_eq!(out.get("a"), Some(&Value::Int32(3)));
        assert_eq!(out.get("b"), Some(&Value::Int64(5)));
        assert_eq!(out.get("c"), Some(&Value::Double(2.0)));
        assert_eq!(out.get("d"), Some(&Value::Int32(7)));
        let out = apply(doc! { "a" => 10i32 }, doc! { "$mul" => doc! { "a" => 3i32, "b" => 4i64 } });
        assert_eq!(out.get("a"), Some(&Value::Int32(30)));
        assert_eq!(out.get("b"), Some(&Value::Int64(0)));
    }

    #[test]
    fn min_max() {
        let out = apply(
            doc! { "a" => 5i32, "b" => 5i32 },
            doc! { "$min" => doc! { "a" => 2i32 }, "$max" => doc! { "b" => 9i32 } },
        );
        assert_eq!(out.get("a"), Some(&Value::Int32(2)));
        assert_eq!(out.get("b"), Some(&Value::Int32(9)));
    }

    #[test]
    fn push_with_modifiers() {
        let out = apply(
            doc! { "a" => bson!([3i32, 1i32]) },
            doc! { "$push" => doc! { "a" => bson!({ "$each" => bson!([2i32]), "$sort" => 1i32, "$slice" => 3i32 }) } },
        );
        assert_eq!(out.get("a"), Some(&bson!([1i32, 2i32, 3i32])));
        let out = apply(
            doc! { "a" => bson!([1i32, 2i32]) },
            doc! { "$push" => doc! { "a" => bson!({ "$each" => bson!([9i32]), "$position" => 0i32, "$slice" => 2i32 }) } },
        );
        assert_eq!(out.get("a"), Some(&bson!([9i32, 1i32])));
    }

    #[test]
    fn add_to_set_dedupes() {
        let out = apply(
            doc! { "a" => bson!([1i32, 2i32]) },
            doc! { "$addToSet" => doc! { "a" => bson!({ "$each" => bson!([2i32, 3i32]) }) } },
        );
        assert_eq!(out.get("a"), Some(&bson!([1i32, 2i32, 3i32])));
    }

    #[test]
    fn pop_and_pull() {
        let out = apply(
            doc! { "a" => bson!([1i32, 2i32, 3i32]) },
            doc! { "$pop" => doc! { "a" => -1i32 } },
        );
        assert_eq!(out.get("a"), Some(&bson!([2i32, 3i32])));
        let out = apply(
            doc! { "a" => bson!([1i32, 5i32, 9i32]) },
            doc! { "$pull" => doc! { "a" => bson!({ "$gte" => 5i32 }) } },
        );
        assert_eq!(out.get("a"), Some(&bson!([1i32])));
    }

    #[test]
    fn rename_preserves_value() {
        let out = apply(doc! { "a" => 1i32, "b" => 2i32 }, doc! { "$rename" => doc! { "a" => "c" } });
        assert_eq!(out, doc! { "b" => 2i32, "c" => 1i32 });
    }

    #[test]
    fn current_date_types() {
        let out = apply(
            doc! {},
            doc! { "$currentDate" => doc! { "d" => true, "t" => bson!({ "$type" => "timestamp" }) } },
        );
        assert!(matches!(out.get("d"), Some(Value::DateTime(_))));
        assert!(matches!(out.get("t"), Some(Value::Timestamp(_))));
    }

    #[test]
    fn replacement_keeps_id_and_rejects_change() {
        let out = apply_update(
            &doc! { "_id" => 1i32, "a" => 1i32 },
            &doc! { "b" => 2i32 },
            false,
        )
        .unwrap();
        assert_eq!(out.document, doc! { "_id" => 1i32, "b" => 2i32 });
        assert!(apply_update(
            &doc! { "_id" => 1i32 },
            &doc! { "_id" => 2i32 },
            false
        )
        .is_err());
    }

    #[test]
    fn immutable_id_and_conflicts() {
        assert!(apply_update(
            &doc! { "_id" => 1i32 },
            &doc! { "$unset" => doc! { "_id" => "" } },
            false
        )
        .is_err());
        assert!(apply_update(
            &doc! {},
            &doc! { "$set" => doc! { "a" => 1i32 }, "$unset" => doc! { "a" => "" } },
            false
        )
        .is_err());
        assert!(apply_update(
            &doc! {},
            &doc! { "$set" => doc! { "a" => 1i32, "a.b" => 2i32 } },
            false
        )
        .is_err());
    }

    #[test]
    fn upsert_seeds_equality_and_applies_set_on_insert() {
        let doc = build_upsert_document(
            &doc! { "email" => "a@b.c", "tenant" => doc! { "$eq" => 5i32 } },
            &doc! { "$set" => doc! { "name" => "Ada" }, "$setOnInsert" => doc! { "created" => true } },
        )
        .unwrap();
        assert_eq!(
            doc,
            doc! { "email" => "a@b.c", "tenant" => 5i32, "name" => "Ada", "created" => true }
        );
    }

    #[test]
    fn upsert_does_not_apply_set_on_insert_to_existing() {
        let outcome = apply_update(
            &doc! { "_id" => 1i32, "a" => 1i32 },
            &doc! { "$setOnInsert" => doc! { "b" => 2i32 }, "$set" => doc! { "a" => 9i32 } },
            false,
        )
        .unwrap();
        assert_eq!(outcome.document, doc! { "_id" => 1i32, "a" => 9i32 });
    }
}
