//! MongoDB query language (MQL) document matching.

use crate::error::{QueryError, Result};
use crate::paths::resolve;
use crate::regex_util;
use bson::{compare_values, Document, Value};
use std::cmp::Ordering;

/// Returns whether `doc` matches the query `filter` under MongoDB semantics.
pub fn matches(doc: &Document, filter: &Document) -> Result<bool> {
    matches_filter(doc, filter)
}

/// Convenience helper for matching when a query error is impossible to recover
/// from; callers should prefer [`matches`].
pub fn matches_unchecked(doc: &Document, filter: &Document) -> bool {
    matches(doc, filter).unwrap_or(false)
}

/// Match a single value against an `$elemMatch`-style filter. Used by
/// `$elemMatch` projection and `$pull`.
pub fn matches_value_filter(value: &Value, filter: &Document) -> Result<bool> {
    elem_matches(value, filter)
}

fn matches_filter(doc: &Document, filter: &Document) -> Result<bool> {
    for (key, condition) in filter.iter() {
        match key {
            "$and" => {
                let clauses = require_filter_array(condition, "$and")?;
                for clause in clauses {
                    if !matches_filter(doc, clause)? {
                        return Ok(false);
                    }
                }
            }
            "$or" => {
                let clauses = require_filter_array(condition, "$or")?;
                if clauses.is_empty() {
                    return Err(QueryError::bad_value("$or requires a non-empty array"));
                }
                let mut any = false;
                for clause in clauses {
                    if matches_filter(doc, clause)? {
                        any = true;
                        break;
                    }
                }
                if !any {
                    return Ok(false);
                }
            }
            "$nor" => {
                let clauses = require_filter_array(condition, "$nor")?;
                if clauses.is_empty() {
                    return Err(QueryError::bad_value("$nor requires a non-empty array"));
                }
                for clause in clauses {
                    if matches_filter(doc, clause)? {
                        return Ok(false);
                    }
                }
            }
            "$comment" => {}
            "$expr" => return Err(QueryError::unsupported("$expr in find filters")),
            "$where" => return Err(QueryError::unsupported("$where")),
            "$text" => return Err(QueryError::unsupported("$text")),
            "$jsonSchema" => return Err(QueryError::unsupported("$jsonSchema")),
            "$alwaysTrue" => return Ok(true),
            "$alwaysFalse" => return Ok(false),
            other if other.starts_with('$') => {
                return Err(QueryError::unknown_operator(other));
            }
            _ => {
                let values = resolve(doc, key);
                if !match_field_values(&values, condition)? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn require_filter_array<'a>(condition: &'a Value, op: &str) -> Result<Vec<&'a Document>> {
    let items = condition
        .as_array()
        .ok_or_else(|| QueryError::bad_value(format!("{op} must be an array")))?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Value::Document(d) => out.push(d),
            _ => {
                return Err(QueryError::bad_value(format!(
                    "{op} elements must be objects"
                )))
            }
        }
    }
    Ok(out)
}

fn is_operator_document(doc: &Document) -> Result<bool> {
    if doc.is_empty() {
        return Ok(false);
    }
    let has_operator = doc.keys().any(|k| k.starts_with('$'));
    if !has_operator {
        return Ok(false);
    }
    if let Some((key, _)) = doc.iter().find(|(k, _)| !k.starts_with('$')) {
        return Err(QueryError::unknown_operator(key));
    }
    Ok(true)
}

fn match_field_values(values: &[&Value], condition: &Value) -> Result<bool> {
    match condition {
        Value::Document(doc) if is_operator_document(doc)? => match_operators(values, doc),
        Value::Regex(r) => {
            let re = regex_util::compile(&r.pattern, &r.options)?;
            Ok(values.iter().any(|v| regex_util::matches_value(v, &re)))
        }
        _ => {
            if values.is_empty() {
                return Ok(condition.is_nullish());
            }
            Ok(values.iter().any(|v| eq_with_array(v, condition)))
        }
    }
}

fn match_operators(values: &[&Value], ops: &Document) -> Result<bool> {
    if ops.contains_key("$options") && !ops.contains_key("$regex") {
        return Err(QueryError::bad_value("$options needs a $regex"));
    }
    for (operator, operand) in ops.iter() {
        let result = match operator {
            "$eq" => eq_operator(values, operand)?,
            "$ne" => !eq_operator(values, operand)?,
            "$gt" | "$gte" | "$lt" | "$lte" => comparison_operator(values, operand, operator),
            "$in" => in_operator(values, operand)?,
            "$nin" => !in_operator(values, operand)?,
            "$exists" => exists_operator(values, operand)?,
            "$type" => type_operator(values, operand)?,
            "$regex" => regex_operator(values, operand, ops)?,
            "$options" => continue,
            "$size" => size_operator(values, operand)?,
            "$all" => all_operator(values, operand)?,
            "$elemMatch" => elem_match_operator(values, operand)?,
            "$not" => not_operator(values, operand)?,
            "$mod" => mod_operator(values, operand)?,
            other => return Err(QueryError::unknown_operator(other)),
        };
        if !result {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eq_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    if values.is_empty() {
        return Ok(operand.is_nullish());
    }
    Ok(values.iter().any(|v| eq_with_array(v, operand)))
}

fn eq_with_array(candidate: &Value, operand: &Value) -> bool {
    if query_equal(candidate, operand) {
        return true;
    }
    match candidate {
        Value::Array(items) => items.iter().any(|item| query_equal(item, operand)),
        _ => false,
    }
}

fn query_equal(a: &Value, b: &Value) -> bool {
    if a.is_nullish() && b.is_nullish() {
        return true;
    }
    compare_values(a, b) == Ordering::Equal
}

fn comparison_operator(values: &[&Value], operand: &Value, op: &str) -> bool {
    values.iter().any(|v| compare_candidate(v, operand, op))
}

fn compare_candidate(candidate: &Value, operand: &Value, op: &str) -> bool {
    match operand {
        Value::MinKey | Value::MaxKey => return compare_extreme(candidate, operand, op),
        _ => {}
    }
    if matches!(operand, Value::Array(_)) {
        return compare_ordered(candidate, operand, op);
    }
    match candidate {
        Value::Array(items) => items
            .iter()
            .any(|item| compare_ordered(item, operand, op)),
        _ => compare_ordered(candidate, operand, op),
    }
}

fn compare_extreme(candidate: &Value, operand: &Value, op: &str) -> bool {
    let rank = candidate.type_rank();
    match operand {
        Value::MinKey => match op {
            "$gte" => true,
            "$gt" => rank > 1,
            _ => false,
        },
        Value::MaxKey => match op {
            "$lte" => true,
            "$lt" => rank < 16,
            _ => false,
        },
        _ => false,
    }
}

fn compare_ordered(a: &Value, b: &Value, op: &str) -> bool {
    // Type bracketing: only values in the same BSON type bracket compare,
    // except that all numeric types compare with one another.
    if a.type_rank() != b.type_rank() && !(a.is_numeric() && b.is_numeric()) {
        return false;
    }
    let ord = compare_values(a, b);
    match op {
        "$gt" => ord == Ordering::Greater,
        "$gte" => ord != Ordering::Less,
        "$lt" => ord == Ordering::Less,
        "$lte" => ord != Ordering::Greater,
        _ => false,
    }
}

fn in_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let items = operand
        .as_array()
        .ok_or_else(|| QueryError::bad_value("$in needs an array"))?;
    if values.is_empty() {
        return Ok(items.iter().any(|v| v.is_nullish()));
    }
    for item in items {
        match item {
            Value::Regex(r) => {
                let re = regex_util::compile(&r.pattern, &r.options)?;
                if values.iter().any(|v| regex_util::matches_value(v, &re)) {
                    return Ok(true);
                }
            }
            Value::Document(doc) => {
                if doc.keys().any(|k| k.starts_with('$')) {
                    return Err(QueryError::bad_value(
                        "cannot nest an operator under $in",
                    ));
                }
                if values.iter().any(|v| eq_with_array(v, item)) {
                    return Ok(true);
                }
            }
            _ => {
                if values.iter().any(|v| eq_with_array(v, item)) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn exists_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let expected = match operand {
        Value::Boolean(b) => *b,
        _ => return Err(QueryError::bad_value("$exists requires a boolean")),
    };
    Ok(!values.is_empty() == expected)
}

fn type_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    for value in values {
        if type_matches(value, operand)? {
            return Ok(true);
        }
        if let Value::Array(items) = value {
            for item in items {
                if type_matches(item, operand)? {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn type_matches(value: &Value, spec: &Value) -> Result<bool> {
    match spec {
        Value::Array(specs) => {
            for item in specs {
                if type_matches(value, item)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Value::String(name) => Ok(type_alias_matches(value, name)),
        Value::Int32(code) => Ok(type_code_matches(value, *code)),
        Value::Int64(code) => Ok(i32::try_from(*code)
            .map(|code| type_code_matches(value, code))
            .unwrap_or(false)),
        Value::Double(code) if code.fract() == 0.0 => {
            Ok(type_code_matches(value, *code as i32))
        }
        _ => Err(QueryError::bad_value(
            "$type requires a string or numeric type code",
        )),
    }
}

fn type_alias_matches(value: &Value, alias: &str) -> bool {
    match alias {
        "number" => value.is_numeric(),
        "double" => matches!(value, Value::Double(_)),
        "string" => matches!(value, Value::String(_)),
        "object" => matches!(value, Value::Document(_)),
        "array" => matches!(value, Value::Array(_)),
        "binData" => matches!(value, Value::Binary(_)),
        "undefined" => matches!(value, Value::Undefined),
        "objectId" => matches!(value, Value::ObjectId(_)),
        "bool" => matches!(value, Value::Boolean(_)),
        "date" => matches!(value, Value::DateTime(_)),
        "null" => matches!(value, Value::Null),
        "regex" => matches!(value, Value::Regex(_)),
        "dbPointer" => matches!(value, Value::DbPointer { .. }),
        "javascript" => matches!(value, Value::JavaScript(_)),
        "symbol" => matches!(value, Value::Symbol(_)),
        "javascriptWithScope" => matches!(value, Value::JavaScriptWithScope { .. }),
        "int" => matches!(value, Value::Int32(_)),
        "timestamp" => matches!(value, Value::Timestamp(_)),
        "long" => matches!(value, Value::Int64(_)),
        "decimal" => matches!(value, Value::Decimal128(_)),
        "minKey" => matches!(value, Value::MinKey),
        "maxKey" => matches!(value, Value::MaxKey),
        _ => false,
    }
}

fn type_code_matches(value: &Value, code: i32) -> bool {
    value.type_code() == code
}

fn regex_operator(values: &[&Value], operand: &Value, ops: &Document) -> Result<bool> {
    let (pattern, options) = match operand {
        Value::String(pattern) => {
            let options = match ops.get("$options") {
                Some(v) => v
                    .as_str()
                    .ok_or_else(|| QueryError::bad_value("$options must be a string"))?
                    .to_string(),
                None => String::new(),
            };
            (pattern.clone(), options)
        }
        Value::Regex(r) => {
            if ops.contains_key("$options") {
                return Err(QueryError::bad_value(
                    "options set in both $regex and $options",
                ));
            }
            (r.pattern.clone(), r.options.clone())
        }
        _ => {
            return Err(QueryError::bad_value(
                "$regex needs a string or regular expression",
            ))
        }
    };
    let re = regex_util::compile(&pattern, &options)?;
    Ok(values.iter().any(|v| regex_util::matches_value(v, &re)))
}

fn size_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let size = match operand {
        Value::Int32(v) => *v as i64,
        Value::Int64(v) => *v,
        Value::Double(v) if v.fract() == 0.0 => *v as i64,
        _ => return Err(QueryError::bad_value("$size requires an integer")),
    };
    if size < 0 {
        return Err(QueryError::bad_value("$size must be non-negative"));
    }
    Ok(values.iter().any(|v| match v {
        Value::Array(items) => items.len() as i64 == size,
        _ => false,
    }))
}

fn all_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let required = operand
        .as_array()
        .ok_or_else(|| QueryError::bad_value("$all needs an array"))?;
    if required.is_empty() {
        return Ok(false);
    }
    for value in values {
        let items = match value {
            Value::Array(items) => items,
            _ => {
                // $all with a single operand behaves like equality only for
                // arrays; non-arrays cannot satisfy it.
                continue;
            }
        };
        let mut all = true;
        for req in required {
            let matched = match req {
                Value::Document(doc) if doc.contains_key("$elemMatch") => {
                    let inner = require_doc_operand(doc.get("$elemMatch").unwrap(), "$elemMatch")?;
                    let mut found = false;
                    for item in items {
                        if elem_matches(item, inner)? {
                            found = true;
                            break;
                        }
                    }
                    found
                }
                _ => items.iter().any(|item| query_equal(item, req)),
            };
            if !matched {
                all = false;
                break;
            }
        }
        if all {
            return Ok(true);
        }
    }
    Ok(false)
}

fn elem_match_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let filter = require_doc_operand(operand, "$elemMatch")?;
    for value in values {
        if let Value::Array(items) = value {
            for item in items {
                if elem_matches(item, filter)? {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn require_doc_operand<'a>(operand: &'a Value, op: &str) -> Result<&'a Document> {
    operand
        .as_document()
        .ok_or_else(|| QueryError::bad_value(format!("{op} requires an object")))
}

fn elem_matches(item: &Value, filter: &Document) -> Result<bool> {
    if filter.is_empty() {
        return Ok(true);
    }
    let all_operators = filter.keys().all(|k| k.starts_with('$'));
    let has_logical = filter
        .keys()
        .any(|k| matches!(k, "$and" | "$or" | "$nor"));
    if let Value::Document(doc) = item {
        if !all_operators || has_logical {
            return matches_filter(doc, filter);
        }
    }
    if all_operators {
        match_operators(&[item], filter)
    } else {
        Ok(false)
    }
}

fn not_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    match operand {
        Value::Regex(r) => {
            let re = regex_util::compile(&r.pattern, &r.options)?;
            Ok(!values.iter().any(|v| regex_util::matches_value(v, &re)))
        }
        Value::Document(doc) if is_operator_document(doc)? => {
            Ok(!match_operators(values, doc)?)
        }
        _ => Err(QueryError::bad_value(
            "$not needs a regex or an operator expression",
        )),
    }
}

fn mod_operator(values: &[&Value], operand: &Value) -> Result<bool> {
    let parts = operand
        .as_array()
        .ok_or_else(|| QueryError::bad_value("$mod needs an array of two numbers"))?;
    if parts.len() != 2 {
        return Err(QueryError::bad_value("$mod needs exactly two numbers"));
    }
    let divisor = match &parts[0] {
        Value::Int32(v) => *v as i64,
        Value::Int64(v) => *v,
        Value::Double(v) if v.fract() == 0.0 => *v as i64,
        _ => return Err(QueryError::bad_value("$mod divisor must be a number")),
    };
    if divisor == 0 {
        return Err(QueryError::bad_value("$mod divisor cannot be zero"));
    }
    let remainder = match &parts[1] {
        Value::Int32(v) => *v as i64,
        Value::Int64(v) => *v,
        Value::Double(v) if v.fract() == 0.0 => *v as i64,
        _ => return Err(QueryError::bad_value("$mod remainder must be a number")),
    };
    let matches_one = |v: &Value| -> bool {
        if let Some(i) = v.as_i64() {
            i % divisor == remainder
        } else {
            false
        }
    };
    Ok(values.iter().any(|value| match value {
        Value::Array(items) => items.iter().any(matches_one),
        other => matches_one(other),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    fn m(doc_value: bson::Document, filter: bson::Document) -> bool {
        matches(&doc_value, &filter).unwrap()
    }

    #[test]
    fn equality_and_missing_semantics() {
        assert!(m(doc! { "a" => 1i32 }, doc! { "a" => 1i32 }));
        assert!(!m(doc! { "a" => 2i32 }, doc! { "a" => 1i32 }));
        assert!(m(doc! {}, doc! { "a" => Value::Null }));
        assert!(m(doc! { "a" => Value::Null }, doc! { "a" => Value::Null }));
        assert!(m(doc! { "a" => bson!([1i32, 2i32]) }, doc! { "a" => 2i32 }));
        assert!(m(doc! { "a" => bson!([[1i32, 2i32]]) }, doc! { "a" => bson!([1i32, 2i32]) }));
    }

    #[test]
    fn comparison_type_brackets() {
        assert!(m(doc! { "a" => 5i32 }, doc! { "a" => bson!({ "$gt" => 4i32 }) }));
        assert!(!m(doc! { "a" => "5" }, doc! { "a" => bson!({ "$gt" => 4i32 }) }));
        assert!(m(doc! { "a" => bson!([1i32, 8i32]) }, doc! { "a" => bson!({ "$gt" => 5i32 }) }));
        assert!(m(doc! { "a" => 5.5f64 }, doc! { "a" => bson!({ "$gt" => 5i32 }) }));
        assert!(!m(doc! { "a" => 5i32 }, doc! { "a" => bson!({ "$gt" => Value::MaxKey }) }));
        assert!(m(doc! { "a" => 5i32 }, doc! { "a" => bson!({ "$gt" => Value::MinKey }) }));
    }

    #[test]
    fn logical_operators() {
        assert!(m(doc! { "a" => 1i32, "b" => 2i32 }, doc! { "$and" => bson!([doc! { "a" => 1i32 }, doc! { "b" => 2i32 }]) }));
        assert!(m(doc! { "a" => 1i32 }, doc! { "$or" => bson!([doc! { "a" => 2i32 }, doc! { "a" => 1i32 }]) }));
        assert!(!m(doc! { "a" => 1i32 }, doc! { "$nor" => bson!([doc! { "a" => 1i32 }]) }));
        assert!(m(doc! { "a" => 1i32 }, doc! { "a" => bson!({ "$not" => bson!({ "$gt" => 5i32 }) }) }));
    }

    #[test]
    fn in_nin_exists_type() {
        let d = doc! { "a" => bson!([1i32, "x"]), "b" => Value::Null };
        assert!(m(d.clone(), doc! { "a" => bson!({ "$in" => bson!([2i32, "x"]) }) }));
        assert!(!m(d.clone(), doc! { "a" => bson!({ "$nin" => bson!([1i32, "x"]) }) }));
        assert!(m(d.clone(), doc! { "a" => bson!({ "$exists" => true }) }));
        assert!(m(d.clone(), doc! { "zzz" => bson!({ "$exists" => false }) }));
        assert!(m(d.clone(), doc! { "a" => bson!({ "$type" => "array" }) }));
        assert!(m(d.clone(), doc! { "a" => bson!({ "$type" => "string" }) }));
        assert!(m(d.clone(), doc! { "b" => bson!({ "$type" => "null" }) }));
        assert!(m(d, doc! { "a" => bson!({ "$type" => "number" }) }));
    }

    #[test]
    fn regex_operators() {
        let d = doc! { "name" => "Ada Lovelace", "tags" => bson!(["engineer", "writer"]) };
        assert!(m(d.clone(), doc! { "name" => bson!({ "$regex" => "^Ada" }) }));
        assert!(m(d.clone(), doc! { "name" => bson!({ "$regex" => "ada", "$options" => "i" }) }));
        assert!(m(d.clone(), doc! { "tags" => bson!({ "$regex" => "^wri" }) }));
        assert!(matches(&d, &doc! { "name" => bson!({ "$regex" => "^(Ada" }) }).is_err());
    }

    #[test]
    fn elem_match_all_size() {
        let d = doc! { "items" => bson!([
            doc! { "sku" => "a", "qty" => 5i32 },
            doc! { "sku" => "b", "qty" => 12i32 }
        ]) };
        assert!(m(d.clone(), doc! { "items" => bson!({ "$elemMatch" => doc! { "qty" => bson!({ "$gt" => 10i32 }) } }) }));
        assert!(!m(d.clone(), doc! { "items" => bson!({ "$elemMatch" => doc! { "qty" => bson!({ "$gt" => 20i32 }) } }) }));
        assert!(m(d.clone(), doc! { "items" => bson!({ "$size" => 2i32 }) }));
        assert!(m(d.clone(), doc! { "items" => bson!({ "$all" => bson!([doc! { "sku" => "a", "qty" => 5i32 }, doc! { "sku" => "b", "qty" => 12i32 }]) }) }));
        assert!(!m(d, doc! { "items.qty" => bson!({ "$all" => bson!([5i32, 12i32]) }) }));
    }

    #[test]
    fn dotted_paths_through_arrays() {
        let d = doc! { "a" => bson!([doc! { "b" => 1i32 }, doc! { "b" => 2i32 }]) };
        assert!(m(d.clone(), doc! { "a.b" => 2i32 }));
        assert!(m(d.clone(), doc! { "a.0.b" => 1i32 }));
        assert!(!m(d, doc! { "a.1.b" => 1i32 }));
    }

    #[test]
    fn unknown_operator_errors() {
        let d = doc! { "a" => 1i32 };
        assert!(matches(&d, &doc! { "a" => bson!({ "$wat" => 1i32 }) }).is_err());
        assert!(matches(&d, &doc! { "$wat" => 1i32 }).is_err());
    }

    #[test]
    fn mod_operator() {
        let d = doc! { "a" => 10i32 };
        assert!(m(d.clone(), doc! { "a" => bson!({ "$mod" => bson!([3i32, 1i32]) }) }));
        assert!(!m(d, doc! { "a" => bson!({ "$mod" => bson!([3i32, 2i32]) }) }));
    }
}
