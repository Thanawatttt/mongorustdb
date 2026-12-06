//! MongoDB projection semantics (`find` and `findOne` projections).

use crate::error::{QueryError, Result};
use crate::matcher;
use bson::{Document, Value};

#[derive(Debug, Clone)]
enum SliceSpec {
    First(i64),
    Tail(i64),
    SkipLimit(i64, i64),
}

#[derive(Debug, Clone, Default)]
struct ProjectionNode {
    include_all: bool,
    children: Vec<(String, ProjectionNode)>,
    slice: Option<SliceSpec>,
    elem_filter: Option<Document>,
}

enum SpecKind {
    Include,
    Exclude,
    Slice(SliceSpec),
    Elem(Document),
}

/// Apply a MongoDB find projection to a document.
pub fn apply_projection(doc: &Document, projection: Option<&Document>) -> Result<Document> {
    let Some(projection) = projection else {
        return Ok(doc.clone());
    };
    if projection.is_empty() {
        return Ok(doc.clone());
    }
    let mut specs: Vec<(String, SpecKind)> = Vec::new();
    let mut id_action = None;
    for (field, value) in projection.iter() {
        if field == "_id" {
            let include = parse_flag(value).ok_or_else(|| {
                QueryError::bad_value(format!("Invalid projection for _id: {value:?}"))
            })?;
            id_action = Some(include);
            continue;
        }
        if field.is_empty() || field.split('.').any(|p| p.is_empty()) {
            return Err(QueryError::bad_value(format!(
                "Invalid projection field path: {field}"
            )));
        }
        if let Some(flag) = parse_flag(value) {
            specs.push((
                field.to_string(),
                if flag {
                    SpecKind::Include
                } else {
                    SpecKind::Exclude
                },
            ));
        } else if let Value::Document(operator) = value {
            if let Some(slice) = operator.get("$slice") {
                if operator.len() != 1 {
                    return Err(QueryError::bad_value(
                        "$slice must be the only operator in a projection",
                    ));
                }
                specs.push((field.to_string(), SpecKind::Slice(parse_slice(slice)?)));
            } else if let Some(filter) = operator.get("$elemMatch") {
                if operator.len() != 1 {
                    return Err(QueryError::bad_value(
                        "$elemMatch must be the only operator in a projection",
                    ));
                }
                let filter = filter.as_document().ok_or_else(|| {
                    QueryError::bad_value("$elemMatch projection requires an object")
                })?;
                specs.push((field.to_string(), SpecKind::Elem(filter.clone())));
            } else {
                return Err(QueryError::bad_value(format!(
                    "Unsupported projection operator for field {field}"
                )));
            }
        } else {
            return Err(QueryError::bad_value(format!(
                "Invalid projection value for field {field}"
            )));
        }
    }

    let has_include = specs
        .iter()
        .any(|(_, kind)| matches!(kind, SpecKind::Include | SpecKind::Slice(_) | SpecKind::Elem(_)));
    let has_exclude = specs
        .iter()
        .any(|(_, kind)| matches!(kind, SpecKind::Exclude));
    if has_include && has_exclude {
        return Err(QueryError::bad_value(
            "Cannot do exclusion on field in inclusion projection",
        ));
    }
    let include_mode = has_include || (!has_exclude && id_action == Some(true));

    if include_mode {
        let mut root = ProjectionNode::default();
        for (path, kind) in &specs {
            match kind {
                SpecKind::Include => insert_include(&mut root, path)?,
                SpecKind::Slice(slice) => {
                    let node = insert_path(&mut root, path)?;
                    if node.include_all || node.elem_filter.is_some() {
                        return Err(QueryError::bad_value(format!(
                            "Path collision at {path}"
                        )));
                    }
                    node.slice = Some(slice.clone());
                }
                SpecKind::Elem(filter) => {
                    let node = insert_path(&mut root, path)?;
                    if node.include_all || node.slice.is_some() {
                        return Err(QueryError::bad_value(format!(
                            "Path collision at {path}"
                        )));
                    }
                    node.elem_filter = Some(filter.clone());
                }
                SpecKind::Exclude => {}
            }
        }
        let mut out = Document::new();
        if id_action != Some(false) {
            if let Some(id) = doc.get("_id") {
                out.insert("_id", id.clone());
            }
        }
        for (key, node) in &root.children {
            if let Some(value) = doc.get(key) {
                if let Some(projected) = project_node(node, value)? {
                    out.insert(key.clone(), projected);
                }
            }
        }
        Ok(out)
    } else {
        let mut out = doc.clone();
        if id_action == Some(false) {
            out.remove("_id");
        }
        for (path, kind) in &specs {
            if let SpecKind::Exclude = kind {
                exclude_path(&mut out, path);
            }
        }
        Ok(out)
    }
}

fn parse_flag(value: &Value) -> Option<bool> {
    match value {
        Value::Boolean(b) => Some(*b),
        Value::Int32(v) if *v == 0 => Some(false),
        Value::Int32(v) if *v == 1 => Some(true),
        Value::Int64(v) if *v == 0 => Some(false),
        Value::Int64(v) if *v == 1 => Some(true),
        Value::Double(v) if *v == 0.0 => Some(false),
        Value::Double(v) if *v == 1.0 => Some(true),
        _ => None,
    }
}

fn parse_slice(value: &Value) -> Result<SliceSpec> {
    fn integer(v: &Value) -> Option<i64> {
        match v {
            Value::Int32(i) => Some(*i as i64),
            Value::Int64(i) => Some(*i),
            Value::Double(d) if d.fract() == 0.0 => Some(*d as i64),
            _ => None,
        }
    }
    if let Some(n) = integer(value) {
        return Ok(if n >= 0 {
            SliceSpec::First(n)
        } else {
            SliceSpec::Tail(n)
        });
    }
    if let Some(parts) = value.as_array() {
        if parts.len() == 2 {
            if let (Some(skip), Some(limit)) = (integer(&parts[0]), integer(&parts[1])) {
                if limit > 0 {
                    return Ok(SliceSpec::SkipLimit(skip, limit));
                }
            }
        }
    }
    Err(QueryError::bad_value(
        "$slice requires an integer or [skip, limit] array with positive limit",
    ))
}

fn node_for<'a>(
    children: &'a mut Vec<(String, ProjectionNode)>,
    key: &str,
) -> &'a mut ProjectionNode {
    if let Some(pos) = children.iter().position(|(k, _)| k == key) {
        &mut children[pos].1
    } else {
        children.push((key.to_string(), ProjectionNode::default()));
        let last = children.last_mut().unwrap();
        &mut last.1
    }
}

fn insert_path<'a>(root: &'a mut ProjectionNode, path: &str) -> Result<&'a mut ProjectionNode> {
    let parts: Vec<&str> = path.split('.').collect();
    let mut node = root;
    for (i, part) in parts.iter().enumerate() {
        if node.include_all || node.slice.is_some() || node.elem_filter.is_some() {
            return Err(QueryError::bad_value(format!(
                "Path collision at {path}"
            )));
        }
        let last = i == parts.len() - 1;
        node = node_for(&mut node.children, part);
        if last {
            return Ok(node);
        }
    }
    unreachable!()
}

fn insert_include(root: &mut ProjectionNode, path: &str) -> Result<()> {
    let node = insert_path(root, path)?;
    if node.include_all {
        return Ok(());
    }
    if node.slice.is_some() || node.elem_filter.is_some() || !node.children.is_empty() {
        return Err(QueryError::bad_value(format!(
            "Path collision at {path}"
        )));
    }
    node.include_all = true;
    Ok(())
}

fn project_node(node: &ProjectionNode, source: &Value) -> Result<Option<Value>> {
    if let Some(slice) = &node.slice {
        return Ok(Some(apply_slice(source, slice)?));
    }
    if let Some(filter) = &node.elem_filter {
        return Ok(Some(apply_elem_match(source, filter)?));
    }
    if node.include_all {
        return Ok(Some(source.clone()));
    }
    match source {
        Value::Document(doc) => {
            let mut out = Document::new();
            for (key, child) in &node.children {
                if let Some(value) = doc.get(key) {
                    if let Some(projected) = project_node(child, value)? {
                        out.insert(key.clone(), projected);
                    }
                }
            }
            if out.is_empty() && !node.children.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Value::Document(out)))
            }
        }
        Value::Array(items) => {
            let mut out = Vec::new();
            for item in items {
                if let Some(projected) = project_node(node, item)? {
                    out.push(projected);
                }
            }
            if out.is_empty() && !node.children.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Value::Array(out)))
            }
        }
        _ => Ok(None),
    }
}

fn apply_slice(source: &Value, spec: &SliceSpec) -> Result<Value> {
    let items = match source {
        Value::Array(items) => items,
        _ => {
            return Err(QueryError::bad_value(
                "Path collision or $slice applied to a non-array value",
            ))
        }
    };
    let len = items.len() as i64;
    let (start, end) = match spec {
        SliceSpec::First(n) => (0, (*n).min(len)),
        SliceSpec::Tail(n) => ((len + n).max(0), len),
        SliceSpec::SkipLimit(skip, limit) => {
            let start = if *skip < 0 {
                (len + skip).max(0)
            } else {
                (*skip).min(len)
            };
            (start, (start + limit).min(len))
        }
    };
    let start = start.max(0).min(len) as usize;
    let end = end.max(start as i64).min(len) as usize;
    Ok(Value::Array(items[start..end].to_vec()))
}

fn apply_elem_match(source: &Value, filter: &Document) -> Result<Value> {
    let items = match source {
        Value::Array(items) => items,
        _ => {
            return Err(QueryError::bad_value(
                "$elemMatch projection applied to a non-array value",
            ))
        }
    };
    for item in items {
        if matcher::matches_value_filter(item, filter)? {
            return Ok(Value::Array(vec![item.clone()]));
        }
    }
    Ok(Value::Array(Vec::new()))
}

fn exclude_path(doc: &mut Document, path: &str) {
    let parts: Vec<&str> = path.split('.').collect();
    exclude_in_document(doc, &parts);
}

fn exclude_in_document(doc: &mut Document, parts: &[&str]) {
    if parts.len() == 1 {
        doc.remove(parts[0]);
        return;
    }
    if let Some(value) = doc.get_mut(parts[0]) {
        exclude_in_value(value, &parts[1..]);
    }
}

fn exclude_in_value(value: &mut Value, parts: &[&str]) {
    match value {
        Value::Document(doc) => exclude_in_document(doc, parts),
        Value::Array(items) => {
            for item in items {
                exclude_in_value(item, parts);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    #[test]
    fn inclusion_and_id_rules() {
        let d = doc! { "_id" => 1i32, "a" => 2i32, "b" => 3i32 };
        assert_eq!(
            apply_projection(&d, Some(&doc! { "a" => 1i32 })).unwrap(),
            doc! { "_id" => 1i32, "a" => 2i32 }
        );
        assert_eq!(
            apply_projection(&d, Some(&doc! { "a" => 1i32, "_id" => 0i32 })).unwrap(),
            doc! { "a" => 2i32 }
        );
        assert_eq!(
            apply_projection(&d, Some(&doc! { "_id" => 0i32 })).unwrap(),
            doc! { "a" => 2i32, "b" => 3i32 }
        );
    }

    #[test]
    fn exclusion() {
        let d = doc! { "_id" => 1i32, "a" => 2i32, "b" => doc! { "c" => 3i32, "d" => 4i32 } };
        assert_eq!(
            apply_projection(&d, Some(&doc! { "b.c" => 0i32 })).unwrap(),
            doc! { "_id" => 1i32, "a" => 2i32, "b" => doc! { "d" => 4i32 } }
        );
    }

    #[test]
    fn nested_inclusion_and_arrays() {
        let d = doc! { "a" => bson!([doc! { "b" => 1i32, "c" => 2i32 }, doc! { "b" => 3i32 }]) };
        assert_eq!(
            apply_projection(&d, Some(&doc! { "a.b" => 1i32 })).unwrap(),
            doc! { "a" => bson!([doc! { "b" => 1i32 }, doc! { "b" => 3i32 }]) }
        );
    }

    #[test]
    fn slice_and_elem_match() {
        let d = doc! { "a" => bson!([1i32, 2i32, 3i32]), "b" => bson!([doc! { "x" => 1i32 }, doc! { "x" => 5i32 }]) };
        assert_eq!(
            apply_projection(&d, Some(&doc! { "a" => bson!({ "$slice" => 2i32 }) })).unwrap(),
            doc! { "a" => bson!([1i32, 2i32]) }
        );
        assert_eq!(
            apply_projection(&d, Some(&doc! { "a" => bson!({ "$slice" => -2i32 }) })).unwrap(),
            doc! { "a" => bson!([2i32, 3i32]) }
        );
        assert_eq!(
            apply_projection(&d, Some(&doc! { "b" => bson!({ "$elemMatch" => doc! { "x" => bson!({ "$gt" => 3i32 }) } }) })).unwrap(),
            doc! { "b" => bson!([doc! { "x" => 5i32 }]) }
        );
    }

    #[test]
    fn mixed_projection_rejected() {
        let d = doc! { "a" => 1i32 };
        assert!(apply_projection(&d, Some(&doc! { "a" => 1i32, "b" => 0i32 })).is_err());
    }

    #[test]
    fn path_collision_rejected() {
        let d = doc! { "a" => 1i32 };
        assert!(apply_projection(&d, Some(&doc! { "a" => 1i32, "a.b" => 1i32 })).is_err());
    }
}
