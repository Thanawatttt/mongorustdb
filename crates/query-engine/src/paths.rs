//! Dotted-path resolution and mutation with MongoDB array semantics.

use bson::{Document, Value};

/// Resolve a query path against a document, expanding arrays as MongoDB does.
///
/// `"a.b"` against `{a: [{b: 1}, {b: 2}]}` yields both `1` and `2`.
/// A final array value is returned as-is; callers apply element semantics.
pub fn resolve<'a>(doc: &'a Document, path: &str) -> Vec<&'a Value> {
    let mut out = Vec::new();
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return out;
    }
    if let Some(value) = doc.get(parts[0]) {
        walk(value, &parts[1..], &mut out);
    }
    out
}

fn walk<'a>(value: &'a Value, parts: &[&str], out: &mut Vec<&'a Value>) {
    if parts.is_empty() {
        out.push(value);
        return;
    }
    match value {
        Value::Document(doc) => {
            if let Some(child) = doc.get(parts[0]) {
                walk(child, &parts[1..], out);
            }
        }
        Value::Array(items) => {
            if let Ok(index) = parts[0].parse::<usize>() {
                if let Some(child) = items.get(index) {
                    walk(child, &parts[1..], out);
                }
            } else {
                for item in items {
                    walk(item, parts, out);
                }
            }
        }
        _ => {}
    }
}

/// Resolve a path without expanding arrays, as used by update operators.
pub fn get_path<'a>(doc: &'a Document, path: &str) -> Option<&'a Value> {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    let first = doc.get(parts[0])?;
    get_in_value(first, &parts[1..])
}

fn get_in_value<'a>(value: &'a Value, parts: &[&str]) -> Option<&'a Value> {
    if parts.is_empty() {
        return Some(value);
    }
    match value {
        Value::Document(doc) => {
            let child = doc.get(parts[0])?;
            get_in_value(child, &parts[1..])
        }
        Value::Array(items) => {
            let index = parts[0].parse::<usize>().ok()?;
            let child = items.get(index)?;
            get_in_value(child, &parts[1..])
        }
        _ => None,
    }
}

pub fn exists(doc: &Document, path: &str) -> bool {
    !resolve(doc, path).is_empty()
}

/// Set a dotted path, creating intermediate documents and padding arrays.
///
/// Returns `Ok(true)` when the path replaced an existing value.
pub fn set_path(doc: &mut Document, path: &str, value: Value) -> std::result::Result<bool, String> {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return Err(format!("Invalid path '{path}': empty path component"));
    }
    set_in_document(doc, &parts, value)
}

fn set_in_document(
    doc: &mut Document,
    parts: &[&str],
    value: Value,
) -> std::result::Result<bool, String> {
    let key = parts[0];
    if parts.len() == 1 {
        return Ok(doc.insert(key, value).is_some());
    }
    if !doc.contains_key(key) {
        doc.insert(key, Document::new());
    }
    let child = doc.get_mut(key).unwrap();
    set_in_value(child, &parts[1..], value)?;
    Ok(true)
}

fn set_in_value(
    value: &mut Value,
    parts: &[&str],
    new_value: Value,
) -> std::result::Result<(), String> {
    if parts.is_empty() {
        *value = new_value;
        return Ok(());
    }
    match value {
        Value::Document(doc) => set_in_document(doc, parts, new_value).map(|_| ()),
        Value::Array(items) => {
            let index = parts[0].parse::<usize>().map_err(|_| {
                format!(
                    "Cannot create field '{}' in element of type array",
                    parts[0]
                )
            })?;
            if parts.len() == 1 {
                if index < items.len() {
                    items[index] = new_value;
                } else if index == items.len() {
                    items.push(new_value);
                } else {
                    while items.len() < index {
                        items.push(Value::Null);
                    }
                    items.push(new_value);
                }
                Ok(())
            } else {
                while items.len() <= index {
                    items.push(Value::Null);
                }
                if matches!(items[index], Value::Null) {
                    items[index] = Value::Document(Document::new());
                }
                set_in_value(&mut items[index], &parts[1..], new_value)
            }
        }
        Value::Null => {
            *value = Value::Document(Document::new());
            match value {
                Value::Document(doc) => set_in_document(doc, parts, new_value).map(|_| ()),
                _ => unreachable!(),
            }
        }
        _ => Err(format!(
            "Cannot create field '{}' in element of type {}",
            parts[0],
            value.type_name()
        )),
    }
}

/// Unset a dotted path. Array elements become `null` (MongoDB behaviour).
/// Returns whether anything existed at the path.
pub fn unset_path(doc: &mut Document, path: &str) -> bool {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return false;
    }
    unset_in_document(doc, &parts)
}

fn unset_in_document(doc: &mut Document, parts: &[&str]) -> bool {
    if parts.len() == 1 {
        return doc.remove(parts[0]).is_some();
    }
    match doc.get_mut(parts[0]) {
        Some(child) => unset_in_value(child, &parts[1..]),
        None => false,
    }
}

fn unset_in_value(value: &mut Value, parts: &[&str]) -> bool {
    match value {
        Value::Document(doc) => unset_in_document(doc, parts),
        Value::Array(items) => {
            if parts.len() == 1 {
                if let Ok(index) = parts[0].parse::<usize>() {
                    if let Some(slot) = items.get_mut(index) {
                        *slot = Value::Null;
                        return true;
                    }
                    return false;
                }
                // A dotted field through an array of documents: unset in each.
                let mut changed = false;
                for item in items {
                    if unset_in_value(item, parts) {
                        changed = true;
                    }
                }
                changed
            } else {
                let index = parts[0].parse::<usize>().ok();
                if let Some(index) = index {
                    if let Some(slot) = items.get_mut(index) {
                        return unset_in_value(slot, &parts[1..]);
                    }
                    false
                } else {
                    let mut changed = false;
                    for item in items {
                        if unset_in_value(item, parts) {
                            changed = true;
                        }
                    }
                    changed
                }
            }
        }
        _ => false,
    }
}

/// Rename `from` to `to`, preserving field order semantics of MongoDB as
/// closely as practical. Returns false when the source does not exist.
pub fn rename_path(
    doc: &mut Document,
    from: &str,
    to: &str,
) -> std::result::Result<bool, String> {
    let value = match get_path(doc, from) {
        Some(v) => v.clone(),
        None => return Ok(false),
    };
    unset_path(doc, from);
    set_path(doc, to, value)?;
    Ok(true)
}

/// True when one path is a strict prefix of the other (conflict).
pub fn paths_conflict(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let a_dot = format!("{a}.");
    let b_dot = format!("{b}.");
    b.starts_with(&a_dot) || a.starts_with(&b_dot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    #[test]
    fn resolves_nested_arrays() {
        let d = doc! {
            "a" => bson!([
                doc! { "b" => 1i32 },
                doc! { "b" => 2i32 },
                doc! { "c" => 3i32 }
            ])
        };
        let vals = resolve(&d, "a.b");
        assert_eq!(vals.len(), 2);
        assert_eq!(vals[0], &Value::Int32(1));
        assert_eq!(vals[1], &Value::Int32(2));
        assert!(resolve(&d, "a.c").len() == 1);
        assert!(resolve(&d, "a.missing").is_empty());
    }

    #[test]
    fn resolves_array_indexes() {
        let d = doc! { "a" => bson!([10i32, 20i32]) };
        let vals = resolve(&d, "a.1");
        assert_eq!(vals, vec![&Value::Int32(20)]);
    }

    #[test]
    fn set_creates_intermediate_docs() {
        let mut d = doc! {};
        set_path(&mut d, "a.b.c", Value::Int32(5)).unwrap();
        assert_eq!(d, doc! { "a" => doc! { "b" => doc! { "c" => 5i32 } } });
    }

    #[test]
    fn set_pads_arrays() {
        let mut d = doc! { "a" => bson!([1i32]) };
        set_path(&mut d, "a.3", Value::Int32(9)).unwrap();
        assert_eq!(
            d.get("a"),
            Some(&Value::Array(vec![
                Value::Int32(1),
                Value::Null,
                Value::Null,
                Value::Int32(9)
            ]))
        );
    }

    #[test]
    fn unset_array_element_sets_null() {
        let mut d = doc! { "a" => bson!([1i32, 2i32]) };
        assert!(unset_path(&mut d, "a.0"));
        assert_eq!(
            d.get("a"),
            Some(&Value::Array(vec![Value::Null, Value::Int32(2)]))
        );
    }

    #[test]
    fn path_conflicts() {
        assert!(paths_conflict("a", "a.b"));
        assert!(paths_conflict("a.b", "a.b.c"));
        assert!(!paths_conflict("a.b", "a.c"));
        assert!(paths_conflict("a", "a"));
    }
}
