//! MongoDB document and array sorting.

use crate::error::{QueryError, Result};
use crate::paths::resolve;
use bson::{compare_values, Document, Value};
use std::cmp::Ordering;

/// Parse a sort specification into `(field, direction)` pairs.
pub fn parse_sort(spec: &Document) -> Result<Vec<(String, i32)>> {
    let mut out = Vec::with_capacity(spec.len());
    for (field, value) in spec.iter() {
        if field.is_empty() {
            return Err(QueryError::bad_value("sort field name cannot be empty"));
        }
        if field.starts_with('$') && field != "$natural" {
            return Err(QueryError::bad_value(format!(
                "Invalid sort key: {field}"
            )));
        }
        if field == "$natural" {
            continue;
        }
        let dir = match value {
            Value::Int32(1) | Value::Int64(1) => 1,
            Value::Int32(-1) | Value::Int64(-1) => -1,
            Value::Double(d) if *d == 1.0 => 1,
            Value::Double(d) if *d == -1.0 => -1,
            Value::Document(d) if d.contains_key("$meta") => {
                return Err(QueryError::unsupported("$meta sort"));
            }
            _ => {
                return Err(QueryError::bad_value(
                    "$sort key ordering must be 1 or -1".to_string(),
                ))
            }
        };
        out.push((field.to_string(), dir));
    }
    Ok(out)
}

fn choose_sort_value<'a>(values: Vec<&'a Value>, direction: i32, null: &'a Value) -> &'a Value {
    let mut iter = values.into_iter();
    let mut best = match iter.next() {
        Some(v) => v,
        None => return null,
    };
    for candidate in iter {
        let ord = compare_values(candidate, best);
        let better = if direction > 0 {
            ord == Ordering::Less
        } else {
            ord == Ordering::Greater
        };
        if better {
            best = candidate;
        }
    }
    best
}

pub fn compare_documents_parsed(
    a: &Document,
    b: &Document,
    sort: &[(String, i32)],
) -> Ordering {
    let null = Value::Null;
    let null_ref = &null;
    for (field, direction) in sort {
        let a_value = choose_sort_value(resolve(a, field), *direction, null_ref);
        let b_value = choose_sort_value(resolve(b, field), *direction, null_ref);
        let mut ord = compare_values(a_value, b_value);
        if *direction < 0 {
            ord = ord.reverse();
        }
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub fn compare_documents(a: &Document, b: &Document, spec: &Document) -> Result<Ordering> {
    let parsed = parse_sort(spec)?;
    Ok(compare_documents_parsed(a, b, &parsed))
}

pub fn sort_documents(docs: &mut [Document], spec: &Document) -> Result<()> {
    let parsed = parse_sort(spec)?;
    if parsed.is_empty() {
        return Ok(());
    }
    docs.sort_by(|a, b| compare_documents_parsed(a, b, &parsed));
    Ok(())
}

/// Sort an array of values by a numeric direction (`1` or `-1`).
pub fn sort_values(values: &mut [Value], direction: i32) {
    values.sort_by(|a, b| {
        let ord = compare_values(a, b);
        if direction < 0 {
            ord.reverse()
        } else {
            ord
        }
    });
}

/// Sort array elements by a MongoDB array sort specification, as used by
/// `$push` with `$sort`.
pub fn sort_array_with_spec(values: &mut [Value], spec: &Document) -> Result<()> {
    let mut direction: Option<i32> = None;
    if spec.len() == 1 {
        if let Some((_, raw)) = spec.iter().next() {
            match raw {
                Value::Int32(1) | Value::Int64(1) => direction = Some(1),
                Value::Double(d) if *d == 1.0 => direction = Some(1),
                Value::Int32(-1) | Value::Int64(-1) => direction = Some(-1),
                Value::Double(d) if *d == -1.0 => direction = Some(-1),
                _ => {}
            }
        }
    }
    if let Some(dir) = direction {
        sort_values(values, dir);
        return Ok(());
    }
    let parsed = parse_sort(spec)?;
    for v in values.iter() {
        if !matches!(v, Value::Document(_)) {
            return Err(QueryError::bad_value(
                "$sort in $push requires document array elements for a field sort",
            ));
        }
    }
    values.sort_by(|a, b| match (a, b) {
        (Value::Document(x), Value::Document(y)) => compare_documents_parsed(x, y, &parsed),
        _ => Ordering::Equal,
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    #[test]
    fn sorts_by_single_field_both_directions() {
        let mut docs = vec![
            doc! { "n" => 2i32 },
            doc! { "n" => 1i32 },
            doc! { "n" => 3i32 },
        ];
        sort_documents(&mut docs, &doc! { "n" => 1i32 }).unwrap();
        assert_eq!(
            docs.iter().map(|d| d.get("n").unwrap().clone()).collect::<Vec<_>>(),
            vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)]
        );
        sort_documents(&mut docs, &doc! { "n" => -1i32 }).unwrap();
        assert_eq!(
            docs.iter().map(|d| d.get("n").unwrap().clone()).collect::<Vec<_>>(),
            vec![Value::Int32(3), Value::Int32(2), Value::Int32(1)]
        );
    }

    #[test]
    fn sorts_compound_keys_and_missing_as_null() {
        let mut docs = vec![
            doc! { "a" => 1i32, "b" => 2i32 },
            doc! { "a" => 1i32, "b" => 1i32 },
            doc! { "a" => 0i32 },
        ];
        sort_documents(&mut docs, &doc! { "a" => 1i32, "b" => 1i32 }).unwrap();
        assert_eq!(docs[0].get("a"), Some(&Value::Int32(0)));
    }

    #[test]
    fn arrays_sort_by_min_ascending_and_max_descending() {
        let mut docs = vec![
            doc! { "a" => bson!([5i32, 9i32]) },
            doc! { "a" => bson!([1i32, 2i32]) },
        ];
        sort_documents(&mut docs, &doc! { "a" => 1i32 }).unwrap();
        assert_eq!(docs[0].get("a"), Some(&bson!([1i32, 2i32])));
        sort_documents(&mut docs, &doc! { "a" => -1i32 }).unwrap();
        assert_eq!(docs[0].get("a"), Some(&bson!([5i32, 9i32])));
    }

    #[test]
    fn rejects_invalid_sort_direction() {
        assert!(parse_sort(&doc! { "a" => 2i32 }).is_err());
    }
}
