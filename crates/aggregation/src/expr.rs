//! Aggregation expression evaluation.

use bson::{compare_values, Document, ObjectId, Value};
use query_engine::QueryError;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

pub type Result<T> = std::result::Result<T, QueryError>;

#[derive(Clone)]
pub struct EvalCtx<'a> {
    pub root: &'a Document,
    pub vars: HashMap<String, Value>,
}

impl<'a> EvalCtx<'a> {
    pub fn new(root: &'a Document) -> Self {
        EvalCtx {
            root,
            vars: HashMap::new(),
        }
    }

    pub fn with_var(&self, name: &str, value: Value) -> Self {
        let mut vars = self.vars.clone();
        vars.insert(name.to_string(), value);
        EvalCtx {
            root: self.root,
            vars,
        }
    }
}

/// Evaluate an aggregation expression against a document.
pub fn eval(expr: &Value, ctx: &EvalCtx) -> Result<Value> {
    match expr {
        Value::String(s) if s.starts_with("$$") => eval_variable(s, ctx),
        Value::String(s) if s.starts_with('$') => {
            if s.len() == 1 {
                return Err(QueryError::bad_value("'$' is not a valid field path"));
            }
            let parts: Vec<&str> = s[1..].split('.').collect();
            Ok(resolve_root_path(ctx.root, &parts))
        }
        Value::String(_) | Value::Int32(_) | Value::Int64(_) | Value::Double(_) => {
            Ok(expr.clone())
        }
        Value::Document(doc) => {
            if doc.len() == 1 {
                if let Some((key, arg)) = doc.iter().next() {
                    if key.starts_with('$') {
                        return eval_operator(key, arg, ctx);
                    }
                }
            }
            if doc.keys().any(|k| k.starts_with('$')) {
                return Err(QueryError::bad_value(
                    "an expression object must contain exactly one field",
                ));
            }
            let mut out = Document::new();
            for (key, value) in doc.iter() {
                let evaluated = eval(value, ctx)?;
                if !matches!(evaluated, Value::Undefined) {
                    out.insert(key, evaluated);
                }
            }
            Ok(Value::Document(out))
        }
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let value = eval(item, ctx)?;
                out.push(if matches!(value, Value::Undefined) {
                    Value::Null
                } else {
                    value
                });
            }
            Ok(Value::Array(out))
        }
        other => Ok(other.clone()),
    }
}

fn eval_variable(name: &str, ctx: &EvalCtx) -> Result<Value> {
    let rest = &name[2..];
    let mut parts = rest.split('.');
    let var_name = parts.next().unwrap_or("");
    let path: Vec<&str> = parts.collect();
    let base = match var_name {
        "ROOT" | "CURRENT" => Value::Document(ctx.root.clone()),
        "NOW" => Value::DateTime(now_millis()),
        "REMOVE" => return Ok(Value::Undefined),
        other => ctx
            .vars
            .get(other)
            .cloned()
            .ok_or_else(|| QueryError::bad_value(format!("Use of undefined variable: {other}")))?,
    };
    if path.is_empty() {
        Ok(base)
    } else {
        Ok(resolve_value_path(&base, &path).unwrap_or(Value::Undefined))
    }
}

fn resolve_root_path(root: &Document, parts: &[&str]) -> Value {
    if parts.is_empty() {
        return Value::Document(root.clone());
    }
    match root.get(parts[0]) {
        Some(value) => resolve_value_path(value, &parts[1..]).unwrap_or(Value::Null),
        None => Value::Null,
    }
}

fn resolve_value_path(value: &Value, parts: &[&str]) -> Option<Value> {
    if parts.is_empty() {
        return Some(value.clone());
    }
    match value {
        Value::Document(doc) => doc
            .get(parts[0])
            .and_then(|child| resolve_value_path(child, &parts[1..])),
        Value::Array(items) => {
            if let Ok(index) = parts[0].parse::<usize>() {
                items
                    .get(index)
                    .and_then(|child| resolve_value_path(child, &parts[1..]))
            } else {
                let mut out = Vec::new();
                for item in items {
                    if let Some(child) = resolve_value_path(item, parts) {
                        out.push(child);
                    }
                }
                if out.is_empty() {
                    None
                } else {
                    Some(Value::Array(out))
                }
            }
        }
        _ => None,
    }
}

pub fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Boolean(b) => *b,
        Value::Null | Value::Undefined => false,
        Value::Int32(v) => *v != 0,
        Value::Int64(v) => *v != 0,
        Value::Double(v) => *v != 0.0 && !v.is_nan(),
        Value::Decimal128(d) => d.to_f64() != 0.0,
        _ => true,
    }
}

fn require_array<'a>(arg: &'a Value, op: &str) -> Result<&'a [Value]> {
    arg.as_array()
        .ok_or_else(|| QueryError::bad_value(format!("{op} requires an array argument")))
}

fn require_doc<'a>(arg: &'a Value, op: &str) -> Result<&'a Document> {
    arg.as_document()
        .ok_or_else(|| QueryError::bad_value(format!("{op} requires an object argument")))
}

fn type_error(op: &str, value: &Value) -> QueryError {
    QueryError::new(
        16554,
        "TypeMismatch",
        format!("{op} does not support the type {}", value.type_name()),
    )
}

fn eval_operator(op: &str, arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    match op {
        "$literal" => Ok(arg.clone()),
        "$add" => {
            let args = require_array(arg, op)?;
            let mut values = Vec::with_capacity(args.len());
            for item in args {
                values.push(eval(item, ctx)?);
            }
            add_values(&values)
        }
        "$subtract" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$subtract requires two arguments"));
            }
            let a = eval(&args[0], ctx)?;
            let b = eval(&args[1], ctx)?;
            subtract_values(&a, &b)
        }
        "$multiply" => {
            let args = require_array(arg, op)?;
            let mut values = Vec::with_capacity(args.len());
            for item in args {
                values.push(eval(item, ctx)?);
            }
            multiply_values(&values)
        }
        "$divide" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$divide requires two arguments"));
            }
            let a = eval(&args[0], ctx)?;
            let b = eval(&args[1], ctx)?;
            if a.is_nullish() || b.is_nullish() {
                return Ok(Value::Null);
            }
            let divisor = b
                .as_f64()
                .ok_or_else(|| type_error(op, &b))?;
            if divisor == 0.0 {
                return Err(QueryError::new(
                    16608,
                    "DivideByZero",
                    "can't $divide by zero",
                ));
            }
            Ok(Value::Double(a.as_f64().ok_or_else(|| type_error(op, &a))? / divisor))
        }
        "$mod" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$mod requires two arguments"));
            }
            let a = eval(&args[0], ctx)?;
            let b = eval(&args[1], ctx)?;
            if a.is_nullish() || b.is_nullish() {
                return Ok(Value::Null);
            }
            if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
                if y == 0 {
                    return Err(QueryError::new(16608, "DivideByZero", "can't $mod by zero"));
                }
                return Ok(Value::Int64(x % y));
            }
            let x = a.as_f64().ok_or_else(|| type_error(op, &a))?;
            let y = b.as_f64().ok_or_else(|| type_error(op, &b))?;
            if y == 0.0 {
                return Err(QueryError::new(16608, "DivideByZero", "can't $mod by zero"));
            }
            Ok(Value::Double(x % y))
        }
        "$abs" => match eval(arg, ctx)? {
            Value::Null | Value::Undefined => Ok(Value::Null),
            Value::Int32(v) => Ok(Value::Int32(v.abs())),
            Value::Int64(v) => Ok(Value::Int64(v.abs())),
            Value::Double(v) => Ok(Value::Double(v.abs())),
            Value::Decimal128(v) => Ok(Value::Double(v.to_f64().abs())),
            other => Err(type_error(op, &other)),
        },
        "$ceil" | "$floor" | "$trunc" | "$sqrt" => {
            let value = eval(arg, ctx)?;
            if value.is_nullish() {
                return Ok(Value::Null);
            }
            let number = value.as_f64().ok_or_else(|| type_error(op, &value))?;
            match op {
                "$ceil" => Ok(Value::Double(number.ceil())),
                "$floor" => Ok(Value::Double(number.floor())),
                "$trunc" => Ok(Value::Double(number.trunc())),
                _ => {
                    if number < 0.0 {
                        return Err(QueryError::bad_value("$sqrt requires a non-negative number"));
                    }
                    Ok(Value::Double(number.sqrt()))
                }
            }
        }
        "$round" => {
            let (number_expr, place) = match arg {
                Value::Array(items) if items.len() == 2 => (
                    &items[0],
                    eval(&items[1], ctx)?.as_i64().unwrap_or(0),
                ),
                other => (other, 0),
            };
            let value = eval(number_expr, ctx)?;
            if value.is_nullish() {
                return Ok(Value::Null);
            }
            let number = value.as_f64().ok_or_else(|| type_error(op, &value))?;
            let factor = 10f64.powi(place.clamp(-20, 20) as i32);
            Ok(Value::Double((number * factor).round() / factor))
        }
        "$pow" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$pow requires two arguments"));
            }
            let base = eval(&args[0], ctx)?;
            let exponent = eval(&args[1], ctx)?;
            if base.is_nullish() || exponent.is_nullish() {
                return Ok(Value::Null);
            }
            Ok(Value::Double(
                base.as_f64().ok_or_else(|| type_error(op, &base))?
                    .powf(exponent.as_f64().ok_or_else(|| type_error(op, &exponent))?),
            ))
        }
        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$cmp" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value(format!("{op} requires two arguments")));
            }
            let a = eval(&args[0], ctx)?;
            let b = eval(&args[1], ctx)?;
            let ord = compare_values(&a, &b);
            match op {
                "$eq" => Ok(Value::Boolean(ord == Ordering::Equal)),
                "$ne" => Ok(Value::Boolean(ord != Ordering::Equal)),
                "$gt" => Ok(Value::Boolean(ord == Ordering::Greater)),
                "$gte" => Ok(Value::Boolean(ord != Ordering::Less)),
                "$lt" => Ok(Value::Boolean(ord == Ordering::Less)),
                "$lte" => Ok(Value::Boolean(ord != Ordering::Greater)),
                _ => Ok(Value::Int32(match ord {
                    Ordering::Less => -1,
                    Ordering::Equal => 0,
                    Ordering::Greater => 1,
                })),
            }
        }
        "$and" => {
            let args = require_array(arg, op)?;
            for item in args {
                if !is_truthy(&eval(item, ctx)?) {
                    return Ok(Value::Boolean(false));
                }
            }
            Ok(Value::Boolean(true))
        }
        "$or" => {
            let args = require_array(arg, op)?;
            for item in args {
                if is_truthy(&eval(item, ctx)?) {
                    return Ok(Value::Boolean(true));
                }
            }
            Ok(Value::Boolean(false))
        }
        "$not" => {
            let args = require_array(arg, op)?;
            if args.len() != 1 {
                return Err(QueryError::bad_value("$not requires one argument"));
            }
            Ok(Value::Boolean(!is_truthy(&eval(&args[0], ctx)?)))
        }
        "$cond" => eval_cond(arg, ctx),
        "$ifNull" => {
            let args = require_array(arg, op)?;
            for item in args {
                let value = eval(item, ctx)?;
                if !value.is_nullish() {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        "$switch" => eval_switch(arg, ctx),
        "$let" => eval_let(arg, ctx),
        "$concat" => {
            let args = require_array(arg, op)?;
            let mut out = String::new();
            for item in args {
                let value = eval(item, ctx)?;
                if value.is_nullish() {
                    return Ok(Value::Null);
                }
                out.push_str(value.as_str().ok_or_else(|| type_error(op, &value))?);
            }
            Ok(Value::String(out))
        }
        "$toUpper" => match eval(arg, ctx)? {
            Value::String(s) => Ok(Value::String(s.to_uppercase())),
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$toLower" => match eval(arg, ctx)? {
            Value::String(s) => Ok(Value::String(s.to_lowercase())),
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$substr" | "$substrBytes" => {
            let args = require_array(arg, op)?;
            if args.len() != 3 {
                return Err(QueryError::bad_value(format!("{op} requires three arguments")));
            }
            let text = eval(&args[0], ctx)?;
            let start = eval(&args[1], ctx)?;
            let count = eval(&args[2], ctx)?;
            let text = text.as_str().ok_or_else(|| type_error(op, &text))?;
            let start = start.as_i64().unwrap_or(0).max(0) as usize;
            let count = count.as_i64().unwrap_or(0);
            let chars: Vec<char> = text.chars().collect();
            if start >= chars.len() || count <= 0 {
                return Ok(Value::String(String::new()));
            }
            let end = (start + count as usize).min(chars.len());
            Ok(Value::String(chars[start..end].iter().collect()))
        }
        "$strLenCP" | "$strLenBytes" => {
            let value = eval(arg, ctx)?;
            let text = value.as_str().ok_or_else(|| type_error(op, &value))?;
            Ok(Value::Int32(if op == "$strLenCP" {
                text.chars().count() as i32
            } else {
                text.len() as i32
            }))
        }
        "$split" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$split requires two arguments"));
            }
            let text = eval(&args[0], ctx)?;
            let sep = eval(&args[1], ctx)?;
            let text = text.as_str().ok_or_else(|| type_error(op, &text))?;
            let sep = sep.as_str().ok_or_else(|| type_error(op, &sep))?;
            if sep.is_empty() {
                return Err(QueryError::bad_value("$split separator cannot be empty"));
            }
            Ok(Value::Array(
                text.split(sep)
                    .map(|s| Value::String(s.to_string()))
                    .collect(),
            ))
        }
        "$trim" | "$ltrim" | "$rtrim" => {
            let (input, chars) = match arg {
                Value::Document(doc) => {
                    let input = doc
                        .get("input")
                        .ok_or_else(|| QueryError::bad_value("$trim requires input"))?;
                    let chars = doc.get("chars");
                    (input, chars)
                }
                other => (other, None),
            };
            let text = eval(input, ctx)?;
            let text = text.as_str().ok_or_else(|| type_error(op, &text))?;
            let trimmed = match op {
                "$ltrim" => text.trim_start_matches(|c: char| {
                    chars
                        .and_then(|v| v.as_str())
                        .map_or_else(|| c.is_whitespace(), |set| set.contains(c))
                }),
                "$rtrim" => text.trim_end_matches(|c: char| {
                    chars
                        .and_then(|v| v.as_str())
                        .map_or_else(|| c.is_whitespace(), |set| set.contains(c))
                }),
                _ => text.trim_matches(|c: char| {
                    chars
                        .and_then(|v| v.as_str())
                        .map_or_else(|| c.is_whitespace(), |set| set.contains(c))
                }),
            };
            Ok(Value::String(trimmed.to_string()))
        }
        "$size" => {
            let value = eval(arg, ctx)?;
            match value {
                Value::Array(items) => Ok(Value::Int32(items.len() as i32)),
                other => Err(QueryError::new(
                    17124,
                    "TypeMismatch",
                    format!("The argument to $size must be an array, but was of type {}", other.type_name()),
                )),
            }
        }
        "$arrayElemAt" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$arrayElemAt requires two arguments"));
            }
            let array = eval(&args[0], ctx)?;
            let index = eval(&args[1], ctx)?;
            let items = match array {
                Value::Array(items) => items,
                other => return Err(type_error(op, &other)),
            };
            let index = index
                .as_i64()
                .ok_or_else(|| type_error("$arrayElemAt index", &index))?;
            let len = items.len() as i64;
            let resolved = if index < 0 { len + index } else { index };
            if resolved < 0 || resolved >= len {
                Ok(Value::Undefined)
            } else {
                Ok(items[resolved as usize].clone())
            }
        }
        "$first" | "$last" => {
            let value = eval(arg, ctx)?;
            match value {
                Value::Array(items) if !items.is_empty() => Ok(if op == "$first" {
                    items.first().unwrap().clone()
                } else {
                    items.last().unwrap().clone()
                }),
                Value::Array(_) => Ok(Value::Null),
                Value::Null | Value::Undefined => Ok(Value::Null),
                other => Err(type_error(op, &other)),
            }
        }
        "$concatArrays" => {
            let args = require_array(arg, op)?;
            let mut out = Vec::new();
            for item in args {
                match eval(item, ctx)? {
                    Value::Array(items) => out.extend(items),
                    Value::Null | Value::Undefined => return Ok(Value::Null),
                    other => return Err(type_error(op, &other)),
                }
            }
            Ok(Value::Array(out))
        }
        "$slice" => {
            let args = require_array(arg, op)?;
            let array = eval(args.get(0).ok_or_else(|| QueryError::bad_value("$slice needs an array"))?, ctx)?;
            let items = match array {
                Value::Array(items) => items,
                other => return Err(type_error(op, &other)),
            };
            let len = items.len() as i64;
            let (start, count) = if args.len() == 2 {
                let n = eval(&args[1], ctx)?.as_i64().ok_or_else(|| {
                    QueryError::bad_value("$slice requires a numeric count")
                })?;
                if n >= 0 {
                    (0, n.min(len))
                } else {
                    ((len + n).max(0), (-n).min(len))
                }
            } else if args.len() == 3 {
                let start = eval(&args[1], ctx)?
                    .as_i64()
                    .ok_or_else(|| QueryError::bad_value("$slice requires a numeric position"))?;
                let count = eval(&args[2], ctx)?
                    .as_i64()
                    .ok_or_else(|| QueryError::bad_value("$slice requires a numeric count"))?;
                if count < 0 {
                    return Err(QueryError::bad_value("$slice count must be non-negative"));
                }
                let start = if start < 0 { (len + start).max(0) } else { start.min(len) };
                (start, count)
            } else {
                return Err(QueryError::bad_value("$slice requires two or three arguments"));
            };
            let start = start.max(0).min(len) as usize;
            let end = (start + count.max(0) as usize).min(items.len());
            Ok(Value::Array(items[start..end].to_vec()))
        }
        "$in" => {
            let args = require_array(arg, op)?;
            if args.len() != 2 {
                return Err(QueryError::bad_value("$in requires two arguments"));
            }
            let needle = eval(&args[0], ctx)?;
            let haystack = eval(&args[1], ctx)?;
            let items = haystack.as_array().ok_or_else(|| type_error(op, &haystack))?;
            Ok(Value::Boolean(
                items
                    .iter()
                    .any(|item| compare_values(item, &needle) == Ordering::Equal),
            ))
        }
        "$filter" => {
            let spec = require_doc(arg, op)?;
            let input = eval(
                spec.get("input")
                    .ok_or_else(|| QueryError::bad_value("$filter requires input"))?,
                ctx,
            )?;
            let items = match input {
                Value::Array(items) => items,
                Value::Null | Value::Undefined => return Ok(Value::Null),
                other => return Err(type_error(op, &other)),
            };
            let var = spec.get("as").and_then(|v| v.as_str()).unwrap_or("this");
            let cond = spec
                .get("cond")
                .ok_or_else(|| QueryError::bad_value("$filter requires cond"))?;
            let mut out = Vec::new();
            for item in items {
                let child = ctx.with_var(var, item.clone());
                if is_truthy(&eval(cond, &child)?) {
                    out.push(item);
                }
            }
            Ok(Value::Array(out))
        }
        "$map" => {
            let spec = require_doc(arg, op)?;
            let input = eval(
                spec.get("input")
                    .ok_or_else(|| QueryError::bad_value("$map requires input"))?,
                ctx,
            )?;
            let items = match input {
                Value::Array(items) => items,
                Value::Null | Value::Undefined => return Ok(Value::Null),
                other => return Err(type_error(op, &other)),
            };
            let var = spec.get("as").and_then(|v| v.as_str()).unwrap_or("this");
            let body = spec
                .get("in")
                .ok_or_else(|| QueryError::bad_value("$map requires in"))?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let child = ctx.with_var(var, item);
                out.push(eval(body, &child)?);
            }
            Ok(Value::Array(out))
        }
        "$reduce" => {
            let spec = require_doc(arg, op)?;
            let input = eval(
                spec.get("input")
                    .ok_or_else(|| QueryError::bad_value("$reduce requires input"))?,
                ctx,
            )?;
            let items = match input {
                Value::Array(items) => items,
                Value::Null | Value::Undefined => return Ok(Value::Null),
                other => return Err(type_error(op, &other)),
            };
            let mut accumulator = eval(
                spec.get("initialValue")
                    .ok_or_else(|| QueryError::bad_value("$reduce requires initialValue"))?,
                ctx,
            )?;
            let body = spec
                .get("in")
                .ok_or_else(|| QueryError::bad_value("$reduce requires in"))?;
            for item in items {
                let child = ctx
                    .with_var("value", accumulator)
                    .with_var("this", item);
                accumulator = eval(body, &child)?;
            }
            Ok(accumulator)
        }
        "$range" => {
            let args = require_array(arg, op)?;
            if args.len() < 2 || args.len() > 3 {
                return Err(QueryError::bad_value("$range requires two or three arguments"));
            }
            let start = eval(&args[0], ctx)?.as_i64().unwrap_or(0);
            let end = eval(&args[1], ctx)?.as_i64().unwrap_or(0);
            let step = if args.len() == 3 {
                eval(&args[2], ctx)?.as_i64().unwrap_or(1)
            } else {
                1
            };
            if step == 0 {
                return Err(QueryError::bad_value("$range step cannot be zero"));
            }
            if ((end - start) as f64 / step as f64).abs() > 1_000_000.0 {
                return Err(QueryError::bad_value("$range would produce too many elements"));
            }
            let mut out = Vec::new();
            let mut current = start;
            while (step > 0 && current < end) || (step < 0 && current > end) {
                out.push(Value::Int64(current));
                current += step;
            }
            Ok(Value::Array(out))
        }
        "$reverseArray" => match eval(arg, ctx)? {
            Value::Array(mut items) => {
                items.reverse();
                Ok(Value::Array(items))
            }
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$isArray" => Ok(Value::Boolean(matches!(eval(arg, ctx)?, Value::Array(_)))),
        "$setUnion" | "$setIntersection" | "$setDifference" | "$setEquals"
        | "$anyElementTrue" | "$allElementsTrue" => set_operator(op, arg, ctx),
        "$mergeObjects" => {
            let values = match arg {
                Value::Array(items) => {
                    let mut evaluated = Vec::with_capacity(items.len());
                    for item in items {
                        evaluated.push(eval(item, ctx)?);
                    }
                    evaluated
                }
                single => vec![eval(single, ctx)?],
            };
            merge_objects_into(Document::new(), &values).map(Value::Document)
        }
        "$objectToArray" => match eval(arg, ctx)? {
            Value::Document(doc) => Ok(Value::Array(
                doc.iter()
                    .map(|(k, v)| {
                        Value::Document(bson::doc! { "k" => k, "v" => v.clone() })
                    })
                    .collect(),
            )),
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$arrayToObject" => {
            let value = eval(arg, ctx)?;
            match value {
                Value::Array(items) => {
                    let mut doc = Document::new();
                    for item in items {
                        match item {
                            Value::Document(d) => {
                                let key = d
                                    .get("k")
                                    .and_then(|v| v.as_str())
                                    .ok_or_else(|| QueryError::bad_value("$arrayToObject needs k"))?;
                                let value = d.get("v").cloned().unwrap_or(Value::Null);
                                doc.insert(key, value);
                            }
                            Value::Array(pair) if pair.len() == 2 => {
                                let key = pair[0].as_str().ok_or_else(|| {
                                    QueryError::bad_value("$arrayToObject key must be a string")
                                })?;
                                doc.insert(key, pair[1].clone());
                            }
                            _ => {
                                return Err(QueryError::bad_value(
                                    "$arrayToObject requires {k,v} documents or pairs",
                                ))
                            }
                        }
                    }
                    Ok(Value::Document(doc))
                }
                Value::Null | Value::Undefined => Ok(Value::Null),
                other => Err(type_error(op, &other)),
            }
        }
        "$type" => Ok(Value::String(eval(arg, ctx)?.type_name().to_string())),
        "$isNumber" => Ok(Value::Boolean(eval(arg, ctx)?.is_numeric())),
        "$toString" => to_string_value(&eval(arg, ctx)?),
        "$toInt" => convert_number(&eval(arg, ctx)?, NumberTarget::Int),
        "$toLong" => convert_number(&eval(arg, ctx)?, NumberTarget::Long),
        "$toDouble" => convert_number(&eval(arg, ctx)?, NumberTarget::Double),
        "$toBool" => {
            let value = eval(arg, ctx)?;
            match value {
                Value::Null | Value::Undefined => Ok(Value::Null),
                Value::Boolean(_) => Ok(value),
                other => Ok(Value::Boolean(is_truthy(&other))),
            }
        }
        "$toObjectId" => match eval(arg, ctx)? {
            Value::String(s) => ObjectId::parse_hex(&s)
                .map(Value::ObjectId)
                .ok_or_else(|| QueryError::bad_value("invalid ObjectId string")),
            Value::ObjectId(oid) => Ok(Value::ObjectId(oid)),
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$toDate" => match eval(arg, ctx)? {
            Value::DateTime(ms) => Ok(Value::DateTime(ms)),
            Value::ObjectId(oid) => Ok(Value::DateTime(oid.timestamp() as i64 * 1000)),
            Value::Double(v) => Ok(Value::DateTime(v as i64)),
            Value::Int32(v) => Ok(Value::DateTime(v as i64)),
            Value::Int64(v) => Ok(Value::DateTime(v)),
            Value::Null | Value::Undefined => Ok(Value::Null),
            other => Err(type_error(op, &other)),
        },
        "$year" | "$month" | "$dayOfMonth" | "$hour" | "$minute" | "$second"
        | "$millisecond" | "$dayOfWeek" | "$dayOfYear" | "$week" | "$isoWeekYear" => {
            date_part(op, arg, ctx)
        }
        "$dateToString" => date_to_string(arg, ctx),
        other => Err(QueryError::new(
            168,
            "InvalidPipelineOperator",
            format!("Unrecognized expression '{other}'"),
        )),
    }
}

fn eval_cond(arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let (condition, then_branch, else_branch) = match arg {
        Value::Array(items) if items.len() == 3 => (&items[0], &items[1], &items[2]),
        Value::Document(doc) => (
            doc.get("if")
                .ok_or_else(|| QueryError::bad_value("$cond requires 'if'"))?,
            doc.get("then")
                .ok_or_else(|| QueryError::bad_value("$cond requires 'then'"))?,
            doc.get("else")
                .ok_or_else(|| QueryError::bad_value("$cond requires 'else'"))?,
        ),
        _ => return Err(QueryError::bad_value("$cond requires three arguments")),
    };
    if is_truthy(&eval(condition, ctx)?) {
        eval(then_branch, ctx)
    } else {
        eval(else_branch, ctx)
    }
}

fn eval_switch(arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let doc = require_doc(arg, "$switch")?;
    let branches = doc
        .get("branches")
        .and_then(|v| v.as_array())
        .ok_or_else(|| QueryError::bad_value("$switch requires branches"))?;
    for branch in branches {
        let branch = branch
            .as_document()
            .ok_or_else(|| QueryError::bad_value("$switch branch must be an object"))?;
        let case = branch
            .get("case")
            .ok_or_else(|| QueryError::bad_value("$switch branch requires case"))?;
        if is_truthy(&eval(case, ctx)?) {
            let then = branch
                .get("then")
                .ok_or_else(|| QueryError::bad_value("$switch branch requires then"))?;
            return eval(then, ctx);
        }
    }
    match doc.get("default") {
        Some(default) => eval(default, ctx),
        None => Err(QueryError::new(
            40066,
            "Location40066",
            "$switch could not find a matching branch and has no default",
        )),
    }
}

fn eval_let(arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let doc = require_doc(arg, "$let")?;
    let vars = doc
        .get("vars")
        .and_then(|v| v.as_document())
        .ok_or_else(|| QueryError::bad_value("$let requires vars"))?;
    let mut child = ctx.clone();
    for (name, expr) in vars.iter() {
        let value = eval(expr, ctx)?;
        child.vars.insert(name.to_string(), value);
    }
    eval(
        doc.get("in")
            .ok_or_else(|| QueryError::bad_value("$let requires in"))?,
        &child,
    )
}

fn add_values(values: &[Value]) -> Result<Value> {
    if values.iter().any(|v| v.is_nullish()) {
        return Ok(Value::Null);
    }
    if values.is_empty() {
        return Ok(Value::Int32(0));
    }
    if values.iter().any(|v| matches!(v, Value::Double(_) | Value::Decimal128(_))) {
        let mut sum = 0.0;
        for value in values {
            sum += value.as_f64().ok_or_else(|| type_error("$add", value))?;
        }
        return Ok(Value::Double(sum));
    }
    let mut sum = 0i128;
    let mut fits_i32 = true;
    for value in values {
        let number = value.as_i64().ok_or_else(|| type_error("$add", value))?;
        if !matches!(value, Value::Int32(_)) {
            fits_i32 = false;
        }
        sum += number as i128;
    }
    if sum > i64::MAX as i128 || sum < i64::MIN as i128 {
        return Err(QueryError::bad_value("$add overflowed 64-bit integer range"));
    }
    if fits_i32 && i32::try_from(sum).is_ok() {
        Ok(Value::Int32(sum as i32))
    } else {
        Ok(Value::Int64(sum as i64))
    }
}

fn subtract_values(a: &Value, b: &Value) -> Result<Value> {
    match (a, b) {
        (Value::DateTime(x), Value::DateTime(y)) => Ok(Value::Int64(x - y)),
        (Value::DateTime(x), other) => {
            if let Some(ms) = other.as_f64() {
                return Ok(Value::DateTime(x - ms as i64));
            }
            Err(type_error("$subtract", b))
        }
        _ => {
            if a.is_nullish() || b.is_nullish() {
                return Ok(Value::Null);
            }
            if a.as_f64().is_none() {
                return Err(type_error("$subtract", a));
            }
            if b.as_f64().is_none() {
                return Err(type_error("$subtract", b));
            }
            if let (Some(x), Some(y)) = (as_integer(a), as_integer(b)) {
                let result = x
                    .checked_sub(y)
                    .ok_or_else(|| QueryError::bad_value("$subtract overflow"))?;
                return Ok(int_value(result, matches!(a, Value::Int32(_)) && matches!(b, Value::Int32(_))));
            }
            Ok(Value::Double(a.as_f64().unwrap() - b.as_f64().unwrap()))
        }
    }
}

fn multiply_values(values: &[Value]) -> Result<Value> {
    if values.iter().any(|v| v.is_nullish()) {
        return Ok(Value::Null);
    }
    if values.is_empty() {
        return Ok(Value::Int32(1));
    }
    if values.iter().any(|v| matches!(v, Value::Double(_) | Value::Decimal128(_))) {
        let mut product = 1.0;
        for value in values {
            product *= value.as_f64().ok_or_else(|| type_error("$multiply", value))?;
        }
        return Ok(Value::Double(product));
    }
    let mut product = 1i128;
    let mut fits_i32 = true;
    for value in values {
        let number = value.as_i64().ok_or_else(|| type_error("$multiply", value))?;
        if !matches!(value, Value::Int32(_)) {
            fits_i32 = false;
        }
        product = product
            .checked_mul(number as i128)
            .ok_or_else(|| QueryError::bad_value("$multiply overflow"))?;
    }
    if product > i64::MAX as i128 || product < i64::MIN as i128 {
        return Err(QueryError::bad_value("$multiply overflowed 64-bit integer range"));
    }
    if fits_i32 && i32::try_from(product).is_ok() {
        Ok(Value::Int32(product as i32))
    } else {
        Ok(Value::Int64(product as i64))
    }
}

fn as_integer(value: &Value) -> Option<i64> {
    match value {
        Value::Int32(v) => Some(*v as i64),
        Value::Int64(v) => Some(*v),
        _ => None,
    }
}

fn int_value(value: i64, prefer_i32: bool) -> Value {
    if prefer_i32 && i32::try_from(value).is_ok() {
        Value::Int32(value as i32)
    } else {
        Value::Int64(value)
    }
}

fn set_operator(op: &str, arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let args = require_array(arg, op)?;
    let mut sets: Vec<Vec<Value>> = Vec::new();
    for item in args {
        match eval(item, ctx)? {
            Value::Array(items) => sets.push(items),
            Value::Null | Value::Undefined => {
                if op == "$anyElementTrue" || op == "$allElementsTrue" {
                    sets.push(Vec::new());
                } else {
                    return Err(type_error(op, &Value::Null));
                }
            }
            other => return Err(type_error(op, &other)),
        }
    }
    let same = |a: &Value, b: &Value| compare_values(a, b) == Ordering::Equal;
    let contains = |set: &[Value], value: &Value| set.iter().any(|item| same(item, value));
    match op {
        "$setUnion" => {
            let mut out = Vec::new();
            for set in sets {
                for value in set {
                    if !contains(&out, &value) {
                        out.push(value);
                    }
                }
            }
            Ok(Value::Array(out))
        }
        "$setIntersection" => {
            let mut out = Vec::new();
            if let Some(first) = sets.first() {
                for value in first {
                    if sets.iter().all(|set| contains(set, value)) && !contains(&out, value) {
                        out.push(value.clone());
                    }
                }
            }
            Ok(Value::Array(out))
        }
        "$setDifference" => {
            let first = sets.first().cloned().unwrap_or_default();
            let rest = sets.get(1).cloned().unwrap_or_default();
            Ok(Value::Array(
                first
                    .into_iter()
                    .filter(|value| !contains(&rest, value))
                    .collect(),
            ))
        }
        "$setEquals" => {
            let first = sets.first().cloned().unwrap_or_default();
            let all_present = sets.iter().all(|set| {
                first.iter().all(|v| contains(set, v)) && set.iter().all(|v| contains(&first, v))
            });
            Ok(Value::Boolean(all_present))
        }
        "$anyElementTrue" => Ok(Value::Boolean(
            sets.first()
                .map(|set| set.iter().any(is_truthy))
                .unwrap_or(false),
        )),
        "$allElementsTrue" => Ok(Value::Boolean(
            sets.first()
                .map(|set| set.iter().all(is_truthy))
                .unwrap_or(true),
        )),
        _ => unreachable!(),
    }
}

/// Resolve a dotted field path to its value, preserving array mapping
/// semantics. Returns `None` when the path is missing.
pub fn resolve_field(root: &Document, path: &str) -> Option<Value> {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    let first = root.get(parts[0])?;
    resolve_value_path(first, &parts[1..])
}

fn merge_objects_into(mut target: Document, values: &[Value]) -> Result<Document> {
    for value in values {
        match value {
            Value::Null | Value::Undefined => {}
            Value::Document(doc) => {
                for (key, value) in doc.iter() {
                    target.insert(key, value.clone());
                }
            }
            Value::Array(items) => {
                for item in items {
                    if let Value::Document(doc) = item {
                        for (key, value) in doc.iter() {
                            target.insert(key, value.clone());
                        }
                    } else if !item.is_nullish() {
                        return Err(type_error("$mergeObjects", item));
                    }
                }
            }
            other => return Err(type_error("$mergeObjects", other)),
        }
    }
    Ok(target)
}

enum NumberTarget {
    Int,
    Long,
    Double,
}

fn convert_number(value: &Value, target: NumberTarget) -> Result<Value> {
    if value.is_nullish() {
        return Ok(Value::Null);
    }
    let number = match value {
        Value::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        other => other.as_f64(),
    }
    .ok_or_else(|| QueryError::bad_value("cannot convert value to a number"))?;
    Ok(match target {
        NumberTarget::Int => Value::Int32(number as i32),
        NumberTarget::Long => Value::Int64(number as i64),
        NumberTarget::Double => Value::Double(number),
    })
}

fn to_string_value(value: &Value) -> Result<Value> {
    Ok(match value {
        Value::Null | Value::Undefined => Value::Null,
        Value::String(s) => Value::String(s.clone()),
        Value::Int32(v) => Value::String(v.to_string()),
        Value::Int64(v) => Value::String(v.to_string()),
        Value::Double(v) => Value::String(format_double(*v)),
        Value::Decimal128(d) => Value::String(d.to_string()),
        Value::Boolean(b) => Value::String(if *b { "true".into() } else { "false".into() }),
        Value::ObjectId(oid) => Value::String(oid.to_hex()),
        Value::DateTime(ms) => Value::String(format_datetime(*ms)),
        other => {
            return Err(type_error("$toString", other));
        }
    })
}

fn format_double(value: f64) -> String {
    if value.fract() == 0.0 && value.is_finite() && value.abs() < 1e15 {
        format!("{value:.1}")
    } else {
        format!("{value}")
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// --- date helpers -----------------------------------------------------------

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

fn date_parts(ms: i64) -> (i64, u32, u32, u32, u32, u32, u32, u32) {
    let days = ms.div_euclid(86_400_000);
    let ms_of_day = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let hour = (ms_of_day / 3_600_000) as u32;
    let minute = (ms_of_day / 60_000 % 60) as u32;
    let second = (ms_of_day / 1_000 % 60) as u32;
    let millis = (ms_of_day % 1_000) as u32;
    let day_of_week = ((days + 4).rem_euclid(7) + 1) as u32;
    (
        year,
        month,
        day,
        hour,
        minute,
        second,
        millis,
        day_of_week,
    )
}

fn format_datetime(ms: i64) -> String {
    let (year, month, day, hour, minute, second, millis, _) = date_parts(ms);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn date_part(op: &str, arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let (expr, _timezone) = match arg {
        Value::Document(doc) => (
            doc.get("date")
                .ok_or_else(|| QueryError::bad_value(format!("{op} requires a date")))?,
            doc.get("timezone"),
        ),
        other => (other, None),
    };
    let value = eval(expr, ctx)?;
    let ms = match value {
        Value::DateTime(ms) => ms,
        Value::Timestamp(ts) => ts.time as i64 * 1000,
        Value::Null | Value::Undefined => return Ok(Value::Null),
        other => return Err(type_error(op, &other)),
    };
    let (year, month, day, hour, minute, second, millis, day_of_week) = date_parts(ms);
    Ok(match op {
        "$year" => Value::Int32(year as i32),
        "$month" => Value::Int32(month as i32),
        "$dayOfMonth" => Value::Int32(day as i32),
        "$hour" => Value::Int32(hour as i32),
        "$minute" => Value::Int32(minute as i32),
        "$second" => Value::Int32(second as i32),
        "$millisecond" => Value::Int32(millis as i32),
        "$dayOfWeek" => Value::Int32(day_of_week as i32),
        "$dayOfYear" => {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            let cumulative: [u32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
            let mut doy = cumulative[(month - 1) as usize] + day;
            if leap && month > 2 {
                doy += 1;
            }
            Value::Int32(doy as i32)
        }
        "$week" => {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            let cumulative: [u32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
            let mut doy = cumulative[(month - 1) as usize] + day;
            if leap && month > 2 {
                doy += 1;
            }
            Value::Int32(((doy - 1) / 7 + 1) as i32)
        }
        "$isoWeekYear" => Value::Int32(year as i32),
        _ => Value::Null,
    })
}

fn date_to_string(arg: &Value, ctx: &EvalCtx) -> Result<Value> {
    let doc = require_doc(arg, "$dateToString")?;
    let date = doc
        .get("date")
        .ok_or_else(|| QueryError::bad_value("$dateToString requires a date"))?;
    let value = eval(date, ctx)?;
    match value {
        Value::DateTime(ms) => Ok(Value::String(format_datetime(ms))),
        Value::Null | Value::Undefined => Ok(Value::Null),
        other => Err(type_error("$dateToString", &other)),
    }
}
