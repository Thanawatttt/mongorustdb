//! Translation of BSON regular expressions into compiled Rust regexes.

use crate::error::{QueryError, Result};
use regex::Regex;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

const CACHE_LIMIT: usize = 512;

fn cache() -> &'static Mutex<HashMap<String, Regex>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Regex>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Compile a MongoDB regex pattern with MongoDB options (`i`, `m`, `s`, `x`,
/// `l`, `u`). Unsupported PCRE-only constructs return an [`QueryError`].
pub fn compile(pattern: &str, options: &str) -> Result<Regex> {
    let mut flags = String::new();
    for c in options.chars() {
        match c {
            'i' | 'm' | 's' | 'x' => {
                if !flags.contains(c) {
                    flags.push(c);
                }
            }
            // Locale and unicode options have no separate Rust-regex meaning;
            // Rust regexes are always Unicode-aware.
            'l' | 'u' => {}
            other => {
                return Err(QueryError::bad_value(format!(
                    "invalid flag in regex options: {other}"
                )))
            }
        }
    }
    let key = format!("/{}/{}", pattern, flags);
    {
        let guard = cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(re) = guard.get(&key) {
            return Ok(re.clone());
        }
    }
    let translated = if flags.is_empty() {
        pattern.to_string()
    } else {
        format!("(?{flags}){pattern}")
    };
    let compiled = Regex::new(&translated).map_err(|e| {
        QueryError::invalid_regex(format!("invalid regular expression '{pattern}': {e}"))
    })?;
    let mut guard = cache().lock().unwrap_or_else(|e| e.into_inner());
    if guard.len() >= CACHE_LIMIT {
        guard.clear();
    }
    guard.insert(key, compiled.clone());
    Ok(compiled)
}

/// Match a string or any string element of an array.
pub fn matches_value(value: &bson::Value, re: &Regex) -> bool {
    match value {
        bson::Value::String(s) | bson::Value::Symbol(s) => re.is_match(s),
        bson::Value::Array(items) => items.iter().any(|item| matches_value(item, re)),
        _ => false,
    }
}
