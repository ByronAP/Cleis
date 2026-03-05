//! Simple field path extractor for secondary index maintenance.
//!
//! Parses `$.field.subfield` style paths and drills into [`Value::Map`] values.
//! This mirrors `FieldPath::extract()` in the CQL crate but lives here to avoid
//! a circular dependency between `cleis-engine` and `cleis-cql`.

use cleis_core::Value;

/// Extract a nested field value from a `Value::Map` using a `$.field.sub` path.
///
/// Returns `None` if the path is invalid, the value is not a map, or any
/// intermediate segment is missing.
///
/// # Examples
///
/// ```ignore
/// let val = Value::Map(indexmap!{ "age" => Value::Int(30) });
/// assert_eq!(extract_field(&val, "$.age"), Some(&Value::Int(30)));
/// ```
pub fn extract_field<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    // Strip leading "$." prefix
    let path = path.strip_prefix("$.").or_else(|| path.strip_prefix('$'))?;
    if path.is_empty() {
        return Some(value);
    }

    let mut current = value;
    for segment in path.split('.') {
        if segment.is_empty() {
            continue;
        }
        match current {
            Value::Map(map) => {
                current = map.get(segment.as_bytes())?;
            }
            _ => return None,
        }
    }
    Some(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use indexmap::IndexMap;

    fn make_map(pairs: Vec<(&str, Value)>) -> Value {
        let mut map = IndexMap::new();
        for (k, v) in pairs {
            map.insert(Bytes::from(k.to_string()), v);
        }
        Value::Map(map)
    }

    #[test]
    fn test_extract_top_level() {
        let val = make_map(vec![("age", Value::Int(30))]);
        assert_eq!(extract_field(&val, "$.age"), Some(&Value::Int(30)));
    }

    #[test]
    fn test_extract_nested() {
        let inner = make_map(vec![("name", Value::Bytes(Bytes::from("Alice")))]);
        let outer = make_map(vec![("user", inner)]);
        assert_eq!(
            extract_field(&outer, "$.user.name"),
            Some(&Value::Bytes(Bytes::from("Alice")))
        );
    }

    #[test]
    fn test_extract_missing_field() {
        let val = make_map(vec![("age", Value::Int(30))]);
        assert_eq!(extract_field(&val, "$.missing"), None);
    }

    #[test]
    fn test_extract_non_map() {
        let val = Value::Int(42);
        assert_eq!(extract_field(&val, "$.field"), None);
    }

    #[test]
    fn test_extract_root() {
        let val = make_map(vec![("x", Value::Int(1))]);
        assert_eq!(extract_field(&val, "$"), Some(&val));
    }

    #[test]
    fn test_extract_invalid_path() {
        let val = make_map(vec![("x", Value::Int(1))]);
        assert_eq!(extract_field(&val, "no_dollar"), None);
    }
}
