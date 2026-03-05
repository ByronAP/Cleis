//! Abstract syntax tree (AST) types for the CQL query language.
//!
//! Defines the statement types (`GET`, `SET`, `DELETE`, `SELECT`,
//! `CREATE INDEX`, `DROP INDEX`), expressions, field paths, and
//! literal values produced by the parser.

use bytes::Bytes;
use cleis_core::Value;
use std::fmt;

/// A field path like `$.user.name` or `$.tags[0]`.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldPath {
    pub segments: Vec<PathSegment>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PathSegment {
    /// Named field: `.name`
    Field(String),
    /// Array index: `[0]`
    Index(usize),
}

impl FieldPath {
    /// Create from a list of field names (no array indexes).
    pub fn from_fields(fields: Vec<String>) -> Self {
        FieldPath {
            segments: fields.into_iter().map(PathSegment::Field).collect(),
        }
    }

    /// Try to extract the field value from a cleis_core::Value.
    pub fn extract<'a>(&self, value: &'a Value) -> Option<&'a Value> {
        let mut current = value;
        for seg in &self.segments {
            match seg {
                PathSegment::Field(name) => {
                    if let Value::Map(map) = current {
                        current = map.get(name.as_bytes())?;
                    } else {
                        return None;
                    }
                }
                PathSegment::Index(idx) => {
                    if let Value::List(list) = current {
                        current = list.get(*idx)?;
                    } else {
                        return None;
                    }
                }
            }
        }
        Some(current)
    }
}

impl fmt::Display for FieldPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "$")?;
        for seg in &self.segments {
            match seg {
                PathSegment::Field(name) => write!(f, ".{name}")?,
                PathSegment::Index(idx) => write!(f, "[{idx}]")?,
            }
        }
        Ok(())
    }
}

/// Top-level CQL statement.
#[derive(Debug, Clone)]
pub enum Statement {
    Get(GetStmt),
    Set(SetStmt),
    Delete(DeleteStmt),
    Select(SelectStmt),
    CreateIndex(CreateIndexStmt),
    DropIndex(DropIndexStmt),
}

/// `GET 'key'`
#[derive(Debug, Clone)]
pub struct GetStmt {
    pub key: String,
}

/// `SET 'key' <value> [TTL <seconds>] [IF NOT EXISTS]`
#[derive(Debug, Clone)]
pub struct SetStmt {
    pub key: String,
    pub value: LiteralValue,
    pub ttl: Option<u64>,
    pub if_not_exists: bool,
}

/// `DELETE 'key'` or `DELETE FROM collection WHERE predicate`
#[derive(Debug, Clone)]
pub enum DeleteStmt {
    ByKey { key: String },
    ByQuery { collection: String, predicate: Expr },
}

/// `SELECT fields FROM collection [WHERE pred] [ORDER BY field ASC|DESC] [LIMIT n] [AS OF TIMESTAMP ts]`
#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub fields: FieldList,
    pub collection: String,
    pub predicate: Option<Expr>,
    pub order_by: Option<OrderBy>,
    pub limit: Option<usize>,
    /// Time-travel: read data as of this HLC timestamp.
    pub as_of: Option<u64>,
}

/// Field list in SELECT: either `*` (all) or specific field paths.
#[derive(Debug, Clone)]
pub enum FieldList {
    All,
    Fields(Vec<FieldPath>),
}

/// ORDER BY clause.
#[derive(Debug, Clone)]
pub struct OrderBy {
    pub field: FieldPath,
    pub ascending: bool,
}

/// `CREATE INDEX name ON collection USING type (field_path)`
#[derive(Debug, Clone)]
pub struct CreateIndexStmt {
    pub name: String,
    pub collection: String,
    pub index_type: CqlIndexType,
    pub field_path: FieldPath,
}

/// `DROP INDEX name ON collection`
#[derive(Debug, Clone)]
pub struct DropIndexStmt {
    pub name: String,
    pub collection: String,
}

/// Index type as specified in CQL.
#[derive(Debug, Clone, PartialEq)]
pub enum CqlIndexType {
    Hash,
    BTree,
    FullText,
}

/// Expression tree for WHERE predicates.
#[derive(Debug, Clone)]
pub enum Expr {
    /// field_path op value
    Comparison {
        field: FieldPath,
        op: CompOp,
        value: LiteralValue,
    },
    /// left AND right
    And(Box<Expr>, Box<Expr>),
    /// left OR right
    Or(Box<Expr>, Box<Expr>),
    /// NOT expr
    Not(Box<Expr>),
    /// field_path IN (value, value, ...)
    In {
        field: FieldPath,
        values: Vec<LiteralValue>,
    },
    /// field_path BETWEEN low AND high
    Between {
        field: FieldPath,
        low: LiteralValue,
        high: LiteralValue,
    },
    /// field_path MATCHES 'regex'
    Matches { field: FieldPath, pattern: String },
    /// field_path CONTAINS 'text' (case-insensitive full-text search)
    Contains { field: FieldPath, term: String },
}

/// Comparison operators.
#[derive(Debug, Clone, PartialEq)]
pub enum CompOp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// A literal value in CQL expressions.
#[derive(Debug, Clone, PartialEq)]
pub enum LiteralValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
}

impl LiteralValue {
    /// Convert to a cleis_core::Value.
    pub fn to_value(&self) -> Value {
        match self {
            LiteralValue::String(s) => Value::Bytes(Bytes::from(s.clone())),
            LiteralValue::Int(i) => Value::Int(*i),
            LiteralValue::Float(f) => Value::Float(ordered_float::OrderedFloat(*f)),
            LiteralValue::Bool(b) => Value::Bool(*b),
            LiteralValue::Null => Value::Null,
        }
    }
}

impl Expr {
    /// Evaluate this expression against a Value.
    pub fn evaluate(&self, value: &Value) -> bool {
        match self {
            Expr::Comparison {
                field,
                op,
                value: lit,
            } => {
                let Some(field_val) = field.extract(value) else {
                    return false;
                };
                let lit_val = lit.to_value();
                match op {
                    CompOp::Eq => field_val == &lit_val,
                    CompOp::Neq => field_val != &lit_val,
                    CompOp::Gt => {
                        cmp_values(field_val, &lit_val) == Some(std::cmp::Ordering::Greater)
                    }
                    CompOp::Gte => cmp_values(field_val, &lit_val)
                        .is_some_and(|o| o != std::cmp::Ordering::Less),
                    CompOp::Lt => cmp_values(field_val, &lit_val) == Some(std::cmp::Ordering::Less),
                    CompOp::Lte => cmp_values(field_val, &lit_val)
                        .is_some_and(|o| o != std::cmp::Ordering::Greater),
                }
            }
            Expr::And(left, right) => left.evaluate(value) && right.evaluate(value),
            Expr::Or(left, right) => left.evaluate(value) || right.evaluate(value),
            Expr::Not(inner) => !inner.evaluate(value),
            Expr::In { field, values } => {
                let Some(field_val) = field.extract(value) else {
                    return false;
                };
                values.iter().any(|v| field_val == &v.to_value())
            }
            Expr::Between { field, low, high } => {
                let Some(field_val) = field.extract(value) else {
                    return false;
                };
                let low_val = low.to_value();
                let high_val = high.to_value();
                cmp_values(field_val, &low_val).is_some_and(|o| o != std::cmp::Ordering::Less)
                    && cmp_values(field_val, &high_val)
                        .is_some_and(|o| o != std::cmp::Ordering::Greater)
            }
            Expr::Matches { field, pattern } => {
                let Some(field_val) = field.extract(value) else {
                    return false;
                };
                if let Value::Bytes(b) = field_val {
                    let s = std::str::from_utf8(b).unwrap_or("");
                    // Simple contains match for Phase 3
                    s.contains(pattern.as_str())
                } else {
                    false
                }
            }
            Expr::Contains { field, term } => {
                let Some(field_val) = field.extract(value) else {
                    return false;
                };
                if let Value::Bytes(b) = field_val {
                    let s = std::str::from_utf8(b).unwrap_or("");
                    // Case-insensitive substring match for full-text search
                    s.to_lowercase().contains(&term.to_lowercase())
                } else {
                    false
                }
            }
        }
    }
}

/// Compare two Values for ordering (returns None if incomparable types).
pub fn cmp_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) => Some(a.cmp(b)),
        (Value::Int(a), Value::Float(b)) => Some(ordered_float::OrderedFloat(*a as f64).cmp(b)),
        (Value::Float(a), Value::Int(b)) => Some(a.cmp(&ordered_float::OrderedFloat(*b as f64))),
        (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use indexmap::IndexMap;

    #[test]
    fn test_field_path_from_fields() {
        let fp = FieldPath::from_fields(vec!["user".into(), "name".into()]);
        assert_eq!(fp.segments.len(), 2);
        assert_eq!(fp.segments[0], PathSegment::Field("user".into()));
    }

    #[test]
    fn test_field_path_to_string() {
        let fp = FieldPath::from_fields(vec!["a".into(), "b".into()]);
        assert_eq!(fp.to_string(), "$.a.b");
    }

    #[test]
    fn test_field_path_extract_nested() {
        let mut inner = IndexMap::new();
        inner.insert(Bytes::from("name"), Value::Bytes(Bytes::from("Alice")));
        let mut outer = IndexMap::new();
        outer.insert(Bytes::from("user"), Value::Map(inner));
        let val = Value::Map(outer);

        let fp = FieldPath::from_fields(vec!["user".into(), "name".into()]);
        let result = fp.extract(&val);
        assert_eq!(result, Some(&Value::Bytes(Bytes::from("Alice"))));
    }

    #[test]
    fn test_field_path_extract_missing() {
        let val = Value::Map(IndexMap::new());
        let fp = FieldPath::from_fields(vec!["missing".into()]);
        assert!(fp.extract(&val).is_none());
    }

    #[test]
    fn test_literal_value_to_value() {
        assert_eq!(
            LiteralValue::String("hi".into()).to_value(),
            Value::Bytes(Bytes::from("hi"))
        );
        assert_eq!(LiteralValue::Int(42).to_value(), Value::Int(42));
        assert_eq!(LiteralValue::Bool(true).to_value(), Value::Bool(true));
        assert_eq!(LiteralValue::Null.to_value(), Value::Null);
        if let Value::Float(f) = LiteralValue::Float(std::f64::consts::PI).to_value() {
            assert!((f.into_inner() - std::f64::consts::PI).abs() < f64::EPSILON);
        }
    }

    #[test]
    fn test_cmp_values_ints() {
        assert_eq!(
            cmp_values(&Value::Int(1), &Value::Int(2)),
            Some(std::cmp::Ordering::Less)
        );
        assert_eq!(
            cmp_values(&Value::Int(5), &Value::Int(5)),
            Some(std::cmp::Ordering::Equal)
        );
    }

    #[test]
    fn test_cmp_values_incompatible() {
        assert!(cmp_values(&Value::Int(1), &Value::Bool(true)).is_none());
    }

    #[test]
    fn test_expr_evaluate_comparison() {
        let mut m = IndexMap::new();
        m.insert(Bytes::from("age"), Value::Int(25));
        let val = Value::Map(m);

        let expr = Expr::Comparison {
            field: FieldPath::from_fields(vec!["age".into()]),
            op: CompOp::Gt,
            value: LiteralValue::Int(18),
        };
        assert!(expr.evaluate(&val));
    }

    #[test]
    fn test_expr_evaluate_and() {
        let val = Value::Int(10); // Will not match field paths but tests the And combinator
        let always_true = Expr::Comparison {
            field: FieldPath { segments: vec![] },
            op: CompOp::Eq,
            value: LiteralValue::Null,
        };
        // Build an And where both sides evaluate based on logic
        let expr = Expr::And(Box::new(always_true.clone()), Box::new(always_true));
        // The evaluation depends on field extraction, test the structure compiles
        let _ = expr.evaluate(&val);
    }

    #[test]
    fn test_expr_evaluate_not() {
        let inner = Expr::Comparison {
            field: FieldPath::from_fields(vec!["missing".into()]),
            op: CompOp::Eq,
            value: LiteralValue::Int(42),
        };
        let expr = Expr::Not(Box::new(inner));
        // missing field -> comparison fails -> Not inverts to true
        let val = Value::Map(IndexMap::new());
        assert!(expr.evaluate(&val));
    }
}
