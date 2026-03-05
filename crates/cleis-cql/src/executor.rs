//! Query executor for CQL plan nodes.
//!
//! Takes a [`PlanNode`] produced by the planner and executes it against
//! the engine's shard data, producing a vector of [`ResultRow`]s.

use cleis_core::{CqlError, Key, Value};

use crate::planner::PlanNode;

/// Result row from query execution.
#[derive(Debug, Clone)]
pub struct ResultRow {
    pub key: Key,
    pub value: Value,
}

/// Execute a plan node against a set of shard data.
///
/// `data_source` provides an iterator of (Key, Value) pairs for a given namespace.
/// In the real engine, this would fan out to shards; here we accept a closure for testability.
pub fn execute<F>(plan: &PlanNode, data_source: F) -> Result<Vec<ResultRow>, CqlError>
where
    F: Fn(&str) -> Vec<(Key, Value)>,
{
    match plan {
        PlanNode::SeqScan { namespace, filter } => {
            let data = data_source(namespace);
            let rows: Vec<ResultRow> = data
                .into_iter()
                .filter(|(_, v)| filter.as_ref().is_none_or(|f| f.evaluate(v)))
                .map(|(key, value)| ResultRow { key, value })
                .collect();
            Ok(rows)
        }

        PlanNode::IndexScan {
            namespace,
            scan_expr,
            residual_filter,
            ..
        } => {
            // In a real implementation, this would use the index to get candidate keys.
            // For Phase 3, we fall back to SeqScan + filter (the planner chose this plan,
            // but the index infrastructure will be wired in Phase 3.5).
            let data = data_source(namespace);
            let rows: Vec<ResultRow> = data
                .into_iter()
                .filter(|(_, v)| scan_expr.evaluate(v))
                .filter(|(_, v)| residual_filter.as_ref().is_none_or(|f| f.evaluate(v)))
                .map(|(key, value)| ResultRow { key, value })
                .collect();
            Ok(rows)
        }

        PlanNode::Sort {
            input,
            key: sort_key,
            ascending,
        } => {
            let mut rows = execute(input, data_source)?;
            rows.sort_by(|a, b| {
                let va = sort_key.extract(&a.value);
                let vb = sort_key.extract(&b.value);
                let ord = match (va, vb) {
                    (Some(a), Some(b)) => {
                        crate::ast::cmp_values(a, b).unwrap_or(std::cmp::Ordering::Equal)
                    }
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                };
                if *ascending { ord } else { ord.reverse() }
            });
            Ok(rows)
        }

        PlanNode::Limit { input, n } => {
            let rows = execute(input, data_source)?;
            Ok(rows.into_iter().take(*n).collect())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::*;
    use bytes::Bytes;
    use indexmap::IndexMap;

    fn make_user(name: &str, age: i64) -> Value {
        let mut map = IndexMap::new();
        map.insert(
            Bytes::from("name"),
            Value::Bytes(Bytes::from(name.to_string())),
        );
        map.insert(Bytes::from("age"), Value::Int(age));
        Value::Map(map)
    }

    fn test_data(ns: &str) -> Vec<(Key, Value)> {
        if ns != "users" {
            return vec![];
        }
        vec![
            (Key::parse("users:alice"), make_user("alice", 30)),
            (Key::parse("users:bob"), make_user("bob", 20)),
            (Key::parse("users:charlie"), make_user("charlie", 40)),
            (Key::parse("users:diana"), make_user("diana", 25)),
        ]
    }

    #[test]
    fn test_seq_scan_no_filter() {
        let plan = PlanNode::SeqScan {
            namespace: "users".to_string(),
            filter: None,
        };
        let rows = execute(&plan, test_data).unwrap();
        assert_eq!(rows.len(), 4);
    }

    #[test]
    fn test_seq_scan_with_filter() {
        let plan = PlanNode::SeqScan {
            namespace: "users".to_string(),
            filter: Some(Expr::Comparison {
                field: FieldPath::from_fields(vec!["age".to_string()]),
                op: CompOp::Gt,
                value: LiteralValue::Int(25),
            }),
        };
        let rows = execute(&plan, test_data).unwrap();
        assert_eq!(rows.len(), 2); // alice (30) and charlie (40)
    }

    #[test]
    fn test_sort_ascending() {
        let plan = PlanNode::Sort {
            input: Box::new(PlanNode::SeqScan {
                namespace: "users".to_string(),
                filter: None,
            }),
            key: FieldPath::from_fields(vec!["age".to_string()]),
            ascending: true,
        };
        let rows = execute(&plan, test_data).unwrap();
        assert_eq!(rows.len(), 4);
        // Ages should be: 20, 25, 30, 40
        if let Value::Int(age) = rows[0]
            .value
            .as_map()
            .unwrap()
            .get(&Bytes::from("age"))
            .unwrap()
        {
            assert_eq!(*age, 20);
        }
        if let Value::Int(age) = rows[3]
            .value
            .as_map()
            .unwrap()
            .get(&Bytes::from("age"))
            .unwrap()
        {
            assert_eq!(*age, 40);
        }
    }

    #[test]
    fn test_limit() {
        let plan = PlanNode::Limit {
            input: Box::new(PlanNode::SeqScan {
                namespace: "users".to_string(),
                filter: None,
            }),
            n: 2,
        };
        let rows = execute(&plan, test_data).unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_combined_filter_sort_limit() {
        let plan = PlanNode::Limit {
            n: 1,
            input: Box::new(PlanNode::Sort {
                key: FieldPath::from_fields(vec!["age".to_string()]),
                ascending: false,
                input: Box::new(PlanNode::SeqScan {
                    namespace: "users".to_string(),
                    filter: Some(Expr::Comparison {
                        field: FieldPath::from_fields(vec!["age".to_string()]),
                        op: CompOp::Gte,
                        value: LiteralValue::Int(25),
                    }),
                }),
            }),
        };
        let rows = execute(&plan, test_data).unwrap();
        assert_eq!(rows.len(), 1);
        // Oldest user >= 25 is charlie (40)
        if let Value::Int(age) = rows[0]
            .value
            .as_map()
            .unwrap()
            .get(&Bytes::from("age"))
            .unwrap()
        {
            assert_eq!(*age, 40);
        }
    }
}
