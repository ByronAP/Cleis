//! Query planner for CQL SELECT statements.
//!
//! Transforms a parsed [`SelectStmt`](crate::SelectStmt) AST into a
//! [`PlanNode`] execution plan that describes index lookups, scans,
//! filtering, sorting, and limit operations.

use crate::ast::*;

/// Query plan node — describes how to execute a SELECT.
#[derive(Debug, Clone)]
pub enum PlanNode {
    /// Full scan of all keys in the namespace on each shard.
    SeqScan {
        namespace: String,
        filter: Option<Expr>,
    },
    /// Index-assisted lookup.
    IndexScan {
        index_name: String,
        namespace: String,
        /// The comparison that the index can serve.
        scan_expr: Expr,
        /// Residual filter for fields not covered by the index.
        residual_filter: Option<Expr>,
    },
    /// Sort results by field.
    Sort {
        input: Box<PlanNode>,
        key: FieldPath,
        ascending: bool,
    },
    /// Limit output count.
    Limit { input: Box<PlanNode>, n: usize },
}

/// A reference to an available index.
pub struct IndexInfo {
    pub name: String,
    pub collection: String,
    pub field_path: FieldPath,
    pub index_type: CqlIndexType,
}

/// Plan a SELECT statement.
///
/// `available_indexes` is the set of indexes known to the system for the target collection.
pub fn plan(stmt: &SelectStmt, available_indexes: &[IndexInfo]) -> PlanNode {
    // Start with the base scan
    let base = choose_scan(&stmt.collection, stmt.predicate.as_ref(), available_indexes);

    // Add Sort if needed
    let with_sort = if let Some(order) = &stmt.order_by {
        PlanNode::Sort {
            input: Box::new(base),
            key: order.field.clone(),
            ascending: order.ascending,
        }
    } else {
        base
    };

    // Add Limit if needed
    if let Some(n) = stmt.limit {
        PlanNode::Limit {
            input: Box::new(with_sort),
            n,
        }
    } else {
        with_sort
    }
}

/// Choose between IndexScan and SeqScan based on available indexes.
fn choose_scan(namespace: &str, predicate: Option<&Expr>, indexes: &[IndexInfo]) -> PlanNode {
    let predicate = match predicate {
        Some(p) => p,
        None => {
            return PlanNode::SeqScan {
                namespace: namespace.to_string(),
                filter: None,
            };
        }
    };

    // Try to find an index that can serve the top-level comparison
    if let Some((idx, scan_expr, residual)) = find_index_match(predicate, indexes, namespace) {
        PlanNode::IndexScan {
            index_name: idx.name.clone(),
            namespace: namespace.to_string(),
            scan_expr,
            residual_filter: residual,
        }
    } else {
        PlanNode::SeqScan {
            namespace: namespace.to_string(),
            filter: Some(predicate.clone()),
        }
    }
}

/// Try to match a predicate to an available index.
/// Returns (index_info, the expression the index serves, remaining filter).
fn find_index_match<'a>(
    predicate: &Expr,
    indexes: &'a [IndexInfo],
    collection: &str,
) -> Option<(&'a IndexInfo, Expr, Option<Expr>)> {
    match predicate {
        // Direct comparison: try to find an index on the field
        Expr::Comparison { field, .. } => {
            let idx = indexes
                .iter()
                .find(|i| i.collection == collection && i.field_path == *field)?;
            Some((idx, predicate.clone(), None))
        }

        // AND: try to find index on either side
        Expr::And(left, right) => {
            if let Some((idx, scan, _)) = find_index_match(left, indexes, collection) {
                Some((idx, scan, Some(*right.clone())))
            } else if let Some((idx, scan, _)) = find_index_match(right, indexes, collection) {
                Some((idx, scan, Some(*left.clone())))
            } else {
                None
            }
        }

        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_select(predicate: Option<Expr>, order: bool, limit: Option<usize>) -> SelectStmt {
        SelectStmt {
            fields: FieldList::All,
            collection: "users".to_string(),
            predicate,
            order_by: if order {
                Some(OrderBy {
                    field: FieldPath::from_fields(vec!["name".to_string()]),
                    ascending: true,
                })
            } else {
                None
            },
            limit,
            as_of: None,
        }
    }

    #[test]
    fn test_plan_no_predicate() {
        let stmt = make_select(None, false, None);
        let node = plan(&stmt, &[]);
        assert!(matches!(node, PlanNode::SeqScan { .. }));
    }

    #[test]
    fn test_plan_with_index() {
        let idx = IndexInfo {
            name: "idx_age".to_string(),
            collection: "users".to_string(),
            field_path: FieldPath::from_fields(vec!["age".to_string()]),
            index_type: CqlIndexType::BTree,
        };

        let pred = Expr::Comparison {
            field: FieldPath::from_fields(vec!["age".to_string()]),
            op: CompOp::Gt,
            value: LiteralValue::Int(25),
        };

        let stmt = make_select(Some(pred), false, None);
        let node = plan(&stmt, &[idx]);
        assert!(matches!(node, PlanNode::IndexScan { .. }));
    }

    #[test]
    fn test_plan_no_matching_index_falls_back() {
        let idx = IndexInfo {
            name: "idx_name".to_string(),
            collection: "users".to_string(),
            field_path: FieldPath::from_fields(vec!["name".to_string()]),
            index_type: CqlIndexType::Hash,
        };

        let pred = Expr::Comparison {
            field: FieldPath::from_fields(vec!["age".to_string()]),
            op: CompOp::Gt,
            value: LiteralValue::Int(25),
        };

        let stmt = make_select(Some(pred), false, None);
        let node = plan(&stmt, &[idx]);
        assert!(matches!(node, PlanNode::SeqScan { .. }));
    }

    #[test]
    fn test_plan_with_sort_and_limit() {
        let stmt = make_select(None, true, Some(10));
        let node = plan(&stmt, &[]);
        assert!(matches!(node, PlanNode::Limit { n: 10, .. }));
    }
}
