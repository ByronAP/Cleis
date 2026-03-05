//! Recursive-descent parser for CQL statements.
//!
//! Consumes a token stream from the [`lexer`](crate::lexer) and produces
//! an AST [`Statement`]. Supports all CQL statement types including `SELECT`,
//! `GET`, `SET`, `DELETE`, `CREATE INDEX`, `DROP INDEX`, `BEGIN`, `COMMIT`,
//! `ROLLBACK`, `SUBSCRIBE`, and `UNSUBSCRIBE`.

use crate::ast::*;
use crate::lexer::{SpannedToken, Token};
use cleis_core::CqlError;

/// Parse a list of tokens into a CQL Statement.
pub fn parse(tokens: &[SpannedToken]) -> Result<Statement, CqlError> {
    let mut pos = 0;
    let stmt = parse_statement(tokens, &mut pos)?;

    // Ensure all tokens consumed
    if pos < tokens.len() {
        return Err(CqlError::SyntaxError {
            pos: tokens[pos].span.start,
            message: format!("unexpected token: {:?}", tokens[pos].slice),
        });
    }

    Ok(stmt)
}

fn parse_statement(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    let tok = peek(tokens, *pos)?;
    match &tok.token {
        Token::Get => parse_get(tokens, pos),
        Token::Set => parse_set(tokens, pos),
        Token::Delete => parse_delete(tokens, pos),
        Token::Select => parse_select(tokens, pos),
        Token::Create => parse_create_index(tokens, pos),
        Token::Drop => parse_drop_index(tokens, pos),
        _ => Err(CqlError::SyntaxError {
            pos: tok.span.start,
            message: format!("expected statement, got {:?}", tok.slice),
        }),
    }
}

// === GET ===

fn parse_get(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Get)?;
    let key = expect_string_lit(tokens, pos)?;
    Ok(Statement::Get(GetStmt { key }))
}

// === SET ===

fn parse_set(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Set)?;
    let key = expect_string_lit(tokens, pos)?;
    let value = parse_literal_value(tokens, pos)?;

    let mut ttl = None;
    let mut if_not_exists = false;

    while *pos < tokens.len() {
        if matches_token(tokens, *pos, &Token::Ttl) {
            *pos += 1;
            ttl = Some(expect_int(tokens, pos)? as u64);
        } else if matches_token(tokens, *pos, &Token::If) {
            *pos += 1;
            expect(tokens, pos, &Token::Not)?;
            expect(tokens, pos, &Token::Exists)?;
            if_not_exists = true;
        } else {
            break;
        }
    }

    Ok(Statement::Set(SetStmt {
        key,
        value,
        ttl,
        if_not_exists,
    }))
}

// === DELETE ===

fn parse_delete(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Delete)?;

    if matches_token(tokens, *pos, &Token::From) {
        // DELETE FROM collection WHERE predicate
        *pos += 1;
        let collection = expect_ident(tokens, pos)?;
        expect(tokens, pos, &Token::Where)?;
        let predicate = parse_predicate(tokens, pos)?;
        Ok(Statement::Delete(DeleteStmt::ByQuery {
            collection,
            predicate,
        }))
    } else {
        let key = expect_string_lit(tokens, pos)?;
        Ok(Statement::Delete(DeleteStmt::ByKey { key }))
    }
}

// === SELECT ===

fn parse_select(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Select)?;

    // Field list
    let fields = if matches_token(tokens, *pos, &Token::Star) {
        *pos += 1;
        FieldList::All
    } else {
        let mut paths = vec![parse_field_path(tokens, pos)?];
        while matches_token(tokens, *pos, &Token::Comma) {
            *pos += 1;
            paths.push(parse_field_path(tokens, pos)?);
        }
        FieldList::Fields(paths)
    };

    expect(tokens, pos, &Token::From)?;
    let collection = expect_ident(tokens, pos)?;

    // Optional WHERE
    let predicate = if matches_token(tokens, *pos, &Token::Where) {
        *pos += 1;
        Some(parse_predicate(tokens, pos)?)
    } else {
        None
    };

    // Optional ORDER BY
    let order_by = if matches_token(tokens, *pos, &Token::Order) {
        *pos += 1;
        expect(tokens, pos, &Token::By)?;
        let field = parse_field_path(tokens, pos)?;
        let ascending = if matches_token(tokens, *pos, &Token::Desc) {
            *pos += 1;
            false
        } else {
            if matches_token(tokens, *pos, &Token::Asc) {
                *pos += 1;
            }
            true
        };
        Some(OrderBy { field, ascending })
    } else {
        None
    };

    // Optional LIMIT
    let limit = if matches_token(tokens, *pos, &Token::Limit) {
        *pos += 1;
        Some(expect_int(tokens, pos)? as usize)
    } else {
        None
    };

    // Optional AS OF TIMESTAMP <int>
    let as_of = if matches_token(tokens, *pos, &Token::As) {
        *pos += 1;
        expect(tokens, pos, &Token::Of)?;
        expect(tokens, pos, &Token::Timestamp)?;
        Some(expect_int(tokens, pos)? as u64)
    } else {
        None
    };

    Ok(Statement::Select(SelectStmt {
        fields,
        collection,
        predicate,
        order_by,
        limit,
        as_of,
    }))
}

// === CREATE INDEX ===

fn parse_create_index(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Create)?;
    expect(tokens, pos, &Token::Index)?;
    let name = expect_ident(tokens, pos)?;
    expect(tokens, pos, &Token::On)?;
    let collection = expect_ident(tokens, pos)?;
    expect(tokens, pos, &Token::Using)?;

    let tok = peek(tokens, *pos)?;
    let index_type = match &tok.token {
        Token::Hash => {
            *pos += 1;
            CqlIndexType::Hash
        }
        Token::BTree => {
            *pos += 1;
            CqlIndexType::BTree
        }
        Token::FullText => {
            *pos += 1;
            CqlIndexType::FullText
        }
        _ => {
            return Err(CqlError::SyntaxError {
                pos: tok.span.start,
                message: format!("expected HASH, BTREE, or FULLTEXT, got {:?}", tok.slice),
            });
        }
    };

    expect(tokens, pos, &Token::LParen)?;
    let field_path = parse_field_path(tokens, pos)?;
    expect(tokens, pos, &Token::RParen)?;

    Ok(Statement::CreateIndex(CreateIndexStmt {
        name,
        collection,
        index_type,
        field_path,
    }))
}

// === DROP INDEX ===

fn parse_drop_index(tokens: &[SpannedToken], pos: &mut usize) -> Result<Statement, CqlError> {
    expect(tokens, pos, &Token::Drop)?;
    expect(tokens, pos, &Token::Index)?;
    let name = expect_ident(tokens, pos)?;
    expect(tokens, pos, &Token::On)?;
    let collection = expect_ident(tokens, pos)?;
    Ok(Statement::DropIndex(DropIndexStmt { name, collection }))
}

// === Predicate parsing (with AND/OR/NOT precedence) ===

fn parse_predicate(tokens: &[SpannedToken], pos: &mut usize) -> Result<Expr, CqlError> {
    parse_or(tokens, pos)
}

fn parse_or(tokens: &[SpannedToken], pos: &mut usize) -> Result<Expr, CqlError> {
    let mut left = parse_and(tokens, pos)?;
    while matches_token(tokens, *pos, &Token::Or) {
        *pos += 1;
        let right = parse_and(tokens, pos)?;
        left = Expr::Or(Box::new(left), Box::new(right));
    }
    Ok(left)
}

fn parse_and(tokens: &[SpannedToken], pos: &mut usize) -> Result<Expr, CqlError> {
    let mut left = parse_not(tokens, pos)?;
    while matches_token(tokens, *pos, &Token::And) {
        *pos += 1;
        let right = parse_not(tokens, pos)?;
        left = Expr::And(Box::new(left), Box::new(right));
    }
    Ok(left)
}

fn parse_not(tokens: &[SpannedToken], pos: &mut usize) -> Result<Expr, CqlError> {
    if matches_token(tokens, *pos, &Token::Not) {
        *pos += 1;
        let inner = parse_primary_pred(tokens, pos)?;
        Ok(Expr::Not(Box::new(inner)))
    } else {
        parse_primary_pred(tokens, pos)
    }
}

fn parse_primary_pred(tokens: &[SpannedToken], pos: &mut usize) -> Result<Expr, CqlError> {
    // Parenthesized expression
    if matches_token(tokens, *pos, &Token::LParen) {
        *pos += 1;
        let expr = parse_predicate(tokens, pos)?;
        expect(tokens, pos, &Token::RParen)?;
        return Ok(expr);
    }

    // Field-based: comparison, IN, BETWEEN, MATCHES
    let field = parse_field_path(tokens, pos)?;

    let tok = peek(tokens, *pos)?;
    match &tok.token {
        Token::In => {
            *pos += 1;
            expect(tokens, pos, &Token::LParen)?;
            let mut values = vec![parse_literal_value(tokens, pos)?];
            while matches_token(tokens, *pos, &Token::Comma) {
                *pos += 1;
                values.push(parse_literal_value(tokens, pos)?);
            }
            expect(tokens, pos, &Token::RParen)?;
            Ok(Expr::In { field, values })
        }
        Token::Between => {
            *pos += 1;
            let low = parse_literal_value(tokens, pos)?;
            expect(tokens, pos, &Token::And)?;
            let high = parse_literal_value(tokens, pos)?;
            Ok(Expr::Between { field, low, high })
        }
        Token::Matches => {
            *pos += 1;
            let pattern = expect_string_lit(tokens, pos)?;
            Ok(Expr::Matches { field, pattern })
        }
        Token::Contains => {
            *pos += 1;
            let term = expect_string_lit(tokens, pos)?;
            Ok(Expr::Contains { field, term })
        }
        _ => {
            // Comparison
            let op = parse_comp_op(tokens, pos)?;
            let value = parse_literal_value(tokens, pos)?;
            Ok(Expr::Comparison { field, op, value })
        }
    }
}

// === Helpers ===

fn parse_field_path(tokens: &[SpannedToken], pos: &mut usize) -> Result<FieldPath, CqlError> {
    // Expect $.field.field or just field
    let mut segments = Vec::new();

    if matches_token(tokens, *pos, &Token::Dollar) {
        *pos += 1;
        // Consume .field sequences
        while matches_token(tokens, *pos, &Token::Dot) {
            *pos += 1;
            let name = expect_ident(tokens, pos)?;
            segments.push(PathSegment::Field(name));
        }
        // Consume [index] sequences
        while matches_token(tokens, *pos, &Token::LBracket) {
            *pos += 1;
            let idx = expect_int(tokens, pos)?;
            if idx < 0 {
                return Err(CqlError::SyntaxError {
                    pos: if *pos > 0 {
                        tokens[*pos - 1].span.start
                    } else {
                        0
                    },
                    message: format!("negative array index {} is not supported", idx),
                });
            }
            segments.push(PathSegment::Index(idx as usize));
            expect(tokens, pos, &Token::RBracket)?;
        }
    } else {
        // Bare identifier as field name
        let name = expect_ident(tokens, pos)?;
        segments.push(PathSegment::Field(name));
    }

    if segments.is_empty() {
        let sp = if *pos < tokens.len() {
            tokens[*pos].span.start
        } else {
            0
        };
        return Err(CqlError::SyntaxError {
            pos: sp,
            message: "expected field path".to_string(),
        });
    }

    Ok(FieldPath { segments })
}

fn parse_comp_op(tokens: &[SpannedToken], pos: &mut usize) -> Result<CompOp, CqlError> {
    let tok = peek(tokens, *pos)?;
    let op = match &tok.token {
        Token::Eq => CompOp::Eq,
        Token::Neq => CompOp::Neq,
        Token::Gt => CompOp::Gt,
        Token::Gte => CompOp::Gte,
        Token::Lt => CompOp::Lt,
        Token::Lte => CompOp::Lte,
        _ => {
            return Err(CqlError::SyntaxError {
                pos: tok.span.start,
                message: format!("expected comparison operator, got {:?}", tok.slice),
            });
        }
    };
    *pos += 1;
    Ok(op)
}

fn parse_literal_value(tokens: &[SpannedToken], pos: &mut usize) -> Result<LiteralValue, CqlError> {
    let tok = peek(tokens, *pos)?;
    let val = match &tok.token {
        Token::StringLit(s) => LiteralValue::String(s.clone()),
        Token::IntLit(i) => LiteralValue::Int(*i),
        Token::FloatLit(f) => LiteralValue::Float(*f),
        Token::True => LiteralValue::Bool(true),
        Token::False => LiteralValue::Bool(false),
        Token::Null => LiteralValue::Null,
        _ => {
            return Err(CqlError::SyntaxError {
                pos: tok.span.start,
                message: format!("expected literal value, got {:?}", tok.slice),
            });
        }
    };
    *pos += 1;
    Ok(val)
}

fn peek(tokens: &[SpannedToken], pos: usize) -> Result<&SpannedToken, CqlError> {
    tokens.get(pos).ok_or_else(|| CqlError::SyntaxError {
        pos: 0,
        message: "unexpected end of input".to_string(),
    })
}

fn expect(tokens: &[SpannedToken], pos: &mut usize, expected: &Token) -> Result<(), CqlError> {
    let tok = peek(tokens, *pos)?;
    if std::mem::discriminant(&tok.token) == std::mem::discriminant(expected) {
        *pos += 1;
        Ok(())
    } else {
        Err(CqlError::SyntaxError {
            pos: tok.span.start,
            message: format!("expected {:?}, got {:?}", expected, tok.slice),
        })
    }
}

/// Check if a token is a keyword (which can legitimately be used as an identifier
/// in name positions, e.g. a table named "index" or a field named "set").
fn is_keyword(token: &Token) -> bool {
    matches!(
        token,
        Token::Get
            | Token::Set
            | Token::Delete
            | Token::Select
            | Token::From
            | Token::Where
            | Token::Order
            | Token::By
            | Token::Limit
            | Token::Asc
            | Token::Desc
            | Token::And
            | Token::Or
            | Token::Not
            | Token::In
            | Token::Between
            | Token::Create
            | Token::Index
            | Token::On
            | Token::Using
            | Token::Drop
            | Token::Hash
            | Token::BTree
            | Token::If
            | Token::Exists
            | Token::Ttl
            | Token::As
            | Token::Of
            | Token::Timestamp
            | Token::Now
            | Token::Begin
            | Token::Transaction
            | Token::Commit
            | Token::Rollback
            | Token::Subscribe
            | Token::To
            | Token::Unsubscribe
            | Token::Yield
            | Token::Matches
            | Token::Contains
            | Token::Insert
            | Token::Update
            | Token::All
            | Token::True
            | Token::False
            | Token::Null
    )
}

fn expect_ident(tokens: &[SpannedToken], pos: &mut usize) -> Result<String, CqlError> {
    let tok = peek(tokens, *pos)?;
    if matches!(tok.token, Token::Ident) || is_keyword(&tok.token) {
        let name = tok.slice.clone();
        *pos += 1;
        Ok(name)
    } else {
        Err(CqlError::SyntaxError {
            pos: tok.span.start,
            message: format!("expected identifier, got '{}'", tok.slice),
        })
    }
}

fn expect_string_lit(tokens: &[SpannedToken], pos: &mut usize) -> Result<String, CqlError> {
    let tok = peek(tokens, *pos)?;
    if let Token::StringLit(s) = &tok.token {
        let val = s.clone();
        *pos += 1;
        Ok(val)
    } else {
        Err(CqlError::SyntaxError {
            pos: tok.span.start,
            message: format!("expected string literal, got {:?}", tok.slice),
        })
    }
}

fn expect_int(tokens: &[SpannedToken], pos: &mut usize) -> Result<i64, CqlError> {
    let tok = peek(tokens, *pos)?;
    if let Token::IntLit(i) = &tok.token {
        let val = *i;
        *pos += 1;
        Ok(val)
    } else {
        Err(CqlError::SyntaxError {
            pos: tok.span.start,
            message: format!("expected integer, got {:?}", tok.slice),
        })
    }
}

fn matches_token(tokens: &[SpannedToken], pos: usize, expected: &Token) -> bool {
    tokens
        .get(pos)
        .map(|t| std::mem::discriminant(&t.token) == std::mem::discriminant(expected))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer;

    fn parse_cql(input: &str) -> Result<Statement, CqlError> {
        let tokens = lexer::lex(input)?;
        parse(&tokens)
    }

    #[test]
    fn test_parse_get() {
        let stmt = parse_cql("GET 'mykey'").unwrap();
        assert!(matches!(stmt, Statement::Get(GetStmt { key }) if key == "mykey"));
    }

    #[test]
    fn test_parse_set() {
        let stmt = parse_cql("SET 'mykey' 42 TTL 3600").unwrap();
        let Statement::Set(s) = stmt else {
            unreachable!("expected Set, got {stmt:?}");
        };
        assert_eq!(s.key, "mykey");
        assert_eq!(s.value, LiteralValue::Int(42));
        assert_eq!(s.ttl, Some(3600));
        assert!(!s.if_not_exists);
    }

    #[test]
    fn test_parse_select() {
        let stmt =
            parse_cql("SELECT * FROM users WHERE $.age > 25 ORDER BY $.name ASC LIMIT 10").unwrap();
        let Statement::Select(s) = stmt else {
            unreachable!("expected Select, got {stmt:?}");
        };
        assert!(matches!(s.fields, FieldList::All));
        assert_eq!(s.collection, "users");
        assert!(s.predicate.is_some());
        assert!(s.order_by.is_some());
        assert_eq!(s.limit, Some(10));
    }

    #[test]
    fn test_parse_select_and_or() {
        let stmt =
            parse_cql("SELECT * FROM users WHERE $.age > 25 AND $.active = TRUE OR $.vip = TRUE")
                .unwrap();
        let Statement::Select(s) = stmt else {
            unreachable!("expected Select");
        };
        // Should parse as: (age > 25 AND active = TRUE) OR (vip = TRUE)
        assert!(matches!(s.predicate, Some(Expr::Or(_, _))));
    }

    #[test]
    fn test_parse_create_index() {
        let stmt = parse_cql("CREATE INDEX idx_age ON users USING BTREE ($.age)").unwrap();
        let Statement::CreateIndex(s) = stmt else {
            unreachable!("expected CreateIndex");
        };
        assert_eq!(s.name, "idx_age");
        assert_eq!(s.collection, "users");
        assert_eq!(s.index_type, CqlIndexType::BTree);
        assert_eq!(s.field_path.segments.len(), 1);
    }

    #[test]
    fn test_parse_drop_index() {
        let stmt = parse_cql("DROP INDEX idx_age ON users").unwrap();
        let Statement::DropIndex(s) = stmt else {
            unreachable!("expected DropIndex");
        };
        assert_eq!(s.name, "idx_age");
        assert_eq!(s.collection, "users");
    }

    #[test]
    fn test_parse_delete_by_key() {
        let stmt = parse_cql("DELETE 'mykey'").unwrap();
        assert!(matches!(stmt, Statement::Delete(DeleteStmt::ByKey { key }) if key == "mykey"));
    }

    #[test]
    fn test_parse_in_predicate() {
        let stmt =
            parse_cql("SELECT * FROM users WHERE $.status IN ('active', 'pending')").unwrap();
        let Statement::Select(s) = stmt else {
            unreachable!("expected Select");
        };
        assert!(matches!(s.predicate, Some(Expr::In { .. })));
    }

    #[test]
    fn test_parse_between_predicate() {
        let stmt = parse_cql("SELECT * FROM users WHERE $.age BETWEEN 18 AND 65").unwrap();
        let Statement::Select(s) = stmt else {
            unreachable!("expected Select");
        };
        assert!(matches!(s.predicate, Some(Expr::Between { .. })));
    }
}
