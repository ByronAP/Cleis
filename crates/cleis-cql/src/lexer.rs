//! Lexer for the CQL query language.
//!
//! Uses [`logos`] for zero-copy tokenization. The lexer produces a sequence
//! of [`SpannedToken`]s from an input string, which are then consumed by the
//! [`parser`](crate::parser).

use logos::Logos;

/// CQL token types, derived via logos for zero-copy lexing.
#[derive(Logos, Debug, Clone, PartialEq)]
#[logos(skip r"[ \t\r\n]+")]
pub enum Token {
    // === Keywords ===
    #[token("GET", ignore(ascii_case))]
    Get,
    #[token("SET", ignore(ascii_case))]
    Set,
    #[token("DELETE", ignore(ascii_case))]
    Delete,
    #[token("SELECT", ignore(ascii_case))]
    Select,
    #[token("FROM", ignore(ascii_case))]
    From,
    #[token("WHERE", ignore(ascii_case))]
    Where,
    #[token("ORDER", ignore(ascii_case))]
    Order,
    #[token("BY", ignore(ascii_case))]
    By,
    #[token("LIMIT", ignore(ascii_case))]
    Limit,
    #[token("ASC", ignore(ascii_case))]
    Asc,
    #[token("DESC", ignore(ascii_case))]
    Desc,
    #[token("AND", ignore(ascii_case))]
    And,
    #[token("OR", ignore(ascii_case))]
    Or,
    #[token("NOT", ignore(ascii_case))]
    Not,
    #[token("IN", ignore(ascii_case))]
    In,
    #[token("BETWEEN", ignore(ascii_case))]
    Between,
    #[token("CREATE", ignore(ascii_case))]
    Create,
    #[token("INDEX", ignore(ascii_case))]
    Index,
    #[token("ON", ignore(ascii_case))]
    On,
    #[token("USING", ignore(ascii_case))]
    Using,
    #[token("DROP", ignore(ascii_case))]
    Drop,
    #[token("HASH", ignore(ascii_case))]
    Hash,
    #[token("BTREE", ignore(ascii_case))]
    BTree,
    #[token("FULLTEXT", ignore(ascii_case))]
    FullText,
    #[token("IF", ignore(ascii_case))]
    If,
    #[token("EXISTS", ignore(ascii_case))]
    Exists,
    #[token("TTL", ignore(ascii_case))]
    Ttl,
    #[token("AS", ignore(ascii_case))]
    As,
    #[token("OF", ignore(ascii_case))]
    Of,
    #[token("TIMESTAMP", ignore(ascii_case))]
    Timestamp,
    #[token("NOW", ignore(ascii_case))]
    Now,
    #[token("BEGIN", ignore(ascii_case))]
    Begin,
    #[token("TRANSACTION", ignore(ascii_case))]
    Transaction,
    #[token("COMMIT", ignore(ascii_case))]
    Commit,
    #[token("ROLLBACK", ignore(ascii_case))]
    Rollback,
    #[token("SUBSCRIBE", ignore(ascii_case))]
    Subscribe,
    #[token("TO", ignore(ascii_case))]
    To,
    #[token("UNSUBSCRIBE", ignore(ascii_case))]
    Unsubscribe,
    #[token("YIELD", ignore(ascii_case))]
    Yield,
    #[token("MATCHES", ignore(ascii_case))]
    Matches,
    #[token("CONTAINS", ignore(ascii_case))]
    Contains,
    #[token("INSERT", ignore(ascii_case))]
    Insert,
    #[token("UPDATE", ignore(ascii_case))]
    Update,
    #[token("ALL", ignore(ascii_case))]
    All,
    #[token("TRUE", ignore(ascii_case))]
    True,
    #[token("FALSE", ignore(ascii_case))]
    False,
    #[token("NULL", ignore(ascii_case))]
    Null,

    // === Literals ===
    /// String literal: 'hello' or "hello"
    #[regex(r#"'[^']*'"#, |lex| lex.slice()[1..lex.slice().len()-1].to_string())]
    #[regex(r#""[^"]*""#, |lex| lex.slice()[1..lex.slice().len()-1].to_string())]
    StringLit(String),

    /// Integer literal
    #[regex(r"-?[0-9]+", |lex| lex.slice().parse::<i64>().ok())]
    IntLit(i64),

    /// Float literal
    #[regex(r"-?[0-9]+\.[0-9]+", |lex| lex.slice().parse::<f64>().ok(), priority = 3)]
    FloatLit(f64),

    /// Identifier (unquoted, allows colons for namespace-style names like users:profiles)
    #[regex(r"[a-zA-Z_][a-zA-Z0-9_:]*", priority = 1)]
    Ident,

    // === Symbols ===
    #[token(".")]
    Dot,
    #[token("$")]
    Dollar,
    #[token("(")]
    LParen,
    #[token(")")]
    RParen,
    #[token("[")]
    LBracket,
    #[token("]")]
    RBracket,
    #[token(",")]
    Comma,
    #[token("*")]
    Star,
    #[token("!=")]
    Neq,
    #[token(">=")]
    Gte,
    #[token("<=")]
    Lte,
    #[token("=")]
    Eq,
    #[token(">")]
    Gt,
    #[token("<")]
    Lt,
    #[token("+")]
    Plus,
    #[token("-")]
    Minus,
    #[token("/")]
    Slash,
}

/// A positioned token with source span.
#[derive(Debug, Clone)]
pub struct SpannedToken {
    pub token: Token,
    pub span: std::ops::Range<usize>,
    pub slice: String,
}

/// Lex a CQL source string into a vec of spanned tokens.
pub fn lex(input: &str) -> Result<Vec<SpannedToken>, cleis_core::CqlError> {
    let mut lexer = Token::lexer(input);
    let mut tokens = Vec::new();

    while let Some(result) = lexer.next() {
        match result {
            Ok(token) => {
                tokens.push(SpannedToken {
                    token,
                    span: lexer.span(),
                    slice: lexer.slice().to_string(),
                });
            }
            Err(()) => {
                return Err(cleis_core::CqlError::SyntaxError {
                    pos: lexer.span().start,
                    message: format!("unexpected character: {:?}", &input[lexer.span()]),
                });
            }
        }
    }

    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lex_select() {
        let tokens = lex("SELECT * FROM users WHERE $.age > 25 LIMIT 10").unwrap();
        assert_eq!(tokens[0].token, Token::Select);
        assert_eq!(tokens[1].token, Token::Star);
        assert_eq!(tokens[2].token, Token::From);
        assert!(matches!(tokens[3].token, Token::Ident));
        assert_eq!(tokens[3].slice, "users");
        assert_eq!(tokens[4].token, Token::Where);
        assert_eq!(tokens[5].token, Token::Dollar);
        assert_eq!(tokens[6].token, Token::Dot);
        assert!(matches!(tokens[7].token, Token::Ident));
        assert_eq!(tokens[8].token, Token::Gt);
        assert_eq!(tokens[9].token, Token::IntLit(25));
        assert_eq!(tokens[10].token, Token::Limit);
        assert_eq!(tokens[11].token, Token::IntLit(10));
    }

    #[test]
    fn test_lex_create_index() {
        let tokens = lex("CREATE INDEX idx_age ON users USING BTREE ($.age)").unwrap();
        assert_eq!(tokens[0].token, Token::Create);
        assert_eq!(tokens[1].token, Token::Index);
        assert!(matches!(tokens[2].token, Token::Ident));
        assert_eq!(tokens[3].token, Token::On);
        assert_eq!(tokens[5].token, Token::Using);
        assert_eq!(tokens[6].token, Token::BTree);
    }

    #[test]
    fn test_lex_string_literals() {
        let tokens = lex("SET 'mykey' 'hello world'").unwrap();
        assert_eq!(tokens[0].token, Token::Set);
        assert_eq!(tokens[1].token, Token::StringLit("mykey".to_string()));
        assert_eq!(tokens[2].token, Token::StringLit("hello world".to_string()));
    }

    #[test]
    fn test_lex_case_insensitive() {
        let tokens = lex("select FROM where").unwrap();
        assert_eq!(tokens[0].token, Token::Select);
        assert_eq!(tokens[1].token, Token::From);
        assert_eq!(tokens[2].token, Token::Where);
    }

    #[test]
    fn test_lex_float() {
        let tokens = lex("3.14").unwrap();
        assert!(
            matches!(tokens[0].token, Token::FloatLit(f) if (f - std::f64::consts::PI).abs() < 0.01)
        );
    }
}
