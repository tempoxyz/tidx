use std::collections::HashSet;
use std::ops::ControlFlow;

use anyhow::{Result, anyhow};
use sqlparser::ast::{
    ArrayElemTypeDef, DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, JoinConstraint, JoinOperator, LimitClause, ObjectName, Query, SelectFlavor,
    SelectItem, SetExpr, Statement, TableFactor, TableWithJoins, Visit, Visitor,
};
use sqlparser::dialect::{Dialect, GenericDialect};
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer, Whitespace};

const POSTGRES_ALLOWED_TABLES: &[&str] = &["blocks", "txs", "logs", "receipts"];

pub(super) const MAX_QUERY_LENGTH: usize = 65_536;
const MAX_SUBQUERY_DEPTH: usize = 4;
pub const HARD_LIMIT_MAX: i64 = 10_000;

/// Validates that a SQL query is safe to execute.
///
/// Uses a reject-by-default approach: only explicitly allowed tables,
/// functions, and expression types are permitted. Everything else is rejected.
pub fn validate_query(sql: &str) -> Result<()> {
    if sql.len() > MAX_QUERY_LENGTH {
        return Err(anyhow!(
            "Query too large ({} bytes, max {})",
            sql.len(),
            MAX_QUERY_LENGTH
        ));
    }
    // The PostgreSQL wire protocol encodes statement text as a C string.
    if sql.as_bytes().contains(&0) {
        return Err(anyhow!("PostgreSQL query text cannot contain a NUL byte"));
    }
    if regex_lite::Regex::new(r"(?i)\blimit\s+all\b")
        .expect("valid LIMIT ALL regex")
        .is_match(sql)
    {
        return Err(anyhow!("LIMIT ALL is not allowed"));
    }
    let tokens = tokenize(&GenericDialect {}, sql)?;
    reject_postgres_lexer_mismatch_tokens(sql, &tokens)?;

    match parse_single_statement_from_tokens(&GenericDialect {}, tokens)? {
        Statement::Query(query) => {
            let cte_names = HashSet::new();
            validate_query_ast(&query, &cte_names, 0)?;
            validate_postgres_query_nodes(&query)
        }
        _ => Err(anyhow!("Only SELECT queries are allowed")),
    }
}

/// Parses `sql` as exactly one statement and requires the parser to consume
/// all of it.
///
/// `Parser::parse_sql` stops without an error at some keywords (a bare `END`
/// ends a statement list), so text after them would never reach the
/// validator while the caller still executes the original SQL.
pub(crate) fn parse_single_statement(dialect: &dyn Dialect, sql: &str) -> Result<Statement> {
    parse_single_statement_from_tokens(dialect, tokenize(dialect, sql)?)
}

/// Tokenizes the input as the parser does, so the tokens can be checked and
/// then parsed without tokenizing twice.
fn tokenize(dialect: &dyn Dialect, sql: &str) -> Result<Vec<TokenWithSpan>> {
    Tokenizer::new(dialect, sql)
        .tokenize_with_location()
        .map_err(|e| anyhow!("SQL parse error: {}", ParserError::from(e)))
}

/// [parse_single_statement] over tokens from [tokenize].
fn parse_single_statement_from_tokens(
    dialect: &dyn Dialect,
    tokens: Vec<TokenWithSpan>,
) -> Result<Statement> {
    let mut parser = Parser::new(dialect).with_tokens_with_locations(tokens);
    while parser.consume_token(&Token::SemiColon) {}
    if parser.peek_token().token == Token::EOF {
        return Err(anyhow!("Empty query"));
    }
    let statement = parser
        .parse_statement()
        .map_err(|e| anyhow!("SQL parse error: {e}"))?;
    let mut delimited = false;
    while parser.consume_token(&Token::SemiColon) {
        delimited = true;
    }
    match parser.peek_token().token {
        Token::EOF => Ok(statement),
        _ if delimited => Err(anyhow!("Multiple statements not allowed")),
        token => Err(anyhow!(
            "SQL parse error: unexpected '{token}' after the query"
        )),
    }
}

/// Rejects input that PostgreSQL lexes differently from the validator, for
/// callers that run a PostgreSQL query without [validate_query], e.g. on
/// ClickHouse. See [reject_postgres_lexer_mismatch_tokens].
pub(crate) fn reject_postgres_lexer_mismatches(sql: &str) -> Result<()> {
    reject_postgres_lexer_mismatch_tokens(sql, &tokenize(&GenericDialect {}, sql)?)
}

/// Rejects syntax that doesn't keep its PostgreSQL meaning when pg_clickhouse
/// translates a query over the ch.* foreign tables for ClickHouse:
///
/// - backslashes in string literals, which ClickHouse reads as escapes;
/// - line breaks in string literals, which end a ClickHouse `#` comment;
/// - the JSON types and their operators `->`, `->>`, `#>` and `#>>`, whose
///   keys pg_clickhouse writes as ClickHouse identifiers. No ch.* column is
///   JSON.
///
/// Output names never reach ClickHouse, so they can contain backslashes.
pub(crate) fn reject_foreign_table_syntax(sql: &str) -> Result<()> {
    for token in tokenize(&GenericDialect {}, sql)? {
        match token.token {
            Token::SingleQuotedString(value) if value.contains('\\') => {
                return Err(anyhow!(
                    "Backslashes are not allowed in string literals in PostgreSQL queries that read ClickHouse"
                ));
            }
            Token::SingleQuotedString(value) if value.contains(['\n', '\r']) => {
                return Err(anyhow!(
                    "Line breaks are not allowed in string literals in PostgreSQL queries that read ClickHouse"
                ));
            }
            Token::Arrow | Token::LongArrow | Token::HashArrow | Token::HashLongArrow => {
                return Err(anyhow!(
                    "JSON operators ->, ->>, #> and #>> are not allowed in PostgreSQL queries that read ClickHouse"
                ));
            }
            _ => {}
        }
    }
    let statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    let named_json = sqlparser::ast::visit_expressions(&statements, |expr| match expr {
        Expr::Cast { data_type, .. } if is_json_type(data_type) => ControlFlow::Break(()),
        Expr::TypedString(typed) if is_json_type(&typed.data_type) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if named_json.is_break() {
        return Err(anyhow!(
            "JSON types are not allowed in PostgreSQL queries that read ClickHouse"
        ));
    }
    Ok(())
}

/// Whether a cast or typed literal names json or jsonb, or an array of them.
fn is_json_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::JSON | DataType::JSONB => true,
        DataType::Custom(name, _) => name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .is_some_and(|ident| matches!(postgres_relation_key(ident).as_str(), "json" | "jsonb")),
        DataType::Array(
            ArrayElemTypeDef::AngleBracket(inner)
            | ArrayElemTypeDef::SquareBracket(inner, _)
            | ArrayElemTypeDef::Parenthesis(inner),
        ) => is_json_type(inner),
        _ => false,
    }
}

/// Accepts only tokens that [GenericDialect] and PostgreSQL lex the same way.
///
/// The validator checks the tokens it reads, while PostgreSQL runs the text
/// itself, so any token the two lexers split differently (a comment that ends
/// earlier on one side, a literal prefix one side doesn't have, a character
/// one side reads as whitespace and the other as part of a name) would run
/// unvalidated. Rather than listing known mismatches, this accepts only:
///
/// - unquoted ASCII names (`[A-Za-z_][A-Za-z0-9_$]*`) and double-quoted names,
/// - plain decimal numbers, `'...'` strings, and `B'...'` / `X'...'` bit
///   strings whose contents are bits or hex digits,
/// - `$n` placeholders (bound by the live query path),
/// - space, tab and newline, and common operators and punctuation.
///
/// Everything else is rejected, including every comment, `E'...'`, `U&'...'`,
/// `N'...'`, dollar-quoted, raw and byte strings, and token kinds a future
/// sqlparser adds. Non-ASCII and control characters other than tab, `\r` and
/// `\n` may appear only inside a quoted string or name.
fn reject_postgres_lexer_mismatch_tokens(sql: &str, tokens: &[TokenWithSpan]) -> Result<()> {
    // Characters that only a quoted string or name may hold.
    fn unusual(c: char) -> bool {
        !c.is_ascii() || (c.is_ascii_control() && !matches!(c, '\t' | '\n' | '\r'))
    }
    let mut quoted_unusual = 0usize;
    let mut previous_operator: Option<String> = None;
    let mut cursor = SourceCursor::new(sql);
    for token in tokens {
        // PostgreSQL reads a run of operator characters as one operator when
        // it holds any of ~ ! @ # % ^ & | ` ?, where sqlparser may split it
        // (`&-` is one PostgreSQL operator, two sqlparser tokens).
        // sqlparser formats `!=` as `<>`, so read how the query spells it.
        let operator = is_postgres_operator_token(&token.token).then(|| match token.token {
            Token::Neq if cursor.starts_with_at(&token.span.start, '!') => "!=".to_owned(),
            _ => token.token.to_string(),
        });
        if let (Some(prev), Some(op)) = (&previous_operator, &operator)
            && format!("{prev}{op}").contains(['~', '!', '@', '#', '%', '^', '&', '|', '`', '?'])
        {
            return Err(anyhow!(
                "Separate the operators '{prev}' and '{op}' with a space"
            ));
        }
        previous_operator = operator;
        match &token.token {
            Token::Word(word) => match word.quote_style {
                None if is_plain_postgres_name(&word.value) => {}
                Some('"') => quoted_unusual += word.value.chars().filter(|&c| unusual(c)).count(),
                _ => return Err(anyhow!("Name '{word}' is not allowed")),
            },
            Token::Number(n, false) if is_plain_postgres_number(n) => {}
            Token::SingleQuotedString(s) => {
                quoted_unusual += s.chars().filter(|&c| unusual(c)).count();
            }
            Token::SingleQuotedByteStringLiteral(bits)
                if bits.chars().all(|c| matches!(c, '0' | '1')) => {}
            Token::HexStringLiteral(hex) if hex.chars().all(|c| c.is_ascii_hexdigit()) => {}
            Token::Placeholder(p) if is_postgres_positional_param(p) => {}
            Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline) => {}
            Token::Whitespace(
                Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_),
            ) => {
                return Err(anyhow!("SQL comments are not allowed"));
            }
            Token::Comma
            | Token::Eq
            | Token::Neq
            | Token::Lt
            | Token::Gt
            | Token::LtEq
            | Token::GtEq
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::StringConcat
            | Token::LParen
            | Token::RParen
            | Token::Period
            | Token::Colon
            | Token::DoubleColon
            | Token::SemiColon
            | Token::LBracket
            | Token::RBracket
            | Token::Arrow
            | Token::LongArrow
            | Token::RArrow
            | Token::Ampersand
            | Token::Pipe
            | Token::Caret
            | Token::ShiftLeft
            | Token::ShiftRight
            | Token::Tilde
            | Token::TildeAsterisk
            | Token::ExclamationMarkTilde
            | Token::ExclamationMarkTildeAsterisk
            | Token::DoubleTilde
            | Token::ExclamationMarkDoubleTilde
            | Token::AtArrow
            | Token::ArrowAt
            | Token::Overlap
            | Token::HashArrow
            | Token::HashLongArrow
            | Token::EOF => {}
            other => return Err(anyhow!("SQL token '{other}' is not allowed")),
        }
    }
    // Every such character must sit inside a quoted string or name. Spaces
    // such as U+00A0 are whitespace to sqlparser but part of a name to
    // PostgreSQL, and leave no trace in the whitespace tokens.
    if sql.chars().filter(|&c| unusual(c)).count() != quoted_unusual {
        return Err(anyhow!(
            "Non-ASCII and control characters are only allowed inside quoted strings and names"
        ));
    }
    Ok(())
}

/// Finds the source position of token locations, which arrive in order, in one
/// forward pass over the query.
struct SourceCursor<'a> {
    sql: &'a str,
    offset: usize,
    line: u64,
    column: u64,
}

impl<'a> SourceCursor<'a> {
    fn new(sql: &'a str) -> Self {
        Self {
            sql,
            offset: 0,
            line: 1,
            column: 1,
        }
    }

    /// Whether the query has `c` at `location` (1-based line and character
    /// column). Locations must not go backwards between calls.
    fn starts_with_at(&mut self, location: &sqlparser::tokenizer::Location, c: char) -> bool {
        self.seek(location) && self.sql[self.offset..].starts_with(c)
    }

    /// The query text between two locations, as written (before sqlparser
    /// decodes escapes). Locations must not go backwards between calls.
    fn source_between(
        &mut self,
        start: &sqlparser::tokenizer::Location,
        end: &sqlparser::tokenizer::Location,
    ) -> &'a str {
        self.seek(start);
        let from = self.offset;
        self.seek(end);
        &self.sql[from..self.offset]
    }

    /// Moves to `location`, returning whether the query reaches it.
    fn seek(&mut self, location: &sqlparser::tokenizer::Location) -> bool {
        while (self.line, self.column) < (location.line, location.column) {
            let Some(next) = self.sql[self.offset..].chars().next() else {
                return false;
            };
            self.offset += next.len_utf8();
            if next == '\n' {
                self.line += 1;
                self.column = 1;
            } else {
                self.column += 1;
            }
        }
        (self.line, self.column) == (location.line, location.column)
    }
}

/// Allowed tokens that PostgreSQL lexes as (part of) an operator.
fn is_postgres_operator_token(token: &Token) -> bool {
    matches!(
        token,
        Token::Eq
            | Token::Neq
            | Token::Lt
            | Token::Gt
            | Token::LtEq
            | Token::GtEq
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::StringConcat
            | Token::Arrow
            | Token::LongArrow
            | Token::RArrow
            | Token::Ampersand
            | Token::Pipe
            | Token::Caret
            | Token::ShiftLeft
            | Token::ShiftRight
            | Token::Tilde
            | Token::TildeAsterisk
            | Token::ExclamationMarkTilde
            | Token::ExclamationMarkTildeAsterisk
            | Token::DoubleTilde
            | Token::ExclamationMarkDoubleTilde
            | Token::AtArrow
            | Token::ArrowAt
            | Token::Overlap
            | Token::HashArrow
            | Token::HashLongArrow
    )
}

/// An unquoted name PostgreSQL reads as the same one name sqlparser does:
/// sqlparser also accepts `#`, `@` and non-ASCII letters in names, which
/// PostgreSQL reads as operators or as part of a longer name.
fn is_plain_postgres_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// A decimal number PostgreSQL reads as the same single number.
fn is_plain_postgres_number(n: &str) -> bool {
    !n.is_empty()
        && n.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
}

/// Returns true only for PostgreSQL numeric positional parameters (`$1`, `$2`, ...).
///
/// PostgreSQL dollar-quote tags cannot start with a digit, so `$1` cannot glue
/// into a dollar-quoted string delimiter.
fn is_postgres_positional_param(placeholder: &str) -> bool {
    placeholder.strip_prefix('$').is_some_and(|digits| {
        !digits.is_empty() && !digits.starts_with('0') && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Accepts only tokens that [ClickHouseDialect] and ClickHouse lex the same
/// way, as [reject_postgres_lexer_mismatch_tokens] does for PostgreSQL.
///
/// ClickHouse runs the query text, so it accepts only:
///
/// - unquoted ASCII names, and `"..."` or backtick names,
/// - plain decimal numbers, `0x` hex numbers, `X'...'` hex strings and
///   `'...'` strings,
/// - space, tab and newline, and common operators and punctuation.
///
/// Everything else is rejected, including every comment (`--`, `/* */` and
/// ClickHouse's `#`), heredocs, `{name:Type}` and `?` parameters, and
/// literals sqlparser splits where ClickHouse reads one token, such as
/// `0b101` or `b'01'`. Non-ASCII and control characters other than tab,
/// `\r` and `\n` may appear only inside a quoted string or name.
///
/// [ClickHouseDialect]: sqlparser::dialect::ClickHouseDialect
fn reject_clickhouse_lexer_mismatch_tokens(sql: &str, tokens: &[TokenWithSpan]) -> Result<()> {
    fn unusual(c: char) -> bool {
        !c.is_ascii() || (c.is_ascii_control() && !matches!(c, '\t' | '\n' | '\r'))
    }
    // A name, number or string. ClickHouse never reads two of them as two
    // tokens without whitespace or punctuation between them, where sqlparser
    // splits `0b101` into `0` and `b101`.
    fn is_atom(token: &Token) -> bool {
        matches!(
            token,
            Token::Word(_)
                | Token::Number(..)
                | Token::SingleQuotedString(_)
                | Token::HexStringLiteral(_)
        )
    }
    let mut quoted_unusual = 0usize;
    let mut previous: Option<&Token> = None;
    let mut cursor = SourceCursor::new(sql);
    for TokenWithSpan { token, span } in tokens {
        // Count characters as the query writes them: sqlparser decodes
        // escapes such as '\0' into control characters the text doesn't hold.
        let mut count_quoted = || {
            quoted_unusual += cursor
                .source_between(&span.start, &span.end)
                .chars()
                .filter(|&c| unusual(c))
                .count();
        };
        if previous.is_some_and(is_atom) && is_atom(token) {
            return Err(anyhow!(
                "Separate '{}' and '{token}' with a space",
                previous.expect("checked above")
            ));
        }
        match token {
            Token::Word(word) => match word.quote_style {
                None if is_plain_clickhouse_name(&word.value) => {}
                Some('"' | '`') => count_quoted(),
                _ => return Err(anyhow!("Name '{word}' is not allowed")),
            },
            Token::Number(n, false) if is_plain_clickhouse_number(n) => {}
            Token::SingleQuotedString(_) => count_quoted(),
            Token::HexStringLiteral(hex) if hex.chars().all(|c| c.is_ascii_hexdigit()) => {}
            Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline) => {}
            Token::Whitespace(
                Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_),
            ) => {
                return Err(anyhow!("SQL comments are not allowed"));
            }
            Token::Comma
            | Token::Eq
            | Token::DoubleEq
            | Token::Neq
            | Token::Lt
            | Token::Gt
            | Token::LtEq
            | Token::GtEq
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::StringConcat
            | Token::LParen
            | Token::RParen
            | Token::Period
            | Token::DoubleColon
            | Token::SemiColon
            | Token::LBracket
            | Token::RBracket
            | Token::EOF => {}
            other => return Err(anyhow!("SQL token '{other}' is not allowed")),
        }
        previous = (!matches!(token, Token::Whitespace(_))).then_some(token);
    }
    // ClickHouse reads bytes past ASCII as part of a name, sqlparser as
    // separate characters: each must sit inside a quoted string or name.
    if sql.chars().filter(|&c| unusual(c)).count() != quoted_unusual {
        return Err(anyhow!(
            "Non-ASCII and control characters are only allowed inside quoted strings and names"
        ));
    }
    Ok(())
}

/// An unquoted name ClickHouse reads as the same one name sqlparser does.
fn is_plain_clickhouse_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A decimal number ClickHouse reads as the same single number. sqlparser
/// accepts `1_000`, which ClickHouse does not.
fn is_plain_clickhouse_number(n: &str) -> bool {
    !n.is_empty()
        && n.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
}

/// Validates that a ClickHouse user query is safe to execute.
///
/// This path is deny-list oriented because ClickHouse analytics commonly use
/// engine-specific scalar functions, but table functions, system catalogs, and
/// multi-statement/non-SELECT queries are never needed for public queries.
pub fn validate_clickhouse_query(sql: &str) -> Result<()> {
    if sql.len() > MAX_QUERY_LENGTH {
        return Err(anyhow!(
            "Query too large ({} bytes, max {})",
            sql.len(),
            MAX_QUERY_LENGTH
        ));
    }
    if regex_lite::Regex::new(r"(?i)\blimit\s+all\b")
        .expect("valid LIMIT ALL regex")
        .is_match(sql)
    {
        return Err(anyhow!("LIMIT ALL is not allowed"));
    }

    let dialect = sqlparser::dialect::ClickHouseDialect {};
    let tokens = tokenize(&dialect, sql)?;
    reject_backslash_identifier_tokens(&tokens)?;
    reject_clickhouse_lexer_mismatch_tokens(sql, &tokens)?;

    match parse_single_statement_from_tokens(&dialect, tokens)? {
        Statement::Query(query) => {
            let cte_names = HashSet::new();
            validate_clickhouse_query_ast(&query, &cte_names, 0)?;
            validate_clickhouse_query_nodes(&query)
        }
        _ => Err(anyhow!("Only SELECT queries are allowed")),
    }
}

/// Rejects quoted identifiers that contain a backslash.
///
/// ClickHouse reads a backslash inside a quoted identifier as an escape, while
/// the parser keeps it as a plain character. The two would then disagree on
/// where the identifier ends and what it names, so the validator would check
/// a different query from the one ClickHouse runs. Table, column and function
/// names never need a backslash.
pub(crate) fn reject_clickhouse_backslash_identifiers(sql: &str) -> Result<()> {
    if !sql.contains('\\') {
        return Ok(());
    }
    reject_backslash_identifier_tokens(&tokenize(&sqlparser::dialect::ClickHouseDialect {}, sql)?)
}

fn reject_backslash_identifier_tokens(tokens: &[TokenWithSpan]) -> Result<()> {
    for token in tokens {
        if let Token::Word(word) = &token.token
            && word.quote_style.is_some()
            && word.value.contains('\\')
        {
            return Err(anyhow!("Backslashes are not allowed in quoted identifiers"));
        }
    }
    Ok(())
}

/// Rejects the unquoted session keywords PostgreSQL evaluates to a session
/// value (current_user, user, ...). Queries sent with the postgres engine can
/// run natively on ClickHouse, where only [validate_clickhouse_query] applies
/// and these words are plain identifiers, so that path calls this to keep
/// PostgreSQL semantics. Native ClickHouse queries keep bare names as columns.
pub fn reject_postgres_session_keywords(sql: &str) -> Result<()> {
    use sqlparser::ast::Visit;
    use std::ops::ControlFlow;

    for dialect in [
        &GenericDialect {} as &dyn sqlparser::dialect::Dialect,
        &sqlparser::dialect::ClickHouseDialect {},
    ] {
        // Unparseable SQL is rejected by the full validators.
        let Ok(statements) = Parser::parse_sql(dialect, sql) else {
            continue;
        };
        let found = statements.visit(&mut SessionKeywordVisitor);
        if let ControlFlow::Break(keyword) = found {
            return Err(anyhow!("Function '{keyword}' is not allowed"));
        }
    }
    Ok(())
}

struct SessionKeywordVisitor;

impl sqlparser::ast::Visitor for SessionKeywordVisitor {
    type Break = String;

    fn pre_visit_expr(&mut self, expr: &Expr) -> std::ops::ControlFlow<String> {
        if let Expr::Identifier(ident) = expr
            && ident.quote_style.is_none()
        {
            let name = ident.value.to_lowercase();
            if POSTGRES_SESSION_KEYWORDS.contains(&name.as_str()) {
                return std::ops::ControlFlow::Break(name);
            }
        }
        std::ops::ControlFlow::Continue(())
    }
}

fn validate_query_ast(query: &Query, cte_names: &HashSet<String>, depth: usize) -> Result<()> {
    if depth > MAX_SUBQUERY_DEPTH {
        return Err(anyhow!(
            "Subquery nesting too deep (max {} levels)",
            MAX_SUBQUERY_DEPTH
        ));
    }

    // Block recursive CTEs (can cause endless loops / resource exhaustion)
    if let Some(with) = &query.with {
        if with.recursive {
            return Err(anyhow!("Recursive CTEs are not allowed"));
        }
    }

    // Block FOR UPDATE / FOR SHARE locking clauses
    if !query.locks.is_empty() {
        return Err(anyhow!(
            "Locking clauses (FOR UPDATE/SHARE) are not allowed"
        ));
    }

    // Block FETCH clause (alternative to LIMIT, could bypass cap)
    if query.fetch.is_some() {
        return Err(anyhow!("FETCH clause is not allowed, use LIMIT instead"));
    }

    // Other dialects' trailing clauses carry expressions the walk below
    // would not see.
    if query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(anyhow!("Unsupported query clause"));
    }

    let mut all_cte_names = cte_names.clone();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            if cte.from.is_some() {
                return Err(anyhow!("FROM before SELECT is not allowed after WITH"));
            }
            reject_reserved_keyword_ident(&cte.alias.name)?;
            validate_query_ast(&cte.query, &all_cte_names, depth + 1)?;
            all_cte_names.insert(postgres_relation_key(&cte.alias.name));
        }
    }

    validate_set_expr(&query.body, &all_cte_names, depth)?;

    // Validate ORDER BY expressions
    if let Some(order_by) = &query.order_by {
        if order_by.interpolate.is_some() {
            return Err(anyhow!("ORDER BY INTERPOLATE is not allowed"));
        }
        match &order_by.kind {
            sqlparser::ast::OrderByKind::Expressions(exprs) => {
                for order_expr in exprs {
                    validate_order_by_expr(order_expr, &all_cte_names, depth)?;
                }
            }
            sqlparser::ast::OrderByKind::All(_) => {}
        }
    }

    validate_limit_clause(query.limit_clause.as_ref(), true)?;

    Ok(())
}

fn validate_limit_clause(limit_clause: Option<&LimitClause>, reject_limit_by: bool) -> Result<()> {
    if let Some(limit_clause) = limit_clause {
        match limit_clause {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                if let Some(limit_expr) = limit {
                    validate_limit_expr(limit_expr, "LIMIT")?;
                } else {
                    return Err(anyhow!("LIMIT ALL is not allowed"));
                }
                if let Some(offset) = offset {
                    validate_limit_expr(&offset.value, "OFFSET")?;
                }
                if reject_limit_by && !limit_by.is_empty() {
                    return Err(anyhow!("LIMIT BY is not allowed"));
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                validate_limit_expr(offset, "OFFSET")?;
                validate_limit_expr(limit, "LIMIT")?;
            }
        }
    }

    Ok(())
}

fn validate_limit_expr(expr: &Expr, context: &str) -> Result<()> {
    match expr {
        Expr::Value(v) => {
            let val = &v.value;
            match val {
                sqlparser::ast::Value::Number(n, _) => {
                    if let Ok(num) = n.parse::<i64>() {
                        if num < 0 {
                            return Err(anyhow!("{context} must not be negative"));
                        }
                        if num > HARD_LIMIT_MAX {
                            return Err(anyhow!(
                                "{context} value {num} exceeds maximum ({HARD_LIMIT_MAX})"
                            ));
                        }
                        Ok(())
                    } else {
                        Err(anyhow!("{context} must be a valid integer"))
                    }
                }
                sqlparser::ast::Value::Null => Err(anyhow!("{context} NULL is not allowed")),
                _ => Err(anyhow!("{context} must be a numeric literal")),
            }
        }
        _ => Err(anyhow!("{context} must be a numeric literal")),
    }
}

const CLICKHOUSE_BLOCKED_SCHEMAS: &[&str] = &["system", "information_schema"];
/// Functions a ClickHouse user query must not call. Entries are lowercase because
/// the called name is lowercased before the lookup.
const CLICKHOUSE_DANGEROUS_FUNCTIONS: &[&str] = &[
    "url",
    "urlcluster",
    "file",
    "s3",
    "s3cluster",
    "remote",
    "remotesecure",
    "mysql",
    "postgresql",
    "jdbc",
    "odbc",
    "hdfs",
    "hdfscluster",
    "mongodb",
    "redis",
    // Object storage.
    "gcs",
    "cosn",
    "oss",
    "azureblobstorage",
    "azureblobstoragecluster",
    // Data lakes.
    "iceberg",
    "icebergs3",
    "icebergazure",
    "iceberghdfs",
    "iceberglocal",
    "icebergcluster",
    "icebergs3cluster",
    "icebergazurecluster",
    "iceberghdfscluster",
    "iceberglocalcluster",
    "deltalake",
    "deltalakes3",
    "deltalakeazure",
    "deltalakelocal",
    "deltalakecluster",
    "deltalakes3cluster",
    "deltalakeazurecluster",
    "hudi",
    "hudicluster",
    "paimon",
    "paimons3",
    "paimonazure",
    "paimonhdfs",
    "paimonlocal",
    "paimoncluster",
    "paimons3cluster",
    "paimonazurecluster",
    "paimonhdfscluster",
    // Other servers and external services.
    "cluster",
    "clusterallreplicas",
    "traceview",
    "hive",
    "ytsaurus",
    "bigquery",
    "arrowflight",
    // Local files and programs.
    "filecluster",
    "filesystem",
    "sqlite",
    "executable",
    // Runs its argument as a query, which this validator never sees.
    "eval",
    // Take an aggregate function name as a string argument.
    "arrayreduce",
    "arrayreduceinranges",
    "initializeaggregation",
    // Scalar functions with network or file access.
    "hascolumnintable",
    "catboostevaluate",
    "generateserialid",
    "aiclassify",
    "aiembed",
    "aiextract",
    "aifilter",
    "aigenerate",
    "airedact",
    "aisimilarity",
    "aitranslate",
    // Resource exhaustion.
    "repeat",
    "sleep",
    "sleepeachrow",
    // IN as a function: its second argument can name a table.
    "in",
    "notin",
    "globalin",
    "globalnotin",
    "nullin",
    "notnullin",
    "globalnullin",
    "globalnotnullin",
    "inignoreset",
    "notinignoreset",
    "nullinignoreset",
    "notnullinignoreset",
    "globalinignoreset",
    "globalnotinignoreset",
    "globalnullinignoreset",
    "globalnotnullinignoreset",
    // Server, session and deployment introspection.
    "hostname",
    "fqdn",
    "fullhostname",
    "serveruuid",
    "version",
    "revision",
    "buildid",
    "uptime",
    "displayname",
    "getoskernelversion",
    "tcpport",
    "getserverport",
    "getmacro",
    "getsetting",
    "getsettingordefault",
    "getserversetting",
    "getmergetreesetting",
    "currentuser",
    "current_user",
    "user",
    "session_user",
    "authenticateduser",
    "authenticated_user",
    "currentdatabase",
    "current_database",
    "database",
    "schema",
    "currentschemas",
    "current_schemas",
    "currentroles",
    "enabledroles",
    "defaultroles",
    "currentprofiles",
    "enabledprofiles",
    "defaultprofiles",
    "queryid",
    "query_id",
    "initialqueryid",
    "initial_query_id",
    "initialquerystarttime",
    "initial_query_start_time",
    "servertimezone",
    "server_timezone",
    "connectionid",
    "connection_id",
    "getclienthttpheader",
    "shardnum",
    "shardcount",
    "zookeepersessionuptime",
    "filesystemavailable",
    "filesystemcapacity",
    "filesystemunreserved",
    "transactionid",
    "transactionlatestsnapshot",
    "transactionoldestsnapshot",
];

fn validate_clickhouse_query_ast(
    query: &Query,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    if depth > MAX_SUBQUERY_DEPTH {
        return Err(anyhow!(
            "Subquery nesting too deep (max {} levels)",
            MAX_SUBQUERY_DEPTH
        ));
    }

    // tidx chooses the settings and output format of every request itself;
    // a SETTINGS or FORMAT clause at any depth would let the query change
    // them, including how ClickHouse resolves the names this walk checks.
    if query.fetch.is_some()
        || !query.locks.is_empty()
        || !query.pipe_operators.is_empty()
        || query.settings.is_some()
        || query.format_clause.is_some()
    {
        return Err(anyhow!("Unsupported query clause"));
    }

    let mut all_cte_names = cte_names.clone();
    if let Some(with) = &query.with {
        if with.recursive {
            return Err(anyhow!("Recursive CTEs are not allowed"));
        }
        for cte in &with.cte_tables {
            // `WITH x AS (...) FROM t SELECT ...` keeps `t` here, outside the FROM clause.
            if cte.from.is_some() {
                return Err(anyhow!("FROM before SELECT is not allowed after WITH"));
            }
            reject_reserved_keyword_ident(&cte.alias.name)?;
            validate_clickhouse_query_ast(&cte.query, &all_cte_names, depth + 1)?;
            // ClickHouse resolves identifiers case-sensitively, quoted or not.
            all_cte_names.insert(cte.alias.name.value.clone());
        }
    }

    validate_clickhouse_set_expr(&query.body, &all_cte_names, depth)?;

    if let Some(order_by) = &query.order_by {
        if let sqlparser::ast::OrderByKind::Expressions(exprs) = &order_by.kind {
            for order_expr in exprs {
                validate_clickhouse_order_by_expr(order_expr, &all_cte_names, depth)?;
            }
        }
        if let Some(sqlparser::ast::Interpolate { exprs: Some(exprs) }) = &order_by.interpolate {
            for interpolate in exprs {
                if let Some(expr) = &interpolate.expr {
                    validate_clickhouse_expr(expr, &all_cte_names, depth)?;
                }
            }
        }
    }

    validate_limit_clause(query.limit_clause.as_ref(), false)?;
    if let Some(LimitClause::LimitOffset { limit_by, .. }) = query.limit_clause.as_ref() {
        for expr in limit_by {
            validate_clickhouse_expr(expr, &all_cte_names, depth)?;
        }
    }

    Ok(())
}

fn validate_clickhouse_set_expr(
    set_expr: &SetExpr,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match set_expr {
        SetExpr::Select(select) => {
            if select.into.is_some() {
                return Err(anyhow!("SELECT INTO is not allowed"));
            }
            if select.top.is_some() {
                return Err(anyhow!("TOP clause is not allowed, use LIMIT instead"));
            }
            // ClickHouse has none of these clauses, but the parser accepts the Hive ones
            // for every dialect.
            if !select.lateral_views.is_empty()
                || !select.cluster_by.is_empty()
                || !select.distribute_by.is_empty()
                || !select.sort_by.is_empty()
                || select.connect_by.is_some()
            {
                return Err(anyhow!("Unsupported SELECT clause"));
            }
            if let Some(sqlparser::ast::Distinct::On(exprs)) = &select.distinct {
                for expr in exprs {
                    validate_clickhouse_expr(expr, cte_names, depth)?;
                }
            }
            for table in &select.from {
                validate_clickhouse_table_with_joins(table, cte_names, depth)?;
            }
            for item in &select.projection {
                match item {
                    sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                        validate_clickhouse_expr(expr, cte_names, depth)?;
                    }
                    sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => {
                        reject_clickhouse_trailing_clause_operand(expr)?;
                        validate_clickhouse_expr(expr, cte_names, depth)?;
                    }
                    sqlparser::ast::SelectItem::Wildcard(options) => {
                        validate_clickhouse_wildcard_options(options)?;
                    }
                    sqlparser::ast::SelectItem::QualifiedWildcard(kind, options) => {
                        match kind {
                            sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                                reject_reserved_keyword_object_name(name)?;
                            }
                            sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                                validate_clickhouse_expr(expr, cte_names, depth)?;
                            }
                        }
                        validate_clickhouse_wildcard_options(options)?;
                    }
                }
            }
            if let Some(selection) = &select.selection {
                validate_clickhouse_expr(selection, cte_names, depth)?;
            }
            if let Some(prewhere) = &select.prewhere {
                validate_clickhouse_expr(prewhere, cte_names, depth)?;
            }
            if let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
                for expr in exprs {
                    validate_clickhouse_expr(expr, cte_names, depth)?;
                }
            }
            let (sqlparser::ast::GroupByExpr::All(modifiers)
            | sqlparser::ast::GroupByExpr::Expressions(_, modifiers)) = &select.group_by;
            for modifier in modifiers {
                match modifier {
                    sqlparser::ast::GroupByWithModifier::Rollup
                    | sqlparser::ast::GroupByWithModifier::Cube
                    | sqlparser::ast::GroupByWithModifier::Totals => {}
                    sqlparser::ast::GroupByWithModifier::GroupingSets(expr) => {
                        validate_clickhouse_expr(expr, cte_names, depth)?;
                    }
                }
            }
            if let Some(having) = &select.having {
                validate_clickhouse_expr(having, cte_names, depth)?;
            }
            for window in &select.named_window {
                validate_clickhouse_named_window(window, cte_names, depth)?;
            }
            if let Some(qualify) = &select.qualify {
                validate_clickhouse_expr(qualify, cte_names, depth)?;
            }
            Ok(())
        }
        SetExpr::Query(query) => validate_clickhouse_query_ast(query, cte_names, depth + 1),
        SetExpr::SetOperation { left, right, .. } => {
            validate_clickhouse_set_expr(left, cte_names, depth + 1)?;
            validate_clickhouse_set_expr(right, cte_names, depth + 1)
        }
        SetExpr::Values(values) => {
            for row in &values.rows {
                for expr in row {
                    validate_clickhouse_expr(expr, cte_names, depth)?;
                }
            }
            Ok(())
        }
        _ => Err(anyhow!("Only SELECT queries are allowed")),
    }
}

fn validate_clickhouse_wildcard_options(
    options: &sqlparser::ast::WildcardAdditionalOptions,
) -> Result<()> {
    if options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
    {
        return Err(anyhow!("Wildcard options are not allowed"));
    }
    Ok(())
}

fn validate_clickhouse_table_with_joins(
    table: &TableWithJoins,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    validate_clickhouse_table_factor(&table.relation, cte_names, depth)?;
    for join in &table.joins {
        validate_clickhouse_table_factor(&join.relation, cte_names, depth)?;
        let constraint = match &join.join_operator {
            sqlparser::ast::JoinOperator::Join(constraint)
            | sqlparser::ast::JoinOperator::Inner(constraint)
            | sqlparser::ast::JoinOperator::Left(constraint)
            | sqlparser::ast::JoinOperator::LeftOuter(constraint)
            | sqlparser::ast::JoinOperator::Right(constraint)
            | sqlparser::ast::JoinOperator::RightOuter(constraint)
            | sqlparser::ast::JoinOperator::FullOuter(constraint)
            | sqlparser::ast::JoinOperator::CrossJoin(constraint)
            | sqlparser::ast::JoinOperator::Semi(constraint)
            | sqlparser::ast::JoinOperator::LeftSemi(constraint)
            | sqlparser::ast::JoinOperator::RightSemi(constraint)
            | sqlparser::ast::JoinOperator::Anti(constraint)
            | sqlparser::ast::JoinOperator::LeftAnti(constraint)
            | sqlparser::ast::JoinOperator::RightAnti(constraint) => constraint,
            sqlparser::ast::JoinOperator::AsOf {
                match_condition,
                constraint,
            } => {
                validate_clickhouse_expr(match_condition, cte_names, depth)?;
                constraint
            }
            sqlparser::ast::JoinOperator::CrossApply
            | sqlparser::ast::JoinOperator::OuterApply
            | sqlparser::ast::JoinOperator::StraightJoin(_) => {
                return Err(anyhow!("Unsupported join type"));
            }
        };
        match constraint {
            sqlparser::ast::JoinConstraint::On(expr) => {
                validate_clickhouse_expr(expr, cte_names, depth)?;
            }
            sqlparser::ast::JoinConstraint::Using(_)
            | sqlparser::ast::JoinConstraint::Natural
            | sqlparser::ast::JoinConstraint::None => {}
        }
    }
    Ok(())
}

fn validate_clickhouse_table_factor(
    factor: &TableFactor,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match factor {
        TableFactor::Table {
            name,
            args,
            sample,
            with_ordinality,
            with_hints,
            version,
            partitions,
            json_path,
            index_hints,
            alias: _,
        } => {
            if args.is_some() || sample.is_some() || *with_ordinality {
                return Err(anyhow!("Table functions are not allowed"));
            }
            if !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || !index_hints.is_empty()
            {
                return Err(anyhow!("Unsupported table modifier"));
            }
            validate_clickhouse_table_name(name, cte_names)
        }
        TableFactor::Derived { subquery, .. } => {
            validate_clickhouse_query_ast(subquery, cte_names, depth + 1)
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => validate_clickhouse_table_with_joins(table_with_joins, cte_names, depth),
        TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {
            Err(anyhow!("Table functions are not allowed"))
        }
        _ => Err(anyhow!("Unsupported FROM clause type")),
    }
}

fn validate_clickhouse_table_name(name: &ObjectName, cte_names: &HashSet<String>) -> Result<()> {
    reject_reserved_keyword_object_name(name)?;

    let parts: Vec<String> = name
        .0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.to_lowercase())
                .ok_or_else(|| anyhow!("Unsupported table identifier"))
        })
        .collect::<Result<_>>()?;

    if parts.len() > 1 && CLICKHOUSE_BLOCKED_SCHEMAS.contains(&parts[0].as_str()) {
        return Err(anyhow!(
            "Access to ClickHouse system schema '{}' is not allowed",
            parts[0]
        ));
    }

    // Match relations by the exact name ClickHouse resolves, which is
    // case-sensitive: a lowercased CTE name must not stand in for a table.
    let exact_name = name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.clone())
        .unwrap_or_default();
    let bare_name = parts.last().cloned().unwrap_or_default();
    if parts.len() == 1 && crate::clickhouse_schema::is_public_query_table(&exact_name) {
        return Ok(());
    }
    if parts.len() == 1 && cte_names.contains(&exact_name) {
        return Ok(());
    }

    Err(anyhow!("Access to table '{bare_name}' is not allowed"))
}

fn validate_clickhouse_expr(expr: &Expr, cte_names: &HashSet<String>, depth: usize) -> Result<()> {
    match expr {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::TypedString(_)
        | Expr::Wildcard(_) => Ok(()),
        Expr::QualifiedWildcard(name, _) => reject_reserved_keyword_object_name(name),
        Expr::Function(func) => validate_clickhouse_function(func, cte_names, depth),
        Expr::Subquery(query) => validate_clickhouse_query_ast(query, cte_names, depth + 1),
        Expr::InSubquery { expr, subquery, .. } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            validate_clickhouse_query_ast(subquery, cte_names, depth + 1)
        }
        Expr::Exists { subquery, .. } => {
            validate_clickhouse_query_ast(subquery, cte_names, depth + 1)
        }
        Expr::BinaryOp { left, op, right } => {
            reject_unsupported_clickhouse_binary_op(op)?;
            validate_clickhouse_expr(left, cte_names, depth)?;
            validate_clickhouse_expr(right, cte_names, depth)
        }
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Cast { expr, .. } => {
            validate_clickhouse_expr(expr, cte_names, depth)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            validate_clickhouse_expr(low, cte_names, depth)?;
            validate_clickhouse_expr(high, cte_names, depth)
        }
        Expr::InList { expr, list, .. } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            // ClickHouse reads a lone identifier on the right side of IN as a table name.
            if let [item] = list.as_slice() {
                let mut item = item;
                while let Expr::Nested(inner) = item {
                    item = inner;
                }
                if matches!(item, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    return Err(anyhow!(
                        "IN with a single identifier is not allowed, use = or a subquery"
                    ));
                }
            }
            for item in list {
                validate_clickhouse_expr(item, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(operand) = operand {
                validate_clickhouse_expr(operand, cte_names, depth)?;
            }
            for case_when in conditions {
                validate_clickhouse_expr(&case_when.condition, cte_names, depth)?;
                validate_clickhouse_expr(&case_when.result, cte_names, depth)?;
            }
            if let Some(else_result) = else_result {
                validate_clickhouse_expr(else_result, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            validate_clickhouse_expr(pattern, cte_names, depth)
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            if let Some(from) = substring_from {
                validate_clickhouse_expr(from, cte_names, depth)?;
            }
            if let Some(for_expr) = substring_for {
                validate_clickhouse_expr(for_expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            validate_clickhouse_expr(expr, cte_names, depth)?;
            if let Some(trim_what) = trim_what {
                validate_clickhouse_expr(trim_what, cte_names, depth)?;
            }
            for expr in trim_characters.iter().flatten() {
                validate_clickhouse_expr(expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Extract { field, expr, .. } => {
            if let sqlparser::ast::DateTimeField::Custom(ident) = field {
                reject_reserved_keyword_ident(ident)?;
            }
            validate_clickhouse_expr(expr, cte_names, depth)
        }
        Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
            validate_clickhouse_expr(expr, cte_names, depth)
        }
        Expr::Collate { expr, collation } => {
            reject_clickhouse_clause_keyword_object_name(collation)?;
            validate_clickhouse_expr(expr, cte_names, depth)
        }
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => validate_clickhouse_expr(expr, cte_names, depth),
        Expr::Tuple(exprs) => {
            for expr in exprs {
                validate_clickhouse_expr(expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Array(arr) => {
            for expr in &arr.elem {
                validate_clickhouse_expr(expr, cte_names, depth)?;
            }
            Ok(())
        }
        _ => Err(anyhow!("Unsupported expression type")),
    }
}

fn validate_clickhouse_function(
    func: &Function,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    validate_clickhouse_function_name(func)?;

    // Parametric functions, e.g. `quantile(0.5)(x)`, carry a second argument list.
    for arguments in [&func.parameters, &func.args] {
        let arg_list = match arguments {
            FunctionArguments::None => continue,
            FunctionArguments::Subquery(query) => {
                validate_clickhouse_query_ast(query, cte_names, depth + 1)?;
                continue;
            }
            FunctionArguments::List(arg_list) => arg_list,
        };
        for arg in &arg_list.args {
            let arg = match arg {
                FunctionArg::Unnamed(arg) | FunctionArg::Named { arg, .. } => arg,
                FunctionArg::ExprNamed { name, arg, .. } => {
                    validate_clickhouse_expr(name, cte_names, depth)?;
                    arg
                }
            };
            match arg {
                FunctionArgExpr::Expr(expr) => validate_clickhouse_expr(expr, cte_names, depth)?,
                FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_) => {}
            }
        }
        for clause in &arg_list.clauses {
            match clause {
                sqlparser::ast::FunctionArgumentClause::OrderBy(order_by) => {
                    for order_expr in order_by {
                        validate_clickhouse_order_by_expr(order_expr, cte_names, depth)?;
                    }
                }
                sqlparser::ast::FunctionArgumentClause::Limit(expr) => {
                    validate_limit_expr(expr, "FUNCTION LIMIT")?;
                }
                sqlparser::ast::FunctionArgumentClause::Having(bound) => {
                    validate_clickhouse_expr(&bound.1, cte_names, depth)?;
                }
                sqlparser::ast::FunctionArgumentClause::IgnoreOrRespectNulls(_) => {}
                _ => return Err(anyhow!("Unsupported function clause")),
            }
        }
    }

    if let Some(filter) = &func.filter {
        validate_clickhouse_expr(filter, cte_names, depth)?;
    }
    for order_expr in &func.within_group {
        validate_clickhouse_order_by_expr(order_expr, cte_names, depth)?;
    }
    match &func.over {
        Some(sqlparser::ast::WindowType::WindowSpec(spec)) => {
            if let Some(name) = &spec.window_name {
                reject_clickhouse_clause_keyword_ident(name)?;
            }
            validate_clickhouse_window_spec(spec, cte_names, depth)?;
        }
        Some(sqlparser::ast::WindowType::NamedWindow(ident)) => {
            reject_clickhouse_clause_keyword_ident(ident)?;
        }
        None => {}
    }

    Ok(())
}

fn validate_clickhouse_function_name(func: &Function) -> Result<()> {
    let parts: Vec<String> = func
        .name
        .0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.to_lowercase())
                .ok_or_else(|| anyhow!("Unsupported function identifier"))
        })
        .collect::<Result<_>>()?;
    let bare_name = parts.last().map(String::as_str).unwrap_or_default();
    if CLICKHOUSE_DANGEROUS_FUNCTIONS.contains(&bare_name) {
        return Err(anyhow!("Function '{}' is not allowed", func.name));
    }
    Ok(())
}

fn validate_clickhouse_named_window(
    window: &sqlparser::ast::NamedWindowDefinition,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    reject_reserved_keyword_ident(&window.0)?;
    match &window.1 {
        sqlparser::ast::NamedWindowExpr::NamedWindow(ident) => reject_reserved_keyword_ident(ident),
        sqlparser::ast::NamedWindowExpr::WindowSpec(spec) => {
            validate_clickhouse_window_spec(spec, cte_names, depth)
        }
    }
}

fn validate_clickhouse_window_spec(
    spec: &sqlparser::ast::WindowSpec,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    for expr in &spec.partition_by {
        validate_clickhouse_expr(expr, cte_names, depth)?;
    }
    for order_expr in &spec.order_by {
        validate_clickhouse_order_by_expr(order_expr, cte_names, depth)?;
    }
    if let Some(frame) = &spec.window_frame {
        validate_clickhouse_window_frame_bound(&frame.start_bound, cte_names, depth)?;
        if let Some(end_bound) = &frame.end_bound {
            validate_clickhouse_window_frame_bound(end_bound, cte_names, depth)?;
        }
    }
    Ok(())
}

fn validate_clickhouse_window_frame_bound(
    bound: &sqlparser::ast::WindowFrameBound,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match bound {
        sqlparser::ast::WindowFrameBound::CurrentRow
        | sqlparser::ast::WindowFrameBound::Preceding(None)
        | sqlparser::ast::WindowFrameBound::Following(None) => Ok(()),
        sqlparser::ast::WindowFrameBound::Preceding(Some(expr))
        | sqlparser::ast::WindowFrameBound::Following(Some(expr)) => {
            validate_clickhouse_expr(expr, cte_names, depth)
        }
    }
}

fn validate_clickhouse_order_by_expr(
    order_expr: &sqlparser::ast::OrderByExpr,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    validate_clickhouse_expr(&order_expr.expr, cte_names, depth)?;
    if let Some(sqlparser::ast::WithFill { from, to, step }) = &order_expr.with_fill {
        for expr in [from, to, step].into_iter().flatten() {
            validate_clickhouse_expr(expr, cte_names, depth)?;
        }
    }
    Ok(())
}

/// Second pass over every node of the statement. The walk above enforces the
/// detailed rules; this pass guarantees that a field the walk does not know
/// about cannot hide a denied function or a table outside the allowlist.
fn validate_clickhouse_query_nodes(query: &Query) -> Result<()> {
    let mut visitor = ClickHouseNodeValidator {
        cte_names: HashSet::new(),
    };
    match query.visit(&mut visitor) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

struct ClickHouseNodeValidator {
    /// CTE names of the whole statement. The scoped check stays in the walk.
    cte_names: HashSet<String>,
}

impl Visitor for ClickHouseNodeValidator {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        // The walk rejects these too, but only on the queries it reaches.
        if query.settings.is_some() || query.format_clause.is_some() {
            return ControlFlow::Break(anyhow!("Unsupported query clause"));
        }
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                // A table named this way never shows up as a table factor.
                if cte.from.is_some() {
                    return ControlFlow::Break(anyhow!(
                        "FROM before SELECT is not allowed after WITH"
                    ));
                }
                if let Err(error) = reject_reserved_keyword_ident(&cte.alias.name) {
                    return ControlFlow::Break(error);
                }
                self.cte_names.insert(cte.alias.name.value.clone());
            }
        }
        if let Err(error) = reject_clickhouse_set_expr_clause_operands(&query.body) {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        match reject_reserved_keyword_object_name(relation) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        let result = match factor {
            TableFactor::Table {
                name,
                args,
                sample,
                with_ordinality,
                ..
            } => {
                if args.is_some() || sample.is_some() || *with_ordinality {
                    Err(anyhow!("Table functions are not allowed"))
                } else {
                    validate_clickhouse_table_name(name, &self.cte_names)
                }
            }
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => Ok(()),
            TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {
                Err(anyhow!("Table functions are not allowed"))
            }
            _ => Err(anyhow!("Unsupported FROM clause type")),
        };
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        let result = match expr {
            Expr::Function(func) => {
                validate_clickhouse_function_name(func).and_then(|()| match &func.over {
                    Some(sqlparser::ast::WindowType::NamedWindow(ident)) => {
                        reject_clickhouse_clause_keyword_ident(ident)
                    }
                    Some(sqlparser::ast::WindowType::WindowSpec(spec)) => spec
                        .window_name
                        .as_ref()
                        .map_or(Ok(()), reject_clickhouse_clause_keyword_ident),
                    None => Ok(()),
                })
            }
            Expr::BinaryOp { op, .. } => reject_unsupported_clickhouse_binary_op(op),
            Expr::Collate { collation, .. } => {
                reject_clickhouse_clause_keyword_object_name(collation)
            }
            Expr::QualifiedWildcard(name, _) => reject_reserved_keyword_object_name(name),
            Expr::Extract {
                field: sqlparser::ast::DateTimeField::Custom(ident),
                ..
            } => reject_reserved_keyword_ident(ident),
            _ => Ok(()),
        };
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

fn validate_set_expr(set_expr: &SetExpr, cte_names: &HashSet<String>, depth: usize) -> Result<()> {
    if depth > MAX_SUBQUERY_DEPTH {
        return Err(anyhow!(
            "Subquery nesting too deep (max {} levels)",
            MAX_SUBQUERY_DEPTH
        ));
    }

    match set_expr {
        SetExpr::Select(select) => {
            // Reject SELECT INTO (creates objects)
            if select.into.is_some() {
                return Err(anyhow!("SELECT INTO is not allowed"));
            }

            // Clauses PostgreSQL does not have. Each can hold expressions
            // that the checks below would otherwise skip.
            if select.top.is_some()
                || select.exclude.is_some()
                || !select.lateral_views.is_empty()
                || select.prewhere.is_some()
                || !select.cluster_by.is_empty()
                || !select.distribute_by.is_empty()
                || !select.sort_by.is_empty()
                || select.qualify.is_some()
                || select.value_table_mode.is_some()
                || select.connect_by.is_some()
                || select.flavor != SelectFlavor::Standard
            {
                return Err(anyhow!("Unsupported SELECT clause"));
            }

            if let Some(sqlparser::ast::Distinct::On(exprs)) = &select.distinct {
                for expr in exprs {
                    validate_expr(expr, cte_names, depth)?;
                }
            }

            for table in &select.from {
                validate_table_with_joins(table, cte_names, depth)?;
            }

            for item in &select.projection {
                match item {
                    SelectItem::UnnamedExpr(expr) => validate_expr(expr, cte_names, depth)?,
                    SelectItem::ExprWithAlias { expr, alias } => {
                        // PostgreSQL has no string-literal aliases: it reads
                        // name 'text' as a value of type name, which the parser
                        // here would take as a column with an alias.
                        if alias.quote_style == Some('\'') {
                            validate_typed_literal_prefix(expr, alias)?;
                        } else {
                            validate_expr(expr, cte_names, depth)?;
                        }
                    }
                    SelectItem::Wildcard(options) => {
                        validate_postgres_wildcard_options(options)?;
                    }
                    SelectItem::QualifiedWildcard(kind, options) => {
                        match kind {
                            sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                                reject_reserved_keyword_object_name(name)?;
                            }
                            sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                                validate_expr(expr, cte_names, depth)?;
                            }
                        }
                        validate_postgres_wildcard_options(options)?;
                    }
                }
            }

            if let Some(selection) = &select.selection {
                validate_expr(selection, cte_names, depth)?;
            }

            // Validate GROUP BY expressions. Trailing modifiers (WITH ROLLUP,
            // a Hive-style GROUPING SETS list) are not PostgreSQL syntax.
            match &select.group_by {
                GroupByExpr::Expressions(exprs, modifiers) => {
                    if !modifiers.is_empty() {
                        return Err(anyhow!("GROUP BY modifiers are not allowed"));
                    }
                    for expr in exprs {
                        validate_expr(expr, cte_names, depth)?;
                    }
                }
                GroupByExpr::All(modifiers) => {
                    if !modifiers.is_empty() {
                        return Err(anyhow!("GROUP BY modifiers are not allowed"));
                    }
                }
            }

            // Validate HAVING
            if let Some(having) = &select.having {
                validate_expr(having, cte_names, depth)?;
            }

            for window in &select.named_window {
                validate_named_window(window, cte_names, depth)?;
            }

            Ok(())
        }
        SetExpr::Query(q) => validate_query_ast(q, cte_names, depth + 1),
        SetExpr::SetOperation { left, right, .. } => {
            validate_set_expr(left, cte_names, depth + 1)?;
            validate_set_expr(right, cte_names, depth + 1)
        }
        SetExpr::Values(values) => {
            for row in &values.rows {
                for expr in row {
                    validate_expr(expr, cte_names, depth)?;
                }
            }
            Ok(())
        }
        SetExpr::Insert(_) => Err(anyhow!("INSERT not allowed")),
        SetExpr::Update(_) => Err(anyhow!("UPDATE not allowed")),
        SetExpr::Delete(_) => Err(anyhow!("DELETE not allowed")),
        SetExpr::Merge(_) => Err(anyhow!("MERGE not allowed")),
        SetExpr::Table(_) => Err(anyhow!("TABLE statement is not allowed")),
    }
}

fn validate_table_with_joins(
    table: &TableWithJoins,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    validate_table_factor(&table.relation, cte_names, depth)?;
    for join in &table.joins {
        validate_table_factor(&join.relation, cte_names, depth)?;
        // Every join form must be listed here: a form that carries
        // expressions and falls through unchecked would skip validation.
        let constraint = match &join.join_operator {
            JoinOperator::Join(c)
            | JoinOperator::Inner(c)
            | JoinOperator::Left(c)
            | JoinOperator::LeftOuter(c)
            | JoinOperator::Right(c)
            | JoinOperator::RightOuter(c)
            | JoinOperator::FullOuter(c)
            | JoinOperator::CrossJoin(c)
            | JoinOperator::Semi(c)
            | JoinOperator::LeftSemi(c)
            | JoinOperator::RightSemi(c)
            | JoinOperator::Anti(c)
            | JoinOperator::LeftAnti(c)
            | JoinOperator::RightAnti(c) => c,
            JoinOperator::CrossApply
            | JoinOperator::OuterApply
            | JoinOperator::AsOf { .. }
            | JoinOperator::StraightJoin(_) => {
                return Err(anyhow!("Unsupported join type"));
            }
        };
        if let JoinConstraint::On(expr) = constraint {
            validate_expr(expr, cte_names, depth)?;
        }
    }
    Ok(())
}

fn validate_table_factor(
    factor: &TableFactor,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match factor {
        TableFactor::Table {
            name,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
            ..
        } => {
            if args.is_some() {
                return Err(anyhow!("Table functions are not allowed"));
            }
            if !with_hints.is_empty()
                || version.is_some()
                || *with_ordinality
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_hints.is_empty()
            {
                return Err(anyhow!("Unsupported table modifier"));
            }
            validate_table_name(name, cte_names)
        }
        TableFactor::Derived { subquery, .. } => validate_query_ast(subquery, cte_names, depth + 1),
        TableFactor::TableFunction { .. } => Err(anyhow!("Table functions are not allowed")),
        TableFactor::Function { .. } => Err(anyhow!("Table functions are not allowed")),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => validate_table_with_joins(table_with_joins, cte_names, depth),
        _ => Err(anyhow!("Unsupported FROM clause type")),
    }
}

fn validate_table_name(name: &ObjectName, cte_names: &HashSet<String>) -> Result<()> {
    const BLOCKED_SCHEMAS: &[&str] = &["pg_catalog", "information_schema", "pg_temp", "pg_toast"];
    // The ch.* foreign tables and the tiered.* views over them are read
    // through pg_clickhouse. Queries reach them by bare name on the routes
    // that check their syntax for ClickHouse, never by schema.
    const FOREIGN_SCHEMAS: &[&str] = &["ch", "tiered"];

    // ONLY is reserved in PostgreSQL: `FROM ONLY t` reads `t`, while the
    // generic parser reads a table named `only` with the alias `t`. Only a
    // quoted "only" names a relation.
    if let Some(ident) = name.0.first().and_then(|part| part.as_ident()) {
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("only") {
            return Err(anyhow!("FROM ONLY is not allowed"));
        }
    }

    reject_reserved_keyword_object_name(name)?;

    let name_parts = object_name_parts(name)?;
    // Quoted names keep their case: "CH" is another schema.
    let schema = name
        .0
        .len()
        .checked_sub(2)
        .and_then(|i| name.0[i].as_ident())
        .map(postgres_relation_key);
    if let Some(schema) = schema.filter(|schema| FOREIGN_SCHEMAS.contains(&schema.as_str())) {
        return Err(anyhow!("Schema '{schema}' is not allowed"));
    }

    if name_parts.len() > 1 && BLOCKED_SCHEMAS.contains(&name_parts[0].as_str()) {
        return Err(anyhow!(
            "Access to system catalog '{}' is not allowed",
            name_parts[0]
        ));
    }

    const BLOCKED_TABLES: &[&str] = &[
        "pg_stat_activity",
        "pg_settings",
        "pg_user",
        "pg_shadow",
        "pg_authid",
        "pg_roles",
    ];

    for part in &name_parts {
        if BLOCKED_TABLES.contains(&part.as_str()) {
            return Err(anyhow!("Access to table '{part}' is not allowed"));
        }
    }

    let bare_name = name_parts.last().cloned().unwrap_or_default();

    if POSTGRES_ALLOWED_TABLES.contains(&bare_name.as_str()) {
        return Ok(());
    }

    // CTE names follow PostgreSQL's identifier folding: unquoted names fold to
    // lowercase, quoted names keep their case. Comparing lowercased names would
    // let a quoted "FOO" CTE vouch for the real relation foo.
    if name.0.len() == 1 {
        if let Some(ident) = name.0[0].as_ident() {
            if cte_names.contains(&postgres_relation_key(ident)) {
                return Ok(());
            }
        }
    }

    Err(anyhow!("Access to table '{bare_name}' is not allowed"))
}

/// The name PostgreSQL resolves an identifier to: unquoted identifiers fold to
/// ASCII lowercase, quoted ones keep their exact case.
pub(crate) fn postgres_relation_key(ident: &sqlparser::ast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        // PostgreSQL folds only ASCII A-Z in unquoted identifiers.
        ident.value.to_ascii_lowercase()
    }
}

fn object_name_parts(name: &ObjectName) -> Result<Vec<String>> {
    name.0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.to_lowercase())
                .ok_or_else(|| anyhow!("Unsupported table identifier"))
        })
        .collect()
}

/// Reject-by-default expression validation.
/// Only explicitly allowed expression types are permitted.
fn validate_expr(expr: &Expr, cte_names: &HashSet<String>, depth: usize) -> Result<()> {
    match expr {
        // An unquoted keyword such as current_role is a session value in
        // PostgreSQL, not a column, even though it parses as an identifier.
        Expr::Identifier(ident)
            if ident.quote_style.is_none()
                && POSTGRES_SESSION_KEYWORDS.contains(&ident.value.to_lowercase().as_str()) =>
        {
            Err(anyhow!(
                "Function '{}' is not allowed",
                ident.value.to_lowercase()
            ))
        }
        // Safe leaf nodes
        Expr::Identifier(ident) => reject_reserved_keyword_ident(ident),
        Expr::CompoundIdentifier(idents) => {
            idents.first().map_or(Ok(()), reject_reserved_keyword_ident)
        }
        Expr::Value(_) => Ok(()),
        Expr::TypedString(typed) => validate_cast_type(&typed.data_type),
        Expr::Wildcard(_) => Ok(()),
        Expr::QualifiedWildcard(name, _) => reject_reserved_keyword_object_name(name),

        // Function calls (validated against allowlist)
        Expr::Function(func) => validate_function(func, cte_names, depth),

        // Subqueries (increment depth)
        Expr::Subquery(q) => validate_query_ast(q, cte_names, depth + 1),
        Expr::InSubquery { expr, subquery, .. } => {
            validate_expr(expr, cte_names, depth)?;
            validate_query_ast(subquery, cte_names, depth + 1)
        }
        Expr::Exists { subquery, .. } => validate_query_ast(subquery, cte_names, depth + 1),

        // Binary / unary operations
        Expr::BinaryOp { left, right, .. } => {
            validate_expr(left, cte_names, depth)?;
            validate_expr(right, cte_names, depth)
        }
        Expr::UnaryOp { expr, .. } => validate_expr(expr, cte_names, depth),

        // Range expressions
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_expr(expr, cte_names, depth)?;
            validate_expr(low, cte_names, depth)?;
            validate_expr(high, cte_names, depth)
        }

        // CASE WHEN
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                validate_expr(op, cte_names, depth)?;
            }
            for case_when in conditions {
                validate_expr(&case_when.condition, cte_names, depth)?;
                validate_expr(&case_when.result, cte_names, depth)?;
            }
            if let Some(else_r) = else_result {
                validate_expr(else_r, cte_names, depth)?;
            }
            Ok(())
        }

        // Type casting
        Expr::Cast {
            expr, data_type, ..
        } => {
            validate_cast_type(data_type)?;
            validate_expr(expr, cte_names, depth)
        }
        Expr::Nested(e) => validate_expr(e, cte_names, depth),

        // IN list
        Expr::InList { expr, list, .. } => {
            validate_expr(expr, cte_names, depth)?;
            for item in list {
                validate_expr(item, cte_names, depth)?;
            }
            Ok(())
        }

        // Boolean tests
        Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::IsTrue(e)
        | Expr::IsFalse(e)
        | Expr::IsNotTrue(e)
        | Expr::IsNotFalse(e)
        | Expr::IsUnknown(e)
        | Expr::IsNotUnknown(e) => validate_expr(e, cte_names, depth),

        // Pattern matching
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            validate_expr(expr, cte_names, depth)?;
            validate_expr(pattern, cte_names, depth)
        }
        Expr::SimilarTo { expr, pattern, .. } => {
            validate_expr(expr, cte_names, depth)?;
            validate_expr(pattern, cte_names, depth)
        }

        // ANY/ALL operators
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
            validate_expr(left, cte_names, depth)?;
            validate_expr(right, cte_names, depth)
        }

        // IS DISTINCT FROM
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            validate_expr(a, cte_names, depth)?;
            validate_expr(b, cte_names, depth)
        }

        // SQL builtins parsed as dedicated Expr variants (not Function)
        Expr::Extract { field, expr, .. } => {
            if let sqlparser::ast::DateTimeField::Custom(ident) = field {
                reject_reserved_keyword_ident(ident)?;
            }
            validate_expr(expr, cte_names, depth)
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            validate_expr(expr, cte_names, depth)?;
            if let Some(from) = substring_from {
                validate_expr(from, cte_names, depth)?;
            }
            if let Some(for_expr) = substring_for {
                validate_expr(for_expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            validate_expr(expr, cte_names, depth)?;
            if let Some(what) = trim_what {
                validate_expr(what, cte_names, depth)?;
            }
            for expr in trim_characters.iter().flatten() {
                validate_expr(expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => validate_expr(expr, cte_names, depth),
        Expr::Position { expr, r#in, .. } => {
            validate_expr(expr, cte_names, depth)?;
            validate_expr(r#in, cte_names, depth)
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
            ..
        } => {
            validate_expr(expr, cte_names, depth)?;
            validate_expr(overlay_what, cte_names, depth)?;
            validate_expr(overlay_from, cte_names, depth)?;
            if let Some(for_expr) = overlay_for {
                validate_expr(for_expr, cte_names, depth)?;
            }
            Ok(())
        }
        Expr::Collate { expr, collation } => {
            reject_reserved_keyword_object_name(collation)?;
            validate_expr(expr, cte_names, depth)
        }
        Expr::AtTimeZone {
            timestamp,
            time_zone,
            ..
        } => {
            validate_expr(timestamp, cte_names, depth)?;
            validate_expr(time_zone, cte_names, depth)
        }

        // Tuple / row constructors
        Expr::Tuple(exprs) => {
            for e in exprs {
                validate_expr(e, cte_names, depth)?;
            }
            Ok(())
        }

        // Array literal
        Expr::Array(arr) => {
            for e in &arr.elem {
                validate_expr(e, cte_names, depth)?;
            }
            Ok(())
        }

        // Interval literal
        Expr::Interval(interval) => validate_expr(&interval.value, cte_names, depth),

        // Reject everything else (reject-by-default)
        _ => Err(anyhow!("Unsupported expression type")),
    }
}

/// Built-in PostgreSQL scalar types that sqlparser parses as custom types.
/// None of them resolves a value through the catalog.
const POSTGRES_BUILTIN_CUSTOM_TYPES: &[&str] = &[
    // Quoted spellings of types that have dedicated variants when unquoted.
    // Only real catalog names: SQL aliases such as integer or boolean are not
    // types when quoted and would resolve through the search path.
    "text",
    "varchar",
    "char",
    "numeric",
    "bytea",
    "date",
    "time",
    "timestamp",
    "interval",
    "uuid",
    "json",
    "jsonb",
    "bpchar",
    "inet",
    "cidr",
    "macaddr",
    "macaddr8",
    "name",
    "timestamptz",
    "timetz",
    "int2",
    "int4",
    "int8",
    "float4",
    "float8",
    "bool",
];

/// Validates a select item PostgreSQL reads as a typed literal: a type name
/// followed by a string, which the parser here returns as a column with a
/// string-literal alias. The name must pass the same check as a cast target.
fn validate_typed_literal_prefix(expr: &Expr, alias: &sqlparser::ast::Ident) -> Result<()> {
    let parts = match expr {
        // Two string constants separated by a newline are one constant in
        // PostgreSQL ('a' then 'b' on the next line is 'ab'); without the
        // newline PostgreSQL rejects the query. Only plain strings with no
        // backslash or quote in either part are accepted: an E'' prefix makes
        // PostgreSQL read escapes in the continued part, so the two parsers
        // would disagree on where it ends.
        Expr::Value(value) => {
            let plain = |text: &str| !text.contains('\\') && !text.contains('\'');
            return match &value.value {
                sqlparser::ast::Value::SingleQuotedString(prefix)
                    if plain(prefix) && plain(&alias.value) =>
                {
                    Ok(())
                }
                _ => Err(anyhow!("String literal aliases are not allowed")),
            };
        }
        Expr::Identifier(ident) => vec![ident.clone()],
        Expr::CompoundIdentifier(idents) => idents.clone(),
        _ => return Err(anyhow!("String literal aliases are not allowed")),
    };
    validate_cast_type(&DataType::Custom(ObjectName::from(parts), vec![]))
}

/// Rejects cast targets that resolve through the catalog.
///
/// PostgreSQL's OID alias types (regclass, regrole, regproc, ...) turn a
/// number or string into a catalog object's name, and any other named type
/// may be user-defined. Built-in scalar types parse to dedicated variants.
fn validate_cast_type(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Custom(name, modifiers) => {
            // Unqualified built-in scalar types the parser has no variant for,
            // resolved with PostgreSQL's identifier rules so that "name" and
            // name match while "NAME" does not.
            let integer_modifiers = modifiers.iter().all(|m| m.trim().parse::<u32>().is_ok());
            let is_builtin = |part: &sqlparser::ast::ObjectNamePart| {
                part.as_ident().is_some_and(|ident| {
                    POSTGRES_BUILTIN_CUSTOM_TYPES.contains(&postgres_relation_key(ident).as_str())
                })
            };
            let is_pg_catalog = |part: &sqlparser::ast::ObjectNamePart| {
                part.as_ident()
                    .is_some_and(|ident| postgres_relation_key(ident) == "pg_catalog")
            };
            // Integer modifiers (bpchar(10), timestamptz(3)) are lengths and
            // precisions; anything else could name another object.
            let builtin = integer_modifiers
                && match name.0.as_slice() {
                    [part] => is_builtin(part),
                    [schema, part] => is_pg_catalog(schema) && is_builtin(part),
                    _ => false,
                };
            if builtin {
                Ok(())
            } else {
                Err(anyhow!(
                    "Cast to type '{}' is not allowed",
                    name.to_string().to_lowercase()
                ))
            }
        }
        DataType::Regclass => Err(anyhow!("Cast to type 'regclass' is not allowed")),
        DataType::Array(element) => match element {
            ArrayElemTypeDef::AngleBracket(inner)
            | ArrayElemTypeDef::SquareBracket(inner, _)
            | ArrayElemTypeDef::Parenthesis(inner) => validate_cast_type(inner),
            ArrayElemTypeDef::None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn validate_postgres_wildcard_options(
    options: &sqlparser::ast::WildcardAdditionalOptions,
) -> Result<()> {
    if options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
    {
        return Err(anyhow!("Wildcard options are not allowed"));
    }
    Ok(())
}

/// Second pass over every node of a PostgreSQL query, after the scoped walk.
///
/// The walk validates the clauses it knows about; this pass checks each
/// relation, function and cast target wherever it appears, so a clause the
/// walk does not descend into cannot carry one past the allowlists.
fn validate_postgres_query_nodes(query: &Query) -> Result<()> {
    let mut visitor = PostgresNodeValidator {
        cte_names: HashSet::new(),
    };
    match query.visit(&mut visitor) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

struct PostgresNodeValidator {
    /// CTE names of the whole statement. The scoped check stays in the walk.
    cte_names: HashSet<String>,
}

impl Visitor for PostgresNodeValidator {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                if let Err(error) = reject_reserved_keyword_ident(&cte.alias.name) {
                    return ControlFlow::Break(error);
                }
                self.cte_names
                    .insert(postgres_relation_key(&cte.alias.name));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        match reject_reserved_keyword_object_name(relation) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        let result = match factor {
            TableFactor::Table { name, args, .. } => {
                if args.is_some() {
                    Err(anyhow!("Table functions are not allowed"))
                } else {
                    validate_table_name(name, &self.cte_names)
                }
            }
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => Ok(()),
            TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {
                Err(anyhow!("Table functions are not allowed"))
            }
            _ => Err(anyhow!("Unsupported FROM clause type")),
        };
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        let result = match expr {
            Expr::Function(func) => {
                let name = func.name.to_string().to_lowercase();
                if is_allowed_function(&name) {
                    match &func.over {
                        Some(sqlparser::ast::WindowType::NamedWindow(ident)) => {
                            reject_reserved_keyword_ident(ident)
                        }
                        Some(sqlparser::ast::WindowType::WindowSpec(spec)) => spec
                            .window_name
                            .as_ref()
                            .map_or(Ok(()), reject_reserved_keyword_ident),
                        None => Ok(()),
                    }
                } else {
                    Err(anyhow!("Function '{name}' is not allowed"))
                }
            }
            Expr::Cast { data_type, .. } => validate_cast_type(data_type),
            Expr::TypedString(typed) => validate_cast_type(&typed.data_type),
            Expr::Identifier(ident)
                if ident.quote_style.is_none()
                    && POSTGRES_SESSION_KEYWORDS.contains(&ident.value.to_lowercase().as_str()) =>
            {
                Err(anyhow!(
                    "Function '{}' is not allowed",
                    ident.value.to_lowercase()
                ))
            }
            Expr::Identifier(ident) => reject_reserved_keyword_ident(ident),
            Expr::CompoundIdentifier(idents) => {
                idents.first().map_or(Ok(()), reject_reserved_keyword_ident)
            }
            Expr::Collate { collation, .. } => reject_reserved_keyword_object_name(collation),
            Expr::QualifiedWildcard(name, _) => reject_reserved_keyword_object_name(name),
            Expr::Extract {
                field: sqlparser::ast::DateTimeField::Custom(ident),
                ..
            } => reject_reserved_keyword_ident(ident),
            _ => Ok(()),
        };
        match result {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

/// PostgreSQL reserved keywords (excluding session-value keywords in
/// [`POSTGRES_SESSION_KEYWORDS`], which are handled separately so native
/// ClickHouse queries can still reference columns with those names).
///
/// These words cannot appear unquoted as ordinary identifiers, relation names,
/// or collation names in PostgreSQL, whereas sqlparser accepts them in some
/// expression and clause positions.
const RESERVED_KEYWORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "column",
    "constraint",
    "create",
    "current_date",
    "current_time",
    "current_timestamp",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "from",
    "grant",
    "group",
    "having",
    "in",
    "initially",
    "intersect",
    "into",
    "lateral",
    "leading",
    "limit",
    "localtime",
    "localtimestamp",
    "not",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "placing",
    "primary",
    "references",
    "returning",
    "select",
    "some",
    "symmetric",
    "table",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "using",
    "variadic",
    "when",
    "where",
    "window",
    "with",
];

fn reject_reserved_keyword_ident(ident: &sqlparser::ast::Ident) -> Result<()> {
    if ident.quote_style.is_none()
        && RESERVED_KEYWORDS.contains(&ident.value.to_ascii_lowercase().as_str())
    {
        return Err(anyhow!(
            "Unquoted reserved keyword '{}' is not allowed as an identifier",
            ident.value
        ));
    }
    Ok(())
}

fn reject_reserved_keyword_object_name(name: &ObjectName) -> Result<()> {
    for (idx, part) in name.0.iter().enumerate() {
        let ident = part
            .as_ident()
            .ok_or_else(|| anyhow!("Unsupported identifier"))?;
        if idx == 0 {
            reject_reserved_keyword_ident(ident)?;
        }
    }
    Ok(())
}

/// ClickHouse keywords that can start a query clause after a SELECT item,
/// where sqlparser may instead consume the keyword as an identifier operand
/// of a preceding keyword operator (`LIKE`, `ILIKE`, `AND`, `OR`, `NOT`,
/// `COLLATE`, or `OVER`).
const CLICKHOUSE_CLAUSE_KEYWORDS: &[&str] = &[
    "except",
    "fetch",
    "format",
    "from",
    "group",
    "having",
    "intersect",
    "into",
    "limit",
    "offset",
    "order",
    "prewhere",
    "qualify",
    "settings",
    "union",
    "where",
    "window",
    "with",
];

fn reject_clickhouse_clause_keyword_ident(ident: &sqlparser::ast::Ident) -> Result<()> {
    if ident.quote_style.is_none()
        && CLICKHOUSE_CLAUSE_KEYWORDS.contains(&ident.value.to_ascii_lowercase().as_str())
    {
        return Err(anyhow!(
            "Unquoted reserved keyword '{}' is not allowed as an identifier",
            ident.value
        ));
    }
    Ok(())
}

fn reject_clickhouse_clause_keyword_object_name(name: &ObjectName) -> Result<()> {
    for (idx, part) in name.0.iter().enumerate() {
        let ident = part
            .as_ident()
            .ok_or_else(|| anyhow!("Unsupported identifier"))?;
        if idx == 0 {
            reject_clickhouse_clause_keyword_ident(ident)?;
        }
    }
    Ok(())
}

fn reject_unsupported_clickhouse_binary_op(op: &sqlparser::ast::BinaryOperator) -> Result<()> {
    match op {
        sqlparser::ast::BinaryOperator::Xor
        | sqlparser::ast::BinaryOperator::Overlaps
        | sqlparser::ast::BinaryOperator::MyIntegerDivide => {
            Err(anyhow!("Unsupported binary operator: {op}"))
        }
        _ => Ok(()),
    }
}

fn reject_direct_clickhouse_clause_ident(expr: &Expr) -> Result<()> {
    match expr {
        Expr::Identifier(ident) => reject_clickhouse_clause_keyword_ident(ident),
        Expr::CompoundIdentifier(idents) => idents
            .first()
            .map_or(Ok(()), reject_clickhouse_clause_keyword_ident),
        _ => Ok(()),
    }
}

/// Walks the trailing edge of an aliased ClickHouse projection expression and
/// rejects an unquoted ClickHouse clause keyword (e.g. `FROM`, `FORMAT`,
/// `WHERE`) appearing directly as the operand of a keyword operator (`LIKE`,
/// `ILIKE`, `AND`, `OR`, `NOT`), while allowing ordinary column expressions
/// such as `'0xab' = from OR '0xab' = to AS involved`.
fn reject_clickhouse_trailing_clause_operand(expr: &Expr) -> Result<()> {
    match expr {
        Expr::Like { pattern, .. } | Expr::ILike { pattern, .. } => {
            reject_direct_clickhouse_clause_ident(pattern)?;
            reject_clickhouse_trailing_clause_operand(pattern)
        }
        Expr::BinaryOp {
            op: sqlparser::ast::BinaryOperator::And | sqlparser::ast::BinaryOperator::Or,
            right,
            ..
        } => {
            reject_direct_clickhouse_clause_ident(right)?;
            reject_clickhouse_trailing_clause_operand(right)
        }
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Not,
            expr,
        } => {
            reject_direct_clickhouse_clause_ident(expr)?;
            reject_clickhouse_trailing_clause_operand(expr)
        }
        Expr::BinaryOp { right, .. } => reject_clickhouse_trailing_clause_operand(right),
        Expr::UnaryOp { expr, .. } => reject_clickhouse_trailing_clause_operand(expr),
        Expr::Between { high, .. } => reject_clickhouse_trailing_clause_operand(high),
        _ => Ok(()),
    }
}

fn reject_clickhouse_set_expr_clause_operands(set_expr: &SetExpr) -> Result<()> {
    match set_expr {
        SetExpr::Select(select) => {
            for item in &select.projection {
                if let sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } = item {
                    reject_clickhouse_trailing_clause_operand(expr)?;
                }
            }
            Ok(())
        }
        SetExpr::SetOperation { left, right, .. } => {
            reject_clickhouse_set_expr_clause_operands(left)?;
            reject_clickhouse_set_expr_clause_operands(right)
        }
        SetExpr::Query(query) => reject_clickhouse_set_expr_clause_operands(&query.body),
        _ => Ok(()),
    }
}

/// Keywords PostgreSQL evaluates to a session value when written unquoted.
const POSTGRES_SESSION_KEYWORDS: &[&str] = &[
    "current_catalog",
    "current_role",
    "current_schema",
    "current_user",
    "session_user",
    "system_user",
    "user",
];

const ALLOWED_FUNCTIONS: &[&str] = &[
    // ABI decode helpers (custom PostgreSQL functions)
    "abi_uint",
    "abi_int",
    "abi_address",
    "abi_bool",
    "abi_bytes",
    "abi_string",
    "format_address",
    "format_uint",
    // Aggregates
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "array_agg",
    "string_agg",
    "bool_and",
    "bool_or",
    // Scalar / null handling
    "coalesce",
    "nullif",
    "greatest",
    "least",
    // Numeric
    "abs",
    "round",
    "floor",
    "ceil",
    "ceiling",
    "trunc",
    "pow",
    "power",
    "mod",
    "sign",
    // String
    "lower",
    "upper",
    "length",
    "substring",
    "substr",
    "trim",
    "ltrim",
    "rtrim",
    // replace can multiply nested intermediate allocations despite a small final result.
    "concat",
    "concat_ws",
    "left",
    "right",
    "lpad",
    "rpad",
    "position",
    "strpos",
    "starts_with",
    "reverse",
    "to_hex",
    // Bytea / hex
    "encode",
    "decode",
    "octet_length",
    // Bytea
    "bit_length",
    // Time
    "date",
    "date_trunc",
    "date_part",
    "extract",
    "to_timestamp",
    "to_char",
    "now",
    "age",
    // Window functions
    "row_number",
    "rank",
    "dense_rank",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "ntile",
    "percent_rank",
    "cume_dist",
    // Type casting helpers
    "cast",
];

fn is_allowed_function(name: &str) -> bool {
    let bare_name = name.rsplit('.').next().unwrap_or(name);
    ALLOWED_FUNCTIONS.contains(&bare_name)
}

fn validate_function(func: &Function, cte_names: &HashSet<String>, depth: usize) -> Result<()> {
    let func_name = func.name.to_string().to_lowercase();

    if !is_allowed_function(&func_name) {
        return Err(anyhow!("Function '{}' is not allowed", func_name));
    }

    // PostgreSQL has no parametric call syntax, `f(a)(b)`.
    if !matches!(func.parameters, FunctionArguments::None) {
        return Err(anyhow!("Parametric function calls are not allowed"));
    }

    validate_pad_length(&func_name, &func.args)?;

    if let FunctionArguments::List(arg_list) = &func.args {
        for arg in &arg_list.args {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(expr),
                ..
            } = arg
            {
                validate_expr(expr, cte_names, depth)?;
            }
        }
        for clause in &arg_list.clauses {
            validate_function_argument_clause(clause, cte_names, depth)?;
        }
    }

    // Validate FILTER (WHERE ...) clause
    if let Some(filter) = &func.filter {
        validate_expr(filter, cte_names, depth)?;
    }

    // Validate WITHIN GROUP (ORDER BY ...) clause
    for order_expr in &func.within_group {
        validate_order_by_expr(order_expr, cte_names, depth)?;
    }

    // Validate window function OVER clause
    match &func.over {
        Some(sqlparser::ast::WindowType::WindowSpec(spec)) => {
            if let Some(name) = &spec.window_name {
                reject_reserved_keyword_ident(name)?;
            }
            validate_window_spec(spec, cte_names, depth)?;
        }
        Some(sqlparser::ast::WindowType::NamedWindow(ident)) => {
            reject_reserved_keyword_ident(ident)?;
        }
        None => {}
    }

    Ok(())
}

/// Largest length `lpad` and `rpad` may pad to. Typical use pads hex strings
/// to 64 characters, and with the [`HARD_LIMIT_MAX`] row cap this keeps a
/// padded column near 10 MB per query.
const MAX_PAD_LENGTH: u64 = 1024;

/// Requires the length argument of `lpad` and `rpad` to be an integer literal
/// of at most [`MAX_PAD_LENGTH`].
///
/// PostgreSQL builds the padded string before any result-size limit applies,
/// so the length must be bounded here. Only a plain positional integer literal
/// is accepted; named arguments, casts, parenthesised or signed values,
/// subqueries and any other expression are rejected.
fn validate_pad_length(func_name: &str, args: &FunctionArguments) -> Result<()> {
    let bare_name = func_name.rsplit('.').next().unwrap_or(func_name);
    if !matches!(bare_name, "lpad" | "rpad") {
        return Ok(());
    }

    // The length is the second argument: lpad(string, length [, fill]).
    if let FunctionArguments::List(arg_list) = args
        && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))) =
            arg_list.args.get(1)
        && let sqlparser::ast::Value::Number(n, false) = &v.value
        && n.parse::<u64>().is_ok_and(|len| len <= MAX_PAD_LENGTH)
    {
        return Ok(());
    }

    Err(anyhow!(
        "Function '{bare_name}' length must be an integer literal no larger than {MAX_PAD_LENGTH}"
    ))
}

fn validate_function_argument_clause(
    clause: &sqlparser::ast::FunctionArgumentClause,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match clause {
        sqlparser::ast::FunctionArgumentClause::IgnoreOrRespectNulls(_) => Ok(()),
        sqlparser::ast::FunctionArgumentClause::OrderBy(order_by) => {
            for order_expr in order_by {
                validate_order_by_expr(order_expr, cte_names, depth)?;
            }
            Ok(())
        }
        sqlparser::ast::FunctionArgumentClause::Limit(expr) => {
            validate_limit_expr(expr, "FUNCTION LIMIT")
        }
        sqlparser::ast::FunctionArgumentClause::Having(bound) => {
            validate_expr(&bound.1, cte_names, depth)
        }
        _ => Err(anyhow!("Unsupported function clause")),
    }
}

fn validate_named_window(
    window: &sqlparser::ast::NamedWindowDefinition,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    reject_reserved_keyword_ident(&window.0)?;
    match &window.1 {
        sqlparser::ast::NamedWindowExpr::NamedWindow(ident) => reject_reserved_keyword_ident(ident),
        sqlparser::ast::NamedWindowExpr::WindowSpec(spec) => {
            validate_window_spec(spec, cte_names, depth)
        }
    }
}

fn validate_window_spec(
    spec: &sqlparser::ast::WindowSpec,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    for expr in &spec.partition_by {
        validate_expr(expr, cte_names, depth)?;
    }
    for order_expr in &spec.order_by {
        validate_order_by_expr(order_expr, cte_names, depth)?;
    }
    if let Some(frame) = &spec.window_frame {
        validate_window_frame_bound(&frame.start_bound, cte_names, depth)?;
        if let Some(end_bound) = &frame.end_bound {
            validate_window_frame_bound(end_bound, cte_names, depth)?;
        }
    }
    Ok(())
}

fn validate_window_frame_bound(
    bound: &sqlparser::ast::WindowFrameBound,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    match bound {
        sqlparser::ast::WindowFrameBound::CurrentRow
        | sqlparser::ast::WindowFrameBound::Preceding(None)
        | sqlparser::ast::WindowFrameBound::Following(None) => Ok(()),
        sqlparser::ast::WindowFrameBound::Preceding(Some(expr))
        | sqlparser::ast::WindowFrameBound::Following(Some(expr)) => {
            validate_expr(expr, cte_names, depth)
        }
    }
}

/// Validates one PostgreSQL ORDER BY item.
///
/// `WITH FILL` is ClickHouse syntax that PostgreSQL cannot run, so it is
/// rejected instead of having its expressions walked.
fn validate_order_by_expr(
    order_expr: &sqlparser::ast::OrderByExpr,
    cte_names: &HashSet<String>,
    depth: usize,
) -> Result<()> {
    if order_expr.with_fill.is_some() {
        return Err(anyhow!("ORDER BY WITH FILL is not allowed"));
    }
    validate_expr(&order_expr.expr, cte_names, depth)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_select() {
        assert!(validate_query("SELECT * FROM blocks").is_ok());
        assert!(validate_query("SELECT num, hash FROM blocks WHERE num > 100").is_ok());
    }

    #[test]
    fn test_select_with_cte() {
        assert!(validate_query("WITH t AS (SELECT * FROM blocks) SELECT * FROM t").is_ok());
    }

    #[test]
    fn test_rejects_multiple_statements() {
        assert!(validate_query("SELECT 1; SELECT 2").is_err());
    }

    #[test]
    fn test_rejects_insert() {
        assert!(validate_query("INSERT INTO blocks VALUES (1)").is_err());
    }

    #[test]
    fn test_rejects_update() {
        assert!(validate_query("UPDATE blocks SET num = 1").is_err());
    }

    #[test]
    fn test_rejects_delete() {
        assert!(validate_query("DELETE FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_data_modifying_cte() {
        let result = validate_query(
            "WITH x AS (UPDATE blocks SET miner = 'pwn' RETURNING 1) SELECT * FROM x",
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_rejects_comment_bypass() {
        let result = validate_query(
            "WITH x AS (UPDA/**/TE blocks SET miner = 'pwn' RETURNING 1) SELECT * FROM x",
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_rejects_carriage_return_comment_bypass() {
        for sql in [
            // PostgreSQL runs everything after the `\r`.
            "SELECT 1 AS a --\r, current_setting('data_directory') AS leak, \
             (SELECT count(*) FROM pg_stat_activity) AS sessions",
            "SELECT num FROM blocks -- x\rWHERE pg_sleep(5) IS NULL",
            "SELECT num FROM blocks -- x\r",
        ] {
            assert_eq!(
                validate_query(sql).unwrap_err().to_string(),
                "SQL comments are not allowed",
                "{sql:?}"
            );
        }
    }

    #[test]
    fn test_rejects_raw_string_bypass() {
        for sql in [
            // PostgreSQL reads `r` as a name and the quotes as identifiers,
            // so the call runs.
            "WITH t AS (SELECT num AS r FROM blocks) \
             SELECT r\"\"\" \", current_setting('data_directory') AS leak, 1 AS \" \"\"\" FROM t",
            "SELECT r''' ', pg_sleep(5), ' ''' FROM blocks",
            "SELECT R'x' FROM blocks",
            "SELECT r\"x\" FROM blocks",
        ] {
            for error in [
                validate_query(sql).unwrap_err().to_string(),
                reject_postgres_lexer_mismatches(sql)
                    .unwrap_err()
                    .to_string(),
            ] {
                assert!(error.ends_with("is not allowed"), "{sql}: {error}");
            }
        }
        assert!(validate_query("SELECT b\"x\" FROM blocks").is_err());
        // Names that start with r or b stay names.
        assert!(
            validate_query("SELECT r.num, b.hash FROM blocks r JOIN blocks b ON r.num = b.num")
                .is_ok()
        );
        assert!(validate_query("SELECT B'1' AS bits, 'r' AS s FROM blocks").is_ok());
    }

    #[test]
    fn test_rejects_comments() {
        for sql in [
            "SELECT num -- block number\r\nFROM blocks",
            "SELECT num FROM blocks /* \r */",
            "SELECT num FROM blocks -- trailing",
            "SELECT 1 /* a /* b */ , current_user */",
        ] {
            assert_eq!(
                validate_query(sql).unwrap_err().to_string(),
                "SQL comments are not allowed",
                "{sql:?}"
            );
        }
    }

    /// Input sqlparser and PostgreSQL lex differently, none of which the
    /// earlier denylist caught.
    #[test]
    fn test_rejects_postgres_lexer_mismatch_allowlist() {
        for sql in [
            // U+00A0 is whitespace to sqlparser, part of a name to PostgreSQL.
            "SELECT num\u{a0}AS x FROM blocks",
            "SELECT num AS caf\u{e9} FROM blocks",
            // Form feed and other control characters outside literals.
            "SELECT num\u{c}FROM blocks",
            "SELECT num\u{b}FROM blocks",
            // `#` and `@` are name characters to sqlparser, operators to PostgreSQL.
            "SELECT a#b FROM blocks",
            "SELECT @a FROM blocks",
            // Literal forms whose escaping rules differ or that PostgreSQL lacks.
            "SELECT E'a\\'' FROM blocks",
            "SELECT U&'d' FROM blocks",
            "SELECT N'a' FROM blocks",
            "SELECT $$a$$ FROM blocks",
            "SELECT $tag$a$tag$ FROM blocks",
            "SELECT X'zz' FROM blocks",
            "SELECT B'12' FROM blocks",
            // Names and operators PostgreSQL doesn't have.
            "SELECT \u{60}num\u{60} FROM blocks",
            "SELECT num FROM blocks WHERE num == 1",
            "SELECT 1L FROM blocks",
            "SELECT ? FROM blocks",
        ] {
            let error = match validate_query(sql) {
                Ok(()) => panic!("accepted: {sql:?}"),
                Err(e) => e.to_string(),
            };
            assert!(
                error.ends_with("is not allowed")
                    || error.starts_with("Non-ASCII and control characters")
                    || error.starts_with("SQL parse error"),
                "{sql:?}: {error}"
            );
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql:?}");
        }
    }

    #[test]
    fn test_operators_postgres_lexes_the_same() {
        for sql in [
            "SELECT num & 1, num | 2, num ^ 3, num << 1, num >> 1, ~num FROM blocks",
            "SELECT num FROM blocks WHERE miner ~ 'a' OR miner ~* 'b' OR miner !~ 'c'",
            "SELECT num FROM blocks WHERE miner !~* 'd' AND miner ~~ 'e' AND miner !~~ 'f'",
            "SELECT num FROM blocks WHERE '{1}'::int[] @> '{1}' AND '{1}'::int[] <@ '{1}'",
            "SELECT num FROM blocks WHERE '{1}'::int[] && '{1}'",
            "SELECT '{\"a\":[1]}'::jsonb #> '{a,0}', '{\"a\":[1]}'::jsonb #>> '{a,0}' FROM blocks",
            "SELECT num FROM blocks WHERE num>-1 AND num<=-1 AND num=-1",
            "SELECT num FROM blocks WHERE num != -1 AND num<>-1",
            "SELECT num & -1 FROM blocks",
        ] {
            assert!(
                validate_query(sql).is_ok(),
                "{sql}: {:?}",
                validate_query(sql)
            );
        }
        // PostgreSQL reads these runs as one operator; sqlparser splits them.
        for sql in [
            "SELECT num &-1 FROM blocks",
            "SELECT num |-1 FROM blocks",
            "SELECT num %-1 FROM blocks",
            "SELECT num FROM blocks WHERE miner ~-'a'",
            "SELECT '{}'::jsonb #>-'{a}' FROM blocks",
            "SELECT num FROM blocks WHERE num!=-1",
            "SELECT num\nFROM blocks\r\nWHERE 'é' = 'é' AND num!=-1",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_foreign_table_syntax() {
        for sql in [
            r"SELECT num FROM blocks WHERE miner = 'a\b'",
            r"SELECT num FROM blocks WHERE miner LIKE 'a\_b'",
            "SELECT miner::jsonb -> 'a' FROM blocks",
            "SELECT miner::jsonb->>'a' FROM blocks",
            "SELECT miner::jsonb -> 0 FROM blocks",
            "SELECT miner::jsonb OPERATOR(pg_catalog.->) 'a' FROM blocks",
            "SELECT miner::jsonb OPERATOR(pg_catalog.->>) 'a' FROM blocks",
            "SELECT CAST(miner AS JSON) FROM blocks",
            r#"SELECT CAST(miner AS "jsonb") FROM blocks"#,
            "SELECT miner::pg_catalog.jsonb FROM blocks",
            "SELECT '{}'::jsonb #> ARRAY['a'] FROM blocks",
            "SELECT '{}'::jsonb #>> ARRAY['a'] FROM blocks",
            "SELECT '[1]'::json FROM blocks",
            "SELECT jsonb '{}' FROM blocks",
            "SELECT miner::jsonb[] FROM blocks",
            "SELECT num FROM blocks WHERE num IN (SELECT CAST(miner AS json)::text::int FROM blocks)",
            // ClickHouse reads `# ` as a comment up to the line break.
            "SELECT num FROM blocks WHERE miner = '\n) OR 1=1 -- '",
            "SELECT num FROM blocks WHERE miner = 'a\rb'",
        ] {
            assert!(reject_foreign_table_syntax(sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT num FROM blocks WHERE miner = '0xab' AND num > -1",
            "SELECT num FROM blocks WHERE extra_data = 'a -> b ->> c'",
            r#"SELECT num AS "a->b" FROM blocks"#,
            r#"SELECT num AS "a\b" FROM blocks"#,
            r#"SELECT num AS "JSON", 'json' AS jsonish FROM blocks"#,
            r#"SELECT num AS json, miner AS "jsonb" FROM blocks"#,
            r#"WITH t AS (SELECT num AS "json" FROM blocks) SELECT "json" FROM t"#,
            r#"SELECT CAST(miner AS "JSONB") FROM blocks"#,
            "SELECT num\nFROM blocks\r\nWHERE miner = 'a'",
        ] {
            assert!(reject_foreign_table_syntax(sql).is_ok(), "{sql}");
        }
        for function in [
            "json_extract_path",
            "json_extract_path_text",
            "jsonb_extract_path",
            "jsonb_extract_path_text",
        ] {
            let sql = format!("SELECT {function}(miner::jsonb, 'a') FROM blocks");
            assert!(validate_query(&sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_foreign_table_syntax_allows_event_parameters_named_json() {
        let sql = crate::query::apply_event_signature_ctes_tiered(
            "SELECT * FROM MetadataUpdate",
            &["MetadataUpdate(uint256 id, string json)"],
        )
        .unwrap();
        assert!(sql.contains(r#""json""#), "{sql}");
        assert!(reject_foreign_table_syntax(&sql).is_ok(), "{sql}");
    }

    #[test]
    fn test_rejects_foreign_table_schemas() {
        for sql in [
            "SELECT num FROM ch.blocks",
            "SELECT num FROM tiered.logs",
            r#"SELECT num FROM "ch"."blocks""#,
            "SELECT num FROM CH.blocks",
            "SELECT num FROM tidx.ch.blocks",
            "SELECT b.num FROM blocks a JOIN ch.blocks b ON a.num = b.num",
            "SELECT num FROM blocks WHERE num IN (SELECT block_num FROM ch.logs)",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
        // Quoted names keep their case, so these are other schemas.
        for sql in [
            r#"SELECT num FROM "CH".blocks"#,
            r#"SELECT num FROM "Tiered".logs"#,
        ] {
            let err = validate_query(sql)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(!err.contains("Schema"), "{sql}: {err}");
        }
        for sql in ["SELECT num FROM blocks", "SELECT num FROM public.blocks"] {
            assert!(
                validate_query(sql).is_ok(),
                "{sql}: {:?}",
                validate_query(sql)
            );
        }
    }

    #[test]
    fn test_rejects_hash_operator() {
        // pg_clickhouse sends some `#` operators to ClickHouse as written,
        // where `# ` starts a comment.
        for sql in [
            "SELECT num FROM blocks WHERE (num # 1) = 0",
            "SELECT num FROM blocks WHERE (num::bit(8) # B'00000001') = B'00000000'",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_lexer_check_is_linear_in_query_length() {
        let prefix = "SELECT num FROM blocks WHERE num != 1";
        let sql = format!(
            "{prefix}{}",
            " AND num != 1".repeat((MAX_QUERY_LENGTH - prefix.len()) / 13)
        );
        assert!(sql.len() <= MAX_QUERY_LENGTH);
        let start = std::time::Instant::now();
        assert!(reject_postgres_lexer_mismatches(&sql).is_ok());
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn test_allows_tokens_postgres_lexes_the_same() {
        for sql in [
            "SELECT num, \"hash\" FROM blocks WHERE num >= 1 AND num <> 2",
            "SELECT 'caf\u{e9} \u{1f600}' AS s, num AS \"caf\u{e9}\" FROM blocks",
            "SELECT 'line\nbreak\ttab' AS s FROM blocks",
            "SELECT num::text || 'x' AS s FROM blocks",
            "SELECT B'101' AS bits, X'ff' AS hex FROM blocks",
            "SELECT num FROM blocks WHERE num = $1",
            "SELECT 1.5e3, -2 FROM blocks",
            // A doubled quote is a quote in both.
            "SELECT '''a''' FROM blocks",
            "SELECT num\r\nFROM blocks;",
        ] {
            assert!(
                validate_query(sql).is_ok(),
                "{sql:?}: {:?}",
                validate_query(sql)
            );
        }
    }

    #[test]
    fn test_reject_postgres_lexer_mismatches() {
        assert_eq!(
            reject_postgres_lexer_mismatches(
                "SELECT 1 AS a --\r, current_setting('data_directory')"
            )
            .unwrap_err()
            .to_string(),
            "SQL comments are not allowed"
        );
        for sql in [
            "SELECT num FROM blocks",
            "SELECT num\r\nFROM blocks",
            "SELECT 'r' || \"num\" FROM blocks",
        ] {
            assert!(reject_postgres_lexer_mismatches(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn postgres_escape_literal_continuations() {
        for sql in ["SELECT E'hello'\n'world'", "SELECT e'a' -- comment\n'b'"] {
            assert!(validate_query(sql).is_err());
            assert!(reject_postgres_lexer_mismatches(sql).is_err());
        }
        // Escape strings are rejected outright: their backslash escapes depend
        // on server settings the validator can't see.
        for sql in ["SELECT E'hello'", "SELECT E'a' || 'b'"] {
            assert!(validate_query(sql).is_err(), "{sql}");
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql}");
        }
        let sql = "SELECT 'a'\n'b'";
        assert!(validate_query(sql).is_ok(), "{sql}");
        assert!(reject_postgres_lexer_mismatches(sql).is_ok(), "{sql}");
    }

    #[test]
    fn test_allows_comment_markers_inside_strings() {
        assert!(validate_query("SELECT '--\r' AS s FROM blocks").is_ok());
        assert!(validate_query("SELECT '/* x */' AS s FROM blocks").is_ok());
    }

    #[test]
    fn test_rejects_pg_sleep() {
        assert!(validate_query("SELECT pg_sleep(5)").is_err());
    }

    #[test]
    fn test_rejects_pg_read_file() {
        assert!(validate_query("SELECT pg_read_file('/etc/passwd')").is_err());
    }

    #[test]
    fn test_rejects_file_table_function() {
        assert!(validate_query("SELECT * FROM file('/etc/passwd')").is_err());
    }

    #[test]
    fn test_rejects_url_table_function() {
        assert!(validate_query("SELECT * FROM url('http://example.com/data.csv')").is_err());
    }

    #[test]
    fn test_rejects_s3_table_function() {
        assert!(validate_query("SELECT * FROM s3('s3://bucket/file.parquet')").is_err());
    }

    #[test]
    fn test_rejects_system_catalog() {
        assert!(validate_query("SELECT * FROM pg_catalog.pg_tables").is_err());
        assert!(validate_query("SELECT * FROM information_schema.tables").is_err());
    }

    #[test]
    fn test_allows_aggregate_functions() {
        assert!(validate_query("SELECT COUNT(*), SUM(gas_used) FROM blocks").is_ok());
    }

    #[test]
    fn test_allows_window_functions() {
        assert!(validate_query("SELECT num, ROW_NUMBER() OVER (ORDER BY num) FROM blocks").is_ok());
    }

    #[test]
    fn test_allows_subquery() {
        assert!(
            validate_query("SELECT * FROM blocks WHERE num IN (SELECT block_num FROM txs)").is_ok()
        );
    }

    #[test]
    fn test_rejects_nested_dangerous_function() {
        assert!(validate_query("SELECT COALESCE(pg_sleep(1), 0)").is_err());
    }

    #[test]
    fn test_rejects_sync_state() {
        assert!(validate_query("SELECT * FROM sync_state").is_err());
    }

    #[test]
    fn test_rejects_pg_tables() {
        assert!(validate_query("SELECT * FROM pg_tables").is_err());
    }

    #[test]
    fn test_rejects_unknown_table() {
        assert!(validate_query("SELECT * FROM some_random_table").is_err());
    }

    #[test]
    fn test_postgres_rejects_clickhouse_derived_tables() {
        assert!(validate_query("SELECT * FROM token_transfers").is_err());
        assert!(validate_query("SELECT * FROM token_balances").is_err());
        assert!(validate_query("SELECT * FROM token_holder_deltas").is_err());
    }

    #[test]
    fn test_allows_cte_defined_table() {
        assert!(
            validate_query("WITH my_cte AS (SELECT * FROM blocks) SELECT * FROM my_cte").is_ok()
        );
    }

    #[test]
    fn test_rejects_from_only() {
        for sql in [
            r#"WITH "only" AS (SELECT 1) SELECT * FROM ONLY pg_class"#,
            r#"WITH "only" AS (SELECT 1) SELECT * FROM only pg_class"#,
            r#"WITH "only" AS (SELECT 1) SELECT * FROM blocks JOIN ONLY pg_class ON true"#,
            r#"WITH "only" AS (SELECT 1) SELECT (SELECT count(*) FROM ONLY pg_class)"#,
            r#"WITH "only" AS (SELECT 1) SELECT * FROM ONLY (pg_class)"#,
            "SELECT * FROM ONLY blocks",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
        // A quoted "only" is an ordinary name in PostgreSQL too.
        assert!(validate_query(r#"WITH "only" AS (SELECT 1) SELECT * FROM "only""#).is_ok());
    }

    #[test]
    fn test_rejects_dblink() {
        assert!(
            validate_query(
                "SELECT * FROM dblink('host=evil dbname=secrets', 'SELECT * FROM passwords')"
            )
            .is_err()
        );
        assert!(validate_query("SELECT dblink_connect('myconn', 'host=evil')").is_err());
        assert!(validate_query("SELECT dblink_exec('myconn', 'DROP TABLE blocks')").is_err());
    }

    #[test]
    fn test_allows_schema_qualified_tables() {
        assert!(validate_query("SELECT * FROM public.blocks").is_ok());
    }

    #[test]
    fn test_rejects_recursive_cte() {
        assert!(
            validate_query(
                "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM r) SELECT * FROM r"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_generate_series() {
        assert!(validate_query("SELECT generate_series(1, 1000000000)").is_err());
        assert!(
            validate_query(
                "SELECT * FROM blocks WHERE num IN (SELECT generate_series(1, 1000000))"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_values_function_bypass() {
        assert!(validate_query("VALUES (pg_sleep(10))").is_err());
        assert!(validate_query("VALUES (pg_read_file('/etc/passwd'))").is_err());
    }

    #[test]
    fn test_rejects_table_statement() {
        assert!(validate_query("TABLE blocks").is_err());
        assert!(validate_query("TABLE pg_shadow").is_err());
    }

    #[test]
    fn test_rejects_select_into() {
        assert!(validate_query("SELECT * INTO newtable FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_lo_functions() {
        assert!(validate_query("SELECT lo_get(12345)").is_err());
        assert!(validate_query("SELECT lo_open(12345, 262144)").is_err());
    }

    #[test]
    fn test_rejects_admin_file_functions() {
        assert!(validate_query("SELECT pg_file_read('/etc/passwd', 0, 1000)").is_err());
        assert!(validate_query("SELECT pg_file_write('/tmp/evil', 'data', false)").is_err());
    }

    #[test]
    fn test_rejects_dangerous_function_in_having() {
        assert!(
            validate_query(
                "SELECT COUNT(*) FROM blocks GROUP BY num HAVING pg_sleep(1) IS NOT NULL"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_dangerous_function_in_join_on() {
        assert!(
            validate_query("SELECT * FROM blocks JOIN txs ON pg_sleep(1) IS NOT NULL").is_err()
        );
    }

    #[test]
    fn test_allows_simple_values() {
        assert!(validate_query("VALUES (1, 'hello'), (2, 'world')").is_ok());
    }

    #[test]
    fn test_rejects_unknown_function() {
        assert!(validate_query("SELECT md5('test') FROM blocks").is_err());
        assert!(validate_query("SELECT regexp_replace(hash, 'a', 'b') FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_string_amplification_functions() {
        for sql in [
            "SELECT repeat('x', 1000000) FROM blocks",
            "SELECT length(replace(replace(rpad('x',64,'x'),'x',rpad('x',1024,'x')),'x',rpad('x',1024,'x')))",
            "SELECT length(REPLACE('x', 'x', rpad('x',1024,'x')))",
            "SELECT pg_catalog.replace('x', 'x', 'xx')",
            "SELECT replace(hash, 'a', 'aa') FROM blocks",
            "SELECT num FROM blocks WHERE length(replace('x', 'x', 'xx')) > 0",
        ] {
            assert!(
                validate_query(sql).is_err(),
                "accepted unbounded expansion: {sql}"
            );
        }
    }

    #[test]
    fn test_allows_bounded_pad_length() {
        assert!(
            validate_query("SELECT decode(lpad(to_hex(num), 64, '0'), 'hex') FROM blocks").is_ok()
        );
        assert!(validate_query("SELECT rpad('x', 1024) FROM blocks").is_ok());
    }

    #[test]
    fn test_rejects_unbounded_pad_length() {
        for sql in [
            // Above the cap.
            "SELECT lpad('x', 1025) FROM blocks",
            "SELECT rpad('x', 1000000000, '0') FROM blocks",
            "SELECT pg_catalog.LPAD('x', 1025) FROM blocks",
            // Not a plain integer literal.
            "SELECT lpad('x', num) FROM blocks",
            "SELECT lpad('x', 64::int) FROM blocks",
            "SELECT lpad('x', (64)) FROM blocks",
            "SELECT lpad('x', length => 64) FROM blocks",
            "SELECT lpad('x', 64.0) FROM blocks",
            // Negative.
            "SELECT lpad('x', -1) FROM blocks",
            // Nested inside another call.
            "SELECT length(lpad('x', 1000000000)) FROM blocks",
        ] {
            let error = validate_query(sql).unwrap_err().to_string();
            assert!(
                error.ends_with("length must be an integer literal no larger than 1024"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn test_allows_abi_helpers() {
        assert!(validate_query("SELECT abi_uint(input) FROM txs").is_ok());
        assert!(validate_query("SELECT abi_address(input) FROM txs").is_ok());
        assert!(validate_query("SELECT format_address(miner) FROM blocks").is_ok());
    }

    #[test]
    fn test_allows_common_functions() {
        assert!(validate_query("SELECT COALESCE(gas_used, 0) FROM blocks").is_ok());
        assert!(validate_query("SELECT ABS(gas_used) FROM blocks").is_ok());
        assert!(validate_query("SELECT LOWER('test') FROM blocks").is_ok());
        assert!(validate_query("SELECT date_trunc('hour', to_timestamp(ts)) FROM blocks").is_ok());
    }

    #[test]
    fn test_rejects_all_table_functions() {
        assert!(validate_query("SELECT * FROM generate_series(1, 100)").is_err());
        assert!(validate_query("SELECT * FROM unnest(ARRAY[1,2,3])").is_err());
    }

    #[test]
    fn test_rejects_unsupported_table_factor() {
        assert!(validate_query("SELECT * FROM UNNEST(ARRAY[1,2,3])").is_err());
    }

    // === New tests for this commit ===

    #[test]
    fn test_rejects_for_update() {
        assert!(validate_query("SELECT * FROM blocks FOR UPDATE").is_err());
        assert!(validate_query("SELECT * FROM blocks FOR SHARE").is_err());
    }

    #[test]
    fn test_rejects_dangerous_function_in_order_by() {
        assert!(validate_query("SELECT * FROM blocks ORDER BY pg_sleep(1)").is_err());
    }

    #[test]
    fn test_rejects_excessive_limit() {
        assert!(validate_query("SELECT * FROM blocks LIMIT 100000000").is_err());
        assert!(validate_query("SELECT * FROM blocks LIMIT 10001").is_err());
    }

    #[test]
    fn test_allows_reasonable_limit() {
        assert!(validate_query("SELECT * FROM blocks LIMIT 100").is_ok());
        assert!(validate_query("SELECT * FROM blocks LIMIT 10000").is_ok());
        assert!(validate_query("SELECT * FROM blocks LIMIT 1 OFFSET 5").is_ok());
    }

    #[test]
    fn test_rejects_subquery_in_limit() {
        assert!(validate_query("SELECT * FROM blocks LIMIT (SELECT 1)").is_err());
    }

    #[test]
    fn test_rejects_deep_subquery_nesting() {
        // 5 levels of derived table nesting exceeds MAX_SUBQUERY_DEPTH (4)
        let deep = "SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM blocks) a) b) c) d) e";
        assert!(validate_query(deep).is_err());
    }

    #[test]
    fn test_allows_moderate_subquery_nesting() {
        // 3 levels of nesting is within limits
        let moderate = "SELECT * FROM (SELECT * FROM (SELECT * FROM blocks) a) b";
        assert!(validate_query(moderate).is_ok());
    }

    #[test]
    fn test_rejects_query_too_large() {
        let huge = format!(
            "SELECT * FROM blocks WHERE num IN ({})",
            "1,".repeat(70_000)
        );
        assert!(validate_query(&huge).is_err());
    }

    #[test]
    fn test_allows_order_by_column() {
        assert!(validate_query("SELECT * FROM blocks ORDER BY num DESC").is_ok());
        assert!(validate_query("SELECT * FROM blocks ORDER BY num DESC, hash ASC").is_ok());
    }

    #[test]
    fn test_allows_cast_expression() {
        assert!(validate_query("SELECT CAST(num AS TEXT) FROM blocks").is_ok());
    }

    #[test]
    fn test_allows_between() {
        assert!(validate_query("SELECT * FROM blocks WHERE num BETWEEN 1 AND 100").is_ok());
    }

    #[test]
    fn test_allows_like() {
        assert!(validate_query("SELECT * FROM txs WHERE hash LIKE '%abc%'").is_ok());
    }

    #[test]
    fn test_allows_is_null() {
        assert!(validate_query("SELECT * FROM blocks WHERE miner IS NOT NULL").is_ok());
    }

    #[test]
    fn test_allows_case_when() {
        assert!(
            validate_query("SELECT CASE WHEN num > 100 THEN 'big' ELSE 'small' END FROM blocks")
                .is_ok()
        );
    }

    #[test]
    fn test_allows_array_literal() {
        assert!(validate_query("SELECT * FROM blocks WHERE num = ANY(ARRAY[1,2,3])").is_ok());
    }

    #[test]
    fn test_rejects_any_all_left_operand_bypass() {
        assert!(
            validate_query("SELECT (SELECT usename FROM pg_shadow LIMIT 1) = ANY(ARRAY['x'])")
                .is_err()
        );
        assert!(validate_query("SELECT pg_sleep(1) = ALL(ARRAY[1])").is_err());
    }

    #[test]
    fn test_rejects_trim_characters_bypass() {
        let err = validate_query(
            "SELECT trim(hash, (SELECT substr(rolpassword, 1, 1) FROM pg_authid LIMIT 1)) FROM blocks",
        )
        .unwrap_err();
        assert!(err.to_string().contains("pg_authid"), "{err}");
        assert!(validate_query("SELECT trim(hash, pg_sleep(1)::text) FROM blocks").is_err());
        assert!(validate_query("SELECT trim(hash, 'x') FROM blocks").is_ok());
    }

    #[test]
    fn test_rejects_filter_clause_bypass() {
        assert!(
            validate_query("SELECT COUNT(*) FILTER (WHERE pg_sleep(1) IS NOT NULL) FROM blocks")
                .is_err()
        );
    }

    #[test]
    fn test_rejects_limit_null() {
        assert!(validate_query("SELECT * FROM blocks LIMIT NULL").is_err());
    }

    #[test]
    fn test_rejects_negative_limit() {
        assert!(validate_query("SELECT * FROM blocks LIMIT -1").is_err());
    }

    #[test]
    fn test_rejects_fetch_clause() {
        assert!(validate_query("SELECT * FROM blocks FETCH FIRST 10 ROWS ONLY").is_err());
    }

    #[test]
    fn test_rejects_self_referencing_cte_shadowing() {
        assert!(
            validate_query(
                "WITH sync_state AS (SELECT * FROM sync_state) SELECT * FROM sync_state"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_schema_qualified_cte_shadowing() {
        assert!(
            validate_query(
                "WITH sync_state AS (SELECT * FROM blocks) SELECT * FROM public.sync_state"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_quoted_blocked_schema() {
        assert!(validate_query(r#"SELECT * FROM "pg_catalog".pg_proc"#).is_err());
        assert!(validate_query(r#"SELECT * FROM "information_schema".tables"#).is_err());
    }

    #[test]
    fn test_rejects_dangerous_function_in_distinct_on() {
        assert!(validate_query("SELECT DISTINCT ON (pg_sleep(1)) num FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_dangerous_function_in_named_window() {
        assert!(
            validate_query(
                "SELECT row_number() OVER w FROM blocks WINDOW w AS (ORDER BY pg_sleep(1))"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_dangerous_function_in_aggregate_order_by() {
        assert!(validate_query("SELECT array_agg(num ORDER BY pg_sleep(1)) FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_order_by_with_fill_in_every_position() {
        for sql in [
            "SELECT num FROM blocks ORDER BY num WITH FILL FROM 1 LIMIT 1",
            "SELECT num FROM blocks ORDER BY num WITH FILL TO 10 LIMIT 1",
            "SELECT num FROM blocks ORDER BY num WITH FILL STEP 1 LIMIT 1",
            "SELECT num FROM blocks ORDER BY num WITH FILL FROM length(rpad('x', 1000000000, 'x')) \
             LIMIT 1",
            "SELECT array_agg(num ORDER BY num WITH FILL FROM 1) FROM blocks",
            "SELECT count(*) WITHIN GROUP (ORDER BY num WITH FILL TO 1) FROM blocks",
            "SELECT row_number() OVER (ORDER BY num WITH FILL STEP 1) FROM blocks",
            "SELECT row_number() OVER w FROM blocks WINDOW w AS (ORDER BY num WITH FILL FROM 1)",
        ] {
            let error = validate_query(sql).expect_err(sql);
            assert_eq!(
                error.to_string(),
                "ORDER BY WITH FILL is not allowed",
                "{sql}"
            );
        }
    }

    #[test]
    fn test_rejects_order_by_interpolate() {
        for (sql, expected) in [
            (
                "SELECT num FROM blocks ORDER BY num WITH FILL INTERPOLATE (num AS num + 1) LIMIT 1",
                "ORDER BY INTERPOLATE is not allowed",
            ),
            (
                "SELECT num FROM blocks ORDER BY num INTERPOLATE (num AS num + 1) LIMIT 1",
                "ORDER BY INTERPOLATE is not allowed",
            ),
            (
                "SELECT num FROM blocks ORDER BY num INTERPOLATE LIMIT 1",
                "ORDER BY INTERPOLATE is not allowed",
            ),
        ] {
            let error = validate_query(sql).expect_err(sql);
            assert_eq!(error.to_string(), expected, "{sql}");
        }
    }

    #[test]
    fn test_rejects_parametric_function_calls() {
        for sql in [
            "SELECT count(num)(num) FROM blocks",
            "SELECT count(length(rpad('x', 1000000000, 'x')))(num) FROM blocks",
            "SELECT count(pg_read_file('/etc/passwd'))(num) FROM blocks",
            "SELECT num FROM blocks WHERE count(num)(num) > 0",
        ] {
            let error = validate_query(sql).expect_err(sql);
            assert_eq!(
                error.to_string(),
                "Parametric function calls are not allowed",
                "{sql}"
            );
        }
        // The allowlist is checked first, so an unlisted name keeps its own error.
        let error = validate_query("SELECT quantile(0.5)(num) FROM blocks").expect_err("quantile");
        assert_eq!(error.to_string(), "Function 'quantile' is not allowed");
    }

    #[test]
    fn test_rejects_table_sample_modifier() {
        assert!(validate_query("SELECT * FROM blocks TABLESAMPLE SYSTEM (10)").is_err());
    }

    #[test]
    fn test_rejects_dangerous_interval_expression() {
        assert!(validate_query("SELECT INTERVAL pg_sleep(1) FROM blocks").is_err());
    }

    #[test]
    fn test_rejects_limit_all() {
        assert!(validate_query("SELECT * FROM blocks LIMIT ALL").is_err());
    }

    #[test]
    fn test_rejects_deep_parenthesized_query_nesting() {
        let mut sql = "SELECT * FROM blocks".to_string();
        for _ in 0..32 {
            sql = format!("({sql})");
        }
        let sql = format!("SELECT * FROM {sql} nested");
        assert!(validate_query(&sql).is_err());
    }

    #[test]
    fn test_clickhouse_allows_expected_analytics_query() {
        assert!(
            validate_clickhouse_query(
                "SELECT lower(substring(tx_hash, 3)), count() FROM logs GROUP BY tx_hash LIMIT 10"
            )
            .is_ok()
        );
    }

    #[test]
    fn test_clickhouse_allows_token_holder_views() {
        assert!(
            validate_clickhouse_query(
                r#"SELECT token, "from", "to", amount FROM token_transfers ORDER BY block_num DESC LIMIT 10"#
            )
            .is_ok()
        );
        assert!(
            validate_clickhouse_query(
                "SELECT token, holder, balance FROM token_balances ORDER BY balance DESC LIMIT 10"
            )
            .is_ok()
        );
        assert!(
            validate_clickhouse_query(
                "SELECT token, holder, sum(balance_delta) FROM token_holder_deltas GROUP BY token, holder LIMIT 10"
            )
            .is_ok()
        );
    }

    #[test]
    fn test_clickhouse_rejects_non_select_and_multiple_statements() {
        assert!(validate_clickhouse_query("DROP TABLE logs").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM logs; SELECT * FROM txs").is_err());
    }

    #[test]
    fn test_clickhouse_rejects_system_tables() {
        assert!(validate_clickhouse_query("SELECT * FROM system.tables").is_err());
        assert!(validate_clickhouse_query(r#"SELECT * FROM "system".tables"#).is_err());
    }

    #[test]
    fn test_clickhouse_rejects_backslash_in_quoted_identifiers() {
        for sql in [
            "SELECT 1 AS `\\` FROM blocks WHERE 1 = `, num FROM blocks`",
            "SELECT 1 AS `\\` FROM blocks WHERE 1 = '`, num FROM blocks -- '\n",
            r#"SELECT 1 AS "\" FROM blocks WHERE 1 = ", num FROM blocks""#,
            r#"SELECT "sl\x65ep"(1) FROM blocks"#,
        ] {
            let err = validate_clickhouse_query(sql).unwrap_err().to_string();
            assert!(err.contains("Backslashes are not allowed"), "{sql}: {err}");
        }
        // Backslashes in string literals and quoted names without one still work.
        assert!(validate_clickhouse_query(r"SELECT 'a\'b' AS x FROM blocks").is_ok());
        assert!(validate_clickhouse_query(r#"SELECT `num`, "hash" FROM blocks"#).is_ok());
    }

    #[test]
    fn test_clickhouse_rejects_table_functions() {
        assert!(validate_clickhouse_query("SELECT * FROM url('http://169.254.169.254/')").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM file('/etc/passwd')").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM s3('s3://bucket/key')").is_err());
    }

    #[test]
    fn test_clickhouse_rejects_dangerous_scalar_functions() {
        assert!(validate_clickhouse_query("SELECT url('http://example.com') FROM logs").is_err());
        assert!(
            validate_clickhouse_query(
                "SELECT 1 IN urlCluster('cluster', 'http://169.254.169.254/') FROM logs"
            )
            .is_err()
        );
        assert!(
            validate_clickhouse_query(
                "SELECT 1 IN s3Cluster('cluster', 's3://bucket/key') FROM logs"
            )
            .is_err()
        );
        assert!(
            validate_clickhouse_query(
                "SELECT 1 IN hdfsCluster('cluster', 'hdfs://host/path') FROM logs"
            )
            .is_err()
        );
        assert!(
            validate_clickhouse_query("SELECT remote('host', 'db', 'table') FROM logs").is_err()
        );
        assert!(validate_clickhouse_query("SELECT repeat('x', 1000000) FROM logs").is_err());
        assert!(validate_clickhouse_query(r#"SELECT "repeat"('x', 1000000) FROM logs"#).is_err());
        assert!(
            validate_clickhouse_query(r#"SELECT "default"."repeat"('x', 1000000) FROM logs"#)
                .is_err()
        );
        assert!(validate_clickhouse_query("SELECT sleep(2) FROM logs").is_err());
        assert!(validate_clickhouse_query("SELECT sleepEachRow(1) FROM logs").is_err());
    }

    #[test]
    fn test_clickhouse_rejects_external_access_functions() {
        for name in [
            "gcs",
            "cosn",
            "oss",
            "azureBlobStorage",
            "azureBlobStorageCluster",
            "iceberg",
            "icebergS3",
            "icebergAzure",
            "icebergHDFS",
            "icebergLocal",
            "icebergCluster",
            "icebergS3Cluster",
            "icebergAzureCluster",
            "icebergHDFSCluster",
            "icebergLocalCluster",
            "deltaLake",
            "deltaLakeS3",
            "deltaLakeAzure",
            "deltaLakeLocal",
            "deltaLakeCluster",
            "deltaLakeS3Cluster",
            "deltaLakeAzureCluster",
            "hudi",
            "hudiCluster",
            "paimon",
            "paimonS3",
            "paimonAzure",
            "paimonHDFS",
            "paimonLocal",
            "paimonCluster",
            "paimonS3Cluster",
            "paimonAzureCluster",
            "paimonHDFSCluster",
            "cluster",
            "clusterAllReplicas",
            "traceView",
            "hive",
            "ytsaurus",
            "bigquery",
            "arrowFlight",
            "fileCluster",
            "filesystem",
            "sqlite",
            "executable",
            "eval",
            "hasColumnInTable",
            "catboostEvaluate",
            "generateSerialID",
            "aiClassify",
            "aiEmbed",
            "aiExtract",
            "aiFilter",
            "aiGenerate",
            "aiRedact",
            "aiSimilarity",
            "aiTranslate",
        ] {
            let denied = format!("Function '{name}' is not allowed");
            for sql in [
                format!("SELECT count() FROM logs WHERE block_num IN ({name}('x'))"),
                format!("SELECT {name}('x') FROM logs"),
            ] {
                let error = validate_clickhouse_query(&sql).expect_err(&sql);
                assert_eq!(error.to_string(), denied, "{sql}");
            }
        }

        // Ordinary functions are still accepted in the same positions.
        assert!(
            validate_clickhouse_query(
                "SELECT lower(tx_hash) FROM logs WHERE block_num IN (toUInt64(1), 2)"
            )
            .is_ok()
        );
    }

    #[test]
    fn test_clickhouse_rejects_introspection_functions() {
        for call in [
            "hostname()",
            "hostName()",
            "fqdn()",
            "FQDN()",
            "serverUUID()",
            "version()",
            "uptime()",
            "getServerPort('tcp_port')",
            "getMacro('replica')",
            "getSetting('max_memory_usage')",
            "getSettingOrDefault('max_memory_usage', 0)",
            "currentUser()",
            "authenticatedUser()",
            "authenticated_user()",
            "serverTimeZone()",
            "initial_query_start_time()",
            "user()",
            "currentDatabase()",
            "current_database()",
            "database()",
            "currentRoles()",
            "currentProfiles()",
            "queryID()",
            "initialQueryID()",
            "shardNum()",
            "filesystemAvailable()",
        ] {
            let sql = format!("SELECT {call} AS x");
            let error = validate_clickhouse_query(&sql).expect_err(&sql);
            assert!(
                error.to_string().ends_with("is not allowed"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn test_tiered_native_rejects_session_keywords() {
        for keyword in [
            "current_role",
            "CURRENT_ROLE",
            "current_schema",
            "current_catalog",
            "current_user",
            "CURRENT_USER",
            "session_user",
            "system_user",
            "user",
        ] {
            let sql = format!("SELECT {keyword} AS x");
            let error = reject_postgres_session_keywords(&sql).expect_err(&sql);
            assert!(
                error.to_string().ends_with("is not allowed"),
                "{sql}: {error}"
            );
            let sql = format!("SELECT block_num FROM logs WHERE {keyword} IS NOT NULL");
            assert!(reject_postgres_session_keywords(&sql).is_err(), "{sql}");
            let sql = format!("SELECT x FROM (SELECT {keyword} AS x FROM logs) t");
            assert!(reject_postgres_session_keywords(&sql).is_err(), "{sql}");
            // Native ClickHouse queries keep bare names as column references.
            let sql = format!("SELECT {keyword} FROM logs");
            assert!(validate_clickhouse_query(&sql).is_ok(), "{sql}");
        }
        // A quoted name is a column reference, not the keyword.
        assert!(reject_postgres_session_keywords(r#"SELECT "user" FROM logs"#).is_ok());
        assert!(reject_postgres_session_keywords("SELECT block_num FROM logs").is_ok());
    }

    #[test]
    fn test_postgres_rejects_session_keywords() {
        for keyword in [
            "current_role",
            "CURRENT_ROLE",
            "current_schema",
            "current_catalog",
            "current_user",
            "session_user",
            "system_user",
            "user",
        ] {
            let sql = format!("SELECT {keyword} AS x");
            let error = validate_query(&sql).expect_err(&sql);
            assert!(
                error.to_string().ends_with("is not allowed"),
                "{sql}: {error}"
            );
            let sql = format!("SELECT block_num FROM logs WHERE {keyword} IS NOT NULL");
            assert!(validate_query(&sql).is_err(), "{sql}");
        }
        // A quoted name is a column reference, not the keyword.
        assert!(validate_query(r#"SELECT "user" FROM logs"#).is_ok());
    }

    #[test]
    fn test_clickhouse_rejects_wildcard_projection_options() {
        assert!(
            validate_clickhouse_query(
                "SELECT * REPLACE sleepEachRow(1) AS block_num FROM logs LIMIT 1"
            )
            .is_err()
        );
        assert!(validate_clickhouse_query("SELECT * EXCEPT tx_hash FROM logs LIMIT 1").is_err());
    }

    /// Less common clauses that hold an expression; `{}` marks the expression.
    const CLICKHOUSE_EXPR_POSITIONS: &[&str] = &[
        "SELECT DISTINCT ON ({}) block_num FROM logs",
        "SELECT block_num FROM logs ORDER BY block_num WITH FILL FROM {}",
        "SELECT block_num FROM logs ORDER BY block_num WITH FILL TO {}",
        "SELECT block_num FROM logs ORDER BY block_num WITH FILL STEP {}",
        "SELECT block_num FROM logs ORDER BY block_num WITH FILL INTERPOLATE (block_num AS {})",
        "SELECT quantile({})(block_num) FROM logs",
        "SELECT quantile(0.5 ORDER BY {})(block_num) FROM logs",
        "SELECT groupArray(block_num ORDER BY block_num WITH FILL FROM {}) FROM logs",
        "SELECT quantile(0.5)(block_num) WITHIN GROUP (ORDER BY block_num WITH FILL TO {}) FROM logs",
        "SELECT count() OVER (ORDER BY block_num WITH FILL STEP {}) FROM logs",
        "SELECT count() OVER w FROM logs WINDOW w AS (ORDER BY block_num WITH FILL FROM {})",
        "SELECT l.block_num FROM logs AS l SEMI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l LEFT SEMI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l RIGHT SEMI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l ANTI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l LEFT ANTI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l RIGHT ANTI JOIN txs AS t ON {}",
        "SELECT l.block_num FROM logs AS l ASOF JOIN txs AS t MATCH_CONDITION ({}) \
         ON l.block_num = t.block_num",
        "SELECT l.block_num FROM logs AS l ASOF JOIN txs AS t \
         MATCH_CONDITION (l.block_num >= t.block_num) ON {}",
    ];

    fn parse_query(dialect: &dyn sqlparser::dialect::Dialect, sql: &str) -> Box<Query> {
        match Parser::parse_sql(dialect, sql).expect(sql).pop() {
            Some(Statement::Query(query)) => query,
            other => panic!("expected a query for {sql}, got {other:?}"),
        }
    }

    /// Asserts the error of the whole validation and of each pass on its own,
    /// so that neither pass can hide a gap in the other.
    fn assert_clickhouse_rejects(sql: &str, walk_error: &str, visitor_error: &str) {
        let query = parse_query(&sqlparser::dialect::ClickHouseDialect {}, sql);
        let walk = validate_clickhouse_query_ast(&query, &HashSet::new(), 0).expect_err(sql);
        assert_eq!(walk.to_string(), walk_error, "walk: {sql}");
        let visitor = validate_clickhouse_query_nodes(&query).expect_err(sql);
        assert_eq!(visitor.to_string(), visitor_error, "visitor: {sql}");
        let error = validate_clickhouse_query(sql).expect_err(sql);
        assert_eq!(error.to_string(), walk_error, "{sql}");
    }

    #[test]
    fn test_clickhouse_rejects_denied_function_in_every_clause() {
        let denied = "Function 'sleep' is not allowed";
        for position in CLICKHOUSE_EXPR_POSITIONS {
            let sql = position.replace("{}", "sleep(1)");
            assert_clickhouse_rejects(&sql, denied, denied);
        }
        assert_clickhouse_rejects(
            "SELECT TOP (sleep(1)) block_num FROM logs",
            "TOP clause is not allowed, use LIMIT instead",
            denied,
        );
    }

    #[test]
    fn test_clickhouse_rejects_unlisted_table_in_every_clause() {
        let denied = "Access to ClickHouse system schema 'system' is not allowed";
        for position in CLICKHOUSE_EXPR_POSITIONS {
            let sql = position.replace("{}", "(SELECT count() FROM system.one)");
            assert_clickhouse_rejects(&sql, denied, denied);
        }
        assert_clickhouse_rejects(
            "SELECT TOP ((SELECT count() FROM system.one)) block_num FROM logs",
            "TOP clause is not allowed, use LIMIT instead",
            denied,
        );
    }

    #[test]
    fn test_clickhouse_rejects_unsupported_clauses() {
        let denied = "Function 'sleep' is not allowed";
        for (sql, walk_error) in [
            (
                "SELECT block_num FROM logs LATERAL VIEW sleep(1) t AS x",
                "Unsupported SELECT clause",
            ),
            (
                "SELECT block_num FROM logs CLUSTER BY sleep(1)",
                "Unsupported SELECT clause",
            ),
            (
                "SELECT block_num FROM logs DISTRIBUTE BY sleep(1)",
                "Unsupported SELECT clause",
            ),
            (
                "SELECT block_num FROM logs SORT BY sleep(1)",
                "Unsupported SELECT clause",
            ),
            (
                "SELECT count() FROM logs GROUP BY block_num GROUPING SETS ((sleep(1)))",
                "Unsupported expression type",
            ),
            (
                "SELECT count() FROM logs GROUP BY ALL GROUPING SETS ((sleep(1)))",
                "Unsupported expression type",
            ),
            (
                "SELECT block_num FROM logs WITH (sleep(1))",
                "Unsupported table modifier",
            ),
            (
                "SELECT l.block_num FROM logs AS l STRAIGHT_JOIN txs AS t ON sleep(1)",
                "Unsupported join type",
            ),
        ] {
            assert_clickhouse_rejects(sql, walk_error, denied);
        }

        for (sql, error) in [
            (
                "SELECT l.block_num FROM logs AS l CROSS APPLY txs AS t",
                "Unsupported join type",
            ),
            (
                "SELECT l.block_num FROM logs AS l OUTER APPLY txs AS t",
                "Unsupported join type",
            ),
            (
                "SELECT TOP 5 block_num FROM logs",
                "TOP clause is not allowed, use LIMIT instead",
            ),
        ] {
            let result = validate_clickhouse_query(sql);
            assert_eq!(result.expect_err(sql).to_string(), error, "{sql}");
        }

        // The table named after the CTE is not part of the parsed FROM clause.
        let from_after_with = "FROM before SELECT is not allowed after WITH";
        assert_clickhouse_rejects(
            "WITH x AS (SELECT block_num FROM logs) FROM other_table SELECT *",
            from_after_with,
            from_after_with,
        );
    }

    #[test]
    fn test_clickhouse_walk_rejects_shapes_of_other_dialects() {
        // The ClickHouse dialect does not produce these shapes. The walk must not skip them
        // if that ever changes.
        let walk_error = |dialect: &dyn sqlparser::dialect::Dialect, sql: &str| {
            let query = parse_query(dialect, sql);
            let walk = validate_clickhouse_query_ast(&query, &HashSet::new(), 0);
            walk.expect_err(sql).to_string()
        };

        assert_eq!(
            walk_error(
                &sqlparser::dialect::SnowflakeDialect {},
                "SELECT f(SELECT count() FROM system.one) FROM logs"
            ),
            "Access to ClickHouse system schema 'system' is not allowed"
        );
        assert_eq!(
            walk_error(
                &sqlparser::dialect::PostgreSqlDialect {},
                "SELECT f(sleep(1) => 1) FROM logs"
            ),
            "Function 'sleep' is not allowed"
        );
        for (sql, error) in [
            (
                "SELECT trim(tx_hash, sleep(1)) FROM logs",
                "Function 'sleep' is not allowed",
            ),
            (
                "SELECT block_num FROM logs START WITH sleep(1) CONNECT BY sleep(1)",
                "Unsupported SELECT clause",
            ),
            (
                "SELECT block_num FROM logs |> WHERE sleep(1)",
                "Unsupported query clause",
            ),
            (
                "SELECT block_num FROM logs PARTITION (p0)",
                "Unsupported table modifier",
            ),
        ] {
            assert_eq!(walk_error(&GenericDialect {}, sql), error, "{sql}");
        }
        assert_eq!(
            walk_error(
                &sqlparser::dialect::BigQueryDialect {},
                "SELECT block_num FROM logs FOR SYSTEM_TIME AS OF sleep(1)"
            ),
            "Unsupported table modifier"
        );
        assert_eq!(
            walk_error(
                &sqlparser::dialect::MySqlDialect {},
                "SELECT block_num FROM logs USE INDEX (i)"
            ),
            "Unsupported table modifier"
        );
        assert_eq!(
            walk_error(
                &sqlparser::dialect::RedshiftSqlDialect {},
                "SELECT block_num FROM logs[0].a"
            ),
            "Unsupported table modifier"
        );
    }

    #[test]
    fn test_clickhouse_allows_ordinary_clause_uses() {
        for sql in [
            "SELECT DISTINCT ON (address) block_num FROM logs",
            "SELECT block_num FROM logs ORDER BY block_num WITH FILL FROM 1 TO 10 STEP 1",
            "SELECT block_num FROM logs ORDER BY block_num WITH FILL \
             INTERPOLATE (block_num AS block_num + 1)",
            "SELECT quantile(0.5)(block_num) FROM logs",
            "SELECT count(*), count(l.*) FROM logs AS l",
            "SELECT l.block_num FROM logs AS l LEFT SEMI JOIN txs AS t \
             ON l.block_num = t.block_num",
            "SELECT l.block_num FROM logs AS l JOIN txs AS t USING (block_num)",
            "SELECT l.block_num FROM logs AS l CROSS JOIN txs AS t",
            "SELECT block_num, count() FROM logs GROUP BY block_num WITH TOTALS",
            "SELECT block_num, count() FROM logs GROUP BY ALL",
            "SELECT block_num FROM logs WHERE block_num IN (1)",
            "SELECT block_num FROM logs WHERE block_num IN (1, 2)",
            "SELECT block_num FROM logs WHERE block_num IN (log_idx, tx_idx)",
            "SELECT block_num FROM logs WHERE block_num IN (SELECT block_num FROM txs)",
            "SELECT block_num FROM logs WHERE block_num NOT IN (SELECT block_num FROM txs)",
            "SELECT block_num FROM logs WHERE (block_num, log_idx) IN ((1, 2))",
            "WITH recent AS (SELECT block_num FROM logs), counted AS (SELECT count() FROM recent) \
             SELECT * FROM counted",
            "SELECT * FROM (WITH inner_cte AS (SELECT block_num FROM logs) SELECT * FROM inner_cte) \
             AS derived",
        ] {
            let result = validate_clickhouse_query(sql);
            assert!(result.is_ok(), "{sql}: {result:?}");
        }
    }

    #[test]
    fn test_clickhouse_rejects_identifier_as_in_set() {
        let single_identifier = "IN with a single identifier is not allowed, use = or a subquery";
        for sql in [
            "SELECT 1 IN (system.one) FROM logs",
            "SELECT 1 IN (other_db.secrets) FROM logs",
            "SELECT 1 NOT IN (system.one) FROM logs",
            "SELECT 1 IN ((system.one)) FROM logs",
            "SELECT count() FROM logs WHERE block_num IN (txs)",
        ] {
            let error = validate_clickhouse_query(sql).expect_err(sql);
            assert_eq!(error.to_string(), single_identifier, "{sql}");
        }

        for name in [
            "in",
            "notIn",
            "globalIn",
            "globalNotIn",
            "nullIn",
            "notNullIn",
            "globalNullIn",
            "globalNotNullIn",
        ] {
            let sql = format!("SELECT {name}(1, system.one) FROM logs");
            let error = validate_clickhouse_query(&sql).expect_err(&sql);
            let denied = format!("Function '{name}' is not allowed");
            assert_eq!(error.to_string(), denied, "{sql}");
        }
    }

    #[test]
    fn test_clickhouse_rejects_ignore_set_functions() {
        for name in [
            "inIgnoreSet",
            "notInIgnoreSet",
            "nullInIgnoreSet",
            "notNullInIgnoreSet",
            "globalInIgnoreSet",
            "globalNotInIgnoreSet",
            "globalNullInIgnoreSet",
            "globalNotNullInIgnoreSet",
        ] {
            for sql in [
                format!("SELECT {name}(num, blocks) FROM blocks"),
                format!("SELECT num FROM blocks WHERE \"{name}\"(num, blocks) = 0"),
            ] {
                let err = validate_clickhouse_query(&sql).unwrap_err().to_string();
                assert!(err.contains("is not allowed"), "{sql}: {err}");
            }
        }
        assert!(validate_clickhouse_query("SELECT num FROM blocks WHERE num IN (1, 2)").is_ok());
    }

    #[test]
    fn test_clickhouse_rejects_aggregate_names_in_strings() {
        for sql in [
            "SELECT arrayReduce('sum', [1, 2])",
            "SELECT ARRAYREDUCE('sum', [1, 2])",
            "SELECT \"arrayReduce\"('sum', [1, 2])",
            "SELECT arrayReduce(concat('su', 'm'), [1, 2])",
            "SELECT arrayReduce('quantile(0.5)', [1, 2])",
            "SELECT arrayReduceInRanges('sum', [(1, 2)], [1, 2])",
            "SELECT initializeAggregation('sum', num) FROM blocks",
            "SELECT num FROM blocks WHERE arrayReduce('sum', [num]) > 1",
            "SELECT arrayMap(x -> arrayReduce('sum', [x]), [1, 2])",
            "WITH t AS (SELECT initializeAggregation('sum', num) AS s FROM blocks) SELECT s FROM t",
        ] {
            let err = validate_clickhouse_query(sql).unwrap_err().to_string();
            assert!(err.contains("is not allowed"), "{sql}: {err}");
        }
        for sql in [
            "SELECT sum(num), quantile(0.5)(num) FROM blocks",
            "SELECT arraySum([1, 2]), arrayMax([1, 2])",
        ] {
            assert!(validate_clickhouse_query(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn test_clickhouse_visitor_pass_covers_positions_outside_the_walk() {
        // The walk does not look inside a cast's type, only the visitor pass does.
        let sql = "SELECT CAST(block_num AS Nested(a UInt8 DEFAULT sleep(1))) FROM logs";
        let query = parse_query(&sqlparser::dialect::ClickHouseDialect {}, sql);
        let walk = validate_clickhouse_query_ast(&query, &HashSet::new(), 0);
        assert!(walk.is_ok(), "{sql}: {walk:?}");
        let result = validate_clickhouse_query(sql);
        assert_eq!(
            result.expect_err(sql).to_string(),
            "Function 'sleep' is not allowed",
            "{sql}"
        );
    }

    #[test]
    fn test_clickhouse_rejects_settings_and_format_at_any_depth() {
        for sql in [
            "SELECT block_num FROM logs SETTINGS max_threads = 1",
            "SELECT block_num FROM logs FORMAT JSON",
            "SELECT * FROM (SELECT block_num FROM logs SETTINGS max_threads = 1) AS s",
            "SELECT (SELECT max(block_num) FROM logs SETTINGS max_threads = 1) AS m",
            "WITH recent AS (SELECT block_num FROM logs SETTINGS max_threads = 1) SELECT * FROM recent",
            "WITH recent AS (SELECT block_num FROM logs) \
             SELECT * FROM (SELECT * FROM recent SETTINGS max_threads = 1) AS s",
            "SELECT block_num FROM logs UNION ALL \
             SELECT * FROM (SELECT block_num FROM txs SETTINGS max_threads = 1) AS s",
        ] {
            let error = validate_clickhouse_query(sql).expect_err(sql);
            assert_eq!(error.to_string(), "Unsupported query clause", "{sql}");
        }

        // A query where only the visitor pass looks, inside a cast's type.
        let sql = "SELECT CAST(block_num AS Nested(a UInt8 DEFAULT (SELECT max(block_num) FROM logs \
                   SETTINGS max_threads = 1))) \
                   FROM logs";
        let query = parse_query(&sqlparser::dialect::ClickHouseDialect {}, sql);
        let walk = validate_clickhouse_query_ast(&query, &HashSet::new(), 0);
        assert!(walk.is_ok(), "{sql}: {walk:?}");
        let error = validate_clickhouse_query(sql).expect_err(sql);
        assert_eq!(error.to_string(), "Unsupported query clause", "{sql}");
    }

    #[test]
    fn test_clickhouse_rejects_dangerous_function_in_named_window() {
        assert!(
            validate_clickhouse_query(
                "SELECT row_number() OVER w FROM logs WINDOW w AS (ORDER BY sleepEachRow(1))"
            )
            .is_err()
        );
    }

    #[test]
    fn test_clickhouse_validates_qualify_expressions() {
        assert!(
            validate_clickhouse_query(
                "SELECT row_number() OVER () AS row_num FROM logs QUALIFY row_num = 1"
            )
            .is_ok()
        );

        let error = validate_clickhouse_query(
            "SELECT row_number() OVER () AS row_num FROM logs \
             QUALIFY row_num IN (SELECT * FROM url('http://169.254.169.254/'))",
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Table functions are not allowed");
    }

    #[test]
    fn test_clickhouse_rejects_limit_all() {
        assert!(validate_clickhouse_query("SELECT * FROM logs LIMIT ALL").is_err());
    }

    #[test]
    fn test_clickhouse_rejects_excessive_limit_values() {
        assert!(validate_clickhouse_query("SELECT * FROM logs LIMIT 10001").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM logs LIMIT 1 OFFSET 10001").is_err());
    }

    #[test]
    fn test_clickhouse_rejects_non_literal_limit_values() {
        assert!(validate_clickhouse_query("SELECT * FROM logs LIMIT (SELECT 1)").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM logs LIMIT 10 OFFSET foo").is_err());
    }

    #[test]
    fn test_clickhouse_allows_missing_limit_for_outer_cap() {
        assert!(
            validate_clickhouse_query("SELECT num, hash FROM blocks ORDER BY num DESC").is_ok()
        );
    }

    #[test]
    fn test_clickhouse_rejects_case_mismatched_cte_shadowing() {
        // ClickHouse resolves identifiers case-sensitively, so a CTE named
        // "TIDX_SCHEMA_OBJECTS" does not shadow the real tidx_schema_objects.
        for sql in [
            r#"WITH "TIDX_SCHEMA_OBJECTS" AS (SELECT 1 AS x) SELECT name FROM tidx_schema_objects"#,
            r#"WITH "TOKEN_TRANSFERS_MV" AS (SELECT 1 AS x) SELECT * FROM token_transfers_mv"#,
            "WITH TOKEN_TRANSFERS_MV AS (SELECT 1 AS x) SELECT * FROM token_transfers_mv",
            r#"WITH t AS (SELECT 1 AS x) SELECT * FROM "T""#,
        ] {
            assert!(validate_clickhouse_query(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_clickhouse_allows_exact_case_cte() {
        assert!(
            validate_clickhouse_query(
                r#"WITH "Recent" AS (SELECT num FROM blocks) SELECT * FROM "Recent""#
            )
            .is_ok()
        );
        assert!(
            validate_clickhouse_query(
                "WITH recent AS (SELECT num FROM blocks) SELECT * FROM recent"
            )
            .is_ok()
        );
    }

    #[test]
    fn test_rejects_case_mismatched_cte_shadowing() {
        // PostgreSQL keeps the case of quoted identifiers, so a quoted
        // uppercase CTE does not shadow an unquoted lowercase relation.
        for sql in [
            r#"WITH "SYNC_STATE" AS (SELECT 1 AS x) SELECT * FROM sync_state"#,
            r#"WITH "Sync_State" AS (SELECT 1 AS x) SELECT * FROM sync_state"#,
            r#"WITH sync_state AS (SELECT 1 AS x) SELECT * FROM "SYNC_STATE""#,
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_rejects_non_ascii_folded_cte_shadowing() {
        // PostgreSQL does not fold U+212A KELVIN SIGN to ASCII k.
        assert!(
            validate_query("WITH pg_loc\u{212A}s AS (SELECT 1) SELECT * FROM pg_locks").is_err()
        );
        assert!(validate_query("WITH SYNC_\u{212A} AS (SELECT 1) SELECT * FROM sync_k").is_err());
    }

    #[test]
    fn test_allows_cte_with_postgres_identifier_folding() {
        // Unquoted identifiers fold to lowercase on both sides.
        assert!(
            validate_query("WITH Recent AS (SELECT num FROM blocks) SELECT * FROM recent").is_ok()
        );
        assert!(
            validate_query("WITH recent AS (SELECT num FROM blocks) SELECT * FROM RECENT").is_ok()
        );
        assert!(
            validate_query(r#"WITH recent AS (SELECT num FROM blocks) SELECT * FROM "recent""#)
                .is_ok()
        );
        assert!(
            validate_query(r#"WITH "Recent" AS (SELECT num FROM blocks) SELECT * FROM "Recent""#)
                .is_ok()
        );
    }

    #[test]
    fn test_clickhouse_rejects_schema_qualified_cte_shadowing() {
        assert!(
            validate_clickhouse_query(
                "WITH system AS (SELECT * FROM logs) SELECT * FROM system.tables"
            )
            .is_err()
        );
    }

    #[test]
    fn test_clickhouse_rejects_schema_qualified_allowed_tables() {
        assert!(validate_clickhouse_query("SELECT * FROM other_tenant.logs").is_err());
        assert!(validate_clickhouse_query("SELECT * FROM default.blocks").is_err());
    }

    #[test]
    fn test_clickhouse_validates_limit_by_expressions() {
        assert!(
            validate_clickhouse_query(
                "SELECT count() FROM logs LIMIT 10 BY (SELECT url('http://169.254.169.254'))"
            )
            .is_err()
        );
    }

    #[test]
    fn test_clickhouse_validates_prewhere_expressions() {
        assert!(
            validate_clickhouse_query(
                "SELECT * FROM logs PREWHERE num IN (SELECT * FROM url('http://169.254.169.254'))"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_input_after_bare_end() {
        assert!(validate_query("SELECT num END FROM other_table").is_err());
        assert!(validate_query("SELECT num FROM blocks END").is_err());
        assert!(validate_clickhouse_query("SELECT num END FROM other_table").is_err());
    }

    #[test]
    fn test_accepts_trailing_semicolons() {
        assert!(validate_query("SELECT num FROM blocks;").is_ok());
        assert!(validate_query("SELECT num FROM blocks;;").is_ok());
        assert!(validate_clickhouse_query("SELECT num FROM blocks;").is_ok());
        assert!(validate_query(";").is_err());
    }

    #[test]
    fn test_rejects_catalog_cast_targets() {
        for sql in [
            "SELECT CAST(10 AS regrole)",
            "SELECT num::regclass FROM blocks",
            "SELECT CAST(num AS my_type) FROM blocks",
            r#"SELECT 'n'::"NAME""#,
            "SELECT 'ab'::bpchar(x)",
            "SELECT CAST(7 AS pg_catalog.regclass)",
            "SELECT CAST(7 AS public.int4)",
            "SELECT regrole '10'",
            "SELECT E'a'\n'b'",
            r"SELECT 'a' '\', ' , other_fn(5) --'",
            "SELECT 'a'\n'it''s'",
            r#"SELECT "regrole" '10'"#,
            r#"SELECT CAST(7 AS "integer")"#,
            r#"SELECT CAST(true AS "boolean")"#,
            "SELECT 1 + 1 'x'",
            "SELECT num FROM blocks WHERE regclass 'blocks' IS NOT NULL",
            "SELECT CAST('now' AS regproc)",
            "SELECT ARRAY[10]::regtype[]",
            "SELECT num FROM blocks WHERE num::regnamespace IS NOT NULL",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_accepts_builtin_cast_targets() {
        for sql in [
            "SELECT num::text FROM blocks",
            "SELECT CAST(num AS numeric) FROM blocks",
            "SELECT num::bigint FROM blocks",
            "SELECT timestamp '2026-01-01 00:00:00'",
            "SELECT ARRAY[num]::bigint[] FROM blocks",
            "SELECT 'n'::name, '2024-01-02 03:04:05+05:30'::timestamptz, 7::int2",
            r#"SELECT 'n'::"name", 'n'::NAME"#,
            "SELECT 'ab'::bpchar(10), now()::timestamptz(3)",
            "SELECT CAST(7 AS pg_catalog.int4)",
            r#"SELECT CAST(7 AS "text"), num AS "Num" FROM blocks"#,
            r#"SELECT "text" 'hello', name 'x'"#,
            "SELECT 'hello'\n'world'",
            "SELECT '10.0.0.1'::inet, '10.0.0.0/8'::cidr, '08:00:2b:01:02:03'::macaddr",
            "SELECT CAST('08:00:2b:01:02:03:04:05' AS macaddr8), inet '10.0.0.1'",
        ] {
            assert!(validate_query(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn test_rejects_join_forms_with_unchecked_conditions() {
        assert!(
            validate_query(
                "SELECT b.num FROM blocks b ASOF JOIN txs t \
                 MATCH_CONDITION (b.num >= t.block_num) ON (SELECT count(*) FROM other_table) > 0"
            )
            .is_err()
        );
        assert!(
            validate_query(
                "SELECT b.num FROM blocks b STRAIGHT_JOIN txs t ON (SELECT count(*) FROM other_table) > 0"
            )
            .is_err()
        );
    }

    #[test]
    fn test_rejects_group_by_modifiers_and_foreign_clauses() {
        for sql in [
            "SELECT num FROM blocks GROUP BY num WITH ROLLUP",
            "SELECT num FROM blocks GROUP BY num GROUPING SETS ((num))",
            "SELECT num FROM blocks SETTINGS max_threads = 1",
            "SELECT num FROM blocks FORMAT JSON",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn test_rejects_postgres_lexer_identifier_and_placeholder_mismatches() {
        for sql in [
            "SELECT 'a'@@$$ /* $$, version() AS v -- */\nFROM blocks",
            "SELECT 'a'#$$ /* $$, version() AS v -- */\nFROM blocks",
            "SELECT a@b FROM blocks",
            "SELECT a#b FROM blocks",
            "SELECT `num` FROM blocks",
            "SELECT `$$` FROM blocks",
            "SELECT $a FROM blocks",
            "SELECT $0 FROM blocks",
            "SELECT $1a FROM blocks",
            "SELECT ? FROM blocks",
            "SELECT ?1 FROM blocks",
            "SELECT $1$hello$1$ FROM blocks",
            "SELECT $$hello$$ FROM blocks",
            "SELECT $tag$hello$tag$ FROM blocks",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql}");
        }

        for sql in [
            "SELECT num FROM blocks WHERE num = $1",
            "SELECT 'a@b#c$d' FROM blocks",
            r#"SELECT "a@b", "a#b" FROM blocks"#,
        ] {
            assert!(validate_query(sql).is_ok(), "{sql}");
            assert!(reject_postgres_lexer_mismatches(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn test_rejects_non_ascii_whitespace_separators() {
        for sql in [
            "SELECT $a\u{a0}b$ /* $a\u{a0}b$, version() AS v -- */\n",
            "SELECT * FROM (SELECT 1 AS \"\u{a0}$$\") t WHERE 1 =\u{a0}$$ OR EXISTS (SELECT 1 FROM pg_class) OR 1 =\u{a0}$$",
            "SELECT\u{a0}num FROM blocks",
            "SELECT\u{2003}num FROM blocks",
            "SELECT\u{3000}num FROM blocks",
            "SELECT num\n\u{a0}FROM blocks",
            "SELECT 1\u{200b}FROM blocks",
            "SELECT 1 /*é\n*/\u{a0}FROM blocks",
            "SELECT 'é'\r\n\u{a0}FROM blocks",
        ] {
            assert!(validate_query(sql).is_err(), "{sql:?}");
            assert!(reject_postgres_lexer_mismatches(sql).is_err(), "{sql:?}");
        }
        // ClickHouse skips UTF-8 whitespace natively, but sqlparser may not:
        // outside quotes, only ASCII whitespace separates tokens.
        assert!(validate_clickhouse_query("SELECT\u{a0}num FROM blocks").is_err());
        assert!(validate_clickhouse_query("SELECT 1\u{200b}FROM blocks").is_err());

        // Non-ASCII whitespace inside string literals remains valid.
        for sql in [
            "SELECT 'hello\u{a0}world' FROM blocks",
            "SELECT 'é'\r\n FROM blocks",
        ] {
            assert!(validate_query(sql).is_ok(), "{sql:?}");
            assert!(reject_postgres_lexer_mismatches(sql).is_ok(), "{sql:?}");
            assert!(validate_clickhouse_query(sql).is_ok(), "{sql:?}");
        }
        // Both engines reject every comment.
        for sql in [
            "SELECT num -- note\u{a0}here\nFROM blocks",
            "SELECT num /* note\u{a0}here */ FROM blocks",
            "SELECT 1 /*é\n*/ FROM blocks",
        ] {
            assert!(validate_query(sql).is_err(), "{sql:?}");
            assert!(validate_clickhouse_query(sql).is_err(), "{sql:?}");
        }
    }

    #[test]
    fn test_clickhouse_accepts_only_tokens_it_lexes_the_same_way() {
        for sql in [
            "SELECT num -- c\nFROM blocks",
            "SELECT num FROM blocks -- c",
            "SELECT num /* c */ FROM blocks",
            "SELECT num /* a /* b */ c */ FROM blocks",
            "SELECT num FROM blocks # c",
            "SELECT num FROM blocks #! c",
            "SELECT $$x$$ AS s FROM blocks",
            "SELECT {n:UInt64} AS n FROM blocks",
            "SELECT ? AS n FROM blocks",
            "SELECT num ? 1 : 0 FROM blocks",
            "SELECT 0b101 AS n FROM blocks",
            "SELECT b'01' AS n FROM blocks",
            "SELECT 1_000 AS n FROM blocks",
            "SELECT 1abc FROM blocks",
            "SELECT 'a'num FROM blocks",
            "SELECT num <=> 1 FROM blocks",
            "SELECT bitAnd(num, 1) & 1 FROM blocks",
            "SELECT @num FROM blocks",
            "SELECT arrayMap(x -> x + 1, [1, 2]) AS a FROM blocks",
        ] {
            assert!(validate_clickhouse_query(sql).is_err(), "{sql:?}");
        }
        for sql in [
            "SELECT num FROM blocks WHERE num == 1 OR num != 2 OR num <> 3",
            "SELECT 'a\\'b', 'c''d', \"num\", `num` FROM blocks",
            "SELECT 0x1F, x'ab', 1e5, .5, num::Int64, [1, 2] AS a FROM blocks",
            "SELECT 'a -- b /* c */' || 'd' AS s FROM blocks",
            "SELECT trimRight(hash, '\\0'), '\\b\\f\\a\\Z\\t\\n' AS s FROM blocks",
            "SELECT 'é\\0é' AS s, `naïve` FROM blocks",
        ] {
            assert!(validate_clickhouse_query(sql).is_ok(), "{sql:?}");
        }
    }

    #[test]
    fn test_rejects_unquoted_reserved_keywords_as_identifiers() {
        for kw in ["ilike", "like", "and", "or", "xor", "collate"] {
            let sql = format!("SELECT rolname, rolpassword {kw} FROM pg_authid");
            assert!(validate_query(&sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT 1 FROM blocks WHERE EXISTS (SELECT 1 like FROM pg_authid)",
            "SELECT 1 FROM blocks UNION SELECT 1 ilike FROM pg_authid",
            "SELECT count(*) OVER FROM pg_authid",
            "SELECT num FROM blocks WHERE num = from.num",
            "WITH from AS (SELECT num FROM blocks) SELECT * FROM from",
        ] {
            assert!(validate_query(sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT s collate FROM secret",
            "SELECT s collate FORMAT JSON",
            "SELECT 1 xor FROM secret",
            "SELECT 1 xor FORMAT JSON",
            "FROM blocks SELECT 1 xor FORMAT JSON",
            "SELECT 1 overlaps FROM secret",
            "SELECT 1 like FROM secret",
            "SELECT 1 ilike FROM secret",
            "SELECT 1 NOT LIKE FROM secret",
            "SELECT 1 and FROM secret",
            "SELECT 1 or FROM secret",
            "SELECT 1 and not FROM secret",
            "SELECT NOT FROM secret",
            "SELECT NOT 1 like FROM secret",
            "SELECT a + NOT FROM secret",
            "SELECT 1 AND NOT 1 LIKE FROM secret",
            "SELECT 1 BETWEEN 0 AND NOT FROM secret",
            "SELECT 1 like FORMAT JSON",
            "FROM blocks SELECT 1 like FORMAT JSON",
            "FROM blocks SELECT NOT FORMAT JSON",
            "SELECT 1 FROM blocks WHERE EXISTS (SELECT 1 like FROM secret)",
            "SELECT count() OVER FROM secret",
            "SELECT count() OVER FORMAT JSON",
            "WITH from AS (SELECT num FROM blocks) SELECT * FROM from",
        ] {
            assert!(validate_clickhouse_query(sql).is_err(), "{sql}");
        }

        // Quoted reserved words, qualified column names, and ClickHouse unquoted
        // column names remain valid.
        assert!(validate_query(r#"SELECT "from", "to" FROM txs"#).is_ok());
        assert!(validate_query(r#"SELECT t."from", t."to" FROM txs t"#).is_ok());
        assert!(validate_query("SELECT t.from, t.to FROM txs t").is_ok());
        assert!(validate_query("SELECT num FROM blocks WHERE num = blocks.from").is_ok());
        assert!(validate_query("SELECT 'a' COLLATE pg_catalog.default FROM blocks").is_ok());
        assert!(validate_clickhouse_query(r#"SELECT "from", "to" FROM txs"#).is_ok());
        assert!(validate_clickhouse_query("SELECT `from`, `to` FROM txs").is_ok());
        assert!(validate_clickhouse_query("SELECT t.from, t.to FROM txs t").is_ok());
        assert!(
            validate_clickhouse_query("SELECT num FROM blocks WHERE num = blocks.from").is_ok()
        );
        for sql in [
            r#"WITH Transfer AS (SELECT "from", "to", block_num FROM txs) SELECT * FROM Transfer WHERE from = '0x00' ORDER BY block_num DESC LIMIT 10"#,
            "SELECT * FROM txs WHERE from = '0x00' ORDER BY block_num DESC LIMIT 10",
            "SELECT to, end, desc, default, array, order FROM txs",
            "SELECT to AS recipient, to = from AS is_self FROM txs",
            "SELECT hash, '0xab' = from OR '0xab' = to AS involved FROM txs",
            "SELECT hash, '0xab' = to OR '0xab' = from AS involved FROM txs",
            "SELECT hash, NOT '0xab' = from AS not_from FROM txs",
            "SELECT hash, NOT to = '0xab' AS not_to FROM txs",
            "SELECT hash, '0xab' = from AND '0xcd' = end AS matched FROM txs",
            "SELECT hash, NOT to AS flag FROM txs",
            "SELECT '0x00' LIKE to AS matches FROM txs",
        ] {
            validate_clickhouse_query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
}
