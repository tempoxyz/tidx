mod filters;
mod parser;
mod router;
pub mod tag;
mod tiered_split;
mod validator;

pub use parser::{
    AbiParam, AbiType, EventSignature, apply_event_signature_ctes_clickhouse,
    apply_event_signature_ctes_postgres, apply_event_signature_ctes_tiered,
    extract_column_references, extract_equality_filters, extract_group_by_columns,
    extract_order_by_columns, extract_raw_column_predicates,
};
pub use router::QueryRoute;
pub use tag::QueryTag;
pub use tiered_split::{
    HotWindow, TieredSplit, hot_window_confined, hot_window_confinement, plan_tiered_split,
};
pub use validator::{
    HARD_LIMIT_MAX, reject_postgres_session_keywords, validate_clickhouse_query, validate_query,
};

pub(crate) use parser::{check_event_signature_limits, trim_statement_delimiters};
pub(crate) use validator::{
    reject_clickhouse_backslash_identifiers, reject_foreign_table_syntax,
    reject_postgres_lexer_mismatches,
};

use regex_lite::Regex;
use sqlparser::ast::{
    Expr, Ident, LimitClause, OrderByKind, Select, SelectItem, SetExpr, Statement, TableFactor,
    VisitMut, VisitorMut,
};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::parser::Parser;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};
use tokio::sync::Semaphore;

/// Regex to match hex literals: '0x' followed by 40+ hex characters (addresses, topics, hashes)
/// This avoids matching short '0x' prefixes used in concat() expressions
static HEX_LITERAL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"'0x([0-9a-fA-F]{40,})'").unwrap());

/// Convert '0x...' hex literals to '\x...' for PostgreSQL bytea comparison.
/// Only replaces hex values of 40+ chars (addresses, topics, hashes), not short '0x' prefixes.
pub fn convert_hex_literals_postgres(sql: &str) -> String {
    convert_hex_for_events(sql, &[])
}

pub(crate) fn convert_hex_for_events(sql: &str, signatures: &[&str]) -> String {
    use sqlparser::ast::{BinaryOperator, Value};
    if !HEX_LITERAL_RE.is_match(sql) {
        return sql.into();
    }
    let Ok(mut statements) = Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, sql) else {
        return sql.into();
    };
    use sqlparser::ast::{Query, Visit, Visitor};
    // sqlparser has query hooks but no SELECT hooks. Give each set arm
    // its own query scope in the analysis tree only; SQL is never rendered.
    struct SetScopes;
    impl sqlparser::ast::VisitorMut for SetScopes {
        type Break = ();
        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            fn split(body: &mut SetExpr) {
                if let SetExpr::SetOperation { left, right, .. } = body {
                    for arm in [left, right] {
                        if matches!(arm.as_ref(), SetExpr::Select(_)) {
                            let mut scoped = Query {
                                with: None,
                                body: Box::new(SetExpr::Values(sqlparser::ast::Values {
                                    explicit_row: false,
                                    value_keyword: false,
                                    rows: vec![],
                                })),
                                order_by: None,
                                limit_clause: None,
                                fetch: None,
                                locks: vec![],
                                for_clause: None,
                                settings: None,
                                format_clause: None,
                                pipe_operators: vec![],
                            };
                            std::mem::swap(arm, &mut scoped.body);
                            **arm = SetExpr::Query(Box::new(scoped));
                        } else {
                            split(arm);
                        }
                    }
                }
            }
            split(&mut query.body);
            ControlFlow::Continue(())
        }
    }
    let _ = sqlparser::ast::VisitMut::visit(&mut statements, &mut SetScopes);
    // Resolve references against each SELECT's inputs, not a global set of
    // column names. A CTE/derived table exposes its projected names only.
    type Columns = HashMap<String, bool>;
    type Relations = HashMap<String, Arc<Columns>>;
    fn bytea(ty: &sqlparser::ast::DataType) -> bool {
        use sqlparser::ast::DataType;
        match ty {
            DataType::Bytea => true,
            DataType::Custom(name, _) => {
                let names: Vec<_> = name
                    .0
                    .iter()
                    .filter_map(|p| p.as_ident())
                    .map(validator::postgres_relation_key)
                    .collect();
                names == ["bytea"] || names == ["pg_catalog", "bytea"]
            }
            _ => false,
        }
    }
    fn inner(mut e: &Expr) -> &Expr {
        while let Expr::Nested(n) = e {
            e = n;
        }
        e
    }
    #[derive(Default)]
    struct Inputs {
        tables: Vec<(String, Arc<Columns>)>,
        // ON sees only its own join group up to the current right input.
        predicates: HashMap<*const Expr, std::ops::Range<usize>>,
        active: Option<std::ops::Range<usize>>,
    }
    impl Inputs {
        fn visible(&self) -> &[(String, Arc<Columns>)] {
            self.active
                .as_ref()
                .map_or(&self.tables, |range| &self.tables[range.clone()])
        }
        fn get(&self, name: &str) -> Option<&Columns> {
            self.visible()
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, cols)| cols.as_ref())
        }
    }
    type Scope = (Relations, Inputs);
    fn binary(e: &Expr, sources: &[Scope]) -> bool {
        match inner(e) {
            Expr::Identifier(id) => {
                let key = id.value.to_ascii_lowercase();
                // An inner binding shadows an outer one, including text columns.
                for (_, from) in sources.iter().rev() {
                    let mut matches = from.visible().iter().filter_map(|(_, cols)| cols.get(&key));
                    if let Some(is_binary) = matches.next() {
                        // USING and NATURAL can expose a single merged column.
                        return *is_binary && matches.all(|other| *other);
                    }
                }
                false
            }
            Expr::CompoundIdentifier(ids) if ids.len() == 2 => {
                let alias = ids[0].value.to_ascii_lowercase();
                sources
                    .iter()
                    .rev()
                    .find_map(|(_, from)| from.get(&alias))
                    .and_then(|c| c.get(&ids[1].value.to_ascii_lowercase()))
                    == Some(&true)
            }
            Expr::Cast { data_type, .. } => bytea(data_type),
            Expr::TypedString(typed) => bytea(&typed.data_type),
            Expr::Substring { expr, .. } => binary(expr, sources),
            Expr::Case {
                conditions,
                else_result,
                ..
            } => {
                conditions.iter().any(|arm| binary(&arm.result, sources))
                    || else_result.as_deref().is_some_and(|e| binary(e, sources))
            }
            Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("coalesce") => {
                use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
                matches!(&f.args,FunctionArguments::List(list) if list.args.iter().any(|arg| matches!(arg,FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if binary(e,sources))))
            }
            Expr::Function(f) => matches!(
                f.name.to_string().to_ascii_lowercase().as_str(),
                "decode" | "abi_bytes" | "abi_address"
            ),
            _ => false,
        }
    }
    fn project(
        q: &Query,
        inherited: &Relations,
        lateral: Option<&Inputs>,
        alias: Option<&sqlparser::ast::TableAlias>,
    ) -> Columns {
        let scope = resolve(q, inherited);
        let mut sources = Vec::new();
        if let Some(outer) = lateral {
            sources.push((
                Relations::new(),
                Inputs {
                    tables: outer.visible().to_vec(),
                    ..Default::default()
                },
            ));
        }
        sources.push(scope);
        let current = sources.last().unwrap();
        let mut cols = Columns::new();
        let mut body = q.body.as_ref();
        while let SetExpr::SetOperation { left, .. } = body {
            body = left;
        }
        if let SetExpr::Query(first) = body {
            return project(first, &current.0, lateral, alias);
        }
        if let SetExpr::Select(select) = body {
            let mut position = 0;
            let mut push = |cols: &mut Columns, name: Option<String>, ty| {
                let renamed = alias
                    .and_then(|a| a.columns.get(position))
                    .map(|c| c.name.value.to_ascii_lowercase());
                position += 1;
                if let Some(key) = renamed.or(name) {
                    cols.insert(key, ty);
                }
            };
            for item in &select.projection {
                match item {
                    SelectItem::ExprWithAlias { expr, alias } => push(
                        &mut cols,
                        Some(alias.value.to_ascii_lowercase()),
                        binary(expr, &sources),
                    ),
                    SelectItem::UnnamedExpr(e) => {
                        let id = match inner(e) {
                            Expr::Identifier(i) => Some(i),
                            Expr::CompoundIdentifier(ids) => ids.last(),
                            _ => None,
                        };
                        push(
                            &mut cols,
                            id.map(|i| i.value.to_ascii_lowercase()),
                            binary(e, &sources),
                        );
                    }
                    SelectItem::Wildcard(_) => {
                        for (_, columns) in current.1.visible() {
                            cols.extend(columns.as_ref().clone());
                        }
                    }
                    SelectItem::QualifiedWildcard(
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                        _,
                    ) => {
                        if let Some(id) = name.0.last().and_then(|part| part.as_ident())
                            && let Some(columns) = current.1.get(&id.value.to_ascii_lowercase())
                        {
                            cols.extend(columns.clone());
                        }
                    }
                    _ => {}
                }
            }
        }
        cols
    }
    fn resolve(q: &Query, inherited: &Relations) -> Scope {
        let mut names = inherited.clone();
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                let key = cte.alias.name.value.to_ascii_lowercase();
                let cols = project(&cte.query, &names, None, Some(&cte.alias));
                names.insert(key, Arc::new(cols));
            }
        }
        let from = q
            .body
            .as_select()
            .map(|s| inputs(s, &names))
            .unwrap_or_default();
        (names, from)
    }
    fn inputs(select: &Select, names: &Relations) -> Inputs {
        fn bind(group: &sqlparser::ast::TableWithJoins, names: &Relations, from: &mut Inputs) {
            use sqlparser::ast::{JoinConstraint, JoinOperator::*};
            let start = from.tables.len();
            for (table, join) in std::iter::once((&group.relation, None)).chain(
                group
                    .joins
                    .iter()
                    .map(|j| (&j.relation, Some(&j.join_operator))),
            ) {
                match table {
                    TableFactor::Table { name, alias, .. } => {
                        let Some(id) = name.0.last().and_then(|v| v.as_ident()) else {
                            continue;
                        };
                        let key = id.value.to_ascii_lowercase();
                        let cols = names
                            .get(&key)
                            .cloned()
                            .unwrap_or_else(|| Arc::new(tiered_split::binary_columns(&key)));
                        from.tables.push((
                            alias
                                .as_ref()
                                .map_or(key, |a| a.name.value.to_ascii_lowercase()),
                            cols,
                        ));
                    }
                    TableFactor::Derived {
                        subquery,
                        alias,
                        lateral,
                        ..
                    } => {
                        let cols =
                            project(subquery, names, lateral.then_some(&*from), alias.as_ref());
                        from.tables.push((
                            alias
                                .as_ref()
                                .map_or_else(String::new, |a| a.name.value.to_ascii_lowercase()),
                            Arc::new(cols),
                        ));
                    }
                    TableFactor::NestedJoin {
                        table_with_joins,
                        alias,
                    } => {
                        if let Some(alias) = alias {
                            let mut nested = Inputs::default();
                            bind(table_with_joins, names, &mut nested);
                            let mut cols = Columns::new();
                            for (_, input) in nested.visible() {
                                for (key, value) in input.iter() {
                                    cols.entry(key.clone())
                                        .and_modify(|v| *v &= *value)
                                        .or_insert(*value);
                                }
                            }
                            from.tables
                                .push((alias.name.value.to_ascii_lowercase(), Arc::new(cols)));
                        } else {
                            bind(table_with_joins, names, from);
                        }
                    }
                    _ => {}
                }
                if let Some(
                    Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c)
                    | FullOuter(c) | CrossJoin(c) | Semi(c) | LeftSemi(c) | RightSemi(c) | Anti(c)
                    | LeftAnti(c) | RightAnti(c),
                ) = join
                    && let JoinConstraint::On(expr) = c
                {
                    from.predicates
                        .insert(std::ptr::from_ref(expr), start..from.tables.len());
                }
            }
        }
        let mut from = Inputs::default();
        for group in &select.from {
            bind(group, names, &mut from);
        }
        from
    }
    fn mark_hex(e: &Expr, starts: &mut Vec<sqlparser::tokenizer::Location>) {
        if let Expr::Value(value) = inner(e)
            && let Value::SingleQuotedString(s) = &value.value
            && let Some(hex) = s.strip_prefix("0x")
            && hex.len() >= 40
            && hex.bytes().all(|b| b.is_ascii_hexdigit())
        {
            starts.push(value.span.start);
        }
    }
    // PostgreSQL resolves set-operation types by output position. Do not
    // guess positions after a wildcard, or change text in adjacent columns.
    fn set_literals(
        q: &Query,
        names: &Relations,
        starts: &mut Vec<sqlparser::tokenizer::Location>,
    ) {
        if !matches!(&*q.body, SetExpr::SetOperation { .. }) {
            return;
        }
        let mut arms = Vec::new();
        collect_set_selects(&q.body, &mut arms);
        let mut outputs: Vec<(bool, Vec<&Expr>)> = Vec::new();
        for arm in arms {
            let scope = [(Relations::new(), inputs(arm, names))];
            for (index, item) in arm.projection.iter().enumerate() {
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => return,
                };
                if index == outputs.len() {
                    outputs.push((false, vec![]));
                }
                let (is_binary, values) = &mut outputs[index];
                *is_binary |= binary(expr, &scope);
                if matches!(inner(expr), Expr::Value(_)) {
                    values.push(expr);
                }
            }
        }
        for (is_binary, values) in outputs {
            if is_binary {
                for value in values {
                    mark_hex(value, starts);
                }
            }
        }
    }
    struct Compare {
        scopes: Vec<Scope>,
        starts: Vec<sqlparser::tokenizer::Location>,
    }
    impl Visitor for Compare {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            let scope = resolve(q, &self.scopes.last().unwrap().0);
            set_literals(q, &scope.0, &mut self.starts);
            self.scopes.push(scope);
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.scopes.pop();
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let scope = &mut self.scopes.last_mut().unwrap().1;
            if scope.active.is_some() && scope.predicates.contains_key(&std::ptr::from_ref(expr)) {
                scope.active = None;
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let scope = &mut self.scopes.last_mut().unwrap().1;
            if let Some(range) = scope.predicates.get(&std::ptr::from_ref(expr)) {
                scope.active = Some(range.clone());
            }
            let from = &self.scopes;
            let mut mark = |e: &Expr| mark_hex(e, &mut self.starts);
            match expr {
                Expr::BinaryOp {
                    left,
                    op:
                        BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq,
                    right,
                }
                | Expr::IsDistinctFrom(left, right)
                | Expr::IsNotDistinctFrom(left, right) => {
                    if let (Expr::Tuple(a), Expr::Tuple(b)) = (inner(left), inner(right)) {
                        for (l, r) in a.iter().zip(b) {
                            if binary(l, from) {
                                mark(r);
                            }
                            if binary(r, from) {
                                mark(l);
                            }
                        }
                    }
                    if binary(left, from) {
                        mark(right);
                    }
                    if binary(right, from) {
                        mark(left);
                    }
                }
                Expr::Position { expr, r#in, .. } => {
                    if binary(r#in, from) {
                        mark(expr);
                    }
                    if binary(expr, from) {
                        mark(r#in);
                    }
                }
                Expr::Function(f)
                    if f.name.to_string().eq_ignore_ascii_case("coalesce")
                        && binary(expr, from) =>
                {
                    use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
                    if let FunctionArguments::List(list) = &f.args {
                        for arg in &list.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = arg {
                                mark(value);
                            }
                        }
                    }
                }
                Expr::Case {
                    operand,
                    conditions,
                    else_result,
                    ..
                } => {
                    if let Some(operand) = operand {
                        if binary(operand, from) {
                            for arm in conditions {
                                mark(&arm.condition);
                            }
                        } else if conditions.iter().any(|arm| binary(&arm.condition, from)) {
                            mark(operand);
                        }
                    }
                    if binary(expr, from) {
                        for arm in conditions {
                            mark(&arm.result);
                        }
                        if let Some(otherwise) = else_result {
                            mark(otherwise);
                        }
                    }
                }
                Expr::InList { expr, list, .. }
                    if binary(expr, from) || list.iter().any(|e| binary(e, from)) =>
                {
                    mark(expr);
                    list.iter().for_each(&mut mark);
                }
                Expr::Between {
                    expr, low, high, ..
                } if binary(expr, from) => {
                    mark(low);
                    mark(high);
                }
                Expr::Cast {
                    expr, data_type, ..
                } if bytea(data_type) => mark(expr),
                Expr::TypedString(typed) if bytea(&typed.data_type) => {
                    mark(&Expr::Value(typed.value.clone()));
                }
                Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                    use sqlparser::ast::{ArrayElemTypeDef, DataType};
                    let mut array = inner(right);
                    let mut is_binary = binary(left, from);
                    if let Expr::Cast {
                        expr, data_type, ..
                    } = array
                    {
                        if let DataType::Array(ArrayElemTypeDef::SquareBracket(ty, _)) = data_type {
                            is_binary = bytea(ty);
                        }
                        array = inner(expr);
                    }
                    if let Expr::Array(items) = array {
                        is_binary |= items.elem.iter().any(|e| binary(e, from));
                        if is_binary {
                            items.elem.iter().for_each(&mut mark);
                        }
                    }
                    if is_binary {
                        mark(left);
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut events = Relations::new();
    for sig in signatures
        .iter()
        .filter_map(|s| EventSignature::parse(s).ok())
    {
        let mut cols = tiered_split::binary_columns("logs");
        for (i, param) in sig.params.into_iter().enumerate() {
            let binary = match param.ty {
                AbiType::Uint(_) | AbiType::Int(_) | AbiType::Bool => false,
                AbiType::String => param.indexed,
                AbiType::Address
                | AbiType::Bytes(_)
                | AbiType::Tuple(_)
                | AbiType::FixedArray(..)
                | AbiType::DynamicArray(_) => true,
            };
            cols.insert(
                param
                    .name
                    .unwrap_or_else(|| format!("arg{i}"))
                    .to_ascii_lowercase(),
                binary,
            );
        }
        events.insert(sig.name.to_ascii_lowercase(), Arc::new(cols));
    }
    let mut visitor = Compare {
        scopes: vec![(events, Inputs::default())],
        starts: Vec::new(),
    };
    let _ = statements.visit(&mut visitor);
    let starts = visitor.starts;
    let mut bytes = sql.as_bytes().to_vec();
    for start in byte_indices_for_locations(sql, &starts)
        .into_iter()
        .flatten()
    {
        if bytes.get(start..start + 3) == Some(b"'0x") {
            bytes[start + 1] = b'\\';
        }
    }
    String::from_utf8(bytes).expect("only ASCII bytes changed")
}

/// Whether `sql` contains a 40+ digit '0x…' literal with uppercase hex.
/// PostgreSQL decodes these case-insensitively as bytea; ClickHouse compares
/// its lowercase hex strings case-sensitively.
pub(crate) fn has_mixed_case_hex_literal(sql: &str) -> bool {
    HEX_LITERAL_RE
        .captures_iter(sql)
        .any(|c| c[1].bytes().any(|b| b.is_ascii_uppercase()))
}

/// Regex to match RFC 3339 timestamp string literals with an explicit UTC
/// offset ('Z' or ±HH:MM). ClickHouse cannot parse these into DateTime64.
static TS_LITERAL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"'(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?)(Z|z|[+-]\d{2}:\d{2})'")
        .unwrap()
});

/// DateTime64 columns of the ClickHouse schema.
const CLICKHOUSE_TIMESTAMP_COLUMNS: &[&str] = &["block_timestamp", "timestamp"];

/// String functions whose literal arguments are text, never timestamps.
const CLICKHOUSE_TEXT_FUNCTIONS: &[&str] = &[
    "length",
    "lengthutf8",
    "char_length",
    "character_length",
    "octet_length",
    "concat",
    "concat_ws",
    "concatwithseparator",
    "lower",
    "upper",
    "lowerutf8",
    "upperutf8",
    "substring",
    "substr",
    "substringutf8",
    "position",
    "positionutf8",
    "locate",
    "replace",
    "replaceall",
    "replaceone",
    "replaceregexpall",
    "replaceregexpone",
    "reverse",
    "reverseutf8",
    "trim",
    "ltrim",
    "rtrim",
    "trimboth",
    "trimleft",
    "trimright",
    "left",
    "right",
    "leftutf8",
    "rightutf8",
    "startswith",
    "endswith",
    "like",
    "ilike",
    "notlike",
    "notilike",
    "match",
    "extract",
    "hex",
    "base64encode",
    "md5",
    "sha256",
    "repeat",
    "format",
    "splitbychar",
    "splitbystring",
];

/// Rewrite RFC 3339 timestamp literals (offset-suffixed, e.g.
/// '2026-07-09T03:30:42+00:00') to ClickHouse-parseable UTC form
/// ('2026-07-09 03:30:42'). PostgreSQL accepts both; ClickHouse rejects
/// offsets when comparing against DateTime64 columns (stored as UTC).
///
/// Every such literal is rewritten except where the query uses it as text:
/// a bare SELECT item, an argument of a string function, a LIKE operand, or
/// a value compared with a `string` parameter of one of `signatures`.
/// SQL that does not parse has every such literal rewritten.
/// How many subqueries and CTEs deep timestamp conversion follows a
/// subquery's result before it rewrites every literal instead.
const MAX_PROJECTION_DEPTH: usize = 128;

fn convert_every_timestamp_literal(sql: &str) -> String {
    TS_LITERAL_RE
        .replace_all(sql, |c: &regex_lite::Captures<'_>| {
            timestamp_literal_to_utc(&c[0]).unwrap_or_else(|| c[0].to_string())
        })
        .into_owned()
}

pub fn convert_timestamp_literals_clickhouse(sql: &str, signatures: &[&str]) -> String {
    use sqlparser::ast::{
        BinaryOperator, FunctionArg, FunctionArgExpr, FunctionArguments, JoinOperator, Query,
        SelectItemQualifiedWildcardKind, Value, Visit, Visitor,
    };
    use sqlparser::tokenizer::Span;

    if !TS_LITERAL_RE.is_match(sql) {
        return sql.to_string();
    }
    // Too long to be accepted: skip the parse and leave it unchanged, so the
    // length check that follows still rejects it.
    if sql.len() > validator::MAX_QUERY_LENGTH {
        return sql.to_string();
    }
    let Ok(statements) = Parser::parse_sql(&ClickHouseDialect {}, sql) else {
        return convert_every_timestamp_literal(sql);
    };

    let text_columns: HashSet<String> = signatures
        .iter()
        .filter_map(|sig| EventSignature::parse(sig).ok())
        .flat_map(|sig| sig.params)
        .filter(|param| param.ty == AbiType::String)
        .filter_map(|param| param.name.map(|name| name.to_ascii_lowercase()))
        // A table's DateTime64 columns keep the rewrite even when a string
        // parameter shares their name.
        .filter(|name| !CLICKHOUSE_TIMESTAMP_COLUMNS.contains(&name.as_str()))
        .collect();

    fn literal_span(expr: &Expr) -> Option<Span> {
        match expr {
            Expr::Value(value) if matches!(value.value, Value::SingleQuotedString(_)) => {
                Some(value.span)
            }
            Expr::Nested(inner) => literal_span(inner),
            _ => None,
        }
    }

    struct Collector<'a> {
        text_columns: &'a HashSet<String>,
        literals: Vec<Span>,
        text: Vec<Span>,
        query_depth: usize,
        aliased: Vec<(Span, String)>,
        identifiers: HashSet<String>,
        converted: Vec<Span>,
        converted_names: HashSet<String>,
        alias_literals: Vec<(String, Span)>,
        alias_refs: Vec<(String, String)>,
        projected: HashSet<*const SetExpr>,
        /// CTEs in scope, innermost last.
        /// Each with the scope depth it is defined at.
        ctes: Vec<HashMap<String, (Arc<Query>, usize)>>,
        /// Every CTE copy stays allocated, so no address in projected is
        /// reused.
        retained: Vec<Arc<Query>>,
        /// How deeply projections are being followed, and whether that
        /// passed MAX_PROJECTION_DEPTH.
        depth: usize,
        too_deep: bool,
    }

    impl Collector<'_> {
        fn is_text_column(&self, expr: &Expr) -> bool {
            let name = match expr {
                Expr::Identifier(ident) => ident,
                Expr::CompoundIdentifier(idents) => match idents.last() {
                    Some(ident) => ident,
                    None => return false,
                },
                Expr::Nested(inner) => return self.is_text_column(inner),
                _ => return false,
            };
            self.text_columns.contains(&name.value.to_ascii_lowercase())
        }

        /// A call of a string function, whose result compares as text.
        fn is_text_function(expr: &Expr) -> bool {
            match expr {
                Expr::Function(function) => function
                    .name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|ident| {
                        CLICKHOUSE_TEXT_FUNCTIONS
                            .contains(&ident.value.to_ascii_lowercase().as_str())
                    }),
                Expr::Nested(inner) => Self::is_text_function(inner),
                _ => false,
            }
        }

        /// Operands of a comparison: a value compared with text stays text,
        /// and one compared with anything else is read as a timestamp.
        fn compare(&mut self, left: &Expr, right: &Expr) {
            if self.is_text_column(left) {
                self.keep(right);
            } else if !Self::is_text_function(left) {
                self.convert_compared(right);
            }
            if self.is_text_column(right) {
                self.keep(left);
            } else if !Self::is_text_function(right) {
                self.convert_compared(left);
            }
        }

        fn keep(&mut self, expr: &Expr) {
            if let Some(span) = literal_span(expr) {
                self.text.push(span);
            }
        }

        /// A value compared with a timestamp. A subquery's result is the
        /// value, so only its SELECT list is read as a timestamp.
        fn convert_compared(&mut self, expr: &Expr) {
            match expr {
                Expr::Subquery(query) => self.convert_query(query),
                Expr::Nested(inner) => self.convert_compared(inner),
                _ => self.convert_to_timestamp(expr),
            }
        }

        /// A query's result, with the CTEs it defines in scope.
        fn convert_query(&mut self, query: &Query) {
            if self.projected.contains(&std::ptr::from_ref(&*query.body)) {
                return;
            }
            self.push_ctes(query);
            self.convert_projection(&query.body);
            self.ctes.pop();
        }

        /// Opens the scope of a query's CTEs, which ClickHouse names
        /// case-sensitively.
        fn push_ctes(&mut self, query: &Query) {
            let mut scope = HashMap::new();
            let level = self.ctes.len();
            if let Some(with) = &query.with {
                for cte in &with.cte_tables {
                    let body = Arc::new((*cte.query).clone());
                    self.retained.push(Arc::clone(&body));
                    scope.insert(cte.alias.name.value.clone(), (body, level));
                }
            }
            self.ctes.push(scope);
        }

        /// The subquery or CTE a wildcard reads through one FROM relation,
        /// if the wildcard selects it.
        fn wildcard_source<'q>(
            &self,
            factor: &'q TableFactor,
            wildcard: bool,
            qualifiers: &HashSet<String>,
        ) -> (Option<&'q Query>, Option<(Arc<Query>, usize)>) {
            let selected = |qualifier: Option<&String>| {
                wildcard || qualifier.is_some_and(|q| qualifiers.contains(q))
            };
            match factor {
                TableFactor::Derived {
                    subquery, alias, ..
                } if selected(alias.as_ref().map(|alias| &alias.name.value)) => {
                    (Some(&**subquery), None)
                }
                TableFactor::Table { name, alias, .. } => {
                    let Some(table) = name.0.last().and_then(|part| part.as_ident()) else {
                        return (None, None);
                    };
                    let qualifier = alias
                        .as_ref()
                        .map_or(&table.value, |alias| &alias.name.value);
                    if selected(Some(qualifier)) {
                        (None, self.cte(&table.value))
                    } else {
                        (None, None)
                    }
                }
                _ => (None, None),
            }
        }

        fn cte(&self, name: &str) -> Option<(Arc<Query>, usize)> {
            self.ctes
                .iter()
                .rev()
                .find_map(|scope| scope.get(name))
                .cloned()
        }

        fn convert_projection(&mut self, body: &SetExpr) {
            if self.too_deep {
                return;
            }
            if self.depth >= MAX_PROJECTION_DEPTH {
                self.too_deep = true;
                return;
            }
            self.depth += 1;
            self.convert_projection_at_depth(body);
            self.depth -= 1;
        }

        fn convert_projection_at_depth(&mut self, body: &SetExpr) {
            // Converting a SELECT list is idempotent, so each is walked once.
            if !self.projected.insert(std::ptr::from_ref(body)) {
                return;
            }
            match body {
                SetExpr::Select(select) => {
                    // None: a bare wildcard, which returns every source's columns.
                    let mut wildcard = false;
                    let mut qualifiers: HashSet<String> = HashSet::new();
                    for item in &select.projection {
                        match item {
                            SelectItem::UnnamedExpr(expr)
                            | SelectItem::ExprWithAlias { expr, .. } => {
                                self.convert_to_timestamp(expr);
                            }
                            SelectItem::Wildcard(_) => wildcard = true,
                            SelectItem::QualifiedWildcard(
                                SelectItemQualifiedWildcardKind::ObjectName(name),
                                _,
                            ) => {
                                if let Some(ident) = name.0.last().and_then(|part| part.as_ident())
                                {
                                    qualifiers.insert(ident.value.clone());
                                }
                            }
                            SelectItem::QualifiedWildcard(..) => {}
                        }
                    }
                    // A wildcard returns the columns of the subqueries and
                    // CTEs it reads from.
                    if wildcard || !qualifiers.is_empty() {
                        let mut derived: Vec<&Query> = Vec::new();
                        let mut ctes: Vec<(Arc<Query>, usize)> = Vec::new();
                        for table in &select.from {
                            // The sources whose columns this FROM item returns.
                            let mut sources =
                                vec![self.wildcard_source(&table.relation, wildcard, &qualifiers)];
                            for join in &table.joins {
                                let source =
                                    self.wildcard_source(&join.relation, wildcard, &qualifiers);
                                match join.join_operator {
                                    // A semi or anti join filters by the
                                    // other side and returns none of its
                                    // columns.
                                    JoinOperator::Semi(_)
                                    | JoinOperator::LeftSemi(_)
                                    | JoinOperator::Anti(_)
                                    | JoinOperator::LeftAnti(_) => {}
                                    JoinOperator::RightSemi(_) | JoinOperator::RightAnti(_) => {
                                        sources = vec![source];
                                    }
                                    _ => sources.push(source),
                                }
                            }
                            for (subquery, cte) in sources {
                                derived.extend(subquery);
                                ctes.extend(cte);
                            }
                        }
                        for query in derived {
                            self.convert_query(query);
                        }
                        // A CTE reads the names in scope where it is defined.
                        for (query, level) in ctes {
                            let inner = self.ctes.split_off((level + 1).min(self.ctes.len()));
                            self.convert_query(&query);
                            self.ctes.extend(inner);
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    self.convert_projection(left);
                    self.convert_projection(right);
                }
                SetExpr::Query(query) => self.convert_query(query),
                _ => {}
            }
        }

        /// Every literal under an explicit timestamp conversion, or compared
        /// with something other than text, is rewritten, even one that
        /// reaches it through a string function or an alias.
        fn convert_to_timestamp(&mut self, expr: &Expr) {
            let _ = sqlparser::ast::visit_expressions(expr, |inner| {
                if let Some(span) = literal_span(inner) {
                    self.converted.push(span);
                }
                match inner {
                    // A scalar subquery's result is its SELECT list.
                    Expr::Subquery(query) => self.convert_query(query),
                    Expr::Identifier(ident) => {
                        self.converted_names
                            .insert(ident.value.to_ascii_lowercase());
                    }
                    // A qualified reference names a subquery's output alias.
                    Expr::CompoundIdentifier(idents) => {
                        if let Some(ident) = idents.last() {
                            self.converted_names
                                .insert(ident.value.to_ascii_lowercase());
                        }
                    }
                    _ => {}
                }
                ControlFlow::<()>::Continue(())
            });
        }

        /// Literals under each aliased SELECT item, by alias.
        fn collect_aliases(&mut self, body: &SetExpr) {
            match body {
                SetExpr::Select(select) => {
                    for item in &select.projection {
                        if let SelectItem::ExprWithAlias { expr, alias } = item {
                            let alias = alias.value.to_ascii_lowercase();
                            let _ = sqlparser::ast::visit_expressions(expr, |inner| {
                                if let Some(span) = literal_span(inner) {
                                    self.alias_literals.push((alias.clone(), span));
                                }
                                let name = match inner {
                                    Expr::Identifier(ident) => Some(ident),
                                    Expr::CompoundIdentifier(idents) => idents.last(),
                                    _ => None,
                                };
                                if let Some(ident) = name {
                                    self.alias_refs
                                        .push((alias.clone(), ident.value.to_ascii_lowercase()));
                                }
                                ControlFlow::<()>::Continue(())
                            });
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    self.collect_aliases(left);
                    self.collect_aliases(right);
                }
                SetExpr::Query(query) => self.collect_aliases(&query.body),
                _ => {}
            }
        }

        fn keep_projection(&mut self, body: &SetExpr) {
            match body {
                SetExpr::Select(select) => {
                    for item in &select.projection {
                        match item {
                            SelectItem::UnnamedExpr(expr) => self.keep(expr),
                            SelectItem::ExprWithAlias { expr, alias } => {
                                // ClickHouse aliases are visible to the whole
                                // query, so the literal is text only if its
                                // alias is never referenced.
                                if let Some(span) = literal_span(expr) {
                                    self.aliased.push((span, alias.value.to_ascii_lowercase()));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    self.keep_projection(left);
                    self.keep_projection(right);
                }
                // A parenthesized arm of the outermost set operation.
                SetExpr::Query(query) => self.keep_projection(&query.body),
                _ => {}
            }
        }
    }

    impl Visitor for Collector<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            // Only the outermost SELECT list is returned as text; a literal
            // projected by a subquery or CTE can feed a timestamp comparison.
            self.query_depth += 1;
            self.push_ctes(query);
            self.collect_aliases(&query.body);
            if self.query_depth == 1 {
                self.keep_projection(&query.body);
            }
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.query_depth -= 1;
            self.ctes.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Identifier(ident) => {
                    self.identifiers.insert(ident.value.to_ascii_lowercase());
                }
                Expr::CompoundIdentifier(idents) => {
                    self.identifiers
                        .extend(idents.iter().map(|ident| ident.value.to_ascii_lowercase()));
                }
                Expr::Value(value) if matches!(value.value, Value::SingleQuotedString(_)) => {
                    self.literals.push(value.span);
                }
                Expr::TypedString(typed) => {
                    if matches!(typed.value.value, Value::SingleQuotedString(_)) {
                        self.literals.push(typed.value.span);
                    }
                }
                Expr::Function(function) => {
                    let name = function
                        .name
                        .0
                        .last()
                        .and_then(|part| part.as_ident())
                        .map(|ident| ident.value.to_ascii_lowercase())
                        .unwrap_or_default();
                    if ["todate", "totime", "parsedatetime"]
                        .iter()
                        .any(|prefix| name.starts_with(prefix))
                    {
                        self.convert_to_timestamp(expr);
                    }
                    // The function form of a cast names its target type in a
                    // string argument.
                    if [
                        "cast",
                        "accuratecast",
                        "accuratecastornull",
                        "accuratecastordefault",
                    ]
                    .contains(&name.as_str())
                        && let FunctionArguments::List(list) = &function.args
                        && let [
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(value)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(target))),
                            ..,
                        ] = list.args.as_slice()
                        && let Value::SingleQuotedString(target) = &target.value
                    {
                        let target = target.to_ascii_lowercase();
                        if target.contains("date") || target.contains("time") {
                            self.convert_to_timestamp(value);
                        }
                    }
                    if [
                        "equals",
                        "notequals",
                        "less",
                        "greater",
                        "lessorequals",
                        "greaterorequals",
                    ]
                    .contains(&name.as_str())
                        && let FunctionArguments::List(list) = &function.args
                        && let [
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(left)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(right)),
                        ] = list.args.as_slice()
                    {
                        self.compare(left, right);
                    }
                    let is_text_function = CLICKHOUSE_TEXT_FUNCTIONS.contains(&name.as_str());
                    if is_text_function && let FunctionArguments::List(list) = &function.args {
                        for arg in &list.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) = arg {
                                self.keep(arg);
                            }
                        }
                    }
                }
                Expr::Cast { data_type, .. } => {
                    let ty = data_type.to_string().to_ascii_lowercase();
                    if ty.contains("date") || ty.contains("time") {
                        self.convert_to_timestamp(expr);
                    }
                }
                Expr::Like { expr, pattern, .. }
                | Expr::ILike { expr, pattern, .. }
                | Expr::SimilarTo { expr, pattern, .. } => {
                    self.keep(expr);
                    self.keep(pattern);
                }
                Expr::BinaryOp {
                    left,
                    op:
                        BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq,
                    right,
                } => {
                    self.compare(left, right);
                }
                Expr::Between {
                    expr, low, high, ..
                } => {
                    if self.is_text_column(expr) {
                        self.keep(low);
                        self.keep(high);
                    } else if !Self::is_text_function(expr) {
                        self.convert_compared(low);
                        self.convert_compared(high);
                    }
                    // A value tested against timestamp bounds is a timestamp.
                    if [low, high]
                        .iter()
                        .any(|bound| !self.is_text_column(bound) && !Self::is_text_function(bound))
                    {
                        self.convert_compared(expr);
                    }
                }
                Expr::InSubquery { expr, subquery, .. }
                    if !self.is_text_column(expr) && !Self::is_text_function(expr) =>
                {
                    self.convert_query(subquery);
                }
                Expr::InList { expr, list, .. } => {
                    let text_column = self.is_text_column(expr);
                    let text_function = Self::is_text_function(expr);
                    for item in list {
                        if text_column {
                            self.keep(item);
                        } else if !text_function {
                            self.convert_compared(item);
                        }
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }

    let mut collector = Collector {
        text_columns: &text_columns,
        literals: Vec::new(),
        text: Vec::new(),
        query_depth: 0,
        aliased: Vec::new(),
        identifiers: HashSet::new(),
        converted: Vec::new(),
        converted_names: HashSet::new(),
        alias_literals: Vec::new(),
        alias_refs: Vec::new(),
        projected: HashSet::new(),
        ctes: Vec::new(),
        retained: Vec::new(),
        depth: 0,
        too_deep: false,
    };
    let _ = statements.visit(&mut collector);
    // Too many nested subqueries and CTEs to follow: rewrite every literal,
    // as for SQL that does not parse.
    if collector.too_deep {
        return convert_every_timestamp_literal(sql);
    }
    let mut text: HashSet<Span> = collector.text.into_iter().collect();
    text.extend(
        collector
            .aliased
            .into_iter()
            .filter(|(_, alias)| !collector.identifiers.contains(alias))
            .map(|(span, _)| span),
    );
    // An alias compared with a timestamp converts what it is defined from,
    // including the aliases it is defined from in turn.
    let mut refs: HashMap<&str, Vec<&str>> = HashMap::new();
    for (alias, name) in &collector.alias_refs {
        refs.entry(alias.as_str()).or_default().push(name.as_str());
    }
    let mut pending: Vec<String> = collector.converted_names.iter().cloned().collect();
    while let Some(alias) = pending.pop() {
        for name in refs.get(alias.as_str()).into_iter().flatten() {
            if collector.converted_names.insert((*name).to_string()) {
                pending.push((*name).to_string());
            }
        }
    }
    collector.converted.extend(
        collector
            .alias_literals
            .iter()
            .filter(|(alias, _)| collector.converted_names.contains(alias))
            .map(|(_, span)| *span),
    );
    for span in &collector.converted {
        text.remove(span);
    }
    let spans: Vec<Span> = collector
        .literals
        .into_iter()
        .filter(|span| !text.contains(span))
        .collect();

    let mut locations = Vec::with_capacity(spans.len() * 2);
    for span in &spans {
        locations.push(span.start);
        locations.push(span.end);
    }
    let offsets = byte_indices_for_locations(sql, &locations);
    let mut ranges: Vec<(usize, usize)> = offsets
        .chunks_exact(2)
        .filter_map(|pair| Some((pair[0]?, pair[1]?)))
        .collect();
    ranges.sort_unstable();
    ranges.dedup();

    let mut out = String::with_capacity(sql.len());
    let mut last = 0;
    for (start, end) in ranges {
        if start < last || end > sql.len() || start > end {
            continue;
        }
        let Some(utc) = timestamp_literal_to_utc(&sql[start..end]) else {
            continue;
        };
        out.push_str(&sql[last..start]);
        out.push_str(&utc);
        last = end;
    }
    out.push_str(&sql[last..]);
    out
}

/// Byte offsets of parser locations (1-based line and character column), in
/// one pass over `sql`. Locations outside the text map to None.
fn byte_indices_for_locations(
    sql: &str,
    locations: &[sqlparser::tokenizer::Location],
) -> Vec<Option<usize>> {
    let mut order: Vec<usize> = (0..locations.len()).collect();
    order.sort_unstable_by_key(|&i| (locations[i].line, locations[i].column));
    let mut out = vec![None; locations.len()];
    let mut chars = sql.char_indices().peekable();
    let (mut line, mut column) = (1u64, 1u64);
    for i in order {
        let target = locations[i];
        if target.line == 0 || target.column == 0 {
            continue;
        }
        loop {
            if (line, column) == (target.line, target.column) {
                out[i] = Some(chars.peek().map_or(sql.len(), |&(idx, _)| idx));
                break;
            }
            if (line, column) > (target.line, target.column) {
                break;
            }
            let Some((_, ch)) = chars.next() else {
                break;
            };
            if ch == '\n' {
                line += 1;
                column = 1;
            } else {
                column += 1;
            }
        }
    }
    out
}

/// The UTC form of one quoted RFC 3339 literal with an offset, or None if
/// the token is anything else.
fn timestamp_literal_to_utc(token: &str) -> Option<String> {
    use chrono::{DateTime, SecondsFormat, Utc};
    let c = TS_LITERAL_RE.captures(token)?;
    if c.get(0)?.as_str() != token {
        return None;
    }
    let rfc3339 = format!("{}T{}{}", &c[1], &c[2], &c[3]);
    let utc = DateTime::parse_from_rfc3339(&rfc3339)
        .ok()?
        .with_timezone(&Utc)
        .to_rfc3339_opts(SecondsFormat::AutoSi, true);
    // '2026-07-09T03:30:42Z' → '2026-07-09 03:30:42'
    Some(format!("'{}'", utc.trim_end_matches('Z').replace('T', " ")))
}

#[derive(Default)]
struct SetOutputReferences {
    by_source: HashMap<(String, String), Option<Ident>>,
    arm_qualifiers: HashSet<String>,
    output_names: HashSet<String>,
}

impl SetOutputReferences {
    fn from_set(body: &SetExpr) -> Self {
        let mut arms = Vec::new();
        collect_set_selects(body, &mut arms);
        let Some(first) = arms.first() else {
            return Self::default();
        };
        let mut references = Self::default();
        references.output_names.extend(
            first
                .projection
                .iter()
                .filter_map(set_output_name)
                .map(|output| set_reference_key(&output)),
        );
        for select in &arms {
            references
                .arm_qualifiers
                .extend(table_qualifiers(select).iter().map(set_reference_key));
        }
        if arms
            .iter()
            .any(|select| select.projection.iter().any(set_item_expands_columns))
        {
            return references;
        }

        let output_names: Vec<_> = first.projection.iter().map(set_output_name).collect();

        for select in arms {
            let relation_qualifiers = table_qualifiers(select);
            for (index, item) in select.projection.iter().enumerate() {
                let Some(output) = output_names.get(index).and_then(Clone::clone) else {
                    continue;
                };
                let Some((qualifier, column)) = projected_source(item) else {
                    continue;
                };
                if let Some(qualifier) = qualifier {
                    references.insert(&qualifier, &column, output);
                } else {
                    for qualifier in &relation_qualifiers {
                        references.insert(qualifier, &column, output.clone());
                    }
                }
            }
        }

        references
    }

    fn insert(&mut self, qualifier: &Ident, column: &Ident, output: Ident) {
        self.by_source
            .entry((set_reference_key(qualifier), set_reference_key(column)))
            .and_modify(|current| {
                if current.as_ref() != Some(&output) {
                    *current = None;
                }
            })
            .or_insert(Some(output));
    }

    fn resolve(&self, parts: &[Ident]) -> Option<Ident> {
        let [.., qualifier, column] = parts else {
            return None;
        };
        let qualifier_key = set_reference_key(qualifier);
        if let Some(output) = self
            .by_source
            .get(&(qualifier_key.clone(), set_reference_key(column)))
        {
            return output.clone();
        }
        (self.arm_qualifiers.contains(&qualifier_key)
            && !self.output_names.contains(&qualifier_key))
        .then(|| column.clone())
    }
}

fn set_reference_key(identifier: &Ident) -> String {
    if identifier.quote_style.is_some() {
        identifier.value.clone()
    } else {
        identifier.value.to_ascii_lowercase()
    }
}

fn collect_set_selects<'a>(body: &'a SetExpr, selects: &mut Vec<&'a Select>) {
    match body {
        SetExpr::Select(select) => selects.push(select),
        SetExpr::Query(query) => collect_set_selects(&query.body, selects),
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_selects(left, selects);
            collect_set_selects(right, selects);
        }
        _ => {}
    }
}

fn set_item_expands_columns(item: &SelectItem) -> bool {
    matches!(
        item,
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
    )
}

fn set_output_name(item: &SelectItem) -> Option<Ident> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.clone()),
        SelectItem::UnnamedExpr(Expr::Identifier(column)) => Some(column.clone()),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => parts.last().cloned(),
        _ => None,
    }
}

fn projected_source(item: &SelectItem) -> Option<(Option<Ident>, Ident)> {
    let expr = match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
        _ => return None,
    };
    match expr {
        Expr::Identifier(column) => Some((None, column.clone())),
        Expr::CompoundIdentifier(parts) => {
            let [.., qualifier, column] = parts.as_slice() else {
                return None;
            };
            Some((Some(qualifier.clone()), column.clone()))
        }
        _ => None,
    }
}

fn table_qualifiers(select: &Select) -> Vec<Ident> {
    let mut qualifiers = Vec::new();
    for table in &select.from {
        collect_table_qualifier(&table.relation, &mut qualifiers);
        for join in &table.joins {
            collect_table_qualifier(&join.relation, &mut qualifiers);
        }
    }
    qualifiers
}

fn collect_table_qualifier(table: &TableFactor, qualifiers: &mut Vec<Ident>) {
    if let TableFactor::Table { name, alias, .. } = table {
        let qualifier = alias
            .as_ref()
            .map(|alias| alias.name.clone())
            .or_else(|| name.0.last().and_then(|part| part.as_ident()).cloned());
        if let Some(qualifier) = qualifier {
            qualifiers.push(qualifier);
        }
    }
}

struct SetOutputReferenceNormalizer<'a> {
    query_depth: usize,
    references: &'a SetOutputReferences,
}

impl VisitorMut for SetOutputReferenceNormalizer<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.query_depth == 0
            && let Expr::CompoundIdentifier(parts) = expr
            && let Some(column) = self.references.resolve(parts)
        {
            *expr = Expr::Identifier(column);
        }
        ControlFlow::Continue(())
    }
}

fn normalize_set_output_references(expr: &mut Expr, references: &SetOutputReferences) {
    let _ = expr.visit(&mut SetOutputReferenceNormalizer {
        query_depth: 0,
        references,
    });
}

/// Hoist a set operation's trailing `ORDER BY`/`LIMIT`/`OFFSET` into a
/// derived-table wrapper: `SELECT * FROM (<set operation>) AS tidx_set_query
/// ORDER BY ... LIMIT ...`. The trailing form is valid PostgreSQL, but
/// ClickHouse grammar only accepts another set operator after a parenthesized
/// arm. Non-matching queries are returned unchanged. Fails when the rewrite
/// cannot be rendered back to the same query.
pub fn hoist_set_operation_order_by_clickhouse(sql: &str) -> anyhow::Result<String> {
    // A fully parenthesized set expression parses as nested `SetExpr::Query`
    // layers; unwrap them to find the set operation. Inner clauses (its own
    // ORDER BY/LIMIT) stay inside the derived table.
    fn is_set_operation(body: &SetExpr) -> bool {
        match body {
            SetExpr::SetOperation { .. } => true,
            SetExpr::Query(inner) => is_set_operation(&inner.body),
            _ => false,
        }
    }

    let Ok(mut statements) = Parser::parse_sql(&ClickHouseDialect {}, sql) else {
        return Ok(sql.to_string());
    };
    let [Statement::Query(query)] = statements.as_mut_slice() else {
        return Ok(sql.to_string());
    };
    if !is_set_operation(query.body.as_ref())
        || (query.order_by.is_none() && query.limit_clause.is_none() && query.fetch.is_none())
    {
        return Ok(sql.to_string());
    }
    let output_references = SetOutputReferences::from_set(query.body.as_ref());

    // Trailing clauses address set outputs, not arm relations. Rewrite only
    // references whose projected output can be resolved unambiguously.
    if let Some(order_by) = &mut query.order_by
        && let OrderByKind::Expressions(exprs) = &mut order_by.kind
    {
        for order_expr in exprs {
            normalize_set_output_references(&mut order_expr.expr, &output_references);
        }
    }
    if let Some(LimitClause::LimitOffset { limit_by, .. }) = &mut query.limit_clause {
        for expr in limit_by {
            normalize_set_output_references(expr, &output_references);
        }
    }

    // Splice the set operation into a parsed wrapper; every other query-level
    // clause stays put and now attaches to the wrapper's plain SELECT.
    let wrapper = "SELECT * FROM (SELECT 1) AS tidx_set_query";
    let Some(Statement::Query(mut wrapper_query)) =
        Parser::parse_sql(&ClickHouseDialect {}, wrapper)
            .expect("valid wrapper template")
            .pop()
    else {
        unreachable!("wrapper template is a single query");
    };
    let SetExpr::Select(select) = wrapper_query.body.as_mut() else {
        unreachable!("wrapper template body is a select");
    };
    let Some(TableFactor::Derived { subquery, .. }) =
        select.from.first_mut().map(|t| &mut t.relation)
    else {
        unreachable!("wrapper template selects from a derived table");
    };
    std::mem::swap(&mut subquery.body, &mut query.body);
    query.body = wrapper_query.body;

    // The ClickHouse dialect unescapes string literals when it parses, and
    // the formatter does not restore every escape, so rendering can move a
    // literal's boundaries. Send the rewrite only if it parses back to the
    // same tree. The original form cannot be sent instead: ClickHouse would
    // reject it or apply the trailing clauses to the last arm only.
    let hoisted = statements[0].to_string();
    match validator::parse_single_statement(&ClickHouseDialect {}, &hoisted) {
        Ok(reparsed) if reparsed == statements[0] => Ok(hoisted),
        _ => Err(anyhow::anyhow!(
            "This set operation with ORDER BY, LIMIT or OFFSET cannot be run on ClickHouse;              remove backslash escapes from its string literals"
        )),
    }
}

/// Runs the CPU-bound preparation of a user query (signature rewrite, parsing
/// and validation) on the blocking pool, so that a large query cannot stall
/// an async worker thread.
///
/// At most [`QUERY_CPU_PERMITS`] preparations run at once, process wide.
///
/// `f` runs with copies of `sql` and `signatures` owned by the blocking task.
pub(crate) async fn prepare_blocking<T: Send + 'static>(
    sql: &str,
    signatures: &[&str],
    f: impl FnOnce(&str, &[&str]) -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let sql = sql.to_owned();
    let signatures: Vec<String> = signatures.iter().map(|s| (*s).to_owned()).collect();
    query_cpu_task("Query preparation", move || {
        let signatures: Vec<&str> = signatures.iter().map(String::as_str).collect();
        f(&sql, &signatures)
    })
    .await?
}

/// Run query preparation or response decoding under the shared CPU budget.
pub(crate) async fn query_cpu_task<T: Send + 'static>(
    operation: &'static str,
    job: impl FnOnce() -> T + Send + 'static,
) -> anyhow::Result<T> {
    spawn_blocking_bounded(&QUERY_CPU_PERMITS, operation, job).await
}

/// Process-wide bound on concurrent query CPU work, sized to the available
/// parallelism.
///
/// A blocking job cannot be cancelled, so it keeps running after its request
/// is dropped (for example when the client disconnects) and the request's
/// route permit is released. The permit therefore moves into the blocking
/// closure and is only released when the job finishes. Otherwise repeated
/// connect-and-drop requests could stack parses up to the size of tokio's
/// blocking pool, each holding its own copy of the query.
static QUERY_CPU_PERMITS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let parallelism = std::thread::available_parallelism().map_or(4, usize::from);
    Arc::new(Semaphore::new(parallelism))
});

/// Runs `job` on the blocking pool once a permit of `semaphore` is available.
///
/// The permit is held until `job` returns, even if the returned future is
/// dropped first.
async fn spawn_blocking_bounded<T: Send + 'static>(
    semaphore: &Arc<Semaphore>,
    operation: &'static str,
    job: impl FnOnce() -> T + Send + 'static,
) -> anyhow::Result<T> {
    let permit = Arc::clone(semaphore)
        .acquire_owned()
        .await
        .map_err(|e| anyhow::anyhow!("{operation} failed: {e}"))?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        job()
    })
    .await
    .map_err(|e| {
        // A panic's message can carry query internals: log it, don't return it.
        tracing::error!(target: "tidx::query", error = %e, operation, "query CPU task failed");
        anyhow::anyhow!("{operation} failed")
    })
}

#[cfg(test)]
mod tests {
    fn hoist(sql: &str) -> String {
        hoist_set_operation_order_by_clickhouse(sql).expect("hoist")
    }

    use super::*;

    #[test]
    fn timestamp_rewrite_walks_nested_wildcards_once() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let utc = "'2026-07-09 03:30:42'";
        let mut inner = format!("SELECT concat({ts}, '') AS since");
        for depth in 0..40 {
            inner = format!("SELECT *, *, * FROM ({inner}) d{depth}");
        }
        let sql = format!("SELECT num FROM blocks WHERE timestamp >= ({inner})");
        let expected = sql.replacen(ts, utc, 1);
        assert_eq!(convert_timestamp_literals_clickhouse(&sql, &[]), expected);
    }

    #[test]
    fn timestamp_rewrite_handles_long_cte_chains() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let utc = "'2026-07-09 03:30:42'";
        let mut sql = format!("WITH c0 AS (SELECT concat({ts}, '') AS since)");
        for i in 1..2000 {
            sql.push_str(&format!(", c{i} AS (SELECT * FROM c{})", i - 1));
        }
        sql.push_str(" SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c1999)");
        assert!(sql.len() <= validator::MAX_QUERY_LENGTH);
        let expected = sql.replacen(ts, utc, 1);
        let converted = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || convert_timestamp_literals_clickhouse(&sql, &[]))
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(converted, expected);
    }

    #[test]
    fn timestamp_rewrite_leaves_oversized_queries_unchanged() {
        let prefix = "SELECT '2026-07-09T03:30:42+00:00' AS memo";
        let sql = format!(
            "{prefix}{}",
            " ".repeat(validator::MAX_QUERY_LENGTH + 1 - prefix.len())
        );
        assert_eq!(convert_timestamp_literals_clickhouse(&sql, &[]), sql);
    }

    #[test]
    fn timestamp_rewrite_follows_long_alias_chains() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let utc = "'2026-07-09 03:30:42'";
        let chain: String = (1..4000).fold(String::new(), |mut chain, i| {
            chain.push_str(&format!(", a{} AS a{i}", i - 1));
            chain
        });
        let sql =
            format!("SELECT concat({ts}, '') AS a0{chain} FROM blocks WHERE timestamp >= a3999");
        let expected = sql.replacen(ts, utc, 1);
        assert_eq!(convert_timestamp_literals_clickhouse(&sql, &[]), expected);
    }

    #[tokio::test]
    async fn blocking_permit_outlives_dropped_future() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

        let task = tokio::spawn({
            let semaphore = Arc::clone(&semaphore);
            async move {
                spawn_blocking_bounded(&semaphore, "Query preparation", move || {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
            }
        });
        started_rx.await.unwrap();

        // Dropping the awaiting future must not release the permit while the job runs.
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(semaphore.available_permits(), 0);

        // The permit comes back once the job finishes.
        release_tx.send(()).unwrap();
        let _permit = semaphore.acquire().await.unwrap();
    }

    #[tokio::test]
    async fn blocking_panic_is_not_returned_to_the_caller() {
        let semaphore = Arc::new(Semaphore::new(1));
        let error = spawn_blocking_bounded::<()>(&semaphore, "Query preparation", || {
            panic!("internal detail")
        })
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "Query preparation failed");
        assert_eq!(semaphore.available_permits(), 1);
    }

    fn ts_rewrite(predicate: &str) -> String {
        let sql = convert_timestamp_literals_clickhouse(
            &format!("SELECT num FROM blocks WHERE {predicate}"),
            &[],
        );
        sql.strip_prefix("SELECT num FROM blocks WHERE ")
            .unwrap()
            .to_string()
    }

    #[test]
    fn timestamp_literals_utc_offset() {
        assert_eq!(
            ts_rewrite("timestamp >= '2026-07-09T03:30:42+00:00'"),
            "timestamp >= '2026-07-09 03:30:42'"
        );
        assert_eq!(
            ts_rewrite("timestamp >= '2026-07-09T03:30:42Z'"),
            "timestamp >= '2026-07-09 03:30:42'"
        );
    }

    #[test]
    fn timestamp_literals_nonzero_offset_converts_to_utc() {
        assert_eq!(
            ts_rewrite("b.block_timestamp < '2026-07-09T05:30:42+02:00'"),
            "b.block_timestamp < '2026-07-09 03:30:42'"
        );
    }

    #[test]
    fn timestamp_literals_fractional_seconds() {
        assert_eq!(
            ts_rewrite("block_timestamp = '2026-07-09T03:30:42.123+00:00'"),
            "block_timestamp = '2026-07-09 03:30:42.123'"
        );
    }

    #[test]
    fn timestamp_literals_space_separator() {
        assert_eq!(
            ts_rewrite("'2026-07-09 03:30:42+00:00' <= BLOCK_TIMESTAMP"),
            "'2026-07-09 03:30:42' <= BLOCK_TIMESTAMP"
        );
    }

    #[test]
    fn timestamp_literals_between_and_in_lists() {
        assert_eq!(
            ts_rewrite(
                "timestamp BETWEEN '2026-07-09T03:30:42Z' AND '2026-07-09T05:30:42+02:00' \
                 OR (block_timestamp) IN ('2026-07-09T04:30:42+01:00', '2026-07-10 00:00:00')"
            ),
            "timestamp BETWEEN '2026-07-09 03:30:42' AND '2026-07-09 03:30:42' \
                 OR (block_timestamp) IN ('2026-07-09 03:30:42', '2026-07-10 00:00:00')"
        );
    }

    #[test]
    fn timestamp_literals_used_as_text_are_kept() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let sql = format!(
            "SELECT {ts} AS label, {ts}, length({ts}) AS n, concat(memo, {ts}) \
             FROM Note WHERE memo = {ts} AND Note.memo IN ({ts}) AND memo LIKE {ts} \
             AND {ts} <> memo AND block_timestamp > {ts}"
        );
        let rewritten = convert_timestamp_literals_clickhouse(&sql, &["Note(string memo)"]);
        assert_eq!(rewritten.matches(ts).count(), 8, "{rewritten}");
        assert!(rewritten.ends_with("AND block_timestamp > '2026-07-09 03:30:42'"));
    }

    #[test]
    fn timestamp_literals_rewritten_wherever_not_text() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let utc = "'2026-07-09 03:30:42'";
        for predicate in [
            "bucket >= {ts}",
            "first_seen_timestamp < {ts}",
            "t.last_seen_timestamp >= {ts}",
            "toStartOfHour(block_timestamp) = {ts}",
            "(block_timestamp, num) < ({ts}, 7)",
            "block_timestamp > CAST({ts} AS DateTime64(3))",
            "block_timestamp > {ts}::DateTime64(3)",
            "block_timestamp > TIMESTAMP {ts}",
            "block_timestamp > toDateTime64({ts}, 3)",
            "block_timestamp > ({ts})",
            "{ts} BETWEEN block_timestamp AND now()",
            "greater(block_timestamp, {ts})",
            "memo > {ts}",
        ] {
            let predicate = predicate.replace("{ts}", ts);
            assert_eq!(
                ts_rewrite(&predicate),
                predicate.replace(ts, utc),
                "{predicate}"
            );
        }
    }

    #[test]
    fn timestamp_literals_behind_referenced_aliases_are_rewritten() {
        let sql = "SELECT '2026-07-09T05:30:42+02:00' AS since, toDateTime64(since, 3) AS parsed,                    toDateTime64((SELECT '2026-07-09T05:30:42+02:00'), 3) FROM blocks";
        assert_eq!(
            convert_timestamp_literals_clickhouse(sql, &[]),
            sql.replace("'2026-07-09T05:30:42+02:00'", "'2026-07-09 03:30:42'")
        );
    }

    #[test]
    fn timestamp_literals_under_timestamp_conversions_are_rewritten() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let sql = format!(
            "SELECT toDateTime64(concat({ts}, ''), 3),              CAST(lower({ts}) AS DateTime64(3)), parseDateTimeBestEffort(trim({ts}))"
        );
        assert_eq!(
            convert_timestamp_literals_clickhouse(&sql, &[]),
            sql.replace(ts, "'2026-07-09 03:30:42'")
        );
    }

    #[test]
    fn timestamp_literals_in_string_expressions_compared_with_timestamps_are_rewritten() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let utc = "'2026-07-09 03:30:42'";
        for (sql, expected) in [
            (
                format!("SELECT num FROM blocks WHERE timestamp >= concat({ts}, '')"),
                format!("SELECT num FROM blocks WHERE timestamp >= concat({utc}, '')"),
            ),
            (
                format!("SELECT num FROM blocks WHERE trim({ts}) < timestamp"),
                format!("SELECT num FROM blocks WHERE trim({utc}) < timestamp"),
            ),
            (
                format!("SELECT num FROM blocks WHERE timestamp BETWEEN lower({ts}) AND {ts}"),
                format!("SELECT num FROM blocks WHERE timestamp BETWEEN lower({utc}) AND {utc}"),
            ),
            (
                format!("SELECT num FROM blocks WHERE timestamp IN (concat({ts}, ''))"),
                format!("SELECT num FROM blocks WHERE timestamp IN (concat({utc}, ''))"),
            ),
            (
                format!("SELECT num FROM blocks WHERE greater(timestamp, concat({ts}, ''))"),
                format!("SELECT num FROM blocks WHERE greater(timestamp, concat({utc}, ''))"),
            ),
            (
                format!("SELECT num FROM blocks WHERE timestamp IN (SELECT concat({ts}, ''))"),
                format!("SELECT num FROM blocks WHERE timestamp IN (SELECT concat({utc}, ''))"),
            ),
            (
                format!("SELECT num FROM blocks WHERE timestamp >= (SELECT concat({ts}, '') AS t)"),
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT concat({utc}, '') AS t)"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp IN (SELECT trim({ts}) UNION ALL SELECT lower({ts}))"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp IN (SELECT trim({utc}) UNION ALL SELECT lower({utc}))"
                ),
            ),
            (
                format!("SELECT num FROM blocks WHERE lower(hash) IN (SELECT lower({ts}))"),
                format!("SELECT num FROM blocks WHERE lower(hash) IN (SELECT lower({ts}))"),
            ),
            (
                format!("SELECT concat({ts}, '') AS since FROM blocks WHERE timestamp >= since"),
                format!("SELECT concat({utc}, '') AS since FROM blocks WHERE timestamp >= since"),
            ),
            (
                format!(
                    "SELECT d.timestamp FROM (SELECT timestamp, concat({ts}, '') AS since FROM blocks) d WHERE d.timestamp >= d.since"
                ),
                format!(
                    "SELECT d.timestamp FROM (SELECT timestamp, concat({utc}, '') AS since FROM blocks) d WHERE d.timestamp >= d.since"
                ),
            ),
            (
                format!("SELECT concat({ts}, '') AS a, a AS b, toDateTime64(b, 3) FROM blocks"),
                format!("SELECT concat({utc}, '') AS a, a AS b, toDateTime64(b, 3) FROM blocks"),
            ),
            (
                format!("SELECT concat({ts}, '') AS a, a AS b FROM blocks WHERE timestamp >= b"),
                format!("SELECT concat({utc}, '') AS a, a AS b FROM blocks WHERE timestamp >= b"),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE concat({ts}, '') BETWEEN timestamp AND now()"
                ),
                format!(
                    "SELECT num FROM blocks WHERE concat({utc}, '') BETWEEN timestamp AND now()"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE lower(hash) BETWEEN lower({ts}) AND lower({ts})"
                ),
                format!(
                    "SELECT num FROM blocks WHERE lower(hash) BETWEEN lower({ts}) AND lower({ts})"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM (SELECT concat({ts}, '') AS since) d)"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM (SELECT concat({utc}, '') AS since) d)"
                ),
            ),
            (
                format!("SELECT accurateCast(concat({ts}, ''), 'DateTime64(3)')"),
                format!("SELECT accurateCast(concat({utc}, ''), 'DateTime64(3)')"),
            ),
            (
                format!("SELECT accurateCastOrNull(concat({ts}, ''), 'String')"),
                format!("SELECT accurateCastOrNull(concat({ts}, ''), 'String')"),
            ),
            (
                format!(
                    "WITH c AS (SELECT concat({ts}, '') AS since) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
                format!(
                    "WITH c AS (SELECT concat({utc}, '') AS since) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT q.* FROM (SELECT concat({ts}, '') AS since) q, (SELECT concat({ts}, '') AS label) r)"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT q.* FROM (SELECT concat({utc}, '') AS since) q, (SELECT concat({ts}, '') AS label) r)"
                ),
            ),
            (
                format!(
                    "WITH c AS (SELECT concat({ts}, '') AS since), d AS (SELECT concat({ts}, '') AS label) SELECT num FROM blocks WHERE timestamp >= (SELECT c.* FROM c, d)"
                ),
                format!(
                    "WITH c AS (SELECT concat({utc}, '') AS since), d AS (SELECT concat({ts}, '') AS label) SELECT num FROM blocks WHERE timestamp >= (SELECT c.* FROM c, d)"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (WITH c AS (SELECT concat({ts}, '') AS since) SELECT * FROM c)"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (WITH c AS (SELECT concat({utc}, '') AS since) SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp IN (WITH c AS (SELECT concat({ts}, '') AS since) SELECT * FROM c)"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp IN (WITH c AS (SELECT concat({utc}, '') AS since) SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "WITH c AS (SELECT concat({ts}, '') AS since), d AS (WITH c AS (SELECT 1) SELECT * FROM c) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
                format!(
                    "WITH c AS (SELECT concat({utc}, '') AS since), d AS (WITH c AS (SELECT 1) SELECT * FROM c) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "WITH C AS (SELECT concat({ts}, '') AS label), c AS (SELECT concat({ts}, '') AS since) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
                format!(
                    "WITH C AS (SELECT concat({ts}, '') AS label), c AS (SELECT concat({utc}, '') AS since) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "WITH c AS (WITH d AS (SELECT concat({ts}, '') AS since) SELECT * FROM d) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
                format!(
                    "WITH c AS (WITH d AS (SELECT concat({utc}, '') AS since) SELECT * FROM d) SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM c)"
                ),
            ),
            (
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM (SELECT concat({ts}, '') AS since) a LEFT SEMI JOIN (SELECT concat({ts}, '') AS k) b ON lower(a.since) = lower(b.k))"
                ),
                format!(
                    "SELECT num FROM blocks WHERE timestamp >= (SELECT * FROM (SELECT concat({utc}, '') AS since) a LEFT SEMI JOIN (SELECT concat({ts}, '') AS k) b ON lower(a.since) = lower(b.k))"
                ),
            ),
            (
                format!(
                    "WITH c AS (SELECT concat({ts}, '') AS since) SELECT toDateTime64((SELECT * FROM c), 3)"
                ),
                format!(
                    "WITH c AS (SELECT concat({utc}, '') AS since) SELECT toDateTime64((SELECT * FROM c), 3)"
                ),
            ),
            (
                format!(
                    "WITH d AS (SELECT concat({ts}, '') AS since), c AS (SELECT * FROM d) SELECT num FROM blocks WHERE timestamp >= (WITH d AS (SELECT concat({ts}, '') AS label) SELECT * FROM c)"
                ),
                format!(
                    "WITH d AS (SELECT concat({utc}, '') AS since), c AS (SELECT * FROM d) SELECT num FROM blocks WHERE timestamp >= (WITH d AS (SELECT concat({ts}, '') AS label) SELECT * FROM c)"
                ),
            ),
            (
                format!("SELECT lower({ts}) AS h FROM blocks WHERE lower(hash) = h"),
                format!("SELECT lower({ts}) AS h FROM blocks WHERE lower(hash) = h"),
            ),
            (
                format!("SELECT num FROM blocks WHERE equals(lower(hash), lower({ts}))"),
                format!("SELECT num FROM blocks WHERE equals(lower(hash), lower({ts}))"),
            ),
            (
                format!("SELECT num FROM blocks WHERE lower(hash) = lower({ts})"),
                format!("SELECT num FROM blocks WHERE lower(hash) = lower({ts})"),
            ),
        ] {
            assert_eq!(convert_timestamp_literals_clickhouse(&sql, &[]), expected);
        }
    }

    #[test]
    fn timestamp_literals_in_parenthesized_union_arms_are_kept() {
        let sql = "(SELECT '2026-07-09T05:30:42+02:00' AS v)                    UNION DISTINCT SELECT '2026-07-09T05:30:42+02:00' AS v";
        assert_eq!(convert_timestamp_literals_clickhouse(sql, &[]), sql);
    }

    #[test]
    fn timestamp_literals_projected_by_subqueries_are_rewritten() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let sql = format!(
            "WITH c AS (SELECT {ts} AS since)              SELECT num FROM blocks, c WHERE block_timestamp > c.since              AND block_timestamp < (SELECT {ts})              AND block_timestamp IN (SELECT {ts} UNION ALL SELECT {ts})"
        );
        assert_eq!(
            convert_timestamp_literals_clickhouse(&sql, &[]),
            sql.replace(ts, "'2026-07-09 03:30:42'")
        );
    }

    #[test]
    fn timestamp_literals_on_timestamp_columns_ignore_string_params() {
        let sql = "SELECT b.num FROM blocks b WHERE b.timestamp > '2026-07-09T05:30:42+02:00'                    AND max(timestamp) > '2026-07-09T05:30:42+02:00'";
        assert_eq!(
            convert_timestamp_literals_clickhouse(sql, &["Note(string timestamp)"]),
            sql.replace("'2026-07-09T05:30:42+02:00'", "'2026-07-09 03:30:42'")
        );
    }

    #[test]
    fn timestamp_literals_rewritten_through_aliases() {
        let ts = "'2026-07-09T05:30:42+02:00'";
        let sql = format!(
            "WITH w AS (SELECT block_timestamp AS at FROM blocks) \
             SELECT d.at FROM (SELECT at FROM w WHERE at > {ts}) AS d \
             GROUP BY d.at HAVING max(d.at) < {ts}"
        );
        let rewritten = convert_timestamp_literals_clickhouse(&sql, &[]);
        assert_eq!(rewritten, sql.replace(ts, "'2026-07-09 03:30:42'"));
    }

    #[test]
    fn timestamp_literals_in_long_in_lists() {
        let list = vec!["'2026-07-09T05:30:42+02:00'"; 2_000].join(",\n");
        let sql = format!("SELECT num FROM blocks WHERE block_timestamp IN ({list})");
        assert!(sql.len() <= validator::MAX_QUERY_LENGTH);
        let rewritten = convert_timestamp_literals_clickhouse(&sql, &[]);
        assert_eq!(rewritten.matches("'2026-07-09 03:30:42'").count(), 2_000);
    }

    #[test]
    fn hoist_union_trailing_order_by_limit() {
        assert_eq!(
            hoist(
                "(SELECT num FROM blocks ORDER BY num DESC LIMIT 2) \
                 UNION (SELECT num FROM blocks ORDER BY num DESC LIMIT 2) \
                 ORDER BY num DESC LIMIT 2"
            ),
            "SELECT * FROM ((SELECT num FROM blocks ORDER BY num DESC LIMIT 2) \
             UNION (SELECT num FROM blocks ORDER BY num DESC LIMIT 2)) AS tidx_set_query \
             ORDER BY num DESC LIMIT 2"
        );
    }

    #[test]
    fn hoist_union_trailing_offset() {
        assert_eq!(
            hoist(
                "SELECT num FROM blocks UNION ALL SELECT num FROM txs ORDER BY num LIMIT 5 OFFSET 1"
            ),
            "SELECT * FROM (SELECT num FROM blocks UNION ALL SELECT num FROM txs) \
             AS tidx_set_query ORDER BY num LIMIT 5 OFFSET 1"
        );
    }

    #[test]
    fn hoist_normalizes_qualified_trailing_references() {
        assert_eq!(
            hoist(
                "SELECT b.num FROM blocks AS b UNION ALL SELECT b.num FROM blocks AS b \
                 ORDER BY b.num DESC, abs(b.num) LIMIT 1 BY b.num"
            ),
            "SELECT * FROM (SELECT b.num FROM blocks AS b UNION ALL \
             SELECT b.num FROM blocks AS b) AS tidx_set_query \
             ORDER BY num DESC, abs(num) LIMIT 1 BY num"
        );
    }

    #[test]
    fn hoist_resolves_qualified_reference_to_first_arm_alias() {
        assert_eq!(
            hoist(
                "SELECT b.num AS height FROM blocks AS b \
                 UNION ALL SELECT b.num AS height FROM blocks AS b \
                 ORDER BY b.num DESC"
            ),
            "SELECT * FROM (SELECT b.num AS height FROM blocks AS b UNION ALL \
             SELECT b.num AS height FROM blocks AS b) AS tidx_set_query \
             ORDER BY height DESC"
        );
    }

    #[test]
    fn hoist_resolves_unquoted_qualifier_case_insensitively() {
        assert_eq!(
            hoist(
                "SELECT B.num AS height FROM blocks AS B \
                 UNION ALL SELECT B.num AS height FROM blocks AS B \
                 ORDER BY b.num DESC"
            ),
            "SELECT * FROM (SELECT B.num AS height FROM blocks AS B UNION ALL \
             SELECT B.num AS height FROM blocks AS B) AS tidx_set_query \
             ORDER BY height DESC"
        );
    }

    #[test]
    fn hoist_preserves_quoted_qualifier_case_sensitivity() {
        assert_eq!(
            hoist(
                "SELECT \"B\".num AS height FROM blocks AS \"B\" \
                 UNION ALL SELECT \"B\".num AS height FROM blocks AS \"B\" \
                 ORDER BY \"b\".num DESC"
            ),
            "SELECT * FROM (SELECT \"B\".num AS height FROM blocks AS \"B\" UNION ALL \
             SELECT \"B\".num AS height FROM blocks AS \"B\") AS tidx_set_query \
             ORDER BY \"b\".num DESC"
        );
    }

    #[test]
    fn hoist_resolves_later_arm_reference_to_first_arm_output() {
        assert_eq!(
            hoist(
                "SELECT b.num FROM blocks AS b \
                 UNION ALL SELECT t.block_num FROM txs AS t \
                 ORDER BY t.block_num DESC"
            ),
            "SELECT * FROM (SELECT b.num FROM blocks AS b UNION ALL \
             SELECT t.block_num FROM txs AS t) AS tidx_set_query \
             ORDER BY num DESC"
        );
    }

    #[test]
    fn hoist_preserves_qualified_references_in_trailing_subqueries() {
        assert_eq!(
            hoist(
                "SELECT b.num FROM blocks AS b UNION ALL SELECT b.num FROM blocks AS b \
                 ORDER BY b.num + (SELECT max(t.idx) FROM txs AS t)"
            ),
            "SELECT * FROM (SELECT b.num FROM blocks AS b UNION ALL \
             SELECT b.num FROM blocks AS b) AS tidx_set_query \
             ORDER BY num + (SELECT max(t.idx) FROM txs AS t)"
        );
    }

    #[test]
    fn hoist_preserves_unresolved_compound_output_reference() {
        assert_eq!(
            hoist(
                "SELECT payload AS result FROM events \
                 UNION ALL SELECT payload AS result FROM events \
                 ORDER BY result.field"
            ),
            "SELECT * FROM (SELECT payload AS result FROM events UNION ALL \
             SELECT payload AS result FROM events) AS tidx_set_query \
             ORDER BY result.field"
        );
    }

    #[test]
    fn hoist_strips_qualified_wildcard_arm_reference() {
        assert_eq!(
            hoist(
                "SELECT b.* FROM blocks AS b \
                 UNION ALL SELECT b.* FROM blocks AS b \
                 ORDER BY b.num DESC"
            ),
            "SELECT * FROM (SELECT b.* FROM blocks AS b UNION ALL \
             SELECT b.* FROM blocks AS b) AS tidx_set_query \
             ORDER BY num DESC"
        );
    }

    #[test]
    fn hoist_strips_unqualified_wildcard_arm_reference() {
        assert_eq!(
            hoist(
                "SELECT * FROM blocks AS b \
                 UNION ALL SELECT * FROM blocks AS b \
                 ORDER BY b.num DESC"
            ),
            "SELECT * FROM (SELECT * FROM blocks AS b UNION ALL \
             SELECT * FROM blocks AS b) AS tidx_set_query \
             ORDER BY num DESC"
        );
    }

    #[test]
    fn hoist_preserves_ambiguous_arm_reference() {
        assert_eq!(
            hoist(
                "SELECT b.num AS height, b.num AS other FROM blocks AS b \
                 UNION ALL SELECT b.num, b.num FROM blocks AS b \
                 ORDER BY b.num DESC"
            ),
            "SELECT * FROM (SELECT b.num AS height, b.num AS other FROM blocks AS b UNION ALL \
             SELECT b.num, b.num FROM blocks AS b) AS tidx_set_query \
             ORDER BY b.num DESC"
        );
    }

    #[test]
    fn hoist_preserves_leading_cte() {
        assert_eq!(
            hoist(
                "WITH b AS (SELECT num FROM blocks) \
                 (SELECT num FROM b) UNION (SELECT num FROM b) ORDER BY num"
            ),
            "WITH b AS (SELECT num FROM blocks) \
             SELECT * FROM ((SELECT num FROM b) UNION (SELECT num FROM b)) \
             AS tidx_set_query ORDER BY num"
        );
    }

    #[test]
    fn hoist_parenthesized_set_query() {
        assert_eq!(
            hoist("(SELECT num FROM blocks UNION SELECT num FROM txs) ORDER BY num LIMIT 10"),
            "SELECT * FROM ((SELECT num FROM blocks UNION SELECT num FROM txs)) \
             AS tidx_set_query ORDER BY num LIMIT 10"
        );
    }

    #[test]
    fn hoist_parenthesized_set_query_preserves_inner_clauses() {
        assert_eq!(
            hoist(
                "(SELECT num FROM blocks UNION SELECT num FROM txs ORDER BY num LIMIT 5) \
                 ORDER BY num DESC LIMIT 3"
            ),
            "SELECT * FROM \
             ((SELECT num FROM blocks UNION SELECT num FROM txs ORDER BY num LIMIT 5)) \
             AS tidx_set_query ORDER BY num DESC LIMIT 3"
        );
    }

    #[test]
    fn hoist_untouched() {
        // Plain selects and bare set operations pass through unchanged.
        for sql in [
            "SELECT num FROM blocks ORDER BY num DESC LIMIT 2",
            "(SELECT num FROM blocks LIMIT 1) UNION (SELECT num FROM txs LIMIT 1)",
            "SELECT * FROM (SELECT num FROM blocks UNION SELECT num FROM txs) AS t ORDER BY num",
            "(SELECT num FROM blocks) ORDER BY num LIMIT 2",
        ] {
            assert_eq!(hoist(sql), sql);
        }
    }

    #[test]
    fn timestamp_literals_untouched() {
        // No offset: already ClickHouse-parseable.
        for predicate in [
            "timestamp >= '2026-07-09 03:30:42'",
            "timestamp >= '2026-07-09T03:30:42'",
            "timestamp = 'not a timestamp'",
            "v = '0x2026'",
            // A doubled quote is part of the literal, not its end.
            "timestamp = 'a''2026-07-09T03:30:42Z'",
        ] {
            assert_eq!(ts_rewrite(predicate), predicate);
        }
        // SQL that does not parse has every offset literal rewritten.
        let sql = "SELECT FROM WHERE timestamp > '2026-07-09T03:30:42Z'";
        assert_eq!(
            convert_timestamp_literals_clickhouse(sql, &[]),
            "SELECT FROM WHERE timestamp > '2026-07-09 03:30:42'"
        );
    }

    #[test]
    fn hoist_rejects_rewrite_that_changes_literals() {
        let sql = r"SELECT 'a\\' AS x FROM blocks UNION ALL SELECT 'b' AS x FROM blocks ORDER BY x";
        assert!(hoist_set_operation_order_by_clickhouse(sql).is_err());

        // The same query without the escaped backslash is still rewritten.
        let plain = "SELECT 'a' AS x FROM blocks UNION ALL SELECT 'b' AS x FROM blocks ORDER BY x";
        assert_ne!(hoist(plain), plain);
    }
}
