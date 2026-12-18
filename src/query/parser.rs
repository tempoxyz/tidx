use anyhow::{Result, anyhow};
use sha3::{Digest, Keccak256};
use sqlparser::ast::{
    BinaryOperator, Expr, Query, SelectItem, SetExpr, Statement, TableFactor, Value, Visit,
    Visitor, visit_expressions,
};
use sqlparser::dialect::{ClickHouseDialect, Dialect, GenericDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, Tokenizer};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use super::validator::MAX_QUERY_LENGTH;

/// Raw columns on the `logs` table that can be safely pushed down into CTEs.
const RAW_PUSHDOWN_COLUMNS: &[&str] = &[
    "block_num",
    "block_timestamp",
    "address",
    "tx_hash",
    "log_idx",
    "tx_idx",
];

const MAX_ABI_TYPE_DEPTH: usize = 10;

/// Maximum number of `signature` params a single query may carry.
const MAX_EVENT_SIGNATURES: usize = 16;

/// Maximum combined ABI head size, in bytes, of an event's non-indexed params.
const MAX_EVENT_DATA_HEAD_BYTES: usize = i32::MAX as usize / 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSignature {
    pub name: String,
    pub params: Vec<AbiParam>,
    pub topic0: [u8; 32],
}

fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl EventSignature {
    pub fn parse(sig: &str) -> Result<Self> {
        let sig = sig.trim();

        let open_paren = sig
            .find('(')
            .ok_or_else(|| anyhow!("Invalid signature: missing '('"))?;
        let close_paren = sig
            .rfind(')')
            .ok_or_else(|| anyhow!("Invalid signature: missing ')'"))?;

        if close_paren <= open_paren {
            return Err(anyhow!("Invalid signature: malformed parentheses"));
        }

        let name = sig[..open_paren].trim().to_string();
        if name.is_empty() {
            return Err(anyhow!("Invalid signature: empty event name"));
        }

        if !is_valid_identifier(&name) {
            return Err(anyhow!(
                "Invalid signature: event name must be alphanumeric"
            ));
        }

        let params_str = &sig[open_paren + 1..close_paren];
        let params = parse_params(params_str)?;

        // Non-indexed params are laid out back to back in the data section;
        // every decoded offset must fit the engines' integer positions.
        params
            .iter()
            .filter(|p| !p.indexed)
            .try_fold(0usize, |total, p| total.checked_add(p.ty.head_size()?))
            .filter(|total| *total <= MAX_EVENT_DATA_HEAD_BYTES)
            .ok_or_else(|| anyhow!("Invalid signature: event data layout too large"))?;

        let canonical = Self::canonical_signature(&name, &params);
        let hash = Keccak256::digest(canonical.as_bytes());
        let topic0: [u8; 32] = hash.into();

        Ok(Self {
            name,
            params,
            topic0,
        })
    }

    pub fn topic0_hex(&self) -> String {
        hex::encode(self.topic0)
    }

    fn canonical_signature(name: &str, params: &[AbiParam]) -> String {
        let param_types: Vec<String> = params.iter().map(|p| p.ty.canonical()).collect();
        format!("{}({})", name, param_types.join(","))
    }

    /// Generate PostgreSQL-compatible CTE SQL (includes all decoded columns)
    pub fn to_cte_sql(&self) -> String {
        self.to_cte_sql_postgres_filtered(None)
    }

    /// Generate PostgreSQL-compatible CTE SQL (uses bytea and abi_* functions)
    pub fn to_cte_sql_postgres(&self) -> String {
        self.to_cte_sql_postgres_filtered(None)
    }

    /// Generate PostgreSQL-compatible CTE SQL, only including columns used in the query.
    /// If `used_columns` is None, includes all decoded columns.
    pub fn to_cte_sql_postgres_filtered(&self, used_columns: Option<&HashSet<String>>) -> String {
        self.to_cte_sql_postgres_with_pushdown(used_columns, &[])
    }

    /// Generate PostgreSQL-compatible CTE SQL with raw column predicates pushed
    /// into the inner WHERE clause for index utilization.
    pub fn to_cte_sql_postgres_with_pushdown(
        &self,
        used_columns: Option<&HashSet<String>>,
        pushdown_predicates: &[String],
    ) -> String {
        let selects = self.build_select_expressions_postgres(used_columns);

        let select_clause = if selects.is_empty() {
            String::new()
        } else {
            format!(", {}", selects.join(", "))
        };

        let extra_where = if pushdown_predicates.is_empty() {
            String::new()
        } else {
            format!(" AND {}", pushdown_predicates.join(" AND "))
        };

        format!(
            r#"{name} AS (
    SELECT block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, selector, topic1, topic2, topic3, data{select_clause}
    FROM logs
    WHERE selector = '\x{topic0}'{extra_where}
)"#,
            name = self.name,
            select_clause = select_clause,
            topic0 = self.topic0_hex(),
            extra_where = extra_where,
        )
    }

    /// Generate ClickHouse-compatible CTE SQL (includes all decoded columns)
    pub fn to_cte_sql_clickhouse(&self) -> String {
        self.to_cte_sql_clickhouse_filtered(None)
    }

    /// Generate ClickHouse-compatible CTE SQL, only including columns used in the query.
    ///
    /// Data is stored as '0x'-prefixed hex strings via ClickHouseSink direct-write.
    /// We use substring(..., 3) to strip the '0x' prefix before unhex().
    ///
    /// For output columns, we convert to '0x...' format for standard Ethereum hex representation.
    pub fn to_cte_sql_clickhouse_filtered(&self, used_columns: Option<&HashSet<String>>) -> String {
        self.to_cte_sql_clickhouse_with_pushdown(used_columns, &[])
    }

    /// Generate ClickHouse-compatible CTE SQL with raw column predicates pushed
    /// into the inner WHERE clause for index utilization.
    pub fn to_cte_sql_clickhouse_with_pushdown(
        &self,
        used_columns: Option<&HashSet<String>>,
        pushdown_predicates: &[String],
    ) -> String {
        let selects = self.build_select_expressions_clickhouse(used_columns);

        let select_clause = if selects.is_empty() {
            String::new()
        } else {
            format!(", {}", selects.join(", "))
        };

        // Output tx_hash/address in '0x...' format for standard Ethereum representation
        let tx_hash_col = r"concat('0x', lower(substring(tx_hash, 3))) AS tx_hash";
        let address_col = r"concat('0x', lower(substring(address, 3))) AS address";

        let extra_where = if pushdown_predicates.is_empty() {
            String::new()
        } else {
            format!(" AND {}", pushdown_predicates.join(" AND "))
        };

        // selector is stored as '0xABCD...' string via direct-write
        format!(
            r#"{name} AS (
    SELECT block_num, block_timestamp, log_idx, tx_idx, 
           {tx_hash_col},
           {address_col}, selector, topic1, topic2, topic3, data{select_clause}
    FROM logs
    WHERE selector = '0x{topic0}'{extra_where}
)"#,
            name = self.name,
            tx_hash_col = tx_hash_col,
            address_col = address_col,
            select_clause = select_clause,
            topic0 = self.topic0_hex(),
            extra_where = extra_where,
        )
    }

    /// Generate tiered-view CTE SQL (includes all decoded columns).
    pub fn to_cte_sql_tiered(&self) -> String {
        self.to_cte_sql_tiered_with_pushdown(None, &[])
    }

    /// Generate CTE SQL for the tiered engine: PostgreSQL executes it, but
    /// the `tiered.*` views expose ClickHouse's representation ('0x…' hex
    /// text), so raw columns pass through and decoding goes text → bytea →
    /// `abi_*`. Predicates stay in text form so they push down to the
    /// ClickHouse arm of the view.
    pub fn to_cte_sql_tiered_with_pushdown(
        &self,
        used_columns: Option<&HashSet<String>>,
        pushdown_predicates: &[String],
    ) -> String {
        let selects = self.build_select_expressions_tiered(used_columns);

        let select_clause = if selects.is_empty() {
            String::new()
        } else {
            format!(", {}", selects.join(", "))
        };

        let extra_where = if pushdown_predicates.is_empty() {
            String::new()
        } else {
            format!(" AND {}", pushdown_predicates.join(" AND "))
        };

        format!(
            r#"{name} AS (
    SELECT block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, selector, topic1, topic2, topic3, data{select_clause}
    FROM logs
    WHERE selector = '0x{topic0}'{extra_where}
)"#,
            name = self.name,
            select_clause = select_clause,
            topic0 = self.topic0_hex(),
            extra_where = extra_where,
        )
    }

    /// Build SELECT expressions for tiered decoded columns.
    fn build_select_expressions_tiered(
        &self,
        used_columns: Option<&HashSet<String>>,
    ) -> Vec<String> {
        let mut selects = Vec::new();
        let mut topic_idx = 2;
        let mut data_offset = 0;

        for (i, param) in self.params.iter().enumerate() {
            let col_name = param
                .name
                .as_deref()
                .map_or_else(|| format!("arg{i}"), |n| n.to_string());

            let (decode_expr, new_topic_idx, new_data_offset) = if param.indexed {
                let expr = param.ty.topic_decode_sql_tiered(topic_idx);
                (expr, topic_idx + 1, data_offset)
            } else {
                let expr = param.ty.data_decode_sql_tiered(data_offset);
                (expr, topic_idx, data_offset + param.ty.head_size_or_max())
            };

            topic_idx = new_topic_idx;
            data_offset = new_data_offset;

            let include = match used_columns {
                None => true,
                Some(cols) => cols.contains(&col_name) || cols.contains(&col_name.to_lowercase()),
            };

            if include {
                selects.push(format!("{decode_expr} AS \"{col_name}\""));
            }
        }

        selects
    }

    /// Build SELECT expressions for ClickHouse decoded columns.
    fn build_select_expressions_clickhouse(
        &self,
        used_columns: Option<&HashSet<String>>,
    ) -> Vec<String> {
        let mut selects = Vec::new();
        let mut topic_idx = 2;
        let mut data_offset = 0;

        for (i, param) in self.params.iter().enumerate() {
            let col_name = param
                .name
                .as_deref()
                .map_or_else(|| format!("arg{i}"), |n| n.to_string());

            let (decode_expr, new_topic_idx, new_data_offset) = if param.indexed {
                let expr = param.ty.topic_decode_sql_clickhouse(topic_idx);
                (expr, topic_idx + 1, data_offset)
            } else {
                let expr = param.ty.data_decode_sql_clickhouse(data_offset);
                (expr, topic_idx, data_offset + param.ty.head_size_or_max())
            };

            topic_idx = new_topic_idx;
            data_offset = new_data_offset;

            let include = match used_columns {
                None => true,
                Some(cols) => cols.contains(&col_name) || cols.contains(&col_name.to_lowercase()),
            };

            if include {
                selects.push(format!("{decode_expr} AS \"{col_name}\""));
            }
        }

        selects
    }

    /// Build SELECT expressions for PostgreSQL decoded columns.
    fn build_select_expressions_postgres(
        &self,
        used_columns: Option<&HashSet<String>>,
    ) -> Vec<String> {
        let mut selects = Vec::new();
        let mut topic_idx = 2;
        let mut data_offset = 0;

        for (i, param) in self.params.iter().enumerate() {
            let col_name = param
                .name
                .as_deref()
                .map_or_else(|| format!("arg{i}"), |n| n.to_string());

            let (decode_expr, new_topic_idx, new_data_offset) = if param.indexed {
                let expr = param.ty.topic_decode_sql_postgres(topic_idx);
                (expr, topic_idx + 1, data_offset)
            } else {
                let expr = param.ty.data_decode_sql_postgres(data_offset);
                (expr, topic_idx, data_offset + param.ty.head_size_or_max())
            };

            topic_idx = new_topic_idx;
            data_offset = new_data_offset;

            let include = match used_columns {
                None => true,
                Some(cols) => cols.contains(&col_name) || cols.contains(&col_name.to_lowercase()),
            };

            if include {
                selects.push(format!("{decode_expr} AS \"{col_name}\""));
            }
        }

        selects
    }

    /// Returns the list of decoded column names from this signature.
    pub fn decoded_column_names(&self) -> Vec<String> {
        self.params
            .iter()
            .enumerate()
            .map(|(i, param)| {
                param
                    .name
                    .as_deref()
                    .map_or_else(|| format!("arg{i}"), |n| n.to_string())
            })
            .collect()
    }

    /// Returns a mapping of decoded column name -> (raw_column, AbiType, is_indexed).
    /// For indexed params, raw_column is "topic1", "topic2", etc.
    /// For non-indexed params, raw_column is "data" with offset info encoded.
    pub fn column_mapping(&self) -> HashMap<String, (String, AbiType, bool)> {
        let mut mapping = HashMap::new();
        let mut topic_idx = 1; // topic0 is selector, indexed params start at topic1

        for (i, param) in self.params.iter().enumerate() {
            let col_name = param
                .name
                .as_deref()
                .map_or_else(|| format!("arg{i}"), |n| n.to_string());

            if param.indexed {
                mapping.insert(
                    col_name.to_lowercase(),
                    (format!("topic{}", topic_idx), param.ty.clone(), true),
                );
                topic_idx += 1;
            } else {
                // Non-indexed params come from data - pushdown not supported yet
                mapping.insert(
                    col_name.to_lowercase(),
                    ("data".to_string(), param.ty.clone(), false),
                );
            }
        }

        mapping
    }

    /// Normalize table references in SQL to match the CTE name (case-insensitive).
    /// E.g., if event name is "Transfer", converts "FROM transfer" or "FROM TRANSFER" to "FROM Transfer"
    pub fn normalize_table_references(&self, sql: &str) -> String {
        normalize_event_table_references(std::slice::from_ref(self), sql)
    }

    /// Rewrite a SQL query to push down filters on decoded columns to use indexed raw columns.
    /// E.g., WHERE "from" = '0xabc...' becomes WHERE topic1 = '\x000...abc...'
    pub fn rewrite_filters_for_pushdown(&self, sql: &str) -> String {
        super::filters::rewrite(sql, std::slice::from_ref(self), &ClickHouseDialect {})
    }

    /// Encode a filter value based on the ABI type.
    pub(super) fn encode_value_for_pushdown(ty: &AbiType, value: &str) -> Option<String> {
        match ty {
            AbiType::Address => encode_address_for_topic(value),
            AbiType::Uint(_) | AbiType::Int(_) => encode_uint256_for_topic(value),
            AbiType::Bool => {
                let b = value.to_lowercase();
                if b == "true" || b == "1" {
                    Some(
                        "0000000000000000000000000000000000000000000000000000000000000001"
                            .to_string(),
                    )
                } else if b == "false" || b == "0" {
                    Some(
                        "0000000000000000000000000000000000000000000000000000000000000000"
                            .to_string(),
                    )
                } else {
                    None
                }
            }
            // bytesN: exactly N bytes, left-aligned and zero-padded in the topic
            AbiType::Bytes(Some(n)) => {
                let hex = value.strip_prefix("0x").unwrap_or(value);
                if hex.len() == 2 * *n as usize && hex.chars().all(|c| c.is_ascii_hexdigit()) {
                    Some(format!("{:0<64}", hex.to_lowercase()))
                } else {
                    None
                }
            }
            _ => None, // Dynamic types not supported for pushdown
        }
    }
}

/// Apply event-signature CTEs to a PostgreSQL user query.
///
/// If the user query already has a top-level `WITH`, generated event CTEs are
/// inserted into that `WITH` list before user CTEs so user CTEs can reference
/// event virtual tables.
pub fn apply_event_signature_ctes_postgres(sql: &str, signatures: &[&str]) -> Result<String> {
    apply_event_signature_ctes(sql, signatures, EventCteDialect::Postgres)
}

/// Apply event-signature CTEs to a ClickHouse user query.
///
/// See [`apply_event_signature_ctes_postgres`] for merge semantics.
pub fn apply_event_signature_ctes_clickhouse(sql: &str, signatures: &[&str]) -> Result<String> {
    apply_event_signature_ctes(sql, signatures, EventCteDialect::ClickHouse)
}

/// Apply event-signature CTEs to a tiered (PostgreSQL over tiered views)
/// user query.
///
/// See [`apply_event_signature_ctes_postgres`] for merge semantics.
pub fn apply_event_signature_ctes_tiered(sql: &str, signatures: &[&str]) -> Result<String> {
    apply_event_signature_ctes(sql, signatures, EventCteDialect::Tiered)
}

#[derive(Clone, Copy)]
enum EventCteDialect {
    Postgres,
    ClickHouse,
    /// PostgreSQL executing over `tiered.*` views (ClickHouse text
    /// representation, PostgreSQL syntax and functions).
    Tiered,
}

impl EventCteDialect {
    fn parser_dialect(self) -> Box<dyn Dialect> {
        match self {
            Self::Postgres | Self::Tiered => Box::new(GenericDialect {}),
            Self::ClickHouse => Box::new(ClickHouseDialect {}),
        }
    }
}

fn apply_event_signature_ctes(
    sql: &str,
    signatures: &[&str],
    dialect: EventCteDialect,
) -> Result<String> {
    if signatures.is_empty() {
        return Ok(sql.to_string());
    }

    check_event_signature_limits(sql, signatures)?;

    let sigs: Vec<EventSignature> = signatures
        .iter()
        .map(|s| EventSignature::parse(s))
        .collect::<Result<_>>()?;

    let mut event_names = HashSet::new();
    for sig in &sigs {
        if !event_names.insert(sig.name.to_lowercase()) {
            return Err(anyhow!(
                "Duplicate event signature name '{}' is not allowed",
                sig.name
            ));
        }
    }

    let mut rewritten_sql = normalize_event_table_references(&sigs, sql);
    rewritten_sql =
        super::filters::rewrite(&rewritten_sql, &sigs, dialect.parser_dialect().as_ref());

    let table_names: Vec<&str> = sigs.iter().map(|sig| sig.name.as_str()).collect();
    let pushdowns = extract_raw_column_predicates_for_tables(
        &rewritten_sql,
        matches!(dialect, EventCteDialect::ClickHouse).then_some("logs"),
        Some(&table_names),
    );
    let ctes: Vec<String> = match dialect {
        EventCteDialect::Postgres | EventCteDialect::Tiered => {
            let columns = references(&rewritten_sql);
            sigs.iter()
                .zip(&pushdowns)
                .map(|(sig, pushdown)| {
                    let filter = columns.as_ref().and_then(|c| c.filter(&sig.name));
                    match dialect {
                        EventCteDialect::Postgres => {
                            sig.to_cte_sql_postgres_with_pushdown(filter, pushdown)
                        }
                        _ => sig.to_cte_sql_tiered_with_pushdown(filter, pushdown),
                    }
                })
                .collect()
        }
        EventCteDialect::ClickHouse => sigs
            .iter()
            .zip(&pushdowns)
            .map(|(sig, pushdown)| sig.to_cte_sql_clickhouse_with_pushdown(None, pushdown))
            .collect(),
    };

    merge_event_ctes(&rewritten_sql, &ctes, &event_names, dialect)
}

/// Rejects signature input that is too large to rewrite, before any of it is
/// parsed.
///
/// The rewrite scans the SQL once per request, so bounding the raw input
/// bounds its cost; the composed query is checked against the same limit when
/// it is validated.
pub(crate) fn check_event_signature_limits(sql: &str, signatures: &[&str]) -> Result<()> {
    if signatures.len() > MAX_EVENT_SIGNATURES {
        return Err(anyhow!(
            "Too many event signatures ({} given, max {})",
            signatures.len(),
            MAX_EVENT_SIGNATURES
        ));
    }
    let size = sql.len() + signatures.iter().map(|s| s.len()).sum::<usize>();
    if size > MAX_QUERY_LENGTH {
        return Err(anyhow!(
            "Query too large ({} bytes, max {})",
            size,
            MAX_QUERY_LENGTH
        ));
    }
    Ok(())
}

/// Rewrites every case-insensitive reference to an event name in `sql` to the
/// signature's spelling, in one pass over `sql`.
///
/// Event names are distinct ignoring case and consist of ASCII word
/// characters only, so the word-bounded matches never overlap and each
/// lowercased match is a key of `names`.
fn normalize_event_table_references(sigs: &[EventSignature], sql: &str) -> String {
    let names: HashMap<String, &str> = sigs
        .iter()
        .map(|sig| (sig.name.to_lowercase(), sig.name.as_str()))
        .collect();
    // Only replace actual relation tokens. Formatting the entire AST can
    // change string escapes; matching words also rewrites aliases and data.
    let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql)
        .or_else(|_| Parser::parse_sql(&ClickHouseDialect {}, sql))
    else {
        return sql.to_owned();
    };
    let mut edits = Vec::new();
    let _ = sqlparser::ast::visit_relations(&statements, |relation| {
        if relation.0.len() == 1
            && let Some(id) = relation.0[0].as_ident()
            && let Some(name) = names.get(&id.value.to_lowercase())
            && id.value != *name
        {
            edits.push((id.span, *name));
        }
        ControlFlow::<()>::Continue(())
    });
    // Qualifiers on unaliased event tables must follow the relation's case.
    // Keep an explicit alias (including an alias that spells an event name)
    // untouched, and do not let nested query bindings escape their scope.
    struct Qualifiers<'a> {
        names: &'a HashMap<String, &'a str>,
        scopes: Vec<HashMap<String, Option<&'a str>>>,
        edits: Vec<(sqlparser::tokenizer::Span, &'a str)>,
    }
    impl Qualifiers<'_> {
        fn mark(&mut self, id: &sqlparser::ast::Ident) {
            let key = id.value.to_ascii_lowercase();
            if let Some(Some(target)) = self.scopes.iter().rev().find_map(|scope| scope.get(&key))
                && id.value != *target
            {
                self.edits.push((id.span, *target));
            }
        }
    }
    impl Visitor for Qualifiers<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            let mut scope = HashMap::new();
            let mut selects = Vec::new();
            super::collect_set_selects(&q.body, &mut selects);
            for select in &selects {
                for from in &select.from {
                    for table in std::iter::once(&from.relation)
                        .chain(from.joins.iter().map(|j| &j.relation))
                    {
                        match table {
                            TableFactor::Table { alias: Some(a), .. }
                            | TableFactor::Derived { alias: Some(a), .. } => {
                                scope.insert(a.name.value.to_ascii_lowercase(), None);
                            }
                            TableFactor::Table { name, .. } if name.0.len() == 1 => {
                                if let Some(id) = name.0[0].as_ident() {
                                    let key = id.value.to_ascii_lowercase();
                                    scope
                                        .entry(key.clone())
                                        .or_insert_with(|| self.names.get(&key).copied());
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            self.scopes.push(scope);
            for select in selects {
                for item in &select.projection {
                    if let SelectItem::QualifiedWildcard(
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                        _,
                    ) = item
                        && name.0.len() == 1
                        && let Some(id) = name.0[0].as_ident()
                    {
                        self.mark(id);
                    }
                }
            }
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.scopes.pop();
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if let Expr::CompoundIdentifier(ids) = e
                && ids.len() == 2
            {
                self.mark(&ids[0]);
            }
            ControlFlow::Continue(())
        }
    }
    let mut qualifiers = Qualifiers {
        names: &names,
        scopes: Vec::new(),
        edits: Vec::new(),
    };
    let _ = statements.visit(&mut qualifiers);
    edits.extend(qualifiers.edits);
    edits.sort_unstable_by_key(|(span, _)| span.start);
    let locations = edits
        .iter()
        .flat_map(|(span, _)| [span.start, span.end])
        .collect::<Vec<_>>();
    let positions = super::byte_indices_for_locations(sql, &locations);
    let mut out = String::with_capacity(sql.len());
    let mut last = 0;
    for ((_, name), pos) in edits.into_iter().zip(positions.chunks_exact(2)) {
        if let (Some(start), Some(end)) = (pos[0], pos[1])
            && start >= last
        {
            out.push_str(&sql[last..start]);
            if let Some(quote @ ('"' | '`')) = sql[start..end].chars().next() {
                out.push(quote);
                out.push_str(name);
                out.push(quote);
            } else {
                out.push_str(name);
            }
            last = end;
        }
    }
    out.push_str(&sql[last..]);
    out
}

struct UserWithInfo {
    has_with: bool,
    recursive: bool,
    cte_names: Vec<String>,
}

fn merge_event_ctes(
    sql: &str,
    ctes: &[String],
    event_names: &HashSet<String>,
    dialect: EventCteDialect,
) -> Result<String> {
    let dialect_impl = dialect.parser_dialect();
    let with_info = inspect_user_with(sql, dialect_impl.as_ref())?;
    let joined_ctes = ctes.join(", ");

    if !with_info.has_with {
        return Ok(format!("WITH {joined_ctes} {sql}"));
    }

    if with_info.recursive {
        return Err(anyhow!("Recursive CTEs are not allowed"));
    }

    for cte_name in &with_info.cte_names {
        if event_names.contains(cte_name) {
            return Err(anyhow!(
                "User CTE name '{}' conflicts with an event signature table",
                cte_name
            ));
        }
    }

    let with_end = top_level_with_end(sql, dialect_impl.as_ref())?;
    let (before_with_end, after_with) = sql.split_at(with_end);
    Ok(format!("{before_with_end} {joined_ctes},{after_with}"))
}

fn inspect_user_with(sql: &str, dialect: &dyn Dialect) -> Result<UserWithInfo> {
    let statements =
        Parser::parse_sql(dialect, sql).map_err(|e| anyhow!("SQL parse error: {e}"))?;

    if statements.is_empty() {
        return Err(anyhow!("Empty query"));
    }
    if statements.len() > 1 {
        return Err(anyhow!("Multiple statements not allowed"));
    }

    let Statement::Query(query) = &statements[0] else {
        return Err(anyhow!("Only SELECT queries are allowed"));
    };

    let Some(with) = &query.with else {
        return Ok(UserWithInfo {
            has_with: false,
            recursive: false,
            cte_names: Vec::new(),
        });
    };

    Ok(UserWithInfo {
        has_with: true,
        recursive: with.recursive,
        cte_names: with
            .cte_tables
            .iter()
            .map(|cte| cte.alias.name.value.to_lowercase())
            .collect(),
    })
}

fn top_level_with_end(sql: &str, dialect: &dyn Dialect) -> Result<usize> {
    let mut tokenizer = Tokenizer::new(dialect, sql);
    let tokens = tokenizer
        .tokenize_with_location()
        .map_err(|e| anyhow!("SQL tokenization error: {e}"))?;

    for token in tokens {
        match token.token {
            Token::Whitespace(_) => {}
            Token::Word(word)
                if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("WITH") =>
            {
                return byte_index_for_location(sql, token.span.end)
                    .ok_or_else(|| anyhow!("Failed to locate WITH clause"));
            }
            _ => break,
        }
    }

    Err(anyhow!("Failed to locate WITH clause"))
}

pub(crate) fn byte_index_for_location(sql: &str, location: Location) -> Option<usize> {
    if location.line == 0 || location.column == 0 {
        return None;
    }

    let mut line = 1;
    let mut column = 1;
    for (idx, ch) in sql.char_indices() {
        if line == location.line && column == location.column {
            return Some(idx);
        }

        if ch == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }

    if line == location.line && column == location.column {
        Some(sql.len())
    } else {
        None
    }
}

#[derive(Default)]
struct References {
    columns: HashSet<String>,
    expanded: HashSet<String>,
}

impl References {
    fn filter(&self, event: &str) -> Option<&HashSet<String>> {
        (!self.expanded.contains(&event.to_lowercase())).then_some(&self.columns)
    }
}

// Bind projection stars to their SELECT's inputs. A derived table's own
// projection is visited separately. Unknown join shapes disable pruning.
impl Visitor for References {
    type Break = ();
    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let mut selects = Vec::new();
        super::collect_set_selects(&query.body, &mut selects);
        for select in selects {
            let mut all = false;
            let mut aliases = HashSet::new();
            for item in &select.projection {
                match item {
                    SelectItem::Wildcard(_) => all = true,
                    SelectItem::QualifiedWildcard(
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                        _,
                    ) => {
                        let Some(id) = name.0.last().and_then(|n| n.as_ident()) else {
                            return ControlFlow::Break(());
                        };
                        aliases.insert(id.value.to_lowercase());
                    }
                    SelectItem::QualifiedWildcard(..) => return ControlFlow::Break(()),
                    _ => {}
                }
            }
            if !all && aliases.is_empty() {
                continue;
            }
            for from in &select.from {
                for table in
                    std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation))
                {
                    match table {
                        TableFactor::Table { name, alias, .. } => {
                            let Some(id) = name.0.last().and_then(|n| n.as_ident()) else {
                                return ControlFlow::Break(());
                            };
                            let binding = alias.as_ref().map_or(id, |a| &a.name);
                            if all || aliases.contains(&binding.value.to_lowercase()) {
                                self.expanded.insert(id.value.to_lowercase());
                            }
                        }
                        TableFactor::Derived { .. } => {}
                        _ => return ControlFlow::Break(()),
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        extract_idents_from_expr(expr, &mut self.columns);
        ControlFlow::Continue(())
    }
}

pub fn extract_column_references(sql: &str) -> HashSet<String> {
    let mut columns = HashSet::new();
    if let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) {
        let _ = visit_expressions(&statements, |expr| {
            extract_idents_from_expr(expr, &mut columns);
            ControlFlow::<()>::Continue(())
        });
    }
    columns
}

fn references(sql: &str) -> Option<References> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let mut refs = References::default();
    statements.visit(&mut refs).is_continue().then_some(refs)
}

/// Recursively extract identifiers from an expression.
fn extract_idents_from_expr(expr: &sqlparser::ast::Expr, columns: &mut HashSet<String>) {
    match expr {
        sqlparser::ast::Expr::Identifier(ident) => {
            columns.insert(ident.value.to_lowercase());
        }
        sqlparser::ast::Expr::CompoundIdentifier(idents) => {
            // For table.column, we want the column part (last identifier)
            if let Some(last) = idents.last() {
                columns.insert(last.value.to_lowercase());
            }
            // Also add without qualification in case it's used both ways
            for ident in idents {
                columns.insert(ident.value.to_lowercase());
            }
        }
        _ => {}
    }
}

/// Extract equality filters from a SQL query.
/// Returns a map of column name -> value for simple equality comparisons.
pub fn extract_equality_filters(sql: &str) -> HashMap<String, String> {
    let mut filters = HashMap::new();

    let dialect = GenericDialect {};
    let Ok(statements) = Parser::parse_sql(&dialect, sql) else {
        return filters;
    };

    for stmt in &statements {
        let _ = visit_expressions(stmt, |expr| {
            extract_eq_from_expr(expr, &mut filters);
            ControlFlow::<()>::Continue(())
        });
    }

    filters
}

/// Extract equality comparisons from an expression.
fn extract_eq_from_expr(expr: &Expr, filters: &mut HashMap<String, String>) {
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = expr
    {
        // Check for column = literal patterns
        if let Some((col, val)) = extract_col_eq_literal(left, right) {
            filters.insert(col.to_lowercase(), val);
        } else if let Some((col, val)) = extract_col_eq_literal(right, left) {
            filters.insert(col.to_lowercase(), val);
        }
    }
}

/// Try to extract column = 'literal' pattern
fn extract_col_eq_literal(col_expr: &Expr, val_expr: &Expr) -> Option<(String, String)> {
    let col_name = match col_expr {
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(idents) => idents.last()?.value.clone(),
        _ => return None,
    };

    let value = match val_expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => s.clone(),
            Value::Number(n, _) => n.clone(),
            _ => return None,
        },
        _ => return None,
    };

    Some((col_name, value))
}

/// Encode a hex address string to 32-byte ABI-encoded format for topic comparison.
/// Input: "0xdAC17F958D2ee523a2206206994597C13D831ec7" (40 hex chars)
/// Output: "000000000000000000000000dac17f958d2ee523a2206206994597c13d831ec7" (64 hex chars)
pub fn encode_address_for_topic(addr: &str) -> Option<String> {
    let addr = addr.strip_prefix("0x").unwrap_or(addr);
    if addr.len() != 40 {
        return None;
    }
    // Validate it's valid hex
    if !addr.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    // Left-pad with 24 zeros (12 bytes) to make 32 bytes total
    Some(format!("000000000000000000000000{}", addr.to_lowercase()))
}

/// Encode a uint256 value to 32-byte ABI-encoded format for topic/data comparison.
/// Input: "1000000" or decimal number
/// Output: 64 hex chars, big-endian
pub fn encode_uint256_for_topic(value: &str) -> Option<String> {
    let n: u128 = value.parse().ok()?;
    Some(format!("{:064x}", n))
}

/// Extract GROUP BY column names from a SQL query.
pub fn extract_group_by_columns(sql: &str) -> HashSet<String> {
    let mut columns = HashSet::new();

    let dialect = GenericDialect {};
    let Ok(statements) = Parser::parse_sql(&dialect, sql) else {
        return columns;
    };

    for stmt in &statements {
        if let sqlparser::ast::Statement::Query(query) = stmt {
            extract_group_by_from_query(query, &mut columns);
        }
    }

    columns
}

/// Extract GROUP BY columns from a query.
fn extract_group_by_from_query(query: &sqlparser::ast::Query, columns: &mut HashSet<String>) {
    if let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() {
        if let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
            for expr in exprs {
                extract_ident_from_expr(expr, columns);
            }
        }
    }
}

/// Extract ORDER BY column names from a SQL query.
pub fn extract_order_by_columns(sql: &str) -> HashSet<String> {
    let mut columns = HashSet::new();

    let dialect = GenericDialect {};
    let Ok(statements) = Parser::parse_sql(&dialect, sql) else {
        return columns;
    };

    for stmt in &statements {
        if let sqlparser::ast::Statement::Query(query) = stmt {
            if let Some(order_by) = &query.order_by {
                if let sqlparser::ast::OrderByKind::Expressions(exprs) = &order_by.kind {
                    for expr in exprs {
                        extract_ident_from_expr(&expr.expr, &mut columns);
                    }
                }
            }
        }
    }

    columns
}

/// Extract identifier from an expression.
fn extract_ident_from_expr(expr: &Expr, columns: &mut HashSet<String>) {
    match expr {
        Expr::Identifier(ident) => {
            columns.insert(ident.value.to_lowercase());
        }
        Expr::CompoundIdentifier(idents) => {
            if let Some(last) = idents.last() {
                columns.insert(last.value.to_lowercase());
            }
        }
        _ => {}
    }
}

/// Extract required WHERE conjuncts on raw `logs` columns from a single table reference.
///
/// Returns SQL fragments like `block_num >= 100`, `address = '0x...'` etc.
/// Only extracts simple comparisons (=, >=, <=, >, <) and IN lists on known
/// raw columns. Decoded event columns are NOT extracted.
pub fn extract_raw_column_predicates(sql: &str) -> Vec<String> {
    extract_raw_column_predicates_with_qualifier(sql, None)
}

fn extract_raw_column_predicates_with_qualifier(sql: &str, qualifier: Option<&str>) -> Vec<String> {
    extract_raw_column_predicates_for_tables(sql, qualifier, None)
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// Extracts the raw-column predicates of each table in `tables` from one
/// parse of `sql`, in the order of `tables`. With `None`, a single entry
/// covers every table name.
fn extract_raw_column_predicates_for_tables(
    sql: &str,
    qualifier: Option<&str>,
    tables: Option<&[&str]>,
) -> Vec<Vec<String>> {
    let count = tables.map_or(1, <[_]>::len);
    let dialect = GenericDialect {};
    let Ok(statements) = Parser::parse_sql(&dialect, sql) else {
        return vec![Vec::new(); count];
    };
    let mut visitor = RawPredicateVisitor {
        qualifier,
        tables,
        scans: (0..count).map(|_| TableScan::default()).collect(),
    };
    let _ = statements.visit(&mut visitor);
    visitor
        .scans
        .into_iter()
        // A shared CTE cannot be restricted by just one of its consumers.
        .map(|scan| {
            if scan.references == 1 {
                scan.predicates
            } else {
                Vec::new()
            }
        })
        .collect()
}

struct RawPredicateVisitor<'a> {
    qualifier: Option<&'a str>,
    tables: Option<&'a [&'a str]>,
    /// One entry per table in `tables`, or a single entry without it.
    scans: Vec<TableScan>,
}

#[derive(Default)]
struct TableScan {
    predicates: Vec<String>,
    references: usize,
}

impl RawPredicateVisitor<'_> {
    /// Index into `scans` of the table that `factor` references, if any.
    fn matches(&self, factor: &TableFactor) -> Option<usize> {
        let TableFactor::Table { name, .. } = factor else {
            return None;
        };
        let [part] = name.0.as_slice() else {
            return None;
        };
        let name = part.as_ident()?;
        match self.tables {
            None => Some(0),
            Some(tables) => tables
                .iter()
                .position(|table| name.value.eq_ignore_ascii_case(table)),
        }
    }

    fn collect(&mut self, body: &SetExpr) {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                self.collect(left);
                self.collect(right);
            }
            SetExpr::Select(select) => {
                let [source] = select.from.as_slice() else {
                    return;
                };
                let TableFactor::Table { alias, args, .. } = &source.relation else {
                    return;
                };
                let Some(scan) = self.matches(&source.relation) else {
                    return;
                };
                // Joins and output aliases can change which column an unqualified name denotes.
                if !source.joins.is_empty()
                    || args.is_some()
                    || alias
                        .as_ref()
                        .is_some_and(|alias| !alias.columns.is_empty())
                    || select.projection.iter().any(|item| {
                        matches!(item,
                        SelectItem::ExprWithAlias { alias, .. }
                            if RAW_PUSHDOWN_COLUMNS.contains(&alias.value.to_lowercase().as_str()))
                    })
                {
                    return;
                }
                if let Some(selection) = &select.selection {
                    self.collect_conjuncts(scan, selection);
                }
            }
            // Nested queries are visited independently by the AST visitor.
            _ => {}
        }
    }

    fn collect_conjuncts(&mut self, scan: usize, expr: &Expr) {
        match expr {
            Expr::Nested(expr) => self.collect_conjuncts(scan, expr),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                self.collect_conjuncts(scan, left);
                self.collect_conjuncts(scan, right);
            }
            // Never descend into OR, NOT, functions, or subqueries: their children need not hold.
            _ => extract_raw_predicate(expr, &mut self.scans[scan].predicates, self.qualifier),
        }
    }
}

impl Visitor for RawPredicateVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        self.collect(&query.body);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if let Some(scan) = self.matches(factor) {
            self.scans[scan].references += 1;
        }
        ControlFlow::Continue(())
    }
}

/// Extract a single raw-column predicate from an expression.
fn extract_raw_predicate(expr: &Expr, predicates: &mut Vec<String>, qualifier: Option<&str>) {
    match expr {
        // col op literal  or  literal op col
        Expr::BinaryOp { left, op, right } => {
            let valid_ops = [
                BinaryOperator::Eq,
                BinaryOperator::GtEq,
                BinaryOperator::LtEq,
                BinaryOperator::Gt,
                BinaryOperator::Lt,
            ];
            if !valid_ops.contains(op) {
                return;
            }

            if let Some(pred) = try_raw_comparison(left, op, right, qualifier) {
                predicates.push(pred);
            } else if let Some(pred) = try_raw_comparison_reversed(left, op, right, qualifier) {
                predicates.push(pred);
            }
        }
        // col IN (literal, literal, ...)
        Expr::InList {
            expr: list_expr,
            list,
            negated,
        } => {
            if *negated {
                return;
            }
            let col_name = match list_expr.as_ref() {
                Expr::Identifier(ident) => ident.value.to_lowercase(),
                _ => return,
            };
            if !RAW_PUSHDOWN_COLUMNS.contains(&col_name.as_str()) {
                return;
            }
            let mut values = Vec::new();
            for item in list {
                if let Expr::Value(v) = item {
                    match &v.value {
                        Value::SingleQuotedString(s) => match pushdown_string_literal(s) {
                            Some(literal) => values.push(literal),
                            None => return,
                        },
                        Value::Number(n, _) => values.push(n.clone()),
                        _ => return,
                    }
                } else {
                    return;
                }
            }
            if !values.is_empty() {
                let column = qualify_raw_column(&col_name, qualifier);
                predicates.push(format!("{column} IN ({})", values.join(", ")));
            }
        }
        _ => {}
    }
}

/// Try to extract `column op literal` where column is a raw logs column.
fn try_raw_comparison(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    qualifier: Option<&str>,
) -> Option<String> {
    let col_name = match left {
        Expr::Identifier(ident) => ident.value.to_lowercase(),
        _ => return None,
    };
    if !RAW_PUSHDOWN_COLUMNS.contains(&col_name.as_str()) {
        return None;
    }
    let value = expr_to_sql_literal(right)?;
    let op_str = binary_op_to_str(op)?;
    let column = qualify_raw_column(&col_name, qualifier);
    Some(format!("{column} {op_str} {value}"))
}

/// Try to extract `literal op column` (reversed) where column is a raw logs column.
fn try_raw_comparison_reversed(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    qualifier: Option<&str>,
) -> Option<String> {
    let col_name = match right {
        Expr::Identifier(ident) => ident.value.to_lowercase(),
        _ => return None,
    };
    if !RAW_PUSHDOWN_COLUMNS.contains(&col_name.as_str()) {
        return None;
    }
    let value = expr_to_sql_literal(left)?;
    // Flip the operator: 5 >= col  →  col <= 5
    let flipped_op = match op {
        BinaryOperator::Gt => BinaryOperator::Lt,
        BinaryOperator::Lt => BinaryOperator::Gt,
        BinaryOperator::GtEq => BinaryOperator::LtEq,
        BinaryOperator::LtEq => BinaryOperator::GtEq,
        BinaryOperator::Eq => BinaryOperator::Eq,
        _ => return None,
    };
    let op_str = binary_op_to_str(&flipped_op)?;
    let column = qualify_raw_column(&col_name, qualifier);
    Some(format!("{column} {op_str} {value}"))
}

fn qualify_raw_column(column: &str, qualifier: Option<&str>) -> String {
    qualifier.map_or_else(
        || column.to_string(),
        |qualifier| format!("{qualifier}.{column}"),
    )
}

/// Quote a parsed string value for a pushed-down predicate. The parser has
/// already decoded doubled quotes, so they are doubled again. Values with a
/// backslash are not pushed down: ClickHouse reads a backslash in a string
/// literal as an escape and PostgreSQL does not, so no single spelling means
/// the same value on every engine. The caller's own predicate still applies.
fn pushdown_string_literal(s: &str) -> Option<String> {
    if s.contains('\\') {
        return None;
    }
    Some(format!("'{}'", s.replace('\'', "''")))
}

fn expr_to_sql_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => pushdown_string_literal(s),
            Value::Number(n, _) => Some(n.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn binary_op_to_str(op: &BinaryOperator) -> Option<&'static str> {
    match op {
        BinaryOperator::Eq => Some("="),
        BinaryOperator::Gt => Some(">"),
        BinaryOperator::Lt => Some("<"),
        BinaryOperator::GtEq => Some(">="),
        BinaryOperator::LtEq => Some("<="),
        _ => None,
    }
}

fn parse_params(params_str: &str) -> Result<Vec<AbiParam>> {
    if params_str.trim().is_empty() {
        return Ok(Vec::new());
    }

    let mut params = Vec::new();
    let mut depth = 0;
    let mut current = String::new();

    for c in params_str.chars() {
        match c {
            '(' => {
                depth += 1;
                current.push(c);
            }
            ')' => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 => {
                if !current.trim().is_empty() {
                    params.push(AbiParam::parse(current.trim())?);
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }

    if !current.trim().is_empty() {
        params.push(AbiParam::parse(current.trim())?);
    }

    Ok(params)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbiParam {
    pub name: Option<String>,
    pub ty: AbiType,
    pub indexed: bool,
}

impl AbiParam {
    pub fn parse(s: &str) -> Result<Self> {
        let parts: Vec<&str> = s.split_whitespace().collect();

        if parts.is_empty() {
            return Err(anyhow!("Empty parameter"));
        }

        let (ty_str, indexed, name) = match parts.len() {
            1 => (parts[0], false, None),
            2 => {
                if parts[1] == "indexed" {
                    (parts[0], true, None)
                } else {
                    (parts[0], false, Some(parts[1].to_string()))
                }
            }
            3 if parts[1] == "indexed" => (parts[0], true, Some(parts[2].to_string())),
            _ => return Err(anyhow!("Invalid parameter format: {s}")),
        };

        if let Some(ref n) = name
            && !is_valid_identifier(n)
        {
            return Err(anyhow!("Invalid parameter name: must be alphanumeric"));
        }

        let ty = AbiType::parse(ty_str)?;

        Ok(Self { name, ty, indexed })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AbiType {
    Address,
    Bool,
    Uint(u16),
    Int(u16),
    Bytes(Option<u8>),
    String,
    FixedArray(Box<AbiType>, usize),
    DynamicArray(Box<AbiType>),
    Tuple(Vec<AbiType>),
}

impl AbiType {
    pub fn parse(s: &str) -> Result<Self> {
        Self::parse_with_depth(s, 0)
    }

    fn parse_with_depth(s: &str, depth: usize) -> Result<Self> {
        if depth > MAX_ABI_TYPE_DEPTH {
            return Err(anyhow!(
                "ABI type nesting exceeds maximum depth of {MAX_ABI_TYPE_DEPTH}"
            ));
        }

        let s = s.trim();

        // Check array types first, before scalar parsing eats the suffix
        if let Some(inner_str) = s.strip_suffix("[]") {
            let inner = Self::parse_with_depth(inner_str, depth + 1)?;
            return Ok(AbiType::DynamicArray(Box::new(inner)));
        }

        if let Some(bracket_pos) = s.rfind('[')
            && let Some(inner_with_bracket) = s.strip_suffix(']')
        {
            let inner = Self::parse_with_depth(&s[..bracket_pos], depth + 1)?;
            let size_str = &inner_with_bracket[bracket_pos + 1..];
            let size: usize = size_str
                .parse()
                .map_err(|_| anyhow!("Invalid array size: {size_str}"))?;
            return Ok(AbiType::FixedArray(Box::new(inner), size));
        }

        if s == "address" {
            return Ok(AbiType::Address);
        }
        if s == "bool" {
            return Ok(AbiType::Bool);
        }
        if s == "string" {
            return Ok(AbiType::String);
        }
        if s == "bytes" {
            return Ok(AbiType::Bytes(None));
        }

        if let Some(rest) = s.strip_prefix("uint") {
            let bits: u16 = if rest.is_empty() {
                256
            } else {
                rest.parse().map_err(|_| anyhow!("Invalid uint size"))?
            };
            return Ok(AbiType::Uint(bits));
        }

        if let Some(rest) = s.strip_prefix("int") {
            let bits: u16 = if rest.is_empty() {
                256
            } else {
                rest.parse().map_err(|_| anyhow!("Invalid int size"))?
            };
            return Ok(AbiType::Int(bits));
        }

        if let Some(rest) = s.strip_prefix("bytes") {
            if rest.is_empty() {
                return Ok(AbiType::Bytes(None));
            }
            let size: u8 = rest
                .parse()
                .ok()
                .filter(|n| (1..=32).contains(n))
                .ok_or_else(|| anyhow!("Invalid bytes size: {rest} (must be 1-32)"))?;
            return Ok(AbiType::Bytes(Some(size)));
        }

        Err(anyhow!("Unknown ABI type: {s}"))
    }

    pub fn canonical(&self) -> String {
        match self {
            AbiType::Address => "address".to_string(),
            AbiType::Bool => "bool".to_string(),
            AbiType::Uint(bits) => format!("uint{bits}"),
            AbiType::Int(bits) => format!("int{bits}"),
            AbiType::Bytes(None) => "bytes".to_string(),
            AbiType::Bytes(Some(n)) => format!("bytes{n}"),
            AbiType::String => "string".to_string(),
            AbiType::FixedArray(inner, size) => format!("{}[{}]", inner.canonical(), size),
            AbiType::DynamicArray(inner) => format!("{}[]", inner.canonical()),
            AbiType::Tuple(types) => {
                let inner: Vec<String> = types.iter().map(|t| t.canonical()).collect();
                format!("({})", inner.join(","))
            }
        }
    }

    /// Whether the type is ABI-dynamic (encoded as an offset into the tail).
    pub fn is_dynamic(&self) -> bool {
        match self {
            AbiType::String | AbiType::Bytes(None) | AbiType::DynamicArray(_) => true,
            AbiType::FixedArray(inner, _) => inner.is_dynamic(),
            AbiType::Tuple(types) => types.iter().any(AbiType::is_dynamic),
            _ => false,
        }
    }

    /// Bytes the type occupies in the ABI head: one 32-byte word for scalars
    /// and dynamic types, the inline elements for static fixed arrays and
    /// tuples. None if the size overflows.
    pub fn head_size(&self) -> Option<usize> {
        if self.is_dynamic() {
            return Some(32);
        }
        match self {
            AbiType::FixedArray(inner, size) => inner.head_size()?.checked_mul(*size),
            AbiType::Tuple(types) => types
                .iter()
                .try_fold(0usize, |total, ty| total.checked_add(ty.head_size()?)),
            _ => Some(32),
        }
    }

    fn head_size_or_max(&self) -> usize {
        self.head_size().unwrap_or(MAX_EVENT_DATA_HEAD_BYTES)
    }

    // PostgreSQL decode functions (bytea-based)

    pub fn topic_decode_sql_postgres(&self, topic_idx: usize) -> String {
        // topic_idx is 1-based from the signature parser, maps to topic0, topic1, etc.
        let col = format!("topic{}", topic_idx.saturating_sub(1));
        match self {
            AbiType::Address => format!("abi_address({col})"),
            AbiType::Uint(_) => format!("abi_uint({col})"),
            // intN is sign-extended to the full 32-byte word
            AbiType::Int(_) => format!("abi_int({col})"),
            AbiType::Bool => format!("abi_bool({col})"),
            // bytesN is left-aligned in its 32-byte word
            AbiType::Bytes(Some(n)) if *n < 32 => format!("substring({col} FROM 1 FOR {n})"),
            AbiType::Bytes(Some(_) | None) => col,
            _ => col,
        }
    }

    pub fn data_decode_sql_postgres(&self, offset: usize) -> String {
        let start = offset + 1;
        match self {
            AbiType::Address => format!("abi_address(substring(data FROM {start} FOR 32))"),
            AbiType::Uint(_) => {
                format!("abi_uint(substring(data FROM {start} FOR 32))")
            }
            AbiType::Int(_) => {
                format!("abi_int(substring(data FROM {start} FOR 32))")
            }
            AbiType::Bool => format!("abi_bool(substring(data FROM {start} FOR 32))"),
            AbiType::Bytes(Some(n)) => format!("substring(data FROM {start} FOR {n})"),
            AbiType::String => format!("abi_string(data, {offset})"),
            AbiType::Bytes(None) => format!("abi_bytes(data, {offset})"),
            _ => format!("substring(data FROM {start} FOR 32)"),
        }
    }

    // ClickHouse decode functions for 0x-prefixed hex data (direct-write)
    //
    // Columns are stored as '0x'-prefixed hex strings via ClickHouseSink.
    // e.g., topic1 = '0x000000000000000000000000a975ba910c2ee169956f3df99ee2ece79d3887cf'
    // We need to:
    // 1. Strip the '0x' prefix with substring(..., 3)
    // 2. Work with hex string (64 chars = 32 bytes) using substring on the hex
    // 3. unhex() only when we need actual bytes for reinterpret functions

    pub fn topic_decode_sql_clickhouse(&self, topic_idx: usize) -> String {
        // topic_idx is 1-based from the signature parser, maps to topic0, topic1, etc.
        let col = format!("topic{}", topic_idx.saturating_sub(1));
        // Strip '0x' prefix: substring(col, 3) gives us the 64-char hex string
        match self {
            // Address: last 20 bytes = last 40 hex chars, add 0x prefix
            AbiType::Address => format!("concat('0x', lower(substring({col}, 27)))"),
            // Uint: unhex the full 64 chars, reverse for big-endian, reinterpret
            AbiType::Uint(_) => {
                format!("reinterpretAsUInt256(reverse(unhex(substring({col}, 3))))")
            }
            // Int: same word read as two's complement
            AbiType::Int(_) => {
                format!("reinterpretAsInt256(reverse(unhex(substring({col}, 3))))")
            }
            // Bool: check last byte (last 2 hex chars)
            AbiType::Bool => format!("unhex(substring({col}, 67, 2)) != unhex('00')"),
            // bytesN: left-aligned first N bytes (2N hex chars); already lowercase
            AbiType::Bytes(Some(n)) if *n < 32 => {
                format!("concat('0x', substring({col}, 3, {}))", 2 * *n as usize)
            }
            AbiType::Bytes(Some(_) | None) => format!("concat('0x', substring({col}, 3))"),
            _ => format!("concat('0x', substring({col}, 3))"),
        }
    }

    pub fn data_decode_sql_clickhouse(&self, offset: usize) -> String {
        // data is stored as '0x' + hex string
        // offset is in bytes, but we're working with hex (2 chars per byte)
        // +3 to skip '0x' prefix, then offset*2 for hex position
        let hex_start = 3 + offset * 2;
        match self {
            // Address: skip first 12 bytes (24 hex chars) of 32-byte word, take 20 bytes (40 hex chars)
            AbiType::Address => {
                format!(
                    "concat('0x', lower(substring(data, {}, 40)))",
                    hex_start + 24
                )
            }
            // Uint: unhex 32 bytes (64 hex chars), reverse, reinterpret
            AbiType::Uint(_) => {
                format!("reinterpretAsUInt256(reverse(unhex(substring(data, {hex_start}, 64))))")
            }
            AbiType::Int(_) => {
                format!("reinterpretAsInt256(reverse(unhex(substring(data, {hex_start}, 64))))")
            }
            // Bool: check last byte of 32-byte word (last 2 hex chars of 64)
            AbiType::Bool => {
                format!(
                    "unhex(substring(data, {}, 2)) != unhex('00')",
                    hex_start + 62
                )
            }
            // bytesN: left-aligned first N bytes (2N hex chars), 0x-prefixed
            AbiType::Bytes(Some(n)) => {
                format!(
                    "concat('0x', lower(substring(data, {hex_start}, {})))",
                    2 * *n as usize
                )
            }
            // String: offset word → length word → UTF-8 bytes, mirroring
            // PostgreSQL's abi_string (db/functions.sql). Offsets/lengths fit
            // u64, so read each word's last 8 bytes (16 hex chars).
            AbiType::String | AbiType::Bytes(None) => {
                let off = format!(
                    "reinterpretAsUInt64(reverse(unhex(substring(data, {}, 16))))",
                    hex_start + 48
                );
                let len = format!(
                    "reinterpretAsUInt64(reverse(unhex(substring(data, 51 + 2 * {off}, 16))))"
                );
                if matches!(self, AbiType::Bytes(None)) {
                    // Check the complete words before narrowing to byte indexes.
                    let offset_word = format!(
                        "reinterpretAsUInt256(reverse(unhex(substring(data, {hex_start}, 64))))"
                    );
                    let length_word = format!(
                        "reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * {off}, 64))))"
                    );
                    format!(
                        "if(length(data) >= {} AND {offset_word} <= intDiv(length(data), 2) AND 66 + 2 * {off} <= length(data) AND {length_word} <= intDiv(length(data) - (66 + 2 * {off}), 2), concat('0x', lower(substring(data, 67 + 2 * {off}, 2 * {len}))), NULL)",
                        hex_start + 63
                    )
                } else {
                    format!("unhex(substring(data, 67 + 2 * {off}, 2 * {len}))")
                }
            }
            _ => format!("concat('0x', lower(substring(data, {hex_start}, 64)))"),
        }
    }

    // Tiered decode functions: PostgreSQL executes them, but the tiered
    // views expose '0x'-prefixed hex text (ClickHouse's representation).
    // Numeric/bool decoding round-trips text → bytea (decode) → abi_*.

    pub fn topic_decode_sql_tiered(&self, topic_idx: usize) -> String {
        // topic_idx is 1-based from the signature parser, maps to topic0, topic1, etc.
        let col = format!("topic{}", topic_idx.saturating_sub(1));
        match self {
            // Address: last 20 bytes = last 40 hex chars, keep 0x-text form
            AbiType::Address => format!("'0x' || lower(substring({col} FROM 27))"),
            AbiType::Uint(_) => {
                format!("abi_uint(decode(substring({col} FROM 3), 'hex'))")
            }
            AbiType::Int(_) => {
                format!("abi_int(decode(substring({col} FROM 3), 'hex'))")
            }
            AbiType::Bool => format!("abi_bool(decode(substring({col} FROM 3), 'hex'))"),
            // bytesN: '0x' plus the left-aligned first N bytes (2N hex chars)
            AbiType::Bytes(Some(n)) if *n < 32 => {
                format!("substring({col} FROM 1 FOR {})", 2 + 2 * *n as usize)
            }
            AbiType::Bytes(Some(_) | None) => col,
            _ => col,
        }
    }

    pub fn data_decode_sql_tiered(&self, offset: usize) -> String {
        // data is '0x' + hex text; +3 skips the prefix (1-based), bytes are
        // 2 hex chars each.
        let hex_start = 3 + offset * 2;
        match self {
            AbiType::Address => {
                format!(
                    "'0x' || lower(substring(data FROM {} FOR 40))",
                    hex_start + 24
                )
            }
            AbiType::Uint(_) => {
                format!("abi_uint(decode(substring(data FROM {hex_start} FOR 64), 'hex'))")
            }
            AbiType::Int(_) => {
                format!("abi_int(decode(substring(data FROM {hex_start} FOR 64), 'hex'))")
            }
            AbiType::Bool => {
                format!("abi_bool(decode(substring(data FROM {hex_start} FOR 64), 'hex'))")
            }
            AbiType::Bytes(Some(n)) => {
                format!(
                    "'0x' || lower(substring(data FROM {hex_start} FOR {}))",
                    2 * *n as usize
                )
            }
            AbiType::String => {
                format!("abi_string(decode(substring(data FROM 3), 'hex'), {offset})")
            }
            AbiType::Bytes(None) => {
                format!(
                    "'0x' || encode(abi_bytes(decode(substring(data FROM 3), 'hex'), {offset}), 'hex')"
                )
            }
            _ => format!("'0x' || lower(substring(data FROM {hex_start} FOR 64))"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::validate_query;
    use insta::assert_snapshot;

    // ========================================================================
    // EventSignature Parsing Tests
    // ========================================================================

    #[test]
    fn test_parse_transfer_signature() {
        let sig = EventSignature::parse("Transfer(address,address,uint256)").unwrap();
        assert_eq!(sig.name, "Transfer");
        assert_eq!(sig.params.len(), 3);
        assert_eq!(sig.params[0].ty, AbiType::Address);
        assert_eq!(sig.params[1].ty, AbiType::Address);
        assert_eq!(sig.params[2].ty, AbiType::Uint(256));
        assert!(sig.topic0_hex().starts_with("ddf252ad"));
    }

    #[test]
    fn test_parse_approval_signature() {
        let sig = EventSignature::parse("Approval(address,address,uint256)").unwrap();
        assert_eq!(sig.name, "Approval");
        assert!(sig.topic0_hex().starts_with("8c5be1e5"));
    }

    #[test]
    fn test_parse_indexed_params() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_eq!(sig.name, "Transfer");
        assert_eq!(sig.params.len(), 3);
        assert!(sig.params[0].indexed);
        assert_eq!(sig.params[0].name.as_deref(), Some("from"));
        assert!(sig.params[1].indexed);
        assert_eq!(sig.params[1].name.as_deref(), Some("to"));
        assert!(!sig.params[2].indexed);
        assert_eq!(sig.params[2].name.as_deref(), Some("value"));
        assert!(sig.topic0_hex().starts_with("ddf252ad"));
    }

    #[test]
    fn test_parse_signature_rejects_excessive_array_nesting() {
        let ty = format!("uint256{}", "[]".repeat(MAX_ABI_TYPE_DEPTH + 1));
        let err = EventSignature::parse(&format!("Nested({ty})")).unwrap_err();
        assert!(err.to_string().contains("ABI type nesting exceeds"));
    }

    #[test]
    fn test_parse_signature_allows_bounded_array_nesting() {
        let ty = format!("uint256{}", "[]".repeat(MAX_ABI_TYPE_DEPTH));
        let sig = EventSignature::parse(&format!("Nested({ty})")).unwrap();
        assert_eq!(sig.params.len(), 1);
    }

    #[test]
    fn test_parse_empty_params() {
        let sig = EventSignature::parse("Paused()").unwrap();
        assert_eq!(sig.name, "Paused");
        assert_eq!(sig.params, vec![]);
    }

    #[test]
    fn test_apply_event_cte_to_plain_postgres_select() {
        let sql = apply_event_signature_ctes_postgres(
            r#"SELECT "from", "value" FROM Transfer LIMIT 5"#,
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap();

        assert!(sql.starts_with("WITH Transfer AS ("));
        assert_eq!(sql.matches("WITH ").count(), 1);
        assert!(sql.contains(r#"SELECT "from", "value" FROM Transfer LIMIT 5"#));
    }

    #[test]
    fn test_apply_event_cte_merges_with_user_postgres_cte() {
        let sql = apply_event_signature_ctes_postgres(
            r#"WITH filtered AS (SELECT * FROM transfer WHERE "value" > 1000) SELECT * FROM filtered"#,
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap();

        assert!(sql.starts_with("WITH Transfer AS ("));
        assert_eq!(sql.matches("WITH ").count(), 1);
        let event_pos = sql.find("Transfer AS").unwrap();
        let user_pos = sql.find("filtered AS").unwrap();
        assert!(
            event_pos < user_pos,
            "event CTE should be defined first: {sql}"
        );
        assert!(sql.contains("FROM Transfer WHERE"));
        validate_query(&sql).expect("merged Postgres CTE SQL should validate");
    }

    #[test]
    fn test_apply_event_cte_merges_multiple_signatures_with_user_cte() {
        let sql = apply_event_signature_ctes_clickhouse(
            r#"WITH recent AS (SELECT * FROM Transfer WHERE block_num > 10) SELECT * FROM recent"#,
            &[
                "Transfer(address indexed from, address indexed to, uint256 value)",
                "Approval(address indexed owner, address indexed spender, uint256 value)",
            ],
        )
        .unwrap();

        assert!(sql.starts_with("WITH Transfer AS ("));
        assert!(sql.contains("), Approval AS ("));
        assert!(sql.contains("), recent AS ("));
        assert_eq!(sql.matches("WITH ").count(), 1);
    }

    #[test]
    fn test_apply_event_cte_rejects_duplicate_signature_names() {
        let err = apply_event_signature_ctes_postgres(
            "SELECT * FROM Transfer",
            &[
                "Transfer(address indexed from)",
                "Transfer(address indexed to)",
            ],
        )
        .unwrap_err();

        assert!(err.to_string().contains("Duplicate event signature name"));
    }

    #[test]
    fn test_apply_event_cte_rejects_user_cte_collision() {
        let err = apply_event_signature_ctes_postgres(
            "WITH Transfer AS (SELECT * FROM logs) SELECT * FROM Transfer",
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap_err();

        assert!(err.to_string().contains("conflicts"));
    }

    #[test]
    fn test_apply_event_cte_rejects_recursive_cte() {
        let err = apply_event_signature_ctes_postgres(
            "WITH RECURSIVE r AS (SELECT * FROM Transfer) SELECT * FROM r",
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap_err();

        assert!(err.to_string().contains("Recursive CTEs"));
    }

    #[test]
    fn test_apply_event_cte_rejects_too_many_signatures() {
        let signatures: Vec<String> = (0..=MAX_EVENT_SIGNATURES)
            .map(|i| format!("Evt{i}(uint256 value)"))
            .collect();
        let signatures: Vec<&str> = signatures.iter().map(String::as_str).collect();

        let err =
            apply_event_signature_ctes_postgres("SELECT * FROM Evt0", &signatures).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Too many event signatures (17 given, max 16)"
        );

        apply_event_signature_ctes_postgres(
            "SELECT * FROM Evt0",
            &signatures[..MAX_EVENT_SIGNATURES],
        )
        .unwrap();
    }

    #[test]
    fn test_apply_event_cte_rejects_oversized_input_before_parsing_signatures() {
        // The signature is invalid: a parse error would mean it was parsed.
        let sql = format!("SELECT * FROM Evt{}", " ".repeat(MAX_QUERY_LENGTH));
        let err = apply_event_signature_ctes_postgres(&sql, &["not a signature"]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Query too large ({} bytes, max {MAX_QUERY_LENGTH})",
                sql.len() + "not a signature".len()
            )
        );
    }

    #[test]
    fn test_apply_event_cte_counts_signature_bytes_towards_size_limit() {
        let signature = "Evt(uint256 value)";
        let prefix = "SELECT * FROM Evt";
        let limit_sql = format!(
            "{prefix}{}",
            " ".repeat(MAX_QUERY_LENGTH - signature.len() - prefix.len())
        );
        apply_event_signature_ctes_postgres(&limit_sql, &[signature]).unwrap();

        let err = apply_event_signature_ctes_postgres(&format!("{limit_sql} "), &[signature])
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Query too large ({} bytes, max {MAX_QUERY_LENGTH})",
                MAX_QUERY_LENGTH + 1
            )
        );
    }

    #[test]
    fn test_apply_event_cte_normalizes_every_event_name_in_one_pass() {
        let sql = apply_event_signature_ctes_clickhouse(
            "SELECT deposited, redeemeds FROM DEPOSITED JOIN redeemed ON true",
            &["Deposited(uint256 assets)", "Redeemed(uint256 assets)"],
        )
        .unwrap();
        assert!(
            sql.ends_with("SELECT deposited, redeemeds FROM Deposited JOIN Redeemed ON true"),
            "{sql}"
        );
    }

    #[test]
    fn mixed_case_event_qualifiers() {
        let sig = EventSignature::parse("Transfer(address owner)").unwrap();
        for (sql, expected) in [
            (
                r#"SELECT "transfer".owner FROM "transfer""#,
                r#"SELECT "Transfer".owner FROM "Transfer""#,
            ),
            (
                "SELECT transfer.owner, transfer.* FROM transfer",
                "SELECT Transfer.owner, Transfer.* FROM Transfer",
            ),
            (
                "SELECT transfer.owner FROM transfer AS transfer",
                "SELECT transfer.owner FROM Transfer AS transfer",
            ),
            (
                "SELECT transfer.owner FROM transfer WHERE EXISTS (SELECT transfer.num FROM blocks AS transfer)",
                "SELECT Transfer.owner FROM Transfer WHERE EXISTS (SELECT transfer.num FROM blocks AS transfer)",
            ),
        ] {
            assert_eq!(sig.normalize_table_references(sql), expected);
        }
    }

    #[test]
    fn unrelated_stars_do_not_expand_large_events() {
        let fields = (0..1400)
            .map(|i| format!("uint256 field{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sig = format!("Big({fields})");
        for rewrite in [
            apply_event_signature_ctes_postgres,
            apply_event_signature_ctes_tiered,
        ] {
            for sql in [
                "SELECT b.*, e.field0 FROM Big e JOIN blocks b ON e.block_num=b.num",
                "SELECT field0 FROM Big WHERE EXISTS (SELECT * FROM blocks)",
                "SELECT b.*, e.field0 FROM Big e JOIN Small b ON e.block_num=b.block_num",
            ] {
                let result = rewrite(sql, &[&sig, "Small(uint256 value)"]).unwrap();
                assert!(result.len() < MAX_QUERY_LENGTH);
                assert!(result.contains("AS \"field0\""));
                assert!(!result.contains("field1399"));
                if sql.contains("JOIN Small") {
                    assert!(result.contains("AS \"value\""));
                }
            }
        }
    }

    #[test]
    fn event_projection_and_join_scope() {
        let one = "One(address indexed owner,uint256 amount)";
        let two = "Two(uint256 indexed id,address indexed owner,uint256 amount)";
        let sql = r#"SELECT a.*, 'one' AS two FROM one a JOIN two b ON a.owner=b.owner WHERE b.owner='0x1111111111111111111111111111111111111111'"#;
        for sigs in [[one, two], [two, one]] {
            let result = apply_event_signature_ctes_postgres(sql, &sigs).unwrap();
            assert!(
                result.ends_with(
                    &sql.replace("FROM one", "FROM One")
                        .replace("JOIN two", "JOIN Two")
                ),
                "{result}"
            );
            assert!(result.contains("amount"));
        }
    }

    #[test]
    fn test_apply_event_cte_pushes_down_each_event_table_independently() {
        let deposited = EventSignature::parse("Deposited(uint256 assets)").unwrap();
        let redeemed = EventSignature::parse("Redeemed(uint256 assets)").unwrap();
        let signatures = ["Deposited(uint256 assets)", "Redeemed(uint256 assets)"];

        // Each event table is scanned once, so each keeps its own predicates.
        let query = "SELECT * FROM Deposited WHERE block_num > 100 \
                     UNION ALL SELECT * FROM Redeemed WHERE block_num < 50";
        assert_eq!(
            apply_event_signature_ctes_clickhouse(
                &query
                    .replace("Deposited", "deposited")
                    .replace("Redeemed", "REDEEMED"),
                &signatures
            )
            .unwrap(),
            format!(
                "WITH {}, {} {query}",
                deposited
                    .to_cte_sql_clickhouse_with_pushdown(None, &["logs.block_num > 100".into()]),
                redeemed.to_cte_sql_clickhouse_with_pushdown(None, &["logs.block_num < 50".into()]),
            )
        );

        // A table referenced twice is shared by its consumers, so only the
        // table scanned once is restricted.
        let query = "SELECT * FROM Deposited WHERE block_num > 100 \
                     UNION ALL SELECT * FROM Deposited WHERE block_num < 50 \
                     UNION ALL SELECT * FROM Redeemed WHERE block_num < 7";
        assert_eq!(
            apply_event_signature_ctes_clickhouse(query, &signatures).unwrap(),
            format!(
                "WITH {}, {} {query}",
                deposited.to_cte_sql_clickhouse_with_pushdown(None, &[]),
                redeemed.to_cte_sql_clickhouse_with_pushdown(None, &["logs.block_num < 7".into()]),
            )
        );
    }

    #[test]
    fn test_cte_generation_postgres() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_parse_bytes32() {
        let sig = EventSignature::parse("SomeEvent(bytes32)").unwrap();
        assert_eq!(sig.params[0].ty, AbiType::Bytes(Some(32)));
    }

    #[test]
    fn test_parse_dynamic_bytes() {
        let sig = EventSignature::parse("SomeEvent(bytes)").unwrap();
        assert_eq!(sig.params[0].ty, AbiType::Bytes(None));
    }

    #[test]
    fn test_parse_fixed_bytes_width_bounds() {
        assert_eq!(AbiType::parse("bytes1").unwrap(), AbiType::Bytes(Some(1)));
        assert_eq!(AbiType::parse("bytes32").unwrap(), AbiType::Bytes(Some(32)));
        for ty in ["bytes0", "bytes33", "bytes255", "bytes256"] {
            assert!(AbiType::parse(ty).is_err(), "{ty} should be rejected");
        }
    }

    #[test]
    fn test_fixed_bytes_decode_returns_declared_width() {
        let b4 = AbiType::Bytes(Some(4));
        assert_eq!(
            b4.topic_decode_sql_postgres(2),
            "substring(topic1 FROM 1 FOR 4)"
        );
        assert_eq!(
            b4.data_decode_sql_postgres(32),
            "substring(data FROM 33 FOR 4)"
        );
        assert_eq!(
            b4.topic_decode_sql_clickhouse(2),
            "concat('0x', substring(topic1, 3, 8))"
        );
        assert_eq!(
            b4.data_decode_sql_clickhouse(32),
            "concat('0x', lower(substring(data, 67, 8)))"
        );
        assert_eq!(
            b4.topic_decode_sql_tiered(2),
            "substring(topic1 FROM 1 FOR 10)"
        );
        assert_eq!(
            b4.data_decode_sql_tiered(32),
            "'0x' || lower(substring(data FROM 67 FOR 8))"
        );

        // bytes32 is the whole word; indexed dynamic bytes is a keccak hash.
        for ty in [AbiType::Bytes(Some(32)), AbiType::Bytes(None)] {
            assert_eq!(ty.topic_decode_sql_postgres(2), "topic1");
            assert_eq!(
                ty.topic_decode_sql_clickhouse(2),
                "concat('0x', substring(topic1, 3))"
            );
            assert_eq!(ty.topic_decode_sql_tiered(2), "topic1");
        }
        let b32 = AbiType::Bytes(Some(32));
        assert_eq!(
            b32.data_decode_sql_postgres(0),
            "substring(data FROM 1 FOR 32)"
        );
        assert_eq!(
            b32.data_decode_sql_clickhouse(0),
            "concat('0x', lower(substring(data, 3, 64)))"
        );
        assert_eq!(
            b32.data_decode_sql_tiered(0),
            "'0x' || lower(substring(data FROM 3 FOR 64))"
        );
    }

    #[test]
    fn test_parse_array_types() {
        let sig = EventSignature::parse(
            "TransferBatch(address indexed operator, address indexed from, address indexed to, uint256[] ids, uint256[] values)",
        )
        .unwrap();
        assert_eq!(sig.name, "TransferBatch");
        assert_eq!(sig.params.len(), 5);
        assert_eq!(
            sig.params[3].ty,
            AbiType::DynamicArray(Box::new(AbiType::Uint(256)))
        );
        assert_eq!(sig.params[3].name.as_deref(), Some("ids"));
        assert_eq!(
            sig.params[4].ty,
            AbiType::DynamicArray(Box::new(AbiType::Uint(256)))
        );
        // ERC-1155 TransferBatch topic0
        assert!(sig.topic0_hex().starts_with("4a39dc06"));
    }

    #[test]
    fn test_parse_fixed_array_type() {
        let sig = EventSignature::parse("SomeEvent(uint256[3])").unwrap();
        assert_eq!(
            sig.params[0].ty,
            AbiType::FixedArray(Box::new(AbiType::Uint(256)), 3)
        );
    }

    #[test]
    fn test_canonical_signature() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let canonical = EventSignature::canonical_signature(&sig.name, &sig.params);
        assert_eq!(canonical, "Transfer(address,address,uint256)");
    }

    #[test]
    fn test_cte_generation_clickhouse() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_extract_column_references() {
        let cols =
            extract_column_references("SELECT \"to\", COUNT(*) FROM transfer GROUP BY \"to\"");
        assert!(cols.contains("to"));

        let cols = extract_column_references("SELECT value, SUM(amount) FROM t WHERE x > 5");
        assert!(cols.contains("value"));
        assert!(cols.contains("amount"));
        assert!(cols.contains("x"));
    }

    #[test]
    fn test_extract_column_references_compound() {
        let cols = extract_column_references("SELECT t.from, t.to FROM transfer t");
        assert!(cols.contains("from"));
        assert!(cols.contains("to"));
    }

    #[test]
    fn test_normalize_table_references() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        // lowercase -> original case
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM transfer"),
            "SELECT * FROM Transfer"
        );

        // uppercase -> original case
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM TRANSFER"),
            "SELECT * FROM Transfer"
        );

        // mixed case -> original case
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM TrAnSfEr"),
            "SELECT * FROM Transfer"
        );

        // multiple occurrences
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM transfer UNION SELECT * FROM TRANSFER"),
            "SELECT * FROM Transfer UNION SELECT * FROM Transfer"
        );

        // shouldn't match partial words
        assert_eq!(
            sig.normalize_table_references("SELECT transfers FROM transfer"),
            "SELECT transfers FROM Transfer"
        );
    }

    #[test]
    fn test_normalize_table_references_query_patterns() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        // Simple SELECT
        assert_eq!(
            sig.normalize_table_references(
                "SELECT \"to\", \"value\" FROM transfer WHERE \"from\" = '0x123'"
            ),
            "SELECT \"to\", \"value\" FROM Transfer WHERE \"from\" = '0x123'"
        );

        // SELECT with alias
        assert_eq!(
            sig.normalize_table_references("SELECT t.\"to\" FROM transfer t"),
            "SELECT t.\"to\" FROM Transfer t"
        );

        // SELECT with AS alias
        assert_eq!(
            sig.normalize_table_references("SELECT t.\"to\" FROM transfer AS t"),
            "SELECT t.\"to\" FROM Transfer AS t"
        );

        // JOIN (self-join pattern)
        assert_eq!(
            sig.normalize_table_references("SELECT a.\"to\", b.\"from\" FROM transfer a JOIN transfer b ON a.\"to\" = b.\"from\""),
            "SELECT a.\"to\", b.\"from\" FROM Transfer a JOIN Transfer b ON a.\"to\" = b.\"from\""
        );

        // Subquery
        assert_eq!(
            sig.normalize_table_references(
                "SELECT * FROM (SELECT \"to\", SUM(\"value\") FROM transfer GROUP BY \"to\") sub"
            ),
            "SELECT * FROM (SELECT \"to\", SUM(\"value\") FROM Transfer GROUP BY \"to\") sub"
        );

        // UNION ALL
        assert_eq!(
            sig.normalize_table_references("SELECT \"to\" as addr, \"value\" FROM transfer UNION ALL SELECT \"from\" as addr, -\"value\" FROM transfer"),
            "SELECT \"to\" as addr, \"value\" FROM Transfer UNION ALL SELECT \"from\" as addr, -\"value\" FROM Transfer"
        );

        // CTE (WITH clause) - user might write their own CTE referencing the event table
        assert_eq!(
            sig.normalize_table_references("WITH filtered AS (SELECT * FROM transfer WHERE \"value\" > 1000) SELECT * FROM filtered"),
            "WITH filtered AS (SELECT * FROM Transfer WHERE \"value\" > 1000) SELECT * FROM filtered"
        );

        // GROUP BY with aggregates
        assert_eq!(
            sig.normalize_table_references("SELECT \"to\", COUNT(*), SUM(\"value\") FROM transfer GROUP BY \"to\" HAVING COUNT(*) > 10"),
            "SELECT \"to\", COUNT(*), SUM(\"value\") FROM Transfer GROUP BY \"to\" HAVING COUNT(*) > 10"
        );

        // ORDER BY and LIMIT
        assert_eq!(
            sig.normalize_table_references(
                "SELECT * FROM transfer ORDER BY block_num DESC LIMIT 100"
            ),
            "SELECT * FROM Transfer ORDER BY block_num DESC LIMIT 100"
        );

        // Window functions
        assert_eq!(
            sig.normalize_table_references("SELECT \"to\", \"value\", ROW_NUMBER() OVER (PARTITION BY \"to\" ORDER BY block_num) FROM transfer"),
            "SELECT \"to\", \"value\", ROW_NUMBER() OVER (PARTITION BY \"to\" ORDER BY block_num) FROM Transfer"
        );

        // IN subquery
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM transfer WHERE \"to\" IN (SELECT \"from\" FROM transfer WHERE \"value\" > 1000000)"),
            "SELECT * FROM Transfer WHERE \"to\" IN (SELECT \"from\" FROM Transfer WHERE \"value\" > 1000000)"
        );

        // EXISTS subquery
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM transfer t1 WHERE EXISTS (SELECT 1 FROM transfer t2 WHERE t2.\"to\" = t1.\"from\")"),
            "SELECT * FROM Transfer t1 WHERE EXISTS (SELECT 1 FROM Transfer t2 WHERE t2.\"to\" = t1.\"from\")"
        );
    }

    #[test]
    fn test_normalize_different_event_names() {
        // Test with Approval event
        let sig = EventSignature::parse(
            "Approval(address indexed owner, address indexed spender, uint256 value)",
        )
        .unwrap();
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM approval WHERE \"owner\" = '0x123'"),
            "SELECT * FROM Approval WHERE \"owner\" = '0x123'"
        );
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM APPROVAL"),
            "SELECT * FROM Approval"
        );

        // Test with Swap event (common in DEX)
        let sig = EventSignature::parse("Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)").unwrap();
        assert_eq!(
            sig.normalize_table_references(
                "SELECT address, SUM(\"amount0In\") FROM swap GROUP BY address"
            ),
            "SELECT address, SUM(\"amount0In\") FROM Swap GROUP BY address"
        );

        // Test with lowercase event name in signature
        let sig = EventSignature::parse("mint(address indexed to, uint256 amount)").unwrap();
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM MINT"),
            "SELECT * FROM mint"
        );
        assert_eq!(
            sig.normalize_table_references("SELECT * FROM Mint"),
            "SELECT * FROM mint"
        );
    }

    #[test]
    fn test_cte_filtered_clickhouse_only_to() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let used_cols: HashSet<String> = ["to"].iter().map(|s| s.to_string()).collect();
        assert_snapshot!(sig.to_cte_sql_clickhouse_filtered(Some(&used_cols)));
    }

    #[test]
    fn test_cte_filtered_clickhouse_from_and_value() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let used_cols: HashSet<String> = ["from", "value"].iter().map(|s| s.to_string()).collect();
        assert_snapshot!(sig.to_cte_sql_clickhouse_filtered(Some(&used_cols)));
    }

    #[test]
    fn test_cte_filtered_postgres_only_value() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let used_cols: HashSet<String> = ["value"].iter().map(|s| s.to_string()).collect();
        assert_snapshot!(sig.to_cte_sql_postgres_filtered(Some(&used_cols)));
    }

    #[test]
    fn test_cte_filtered_none_includes_all() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse_filtered(None));
    }

    #[test]
    fn test_cte_filtered_preserves_offsets() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let used_cols: HashSet<String> = ["to", "value"].iter().map(|s| s.to_string()).collect();
        assert_snapshot!(sig.to_cte_sql_clickhouse_filtered(Some(&used_cols)));
    }

    // ========================================================================
    // Filter Pushdown Tests
    // ========================================================================

    #[test]
    fn test_extract_equality_filters() {
        let filters = extract_equality_filters(
            "SELECT * FROM transfer WHERE \"from\" = '0xABC123' AND value > 100",
        );
        assert_eq!(filters.get("from"), Some(&"0xABC123".to_string()));
        // value > 100 is not an equality filter
        assert!(!filters.contains_key("value"));
    }

    #[test]
    fn test_extract_equality_filters_multiple() {
        let filters = extract_equality_filters(
            "SELECT * FROM transfer WHERE \"from\" = '0xABC' AND \"to\" = '0xDEF'",
        );
        assert_eq!(filters.get("from"), Some(&"0xABC".to_string()));
        assert_eq!(filters.get("to"), Some(&"0xDEF".to_string()));
    }

    #[test]
    fn test_indexed_signed_int_uses_signed_decoder() {
        let sig = EventSignature::parse("TickSet(int24 indexed tick, int24 delta)").unwrap();
        assert!(
            sig.to_cte_sql_postgres()
                .contains(r#"abi_int(topic1) AS "tick""#)
        );
        assert!(
            sig.to_cte_sql_clickhouse()
                .contains(r#"reinterpretAsInt256(reverse(unhex(substring(topic1, 3)))) AS "tick""#)
        );
        assert!(
            sig.to_cte_sql_tiered()
                .contains(r#"abi_int(decode(substring(topic1 FROM 3), 'hex')) AS "tick""#)
        );
        let sig = EventSignature::parse("Mint(uint24 indexed id)").unwrap();
        assert!(
            sig.to_cte_sql_postgres()
                .contains(r#"abi_uint(topic1) AS "id""#)
        );
    }

    #[test]
    fn test_static_fixed_array_advances_data_offset_by_its_words() {
        let sig = EventSignature::parse("E(uint256[2] items, uint256 amount)").unwrap();
        assert!(
            sig.to_cte_sql_postgres()
                .contains(r#"abi_uint(substring(data FROM 65 FOR 32)) AS "amount""#)
        );
        assert!(sig.to_cte_sql_clickhouse().contains(
            r#"reinterpretAsUInt256(reverse(unhex(substring(data, 131, 64)))) AS "amount""#
        ));
        assert!(
            sig.to_cte_sql_tiered().contains(
                r#"abi_uint(decode(substring(data FROM 131 FOR 64), 'hex')) AS "amount""#
            )
        );

        // Nested static arrays take every inline word; dynamic element types
        // take one head word and indexed arrays none.
        let sig = EventSignature::parse(
            "E(bytes32[2][3] grid, string[2] names, uint8[4] indexed tags, address who)",
        )
        .unwrap();
        assert!(
            sig.to_cte_sql_postgres()
                .contains(r#"abi_address(substring(data FROM 225 FOR 32)) AS "who""#)
        );
    }

    #[test]
    fn test_head_size() {
        assert_eq!(AbiType::parse("uint256").unwrap().head_size(), Some(32));
        assert_eq!(AbiType::parse("string").unwrap().head_size(), Some(32));
        assert_eq!(AbiType::parse("uint8[]").unwrap().head_size(), Some(32));
        assert_eq!(AbiType::parse("address[3]").unwrap().head_size(), Some(96));
        assert_eq!(
            AbiType::parse("bytes32[2][2]").unwrap().head_size(),
            Some(128)
        );
        assert_eq!(AbiType::parse("bytes[2]").unwrap().head_size(), Some(32));
        assert_eq!(
            AbiType::parse(&format!("uint256[{}]", usize::MAX))
                .unwrap()
                .head_size(),
            None
        );
    }

    #[test]
    fn test_parse_signature_rejects_oversized_data_layout() {
        for sig in [
            format!("E(uint256[{}] items)", usize::MAX),
            "E(uint256[100000000] items)".to_string(),
        ] {
            let err = EventSignature::parse(&sig).unwrap_err();
            assert!(
                err.to_string().contains("event data layout too large"),
                "{err}"
            );
        }
        // Indexed arrays live in a topic hash, not in the data section.
        EventSignature::parse("E(uint256[100000000] indexed items)").unwrap();
    }

    #[test]
    fn test_encode_address_for_topic() {
        let encoded = encode_address_for_topic("0xdAC17F958D2ee523a2206206994597C13D831ec7");
        assert_eq!(
            encoded,
            Some("000000000000000000000000dac17f958d2ee523a2206206994597c13d831ec7".to_string())
        );
    }

    #[test]
    fn test_encode_uint256_for_topic() {
        let encoded = encode_uint256_for_topic("1000000");
        assert_eq!(
            encoded,
            Some("00000000000000000000000000000000000000000000000000000000000f4240".to_string())
        );
    }

    // ========================================================================
    // Late Decode (GROUP BY / ORDER BY) Tests
    // ========================================================================

    #[test]
    fn test_extract_group_by_columns() {
        let cols =
            extract_group_by_columns("SELECT \"to\", COUNT(*) FROM transfer GROUP BY \"to\"");
        assert!(cols.contains("to"));
    }

    #[test]
    fn test_extract_order_by_columns() {
        let cols = extract_order_by_columns("SELECT * FROM transfer ORDER BY \"from\" DESC");
        assert!(cols.contains("from"));
    }

    // ========================================================================
    // Predicate Pushdown Tests
    // ========================================================================

    #[test]
    fn test_column_mapping() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let mapping = sig.column_mapping();

        // "from" is first indexed param -> topic1
        let (col, ty, indexed) = mapping.get("from").unwrap();
        assert_eq!(col, "topic1");
        assert!(matches!(ty, AbiType::Address));
        assert!(indexed);

        // "to" is second indexed param -> topic2
        let (col, ty, indexed) = mapping.get("to").unwrap();
        assert_eq!(col, "topic2");
        assert!(matches!(ty, AbiType::Address));
        assert!(indexed);

        // "value" is not indexed -> data
        let (col, _, indexed) = mapping.get("value").unwrap();
        assert_eq!(col, "data");
        assert!(!indexed);
    }

    #[test]
    fn test_rewrite_filters_address() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let sql =
            r#"SELECT * FROM Transfer WHERE "from" = '0xdAC17F958D2ee523a2206206994597C13D831ec7'"#;
        assert_snapshot!(sig.rewrite_filters_for_pushdown(sql));
    }

    #[test]
    fn test_rewrite_filters_multiple() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let sql = r#"SELECT * FROM Transfer WHERE "from" = '0xdAC17F958D2ee523a2206206994597C13D831ec7' AND "to" = '0xa726a1CD723409074DF9108A2187cfA19899aCF8'"#;
        assert_snapshot!(sig.rewrite_filters_for_pushdown(sql));
    }

    #[test]
    fn test_rewrite_filters_non_indexed_unchanged() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();

        let sql = r#"SELECT * FROM Transfer WHERE "value" = '1000000'"#;
        let rewritten = sig.rewrite_filters_for_pushdown(sql);
        assert_eq!(sql, rewritten);
    }

    #[test]
    fn test_rewrite_filters_fixed_bytes() {
        let sig = EventSignature::parse("Fixed(bytes4 indexed tag, bytes4 value)").unwrap();

        // Short literals stay '0x…' text on PostgreSQL; the padded topic
        // form is converted to bytea and hits the topic index.
        assert_eq!(
            sig.rewrite_filters_for_pushdown(r#"SELECT * FROM Fixed WHERE "tag" = '0xCAFEBABE'"#),
            format!(
                "SELECT * FROM Fixed WHERE topic1 = '0xcafebabe{}'",
                "0".repeat(56)
            )
        );
        for sql in [
            r#"SELECT * FROM Fixed WHERE "tag" = '0xcafe'"#,
            r#"SELECT * FROM Fixed WHERE "value" = '0xdeadbeef'"#,
        ] {
            assert_eq!(sig.rewrite_filters_for_pushdown(sql), sql);
        }
    }

    // ========================================================================
    // Raw Column Predicate Pushdown Tests
    // ========================================================================

    #[test]
    fn test_reward_cursor_does_not_filter_out_incremental_deposits() {
        let query = r#"SELECT * FROM (
            SELECT block_num, tx_idx, log_idx, assets FROM Deposited
            WHERE block_num <= 200 AND (block_num > 100 OR
                (block_num = 100 AND (tx_idx > 1 OR (tx_idx = 1 AND log_idx > 5))))
            UNION ALL
            SELECT block_num, tx_idx, log_idx, amount AS assets FROM token_transfers
            WHERE block_num <= 200 AND (block_num > 100 OR
                (block_num = 100 AND (tx_idx > 1 OR (tx_idx = 1 AND log_idx > 5))))
        ) ORDER BY block_num, tx_idx, log_idx"#;
        let signature = "Deposited(address indexed caller,address indexed receiver,uint256 assets,uint256 earnShares)";
        for dialect in [
            EventCteDialect::Postgres,
            EventCteDialect::ClickHouse,
            EventCteDialect::Tiered,
        ] {
            let rewritten = apply_event_signature_ctes(query, &[signature], dialect).unwrap();
            let cte = rewritten.split(") SELECT").next().unwrap();
            assert!(!cte.contains("block_num > 100"), "{rewritten}");
            assert!(!cte.contains("block_num = 100"), "{rewritten}");
            assert!(cte.contains("block_num <= 200"), "{rewritten}");
            assert!(
                rewritten.ends_with(query),
                "cursor must remain intact: {rewritten}"
            );
        }
    }

    #[test]
    fn test_raw_pushdown_only_uses_required_where_conjuncts() {
        for query in [
            "SELECT * FROM Deposited WHERE block_num = 1 OR block_num = 2",
            "SELECT * FROM Deposited WHERE NOT (block_num = 1)",
            "SELECT block_num = 1 FROM Deposited",
            "SELECT * FROM Deposited ORDER BY block_num = 1",
            "SELECT count(*) FROM Deposited HAVING max(block_num) > 1",
        ] {
            assert!(extract_raw_column_predicates(query).is_empty(), "{query}");
        }
        assert_eq!(
            extract_raw_column_predicates(
                "SELECT * FROM Deposited WHERE (block_num <= 200 AND (block_num > 100 OR block_num = 100))"
            ),
            vec!["block_num <= 200"]
        );
    }

    #[test]
    fn test_raw_pushdown_requotes_string_literals() {
        assert_eq!(
            extract_raw_column_predicates(
                "SELECT * FROM Deposited WHERE address > ''' OR address > '''"
            ),
            vec!["address > ''' OR address > '''"]
        );
        assert_eq!(
            extract_raw_column_predicates(
                "SELECT * FROM Deposited WHERE address = 'a''b' AND tx_hash IN ('c''d', 'e')"
            ),
            vec!["address = 'a''b'", "tx_hash IN ('c''d', 'e')"]
        );
        // A backslash is an escape on ClickHouse only, so it is not pushed down.
        for query in [
            r"SELECT * FROM Deposited WHERE address = 'a\b'",
            r"SELECT * FROM Deposited WHERE address IN ('a', 'b\')",
        ] {
            assert!(extract_raw_column_predicates(query).is_empty(), "{query}");
        }

        let rewritten = apply_event_signature_ctes_postgres(
            "SELECT block_num FROM Memo WHERE address = 'a''b'",
            &["Memo()"],
        )
        .unwrap();
        assert!(rewritten.contains("AND address = 'a''b'"), "{rewritten}");
        super::super::validator::validate_query(&rewritten).unwrap();
    }

    #[test]
    fn test_raw_pushdown_does_not_cross_event_scopes() {
        let query = "SELECT * FROM Deposited WHERE block_num > 100 UNION ALL SELECT * FROM Redeemed WHERE block_num < 50";
        let rewritten = apply_event_signature_ctes_clickhouse(
            query,
            &["Deposited(uint256 assets)", "Redeemed(uint256 assets)"],
        )
        .unwrap();
        let deposit_cte = rewritten.split("Redeemed AS (").next().unwrap();
        assert!(deposit_cte.contains("logs.block_num > 100"));
        assert!(!deposit_cte.contains("logs.block_num < 50"));
        let redeem_cte = rewritten
            .split("Redeemed AS (")
            .nth(1)
            .unwrap()
            .split(") SELECT")
            .next()
            .unwrap();
        assert!(redeem_cte.contains("logs.block_num < 50"));
        assert!(!redeem_cte.contains("logs.block_num > 100"));
    }

    #[test]
    fn test_raw_pushdown_skips_shared_events_and_ambiguous_sources() {
        for query in [
            "SELECT * FROM Deposited WHERE block_num > 100 UNION ALL SELECT * FROM Deposited WHERE block_num < 50",
            "SELECT * FROM Deposited d JOIN blocks b ON d.block_num = b.num WHERE block_num > 100",
            "SELECT * FROM (SELECT block_num + 1 AS block_num FROM Deposited) d WHERE block_num > 100",
            "SELECT assets AS block_num FROM Deposited WHERE block_num > 100",
            "SELECT * FROM Deposited AS d(block_num) WHERE block_num > 100",
            "SELECT * FROM Deposited WHERE EXISTS (SELECT 1 FROM blocks WHERE block_num > 100)",
        ] {
            let rewritten =
                apply_event_signature_ctes_clickhouse(query, &["Deposited(uint256 assets)"])
                    .unwrap();
            let cte = rewritten.split(") SELECT").next().unwrap();
            assert!(!cte.contains("logs.block_num > 100"), "{rewritten}");
            assert!(!cte.contains("logs.block_num < 50"), "{rewritten}");
        }
    }

    #[test]
    fn test_extract_raw_predicates_block_num_range() {
        let preds = extract_raw_column_predicates(
            "SELECT * FROM OrderFilled WHERE address = '0xABC' AND block_num >= 100 AND block_num <= 200",
        );
        assert!(preds.contains(&"address = '0xABC'".to_string()));
        assert!(preds.contains(&"block_num >= 100".to_string()));
        assert!(preds.contains(&"block_num <= 200".to_string()));
        assert_eq!(preds.len(), 3);
    }

    #[test]
    fn test_extract_raw_predicates_ignores_decoded_columns() {
        let preds = extract_raw_column_predicates(
            r#"SELECT * FROM Transfer WHERE "from" = '0xABC' AND block_num > 50"#,
        );
        // "from" is not a raw column, should not be extracted
        assert!(!preds.iter().any(|p| p.contains("from")));
        assert!(preds.contains(&"block_num > 50".to_string()));
    }

    #[test]
    fn test_extract_raw_predicates_in_list() {
        let preds =
            extract_raw_column_predicates("SELECT * FROM txs WHERE tx_hash IN ('0xabc', '0xdef')");
        assert_eq!(preds.len(), 1);
        assert!(preds[0].contains("tx_hash IN"));
    }

    #[test]
    fn test_extract_raw_predicates_reversed_comparison() {
        let preds =
            extract_raw_column_predicates("SELECT * FROM OrderFilled WHERE 100 <= block_num");
        assert!(preds.contains(&"block_num >= 100".to_string()));
    }

    #[test]
    fn test_extract_raw_predicates_qualifies_all_logs_columns() {
        let preds = extract_raw_column_predicates_with_qualifier(
            "SELECT * FROM Transfer WHERE block_num = 1 AND block_timestamp >= '2026-01-01' AND address = '0xabc' AND tx_hash = '0xdef' AND log_idx < 2 AND tx_idx IN (3, 4)",
            Some("logs"),
        );

        for column in RAW_PUSHDOWN_COLUMNS {
            assert!(
                preds
                    .iter()
                    .any(|predicate| predicate.starts_with(&format!("logs.{column} "))),
                "expected qualified predicate for {column}: {preds:?}"
            );
        }
    }

    #[test]
    fn test_extract_raw_predicates_empty_for_no_raw_columns() {
        let preds = extract_raw_column_predicates(
            r#"SELECT * FROM Transfer WHERE "to" = '0xABC' AND "value" > 1000"#,
        );
        assert_eq!(preds, Vec::<String>::new());
    }

    #[test]
    fn test_cte_postgres_with_pushdown() {
        let sig = EventSignature::parse(
            "OrderFilled(uint128 indexed orderId, address indexed maker, address indexed taker, uint128 amountFilled, bool partialFill)",
        ).unwrap();

        let pushdown = vec![
            "block_num >= 100".to_string(),
            "block_num <= 200".to_string(),
            "address = '0xABC'".to_string(),
        ];
        assert_snapshot!(sig.to_cte_sql_postgres_with_pushdown(None, &pushdown));
    }

    #[test]
    fn test_cte_clickhouse_with_pushdown() {
        let sig = EventSignature::parse(
            "OrderFilled(uint128 indexed orderId, address indexed maker, address indexed taker, uint128 amountFilled, bool partialFill)",
        ).unwrap();

        let pushdown = vec![
            "block_num >= 100".to_string(),
            "block_num <= 200".to_string(),
            "address = '0xABC'".to_string(),
        ];
        assert_snapshot!(sig.to_cte_sql_clickhouse_with_pushdown(None, &pushdown));
    }

    #[test]
    fn test_clickhouse_token_address_pushdown_qualifies_logs_column() {
        let sql = apply_event_signature_ctes_clickhouse(
            r#"SELECT "from", "to", address, value, tx_hash, block_num, log_idx, block_timestamp
FROM Transfer
WHERE address = '0x20c0000000000000000000008f5425160ebe5525'
ORDER BY block_num DESC, log_idx DESC
LIMIT 6"#,
            &["Transfer(address indexed from, address indexed to, uint256 tokens)"],
        )
        .unwrap();

        assert!(sql.contains("AND logs.address = '0x20c0000000000000000000008f5425160ebe5525'"));
        assert!(sql.contains("ORDER BY block_num DESC, log_idx DESC\nLIMIT 6"));
    }

    #[test]
    fn test_cte_postgres_no_pushdown() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        // Empty pushdown should produce identical output to _filtered
        let without = sig.to_cte_sql_postgres_filtered(None);
        let with = sig.to_cte_sql_postgres_with_pushdown(None, &[]);
        assert_eq!(without, with);
    }

    #[test]
    fn test_cte_clickhouse_no_pushdown() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let without = sig.to_cte_sql_clickhouse_filtered(None);
        let with = sig.to_cte_sql_clickhouse_with_pushdown(None, &[]);
        assert_eq!(without, with);
    }
}
