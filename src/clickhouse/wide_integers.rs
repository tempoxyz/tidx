use super::CompactResponse;
use anyhow::{Result, ensure};
use jiter::{Jiter, Peek};
use serde::Deserialize;
use serde_json::{Number, Value, value::RawValue};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::HashMap;

/// The default JSON decoder is exact up to u64/i64. ClickHouse can emit larger
/// integers without quotes. Only read their original tokens for result columns
/// whose type can contain them.
pub(super) fn restore(body: &str, response: &mut CompactResponse) -> Result<()> {
    #[derive(Deserialize)]
    struct RawRows<'a> {
        #[serde(borrow, default)]
        data: Vec<&'a RawValue>,
    }

    let mut columns = Vec::new();
    for (index, column) in response.meta.iter().enumerate() {
        let ty = &column.ty;
        if ["Int128", "Int256", "Dynamic", "JSON", "Object("]
            .iter()
            .any(|name| ty.contains(name))
        {
            let parsed = ColumnType::parse(ty)?;
            columns.push((index, parsed));
        }
    }
    if columns.is_empty() {
        return Ok(());
    }

    let mut raw_rows = None;
    for (row_index, row) in response.data.iter_mut().enumerate() {
        let mut raw_cells: Option<Vec<&RawValue>> = None;
        for (index, ty) in &columns {
            let Some(cell) = row.get_mut(*index) else {
                continue;
            };
            if !ty.needs_original_token(cell) {
                continue;
            }
            if raw_rows.is_none() {
                raw_rows = Some(serde_json::from_str::<RawRows>(body)?.data);
            }
            // Borrow tokens for only the current row. A wide result can have
            // millions of ordinary cells alongside the one that needs its token.
            if raw_cells.is_none() {
                let raw_row = raw_rows.as_ref().expect("parsed raw rows")[row_index];
                raw_cells = Some(serde_json::from_str(raw_row.get())?);
            }
            if let Some(raw) = raw_cells.as_ref().and_then(|cells| cells.get(*index)) {
                let mut input = Jiter::new(raw.get().as_bytes());
                let peek = input.peek()?;
                // Release the first decoding before allocating its replacement.
                drop(cell.take());
                *cell = ty.decode(&mut input, peek)?;
                input.finish()?;
            }
        }
    }
    Ok(())
}

// Bound temporary token storage and the depth of both construction and drop.
// The limit applies independently to each column's type metadata.
const MAX_TYPE_BYTES: usize = 65_536;
const MAX_TYPE_DEPTH: usize = 32;

/// Only the parts of ClickHouse type metadata that affect JSON number decoding.
enum ColumnType {
    WideInt,
    Plain,
    Unknown,
    Array(Box<Self>),
    Map(Box<Self>),
    Tuple {
        fields: Vec<Self>,
        names: HashMap<String, usize>,
    },
}

impl ColumnType {
    fn parse(ty: &str) -> Result<Self> {
        ensure!(
            ty.len() <= MAX_TYPE_BYTES,
            "ClickHouse result type exceeds {MAX_TYPE_BYTES} bytes"
        );
        // Some valid ClickHouse field names use escapes the SQL tokenizer
        // does not recognize. Keep their values on the lossless untyped path.
        let Ok(mut tokens) = Tokenizer::new(&ClickHouseDialect {}, ty).tokenize() else {
            return Ok(Self::Unknown);
        };
        tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
        Self::from_tokens(&tokens, 0)
    }

    fn from_tokens(tokens: &[Token], depth: usize) -> Result<Self> {
        ensure!(
            depth <= MAX_TYPE_DEPTH,
            "ClickHouse result type exceeds nesting depth {MAX_TYPE_DEPTH}"
        );
        let [Token::Word(name), rest @ ..] = tokens else {
            return Ok(Self::Unknown);
        };
        let name = name.value.as_str();
        match name {
            "Int128" | "UInt128" | "Int256" | "UInt256" => return Ok(Self::WideInt),
            "Float32" | "Float64" | "BFloat16" | "Decimal" | "Decimal32" | "Decimal64"
            | "Decimal128" | "Decimal256" | "Bool" | "String" | "FixedString" | "Int8"
            | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64" | "Date"
            | "Date32" | "DateTime" | "DateTime64" => return Ok(Self::Plain),
            "Nullable"
            | "LowCardinality"
            | "Array"
            | "Map"
            | "SimpleAggregateFunction"
            | "Tuple"
            | "Nested" => {}
            _ => return Ok(Self::Unknown),
        }
        let [Token::LParen, args @ .., Token::RParen] = rest else {
            return Ok(Self::Unknown);
        };

        // Split siblings iteratively. Commas and parentheses in quoted names
        // or strings are part of a single token.
        let mut nesting = 0usize;
        let mut args = args.split(|token| match token {
            Token::LParen => {
                nesting += 1;
                false
            }
            Token::RParen => {
                nesting = nesting.saturating_sub(1);
                false
            }
            Token::Comma => nesting == 0,
            _ => false,
        });
        let child = |tokens: &[Token]| Self::from_tokens(tokens, depth + 1);
        Ok(match name {
            "Array" => match child(args.next().unwrap_or_default())? {
                Self::Plain => Self::Plain,
                item => Self::Array(Box::new(item)),
            },
            "Map" => match child(args.nth(1).unwrap_or_default())? {
                Self::Plain => Self::Plain,
                item => Self::Map(Box::new(item)),
            },
            "SimpleAggregateFunction" => child(args.nth(1).unwrap_or_default())?,
            "Tuple" | "Nested" => {
                let mut fields = Vec::new();
                let mut names = HashMap::new();
                for arg in args.filter(|arg| !arg.is_empty()) {
                    // Named fields have two successive words. An unnamed
                    // parameterized type has an opening paren after its name.
                    let (name, ty) = match arg {
                        [Token::Word(field), Token::Word(_), ..] => {
                            (Some(field.value.clone()), &arg[1..])
                        }
                        _ => (None, arg),
                    };
                    if let Some(name) = name {
                        names.insert(name, fields.len());
                    }
                    fields.push(child(ty)?);
                }
                if fields.iter().all(|field| matches!(field, Self::Plain)) {
                    return Ok(Self::Plain);
                }
                let tuple = Self::Tuple { fields, names };
                if name == "Nested" {
                    Self::Array(Box::new(tuple))
                } else {
                    tuple
                }
            }
            // Nullable and LowCardinality share their child's JSON representation.
            _ => child(args.next().unwrap_or_default())?,
        })
    }

    fn element(&self, index: usize) -> &Self {
        match self {
            Self::Array(item) => item,
            Self::Tuple { fields, .. } => fields.get(index).unwrap_or(&Self::Unknown),
            _ => &Self::Unknown,
        }
    }

    fn member(&self, name: &str) -> &Self {
        match self {
            Self::Map(item) => item,
            Self::Tuple { fields, names } => names
                .get(name)
                .map(|&i| &fields[i])
                .unwrap_or(&Self::Unknown),
            _ => &Self::Unknown,
        }
    }

    fn needs_original_token(&self, value: &Value) -> bool {
        if matches!(self, Self::Plain) {
            return false;
        }
        match value {
            Value::Number(n) => {
                matches!(self, Self::WideInt) || matches!(self, Self::Unknown) && n.is_f64()
            }
            Value::Array(values) => values
                .iter()
                .enumerate()
                .any(|(i, v)| self.element(i).needs_original_token(v)),
            Value::Object(values) => values
                .iter()
                .any(|(k, v)| self.member(k).needs_original_token(v)),
            _ => false,
        }
    }

    /// The initial serde_json parse validates the document and its recursion
    /// limit. This cursor advances through a selected cell exactly once.
    fn decode(&self, input: &mut Jiter<'_>, peek: Peek) -> Result<Value> {
        if !matches!(self, Self::Plain) {
            match peek {
                Peek::Array => {
                    let mut values = Vec::new();
                    let mut next = input.known_array()?;
                    while let Some(item) = next {
                        values.push(self.element(values.len()).decode(input, item)?);
                        next = input.array_step()?;
                    }
                    return Ok(Value::Array(values));
                }
                Peek::Object => {
                    let mut values = serde_json::Map::new();
                    let mut next = input.known_object()?;
                    while let Some(key) = next {
                        let key = key.to_owned();
                        let item = input.peek()?;
                        let value = self.member(&key).decode(input, item)?;
                        values.insert(key, value);
                        next = input.next_key()?;
                    }
                    return Ok(Value::Object(values));
                }
                _ if peek.is_num() => {
                    let token = std::str::from_utf8(input.known_number_bytes(peek)?)?;
                    if !token.contains(['.', 'e', 'E']) {
                        if matches!(self, Self::WideInt) {
                            return Ok(Value::String(token.to_owned()));
                        }
                        if matches!(self, Self::Unknown)
                            && token.parse::<u64>().is_err()
                            && token.parse::<i64>().is_err()
                        {
                            return Ok(match lossless_json_float(token) {
                                Some(n) => Value::Number(n),
                                None => Value::String(token.to_owned()),
                            });
                        }
                    }
                    return Ok(serde_json::from_str(token)?);
                }
                _ => {}
            }
        }
        // Keep serde_json's normal representation for an entire ordinary
        // subtree or scalar. None of its children require type-directed decoding.
        let start = input.current_index();
        input.known_skip(peek)?;
        Ok(serde_json::from_slice(input.slice_to_current(start))?)
    }
}

/// A Dynamic or JSON integer token may also be ClickHouse's fixed notation
/// for a Float64. Keep a number if its JSON serialization preserves every digit.
fn lossless_json_float(token: &str) -> Option<Number> {
    let number = Number::from_f64(token.parse().ok()?)?;
    let rendered = number.to_string();
    let matches = if let Some((mantissa, exponent)) = rendered.split_once('e') {
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = token.strip_prefix(whole)?;
        digits.len() == exponent.parse::<usize>().ok()?
            && digits.strip_prefix(fraction)?.bytes().all(|b| b == b'0')
    } else {
        rendered.strip_suffix(".0").unwrap_or(&rendered) == token
    };
    matches.then_some(number)
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::parse_query_response;
    use serde_json::json;

    #[test]
    fn exact_under_both_integer_quoting_settings() {
        for value in [
            "0",
            "9007199254740991",
            "9007199254740992",
            "9007199254740993",
            "18446744073709551615",
            "18446744073709551616",
            "18446744073709551617",
            "340282366920938463463374607431768211455",
            "340282366920938463463374607431768211456",
            "115792089237316195423570985008687907853269984665640564039457584007913129639935",
            "-170141183460469231731687303715884105728",
        ] {
            let ty = if value.starts_with('-') {
                "Int256"
            } else {
                "UInt256"
            };
            for token in [value.to_owned(), format!(r#""{value}""#)] {
                let body = format!(
                    r#"{{"meta":[{{"name":"v","type":"Nullable({ty})"}},{{"name":"a","type":"Array({ty})"}},{{"name":"t","type":"Tuple(n Int64, v {ty})"}},{{"name":"m","type":"Map(String, {ty})"}}],"data":[[{token},[{token}],{{"n":42,"v":{token}}},{{"v":{token}}}],[null,[],{{}},{{}}]]}}"#
                );
                let result = parse_query_response(&body).unwrap();
                assert_eq!(
                    json!(result.rows),
                    json!([[value,[value],{"n":42,"v":value},{"v":value}],[null,[],{},{}]])
                );
            }
        }
    }

    #[test]
    fn result_type_depth_is_bounded_even_for_empty_results() {
        let response = |ty: &str| json!({"meta":[{"name":"v","type":ty}],"data":[]}).to_string();
        let depth = super::MAX_TYPE_DEPTH;
        let at_limit = format!("{}UInt256{}", "Array(".repeat(depth), ")".repeat(depth));
        assert!(parse_query_response(&response(&at_limit)).is_ok());
        let err = parse_query_response(&response(&format!("Nullable({at_limit})"))).unwrap_err();
        assert!(err.to_string().contains("nesting depth"));
        let large_type = format!(
            "Tuple(UInt256, `{}` String)",
            "x".repeat(super::MAX_TYPE_BYTES)
        );
        assert!(
            parse_query_response(&response(&large_type))
                .unwrap_err()
                .to_string()
                .contains("bytes")
        );
    }

    #[test]
    fn wide_shallow_tuples_and_quoted_field_names() {
        let ty = format!(
            "Tuple({})",
            (0..100)
                .map(|i| format!("`v,({i})` UInt128"))
                .collect::<Vec<_>>()
                .join(",")
        );
        let body = json!({"meta":[{"name":"v","type":ty}],"data":[[{"v,(99)":7}]]}).to_string();
        assert_eq!(
            json!(parse_query_response(&body).unwrap().rows),
            json!([[{"v,(99)":"7"}]])
        );
    }

    #[test]
    fn escaped_tuple_field_can_use_untyped_fallback() {
        let ty = r"Tuple(`a\`b` UInt128)";
        let meta = json!([{"name":"v","type":ty}]);
        let body = format!(r#"{{"meta":{meta},"data":[[{{"a`b":18446744073709551617}}]]}}"#);
        let result = parse_query_response(&body).unwrap();
        assert_eq!(
            json!(result.rows),
            json!([[{"a`b":"18446744073709551617"}]])
        );
    }

    #[test]
    fn aggregate_and_nested_columns_respect_each_fields_type() {
        let body = r#"{"meta":[{"type":"SimpleAggregateFunction(sum, UInt256)","name":"sum"},{"type":"Nested(v UInt128, f Float64)","name":"items"},{"type":"SimpleAggregateFunction(groupArrayArray, Array(UInt256))","name":"a"},{"type":"Tuple(Int64, UInt256)","name":"t"}],"data":[[1,[{"v":10,"f":100000000000000000000}],[7],[42,7]]]}"#;
        let result = parse_query_response(body).unwrap();
        assert_eq!(
            json!(result.rows),
            json!([["1",[{"v":"10","f":1e20}],["7"],[42,"7"]]])
        );
    }

    #[test]
    fn untyped_integral_floats_stay_numbers_when_json_preserves_their_digits() {
        for ty in ["Dynamic", "JSON", "Object('json')"] {
            let body = format!(
                r#"{{"meta":[{{"type":"{ty}","name":"v"}}],"data":[[{{"values":[100000000000000000000,-50000000000000000000,18446744073709552000,18446744073709551616,18446744073709551617]}}]]}}"#
            );
            let result = parse_query_response(&body).unwrap();
            assert_eq!(
                json!(result.rows),
                json!([[{"values":[1e20,-5e19,1.8446744073709552e19,"18446744073709551616","18446744073709551617"]}]])
            );
        }
    }

    #[test]
    fn streaming_mixed_cells_keep_strings_plain_subtrees_and_last_object_keys() {
        let body = r#"{"meta":[{"type":"Tuple(amount UInt256, labels Array(String), sample Dynamic)","name":"v"}],"data":[[{"labels":["123","a\"b"],"amount":9,"sample":{"n":18446744073709551617,"n":"last","a":[null,true,{"n":18446744073709551619}]}}]]}"#;
        let result = parse_query_response(body).unwrap();
        assert_eq!(
            json!(result.rows),
            json!([[{"labels":["123","a\"b"],"amount":"9","sample":{"n":"last","a":[null,true,{"n":"18446744073709551619"}]}}]])
        );
    }

    #[test]
    fn dynamic_preserves_integer_tokens_and_fractional_numbers() {
        let body = r#"{"meta":[{"type":"Dynamic","name":"v"}],"data":[[{"a":[18446744073709551617,-5,1.25,1e4,"007"]}]]}"#;
        assert_eq!(
            json!(parse_query_response(body).unwrap().rows),
            json!([[{"a":["18446744073709551617",-5,1.25,1e4,"007"]}]])
        );
    }
}
