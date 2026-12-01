use super::CompactResponse;
use serde::Deserialize;
use serde_json::{Number, Value, value::RawValue};
use sqlparser::ast::{ArrayElemTypeDef, DataType, StructField};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::parser::Parser;
use std::collections::BTreeMap;

/// The default JSON decoder is exact up to u64/i64. ClickHouse can emit larger
/// integers without quotes. Only read their original tokens for result columns
/// whose type can contain them.
pub(super) fn restore(body: &str, response: &mut CompactResponse) -> serde_json::Result<()> {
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
            let parsed = parse_column_type(ty);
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
            if cell.is_string() || cell.is_null() {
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
                restore_cell(cell, raw, ty.as_ref())?;
            }
        }
    }
    Ok(())
}

/// ClickHouse emits the result type of a simple aggregate as its stored value.
/// Its function name may have parameters of its own.
fn parse_column_type(mut ty: &str) -> Option<DataType> {
    if let Some(args) = ty
        .strip_prefix("SimpleAggregateFunction(")
        .and_then(|args| args.strip_suffix(')'))
    {
        let mut depth = 0;
        for (i, ch) in args.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => depth -= 1,
                ',' if depth == 0 => {
                    ty = args[i + 1..].trim();
                    break;
                }
                _ => {}
            }
        }
    }
    let mut parsed = Parser::new(&ClickHouseDialect {})
        .try_with_sql(ty)
        .ok()?
        .parse_data_type()
        .ok()?;
    normalize_type(&mut parsed);
    Some(parsed)
}

/// A Nested value is encoded as an array of named tuples.
fn normalize_type(ty: &mut DataType) {
    match ty {
        DataType::Nested(columns) => {
            let fields = std::mem::take(columns)
                .into_iter()
                .map(|column| StructField {
                    field_name: Some(column.name),
                    field_type: column.data_type,
                    options: None,
                })
                .collect();
            *ty = DataType::Array(ArrayElemTypeDef::Parenthesis(Box::new(DataType::Tuple(
                fields,
            ))));
            normalize_type(ty);
        }
        DataType::Nullable(inner)
        | DataType::LowCardinality(inner)
        | DataType::Array(ArrayElemTypeDef::Parenthesis(inner))
        | DataType::Map(_, inner) => normalize_type(inner),
        DataType::Tuple(fields) => {
            for field in fields {
                normalize_type(&mut field.field_type);
            }
        }
        DataType::Custom(name, args)
            if name.to_string() == "SimpleAggregateFunction" && args.len() == 2 =>
        {
            if let Some(inner) = parse_column_type(&args[1]) {
                *ty = inner;
            }
        }
        _ => {}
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

fn restore_cell(
    value: &mut Value,
    raw: &RawValue,
    mut ty: Option<&DataType>,
) -> serde_json::Result<()> {
    while let Some(DataType::Nullable(inner) | DataType::LowCardinality(inner)) = ty {
        ty = Some(inner);
    }
    match value {
        Value::Number(number) => {
            let wide = matches!(
                ty,
                Some(DataType::Int128 | DataType::UInt128 | DataType::Int256 | DataType::UInt256)
            );
            let token = raw.get();
            if !token.contains(['.', 'e', 'E']) {
                if wide {
                    *value = Value::String(token.to_owned());
                } else if number.is_f64()
                    && matches!(ty, None | Some(DataType::Custom(_, _) | DataType::JSON))
                {
                    *value = match lossless_json_float(token) {
                        Some(n) => Value::Number(n),
                        None => Value::String(token.to_owned()),
                    };
                }
            }
        }
        Value::Array(values) => {
            let items: Vec<&RawValue> = serde_json::from_str(raw.get())?;
            for (i, (value, raw)) in values.iter_mut().zip(items).enumerate() {
                let child = match ty {
                    Some(DataType::Array(ArrayElemTypeDef::Parenthesis(item))) => {
                        Some(item.as_ref())
                    }
                    Some(DataType::Tuple(fields)) => fields.get(i).map(|field| &field.field_type),
                    _ => None,
                };
                restore_cell(value, raw, child)?;
            }
        }
        Value::Object(values) => {
            let mut items: BTreeMap<String, &RawValue> = serde_json::from_str(raw.get())?;
            if let Some(DataType::Tuple(fields)) = ty {
                for field in fields {
                    if let Some(name) = &field.field_name
                        && let Some(raw) = items.remove(&name.value)
                        && let Some(value) = values.get_mut(&name.value)
                    {
                        restore_cell(value, raw, Some(&field.field_type))?;
                    }
                }
            }
            let child = match ty {
                Some(DataType::Map(_, item)) => Some(item.as_ref()),
                _ => None,
            };
            for (key, raw) in items {
                if let Some(value) = values.get_mut(&key) {
                    restore_cell(value, raw, child)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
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
    fn aggregate_and_nested_columns_respect_each_fields_type() {
        let body = r#"{"meta":[{"type":"SimpleAggregateFunction(sum, UInt256)","name":"sum"},{"type":"Nested(v UInt128, f Float64)","name":"items"},{"type":"SimpleAggregateFunction(groupArrayArray, Array(UInt256))","name":"a"}],"data":[[1,[{"v":10,"f":100000000000000000000}],[7]]]}"#;
        let result = parse_query_response(body).unwrap();
        assert_eq!(
            json!(result.rows),
            json!([["1",[{"v":"10","f":1e20}],["7"]]])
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
    fn dynamic_preserves_integer_tokens_and_fractional_numbers() {
        let body = r#"{"meta":[{"type":"Dynamic","name":"v"}],"data":[[{"a":[18446744073709551617,1.25,1e4,"007"]}]]}"#;
        assert_eq!(
            json!(parse_query_response(body).unwrap().rows),
            json!([[{"a":["18446744073709551617",1.25,1e4,"007"]}]])
        );
    }
}
