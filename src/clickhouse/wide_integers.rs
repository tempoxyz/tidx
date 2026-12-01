use super::CompactResponse;
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use sqlparser::ast::{ArrayElemTypeDef, DataType};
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
            let parsed = Parser::new(&ClickHouseDialect {})
                .try_with_sql(ty)
                .and_then(|mut parser| parser.parse_data_type())
                .ok();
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
            // Dynamic and newly introduced container types may lack static
            // child types. Preserve any integer that exceeded the JSON decoder's range.
            if (wide || number.is_f64()) && !token.contains(['.', 'e', 'E']) {
                *value = Value::String(token.to_owned());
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
            for token in [value.to_owned(), format!(r#""{value}""#)] {
                let body = format!(
                    r#"{{"meta":[{{"name":"v","type":"Nullable(Int256)"}},{{"name":"a","type":"Array(UInt256)"}},{{"name":"t","type":"Tuple(n Int64, v Int256)"}},{{"name":"m","type":"Map(String, Int256)"}}],"data":[[{token},[{token}],{{"n":42,"v":{token}}},{{"v":{token}}}],[null,[],{{}},{{}}]]}}"#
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
    fn dynamic_preserves_integer_tokens_and_fractional_numbers() {
        let body = r#"{"meta":[{"type":"Dynamic","name":"v"}],"data":[[{"a":[18446744073709551617,1.25,1e4,"007"]}]]}"#;
        assert_eq!(
            json!(parse_query_response(body).unwrap().rows),
            json!([[{"a":["18446744073709551617",1.25,1e4,"007"]}]])
        );
    }
}
