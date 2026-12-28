use tokio_postgres::types::{FromSql, Type};

/// A PostgreSQL NUMERIC as PostgreSQL's own decimal text (`numeric_out`),
/// exact at any precision; `None` for NaN and ±Infinity, which format as
/// NULL like non-finite floats.
pub(super) struct PgNumericText(pub(super) Option<String>);

impl FromSql<'_> for PgNumericText {
    /// Binary NUMERIC: `ndigits`, `weight`, `sign`, `dscale` (16 bits each),
    /// then `ndigits` base-10000 digits; digit `i` is worth
    /// 10000^(weight - i) and `dscale` is the number of fraction digits shown.
    fn from_sql(_: &Type, raw: &[u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        use std::fmt::Write;
        let word = |i: usize| -> Result<u16, Box<dyn std::error::Error + Sync + Send>> {
            raw.get(2 * i..2 * i + 2)
                .map(|b| u16::from_be_bytes([b[0], b[1]]))
                .ok_or_else(|| "truncated NUMERIC".into())
        };
        let ndigits = usize::from(word(0)?);
        let weight = i64::from(word(1)? as i16);
        let sign = word(2)?;
        let dscale = usize::from(word(3)?);
        if raw.len() != 8 + 2 * ndigits {
            return Err("malformed NUMERIC".into());
        }
        let negative = match sign {
            0x0000 => false,
            0x4000 => true,
            // NaN, +Infinity, -Infinity.
            0xC000 | 0xD000 | 0xF000 => return Ok(Self(None)),
            _ => return Err("invalid NUMERIC sign".into()),
        };
        // The base-10000 digit worth 10000^exp; positions past the stored
        // digits are zero.
        let digit = |exp: i64| -> Result<u16, Box<dyn std::error::Error + Sync + Send>> {
            match usize::try_from(weight - exp) {
                Ok(i) if i < ndigits => word(4 + i),
                _ => Ok(0),
            }
        };

        // Exponent of the last stored digit; positions below it are zero
        // and are appended in bulk, since a value such as 1e131068 is one
        // stored digit followed by 32,767 zero groups.
        let lowest = weight - ndigits as i64 + 1;
        let mut out = String::new();
        if negative {
            out.push('-');
        }
        if weight < 0 {
            out.push('0');
        } else {
            write!(out, "{}", digit(weight)?)?;
            for exp in (lowest.max(0)..weight).rev() {
                write!(out, "{:04}", digit(exp)?)?;
            }
            let zero_groups = usize::try_from(lowest.clamp(0, weight)).unwrap_or(0);
            out.push_str(&"0000".repeat(zero_groups));
        }
        if dscale > 0 {
            out.push('.');
            // Zero groups between the point and the first stored digit,
            // then the stored fraction digits, then zeros up to `dscale`.
            let leading = usize::try_from(-1 - weight).unwrap_or(0);
            let mut fraction = "0000".repeat(leading.min(dscale.div_ceil(4)));
            let mut exp = weight.min(-1);
            while fraction.len() < dscale && exp >= lowest {
                write!(fraction, "{:04}", digit(exp)?)?;
                exp -= 1;
            }
            fraction.truncate(dscale);
            out.push_str(&fraction);
            out.push_str(&"0".repeat(dscale - fraction.len()));
        }
        Ok(Self(Some(out)))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}
