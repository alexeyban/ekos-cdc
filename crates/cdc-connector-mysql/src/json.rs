//! MySQL's binary JSON (a binlog row value) as text, the way Debezium's MySQL connector writes it: compact,
//! object members in the stored order (MySQL sorts keys by length, then bytes), recorded in EKOS RFC 0306 §3.
//! A snapshot reads MySQL's own text instead, which has spaces: the two differ in Debezium too.

use anyhow::{Result, anyhow};
use mysql::binlog::jsonb::{ComplexValue, OpaqueValue, StorageFormat, Value};
use mysql::consts::ColumnType;
use mysql_common::binlog::misc::{datetime_from_packed, time_from_packed};
use std::fmt::Write;

pub fn render(v: &Value<'_>) -> Result<String> {
    let mut out = String::new();
    write_value(&mut out, v)?;
    Ok(out)
}

fn write_value(out: &mut String, v: &Value<'_>) -> Result<()> {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::I16(x) => write!(out, "{x}")?,
        Value::U16(x) => write!(out, "{x}")?,
        Value::I32(x) => write!(out, "{x}")?,
        Value::U32(x) => write!(out, "{x}")?,
        Value::I64(x) => write!(out, "{x}")?,
        Value::U64(x) => write!(out, "{x}")?,
        Value::F64(x) => out.push_str(&java_double(*x)),
        Value::String(s) => out.push_str(&serde_json::to_string(&*s.str())?),
        Value::SmallArray(a) => write_array(out, a)?,
        Value::LargeArray(a) => write_array(out, a)?,
        Value::SmallObject(o) => write_object(out, o)?,
        Value::LargeObject(o) => write_object(out, o)?,
        Value::Opaque(o) => write_opaque(out, o)?,
    }
    Ok(())
}

fn write_array<T: StorageFormat>(
    out: &mut String,
    a: &ComplexValue<'_, T, mysql::binlog::jsonb::Array>,
) -> Result<()> {
    out.push('[');
    for (i, e) in a.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_value(out, &e?)?;
    }
    out.push(']');
    Ok(())
}

fn write_object<T: StorageFormat>(
    out: &mut String,
    o: &ComplexValue<'_, T, mysql::binlog::jsonb::Object>,
) -> Result<()> {
    out.push('{');
    for (i, e) in o.iter().enumerate() {
        let (k, v) = e?;
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(&*k.value())?);
        out.push(':');
        write_value(out, &v)?;
    }
    out.push('}');
    Ok(())
}

/// Values JSON has no type for (decimal, date and time, other column types) as MySQL writes them.
fn write_opaque(out: &mut String, o: &OpaqueValue<'_>) -> Result<()> {
    let data = o.data_raw();
    let packed = || -> Result<i64> {
        let b: [u8; 8] = data
            .get(..8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| anyhow!("short temporal value in JSON"))?;
        Ok(i64::from_le_bytes(b))
    };
    match o.value_type() {
        ColumnType::MYSQL_TYPE_NEWDECIMAL => {
            let (&p, rest) = data
                .split_first()
                .ok_or_else(|| anyhow!("empty decimal in JSON"))?;
            let (&s, mut bin) = rest
                .split_first()
                .ok_or_else(|| anyhow!("short decimal in JSON"))?;
            let d = mysql_common::binlog::decimal::Decimal::read_bin(
                &mut bin, p as usize, s as usize, false,
            )?;
            out.push_str(&d.to_string());
        }
        ColumnType::MYSQL_TYPE_DATE => {
            if let mysql::Value::Date(y, m, d, ..) = datetime_from_packed(packed()?) {
                write!(out, "\"{y:04}-{m:02}-{d:02}\"")?;
            }
        }
        ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP => {
            if let mysql::Value::Date(y, m, d, h, mi, s, us) = datetime_from_packed(packed()?) {
                write!(
                    out,
                    "\"{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}\""
                )?;
            }
        }
        ColumnType::MYSQL_TYPE_TIME => {
            if let mysql::Value::Time(neg, days, h, mi, s, us) = time_from_packed(packed()?) {
                let sign = if neg { "-" } else { "" };
                let h = days * 24 + h as u32;
                write!(out, "\"{sign}{h:02}:{mi:02}:{s:02}.{us:06}\"")?;
            }
        }
        t => {
            use base64::Engine;
            let b64 = base64::engine::general_purpose::STANDARD.encode(data);
            write!(out, "\"base64:type{}:{b64}\"", t as u8)?;
        }
    }
    Ok(())
}

/// A double as Java's `Double.toString` writes it: `2.5`, `7.0`, `1.0E20`, `1.0E-5`.
pub fn java_double(d: f64) -> String {
    if d.is_nan() {
        return "NaN".into();
    }
    if d.is_infinite() {
        return if d > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    let a = d.abs();
    if d == 0.0 || (1e-3..1e7).contains(&a) {
        let s = format!("{d}");
        return if s.contains('.') { s } else { format!("{s}.0") };
    }
    let s = format!("{d:e}");
    let (m, e) = s.split_once('e').unwrap_or((&s, "0"));
    let m = if m.contains('.') {
        m.to_string()
    } else {
        format!("{m}.0")
    };
    format!("{m}E{e}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_print_as_java_does() {
        assert_eq!(java_double(2.5), "2.5");
        assert_eq!(java_double(7.0), "7.0");
        assert_eq!(java_double(1e20), "1.0E20");
        assert_eq!(java_double(-1.5e-5), "-1.5E-5");
        assert_eq!(java_double(0.0), "0.0");
    }
}
