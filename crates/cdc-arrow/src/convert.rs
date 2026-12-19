//! Debezium JSON values → Iceberg cells (RFC 0303 §3). Pure.
//!
//! A value is read by its Connect type and logical name ([`SrcType`]) into a [`Value`], then
//! converted to the target column's Iceberg type ([`Cell`]). A pair with no faithful conversion is
//! an error naming both types.

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use iceberg::spec::PrimitiveType;
use serde_json::Value as Json;

/// A Connect field type as the JSON converter writes it in a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SrcType {
    Int,
    Float,
    Bool,
    Text,
    Bytes,
    /// `org.apache.kafka.connect.data.Decimal` with its scale and precision.
    Decimal {
        scale: i32,
        precision: Option<u32>,
    },
    /// `io.debezium.data.VariableScaleDecimal`: `{"scale": s, "value": base64}`.
    VariableDecimal,
    /// Days since the epoch.
    Date,
    /// A local date-time, in this many units per second (1 000, 1 000 000, 1 000 000 000).
    Timestamp(i64),
    /// A time of day, in this many units per second.
    Time(i64),
    /// `io.debezium.time.ZonedTimestamp`: ISO-8601 text with an offset.
    ZonedTimestamp,
    /// `io.debezium.time.MicroDuration`.
    Duration,
    /// An array of elements of one type (EKOS RFC 0307: PostgreSQL arrays).
    Array(Box<SrcType>),
    /// Anything else (struct, map): kept as its JSON text.
    Other,
}

impl SrcType {
    /// From one field of a JSON converter schema.
    pub fn of(field: &Json) -> SrcType {
        let ty = field["type"].as_str().unwrap_or("");
        let name = field["name"].as_str().unwrap_or("");
        let param = |k: &str| {
            field["parameters"][k]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
        };
        match name {
            "org.apache.kafka.connect.data.Decimal" => {
                return SrcType::Decimal {
                    scale: param("scale").unwrap_or(0) as i32,
                    precision: param("connect.decimal.precision").map(|p| p as u32),
                };
            }
            "io.debezium.data.VariableScaleDecimal" => return SrcType::VariableDecimal,
            "io.debezium.time.Date" | "org.apache.kafka.connect.data.Date" => return SrcType::Date,
            "io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp" => {
                return SrcType::Timestamp(1_000);
            }
            "io.debezium.time.MicroTimestamp" => return SrcType::Timestamp(1_000_000),
            "io.debezium.time.NanoTimestamp" => return SrcType::Timestamp(1_000_000_000),
            "io.debezium.time.Time" | "org.apache.kafka.connect.data.Time" => {
                return SrcType::Time(1_000);
            }
            "io.debezium.time.MicroTime" => return SrcType::Time(1_000_000),
            "io.debezium.time.NanoTime" => return SrcType::Time(1_000_000_000),
            "io.debezium.time.ZonedTimestamp" => return SrcType::ZonedTimestamp,
            "io.debezium.time.MicroDuration" => return SrcType::Duration,
            _ => {}
        }
        match ty {
            "array" => SrcType::Array(Box::new(SrcType::of(&field["items"]))),
            "int8" | "int16" | "int32" | "int64" => SrcType::Int,
            "float" | "float32" | "float64" | "double" => SrcType::Float,
            "boolean" => SrcType::Bool,
            "string" => SrcType::Text,
            "bytes" => SrcType::Bytes,
            _ => SrcType::Other,
        }
    }

    /// The Iceberg type a table created by the sink gives this field (RFC 0303 §4).
    pub fn iceberg_type(&self, field: &Json) -> PrimitiveType {
        match self {
            SrcType::Int => match field["type"].as_str() {
                Some("int64") => PrimitiveType::Long,
                _ => PrimitiveType::Int,
            },
            SrcType::Float => match field["type"].as_str() {
                Some("float32") | Some("float") => PrimitiveType::Float,
                _ => PrimitiveType::Double,
            },
            SrcType::Bool => PrimitiveType::Boolean,
            // A table the sink creates holds an array as its JSON text.
            SrcType::Text | SrcType::Other | SrcType::Array(_) => PrimitiveType::String,
            SrcType::Bytes => PrimitiveType::Binary,
            SrcType::Decimal { scale, precision } => PrimitiveType::Decimal {
                precision: precision.unwrap_or(38).clamp(1, 38),
                scale: (*scale).max(0) as u32,
            },
            // The lakehouse lands an unconstrained NUMBER with no measured values at scale 10
            // (ekos-lakehouse `typemap_oracle::NO_VALUES_SCALE`).
            SrcType::VariableDecimal => PrimitiveType::Decimal {
                precision: 38,
                scale: 10,
            },
            SrcType::Date => PrimitiveType::Date,
            SrcType::Timestamp(_) => PrimitiveType::Timestamp,
            SrcType::Time(_) => PrimitiveType::Time,
            SrcType::ZonedTimestamp => PrimitiveType::Timestamptz,
            SrcType::Duration => PrimitiveType::Long,
        }
    }
}

/// A source value, decoded from its JSON form.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i128),
    Float(f64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
    /// Unscaled value and scale.
    Decimal(i128, i32),
    /// A decimal wider than 38 digits (an unconstrained Oracle `NUMBER` holds up to 40): sign,
    /// unscaled digits and scale. Converted by rounding to the column's scale first.
    WideDecimal(bool, String, i32),
    Date(i32),
    /// Microseconds since the epoch, no zone; or nanoseconds when `nanos`.
    Timestamp {
        value: i128,
        per_second: i64,
    },
    /// Microseconds since the epoch, UTC.
    Instant(i64),
    /// Units since midnight.
    Time {
        value: i64,
        per_second: i64,
    },
    /// An array's elements, decoded by its item type.
    List(Vec<Value>),
}

/// An Iceberg cell, already in the column's physical representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    /// Unscaled, at the column's scale.
    Decimal(i128),
    Text(String),
    Bytes(Vec<u8>),
    Uuid(u128),
    /// A list column's elements, each in the element type's representation.
    List(Vec<Cell>),
}

fn unscaled_from_be(bytes: &[u8]) -> Result<i128> {
    if bytes.len() > 16 {
        // Sign-extension bytes beyond 16 are allowed only when they are pure sign.
        let (head, tail) = bytes.split_at(bytes.len() - 16);
        let sign = if tail[0] & 0x80 != 0 { 0xff } else { 0 };
        if head.iter().any(|b| *b != sign) {
            bail!("decimal wider than 38 digits");
        }
        return unscaled_from_be(tail);
    }
    if bytes.is_empty() {
        return Ok(0);
    }
    let neg = bytes[0] & 0x80 != 0;
    let mut buf = if neg { [0xffu8; 16] } else { [0u8; 16] };
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}

/// Big-endian two's complement → a decimal value, wide when it does not fit 128 bits.
fn decimal_value(bytes: &[u8], scale: i32) -> Value {
    match unscaled_from_be(bytes) {
        Ok(u) => Value::Decimal(u, scale),
        Err(_) => {
            let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
            // Magnitude: two's complement negated when negative.
            let mut mag: Vec<u8> = bytes.to_vec();
            if negative {
                for b in mag.iter_mut() {
                    *b = !*b;
                }
                for b in mag.iter_mut().rev() {
                    let (v, carry) = b.overflowing_add(1);
                    *b = v;
                    if !carry {
                        break;
                    }
                }
            }
            // Base 256 → base 10 by repeated division.
            let mut digits = Vec::new();
            let mut num = mag;
            while num.iter().any(|b| *b != 0) {
                let mut rem = 0u32;
                for b in num.iter_mut() {
                    let cur = (rem << 8) | *b as u32;
                    *b = (cur / 10) as u8;
                    rem = cur % 10;
                }
                digits.push(b'0' + rem as u8);
            }
            digits.reverse();
            let text = String::from_utf8(digits).unwrap_or_default();
            Value::WideDecimal(
                negative,
                if text.is_empty() { "0".into() } else { text },
                scale,
            )
        }
    }
}

/// A wide decimal rounded half-up to `to` digits of scale, when the result fits 128 bits.
fn narrow(negative: bool, digits: &str, scale: i32, to: i32) -> Result<i128> {
    let mut d: Vec<u8> = digits.bytes().map(|b| b - b'0').collect();
    let mut s = scale;
    if s > to {
        let cut = (s - to) as usize;
        let keep = d.len().saturating_sub(cut);
        let round_up = d.get(keep).is_some_and(|x| *x >= 5);
        d.truncate(keep);
        if d.is_empty() {
            d.push(0);
        }
        if round_up {
            let mut i = d.len();
            loop {
                if i == 0 {
                    d.insert(0, 1);
                    break;
                }
                i -= 1;
                if d[i] == 9 {
                    d[i] = 0;
                } else {
                    d[i] += 1;
                    break;
                }
            }
        }
        s = to;
    }
    let text: String = d.iter().map(|x| (b'0' + x) as char).collect();
    let mag: i128 = text
        .parse()
        .map_err(|_| anyhow!("decimal wider than 38 digits at scale {to}"))?;
    rescale(if negative { -mag } else { mag }, s, to)
}

/// Decode a JSON value by its source type. `placeholder` is the connector's
/// `unavailable.value.placeholder`: a LOB the change did not carry reads as `None`.
pub fn decode(v: &Json, t: &SrcType, placeholder: &str) -> Result<Option<Value>> {
    if v.is_null() {
        return Ok(Some(Value::Null));
    }
    if let Some(s) = v.as_str()
        && !placeholder.is_empty()
    {
        if s == placeholder {
            return Ok(None);
        }
        if matches!(t, SrcType::Bytes)
            && B64.decode(s).ok().as_deref() == Some(placeholder.as_bytes())
        {
            return Ok(None);
        }
    }
    let bad = || anyhow!("value {v} does not match its schema type {t:?}");
    Ok(Some(match t {
        SrcType::Int => Value::Int(v.as_i64().ok_or_else(bad)? as i128),
        SrcType::Float => match v {
            Json::String(s) => Value::Float(match s.as_str() {
                "NaN" => f64::NAN,
                "Infinity" => f64::INFINITY,
                "-Infinity" => f64::NEG_INFINITY,
                _ => s.parse().map_err(|_| bad())?,
            }),
            _ => Value::Float(v.as_f64().ok_or_else(bad)?),
        },
        SrcType::Bool => Value::Bool(v.as_bool().ok_or_else(bad)?),
        SrcType::Text => Value::Text(v.as_str().ok_or_else(bad)?.to_string()),
        SrcType::Other => Value::Text(v.to_string()),
        SrcType::Array(item) => {
            let items = v.as_array().ok_or_else(bad)?;
            Value::List(
                items
                    .iter()
                    // An element the change did not carry stays null (it is never one: arrays
                    // are not TOASTed element by element).
                    .map(|e| decode(e, item, placeholder).map(|d| d.unwrap_or(Value::Null)))
                    .collect::<Result<Vec<_>>>()?,
            )
        }
        SrcType::Bytes => Value::Bytes(B64.decode(v.as_str().ok_or_else(bad)?)?),
        SrcType::Decimal { scale, .. } => {
            let b = B64.decode(v.as_str().ok_or_else(bad)?)?;
            decimal_value(&b, *scale)
        }
        SrcType::VariableDecimal => {
            let scale = v["scale"].as_i64().ok_or_else(bad)? as i32;
            let b = B64.decode(v["value"].as_str().ok_or_else(bad)?)?;
            decimal_value(&b, scale)
        }
        SrcType::Date => Value::Date(v.as_i64().ok_or_else(bad)? as i32),
        SrcType::Timestamp(per) => Value::Timestamp {
            value: v.as_i64().ok_or_else(bad)? as i128,
            per_second: *per,
        },
        SrcType::Time(per) => Value::Time {
            value: v.as_i64().ok_or_else(bad)?,
            per_second: *per,
        },
        SrcType::ZonedTimestamp => {
            let s = v.as_str().ok_or_else(bad)?;
            let t = chrono::DateTime::parse_from_rfc3339(s)
                .map_err(|e| anyhow!("ZonedTimestamp `{s}`: {e}"))?;
            Value::Instant(t.timestamp_micros())
        }
        SrcType::Duration => Value::Int(v.as_i64().ok_or_else(bad)? as i128),
    }))
}

const MICROS_PER_DAY: i128 = 86_400_000_000;

fn pow10(n: u32) -> Result<i128> {
    10i128
        .checked_pow(n)
        .ok_or_else(|| anyhow!("10^{n} overflows a 38-digit decimal"))
}

/// `unscaled × 10^-from` at scale `to`, rounding half away from zero.
pub fn rescale(unscaled: i128, from: i32, to: i32) -> Result<i128> {
    if to >= from {
        unscaled
            .checked_mul(pow10((to - from) as u32)?)
            .ok_or_else(|| anyhow!("decimal overflow when rescaling"))
    } else {
        let d = pow10((from - to) as u32)?;
        let q = unscaled / d;
        let r = unscaled % d;
        Ok(if r.abs() * 2 >= d {
            q + unscaled.signum()
        } else {
            q
        })
    }
}

fn digits(mut x: i128) -> u32 {
    let mut n = 1;
    while x.abs() >= 10 {
        x /= 10;
        n += 1;
    }
    n
}

/// Text rendering of an unscaled decimal (`12345`, 2 → `123.45`).
pub fn decimal_text(unscaled: i128, scale: i32) -> String {
    if scale <= 0 {
        let mut s = unscaled.to_string();
        s.push_str(&"0".repeat((-scale) as usize));
        return s;
    }
    let neg = unscaled < 0;
    let mut d = unscaled.unsigned_abs().to_string();
    let scale = scale as usize;
    if d.len() <= scale {
        d = format!("{}{d}", "0".repeat(scale - d.len() + 1));
    }
    let (i, f) = d.split_at(d.len() - scale);
    format!("{}{i}.{f}", if neg { "-" } else { "" })
}

fn decimal_text_digits(negative: bool, digits: &str, scale: i32) -> String {
    let s = if scale <= 0 {
        format!("{digits}{}", "0".repeat((-scale) as usize))
    } else {
        let sc = scale as usize;
        let d = if digits.len() <= sc {
            format!("{}{digits}", "0".repeat(sc - digits.len() + 1))
        } else {
            digits.to_string()
        };
        let (i, f) = d.split_at(d.len() - sc);
        format!("{i}.{f}")
    };
    if negative { format!("-{s}") } else { s }
}

fn parse_decimal_text(s: &str) -> Result<(i128, i32)> {
    let b =
        cdc_core::logical::BigDecimal::parse(s).ok_or_else(|| anyhow!("not a number: `{s}`"))?;
    let mag: i128 = b
        .digits
        .parse()
        .map_err(|_| anyhow!("decimal wider than 38 digits: `{s}`"))?;
    Ok((if b.negative { -mag } else { mag }, b.scale))
}

fn ts_micros(value: i128, per_second: i64) -> i128 {
    match per_second {
        1_000 => value * 1_000,
        1_000_000 => value,
        p => value.div_euclid(p as i128 / 1_000_000),
    }
}

fn ts_nanos(value: i128, per_second: i64) -> i128 {
    value * (1_000_000_000 / per_second as i128)
}

fn fit_i64(x: i128) -> Result<i64> {
    i64::try_from(x).map_err(|_| anyhow!("{x} does not fit a 64-bit value"))
}

/// Convert a decoded value to a column of Iceberg type `to`.
/// A decoded list as JSON, for a text column.
fn list_json(items: &[Value]) -> Json {
    Json::Array(
        items
            .iter()
            .map(|i| match i {
                Value::Null => Json::Null,
                Value::Int(n) => serde_json::json!(*n as i64),
                Value::Float(f) => serde_json::json!(f),
                Value::Bool(b) => serde_json::json!(b),
                Value::Text(t) => serde_json::json!(t),
                Value::Decimal(u, s) => serde_json::json!(decimal_text(*u, *s)),
                Value::List(l) => list_json(l),
                other => serde_json::json!(format!("{other:?}")),
            })
            .collect(),
    )
}

fn vector(text: &str, item: &PrimitiveType) -> Result<Cell> {
    let inside = text
        .trim()
        .strip_prefix('[')
        .and_then(|t| t.strip_suffix(']'))
        .ok_or_else(|| anyhow!("not a vector"))?;
    if inside.trim().is_empty() {
        return Ok(Cell::List(vec![]));
    }
    let items = inside.split(',').map(|n| {
        let n = n.trim();
        Ok(if matches!(item, PrimitiveType::Float) {
            Cell::F32(n.parse().map_err(|_| anyhow!("not a vector"))?)
        } else {
            Cell::F64(n.parse().map_err(|_| anyhow!("not a vector"))?)
        })
    });
    Ok(Cell::List(items.collect::<Result<_>>()?))
}

/// A list value into a list column of `item` elements.
pub fn convert_list(v: &Value, item: &PrimitiveType) -> Result<Cell> {
    // pgvector's `vector`, which arrives as the text `[1,0.5]`, in a list of floats.
    if let (Value::Text(t), PrimitiveType::Float | PrimitiveType::Double) = (v, item) {
        return vector(t, item);
    }
    match v {
        Value::Null => Ok(Cell::Null),
        Value::List(items) => Ok(Cell::List(
            items
                .iter()
                .map(|i| convert(i, item))
                .collect::<Result<Vec<_>>>()?,
        )),
        other => bail!("{other:?} is not a list"),
    }
}

pub fn convert(v: &Value, to: &PrimitiveType) -> Result<Cell> {
    use PrimitiveType as P;
    let no = || anyhow!("cannot write {v:?} to an Iceberg {to} column");
    Ok(match (v, to) {
        (Value::Null, _) => Cell::Null,
        // A list into a text column (a table the sink created): its JSON text.
        (Value::List(items), P::String) => Cell::Text(list_json(items).to_string()),
        (Value::WideDecimal(neg, d, s), P::Decimal { scale, .. }) => convert(
            &Value::Decimal(narrow(*neg, d, *s, *scale as i32)?, *scale as i32),
            to,
        )?,
        (Value::WideDecimal(neg, d, s), P::Int | P::Long) => {
            convert(&Value::Decimal(narrow(*neg, d, *s, 0)?, 0), to)?
        }
        (Value::WideDecimal(neg, d, s), P::Double | P::Float | P::String) => {
            let t = decimal_text_digits(*neg, d, *s);
            match to {
                P::String => Cell::Text(t),
                P::Float => Cell::F32(t.parse()?),
                _ => Cell::F64(t.parse()?),
            }
        }
        (Value::Bool(b), P::Boolean) => Cell::Bool(*b),
        (Value::Int(i), P::Boolean) if *i == 0 || *i == 1 => Cell::Bool(*i == 1),
        (Value::Int(i), P::Int) => {
            Cell::I32(i32::try_from(*i).map_err(|_| anyhow!("{i} does not fit an int column"))?)
        }
        (Value::Int(i), P::Long) => Cell::I64(fit_i64(*i)?),
        (Value::Decimal(u, s), P::Int | P::Long) => {
            let whole = rescale(*u, *s, 0)?;
            if rescale(whole, 0, *s)? != *u {
                bail!(
                    "{} has a fraction; the column {to} cannot hold it",
                    decimal_text(*u, *s)
                );
            }
            convert(&Value::Int(whole), to)?
        }
        (Value::Int(i), P::Decimal { precision, scale }) => convert(
            &Value::Decimal(*i, 0),
            &P::Decimal {
                precision: *precision,
                scale: *scale,
            },
        )?,
        (Value::Decimal(u, s), P::Decimal { precision, scale }) => {
            let r = rescale(*u, *s, *scale as i32)?;
            if digits(r) > *precision {
                bail!(
                    "{} needs more than decimal({precision},{scale})",
                    decimal_text(*u, *s)
                );
            }
            Cell::Decimal(r)
        }
        (Value::Text(t), P::Decimal { .. } | P::Int | P::Long) => {
            let (u, s) = parse_decimal_text(t)?;
            convert(&Value::Decimal(u, s), to)?
        }
        (Value::Float(f), P::Decimal { .. }) if f.is_finite() => {
            let (u, s) = parse_decimal_text(&f.to_string())?;
            convert(&Value::Decimal(u, s), to)?
        }
        (Value::Float(f), P::Double) => Cell::F64(*f),
        (Value::Float(f), P::Float) => Cell::F32(*f as f32),
        (Value::Int(i), P::Double) => Cell::F64(*i as f64),
        (Value::Int(i), P::Float) => Cell::F32(*i as f32),
        (Value::Decimal(u, s), P::Double) => Cell::F64(decimal_text(*u, *s).parse()?),
        (Value::Decimal(u, s), P::Float) => Cell::F32(decimal_text(*u, *s).parse()?),
        (Value::Text(t), P::String) => Cell::Text(t.clone()),
        (Value::Int(i), P::String) => Cell::Text(i.to_string()),
        (Value::Decimal(u, s), P::String) => Cell::Text(decimal_text(*u, *s)),
        (Value::Float(f), P::String) => Cell::Text(f.to_string()),
        (Value::Bool(b), P::String) => Cell::Text(b.to_string()),
        (Value::Bytes(b), P::Binary | P::Fixed(_)) => Cell::Bytes(b.clone()),
        (Value::Text(t), P::Binary) => Cell::Bytes(t.as_bytes().to_vec()),
        // EKOS RFC 0307: a delete's old tuple under PostgreSQL's DEFAULT replica identity carries
        // only the key; a NOT NULL text-like column it left out comes as `""`, which no UUID is. The
        // value is unknown, not empty.
        (Value::Text(t), P::Uuid) if t.is_empty() => Cell::Null,
        (Value::Text(t), P::Uuid) => Cell::Uuid(
            u128::from_str_radix(&t.replace('-', ""), 16)
                .map_err(|_| anyhow!("not a UUID: `{t}`"))?,
        ),
        (Value::Date(d), P::Date) => Cell::I32(*d),
        (Value::Timestamp { value, per_second }, P::Date) => {
            Cell::I32(ts_micros(*value, *per_second).div_euclid(MICROS_PER_DAY) as i32)
        }
        (Value::Date(d), P::Timestamp | P::Timestamptz) => {
            Cell::I64(fit_i64(*d as i128 * MICROS_PER_DAY)?)
        }
        (Value::Date(d), P::TimestampNs | P::TimestamptzNs) => {
            Cell::I64(fit_i64(*d as i128 * MICROS_PER_DAY * 1_000)?)
        }
        // A local date-time lands in a zoned column as UTC: the lakehouse pins the Oracle session to
        // UTC (RFC 0216), so a batch load reads the same instant.
        (Value::Timestamp { value, per_second }, P::Timestamp | P::Timestamptz) => {
            Cell::I64(fit_i64(ts_micros(*value, *per_second))?)
        }
        (Value::Timestamp { value, per_second }, P::TimestampNs | P::TimestamptzNs) => {
            Cell::I64(fit_i64(ts_nanos(*value, *per_second))?)
        }
        (Value::Instant(us), P::Timestamptz | P::Timestamp) => Cell::I64(*us),
        (Value::Instant(us), P::TimestamptzNs | P::TimestampNs) => {
            Cell::I64(fit_i64(*us as i128 * 1_000)?)
        }
        (Value::Instant(us), P::Date) => Cell::I32((*us as i128).div_euclid(MICROS_PER_DAY) as i32),
        (Value::Time { value, per_second }, P::Time) => {
            Cell::I64(fit_i64(ts_micros(*value as i128, *per_second))?)
        }
        _ => return Err(no()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dec_b64(unscaled: i128) -> String {
        let b = unscaled.to_be_bytes();
        let neg = unscaled < 0;
        let mut i = 0;
        while i < 15 {
            let next_sign = b[i + 1] & 0x80 != 0;
            if (b[i] == 0 && !neg && !next_sign) || (b[i] == 0xff && neg && next_sign) {
                i += 1;
            } else {
                break;
            }
        }
        B64.encode(&b[i..])
    }

    fn src(ty: &str, name: Option<&str>, params: Option<Json>) -> SrcType {
        let mut f = json!({"type": ty});
        if let Some(n) = name {
            f["name"] = json!(n);
        }
        if let Some(p) = params {
            f["parameters"] = p;
        }
        SrcType::of(&f)
    }

    #[test]
    fn a_vectors_text_is_a_list_of_floats() {
        let v = |t: &str, to| convert_list(&Value::Text(t.into()), to);
        let got = v("[1,-0.5, 2e-3]", &PrimitiveType::Float).unwrap();
        assert_eq!(
            got,
            Cell::List(vec![Cell::F32(1.0), Cell::F32(-0.5), Cell::F32(0.002)])
        );
        assert_eq!(v("[]", &PrimitiveType::Double).unwrap(), Cell::List(vec![]));
        assert!(v("{1,2}", &PrimitiveType::Float).is_err());
        assert!(v("[1,x]", &PrimitiveType::Float).is_err());
        // Only floats: a text for a list of texts is still a mistake.
        assert!(v("[1]", &PrimitiveType::String).is_err());
    }

    #[test]
    fn decimals_decode_and_rescale_half_up() {
        let t = src(
            "bytes",
            Some("org.apache.kafka.connect.data.Decimal"),
            Some(json!({"scale": "2", "connect.decimal.precision": "12"})),
        );
        assert_eq!(
            t,
            SrcType::Decimal {
                scale: 2,
                precision: Some(12)
            }
        );
        for x in [
            0i128,
            1,
            -1,
            127,
            128,
            -128,
            -129,
            12345,
            -12345,
            99_999_999_999,
        ] {
            let v = decode(&json!(dec_b64(x)), &t, "__u").unwrap().unwrap();
            assert_eq!(v, Value::Decimal(x, 2));
        }
        let to = PrimitiveType::Decimal {
            precision: 12,
            scale: 1,
        };
        assert_eq!(
            convert(&Value::Decimal(12345, 2), &to).unwrap(),
            Cell::Decimal(1235)
        );
        assert_eq!(
            convert(&Value::Decimal(-12345, 2), &to).unwrap(),
            Cell::Decimal(-1235)
        );
        assert_eq!(
            convert(&Value::Decimal(12344, 2), &to).unwrap(),
            Cell::Decimal(1234)
        );
        let narrow = PrimitiveType::Decimal {
            precision: 3,
            scale: 0,
        };
        assert!(convert(&Value::Decimal(123456, 2), &narrow).is_err());
    }

    #[test]
    fn variable_scale_decimal_and_integers() {
        let t = src(
            "struct",
            Some("io.debezium.data.VariableScaleDecimal"),
            None,
        );
        let v = decode(&json!({"scale": 3, "value": dec_b64(-1500)}), &t, "")
            .unwrap()
            .unwrap();
        assert_eq!(v, Value::Decimal(-1500, 3));
        assert_eq!(
            convert(
                &v,
                &PrimitiveType::Decimal {
                    precision: 38,
                    scale: 10
                }
            )
            .unwrap(),
            Cell::Decimal(-15_000_000_000)
        );
        assert!(convert(&Value::Decimal(1500, 3), &PrimitiveType::Long).is_err());
        assert_eq!(
            convert(&Value::Decimal(15000, 3), &PrimitiveType::Long).unwrap(),
            Cell::I64(15)
        );
        assert_eq!(
            convert(
                &Value::Int(7),
                &PrimitiveType::Decimal {
                    precision: 10,
                    scale: 0
                }
            )
            .unwrap(),
            Cell::Decimal(7)
        );
        assert!(convert(&Value::Int(1 << 40), &PrimitiveType::Int).is_err());
        assert_eq!(decimal_text(5, 3), "0.005");
        assert_eq!(decimal_text(-12345, 2), "-123.45");
        assert_eq!(decimal_text(12, -2), "1200");
    }

    #[test]
    fn forty_digit_numbers_round_to_the_column() {
        // 1/7 as Oracle stores it: 40 significant digits, scale 40.
        let digits = "1428571428571428571428571428571428571429";
        let n: Vec<u8> = {
            // decimal text → big-endian bytes
            let mut num: Vec<u8> = digits.bytes().map(|b| b - b'0').collect();
            let mut out = vec![];
            while num.iter().any(|x| *x != 0) {
                let mut rem = 0u32;
                for d in num.iter_mut() {
                    let cur = rem * 10 + *d as u32;
                    *d = (cur / 256) as u8;
                    rem = cur % 256;
                }
                out.push(rem as u8);
            }
            out.push(0);
            out.reverse();
            out
        };
        let v = decode(
            &json!({"scale": 40, "value": B64.encode(&n)}),
            &SrcType::VariableDecimal,
            "",
        )
        .unwrap()
        .unwrap();
        assert_eq!(v, Value::WideDecimal(false, digits.into(), 40));
        let to = PrimitiveType::Decimal {
            precision: 38,
            scale: 10,
        };
        assert_eq!(convert(&v, &to).unwrap(), Cell::Decimal(1_428_571_429));
        let neg = decimal_value(&[0xff, 0x00], 2);
        assert_eq!(neg, Value::Decimal(-256, 2));
        assert_eq!(narrow(true, "99995", 4, 2).unwrap(), -1000);
    }

    #[test]
    fn times_land_in_microseconds() {
        let ms = src("int64", Some("io.debezium.time.Timestamp"), None);
        let v = decode(&json!(1_700_000_000_123i64), &ms, "")
            .unwrap()
            .unwrap();
        assert_eq!(
            convert(&v, &PrimitiveType::Timestamp).unwrap(),
            Cell::I64(1_700_000_000_123_000)
        );
        let ns = src("int64", Some("io.debezium.time.NanoTimestamp"), None);
        let v = decode(&json!(1_700_000_000_123_456_789i64), &ns, "")
            .unwrap()
            .unwrap();
        assert_eq!(
            convert(&v, &PrimitiveType::Timestamp).unwrap(),
            Cell::I64(1_700_000_000_123_456)
        );
        let neg = decode(&json!(-1i64), &ns, "").unwrap().unwrap();
        assert_eq!(
            convert(&neg, &PrimitiveType::Timestamp).unwrap(),
            Cell::I64(-1)
        );
        let z = src("string", Some("io.debezium.time.ZonedTimestamp"), None);
        let v = decode(&json!("2024-01-01T02:00:00.5+02:00"), &z, "")
            .unwrap()
            .unwrap();
        assert_eq!(
            convert(&v, &PrimitiveType::Timestamptz).unwrap(),
            Cell::I64(1_704_067_200_500_000)
        );
        let d = src("int32", Some("io.debezium.time.Date"), None);
        let v = decode(&json!(19723), &d, "").unwrap().unwrap();
        assert_eq!(convert(&v, &PrimitiveType::Date).unwrap(), Cell::I32(19723));
        assert_eq!(
            convert(&v, &PrimitiveType::Timestamp).unwrap(),
            Cell::I64(19723 * 86_400_000_000)
        );
    }

    #[test]
    fn placeholders_and_mismatches() {
        let t = src("string", None, None);
        assert_eq!(decode(&json!("__u"), &t, "__u").unwrap(), None);
        let b = src("bytes", None, None);
        assert_eq!(decode(&json!(B64.encode("__u")), &b, "__u").unwrap(), None);
        assert_eq!(decode(&Json::Null, &t, "__u").unwrap(), Some(Value::Null));
        assert!(convert(&Value::Bytes(vec![1]), &PrimitiveType::Long).is_err());
        assert!(decode(&json!("x"), &src("int32", None, None), "").is_err());
    }
}
