//! Oracle types → Debezium schemas and values (RFC 0302 §6). The recordings under
//! `conformance/golden/` are the specification; each rule here names the recording it matches.
//!
//! Values arrive three ways and are normalised to text before conversion:
//! - snapshot: `SELECT` with `TO_CHAR` per type (see [`snapshot_expr`]);
//! - streaming: `SQL_REDO` literals (`'1.5'`, `TO_DATE(…)`, `HEXTORAW(…)`, `UNISTR(…)`);
//! - hybrid: raw storage bytes when LogMiner could not decode a row ([`from_raw`]).

use crate::catalog::OraColumn;
use crate::rawval;
use crate::redo::Lit;
use anyhow::{Result, anyhow, bail};
use cdc_core::logical::{self, BigDecimal, DateTime};
use cdc_core::schema::{Schema, Type};
use serde_json::{Value as Json, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalMode {
    Precise,
    Double,
    String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeMode {
    Adaptive,
    Connect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryMode {
    Bytes,
    Base64,
    Base64UrlSafe,
    Hex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalMode {
    Numeric,
    String,
}

#[derive(Debug, Clone)]
pub struct Modes {
    pub decimal: DecimalMode,
    pub time: TimeMode,
    pub binary: BinaryMode,
    pub interval: IntervalMode,
    pub placeholder: String,
}

impl Default for Modes {
    fn default() -> Self {
        Modes {
            decimal: DecimalMode::Precise,
            time: TimeMode::Adaptive,
            binary: BinaryMode::Bytes,
            interval: IntervalMode::Numeric,
            placeholder: "__debezium_unavailable_value".into(),
        }
    }
}

/// How a column is represented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Int(Type),
    Decimal { scale: i32 },
    VariableDecimal,
    Float32,
    Float64,
    Text,
    NText,
    Date,
    Timestamp { digits: u32 },
    TimestampTz { digits: u32 },
    TimestampLtz { digits: u32 },
    IntervalYm,
    IntervalDs,
    Raw,
    Clob,
    Blob,
}

pub fn kind(c: &OraColumn) -> Option<Kind> {
    Some(match c.base_type().as_str() {
        "NUMBER" => match (c.precision, c.scale) {
            (None, None) => Kind::VariableDecimal,
            (p, Some(s)) if s <= 0 => {
                // Integer columns: NUMBER(p, s ≤ 0) by p - s (recording: types-numeric).
                let digits = p.unwrap_or(38) as i32 - s;
                if digits < 3 {
                    Kind::Int(Type::Int8)
                } else if digits < 5 {
                    Kind::Int(Type::Int16)
                } else if digits < 10 {
                    Kind::Int(Type::Int32)
                } else if digits < 19 {
                    Kind::Int(Type::Int64)
                } else {
                    Kind::Decimal { scale: s }
                }
            }
            (_, Some(s)) => Kind::Decimal { scale: s },
            (Some(_), None) => Kind::VariableDecimal,
        },
        "FLOAT" => Kind::VariableDecimal,
        "BINARY_FLOAT" => Kind::Float32,
        "BINARY_DOUBLE" => Kind::Float64,
        "VARCHAR2" | "CHAR" => Kind::Text,
        "NVARCHAR2" | "NCHAR" => Kind::NText,
        "DATE" => Kind::Date,
        "TIMESTAMP" => Kind::Timestamp {
            digits: c.fraction_digits(),
        },
        "TIMESTAMP WITH TIME ZONE" => Kind::TimestampTz {
            digits: c.fraction_digits(),
        },
        "TIMESTAMP WITH LOCAL TIME ZONE" => Kind::TimestampLtz {
            digits: c.fraction_digits(),
        },
        "INTERVAL YEAR TO MONTH" => Kind::IntervalYm,
        "INTERVAL DAY TO SECOND" => Kind::IntervalDs,
        "RAW" => Kind::Raw,
        "CLOB" | "NCLOB" => Kind::Clob,
        "BLOB" => Kind::Blob,
        _ => return None,
    })
}

fn named(t: Type, name: &str, optional: bool) -> Schema {
    Schema::new(t).optional(optional).named(name).version(1)
}

/// The field schema of a column.
pub fn schema(c: &OraColumn, k: Kind, m: &Modes) -> Schema {
    let opt = c.nullable;
    match k {
        Kind::Int(t) => Schema::new(t).optional(opt),
        Kind::Decimal { scale } => match m.decimal {
            DecimalMode::Precise => logical::decimal_schema(scale, c.precision, opt),
            DecimalMode::Double => Schema::new(Type::Float64).optional(opt),
            DecimalMode::String => Schema::new(Type::String).optional(opt),
        },
        Kind::VariableDecimal => match m.decimal {
            DecimalMode::Precise => logical::variable_scale_decimal_schema(opt),
            DecimalMode::Double => Schema::new(Type::Float64).optional(opt),
            DecimalMode::String => Schema::new(Type::String).optional(opt),
        },
        Kind::Float32 => Schema::new(Type::Float32).optional(opt),
        Kind::Float64 => Schema::new(Type::Float64).optional(opt),
        Kind::Text | Kind::NText | Kind::Clob => Schema::new(Type::String).optional(opt),
        Kind::Date => match m.time {
            TimeMode::Adaptive => named(Type::Int64, logical::TIMESTAMP, opt),
            TimeMode::Connect => named(Type::Int64, "org.apache.kafka.connect.data.Timestamp", opt),
        },
        Kind::Timestamp { digits } => match m.time {
            TimeMode::Connect => named(Type::Int64, "org.apache.kafka.connect.data.Timestamp", opt),
            TimeMode::Adaptive if digits <= 3 => named(Type::Int64, logical::TIMESTAMP, opt),
            TimeMode::Adaptive if digits <= 6 => named(Type::Int64, logical::MICRO_TIMESTAMP, opt),
            TimeMode::Adaptive => named(Type::Int64, logical::NANO_TIMESTAMP, opt),
        },
        Kind::TimestampTz { .. } | Kind::TimestampLtz { .. } => {
            named(Type::String, logical::ZONED_TIMESTAMP, opt)
        }
        Kind::IntervalYm | Kind::IntervalDs => match m.interval {
            IntervalMode::Numeric => named(Type::Int64, logical::MICRO_DURATION, opt),
            IntervalMode::String => named(Type::String, logical::INTERVAL, opt),
        },
        Kind::Raw | Kind::Blob => match m.binary {
            BinaryMode::Bytes => Schema::new(Type::Bytes).optional(opt),
            _ => Schema::new(Type::String).optional(opt),
        },
    }
}

/// The select-list expression the snapshot reads a column with: everything as text in fixed formats
/// (RAW as hex), so snapshot values go through the same conversion as redo values.
pub fn snapshot_expr(c: &OraColumn, k: Kind) -> String {
    let q = format!("\"{}\"", c.name.replace('"', "\"\""));
    match k {
        Kind::Int(_) | Kind::Decimal { .. } | Kind::VariableDecimal => {
            format!("TO_CHAR({q}, 'TM9')")
        }
        Kind::Float32 | Kind::Float64 => format!("TO_CHAR({q})"),
        Kind::Date => format!("TO_CHAR({q}, 'SYYYY-MM-DD HH24:MI:SS')"),
        Kind::Timestamp { .. } => format!("TO_CHAR({q}, 'SYYYY-MM-DD HH24:MI:SS.FF9')"),
        Kind::TimestampTz { .. } => format!("TO_CHAR({q}, 'SYYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')"),
        Kind::TimestampLtz { .. } => format!(
            "TO_CHAR(SYS_EXTRACT_UTC(CAST({q} AS TIMESTAMP WITH TIME ZONE)), 'SYYYY-MM-DD HH24:MI:SS.FF9')"
        ),
        Kind::IntervalYm | Kind::IntervalDs => format!("TO_CHAR({q})"),
        Kind::Raw => format!("RAWTOHEX({q})"),
        Kind::Text | Kind::NText | Kind::Clob | Kind::Blob => q,
    }
}

/// The NLS settings every session that reads values uses: `SQL_REDO` and `TO_CHAR` follow them.
pub const NLS: &str = "ALTER SESSION SET NLS_DATE_FORMAT = 'SYYYY-MM-DD HH24:MI:SS' \
    NLS_TIMESTAMP_FORMAT = 'SYYYY-MM-DD HH24:MI:SS.FF9' \
    NLS_TIMESTAMP_TZ_FORMAT = 'SYYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM' \
    NLS_NUMERIC_CHARACTERS = '.,' TIME_ZONE = '+00:00'";

fn number(text: &str) -> Result<BigDecimal> {
    BigDecimal::parse(text).ok_or_else(|| anyhow!("not a number: {text}"))
}

fn integer(d: &BigDecimal) -> Result<i64> {
    let d = d
        .rescale(0)
        .ok_or_else(|| anyhow!("{} has a fraction", d.to_plain_string()))?;
    let s = format!("{}{}", if d.negative { "-" } else { "" }, d.digits);
    Ok(s.parse()?)
}

/// A float as Java prints it: shortest text for the value's own width.
fn float_json(v: f64, single: bool) -> Json {
    if !v.is_finite() {
        return json!(v.to_string());
    }
    if single {
        let s = format!("{}", v as f32);
        json!(s.parse::<f64>().unwrap_or(v))
    } else {
        json!(v)
    }
}

fn parse_float(text: &str) -> Result<f64> {
    let t = text.trim();
    match t {
        "Inf" | "BINARY_DOUBLE_INFINITY" | "BINARY_FLOAT_INFINITY" => Ok(f64::INFINITY),
        "-Inf" | "-BINARY_DOUBLE_INFINITY" | "-BINARY_FLOAT_INFINITY" => Ok(f64::NEG_INFINITY),
        "Nan" | "NaN" | "BINARY_DOUBLE_NAN" | "BINARY_FLOAT_NAN" => Ok(f64::NAN),
        _ => Ok(t.parse()?),
    }
}

/// `+01-02` / `-01-06` → total months.
fn ym_months(t: &str) -> Result<i64> {
    let t = t.trim();
    let (neg, r) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.trim_start_matches('+')),
    };
    let (y, m) = r
        .split_once('-')
        .ok_or_else(|| anyhow!("bad year-month interval {t}"))?;
    let v = y.trim().parse::<i64>()? * 12 + m.trim().parse::<i64>()?;
    Ok(if neg { -v } else { v })
}

/// `+03 04:05:06.789000` → microseconds.
fn ds_micros(t: &str) -> Result<i64> {
    let t = t.trim();
    let (neg, r) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.trim_start_matches('+')),
    };
    let (d, hms) = r
        .split_once(' ')
        .ok_or_else(|| anyhow!("bad day-second interval {t}"))?;
    let (hms, frac) = hms.split_once('.').unwrap_or((hms, ""));
    let mut it = hms.split(':');
    let h: i64 = it.next().unwrap_or("0").parse()?;
    let mi: i64 = it.next().unwrap_or("0").parse()?;
    let s: i64 = it.next().unwrap_or("0").parse()?;
    let micros: i64 = if frac.is_empty() {
        0
    } else {
        format!("{:0<6}", &frac[..frac.len().min(6)]).parse()?
    };
    let v =
        ((d.trim().parse::<i64>()? * 24 + h) * 60 + mi) * 60 * 1_000_000 + s * 1_000_000 + micros;
    Ok(if neg { -v } else { v })
}

/// Debezium's MicroDuration for months: a month is 365.25 / 12 days (recording: types-time).
fn months_to_micros(months: i64) -> i64 {
    months * 2_629_800 * 1_000_000
}

/// `2026-12-15 10:11:12.123456000 +05:30` → ISO with the offset and `digits` fraction digits.
fn zoned(text: &str, digits: u32) -> Result<String> {
    let t = text.trim();
    let (dt, off) = t
        .rsplit_once(' ')
        .ok_or_else(|| anyhow!("bad TIMESTAMP WITH TIME ZONE {t}"))?;
    let d = DateTime::parse(dt).ok_or_else(|| anyhow!("bad timestamp {dt}"))?;
    let off = if off == "+00:00" || off == "-00:00" {
        "Z".to_string()
    } else {
        off.to_string()
    };
    Ok(format!("{}{}", iso_digits(&d, digits), off))
}

fn iso_digits(d: &DateTime, digits: u32) -> String {
    let mut s = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        d.year, d.month, d.day, d.hour, d.minute, d.second
    );
    if digits > 0 {
        let n = format!("{:09}", d.nanos);
        s.push('.');
        s.push_str(&n[..digits.min(9) as usize]);
    }
    s
}

fn binary(bytes: &[u8], m: &Modes) -> Json {
    use base64::Engine;
    match m.binary {
        BinaryMode::Bytes | BinaryMode::Base64 => logical::b64(bytes),
        BinaryMode::Base64UrlSafe => json!(base64::engine::general_purpose::URL_SAFE.encode(bytes)),
        BinaryMode::Hex => json!(bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()),
    }
}

fn decimal_value(d: &BigDecimal, scale: Option<i32>, m: &Modes) -> Result<Json> {
    Ok(match m.decimal {
        DecimalMode::Double => json!(d.to_f64()),
        DecimalMode::String => json!(d.to_plain_string()),
        DecimalMode::Precise => match scale {
            Some(s) => {
                let r = d
                    .rescale(s)
                    .ok_or_else(|| anyhow!("{} does not fit scale {s}", d.to_plain_string()))?;
                logical::b64(&r.unscaled_bytes())
            }
            None => logical::variable_scale_decimal(d),
        },
    })
}

/// Converts a value given as text (snapshot `TO_CHAR`, or a redo string literal / function argument).
pub fn from_text(k: Kind, text: &str, m: &Modes) -> Result<Json> {
    Ok(match k {
        Kind::Int(_) => json!(integer(&number(text)?)?),
        Kind::Decimal { scale } => decimal_value(&number(text)?, Some(scale), m)?,
        Kind::VariableDecimal => decimal_value(&number(text)?, None, m)?,
        Kind::Float32 => float_json(parse_float(text)?, true),
        Kind::Float64 => float_json(parse_float(text)?, false),
        Kind::Text | Kind::NText | Kind::Clob => json!(text),
        Kind::Date => {
            let d = DateTime::parse(text).ok_or_else(|| anyhow!("bad DATE {text}"))?;
            json!(d.epoch_millis())
        }
        Kind::Timestamp { digits } => {
            let d = DateTime::parse(text).ok_or_else(|| anyhow!("bad TIMESTAMP {text}"))?;
            match m.time {
                TimeMode::Connect => json!(d.epoch_millis()),
                TimeMode::Adaptive if digits <= 3 => json!(d.epoch_millis()),
                TimeMode::Adaptive if digits <= 6 => json!(d.epoch_micros()),
                TimeMode::Adaptive => json!(d.epoch_nanos() as i64),
            }
        }
        Kind::TimestampTz { digits } => json!(zoned(text, digits)?),
        Kind::TimestampLtz { digits } => {
            let d = DateTime::parse(text.trim()).ok_or_else(|| anyhow!("bad TIMESTAMP {text}"))?;
            json!(format!("{}Z", iso_digits(&d, digits)))
        }
        Kind::IntervalYm => match m.interval {
            IntervalMode::Numeric => json!(months_to_micros(ym_months(text)?)),
            IntervalMode::String => json!(text.trim()),
        },
        Kind::IntervalDs => match m.interval {
            IntervalMode::Numeric => json!(ds_micros(text)?),
            IntervalMode::String => json!(text.trim()),
        },
        Kind::Raw | Kind::Blob => binary(&rawval::hex(text.trim()).map_err(|e| anyhow!(e))?, m),
    })
}

/// The placeholder for a value the redo does not carry (LOB columns).
pub fn unavailable(k: Kind, m: &Modes) -> Json {
    match k {
        Kind::Blob | Kind::Raw => binary(m.placeholder.as_bytes(), m),
        _ => json!(m.placeholder),
    }
}

/// Converts a `SQL_REDO` literal.
pub fn from_redo(k: Kind, lit: &Lit, m: &Modes) -> Result<Json> {
    match lit {
        Lit::Null => Ok(Json::Null),
        Lit::Str(s) | Lit::Bare(s) => match k {
            // An empty string is NULL in Oracle; LogMiner writes NULL, but be safe.
            Kind::Raw | Kind::Blob if s.is_empty() => Ok(Json::Null),
            Kind::Raw | Kind::Blob => from_text(k, s, m),
            _ => from_text(k, s, m),
        },
        Lit::Func { name, args } => {
            let first = match args.first() {
                Some(Lit::Str(s)) | Some(Lit::Bare(s)) => Some(s.as_str()),
                _ => None,
            };
            match (name.as_str(), first) {
                ("EMPTY_CLOB" | "EMPTY_BLOB", _) => Ok(Json::Null),
                ("UNISTR", Some(s)) => Ok(json!(crate::redo::unistr(s).map_err(|e| anyhow!(e))?)),
                ("HEXTORAW", Some(s)) => from_text(k, s, m),
                (
                    "TO_DATE" | "TO_TIMESTAMP" | "TO_TIMESTAMP_TZ" | "TO_YMINTERVAL"
                    | "TO_DSINTERVAL" | "TO_BINARY_DOUBLE" | "TO_BINARY_FLOAT" | "TO_NUMBER",
                    Some(s),
                ) => from_text(k, s, m),
                _ => bail!("unsupported redo value {name}(…) for {k:?}"),
            }
        }
    }
}

/// Converts raw storage bytes (`COL n = HEXTORAW(…)` rows; the hybrid strategy).
pub fn from_raw(k: Kind, hex: &str, m: &Modes) -> Result<Json> {
    let b = rawval::hex(hex).map_err(|e| anyhow!(e))?;
    let e = |x: String| anyhow!(x);
    Ok(match k {
        Kind::Int(_) | Kind::Decimal { .. } | Kind::VariableDecimal => {
            from_text(k, &rawval::number(&b).map_err(e)?, m)?
        }
        Kind::Float32 | Kind::Float64 => {
            float_json(rawval::binary_float(&b).map_err(e)?, k == Kind::Float32)
        }
        Kind::Text => json!(rawval::varchar(&b).map_err(e)?),
        Kind::NText => json!(rawval::nvarchar(&b).map_err(e)?),
        Kind::Date | Kind::Timestamp { .. } => from_text(k, &rawval::date(&b).map_err(e)?, m)?,
        Kind::Raw => binary(&b, m),
        Kind::TimestampTz { digits } => {
            let (utc, off) = rawval::timestamp_tz(&b).map_err(e)?;
            let d = DateTime::parse(&utc).ok_or_else(|| anyhow!("bad timestamp"))?;
            match off {
                None => bail!(
                    "TIMESTAMP WITH TIME ZONE with a region id cannot be decoded from raw bytes"
                ),
                Some(o) => {
                    let local =
                        DateTime::from_epoch_seconds(d.epoch_seconds() + o as i64 * 60, d.nanos);
                    let sign = if o < 0 { '-' } else { '+' };
                    let text = format!(
                        "{} {sign}{:02}:{:02}",
                        iso_digits(&local, 9).replace('T', " "),
                        o.abs() / 60,
                        o.abs() % 60
                    );
                    json!(zoned(&text, digits)?)
                }
            }
        }
        other => bail!("no raw decoder for {other:?}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str, p: Option<u32>, s: Option<i32>) -> OraColumn {
        OraColumn {
            name: "X".into(),
            data_type: t.into(),
            length: 0,
            precision: p,
            scale: s,
            char_length: 0,
            nullable: true,
            position: 1,
            default: None,
        }
    }

    #[test]
    fn time_values_match_the_types_time_recording() {
        let m = Modes::default();
        let t = |ty: &str, s: Option<i32>, text: &str| {
            from_text(kind(&col(ty, None, s)).unwrap(), text, &m).unwrap()
        };
        assert_eq!(
            t("DATE", None, " 2026-12-15 10:11:12"),
            json!(1797329472000i64)
        );
        assert_eq!(
            t("DATE", None, " 1900-01-01 00:00:00"),
            json!(-2208988800000i64)
        );
        assert_eq!(
            t("TIMESTAMP(0)", Some(0), " 1969-12-31 23:59:59.000000000"),
            json!(-1000)
        );
        assert_eq!(
            t("TIMESTAMP(3)", Some(3), "1970-01-01 00:00:00.001000000"),
            json!(1)
        );
        assert_eq!(
            t("TIMESTAMP(6)", Some(6), "2099-12-31 23:59:59.999999000"),
            json!(4102444799999999i64)
        );
        assert_eq!(
            t("TIMESTAMP(9)", Some(9), "2000-02-29 00:00:00.000000001"),
            json!(951782400000000001i64)
        );
        assert_eq!(
            t(
                "TIMESTAMP(6) WITH TIME ZONE",
                Some(6),
                "2026-12-15 10:11:12.123456000 +05:30"
            ),
            json!("2026-12-15T10:11:12.123456+05:30")
        );
        assert_eq!(
            t(
                "TIMESTAMP(6) WITH TIME ZONE",
                Some(6),
                "2026-06-01 00:00:00.000000000 -08:00"
            ),
            json!("2026-06-01T00:00:00.000000-08:00")
        );
        assert_eq!(
            t(
                "TIMESTAMP(6) WITH LOCAL TIME ZONE",
                Some(6),
                "2026-06-01 12:00:00.000000000"
            ),
            json!("2026-06-01T12:00:00.000000Z")
        );
        assert_eq!(
            t("INTERVAL YEAR(2) TO MONTH", Some(0), "+01-02"),
            json!(36817200000000i64)
        );
        assert_eq!(
            t("INTERVAL YEAR(2) TO MONTH", Some(0), "-01-06"),
            json!(-47336400000000i64)
        );
        assert_eq!(
            t(
                "INTERVAL DAY(3) TO SECOND(6)",
                Some(6),
                "+003 04:05:06.789000"
            ),
            json!(273906789000i64)
        );
        assert_eq!(
            t(
                "INTERVAL DAY(3) TO SECOND(6)",
                Some(6),
                "-000 00:00:01.500000"
            ),
            json!(-1500000)
        );
    }

    #[test]
    fn numbers_and_binary() {
        let m = Modes::default();
        let n =
            |p, s, text: &str| from_text(kind(&col("NUMBER", p, s)).unwrap(), text, &m).unwrap();
        assert_eq!(n(Some(10), Some(0), "42"), json!(42));
        assert_eq!(n(Some(12), Some(2), "10.5"), json!("BBo="));
        assert_eq!(n(None, None, "3.25"), json!({"scale": 2, "value": "AUU="}));
        assert_eq!(
            kind(&col("NUMBER", Some(2), Some(0))),
            Some(Kind::Int(Type::Int8))
        );
        assert_eq!(
            kind(&col("NUMBER", Some(38), Some(0))),
            Some(Kind::Decimal { scale: 0 })
        );
        assert_eq!(
            from_text(Kind::Raw, "00FF10AB", &m).unwrap(),
            json!("AP8Qqw==")
        );
        assert_eq!(
            unavailable(Kind::Blob, &m),
            json!("X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ==")
        );
        assert_eq!(float_json(0.1f32 as f64, true), json!(0.1));
    }

    #[test]
    fn redo_literals() {
        let m = Modes::default();
        let r = crate::redo::parse(r#"insert into "A"."T"("D","N","U","C") values (TO_DATE(' 2026-12-15 10:11:12', 'SYYYY-MM-DD HH24:MI:SS'),'1.5',UNISTR('\00fc'),EMPTY_CLOB());"#).unwrap();
        assert_eq!(
            from_redo(Kind::Date, &r.after[0].1, &m).unwrap(),
            json!(1797329472000i64)
        );
        assert_eq!(
            from_redo(Kind::VariableDecimal, &r.after[1].1, &m).unwrap(),
            json!({"scale": 1, "value": "Dw=="})
        );
        assert_eq!(
            from_redo(Kind::NText, &r.after[2].1, &m).unwrap(),
            json!("ü")
        );
        assert_eq!(
            from_redo(Kind::Clob, &r.after[3].1, &m).unwrap(),
            Json::Null
        );
    }
}
