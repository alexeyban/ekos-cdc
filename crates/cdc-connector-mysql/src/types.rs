//! MySQL column types as Debezium 3.7.1's MySQL connector emits them (EKOS RFC 0306 §3), in every handling
//! mode. Values arrive two ways: as text (the snapshot reads with the text protocol; defaults are text) and
//! as binlog row values. Both end in the same encoders, so a snapshot row and a streamed row of the same
//! data are equal.

use crate::json;
use anyhow::{Context, Result, bail};
use cdc_core::config::Config;
use cdc_core::logical::{self, BigDecimal, DateTime};
use cdc_core::schema::{Schema, Type};
use ekos_ddl_replay::ColumnDef;
use mysql::Value as MyValue;
use mysql::binlog::value::BinlogValue;
use regex::Regex;
use serde_json::{Value as Json, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalMode {
    Precise,
    Double,
    String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeMode {
    /// `adaptive_time_microseconds`, MySQL's default.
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

/// The handling modes (`*.handling.mode`, `time.precision.mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Modes {
    pub decimal: DecimalMode,
    pub time: TimeMode,
    /// `bigint.unsigned.handling.mode=precise`.
    pub bigint_precise: bool,
    pub binary: BinaryMode,
}

impl Default for Modes {
    fn default() -> Self {
        Modes {
            decimal: DecimalMode::Precise,
            time: TimeMode::Adaptive,
            bigint_precise: false,
            binary: BinaryMode::Bytes,
        }
    }
}

impl Modes {
    pub fn from_config(c: &Config) -> Result<Self> {
        let decimal = match c.str_or("decimal.handling.mode", "precise")?.as_str() {
            "precise" => DecimalMode::Precise,
            "double" => DecimalMode::Double,
            "string" => DecimalMode::String,
            o => bail!("decimal.handling.mode `{o}` (precise, double, string)"),
        };
        let time = match c
            .str_or("time.precision.mode", "adaptive_time_microseconds")?
            .as_str()
        {
            "adaptive_time_microseconds" => TimeMode::Adaptive,
            "connect" => TimeMode::Connect,
            o => bail!("time.precision.mode `{o}` (adaptive_time_microseconds, connect)"),
        };
        let bigint_precise = match c.str_or("bigint.unsigned.handling.mode", "long")?.as_str() {
            "long" => false,
            "precise" => true,
            o => bail!("bigint.unsigned.handling.mode `{o}` (long, precise)"),
        };
        let binary = match c.str_or("binary.handling.mode", "bytes")?.as_str() {
            "bytes" => BinaryMode::Bytes,
            "base64" => BinaryMode::Base64,
            "base64-url-safe" => BinaryMode::Base64UrlSafe,
            "hex" => BinaryMode::Hex,
            o => bail!("binary.handling.mode `{o}` (bytes, base64, base64-url-safe, hex)"),
        };
        Ok(Modes {
            decimal,
            time,
            bigint_precise,
            binary,
        })
    }
}

/// `message.key.columns`: `db.table:c1,c2;…`, table patterns as regular expressions.
#[derive(Debug, Clone, Default)]
pub struct KeyColumns(Vec<(Regex, Vec<String>)>);

impl KeyColumns {
    pub fn parse(v: &str) -> Result<Self> {
        let mut out = vec![];
        for entry in v.split(';').map(str::trim).filter(|e| !e.is_empty()) {
            let (t, cols) = entry.rsplit_once(':').with_context(|| {
                format!("message.key.columns entry `{entry}` needs `table:columns`")
            })?;
            let re = Regex::new(&format!("(?i)^(?:{t})$"))
                .with_context(|| format!("bad table pattern `{t}`"))?;
            let cols = cols
                .split(',')
                .map(|c| c.trim().to_string())
                .filter(|c| !c.is_empty())
                .collect();
            out.push((re, cols));
        }
        Ok(KeyColumns(out))
    }

    pub fn for_table(&self, db: &str, table: &str) -> Option<&[String]> {
        let two = format!("{db}.{table}");
        self.0
            .iter()
            .find(|(r, _)| r.is_match(&two))
            .map(|(_, c)| c.as_slice())
    }
}

/// How a column's values become JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Int8,
    Int16,
    Int32,
    Int64,
    /// `BIGINT UNSIGNED`: `long` (wrapped) or `precise` (Decimal).
    UBig,
    Decimal,
    Float,
    Double,
    /// `BIT(1)`.
    Bool,
    /// `BIT(n)`, n > 1: little-endian bytes.
    Bits,
    Year,
    Text,
    Enum,
    Set,
    Json,
    Binary,
    Date,
    Time,
    DateTime,
    Timestamp,
}

/// The column's kind; `None`: not supported (spatial types, `VECTOR`), the column is left out.
pub fn kind(c: &ColumnDef) -> Option<Kind> {
    Some(match c.data_type.as_str() {
        "tinyint" if c.unsigned => Kind::Int16,
        "tinyint" => Kind::Int8,
        "smallint" if c.unsigned => Kind::Int32,
        "smallint" => Kind::Int16,
        "mediumint" => Kind::Int32,
        "int" | "integer" if c.unsigned => Kind::Int64,
        "int" | "integer" => Kind::Int32,
        "bigint" if c.unsigned => Kind::UBig,
        "bigint" => Kind::Int64,
        "decimal" | "numeric" | "dec" | "fixed" => Kind::Decimal,
        "float" => Kind::Float,
        "double" | "real" => Kind::Double,
        "bit" if c.length.unwrap_or(1) <= 1 => Kind::Bool,
        "bit" => Kind::Bits,
        "year" => Kind::Year,
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => Kind::Text,
        "enum" => Kind::Enum,
        "set" => Kind::Set,
        "json" => Kind::Json,
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => Kind::Binary,
        "date" => Kind::Date,
        "time" => Kind::Time,
        "datetime" => Kind::DateTime,
        "timestamp" => Kind::Timestamp,
        _ => return None,
    })
}

/// The spatial types: their bytes in MySQL's own form, an SRID and WKB, as a batch read gets them. A change
/// leaves them out, as Debezium's connector carries them otherwise.
pub const SPATIAL: &[&str] = &[
    "geometry",
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
    "geomcollection",
    "geometrycollection",
];

/// A column's kind when a table is read whole (EKOS RFC 0308 §6): [`kind`], and the spatial types as bytes.
pub fn read_kind(c: &ColumnDef) -> Option<Kind> {
    kind(c).or_else(|| {
        SPATIAL
            .contains(&c.data_type.as_str())
            .then_some(Kind::Binary)
    })
}

fn fsp(c: &ColumnDef) -> u32 {
    c.fsp.unwrap_or(0)
}

/// The Connect schema of a column, without its optional flag and default.
fn base_schema(c: &ColumnDef, k: Kind, m: &Modes) -> Schema {
    let named = |t: Type, n: &str| Schema::new(t).named(n).version(1);
    match k {
        Kind::Int8 => Schema::new(Type::Int8),
        Kind::Int16 => Schema::new(Type::Int16),
        Kind::Int32 => Schema::new(Type::Int32),
        Kind::Int64 => Schema::new(Type::Int64),
        Kind::UBig if m.bigint_precise => logical::decimal_schema(0, Some(20), false),
        Kind::UBig => Schema::new(Type::Int64),
        Kind::Decimal => match m.decimal {
            DecimalMode::Precise => logical::decimal_schema(
                c.scale.unwrap_or(0) as i32,
                Some(c.precision.unwrap_or(10)),
                false,
            ),
            DecimalMode::Double => Schema::new(Type::Float64),
            DecimalMode::String => Schema::new(Type::String),
        },
        Kind::Float => Schema::new(Type::Float32),
        Kind::Double => Schema::new(Type::Float64),
        Kind::Bool => Schema::new(Type::Boolean),
        Kind::Bits => named(Type::Bytes, "io.debezium.data.Bits")
            .param("length", c.length.unwrap_or(1).to_string()),
        Kind::Year => named(Type::Int32, "io.debezium.time.Year"),
        Kind::Text => Schema::new(Type::String),
        Kind::Enum => named(Type::String, logical::ENUM).param("allowed", c.values.join(",")),
        Kind::Set => {
            named(Type::String, "io.debezium.data.EnumSet").param("allowed", c.values.join(","))
        }
        Kind::Json => named(Type::String, "io.debezium.data.Json"),
        Kind::Binary => match m.binary {
            BinaryMode::Bytes => Schema::new(Type::Bytes),
            _ => Schema::new(Type::String),
        },
        Kind::Date => match m.time {
            TimeMode::Adaptive => named(Type::Int32, "io.debezium.time.Date"),
            TimeMode::Connect => named(Type::Int32, "org.apache.kafka.connect.data.Date"),
        },
        Kind::Time => match m.time {
            TimeMode::Adaptive => named(Type::Int64, "io.debezium.time.MicroTime"),
            TimeMode::Connect => named(Type::Int32, "org.apache.kafka.connect.data.Time"),
        },
        Kind::DateTime => match m.time {
            TimeMode::Adaptive if fsp(c) <= 3 => named(Type::Int64, logical::TIMESTAMP),
            TimeMode::Adaptive => named(Type::Int64, logical::MICRO_TIMESTAMP),
            TimeMode::Connect => named(Type::Int64, "org.apache.kafka.connect.data.Timestamp"),
        },
        Kind::Timestamp => named(Type::String, logical::ZONED_TIMESTAMP),
    }
}

/// The column's field schema: optional when nullable, with its default when it has a constant one.
pub fn schema(c: &ColumnDef, k: Kind, m: &Modes) -> Schema {
    let s = base_schema(c, k, m).optional(c.nullable);
    match default_value(c, k, m) {
        Some(d) if !d.is_null() => s.default_value(d),
        _ => s,
    }
}

/// Whether a default is an expression rather than a constant (`CURRENT_TIMESTAMP`, `(uuid())`, `now()`).
pub fn is_expression_default(d: &str) -> bool {
    let u = d.trim().to_ascii_uppercase();
    u.starts_with('(')
        || u.starts_with("CURRENT_TIMESTAMP")
        || u.starts_with("NOW(")
        || u.starts_with("LOCALTIME")
        || u.starts_with("CURRENT_DATE")
        || u.starts_with("CURRENT_TIME")
        || u == "NULL"
}

/// A constant default as a value, the way the column's values are emitted. `None`: no default, or an
/// expression.
pub fn default_value(c: &ColumnDef, k: Kind, m: &Modes) -> Option<Json> {
    let d = c.default.as_deref()?;
    if is_expression_default(d) {
        return None;
    }
    let bytes = default_bytes(d, k)?;
    from_text(c, k, m, &bytes).ok()
}

/// A default's bytes as the text protocol would carry the value: bit literals become their bytes,
/// `TRUE`/`FALSE` become `1`/`0` for numeric columns.
fn default_bytes(d: &str, k: Kind) -> Option<Vec<u8>> {
    let bits = |digits: &str| -> Option<Vec<u8>> {
        let v = u64::from_str_radix(digits, 2).ok()?;
        let n = digits.len().div_ceil(8).max(1);
        Some(v.to_be_bytes()[8 - n..].to_vec())
    };
    if let Some(inner) = d
        .strip_prefix("b'")
        .or_else(|| d.strip_prefix("B'"))
        .and_then(|r| r.strip_suffix('\''))
    {
        return bits(inner);
    }
    if let Some(inner) = d
        .strip_prefix("x'")
        .or_else(|| d.strip_prefix("X'"))
        .and_then(|r| r.strip_suffix('\''))
    {
        return hex_decode(inner);
    }
    match k {
        Kind::Bool | Kind::Bits => {
            let v: u64 = d.trim().parse().ok()?;
            Some(v.to_be_bytes().to_vec())
        }
        Kind::Int8 | Kind::Int16 | Kind::Int32 | Kind::Int64 | Kind::UBig | Kind::Year
            if d.eq_ignore_ascii_case("true") =>
        {
            Some(b"1".to_vec())
        }
        Kind::Int8 | Kind::Int16 | Kind::Int32 | Kind::Int64 | Kind::UBig | Kind::Year
            if d.eq_ignore_ascii_case("false") =>
        {
            Some(b"0".to_vec())
        }
        _ => Some(d.as_bytes().to_vec()),
    }
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

fn hex_encode(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ------------------------------------------------------------------------------------- encoders

fn width(c: &ColumnDef) -> u32 {
    match c.data_type.as_str() {
        "tinyint" => 8,
        "smallint" => 16,
        "mediumint" => 24,
        "int" | "integer" => 32,
        _ => 64,
    }
}

fn enc_int(c: &ColumnDef, k: Kind, m: &Modes, v: i128) -> Json {
    match k {
        Kind::UBig if m.bigint_precise => {
            let d = BigDecimal::parse(&v.to_string()).expect("an integer is a decimal");
            logical::b64(&d.unscaled_bytes())
        }
        // `long`: Java's long, wrapped.
        Kind::UBig => json!(v as u64 as i64),
        Kind::Year => json!(v as i32),
        Kind::Bool => json!(v != 0),
        _ => {
            let _ = c;
            json!(v as i64)
        }
    }
}

fn enc_decimal(c: &ColumnDef, m: &Modes, text: &str) -> Result<Json> {
    let d = BigDecimal::parse(text.trim()).with_context(|| format!("decimal `{text}`"))?;
    let scale = c.scale.unwrap_or(0) as i32;
    let d = d.rescale(scale).unwrap_or(d);
    Ok(match m.decimal {
        DecimalMode::Precise => logical::b64(&d.unscaled_bytes()),
        DecimalMode::Double => json!(d.to_f64()),
        DecimalMode::String => json!(d.to_plain_string()),
    })
}

/// A `FLOAT` as Java prints the float: its shortest decimal form, read as a double.
fn enc_float(f: f32) -> Json {
    let d: f64 = f.to_string().parse().unwrap_or(f as f64);
    json!(d)
}

/// `BIT(n)` from the server's big-endian bytes: Debezium's `Bits` is little-endian, ⌈n/8⌉ bytes.
fn enc_bits(c: &ColumnDef, be: &[u8]) -> Json {
    let n = (c.length.unwrap_or(1) as usize).div_ceil(8).max(1);
    let mut le: Vec<u8> = be.iter().rev().copied().collect();
    le.resize(n, 0);
    logical::b64(&le)
}

fn enc_bytes(m: &Modes, b: &[u8]) -> Json {
    use base64::Engine;
    match m.binary {
        BinaryMode::Bytes => logical::b64(b),
        BinaryMode::Base64 => json!(base64::engine::general_purpose::STANDARD.encode(b)),
        BinaryMode::Base64UrlSafe => json!(base64::engine::general_purpose::URL_SAFE.encode(b)),
        BinaryMode::Hex => json!(hex_encode(b)),
    }
}

fn enc_date(m: &Modes, y: i64, mo: u32, d: u32) -> Json {
    if y == 0 && mo == 0 && d == 0 {
        return Json::Null;
    }
    let _ = m;
    json!(logical::days_from_civil(y, mo.max(1), d.max(1)))
}

/// A `TIME` as signed microseconds.
fn enc_time(m: &Modes, micros: i64) -> Json {
    match m.time {
        TimeMode::Adaptive => json!(micros),
        // Connect's Time is a time of day in milliseconds: a negative duration has none.
        TimeMode::Connect if micros < 0 => Json::Null,
        TimeMode::Connect => json!((micros / 1000) as i32),
    }
}

fn enc_datetime(c: &ColumnDef, m: &Modes, dt: &DateTime) -> Json {
    if dt.year == 0 && dt.month == 0 && dt.day == 0 {
        return Json::Null;
    }
    let micros = dt.epoch_micros();
    match m.time {
        TimeMode::Adaptive if fsp(c) > 3 => json!(micros),
        _ => json!(micros.div_euclid(1000)),
    }
}

/// `TIMESTAMP` as `ZonedTimestamp`: UTC, the fraction written to the column's precision.
fn enc_timestamp(c: &ColumnDef, secs: i64, micros: u32) -> Json {
    if secs == 0 && micros == 0 {
        // MySQL's zero timestamp ('0000-00-00 00:00:00').
        return Json::Null;
    }
    let dt = DateTime::from_epoch_seconds(secs, micros * 1000);
    let mut s = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second
    );
    let p = fsp(c) as usize;
    if p > 0 {
        let frac = format!("{micros:06}");
        s.push('.');
        s.push_str(&frac[..p.min(6)]);
    }
    s.push('Z');
    json!(s)
}

fn enc_set_labels(c: &ColumnDef, mask: u64) -> Json {
    let labels: Vec<&str> = c
        .values
        .iter()
        .enumerate()
        .filter(|(i, _)| *i < 64 && mask & (1u64 << i) != 0)
        .map(|(_, v)| v.as_str())
        .collect();
    json!(labels.join(","))
}

/// Text in a column's character set, as Unicode.
pub fn decode_text(charset: Option<&str>, b: &[u8]) -> String {
    match charset.unwrap_or("utf8mb4") {
        "latin1" | "cp1252" => b.iter().map(|&x| cp1252(x)).collect(),
        _ => String::from_utf8_lossy(b).into_owned(),
    }
}

/// MySQL's `latin1` is Windows-1252.
fn cp1252(b: u8) -> char {
    const HIGH: [char; 32] = [
        '\u{20AC}', '\u{0081}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}',
        '\u{2021}', '\u{02C6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{008D}',
        '\u{017D}', '\u{008F}', '\u{0090}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}',
        '\u{2022}', '\u{2013}', '\u{2014}', '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}',
        '\u{0153}', '\u{009D}', '\u{017E}', '\u{0178}',
    ];
    if (0x80..0xA0).contains(&b) {
        HIGH[(b - 0x80) as usize]
    } else {
        b as char
    }
}

/// `[-]H+:MM:SS[.ffffff]` as signed microseconds.
fn parse_time(s: &str) -> Option<i64> {
    let s = s.trim();
    let (neg, s) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s),
    };
    let (hms, frac) = s.split_once('.').unwrap_or((s, ""));
    let mut p = hms.split(':');
    let h: i64 = p.next()?.parse().ok()?;
    let mi: i64 = p.next().unwrap_or("0").parse().ok()?;
    let se: i64 = p.next().unwrap_or("0").parse().ok()?;
    let us: i64 = if frac.is_empty() {
        0
    } else {
        format!("{:0<6}", &frac[..frac.len().min(6)]).parse().ok()?
    };
    let v = ((h * 60 + mi) * 60 + se) * 1_000_000 + us;
    Some(if neg { -v } else { v })
}

// ---------------------------------------------------------------------------------- text values

/// A value from the text protocol (or a default), in the connection's character set (`utf8mb4`).
pub fn from_text(c: &ColumnDef, k: Kind, m: &Modes, b: &[u8]) -> Result<Json> {
    let text = || String::from_utf8_lossy(b).into_owned();
    Ok(match k {
        Kind::Int8 | Kind::Int16 | Kind::Int32 | Kind::Int64 | Kind::UBig | Kind::Year => {
            let t = text();
            let v: i128 = t.trim().parse().with_context(|| format!("integer `{t}`"))?;
            enc_int(c, k, m, v)
        }
        Kind::Decimal => enc_decimal(c, m, &text())?,
        Kind::Float => {
            let t = text();
            enc_float(t.trim().parse().with_context(|| format!("float `{t}`"))?)
        }
        Kind::Double => {
            let t = text();
            json!(
                t.trim()
                    .parse::<f64>()
                    .with_context(|| format!("double `{t}`"))?
            )
        }
        // The text protocol sends a BIT value as its bytes.
        Kind::Bool => json!(b.iter().any(|x| *x != 0)),
        Kind::Bits => enc_bits(c, b),
        Kind::Text | Kind::Enum | Kind::Set | Kind::Json => json!(text()),
        Kind::Binary => enc_bytes(m, b),
        Kind::Date => {
            let dt = DateTime::parse(&text()).context("date")?;
            enc_date(m, dt.year, dt.month, dt.day)
        }
        Kind::Time => enc_time(m, parse_time(&text()).context("time")?),
        Kind::DateTime => enc_datetime(c, m, &DateTime::parse(&text()).context("datetime")?),
        Kind::Timestamp => {
            let dt = DateTime::parse(&text()).context("timestamp")?;
            if dt.year == 0 {
                Json::Null
            } else {
                enc_timestamp(c, dt.epoch_seconds(), dt.nanos / 1000)
            }
        }
    })
}

/// A snapshot cell: `NULL` or the text protocol's bytes.
pub fn from_cell(c: &ColumnDef, k: Kind, m: &Modes, v: &MyValue) -> Result<Json> {
    match v {
        MyValue::NULL => Ok(Json::Null),
        MyValue::Bytes(b) => from_text(c, k, m, b),
        other => bail!("unexpected text-protocol value {other:?}"),
    }
}

// -------------------------------------------------------------------------------- binlog values

/// A value from a binlog row image. The binlog carries no signedness (`binlog_row_metadata=MINIMAL`):
/// the column's declared type says how to read the bits.
pub fn from_binlog(c: &ColumnDef, k: Kind, m: &Modes, v: &BinlogValue<'_>) -> Result<Json> {
    match v {
        BinlogValue::Value(v) => from_binlog_value(c, k, m, v),
        BinlogValue::Jsonb(j) => Ok(json!(json::render(j)?)),
        BinlogValue::JsonDiff(_) => bail!(
            "column `{}`: a partial JSON update (binlog_row_value_options=PARTIAL_JSON) is not supported",
            c.name
        ),
    }
}

fn from_binlog_value(c: &ColumnDef, k: Kind, m: &Modes, v: &MyValue) -> Result<Json> {
    Ok(match (k, v) {
        (_, MyValue::NULL) => Json::Null,
        (Kind::Enum, MyValue::Int(i)) => {
            let i = *i as usize;
            json!(if i == 0 {
                String::new()
            } else {
                c.values.get(i - 1).cloned().unwrap_or_default()
            })
        }
        (Kind::Timestamp, MyValue::Int(secs)) => enc_timestamp(c, *secs, 0),
        (_, MyValue::Int(i)) => {
            let mut v = *i as i128;
            if c.unsigned && v < 0 {
                v += 1i128 << width(c);
            }
            enc_int(c, k, m, v)
        }
        (_, MyValue::UInt(u)) => enc_int(c, k, m, *u as i128),
        (Kind::Float, MyValue::Float(f)) => enc_float(*f),
        (_, MyValue::Float(f)) => json!(*f as f64),
        (_, MyValue::Double(d)) => json!(*d),
        (Kind::Date, MyValue::Date(y, mo, d, ..)) => enc_date(m, *y as i64, *mo as u32, *d as u32),
        (Kind::DateTime, MyValue::Date(y, mo, d, h, mi, s, us)) => {
            let dt = DateTime {
                year: *y as i64,
                month: *mo as u32,
                day: *d as u32,
                hour: *h as u32,
                minute: *mi as u32,
                second: *s as u32,
                nanos: *us * 1000,
            };
            enc_datetime(c, m, &dt)
        }
        (_, MyValue::Time(neg, days, h, mi, s, us)) => {
            let v = (((*days as i64 * 24 + *h as i64) * 60 + *mi as i64) * 60 + *s as i64)
                * 1_000_000
                + *us as i64;
            enc_time(m, if *neg { -v } else { v })
        }
        (k, MyValue::Bytes(b)) => from_binlog_bytes(c, k, m, b)?,
        (k, other) => bail!(
            "column `{}` ({k:?}): unexpected binlog value {other:?}",
            c.name
        ),
    })
}

fn from_binlog_bytes(c: &ColumnDef, k: Kind, m: &Modes, b: &[u8]) -> Result<Json> {
    let ascii = || String::from_utf8_lossy(b).into_owned();
    Ok(match k {
        Kind::Decimal => enc_decimal(c, m, &ascii())?,
        Kind::Year => {
            let y: i32 = ascii().trim().parse().context("year")?;
            // A stored 0 is the year 0000, which the binlog writes as 1900 + 0.
            json!(if y == 1900 { 0 } else { y })
        }
        // TIMESTAMP2: `seconds[.micros]` since the epoch.
        Kind::Timestamp => {
            let t = ascii();
            let (s, us) = t.split_once('.').unwrap_or((&t, "0"));
            enc_timestamp(c, s.parse().context("timestamp")?, us.parse().unwrap_or(0))
        }
        Kind::Bool => json!(b.iter().any(|x| *x != 0)),
        Kind::Bits => enc_bits(c, b),
        // SET: a little-endian bitmask of the values present.
        Kind::Set => {
            let mut mask = 0u64;
            for (i, x) in b.iter().take(8).enumerate() {
                mask |= (*x as u64) << (8 * i);
            }
            enc_set_labels(c, mask)
        }
        Kind::Text => {
            let mut s = decode_text(c.charset.as_deref(), b);
            // CHAR is padded with spaces in the table and read without them, as the text protocol does.
            if c.data_type == "char" {
                s.truncate(s.trim_end_matches(' ').len());
            }
            json!(s)
        }
        Kind::Enum => json!(decode_text(c.charset.as_deref(), b)),
        Kind::Json => json!(ascii()),
        Kind::Binary => {
            // BINARY(n) is stored with its trailing zero bytes cut; the value has all n.
            if c.data_type == "binary"
                && let Some(n) = c.length
                && (b.len() as u64) < n
            {
                let mut v = b.to_vec();
                v.resize(n as usize, 0);
                enc_bytes(m, &v)
            } else {
                enc_bytes(m, b)
            }
        }
        Kind::Int8 | Kind::Int16 | Kind::Int32 | Kind::Int64 | Kind::UBig => {
            let t = ascii();
            enc_int(c, k, m, t.trim().parse().context("integer")?)
        }
        _ => bail!("column `{}` ({k:?}): unexpected binlog bytes", c.name),
    })
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_whole_read_takes_the_spatial_types_as_bytes_and_a_change_leaves_them_out() {
        for t in ["point", "geometry", "polygon", "geomcollection"] {
            let c = ColumnDef {
                name: "g".into(),
                data_type: t.into(),
                ..Default::default()
            };
            assert_eq!(kind(&c), None, "{t}");
            assert_eq!(read_kind(&c), Some(Kind::Binary), "{t}");
        }
        let v = ColumnDef {
            name: "v".into(),
            data_type: "vector".into(),
            ..Default::default()
        };
        assert_eq!(read_kind(&v), None);
    }
    use super::*;

    fn col(t: &str) -> ColumnDef {
        ColumnDef {
            name: "c".into(),
            data_type: t.into(),
            nullable: true,
            ..Default::default()
        }
    }

    #[test]
    fn recorded_values() {
        let m = Modes::default();
        let mut bit12 = col("bit");
        bit12.length = Some(12);
        assert_eq!(
            from_text(&bit12, Kind::Bits, &m, &[0x0A, 0xAA]).unwrap(),
            json!("qgo=")
        );
        let mut dec = col("decimal");
        dec.precision = Some(12);
        dec.scale = Some(4);
        assert_eq!(
            from_text(&dec, Kind::Decimal, &m, b"12345678.1234").unwrap(),
            json!("HL6Y+7I=")
        );
        assert_eq!(
            from_text(&col("float"), Kind::Float, &m, b"3.4e38").unwrap(),
            json!(3.4e38)
        );
        let mut t3 = col("time");
        t3.fsp = Some(3);
        assert_eq!(
            from_text(&t3, Kind::Time, &m, b"-00:00:01.500").unwrap(),
            json!(-1_500_000)
        );
        let mut dt3 = col("datetime");
        dt3.fsp = Some(3);
        assert_eq!(
            from_text(&dt3, Kind::DateTime, &m, b"1969-12-31 23:59:59.999").unwrap(),
            json!(-1)
        );
        let mut ts6 = col("timestamp");
        ts6.fsp = Some(6);
        assert_eq!(
            from_text(&ts6, Kind::Timestamp, &m, b"1970-01-01 00:00:01").unwrap(),
            json!("1970-01-01T00:00:01.000000Z")
        );
        let mut ubig = col("bigint");
        ubig.unsigned = true;
        assert_eq!(
            from_binlog_value(&ubig, Kind::UBig, &m, &MyValue::Int(-1)).unwrap(),
            json!(-1)
        );
        let mut b4 = col("binary");
        b4.length = Some(4);
        assert_eq!(
            from_binlog_bytes(&b4, Kind::Binary, &m, &[1]).unwrap(),
            json!("AQAAAA==")
        );
    }

    #[test]
    fn defaults() {
        let m = Modes::default();
        let mut b = col("bit");
        b.length = Some(3);
        b.default = Some("b'101'".into());
        assert_eq!(default_value(&b, Kind::Bits, &m), Some(json!("BQ==")));
        let mut ts = col("timestamp");
        ts.default = Some("CURRENT_TIMESTAMP".into());
        assert_eq!(default_value(&ts, Kind::Timestamp, &m), None);
        let mut bo = col("tinyint");
        bo.default = Some("1".into());
        assert_eq!(default_value(&bo, Kind::Int8, &m), Some(json!(1)));
    }
}
