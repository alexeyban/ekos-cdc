//! PostgreSQL column types → Debezium schemas, and PostgreSQL's text output → values (RFC 0307 §7).
//!
//! Snapshot rows (read with the simple query protocol) and `pgoutput` tuples both carry each value as
//! the type's text output, so one decoder serves both paths. Every rule here was read off Debezium
//! 3.7.1's recorded output (`conformance/golden/3.7.1.Final/postgres/types-*`, `defaults`).

use anyhow::{Context, Result, bail};
use cdc_core::config::Config;
use cdc_core::envelope::TableId;
use cdc_core::logical::{self, BigDecimal, DateTime};
use cdc_core::schema::{Schema, Type};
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
    Adaptive,
    AdaptiveTimeMicroseconds,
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

/// The value-handling modes Debezium's configuration sets.
#[derive(Debug, Clone)]
pub struct Modes {
    pub decimal: DecimalMode,
    pub time: TimeMode,
    pub binary: BinaryMode,
    pub interval: IntervalMode,
    pub placeholder: String,
}

impl Modes {
    pub fn from_config(c: &Config) -> Result<Modes> {
        Ok(Modes {
            decimal: match c.str_or("decimal.handling.mode", "precise")?.as_str() {
                "precise" => DecimalMode::Precise,
                "double" => DecimalMode::Double,
                "string" => DecimalMode::String,
                o => bail!("decimal.handling.mode `{o}`"),
            },
            time: match c.str_or("time.precision.mode", "adaptive")?.as_str() {
                "adaptive" => TimeMode::Adaptive,
                "adaptive_time_microseconds" => TimeMode::AdaptiveTimeMicroseconds,
                "connect" => TimeMode::Connect,
                o => bail!("time.precision.mode `{o}`"),
            },
            binary: match c.str_or("binary.handling.mode", "bytes")?.as_str() {
                "bytes" => BinaryMode::Bytes,
                "base64" => BinaryMode::Base64,
                "base64-url-safe" => BinaryMode::Base64UrlSafe,
                "hex" => BinaryMode::Hex,
                o => bail!("binary.handling.mode `{o}`"),
            },
            interval: match c.str_or("interval.handling.mode", "numeric")?.as_str() {
                "numeric" => IntervalMode::Numeric,
                "string" => IntervalMode::String,
                o => bail!("interval.handling.mode `{o}`"),
            },
            placeholder: c.str_or(
                "unavailable.value.placeholder",
                "__debezium_unavailable_value",
            )?,
        })
    }
}

/// `message.key.columns`: `<schema>.<table>:<col>,<col>;…`, table names as regular expressions.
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

    pub fn for_table(&self, id: &TableId) -> Option<&[String]> {
        let two = format!("{}.{}", id.schema, id.table);
        self.0
            .iter()
            .find(|(r, _)| r.is_match(&two))
            .map(|(_, c)| c.as_slice())
    }
}

/// How a column's text output becomes a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    /// `numeric(p,s)`.
    Decimal {
        scale: i32,
    },
    /// `numeric` without a type modifier.
    VariableDecimal,
    Money,
    Text,
    Uuid,
    Json,
    Xml,
    Enum,
    Bytes,
    /// `bit(1)`.
    Bit,
    /// `bit(n)`, `varbit(n)`.
    Bits {
        length: u32,
    },
    Date,
    /// `time(p)` (microseconds of the day).
    Time {
        precision: u32,
    },
    TimeTz,
    Timestamp {
        precision: u32,
    },
    TimestampTz {
        precision: u32,
    },
    Interval,
    /// An array of the element type (see [`PgColumn::element`]).
    Array,
    /// A type this connector does not map: carried as text.
    Other,
}

/// One column as the catalog states it.
#[derive(Debug, Clone, Default)]
pub struct PgColumn {
    pub name: String,
    pub type_name: String,
    pub type_oid: u32,
    /// `atttypmod`: `-1` when the type has no modifier.
    pub typmod: i32,
    pub not_null: bool,
    /// An array's element type name.
    pub element: Option<String>,
    /// An enum type's labels, in sort order.
    pub enum_labels: Vec<String>,
    /// `pg_get_expr` of the column's default.
    pub default_expr: Option<String>,
}

/// `DATE 'infinity'` / `'-infinity'` and the JDBC driver's millisecond infinities, as Debezium
/// emits them (recorded, `types-time`).
const DATE_INFINITY: i64 = 2_146_033_979;
const DATE_NEG_INFINITY: i64 = -2_147_472_691;
const MILLIS_INFINITY: i64 = 9_223_372_036_825_200_000;
const MILLIS_NEG_INFINITY: i64 = -9_223_372_036_832_400_000;

impl PgColumn {
    fn precision(&self, default: u32) -> u32 {
        if self.typmod >= 0 {
            u32::try_from(self.typmod).unwrap_or(default).min(6)
        } else {
            default
        }
    }

    pub fn kind(&self) -> Kind {
        if self.element.is_some() {
            return Kind::Array;
        }
        if !self.enum_labels.is_empty() {
            return Kind::Enum;
        }
        match self.type_name.as_str() {
            "bool" => Kind::Bool,
            "int2" => Kind::Int16,
            "int4" => Kind::Int32,
            "int8" | "oid" => Kind::Int64,
            "float4" => Kind::Float32,
            "float8" => Kind::Float64,
            "numeric" if self.typmod >= 4 => Kind::Decimal {
                scale: (self.typmod - 4) & 0xFFFF,
            },
            "numeric" => Kind::VariableDecimal,
            "money" => Kind::Money,
            "text" | "varchar" | "bpchar" | "char" | "name" | "citext" => Kind::Text,
            "uuid" => Kind::Uuid,
            "json" | "jsonb" => Kind::Json,
            "xml" => Kind::Xml,
            "bytea" => Kind::Bytes,
            "bit" if self.typmod <= 1 => Kind::Bit,
            "bit" | "varbit" => Kind::Bits {
                length: u32::try_from(self.typmod).unwrap_or(0),
            },
            "date" => Kind::Date,
            "time" => Kind::Time {
                precision: self.precision(6),
            },
            "timetz" => Kind::TimeTz,
            "timestamp" => Kind::Timestamp {
                precision: self.precision(6),
            },
            "timestamptz" => Kind::TimestampTz {
                precision: self.precision(6),
            },
            "interval" => Kind::Interval,
            _ => Kind::Other,
        }
    }

    /// An array's element, as a column of its own (the array's type modifier applies to it).
    pub fn element(&self) -> Option<PgColumn> {
        Some(PgColumn {
            name: self.name.clone(),
            type_name: self.element.clone()?,
            typmod: self.typmod,
            ..Default::default()
        })
    }

    /// `numeric(p,s)`'s precision.
    fn numeric_precision(&self) -> Option<u32> {
        (self.typmod >= 4).then(|| (((self.typmod - 4) >> 16) & 0xFFFF) as u32)
    }

    /// The column's Debezium schema, with its default when the column has one Debezium states.
    pub fn schema(&self, modes: &Modes) -> Schema {
        let s = self.schema_no_default(modes);
        match self.default_value(modes) {
            Some(d) => s.default_value(d),
            None => s,
        }
    }

    fn schema_no_default(&self, modes: &Modes) -> Schema {
        let optional = !self.not_null;
        let plain = |t: Type| Schema::new(t).optional(optional);
        let named = |t: Type, name: &str| Schema::new(t).optional(optional).named(name).version(1);
        let connect = modes.time == TimeMode::Connect;
        let decimal = |scale: i32, precision: Option<u32>| match modes.decimal {
            DecimalMode::Precise => logical::decimal_schema(scale, precision, optional),
            DecimalMode::Double => plain(Type::Float64),
            DecimalMode::String => plain(Type::String),
        };
        match self.kind() {
            Kind::Bool | Kind::Bit => plain(Type::Boolean),
            Kind::Int16 => plain(Type::Int16),
            Kind::Int32 => plain(Type::Int32),
            Kind::Int64 => plain(Type::Int64),
            Kind::Float32 => plain(Type::Float32),
            Kind::Float64 => plain(Type::Float64),
            Kind::Decimal { scale } => decimal(scale, self.numeric_precision()),
            Kind::Money => decimal(2, None),
            Kind::VariableDecimal => match modes.decimal {
                DecimalMode::Precise => logical::variable_scale_decimal_schema(optional),
                DecimalMode::Double => plain(Type::Float64),
                DecimalMode::String => plain(Type::String),
            },
            Kind::Text | Kind::Other => plain(Type::String),
            Kind::Uuid => named(Type::String, "io.debezium.data.Uuid"),
            Kind::Json => named(Type::String, "io.debezium.data.Json"),
            Kind::Xml => named(Type::String, "io.debezium.data.Xml"),
            Kind::Enum => {
                named(Type::String, logical::ENUM).param("allowed", self.enum_labels.join(","))
            }
            Kind::Bytes => match modes.binary {
                BinaryMode::Bytes => plain(Type::Bytes),
                _ => plain(Type::String),
            },
            Kind::Bits { length } => {
                named(Type::Bytes, "io.debezium.data.Bits").param("length", length.to_string())
            }
            Kind::Date if connect => named(Type::Int32, "org.apache.kafka.connect.data.Date"),
            Kind::Date => named(Type::Int32, "io.debezium.time.Date"),
            Kind::Time { .. } if connect => {
                named(Type::Int32, "org.apache.kafka.connect.data.Time")
            }
            Kind::Time { precision } if precision <= 3 && modes.time == TimeMode::Adaptive => {
                named(Type::Int32, "io.debezium.time.Time")
            }
            Kind::Time { .. } => named(Type::Int64, "io.debezium.time.MicroTime"),
            Kind::TimeTz => named(Type::String, "io.debezium.time.ZonedTime"),
            Kind::Timestamp { .. } if connect => {
                named(Type::Int64, "org.apache.kafka.connect.data.Timestamp")
            }
            Kind::Timestamp { precision } if precision <= 3 => {
                named(Type::Int64, logical::TIMESTAMP)
            }
            Kind::Timestamp { .. } => named(Type::Int64, logical::MICRO_TIMESTAMP),
            Kind::TimestampTz { .. } => named(Type::String, logical::ZONED_TIMESTAMP),
            Kind::Interval if modes.interval == IntervalMode::String => {
                named(Type::String, logical::INTERVAL)
            }
            Kind::Interval => named(Type::Int64, logical::MICRO_DURATION),
            Kind::Array => {
                let mut items = self
                    .element()
                    .map(|e| e.schema_no_default(modes))
                    .unwrap_or_else(|| Schema::new(Type::String));
                items.optional = true;
                let mut a = plain(Type::Array);
                a.items = Some(Box::new(items));
                a
            }
        }
    }

    /// The `default` Debezium writes into the field schema: a literal default converted to the
    /// column's type; for a function default (`nextval(…)`, `now()`) the type's zero; none for `NULL`
    /// or a default it cannot read (recorded, `defaults`).
    fn default_value(&self, modes: &Modes) -> Option<Json> {
        let expr = self.default_expr.as_deref()?.trim();
        if expr.to_ascii_uppercase().starts_with("NULL") {
            return None;
        }
        if expr.contains('(') {
            return match self.kind() {
                Kind::Int16 | Kind::Int32 | Kind::Int64 | Kind::Date | Kind::Time { .. } => {
                    Some(json!(0))
                }
                Kind::Timestamp { .. } => Some(json!(0)),
                _ => None,
            };
        }
        let literal = literal_text(expr)?;
        // An expression spells booleans `true` / `false`; the text output (what `value` reads) `t` / `f`.
        let literal = match (self.kind(), literal.as_str()) {
            (Kind::Bool, "true") => "t".to_string(),
            (Kind::Bool, "false") => "f".to_string(),
            _ => literal,
        };
        self.value(Some(&literal), modes)
            .ok()
            .filter(|v| !v.is_null())
    }

    /// A value from its text output (`None`: SQL NULL).
    pub fn value(&self, text: Option<&str>, modes: &Modes) -> Result<Json> {
        let Some(t) = text else {
            return Ok(Json::Null);
        };
        if self.kind() == Kind::Array {
            let elem = self.element().context("array without an element type")?;
            let items = parse_array(t)?;
            return items
                .into_iter()
                .map(|i| elem.value(i.as_deref(), modes))
                .collect::<Result<Vec<_>>>()
                .map(Json::Array);
        }
        decode(self.kind(), t, modes)
            .with_context(|| format!("column {} ({}): `{t}`", self.name, self.type_name))
    }
}

/// The literal a default expression states: `'x''y'::character varying` → `x'y`, `7`, `true`.
fn literal_text(expr: &str) -> Option<String> {
    let mut e = expr.trim();
    // Strip casts: `'…'::date`, `'-3'::integer`.
    if let Some(body) = e.strip_prefix('\'') {
        let mut out = String::new();
        let mut chars = body.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if c == '\'' {
                if chars.peek().map(|(_, n)| *n) == Some('\'') {
                    out.push('\'');
                    chars.next();
                } else {
                    let rest = &body[i + 1..];
                    return (rest.is_empty() || rest.starts_with("::")).then_some(out);
                }
            } else {
                out.push(c);
            }
        }
        return None;
    }
    if let Some((v, _)) = e.split_once("::") {
        e = v;
    }
    let e = e.trim_start_matches('(').trim_end_matches(')');
    Some(e.to_string())
}

/// PostgreSQL's array text output: `{1,2,NULL}`, `{"a","b c",NULL}` (one dimension).
pub fn parse_array(t: &str) -> Result<Vec<Option<String>>> {
    let inner = t
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .with_context(|| format!("array `{t}`"))?;
    let mut out = Vec::new();
    if inner.is_empty() {
        return Ok(out);
    }
    let mut chars = inner.chars().peekable();
    loop {
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut s = String::new();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => s.extend(chars.next()),
                    '"' => break,
                    _ => s.push(c),
                }
            }
            out.push(Some(s));
        } else {
            let mut s = String::new();
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                s.push(c);
                chars.next();
            }
            out.push(if s == "NULL" { None } else { Some(s) });
        }
        match chars.next() {
            Some(',') => {}
            None => break,
            Some(c) => bail!("array `{t}`: unexpected `{c}`"),
        }
    }
    Ok(out)
}

fn decode(kind: Kind, t: &str, modes: &Modes) -> Result<Json> {
    Ok(match kind {
        Kind::Bool | Kind::Bit => json!(t == "t" || t == "1"),
        Kind::Int16 | Kind::Int32 | Kind::Int64 => json!(t.parse::<i64>()?),
        Kind::Float32 | Kind::Float64 => float(t)?,
        Kind::Decimal { scale } => decimal(t, Some(scale), modes)?,
        Kind::VariableDecimal => decimal(t, None, modes)?,
        Kind::Money => decimal(&money(t), Some(2), modes)?,
        Kind::Text | Kind::Other | Kind::Uuid | Kind::Json | Kind::Xml | Kind::Enum => json!(t),
        Kind::Bytes => {
            let hex = t.strip_prefix("\\x").context("bytea output is not hex")?;
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                .collect::<Result<Vec<u8>, _>>()?;
            match modes.binary {
                BinaryMode::Bytes | BinaryMode::Base64 => logical::b64(&bytes),
                BinaryMode::Base64UrlSafe => {
                    use base64::Engine;
                    json!(base64::engine::general_purpose::URL_SAFE.encode(&bytes))
                }
                BinaryMode::Hex => json!(hex.to_ascii_lowercase()),
            }
        }
        Kind::Bits { .. } => logical::b64(&bits(t)),
        Kind::Date => match t {
            "infinity" => json!(DATE_INFINITY),
            "-infinity" => json!(DATE_NEG_INFINITY),
            _ => {
                let (y, m, d) = date(t)?;
                json!(logical::days_from_civil(y, m, d))
            }
        },
        Kind::Time { precision } => {
            let micros = time_micros(t)?;
            let millis = modes.time == TimeMode::Connect
                || (modes.time == TimeMode::Adaptive && precision <= 3);
            if millis {
                json!(micros / 1000)
            } else {
                json!(micros)
            }
        }
        Kind::TimeTz => json!(zoned_time(t)?),
        Kind::Timestamp { precision } => {
            let millis = precision <= 3 || modes.time == TimeMode::Connect;
            match (t, millis) {
                ("infinity", true) => json!(MILLIS_INFINITY),
                ("-infinity", true) => json!(MILLIS_NEG_INFINITY),
                ("infinity", false) => json!(i64::MAX),
                ("-infinity", false) => json!(i64::MIN),
                _ => {
                    let dt = local_datetime(t).with_context(|| format!("timestamp `{t}`"))?;
                    if millis {
                        json!(dt.epoch_millis())
                    } else {
                        json!(dt.epoch_micros())
                    }
                }
            }
        }
        Kind::TimestampTz { precision } => match t {
            "infinity" | "-infinity" => json!(t),
            _ => json!(zoned(t, precision)?),
        },
        Kind::Interval => match modes.interval {
            IntervalMode::Numeric => json!(interval_micros(t)?),
            IntervalMode::String => json!(interval_iso(t)?),
        },
        Kind::Array => bail!("arrays are decoded by their column"),
    })
}

/// `numeric` text (also `NaN`, `Infinity`, `-Infinity`) in the configured mode. Precise mode has no
/// way to carry the special values: Debezium emits null (recorded); string mode upper-cases them.
fn decimal(t: &str, scale: Option<i32>, modes: &Modes) -> Result<Json> {
    if matches!(t, "NaN" | "Infinity" | "-Infinity") {
        return Ok(match modes.decimal {
            DecimalMode::Precise => Json::Null,
            DecimalMode::Double => json!(t),
            DecimalMode::String => json!(t.to_ascii_uppercase()),
        });
    }
    let d = BigDecimal::parse(t).with_context(|| format!("numeric `{t}`"))?;
    Ok(match (modes.decimal, scale) {
        (DecimalMode::Precise, Some(s)) => {
            logical::b64(&d.rescale(s).context("numeric scale")?.unscaled_bytes())
        }
        (DecimalMode::Precise, None) => logical::variable_scale_decimal(&d),
        (DecimalMode::Double, _) => json!(d.to_f64()),
        (DecimalMode::String, _) => json!(t),
    })
}

/// `money` text (`$1,234.56`, `-$5.50`) → a plain decimal.
fn money(t: &str) -> String {
    let neg = t.starts_with('-') || t.starts_with('(');
    let digits: String = t
        .chars()
        .filter(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if neg { format!("-{digits}") } else { digits }
}

/// A bit string as Java's `BitSet.toByteArray()` writes it: the number the bits spell, little-endian,
/// high zero bytes dropped (recorded: `B'101'` → `05`, `B'00000000'` → empty).
fn bits(t: &str) -> Vec<u8> {
    let n = t.len();
    let mut bytes = vec![0u8; n.div_ceil(8)];
    for (i, c) in t.chars().rev().enumerate() {
        if c == '1' {
            bytes[i / 8] |= 1 << (i % 8);
        }
    }
    while bytes.last() == Some(&0) {
        bytes.pop();
    }
    bytes
}

fn float(t: &str) -> Result<Json> {
    Ok(match t {
        "NaN" | "Infinity" | "-Infinity" => json!(t),
        _ => json!(t.parse::<f64>()?),
    })
}

fn date(t: &str) -> Result<(i64, u32, u32)> {
    let (t, bc) = era(t);
    let mut p = t.splitn(3, '-');
    let y: i64 = p.next().context("year")?.parse()?;
    let m = p.next().context("month")?.parse()?;
    let d = p.next().context("day")?.parse()?;
    Ok((if bc { 1 - y } else { y }, m, d))
}

/// The text without PostgreSQL's ` BC`, and whether it had it.
fn era(t: &str) -> (&str, bool) {
    match t.strip_suffix(" BC") {
        Some(s) => (s, true),
        None => (t, false),
    }
}

/// A `timestamp` text. PostgreSQL writes a year before the first as `0001-… BC`, which is year 0 of the
/// calendar the other engines count with.
fn local_datetime(t: &str) -> Option<DateTime> {
    let (bare, bc) = era(t);
    let mut dt = DateTime::parse(bare)?;
    if bc {
        dt.year = 1 - dt.year;
    }
    Some(dt)
}

/// `HH:MM:SS[.ffffff]` → microseconds of the day.
fn time_micros(t: &str) -> Result<i64> {
    let (hms, frac) = t.split_once('.').unwrap_or((t, ""));
    let mut p = hms.split(':');
    let h: i64 = p.next().context("hour")?.parse()?;
    let m: i64 = p.next().context("minute")?.parse()?;
    let s: i64 = p.next().context("second")?.parse()?;
    let mut f = frac.to_string();
    f.truncate(6);
    while f.len() < 6 {
        f.push('0');
    }
    Ok(((h * 60 + m) * 60 + s) * 1_000_000 + f.parse::<i64>().unwrap_or(0))
}

/// The UTC offset at the end of a `timetz` / `timestamptz` text, in seconds, and the text before it.
fn split_offset(t: &str, min_pos: usize) -> Result<(&str, i64)> {
    let cut = t
        .rfind(['+', '-'])
        .filter(|&i| i >= min_pos)
        .with_context(|| format!("`{t}` has no UTC offset"))?;
    let (local, off) = t.split_at(cut);
    let sign = if off.starts_with('-') { -1 } else { 1 };
    let mut parts = off[1..].split(':');
    let oh: i64 = parts.next().unwrap_or("0").parse()?;
    let om: i64 = parts.next().unwrap_or("0").parse()?;
    let os: i64 = parts.next().unwrap_or("0").parse()?;
    Ok((local, sign * (oh * 3600 + om * 60 + os)))
}

/// `10:11:12.5+05:30` → `04:41:12.5Z` (the fraction as written).
fn zoned_time(t: &str) -> Result<String> {
    let (local, off) = split_offset(t, 1)?;
    let (hms, frac) = local.split_once('.').unwrap_or((local, ""));
    let secs = (time_micros(hms)? / 1_000_000 - off).rem_euclid(86_400);
    let base = format!("{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60);
    Ok(if frac.is_empty() {
        format!("{base}Z")
    } else {
        format!("{base}.{frac}Z")
    })
}

/// `2026-12-15 10:00:00.5+02` → `2026-12-15T08:00:00.500000Z`: UTC, the fraction padded to the
/// column's precision (recorded: `timestamptz` `.000000`, `timestamptz(3)` `.100`).
fn zoned(t: &str, precision: u32) -> Result<String> {
    let (bare, bc) = era(t);
    let (local, off) = split_offset(bare, 11)?;
    let mut dt = DateTime::parse(local).with_context(|| format!("timestamptz `{t}`"))?;
    if bc {
        dt.year = 1 - dt.year;
    }
    let secs = dt.epoch_seconds() - off;
    let frac = local.split_once('.').map(|(_, f)| f).unwrap_or("");
    let base = DateTime::from_epoch_seconds(secs, 0).iso_utc();
    let base = base.trim_end_matches('Z');
    let base = base.split('.').next().unwrap_or(base);
    if precision == 0 {
        return Ok(format!("{base}Z"));
    }
    let mut f = frac.to_string();
    while f.len() < precision as usize {
        f.push('0');
    }
    Ok(format!("{base}.{f}Z"))
}

/// The parts of PostgreSQL's interval output (`1 year 2 mons 3 days 04:05:06.5`, `-1 days -00:00:01`):
/// years, months, days, and the time part in microseconds.
fn interval_parts(t: &str) -> Result<(i64, i64, i64, i64)> {
    let (mut y, mut mo, mut d, mut us) = (0, 0, 0, 0);
    let mut words = t.split_whitespace();
    while let Some(w) = words.next() {
        if w.contains(':') {
            let neg = w.starts_with('-');
            let v = time_micros(w.trim_start_matches(['-', '+']))?;
            us += if neg { -v } else { v };
            continue;
        }
        let n: i64 = w.parse()?;
        match words.next().unwrap_or("").trim_end_matches('s') {
            "year" => y += n,
            "mon" => mo += n,
            "day" => d += n,
            o => bail!("interval unit `{o}`"),
        }
    }
    Ok((y, mo, d, us))
}

/// Microseconds, with Debezium's month of 30.4375 days.
fn interval_micros(t: &str) -> Result<i64> {
    const DAY: f64 = 86_400_000_000.0;
    let (y, mo, d, us) = interval_parts(t)?;
    let months = (y * 12 + mo) as f64;
    Ok((months * 30.4375 * DAY + d as f64 * DAY).round() as i64 + us)
}

/// ISO 8601 as Debezium writes it: `P1Y2M3DT4H5M6.5S`, `P0Y0M-1DT0H0M0S`.
fn interval_iso(t: &str) -> Result<String> {
    let (y, mo, d, us) = interval_parts(t)?;
    let neg = us < 0;
    let a = us.abs();
    let (h, m, s, f) = (
        a / 3_600_000_000,
        a / 60_000_000 % 60,
        a / 1_000_000 % 60,
        a % 1_000_000,
    );
    let sign = if neg { "-" } else { "" };
    let secs = if f == 0 {
        format!("{sign}{s}")
    } else {
        let frac = format!("{f:06}");
        format!("{sign}{s}.{}", frac.trim_end_matches('0'))
    };
    let hm = |v: i64| {
        if neg && v != 0 {
            format!("-{v}")
        } else {
            v.to_string()
        }
    };
    Ok(format!("P{y}Y{mo}M{d}DT{}H{}M{secs}S", hm(h), hm(m)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str, typmod: i32) -> PgColumn {
        PgColumn {
            name: "c".into(),
            type_name: t.into(),
            typmod,
            ..Default::default()
        }
    }

    fn modes() -> Modes {
        Modes::from_config(&Config::from_map(Default::default())).unwrap()
    }

    fn string_modes() -> Modes {
        let m: std::collections::BTreeMap<String, String> = [
            ("decimal.handling.mode", "string"),
            ("time.precision.mode", "connect"),
            ("binary.handling.mode", "hex"),
            ("interval.handling.mode", "string"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        Modes::from_config(&Config::from_map(m)).unwrap()
    }

    #[test]
    fn numerics_with_their_special_values() {
        let m = modes();
        let n12_2 = col("numeric", (12 << 16 | 2) + 4);
        assert_eq!(n12_2.value(Some("10.50"), &m).unwrap(), json!("BBo="));
        assert_eq!(
            col("numeric", -1).value(Some("NaN"), &m).unwrap(),
            Json::Null
        );
        assert_eq!(
            col("numeric", -1)
                .value(Some("NaN"), &string_modes())
                .unwrap(),
            json!("NAN")
        );
        assert_eq!(
            col("float4", -1).value(Some("NaN"), &m).unwrap(),
            json!("NaN")
        );
        assert_eq!(
            col("money", -1).value(Some("$12.34"), &m).unwrap(),
            json!("BNI=")
        );
        assert_eq!(
            col("money", -1).value(Some("-$0.01"), &m).unwrap(),
            json!("/w==")
        );
        assert_eq!(
            col("money", -1)
                .value(Some("$92,233,720,368,547,758.07"), &m)
                .unwrap(),
            json!("f/////////8=")
        );
    }

    /// iDempiere has rows created in 1 BC.
    #[test]
    fn a_year_before_the_first_is_year_zero() {
        let m = modes();
        // 0000-08-27T00:00:00 and 0000-05-07, proleptic Gregorian.
        let day = logical::days_from_civil(0, 8, 27);
        assert_eq!(
            col("timestamp", -1)
                .value(Some("0001-08-27 00:00:00 BC"), &m)
                .unwrap(),
            json!(day * 86_400_000_000)
        );
        assert_eq!(
            col("timestamptz", -1)
                .value(Some("0001-08-27 02:00:00+02 BC"), &m)
                .unwrap(),
            json!("0000-08-27T00:00:00.000000Z")
        );
        assert_eq!(
            col("date", -1).value(Some("0001-05-07 BC"), &m).unwrap(),
            json!(logical::days_from_civil(0, 5, 7))
        );
    }

    #[test]
    fn dates_times_and_zones() {
        let m = modes();
        assert_eq!(
            col("date", -1).value(Some("2026-12-15"), &m).unwrap(),
            json!(20802)
        );
        assert_eq!(
            col("date", -1).value(Some("infinity"), &m).unwrap(),
            json!(DATE_INFINITY)
        );
        assert_eq!(
            col("timestamp", 0).value(Some("infinity"), &m).unwrap(),
            json!(MILLIS_INFINITY)
        );
        assert_eq!(
            col("timestamp", -1).value(Some("-infinity"), &m).unwrap(),
            json!(i64::MIN)
        );
        assert_eq!(
            col("timestamptz", -1)
                .value(Some("2026-12-15 10:11:12.123456+05:30"), &m)
                .unwrap(),
            json!("2026-12-15T04:41:12.123456Z")
        );
        assert_eq!(
            col("timestamptz", -1)
                .value(Some("1970-01-01 00:00:00+00"), &m)
                .unwrap(),
            json!("1970-01-01T00:00:00.000000Z")
        );
        assert_eq!(
            col("timestamptz", 3)
                .value(Some("2026-12-15 10:11:12.1+00"), &m)
                .unwrap(),
            json!("2026-12-15T10:11:12.100Z")
        );
        assert_eq!(
            col("timetz", -1)
                .value(Some("10:11:12.5+05:30"), &m)
                .unwrap(),
            json!("04:41:12.5Z")
        );
        assert_eq!(
            col("timetz", -1).value(Some("00:00:00-08"), &m).unwrap(),
            json!("08:00:00Z")
        );
        assert_eq!(
            col("interval", -1)
                .value(Some("1 year 2 mons 3 days 04:05:06.789"), &m)
                .unwrap(),
            json!(37_091_106_789_000i64)
        );
        let s = string_modes();
        assert_eq!(
            col("interval", -1)
                .value(Some("1 year 2 mons 3 days 04:05:06.5"), &s)
                .unwrap(),
            json!("P1Y2M3DT4H5M6.5S")
        );
        assert_eq!(
            col("interval", -1).value(Some("-1 days"), &s).unwrap(),
            json!("P0Y0M-1DT0H0M0S")
        );
        assert_eq!(
            col("time", -1).value(Some("10:11:12.123456"), &s).unwrap(),
            json!(36_672_123)
        );
        assert_eq!(
            col("bytea", -1).value(Some("\\x0aff"), &s).unwrap(),
            json!("0aff")
        );
    }

    #[test]
    fn bits_arrays_and_defaults() {
        let m = modes();
        assert_eq!(
            col("bit", 8).value(Some("10101010"), &m).unwrap(),
            json!("qg==")
        );
        assert_eq!(
            col("varbit", 16).value(Some("101"), &m).unwrap(),
            json!("BQ==")
        );
        assert_eq!(
            col("bit", 8).value(Some("00000000"), &m).unwrap(),
            json!("")
        );
        assert_eq!(
            col("varbit", 16)
                .value(Some("1111000011110000"), &m)
                .unwrap(),
            json!("8PA=")
        );
        assert_eq!(col("bit", 1).value(Some("1"), &m).unwrap(), json!(true));
        let ai = PgColumn {
            element: Some("int4".into()),
            ..col("_int4", -1)
        };
        assert_eq!(
            ai.value(Some("{1,2,NULL}"), &m).unwrap(),
            json!([1, 2, null])
        );
        assert_eq!(
            parse_array(r#"{"a","b c",NULL,"q\"x"}"#).unwrap(),
            vec![
                Some("a".into()),
                Some("b c".into()),
                None,
                Some("q\"x".into())
            ]
        );
        let with = |t: &str, typmod: i32, d: &str| {
            PgColumn {
                default_expr: Some(d.into()),
                ..col(t, typmod)
            }
            .schema(&m)
            .default
        };
        assert_eq!(with("int4", -1, "7"), Some(json!(7)));
        assert_eq!(with("int4", -1, "'-3'::integer"), Some(json!(-3)));
        assert_eq!(
            with("varchar", 14, "'x''y'::character varying"),
            Some(json!("x'y"))
        );
        assert_eq!(with("date", -1, "'2026-01-02'::date"), Some(json!(20455)));
        assert_eq!(
            with("numeric", (6 << 16 | 2) + 4, "1.5"),
            Some(json!("AJY="))
        );
        assert_eq!(
            with("int4", -1, "nextval('app.def_id_seq'::regclass)"),
            Some(json!(0))
        );
        assert_eq!(with("timestamp", -1, "now()"), Some(json!(0)));
        assert_eq!(with("int4", -1, "NULL::integer"), None);
        assert_eq!(with("bool", -1, "true"), Some(json!(true)));
    }
}
