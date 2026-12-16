//! SQL Server types → Kafka Connect schemas and Debezium values (RFC 0305 §7), and the JDBC description
//! Debezium's `tableChanges` gives each column (recorded from Debezium 3.7.1 in the spike).

use anyhow::{Result, anyhow, bail};
use base64::Engine;
use cdc_core::logical::{self, BigDecimal};
use cdc_core::schema::{Schema, Type};
use serde_json::{Value as Json, json};
use tiberius::ColumnData;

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

#[derive(Debug, Clone)]
pub struct Modes {
    pub decimal: DecimalMode,
    pub time: TimeMode,
    pub binary: BinaryMode,
    pub placeholder: String,
}

impl Default for Modes {
    fn default() -> Self {
        Modes {
            decimal: DecimalMode::Precise,
            time: TimeMode::Adaptive,
            binary: BinaryMode::Bytes,
            placeholder: "__debezium_unavailable_value".into(),
        }
    }
}

/// A column as `sys.columns` / `sys.types` describe it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SqlColumn {
    pub name: String,
    /// The system type name (`varchar`, `datetime2`, `timestamp` for rowversion).
    pub type_name: String,
    /// Bytes; -1 for `(max)`.
    pub max_length: i32,
    pub precision: u8,
    pub scale: u8,
    pub nullable: bool,
    /// 1-based position in the table.
    pub position: i32,
    /// `sys.default_constraints.definition`, e.g. `((0))`.
    pub default: Option<String>,
    /// A date/time default as the server parsed it (`PARSE(… AS <type>)`, style 121), the way
    /// Debezium resolves temporal defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_parsed: Option<String>,
    /// An identity column (`tableChanges` `autoIncremented`).
    #[serde(default)]
    pub identity: bool,
    /// A computed column (`tableChanges` `generated`).
    #[serde(default)]
    pub computed: bool,
    /// The declared type when it is an alias type (`sysname`, a user-defined type): `tableChanges`
    /// names it, while the value follows the base type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bit,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Real,
    Float,
    Decimal { precision: u8, scale: u8 },
    Money,
    SmallMoney,
    Date,
    Time(u8),
    DateTime,
    SmallDateTime,
    DateTime2(u8),
    DateTimeOffset(u8),
    Text,
    Guid,
    Binary,
}

/// Types the connector refuses (preflight names them).
pub const UNSUPPORTED: &[&str] = &["geography", "geometry", "hierarchyid", "sql_variant"];

impl SqlColumn {
    pub fn kind(&self) -> Result<Kind> {
        Ok(match self.type_name.as_str() {
            "bit" => Kind::Bit,
            "tinyint" => Kind::TinyInt,
            "smallint" => Kind::SmallInt,
            "int" => Kind::Int,
            "bigint" => Kind::BigInt,
            "real" => Kind::Real,
            "float" => Kind::Float,
            "decimal" | "numeric" => Kind::Decimal {
                precision: self.precision,
                scale: self.scale,
            },
            "money" => Kind::Money,
            "smallmoney" => Kind::SmallMoney,
            "date" => Kind::Date,
            "time" => Kind::Time(self.scale),
            "datetime" => Kind::DateTime,
            "smalldatetime" => Kind::SmallDateTime,
            "datetime2" => Kind::DateTime2(self.scale),
            "datetimeoffset" => Kind::DateTimeOffset(self.scale),
            "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext" | "xml" | "sysname" => {
                Kind::Text
            }
            "uniqueidentifier" => Kind::Guid,
            "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => Kind::Binary,
            other => bail!(
                "column `{}` has type `{other}`, which ekos-cdc does not capture (RFC 0305 §2)",
                self.name
            ),
        })
    }

    /// LOB columns: SQL Server leaves them NULL in an update's before image when unchanged.
    pub fn is_lob(&self) -> bool {
        match self.type_name.as_str() {
            "text" | "ntext" | "image" | "xml" => true,
            "varchar" | "nvarchar" | "varbinary" => self.max_length == -1,
            _ => false,
        }
    }

    /// The select-list expression for this column (`alias` prefixes the column, e.g. `cdc_data.`).
    /// `money`/`smallmoney` are cast: the TDS driver hands them over as doubles and loses digits.
    pub fn select_expr(&self, alias: &str) -> String {
        let q = quote(&self.name);
        match self.type_name.as_str() {
            "money" => format!("CAST({alias}{q} AS decimal(19,4)) AS {q}"),
            "smallmoney" => format!("CAST({alias}{q} AS decimal(10,4)) AS {q}"),
            _ => format!("{alias}{q}"),
        }
    }

    /// JDBC type code, type name, `length` and `scale` as Debezium's `tableChanges` describe the
    /// column (mssql-jdbc's `DatabaseMetaData.getColumns`).
    pub fn jdbc(&self) -> (i32, String, Option<i64>, Option<i64>) {
        let s = self.scale as i64;
        let p = self.precision as i64;
        let frac = |base: i64| base + if s > 0 { s + 1 } else { 0 };
        let chars = |bytes_per_char: i32| -> Option<i64> {
            Some(if self.max_length == -1 {
                2_147_483_647
            } else {
                (self.max_length / bytes_per_char) as i64
            })
        };
        let name = self.alias.clone().unwrap_or_else(|| self.type_name.clone());
        match self.type_name.as_str() {
            "int" => (4, name, Some(10), Some(0)),
            "tinyint" => (-6, name, Some(3), Some(0)),
            "smallint" => (5, name, Some(5), Some(0)),
            "bigint" => (-5, name, Some(19), Some(0)),
            "bit" => (-7, name, Some(1), None),
            "decimal" => (3, name, Some(p), Some(s)),
            "numeric" => (2, name, Some(p), Some(s)),
            "money" => (3, name, Some(19), Some(4)),
            "smallmoney" => (3, name, Some(10), Some(4)),
            "real" => (7, name, Some(24), None),
            "float" => (8, name, Some(53), None),
            "date" => (91, name, Some(10), Some(0)),
            "time" => (92, name, Some(frac(8)), Some(s)),
            "datetime" => (93, name, Some(23), Some(3)),
            "smalldatetime" => (93, name, Some(16), Some(0)),
            "datetime2" => (93, name, Some(frac(19)), Some(s)),
            "datetimeoffset" => (-155, name, Some(frac(26)), Some(s)),
            "char" => (1, name, chars(1), None),
            "varchar" => (12, name, chars(1), None),
            "nchar" => (-15, name, chars(2), None),
            "nvarchar" => (-9, name, chars(2), None),
            "text" => (-1, name, Some(2_147_483_647), None),
            "ntext" => (-16, name, Some(1_073_741_823), None),
            "xml" => (-16, name, Some(2_147_483_647), None),
            "binary" => (-2, name, chars(1), None),
            "varbinary" => (-3, name, chars(1), None),
            "image" => (-4, name, Some(2_147_483_647), None),
            "uniqueidentifier" => (1, name, Some(36), None),
            "timestamp" | "rowversion" => (-2, name, Some(8), None),
            _ => (1111, name, Some(self.max_length as i64), None),
        }
    }
}

pub fn quote(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

fn named(ty: Type, name: &str, optional: bool) -> Schema {
    Schema::new(ty).optional(optional).named(name).version(1)
}

/// The field schema of a column (without its default).
pub fn schema(kind: Kind, optional: bool, m: &Modes) -> Schema {
    let decimal = |precision: u32, scale: i32| match m.decimal {
        DecimalMode::Precise => logical::decimal_schema(scale, Some(precision), optional),
        DecimalMode::Double => Schema::new(Type::Float64).optional(optional),
        DecimalMode::String => Schema::new(Type::String).optional(optional),
    };
    match kind {
        Kind::Bit => Schema::new(Type::Boolean).optional(optional),
        Kind::TinyInt | Kind::SmallInt => Schema::new(Type::Int16).optional(optional),
        Kind::Int => Schema::new(Type::Int32).optional(optional),
        Kind::BigInt => Schema::new(Type::Int64).optional(optional),
        Kind::Real => Schema::new(Type::Float32).optional(optional),
        Kind::Float => Schema::new(Type::Float64).optional(optional),
        Kind::Decimal { precision, scale } => decimal(precision as u32, scale as i32),
        Kind::Money => decimal(19, 4),
        Kind::SmallMoney => decimal(10, 4),
        Kind::Date => match m.time {
            TimeMode::Connect => named(Type::Int32, "org.apache.kafka.connect.data.Date", optional),
            _ => named(Type::Int32, "io.debezium.time.Date", optional),
        },
        Kind::Time(p) => match m.time {
            TimeMode::Connect => named(Type::Int32, "org.apache.kafka.connect.data.Time", optional),
            TimeMode::AdaptiveTimeMicroseconds => {
                named(Type::Int64, "io.debezium.time.MicroTime", optional)
            }
            TimeMode::Adaptive if p <= 3 => named(Type::Int32, "io.debezium.time.Time", optional),
            TimeMode::Adaptive if p <= 6 => {
                named(Type::Int64, "io.debezium.time.MicroTime", optional)
            }
            TimeMode::Adaptive => named(Type::Int64, "io.debezium.time.NanoTime", optional),
        },
        Kind::DateTime | Kind::SmallDateTime | Kind::DateTime2(_) => {
            let p = match kind {
                Kind::DateTime2(p) => p,
                _ => 3,
            };
            match m.time {
                TimeMode::Connect => named(
                    Type::Int64,
                    "org.apache.kafka.connect.data.Timestamp",
                    optional,
                ),
                _ if p <= 3 => named(Type::Int64, logical::TIMESTAMP, optional),
                _ if p <= 6 => named(Type::Int64, logical::MICRO_TIMESTAMP, optional),
                _ => named(Type::Int64, logical::NANO_TIMESTAMP, optional),
            }
        }
        Kind::DateTimeOffset(_) => named(Type::String, logical::ZONED_TIMESTAMP, optional),
        Kind::Text | Kind::Guid => Schema::new(Type::String).optional(optional),
        Kind::Binary => match m.binary {
            BinaryMode::Bytes => Schema::new(Type::Bytes).optional(optional),
            _ => Schema::new(Type::String).optional(optional),
        },
    }
}

fn binary(bytes: &[u8], m: &Modes) -> Json {
    match m.binary {
        BinaryMode::Bytes | BinaryMode::Base64 => logical::b64(bytes),
        BinaryMode::Base64UrlSafe => {
            json!(base64::engine::general_purpose::URL_SAFE.encode(bytes))
        }
        BinaryMode::Hex => json!(bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()),
    }
}

fn decimal_value(d: &BigDecimal, m: &Modes) -> Json {
    match m.decimal {
        DecimalMode::Precise => logical::b64(&d.unscaled_bytes()),
        DecimalMode::Double => json!(d.to_f64()),
        DecimalMode::String => json!(d.to_plain_string()),
    }
}

/// Days from 0001-01-01 to 1970-01-01.
const DAYS_0001_TO_1970: i64 = 719_162;
/// Days from 1900-01-01 to 1970-01-01.
const DAYS_1900_TO_1970: i64 = 25_567;

fn time_nanos(increments: u64, scale: u8) -> i64 {
    (increments as i64) * 10i64.pow(9 - scale.min(9) as u32)
}

/// A temporal value as days since the epoch and nanoseconds into the day.
fn temporal(kind: Kind, days: i64, nanos: i64, m: &Modes) -> Json {
    let p = match kind {
        Kind::DateTime2(p) => p,
        _ => 3,
    };
    let epoch_nanos = days as i128 * 86_400_000_000_000 + nanos as i128;
    // Out of an int64 (nanoseconds past 2262, microseconds past 294247): Debezium emits null.
    let fit = |v: i128| i64::try_from(v).map(|x| json!(x)).unwrap_or(Json::Null);
    let ms = epoch_nanos.div_euclid(1_000_000);
    match m.time {
        TimeMode::Connect => fit(ms),
        _ if p <= 3 => fit(ms),
        _ if p <= 6 => fit(epoch_nanos.div_euclid(1000)),
        _ => fit(epoch_nanos),
    }
}

/// `2024-01-02T03:04:05.1+05:30`: Java's ISO offset form (fraction without trailing zeros, `Z` for UTC).
pub fn zoned(local_days: i64, local_nanos: i64, offset_minutes: i16) -> String {
    let (y, mo, d) = logical::civil_from_days(local_days);
    let secs = local_nanos / 1_000_000_000;
    let frac = local_nanos % 1_000_000_000;
    let mut s = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        y,
        mo,
        d,
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    );
    if frac > 0 {
        let f = format!("{frac:09}");
        s.push('.');
        s.push_str(f.trim_end_matches('0'));
    }
    if offset_minutes == 0 {
        s.push('Z');
    } else {
        let sign = if offset_minutes < 0 { '-' } else { '+' };
        let a = offset_minutes.unsigned_abs();
        s.push_str(&format!("{sign}{:02}:{:02}", a / 60, a % 60));
    }
    s
}

/// A value read through TDS → the Debezium value for `kind`.
pub fn value(kind: Kind, data: &ColumnData<'_>, m: &Modes) -> Result<Json> {
    use ColumnData as C;
    let v = match (kind, data) {
        (_, C::U8(None))
        | (_, C::I16(None))
        | (_, C::I32(None))
        | (_, C::I64(None))
        | (_, C::F32(None))
        | (_, C::F64(None))
        | (_, C::Bit(None))
        | (_, C::String(None))
        | (_, C::Guid(None))
        | (_, C::Binary(None))
        | (_, C::Numeric(None))
        | (_, C::Xml(None))
        | (_, C::DateTime(None))
        | (_, C::SmallDateTime(None))
        | (_, C::Time(None))
        | (_, C::Date(None))
        | (_, C::DateTime2(None))
        | (_, C::DateTimeOffset(None)) => Json::Null,
        (Kind::Bit, C::Bit(Some(b))) => json!(b),
        (Kind::TinyInt, C::U8(Some(x))) => json!(*x as i16),
        (Kind::SmallInt, C::I16(Some(x))) => json!(x),
        (Kind::Int, C::I32(Some(x))) => json!(x),
        (Kind::BigInt, C::I64(Some(x))) => json!(x),
        // Java prints a float by its shortest decimal form (3.4E38), not by its double widening.
        (Kind::Real, C::F32(Some(x))) => {
            json!(format!("{x:e}").parse::<f64>().unwrap_or(*x as f64))
        }
        (Kind::Float, C::F64(Some(x))) => json!(x),
        (Kind::Decimal { .. } | Kind::Money | Kind::SmallMoney, C::Numeric(Some(n))) => {
            let d = numeric(n.value(), n.scale() as i32);
            decimal_value(&d, m)
        }
        (Kind::Text, C::String(Some(s))) => json!(s),
        (Kind::Text, C::Xml(Some(x))) => json!(x.as_ref().to_string()),
        (Kind::Guid, C::Guid(Some(g))) => json!(g.to_string().to_uppercase()),
        (Kind::Binary, C::Binary(Some(b))) => binary(b, m),
        (Kind::Date, C::Date(Some(d))) => json!(d.days() as i64 - DAYS_0001_TO_1970),
        (Kind::Time(p), C::Time(Some(t))) => {
            let n = time_nanos(t.increments(), t.scale());
            match m.time {
                TimeMode::Connect => json!(n / 1_000_000),
                TimeMode::AdaptiveTimeMicroseconds => json!(n / 1000),
                TimeMode::Adaptive if p <= 3 => json!(n / 1_000_000),
                TimeMode::Adaptive if p <= 6 => json!(n / 1000),
                TimeMode::Adaptive => json!(n),
            }
        }
        (Kind::DateTime, C::DateTime(Some(d))) => {
            // 1/300 s ticks; mssql-jdbc rounds them to milliseconds.
            let ms = (d.seconds_fragments() as i64 * 10 + 1) / 3;
            temporal(kind, d.days() as i64 - DAYS_1900_TO_1970, ms * 1_000_000, m)
        }
        (Kind::SmallDateTime, C::SmallDateTime(Some(d))) => temporal(
            kind,
            d.days() as i64 - DAYS_1900_TO_1970,
            d.seconds_fragments() as i64 * 60_000_000_000,
            m,
        ),
        (Kind::DateTime2(_), C::DateTime2(Some(d))) => temporal(
            kind,
            d.date().days() as i64 - DAYS_0001_TO_1970,
            time_nanos(d.time().increments(), d.time().scale()),
            m,
        ),
        (Kind::DateTimeOffset(_), C::DateTimeOffset(Some(d))) => {
            // TDS carries the UTC time and the offset; Debezium shows the local time with its offset.
            let dt = d.datetime2();
            let utc = (dt.date().days() as i64 - DAYS_0001_TO_1970) as i128 * 86_400_000_000_000
                + time_nanos(dt.time().increments(), dt.time().scale()) as i128;
            let local = utc + d.offset() as i128 * 60_000_000_000;
            let days = local.div_euclid(86_400_000_000_000) as i64;
            let nanos = local.rem_euclid(86_400_000_000_000) as i64;
            json!(zoned(days, nanos, d.offset()))
        }
        (k, other) => return Err(anyhow!("unexpected value {other:?} for a {k:?} column")),
    };
    Ok(v)
}

fn numeric(value: i128, scale: i32) -> BigDecimal {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    BigDecimal {
        negative: negative && digits != "0",
        digits,
        scale,
    }
}

/// The placeholder Debezium puts in an update's before image for an unchanged LOB column.
pub fn unavailable(kind: Kind, m: &Modes) -> Json {
    match kind {
        Kind::Binary => binary(m.placeholder.as_bytes(), m),
        _ => json!(m.placeholder),
    }
}

/// A column's default as Debezium's `SqlServerDefaultValueConverter` parses `sys.default_constraints`
/// text, including its quirks (a string default is cut at its last `(`). `None`: no default.
pub fn default_value(c: &SqlColumn, kind: Kind, m: &Modes) -> Option<Json> {
    let v = c.default.as_deref()?;
    let inner2 = || v.get(2..v.len().checked_sub(2)?).map(str::to_string);
    let nullable = |v: &str| -> Option<String> {
        let start = v.rfind('(').map(|i| i + 1).unwrap_or(0);
        let end = v.find(')').unwrap_or(v.len());
        let s = v.get(start..end.max(start))?.to_string();
        if s.eq_ignore_ascii_case("NULL") {
            None
        } else {
            Some(s)
        }
    };
    let string = |v: &str| -> Option<String> {
        let start = v.find('\'').map(|i| i + 1).unwrap_or(0);
        let end = v.rfind('\'').unwrap_or(v.len());
        let s = v.get(start..end.max(start))?;
        nullable(s)
    };
    let text = |t: &str| -> Option<Json> {
        match kind {
            Kind::Date
            | Kind::DateTime
            | Kind::SmallDateTime
            | Kind::DateTime2(_)
            | Kind::DateTimeOffset(_)
            | Kind::Time(_) => None,
            _ => Some(json!(t)),
        }
    };
    match c.type_name.as_str() {
        "bigint" => {
            let s = nullable(v)?;
            json!(s.trim_end_matches('.').parse::<i64>().ok()?).into()
        }
        "int" => Some(json!(nullable(v)?.parse::<i32>().ok()?)),
        "smallint" | "tinyint" => Some(json!(nullable(v)?.parse::<i16>().ok()?)),
        "bit" => Some(json!(v == "((1))")),
        "decimal" | "numeric" | "money" | "smallmoney" => {
            let d = BigDecimal::parse(&inner2()?)?;
            let scale = match kind {
                Kind::Decimal { scale, .. } => scale as i32,
                _ => 4,
            };
            let d = if scale > d.scale {
                d.rescale(scale)?
            } else {
                d
            };
            Some(decimal_value(&d, m))
        }
        "float" => Some(json!(nullable(v)?.parse::<f64>().ok()?)),
        "real" => Some(json!(nullable(v)?.parse::<f32>().ok()?)),
        "char" | "varchar" | "text" | "nchar" | "nvarchar" | "ntext" => text(&string(v)?),
        "uniqueidentifier" => {
            let s = string(v)?;
            uuid::Uuid::parse_str(&s)
                .ok()
                .map(|u| json!(u.to_string().to_uppercase()))
        }
        "binary" | "varbinary" | "image" => {
            let h = v.get(3..v.len().checked_sub(1)?)?;
            let bytes: Option<Vec<u8>> = (0..h.len() / 2)
                .map(|i| u8::from_str_radix(h.get(2 * i..2 * i + 2)?, 16).ok())
                .collect();
            Some(binary(&bytes?, m))
        }
        "date" | "time" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
            parsed_temporal(kind, c.default_parsed.as_deref()?, m)
        }
        _ => None,
    }
}

/// The server's style-121 text of a parsed temporal default → the column's value.
fn parsed_temporal(kind: Kind, text: &str, m: &Modes) -> Option<Json> {
    let t = text.trim();
    let day_nanos = |hms: &str| -> Option<i64> {
        let (hms, frac) = hms.split_once('.').unwrap_or((hms, ""));
        let mut it = hms.split(':').map(|x| x.parse::<i64>().ok());
        let (h, mi, s) = (it.next()??, it.next()??, it.next()??);
        let f: i64 = if frac.is_empty() {
            0
        } else {
            format!("{frac:0<9}").get(..9)?.parse().ok()?
        };
        Some(((h * 60 + mi) * 60 + s) * 1_000_000_000 + f)
    };
    let days = |ymd: &str| -> Option<i64> {
        let mut it = ymd.split('-').map(|x| x.parse::<i64>().ok());
        let (y, mo, d) = (it.next()??, it.next()??, it.next()??);
        Some(logical::days_from_civil(y, mo as u32, d as u32))
    };
    match kind {
        Kind::Date => Some(json!(days(t.get(..10)?)?)),
        Kind::Time(p) => {
            let n = day_nanos(t)?;
            Some(match m.time {
                TimeMode::Connect => json!(n / 1_000_000),
                TimeMode::AdaptiveTimeMicroseconds => json!(n / 1000),
                TimeMode::Adaptive if p <= 3 => json!(n / 1_000_000),
                TimeMode::Adaptive if p <= 6 => json!(n / 1000),
                TimeMode::Adaptive => json!(n),
            })
        }
        Kind::DateTime | Kind::SmallDateTime | Kind::DateTime2(_) => {
            let (d, hms) = t.split_once(' ')?;
            Some(temporal(kind, days(d)?, day_nanos(hms)?, m))
        }
        Kind::DateTimeOffset(_) => {
            let mut parts = t.split(' ');
            let (d, hms, off) = (parts.next()?, parts.next()?, parts.next()?);
            let sign: i16 = if off.starts_with('-') { -1 } else { 1 };
            let (oh, om) = off.get(1..)?.split_once(':')?;
            let minutes = sign * (oh.parse::<i16>().ok()? * 60 + om.parse::<i16>().ok()?);
            Some(json!(zoned(days(d)?, day_nanos(hms)?, minutes)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str, len: i32, p: u8, s: u8, default: Option<&str>) -> SqlColumn {
        SqlColumn {
            name: "c".into(),
            type_name: t.into(),
            max_length: len,
            precision: p,
            scale: s,
            nullable: true,
            position: 1,
            default: default.map(String::from),
            default_parsed: None,
            identity: false,
            computed: false,
            alias: None,
        }
    }

    #[test]
    fn jdbc_descriptions_match_the_recording() {
        // conformance spike: Debezium 3.7.1's tableChanges for the 36-type table.
        assert_eq!(
            col("time", 5, 16, 7, None).jdbc(),
            (92, "time".into(), Some(16), Some(7))
        );
        assert_eq!(
            col("time", 3, 8, 0, None).jdbc(),
            (92, "time".into(), Some(8), Some(0))
        );
        assert_eq!(
            col("datetime2", 7, 23, 3, None).jdbc(),
            (93, "datetime2".into(), Some(23), Some(3))
        );
        assert_eq!(
            col("datetimeoffset", 10, 34, 7, None).jdbc(),
            (-155, "datetimeoffset".into(), Some(34), Some(7))
        );
        assert_eq!(
            col("nchar", 8, 0, 0, None).jdbc(),
            (-15, "nchar".into(), Some(4), None)
        );
        assert_eq!(
            col("nvarchar", -1, 0, 0, None).jdbc(),
            (-9, "nvarchar".into(), Some(2_147_483_647), None)
        );
        assert_eq!(
            col("timestamp", 8, 0, 0, None).jdbc(),
            (-2, "timestamp".into(), Some(8), None)
        );
    }

    #[test]
    fn zoned_matches_debeziums_text() {
        // 2024-01-02 03:04:05.1234567 +05:30 and .1000000 +00:00 (recordings spike, spike2).
        let day = logical::days_from_civil(2024, 1, 2);
        let n = (3 * 3600 + 4 * 60 + 5) * 1_000_000_000i64;
        assert_eq!(
            zoned(day, n + 123_456_700, 330),
            "2024-01-02T03:04:05.1234567+05:30"
        );
        assert_eq!(zoned(day, n + 100_000_000, 0), "2024-01-02T03:04:05.1Z");
        assert_eq!(zoned(day, n, -480), "2024-01-02T03:04:05-08:00");
    }

    #[test]
    fn defaults_follow_debeziums_parser_and_its_quirks() {
        let m = Modes::default();
        let d = |t: &str, def: &str| {
            let c = col(t, 10, 5, 2, Some(def));
            default_value(&c, c.kind().unwrap(), &m)
        };
        assert_eq!(d("decimal", "((1.5))"), Some(json!("AJY=")));
        assert_eq!(d("int", "((42))"), Some(json!(42)));
        assert_eq!(d("bigint", "((3147483648.))"), Some(json!(3147483648i64)));
        assert_eq!(d("varchar", "('a(b)')"), Some(json!("b")));
        assert_eq!(d("varchar", "(NULL)"), None);
        assert_eq!(d("float", "((1.25))"), Some(json!(1.25)));
        assert_eq!(d("bit", "((1))"), Some(json!(true)));
        assert_eq!(d("varbinary", "(0x0A0B)"), Some(json!("Cgs=")));
        assert_eq!(d("uniqueidentifier", "(newid())"), None);
        assert_eq!(d("datetime", "(getdate())"), None);
        // spike2: `dz date DEFAULT ('2020-02-03')` → 18295.
        let mut c = col("date", 3, 10, 0, Some("('2020-02-03')"));
        c.default_parsed = Some("2020-02-03".into());
        assert_eq!(default_value(&c, Kind::Date, &m), Some(json!(18295)));
    }
}
