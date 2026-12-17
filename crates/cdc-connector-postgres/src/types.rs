//! PostgreSQL column types → Debezium schemas, and PostgreSQL's text output → values (RFC 0307 §7).
//!
//! Snapshot rows (read with the simple query protocol) and `pgoutput` tuples both carry each value as
//! the type's text output, so one decoder serves both paths.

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

/// The value-handling modes Debezium's configuration sets.
#[derive(Debug, Clone)]
pub struct Modes {
    pub decimal: DecimalMode,
    pub time: TimeMode,
    pub binary: BinaryMode,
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
            placeholder: c.str_or("unavailable.value.placeholder", "__debezium_unavailable_value")?,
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
            let (t, cols) = entry
                .rsplit_once(':')
                .with_context(|| format!("message.key.columns entry `{entry}` needs `table:columns`"))?;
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
    Decimal { scale: i32 },
    /// `numeric` without a type modifier.
    VariableDecimal,
    Text,
    Uuid,
    Json,
    Xml,
    Bytes,
    Date,
    /// `time(p)` (microseconds of the day).
    Time { precision: u32 },
    TimeTz,
    Timestamp { precision: u32 },
    TimestampTz,
    Interval,
    /// A type this connector does not map: carried as text.
    Other,
}

/// One column as the catalog states it.
#[derive(Debug, Clone)]
pub struct PgColumn {
    pub name: String,
    pub type_name: String,
    pub type_oid: u32,
    /// `atttypmod`: `-1` when the type has no modifier.
    pub typmod: i32,
    pub not_null: bool,
}

impl PgColumn {
    pub fn kind(&self) -> Kind {
        let precision = |default: u32| {
            if self.typmod >= 0 {
                u32::try_from(self.typmod).unwrap_or(default).min(6)
            } else {
                default
            }
        };
        match self.type_name.as_str() {
            "bool" => Kind::Bool,
            "int2" => Kind::Int16,
            "int4" => Kind::Int32,
            "int8" | "oid" => Kind::Int64,
            "float4" => Kind::Float32,
            "float8" => Kind::Float64,
            "numeric" if self.typmod >= 4 => Kind::Decimal {
                scale: ((self.typmod - 4) & 0xFFFF) as i32,
            },
            "numeric" => Kind::VariableDecimal,
            "text" | "varchar" | "bpchar" | "char" | "name" | "citext" => Kind::Text,
            "uuid" => Kind::Uuid,
            "json" | "jsonb" => Kind::Json,
            "xml" => Kind::Xml,
            "bytea" => Kind::Bytes,
            "date" => Kind::Date,
            "time" => Kind::Time {
                precision: precision(6),
            },
            "timetz" => Kind::TimeTz,
            "timestamp" => Kind::Timestamp {
                precision: precision(6),
            },
            "timestamptz" => Kind::TimestampTz,
            "interval" => Kind::Interval,
            _ => Kind::Other,
        }
    }

    /// `numeric(p,s)`'s precision.
    fn numeric_precision(&self) -> Option<u32> {
        (self.typmod >= 4).then(|| (((self.typmod - 4) >> 16) & 0xFFFF) as u32)
    }

    /// The column's Debezium schema.
    pub fn schema(&self, modes: &Modes) -> Schema {
        let optional = !self.not_null;
        let plain = |t: Type| Schema::new(t).optional(optional);
        let named = |t: Type, name: &str| Schema::new(t).optional(optional).named(name).version(1);
        let adaptive = modes.time != TimeMode::Connect;
        match self.kind() {
            Kind::Bool => plain(Type::Boolean),
            Kind::Int16 => plain(Type::Int16),
            Kind::Int32 => plain(Type::Int32),
            Kind::Int64 => plain(Type::Int64),
            Kind::Float32 => plain(Type::Float32),
            Kind::Float64 => plain(Type::Float64),
            Kind::Decimal { scale } => match modes.decimal {
                DecimalMode::Precise => {
                    logical::decimal_schema(scale, self.numeric_precision(), optional)
                }
                DecimalMode::Double => plain(Type::Float64),
                DecimalMode::String => plain(Type::String),
            },
            Kind::VariableDecimal => match modes.decimal {
                DecimalMode::Precise => logical::variable_scale_decimal_schema(optional),
                DecimalMode::Double => plain(Type::Float64),
                DecimalMode::String => plain(Type::String),
            },
            Kind::Text | Kind::Other => plain(Type::String),
            Kind::Uuid => named(Type::String, "io.debezium.data.Uuid"),
            Kind::Json => named(Type::String, "io.debezium.data.Json"),
            Kind::Xml => named(Type::String, "io.debezium.data.Xml"),
            Kind::Bytes => match modes.binary {
                BinaryMode::Bytes => plain(Type::Bytes),
                _ => plain(Type::String),
            },
            Kind::Date if adaptive => named(Type::Int32, "io.debezium.time.Date"),
            Kind::Date => Schema::new(Type::Int32)
                .optional(optional)
                .named("org.apache.kafka.connect.data.Date")
                .version(1),
            Kind::Time { precision } if adaptive => {
                if precision <= 3 && modes.time == TimeMode::Adaptive {
                    named(Type::Int32, "io.debezium.time.Time")
                } else {
                    named(Type::Int64, "io.debezium.time.MicroTime")
                }
            }
            Kind::Time { .. } => Schema::new(Type::Int32)
                .optional(optional)
                .named("org.apache.kafka.connect.data.Time")
                .version(1),
            Kind::TimeTz => named(Type::String, "io.debezium.time.ZonedTime"),
            Kind::Timestamp { precision } if adaptive => {
                if precision <= 3 {
                    named(Type::Int64, logical::TIMESTAMP)
                } else {
                    named(Type::Int64, logical::MICRO_TIMESTAMP)
                }
            }
            Kind::Timestamp { .. } => Schema::new(Type::Int64)
                .optional(optional)
                .named("org.apache.kafka.connect.data.Timestamp")
                .version(1),
            Kind::TimestampTz => named(Type::String, logical::ZONED_TIMESTAMP),
            Kind::Interval => named(Type::Int64, logical::MICRO_DURATION),
        }
    }

    /// A value from its text output (`None`: SQL NULL).
    pub fn value(&self, text: Option<&str>, modes: &Modes) -> Result<Json> {
        let Some(t) = text else {
            return Ok(Json::Null);
        };
        decode(self.kind(), t, modes)
            .with_context(|| format!("column {} ({}): `{t}`", self.name, self.type_name))
    }
}

fn decode(kind: Kind, t: &str, modes: &Modes) -> Result<Json> {
    Ok(match kind {
        Kind::Bool => json!(t == "t"),
        Kind::Int16 | Kind::Int32 | Kind::Int64 => json!(t.parse::<i64>()?),
        Kind::Float32 | Kind::Float64 => float(t)?,
        Kind::Decimal { scale } => {
            let d = BigDecimal::parse(t).with_context(|| format!("numeric `{t}`"))?;
            match modes.decimal {
                DecimalMode::Precise => {
                    let r = d.rescale(scale).context("numeric scale")?;
                    logical::b64(&r.unscaled_bytes())
                }
                DecimalMode::Double => json!(d.to_f64()),
                DecimalMode::String => json!(d.to_plain_string()),
            }
        }
        Kind::VariableDecimal => {
            let d = BigDecimal::parse(t).with_context(|| format!("numeric `{t}`"))?;
            match modes.decimal {
                DecimalMode::Precise => logical::variable_scale_decimal(&d),
                DecimalMode::Double => json!(d.to_f64()),
                DecimalMode::String => json!(d.to_plain_string()),
            }
        }
        Kind::Text | Kind::Other | Kind::Uuid | Kind::Json | Kind::Xml | Kind::TimeTz => json!(t),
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
                BinaryMode::Hex => json!(hex.to_ascii_uppercase()),
            }
        }
        Kind::Date => {
            let (y, m, d) = date(t)?;
            json!(logical::days_from_civil(y, m, d))
        }
        Kind::Time { precision } => {
            let micros = time_micros(t)?;
            if modes.time == TimeMode::Adaptive && precision <= 3 || modes.time == TimeMode::Connect {
                json!(micros / 1000)
            } else {
                json!(micros)
            }
        }
        Kind::Timestamp { precision } => {
            let dt = DateTime::parse(t).with_context(|| format!("timestamp `{t}`"))?;
            if precision <= 3 || modes.time == TimeMode::Connect {
                json!(dt.epoch_millis())
            } else {
                json!(dt.epoch_micros())
            }
        }
        Kind::TimestampTz => json!(zoned(t)?),
        Kind::Interval => json!(interval_micros(t)?),
    })
}

fn float(t: &str) -> Result<Json> {
    Ok(match t {
        "NaN" => json!("NaN"),
        "Infinity" => json!("Infinity"),
        "-Infinity" => json!("-Infinity"),
        _ => json!(t.parse::<f64>()?),
    })
}

fn date(t: &str) -> Result<(i64, u32, u32)> {
    let mut p = t.splitn(3, '-');
    let y = p.next().context("year")?.parse()?;
    let m = p.next().context("month")?.parse()?;
    let d = p.next().context("day")?.parse()?;
    Ok((y, m, d))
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

/// `2026-12-15 10:00:00.5+02` → `2026-12-15T08:00:00.5Z` (UTC, the fraction kept as written).
fn zoned(t: &str) -> Result<String> {
    let cut = t
        .rfind(['+', '-'])
        .filter(|&i| i > 10)
        .context("timestamptz without an offset")?;
    let (local, off) = t.split_at(cut);
    let sign = if off.starts_with('-') { -1 } else { 1 };
    let mut parts = off[1..].split(':');
    let oh: i64 = parts.next().unwrap_or("0").parse()?;
    let om: i64 = parts.next().unwrap_or("0").parse()?;
    let os: i64 = parts.next().unwrap_or("0").parse()?;
    let dt = DateTime::parse(local).with_context(|| format!("timestamptz `{t}`"))?;
    let secs = dt.epoch_seconds() - sign * (oh * 3600 + om * 60 + os);
    let frac = local.split_once('.').map(|(_, f)| f).unwrap_or("");
    let base = DateTime::from_epoch_seconds(secs, 0).iso_utc();
    let base = base.trim_end_matches('Z');
    let base = base.split('.').next().unwrap_or(base);
    Ok(if frac.is_empty() {
        format!("{base}Z")
    } else {
        format!("{base}.{frac}Z")
    })
}

/// PostgreSQL's interval output (`1 year 2 mons 3 days 04:05:06.5`) → microseconds, with Debezium's
/// month of 30.4375 days.
fn interval_micros(t: &str) -> Result<i64> {
    const DAY: f64 = 86_400_000_000.0;
    let mut total: f64 = 0.0;
    let mut words = t.split_whitespace().peekable();
    while let Some(w) = words.next() {
        if w.contains(':') {
            let neg = w.starts_with('-');
            let v = time_micros(w.trim_start_matches(['-', '+']))? as f64;
            total += if neg { -v } else { v };
            continue;
        }
        let n: f64 = w.parse()?;
        let unit = words.next().unwrap_or("");
        total += n * match unit.trim_end_matches('s') {
            "year" => 12.0 * 30.4375 * DAY,
            "mon" => 30.4375 * DAY,
            "day" => DAY,
            o => bail!("interval unit `{o}`"),
        };
    }
    Ok(total.round() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str, typmod: i32, not_null: bool) -> PgColumn {
        PgColumn {
            name: "c".into(),
            type_name: t.into(),
            type_oid: 0,
            typmod,
            not_null,
        }
    }

    fn modes() -> Modes {
        Modes::from_config(&Config::from_map(Default::default())).unwrap()
    }

    #[test]
    fn numeric_with_a_modifier_is_a_fixed_scale_decimal() {
        // numeric(12,2): typmod = (12 << 16 | 2) + 4.
        let c = col("numeric", (12 << 16 | 2) + 4, false);
        assert_eq!(c.kind(), Kind::Decimal { scale: 2 });
        assert_eq!(c.value(Some("10.50"), &modes()).unwrap(), json!("BBo="));
        let s = c.schema(&modes()).to_json(Some("total"));
        assert_eq!(s["parameters"]["connect.decimal.precision"], "12");
    }

    #[test]
    fn dates_times_and_zones() {
        let m = modes();
        assert_eq!(col("date", -1, true).value(Some("1970-01-02"), &m).unwrap(), json!(1));
        assert_eq!(
            col("timestamp", -1, true)
                .value(Some("1970-01-01 00:00:01.5"), &m)
                .unwrap(),
            json!(1_500_000)
        );
        assert_eq!(
            col("timestamptz", -1, true)
                .value(Some("2026-12-15 10:00:00.25+02"), &m)
                .unwrap(),
            json!("2026-12-15T08:00:00.25Z")
        );
        assert_eq!(
            col("time", -1, true).value(Some("01:00:00"), &m).unwrap(),
            json!(3_600_000_000i64)
        );
        assert_eq!(
            col("bytea", -1, true).value(Some("\\x0102ff"), &m).unwrap(),
            json!("AQL/")
        );
        assert_eq!(
            col("interval", -1, true).value(Some("1 day 01:00:00"), &m).unwrap(),
            json!(90_000_000_000i64)
        );
    }
}
