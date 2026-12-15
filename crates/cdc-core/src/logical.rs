//! Debezium and Kafka Connect logical types: names and value encodings.

use crate::schema::{Schema, Type};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value as Json, json};

pub const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
pub const VARIABLE_SCALE_DECIMAL: &str = "io.debezium.data.VariableScaleDecimal";
pub const TIMESTAMP: &str = "io.debezium.time.Timestamp";
pub const MICRO_TIMESTAMP: &str = "io.debezium.time.MicroTimestamp";
pub const NANO_TIMESTAMP: &str = "io.debezium.time.NanoTimestamp";
pub const ZONED_TIMESTAMP: &str = "io.debezium.time.ZonedTimestamp";
pub const MICRO_DURATION: &str = "io.debezium.time.MicroDuration";
pub const INTERVAL: &str = "io.debezium.time.Interval";
pub const ENUM: &str = "io.debezium.data.Enum";

/// A decimal number as an unscaled integer (decimal digits, sign apart) and a scale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigDecimal {
    pub negative: bool,
    /// Decimal digits of the unscaled value, no leading zeros ("0" for zero).
    pub digits: String,
    pub scale: i32,
}

impl BigDecimal {
    /// Parses `-12.340`, `.5`, `1E+125`, `1.5e-3`. The scale is what the text states, as Java's
    /// `new BigDecimal(text)` does: `1.50` has scale 2, `1E+2` scale -2.
    pub fn parse(text: &str) -> Option<BigDecimal> {
        let t = text.trim();
        let (negative, t) = match t.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, t.strip_prefix('+').unwrap_or(t)),
        };
        let (mantissa, exp) = match t.find(['e', 'E']) {
            Some(i) => (&t[..i], t[i + 1..].parse::<i32>().ok()?),
            None => (t, 0),
        };
        let (int, frac) = match mantissa.split_once('.') {
            Some((a, b)) => (a, b),
            None => (mantissa, ""),
        };
        if int.is_empty() && frac.is_empty() {
            return None;
        }
        if !int.chars().chain(frac.chars()).all(|c| c.is_ascii_digit()) {
            return None;
        }
        let all = format!("{int}{frac}");
        let digits = all.trim_start_matches('0');
        let digits = if digits.is_empty() {
            "0".to_string()
        } else {
            digits.to_string()
        };
        let scale = frac.len() as i32 - exp;
        let negative = negative && digits != "0";
        Some(BigDecimal {
            negative,
            digits,
            scale,
        })
    }

    /// Changes the scale. Raising adds zeros; lowering drops digits only when they are zeros.
    pub fn rescale(&self, scale: i32) -> Option<BigDecimal> {
        let mut d = self.clone();
        if scale > d.scale {
            if d.digits != "0" {
                d.digits.push_str(&"0".repeat((scale - d.scale) as usize));
            }
        } else if scale < d.scale {
            let drop = (d.scale - scale) as usize;
            if d.digits != "0" {
                // Only trailing zeros may be dropped; anything else would change the value.
                if d.digits.len() > drop
                    && d.digits[d.digits.len() - drop..].chars().all(|c| c == '0')
                {
                    d.digits.truncate(d.digits.len() - drop);
                } else {
                    return None;
                }
            }
        }
        d.scale = scale;
        Some(d)
    }

    /// Java's `BigDecimal.stripTrailingZeros()`.
    pub fn strip_trailing_zeros(&self) -> BigDecimal {
        if self.digits == "0" {
            return BigDecimal {
                negative: false,
                digits: "0".into(),
                scale: 0,
            };
        }
        let trimmed = self.digits.trim_end_matches('0');
        let removed = (self.digits.len() - trimmed.len()) as i32;
        BigDecimal {
            negative: self.negative,
            digits: trimmed.to_string(),
            scale: self.scale - removed,
        }
    }

    /// The unscaled value as minimal two's-complement big-endian bytes (Java `BigInteger.toByteArray`).
    pub fn unscaled_bytes(&self) -> Vec<u8> {
        // Decimal string → base-256 magnitude by repeated division.
        let mut num: Vec<u8> = self.digits.bytes().map(|b| b - b'0').collect();
        let mut mag: Vec<u8> = Vec::new();
        while !(num.len() == 1 && num[0] == 0) && !num.is_empty() {
            let mut rem: u32 = 0;
            let mut next = Vec::with_capacity(num.len());
            for d in &num {
                let cur = rem * 10 + *d as u32;
                let q = cur / 256;
                rem = cur % 256;
                if !(next.is_empty() && q == 0) {
                    next.push(q as u8);
                }
            }
            mag.push(rem as u8);
            num = if next.is_empty() { vec![0] } else { next };
        }
        mag.reverse(); // big-endian magnitude, possibly empty for zero
        if mag.is_empty() {
            return vec![0];
        }
        if !self.negative {
            if mag[0] & 0x80 != 0 {
                mag.insert(0, 0);
            }
            return mag;
        }
        // Two's complement of the magnitude.
        let mut v: Vec<u8> = mag.iter().map(|b| !b).collect();
        for b in v.iter_mut().rev() {
            let (n, carry) = b.overflowing_add(1);
            *b = n;
            if !carry {
                break;
            }
        }
        if v[0] & 0x80 == 0 {
            v.insert(0, 0xff);
        }
        // Minimal form: drop redundant leading 0xff.
        while v.len() > 1 && v[0] == 0xff && v[1] & 0x80 != 0 {
            v.remove(0);
        }
        v
    }

    pub fn to_f64(&self) -> f64 {
        let s = format!(
            "{}{}e{}",
            if self.negative { "-" } else { "" },
            self.digits,
            -self.scale
        );
        s.parse().unwrap_or(f64::NAN)
    }

    /// Java's `BigDecimal.toPlainString()`.
    pub fn to_plain_string(&self) -> String {
        let sign = if self.negative { "-" } else { "" };
        if self.scale <= 0 {
            let zeros = if self.digits == "0" {
                String::new()
            } else {
                "0".repeat((-self.scale) as usize)
            };
            return format!("{sign}{}{zeros}", self.digits);
        }
        let s = self.scale as usize;
        if self.digits.len() > s {
            let (a, b) = self.digits.split_at(self.digits.len() - s);
            format!("{sign}{a}.{b}")
        } else {
            format!(
                "{sign}0.{}{}",
                "0".repeat(s - self.digits.len()),
                self.digits
            )
        }
    }
}

pub fn b64(bytes: &[u8]) -> Json {
    json!(B64.encode(bytes))
}

pub fn decimal_schema(scale: i32, precision: Option<u32>, optional: bool) -> Schema {
    let mut s = Schema::new(Type::Bytes)
        .optional(optional)
        .named(DECIMAL)
        .version(1)
        .param("scale", scale.to_string());
    if let Some(p) = precision {
        s = s.param("connect.decimal.precision", p.to_string());
    }
    s
}

pub fn variable_scale_decimal_schema(optional: bool) -> Schema {
    Schema::strct()
        .field("scale", Schema::new(Type::Int32))
        .field("value", Schema::new(Type::Bytes))
        .optional(optional)
        .named(VARIABLE_SCALE_DECIMAL)
        .version(1)
        .doc("Variable scaled decimal")
}

pub fn variable_scale_decimal(d: &BigDecimal) -> Json {
    json!({"scale": d.scale, "value": B64.encode(d.unscaled_bytes())})
}

/// Days from 1970-01-01 to the proleptic Gregorian date (Howard Hinnant's algorithm).
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m as i64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// The civil date of a day number (inverse of [`days_from_civil`]).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// A local date-time, nanosecond precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateTime {
    pub year: i64,
    pub month: u32,
    pub day: u32,
    pub hour: u32,
    pub minute: u32,
    pub second: u32,
    pub nanos: u32,
}

impl DateTime {
    /// Parses `YYYY-MM-DD[ HH:MI:SS[.fffffffff]]` (a leading `-` for BC years).
    pub fn parse(s: &str) -> Option<DateTime> {
        let s = s.trim();
        let (neg, s) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s),
        };
        let (date, time) = match s.split_once([' ', 'T']) {
            Some((a, b)) => (a, b),
            None => (s, "00:00:00"),
        };
        let mut dp = date.split('-');
        let year: i64 = dp.next()?.parse().ok()?;
        let month: u32 = dp.next()?.parse().ok()?;
        let day: u32 = dp.next()?.parse().ok()?;
        let (hms, frac) = match time.split_once('.') {
            Some((a, b)) => (a, b),
            None => (time, ""),
        };
        let mut tp = hms.split(':');
        let hour: u32 = tp.next()?.parse().ok()?;
        let minute: u32 = tp.next().unwrap_or("0").parse().ok()?;
        let second: u32 = tp.next().unwrap_or("0").parse().ok()?;
        let frac = frac.trim();
        if frac.len() > 9 || !frac.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let nanos: u32 = if frac.is_empty() {
            0
        } else {
            format!("{frac:0<9}").parse().ok()?
        };
        Some(DateTime {
            year: if neg { -year } else { year },
            month,
            day,
            hour,
            minute,
            second,
            nanos,
        })
    }

    pub fn epoch_seconds(&self) -> i64 {
        days_from_civil(self.year, self.month, self.day) * 86400
            + (self.hour * 3600 + self.minute * 60 + self.second) as i64
    }
    pub fn epoch_millis(&self) -> i64 {
        self.epoch_seconds() * 1000 + (self.nanos / 1_000_000) as i64
    }
    pub fn epoch_micros(&self) -> i64 {
        self.epoch_seconds() * 1_000_000 + (self.nanos / 1000) as i64
    }
    pub fn epoch_nanos(&self) -> i128 {
        self.epoch_seconds() as i128 * 1_000_000_000 + self.nanos as i128
    }

    pub fn from_epoch_seconds(secs: i64, nanos: u32) -> DateTime {
        let days = secs.div_euclid(86400);
        let rem = secs.rem_euclid(86400) as u32;
        let (year, month, day) = civil_from_days(days);
        DateTime {
            year,
            month,
            day,
            hour: rem / 3600,
            minute: rem % 3600 / 60,
            second: rem % 60,
            nanos,
        }
    }

    /// ISO-8601 as Java's `DateTimeFormatter.ISO_OFFSET_DATE_TIME` writes it with offset `Z`
    /// (fraction trimmed to 3, 6 or 9 digits; omitted when zero; seconds always present).
    pub fn iso_utc(&self) -> String {
        format!("{}Z", self.iso_local())
    }

    pub fn iso_local(&self) -> String {
        let mut s = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        );
        if self.nanos != 0 {
            let n = format!("{:09}", self.nanos);
            let n = if n.ends_with("000000") {
                &n[..3]
            } else if n.ends_with("000") {
                &n[..6]
            } else {
                &n[..]
            };
            s.push('.');
            s.push_str(n);
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b64d(d: &str) -> String {
        B64.encode(BigDecimal::parse(d).unwrap().unscaled_bytes())
    }

    #[test]
    fn unscaled_bytes_match_java_biginteger() {
        // Debezium recordings: 10.50 at scale 2 → "BBo=" (1050), 11.00 → "BEw=" (1100), 7.00 → "Arw=" (700).
        assert_eq!(
            B64.encode(BigDecimal::parse("10.50").unwrap().unscaled_bytes()),
            "BBo="
        );
        assert_eq!(
            B64.encode(
                BigDecimal::parse("11")
                    .unwrap()
                    .rescale(2)
                    .unwrap()
                    .unscaled_bytes()
            ),
            "BEw="
        );
        assert_eq!(b64d("7.00"), "Arw=");
        assert_eq!(b64d("3.25"), "AUU=");
        assert_eq!(BigDecimal::parse("0").unwrap().unscaled_bytes(), vec![0]);
        assert_eq!(
            BigDecimal::parse("127").unwrap().unscaled_bytes(),
            vec![0x7f]
        );
        assert_eq!(
            BigDecimal::parse("128").unwrap().unscaled_bytes(),
            vec![0x00, 0x80]
        );
        assert_eq!(
            BigDecimal::parse("-1").unwrap().unscaled_bytes(),
            vec![0xff]
        );
        assert_eq!(
            BigDecimal::parse("-128").unwrap().unscaled_bytes(),
            vec![0x80]
        );
        assert_eq!(
            BigDecimal::parse("-129").unwrap().unscaled_bytes(),
            vec![0xff, 0x7f]
        );
        assert_eq!(
            BigDecimal::parse("-256").unwrap().unscaled_bytes(),
            vec![0xff, 0x00]
        );
        assert_eq!(
            BigDecimal::parse("65535").unwrap().unscaled_bytes(),
            vec![0x00, 0xff, 0xff]
        );
    }

    #[test]
    fn parse_scales_like_java() {
        assert_eq!(
            BigDecimal::parse("1E+125").unwrap(),
            BigDecimal {
                negative: false,
                digits: "1".into(),
                scale: -125
            }
        );
        assert_eq!(BigDecimal::parse(".0001").unwrap().scale, 4);
        assert!(!BigDecimal::parse("-0").unwrap().negative);
        assert_eq!(
            BigDecimal::parse("1.50")
                .unwrap()
                .strip_trailing_zeros()
                .scale,
            1
        );
        assert_eq!(
            BigDecimal::parse("100").unwrap().strip_trailing_zeros(),
            BigDecimal {
                negative: false,
                digits: "1".into(),
                scale: -2
            }
        );
        assert_eq!(
            BigDecimal::parse("-.0001").unwrap().to_plain_string(),
            "-0.0001"
        );
        assert!(BigDecimal::parse("abc").is_none());
    }

    #[test]
    fn civil_dates_round_trip() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2026, 12, 15), 20802);
        assert_eq!(days_from_civil(1900, 1, 1), -25567);
        for z in [-800_000i64, -1, 0, 1, 20802, 2_000_000] {
            let (y, m, d) = civil_from_days(z);
            assert_eq!(days_from_civil(y, m, d), z);
        }
        // Debezium: DATE '2026-12-15' → 1797292800000 ms.
        assert_eq!(
            DateTime::parse("2026-12-15").unwrap().epoch_millis(),
            1_797_292_800_000
        );
    }

    #[test]
    fn iso_fraction_trimming() {
        let d = DateTime::parse("2026-12-15 10:11:12.123456000").unwrap();
        assert_eq!(d.iso_utc(), "2026-12-15T10:11:12.123456Z");
        assert_eq!(
            DateTime::parse("2026-12-15 10:11:12").unwrap().iso_utc(),
            "2026-12-15T10:11:12Z"
        );
        assert_eq!(
            DateTime::parse("2026-12-15 10:11:12.1").unwrap().iso_utc(),
            "2026-12-15T10:11:12.100Z"
        );
    }
}
