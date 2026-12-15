//! Decoding Oracle's on-disk value formats, for rows LogMiner could not decode.
//!
//! With `DICT_FROM_ONLINE_CATALOG`, a row written under an older version of a table than the
//! current dictionary comes back as `"COL n" = HEXTORAW('...')`. A connector that keeps its own
//! schema history can still decode it: `COL n` is the n-th column of the table version valid at
//! the row's SCN, and the bytes are the column's storage format. This is the "hybrid" mining
//! strategy; this module shows the formats are tractable. Expected values come from `DUMP()`.

pub fn hex(s: &str) -> Result<Vec<u8>, String> {
    if !s.len().is_multiple_of(2) {
        return Err("odd hex length".into());
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

/// Oracle NUMBER (Typ=2): exponent byte, then base-100 digits.
pub fn number(b: &[u8]) -> Result<String, String> {
    let (&e, rest) = b.split_first().ok_or("empty NUMBER")?;
    if e == 0x80 {
        return Ok("0".into());
    }
    let negative = e & 0x80 == 0;
    let (exp, digits): (i32, Vec<u8>) = if negative {
        let d = match rest.last() {
            Some(&102) => &rest[..rest.len() - 1],
            _ => rest,
        };
        (0x3e - e as i32, d.iter().map(|&x| 101 - x).collect())
    } else {
        (e as i32 - 0xc1, rest.iter().map(|&x| x - 1).collect())
    };
    if digits.iter().any(|&d| d > 99) {
        return Err("bad NUMBER digit".into());
    }
    // Value = 0.d1 d2 d3 ... (base 100) * 100^(exp + 1).
    let mut s: String = digits.iter().map(|d| format!("{d:02}")).collect();
    let point = 2 * (exp + 1); // position of the decimal point in `s`
    let mut out = if point <= 0 {
        format!("0.{}{}", "0".repeat((-point) as usize), s)
    } else if point as usize >= s.len() {
        s.push_str(&"0".repeat(point as usize - s.len()));
        s
    } else {
        format!("{}.{}", &s[..point as usize], &s[point as usize..])
    };
    if out.contains('.') {
        out = out.trim_end_matches('0').trim_end_matches('.').to_string();
    }
    let out = out.trim_start_matches('0');
    let out = if out.is_empty() || out.starts_with('.') {
        format!("0{out}")
    } else {
        out.to_string()
    };
    Ok(if negative { format!("-{out}") } else { out })
}

/// DATE (Typ=12): century+100, year+100, month, day, hour+1, minute+1, second+1.
pub fn date(b: &[u8]) -> Result<String, String> {
    if b.len() < 7 {
        return Err("short DATE".into());
    }
    let year = (b[0] as i32 - 100) * 100 + (b[1] as i32 - 100);
    let mut s = format!(
        "{year:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        b[2],
        b[3],
        b[4] - 1,
        b[5] - 1,
        b[6] - 1
    );
    // TIMESTAMP (Typ=180) adds 4 bytes of nanoseconds, big-endian.
    if b.len() >= 11 {
        let ns = u32::from_be_bytes([b[7], b[8], b[9], b[10]]);
        s.push_str(&format!(".{ns:09}"));
    }
    Ok(s)
}

/// VARCHAR2 / CHAR in an AL32UTF8 database: the bytes are UTF-8.
pub fn varchar(b: &[u8]) -> Result<String, String> {
    String::from_utf8(b.to_vec()).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(h: &str) -> String {
        number(&hex(&h.replace(',', "")).unwrap()).unwrap()
    }

    #[test]
    fn numbers_match_dump() {
        // DUMP(v,16) output from Oracle Free 23ai, see FINDINGS.md.
        assert_eq!(n("80"), "0");
        assert_eq!(n("c102"), "1");
        assert_eq!(n("3e5e66"), "-7");
        assert_eq!(n("c20d23394f"), "1234.5678");
        assert_eq!(n("406466"), "-0.0001");
        assert_eq!(n("c1040f105d42245a50"), "3.14159265358979");
        assert_eq!(n("b202"), "0.000000000000000000000000000001");
        assert_eq!(n("c202"), "100");
        assert_eq!(n("3d59432d1766"), "-1234.5678");
        assert_eq!(n("c1645b"), "99.9");
        assert_eq!(n("ff0b").len(), 126); // 1E+125
    }

    #[test]
    fn dates_match_dump() {
        assert_eq!(
            date(&hex("787e0c0f0b0c0d").unwrap()).unwrap(),
            "2026-12-15 10:11:12"
        );
        assert_eq!(
            date(&hex("787e0c0f0b0c0d075bca00").unwrap()).unwrap(),
            "2026-12-15 10:11:12.123456000"
        );
        assert_eq!(
            date(&hex("6438030f010101").unwrap()).unwrap(),
            "-044-03-15 00:00:00"
        );
    }

    #[test]
    fn recorded_col_n_rows_decode_with_the_schema_version() {
        // recordings/addcol: rows written before ADD COLUMN, mined after DROP COLUMN.
        // Schema history at their SCN: ID NUMBER, A VARCHAR2, B VARCHAR2.
        assert_eq!(n("c102"), "1");
        assert_eq!(varchar(&hex("6131").unwrap()).unwrap(), "a1");
        assert_eq!(
            varchar(&hex("61312d6368616e676564").unwrap()).unwrap(),
            "a1-changed"
        );
        assert_eq!(varchar(&hex("6231").unwrap()).unwrap(), "b1");
        // Written after ADD COLUMN (ID, A, B, EXTRA), still before the DROP.
        assert_eq!(varchar(&hex("7832").unwrap()).unwrap(), "x2");
    }
}

/// NVARCHAR2 / NCHAR in an AL16UTF16 national character set: UTF-16 big-endian.
pub fn nvarchar(b: &[u8]) -> Result<String, String> {
    if !b.len().is_multiple_of(2) {
        return Err("odd UTF-16 length".into());
    }
    let units: Vec<u16> = b
        .chunks(2)
        .map(|c| u16::from_be_bytes([c[0], c[1]]))
        .collect();
    String::from_utf16(&units).map_err(|e| e.to_string())
}

/// BINARY_FLOAT (Typ=100) / BINARY_DOUBLE (Typ=101): IEEE big-endian with the sign bit flipped for
/// positive numbers and every bit flipped for negative ones (so bytes sort like numbers).
pub fn binary_float(b: &[u8]) -> Result<f64, String> {
    let mut v = b.to_vec();
    if v.is_empty() {
        return Err("empty binary float".into());
    }
    if v[0] & 0x80 != 0 {
        v[0] &= 0x7f;
    } else {
        v.iter_mut().for_each(|x| *x = !*x);
    }
    match v.len() {
        4 => Ok(f32::from_be_bytes([v[0], v[1], v[2], v[3]]) as f64),
        8 => Ok(f64::from_be_bytes([
            v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7],
        ])),
        n => Err(format!("binary float of {n} bytes")),
    }
}

/// TIMESTAMP WITH TIME ZONE (Typ=181, 13 bytes): the UTC instant in the TIMESTAMP layout, then the
/// offset as hour + 20 and minute + 60 (a region id instead when the high bit of byte 11 is set).
/// Returns the UTC date-time text and the offset in minutes.
pub fn timestamp_tz(b: &[u8]) -> Result<(String, Option<i32>), String> {
    if b.len() < 13 {
        return Err("short TIMESTAMP WITH TIME ZONE".into());
    }
    let utc = date(&b[..11])?;
    if b[11] & 0x80 != 0 {
        return Ok((utc, None));
    }
    let offset = (b[11] as i32 - 20) * 60 + (b[12] as i32 - 60);
    Ok((utc, Some(offset)))
}

#[cfg(test)]
mod more_tests {
    use super::*;

    #[test]
    fn national_text_and_binary_floats() {
        assert_eq!(nvarchar(&hex("03a903bc").unwrap()).unwrap(), "Ωμ");
        // 1.25f32 = 0x3fa00000 → sign flipped 0xbfa00000; -1.5f32 = 0xbfc00000 → all flipped 0x403fffff.
        assert_eq!(binary_float(&hex("bfa00000").unwrap()).unwrap(), 1.25);
        assert_eq!(binary_float(&hex("403fffff").unwrap()).unwrap(), -1.5);
    }
}
