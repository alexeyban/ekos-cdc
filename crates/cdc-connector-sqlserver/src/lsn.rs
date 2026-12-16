//! SQL Server log sequence numbers: 10 bytes, written by Debezium as `0000002b:00000900:0010`.

use anyhow::{Result, bail};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn(pub [u8; 10]);

impl Lsn {
    pub const ZERO: Lsn = Lsn([0; 10]);

    pub fn from_bytes(b: &[u8]) -> Result<Lsn> {
        let a: [u8; 10] = b
            .try_into()
            .map_err(|_| anyhow::anyhow!("an LSN has 10 bytes, got {}", b.len()))?;
        Ok(Lsn(a))
    }

    pub fn parse(s: &str) -> Result<Lsn> {
        let hex: String = s.chars().filter(|c| *c != ':').collect();
        if hex.len() != 20 || s.split(':').map(str::len).collect::<Vec<_>>() != [8, 8, 4] {
            bail!("`{s}` is not an LSN (xxxxxxxx:xxxxxxxx:xxxx)");
        }
        let mut out = [0u8; 10];
        for (i, o) in out.iter_mut().enumerate() {
            *o = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)?;
        }
        Ok(Lsn(out))
    }

    pub fn is_zero(&self) -> bool {
        self.0 == [0; 10]
    }

    /// `0x…` for a SQL literal.
    pub fn literal(&self) -> String {
        let mut s = String::from("0x");
        for b in self.0 {
            s.push_str(&format!("{b:02X}"));
        }
        s
    }
}

impl std::fmt::Display for Lsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let h: String = self.0.iter().map(|b| format!("{b:02x}")).collect();
        write!(f, "{}:{}:{}", &h[0..8], &h[8..16], &h[16..20])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_debeziums_text_form() {
        let l = Lsn::from_bytes(&[0, 0, 0, 43, 0, 0, 9, 0, 0, 16]).unwrap();
        assert_eq!(l.to_string(), "0000002b:00000900:0010");
        assert_eq!(Lsn::parse("0000002b:00000900:0010").unwrap(), l);
        assert_eq!(l.literal(), "0x0000002B000009000010");
        assert!(Lsn::parse("0000002b00000900:0010").is_err());
        assert!(Lsn::ZERO < l);
    }
}
