//! PostgreSQL write-ahead-log positions: a 64-bit byte position, written `X/Y` (two hex halves).

use anyhow::{Result, bail};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn(pub u64);

impl Lsn {
    pub const ZERO: Lsn = Lsn(0);

    /// `16/B374D848` → the position.
    pub fn parse(text: &str) -> Result<Lsn> {
        let Some((hi, lo)) = text.trim().split_once('/') else {
            bail!("`{text}` is not an LSN (X/Y)");
        };
        let hi = u64::from_str_radix(hi, 16)?;
        let lo = u64::from_str_radix(lo, 16)?;
        if hi > u64::from(u32::MAX) || lo > u64::from(u32::MAX) {
            bail!("`{text}` is not an LSN (each half is 32 bits)");
        }
        Ok(Lsn((hi << 32) | lo))
    }
}

impl std::fmt::Display for Lsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_and_number_round_trip() {
        let l = Lsn::parse("16/B374D848").unwrap();
        assert_eq!(l.0, 0x16_B374_D848);
        assert_eq!(l.to_string(), "16/B374D848");
        assert_eq!(Lsn::parse("0/0").unwrap(), Lsn::ZERO);
        assert!(Lsn::parse("16").is_err());
        assert!(Lsn::parse("1FFFFFFFF/0").is_err());
    }
}
