//! `message.key.columns`: `<table regex>:<col>[,<col>…]` entries separated by `;`, the table as
//! `SCHEMA.TABLE` or `DB.SCHEMA.TABLE`.

use anyhow::{Context, Result};
use regex::Regex;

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
            out.push((
                re,
                cols.split(',')
                    .map(|c| c.trim().to_uppercase())
                    .filter(|c| !c.is_empty())
                    .collect(),
            ));
        }
        Ok(KeyColumns(out))
    }

    pub fn for_table(&self, db: &str, schema: &str, table: &str) -> Option<&[String]> {
        let two = format!("{schema}.{table}");
        let three = format!("{db}.{schema}.{table}");
        self.0
            .iter()
            .find(|(r, _)| r.is_match(&two) || r.is_match(&three))
            .map(|(_, c)| c.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_entries() {
        let k = KeyColumns::parse("APP.KEYED:CODE; FREEPDB1.APP.T2:a, b").unwrap();
        assert_eq!(
            k.for_table("FREEPDB1", "APP", "KEYED"),
            Some(&["CODE".to_string()][..])
        );
        assert_eq!(
            k.for_table("FREEPDB1", "APP", "T2").unwrap(),
            &["A".to_string(), "B".to_string()]
        );
        assert!(k.for_table("FREEPDB1", "APP", "OTHER").is_none());
        assert!(KeyColumns::parse("nocolon").is_err());
    }
}
