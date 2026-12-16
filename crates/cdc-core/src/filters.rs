//! Include / exclude lists, Debezium's way: each entry is a regular expression matched against the
//! whole identifier (`SCHEMA.TABLE`, `SCHEMA.TABLE.COLUMN`), case-insensitively for Oracle.

use crate::config::Config;
use anyhow::{Context, Result};
use regex::Regex;

#[derive(Debug, Clone, Default)]
pub struct Filters {
    table_include: Vec<Regex>,
    table_exclude: Vec<Regex>,
    schema_include: Vec<Regex>,
    schema_exclude: Vec<Regex>,
    column_include: Vec<Regex>,
    column_exclude: Vec<Regex>,
    /// Operation codes from `skipped.operations` (`c`, `u`, `d`, `t`).
    pub skipped_ops: Vec<String>,
}

fn compile(items: Vec<String>) -> Result<Vec<Regex>> {
    items
        .into_iter()
        .map(|p| {
            Regex::new(&format!("(?i)^(?:{p})$")).with_context(|| format!("bad pattern `{p}`"))
        })
        .collect()
}

fn any(v: &[Regex], s: &str) -> bool {
    v.iter().any(|r| r.is_match(s))
}

impl Filters {
    pub fn from_config(c: &Config) -> Result<Self> {
        let skipped = c.get("skipped.operations")?.unwrap_or_else(|| "t".into());
        let skipped_ops = if skipped.trim() == "none" {
            vec![]
        } else {
            crate::config::split_list(&skipped)
        };
        Ok(Filters {
            table_include: compile(c.list("table.include.list")?)?,
            table_exclude: compile(c.list("table.exclude.list")?)?,
            schema_include: compile(c.list("schema.include.list")?)?,
            schema_exclude: compile(c.list("schema.exclude.list")?)?,
            column_include: compile(c.list("column.include.list")?)?,
            column_exclude: compile(c.list("column.exclude.list")?)?,
            skipped_ops,
        })
    }

    /// The schema-level lists alone (`schema.include.list` / `schema.exclude.list`).
    pub fn schema(&self, schema: &str) -> bool {
        (self.schema_include.is_empty() || any(&self.schema_include, schema))
            && !any(&self.schema_exclude, schema)
    }

    pub fn table(&self, schema: &str, table: &str) -> bool {
        let st = format!("{schema}.{table}");
        if !self.schema_include.is_empty() && !any(&self.schema_include, schema) {
            return false;
        }
        if any(&self.schema_exclude, schema) {
            return false;
        }
        if !self.table_include.is_empty() && !any(&self.table_include, &st) {
            return false;
        }
        !any(&self.table_exclude, &st)
    }

    pub fn column(&self, schema: &str, table: &str, column: &str) -> bool {
        let c = format!("{schema}.{table}.{column}");
        if !self.column_include.is_empty() {
            return any(&self.column_include, &c);
        }
        !any(&self.column_exclude, &c)
    }

    pub fn skips(&self, op_code: &str) -> bool {
        self.skipped_ops.iter().any(|o| o == op_code)
    }

    /// Schemas the include lists can match, upper-cased, when they are literal (for the mining filter).
    pub fn literal_schemas(&self) -> Option<Vec<String>> {
        let mut out = Vec::new();
        for r in self.schema_include.iter().chain(&self.table_include) {
            let src = r
                .as_str()
                .trim_start_matches("(?i)^(?:")
                .trim_end_matches(")$");
            let schema = src.split('.').next()?.replace('\\', "");
            if schema
                .chars()
                .any(|c| !(c.is_alphanumeric() || c == '_' || c == '$' || c == '#'))
            {
                return None;
            }
            out.push(schema.to_uppercase());
        }
        if out.is_empty() {
            return None;
        }
        out.sort();
        out.dedup();
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn f(pairs: &[(&str, &str)]) -> Filters {
        let m: BTreeMap<String, String> = pairs
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        Filters::from_config(&Config::from_map(m)).unwrap()
    }

    #[test]
    fn include_lists_are_anchored_regexes() {
        let x = f(&[("table.include.list", "APP.INV,APP.ORD.*")]);
        assert!(x.table("APP", "INV"));
        assert!(x.table("app", "inv"));
        assert!(!x.table("APP", "INVX"));
        assert!(x.table("APP", "ORDERS"));
        assert!(!x.table("OTHER", "INV"));
        assert_eq!(x.literal_schemas(), Some(vec!["APP".into()]));
    }

    #[test]
    fn columns_and_skipped_operations() {
        let x = f(&[
            ("column.exclude.list", "APP.FLT.SECRET"),
            ("skipped.operations", "u,d"),
        ]);
        assert!(!x.column("APP", "FLT", "SECRET"));
        assert!(x.column("APP", "FLT", "V"));
        assert!(x.skips("u") && !x.skips("c"));
        assert!(f(&[]).skips("t"));
        assert!(!f(&[("skipped.operations", "none")]).skips("t"));
    }
}
