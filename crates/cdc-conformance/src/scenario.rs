//! Scenario files (RFC 0301 §Scenario library): schema, seed, settings that differ from the defaults,
//! and ordered steps.

use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "all_databases")]
    pub databases: Vec<String>,
    /// Connector properties that differ from the harness defaults (same for both tools).
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    /// Captured tables (unqualified names in the APP schema). The sentinel table is added.
    pub tables: Vec<String>,
    /// Statements run before capture starts: CREATE TABLE, seed rows.
    #[serde(default)]
    pub setup: Vec<String>,
    #[serde(default)]
    pub steps: Vec<Step>,
    #[serde(default)]
    pub expect: Expect,
    /// Compared only live: positions differ between runs and cannot be normalised.
    #[serde(default)]
    pub live_only: bool,
}

fn all_databases() -> Vec<String> {
    vec!["oracle".into()]
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    /// Data events on table topics, tombstones included, snapshot included, sentinel excluded.
    pub events: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Sql {
    One(String),
    Many(Vec<String>),
}

impl Sql {
    pub fn statements(&self) -> Vec<String> {
        match self {
            Sql::One(s) => vec![s.clone()],
            Sql::Many(v) => v.clone(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Step {
    /// SQL in a named application session; `COMMIT` / `ROLLBACK` are statements like any other.
    Session {
        session: String,
        sql: Sql,
    },
    /// SQL as SYSTEM in CDB$ROOT (log switches, archiving).
    Admin {
        admin: Sql,
    },
    Sleep {
        sleep_ms: u64,
    },
    Fault {
        fault: Fault,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fault {
    /// Only `sut`: the harness can kill ekos-cdc, not the Connect worker.
    pub kill: String,
    #[serde(default = "default_restart")]
    pub restart_after_ms: u64,
    /// Steps run while the tool is down (then it restarts after `restart_after_ms`).
    #[serde(default)]
    pub while_down: Vec<Step>,
}

fn default_restart() -> u64 {
    2000
}

pub fn load(path: &Path) -> Result<Scenario> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let s: Scenario =
        serde_yaml::from_str(&text).with_context(|| format!("parse {}", path.display()))?;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_rfc_example_shape() {
        let s: Scenario = serde_yaml::from_str(
            r#"
name: tx-across-log-switch
config: { snapshot.mode: no_data }
tables: [INV]
setup:
  - CREATE TABLE inv (id NUMBER PRIMARY KEY, total NUMBER(12,2))
steps:
  - session: a
    sql: INSERT INTO inv VALUES (1, 10.50)
  - admin: ALTER SYSTEM SWITCH LOGFILE
  - session: b
    sql: ["INSERT INTO inv VALUES (2, 7)", "COMMIT"]
  - sleep_ms: 100
  - fault: { kill: sut }
expect: { events: 5 }
"#,
        )
        .unwrap();
        assert_eq!(s.steps.len(), 5);
        assert!(matches!(s.steps[2], Step::Session { ref sql, .. } if sql.statements().len() == 2));
        assert!(matches!(s.steps[4], Step::Fault { ref fault } if fault.restart_after_ms == 2000));
    }
}
