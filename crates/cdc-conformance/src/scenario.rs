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
    /// Per database, properties added to `config` (`{sqlserver: {data.query.mode: function}}`).
    #[serde(default)]
    pub config_for: BTreeMap<String, BTreeMap<String, String>>,
    /// Captured tables (unqualified names in the APP schema). The sentinel table is added.
    pub tables: Vec<String>,
    /// SQL Server: tables the harness does not enable CDC on (a step does, while the tools stream).
    #[serde(default)]
    pub capture_later: Vec<String>,
    /// Statements run before capture starts: CREATE TABLE, seed rows. A list, or a map from database
    /// to list where the dialects differ.
    #[serde(default = "no_sql")]
    pub setup: Sql,
    #[serde(default)]
    pub steps: Vec<Step>,
    #[serde(default)]
    pub expect: Expect,
    /// Row fields left out in golden mode: values a recording cannot reproduce (`rowversion`).
    #[serde(default)]
    pub golden_ignore: Vec<String>,
    /// Compared only live: positions differ between runs and cannot be normalised.
    #[serde(default)]
    pub live_only: bool,
}

fn all_databases() -> Vec<String> {
    vec!["oracle".into()]
}

fn no_sql() -> Sql {
    Sql::Many(vec![])
}

impl Scenario {
    /// Whether the scenario runs on `db`: MariaDB runs the MySQL scenarios.
    pub fn runs_on(&self, db: &str) -> bool {
        self.databases
            .iter()
            .any(|d| d == db || (db == "mariadb" && d == "mysql"))
    }

    pub fn setup_for(&self, db: &str) -> Vec<String> {
        self.setup.statements_for(db)
    }

    /// `config` with the database's own additions.
    pub fn config_for_db(&self, db: &str) -> BTreeMap<String, String> {
        let mut m = self.config.clone();
        let fallback = (db == "mariadb")
            .then(|| self.config_for.get("mysql"))
            .flatten();
        if let Some(extra) = self.config_for.get(db).or(fallback) {
            m.extend(extra.clone());
        }
        m
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    /// Data events on table topics, tombstones included, snapshot included, sentinel excluded.
    pub events: Option<usize>,
}

/// SQL for every database, or per database (`{oracle: …, sqlserver: …}`) where dialects differ
/// (EKOS RFC 0305 §11, finding 4): one file per scenario, so the databases cannot drift apart.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Sql {
    One(String),
    Many(Vec<String>),
    ByDb(BTreeMap<String, Sql>),
}

impl Sql {
    pub fn statements_for(&self, db: &str) -> Vec<String> {
        match self {
            Sql::One(s) => vec![s.clone()],
            Sql::Many(v) => v.clone(),
            // MariaDB runs the MySQL statements unless a scenario gives its own (EKOS RFC 0306).
            Sql::ByDb(m) => m
                .get(db)
                .or_else(|| (db == "mariadb").then(|| m.get("mysql")).flatten())
                .map(|s| s.statements_for(db))
                .unwrap_or_default(),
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
        assert!(
            matches!(s.steps[2], Step::Session { ref sql, .. } if sql.statements_for("oracle").len() == 2)
        );
        assert!(matches!(s.steps[4], Step::Fault { ref fault } if fault.restart_after_ms == 2000));
    }

    #[test]
    fn sql_per_database() {
        let s: Scenario = serde_yaml::from_str(
            r#"
name: x
databases: [oracle, sqlserver]
tables: [T]
setup:
  oracle: ["CREATE TABLE t (id NUMBER PRIMARY KEY)"]
  sqlserver: ["CREATE TABLE APP.T (ID int PRIMARY KEY)"]
steps:
  - session: a
    sql: {oracle: "INSERT INTO t VALUES (1)", sqlserver: ["INSERT INTO APP.T VALUES (1)", COMMIT]}
config_for: {sqlserver: {data.query.mode: function}}
"#,
        )
        .unwrap();
        assert_eq!(
            s.setup_for("sqlserver"),
            vec!["CREATE TABLE APP.T (ID int PRIMARY KEY)"]
        );
        assert_eq!(s.setup_for("oracle").len(), 1);
        let Step::Session { sql, .. } = &s.steps[0] else {
            panic!()
        };
        assert_eq!(sql.statements_for("sqlserver").len(), 2);
        assert_eq!(s.config_for_db("sqlserver")["data.query.mode"], "function");
        assert!(s.config_for_db("oracle").is_empty());
    }
}
