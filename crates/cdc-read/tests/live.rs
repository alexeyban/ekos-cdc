//! Reading a table from each source, against `conformance/compose/<database>.yaml`. The fixture is made by
//! `conformance/scripts/read-live.sh`, which then runs this with `EKOS_CDC_READ_LIVE=<database>,…`.

use anyhow::Result;
use cdc_core::config::Config;
use cdc_core::envelope::TableDef;
use cdc_core::read::{ReadRequest, Row, RowSink};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

#[derive(Default)]
struct Seen {
    def: Option<TableDef>,
    chunks: Vec<usize>,
    rows: Vec<Row>,
}

impl RowSink for Seen {
    fn table(&mut self, t: &TableDef) -> Result<()> {
        assert!(self.def.is_none(), "the table is described once");
        self.def = Some(t.clone());
        Ok(())
    }
    fn rows(&mut self, rows: Vec<Row>) -> Result<()> {
        assert!(self.def.is_some(), "rows came before the table");
        self.chunks.push(rows.len());
        self.rows.extend(rows);
        Ok(())
    }
}

/// The source's configuration, its schema's name, and whether its names are upper case.
fn source(db: &str) -> (Config, &'static str, bool) {
    let (class, port, dbname, schema, upper) = match db {
        "postgres" => (
            "postgresql.PostgresConnector",
            "55450",
            "conf",
            "app",
            false,
        ),
        "mysql" => ("mysql.MySqlConnector", "53316", "conf", "conf", false),
        "mariadb" => ("mariadb.MariaDbConnector", "53317", "conf", "conf", false),
        "sqlserver" => (
            "sqlserver.SqlServerConnector",
            "51433",
            "conf",
            "APP",
            false,
        ),
        "oracle" => ("oracle.OracleConnector", "51524", "FREE", "APP", true),
        o => panic!("unknown database {o}"),
    };
    let (user, password) = if upper {
        ("c##ekoscdc", "ekoscdc")
    } else {
        ("ekoscdc", "Ekoscdc-local-only1")
    };
    let mut m: BTreeMap<String, String> = [
        (
            "connector.class",
            format!("io.debezium.connector.{class}").as_str(),
        ),
        ("database.hostname", "127.0.0.1"),
        ("database.port", port),
        ("database.dbname", dbname),
        ("database.user", user),
        ("database.password", password),
        ("database.encrypt", "false"),
        ("database.trustServerCertificate", "true"),
        ("decimal.handling.mode", "string"),
    ]
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .into();
    if upper {
        m.insert("database.pdb.name".into(), "FREEPDB1".into());
    }
    if db == "sqlserver" {
        m.insert("database.names".into(), dbname.into());
    }
    (Config::from_map(m), schema, upper)
}

fn check(db: &str) {
    let (cfg, schema, upper) = source(db);
    let name = |s: &str| if upper { s.to_uppercase() } else { s.into() };
    let mut req = ReadRequest::whole(schema, &name("read_live"));
    req.chunk = 4;

    let mut all = Seen::default();
    assert_eq!(cdc_read::read(&cfg, &req, &mut all).unwrap(), 10, "{db}");
    assert_eq!(all.chunks, [4, 4, 2], "{db}");
    let def = all.def.as_ref().unwrap();
    let names: Vec<String> = def.columns.iter().map(|c| c.name.to_lowercase()).collect();
    assert_eq!(names, ["id", "amount", "note", "at"], "{db}");
    assert_eq!(def.key, [name("id")], "{db}");
    all.rows.sort_by_key(|r| r[0].as_i64());
    let third = &all.rows[2];
    assert_eq!(third[..3], [json!(3), json!("-3.75"), Json::Null], "{db}");
    let fourth = &all.rows[3];
    assert_eq!(fourth[2], json!("żółć 4"), "{db}");
    // 2024-01-31 10:00:00.123456, microseconds.
    assert_eq!(fourth[3], json!(1_706_695_200_123_456_i64), "{db}");

    // Columns in the order asked for, in any case, and only the rows that match.
    req.columns = vec!["NOTE".into(), "Id".into()];
    req.predicate = Some("id = 1 OR id > 8".into());
    let mut some = Seen::default();
    assert_eq!(cdc_read::read(&cfg, &req, &mut some).unwrap(), 3, "{db}");
    some.rows.sort_by_key(|r| r[1].as_i64());
    let want = [
        vec![json!("żółć 1"), json!(1)],
        vec![Json::Null, json!(9)],
        vec![json!("żółć 10"), json!(10)],
    ];
    assert_eq!(some.rows, want, "{db}");

    // No rows: the table is still described.
    req.predicate = Some("id < 0".into());
    let mut none = Seen::default();
    assert_eq!(cdc_read::read(&cfg, &req, &mut none).unwrap(), 0, "{db}");
    assert!(none.def.is_some() && none.chunks.is_empty(), "{db}");

    let e = |r: &ReadRequest| {
        let mut s = Seen::default();
        format!("{:#}", cdc_read::read(&cfg, r, &mut s).unwrap_err())
    };
    req.columns = vec!["nothing".into()];
    assert!(e(&req).contains("no readable column"), "{db}: {}", e(&req));
    let missing = ReadRequest::whole(schema, "no_such_table");
    assert!(e(&missing).contains("is not a table"), "{db}");

    if db == "mysql" || db == "mariadb" {
        spatial(&cfg, db);
    }

    if db == "postgres" {
        // A function that writes, where a predicate allows one.
        let mut w = ReadRequest::whole(schema, "read_live");
        w.predicate = Some("nextval('app.read_live_seq') > 0".into());
        assert!(e(&w).contains("read-only transaction"), "{}", e(&w));
    }
}

/// The spatial types as their bytes in MySQL's own form (SRID, then WKB), as Trino's connector lands them.
fn spatial(cfg: &Config, db: &str) {
    let mut s = Seen::default();
    let req = ReadRequest::whole("conf", "read_spatial");
    assert_eq!(cdc_read::read(cfg, &req, &mut s).unwrap(), 2, "{db}");
    s.rows.sort_by_key(|r| r[0].as_i64());
    let point = "4326 then POINT(48.85 2.35)";
    let srid = 4326u32.to_le_bytes();
    let wkb = |r: &Row, i: usize| -> Vec<u8> {
        use base64::Engine;
        let text = r[i].as_str().unwrap_or_else(|| panic!("{db}: {:?}", r[i]));
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .unwrap()
    };
    let got = wkb(&s.rows[0], 1);
    assert_eq!(got.len(), 25, "{db}: {point}");
    assert_eq!(got[..4], srid, "{db}: {point}");
    // Little-endian, type 1 (a point).
    assert_eq!(got[4..9], [1, 1, 0, 0, 0], "{db}: {point}");
    assert_eq!(s.rows[0][2], Json::Null, "{db}");
    assert_eq!(s.rows[1][1], Json::Null, "{db}");
    assert_eq!(wkb(&s.rows[1], 2)[4..9], [1, 3, 0, 0, 0], "{db}: a polygon");
}

#[test]
fn a_table_is_read_from_each_source() {
    let Ok(list) = std::env::var("EKOS_CDC_READ_LIVE") else {
        eprintln!("skipped: conformance/scripts/read-live.sh runs this");
        return;
    };
    for db in list.split(',').filter(|d| !d.is_empty()) {
        check(db);
        println!("{db}: ok");
    }
}

#[test]
fn a_connector_class_is_named_when_it_is_unknown() {
    let c = Config::from_map([("connector.class".to_string(), "x.Y".to_string())].into());
    let mut s = Seen::default();
    let e = cdc_read::read(&c, &ReadRequest::whole("s", "t"), &mut s).unwrap_err();
    assert!(e.to_string().contains("`x.Y`"));
}
