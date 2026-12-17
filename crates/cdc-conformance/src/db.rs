//! The database seam of the harness (EKOS RFC 0305 §11, finding 4): what a run does to the database
//! under test — create the scenario's tables, run statements in named sessions and as an admin, write
//! sentinel rows — and how each tool connects to it.

use crate::scenario::Scenario;
use anyhow::{Context, Result};
use std::collections::{BTreeMap, HashMap};

pub const SENTINEL: &str = "CONF_SENTINEL";

/// Whether `topic` is a sentinel table's: `….CONF_SENTINEL`, or `….conf_sentinel` where unquoted
/// names fold to lower case (PostgreSQL).
pub fn is_sentinel_topic(topic: &str) -> bool {
    topic
        .rsplit('.')
        .next()
        .is_some_and(|t| t.eq_ignore_ascii_case(SENTINEL))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Oracle,
    SqlServer,
    Postgres,
    MySql,
    MariaDb,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Oracle => "oracle",
            Kind::SqlServer => "sqlserver",
            Kind::Postgres => "postgres",
            Kind::MySql => "mysql",
            Kind::MariaDb => "mariadb",
        }
    }
}

/// Where things are. Defaults match `conformance/compose/<database>.yaml`.
#[derive(Debug, Clone)]
pub struct Endpoints {
    pub connect_url: String,
    pub kafka_external: String,
    pub kafka_internal: String,
    pub db_host_internal: String,
    pub db_host_external: String,
    pub db_port_external: u16,
    pub admin_password: String,
}

impl Endpoints {
    pub fn for_kind(k: Kind) -> Endpoints {
        match k {
            Kind::Oracle => Endpoints {
                connect_url: "http://127.0.0.1:58083".into(),
                kafka_external: "127.0.0.1:59092".into(),
                kafka_internal: "kafka:29092".into(),
                db_host_internal: "oracle".into(),
                db_host_external: "127.0.0.1".into(),
                db_port_external: 51524,
                admin_password: "ekos-local-only".into(),
            },
            Kind::SqlServer => Endpoints {
                connect_url: "http://127.0.0.1:58183".into(),
                kafka_external: "127.0.0.1:59192".into(),
                kafka_internal: "kafka:29092".into(),
                db_host_internal: "sqlserver".into(),
                db_host_external: "127.0.0.1".into(),
                db_port_external: 51433,
                admin_password: "Ekos-local-only1".into(),
            },
            Kind::Postgres => Endpoints {
                connect_url: "http://127.0.0.1:58283".into(),
                kafka_external: "127.0.0.1:59292".into(),
                kafka_internal: "kafka:29092".into(),
                db_host_internal: "postgres".into(),
                db_host_external: "127.0.0.1".into(),
                db_port_external: 55450,
                admin_password: "Ekos-local-only1".into(),
            },
            Kind::MySql => Endpoints {
                connect_url: "http://127.0.0.1:58383".into(),
                kafka_external: "127.0.0.1:59392".into(),
                kafka_internal: "kafka:29092".into(),
                db_host_internal: "mysql".into(),
                db_host_external: "127.0.0.1".into(),
                db_port_external: 53316,
                admin_password: "Ekos-local-only1".into(),
            },
            Kind::MariaDb => Endpoints {
                connect_url: "http://127.0.0.1:58483".into(),
                kafka_external: "127.0.0.1:59492".into(),
                kafka_internal: "kafka:29092".into(),
                db_host_internal: "mariadb".into(),
                db_host_external: "127.0.0.1".into(),
                db_port_external: 53317,
                admin_password: "Ekos-local-only1".into(),
            },
        }
    }
}

pub trait Db {
    fn kind(&self) -> Kind;
    /// Drop and create the scenario's tables and the sentinel table, ready for capture.
    fn setup(&mut self, s: &Scenario) -> Result<()>;
    /// One statement in a named application session (`COMMIT`/`ROLLBACK` included).
    fn session(&mut self, name: &str, sql: &str) -> Result<()>;
    /// Roll back whatever the sessions left open, and close them.
    fn end_sessions(&mut self);
    fn admin(&mut self, sql: &str) -> Result<()>;
    /// Insert and commit a sentinel row.
    fn marker(&mut self, id: i64, label: &str) -> Result<()>;
    /// Connector properties both tools share.
    fn common_config(&self, s: &Scenario) -> BTreeMap<String, String>;
    /// How Debezium (inside Docker) and ekos-cdc (on the host) reach the database.
    fn ref_connection(&self) -> BTreeMap<String, String>;
    fn sut_connection(&self) -> BTreeMap<String, String>;
    /// The sentinel table's topic for a prefix.
    fn sentinel_topic(&self, prefix: &str) -> String;
}

pub fn open(kind: Kind, e: &Endpoints) -> Result<Box<dyn Db>> {
    Ok(match kind {
        Kind::Oracle => Box::new(OracleDb::new(e.clone())),
        Kind::SqlServer => Box::new(SqlServerDb::new(e.clone())?),
        Kind::Postgres => Box::new(PostgresDb::new(e.clone())),
        Kind::MySql => Box::new(MySqlDb::new(e.clone(), false)),
        Kind::MariaDb => Box::new(MySqlDb::new(e.clone(), true)),
    })
}

// ------------------------------------------------------------------------------------------- Oracle

pub struct OracleDb {
    e: Endpoints,
    sessions: HashMap<String, oracle::Connection>,
    admin: Option<oracle::Connection>,
    marker: Option<oracle::Connection>,
}

impl OracleDb {
    fn new(e: Endpoints) -> Self {
        OracleDb {
            e,
            sessions: HashMap::new(),
            admin: None,
            marker: None,
        }
    }
    fn pdb(&self) -> String {
        format!(
            "//{}:{}/FREEPDB1",
            self.e.db_host_external, self.e.db_port_external
        )
    }
    fn root(&self) -> String {
        format!(
            "//{}:{}/FREE",
            self.e.db_host_external, self.e.db_port_external
        )
    }
    fn app(&self) -> Result<oracle::Connection> {
        oracle::Connection::connect("app", "app", self.pdb()).context("connect app@FREEPDB1")
    }
}

pub fn oracle_exec(c: &oracle::Connection, sql: &str) -> Result<()> {
    let t = sql.trim();
    let upper = t.to_ascii_uppercase();
    // A PL/SQL block needs its final `;`; a plain statement must not have one.
    let s = if upper.starts_with("BEGIN") || upper.starts_with("DECLARE") {
        t
    } else {
        t.trim_end_matches(';')
    };
    match s.to_ascii_uppercase().as_str() {
        "COMMIT" => c.commit()?,
        "ROLLBACK" => c.rollback()?,
        _ => {
            c.execute(s, &[])
                .with_context(|| format!("SQL failed: {s}"))?;
        }
    }
    Ok(())
}

fn table_list(s: &Scenario, schema: &str, db: Option<&str>) -> String {
    let q = |t: &str| match db {
        Some(_) => format!("{schema}.{t}"),
        None => format!("{schema}.{t}"),
    };
    s.tables
        .iter()
        .map(|t| q(&t.to_uppercase()))
        .chain([q(SENTINEL)])
        .collect::<Vec<_>>()
        .join(",")
}

impl Db for OracleDb {
    fn kind(&self) -> Kind {
        Kind::Oracle
    }

    fn setup(&mut self, s: &Scenario) -> Result<()> {
        let c = self.app()?;
        for t in s.tables.iter().map(String::as_str).chain([SENTINEL]) {
            let _ = c.execute(&format!("DROP TABLE {t} PURGE"), &[]);
        }
        oracle_exec(
            &c,
            &format!("CREATE TABLE {SENTINEL} (id NUMBER(10) PRIMARY KEY, label VARCHAR2(20))"),
        )?;
        for st in s.setup_for("oracle") {
            oracle_exec(&c, &st)?;
        }
        for t in s.tables.iter().map(String::as_str).chain([SENTINEL]) {
            oracle_exec(
                &c,
                &format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
            )?;
        }
        c.commit()?;
        Ok(())
    }

    fn session(&mut self, name: &str, sql: &str) -> Result<()> {
        if !self.sessions.contains_key(name) {
            let c = self.app()?;
            self.sessions.insert(name.to_string(), c);
        }
        oracle_exec(&self.sessions[name], sql)
    }

    fn end_sessions(&mut self) {
        for (_, c) in self.sessions.drain() {
            let _ = c.rollback();
        }
    }

    fn admin(&mut self, sql: &str) -> Result<()> {
        if self.admin.is_none() {
            self.admin = Some(oracle::Connection::connect(
                "system",
                &self.e.admin_password,
                self.root(),
            )?);
        }
        oracle_exec(self.admin.as_ref().expect("set"), sql)
    }

    fn marker(&mut self, id: i64, label: &str) -> Result<()> {
        if self.marker.is_none() {
            self.marker = Some(self.app()?);
        }
        let c = self.marker.as_ref().expect("set");
        oracle_exec(
            c,
            &format!("INSERT INTO {SENTINEL} VALUES ({id}, '{label}')"),
        )?;
        c.commit()?;
        Ok(())
    }

    fn common_config(&self, s: &Scenario) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert(
            "connector.class".into(),
            "io.debezium.connector.oracle.OracleConnector".into(),
        );
        m.insert("database.dbname".into(), "FREE".into());
        m.insert("database.pdb.name".into(), "FREEPDB1".into());
        m.insert("table.include.list".into(), table_list(s, "APP", None));
        m
    }

    fn ref_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_internal.clone()),
            ("database.port".into(), "1521".into()),
            ("database.user".into(), "c##dbzuser".into()),
            ("database.password".into(), "dbz".into()),
        ])
    }

    fn sut_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_external.clone()),
            ("database.port".into(), self.e.db_port_external.to_string()),
            ("database.user".into(), "c##ekoscdc".into()),
            ("database.password".into(), "ekoscdc".into()),
        ])
    }

    fn sentinel_topic(&self, prefix: &str) -> String {
        format!("{prefix}.APP.{SENTINEL}")
    }
}

// --------------------------------------------------------------------------------------- SQL Server

pub const SQLSERVER_DB: &str = "conf";

type Tds = tiberius::Client<tokio_util::compat::Compat<tokio::net::TcpStream>>;

/// SQL Server through `tiberius` on a private current-thread runtime (the harness is synchronous).
/// Sessions run with `IMPLICIT_TRANSACTIONS ON`, so a scenario's statements open a transaction that
/// lasts until its `COMMIT` / `ROLLBACK`, as Oracle's do.
pub struct SqlServerDb {
    e: Endpoints,
    rt: tokio::runtime::Runtime,
    sessions: HashMap<String, Tds>,
    admin: Option<Tds>,
    marker: Option<Tds>,
}

impl SqlServerDb {
    fn new(e: Endpoints) -> Result<Self> {
        Ok(SqlServerDb {
            e,
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?,
            sessions: HashMap::new(),
            admin: None,
            marker: None,
        })
    }

    fn connect(&self, user: &str, password: &str, implicit: bool) -> Result<Tds> {
        use tokio_util::compat::TokioAsyncWriteCompatExt;
        let mut cfg = tiberius::Config::new();
        cfg.host(&self.e.db_host_external);
        cfg.port(self.e.db_port_external);
        cfg.database(SQLSERVER_DB);
        cfg.authentication(tiberius::AuthMethod::sql_server(user, password));
        cfg.encryption(tiberius::EncryptionLevel::Off);
        cfg.trust_cert();
        self.rt.block_on(async {
            let tcp = tokio::net::TcpStream::connect(cfg.get_addr()).await?;
            tcp.set_nodelay(true)?;
            let mut c = tiberius::Client::connect(cfg, tcp.compat_write()).await?;
            if implicit {
                c.simple_query("SET IMPLICIT_TRANSACTIONS ON")
                    .await?
                    .into_results()
                    .await?;
            }
            Ok::<_, anyhow::Error>(c)
        })
    }

    fn run(rt: &tokio::runtime::Runtime, c: &mut Tds, sql: &str) -> Result<()> {
        // T-SQL keeps a statement's `;` (MERGE requires it).
        let t = sql.trim();
        let s = match t.trim_end_matches(';').to_ascii_uppercase().as_str() {
            "COMMIT" => "IF @@TRANCOUNT > 0 COMMIT".to_string(),
            "ROLLBACK" => "IF @@TRANCOUNT > 0 ROLLBACK".to_string(),
            _ => t.to_string(),
        };
        rt.block_on(async {
            c.simple_query(s.as_str()).await?.into_results().await?;
            Ok::<_, anyhow::Error>(())
        })
        .with_context(|| format!("SQL failed: {s}"))
    }

    fn sa(&mut self) -> Result<&mut Tds> {
        if self.admin.is_none() {
            let pw = self.e.admin_password.clone();
            self.admin = Some(self.connect("sa", &pw, false)?);
        }
        Ok(self.admin.as_mut().expect("set"))
    }

    fn sa_exec(&mut self, sql: &str) -> Result<()> {
        self.sa()?;
        let c = self.admin.as_mut().expect("set");
        Self::run(&self.rt, c, sql)
    }
}

impl Db for SqlServerDb {
    fn kind(&self) -> Kind {
        Kind::SqlServer
    }

    fn setup(&mut self, s: &Scenario) -> Result<()> {
        let tables: Vec<String> = s
            .tables
            .iter()
            .map(|t| t.to_uppercase())
            .chain([SENTINEL.to_string()])
            .collect();
        // Every table of schema APP goes, not only this scenario's: the snapshot describes all of a
        // database's tables, so an earlier scenario's leftovers would be part of the comparison.
        self.sa_exec(
            "DECLARE @t sysname, @s nvarchar(400); \
             DECLARE c CURSOR LOCAL FOR SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('APP'); \
             OPEN c; FETCH NEXT FROM c INTO @t; \
             WHILE @@FETCH_STATUS = 0 BEGIN \
               IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('APP.' + QUOTENAME(@t))) \
                 EXEC sys.sp_cdc_disable_table @source_schema = N'APP', @source_name = @t, @capture_instance = N'all'; \
               SET @s = N'DROP TABLE APP.' + QUOTENAME(@t); EXEC(@s); \
               FETCH NEXT FROM c INTO @t; END; \
             CLOSE c; DEALLOCATE c",
        )?;
        self.sa_exec(&format!(
            "CREATE TABLE APP.{SENTINEL} (ID int PRIMARY KEY, LABEL varchar(20))"
        ))?;
        for st in s.setup_for("sqlserver") {
            self.sa_exec(&st)?;
        }
        for t in &tables {
            if s.capture_later.iter().any(|x| x.eq_ignore_ascii_case(t)) {
                continue;
            }
            // A setup that enabled the table itself (a captured column list) keeps its instance.
            self.sa_exec(&format!(
                "IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('APP.{t}')) \
                 EXEC sys.sp_cdc_enable_table @source_schema = N'APP', @source_name = N'{t}', @role_name = NULL, @supports_net_changes = 0"
            ))?;
        }
        Ok(())
    }

    fn session(&mut self, name: &str, sql: &str) -> Result<()> {
        if !self.sessions.contains_key(name) {
            let c = self.connect("app", "App-local-only1", true)?;
            self.sessions.insert(name.to_string(), c);
        }
        let c = self.sessions.get_mut(name).expect("inserted");
        Self::run(&self.rt, c, sql)
    }

    fn end_sessions(&mut self) {
        let names: Vec<String> = self.sessions.keys().cloned().collect();
        for n in names {
            if let Some(mut c) = self.sessions.remove(&n) {
                let _ = Self::run(&self.rt, &mut c, "ROLLBACK");
            }
        }
    }

    fn admin(&mut self, sql: &str) -> Result<()> {
        self.sa_exec(sql)
    }

    fn marker(&mut self, id: i64, label: &str) -> Result<()> {
        if self.marker.is_none() {
            self.marker = Some(self.connect("app", "App-local-only1", false)?);
        }
        let c = self.marker.as_mut().expect("set");
        Self::run(
            &self.rt,
            c,
            &format!("INSERT INTO APP.{SENTINEL} VALUES ({id}, '{label}')"),
        )
    }

    fn common_config(&self, s: &Scenario) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert(
            "connector.class".into(),
            "io.debezium.connector.sqlserver.SqlServerConnector".into(),
        );
        m.insert("database.names".into(), SQLSERVER_DB.into());
        m.insert("database.encrypt".into(), "false".into());
        m.insert(
            "table.include.list".into(),
            table_list(s, "APP", Some(SQLSERVER_DB)),
        );
        m
    }

    fn ref_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_internal.clone()),
            ("database.port".into(), "1433".into()),
            ("database.user".into(), "dbzuser".into()),
            ("database.password".into(), "Dbz-local-only1".into()),
        ])
    }

    fn sut_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_external.clone()),
            ("database.port".into(), self.e.db_port_external.to_string()),
            ("database.user".into(), "ekoscdc".into()),
            ("database.password".into(), "Ekoscdc-local-only1".into()),
        ])
    }

    fn sentinel_topic(&self, prefix: &str) -> String {
        format!("{prefix}.{SQLSERVER_DB}.APP.{SENTINEL}")
    }
}

// ----------------------------------------------------------------------------------------- PostgreSQL

const POSTGRES_DB: &str = "conf";

/// PostgreSQL (EKOS RFC 0307): tables in schema `app`, owned by `app`; each tool has its own slot and
/// publication (`dbz_slot` / `dbz_pub`, `ekos_slot` / `ekos_pub`), dropped with the tables at setup so
/// every run starts from a fresh snapshot.
pub struct PostgresDb {
    e: Endpoints,
    /// Each session's client and whether it holds an open transaction.
    sessions: HashMap<String, (postgres::Client, bool)>,
    admin: Option<postgres::Client>,
    marker: Option<postgres::Client>,
}

impl PostgresDb {
    fn new(e: Endpoints) -> Self {
        PostgresDb {
            e,
            sessions: HashMap::new(),
            admin: None,
            marker: None,
        }
    }

    fn connect(&self, user: &str, password: &str) -> Result<postgres::Client> {
        let url = format!(
            "host={} port={} dbname={POSTGRES_DB} user={user} password={password}",
            self.e.db_host_external, self.e.db_port_external
        );
        let mut c = postgres::Client::connect(&url, postgres::NoTls)
            .with_context(|| format!("connect {user}@{POSTGRES_DB}"))?;
        c.batch_execute("SET search_path = app")?;
        Ok(c)
    }

    /// Statements run in an explicit transaction until `COMMIT` / `ROLLBACK`, as a session in the
    /// other databases does (`SET IMPLICIT_TRANSACTIONS ON`, Oracle's default).
    fn run_session(c: &mut postgres::Client, open: &mut bool, sql: &str) -> Result<()> {
        let t = sql.trim().trim_end_matches(';');
        match t.to_ascii_uppercase().as_str() {
            "COMMIT" | "ROLLBACK" => {
                if *open {
                    c.batch_execute(t)?;
                }
                *open = false;
            }
            _ => {
                if !*open {
                    c.batch_execute("BEGIN")?;
                    *open = true;
                }
                c.batch_execute(t)
                    .with_context(|| format!("SQL failed: {t}"))?;
            }
        }
        Ok(())
    }

    fn admin_client(&mut self) -> Result<&mut postgres::Client> {
        if self.admin.is_none() {
            let pw = self.e.admin_password.clone();
            self.admin = Some(self.connect("postgres", &pw)?);
        }
        Ok(self.admin.as_mut().expect("set"))
    }
}

impl Db for PostgresDb {
    fn kind(&self) -> Kind {
        Kind::Postgres
    }

    fn setup(&mut self, s: &Scenario) -> Result<()> {
        let c = self.admin_client()?;
        // Slots first: a slot left by the previous run would be reused by name and decoded from a
        // position before this run's publication existed ("publication does not exist"). A tool still
        // shutting down holds its slot active: end its walsender, then drop every slot.
        c.batch_execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
             WHERE database = 'conf' AND active",
        )?;
        for _ in 0..50 {
            let active: i64 = c
                .query_one(
                    "SELECT count(*) FROM pg_replication_slots WHERE database = 'conf' AND active",
                    &[],
                )?
                .get(0);
            if active == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        c.batch_execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
             WHERE database = 'conf'",
        )?;
        for row in c.query("SELECT pubname FROM pg_publication", &[])? {
            let name: String = row.get(0);
            c.batch_execute(&format!("DROP PUBLICATION \"{name}\""))?;
        }
        // Every table of schema `app`, not only this scenario's: the snapshot reads all of them.
        for row in c.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'app'",
            &[],
        )? {
            let name: String = row.get(0);
            c.batch_execute(&format!("DROP TABLE app.\"{name}\" CASCADE"))?;
        }
        c.batch_execute("SET ROLE app")?;
        c.batch_execute(&format!(
            "CREATE TABLE app.{} (id int PRIMARY KEY, label varchar(20))",
            SENTINEL.to_lowercase()
        ))?;
        for st in s.setup_for("postgres") {
            c.batch_execute(&st)
                .with_context(|| format!("setup failed: {st}"))?;
        }
        c.batch_execute("RESET ROLE")?;
        Ok(())
    }

    fn session(&mut self, name: &str, sql: &str) -> Result<()> {
        if !self.sessions.contains_key(name) {
            let c = self.connect("app", "App-local-only1")?;
            self.sessions.insert(name.to_string(), (c, false));
        }
        let (c, open) = self.sessions.get_mut(name).expect("inserted");
        Self::run_session(c, open, sql)
    }

    fn end_sessions(&mut self) {
        for (_, (mut c, _)) in self.sessions.drain() {
            let _ = c.batch_execute("ROLLBACK");
        }
    }

    fn admin(&mut self, sql: &str) -> Result<()> {
        let c = self.admin_client()?;
        c.batch_execute(sql)
            .with_context(|| format!("SQL failed: {sql}"))
    }

    fn marker(&mut self, id: i64, label: &str) -> Result<()> {
        if self.marker.is_none() {
            self.marker = Some(self.connect("app", "App-local-only1")?);
        }
        let c = self.marker.as_mut().expect("set");
        c.batch_execute(&format!(
            "INSERT INTO app.{} VALUES ({id}, '{label}')",
            SENTINEL.to_lowercase()
        ))?;
        Ok(())
    }

    fn common_config(&self, s: &Scenario) -> BTreeMap<String, String> {
        let tables = s
            .tables
            .iter()
            .map(|t| format!("app.{}", t.to_lowercase()))
            .chain([format!("app.{}", SENTINEL.to_lowercase())])
            .collect::<Vec<_>>()
            .join(",");
        BTreeMap::from([
            (
                "connector.class".into(),
                "io.debezium.connector.postgresql.PostgresConnector".into(),
            ),
            ("database.dbname".into(), POSTGRES_DB.into()),
            ("plugin.name".into(), "pgoutput".into()),
            ("publication.autocreate.mode".into(), "filtered".into()),
            ("table.include.list".into(), tables),
        ])
    }

    fn ref_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_internal.clone()),
            ("database.port".into(), "5432".into()),
            ("database.user".into(), "dbzuser".into()),
            ("database.password".into(), "Dbz-local-only1".into()),
            ("slot.name".into(), "dbz_slot".into()),
            ("publication.name".into(), "dbz_pub".into()),
        ])
    }

    fn sut_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_external.clone()),
            ("database.port".into(), self.e.db_port_external.to_string()),
            ("database.user".into(), "ekoscdc".into()),
            ("database.password".into(), "Ekoscdc-local-only1".into()),
            ("slot.name".into(), "ekos_slot".into()),
            ("publication.name".into(), "ekos_pub".into()),
        ])
    }

    fn sentinel_topic(&self, prefix: &str) -> String {
        format!("{prefix}.app.{}", SENTINEL.to_lowercase())
    }
}

// ---------------------------------------------------------------------------------------------- MySQL

const MYSQL_DB: &str = "conf";

/// MySQL (EKOS RFC 0306): tables in database `conf`; each tool registers as a replica with its own
/// `database.server.id`.
pub struct MySqlDb {
    e: Endpoints,
    mariadb: bool,
    sessions: HashMap<String, mysql::Conn>,
    admin: Option<mysql::Conn>,
    marker: Option<mysql::Conn>,
}

impl MySqlDb {
    fn new(e: Endpoints, mariadb: bool) -> Self {
        MySqlDb {
            e,
            mariadb,
            sessions: HashMap::new(),
            admin: None,
            marker: None,
        }
    }

    fn connect(&self, user: &str, password: &str, autocommit: bool) -> Result<mysql::Conn> {
        use mysql::prelude::Queryable;
        let opts = mysql::OptsBuilder::new()
            .ip_or_hostname(Some(self.e.db_host_external.clone()))
            .tcp_port(self.e.db_port_external)
            .user(Some(user))
            .pass(Some(password))
            .db_name(Some(MYSQL_DB));
        let mut c = mysql::Conn::new(opts).with_context(|| format!("connect {user}@{MYSQL_DB}"))?;
        c.query_drop("SET time_zone = '+00:00'")?;
        if !autocommit {
            c.query_drop("SET autocommit = 0")?;
        }
        Ok(c)
    }

    fn exec(c: &mut mysql::Conn, sql: &str) -> Result<()> {
        use mysql::prelude::Queryable;
        let t = sql.trim().trim_end_matches(';');
        c.query_drop(t).with_context(|| format!("SQL failed: {t}"))
    }

    fn admin_conn(&mut self) -> Result<&mut mysql::Conn> {
        if self.admin.is_none() {
            let pw = self.e.admin_password.clone();
            self.admin = Some(self.connect("root", &pw, true)?);
        }
        Ok(self.admin.as_mut().expect("set"))
    }
}

impl Db for MySqlDb {
    fn kind(&self) -> Kind {
        if self.mariadb {
            Kind::MariaDb
        } else {
            Kind::MySql
        }
    }

    fn setup(&mut self, s: &Scenario) -> Result<()> {
        use mysql::prelude::Queryable;
        let setup = s.setup_for(self.kind().name());
        let c = self.admin_conn()?;
        // Every table of `conf`, not only this scenario's: the snapshot reads all captured tables.
        let tables: Vec<String> = c.query(format!(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = '{MYSQL_DB}'"
        ))?;
        Self::exec(c, "SET FOREIGN_KEY_CHECKS = 0")?;
        for t in tables {
            Self::exec(c, &format!("DROP TABLE `{MYSQL_DB}`.`{t}`"))?;
        }
        Self::exec(c, "SET FOREIGN_KEY_CHECKS = 1")?;
        Self::exec(
            c,
            &format!(
                "CREATE TABLE `{MYSQL_DB}`.{} (id int PRIMARY KEY, label varchar(20))",
                SENTINEL.to_lowercase()
            ),
        )?;
        for st in setup {
            Self::exec(c, &st).with_context(|| format!("setup failed: {st}"))?;
        }
        Ok(())
    }

    fn session(&mut self, name: &str, sql: &str) -> Result<()> {
        if !self.sessions.contains_key(name) {
            let c = self.connect("app", "App-local-only1", false)?;
            self.sessions.insert(name.to_string(), c);
        }
        let c = self.sessions.get_mut(name).expect("inserted");
        Self::exec(c, sql)
    }

    fn end_sessions(&mut self) {
        for (_, mut c) in self.sessions.drain() {
            let _ = Self::exec(&mut c, "ROLLBACK");
        }
    }

    fn admin(&mut self, sql: &str) -> Result<()> {
        let c = self.admin_conn()?;
        Self::exec(c, sql)
    }

    fn marker(&mut self, id: i64, label: &str) -> Result<()> {
        if self.marker.is_none() {
            self.marker = Some(self.connect("app", "App-local-only1", true)?);
        }
        let c = self.marker.as_mut().expect("set");
        Self::exec(
            c,
            &format!(
                "INSERT INTO {} VALUES ({id}, '{label}')",
                SENTINEL.to_lowercase()
            ),
        )
    }

    fn common_config(&self, s: &Scenario) -> BTreeMap<String, String> {
        let tables = s
            .tables
            .iter()
            .map(|t| format!("{MYSQL_DB}.{}", t.to_lowercase()))
            .chain([format!("{MYSQL_DB}.{}", SENTINEL.to_lowercase())])
            .collect::<Vec<_>>()
            .join(",");
        BTreeMap::from([
            (
                "connector.class".into(),
                if self.mariadb {
                    "io.debezium.connector.mariadb.MariaDbConnector"
                } else {
                    "io.debezium.connector.mysql.MySqlConnector"
                }
                .into(),
            ),
            ("database.include.list".into(), MYSQL_DB.into()),
            ("table.include.list".into(), tables),
        ])
    }

    fn ref_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_internal.clone()),
            ("database.port".into(), "3306".into()),
            ("database.user".into(), "dbzuser".into()),
            ("database.password".into(), "Dbz-local-only1".into()),
            ("database.server.id".into(), "5401".into()),
        ])
    }

    fn sut_connection(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("database.hostname".into(), self.e.db_host_external.clone()),
            ("database.port".into(), self.e.db_port_external.to_string()),
            ("database.user".into(), "ekoscdc".into()),
            ("database.password".into(), "Ekoscdc-local-only1".into()),
            ("database.server.id".into(), "5402".into()),
        ])
    }

    fn sentinel_topic(&self, prefix: &str) -> String {
        format!("{prefix}.{MYSQL_DB}.{}", SENTINEL.to_lowercase())
    }
}
