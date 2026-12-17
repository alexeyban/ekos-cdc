//! Performance runs (RFC 0301 §Performance): one tool at a time on the same host, the same generated
//! load, the same Kafka. Numbers are published only from recorded runs.

use crate::db::{self, Kind};
use crate::record;
use crate::run::Env;
use crate::scenario::Scenario;
use anyhow::{Context, Result, bail};
use rdkafka::consumer::Consumer;
use serde_json::{Value as Json, json};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct PerfSpec {
    pub transactions: u64,
    pub rows_per_tx: u64,
}

fn high_watermark(c: &rdkafka::consumer::BaseConsumer, topic: &str) -> i64 {
    c.fetch_watermarks(topic, 0, Duration::from_secs(5))
        .map(|(_, h)| h)
        .unwrap_or(0)
}

/// Resident memory of the measured tool, in bytes.
enum Mem {
    Pid(u32),
    Container(String),
}

impl Mem {
    fn sample(&self) -> Option<u64> {
        match self {
            Mem::Pid(p) => {
                let s = std::fs::read_to_string(format!("/proc/{p}/status")).ok()?;
                let kb: u64 = s
                    .lines()
                    .find(|l| l.starts_with("VmRSS:"))?
                    .split_whitespace()
                    .nth(1)?
                    .parse()
                    .ok()?;
                Some(kb * 1024)
            }
            Mem::Container(name) => {
                let out = Command::new("docker")
                    .args(["exec", name, "cat", "/sys/fs/cgroup/memory.current"])
                    .output()
                    .ok()?;
                String::from_utf8_lossy(&out.stdout).trim().parse().ok()
            }
        }
    }
}

/// The perf table as a scenario, so each database's own setup creates it (`db.rs`).
fn perf_scenario() -> Scenario {
    let yaml = r#"
name: perf
databases: [oracle, sqlserver, postgres, mysql]
config: { snapshot.mode: no_data }
tables: [PERF]
setup:
  oracle:
    - CREATE TABLE perf (id NUMBER(10) PRIMARY KEY, v VARCHAR2(50), n NUMBER(12,2), d DATE, ts TIMESTAMP(6))
  sqlserver:
    - CREATE TABLE APP.PERF (ID int PRIMARY KEY, V varchar(50), N numeric(12,2), D date, TS datetime2(6))
  postgres:
    - CREATE TABLE app.perf (id int PRIMARY KEY, v varchar(50), n numeric(12,2), d date, ts timestamp(6))
  mysql:
    - CREATE TABLE conf.perf (id int PRIMARY KEY, v varchar(50), n decimal(12,2), d date, ts datetime(6))
"#;
    serde_yaml::from_str(yaml).expect("the perf scenario parses")
}

/// Sessions that generate the SQL Server load together.
const SQLSERVER_SESSIONS: i64 = 10;

/// One statement that inserts the load, `rows` rows per transaction, `tx` transactions from `first`.
fn load_sql(kind: Kind, first: i64, tx: i64, rows: i64) -> String {
    match kind {
        Kind::Oracle => format!(
            "BEGIN FOR i IN 0..{tx} - 1 LOOP FOR j IN 1..{rows} LOOP \
               INSERT INTO perf VALUES (i * {rows} + j, 'row ' || (i * {rows} + j), MOD(i, 1000) + 0.25, DATE '2026-12-15', SYSTIMESTAMP); \
             END LOOP; COMMIT; END LOOP; END;"
        ),
        // One session's share: SQL Server refuses delayed durability while CDC is on, and one fsync per
        // commit from a single session would measure the disk, so the load runs in `SQLSERVER_SESSIONS`
        // sessions at once, each committing its own range (`first` is its first transaction).
        Kind::SqlServer => format!(
            "SET NOCOUNT ON; DECLARE @i int = 0, @j int; WHILE @i < {tx} BEGIN BEGIN TRANSACTION; SET @j = 1; \
               WHILE @j <= {rows} BEGIN INSERT INTO APP.PERF VALUES ((@i + {first}) * {rows} + @j, CONCAT('row ', (@i + {first}) * {rows} + @j), \
               ((@i + {first}) % 1000) + 0.25, '2026-12-15', SYSDATETIME()); SET @j += 1; END; COMMIT; SET @i += 1; END"
        ),
        // A `DO` block may commit when no transaction wraps it: run as admin, one commit per
        // transaction of `rows` rows.
        Kind::Postgres => format!(
            "DO $$ BEGIN FOR i IN 0..{tx} - 1 LOOP \
               INSERT INTO app.perf SELECT (i + {first}) * {rows} + j, 'row ' || ((i + {first}) * {rows} + j), \
               mod(i + {first}, 1000) + 0.25, DATE '2026-12-15', clock_timestamp() FROM generate_series(1, {rows}) j; \
               COMMIT; END LOOP; END $$"
        ),
        // A procedure commits per transaction; the harness creates it, then calls it as admin.
        Kind::MySql | Kind::MariaDb => format!("CALL conf.ekos_perf_load({first}, {tx}, {rows})"),
    }
}

/// MySQL's load procedure (EKOS RFC 0306): `tx` transactions of `rows` rows from transaction `first`.
const MYSQL_PERF_PROC: &str = "CREATE PROCEDURE conf.ekos_perf_load(IN first INT, IN tx INT, IN rws INT) \
BEGIN DECLARE i INT DEFAULT 0; DECLARE j INT; \
WHILE i < tx DO START TRANSACTION; SET j = 1; \
WHILE j <= rws DO INSERT INTO conf.perf VALUES ((i + first) * rws + j, CONCAT('row ', (i + first) * rws + j), \
MOD(i + first, 1000) + 0.25, '2026-12-15', NOW(6)); SET j = j + 1; END WHILE; COMMIT; SET i = i + 1; END WHILE; END";

fn connect_container(kind: Kind) -> &'static str {
    match kind {
        Kind::Oracle => "ekos-cdc-conf-connect-1",
        Kind::SqlServer => "ekos-cdc-conf-mssql-connect-1",
        Kind::Postgres => "ekos-cdc-conf-pg-connect-1",
        Kind::MySql => "ekos-cdc-conf-mysql-connect-1",
        Kind::MariaDb => "ekos-cdc-conf-mariadb-connect-1",
    }
}

/// Runs one tool. Returns the measurements.
fn one(env: &Env, tool: &str, spec: &PerfSpec, dir: &std::path::Path) -> Result<Json> {
    let sc = perf_scenario();
    let mut database = db::open(env.kind, &env.endpoints)?;
    database.setup(&sc)?;
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        % 100_000_000;
    let prefix = format!("perf{tool}{id}");
    let consumer = record::consumer(&env.endpoints.kafka_external)?;
    let start = Instant::now();
    let mut child: Option<Child> = None;
    let mut cfg: serde_json::Map<String, Json> = database
        .common_config(&sc)
        .into_iter()
        .chain(sc.config_for_db(env.kind.name()))
        .map(|(k, v)| (k, json!(v)))
        .collect();
    cfg.insert("topic.prefix".into(), json!(prefix));
    let mem = if tool == "debezium" {
        cfg.insert("tasks.max".into(), json!("1"));
        for (k, v) in database.ref_connection() {
            cfg.insert(k, json!(v));
        }
        cfg.insert(
            "schema.history.internal.kafka.bootstrap.servers".into(),
            json!(env.endpoints.kafka_internal),
        );
        cfg.insert(
            "schema.history.internal.kafka.topic".into(),
            json!(format!("{prefix}.schemahistory")),
        );
        let r = reqwest::blocking::Client::new()
            .put(format!(
                "{}/connectors/{prefix}/config",
                env.endpoints.connect_url
            ))
            .json(&cfg)
            .send()?;
        if !r.status().is_success() {
            bail!("Connect refused: {}", r.text()?);
        }
        Mem::Container(connect_container(env.kind).into())
    } else {
        for (k, v) in database.sut_connection() {
            cfg.insert(k, json!(v));
        }
        cfg.insert(
            "offset.storage.file.filename".into(),
            json!(dir.join(format!("{prefix}.offsets")).display().to_string()),
        );
        cfg.insert(
            "schema.history.internal.file.filename".into(),
            json!(dir.join(format!("{prefix}.history")).display().to_string()),
        );
        cfg.insert("ekos.sink.type".into(), json!("kafka"));
        cfg.insert(
            "ekos.sink.kafka.bootstrap.servers".into(),
            json!(env.endpoints.kafka_external),
        );
        let text: String = cfg
            .iter()
            .map(|(k, v)| format!("{k}={}\n", v.as_str().unwrap_or("")))
            .collect();
        let path = dir.join(format!("{prefix}.properties"));
        std::fs::write(&path, text)?;
        let log = std::fs::File::create(dir.join(format!("{prefix}.log")))?;
        let bin = env.sut_bin.clone().context("--sut-bin")?;
        let c = Command::new(bin)
            .args(["run", "--config"])
            .arg(&path)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        let pid = c.id();
        child = Some(c);
        Mem::Pid(pid)
    };
    // Start-up: until the first sentinel row arrives.
    let sentinel = database.sentinel_topic(&prefix);
    let mut n = 0;
    let startup = loop {
        n += 1;
        database.marker(n, "start")?;
        std::thread::sleep(Duration::from_millis(250));
        if high_watermark(&consumer, &sentinel) > 0 {
            break start.elapsed();
        }
        if start.elapsed() > Duration::from_secs(300) {
            bail!("{tool} did not start streaming within 300 s");
        }
    };
    let idle_mem = mem.sample();
    // Load: PL/SQL in one round trip, sampled memory meanwhile.
    // The load table's topic beside the sentinel's, in the same case (`perf` in PostgreSQL).
    let topic = sentinel
        .replace(db::SENTINEL, "PERF")
        .replace(&db::SENTINEL.to_lowercase(), "perf");
    let total_events = (spec.transactions * spec.rows_per_tx) as i64;
    let gen_start = Instant::now();
    let (tx_n, rows) = (spec.transactions as i64, spec.rows_per_tx as i64);
    let loader = std::thread::spawn({
        let env = env.clone();
        move || -> Result<f64> {
            let t = Instant::now();
            match env.kind {
                Kind::Oracle => {
                    let mut c = db::open(env.kind, &env.endpoints)?;
                    c.session("load", &load_sql(env.kind, 0, tx_n, rows))?;
                }
                Kind::Postgres => {
                    let mut c = db::open(env.kind, &env.endpoints)?;
                    c.admin(&load_sql(env.kind, 0, tx_n, rows))?;
                }
                Kind::MySql | Kind::MariaDb => {
                    let mut c = db::open(env.kind, &env.endpoints)?;
                    c.admin("DROP PROCEDURE IF EXISTS conf.ekos_perf_load")?;
                    c.admin(MYSQL_PERF_PROC)?;
                    c.admin(&load_sql(env.kind, 0, tx_n, rows))?;
                }
                Kind::SqlServer => {
                    let share = tx_n / SQLSERVER_SESSIONS;
                    let workers: Vec<_> = (0..SQLSERVER_SESSIONS)
                        .map(|k| {
                            let env = env.clone();
                            let n = if k == SQLSERVER_SESSIONS - 1 {
                                tx_n - share * k
                            } else {
                                share
                            };
                            std::thread::spawn(move || -> Result<()> {
                                let mut c = db::open(env.kind, &env.endpoints)?;
                                c.admin(&load_sql(env.kind, share * k, n, rows))
                            })
                        })
                        .collect();
                    for w in workers {
                        w.join()
                            .map_err(|_| anyhow::anyhow!("a load session panicked"))??;
                    }
                }
            }
            Ok(t.elapsed().as_secs_f64())
        }
    });
    let mut peak = idle_mem.unwrap_or(0);
    let mut gen_secs = None;
    let mut loaded_at = None;
    loop {
        if let Some(m) = mem.sample() {
            peak = peak.max(m);
        }
        if gen_secs.is_none() && loader.is_finished() {
            gen_secs = Some(gen_start.elapsed().as_secs_f64());
            loaded_at = Some(Instant::now());
        }
        if high_watermark(&consumer, &topic) >= total_events {
            break;
        }
        if gen_start.elapsed() > Duration::from_secs(1800) {
            bail!("{tool}: not caught up within 30 minutes");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    let done = gen_start.elapsed().as_secs_f64();
    // Anything above the load is a duplicate (at-least-once replay); report it rather than hide it.
    std::thread::sleep(Duration::from_secs(3));
    let in_topic = high_watermark(&consumer, &topic);
    let gen_inner = loader
        .join()
        .map_err(|_| anyhow::anyhow!("loader panicked"))??;
    let gen_secs = gen_secs.unwrap_or(done);
    let lag_after_load = loaded_at.map(|t| t.elapsed().as_secs_f64()).unwrap_or(0.0);
    if tool == "debezium" {
        let _ = reqwest::blocking::Client::new()
            .delete(format!("{}/connectors/{prefix}", env.endpoints.connect_url))
            .send();
    }
    if let Some(mut c) = child {
        let _ = c.kill();
        let _ = c.wait();
    }
    let _ = consumer.unassign();
    Ok(json!({
        "tool": tool,
        "events": total_events,
        "records_in_topic": in_topic,
        "transactions": spec.transactions,
        "startup_s": (startup.as_secs_f64() * 100.0).round() / 100.0,
        "load_generation_s": (gen_secs * 100.0).round() / 100.0,
        "load_generation_db_s": (gen_inner * 100.0).round() / 100.0,
        "all_events_in_kafka_s": (done * 100.0).round() / 100.0,
        "lag_after_load_end_s": (lag_after_load * 100.0).round() / 100.0,
        "events_per_s": (total_events as f64 / done).round(),
        "idle_memory_mib": idle_mem.map(|b| (b as f64 / 1048576.0).round()),
        "peak_memory_mib": (peak as f64 / 1048576.0).round(),
        "memory_measured": if tool == "debezium" { "Kafka Connect container (cgroup memory.current, JVM included)" } else { "ekos-cdc process (VmRSS)" },
    }))
}

pub fn run(env: &Env, spec: &PerfSpec, tools: &[String], out: &std::path::Path) -> Result<Json> {
    std::fs::create_dir_all(out)?;
    let mut results = vec![];
    for t in tools {
        eprintln!("[perf] {t}");
        results.push(one(env, t, spec, out)?);
    }
    let host = std::fs::read_to_string("/proc/cpuinfo").ok().and_then(|s| {
        s.lines()
            .find(|l| l.starts_with("model name"))
            .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_string())
    });
    let report = json!({
        "host": host,
        "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "debezium": env.debezium_version,
        "load": {"transactions": spec.transactions, "rows_per_transaction": spec.rows_per_tx},
        "results": results,
    });
    std::fs::write(out.join("perf.json"), serde_json::to_vec_pretty(&report)?)?;
    Ok(report)
}
