//! Performance runs (RFC 0301 §Performance): one tool at a time on the same host, the same generated
//! load, the same Kafka. Numbers are published only from recorded runs.

use crate::record;
use crate::run::{Env, SENTINEL};
use anyhow::{Context, Result, bail};
use oracle::Connection;
use rdkafka::consumer::Consumer;
use serde_json::{Value as Json, json};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct PerfSpec {
    pub transactions: u64,
    pub rows_per_tx: u64,
}

fn connect_app(env: &Env) -> Result<Connection> {
    Ok(Connection::connect(
        "app",
        "app",
        format!(
            "//{}:{}/FREEPDB1",
            env.oracle_host_external, env.oracle_port_external
        ),
    )?)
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

fn setup(env: &Env) -> Result<()> {
    let c = connect_app(env)?;
    for t in ["PERF", SENTINEL] {
        let _ = c.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }
    c.execute("CREATE TABLE perf (id NUMBER(10) PRIMARY KEY, v VARCHAR2(50), n NUMBER(12,2), d DATE, ts TIMESTAMP(6))", &[])?;
    c.execute(
        &format!("CREATE TABLE {SENTINEL} (id NUMBER(10) PRIMARY KEY, label VARCHAR2(20))"),
        &[],
    )?;
    for t in ["PERF", SENTINEL] {
        c.execute(
            &format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
            &[],
        )?;
    }
    Ok(())
}

fn config(prefix: &str) -> serde_json::Map<String, Json> {
    let mut m = serde_json::Map::new();
    m.insert(
        "connector.class".into(),
        json!("io.debezium.connector.oracle.OracleConnector"),
    );
    m.insert("database.dbname".into(), json!("FREE"));
    m.insert("database.pdb.name".into(), json!("FREEPDB1"));
    m.insert(
        "table.include.list".into(),
        json!(format!("APP.PERF,APP.{SENTINEL}")),
    );
    m.insert("snapshot.mode".into(), json!("no_data"));
    m.insert("topic.prefix".into(), json!(prefix));
    m
}

/// Runs one tool. Returns the measurements.
fn one(env: &Env, tool: &str, spec: &PerfSpec, dir: &std::path::Path) -> Result<Json> {
    setup(env)?;
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        % 100_000_000;
    let prefix = format!("perf{tool}{id}");
    let consumer = record::consumer(&env.kafka_external)?;
    let start = Instant::now();
    let mut child: Option<Child> = None;
    let mem = if tool == "debezium" {
        let mut cfg = config(&prefix);
        cfg.insert("tasks.max".into(), json!("1"));
        cfg.insert("database.hostname".into(), json!(env.oracle_host_internal));
        cfg.insert("database.port".into(), json!("1521"));
        cfg.insert("database.user".into(), json!("c##dbzuser"));
        cfg.insert("database.password".into(), json!("dbz"));
        cfg.insert(
            "schema.history.internal.kafka.bootstrap.servers".into(),
            json!(env.kafka_internal),
        );
        cfg.insert(
            "schema.history.internal.kafka.topic".into(),
            json!(format!("{prefix}.schemahistory")),
        );
        let r = reqwest::blocking::Client::new()
            .put(format!("{}/connectors/{prefix}/config", env.connect_url))
            .json(&cfg)
            .send()?;
        if !r.status().is_success() {
            bail!("Connect refused: {}", r.text()?);
        }
        Mem::Container("ekos-cdc-conf-connect-1".into())
    } else {
        let mut cfg = config(&prefix);
        cfg.insert("database.hostname".into(), json!(env.oracle_host_external));
        cfg.insert(
            "database.port".into(),
            json!(env.oracle_port_external.to_string()),
        );
        cfg.insert("database.user".into(), json!("c##ekoscdc"));
        cfg.insert("database.password".into(), json!("ekoscdc"));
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
            json!(env.kafka_external),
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
    let marker = connect_app(env)?;
    let sentinel = format!("{prefix}.APP.{SENTINEL}");
    let mut n = 0;
    let startup = loop {
        n += 1;
        marker.execute(
            &format!("INSERT INTO {SENTINEL} VALUES ({n}, 'start')"),
            &[],
        )?;
        marker.commit()?;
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
    let topic = format!("{prefix}.APP.PERF");
    let total_events = (spec.transactions * spec.rows_per_tx) as i64;
    let gen_start = Instant::now();
    let (tx_n, rows) = (spec.transactions as i64, spec.rows_per_tx as i64);
    let loader = std::thread::spawn({
        let env = env.clone();
        move || -> Result<f64> {
            let c = connect_app(&env)?;
            let t = Instant::now();
            c.execute(
                "BEGIN FOR i IN 0..:1 - 1 LOOP FOR j IN 1..:2 LOOP \
                   INSERT INTO perf VALUES (i * :2 + j, 'row ' || (i * :2 + j), MOD(i, 1000) + 0.25, DATE '2026-12-15', SYSTIMESTAMP); \
                 END LOOP; COMMIT; END LOOP; END;",
                &[&tx_n, &rows],
            )?;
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
            .delete(format!("{}/connectors/{prefix}", env.connect_url))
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
