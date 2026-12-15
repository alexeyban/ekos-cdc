//! One conformance run (RFC 0301 §How a run works).

use crate::compare::{self, Accepted, Mode, Report};
use crate::record::{self, Rec};
use crate::scenario::{Scenario, Step};
use anyhow::{Context, Result, bail};
use oracle::Connection;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub const SENTINEL: &str = "CONF_SENTINEL";

/// Where things are. Defaults match `conformance/compose/oracle.yaml`.
#[derive(Debug, Clone)]
pub struct Env {
    pub connect_url: String,
    pub kafka_external: String,
    pub kafka_internal: String,
    pub oracle_host_internal: String,
    pub oracle_host_external: String,
    pub oracle_port_external: u16,
    pub system_password: String,
    pub sut_bin: Option<PathBuf>,
    pub debezium_version: String,
}

impl Default for Env {
    fn default() -> Self {
        Env {
            connect_url: "http://127.0.0.1:58083".into(),
            kafka_external: "127.0.0.1:59092".into(),
            kafka_internal: "kafka:29092".into(),
            oracle_host_internal: "oracle".into(),
            oracle_host_external: "127.0.0.1".into(),
            oracle_port_external: 51524,
            system_password: "ekos-local-only".into(),
            sut_bin: None,
            debezium_version: "3.7.1.Final".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Both tools against the same database at the same time.
    Live,
    /// Debezium only; writes the golden recording.
    Record,
    /// ekos-cdc only, compared with the committed recording.
    Golden,
}

impl Env {
    fn pdb(&self) -> String {
        format!(
            "//{}:{}/FREEPDB1",
            self.oracle_host_external, self.oracle_port_external
        )
    }
    fn root(&self) -> String {
        format!(
            "//{}:{}/FREE",
            self.oracle_host_external, self.oracle_port_external
        )
    }
}

fn exec(c: &Connection, sql: &str) -> Result<()> {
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

fn table_list(s: &Scenario) -> String {
    s.tables
        .iter()
        .map(|t| format!("APP.{}", t.to_uppercase()))
        .chain([format!("APP.{SENTINEL}")])
        .collect::<Vec<_>>()
        .join(",")
}

fn setup(env: &Env, s: &Scenario) -> Result<()> {
    let c = Connection::connect("app", "app", env.pdb()).context("connect app@FREEPDB1")?;
    for t in s.tables.iter().map(String::as_str).chain([SENTINEL]) {
        let _ = c.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }
    exec(
        &c,
        &format!("CREATE TABLE {SENTINEL} (id NUMBER(10) PRIMARY KEY, label VARCHAR2(20))"),
    )?;
    for st in &s.setup {
        exec(&c, st)?;
    }
    for t in s.tables.iter().map(String::as_str).chain([SENTINEL]) {
        exec(
            &c,
            &format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
        )?;
    }
    c.commit()?;
    Ok(())
}

fn common_config(s: &Scenario) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    m.insert(
        "connector.class".into(),
        "io.debezium.connector.oracle.OracleConnector".into(),
    );
    m.insert("database.dbname".into(), "FREE".into());
    m.insert("database.pdb.name".into(), "FREEPDB1".into());
    m.insert("table.include.list".into(), table_list(s));
    for (k, v) in &s.config {
        m.insert(k.clone(), v.clone());
    }
    m
}

fn start_ref(env: &Env, s: &Scenario, prefix: &str) -> Result<()> {
    let mut cfg = common_config(s);
    cfg.insert("tasks.max".into(), "1".into());
    cfg.insert("database.hostname".into(), env.oracle_host_internal.clone());
    cfg.insert("database.port".into(), "1521".into());
    cfg.insert("database.user".into(), "c##dbzuser".into());
    cfg.insert("database.password".into(), "dbz".into());
    cfg.insert("topic.prefix".into(), prefix.into());
    cfg.insert(
        "schema.history.internal.kafka.bootstrap.servers".into(),
        env.kafka_internal.clone(),
    );
    cfg.insert(
        "schema.history.internal.kafka.topic".into(),
        format!("{prefix}.schemahistory"),
    );
    let r = reqwest::blocking::Client::new()
        .put(format!("{}/connectors/{prefix}/config", env.connect_url))
        .json(&cfg)
        .send()?;
    if !r.status().is_success() {
        bail!("Kafka Connect refused the connector: {}", r.text()?);
    }
    Ok(())
}

fn stop_ref(env: &Env, prefix: &str) {
    let _ = reqwest::blocking::Client::new()
        .delete(format!("{}/connectors/{prefix}", env.connect_url))
        .send();
}

fn ref_offset(env: &Env, prefix: &str) -> Result<Option<Json>> {
    let st: Json =
        reqwest::blocking::get(format!("{}/connectors/{prefix}/status", env.connect_url))?
            .json()?;
    if st["tasks"][0]["state"] == json!("FAILED") {
        bail!(
            "Debezium task failed: {}",
            st["tasks"][0]["trace"]
                .as_str()
                .unwrap_or("")
                .lines()
                .take(5)
                .collect::<Vec<_>>()
                .join(" | ")
        );
    }
    let o: Json =
        reqwest::blocking::get(format!("{}/connectors/{prefix}/offsets", env.connect_url))?
            .json()?;
    Ok(o["offsets"]
        .as_array()
        .and_then(|a| a.first())
        .map(|x| x["offset"].clone()))
}

pub struct Sut {
    child: Option<Child>,
    bin: PathBuf,
    config: PathBuf,
    log: PathBuf,
}

impl Sut {
    fn spawn(&mut self) -> Result<()> {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)?;
        let child = Command::new(&self.bin)
            .args(["run", "--config"])
            .arg(&self.config)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()
            .with_context(|| format!("start {}", self.bin.display()))?;
        self.child = Some(child);
        Ok(())
    }
    fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    fn check_alive(&mut self) -> Result<()> {
        if let Some(c) = self.child.as_mut()
            && let Some(status) = c.try_wait()?
        {
            let tail = std::fs::read_to_string(&self.log).unwrap_or_default();
            let tail: Vec<&str> = tail.lines().rev().take(8).collect();
            bail!(
                "ekos-cdc exited with {status}: {}",
                tail.into_iter().rev().collect::<Vec<_>>().join("\n")
            );
        }
        Ok(())
    }
}

impl Drop for Sut {
    fn drop(&mut self) {
        self.kill();
    }
}

fn start_sut(env: &Env, s: &Scenario, prefix: &str, dir: &Path) -> Result<Sut> {
    let bin = env
        .sut_bin
        .clone()
        .context("--sut-bin is required for live and golden runs")?;
    let mut cfg = common_config(s);
    cfg.insert("database.hostname".into(), env.oracle_host_external.clone());
    cfg.insert("database.port".into(), env.oracle_port_external.to_string());
    cfg.insert("database.user".into(), "c##ekoscdc".into());
    cfg.insert("database.password".into(), "ekoscdc".into());
    cfg.insert("topic.prefix".into(), prefix.into());
    cfg.insert(
        "offset.storage.file.filename".into(),
        dir.join("sut.offsets").display().to_string(),
    );
    cfg.insert(
        "schema.history.internal.file.filename".into(),
        dir.join("sut.schemahistory").display().to_string(),
    );
    cfg.insert("ekos.sink.type".into(), "kafka".into());
    cfg.insert(
        "ekos.sink.kafka.bootstrap.servers".into(),
        env.kafka_external.clone(),
    );
    let text: String = cfg.iter().map(|(k, v)| format!("{k}={v}\n")).collect();
    let config = dir.join("sut.properties");
    std::fs::write(&config, text)?;
    let mut sut = Sut {
        child: None,
        bin,
        config,
        log: dir.join("sut.log"),
    };
    sut.spawn()?;
    Ok(sut)
}

fn run_steps(
    env: &Env,
    steps: &[Step],
    sessions: &mut HashMap<String, Connection>,
    admin: &Connection,
    sut: &mut Option<Sut>,
) -> Result<()> {
    for step in steps {
        match step {
            Step::Session { session, sql } => {
                if !sessions.contains_key(session) {
                    sessions.insert(
                        session.clone(),
                        Connection::connect("app", "app", env.pdb())?,
                    );
                }
                let c = &sessions[session];
                for st in sql.statements() {
                    exec(c, &st)?;
                }
            }
            Step::Admin { admin: sql } => {
                for st in sql.statements() {
                    exec(admin, &st)?;
                }
            }
            Step::Sleep { sleep_ms } => std::thread::sleep(Duration::from_millis(*sleep_ms)),
            Step::Fault { fault } => {
                anyhow::ensure!(fault.kill == "sut", "only `kill: sut` is supported");
                if let Some(x) = sut.as_mut() {
                    x.kill();
                }
                run_steps(env, &fault.while_down, sessions, admin, sut)?;
                std::thread::sleep(Duration::from_millis(fault.restart_after_ms));
                if let Some(x) = sut.as_mut() {
                    x.spawn()?;
                }
            }
        }
    }
    Ok(())
}

fn wait_for_sentinel(
    c: &rdkafka::consumer::BaseConsumer,
    prefix: &str,
    label: &str,
    timeout: Duration,
) -> Result<()> {
    let topic = format!("{prefix}.APP.{SENTINEL}");
    let deadline = Instant::now() + timeout;
    loop {
        let topics = record::topics_for(c, prefix)?;
        if topics.contains(&topic) {
            let recs = record::read_all(c, std::slice::from_ref(&topic))?;
            if recs
                .iter()
                .any(|r| r.value["payload"]["after"]["LABEL"] == json!(label))
            {
                return Ok(());
            }
        }
        if Instant::now() > deadline {
            bail!(
                "{prefix}: sentinel `{label}` not seen within {}s",
                timeout.as_secs()
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// Data events of a recording (table topics, tombstones included, sentinel excluded).
pub fn data_events(recs: &[Rec], prefix: &str) -> usize {
    recs.iter()
        .filter(|r| {
            r.topic.starts_with(&format!("{prefix}."))
                && !r.topic.ends_with(&format!(".{SENTINEL}"))
        })
        .count()
}

pub struct Outcome {
    pub report: Report,
    pub dir: PathBuf,
}

/// Runs one scenario.
pub fn run(
    env: &Env,
    s: &Scenario,
    mode: RunMode,
    out: &Path,
    golden_root: &Path,
    accepted: &[Accepted],
) -> Result<Outcome> {
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        % 100_000_000;
    let (rp, sp) = (format!("ref{id}"), format!("sut{id}"));
    let dir = out.join(format!("{}-{id}", s.name));
    std::fs::create_dir_all(&dir)?;
    eprintln!("[{}] setup", s.name);
    setup(env, s)?;
    let use_ref = mode != RunMode::Golden;
    let use_sut = mode != RunMode::Record;
    if use_ref {
        start_ref(env, s, &rp)?;
    }
    let mut sut = if use_sut {
        Some(start_sut(env, s, &sp, &dir)?)
    } else {
        None
    };
    let result = (|| -> Result<Report> {
        eprintln!("[{}] waiting until both tools stream", s.name);
        // A `start` row every 2 s until each tool has emitted one: proves the snapshot is over and
        // streaming has begun, whatever the snapshot mode (with `no_data`, Debezium commits no offset
        // until it has an event). The sentinel topic is not compared.
        let consumer = record::consumer(&env.kafka_external)?;
        let marker = Connection::connect("app", "app", env.pdb())?;
        let deadline = Instant::now() + Duration::from_secs(400);
        let mut n = 0;
        loop {
            if use_ref {
                ref_offset(env, &rp)?;
            }
            if let Some(x) = sut.as_mut() {
                x.check_alive()?;
            }
            n += 1;
            exec(
                &marker,
                &format!("INSERT INTO {SENTINEL} VALUES ({}, 'start')", 1000 + n),
            )?;
            marker.commit()?;
            std::thread::sleep(Duration::from_secs(2));
            let seen = |p: &str| -> Result<bool> {
                let topic = format!("{p}.APP.{SENTINEL}");
                if !record::topics_for(&consumer, p)?.contains(&topic) {
                    return Ok(false);
                }
                Ok(record::read_all(&consumer, std::slice::from_ref(&topic))?
                    .iter()
                    .any(|r| r.value["payload"]["after"]["LABEL"] == json!("start")))
            };
            let r_ok = !use_ref || seen(&rp)?;
            let s_ok = !use_sut || seen(&sp)?;
            if r_ok && s_ok {
                break;
            }
            if Instant::now() > deadline {
                bail!("tools not streaming after 400s (ref {r_ok}, sut {s_ok})");
            }
        }
        eprintln!("[{}] workload", s.name);
        let mut sessions: HashMap<String, Connection> = HashMap::new();
        let admin = Connection::connect("system", &env.system_password, env.root())?;
        run_steps(env, &s.steps, &mut sessions, &admin, &mut sut)?;
        for (_, c) in sessions {
            let _ = c.rollback();
        }
        exec(
            &marker,
            &format!("INSERT INTO {SENTINEL} VALUES (2, 'end')"),
        )?;
        marker.commit()?;
        eprintln!("[{}] quiesce", s.name);
        for p in [use_ref.then_some(&rp), use_sut.then_some(&sp)]
            .into_iter()
            .flatten()
        {
            wait_for_sentinel(&consumer, p, "end", Duration::from_secs(240))?;
        }
        let ref_recs = if use_ref {
            let r = record::read_all(&consumer, &record::topics_for(&consumer, &rp)?)?;
            record::write_jsonl(&dir.join("ref.jsonl"), &r)?;
            r
        } else {
            let g = golden_root
                .join(&env.debezium_version)
                .join("oracle")
                .join(&s.name)
                .join("ref.jsonl");
            record::read_jsonl(&g)
                .with_context(|| format!("no golden recording at {}", g.display()))?
        };
        let golden_prefix = ref_recs
            .iter()
            .find_map(|r| r.topic.split('.').next().map(String::from))
            .unwrap_or(rp.clone());
        let ref_prefix = if use_ref { rp.clone() } else { golden_prefix };
        if mode == RunMode::Record {
            let g = golden_root
                .join(&env.debezium_version)
                .join("oracle")
                .join(&s.name);
            std::fs::create_dir_all(&g)?;
            record::write_jsonl(&g.join("ref.jsonl"), &ref_recs)?;
        }
        let mut report = Report {
            ref_records: ref_recs.len(),
            ..Default::default()
        };
        if let Some(n) = s.expect.events {
            let got = data_events(&ref_recs, &ref_prefix);
            if got != n {
                report.rule_failures.push(format!(
                    "reference emitted {got} data events, scenario expects {n}"
                ));
            }
        }
        report
            .rule_failures
            .extend(compare::check_snapshot_markers(&ref_recs, "ref"));
        if use_sut {
            let sut_recs = record::read_all(&consumer, &record::topics_for(&consumer, &sp)?)?;
            record::write_jsonl(&dir.join("sut.jsonl"), &sut_recs)?;
            report.sut_records = sut_recs.len();
            report
                .rule_failures
                .extend(compare::check_snapshot_markers(&sut_recs, "sut"));
            let applies: Vec<&Accepted> = accepted
                .iter()
                .filter(|a| a.scenarios.iter().any(|x| x == "*" || *x == s.name))
                .collect();
            let mut hits = vec![0; applies.len()];
            let cmp_mode = if mode == RunMode::Golden {
                Mode::Golden
            } else {
                Mode::Live
            };
            let mut a = compare::normalise(&ref_recs, &ref_prefix, cmp_mode, &applies, &mut hits);
            let mut b = compare::normalise(&sut_recs, &sp, cmp_mode, &applies, &mut hits);
            if s.steps.iter().any(|st| matches!(st, Step::Fault { .. })) {
                a = compare::dedupe(a);
                b = compare::dedupe(b);
            }
            compare::diff(&a, &b, &mut report);
            for (acc, n) in applies.iter().zip(&hits) {
                if *n == 0 && acc.scenarios.contains(&s.name) {
                    report.stale_accepted.push(format!(
                        "{} matched nothing in {} (entry's reason: {})",
                        acc.id, s.name, acc.reason
                    ));
                }
            }
        }
        Ok(report)
    })();
    if use_ref {
        stop_ref(env, &rp);
    }
    if let Some(mut x) = sut.take() {
        x.kill();
    }
    let report = result?;
    write_report(&dir, s, mode, &report)?;
    Ok(Outcome { report, dir })
}

fn write_report(dir: &Path, s: &Scenario, mode: RunMode, r: &Report) -> Result<()> {
    std::fs::write(
        dir.join("report.json"),
        serde_json::to_vec_pretty(&json!({
            "scenario": s.name, "mode": format!("{mode:?}"), "passed": r.passed(), "report": r
        }))?,
    )?;
    let mut md = format!(
        "# {} — {}\n\n{}\n\nMode: {mode:?}. Records: reference {}, ekos-cdc {}.\n\n| Topic | Reference | ekos-cdc |\n| --- | --- | --- |\n",
        s.name,
        if r.passed() { "PASS" } else { "FAIL" },
        s.description.trim(),
        r.ref_records,
        r.sut_records
    );
    for (t, (a, b)) in &r.per_topic {
        md.push_str(&format!("| `{t}` | {a} | {b} |\n"));
    }
    for f in r.rule_failures.iter().chain(&r.stale_accepted) {
        md.push_str(&format!("\n- {f}"));
    }
    if !r.differences.is_empty() {
        md.push_str("\n\n## Differences\n\n```json\n");
        for d in &r.differences {
            md.push_str(&serde_json::to_string(d)?);
            md.push('\n');
        }
        md.push_str("```\n");
    }
    std::fs::write(dir.join("report.md"), md)?;
    Ok(())
}
