//! One conformance run (RFC 0301 §How a run works).

use crate::compare::{self, Accepted, Mode, Report};
use crate::record::{self, Rec};
use crate::scenario::{Scenario, Step};
use anyhow::{Context, Result, bail};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};


use crate::db::{self, Db, Endpoints, Kind};

/// Where things are and which database the run is for.
#[derive(Debug, Clone)]
pub struct Env {
    pub kind: Kind,
    pub endpoints: Endpoints,
    pub sut_bin: Option<PathBuf>,
    pub debezium_version: String,
}

impl Env {
    pub fn new(kind: Kind) -> Env {
        Env {
            kind,
            endpoints: Endpoints::for_kind(kind),
            sut_bin: None,
            debezium_version: "3.7.1.Final".into(),
        }
    }
}

impl Default for Env {
    fn default() -> Self {
        Env::new(Kind::Oracle)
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

fn common_config(db: &dyn Db, s: &Scenario) -> BTreeMap<String, String> {
    let mut m = db.common_config(s);
    m.extend(s.config_for_db(db.kind().name()));
    m
}

fn start_ref(env: &Env, db: &dyn Db, s: &Scenario, prefix: &str) -> Result<()> {
    let mut cfg = common_config(db, s);
    cfg.insert("tasks.max".into(), "1".into());
    cfg.extend(db.ref_connection());
    cfg.insert("topic.prefix".into(), prefix.into());
    cfg.insert(
        "schema.history.internal.kafka.bootstrap.servers".into(),
        env.endpoints.kafka_internal.clone(),
    );
    cfg.insert(
        "schema.history.internal.kafka.topic".into(),
        format!("{prefix}.schemahistory"),
    );
    let r = reqwest::blocking::Client::new()
        .put(format!(
            "{}/connectors/{prefix}/config",
            env.endpoints.connect_url
        ))
        .json(&cfg)
        .send()?;
    if !r.status().is_success() {
        bail!("Kafka Connect refused the connector: {}", r.text()?);
    }
    Ok(())
}

fn stop_ref(env: &Env, prefix: &str) {
    let _ = reqwest::blocking::Client::new()
        .delete(format!("{}/connectors/{prefix}", env.endpoints.connect_url))
        .send();
}

fn ref_offset(env: &Env, prefix: &str) -> Result<Option<Json>> {
    let st: Json = reqwest::blocking::get(format!(
        "{}/connectors/{prefix}/status",
        env.endpoints.connect_url
    ))?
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
    let o: Json = reqwest::blocking::get(format!(
        "{}/connectors/{prefix}/offsets",
        env.endpoints.connect_url
    ))?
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

fn start_sut(env: &Env, db: &dyn Db, s: &Scenario, prefix: &str, dir: &Path) -> Result<Sut> {
    let bin = env
        .sut_bin
        .clone()
        .context("--sut-bin is required for live and golden runs")?;
    let mut cfg = common_config(db, s);
    cfg.extend(db.sut_connection());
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
        env.endpoints.kafka_external.clone(),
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

fn run_steps(db: &mut dyn Db, steps: &[Step], sut: &mut Option<Sut>) -> Result<()> {
    let name = db.kind().name();
    for step in steps {
        match step {
            Step::Session { session, sql } => {
                for st in sql.statements_for(name) {
                    db.session(session, &st)?;
                }
            }
            Step::Admin { admin: sql } => {
                for st in sql.statements_for(name) {
                    db.admin(&st)?;
                }
            }
            Step::Sleep { sleep_ms } => std::thread::sleep(Duration::from_millis(*sleep_ms)),
            Step::Fault { fault } => {
                anyhow::ensure!(fault.kill == "sut", "only `kill: sut` is supported");
                if let Some(x) = sut.as_mut() {
                    x.kill();
                }
                run_steps(db, &fault.while_down, sut)?;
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
    topic: &str,
    prefix: &str,
    label: &str,
    timeout: Duration,
) -> Result<()> {
    let topic = topic.to_string();
    let deadline = Instant::now() + timeout;
    loop {
        let topics = record::topics_for(c, prefix)?;
        if topics.contains(&topic) {
            let recs = record::read_all(c, std::slice::from_ref(&topic))?;
            if recs
                .iter()
                .any(|r| sentinel_label(&r.value) == Some(label))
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

/// A sentinel event's label: `LABEL` in Oracle and SQL Server, `label` in PostgreSQL (unquoted
/// names fold to lower case there).
fn sentinel_label(value: &serde_json::Value) -> Option<&str> {
    let after = value["payload"]["after"].as_object()?;
    after
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("label"))
        .and_then(|(_, v)| v.as_str())
}

/// Data events of a recording (table topics, tombstones included, sentinel excluded).
pub fn data_events(recs: &[Rec], prefix: &str) -> usize {
    recs.iter()
        .filter(|r| {
            r.topic.starts_with(&format!("{prefix}."))
                && !crate::db::is_sentinel_topic(&r.topic)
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
    let mut database = db::open(env.kind, &env.endpoints)?;
    let db: &mut dyn Db = database.as_mut();
    db.setup(s)?;
    let use_ref = mode != RunMode::Golden;
    let use_sut = mode != RunMode::Record;
    if use_ref {
        start_ref(env, db, s, &rp)?;
    }
    let mut sut = if use_sut {
        Some(start_sut(env, db, s, &sp, &dir)?)
    } else {
        None
    };
    let result = (|| -> Result<Report> {
        eprintln!("[{}] waiting until both tools stream", s.name);
        // A `start` row every 2 s until each tool has emitted one: proves the snapshot is over and
        // streaming has begun, whatever the snapshot mode (with `no_data`, Debezium commits no offset
        // until it has an event). The sentinel topic is not compared.
        let consumer = record::consumer(&env.endpoints.kafka_external)?;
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
            db.marker(1000 + n, "start")?;
            std::thread::sleep(Duration::from_secs(2));
            let seen = |p: &str| -> Result<bool> {
                let topic = db.sentinel_topic(p);
                if !record::topics_for(&consumer, p)?.contains(&topic) {
                    return Ok(false);
                }
                Ok(record::read_all(&consumer, std::slice::from_ref(&topic))?
                    .iter()
                    // A streamed insert, not a snapshot row: a `start` row the snapshot read says
                    // nothing about streaming, and with several databases the tool may still be
                    // snapshotting another one.
                    .any(|r| {
                        sentinel_label(&r.value) == Some("start")
                            && r.value["payload"]["op"] == json!("c")
                    }))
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
        run_steps(db, &s.steps, &mut sut)?;
        db.end_sessions();
        db.marker(2, "end")?;
        eprintln!("[{}] quiesce", s.name);
        for p in [use_ref.then_some(&rp), use_sut.then_some(&sp)]
            .into_iter()
            .flatten()
        {
            wait_for_sentinel(
                &consumer,
                &db.sentinel_topic(p),
                p,
                "end",
                Duration::from_secs(240),
            )?;
        }
        let ref_recs = if use_ref {
            let r = record::read_all(&consumer, &record::topics_for(&consumer, &rp)?)?;
            record::write_jsonl(&dir.join("ref.jsonl"), &r)?;
            r
        } else {
            let g = golden_root
                .join(&env.debezium_version)
                .join(env.kind.name())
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
                .join(env.kind.name())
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
            let mut a = compare::normalise(
                &ref_recs,
                &ref_prefix,
                cmp_mode,
                &applies,
                &mut hits,
                &s.golden_ignore,
            );
            let mut b = compare::normalise(
                &sut_recs,
                &sp,
                cmp_mode,
                &applies,
                &mut hits,
                &s.golden_ignore,
            );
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
    write_report(&dir, s, env.kind.name(), mode, &report)?;
    Ok(Outcome { report, dir })
}

fn write_report(dir: &Path, s: &Scenario, database: &str, mode: RunMode, r: &Report) -> Result<()> {
    std::fs::write(
        dir.join("report.json"),
        serde_json::to_vec_pretty(&json!({
            "scenario": s.name, "database": database, "mode": format!("{mode:?}"), "passed": r.passed(), "report": r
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
