//! `cdc-conf`: the RFC 0301 conformance harness.

mod compare;
mod db;
mod perf;
mod record;
mod run;
mod scenario;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    about = "Debezium and ekos-cdc side by side; the event diff is the release gate (RFC 0301)"
)]
struct Cli {
    /// The `conformance/` directory (scenarios, golden, accepted-differences.yaml).
    #[arg(long, default_value = "conformance")]
    root: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum ModeArg {
    Live,
    Record,
    Golden,
}

#[derive(Clone, Copy, ValueEnum)]
enum DbArg {
    Oracle,
    Sqlserver,
    Postgres,
    Mysql,
    Mariadb,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run scenarios (files, or directories of `*.yaml`). Exit code 1 if any fails.
    Run {
        #[arg(required = true)]
        scenarios: Vec<PathBuf>,
        #[arg(long, value_enum, default_value = "live")]
        mode: ModeArg,
        /// The ekos-cdc binary (live and golden modes).
        #[arg(long, env = "EKOS_CDC_BIN")]
        sut_bin: Option<PathBuf>,
        /// Run directories go here.
        #[arg(long, default_value = "conformance/runs")]
        out: PathBuf,
        /// The database under test (`compose/<database>.yaml`).
        #[arg(long, value_enum, default_value = "oracle")]
        database: DbArg,
    },
    /// Performance run: each tool alone on the same generated load (RFC 0301 §Performance).
    Perf {
        #[arg(long, default_value_t = 100_000)]
        transactions: u64,
        #[arg(long, default_value_t = 1)]
        rows_per_tx: u64,
        #[arg(long, value_delimiter = ',', default_value = "ekos-cdc,debezium")]
        tools: Vec<String>,
        #[arg(long, env = "EKOS_CDC_BIN")]
        sut_bin: Option<PathBuf>,
        #[arg(long, default_value = "conformance/runs/perf")]
        out: PathBuf,
        #[arg(long, value_enum, default_value = "oracle")]
        database: DbArg,
    },
    /// Compare two recordings offline.
    Compare {
        reference: PathBuf,
        sut: PathBuf,
        #[arg(long)]
        ref_prefix: String,
        #[arg(long)]
        sut_prefix: String,
        #[arg(long)]
        golden: bool,
    },
}

fn expand(paths: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for p in paths {
        if p.is_dir() {
            let mut v: Vec<PathBuf> = std::fs::read_dir(p)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
                .collect();
            v.sort();
            out.extend(v);
        } else {
            out.push(p.clone());
        }
    }
    Ok(out)
}

fn accepted(root: &Path) -> Result<Vec<compare::Accepted>> {
    let p = root.join("accepted-differences.yaml");
    if !p.exists() {
        return Ok(vec![]);
    }
    let text = std::fs::read_to_string(&p)?;
    let v: Option<Vec<compare::Accepted>> =
        serde_yaml::from_str(&text).with_context(|| format!("parse {}", p.display()))?;
    Ok(v.unwrap_or_default())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run {
            scenarios,
            mode,
            sut_bin,
            out,
            database,
        } => {
            let kind = match database {
                DbArg::Oracle => db::Kind::Oracle,
                DbArg::Sqlserver => db::Kind::SqlServer,
                DbArg::Postgres => db::Kind::Postgres,
                DbArg::Mysql => db::Kind::MySql,
                DbArg::Mariadb => db::Kind::MariaDb,
            };
            let env = run::Env {
                sut_bin,
                ..run::Env::new(kind)
            };
            let acc = accepted(&cli.root)?;
            let mode = match mode {
                ModeArg::Live => run::RunMode::Live,
                ModeArg::Record => run::RunMode::Record,
                ModeArg::Golden => run::RunMode::Golden,
            };
            let mut failed = Vec::new();
            for path in expand(&scenarios)? {
                let s = match scenario::load(&path) {
                    Ok(s) => s,
                    Err(e) => {
                        println!("ERROR {}: {e:#}", path.display());
                        failed.push(path.display().to_string());
                        continue;
                    }
                };
                if !s.runs_on(kind.name()) {
                    println!("SKIP {} (not a {} scenario)", s.name, kind.name());
                    continue;
                }
                if mode == run::RunMode::Golden && s.live_only {
                    println!("SKIP {} (live-only)", s.name);
                    continue;
                }
                match run::run(&env, &s, mode, &out, &cli.root.join("golden"), &acc) {
                    Ok(o) => {
                        let ok = o.report.passed();
                        println!(
                            "{} {} ({} vs {} records) {}",
                            if ok { "PASS" } else { "FAIL" },
                            s.name,
                            o.report.ref_records,
                            o.report.sut_records,
                            o.dir.display()
                        );
                        if !ok {
                            for f in o
                                .report
                                .rule_failures
                                .iter()
                                .chain(&o.report.stale_accepted)
                            {
                                println!("     {f}");
                            }
                            for d in o.report.differences.iter().take(5) {
                                println!("     {d}");
                            }
                            failed.push(s.name);
                        }
                    }
                    Err(e) => {
                        println!("ERROR {}: {e:#}", s.name);
                        failed.push(s.name);
                    }
                }
            }
            if !failed.is_empty() {
                println!("{} failed: {}", failed.len(), failed.join(", "));
                std::process::exit(1);
            }
        }
        Cmd::Perf {
            transactions,
            rows_per_tx,
            tools,
            sut_bin,
            out,
            database,
        } => {
            let kind = match database {
                DbArg::Oracle => db::Kind::Oracle,
                DbArg::Sqlserver => db::Kind::SqlServer,
                DbArg::Postgres => db::Kind::Postgres,
                DbArg::Mysql => db::Kind::MySql,
                DbArg::Mariadb => db::Kind::MariaDb,
            };
            let env = run::Env {
                sut_bin,
                ..run::Env::new(kind)
            };
            let r = perf::run(
                &env,
                &perf::PerfSpec {
                    transactions,
                    rows_per_tx,
                },
                &tools,
                &out,
            )?;
            println!("{}", serde_json::to_string_pretty(&r)?);
        }
        Cmd::Compare {
            reference,
            sut,
            ref_prefix,
            sut_prefix,
            golden,
        } => {
            let mode = if golden {
                compare::Mode::Golden
            } else {
                compare::Mode::Live
            };
            let a = compare::normalise(
                &record::read_jsonl(&reference)?,
                &ref_prefix,
                mode,
                &[],
                &mut [],
                &[],
            );
            let b = compare::normalise(
                &record::read_jsonl(&sut)?,
                &sut_prefix,
                mode,
                &[],
                &mut [],
                &[],
            );
            let mut rep = compare::Report::default();
            compare::diff(&a, &b, &mut rep);
            println!("{}", serde_json::to_string_pretty(&rep)?);
            if !rep.passed() {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}
