//! P1.1 spike: committed row changes from Oracle through LogMiner, from Rust.
//!
//! Throwaway code that answers the questions in the spike brief; not the shape of ekos-cdc.

mod cases;
mod miner;
#[allow(dead_code)] // exercised by its tests; the hybrid strategy is a finding, not wired in
mod rawval;
mod redo;
mod txbuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde_json::json;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Parser)]
struct Cli {
    /// CDB$ROOT service (LogMiner runs there).
    #[arg(long, env = "SPIKE_ROOT", default_value = "//localhost:51523/FREE")]
    root: String,
    /// The PDB service holding the captured tables.
    #[arg(
        long,
        env = "SPIKE_PDB_CONNECT",
        default_value = "//localhost:51523/FREEPDB1"
    )]
    pdb_connect: String,
    #[arg(long, default_value = "FREEPDB1")]
    pdb: String,
    #[arg(long, default_value = "c##ekoscdc")]
    user: String,
    #[arg(long, env = "SPIKE_PASSWORD", default_value = "ekoscdc")]
    password: String,
    #[arg(long, env = "SPIKE_SYSTEM_PASSWORD", default_value = "ekos-local-only")]
    system_password: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Flush LGWR and print the current SCN.
    Scn,
    /// Run a workload case (see cases.rs).
    Case {
        name: String,
        #[arg(default_value_t = 0)]
        n: u64,
    },
    /// Mine from an SCN (or a saved position) and print one JSON line per change.
    Mine {
        #[arg(long, conflicts_with = "state_in")]
        from: Option<u64>,
        /// Resume from this position file.
        #[arg(long = "resume")]
        state_in: Option<PathBuf>,
        /// Write the position here after every emitted transaction and every window.
        #[arg(long)]
        state: Option<PathBuf>,
        /// Stop once this SCN is mined.
        #[arg(long)]
        until: Option<u64>,
        #[arg(long, default_value_t = 100_000)]
        window: u64,
        #[arg(long, default_value_t = 1000)]
        fetch_array: u32,
        #[arg(long, default_value_t = 500)]
        poll_ms: u64,
        /// Captured schemas (up to three).
        #[arg(long, default_value = "APP")]
        owners: String,
        /// Write every V$LOGMNR_CONTENTS row here as JSON lines (for replay without a database).
        #[arg(long)]
        dump_rows: Option<PathBuf>,
        /// Print a JSON line per window to stderr.
        #[arg(long)]
        stats: bool,
        /// Do not print change lines (throughput runs).
        #[arg(long)]
        quiet: bool,
    },
    /// Feed a row dump through the transaction buffer, no database needed.
    Replay { rows: PathBuf },
    /// Snapshot one table AS OF SCN, print `r` lines, and write the position to start mining at.
    Snapshot {
        #[arg(long)]
        table: String,
        #[arg(long)]
        state: PathBuf,
    },
}

fn save(path: &Path, pos: &txbuf::Position) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(pos)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn peak_rss_kb() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    s.lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn mine_config(
    cli: &Cli,
    window: u64,
    fetch_array: u32,
    poll_ms: u64,
    owners: &str,
    until: Option<u64>,
) -> miner::Config {
    miner::Config {
        connect: cli.root.clone(),
        user: cli.user.clone(),
        password: cli.password.clone(),
        pdb: cli.pdb.clone(),
        owners: owners.split(',').map(|s| s.trim().to_uppercase()).collect(),
        window,
        fetch_array,
        poll: Duration::from_millis(poll_ms),
        until,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match &cli.cmd {
        Cmd::Scn => {
            let c = mine_config(&cli, 0, 1, 0, "APP", None);
            let conn = miner::connect(&c)?;
            let cur = miner::current_scn(&conn)?;
            miner::flush(&conn)?;
            println!("{cur}");
        }
        Cmd::Case { name, n } => {
            let t = cases::Targets {
                app_connect: cli.pdb_connect.clone(),
                root_connect: cli.root.clone(),
                system_password: cli.system_password.clone(),
            };
            let conns = cases::Conns::open(&t)?;
            cases::run(&conns, name, *n)?;
        }
        Cmd::Replay { rows } => {
            let mut buf = txbuf::Buffer::new(txbuf::Position::default());
            let out = std::io::stdout();
            let mut out = out.lock();
            for line in std::io::BufReader::new(std::fs::File::open(rows)?).lines() {
                let line = line?;
                let v: serde_json::Value = serde_json::from_str(&line)?;
                if let Some(hi) = v.get("window_end").and_then(|h| h.as_u64()) {
                    buf.window_end(hi);
                    continue;
                }
                let row: miner::Row = serde_json::from_value(v)?;
                for j in buf.push(row) {
                    writeln!(out, "{j}")?;
                }
            }
            eprintln!("{}", json!({"stats": buf.stats, "open": buf.open_count()}));
        }
        Cmd::Snapshot { table, state } => snapshot(&cli, table, state)?,
        Cmd::Mine {
            from,
            state_in,
            state,
            until,
            window,
            fetch_array,
            poll_ms,
            owners,
            dump_rows,
            stats,
            quiet,
        } => {
            let pos = match (from, state_in) {
                (Some(f), _) => txbuf::Position {
                    resume_scn: *f,
                    ..Default::default()
                },
                (None, Some(p)) => serde_json::from_slice(
                    &std::fs::read(p).with_context(|| format!("read {p:?}"))?,
                )?,
                (None, None) => anyhow::bail!("--from or --resume is required"),
            };
            let c = mine_config(&cli, *window, *fetch_array, *poll_ms, owners, *until);
            let start = pos.resume_scn;
            let mut buf = txbuf::Buffer::new(pos);
            let (tx, mut rx) = tokio::sync::mpsc::channel::<miner::Msg>(4096);
            let reader = tokio::task::spawn_blocking(move || miner::run(c, start, tx));
            let mut dump = match dump_rows {
                Some(p) => Some(std::io::BufWriter::new(std::fs::File::create(p)?)),
                None => None,
            };
            let stdout = std::io::stdout();
            let t0 = std::time::Instant::now();
            let mut windows = 0u64;
            while let Some(msg) = rx.recv().await {
                match msg {
                    miner::Msg::Row(row) => {
                        if let Some(d) = dump.as_mut() {
                            writeln!(d, "{}", serde_json::to_string(&row)?)?;
                        }
                        let lines = buf.push(row);
                        if !lines.is_empty() {
                            if !quiet {
                                let mut o = stdout.lock();
                                for j in &lines {
                                    writeln!(o, "{j}")?;
                                }
                                o.flush()?;
                            }
                            if let Some(s) = state {
                                save(s, &buf.pos)?;
                            }
                        }
                    }
                    miner::Msg::WindowEnd {
                        lo,
                        hi,
                        rows,
                        timings,
                    } => {
                        windows += 1;
                        buf.window_end(hi);
                        if let Some(d) = dump.as_mut() {
                            writeln!(d, "{}", json!({"window_end": hi}))?;
                            d.flush()?;
                        }
                        if let Some(s) = state {
                            save(s, &buf.pos)?;
                        }
                        if *stats {
                            eprintln!(
                                "{}",
                                json!({"window": [lo, hi], "rows": rows, "open_tx": buf.open_count(), "timings": timings})
                            );
                        }
                    }
                }
            }
            reader.await??;
            let secs = t0.elapsed().as_secs_f64();
            eprintln!(
                "{}",
                json!({"summary": {"seconds": secs, "windows": windows, "rows_per_sec": buf.stats.rows as f64 / secs,
                       "peak_rss_kb": peak_rss_kb(), "stats": buf.stats, "open_tx": buf.open_count(), "position": buf.pos}})
            );
        }
    }
    Ok(())
}

fn snapshot(cli: &Cli, table: &str, state: &Path) -> Result<()> {
    let c = mine_config(cli, 0, 1, 0, "APP", None);
    let root = miner::connect(&c)?;
    // The snapshot SCN, then the oldest transaction still open: mining must start at its START so
    // its rows written before the snapshot are not lost when it commits after it.
    let scn = miner::current_scn(&root)?;
    miner::flush(&root)?;
    // Asked from the PDB, not from CDB$ROOT: in the root a common user sees only the root's
    // transactions unless CONTAINER_DATA is widened, and the open transaction is silently missed
    // (recordings/snapshot-without-container-data).
    let pdb = oracle::Connection::connect(&cli.user, &cli.password, &cli.pdb_connect)?;
    let oldest: Option<String> =
        pdb.query_row_as("SELECT TO_CHAR(MIN(start_scn)) FROM v$transaction", &[])?;
    let oldest: Option<u64> = oldest.map(|s| s.parse()).transpose()?;
    let resume = oldest.map(|o| o.saturating_sub(1)).unwrap_or(scn).min(scn);
    pdb.execute(
        "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS' NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'",
        &[],
    )?;
    let (schema, name) = table.split_once('.').context("table as SCHEMA.TABLE")?;
    let sql = format!("SELECT * FROM \"{schema}\".\"{name}\" AS OF SCN TO_NUMBER(:1) ORDER BY 1");
    let rows = pdb.query(&sql, &[&scn.to_string()])?;
    let names: Vec<String> = rows
        .column_info()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    let mut n = 0;
    for r in rows {
        let r = r?;
        let mut after = serde_json::Map::new();
        for (i, k) in names.iter().enumerate() {
            let v: Option<String> = r.get(i)?;
            after.insert(
                k.clone(),
                v.map_or(serde_json::Value::Null, serde_json::Value::String),
            );
        }
        println!(
            "{}",
            json!({"op": "r", "schema": schema, "table": name, "after": after, "scn": scn.to_string()})
        );
        n += 1;
    }
    let pos = txbuf::Position {
        resume_scn: resume,
        last_commit_scn: 0,
        xids_at_last_commit: vec![],
        snapshot_scn: scn,
    };
    save(state, &pos)?;
    eprintln!(
        "{}",
        json!({"snapshot": {"scn": scn, "rows": n, "oldest_open_start_scn": oldest, "position": pos}})
    );
    Ok(())
}
