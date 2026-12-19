//! One source table's rows, with the connector that `connector.class` names (EKOS RFC 0308 §6).
//!
//! The configuration is ekos-cdc's own (`database.hostname`, `database.user`, …), so a scheduled load and
//! change capture are set up alike. Nothing is created or changed at the source: no slot, publication or
//! signal. Values are in the connector's default Debezium representation unless the configuration asks for
//! another.

use anyhow::{Result, bail};
use cdc_core::config::Config;
use cdc_core::read::{ReadRequest, RowSink};

pub use cdc_core::read;

/// Reads the table into `sink` and returns the number of rows. Blocking, and it starts its own runtime
/// where a driver needs one: call it from a thread that runs no async tasks.
pub fn read(config: &Config, req: &ReadRequest, sink: &mut dyn RowSink) -> Result<u64> {
    let mut c = config.clone();
    // What change capture needs and a read does not.
    for (k, v) in [
        ("topic.prefix", "read"),
        ("plugin.name", "pgoutput"),
        ("database.server.id", "1"),
    ] {
        if c.get(k)?.is_none() {
            c.set(k, v);
        }
    }
    let class = c.require("connector.class")?;
    match class.as_str() {
        "io.debezium.connector.oracle.OracleConnector" => {
            let cfg = cdc_connector_oracle::OracleConfig::from_config(&c)?;
            cdc_connector_oracle::read::read(&cfg, req, sink)
        }
        cdc_connector_mysql::CONNECTOR_CLASS | cdc_connector_mysql::MARIADB_CONNECTOR_CLASS => {
            let cfg = cdc_connector_mysql::MySqlConfig::from_config(&c)?;
            cdc_connector_mysql::read::read(&cfg, req, sink)
        }
        cdc_connector_sqlserver::CONNECTOR_CLASS => {
            let cfg = cdc_connector_sqlserver::SqlServerConfig::from_config(&c)?;
            runtime()?.block_on(cdc_connector_sqlserver::read::read(&cfg, req, sink))
        }
        cdc_connector_postgres::CONNECTOR_CLASS => {
            let cfg = cdc_connector_postgres::PostgresConfig::from_config(&c)?;
            runtime()?.block_on(cdc_connector_postgres::read::read(&cfg, req, sink))
        }
        other => bail!("connector.class `{other}` is not one ekos-cdc reads"),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}
