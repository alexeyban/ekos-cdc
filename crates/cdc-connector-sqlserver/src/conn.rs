//! TDS connections through `tiberius` (pure Rust, rustls): no native client library.

use anyhow::{Context, Result};
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, Row, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

pub type Conn = Client<Compat<TcpStream>>;

/// How to reach the server (RFC 0305 §10).
#[derive(Debug, Clone)]
pub struct Endpoint {
    pub host: String,
    pub port: Option<u16>,
    pub instance: Option<String>,
    pub user: String,
    pub password: String,
    pub encrypt: bool,
    pub trust_server_certificate: bool,
    pub read_only_intent: bool,
}

impl Endpoint {
    fn config(&self, database: Option<&str>) -> Config {
        let mut c = Config::new();
        c.host(&self.host);
        if let Some(p) = self.port {
            c.port(p);
        }
        if let Some(i) = &self.instance {
            c.instance_name(i);
        }
        if let Some(db) = database {
            c.database(db);
        }
        c.application_name("ekos-cdc");
        c.authentication(AuthMethod::sql_server(&self.user, &self.password));
        c.encryption(if self.encrypt {
            EncryptionLevel::Required
        } else {
            EncryptionLevel::Off
        });
        // With `encrypt=false` TDS still encrypts the login packet; mssql-jdbc does not validate the
        // server's certificate for that (SQL Server's auto-generated one is X.509 v1, which rustls
        // rejects), so neither does ekos-cdc. With `encrypt=true` the certificate is validated unless
        // `trustServerCertificate=true`.
        if self.trust_server_certificate || !self.encrypt {
            c.trust_cert();
        }
        c.readonly(self.read_only_intent);
        c
    }

    pub async fn connect(&self, database: Option<&str>) -> Result<Conn> {
        let cfg = self.config(database);
        let tcp = if self.instance.is_some() {
            use tiberius::SqlBrowser;
            TcpStream::connect_named(&cfg).await
        } else {
            TcpStream::connect(cfg.get_addr())
                .await
                .map_err(tiberius::error::Error::from)
        }
        .with_context(|| format!("connect to {}", cfg.get_addr()))?;
        tcp.set_nodelay(true)?;
        let client = Client::connect(cfg, tcp.compat_write())
            .await
            .with_context(|| format!("log in as {} on {}", self.user, self.host))?;
        Ok(client)
    }
}

/// Whether the server ended the statement as a deadlock's victim (error 1205): its transaction is rolled
/// back, and the same work may be tried again.
pub fn is_deadlock(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<tiberius::error::Error>())
        .any(|e| e.code() == Some(1205))
}

/// All rows of the first result.
pub async fn rows(c: &mut Conn, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>> {
    c.query(sql, params)
        .await
        .with_context(|| format!("query failed: {}", short(sql)))?
        .into_first_result()
        .await
        .with_context(|| format!("query failed: {}", short(sql)))
}

pub async fn exec(c: &mut Conn, sql: &str) -> Result<()> {
    c.simple_query(sql)
        .await
        .with_context(|| format!("statement failed: {}", short(sql)))?
        .into_results()
        .await
        .with_context(|| format!("statement failed: {}", short(sql)))?;
    Ok(())
}

/// The cells of a row, owned.
pub fn cells(row: Row) -> Vec<ColumnData<'static>> {
    row.into_iter().collect()
}

fn short(sql: &str) -> String {
    let s: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    if s.len() > 300 {
        format!("{}…", &s[..300])
    } else {
        s
    }
}
