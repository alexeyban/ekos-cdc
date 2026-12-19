//! ekos-cdc's connector-independent model (RFC 0300): Kafka Connect schemas in the JSON converter's
//! layout, the Debezium envelope and key, Debezium logical types, configuration with Debezium's keys,
//! and include/exclude filters. Connectors build [`envelope::TableDef`]s and [`envelope::Change`]s;
//! everything after that is shared.

pub mod config;
pub mod envelope;
pub mod filters;
pub mod logical;
pub mod read;
pub mod schema;

/// The Debezium release whose output ekos-cdc matches (RFC 0300). `source.version` reports it.
pub const DEBEZIUM_VERSION: &str = "3.7.1.Final";

/// ekos-cdc's own version, sent in the `ekos.cdc.version` header.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
