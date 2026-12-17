//! Schema-change events on the `<topic.prefix>` topic (Debezium 3.7.1's
//! `io.debezium.connector.mysql.SchemaChangeValue`; its schema is the recorded one, verbatim), and the
//! `tableChanges` description of a table as Debezium's DDL parser gives it (EKOS RFC 0306 §3).

use crate::Flavor;
use crate::types::is_expression_default;
use cdc_core::envelope::OutRecord;
use ekos_ddl_replay::{ColumnDef, TableDef};
use serde_json::{Value as Json, json};
use std::sync::OnceLock;

fn value_schema() -> &'static Json {
    static S: OnceLock<Json> = OnceLock::new();
    S.get_or_init(|| {
        serde_json::from_str(include_str!("schema_change_value.json"))
            .expect("bundled schema is JSON")
    })
}

fn key_schema(connector: &str) -> Json {
    json!({"type": "struct", "fields": [{"type": "string", "optional": false, "field": "databaseName"}],
           "optional": false, "name": format!("io.debezium.connector.{connector}.SchemaChangeKey"), "version": 1})
}

/// The JDBC type code Debezium gives a MySQL type.
fn jdbc_type(c: &ColumnDef) -> i32 {
    match c.data_type.as_str() {
        "tinyint" => -6,
        "smallint" => 5,
        "mediumint" | "int" | "integer" | "year" => 4,
        "bigint" => -5,
        "decimal" | "numeric" | "dec" | "fixed" => 3,
        "float" => 6,
        "double" | "real" => 8,
        "bit" => -7,
        "char" | "enum" | "set" => 1,
        "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => 12,
        "binary" => -2,
        "varbinary" => -3,
        "tinyblob" | "blob" | "mediumblob" | "longblob" => 2004,
        "date" => 91,
        "time" => 92,
        "datetime" => 93,
        "timestamp" => 2014,
        "json" => 1111,
        _ => 1111,
    }
}

fn type_name(c: &ColumnDef) -> String {
    let mut t = c.data_type.to_ascii_uppercase();
    if c.unsigned {
        t.push_str(" UNSIGNED");
    }
    if c.zerofill {
        t.push_str(" ZEROFILL");
    }
    t
}

/// `length`: characters or bytes for strings, bits for `BIT`, precision for `DECIMAL`, fractional digits
/// for times when there are any, the display width only for `TINYINT(1)`; `ENUM` is 1 and `SET` the
/// length of all its values joined.
fn length(c: &ColumnDef, flavor: Flavor) -> Option<u64> {
    match c.data_type.as_str() {
        // MariaDB writes every integer's display width (`int(11)`), and Debezium reports it as written.
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year"
            if flavor == Flavor::MariaDb =>
        {
            c.display_width
        }
        "decimal" | "numeric" | "dec" | "fixed" => c.precision.map(u64::from),
        "time" | "datetime" | "timestamp" => c.fsp.filter(|f| *f > 0).map(u64::from),
        "enum" => Some(1),
        "set" => Some(
            c.values
                .iter()
                .map(|v| v.chars().count() as u64)
                .sum::<u64>()
                + c.values.len().saturating_sub(1) as u64,
        ),
        "tinyint" => c.length.filter(|l| *l == 1),
        "char" | "varchar" | "binary" | "varbinary" | "bit" => c.length,
        _ => None,
    }
}

fn default_expression(c: &ColumnDef) -> Option<String> {
    let d = c.default.as_deref()?;
    if let Some(bits) = d
        .strip_prefix("b'")
        .or_else(|| d.strip_prefix("B'"))
        .and_then(|r| r.strip_suffix('\''))
    {
        return Some(bits.to_string());
    }
    if is_expression_default(d) {
        // Debezium's parser gives CURRENT_TIMESTAMP on a temporal column as the epoch.
        return match c.data_type.as_str() {
            "timestamp" | "datetime" if d.to_ascii_uppercase().starts_with("CURRENT_TIMESTAMP") => {
                Some("1970-01-01 00:00:00".into())
            }
            _ if d.eq_ignore_ascii_case("NULL") => None,
            _ => Some(d.to_string()),
        };
    }
    Some(d.to_string())
}

pub fn column_json(c: &ColumnDef, position: usize, flavor: Flavor) -> Json {
    let enum_values = matches!(c.data_type.as_str(), "enum" | "set").then(|| {
        c.values
            .iter()
            .map(|v| format!("'{}'", v.replace('\'', "''")))
            .collect::<Vec<_>>()
    });
    let name = type_name(c);
    json!({
        "name": c.name, "jdbcType": jdbc_type(c), "nativeType": null, "typeName": name,
        "typeExpression": name,
        "charsetName": if c.is_character() { c.charset.clone() } else { None },
        "length": length(c, flavor),
        "scale": if matches!(c.data_type.as_str(), "decimal" | "numeric" | "dec" | "fixed") { c.scale } else { None },
        "position": position, "optional": c.nullable, "autoIncremented": c.auto_increment,
        "generated": c.generated.is_some(), "comment": null,
        "defaultValueExpression": default_expression(c), "enumValues": enum_values
    })
}

pub fn table_json(t: &TableDef, flavor: Flavor) -> Json {
    let columns: Vec<Json> = t
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| column_json(c, i + 1, flavor))
        .collect();
    json!({"defaultCharsetName": t.charset, "primaryKeyColumnNames": t.primary_key,
           "columns": columns, "comment": null})
}

/// `"db"."table"`.
pub fn quoted_id(db: &str, table: &str) -> String {
    format!("\"{db}\".\"{table}\"")
}

/// One `tableChanges` entry: `CREATE`, `ALTER` (with the table) or `DROP` (without).
pub fn change(kind: &str, db: &str, table: &str, def: Option<&TableDef>, flavor: Flavor) -> Json {
    json!({"type": kind, "id": quoted_id(db, table), "table": def.map(|t| table_json(t, flavor))})
}

/// One schema-change record.
#[allow(clippy::too_many_arguments)]
pub fn record(
    prefix: &str,
    connector: &str,
    database: &str,
    ddl: &str,
    changes: Vec<Json>,
    source: Json,
    ts_ms: i64,
    headers: Vec<(String, String)>,
    schemas_enable: bool,
) -> OutRecord {
    let payload = json!({
        "source": source,
        "ts_ms": ts_ms,
        "databaseName": database,
        "schemaName": null,
        "ddl": ddl,
        "tableChanges": changes,
    });
    let key_payload = json!({"databaseName": database});
    let (key, value) = if schemas_enable {
        let mut schema = value_schema().clone();
        if connector != "mysql" {
            schema["name"] = json!(format!(
                "io.debezium.connector.{connector}.SchemaChangeValue"
            ));
            schema["fields"][0]["name"] =
                json!(format!("io.debezium.connector.{connector}.Source"));
        }
        (
            json!({"schema": key_schema(connector), "payload": key_payload}),
            json!({"schema": schema, "payload": payload}),
        )
    } else {
        (key_payload, payload)
    };
    OutRecord {
        topic: prefix.to_string(),
        key: Some(key),
        value: Some(value),
        headers,
    }
}
