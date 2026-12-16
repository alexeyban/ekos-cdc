//! Schema-change events on the `<topic.prefix>` topic (Debezium 3.7.1's
//! `io.debezium.connector.sqlserver.SchemaChangeValue`; its schema is the recorded one, verbatim).
//! SQL Server CDC records no DDL text, so `ddl` is null, as with Debezium.

use crate::catalog::SqlTable;
use cdc_core::envelope::OutRecord;
use serde_json::{Value as Json, json};
use std::sync::OnceLock;

fn value_schema() -> &'static Json {
    static S: OnceLock<Json> = OnceLock::new();
    S.get_or_init(|| {
        serde_json::from_str(include_str!("schema_change_value.json"))
            .expect("bundled schema is JSON")
    })
}

fn key_schema() -> Json {
    json!({"type": "struct", "fields": [{"type": "string", "optional": false, "field": "databaseName"}],
           "optional": false, "name": "io.debezium.connector.sqlserver.SchemaChangeKey", "version": 1})
}

pub fn table_json(t: &SqlTable) -> Json {
    let columns: Vec<Json> = t
        .columns
        .iter()
        .map(|c| {
            let (jdbc, name, length, scale) = c.jdbc();
            json!({
                "name": c.name, "jdbcType": jdbc, "nativeType": null, "typeName": name, "typeExpression": name,
                "charsetName": null, "length": length, "scale": scale, "position": c.position,
                "optional": c.nullable, "autoIncremented": c.identity, "generated": c.computed,
                "comment": null, "defaultValueExpression": c.default, "enumValues": null
            })
        })
        .collect();
    json!({"defaultCharsetName": null, "primaryKeyColumnNames": t.primary_key, "columns": columns, "comment": null})
}

/// `"db"."schema"."table"`.
pub fn quoted_id(t: &SqlTable) -> String {
    format!("\"{}\".\"{}\".\"{}\"", t.id.db, t.id.schema, t.id.table)
}

/// One schema-change record: `change` is `CREATE` or `ALTER`. `ddl`: null in the snapshot, `N/A` while
/// streaming (Debezium's `SqlServerSchemaChangeEventEmitter`; CDC records no DDL text).
#[allow(clippy::too_many_arguments)]
pub fn record(
    prefix: &str,
    t: &SqlTable,
    change: &str,
    ddl: Option<&str>,
    source: Json,
    ts_ms: i64,
    headers: Vec<(String, String)>,
    schemas_enable: bool,
) -> OutRecord {
    let payload = json!({
        "source": source,
        "ts_ms": ts_ms,
        "databaseName": t.id.db,
        "schemaName": t.id.schema,
        "ddl": ddl,
        "tableChanges": [{"type": change, "id": quoted_id(t), "table": table_json(t)}],
    });
    let key_payload = json!({"databaseName": t.id.db});
    let (key, value) = if schemas_enable {
        (
            json!({"schema": key_schema(), "payload": key_payload}),
            json!({"schema": value_schema(), "payload": payload}),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlColumn;
    use cdc_core::envelope::TableId;

    #[test]
    fn table_description_matches_the_recording() {
        // The spike's first two columns: `id int PRIMARY KEY`, `ti tinyint`.
        let col = |n: &str, t: &str, len: i32, p: u8, null: bool, pos: i32| SqlColumn {
            name: n.into(),
            type_name: t.into(),
            max_length: len,
            precision: p,
            scale: 0,
            nullable: null,
            position: pos,
            default: None,
            default_parsed: None,
            identity: false,
            computed: false,
            alias: None,
        };
        let t = SqlTable {
            id: TableId::new("conf", "app", "spike"),
            columns: vec![
                col("id", "int", 4, 10, false, 1),
                col("ti", "tinyint", 1, 3, true, 2),
            ],
            primary_key: vec!["id".into()],
        };
        assert_eq!(
            table_json(&t).to_string(),
            r#"{"defaultCharsetName":null,"primaryKeyColumnNames":["id"],"columns":[{"name":"id","jdbcType":4,"nativeType":null,"typeName":"int","typeExpression":"int","charsetName":null,"length":10,"scale":0,"position":1,"optional":false,"autoIncremented":false,"generated":false,"comment":null,"defaultValueExpression":null,"enumValues":null},{"name":"ti","jdbcType":-6,"nativeType":null,"typeName":"tinyint","typeExpression":"tinyint","charsetName":null,"length":3,"scale":0,"position":2,"optional":true,"autoIncremented":false,"generated":false,"comment":null,"defaultValueExpression":null,"enumValues":null}],"comment":null}"#
        );
        assert_eq!(quoted_id(&t), r#""conf"."app"."spike""#);
        assert_eq!(
            value_schema()["name"],
            json!("io.debezium.connector.sqlserver.SchemaChangeValue")
        );
    }
}
