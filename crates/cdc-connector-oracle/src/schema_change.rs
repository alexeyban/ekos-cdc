//! Schema-change events on the `<topic.prefix>` topic (Debezium 3.7.1's
//! `io.debezium.connector.oracle.SchemaChangeValue`; its schema is the recorded one, verbatim).

use crate::catalog::{OraColumn, OraTable};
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
           "optional": false, "name": "io.debezium.connector.oracle.SchemaChangeKey", "version": 1})
}

/// JDBC type code, type name, length and scale as Debezium's `tableChanges` describe a column.
fn describe(c: &OraColumn) -> (i32, String, Option<i64>, Option<i64>) {
    let p = c.precision.map(|x| x as i64);
    let s = c.scale.map(|x| x as i64);
    match c.base_type().as_str() {
        "NUMBER" => (2, "NUMBER".into(), Some(p.unwrap_or(0)), s),
        "FLOAT" => (6, "FLOAT".into(), p, None),
        "BINARY_FLOAT" => (100, "BINARY_FLOAT".into(), Some(c.length as i64), None),
        "BINARY_DOUBLE" => (101, "BINARY_DOUBLE".into(), Some(c.length as i64), None),
        "DATE" => (93, "DATE".into(), None, None),
        "TIMESTAMP" => (93, c.data_type.clone(), Some(s.unwrap_or(6)), None),
        "TIMESTAMP WITH TIME ZONE" => (-101, c.data_type.clone(), Some(c.length as i64), s),
        "TIMESTAMP WITH LOCAL TIME ZONE" => (-102, c.data_type.clone(), Some(c.length as i64), s),
        "INTERVAL YEAR TO MONTH" => (-103, c.data_type.clone(), p, s),
        "INTERVAL DAY TO SECOND" => (-104, c.data_type.clone(), p, s),
        "CHAR" => (1, "CHAR".into(), Some(c.char_length as i64), None),
        "VARCHAR2" => (12, "VARCHAR2".into(), Some(c.char_length as i64), None),
        "NCHAR" => (-15, "NCHAR".into(), Some(c.char_length as i64), None),
        "NVARCHAR2" => (-9, "NVARCHAR2".into(), Some(c.char_length as i64), None),
        "RAW" => (-3, "RAW".into(), Some(c.length as i64), None),
        "CLOB" => (2005, "CLOB".into(), Some(c.length as i64), None),
        "NCLOB" => (2011, "NCLOB".into(), Some(c.length as i64), None),
        "BLOB" => (2004, "BLOB".into(), Some(c.length as i64), None),
        other => (1111, other.to_string(), Some(c.length as i64), s),
    }
}

pub fn table_json(t: &OraTable) -> Json {
    let columns: Vec<Json> = t
        .columns
        .iter()
        .map(|c| {
            let (jdbc, name, length, scale) = describe(c);
            json!({
                "name": c.name, "jdbcType": jdbc, "nativeType": null, "typeName": name, "typeExpression": name,
                "charsetName": null, "length": length, "scale": scale, "position": c.position,
                "optional": c.nullable && !t.primary_key.contains(&c.name), "autoIncremented": false, "generated": false,
                "comment": null, "defaultValueExpression": c.default, "enumValues": null
            })
        })
        .collect();
    json!({"defaultCharsetName": null, "primaryKeyColumnNames": t.primary_key, "columns": columns, "comment": null})
}

/// What one schema-change event says.
pub struct Event<'a> {
    pub prefix: &'a str,
    pub db: &'a str,
    pub schema_name: &'a str,
    /// `"DB"."SCHEMA"."TABLE"`.
    pub id_text: &'a str,
    /// `CREATE`, `ALTER` or `DROP`.
    pub change: &'a str,
    pub table: Option<&'a OraTable>,
    pub ddl: &'a str,
    pub source: Json,
    pub ts_ms: i64,
}

/// One schema-change record.
pub fn record(e: Event<'_>, headers: Vec<(String, String)>, schemas_enable: bool) -> OutRecord {
    let Event {
        prefix,
        db,
        schema_name,
        id_text,
        change,
        table,
        ddl,
        source,
        ts_ms,
    } = e;
    let payload = json!({
        "source": source,
        "ts_ms": ts_ms,
        "databaseName": db,
        "schemaName": schema_name,
        "ddl": ddl,
        "tableChanges": [{"type": change, "id": id_text, "table": table.map(table_json)}],
    });
    let key_payload = json!({"databaseName": db});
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
    use cdc_core::envelope::TableId;

    #[test]
    fn column_description_matches_the_recording() {
        // conformance/golden/…/ddl-add-column: "ID" NUMBER(10,0) primary key, "A" VARCHAR2(20).
        let t = OraTable {
            id: TableId::new("FREEPDB1", "APP", "DDL1"),
            columns: vec![
                OraColumn {
                    name: "ID".into(),
                    data_type: "NUMBER".into(),
                    length: 22,
                    precision: Some(10),
                    scale: Some(0),
                    char_length: 0,
                    nullable: false,
                    position: 1,
                    default: None,
                },
                OraColumn {
                    name: "A".into(),
                    data_type: "VARCHAR2".into(),
                    length: 20,
                    precision: None,
                    scale: None,
                    char_length: 20,
                    nullable: true,
                    position: 2,
                    default: None,
                },
            ],
            primary_key: vec!["ID".into()],
        };
        assert_eq!(
            table_json(&t).to_string(),
            r#"{"defaultCharsetName":null,"primaryKeyColumnNames":["ID"],"columns":[{"name":"ID","jdbcType":2,"nativeType":null,"typeName":"NUMBER","typeExpression":"NUMBER","charsetName":null,"length":10,"scale":0,"position":1,"optional":false,"autoIncremented":false,"generated":false,"comment":null,"defaultValueExpression":null,"enumValues":null},{"name":"A","jdbcType":12,"nativeType":null,"typeName":"VARCHAR2","typeExpression":"VARCHAR2","charsetName":null,"length":20,"scale":null,"position":2,"optional":true,"autoIncremented":false,"generated":false,"comment":null,"defaultValueExpression":null,"enumValues":null}],"comment":null}"#
        );
        assert_eq!(
            value_schema()["name"],
            json!("io.debezium.connector.oracle.SchemaChangeValue")
        );
    }
}
