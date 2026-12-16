//! Tables, change events and the Debezium envelope (RFC 0300 §Event format).

use crate::schema::{Schema, Type};
use serde_json::{Map, Value as Json, json};

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct TableId {
    /// Database (for Oracle: the PDB name, or the database name of a non-CDB).
    pub db: String,
    pub schema: String,
    pub table: String,
}

impl TableId {
    pub fn new(db: &str, schema: &str, table: &str) -> Self {
        TableId {
            db: db.into(),
            schema: schema.into(),
            table: table.into(),
        }
    }
    /// `SCHEMA.TABLE`, the form include lists match.
    pub fn schema_table(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

impl std::fmt::Display for TableId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.db, self.schema, self.table)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    /// The field schema (optional flag included).
    pub schema: Schema,
}

/// A table as the converter sees it: the columns that are emitted, in order, and the key.
#[derive(Debug, Clone, PartialEq)]
pub struct TableDef {
    pub id: TableId,
    pub columns: Vec<Column>,
    /// Key columns: the primary key, or `message.key.columns`. Empty: the record key is null.
    pub key: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Op {
    Create,
    Update,
    Delete,
    Read,
    Truncate,
}

impl Op {
    pub fn code(self) -> &'static str {
        match self {
            Op::Create => "c",
            Op::Update => "u",
            Op::Delete => "d",
            Op::Read => "r",
            Op::Truncate => "t",
        }
    }
}

/// A change ready for the envelope. `before`/`after` hold one value per column of the table def.
#[derive(Debug, Clone)]
pub struct Change {
    pub table: TableId,
    pub op: Op,
    pub before: Option<Vec<Json>>,
    pub after: Option<Vec<Json>>,
    /// The connector's `source` block, already in its schema's field order.
    pub source: Json,
}

/// A table's schemas rendered once (they are the bulk of every record).
#[derive(Debug, Clone)]
pub struct Prepared {
    pub def: TableDef,
    pub envelope_schema: Json,
    pub key_schema: Option<Json>,
    key_index: Vec<(String, usize)>,
    pub topic: String,
}

/// One record for a sink.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OutRecord {
    pub topic: String,
    pub key: Option<Json>,
    pub value: Option<Json>,
    pub headers: Vec<(String, String)>,
}

/// Builds Debezium records from changes.
#[derive(Debug, Clone)]
pub struct EnvelopeBuilder {
    pub prefix: String,
    pub schemas_enable: bool,
    pub tombstones_on_delete: bool,
    pub source_schema: Schema,
    pub connector_name: String,
    pub run_id: String,
    pub own_version: String,
    /// Topics and Connect schema names carry the database: `<prefix>.<db>.<schema>.<table>`
    /// (Debezium's SQL Server connector). Off: `<prefix>.<schema>.<table>` (Oracle).
    pub topic_includes_database: bool,
}

pub fn transaction_schema() -> Schema {
    Schema::strct()
        .field("id", Schema::new(Type::String))
        .field("total_order", Schema::new(Type::Int64))
        .field("data_collection_order", Schema::new(Type::Int64))
        .optional(true)
        .named("event.block")
        .version(1)
}

impl EnvelopeBuilder {
    pub fn topic(&self, t: &TableId) -> String {
        self.base_name(t)
    }

    fn base_name(&self, t: &TableId) -> String {
        if self.topic_includes_database {
            format!("{}.{}.{}.{}", self.prefix, t.db, t.schema, t.table)
        } else {
            format!("{}.{}.{}", self.prefix, t.schema, t.table)
        }
    }

    pub fn value_schema(&self, def: &TableDef) -> Schema {
        let mut s = Schema::strct()
            .optional(true)
            .named(format!("{}.Value", self.base_name(&def.id)));
        for c in &def.columns {
            s = s.field(&c.name, c.schema.clone());
        }
        s
    }

    pub fn key_schema(&self, def: &TableDef) -> Option<Schema> {
        if def.key.is_empty() {
            return None;
        }
        let mut s = Schema::strct().named(format!("{}.Key", self.base_name(&def.id)));
        for k in &def.key {
            let c = def.columns.iter().find(|c| &c.name == k)?;
            // The column's own schema: a nullable `message.key.columns` column stays optional in the key
            // (Debezium 3.7.1, recording `keys`); primary-key columns are NOT NULL anyway.
            s = s.field(&c.name, c.schema.clone());
        }
        Some(s)
    }

    pub fn envelope_schema(&self, def: &TableDef) -> Schema {
        let v = self.value_schema(def);
        Schema::strct()
            .field("before", v.clone())
            .field("after", v)
            .field("source", self.source_schema.clone())
            .field("transaction", transaction_schema())
            .field("op", Schema::new(Type::String))
            .field("ts_ms", Schema::new(Type::Int64).optional(true))
            .field("ts_us", Schema::new(Type::Int64).optional(true))
            .field("ts_ns", Schema::new(Type::Int64).optional(true))
            .named(format!("{}.Envelope", self.base_name(&def.id)))
            .version(2)
    }

    fn row(def: &TableDef, values: &[Json]) -> Json {
        let m: Map<String, Json> = def
            .columns
            .iter()
            .zip(values)
            .map(|(c, v)| (c.name.clone(), v.clone()))
            .collect();
        Json::Object(m)
    }

    fn key(&self, p: &Prepared, values: &[Json]) -> Option<Json> {
        let schema = p.key_schema.as_ref()?;
        let mut m = Map::new();
        for (k, i) in &p.key_index {
            m.insert(k.clone(), values[*i].clone());
        }
        Some(if self.schemas_enable {
            json!({"schema": schema, "payload": Json::Object(m)})
        } else {
            Json::Object(m)
        })
    }

    /// Renders a table's schemas once; [`EnvelopeBuilder::build_prepared`] reuses them for every event.
    pub fn prepare(&self, def: &TableDef) -> Prepared {
        let key_index = def
            .key
            .iter()
            .filter_map(|k| {
                def.columns
                    .iter()
                    .position(|c| &c.name == k)
                    .map(|i| (k.clone(), i))
            })
            .collect();
        Prepared {
            def: def.clone(),
            envelope_schema: self.envelope_schema(def).to_json(None),
            key_schema: self.key_schema(def).map(|s| s.to_json(None)),
            key_index,
            topic: self.topic(&def.id),
        }
    }

    pub fn headers(&self) -> Vec<(String, String)> {
        vec![
            (
                "__debezium.context.connectorLogicalName".into(),
                self.prefix.clone(),
            ),
            ("__debezium.context.taskId".into(), "0".into()),
            (
                "__debezium.context.connectorName".into(),
                self.connector_name.clone(),
            ),
            ("__debezium.context.runId".into(), self.run_id.clone()),
            ("ekos.cdc.version".into(), self.own_version.clone()),
        ]
    }

    /// The records for one change: the event, and after a delete its tombstone. A primary-key update
    /// becomes a delete (+ tombstone) under the old key and a create under the new one, as Debezium does.
    pub fn build(&self, def: &TableDef, ch: &Change, now: (i64, i64, i64)) -> Vec<OutRecord> {
        self.build_prepared(&self.prepare(def), ch, now)
    }

    /// [`EnvelopeBuilder::build`] with the table's schemas already rendered.
    pub fn build_prepared(
        &self,
        p: &Prepared,
        ch: &Change,
        now: (i64, i64, i64),
    ) -> Vec<OutRecord> {
        let def = &p.def;
        if ch.op == Op::Update
            && !def.key.is_empty()
            && let (Some(b), Some(a)) = (&ch.before, &ch.after)
        {
            let kb = self.key(p, b);
            let ka = self.key(p, a);
            if kb != ka {
                // The headers carry the key payload as compact JSON (`{"ID":2}`), as Debezium writes them.
                let payload_text = |k: &Option<Json>| -> String {
                    k.as_ref()
                        .map(|k| {
                            if self.schemas_enable {
                                k["payload"].to_string()
                            } else {
                                k.to_string()
                            }
                        })
                        .unwrap_or_default()
                };
                let (new_text, old_text) = (payload_text(&ka), payload_text(&kb));
                let mut out = Vec::new();
                let del = Change {
                    op: Op::Delete,
                    after: None,
                    ..ch.clone()
                };
                let mut d = self.single(p, &del, now, kb.clone());
                for r in &mut d {
                    r.headers
                        .push(("__debezium.newkey".into(), new_text.clone()));
                }
                out.extend(d);
                let cre = Change {
                    op: Op::Create,
                    before: None,
                    ..ch.clone()
                };
                let mut c = self.single(p, &cre, now, ka);
                for r in &mut c {
                    r.headers
                        .push(("__debezium.oldkey".into(), old_text.clone()));
                }
                out.extend(c);
                return out;
            }
        }
        let key_values = ch.after.as_ref().or(ch.before.as_ref());
        let key = key_values.and_then(|v| self.key(p, v));
        self.single(p, ch, now, key)
    }

    fn single(
        &self,
        p: &Prepared,
        ch: &Change,
        now: (i64, i64, i64),
        key: Option<Json>,
    ) -> Vec<OutRecord> {
        let def = &p.def;
        let payload = json!({
            "before": ch.before.as_ref().map(|v| Self::row(def, v)),
            "after": ch.after.as_ref().map(|v| Self::row(def, v)),
            "source": ch.source,
            "transaction": null,
            "op": ch.op.code(),
            "ts_ms": now.0,
            "ts_us": now.1,
            "ts_ns": now.2,
        });
        let value = if self.schemas_enable {
            json!({"schema": p.envelope_schema, "payload": payload})
        } else {
            payload
        };
        let topic = p.topic.clone();
        let mut out = vec![OutRecord {
            topic: topic.clone(),
            key: key.clone(),
            value: Some(value),
            headers: self.headers(),
        }];
        if ch.op == Op::Delete && self.tombstones_on_delete {
            out.push(OutRecord {
                topic,
                key,
                value: None,
                headers: self.headers(),
            });
        }
        out
    }
}

/// Processing time as (ms, µs, ns) since the epoch.
pub fn now() -> (i64, i64, i64) {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let ns = d.as_nanos() as i64;
    (ns / 1_000_000, ns / 1000, ns)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def() -> TableDef {
        TableDef {
            id: TableId::new("FREEPDB1", "APP", "INV"),
            columns: vec![
                Column {
                    name: "ID".into(),
                    schema: Schema::new(Type::Int64),
                },
                Column {
                    name: "NOTE".into(),
                    schema: Schema::new(Type::String).optional(true),
                },
            ],
            key: vec!["ID".into()],
        }
    }

    fn builder() -> EnvelopeBuilder {
        EnvelopeBuilder {
            prefix: "ref".into(),
            schemas_enable: true,
            tombstones_on_delete: true,
            source_schema: Schema::strct()
                .named("io.debezium.connector.oracle.Source")
                .version(1),
            connector_name: "oracle".into(),
            run_id: "r".into(),
            own_version: "0".into(),
            topic_includes_database: false,
        }
    }

    #[test]
    fn key_and_topic_follow_debezium() {
        let b = builder();
        let ch = Change {
            table: def().id,
            op: Op::Create,
            before: None,
            after: Some(vec![json!(1), json!("x")]),
            source: json!({}),
        };
        let r = b.build(&def(), &ch, (1, 2, 3));
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].topic, "ref.APP.INV");
        assert_eq!(
            r[0].key.as_ref().unwrap().to_string(),
            r#"{"schema":{"type":"struct","fields":[{"type":"int64","optional":false,"field":"ID"}],"optional":false,"name":"ref.APP.INV.Key"},"payload":{"ID":1}}"#
        );
        assert_eq!(
            r[0].value.as_ref().unwrap()["schema"]["name"],
            json!("ref.APP.INV.Envelope")
        );
    }

    #[test]
    fn sql_server_topics_and_schema_names_carry_the_database() {
        let mut b = builder();
        b.topic_includes_database = true;
        let ch = Change {
            table: def().id,
            op: Op::Create,
            before: None,
            after: Some(vec![json!(1), json!("x")]),
            source: json!({}),
        };
        let r = b.build(&def(), &ch, (1, 2, 3));
        assert_eq!(r[0].topic, "ref.FREEPDB1.APP.INV");
        assert_eq!(
            r[0].value.as_ref().unwrap()["schema"]["name"],
            json!("ref.FREEPDB1.APP.INV.Envelope")
        );
        assert_eq!(
            r[0].key.as_ref().unwrap()["schema"]["name"],
            json!("ref.FREEPDB1.APP.INV.Key")
        );
    }

    #[test]
    fn delete_adds_a_tombstone_unless_disabled() {
        let mut b = builder();
        let ch = Change {
            table: def().id,
            op: Op::Delete,
            before: Some(vec![json!(1), json!("x")]),
            after: None,
            source: json!({}),
        };
        let r = b.build(&def(), &ch, (1, 2, 3));
        assert_eq!(r.len(), 2);
        assert!(r[1].value.is_none());
        assert_eq!(r[1].key, r[0].key);
        b.tombstones_on_delete = false;
        assert_eq!(b.build(&def(), &ch, (1, 2, 3)).len(), 1);
    }

    #[test]
    fn primary_key_update_is_delete_tombstone_create() {
        let b = builder();
        let ch = Change {
            table: def().id,
            op: Op::Update,
            before: Some(vec![json!(1), json!("x")]),
            after: Some(vec![json!(2), json!("x")]),
            source: json!({}),
        };
        let r = b.build(&def(), &ch, (1, 2, 3));
        let ops: Vec<String> = r
            .iter()
            .map(|x| {
                x.value
                    .as_ref()
                    .map(|v| v["payload"]["op"].to_string())
                    .unwrap_or("tombstone".into())
            })
            .collect();
        assert_eq!(ops, vec!["\"d\"", "tombstone", "\"c\""]);
        assert!(
            r[0].headers
                .contains(&("__debezium.newkey".into(), r#"{"ID":2}"#.into()))
        );
        assert!(
            r[2].headers
                .contains(&("__debezium.oldkey".into(), r#"{"ID":1}"#.into()))
        );
    }
}
