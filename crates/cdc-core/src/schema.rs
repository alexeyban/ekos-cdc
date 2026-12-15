//! Kafka Connect schemas, serialised exactly as Kafka Connect's `JsonConverter` writes them
//! (`schemas.enable=true`): key order `type`, `fields`/`items`, `optional`, `name`, `version`, `doc`,
//! `parameters`, `default`, `field`.

use serde_json::{Map, Value as Json, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Boolean,
    String,
    Bytes,
    Struct,
    Array,
}

impl Type {
    pub fn as_str(self) -> &'static str {
        match self {
            Type::Int8 => "int8",
            Type::Int16 => "int16",
            Type::Int32 => "int32",
            Type::Int64 => "int64",
            Type::Float32 => "float",
            Type::Float64 => "double",
            Type::Boolean => "boolean",
            Type::String => "string",
            Type::Bytes => "bytes",
            Type::Struct => "struct",
            Type::Array => "array",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
    pub ty: Type,
    pub optional: bool,
    pub name: Option<String>,
    pub version: Option<i32>,
    pub doc: Option<String>,
    /// Kept in insertion order: the converter writes them in the order the schema builder added them.
    pub parameters: Vec<(String, String)>,
    pub default: Option<Json>,
    pub fields: Vec<Field>,
    pub items: Option<Box<Schema>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub schema: Schema,
}

impl Schema {
    pub fn new(ty: Type) -> Self {
        Schema {
            ty,
            optional: false,
            name: None,
            version: None,
            doc: None,
            parameters: vec![],
            default: None,
            fields: vec![],
            items: None,
        }
    }
    pub fn optional(mut self, yes: bool) -> Self {
        self.optional = yes;
        self
    }
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
    pub fn version(mut self, v: i32) -> Self {
        self.version = Some(v);
        self
    }
    pub fn doc(mut self, d: impl Into<String>) -> Self {
        self.doc = Some(d.into());
        self
    }
    pub fn param(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.parameters.push((k.into(), v.into()));
        self
    }
    pub fn default_value(mut self, v: Json) -> Self {
        self.default = Some(v);
        self
    }
    pub fn field(mut self, name: impl Into<String>, schema: Schema) -> Self {
        self.fields.push(Field {
            name: name.into(),
            schema,
        });
        self
    }
    pub fn strct() -> Self {
        Schema::new(Type::Struct)
    }

    /// The `JsonConverter` form; `field` is set when the schema is a struct member.
    pub fn to_json(&self, field: Option<&str>) -> Json {
        let mut m = Map::new();
        m.insert("type".into(), json!(self.ty.as_str()));
        if self.ty == Type::Struct {
            m.insert(
                "fields".into(),
                Json::Array(
                    self.fields
                        .iter()
                        .map(|f| f.schema.to_json(Some(&f.name)))
                        .collect(),
                ),
            );
        }
        if let Some(items) = &self.items {
            m.insert("items".into(), items.to_json(None));
        }
        m.insert("optional".into(), json!(self.optional));
        if let Some(n) = &self.name {
            m.insert("name".into(), json!(n));
        }
        if let Some(v) = self.version {
            m.insert("version".into(), json!(v));
        }
        if let Some(d) = &self.doc {
            m.insert("doc".into(), json!(d));
        }
        if !self.parameters.is_empty() {
            let p: Map<String, Json> = self
                .parameters
                .iter()
                .map(|(k, v)| (k.clone(), json!(v)))
                .collect();
            m.insert("parameters".into(), Json::Object(p));
        }
        if let Some(d) = &self.default {
            m.insert("default".into(), d.clone());
        }
        if let Some(f) = field {
            m.insert("field".into(), json!(f));
        }
        Json::Object(m)
    }
}

/// `{"schema": …, "payload": …}` or the bare payload, per `schemas.enable`.
pub fn with_schema(schema: &Schema, payload: Json, schemas_enable: bool) -> Json {
    if schemas_enable {
        json!({"schema": schema.to_json(None), "payload": payload})
    } else {
        payload
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_field_layout_matches_the_converter() {
        let s = Schema::new(Type::Bytes)
            .optional(true)
            .named("org.apache.kafka.connect.data.Decimal")
            .version(1)
            .param("scale", "2")
            .param("connect.decimal.precision", "12");
        assert_eq!(
            s.to_json(Some("TOTAL")).to_string(),
            r#"{"type":"bytes","optional":true,"name":"org.apache.kafka.connect.data.Decimal","version":1,"parameters":{"scale":"2","connect.decimal.precision":"12"},"field":"TOTAL"}"#
        );
    }

    #[test]
    fn struct_with_doc_and_enum_default() {
        let s = Schema::strct()
            .field("scale", Schema::new(Type::Int32))
            .field("value", Schema::new(Type::Bytes))
            .optional(true)
            .named("io.debezium.data.VariableScaleDecimal")
            .version(1)
            .doc("Variable scaled decimal");
        assert_eq!(
            s.to_json(Some("N")).to_string(),
            r#"{"type":"struct","fields":[{"type":"int32","optional":false,"field":"scale"},{"type":"bytes","optional":false,"field":"value"}],"optional":true,"name":"io.debezium.data.VariableScaleDecimal","version":1,"doc":"Variable scaled decimal","field":"N"}"#
        );
        let e = Schema::new(Type::String)
            .optional(true)
            .named("io.debezium.data.Enum")
            .version(1)
            .param("allowed", "a,b")
            .default_value(json!("false"));
        assert_eq!(
            e.to_json(Some("snapshot")).to_string(),
            r#"{"type":"string","optional":true,"name":"io.debezium.data.Enum","version":1,"parameters":{"allowed":"a,b"},"default":"false","field":"snapshot"}"#
        );
    }
}
