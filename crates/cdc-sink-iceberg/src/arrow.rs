//! Rows → one Arrow record batch in the table's current Iceberg schema (RFC 0303 §3).

use crate::Row;
use crate::convert::{Cell, Value, convert, decode};
use anyhow::{Context, Result, anyhow, bail};
use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Decimal128Builder, FixedSizeBinaryBuilder, Float32Builder,
    Float64Builder, Int32Builder, Int64Builder, LargeBinaryBuilder, StringBuilder,
    Time64MicrosecondBuilder, TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use iceberg::spec::{PrimitiveType, Schema, Type};
use std::sync::Arc;

/// The cell of column `name` (lower case) for one row.
fn cell(row: &Row, name: &str, ty: &PrimitiveType, placeholder: &str) -> Result<Cell> {
    let v = match name {
        "_ekos_loaded_at" => Value::Instant(row.loaded_at),
        "_ekos_run_id" => Value::Text(row.run_id.clone()),
        "_ekos_source_lsn" => Value::Text(row.lsn.clone()),
        "_ekos_op" => Value::Text(row.op.to_string()),
        _ => match row.fields.index.get(name) {
            None => Value::Null,
            Some(i) => {
                let f = &row.fields.list[*i];
                match decode(&row.values[*i], &f.ty, placeholder)
                    .with_context(|| format!("column {name}"))?
                {
                    Some(v) => v,
                    // A LOB the change did not carry: unknown, not empty (RFC 0303 §3).
                    None => Value::Null,
                }
            }
        },
    };
    convert(&v, ty).with_context(|| format!("column {name}"))
}

macro_rules! build {
    ($builder:expr, $cells:expr, $pat:pat => $val:expr) => {{
        let mut b = $builder;
        for c in $cells {
            match c {
                Cell::Null => b.append_null(),
                $pat => b.append_value($val),
                other => bail!("internal: {other:?} for {}", stringify!($builder)),
            }
        }
        Arc::new(b.finish()) as ArrayRef
    }};
}

pub fn batch(schema: &Schema, rows: &[Row], placeholder: &str) -> Result<RecordBatch> {
    let arrow_schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(schema)?);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());
    for (field, af) in schema
        .as_struct()
        .fields()
        .iter()
        .zip(arrow_schema.fields().iter())
    {
        let Type::Primitive(ty) = field.field_type.as_ref() else {
            bail!(
                "column {}: nested types are not written by ekos-cdc",
                field.name
            );
        };
        let name = field.name.to_lowercase();
        let mut cells = Vec::with_capacity(rows.len());
        for r in rows {
            let c = cell(r, &name, ty, placeholder)?;
            if field.required && c == Cell::Null {
                bail!("column {name} is required and the event has no value for it");
            }
            cells.push(c);
        }
        let n = cells.len();
        let col: ArrayRef = match af.data_type() {
            DataType::Boolean => {
                build!(BooleanBuilder::with_capacity(n), cells, Cell::Bool(v) => v)
            }
            DataType::Int32 => build!(Int32Builder::with_capacity(n), cells, Cell::I32(v) => v),
            DataType::Date32 => build!(Date32Builder::with_capacity(n), cells, Cell::I32(v) => v),
            DataType::Int64 => build!(Int64Builder::with_capacity(n), cells, Cell::I64(v) => v),
            DataType::Float32 => build!(Float32Builder::with_capacity(n), cells, Cell::F32(v) => v),
            DataType::Float64 => build!(Float64Builder::with_capacity(n), cells, Cell::F64(v) => v),
            DataType::Decimal128(p, s) => {
                let mut b = Decimal128Builder::with_capacity(n)
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| anyhow!("{name}: {e}"))?;
                for c in cells {
                    match c {
                        Cell::Null => b.append_null(),
                        Cell::Decimal(v) => b.append_value(v),
                        other => bail!("internal: {other:?} for a decimal"),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                build!(Time64MicrosecondBuilder::with_capacity(n), cells, Cell::I64(v) => v)
            }
            DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                let b = TimestampMicrosecondBuilder::with_capacity(n).with_timezone_opt(tz.clone());
                build!(b, cells, Cell::I64(v) => v)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                let b = TimestampNanosecondBuilder::with_capacity(n).with_timezone_opt(tz.clone());
                build!(b, cells, Cell::I64(v) => v)
            }
            DataType::Utf8 => {
                build!(StringBuilder::with_capacity(n, n * 16), cells, Cell::Text(v) => v)
            }
            DataType::LargeBinary => {
                build!(LargeBinaryBuilder::with_capacity(n, n * 16), cells, Cell::Bytes(v) => v)
            }
            DataType::FixedSizeBinary(len) => {
                let mut b = FixedSizeBinaryBuilder::with_capacity(n, *len);
                for c in cells {
                    match c {
                        Cell::Null => b.append_null(),
                        Cell::Uuid(u) => b.append_value(u.to_be_bytes())?,
                        Cell::Bytes(v) => b.append_value(v)?,
                        other => bail!("internal: {other:?} for fixed binary"),
                    }
                }
                Arc::new(b.finish())
            }
            other => bail!("column {name}: Arrow type {other} is not written by ekos-cdc"),
        };
        cols.push(col);
    }
    Ok(RecordBatch::try_new(arrow_schema, cols)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Fields;
    use iceberg::spec::NestedField;
    use serde_json::json;

    #[test]
    fn rows_fill_every_column_with_nulls_for_missing_ones() {
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 0,
                    }),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "name",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "gone",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "_ekos_loaded_at",
                    Type::Primitive(PrimitiveType::Timestamptz),
                )),
                Arc::new(NestedField::optional(
                    5,
                    "_ekos_op",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        let fields = Arc::new(
            Fields::of(&json!({"fields": [
                {"field": "ID", "type": "int32"},
                {"field": "NAME", "type": "string", "optional": true}
            ]}))
            .unwrap(),
        );
        let row = |id: i64, op: &'static str| Row {
            fields: fields.clone(),
            values: vec![json!(id), json!("__u")],
            op,
            lsn: "1".into(),
            loaded_at: 7,
            run_id: "r".into(),
        };
        let b = batch(&schema, &[row(1, "upsert"), row(2, "delete")], "__u").unwrap();
        assert_eq!(b.num_rows(), 2);
        assert_eq!(b.num_columns(), 5);
        assert_eq!(b.column(1).null_count(), 2); // the placeholder is not a value
        assert_eq!(b.column(2).null_count(), 2);
        let ops = b
            .column(4)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(ops.value(1), "delete");
    }
}
