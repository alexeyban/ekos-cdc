//! Rows → one Arrow record batch in the table's current Iceberg schema (RFC 0303 §3).

use crate::Row;
use crate::convert::{Cell, Value, convert, convert_list, decode};
use anyhow::{Context, Result, anyhow, bail};
use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, FixedSizeBinaryBuilder,
    Float32Builder, Float64Builder, Int32Builder, Int64Builder, LargeBinaryBuilder, ListBuilder,
    StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
    TimestampNanosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use iceberg::spec::{PrimitiveType, Schema, Type};
use std::sync::Arc;

/// The source value of column `name` (lower case) for one row.
fn value(row: &Row, name: &str, placeholder: &str) -> Result<Value> {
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
    Ok(v)
}

/// The cell of column `name` (lower case) for one row.
fn cell(row: &Row, name: &str, ty: &PrimitiveType, placeholder: &str) -> Result<Cell> {
    convert(&value(row, name, placeholder)?, ty).with_context(|| format!("column {name}"))
}

/// One element into a list's value builder (EKOS RFC 0307: PostgreSQL arrays).
fn append_element(b: &mut dyn ArrayBuilder, c: &Cell) -> Result<()> {
    macro_rules! put {
        ($t:ty, $pat:pat => $v:expr) => {{
            let b = b
                .as_any_mut()
                .downcast_mut::<$t>()
                .ok_or_else(|| anyhow!("internal: list element builder"))?;
            match c {
                Cell::Null => b.append_null(),
                $pat => b.append_value($v),
                other => bail!("internal: {other:?} for a list element"),
            }
        }};
    }
    match b.as_any().type_id() {
        t if t == std::any::TypeId::of::<StringBuilder>() => {
            put!(StringBuilder, Cell::Text(v) => v)
        }
        t if t == std::any::TypeId::of::<Int32Builder>() => put!(Int32Builder, Cell::I32(v) => *v),
        t if t == std::any::TypeId::of::<Int64Builder>() => put!(Int64Builder, Cell::I64(v) => *v),
        t if t == std::any::TypeId::of::<Float32Builder>() => {
            put!(Float32Builder, Cell::F32(v) => *v)
        }
        t if t == std::any::TypeId::of::<Float64Builder>() => {
            put!(Float64Builder, Cell::F64(v) => *v)
        }
        t if t == std::any::TypeId::of::<BooleanBuilder>() => {
            put!(BooleanBuilder, Cell::Bool(v) => *v)
        }
        t if t == std::any::TypeId::of::<Decimal128Builder>() => {
            put!(Decimal128Builder, Cell::Decimal(v) => *v)
        }
        _ => bail!("internal: unsupported list element builder"),
    }
    Ok(())
}

/// A list column: Arrow's list over a builder of the element type, the element field taken from
/// the table's own Arrow schema (it carries Iceberg's field id).
fn list_column(
    name: &str,
    element: &arrow_schema::FieldRef,
    item: &PrimitiveType,
    rows: &[Row],
    placeholder: &str,
) -> Result<ArrayRef> {
    let n = rows.len();
    let values: Box<dyn ArrayBuilder> = match element.data_type() {
        DataType::Utf8 => Box::new(StringBuilder::with_capacity(n, n * 16)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(n)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(n)),
        DataType::Float32 => Box::new(Float32Builder::with_capacity(n)),
        DataType::Float64 => Box::new(Float64Builder::with_capacity(n)),
        DataType::Boolean => Box::new(BooleanBuilder::with_capacity(n)),
        DataType::Decimal128(p, s) => Box::new(
            Decimal128Builder::with_capacity(n)
                .with_precision_and_scale(*p, *s)
                .map_err(|e| anyhow!("{name}: {e}"))?,
        ),
        other => bail!("column {name}: lists of {other} are not written by ekos-cdc"),
    };
    let mut b = ListBuilder::new(values).with_field(element.clone());
    for r in rows {
        let v = value(r, name, placeholder)?;
        match convert_list(&v, item).with_context(|| format!("column {name}"))? {
            Cell::Null => b.append_null(),
            Cell::List(items) => {
                for i in &items {
                    append_element(b.values().as_mut(), i)?;
                }
                b.append(true);
            }
            other => bail!("internal: {other:?} for a list"),
        }
    }
    Ok(Arc::new(b.finish()))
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
        let name = field.name.to_lowercase();
        let ty = match field.field_type.as_ref() {
            Type::Primitive(ty) => ty,
            // EKOS RFC 0307: a list of primitive elements (PostgreSQL's arrays in bronze).
            Type::List(l) => {
                let (Type::Primitive(item), DataType::List(element)) =
                    (l.element_field.field_type.as_ref(), af.data_type())
                else {
                    bail!(
                        "column {}: nested lists are not written by ekos-cdc",
                        field.name
                    );
                };
                cols.push(list_column(&name, element, item, rows, placeholder)?);
                continue;
            }
            _ => bail!(
                "column {}: structs and maps are not written by ekos-cdc",
                field.name
            ),
        };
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

    /// EKOS RFC 0307: a PostgreSQL `text[]` lands in a bronze `list<string>` column, nulls kept.
    #[test]
    fn arrays_land_in_list_columns() {
        use arrow_array::Array;
        use iceberg::spec::ListType;
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "tags",
                    Type::List(ListType::new(Arc::new(NestedField::list_element(
                        3,
                        Type::Primitive(PrimitiveType::String),
                        false,
                    )))),
                )),
            ])
            .build()
            .unwrap();
        let fields = Arc::new(
            Fields::of(&json!({"fields": [
                {"field": "id", "type": "int32"},
                {"field": "tags", "type": "array", "optional": true,
                 "items": {"type": "string", "optional": true}}
            ]}))
            .unwrap(),
        );
        let row = |id: i64, tags: serde_json::Value| Row {
            fields: fields.clone(),
            values: vec![json!(id), tags],
            op: "upsert",
            lsn: "1".into(),
            loaded_at: 7,
            run_id: "r".into(),
        };
        let b = batch(
            &schema,
            &[
                row(1, json!(["Trailers", null, "Deleted Scenes"])),
                row(2, json!([])),
                row(3, json!(null)),
            ],
            "__u",
        )
        .unwrap();
        let list = b
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .unwrap();
        assert_eq!(list.value_length(0), 3);
        assert_eq!(list.value_length(1), 0);
        assert!(list.is_null(2));
        let first = list.value(0);
        let strs = first
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(strs.value(0), "Trailers");
        assert!(strs.is_null(1));
    }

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
