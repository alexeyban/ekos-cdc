//! Reading one table outside change capture (EKOS RFC 0308 §6): a projection and a predicate, streamed in
//! chunks, each value decoded exactly as the connector's snapshot decodes it. The lakehouse's scheduled
//! loads use it, so a table has the same types in bronze whether it is loaded or captured.

use crate::envelope::{Column, TableDef};
use anyhow::{Result, bail};
use serde_json::Value as Json;

/// One value per selected column, as in a change event's `after`.
pub type Row = Vec<Json>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRequest {
    /// The schema (MySQL: the database) and the table, as the source's catalog spells them.
    pub schema: String,
    pub table: String,
    /// Columns in the order wanted; empty: every column the connector can read, in table order.
    pub columns: Vec<String>,
    /// A condition in the source's SQL, from an approved plan. It is SQL, not data: never build it from
    /// a value that was not rendered as a literal.
    pub predicate: Option<String>,
    /// Rows per [`RowSink::rows`] call.
    pub chunk: usize,
}

impl ReadRequest {
    pub fn whole(schema: &str, table: &str) -> ReadRequest {
        ReadRequest {
            schema: schema.into(),
            table: table.into(),
            columns: vec![],
            predicate: None,
            chunk: 4096,
        }
    }

    /// ` WHERE (…)`, or nothing.
    pub fn filter(&self) -> String {
        match &self.predicate {
            Some(p) => format!(" WHERE ({p})"),
            None => String::new(),
        }
    }

    /// The requested columns' positions in `all`, matched by exact name, then without regard to case.
    pub fn pick(&self, all: &[&str]) -> Result<Vec<usize>> {
        if self.columns.is_empty() {
            return Ok((0..all.len()).collect());
        }
        let mut out = vec![];
        for want in &self.columns {
            let exact = all.iter().position(|n| n == want);
            let mut loose = (0..all.len()).filter(|i| all[*i].eq_ignore_ascii_case(want));
            match (exact, loose.next(), loose.next()) {
                (Some(i), ..) | (None, Some(i), None) => out.push(i),
                (None, None, _) => bail!(
                    "{}.{} has no readable column `{want}`",
                    self.schema,
                    self.table
                ),
                (None, Some(_), Some(_)) => bail!(
                    "{}.{}: `{want}` names more than one column",
                    self.schema,
                    self.table
                ),
            }
        }
        Ok(out)
    }

    /// A table the catalog does not list.
    pub fn missing(&self) -> anyhow::Error {
        anyhow::anyhow!(
            "{}.{} is not a table this user can read (it does not exist, is of a kind the connector does not \
             read, or a grant is missing)",
            self.schema,
            self.table
        )
    }
}

/// Takes the rows of one read. An error stops it.
pub trait RowSink: Send {
    /// Once, before any row: the columns, with their Connect schemas, and the primary key.
    fn table(&mut self, table: &TableDef) -> Result<()>;
    fn rows(&mut self, rows: Vec<Row>) -> Result<()>;
}

/// Hands rows to a sink a chunk at a time, so a table is never held whole.
pub struct Chunks<'a> {
    sink: &'a mut dyn RowSink,
    size: usize,
    buf: Vec<Row>,
    pub count: u64,
}

impl<'a> Chunks<'a> {
    pub fn start(sink: &'a mut dyn RowSink, def: &TableDef, size: usize) -> Result<Chunks<'a>> {
        sink.table(def)?;
        Ok(Chunks {
            sink,
            size: size.max(1),
            buf: vec![],
            count: 0,
        })
    }

    pub fn push(&mut self, row: Row) -> Result<()> {
        self.buf.push(row);
        self.count += 1;
        if self.buf.len() >= self.size {
            self.sink.rows(std::mem::take(&mut self.buf))?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<u64> {
        if !self.buf.is_empty() {
            self.sink.rows(std::mem::take(&mut self.buf))?;
        }
        Ok(self.count)
    }
}

/// `columns` and the key columns among them.
pub fn table_def(id: crate::envelope::TableId, columns: Vec<Column>, key: &[String]) -> TableDef {
    // A key with a column missing is not a key.
    let whole = key.iter().all(|k| columns.iter().any(|c| &c.name == k));
    TableDef {
        id,
        key: if whole { key.to_vec() } else { vec![] },
        columns,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::TableId;
    use crate::schema::{Schema, Type};

    fn req(cols: &[&str]) -> ReadRequest {
        ReadRequest {
            columns: cols.iter().map(|c| c.to_string()).collect(),
            ..ReadRequest::whole("s", "t")
        }
    }

    #[test]
    fn columns_are_found_by_name_then_without_case() {
        assert_eq!(req(&[]).pick(&["a", "b"]).unwrap(), [0, 1]);
        assert_eq!(req(&["B", "a"]).pick(&["a", "b"]).unwrap(), [1, 0]);
        assert_eq!(req(&["A"]).pick(&["a", "A"]).unwrap(), [1]);
        assert!(req(&["aA"]).pick(&["aa", "AA"]).is_err());
        assert!(req(&["c"]).pick(&["a"]).is_err());
    }

    #[test]
    fn a_predicate_is_one_condition() {
        let mut r = req(&[]);
        assert_eq!(r.filter(), "");
        r.predicate = Some("a = 1 OR b = 2".into());
        assert_eq!(r.filter(), " WHERE (a = 1 OR b = 2)");
    }

    struct Seen(Vec<usize>);
    impl RowSink for Seen {
        fn table(&mut self, _: &TableDef) -> Result<()> {
            Ok(())
        }
        fn rows(&mut self, rows: Vec<Row>) -> Result<()> {
            self.0.push(rows.len());
            Ok(())
        }
    }

    #[test]
    fn rows_arrive_in_chunks_and_a_partial_key_is_no_key() {
        let col = |n: &str| Column {
            name: n.into(),
            schema: Schema::new(Type::Int32),
        };
        let key = ["a".to_string(), "b".to_string()];
        let def = table_def(TableId::new("d", "s", "t"), vec![col("a")], &key);
        assert!(def.key.is_empty());
        let mut s = Seen(vec![]);
        let mut c = Chunks::start(&mut s, &def, 2).unwrap();
        for _ in 0..5 {
            c.push(vec![]).unwrap();
        }
        assert_eq!(c.finish().unwrap(), 5);
        assert_eq!(s.0, [2, 2, 1]);
    }
}
