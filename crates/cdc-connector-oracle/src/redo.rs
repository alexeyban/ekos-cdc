//! A small parser for the `SQL_REDO` text LogMiner produces for DML.
//!
//! LogMiner writes three statement shapes (with `(ALL) COLUMNS` supplemental logging the `where`
//! clause names every column):
//!
//! ```text
//! insert into "APP"."INV"("ID","TOTAL","NOTE") values ('1','10.5','open');
//! update "APP"."INV" set "TOTAL" = '11' where "ID" = '1' and "TOTAL" = '10.5' and "NOTE" = 'open';
//! delete from "APP"."INV" where "ID" = '2' and "TOTAL" = '7' and "NOTE" IS NULL;
//! ```
//!
//! Values are string literals, `NULL`, or function calls (`TO_DATE(...)`, `HEXTORAW(...)`,
//! `UNISTR(...)`, `EMPTY_CLOB()`, ...). The parser keeps each value's form, so the converter can
//! decide the type from the table schema instead of from the text.

use serde_json::{Value as Json, json};

/// One value as written in the redo text.
#[derive(Debug, Clone, PartialEq)]
pub enum Lit {
    Null,
    /// A quoted string literal, quotes removed and `''` unescaped.
    Str(String),
    /// An unquoted token (a bare number in some Oracle versions).
    Bare(String),
    Func {
        name: String,
        args: Vec<Lit>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

/// Column name / value pairs in statement order.
pub type Pairs = Vec<(String, Lit)>;

#[derive(Debug, Clone, PartialEq)]
pub struct Dml {
    pub op: Op,
    pub schema: String,
    pub table: String,
    /// Column values before the change (`where` clause). Empty for an insert.
    pub before: Vec<(String, Lit)>,
    /// Column values after the change. Empty for a delete. For an update: the `where` columns
    /// overlaid with the `set` columns.
    pub after: Vec<(String, Lit)>,
    /// The `ROWID = '...'` term, when the text carries one.
    pub rowid: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /// `"..."` identifier, case kept.
    Ident(String),
    /// Unquoted word: keyword, function name, bare number.
    Word(String),
    Str(String),
    Sym(char),
}

fn tokenize(s: &str) -> Result<Vec<Tok>, String> {
    let mut out = Vec::new();
    let cs: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '"' {
            let mut v = String::new();
            i += 1;
            loop {
                match cs.get(i) {
                    None => return Err("unterminated identifier".into()),
                    Some('"') if cs.get(i + 1) == Some(&'"') => {
                        v.push('"');
                        i += 2;
                    }
                    Some('"') => {
                        i += 1;
                        break;
                    }
                    Some(&ch) => {
                        v.push(ch);
                        i += 1;
                    }
                }
            }
            out.push(Tok::Ident(v));
        } else if c == '\'' {
            let mut v = String::new();
            i += 1;
            loop {
                match cs.get(i) {
                    None => return Err("unterminated string literal".into()),
                    Some('\'') if cs.get(i + 1) == Some(&'\'') => {
                        v.push('\'');
                        i += 2;
                    }
                    Some('\'') => {
                        i += 1;
                        break;
                    }
                    Some(&ch) => {
                        v.push(ch);
                        i += 1;
                    }
                }
            }
            out.push(Tok::Str(v));
        } else if "(),=;.".contains(c) {
            out.push(Tok::Sym(c));
            i += 1;
        } else {
            let start = i;
            while i < cs.len() && !cs[i].is_whitespace() && !"(),=;\"'".contains(cs[i]) {
                // A '.' inside a bare number stays in the word; between identifiers it is a symbol,
                // but identifiers are always quoted in LogMiner output.
                i += 1;
            }
            out.push(Tok::Word(cs[start..i].iter().collect()));
        }
    }
    Ok(out)
}

struct P {
    t: Vec<Tok>,
    i: usize,
}

impl P {
    fn peek(&self) -> Option<&Tok> {
        self.t.get(self.i)
    }
    fn next(&mut self) -> Option<Tok> {
        let t = self.t.get(self.i).cloned();
        self.i += 1;
        t
    }
    fn word(&mut self, w: &str) -> Result<(), String> {
        match self.next() {
            Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w) => Ok(()),
            other => Err(format!("expected {w}, got {other:?}")),
        }
    }
    fn is_word(&self, w: &str) -> bool {
        matches!(self.peek(), Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w))
    }
    fn sym(&mut self, c: char) -> Result<(), String> {
        match self.next() {
            Some(Tok::Sym(x)) if x == c => Ok(()),
            other => Err(format!("expected '{c}', got {other:?}")),
        }
    }
    fn ident(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Ident(x)) => Ok(x),
            // ROWID appears unquoted in where clauses.
            Some(Tok::Word(x)) => Ok(x),
            other => Err(format!("expected identifier, got {other:?}")),
        }
    }
    fn table(&mut self) -> Result<(String, String), String> {
        let schema = self.ident()?;
        self.sym('.')?;
        let table = self.ident()?;
        Ok((schema, table))
    }
    fn value(&mut self) -> Result<Lit, String> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(Lit::Str(s)),
            Some(Tok::Word(w)) if w.eq_ignore_ascii_case("NULL") => Ok(Lit::Null),
            Some(Tok::Word(w)) => {
                if matches!(self.peek(), Some(Tok::Sym('('))) {
                    self.i += 1;
                    let mut args = Vec::new();
                    if !matches!(self.peek(), Some(Tok::Sym(')'))) {
                        loop {
                            args.push(self.value()?);
                            match self.next() {
                                Some(Tok::Sym(',')) => continue,
                                Some(Tok::Sym(')')) => break,
                                other => return Err(format!("in {w}(): unexpected {other:?}")),
                            }
                        }
                    } else {
                        self.i += 1;
                    }
                    Ok(Lit::Func {
                        name: w.to_ascii_uppercase(),
                        args,
                    })
                } else {
                    Ok(Lit::Bare(w))
                }
            }
            // A negative bare number may tokenize as Sym? No: '-' is part of a word. Keep strict.
            other => Err(format!("expected value, got {other:?}")),
        }
    }
    /// `"A" = v and "B" IS NULL and ROWID = 'x'`, up to `;` or the end.
    fn conditions(&mut self) -> Result<(Pairs, Option<String>), String> {
        let mut cols = Vec::new();
        let mut rowid = None;
        loop {
            let name = self.ident()?;
            if self.is_word("IS") {
                self.i += 1;
                self.word("NULL")?;
                cols.push((name, Lit::Null));
            } else {
                self.sym('=')?;
                let v = self.value()?;
                if name.eq_ignore_ascii_case("ROWID") {
                    if let Lit::Str(s) = v {
                        rowid = Some(s);
                    }
                } else {
                    cols.push((name, v));
                }
            }
            if self.is_word("and") {
                self.i += 1;
                continue;
            }
            break;
        }
        Ok((cols, rowid))
    }
    fn end(&mut self) -> Result<(), String> {
        if matches!(self.peek(), Some(Tok::Sym(';'))) {
            self.i += 1;
        }
        match self.peek() {
            None => Ok(()),
            Some(t) => Err(format!("trailing token {t:?}")),
        }
    }
}

/// Parses one complete DML `SQL_REDO` text (continuation rows already joined).
pub fn parse(sql: &str) -> Result<Dml, String> {
    let mut p = P {
        t: tokenize(sql)?,
        i: 0,
    };
    let first = match p.next() {
        Some(Tok::Word(w)) => w.to_ascii_lowercase(),
        other => return Err(format!("unexpected start {other:?}")),
    };
    match first.as_str() {
        "insert" => {
            p.word("into")?;
            let (schema, table) = p.table()?;
            p.sym('(')?;
            let mut names = Vec::new();
            loop {
                names.push(p.ident()?);
                match p.next() {
                    Some(Tok::Sym(',')) => continue,
                    Some(Tok::Sym(')')) => break,
                    other => return Err(format!("column list: unexpected {other:?}")),
                }
            }
            p.word("values")?;
            p.sym('(')?;
            let mut vals = Vec::new();
            loop {
                vals.push(p.value()?);
                match p.next() {
                    Some(Tok::Sym(',')) => continue,
                    Some(Tok::Sym(')')) => break,
                    other => return Err(format!("values: unexpected {other:?}")),
                }
            }
            p.end()?;
            if names.len() != vals.len() {
                return Err(format!("{} columns, {} values", names.len(), vals.len()));
            }
            Ok(Dml {
                op: Op::Insert,
                schema,
                table,
                before: vec![],
                after: names.into_iter().zip(vals).collect(),
                rowid: None,
            })
        }
        "update" => {
            let (schema, table) = p.table()?;
            p.word("set")?;
            let mut set = Vec::new();
            loop {
                let name = p.ident()?;
                p.sym('=')?;
                set.push((name, p.value()?));
                if matches!(p.peek(), Some(Tok::Sym(','))) {
                    p.i += 1;
                    continue;
                }
                break;
            }
            let (before, rowid) = if p.is_word("where") {
                p.i += 1;
                p.conditions()?
            } else {
                (vec![], None)
            };
            p.end()?;
            let mut after = before.clone();
            for (n, v) in set {
                match after.iter_mut().find(|(k, _)| *k == n) {
                    Some(slot) => slot.1 = v,
                    None => after.push((n, v)),
                }
            }
            Ok(Dml {
                op: Op::Update,
                schema,
                table,
                before,
                after,
                rowid,
            })
        }
        "delete" => {
            p.word("from")?;
            let (schema, table) = p.table()?;
            p.word("where")?;
            let (before, rowid) = p.conditions()?;
            p.end()?;
            Ok(Dml {
                op: Op::Delete,
                schema,
                table,
                before,
                after: vec![],
                rowid,
            })
        }
        other => Err(format!("not a DML statement: {other}")),
    }
}

/// Decodes `UNISTR('...')`: `\XXXX` is one UTF-16 code unit, `\\` a backslash.
pub fn unistr(s: &str) -> Result<String, String> {
    let mut units: Vec<u16> = Vec::new();
    let cs: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        if cs[i] == '\\' {
            if cs.get(i + 1) == Some(&'\\') {
                units.push('\\' as u16);
                i += 2;
                continue;
            }
            let hex: String = cs
                .get(i + 1..i + 5)
                .ok_or("short \\ escape")?
                .iter()
                .collect();
            units.push(u16::from_str_radix(&hex, 16).map_err(|e| format!("\\{hex}: {e}"))?);
            i += 5;
        } else {
            let mut buf = [0u16; 2];
            units.extend_from_slice(cs[i].encode_utf16(&mut buf));
            i += 1;
        }
    }
    String::from_utf16(&units).map_err(|e| e.to_string())
}

/// The value as JSON: plain text where the redo gives one, a tagged object otherwise.
pub fn to_json(l: &Lit) -> Json {
    match l {
        Lit::Null => Json::Null,
        Lit::Str(s) | Lit::Bare(s) => Json::String(s.clone()),
        Lit::Func { name, args } => {
            let first = args.first();
            match (name.as_str(), first) {
                ("UNISTR", Some(Lit::Str(s))) => match unistr(s) {
                    Ok(v) => Json::String(v),
                    Err(e) => json!({"unparsed": "UNISTR", "error": e}),
                },
                ("HEXTORAW", Some(Lit::Str(s))) => json!({"hex": s}),
                (
                    "TO_DATE" | "TO_TIMESTAMP" | "TO_TIMESTAMP_TZ" | "TO_BINARY_DOUBLE"
                    | "TO_BINARY_FLOAT" | "TO_DSINTERVAL" | "TO_YMINTERVAL",
                    Some(Lit::Str(s)),
                ) => Json::String(s.clone()),
                ("EMPTY_CLOB" | "EMPTY_BLOB", None) => json!({"lob": "empty"}),
                _ => json!({"func": name, "args": args.iter().map(to_json).collect::<Vec<_>>()}),
            }
        }
    }
}

pub fn row_json(cols: &[(String, Lit)]) -> Json {
    let mut m = serde_json::Map::new();
    for (k, v) in cols {
        m.insert(k.clone(), to_json(v));
    }
    Json::Object(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert() {
        let d =
            parse(r#"insert into "APP"."INV"("ID","TOTAL","NOTE") values ('1','10.5','it''s');"#)
                .unwrap();
        assert_eq!(d.op, Op::Insert);
        assert_eq!((d.schema.as_str(), d.table.as_str()), ("APP", "INV"));
        assert_eq!(d.after[2], ("NOTE".into(), Lit::Str("it's".into())));
    }

    #[test]
    fn update_overlays_set_on_where() {
        let d = parse(
            r#"update "APP"."INV" set "TOTAL" = '11' where "ID" = '1' and "TOTAL" = '10.5' and "NOTE" IS NULL and ROWID = 'AAAS';"#,
        )
        .unwrap();
        assert_eq!(d.before.len(), 3);
        assert_eq!(d.after[1], ("TOTAL".into(), Lit::Str("11".into())));
        assert_eq!(d.after[2], ("NOTE".into(), Lit::Null));
        assert_eq!(d.rowid.as_deref(), Some("AAAS"));
    }

    #[test]
    fn delete_with_functions() {
        let d = parse(
            r#"delete from "APP"."T" where "D" = TO_DATE('2026-12-15 10:00:00', 'YYYY-MM-DD HH24:MI:SS') and "R" = HEXTORAW('0aff') and "N" = UNISTR('\00e9\d83d\de00');"#,
        )
        .unwrap();
        assert_eq!(to_json(&d.before[0].1), json!("2026-12-15 10:00:00"));
        assert_eq!(to_json(&d.before[1].1), json!({"hex": "0aff"}));
        assert_eq!(to_json(&d.before[2].1), json!("é😀"));
    }

    #[test]
    fn empty_lob_and_bare_number() {
        let d = parse(r#"insert into "A"."B"("C","N") values (EMPTY_CLOB(),5);"#).unwrap();
        assert_eq!(to_json(&d.after[0].1), json!({"lob": "empty"}));
        assert_eq!(d.after[1].1, Lit::Bare("5".into()));
    }

    #[test]
    fn rejects_trailing_garbage() {
        assert!(parse(r#"delete from "A"."B" where "C" = '1' xyz"#).is_err());
    }
}
