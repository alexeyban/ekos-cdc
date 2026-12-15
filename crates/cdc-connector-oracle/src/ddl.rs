//! Applying DDL to a table version (RFC 0302 §5).
//!
//! When the reader lags, several DDL statements can pass before the first is processed, so the
//! catalog already shows the last state. Each schema-history version therefore comes from the DDL
//! text applied to the previous version. Covered: `ALTER TABLE … ADD`, `DROP COLUMN` / `DROP (…)`,
//! `MODIFY`, `RENAME COLUMN`, `RENAME TO`, `CREATE TABLE`, `DROP TABLE`, `TRUNCATE`. Anything else
//! returns `Unknown`, and the caller re-reads the catalog (correct when it is not lagging).

use crate::catalog::{OraColumn, OraTable};
use cdc_core::envelope::TableId;

#[derive(Debug, Clone, PartialEq)]
pub enum Ddl {
    /// The table's new version.
    Altered(OraTable),
    Created(OraTable),
    Dropped,
    Truncated,
    /// Not a structural change of a column list (an index, a constraint, a comment, a grant…).
    NoChange,
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
enum T {
    Word(String),
    Quoted(String),
    Str(String),
    Sym(char),
}

fn tokens(s: &str) -> Vec<T> {
    let cs: Vec<char> = s.chars().collect();
    let mut out = vec![];
    let mut i = 0;
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && cs.get(i + 1) == Some(&'-') {
            while i < cs.len() && cs[i] != '\n' {
                i += 1;
            }
        } else if c == '"' || c == '\'' {
            let q = c;
            let mut v = String::new();
            i += 1;
            while i < cs.len() {
                if cs[i] == q && cs.get(i + 1) == Some(&q) {
                    v.push(q);
                    i += 2;
                } else if cs[i] == q {
                    i += 1;
                    break;
                } else {
                    v.push(cs[i]);
                    i += 1;
                }
            }
            out.push(if q == '"' { T::Quoted(v) } else { T::Str(v) });
        } else if "(),;.".contains(c) {
            out.push(T::Sym(c));
            i += 1;
        } else {
            let st = i;
            while i < cs.len() && !cs[i].is_whitespace() && !"(),;.\"'".contains(cs[i]) {
                i += 1;
            }
            out.push(T::Word(cs[st..i].iter().collect::<String>().to_uppercase()));
        }
    }
    out
}

struct P {
    t: Vec<T>,
    i: usize,
}

impl P {
    fn peek(&self) -> Option<&T> {
        self.t.get(self.i)
    }
    fn is(&self, w: &str) -> bool {
        matches!(self.peek(), Some(T::Word(x)) if x == w)
    }
    fn eat(&mut self, w: &str) -> bool {
        if self.is(w) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn sym(&mut self, c: char) -> bool {
        if matches!(self.peek(), Some(T::Sym(x)) if *x == c) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    /// An identifier: quoted keeps case, unquoted is upper-cased.
    fn ident(&mut self) -> Option<String> {
        let v = match self.peek()? {
            T::Word(w) => w.clone(),
            T::Quoted(q) => q.clone(),
            _ => return None,
        };
        self.i += 1;
        Some(v)
    }
    /// `[schema.]name`.
    fn qualified(&mut self) -> Option<(Option<String>, String)> {
        let a = self.ident()?;
        if self.sym('.') {
            let b = self.ident()?;
            Some((Some(a), b))
        } else {
            Some((None, a))
        }
    }
    /// Skips a balanced parenthesised group starting at the current `(`.
    fn skip_group(&mut self) {
        if !self.sym('(') {
            return;
        }
        let mut depth = 1;
        while let Some(t) = self.t.get(self.i) {
            self.i += 1;
            match t {
                T::Sym('(') => depth += 1,
                T::Sym(')') => {
                    depth -= 1;
                    if depth == 0 {
                        return;
                    }
                }
                _ => {}
            }
        }
    }
    fn number(&mut self) -> Option<i64> {
        match self.peek()? {
            T::Word(w) => {
                let n = w.parse().ok()?;
                self.i += 1;
                Some(n)
            }
            _ => None,
        }
    }
}

/// Parses a column definition: `NAME TYPE[(p[,s])] [extras] [DEFAULT expr] [NOT NULL]`, up to the
/// `,` or `)` that ends it. Returns the column with position 0.
fn column_def(p: &mut P) -> Option<OraColumn> {
    let name = p.ident()?;
    let first = match p.peek()? {
        T::Word(w) => w.clone(),
        _ => return None,
    };
    p.i += 1;
    let mut ty = first.clone();
    let (mut precision, mut scale, mut length, mut char_length) = (None, None, 0u32, 0u32);
    let mut char_semantics = false;
    let mut args: Vec<i64> = vec![];
    if p.sym('(') {
        loop {
            if let Some(n) = p.number() {
                args.push(n);
                // `VARCHAR2(20 CHAR)` / `(20 BYTE)`.
                if p.eat("CHAR") {
                    char_semantics = true;
                } else {
                    p.eat("BYTE");
                }
            } else if p.eat("CHAR") {
                char_semantics = true;
            } else if !(p.eat("BYTE") || p.sym('*')) {
                return None;
            }
            if p.sym(',') {
                continue;
            }
            if p.sym(')') {
                break;
            }
            return None;
        }
    }
    // Multi-word types.
    match first.as_str() {
        "TIMESTAMP" => {
            let frac = args.first().copied().unwrap_or(6);
            scale = Some(frac as i32);
            ty = format!("TIMESTAMP({frac})");
            if p.eat("WITH") {
                if p.eat("LOCAL") {
                    p.eat("TIME");
                    p.eat("ZONE");
                    ty.push_str(" WITH LOCAL TIME ZONE");
                } else {
                    p.eat("TIME");
                    p.eat("ZONE");
                    ty.push_str(" WITH TIME ZONE");
                }
            }
            length = if ty.contains("WITH TIME ZONE") {
                13
            } else {
                11
            };
        }
        "INTERVAL" => {
            let a = |p: &mut P| -> Option<i64> {
                if p.sym('(') {
                    let n = p.number();
                    p.sym(')');
                    n
                } else {
                    None
                }
            };
            if p.eat("YEAR") {
                let y = a(p).unwrap_or(2);
                p.eat("TO");
                p.eat("MONTH");
                ty = format!("INTERVAL YEAR({y}) TO MONTH");
                precision = Some(y as u32);
                scale = Some(0);
                length = 5;
            } else if p.eat("DAY") {
                let d = a(p).unwrap_or(2);
                p.eat("TO");
                p.eat("SECOND");
                let s = a(p).unwrap_or(6);
                ty = format!("INTERVAL DAY({d}) TO SECOND({s})");
                precision = Some(d as u32);
                scale = Some(s as i32);
                length = 11;
            }
        }
        "DOUBLE" => {
            p.eat("PRECISION");
            ty = "FLOAT".into();
            precision = Some(126);
            length = 22;
        }
        "LONG" if p.eat("RAW") => ty = "LONG RAW".into(),
        "NUMBER" | "DECIMAL" | "NUMERIC" | "DEC" => {
            ty = "NUMBER".into();
            precision = args.first().map(|x| *x as u32);
            scale = match (args.first(), args.get(1)) {
                (Some(_), Some(s)) => Some(*s as i32),
                (Some(_), None) => Some(0),
                _ => None,
            };
            length = 22;
        }
        "INTEGER" | "INT" | "SMALLINT" => {
            ty = "NUMBER".into();
            precision = None;
            scale = Some(0);
            length = 22;
        }
        "FLOAT" => {
            precision = Some(args.first().copied().unwrap_or(126) as u32);
            length = 22;
        }
        "DATE" => length = 7,
        "BINARY_FLOAT" => length = 4,
        "BINARY_DOUBLE" => length = 8,
        "VARCHAR2" | "VARCHAR" | "NVARCHAR2" | "CHAR" | "NCHAR" | "RAW" => {
            if first == "VARCHAR" {
                ty = "VARCHAR2".into();
            }
            let n = args.first().copied().unwrap_or(1) as u32;
            let national = ty.starts_with('N');
            char_length = if ty == "RAW" { 0 } else { n };
            length = if national {
                n * 2
            } else if char_semantics {
                n * 4
            } else {
                n
            };
        }
        "CLOB" | "NCLOB" | "BLOB" => length = 4000,
        _ => {}
    }
    // Extras up to the end of this column: DEFAULT, NOT NULL, NULL, constraints.
    let mut nullable = true;
    let mut default = None;
    let mut depth = 0;
    loop {
        match p.peek() {
            None => break,
            Some(T::Sym(',')) | Some(T::Sym(')')) if depth == 0 => break,
            Some(T::Sym('(')) => {
                depth += 1;
                p.i += 1;
            }
            Some(T::Sym(')')) => {
                depth -= 1;
                p.i += 1;
            }
            Some(T::Word(w)) if w == "NOT" && depth == 0 => {
                p.i += 1;
                if p.eat("NULL") {
                    nullable = false;
                }
            }
            Some(T::Word(w)) if w == "PRIMARY" && depth == 0 => {
                p.i += 1;
                nullable = false;
            }
            Some(T::Word(w)) if w == "DEFAULT" && depth == 0 => {
                p.i += 1;
                // The default expression: one token or a balanced group (enough for literals and calls).
                let start = p.i;
                match p.peek().cloned() {
                    Some(T::Str(s)) => {
                        default = Some(format!("'{}'", s.replace('\'', "''")));
                        p.i += 1;
                    }
                    Some(T::Word(w)) => {
                        p.i += 1;
                        // A call (`SYSDATE`, `SYS_GUID()`): the name is enough to record a default exists.
                        let d = if matches!(p.peek(), Some(T::Sym('('))) {
                            p.skip_group();
                            format!("{w}()")
                        } else {
                            w
                        };
                        default = Some(d);
                    }
                    _ => {
                        p.i = start;
                    }
                }
            }
            _ => p.i += 1,
        }
    }
    Some(OraColumn {
        name,
        data_type: ty,
        length,
        precision,
        scale,
        char_length,
        nullable,
        position: 0,
        default,
    })
}

fn renumber(t: &mut OraTable) {
    for (i, c) in t.columns.iter_mut().enumerate() {
        c.position = i as u32 + 1;
    }
}

fn find_table_name(p: &mut P) -> Option<(Option<String>, String)> {
    p.qualified()
}

/// Applies one DDL statement. `current` is the table's version before it (`None` for a table not yet
/// known); `id` identifies the table LogMiner attributed the DDL to.
pub fn apply(sql: &str, id: &TableId, current: Option<&OraTable>) -> Ddl {
    let mut p = P {
        t: tokens(sql),
        i: 0,
    };
    if p.eat("TRUNCATE") {
        return Ddl::Truncated;
    }
    if p.eat("DROP") {
        if p.eat("TABLE") {
            return Ddl::Dropped;
        }
        return Ddl::NoChange;
    }
    if p.eat("CREATE") {
        p.eat("GLOBAL");
        p.eat("PRIVATE");
        p.eat("TEMPORARY");
        if !p.eat("TABLE") {
            return Ddl::NoChange;
        }
        let Some(_) = find_table_name(&mut p) else {
            return Ddl::Unknown;
        };
        if !p.sym('(') {
            return Ddl::Unknown; // CREATE TABLE … AS SELECT: no column list in the text
        }
        let mut t = OraTable {
            id: id.clone(),
            columns: vec![],
            primary_key: vec![],
        };
        loop {
            if p.is("CONSTRAINT")
                || p.is("PRIMARY")
                || p.is("UNIQUE")
                || p.is("FOREIGN")
                || p.is("CHECK")
                || p.is("SUPPLEMENTAL")
            {
                if p.eat("CONSTRAINT") {
                    p.ident();
                }
                if p.eat("PRIMARY") {
                    p.eat("KEY");
                    if p.sym('(') {
                        while let Some(c) = p.ident() {
                            t.primary_key.push(c);
                            if !p.sym(',') {
                                break;
                            }
                        }
                        p.sym(')');
                    }
                }
                // Skip the rest of this element.
                let mut depth = 0;
                while let Some(tok) = p.peek() {
                    match tok {
                        T::Sym('(') => depth += 1,
                        T::Sym(')') if depth == 0 => break,
                        T::Sym(')') => depth -= 1,
                        T::Sym(',') if depth == 0 => break,
                        _ => {}
                    }
                    p.i += 1;
                }
            } else {
                let start = p.i;
                let Some(c) = column_def(&mut p) else {
                    return Ddl::Unknown;
                };
                // An inline PRIMARY KEY.
                if p.t[start..p.i]
                    .iter()
                    .any(|x| matches!(x, T::Word(w) if w == "PRIMARY"))
                {
                    t.primary_key.push(c.name.clone());
                }
                t.columns.push(c);
            }
            if p.sym(',') {
                continue;
            }
            if p.sym(')') {
                break;
            }
            return Ddl::Unknown;
        }
        for k in t.primary_key.clone() {
            if let Some(c) = t.columns.iter_mut().find(|c| c.name == k) {
                c.nullable = false;
            }
        }
        renumber(&mut t);
        return Ddl::Created(t);
    }
    if !(p.eat("ALTER") && p.eat("TABLE")) {
        return Ddl::NoChange;
    }
    if find_table_name(&mut p).is_none() {
        return Ddl::Unknown;
    }
    let Some(cur) = current else {
        return Ddl::Unknown;
    };
    let mut t = cur.clone();
    let mut changed = false;
    loop {
        if p.eat("ADD") {
            if p.is("CONSTRAINT")
                || p.is("PRIMARY")
                || p.is("UNIQUE")
                || p.is("FOREIGN")
                || p.is("CHECK")
                || p.is("SUPPLEMENTAL")
            {
                if p.eat("CONSTRAINT") {
                    p.ident();
                }
                if p.eat("PRIMARY") && p.eat("KEY") && p.sym('(') {
                    let mut pk = vec![];
                    while let Some(c) = p.ident() {
                        pk.push(c);
                        if !p.sym(',') {
                            break;
                        }
                    }
                    p.sym(')');
                    t.primary_key = pk;
                    changed = true;
                }
                return if changed {
                    Ddl::Altered(t)
                } else {
                    Ddl::NoChange
                };
            }
            let grouped = p.sym('(');
            loop {
                let Some(mut c) = column_def(&mut p) else {
                    return Ddl::Unknown;
                };
                c.position = t.columns.len() as u32 + 1;
                t.columns.push(c);
                changed = true;
                if grouped && p.sym(',') {
                    continue;
                }
                break;
            }
            if grouped {
                p.sym(')');
            }
        } else if p.eat("DROP") {
            let mut names = vec![];
            if p.eat("COLUMN") {
                if let Some(n) = p.ident() {
                    names.push(n);
                }
            } else if p.sym('(') {
                while let Some(n) = p.ident() {
                    names.push(n);
                    if !p.sym(',') {
                        break;
                    }
                }
                p.sym(')');
            } else if p.is("CONSTRAINT")
                || p.is("PRIMARY")
                || p.is("UNIQUE")
                || p.is("SUPPLEMENTAL")
            {
                if p.eat("PRIMARY") {
                    t.primary_key.clear();
                    return Ddl::Altered(t);
                }
                return Ddl::NoChange;
            } else {
                return Ddl::Unknown;
            }
            for n in names {
                let before = t.columns.len();
                t.columns.retain(|c| c.name != n);
                if t.columns.len() == before {
                    return Ddl::Unknown;
                }
                t.primary_key.retain(|k| *k != n);
                changed = true;
            }
            renumber(&mut t);
        } else if p.eat("MODIFY") {
            let grouped = p.sym('(');
            loop {
                let save = p.i;
                let name = p.ident();
                // `MODIFY c NOT NULL` / `MODIFY c NULL` / `MODIFY c DEFAULT x`: no type.
                if matches!(p.peek(), Some(T::Word(w)) if w == "NOT" || w == "NULL" || w == "DEFAULT")
                {
                    let Some(name) = name else {
                        return Ddl::Unknown;
                    };
                    let Some(c) = t.columns.iter_mut().find(|c| c.name == name) else {
                        return Ddl::Unknown;
                    };
                    if p.eat("NOT") && p.eat("NULL") {
                        c.nullable = false;
                    } else if p.eat("NULL") {
                        c.nullable = true;
                    } else if p.eat("DEFAULT") {
                        c.default = match p.peek() {
                            Some(T::Str(s)) => Some(format!("'{}'", s.replace('\'', "''"))),
                            Some(T::Word(w)) if w == "NULL" => None,
                            Some(T::Word(w)) => Some(w.clone()),
                            _ => c.default.clone(),
                        };
                        p.i += 1;
                    }
                } else {
                    p.i = save;
                    let Some(newc) = column_def(&mut p) else {
                        return Ddl::Unknown;
                    };
                    let Some(c) = t.columns.iter_mut().find(|c| c.name == newc.name) else {
                        return Ddl::Unknown;
                    };
                    let keep_nullable = !p.t[save..p.i]
                        .iter()
                        .any(|x| matches!(x, T::Word(w) if w == "NULL"));
                    let pos = c.position;
                    let nullable = if keep_nullable {
                        c.nullable
                    } else {
                        newc.nullable
                    };
                    let default = newc.default.clone().or(c.default.clone());
                    *c = OraColumn {
                        position: pos,
                        nullable,
                        default,
                        ..newc
                    };
                }
                changed = true;
                if grouped && p.sym(',') {
                    continue;
                }
                break;
            }
            if grouped {
                p.sym(')');
            }
        } else if p.eat("RENAME") {
            if p.eat("COLUMN") {
                let (Some(a), true, Some(b)) = (p.ident(), p.eat("TO"), p.ident()) else {
                    return Ddl::Unknown;
                };
                let Some(c) = t.columns.iter_mut().find(|c| c.name == a) else {
                    return Ddl::Unknown;
                };
                c.name = b.clone();
                for k in t.primary_key.iter_mut() {
                    if *k == a {
                        *k = b.clone();
                    }
                }
                changed = true;
            } else if p.eat("TO") {
                let Some(n) = p.ident() else {
                    return Ddl::Unknown;
                };
                t.id.table = n;
                changed = true;
            } else {
                return Ddl::NoChange;
            }
        } else {
            return if changed {
                Ddl::Altered(t)
            } else {
                Ddl::NoChange
            };
        }
        if p.sym(';') || p.peek().is_none() {
            break;
        }
    }
    if changed {
        Ddl::Altered(t)
    } else {
        Ddl::NoChange
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> OraTable {
        match apply(
            "CREATE TABLE ddl1 (id NUMBER(10) PRIMARY KEY, a VARCHAR2(20), b VARCHAR2(20 CHAR) DEFAULT 'x' NOT NULL)",
            &TableId::new("P", "APP", "DDL1"),
            None,
        ) {
            Ddl::Created(t) => t,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn create_table_reads_columns_and_key() {
        let t = base();
        assert_eq!(t.primary_key, vec!["ID"]);
        assert_eq!(
            t.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["ID", "A", "B"]
        );
        assert_eq!(t.columns[0].precision, Some(10));
        assert_eq!(t.columns[0].scale, Some(0));
        assert!(!t.columns[0].nullable && !t.columns[2].nullable && t.columns[1].nullable);
        assert_eq!(t.columns[2].default.as_deref(), Some("'x'"));
        assert_eq!(t.columns[2].char_length, 20);
    }

    #[test]
    fn add_then_drop_gives_each_version() {
        let id = TableId::new("P", "APP", "DDL1");
        let Ddl::Altered(v2) = apply(
            "ALTER TABLE ddl1 ADD (extra VARCHAR2(20))",
            &id,
            Some(&base()),
        ) else {
            panic!()
        };
        assert_eq!(v2.columns.last().unwrap().name, "EXTRA");
        assert_eq!(v2.columns.last().unwrap().position, 4);
        let Ddl::Altered(v3) = apply("alter table \"APP\".\"DDL1\" drop column b", &id, Some(&v2))
        else {
            panic!()
        };
        assert_eq!(
            v3.columns
                .iter()
                .map(|c| (c.name.as_str(), c.position))
                .collect::<Vec<_>>(),
            vec![("ID", 1), ("A", 2), ("EXTRA", 3)]
        );
    }

    #[test]
    fn modify_rename_and_types() {
        let id = TableId::new("P", "APP", "DDL1");
        let Ddl::Altered(t) = apply(
            "ALTER TABLE ddl1 MODIFY (a NUMBER(5,2) NOT NULL, b NULL)",
            &id,
            Some(&base()),
        ) else {
            panic!()
        };
        assert_eq!(
            (
                t.columns[1].data_type.as_str(),
                t.columns[1].precision,
                t.columns[1].scale,
                t.columns[1].nullable
            ),
            ("NUMBER", Some(5), Some(2), false)
        );
        assert!(t.columns[2].nullable);
        let Ddl::Altered(t) = apply("ALTER TABLE ddl1 RENAME COLUMN a TO aa", &id, Some(&t)) else {
            panic!()
        };
        assert_eq!(t.columns[1].name, "AA");
        let Ddl::Altered(t) = apply(
            "ALTER TABLE ddl1 ADD (ts TIMESTAMP(3) WITH TIME ZONE, iv INTERVAL DAY(3) TO SECOND(2))",
            &id,
            Some(&t),
        ) else {
            panic!()
        };
        assert_eq!(t.columns[3].data_type, "TIMESTAMP(3) WITH TIME ZONE");
        assert_eq!(t.columns[4].data_type, "INTERVAL DAY(3) TO SECOND(2)");
    }

    #[test]
    fn non_structural_and_unknown() {
        let id = TableId::new("P", "APP", "DDL1");
        assert_eq!(
            apply("CREATE INDEX i ON ddl1 (a)", &id, Some(&base())),
            Ddl::NoChange
        );
        assert_eq!(
            apply(
                "ALTER TABLE ddl1 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
                &id,
                Some(&base())
            ),
            Ddl::NoChange
        );
        assert_eq!(
            apply("ALTER TABLE ddl1 DROP COLUMN nope", &id, Some(&base())),
            Ddl::Unknown
        );
        assert_eq!(
            apply("TRUNCATE TABLE ddl1", &id, Some(&base())),
            Ddl::Truncated
        );
        assert_eq!(
            apply("DROP TABLE ddl1 PURGE", &id, Some(&base())),
            Ddl::Dropped
        );
        assert_eq!(
            apply("CREATE TABLE x AS SELECT * FROM y", &id, None),
            Ddl::Unknown
        );
    }
}
