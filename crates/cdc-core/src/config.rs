//! Configuration (RFC 0300 §Configuration and CLI): Debezium's own keys, read from a `.properties`
//! file, Kafka Connect's JSON form or TOML; environment variables override any key; every key is
//! classified, and unknown or unsupported keys are listed, never silently ignored.

use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyClass {
    /// Same meaning and default as Debezium.
    Supported,
    /// Accepted and routed to the ekos-cdc equivalent.
    Mapped,
    /// Accepted with a warning; no effect.
    NotApplicable,
    /// Start-up fails unless `--allow-unsupported`.
    Unsupported,
}

/// A classified key, for `validate` and the generated reference.
#[derive(Debug, Clone, serde::Serialize)]
pub struct KeyInfo {
    pub key: &'static str,
    pub class: KeyClass,
    pub note: &'static str,
}

/// Environment variables ekos-cdc reads itself; never configuration keys.
pub const RESERVED_ENV: &[&str] = &["EKOS_CDC_LOG", "EKOS_CDC_LOG_FORMAT", "EKOS_CDC_BIN"];

#[derive(Debug, Clone, Default)]
pub struct Config {
    values: BTreeMap<String, String>,
}

/// `${env:NAME}` and `${file:/path}` placeholders are resolved when read, also inside a longer
/// value (`root:${env:SECRET}`), as Kafka Connect's config providers do.
fn resolve(v: &str) -> Result<String> {
    let mut out = String::with_capacity(v.len());
    let mut rest = v;
    loop {
        let next = ["${env:", "${file:"]
            .iter()
            .filter_map(|m| rest.find(m).map(|i| (i, *m)))
            .min();
        let Some((i, marker)) = next else {
            out.push_str(rest);
            break;
        };
        let Some(end) = rest[i..].find('}') else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..i]);
        let arg = &rest[i + marker.len()..i + end];
        if marker == "${env:" {
            out.push_str(
                &std::env::var(arg)
                    .with_context(|| format!("environment variable {arg} is not set"))?,
            );
        } else {
            out.push_str(
                std::fs::read_to_string(arg)
                    .with_context(|| format!("read secret file {arg}"))?
                    .trim_end(),
            );
        }
        rest = &rest[i + end + 1..];
    }
    // A whole-value placeholder ignores the spaces around it, as before.
    if v.trim() != v && v.trim().starts_with("${") && v.trim().ends_with('}') {
        return resolve(v.trim());
    }
    Ok(out)
}

fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut pending = String::new();
    for raw in text.lines() {
        let line = if pending.is_empty() {
            raw.trim_start().to_string()
        } else {
            format!("{pending}{}", raw.trim_start())
        };
        if line.ends_with('\\') && !line.ends_with("\\\\") {
            pending = line[..line.len() - 1].to_string();
            continue;
        }
        pending.clear();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        let idx = line.find(['=', ':']);
        let (k, v) = match idx {
            Some(i) => (&line[..i], &line[i + 1..]),
            None => (line.as_str(), ""),
        };
        let v = v
            .trim_start()
            .replace("\\\\", "\u{0}")
            .replace("\\n", "\n")
            .replace("\\t", "\t")
            .replace("\\:", ":")
            .replace("\\=", "=")
            .replace('\u{0}', "\\");
        out.insert(k.trim().to_string(), v);
    }
    out
}

fn flatten_toml(prefix: &str, v: &toml::Value, out: &mut BTreeMap<String, String>) {
    match v {
        toml::Value::Table(t) => {
            for (k, x) in t {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_toml(&key, x, out);
            }
        }
        toml::Value::String(s) => {
            out.insert(prefix.into(), s.clone());
        }
        toml::Value::Array(a) => {
            let parts: Vec<String> = a
                .iter()
                .map(|x| {
                    x.as_str()
                        .map(String::from)
                        .unwrap_or_else(|| x.to_string())
                })
                .collect();
            out.insert(prefix.into(), parts.join(","));
        }
        other => {
            out.insert(prefix.into(), other.to_string());
        }
    }
}

impl Config {
    pub fn from_map(values: BTreeMap<String, String>) -> Self {
        Config { values }
    }

    /// Reads `.properties`, `.json` (Kafka Connect's `{"name", "config"}` or a flat object) or `.toml`.
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        let values = match ext {
            "json" => {
                let v: serde_json::Value =
                    serde_json::from_str(&text).context("parse JSON config")?;
                let obj = v.get("config").unwrap_or(&v);
                let Some(m) = obj.as_object() else {
                    bail!("JSON config must be an object")
                };
                let mut out = BTreeMap::new();
                for (k, x) in m {
                    out.insert(
                        k.clone(),
                        x.as_str()
                            .map(String::from)
                            .unwrap_or_else(|| x.to_string()),
                    );
                }
                if let Some(n) = v.get("name").and_then(|n| n.as_str()) {
                    out.entry("name".into()).or_insert_with(|| n.to_string());
                }
                out
            }
            "toml" => {
                let v: toml::Value = toml::from_str(&text).context("parse TOML config")?;
                let mut out = BTreeMap::new();
                flatten_toml("", &v, &mut out);
                out
            }
            _ => parse_properties(&text),
        };
        let mut c = Config { values };
        c.apply_env(std::env::vars());
        Ok(c)
    }

    /// `EKOS_CDC_DATABASE_PASSWORD=x` sets `database.password`. A variable overrides the file. Keys are
    /// matched case-insensitively with `_` for `.`; a variable that names no key in the file is added
    /// with dots.
    pub fn apply_env(&mut self, vars: impl Iterator<Item = (String, String)>) {
        for (k, v) in vars {
            // The tool's own variables are not configuration keys.
            if RESERVED_ENV.contains(&k.as_str()) {
                continue;
            }
            let Some(rest) = k.strip_prefix("EKOS_CDC_") else {
                continue;
            };
            let wanted = rest.to_ascii_lowercase();
            let existing = self
                .values
                .keys()
                .find(|key| key.replace(['.', '-'], "_").to_ascii_lowercase() == wanted)
                .cloned();
            let key = existing.unwrap_or_else(|| wanted.replace('_', "."));
            self.values.insert(key, v);
        }
    }

    pub fn raw(&self) -> &BTreeMap<String, String> {
        &self.values
    }

    pub fn set(&mut self, k: &str, v: &str) {
        self.values.insert(k.into(), v.into());
    }

    pub fn get(&self, k: &str) -> Result<Option<String>> {
        self.values.get(k).map(|v| resolve(v)).transpose()
    }

    pub fn str_or(&self, k: &str, default: &str) -> Result<String> {
        Ok(self.get(k)?.unwrap_or_else(|| default.into()))
    }

    pub fn require(&self, k: &str) -> Result<String> {
        self.get(k)?
            .with_context(|| format!("configuration key `{k}` is required"))
    }

    pub fn bool_or(&self, k: &str, default: bool) -> Result<bool> {
        match self.get(k)? {
            None => Ok(default),
            Some(v) => match v.trim().to_ascii_lowercase().as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                other => bail!("`{k}` must be true or false, got `{other}`"),
            },
        }
    }

    pub fn u64_or(&self, k: &str, default: u64) -> Result<u64> {
        match self.get(k)? {
            None => Ok(default),
            Some(v) => v
                .trim()
                .parse()
                .with_context(|| format!("`{k}` must be a number, got `{v}`")),
        }
    }

    pub fn list(&self, k: &str) -> Result<Vec<String>> {
        Ok(self.get(k)?.map(|v| split_list(&v)).unwrap_or_default())
    }

    /// Classifies every key with `classify`; returns the unsupported and unknown ones.
    pub fn check(&self, classify: impl Fn(&str) -> Option<KeyClass>) -> Checked {
        let mut c = Checked::default();
        for k in self.values.keys() {
            match classify(k) {
                Some(KeyClass::Supported | KeyClass::Mapped) => {}
                Some(KeyClass::NotApplicable) => c.not_applicable.push(k.clone()),
                Some(KeyClass::Unsupported) => c.unsupported.push(k.clone()),
                None => c.unknown.push(k.clone()),
            }
        }
        c
    }
}

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct Checked {
    pub not_applicable: Vec<String>,
    pub unsupported: Vec<String>,
    pub unknown: Vec<String>,
}

/// Splits a Debezium list value on commas that are not escaped with a backslash.
pub fn split_list(v: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = v.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.peek() == Some(&',') => {
                cur.push(',');
                chars.next();
            }
            ',' => {
                if !cur.trim().is_empty() {
                    out.push(cur.trim().to_string());
                }
                cur.clear();
            }
            _ => cur.push(c),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn placeholders_resolve_inside_a_value() {
        unsafe { std::env::set_var("EKOS_CDC_TEST_SECRET_X", "s3cr3t") };
        assert_eq!(
            super::resolve("root:${env:EKOS_CDC_TEST_SECRET_X}").unwrap(),
            "root:s3cr3t"
        );
        assert_eq!(
            super::resolve(" ${env:EKOS_CDC_TEST_SECRET_X} ").unwrap(),
            "s3cr3t"
        );
        assert_eq!(super::resolve("plain ${not}").unwrap(), "plain ${not}");
        assert!(super::resolve("${env:EKOS_CDC_TEST_UNSET_Y}").is_err());
    }

    use super::*;

    #[test]
    fn properties_json_and_toml_read_the_same_keys() {
        let dir = std::env::temp_dir().join(format!("cdc-core-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("a.properties");
        std::fs::write(
            &p,
            "# c\ntopic.prefix = erp\ntable.include.list=APP.A,\\\n  APP.B\nname: x\n",
        )
        .unwrap();
        let j = dir.join("a.json");
        std::fs::write(&j, r#"{"name":"x","config":{"topic.prefix":"erp","table.include.list":"APP.A,APP.B","tasks.max":1}}"#).unwrap();
        let t = dir.join("a.toml");
        std::fs::write(&t, "name = \"x\"\n\"topic.prefix\" = \"erp\"\n[table.include]\nlist = [\"APP.A\", \"APP.B\"]\n").unwrap();
        for f in [&p, &j, &t] {
            let c = Config::load(f).unwrap();
            assert_eq!(
                c.get("topic.prefix").unwrap().as_deref(),
                Some("erp"),
                "{f:?}"
            );
            assert_eq!(
                c.list("table.include.list").unwrap(),
                vec!["APP.A", "APP.B"],
                "{f:?}"
            );
            assert_eq!(c.get("name").unwrap().as_deref(), Some("x"));
        }
        assert_eq!(
            Config::load(&j)
                .unwrap()
                .get("tasks.max")
                .unwrap()
                .as_deref(),
            Some("1")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn environment_overrides_and_secret_references() {
        let mut c = Config::from_map(BTreeMap::from([(
            "database.password".into(),
            "file".into(),
        )]));
        c.apply_env(
            [
                ("EKOS_CDC_DATABASE_PASSWORD".to_string(), "env".to_string()),
                ("OTHER".into(), "x".into()),
            ]
            .into_iter(),
        );
        assert_eq!(c.get("database.password").unwrap().as_deref(), Some("env"));
        c.apply_env([("EKOS_CDC_SNAPSHOT_MODE".to_string(), "no_data".to_string())].into_iter());
        assert_eq!(c.get("snapshot.mode").unwrap().as_deref(), Some("no_data"));
        c.apply_env([("EKOS_CDC_LOG".to_string(), "debug".to_string())].into_iter());
        assert!(c.get("log").unwrap().is_none());
        let dir = std::env::temp_dir().join(format!("cdc-core-secret-{}", std::process::id()));
        std::fs::write(&dir, "s3cret\n").unwrap();
        c.set("database.password", &format!("${{file:{}}}", dir.display()));
        assert_eq!(
            c.get("database.password").unwrap().as_deref(),
            Some("s3cret")
        );
        let _ = std::fs::remove_file(&dir);
    }

    #[test]
    fn lists_honour_escaped_commas() {
        assert_eq!(split_list(r"a\,b, c ,,d"), vec!["a,b", "c", "d"]);
    }

    #[test]
    fn check_lists_unknown_and_unsupported() {
        let c = Config::from_map(BTreeMap::from([
            ("a".into(), "1".into()),
            ("b".into(), "1".into()),
            ("c".into(), "1".into()),
        ]));
        let r = c.check(|k| match k {
            "a" => Some(KeyClass::Supported),
            "b" => Some(KeyClass::Unsupported),
            _ => None,
        });
        assert_eq!(
            (r.unsupported, r.unknown),
            (vec!["b".to_string()], vec!["c".to_string()])
        );
    }
}
