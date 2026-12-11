//! Engine descriptors for the JDBC bridge.
//!
//! One TOML file per database, in the spirit of DBeaver's `driver.xml`: the URL template, the JDBC
//! driver class, its jars, the paging syntax, and which UI features the engine can offer. The app
//! registers **one driver per descriptor**, so Hive and Spark appear as their own engines in the
//! connection window instead of a single generic "JDBC" entry.
//!
//! Descriptors are data, not code: a user can drop a file into the `drivers` directory under the
//! app's config directory to add an engine without rebuilding. That is what the `DriverSource`
//! extension point (`AGENTS.md`, "Extensibility requirements") was reserved for.

use std::path::PathBuf;

use rustgrid_core::{DriverCapabilities, DriverCapability};
use serde::Deserialize;

/// The paging syntax the engine's SQL accepts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Paging {
    /// `LIMIT offset,rows`. MySQL and Hive (Hive 2.0+ honours the offset). Hive has no `OFFSET`
    /// keyword at all, so this is the only form that parses there.
    LimitOffsetComma,
    /// `LIMIT rows OFFSET offset`. PostgreSQL, Spark SQL 4.0+, Trino, ClickHouse, DB2 LUW 11+.
    #[default]
    LimitOffset,
    /// `OFFSET offset ROWS FETCH NEXT rows ROWS ONLY`. SQL Server, Oracle 12c+.
    OffsetFetch,
}

impl Paging {
    /// The clause appended to a `SELECT` for one page.
    pub fn clause(self, offset: u64, limit: u64) -> String {
        match self {
            Paging::LimitOffsetComma => format!("LIMIT {offset},{limit}"),
            Paging::LimitOffset => format!("LIMIT {limit} OFFSET {offset}"),
            Paging::OffsetFetch => format!("OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY"),
        }
    }
}

fn default_quote() -> String {
    "`".to_string()
}

/// One JDBC database's descriptor.
#[derive(Debug, Clone, Deserialize)]
pub struct JdbcSpec {
    /// Stable driver id, e.g. `hive`. Must not collide with a built-in driver.
    pub id: String,
    /// The name shown in the connection window, e.g. `Apache Hive`.
    pub name: String,
    /// URL template; `{host}`, `{port}` and `{database}` are substituted.
    pub url: String,
    /// The JDBC driver class, e.g. `org.apache.hive.jdbc.HiveDriver`.
    pub class: String,
    #[serde(default)]
    pub port: u16,
    #[serde(default)]
    pub user: String,
    /// Driver jars. `~` is expanded; a relative path is resolved against this file's folder.
    #[serde(default)]
    pub jars: Vec<String>,
    /// The folder this descriptor was read from, so a relative `jars` entry can be resolved
    /// against it. `None` for an embedded descriptor, which has no folder.
    #[serde(skip)]
    pub base_dir: Option<std::path::PathBuf>,
    #[serde(default = "default_quote")]
    pub quote: String,
    #[serde(default)]
    pub paging: Paging,
    /// `schemas`, `views`, `users`, `routines`, `events`, `database_management`, `read_only_grid`.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Override the database list (a single-column query). Tables and columns always come from
    /// JDBC's `DatabaseMetaData`, whose shape every driver reports consistently.
    #[serde(default)]
    pub databases_sql: Option<String>,
    /// Override the DDL shown in the info pane. `{database}` and `{table}` are substituted.
    #[serde(default)]
    pub ddl_sql: Option<String>,
    /// How a statement switches the current database. `{database}` is substituted.
    ///
    /// Unset means the bridge calls `Connection.setCatalog`, which is right for engines whose
    /// databases are JDBC catalogs. Hive, Spark and Impala need `USE {database}` because their
    /// drivers ignore `setCatalog`.
    #[serde(default)]
    pub use_sql: Option<String>,
    /// How 清空表 empties a table. `{table}` (already quoted and qualified) is substituted.
    ///
    /// Unset means `DELETE FROM {table}`. Engines that only accept `TRUNCATE` (Hive, Spark,
    /// Impala) set it, because a plain `DELETE` is a parse error there.
    #[serde(default)]
    pub empty_sql: Option<String>,
    /// Whether the grid may ask for a row count. `COUNT(*)` scans the whole table on a
    /// warehouse, so those engines turn it off and the status line simply omits the total.
    #[serde(default = "default_true")]
    pub count_rows: bool,
    /// Whether a table name carries its schema (`schema.table`). Engines whose databases are
    /// catalogs and whose tables live in a schema (Trino, Presto) need it; MySQL/Hive do not.
    #[serde(default)]
    pub schema_in_table_name: bool,
    /// JDBC connection properties, merged into the driver's `Properties`. This is how Kerberos,
    /// TLS and engine-specific switches are supplied without a code path for each:
    ///
    /// ```toml
    /// [properties]
    /// "hive.server2.authentication" = "KERBEROS"
    /// principal = "hive/_HOST@EXAMPLE.COM"
    /// ```
    #[serde(default)]
    pub properties: std::collections::BTreeMap<String, String>,
}

fn default_true() -> bool {
    true
}

impl JdbcSpec {
    /// The identifier quote character. A JDBC engine always quotes with one character.
    pub fn quote_char(&self) -> char {
        self.quote.chars().next().unwrap_or('`')
    }

    /// Quote one identifier, doubling any embedded quote.
    pub fn quote_identifier(&self, name: &str) -> String {
        let quote = self.quote_char();
        let mut quoted = String::with_capacity(name.len() + 2);
        quoted.push(quote);
        for ch in name.chars() {
            if ch == quote {
                quoted.push(quote);
            }
            quoted.push(ch);
        }
        quoted.push(quote);
        quoted
    }

    /// A qualified `table` reference: `db`.`table`, or just the table when the database is empty.
    pub fn table_ref(&self, database: &str, table: &str) -> String {
        let table = table
            .split('.')
            .map(|part| self.quote_identifier(part))
            .collect::<Vec<_>>()
            .join(".");
        if database.trim().is_empty() {
            table
        } else {
            format!("{}.{table}", self.quote_identifier(database.trim()))
        }
    }

    /// The connection URL for one profile.
    pub fn url_for(&self, host: &str, port: u16, database: &str) -> String {
        let port = if port == 0 { self.port } else { port };
        self.url
            .replace("{host}", host.trim())
            .replace("{port}", &port.to_string())
            .replace("{database}", database.trim())
    }

    /// Resolve one `jars` entry: `~` is the home directory, and a relative path is relative to
    /// the descriptor's folder. A built-in descriptor has no folder, so its relative entries stay
    /// as written (they would resolve against the process's working directory).
    pub fn resolve_jar(&self, jar: &str) -> String {
        let jar = jar.trim();
        if let Some(rest) = jar.strip_prefix("~/").or_else(|| jar.strip_prefix("~\\"))
            && let Some(home) = directories::UserDirs::new()
        {
            return home.home_dir().join(rest).display().to_string();
        }
        let path = std::path::Path::new(jar);
        if path.is_absolute() {
            return jar.to_string();
        }
        match &self.base_dir {
            Some(base) => base.join(path).display().to_string(),
            None => jar.to_string(),
        }
    }

    /// The statement that switches the current database, or `None` when the driver's
    /// `setCatalog` is the right mechanism.
    pub fn use_statement(&self, database: &str) -> Option<String> {
        self.use_sql
            .as_ref()
            .map(|template| template.replace("{database}", database))
    }

    /// The statement 清空表 runs, with `table` already quoted and qualified.
    pub fn empty_statement(&self, table: &str) -> String {
        match &self.empty_sql {
            Some(template) => template.replace("{table}", table),
            None => format!("DELETE FROM {table}"),
        }
    }

    /// The capability set the descriptor declares.
    pub fn capabilities(&self) -> DriverCapabilities {
        let mut set = DriverCapabilities::none();
        for name in &self.capabilities {
            let capability = match name.trim().to_ascii_lowercase().as_str() {
                "database_management" | "databases" => DriverCapability::DatabaseManagement,
                "users" => DriverCapability::Users,
                "routines" => DriverCapability::Routines,
                "schemas" => DriverCapability::Schemas,
                "events" => DriverCapability::Events,
                "views" => DriverCapability::Views,
                "read_only_grid" => DriverCapability::ReadOnlyGrid,
                other => {
                    tracing::warn!("jdbc descriptor {}: unknown capability {other}", self.id);
                    continue;
                }
            };
            set = set.with(capability);
        }
        set
    }

    /// Whether the descriptor turns one capability on.
    pub fn has(&self, capability: DriverCapability) -> bool {
        self.capabilities().has(capability)
    }

    /// Reject a descriptor that could only fail later, with a message naming the file.
    fn validate(&self, source: &str) -> Result<(), String> {
        for (field, value) in [
            ("id", &self.id),
            ("name", &self.name),
            ("url", &self.url),
            ("class", &self.class),
        ] {
            if value.trim().is_empty() {
                return Err(format!("{source}: `{field}` must not be empty"));
            }
        }
        if !self.url.contains("jdbc:") {
            return Err(format!(
                "{source}: `url` must be a JDBC URL, got {}",
                self.url
            ));
        }
        Ok(())
    }
}

/// Descriptors compiled into the binary.
const EMBEDDED: &[(&str, &str)] = &[
    ("hive", include_str!("../dialects/hive.toml")),
    ("spark", include_str!("../dialects/spark.toml")),
    ("trino", include_str!("../dialects/trino.toml")),
    ("impala", include_str!("../dialects/impala.toml")),
];

/// The directory a user drops extra descriptors into.
pub fn user_dir() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "rustgrid").map(|dirs| dirs.config_dir().join("drivers"))
}

/// Every descriptor this build can offer: the embedded ones, then the user's directory, where a
/// file with the same `id` replaces the embedded one.
///
/// A malformed file is logged and skipped — one bad descriptor must not take the others down.
pub fn load_all() -> Vec<JdbcSpec> {
    let mut specs: Vec<JdbcSpec> = Vec::new();

    for (source, text) in EMBEDDED {
        match parse(text, source) {
            Ok(spec) => specs.push(spec),
            Err(error) => tracing::warn!("{error}"),
        }
    }

    if let Some(dir) = user_dir()
        && let Ok(entries) = std::fs::read_dir(&dir)
    {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "toml")
                && let Ok(text) = std::fs::read_to_string(&path)
            {
                match parse(&text, &path.display().to_string()) {
                    Ok(mut spec) => {
                        // Relative jar paths are relative to the file the user wrote them in.
                        spec.base_dir = path.parent().map(std::path::Path::to_path_buf);
                        if let Some(slot) = specs.iter_mut().find(|existing| existing.id == spec.id)
                        {
                            *slot = spec;
                        } else {
                            specs.push(spec);
                        }
                    }
                    Err(error) => tracing::warn!("{error}"),
                }
            }
        }
    }

    specs.sort_by(|a, b| {
        a.name
            .to_ascii_lowercase()
            .cmp(&b.name.to_ascii_lowercase())
    });
    specs
}

fn parse(text: &str, source: &str) -> Result<JdbcSpec, String> {
    let spec: JdbcSpec = toml::from_str(text).map_err(|error| format!("{source}: {error}"))?;
    spec.validate(source)?;
    Ok(spec)
}

/// Parse a jar list typed into the connection form: one path per line or separated by `;`.
pub fn parse_jars(text: &str) -> Vec<String> {
    text.split([';', '\n'])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::to_string)
        .collect()
}

/// Parse `key=value` properties typed into the connection form: one per line or separated by `;`.
///
/// A blank line and a `#` comment are skipped. Only the first `=` splits, so a value may contain
/// more of them; a value may not contain `;`, which is the separator.
pub fn parse_properties(text: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for entry in text.split([';', '\n']) {
        let entry = entry.trim();
        if entry.is_empty() || entry.starts_with('#') {
            continue;
        }
        let Some((key, value)) = entry.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        pairs.push((key.to_string(), value.trim().to_string()));
    }
    pairs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_embedded_descriptors_are_valid() {
        let specs = load_all();
        assert!(
            specs.len() >= 4,
            "expected the embedded engines, got {}",
            specs.len()
        );
        for spec in &specs {
            assert!(spec.url.contains("jdbc:"), "{}: {}", spec.id, spec.url);
            assert!(
                !spec.class.trim().is_empty(),
                "{}: no driver class",
                spec.id
            );
        }
        let hive = specs.iter().find(|spec| spec.id == "hive").expect("hive");
        assert_eq!(hive.paging, Paging::LimitOffsetComma);
        assert_eq!(hive.quote_identifier("default"), "`default`");
        assert_eq!(
            hive.url_for("hive.local", 0, "default"),
            "jdbc:hive2://hive.local:10000/default"
        );
    }

    #[test]
    fn paging_follows_the_engine() {
        assert_eq!(Paging::LimitOffsetComma.clause(20, 50), "LIMIT 20,50");
        assert_eq!(Paging::LimitOffset.clause(20, 50), "LIMIT 50 OFFSET 20");
        assert_eq!(
            Paging::OffsetFetch.clause(20, 50),
            "OFFSET 20 ROWS FETCH NEXT 50 ROWS ONLY"
        );
    }

    #[test]
    fn a_quote_inside_an_identifier_is_doubled() {
        let spec: JdbcSpec = toml::from_str(
            "id=\"x\"\nname=\"X\"\nurl=\"jdbc:x://{host}\"\nclass=\"X\"\nquote=\"\\\"\"\n",
        )
        .expect("parse");
        assert_eq!(spec.quote_identifier("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn a_relative_jar_resolves_against_the_descriptor() {
        let mut spec: JdbcSpec =
            toml::from_str("id=\"x\"\nname=\"X\"\nurl=\"jdbc:x://{host}\"\nclass=\"X\"\n")
                .expect("parse");

        let absolute = std::env::temp_dir().join("a.jar").display().to_string();
        assert_eq!(spec.resolve_jar(&absolute), absolute);

        // A built-in descriptor has no folder, so a relative entry stays as written.
        assert_eq!(spec.resolve_jar("lib/a.jar"), "lib/a.jar");

        // A user descriptor resolves it against the folder the file lives in.
        spec.base_dir = Some(std::path::PathBuf::from("C:/conf/drivers"));
        assert_eq!(
            std::path::Path::new(&spec.resolve_jar("lib/a.jar")),
            std::path::Path::new("C:/conf/drivers").join("lib/a.jar")
        );
    }

    #[test]
    fn a_descriptor_without_a_jdbc_url_is_rejected() {
        let text = "id=\"x\"\nname=\"X\"\nurl=\"http://host\"\nclass=\"X\"\n";
        assert!(parse(text, "test.toml").is_err());
    }

    #[test]
    fn form_text_parses_jars_and_properties() {
        // Both accept one entry per line or `;`-separated, which is what the form's two fields say.
        assert_eq!(
            parse_jars("~/jdbc/a.jar; ~/jdbc/b.jar\n\n"),
            vec!["~/jdbc/a.jar", "~/jdbc/b.jar"]
        );
        assert_eq!(
            parse_properties("# comment\nprincipal=hive/_HOST@EXAMPLE.COM\nssl=true;timeout=30"),
            vec![
                (
                    "principal".to_string(),
                    "hive/_HOST@EXAMPLE.COM".to_string()
                ),
                ("ssl".to_string(), "true".to_string()),
                ("timeout".to_string(), "30".to_string()),
            ]
        );
        // Only the first `=` splits, so a value may contain one; a line without `=` is skipped.
        assert_eq!(
            parse_properties("password=a=b"),
            vec![("password".to_string(), "a=b".to_string())]
        );
        assert!(parse_properties("garbage").is_empty());
    }
}
