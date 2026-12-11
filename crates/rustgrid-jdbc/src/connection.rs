//! The [`Connection`] implementation backed by the Java bridge.
//!
//! Every method turns into either one SQL statement or one `DatabaseMetaData` call inside the
//! bridge. Values keep their type across the wire (integer, float, boolean, bytes, text, NULL), so
//! the grid sorts and sums numbers rather than strings.
//!
//! Statements on **one** connection are serialized (a `java.sql.Connection` is not safe for two
//! concurrent statements), while different connections run in parallel. Every wait is bounded by
//! the connection's 查询超时, and a timeout cancels the statement server-side instead of leaving it
//! running.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rustgrid_core::{
    BackupObjectKind, CellValue, ColumnDef, ColumnInfo, Connection, ConnectionConfig, DatabaseInfo,
    DatabaseOptions, DriverId, Error, FilterNode, ObjectDump, ObjectKind, PageRequest, QueryResult,
    Result, RowInsert, RowUpdate, TableInfo, TableOptions, TablePage, TableSchema, TableStatus,
};

use crate::bridge::{self, Cell, Reply, SharedBridge};
use crate::spec::{self, JdbcSpec};
use crate::sql;

/// The column types the table designer offers. The designer is not enabled for a JDBC engine, so
/// this list only feeds the type dropdown of any generic surface that asks for it.
const COLUMN_TYPES: &[&str] = &[
    "VARCHAR(255)",
    "CHAR(1)",
    "TEXT",
    "TINYINT",
    "SMALLINT",
    "INT",
    "BIGINT",
    "DECIMAL(18,4)",
    "DOUBLE",
    "FLOAT",
    "BOOLEAN",
    "DATE",
    "TIMESTAMP",
    "BINARY",
];

/// How long a metadata call may take before it is abandoned.
const METADATA_TIMEOUT: Duration = Duration::from_secs(120);

/// How long closing a connection may take. It must never wait behind a running statement.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Distinguishes the connections one bridge process carries.
static CONNECTION_SEQ: AtomicU64 = AtomicU64::new(1);

/// A live JDBC connection: one `java.sql.Connection` inside the shared JVM.
pub struct JdbcConnection {
    spec: Arc<JdbcSpec>,
    bridge: SharedBridge,
    /// The id this connection has inside the bridge.
    conn: String,
    /// Serializes statements on this connection; the JVM runs connections in parallel.
    statement: Arc<Mutex<()>>,
    /// The database the session is currently switched to, so `USE` runs once per change rather
    /// than before every statement.
    database: Mutex<String>,
    /// Column metadata per `(database, table)`, so paging a grid does not re-ask the bridge for
    /// the same column list on every page. DDL that changes a table drops its entry.
    column_cache: Mutex<HashMap<(String, String), Vec<ColumnInfo>>>,
    read_only: bool,
    query_timeout: Option<Duration>,
}

impl JdbcConnection {
    /// Start (or join) the bridge, open the JDBC connection, and keep both for the connection's
    /// lifetime.
    pub(crate) async fn open(spec: Arc<JdbcSpec>, config: &ConnectionConfig) -> Result<Self> {
        let database = config.database.clone().unwrap_or_default();
        let url = spec.url_for(&config.host, config.port, &database);
        // The descriptor's jars, then whatever the connection's own field adds (a different
        // cluster often needs a different driver version).
        let mut jar_list: Vec<String> = spec.jars.clone();
        jar_list.extend(spec::parse_jars(
            config
                .options
                .get("jdbc.jars")
                .map(String::as_str)
                .unwrap_or_default(),
        ));
        let mut seen = std::collections::HashSet::new();
        let jars = jar_list
            .into_iter()
            .map(|jar| spec.resolve_jar(&jar))
            .filter(|jar| seen.insert(jar.clone()))
            .collect::<Vec<_>>()
            .join(";");

        let bridge = tokio::task::spawn_blocking(bridge::shared)
            .await
            .map_err(|error| {
                Error::Connection(format!("the JDBC bridge task failed: {error}"))
            })??;

        let conn = format!("c{}", CONNECTION_SEQ.fetch_add(1, Ordering::Relaxed));

        let mut args = vec![
            url,
            spec.class.clone(),
            jars,
            config.username.clone(),
            config.password.clone().unwrap_or_default(),
        ];
        // Descriptor properties carry Kerberos, TLS and engine switches without a code path each;
        // the connection's own field overrides them per profile.
        let mut properties = spec.properties.clone();
        for (key, value) in spec::parse_properties(
            config
                .options
                .get("jdbc.properties")
                .map(String::as_str)
                .unwrap_or_default(),
        ) {
            properties.insert(key, value);
        }
        for (key, value) in &properties {
            args.push(key.clone());
            args.push(value.clone());
        }

        let connection = Self {
            spec,
            bridge,
            conn,
            statement: Arc::new(Mutex::new(())),
            database: Mutex::new(database),
            column_cache: Mutex::new(HashMap::new()),
            read_only: config.settings.read_only,
            query_timeout: config.settings.query_timeout.map(Duration::from_secs),
        };

        // A Kerberos handshake can take a while; an unset timeout must not mean "forever".
        let connect_timeout = config
            .settings
            .connect_timeout
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(60));
        connection.call("open", args, Some(connect_timeout)).await?;
        Ok(connection)
    }

    /// One request, serialized against this connection's other statements.
    async fn call(
        &self,
        op: &'static str,
        args: Vec<String>,
        timeout: Option<Duration>,
    ) -> Result<Reply> {
        let bridge = self.bridge.clone();
        let conn = self.conn.clone();
        let statement = self.statement.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = statement.lock().unwrap_or_else(|error| error.into_inner());
            bridge.call(&conn, op, &args, timeout)
        })
        .await
        .map_err(|error| Error::Connection(format!("the JDBC bridge task failed: {error}")))?
    }

    /// One request that must not queue behind a running statement (`cancel`, `close`).
    async fn call_now(
        &self,
        op: &'static str,
        args: Vec<String>,
        timeout: Option<Duration>,
    ) -> Result<Reply> {
        let bridge = self.bridge.clone();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || bridge.call(&conn, op, &args, timeout))
            .await
            .map_err(|error| Error::Connection(format!("the JDBC bridge task failed: {error}")))?
    }

    /// Run one statement with binds. A `None` bind crosses as a NUL field, which the bridge turns
    /// into `setNull`.
    async fn query(&self, sql: &str, binds: &[Option<String>]) -> Result<Reply> {
        let mut args = Vec::with_capacity(binds.len() + 2);
        args.push(sql.to_string());
        // The statement's own timeout: the driver stops it server-side, so the connection is not
        // left with a query running after the caller gave up.
        args.push(
            self.query_timeout
                .map(|timeout| timeout.as_secs())
                .unwrap_or(0)
                .to_string(),
        );
        args.extend(
            binds
                .iter()
                .map(|value| value.clone().unwrap_or_else(|| "\u{0}".to_string())),
        );
        // Wait a little longer than the statement itself, so the driver's own timeout error is
        // what the user sees rather than a client-side "gave up".
        let wait = self
            .query_timeout
            .map(|timeout| timeout + Duration::from_secs(15));
        self.call("query", args, wait).await
    }

    /// Run a statement whose result does not matter (DDL, DML without a grid).
    async fn execute(&self, sql: &str) -> Result<()> {
        self.query(sql, &[]).await.map(|_| ())
    }

    /// Switch the session to `database`, once per change. Engines whose drivers ignore
    /// `setCatalog` declare a `use_sql` statement; the rest go through JDBC's own call.
    async fn use_database(&self, database: &str) -> Result<()> {
        let database = database.trim();
        if database.is_empty() {
            return Ok(());
        }
        {
            let current = self
                .database
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if current.as_str() == database {
                return Ok(());
            }
        }
        match self.spec.use_statement(database) {
            Some(statement) => self.execute(&statement).await?,
            None => {
                self.call(
                    "catalog",
                    vec![database.to_string()],
                    Some(METADATA_TIMEOUT),
                )
                .await?;
            }
        }
        *self
            .database
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = database.to_string();
        Ok(())
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(Error::Query(
                "This connection is read-only; turn off read-only in the connection settings."
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn meta(&self, kind: &str, database: &str, table: &str) -> Vec<String> {
        vec![kind.to_string(), database.to_string(), table.to_string()]
    }

    fn current_database(&self) -> String {
        self.database
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    /// Forget every cached column list. A statement run through the SQL editor can change any
    /// table's shape (`ALTER TABLE`, a replacement view, ...), so the targeted invalidation in
    /// `forget_columns` is not enough there.
    fn clear_column_cache(&self) {
        self.column_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }

    /// Forget the cached columns of one table after a DDL change to it.
    fn forget_columns(&self, database: &str, table: &str) {
        self.column_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&(database.to_string(), table.to_string()));
    }
}

fn value_of(cell: &Cell) -> CellValue {
    match cell {
        Cell::Null => CellValue::Null,
        Cell::Int(value) => CellValue::Int(*value),
        Cell::Float(value) => CellValue::Float(*value),
        Cell::Bool(value) => CellValue::Bool(*value),
        Cell::Text(value) => CellValue::Text(value.clone()),
        Cell::Bytes(value) => CellValue::Bytes(value.clone()),
    }
}

fn cells(reply: &Reply) -> Vec<Vec<CellValue>> {
    reply
        .rows
        .iter()
        .map(|row| row.iter().map(value_of).collect())
        .collect()
}

fn columns_of(reply: &Reply) -> Vec<ColumnInfo> {
    reply
        .columns
        .iter()
        .map(|name| ColumnInfo {
            name: name.clone(),
            data_type: String::new(),
            nullable: true,
            primary_key: false,
            auto_increment: false,
            generated: false,
            comment: String::new(),
        })
        .collect()
}

/// One text cell of a metadata row.
fn text_at(row: &[Cell], index: usize) -> Option<String> {
    row.get(index).and_then(Cell::text)
}

#[async_trait]
impl Connection for JdbcConnection {
    fn driver_id(&self) -> DriverId {
        DriverId::new(self.spec.id.clone())
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        let reply = match &self.spec.databases_sql {
            Some(sql) => {
                let sql = sql.replace("{database}", &self.current_database());
                self.query(&sql, &[]).await?
            }
            None => {
                self.call(
                    "meta",
                    self.meta("databases", "", ""),
                    Some(METADATA_TIMEOUT),
                )
                .await?
            }
        };
        let mut names: Vec<String> = reply
            .rows
            .iter()
            .filter_map(|row| text_at(row, 0))
            .filter(|name| !name.trim().is_empty())
            .collect();
        names.sort_by_key(|name| name.to_ascii_lowercase());
        names.dedup();
        Ok(names
            .into_iter()
            .map(|name| DatabaseInfo { name })
            .collect())
    }

    async fn list_tables(&self, database: &str) -> Result<Vec<TableInfo>> {
        let reply = self
            .call(
                "meta",
                self.meta("tables", database, ""),
                Some(METADATA_TIMEOUT),
            )
            .await?;
        let mut tables: Vec<TableInfo> = reply
            .rows
            .iter()
            .filter_map(|row| {
                let mut name = text_at(row, 0)?;
                let schema = text_at(row, 1).unwrap_or_default();
                let kind = text_at(row, 2).unwrap_or_default();
                // A catalog/schema engine's table names carry their schema, so `table_ref` can
                // address them without another level in the model.
                if self.spec.schema_in_table_name && !schema.trim().is_empty() {
                    name = format!("{schema}.{name}");
                }
                Some(TableInfo {
                    name,
                    kind: if kind.to_ascii_uppercase().contains("VIEW") {
                        ObjectKind::View
                    } else {
                        ObjectKind::Table
                    },
                    updatable: true,
                })
            })
            .collect();
        tables.sort_by_key(|table| table.name.to_ascii_lowercase());
        Ok(tables)
    }

    async fn columns(&self, database: &str, table: &str) -> Result<Vec<ColumnInfo>> {
        let key = (database.to_string(), table.to_string());
        if let Some(cached) = self
            .column_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&key)
        {
            return Ok(cached.clone());
        }
        let reply = self
            .call(
                "meta",
                self.meta("columns", database, table),
                Some(METADATA_TIMEOUT),
            )
            .await?;
        let columns: Vec<ColumnInfo> = reply
            .rows
            .iter()
            .filter_map(|row| {
                let name = text_at(row, 0)?;
                Some(ColumnInfo {
                    name,
                    data_type: text_at(row, 1).unwrap_or_default(),
                    nullable: text_at(row, 2).as_deref() != Some("NO"),
                    primary_key: text_at(row, 3).as_deref() == Some("YES"),
                    auto_increment: text_at(row, 4).as_deref() == Some("YES"),
                    generated: false,
                    comment: text_at(row, 5).unwrap_or_default(),
                })
            })
            .collect();
        self.column_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(key, columns.clone());
        Ok(columns)
    }

    async fn fetch_page(
        &self,
        database: &str,
        table: &str,
        page: PageRequest,
    ) -> Result<TablePage> {
        let columns = self.columns(database, table).await?;
        let page_size = page.page_size.max(1);
        let (statement, binds) = sql::page_sql(
            &self.spec,
            database,
            table,
            page.offset(),
            page_size,
            &page.order_by,
            &page.filter,
        );
        let reply = self.query(&statement, &binds).await?;
        let total_rows = if page.skip_total {
            None
        } else {
            self.count_rows(database, table, &page.filter)
                .await
                .ok()
                .flatten()
        };
        Ok(TablePage {
            columns,
            rows: cells(&reply),
            page: page.page,
            page_size,
            total_rows,
        })
    }

    async fn count_rows(
        &self,
        database: &str,
        table: &str,
        filter: &[FilterNode],
    ) -> Result<Option<u64>> {
        // `COUNT(*)` scans the whole table on a warehouse engine; the descriptor turns it off and
        // the status line omits the total.
        if !self.spec.count_rows {
            return Ok(None);
        }
        let (statement, binds) = sql::count_sql(&self.spec, database, table, filter);
        let reply = self.query(&statement, &binds).await?;
        Ok(reply
            .first_cell()
            .and_then(|value| value.trim().parse::<u64>().ok()))
    }

    async fn update_rows(&self, database: &str, table: &str, updates: &[RowUpdate]) -> Result<()> {
        self.ensure_writable()?;
        for update in updates {
            let (statement, binds) =
                sql::update_sql(&self.spec, database, table, &update.set, &update.keys);
            self.query(&statement, &binds).await?;
        }
        Ok(())
    }

    async fn insert_rows(&self, database: &str, table: &str, rows: &[RowInsert]) -> Result<()> {
        self.ensure_writable()?;
        for row in rows {
            if row.values.is_empty() {
                continue;
            }
            let (statement, binds) = sql::insert_sql(&self.spec, database, table, &row.values);
            self.query(&statement, &binds).await?;
        }
        Ok(())
    }

    async fn delete_rows(
        &self,
        database: &str,
        table: &str,
        keys: &[Vec<(String, Option<String>)>],
    ) -> Result<()> {
        self.ensure_writable()?;
        for key in keys {
            let (statement, binds) = sql::delete_sql(&self.spec, database, table, key);
            self.query(&statement, &binds).await?;
        }
        Ok(())
    }

    async fn execute_query(&self, database: Option<&str>, sql: &str) -> Result<QueryResult> {
        // Arbitrary SQL may redefine a table, so cached column metadata must not outlive it.
        self.clear_column_cache();
        if let Some(database) = database {
            self.use_database(database).await?;
        }
        let reply = self.query(sql, &[]).await?;
        Ok(QueryResult {
            statement: sql.trim().to_string(),
            columns: columns_of(&reply),
            rows: cells(&reply),
            rows_affected: reply.affected,
            has_result_set: !reply.columns.is_empty(),
            truncated: reply.truncated,
            last_insert_id: None,
        })
    }

    async fn execute_query_many(
        &self,
        database: Option<&str>,
        sql: &str,
    ) -> Result<Vec<QueryResult>> {
        if let Some(database) = database {
            self.use_database(database).await?;
        }
        let mut results = Vec::new();
        for statement in rustgrid_core::split::split_statements(sql) {
            if statement.trim().is_empty() {
                continue;
            }
            let result = self.execute_query(None, &statement).await?;
            if result.has_result_set {
                results.push(result);
            }
        }
        Ok(results)
    }

    async fn create_database(&self, name: &str, options: &DatabaseOptions) -> Result<()> {
        self.ensure_writable()?;
        self.execute(&self.create_database_sql(name, options)).await
    }

    fn create_database_sql(&self, name: &str, _options: &DatabaseOptions) -> String {
        format!("CREATE DATABASE {}", self.spec.quote_identifier(name))
    }

    async fn drop_database(&self, name: &str) -> Result<()> {
        self.ensure_writable()?;
        self.execute(&format!(
            "DROP DATABASE {}",
            self.spec.quote_identifier(name)
        ))
        .await
    }

    async fn drop_table(&self, database: &str, table: &str) -> Result<()> {
        self.ensure_writable()?;
        self.execute(&format!(
            "DROP TABLE {}",
            self.spec.table_ref(database, table)
        ))
        .await?;
        self.forget_columns(database, table);
        Ok(())
    }

    async fn empty_table(&self, database: &str, table: &str) -> Result<()> {
        self.ensure_writable()?;
        // Hive/Spark/Impala reject `DELETE` without ACID tables; their descriptor names the
        // statement that works there.
        let statement = self
            .spec
            .empty_statement(&self.spec.table_ref(database, table));
        self.execute(&statement).await
    }

    async fn truncate_table(&self, database: &str, table: &str) -> Result<()> {
        self.ensure_writable()?;
        self.execute(&format!(
            "TRUNCATE TABLE {}",
            self.spec.table_ref(database, table)
        ))
        .await
    }

    async fn rename_table(&self, database: &str, table: &str, new_name: &str) -> Result<()> {
        self.ensure_writable()?;
        self.execute(&format!(
            "ALTER TABLE {} RENAME TO {}",
            self.spec.table_ref(database, table),
            self.spec.quote_identifier(new_name)
        ))
        .await?;
        self.forget_columns(database, table);
        self.forget_columns(database, new_name);
        Ok(())
    }

    /// A JDBC engine has no portable charset/collation/owner model; the dialog only asks for the
    /// name, so there is nothing to load.
    async fn database_options(&self, _name: &str) -> Result<DatabaseOptions> {
        Ok(DatabaseOptions::default())
    }

    async fn server_version(&self) -> Result<String> {
        let reply = self
            .call("version", Vec::new(), Some(Duration::from_secs(30)))
            .await?;
        Ok(reply.first_cell().unwrap_or_default())
    }

    async fn session_count(&self) -> Result<u64> {
        Ok(0)
    }

    async fn table_status(&self, _database: &str, _table: &str) -> Result<TableStatus> {
        Ok(TableStatus::default())
    }

    async fn object_ddl(
        &self,
        database: &str,
        name: &str,
        _is_view: bool,
    ) -> Result<Option<String>> {
        let Some(template) = &self.spec.ddl_sql else {
            return Ok(None);
        };
        let statement = template
            .replace("{database}", database)
            .replace("{table}", name);
        let reply = self.query(&statement, &[]).await?;
        // `SHOW CREATE TABLE` returns (name, ddl); take the longest cell, which is the script.
        let ddl = reply
            .rows
            .first()
            .map(|row| {
                row.iter()
                    .filter_map(Cell::text)
                    .max_by_key(|cell| cell.len())
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        Ok((!ddl.trim().is_empty()).then_some(ddl))
    }

    async fn character_sets(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn collations(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn alter_database_options(
        &self,
        _name: &str,
        _original: &DatabaseOptions,
        _modified: &DatabaseOptions,
    ) -> Result<()> {
        Ok(())
    }

    fn alter_database_sql(
        &self,
        _name: &str,
        _original: &DatabaseOptions,
        _modified: &DatabaseOptions,
    ) -> String {
        String::new()
    }

    fn column_types(&self) -> Vec<&'static str> {
        COLUMN_TYPES.to_vec()
    }

    async fn list_routines(&self, _database: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn list_events(&self, _database: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn backup_object_metadata(
        &self,
        _database: &str,
        _kind: BackupObjectKind,
        _name: &str,
    ) -> Result<ObjectDump> {
        Err(Error::Query(
            "JDBC connections do not support .rgbak backups; use the SQL editor to export."
                .to_string(),
        ))
    }

    async fn stream_table_rows(
        &self,
        _database: &str,
        _table: &str,
        _on_row: &mut (dyn for<'a> FnMut(&'a str) -> Result<()> + Send),
    ) -> Result<u64> {
        Err(Error::Query(
            "JDBC connections do not support .rgbak backups; use the SQL editor to export."
                .to_string(),
        ))
    }

    async fn restore_object(&self, _database: &str, _object: &ObjectDump) -> Result<()> {
        Err(Error::Query(
            "JDBC connections do not support .rgbak backups.".to_string(),
        ))
    }

    fn storage_engines(&self) -> Vec<&'static str> {
        Vec::new()
    }

    async fn table_schema(&self, database: &str, table: &str) -> Result<TableSchema> {
        let columns = self
            .columns(database, table)
            .await?
            .into_iter()
            .map(|column| ColumnDef {
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
                primary_key: column.primary_key,
                comment: column.comment,
                ..ColumnDef::default()
            })
            .collect();
        Ok(TableSchema {
            columns,
            options: TableOptions::default(),
            ..TableSchema::default()
        })
    }

    /// The designer is not offered for a JDBC engine, so no script is ever produced.
    fn table_schema_sql(
        &self,
        _database: &str,
        _table: &str,
        _original: Option<&TableSchema>,
        _modified: &TableSchema,
    ) -> String {
        String::new()
    }

    /// Cancel first, then close: a hung statement must not make disconnecting hang too.
    async fn close(&self) -> Result<()> {
        let _ = self
            .call_now("cancel", Vec::new(), Some(CLOSE_TIMEOUT))
            .await;
        let _ = self
            .call_now("close", Vec::new(), Some(CLOSE_TIMEOUT))
            .await;
        Ok(())
    }
}
