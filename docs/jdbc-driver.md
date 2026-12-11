# The JDBC driver

RustGrid reaches JDBC databases through a small Java sidecar. This document covers what it costs,
how to add an engine, and what does not work.

## How it works

```
RustGrid ──stdin/stdout (tab-separated lines)──> java Bridge.java ──JDBC──> database
```

* **One** child JVM serves every JDBC connection: each `java.sql.Connection` lives inside it under
  its own id. Opening five Hive connections costs five connections, not five heaps.
* The JVM starts lazily — nothing runs and nothing is allocated until the first JDBC connection
  opens — and shuts down with the last one.
* The bridge source is compiled into `RustGrid` and written to the cache directory
  (`.../rustgrid/jdbc-bridge/Bridge.java`) on first use, then run with Java 11+'s single-file
  source launcher. There is no jar to build and no classpath to configure for the bridge itself.
* The JVM is capped at 256 MB (`RUSTGRID_JDBC_XMX` overrides it; an invalid value falls back) with
  the serial collector.
* Requests run **concurrently**: a reader thread routes each response to the caller waiting on it,
  so a slow query on one connection never blocks another. Statements on the *same* connection are
  serialized, because a `java.sql.Connection` is not safe for two at once.

Requirements: a **Java 11+ runtime**. `RUSTGRID_JAVA` wins, then `JAVA_HOME`, then `java` on `PATH`.
The driver jars themselves are supplied per engine (see below).

The executable can also be set in **选项 → 数据 → JDBC → Java 可执行文件** (with a 浏览 button); a
value there wins over the environment, so the app does not depend on how it was launched. Clearing
the field falls back to the order above. A change takes effect the next time a JVM starts — the
running one is kept until its last JDBC connection closes.

## Adding an engine

Drop a TOML file into the `drivers` directory under the app's config directory:

| OS | Path |
| --- | --- |
| Windows | `%APPDATA%\rustgrid\drivers\` |
| macOS | `~/Library/Application Support/rustgrid/drivers/` |
| Linux | `~/.config/rustgrid/drivers/` |

A file whose `id` matches a built-in one replaces it. A malformed file is logged and skipped; it
never takes the other engines down.

### Format

```toml
id   = "hive"                                   # stable driver id (must not clash)
name = "Apache Hive"                            # shown in the connection window
url  = "jdbc:hive2://{host}:{port}/{database}"  # {host} {port} {database} are substituted
class = "org.apache.hive.jdbc.HiveDriver"
port = 10000                                    # default port
quote = "`"                                     # identifier quote (default `)

# Driver jars. `~` is expanded. Leave empty to rely on the bridge's CLASSPATH.
jars = ["~/jdbc/hive-jdbc-4.0.0.jar", "~/jdbc/hive-service-4.0.0.jar"]

# LIMIT offset,rows | LIMIT rows OFFSET offset | OFFSET n ROWS FETCH NEXT m ROWS ONLY
paging = "limit_offset_comma"

# databases users routines schemas events views database_management read_only_grid
capabilities = ["databases", "views", "read_only_grid"]

# Optional behaviour.
use_sql = "USE {database}"                  # default: Connection.setCatalog
empty_sql = "TRUNCATE TABLE {table}"        # default: DELETE FROM {table}
count_rows = false                          # default: true; false omits the record total
schema_in_table_name = false                # true: list `schema.table` (Trino, Presto)

# Optional metadata queries.
databases_sql = "SHOW DATABASES"
ddl_sql = "SHOW CREATE TABLE {database}.{table}"
```

Tables and columns always come from JDBC's `DatabaseMetaData`, which every driver reports in the
same shape — that is why there is no `tables_sql` knob to get wrong.

### Paging

The engine's paging syntax is not negotiable and not guessable, so it is declared:

| `paging` | SQL | Engines |
| --- | --- | --- |
| `limit_offset_comma` | `LIMIT 20,50` | MySQL, Hive |
| `limit_offset` | `LIMIT 50 OFFSET 20` | PostgreSQL, Spark SQL 4.0+, Trino, ClickHouse |
| `offset_fetch` | `OFFSET 20 ROWS FETCH NEXT 50 ROWS ONLY` | SQL Server, Oracle 12c+ |

HiveQL has no `OFFSET` keyword, so `limit_offset` is a parse error there. Spark SQL 3.x has no
`OFFSET` either: its first page loads, later pages fail, and the query editor is the way to page.

### Kerberos and other driver switches

`[properties]` is passed straight to the JDBC driver, so authentication modes need no code:

```toml
[properties]
"hive.server2.authentication" = "KERBEROS"
principal = "hive/_HOST@EXAMPLE.COM"
```

Kerberos is **opt-in**: keep a valid ticket (`kinit`) and a `krb5.conf` (`RUSTGRID_KRB5_CONF`
overrides the system one) before connecting. The same table carries `ssl`, `transportMode`,
Trino's `KerberosRemoteServiceName`, Impala's `AuthMech`, and anything else a driver reads.

### Per-connection overrides

The 高级 page of the connection window carries two fields that override the descriptor for one
connection, so a different cluster never needs a second descriptor file:

| Field | Overrides |
| --- | --- |
| 驱动 jar | `jars` — added to the descriptor's list (one path per line or `;`-separated) |
| 驱动属性 | `[properties]` — `key=value` per line; a typed value wins over the descriptor's |

Kerberos can be switched on for a single connection right there, without editing any file:

```
hive.server2.authentication=KERBEROS
principal=hive/_HOST@EXAMPLE.COM
```

## Built-in engines

`hive`, `spark`, `trino`, `impala` — see `crates/rustgrid-jdbc/dialects/`. They ship with no jars;
download the vendor's driver and list it, or put it on the bridge's `CLASSPATH`.

Hive, Spark and Impala declare `read_only_grid` because their tables are not updatable unless they
are ACID; remove the flag for a cluster where they are.

## Timeouts and cancelling

Both fields live on the connection's 高级 page:

| Field | Effect |
| --- | --- |
| 连接超时 | Bounds the JDBC login (default 60s). Raise it for a Kerberos handshake against a slow KDC. |
| 查询超时 | Becomes `Statement.setQueryTimeout`, so the **server** stops the statement. Unset means no limit. |

When a statement exceeds its timeout the client waits 15 seconds longer than the server does, so
the driver's own timeout error reaches the user rather than a generic "gave up". If the server never
answers, the client abandons the request and sends a `cancel` for that connection; the response, if
it ever arrives, is discarded.

Disconnecting never waits behind a running statement: 关闭 cancels first, then closes with its own
short timeout.

## What works, and what does not

| Feature | Status |
| --- | --- |
| Connect, browse databases/tables/columns, DDL view | yes |
| Data grid: page, sort, filter | yes |
| Data grid editing / insert / delete | depends on `read_only_grid`; writes go through the SQL editor otherwise |
| Query editor (runs in the selected database), multi-statement scripts, export results | yes |
| Create/drop database and table, truncate, rename | yes |
| Table designer, users, routines, events | no — a generic JDBC driver cannot reproduce them faithfully |
| `.rgbak` backup / restore | no |

Values keep their type across the bridge (integer, float, boolean, bytes, text); a SQL `NULL` stays
`NULL`, and a decimal arrives as text so no digit is rounded away. A single statement returns at
most 20 000 rows — use the grid's paging or a `LIMIT` for more; when the cap is hit the result's
status line says 已截断 instead of presenting the partial answer as complete.

## Security

A jar given to the bridge runs arbitrary code inside that JVM. Only load drivers you trust; there
is no sandbox (Java 21 removed the SecurityManager). The bridge runs as your user with your
network access.
