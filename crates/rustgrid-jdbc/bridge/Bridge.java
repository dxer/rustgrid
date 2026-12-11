import java.io.BufferedReader;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * The JDBC bridge: JDBC drivers exposed to a non-Java process over stdin/stdout.
 *
 * <p>One JVM carries every connection, keyed by the id the host assigns. Requests are handled on a
 * thread pool so a long statement never stops a {@code cancel} from arriving.
 *
 * <p>One request and one response per line, fields separated by TAB:
 *
 * <pre>
 * request : id TAB conn TAB op TAB arg...
 * response: id TAB ok  TAB columns TAB rows TAB affected
 * response: id TAB err TAB message
 * </pre>
 *
 * <p>{@code columns} is joined with U+0002, {@code rows} with U+0003 and each row's cells with
 * U+0004. A cell is tagged with its type — {@code i:} integer, {@code f:} float, {@code b:}
 * boolean, {@code x:} Base64 bytes, {@code s:} text — and a SQL NULL is the two characters
 * {@code \0}. Every field is escaped so a tab or newline inside a value cannot break the framing.
 *
 * <p>Run with the single-file source launcher: {@code java Bridge.java}.
 */
public final class Bridge {

    /** The wire protocol version; the host refuses a bridge that reports another one. */
    private static final int PROTOCOL = 3;

    /** Rows read from one statement. A SELECT without a limit must not exhaust the heap. */
    private static final int MAX_ROWS = 20000;

    private static final Map<String, Connection> CONNECTIONS = new ConcurrentHashMap<>();

    /** The statement each connection is currently running, so {@code cancel} can reach it. */
    private static final Map<String, Statement> RUNNING = new ConcurrentHashMap<>();

    private static final PrintStream OUT = utf8Stdout();

    /** UTF-8 stdout. The encoding is a checked exception, and this is a field initializer. */
    private static PrintStream utf8Stdout() {
        try {
            return new PrintStream(new FileOutputStream(FileDescriptor.out), false, "UTF-8");
        } catch (java.io.UnsupportedEncodingException error) {
            throw new IllegalStateException("UTF-8 is not available", error);
        }
    }

    public static void main(String[] args) throws Exception {
        ExecutorService pool =
                Executors.newCachedThreadPool(
                        runnable -> {
                            Thread thread = new Thread(runnable, "rg-jdbc-worker");
                            thread.setDaemon(true);
                            return thread;
                        });

        BufferedReader in =
                new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\t", -1);
            String id = parts.length > 0 ? parts[0] : "0";
            String conn = parts.length > 1 ? unesc(parts[1]) : "-";
            String op = parts.length > 2 ? parts[2] : "";
            String[] raw =
                    parts.length > 3 ? Arrays.copyOfRange(parts, 3, parts.length) : new String[0];

            // Off the reader thread: a statement that takes minutes must not stop `cancel`,
            // `close` or another connection's request from being handled.
            pool.execute(
                    () -> {
                        String response;
                        try {
                            response = id + "\tok\t" + dispatch(conn, op, raw);
                        } catch (Throwable error) {
                            response = id + "\terr\t" + esc(message(error));
                        }
                        synchronized (OUT) {
                            OUT.print(response + "\n");
                            OUT.flush();
                        }
                    });
        }

        // Let the requests already read finish and answer before the process exits; only then
        // close the connections. `shutdownNow` here would drop their responses on the floor.
        pool.shutdown();
        try {
            if (!pool.awaitTermination(10, TimeUnit.SECONDS)) {
                pool.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            pool.shutdownNow();
        }
        closeAll();
    }

    private static String dispatch(String conn, String op, String[] raw) throws Exception {
        String[] args = new String[raw.length];
        for (int i = 0; i < raw.length; i++) {
            args[i] = unesc(raw[i]);
        }
        switch (op) {
            case "ping":
                return sections("", "", Integer.toString(PROTOCOL));
            case "open":
                return open(conn, args);
            case "close":
                close(conn);
                return sections("", "", "0");
            case "cancel":
                cancel(conn);
                return sections("", "", "0");
            case "catalog":
                require(conn).setCatalog(args.length > 0 ? args[0] : "");
                return sections("", "", "0");
            case "version":
                return version(conn);
            case "meta":
                return meta(conn, args);
            case "query":
                return query(conn, args);
            default:
                throw new SQLException("unknown op: " + op);
        }
    }

    private static String open(String conn, String[] args) throws Exception {
        String url = args.length > 0 ? args[0] : "";
        String className = args.length > 1 ? args[1] : "";
        String jars = args.length > 2 ? args[2] : "";
        String user = args.length > 3 ? args[3] : "";
        String password = args.length > 4 ? args[4] : "";

        ClassLoader loader = loaderFor(jars);
        Class<?> clazz = Class.forName(className, true, loader);
        Driver driver = (Driver) clazz.getDeclaredConstructor().newInstance();

        Properties properties = new Properties();
        if (!user.isEmpty()) {
            properties.setProperty("user", user);
        }
        if (!password.isEmpty()) {
            properties.setProperty("password", password);
        }
        // Everything after the fixed five is a key/value pair: Kerberos, TLS and engine switches
        // arrive here, so the bridge needs no code path for any of them.
        for (int i = 5; i + 1 < args.length; i += 2) {
            properties.setProperty(args[i], args[i + 1]);
        }

        // Calling the driver directly avoids the DriverManager's caller-classloader check, which
        // rejects a driver loaded from a URLClassLoader ("No suitable driver").
        Connection connection = driver.connect(url, properties);
        if (connection == null) {
            throw new SQLException("driver " + className + " does not accept " + url);
        }
        close(conn);
        CONNECTIONS.put(conn, connection);
        return sections("", "", "0");
    }

    private static String version(String conn) throws SQLException {
        DatabaseMetaData meta = require(conn).getMetaData();
        String version = meta.getDatabaseProductName() + " " + meta.getDatabaseProductVersion();
        return sections("version", esc(version.trim()), "0");
    }

    private static String meta(String conn, String[] args) throws Exception {
        DatabaseMetaData meta = require(conn).getMetaData();
        String kind = args.length > 0 ? args[0] : "";
        String database = args.length > 1 ? args[1] : "";
        String table = args.length > 2 ? args[2] : "";

        List<String> columns = new ArrayList<>();
        List<List<String>> rows = new ArrayList<>();
        String catalog = database.isEmpty() ? null : database;

        if (kind.equals("databases")) {
            columns.add("name");
            try (ResultSet rs = meta.getCatalogs()) {
                while (rs.next() && rows.size() < MAX_ROWS) {
                    rows.add(single(rs.getString("TABLE_CAT")));
                }
            }
        } else if (kind.equals("tables")) {
            // The schema column lets a catalog/schema engine (Trino, Presto) qualify its tables
            // without another level in the host's model.
            columns.add("name");
            columns.add("schema");
            columns.add("type");
            try (ResultSet rs = meta.getTables(catalog, null, "%", new String[] {"TABLE", "VIEW"})) {
                while (rs.next() && rows.size() < MAX_ROWS) {
                    List<String> row = new ArrayList<>();
                    row.add(nullable(rs.getString("TABLE_NAME")));
                    row.add(nullable(rs.getString("TABLE_SCHEM")));
                    row.add(nullable(rs.getString("TABLE_TYPE")));
                    rows.add(row);
                }
            }
        } else if (kind.equals("columns")) {
            columns.add("name");
            columns.add("type");
            columns.add("nullable");
            columns.add("primary_key");
            columns.add("auto_increment");
            columns.add("comment");
            Set<String> keys = new LinkedHashSet<>();
            try (ResultSet rs = meta.getPrimaryKeys(catalog, null, table)) {
                while (rs.next()) {
                    keys.add(rs.getString("COLUMN_NAME"));
                }
            } catch (SQLException ignored) {
                // A driver without key metadata still reports the columns.
            }
            try (ResultSet rs = meta.getColumns(catalog, null, table, "%")) {
                while (rs.next() && rows.size() < MAX_ROWS) {
                    String name = rs.getString("COLUMN_NAME");
                    List<String> row = new ArrayList<>();
                    row.add(nullable(name));
                    row.add(nullable(rs.getString("TYPE_NAME")));
                    row.add(nullable(rs.getString("IS_NULLABLE")));
                    row.add(keys.contains(name) ? "YES" : "NO");
                    row.add(nullable(safeString(rs, "IS_AUTOINCREMENT")));
                    row.add(nullable(rs.getString("REMARKS")));
                    rows.add(row);
                }
            }
        } else {
            throw new SQLException("unknown meta kind: " + kind);
        }

        return sections(join(columns, '\u0002'), encodeRows(rows), "0");
    }

    /**
     * Run one statement. {@code args[0]} is the SQL, {@code args[1]} the timeout in seconds (0 for
     * none) and the rest are binds.
     */
    private static String query(String conn, String[] args) throws Exception {
        Connection connection = require(conn);
        String sql = args.length > 0 ? args[0] : "";
        int timeout = 0;
        if (args.length > 1) {
            try {
                timeout = Integer.parseInt(args[1].trim());
            } catch (NumberFormatException ignored) {
                timeout = 0;
            }
        }

        List<String> columns = new ArrayList<>();
        List<List<String>> rows = new ArrayList<>();
        long affected = 0;
        boolean truncated = false;

        try (Statement statement =
                args.length > 2 ? connection.prepareStatement(sql) : connection.createStatement()) {
            if (timeout > 0) {
                statement.setQueryTimeout(timeout);
            }
            if (args.length > 2) {
                PreparedStatement prepared = (PreparedStatement) statement;
                for (int i = 2; i < args.length; i++) {
                    if (args[i].equals("\u0000")) {
                        prepared.setObject(i - 1, null, Types.NULL);
                    } else {
                        prepared.setObject(i - 1, args[i]);
                    }
                }
            }

            RUNNING.put(conn, statement);
            boolean hasResult;
            try {
                hasResult =
                        args.length > 2
                                ? ((PreparedStatement) statement).execute()
                                : statement.execute(sql);
            } finally {
                RUNNING.remove(conn, statement);
            }

            if (hasResult) {
                try (ResultSet rs = statement.getResultSet()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    int count = meta.getColumnCount();
                    for (int i = 1; i <= count; i++) {
                        String label = meta.getColumnLabel(i);
                        columns.add(
                                esc(
                                        label == null || label.isEmpty()
                                                ? meta.getColumnName(i)
                                                : label));
                    }
                    while (rs.next() && rows.size() < MAX_ROWS) {
                        List<String> row = new ArrayList<>(count);
                        for (int i = 1; i <= count; i++) {
                            row.add(cell(rs, i));
                        }
                        rows.add(row);
                    }
                    // Only claim truncation when a row is actually left over, so a result of
                    // exactly MAX_ROWS rows is not reported as cut short.
                    if (rows.size() >= MAX_ROWS && rs.next()) {
                        truncated = true;
                    }
                }
            } else {
                affected = Math.max(statement.getUpdateCount(), 0);
            }
        }

        return sections(
                join(columns, '\u0002'),
                encodeRows(rows),
                Long.toString(affected),
                truncated ? "1" : "0");
    }

    /** One cell, tagged with its type so the host keeps numbers numeric. */
    private static String cell(ResultSet rs, int index) throws SQLException {
        Object value = rs.getObject(index);
        if (value == null) {
            return "\\0";
        }
        if (value instanceof Boolean) {
            return "b:" + value;
        }
        if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
            return "i:" + value;
        }
        if (value instanceof BigInteger) {
            try {
                return "i:" + ((BigInteger) value).longValueExact();
            } catch (ArithmeticException tooBig) {
                return "s:" + esc(value.toString());
            }
        }
        if (value instanceof Float || value instanceof Double) {
            return "f:" + value;
        }
        // A decimal keeps every digit as text; converting it to a double would silently round it.
        if (value instanceof BigDecimal) {
            return "s:" + esc(((BigDecimal) value).toPlainString());
        }
        if (value instanceof byte[]) {
            return "x:" + Base64.getEncoder().encodeToString((byte[]) value);
        }
        return "s:" + esc(String.valueOf(value));
    }

    private static String safeString(ResultSet rs, String column) {
        try {
            return rs.getString(column);
        } catch (SQLException | RuntimeException ignored) {
            return null;
        }
    }

    private static Connection require(String conn) throws SQLException {
        Connection connection = CONNECTIONS.get(conn);
        if (connection == null) {
            throw new SQLException("no open connection " + conn);
        }
        return connection;
    }

    /** Ask the server to stop the statement running on `conn`. Runs while the query still runs. */
    private static void cancel(String conn) {
        Statement statement = RUNNING.get(conn);
        if (statement == null) {
            return;
        }
        try {
            statement.cancel();
        } catch (Exception ignored) {
            // The driver may have finished already; nothing left to stop.
        }
    }

    private static void close(String conn) {
        // Cancel first: closing a connection under an executing statement can block or throw.
        cancel(conn);
        Connection connection = CONNECTIONS.remove(conn);
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (Exception ignored) {
            // Closing is best effort.
        }
    }

    private static void closeAll() {
        for (String conn : new ArrayList<>(CONNECTIONS.keySet())) {
            close(conn);
        }
    }

    private static ClassLoader loaderFor(String jars) throws Exception {
        List<URL> urls = new ArrayList<>();
        for (String jar : jars.split(";")) {
            String path = jar.trim();
            if (!path.isEmpty()) {
                urls.add(new File(path).toURI().toURL());
            }
        }
        if (urls.isEmpty()) {
            return Bridge.class.getClassLoader();
        }
        return new URLClassLoader(urls.toArray(new URL[0]), Bridge.class.getClassLoader());
    }

    private static String sections(String columns, String rows, String affected) {
        return sections(columns, rows, affected, "0");
    }

    /** `truncated` is `"1"` when the statement stopped at {@link #MAX_ROWS} with rows left. */
    private static String sections(
            String columns, String rows, String affected, String truncated) {
        return columns + "\t" + rows + "\t" + affected + "\t" + truncated;
    }

    private static String join(List<String> values, char separator) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                builder.append(separator);
            }
            builder.append(values.get(i));
        }
        return builder.toString();
    }

    private static String encodeRows(List<List<String>> rows) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                builder.append('\u0003');
            }
            builder.append(join(rows.get(i), '\u0004'));
        }
        return builder.toString();
    }

    private static List<String> single(String value) {
        List<String> row = new ArrayList<>(1);
        row.add(nullable(value));
        return row;
    }

    private static String nullable(String value) {
        return value == null ? "\\0" : esc(value);
    }

    private static String esc(String value) {
        StringBuilder builder = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '\\':
                    builder.append("\\\\");
                    break;
                case '\t':
                    builder.append("\\t");
                    break;
                case '\n':
                    builder.append("\\n");
                    break;
                case '\r':
                    builder.append("\\r");
                    break;
                case '\u0001':
                    builder.append("\\1");
                    break;
                case '\u0002':
                    builder.append("\\2");
                    break;
                case '\u0003':
                    builder.append("\\3");
                    break;
                case '\u0004':
                    builder.append("\\4");
                    break;
                default:
                    builder.append(ch);
            }
        }
        return builder.toString();
    }

    private static String unesc(String value) {
        StringBuilder builder = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch != '\\' || i + 1 >= value.length()) {
                builder.append(ch);
                continue;
            }
            char next = value.charAt(++i);
            switch (next) {
                case '\\':
                    builder.append('\\');
                    break;
                case 't':
                    builder.append('\t');
                    break;
                case 'n':
                    builder.append('\n');
                    break;
                case 'r':
                    builder.append('\r');
                    break;
                case '1':
                    builder.append('\u0001');
                    break;
                case '2':
                    builder.append('\u0002');
                    break;
                case '3':
                    builder.append('\u0003');
                    break;
                case '4':
                    builder.append('\u0004');
                    break;
                default:
                    builder.append('\\').append(next);
            }
        }
        return builder.toString();
    }

    /** A driver failure, flattened for the protocol: class, message and SQLState, causes included. */
    private static String message(Throwable error) {
        StringBuilder builder = new StringBuilder();
        Throwable current = error;
        for (int depth = 0; current != null && depth < 8; depth++) {
            if (builder.length() > 0) {
                builder.append(" / ");
            }
            builder.append(current.getClass().getSimpleName());
            if (current.getMessage() != null) {
                builder.append(": ").append(current.getMessage());
            }
            if (current instanceof SQLException) {
                SQLException sql = (SQLException) current;
                if (sql.getSQLState() != null) {
                    builder.append(" [").append(sql.getSQLState()).append(']');
                }
                current = sql.getNextException();
            } else {
                current = current.getCause();
            }
        }
        return builder.toString();
    }
}
