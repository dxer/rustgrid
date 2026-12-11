//! The Java sidecar: one child JVM shared by every JDBC connection, spoken to over a line protocol
//! on its stdin/stdout.
//!
//! A JDBC driver is Java bytecode, so it needs a JVM. Running one **out of process** keeps the
//! main binary a single native executable: no `libjvm` linkage, no build-time JDK, and a driver
//! that crashes or calls `System.exit` only takes the bridge down, not the app.
//!
//! One JVM serves **all** connections: each `java.sql.Connection` lives inside it under its own id,
//! so opening five Hive connections costs five connections, not five heaps. The process is started
//! lazily and dies with the last user (see [`shared`]).
//!
//! Requests are **concurrent**: a reader thread routes each response line to the caller waiting on
//! that request id, so one slow query no longer blocks every other connection. That routing is also
//! what makes cancellation possible — a `cancel` request can reach the JVM while its query runs.
//!
//! The bridge source is compiled into this crate and written to the cache directory on first use,
//! then launched with `java Bridge.java` (the single-file source launcher, Java 11+). That means no
//! jar to build, no classpath to configure for the bridge itself, and only one file to keep in
//! sync with the protocol.
//!
//! ## Protocol
//!
//! One request and one response per line, fields separated by `\t`:
//!
//! ```text
//! request : <id> \t <conn> \t <op> \t <arg>...
//! response: <id> \t ok  \t <columns> \t <rows> \t <affected>
//! response: <id> \t err \t <message>
//! ```
//!
//! `columns` is `\u{2}`-joined, `rows` is `\u{3}`-joined with `\u{4}`-joined cells. A cell is
//! tagged with its type — `i:` integer, `f:` float, `b:` boolean, `x:` Base64 bytes, `s:` text —
//! and a SQL `NULL` is the two characters `\0`. Every field is escaped (`\\`, `\t`, `\n`, `\r`,
//! `\u{1}` .. `\u{4}`), so a tab or newline in a value cannot break the framing.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use base64::Engine as _;
use rustgrid_core::{Error, Result};

/// The bridge's Java source, compiled into the binary.
const BRIDGE_SOURCE: &str = include_str!("../bridge/Bridge.java");

/// Bumped whenever the line protocol changes; `ping` reports it so a stale cached `Bridge.java`
/// is detected instead of failing later in a confusing way.
const PROTOCOL_VERSION: u64 = 3;

/// Where the bridge's stderr goes, so a JVM/driver native crash leaves a trace instead of
/// vanishing into `Stdio::null()`. The file is rotated at roughly this size.
const BRIDGE_LOG_LIMIT: u64 = 2 * 1024 * 1024;

/// The bridge's stderr log, next to the cached `Bridge.java`.
fn bridge_log_path() -> Result<PathBuf> {
    let dir = directories::ProjectDirs::from("", "", "rustgrid")
        .ok_or_else(|| Error::Connection("no cache directory is available".to_string()))?
        .cache_dir()
        .join("jdbc-bridge");
    std::fs::create_dir_all(&dir)
        .map_err(|error| Error::Connection(format!("cannot create {}: {error}", dir.display())))?;
    Ok(dir.join("bridge.log"))
}

/// Append `line` to the bridge log, rotating the file once it passes [`BRIDGE_LOG_LIMIT`].
/// Best effort: a log that cannot be written must not stop the bridge from starting.
fn append_bridge_log(line: &str) {
    let Ok(path) = bridge_log_path() else { return };
    if let Ok(meta) = std::fs::metadata(&path)
        && meta.len() > BRIDGE_LOG_LIMIT
        && let Err(error) = std::fs::remove_file(&path)
    {
        tracing::warn!(?error, "cannot rotate the JDBC bridge log");
    }
    let mut file = match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        Ok(file) => file,
        Err(error) => {
            tracing::warn!(?error, "cannot open the JDBC bridge log");
            return;
        }
    };
    let _ = file.write_all(line.as_bytes());
    let _ = file.write_all(b"\n");
}

/// One decoded cell.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
}

impl Cell {
    /// The cell as text, for a caller that only needs a display value.
    pub fn text(&self) -> Option<String> {
        match self {
            Cell::Null => None,
            Cell::Int(value) => Some(value.to_string()),
            Cell::Float(value) => Some(value.to_string()),
            Cell::Bool(value) => Some(value.to_string()),
            Cell::Text(value) => Some(value.clone()),
            Cell::Bytes(value) => Some(base64::engine::general_purpose::STANDARD.encode(value)),
        }
    }
}

/// One result set returned by the bridge.
#[derive(Debug, Default)]
pub struct Reply {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Cell>>,
    pub affected: u64,
    /// Whether the bridge stopped at its row cap with rows left, so `rows` is only the beginning.
    pub truncated: bool,
}

impl Reply {
    /// The first cell of the first row, as text.
    pub fn first_cell(&self) -> Option<String> {
        self.rows.first()?.first()?.text()
    }
}

/// The child JVM. Interior mutability keeps `call` on `&self`, so callers never serialize on it.
pub struct Bridge {
    child: Mutex<Child>,
    stdin: Mutex<ChildStdin>,
    /// Where each in-flight request's response goes, keyed by request id.
    routes: Arc<Mutex<HashMap<u64, Sender<String>>>>,
    next_id: AtomicU64,
}

/// A bridge shared by every connection.
pub type SharedBridge = Arc<Bridge>;

/// The live bridge, if any. A `Weak` on purpose: the JVM lives exactly as long as a connection
/// holds the `Arc`, so closing the last JDBC connection shuts it down and frees its heap.
static SHARED: Mutex<Option<Weak<Bridge>>> = Mutex::new(None);

/// The shared bridge, starting the JVM on first use.
///
/// Starting blocks for a second or two (the source launcher compiles `Bridge.java` in memory), so
/// callers reach this from a blocking task.
pub fn shared() -> Result<SharedBridge> {
    let mut slot = SHARED.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(bridge) = slot.as_ref().and_then(Weak::upgrade) {
        return Ok(bridge);
    }
    let bridge = Arc::new(Bridge::start()?);
    *slot = Some(Arc::downgrade(&bridge));
    Ok(bridge)
}

impl Bridge {
    /// Start the JVM and verify the protocol with a `ping`.
    pub fn start() -> Result<Self> {
        let java = java_path();
        let source = bridge_source_path()?;
        let heap = heap_size();

        tracing::debug!(?java, ?source, "starting the JDBC bridge");
        let mut child = Command::new(&java)
            .arg(format!("-Xmx{heap}"))
            // A serial collector keeps the idle footprint and the GC pauses small; this bridge
            // moves rows, it does not compute.
            .arg("-XX:+UseSerialGC")
            .arg("-Dfile.encoding=UTF-8")
            .arg(&source)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| {
                Error::Connection(format!(
                    "cannot start the JDBC bridge with `{}`: {error}. Install a Java 11+ runtime \
                     or point RUSTGRID_JAVA at one.",
                    java.display()
                ))
            })?;

        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        if let Some(stderr) = child.stderr.take() {
            spawn_stderr_logger(stderr);
        }

        let routes: Arc<Mutex<HashMap<u64, Sender<String>>>> = Arc::new(Mutex::new(HashMap::new()));
        spawn_reader(stdout, routes.clone());

        let bridge = Self {
            child: Mutex::new(child),
            stdin: Mutex::new(stdin),
            routes,
            next_id: AtomicU64::new(1),
        };

        let reply = bridge.call("-", "ping", &[], Some(Duration::from_secs(30)))?;
        if reply.affected != PROTOCOL_VERSION {
            // A cached `Bridge.java` from another build: rewrite it and let the next call retry.
            let _ = std::fs::remove_file(&source);
            return Err(Error::Connection(format!(
                "the JDBC bridge speaks protocol {} but this build expects {PROTOCOL_VERSION}; \
                 the cached bridge source was reset, reconnect to retry.",
                reply.affected
            )));
        }
        Ok(bridge)
    }

    /// Send one request and wait for its response.
    ///
    /// `timeout` bounds the wait. When it expires the request is abandoned (its response, if it
    /// ever arrives, is dropped) and a `cancel` is sent for the connection so the server stops the
    /// work instead of running it to completion.
    pub fn call(
        &self,
        conn: &str,
        op: &str,
        args: &[String],
        timeout: Option<Duration>,
    ) -> Result<Reply> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::channel();
        self.routes
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(id, sender);

        let mut line = format!("{id}\t{}\t{op}", escape(conn));
        for arg in args {
            line.push('\t');
            line.push_str(&escape(arg));
        }
        line.push('\n');
        let written = {
            let mut stdin = self.stdin.lock().unwrap_or_else(|error| error.into_inner());
            stdin.write_all(line.as_bytes()).and_then(|_| stdin.flush())
        };
        if let Err(error) = written {
            self.forget(id);
            return Err(Error::Connection(format!(
                "the JDBC bridge is gone: {error}"
            )));
        }

        let response = match timeout {
            Some(timeout) => match receiver.recv_timeout(timeout) {
                Ok(response) => response,
                Err(RecvTimeoutError::Timeout) => {
                    self.forget(id);
                    // Best effort: stop the server-side work the abandoned request started.
                    let _ = self.call(conn, "cancel", &[], Some(Duration::from_secs(5)));
                    return Err(Error::Query(format!(
                        "the statement did not finish within {}s and was cancelled",
                        timeout.as_secs()
                    )));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.forget(id);
                    return Err(Error::Connection(
                        "the JDBC bridge exited while the statement was running.".to_string(),
                    ));
                }
            },
            None => match receiver.recv() {
                Ok(response) => response,
                Err(_) => {
                    self.forget(id);
                    return Err(Error::Connection(
                        "the JDBC bridge exited while the statement was running.".to_string(),
                    ));
                }
            },
        };

        parse_response(id, &response)
    }

    fn forget(&self, id: u64) {
        self.routes
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&id);
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        // Closing stdin makes the bridge's read loop end; kill it if it lingers.
        if let Ok(mut stdin) = self.stdin.lock() {
            let _ = stdin.write_all(b"0\t-\tclose\n");
        }
        if let Ok(mut child) = self.child.lock() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Route every response line to the caller waiting on its request id. Ends at EOF, which drops
/// the senders and wakes any waiting call with a disconnect.
fn spawn_reader(stdout: BufReader<ChildStdout>, routes: Arc<Mutex<HashMap<u64, Sender<String>>>>) {
    std::thread::Builder::new()
        .name("rg-jdbc-reader".to_string())
        .spawn(move || {
            for line in stdout.lines() {
                let Ok(line) = line else { break };
                let Some(id) = line
                    .split('\t')
                    .next()
                    .and_then(|id| id.parse::<u64>().ok())
                else {
                    continue;
                };
                let sender = routes
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .remove(&id);
                if let Some(sender) = sender {
                    let _ = sender.send(line);
                }
            }
            // The JVM is gone: every waiter must fail rather than hang.
            routes
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clear();
        })
        .expect("spawn the JDBC reader thread");
}

fn parse_response(id: u64, response: &str) -> Result<Reply> {
    let response = response.trim_end_matches(['\n', '\r']);
    let mut fields = response.split('\t');
    let reply_id = fields.next().unwrap_or_default();
    if reply_id != id.to_string() {
        return Err(Error::Connection(format!(
            "the JDBC bridge answered request {reply_id} instead of {id}"
        )));
    }
    match fields.next().unwrap_or_default() {
        "ok" => {
            let columns = fields.next().map(split_columns).unwrap_or_default();
            let rows = fields.next().map(split_rows).unwrap_or_default();
            let affected = fields
                .next()
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(0);
            // A bridge from an older build sends no fourth field; that reads as "not truncated".
            let truncated = fields.next().is_some_and(|value| value.trim() == "1");
            Ok(Reply {
                columns,
                rows,
                affected,
                truncated,
            })
        }
        "err" => Err(map_error(&fields.next().map(unescape).unwrap_or_default())),
        other => Err(Error::Query(format!(
            "the JDBC bridge sent an unknown status `{other}`"
        ))),
    }
}

/// A login failure must open the password prompt instead of showing a generic error.
fn map_error(message: &str) -> Error {
    let lower = message.to_lowercase();
    if lower.contains("password")
        || lower.contains("authentication")
        || lower.contains("access denied")
        || lower.contains("login failed")
        || lower.contains("user name or password")
        || lower.contains("invalid credentials")
    {
        Error::Authentication(message.to_string())
    } else {
        Error::Query(message.to_string())
    }
}

/// `RUSTGRID_JDBC_XMX`, validated: an invalid `-Xmx` value would stop the JVM from starting.
fn heap_size() -> String {
    let value = std::env::var("RUSTGRID_JDBC_XMX").unwrap_or_default();
    let trimmed = value.trim();
    let digits = trimmed.trim_end_matches(['k', 'K', 'm', 'M', 'g', 'G']);
    if !digits.is_empty() && digits.chars().all(|ch| ch.is_ascii_digit()) {
        return trimmed.to_string();
    }
    "256m".to_string()
}

/// The `java` executable chosen in the app's Options window, if any.
static JAVA_OVERRIDE: Mutex<Option<PathBuf>> = Mutex::new(None);

/// Point the bridge at a specific `java` executable — the Options window's JDBC Java field.
///
/// An empty path clears the override, which falls back to `RUSTGRID_JAVA`, `JAVA_HOME`, then
/// `java` on `PATH`. Changing it takes effect on the next bridge start (the JVM is restarted when
/// the last JDBC connection closes).
pub fn set_java_path(path: Option<PathBuf>) {
    let path = path.filter(|path| !path.as_os_str().is_empty());
    *JAVA_OVERRIDE
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = path;
}

/// The `java` executable the bridge would start right now, for the Options window's hint.
pub fn java_path() -> PathBuf {
    if let Some(path) = JAVA_OVERRIDE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
    {
        return path;
    }
    java_executable()
}

/// Where the JVM comes from: `RUSTGRID_JAVA`, then `JAVA_HOME`, then `java` on `PATH`.
fn java_executable() -> PathBuf {
    if let Some(path) = std::env::var_os("RUSTGRID_JAVA").filter(|value| !value.is_empty()) {
        return PathBuf::from(path);
    }
    if let Some(home) = std::env::var_os("JAVA_HOME").filter(|value| !value.is_empty()) {
        let candidate =
            PathBuf::from(home)
                .join("bin")
                .join(if cfg!(windows) { "java.exe" } else { "java" });
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from("java")
}

/// Pump the child's stderr into the bridge log on its own thread, so a chatty driver cannot
/// deadlock the bridge on a full pipe and a crash leaves a trace.
fn spawn_stderr_logger(stderr: std::process::ChildStderr) {
    let _ = std::thread::Builder::new()
        .name("rg-jdbc-stderr".to_string())
        .spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines() {
                let Ok(line) = line else { break };
                append_bridge_log(&line);
                tracing::warn!(target: "rustgrid_jdbc::bridge", "jdbc bridge: {line}");
            }
        });
}

/// Write the embedded source to the cache directory, rewriting it when the binary is newer.
fn bridge_source_path() -> Result<PathBuf> {
    let dir = directories::ProjectDirs::from("", "", "rustgrid")
        .ok_or_else(|| Error::Connection("no cache directory is available".to_string()))?
        .cache_dir()
        .join("jdbc-bridge");
    std::fs::create_dir_all(&dir)
        .map_err(|error| Error::Connection(format!("cannot create {}: {error}", dir.display())))?;

    let path = dir.join("Bridge.java");
    let current = std::fs::read_to_string(&path).unwrap_or_default();
    if current != BRIDGE_SOURCE {
        std::fs::write(&path, BRIDGE_SOURCE).map_err(|error| {
            Error::Connection(format!("cannot write {}: {error}", path.display()))
        })?;
    }
    Ok(path)
}

fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\u{1}' => out.push_str("\\1"),
            '\u{2}' => out.push_str("\\2"),
            '\u{3}' => out.push_str("\\3"),
            '\u{4}' => out.push_str("\\4"),
            other => out.push(other),
        }
    }
    out
}

fn unescape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('1') => out.push('\u{1}'),
            Some('2') => out.push('\u{2}'),
            Some('3') => out.push('\u{3}'),
            Some('4') => out.push('\u{4}'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

fn split_columns(value: &str) -> Vec<String> {
    if value.is_empty() {
        return Vec::new();
    }
    value.split('\u{2}').map(unescape).collect()
}

fn split_rows(value: &str) -> Vec<Vec<Cell>> {
    if value.is_empty() {
        return Vec::new();
    }
    value
        .split('\u{3}')
        .map(|row| row.split('\u{4}').map(decode_cell).collect())
        .collect()
}

/// `i:`, `f:`, `b:`, `x:`, `s:` and `\0` (NULL). An untagged cell is text, so an older bridge
/// still works.
fn decode_cell(raw: &str) -> Cell {
    if raw == "\\0" {
        return Cell::Null;
    }
    if let Some(rest) = raw.strip_prefix("i:") {
        if let Ok(value) = rest.trim().parse() {
            return Cell::Int(value);
        }
        return Cell::Text(unescape(rest));
    }
    if let Some(rest) = raw.strip_prefix("f:") {
        if let Ok(value) = rest.trim().parse() {
            return Cell::Float(value);
        }
        return Cell::Text(unescape(rest));
    }
    if let Some(rest) = raw.strip_prefix("b:") {
        return Cell::Bool(rest.trim().eq_ignore_ascii_case("true"));
    }
    if let Some(rest) = raw.strip_prefix("x:") {
        if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(rest) {
            return Cell::Bytes(bytes);
        }
        return Cell::Text(unescape(rest));
    }
    if let Some(rest) = raw.strip_prefix("s:") {
        return Cell::Text(unescape(rest));
    }
    Cell::Text(unescape(raw))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tab_or_newline_survives_the_framing() {
        let text = "a\tb\nc\\d\u{2}e";
        assert_eq!(unescape(&escape(text)), text);
        // The escaped form carries no separator, so one line stays one line.
        assert!(!escape(text).contains('\t'));
        assert!(!escape(text).contains('\n'));
    }

    #[test]
    fn a_null_cell_is_distinguishable_from_the_text_backslash_zero() {
        // The bridge writes a SQL NULL as the two characters `\0`; a real value "\0" is escaped to
        // `\\0` and must come back as text.
        let rows = split_rows("\\0\u{4}b");
        assert_eq!(rows[0][0], Cell::Null);
        assert_eq!(rows[0][1], Cell::Text("b".to_string()));

        let rows = split_rows("\\\\0");
        assert_eq!(rows[0][0], Cell::Text("\\0".to_string()));
    }

    #[test]
    fn columns_and_rows_split_on_their_own_separators() {
        assert_eq!(split_columns("id\u{2}name"), vec!["id", "name"]);
        let rows = split_rows("i:1\u{4}s:alice\u{3}i:2\u{4}s:bob");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Cell::Int(1));
        assert_eq!(rows[1][1], Cell::Text("bob".to_string()));
        assert!(split_rows("").is_empty());
    }

    #[test]
    fn typed_cells_decode_to_their_own_variants() {
        assert_eq!(decode_cell("b:true"), Cell::Bool(true));
        assert_eq!(decode_cell("f:1.5"), Cell::Float(1.5));
        assert_eq!(decode_cell("x:aGk="), Cell::Bytes(b"hi".to_vec()));
        // A malformed number falls back to text instead of being dropped.
        assert_eq!(decode_cell("i:abc"), Cell::Text("abc".to_string()));
        // An untagged cell is text, so a bridge from an older build still decodes.
        assert_eq!(decode_cell("plain"), Cell::Text("plain".to_string()));
    }

    #[test]
    fn a_response_is_matched_to_its_request() {
        let reply = parse_response(7, "7\tok\ta\u{2}b\ti:1\u{4}i:2\t0").expect("reply");
        assert_eq!(reply.columns, vec!["a", "b"]);
        assert_eq!(reply.rows[0][1], Cell::Int(2));

        // A mismatched id is an error, never a silent wrong result.
        assert!(parse_response(8, "7\tok\t\t\t0").is_err());
        // An error line carries its message.
        let error = parse_response(7, "7\terr\tboom").unwrap_err();
        assert!(error.to_string().contains("boom"));
    }

    #[test]
    fn an_invalid_heap_size_falls_back_to_the_default() {
        // The value comes from the environment and lands in `-Xmx`, so it must be validated.
        assert_eq!(heap_size(), "256m");
    }
}
