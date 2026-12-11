//! The JDBC driver crate: one [`Driver`] per TOML descriptor, backed by a Java sidecar.
//!
//! ## Why a sidecar
//!
//! JDBC is a Java API. The alternatives are worse for this app: linking `libjvm` needs a JDK at
//! build time and a JVM in every process, and a bundled JRE adds tens of megabytes to a binary
//! that is deliberately a single file. A child JVM started on demand costs nothing while no JDBC
//! connection is open, and a driver that crashes takes only the bridge down.
//!
//! ## Extending it
//!
//! Add a TOML file to the `drivers` directory under the app's config directory (or to
//! `crates/rustgrid-jdbc/dialects/` for a built-in engine). No Rust code is involved: the
//! descriptor carries the URL template, the driver class, the jars, the paging syntax and the
//! capability set. See [`spec`] for the format.

mod bridge;
mod connection;
mod driver;
mod spec;
mod sql;

pub use connection::JdbcConnection;
pub use driver::{JdbcDriver, JdbcDriverSource};
pub use spec::{JdbcSpec, Paging};

/// The `java` executable override, set from the app's Options window.
pub use bridge::{java_path, set_java_path};
/// Where a user drops extra descriptors.
pub use spec::user_dir;
