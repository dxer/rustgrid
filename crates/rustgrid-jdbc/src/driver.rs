//! One [`Driver`] per JDBC descriptor, plus the source that loads them.
//!
//! Registering a driver per engine (rather than one generic "JDBC" entry) is what makes the
//! connection window and the tree read like the native engines: Hive shows up as Hive, with its
//! own default port, icon and capability set.

use std::sync::Arc;

use async_trait::async_trait;
use rustgrid_core::{
    AdvancedFields, Connection, ConnectionConfig, ConnectionFieldKind, ConnectionFieldPlacement,
    ConnectionFieldSpec, ConnectionFormSpec, ConnectionHomePage, ConnectionPage, ConnectionProfile,
    DatabaseEditorSpec, Driver, DriverCapability, DriverDescriptor, DriverDialect, DriverIconStyle,
    DriverId, DriverSource, Result, TableDesignerSpec,
};

use crate::connection::JdbcConnection;
use crate::spec::{self, JdbcSpec};

/// The driver for one JDBC engine.
pub struct JdbcDriver {
    spec: Arc<JdbcSpec>,
}

impl JdbcDriver {
    pub fn new(spec: JdbcSpec) -> Self {
        Self {
            spec: Arc::new(spec),
        }
    }

    /// The descriptor this driver was built from.
    pub fn spec(&self) -> &JdbcSpec {
        &self.spec
    }
}

#[async_trait]
impl Driver for JdbcDriver {
    fn id(&self) -> DriverId {
        DriverId::new(self.spec.id.clone())
    }

    fn display_name(&self) -> String {
        self.spec.name.clone()
    }

    fn default_port(&self) -> u16 {
        self.spec.port
    }

    fn descriptor(&self) -> DriverDescriptor {
        DriverDescriptor {
            table_designer: TableDesignerSpec::default(),
            id: DriverId::new(self.spec.id.clone()),
            display_name: self.spec.name.clone(),
            default_port: self.spec.port,
            is_file_based: false,
            icon: "icons/connection.svg",
            icon_style: DriverIconStyle::Plain,
            capabilities: self.spec.capabilities(),
            database_editor: DatabaseEditorSpec::default(),
            connection_form: ConnectionFormSpec {
                // A JDBC engine is a plain network engine: address, credentials, default database.
                // TLS and tunnelling live in the JDBC URL, so those pages are not offered.
                home: ConnectionHomePage::Network,
                tabs: vec![ConnectionPage::Databases, ConnectionPage::Advanced],
                // Two fields a JDBC engine needs beyond the standard ones: which jars to load
                // (different clusters run different driver versions) and the driver properties
                // (Kerberos, TLS and engine switches), both overriding the descriptor's values.
                options: vec![
                    ConnectionFieldSpec {
                        key: "jdbc.jars",
                        label_key: "form.jdbc.jars",
                        hint_key: Some("form.jdbc.jars.hint"),
                        kind: ConnectionFieldKind::Text,
                        page: ConnectionPage::Advanced,
                        visible_when: None,
                        placement: ConnectionFieldPlacement::Trailing,
                        required: false,
                    },
                    ConnectionFieldSpec {
                        key: "jdbc.properties",
                        label_key: "form.jdbc.properties",
                        hint_key: Some("form.jdbc.properties.hint"),
                        kind: ConnectionFieldKind::Multiline,
                        page: ConnectionPage::Advanced,
                        visible_when: None,
                        placement: ConnectionFieldPlacement::Trailing,
                        required: false,
                    },
                ],
                advanced: AdvancedFields {
                    // The bridge honours all three: the connect timeout bounds the JDBC login,
                    // the query timeout becomes `Statement.setQueryTimeout`, and read-only refuses
                    // writes before they reach the server.
                    connect_timeout: true,
                    query_timeout: true,
                    read_only: true,
                    ..AdvancedFields::NONE
                },
                ..Default::default()
            },
            // After the generic ODBC entry, so the built-in engines keep their positions.
            order: 90,
        }
    }

    fn dialect(&self) -> DriverDialect {
        DriverDialect::Generic
    }

    fn supports_database_management(&self) -> bool {
        self.spec.has(DriverCapability::DatabaseManagement)
    }

    fn supports_users(&self) -> bool {
        self.spec.has(DriverCapability::Users)
    }

    fn supports_routines(&self) -> bool {
        self.spec.has(DriverCapability::Routines)
    }

    fn supports_schemas(&self) -> bool {
        self.spec.has(DriverCapability::Schemas)
    }

    /// A generic JDBC driver cannot reproduce a table's indexes and storage options faithfully, so
    /// the designer and 新建表 stay off — the same call the ODBC driver makes.
    fn supports_table_designer(&self, _profile: &ConnectionProfile) -> bool {
        false
    }

    async fn connect(&self, config: &ConnectionConfig) -> Result<Box<dyn Connection>> {
        Ok(Box::new(
            JdbcConnection::open(self.spec.clone(), config).await?,
        ))
    }
}

/// Contributes one driver per descriptor: the embedded ones plus the user's `drivers` directory.
pub struct JdbcDriverSource {
    drivers: Vec<Arc<dyn Driver>>,
}

impl JdbcDriverSource {
    /// Load the descriptors and build their drivers.
    pub fn load() -> Self {
        Self::from_specs(spec::load_all())
    }

    fn from_specs(specs: Vec<JdbcSpec>) -> Self {
        Self {
            drivers: specs
                .into_iter()
                .map(|spec| Arc::new(JdbcDriver::new(spec)) as Arc<dyn Driver>)
                .collect(),
        }
    }
}

impl DriverSource for JdbcDriverSource {
    fn drivers(&self) -> Vec<Arc<dyn Driver>> {
        self.drivers.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_descriptor_becomes_one_driver() {
        let specs = spec::load_all();
        let source = JdbcDriverSource::from_specs(specs.clone());
        assert_eq!(source.drivers().len(), specs.len());
        for driver in source.drivers() {
            let descriptor = driver.descriptor();
            assert!(!descriptor.display_name.is_empty());
            // Every JDBC engine advertises the same plain network form, never a designer.
            assert_eq!(descriptor.connection_form.home, ConnectionHomePage::Network);
        }
    }
}
