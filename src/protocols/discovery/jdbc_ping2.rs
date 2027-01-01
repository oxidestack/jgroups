//! `JDBC_PING2` (`protocols/JDBC_PING2.java`): [`FilePing`] over a table. The SQL is configuration, as in JGroups; the
//! application runs it, behind [`PingTable`].
//!
//! The `connection_*` attributes are read and handed back in [`JdbcPing2Config`] for the application to open its
//! connections with. `datasource_jndi_name` and `datasource_injecter_class` name Java objects and are not read: the
//! [`PingTable`] given to [`class`] is the data source.

use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::file_ping::{FilePing, FilePingConfig, NoHooks, PingHooks, Store};
use super::ping_data::PingData;
use super::ping_table::{PingConnection, PingTable, SqlParam, TableError};
use super::ping_text::{address_from_string, address_to_string, ip_from_string, ip_to_string};
use super::Responses;
use crate::conf::ProtocolConfig;
use crate::stack::{BuildError, ProtocolClass};
use crate::util::name_cache;
use crate::wire::address::Address;

/// The class name a stack configuration means by `JDBC_PING2`.
pub const JDBC_PING2: &str = "org.jgroups.protocols.JDBC_PING2";

/// The `@Property` attributes of `JDBC_PING2`.
#[derive(Clone, PartialEq, Eq)]
pub struct JdbcPing2Config {
    /// What `FILE_PING` is configured with; its `location` is not used.
    pub file_ping: FilePingConfig,
    /// `connection_url`.
    pub connection_url: Option<String>,
    /// `connection_username`.
    pub connection_username: Option<String>,
    /// `connection_password`.
    pub connection_password: Option<String>,
    /// `connection_driver`.
    pub connection_driver: Option<String>,
    /// Creates the table at start; its failure is not fatal. `None` creates nothing.
    pub initialize_sql: Option<String>,
    /// The definition of a procedure that replaces a row, run at start.
    pub insert_sp: Option<String>,
    /// Calls that procedure, in place of a delete and an insert when `insert_sp` is set too.
    pub call_insert_sp: Option<String>,
    /// Inserts `address, name, cluster, ip, coord`.
    pub insert_single_sql: String,
    /// Deletes the row of an address.
    pub delete_single_sql: String,
    /// Deletes the rows of a cluster; without a `?` it is run with no parameter.
    pub clear_sql: String,
    /// Selects `address, name, ip, coord` of a cluster.
    pub select_all_pingdata_sql: String,
}

impl Default for JdbcPing2Config {
    fn default() -> JdbcPing2Config {
        JdbcPing2Config {
            file_ping: FilePingConfig::default(),
            connection_url: None,
            connection_username: None,
            connection_password: None,
            connection_driver: None,
            initialize_sql: Some(
                "CREATE TABLE jgroups (address varchar(200) NOT NULL, name varchar(200), cluster varchar(200) NOT NULL, \
                 ip varchar(200) NOT NULL, coord boolean, PRIMARY KEY (address) )"
                    .into(),
            ),
            insert_sp: None,
            call_insert_sp: None,
            insert_single_sql: "INSERT INTO jgroups values (?, ?, ?, ?, ?)".into(),
            delete_single_sql: "DELETE FROM jgroups WHERE address=?".into(),
            clear_sql: "DELETE from jgroups WHERE cluster=?".into(),
            select_all_pingdata_sql: "SELECT address, name, ip, coord FROM jgroups WHERE cluster=?".into(),
        }
    }
}

impl fmt::Debug for JdbcPing2Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JdbcPing2Config")
            .field("file_ping", &self.file_ping)
            .field("connection_url", &self.connection_url)
            .field("connection_username", &self.connection_username)
            .field("connection_password", &self.connection_password.as_ref().map(|_| "***"))
            .field("connection_driver", &self.connection_driver)
            .field("initialize_sql", &self.initialize_sql)
            .field("insert_sp", &self.insert_sp)
            .field("call_insert_sp", &self.call_insert_sp)
            .field("insert_single_sql", &self.insert_single_sql)
            .field("delete_single_sql", &self.delete_single_sql)
            .field("clear_sql", &self.clear_sql)
            .field("select_all_pingdata_sql", &self.select_all_pingdata_sql)
            .finish()
    }
}

impl JdbcPing2Config {
    /// Sets what `config` has an attribute for.
    pub fn apply(&mut self, config: &ProtocolConfig) -> Result<(), BuildError> {
        self.file_ping.apply(config)?;
        for (name, value) in [
            ("connection_url", &mut self.connection_url),
            ("connection_username", &mut self.connection_username),
            ("connection_password", &mut self.connection_password),
            ("connection_driver", &mut self.connection_driver),
            ("initialize_sql", &mut self.initialize_sql),
            ("insert_sp", &mut self.insert_sp),
            ("call_insert_sp", &mut self.call_insert_sp),
        ] {
            if let Some(v) = config.get(name) {
                *value = Some(v.to_string());
            }
        }
        for (name, value) in [
            ("insert_single_sql", &mut self.insert_single_sql),
            ("delete_single_sql", &mut self.delete_single_sql),
            ("clear_sql", &mut self.clear_sql),
            ("select_all_pingdata_sql", &mut self.select_all_pingdata_sql),
        ] {
            if let Some(v) = config.get(name) {
                *value = v.to_string();
            }
        }
        Ok(())
    }

    /// The defaults with the attributes of `config`.
    pub fn from_protocol_config(config: &ProtocolConfig) -> Result<JdbcPing2Config, BuildError> {
        let mut out = JdbcPing2Config::default();
        out.apply(config)?;
        Ok(out)
    }
}

pub(super) struct TableStore {
    table: Arc<dyn PingTable>,
    config: JdbcPing2Config,
}

/// The protocol `JDBC_PING2` over `table` with these settings; the attributes a stack gives the class override them.
///
/// A stack configuration cannot name a data source, so a stack that has `JDBC_PING2` gets the class in its place:
///
/// ```
/// use std::sync::Arc;
/// use jgroups::conf;
/// use jgroups::protocols::discovery::jdbc_ping2::{self, JdbcPing2Config};
/// use jgroups::protocols::discovery::ping_table::MemoryPingTable;
/// use jgroups::stack::ProtocolStack;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let xml = r#"<config><TCP/><JDBC_PING2 remove_all_data_on_view_change="true"/><pbcast.GMS/></config>"#;
/// let elements = conf::parse(xml)?;
/// let attributes = elements.iter().find(|p| p.name == "JDBC_PING2").expect("in the stack");
/// let settings = JdbcPing2Config::from_protocol_config(attributes)?;
/// let mut stack = ProtocolStack::from(elements.clone());
/// stack.replace("JDBC_PING2", jdbc_ping2::class(settings, Arc::new(MemoryPingTable::new())))?;
/// # Ok(())
/// # }
/// ```
pub fn class(config: JdbcPing2Config, table: Arc<dyn PingTable>) -> ProtocolClass {
    class_with_hooks(JDBC_PING2, config, table, Arc::new(NoHooks))
}

/// A subclass of `JDBC_PING2`, under the class name `name`.
pub fn class_with_hooks(name: &str, config: JdbcPing2Config, table: Arc<dyn PingTable>, hooks: Arc<dyn PingHooks>) -> ProtocolClass {
    ProtocolClass::discovery(name, move |attributes, context| {
        let mut config = config.clone();
        config.apply(attributes)?;
        let shared = config.file_ping.clone();
        let store = Store::Table(Box::new(TableStore { table: table.clone(), config }));
        Ok(FilePing::new(context.clone(), shared, store, hooks.clone()))
    })
    .made_anew()
}

impl FilePing {
    fn table(&self) -> Result<&TableStore, TableError> {
        match &self.store {
            Store::Table(table) => Ok(table),
            Store::Files => Err(TableError("FILE_PING has no table".into())),
        }
    }

    /// The `JDBC_PING2` settings; `None` for `FILE_PING`.
    pub fn jdbc_config(&self) -> Option<&JdbcPing2Config> {
        self.table().ok().map(|t| &t.config)
    }

    /// `getConnection()`.
    pub async fn connection(&self) -> Result<Box<dyn PingConnection>, TableError> {
        self.table()?.table.connection().await
    }

    /// `JDBC_PING2.lock`, which `writeToDB` holds: an override of it takes this.
    pub async fn lock_table(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock.lock().await
    }

    /// `createSchema()` and `createInsertStoredProcedure()`.
    pub(super) async fn create_schema(&self) -> Result<(), TableError> {
        let config = &self.table()?.config;
        if let Some(sql) = &config.initialize_sql {
            // the table may be there already
            let created = match self.connection().await {
                Ok(mut connection) => connection.execute(sql, &[]).await,
                Err(e) => Err(e),
            };
            if let Err(e) = created {
                self.hooks.error("failed executing initialize_sql", &e.0);
            }
        }
        if let Some(sql) = &config.insert_sp {
            let mut connection = self.connection().await?;
            if let Err(e) = connection.execute(sql, &[]).await {
                self.hooks.error("failed creating the stored procedure", &e.0);
            }
        }
        Ok(())
    }

    /// `readFromDB(cluster)`: the members in the table.
    pub async fn read_from_db(&self, cluster: &str) -> Result<Vec<PingData>, TableError> {
        let sql = &self.table()?.config.select_all_pingdata_sql;
        let rows = self.connection().await?.query(sql, &[SqlParam::Text(Some(cluster))]).await?;
        self.reads.fetch_add(1, Ordering::Relaxed);
        rows.into_iter()
            .map(|row| {
                let physical = ip_from_string(&row.ip).ok_or_else(|| TableError(format!("not an address and port: {}", row.ip)))?;
                Ok(PingData::full(address_from_string(&row.address), true, row.name.as_deref(), Some(physical)).coord(row.coord))
            })
            .collect()
    }

    /// `JDBC_PING2.readAll`.
    pub(super) async fn read_table(&self, cluster: &str, responses: &mut Responses) {
        match self.read_from_db(cluster).await {
            Ok(list) => {
                for data in list {
                    let Some(member) = data.sender.clone() else { continue };
                    if member != *self.local_address() {
                        self.add_to_caches(&member, data.logical_name.as_deref(), data.physical_addr.as_ref()).await;
                    }
                    responses.add_response(data, false);
                }
            }
            Err(e) => self.hooks.error("failed reading from the DB", &e.0),
        }
    }

    /// `JDBC_PING2.write`.
    pub(super) async fn write_table(&self, list: &[PingData], cluster: &str) {
        for data in list {
            if let Err(e) = self.hooks.write_to_db(self, data, cluster).await {
                self.hooks.error("failed writing to DB", &e.0);
            }
        }
        self.writes.fetch_add(1, Ordering::Relaxed);
    }

    /// `JDBC_PING2.writeToDB`: the stored procedure, or a delete and an insert.
    pub async fn default_write_to_db(&self, data: &PingData, cluster: &str) -> Result<(), TableError> {
        let config = &self.table()?.config;
        let _lock = self.lock.lock().await;
        let mut connection = self.connection().await?;
        match (&config.call_insert_sp, &config.insert_sp) {
            (Some(call), Some(_)) => run_with_row(&mut *connection, call, data, cluster).await,
            _ => {
                let member = data.sender.as_ref().ok_or_else(|| TableError("a row without a member".into()))?;
                self.hooks.delete(self, &mut *connection, cluster, member).await?;
                self.hooks.insert(self, &mut *connection, data, cluster).await
            }
        }
    }

    /// `JDBC_PING2.insert`.
    pub async fn default_insert(&self, connection: &mut dyn PingConnection, data: &PingData, cluster: &str) -> Result<(), TableError> {
        run_with_row(connection, &self.table()?.config.insert_single_sql, data, cluster).await
    }

    /// `JDBC_PING2.delete(connection, clustername, address)`.
    pub async fn default_delete(&self, connection: &mut dyn PingConnection, _cluster: &str, member: &Address) -> Result<(), TableError> {
        let address = address_to_string(member);
        connection.execute(&self.table()?.config.delete_single_sql, &[SqlParam::Text(address.as_deref())]).await
    }

    /// `JDBC_PING2.remove`.
    pub(super) async fn remove_from_table(&self, cluster: &str, member: &Address) {
        let _lock = self.lock.lock().await;
        let removed = match self.connection().await {
            Ok(mut connection) => self.hooks.delete(self, &mut *connection, cluster, member).await,
            Err(e) => Err(e),
        };
        if let Err(e) = removed {
            self.hooks.error("failed deleting from the table", &e.0);
        }
    }

    /// `JDBC_PING2.clearTable`.
    pub(super) async fn clear_table(&self, cluster: &str) {
        let cleared = async {
            let sql = &self.table()?.config.clear_sql;
            let by_cluster = [SqlParam::Text(Some(cluster))];
            let params: &[SqlParam<'_>] = if sql.contains('?') { &by_cluster } else { &[] };
            self.connection().await?.execute(sql, params).await
        };
        if let Err(e) = cleared.await {
            self.hooks.error("failed clearing the table", &e.0);
        }
    }
}

/// The five parameters of `insert_single_sql` and `call_insert_sp`. The name is the one the `NameCache` has now, not
/// the one in `data`.
async fn run_with_row(connection: &mut dyn PingConnection, sql: &str, data: &PingData, cluster: &str) -> Result<(), TableError> {
    let member = data.sender.as_ref().ok_or_else(|| TableError("a row without a member".into()))?;
    let physical = match &data.physical_addr {
        Some(ip @ Address::IpAddress { .. }) => ip_to_string(ip),
        other => return Err(TableError(format!("the physical address is not an IpAddress: {other:?}"))),
    };
    let (address, name) = (address_to_string(member), name_cache::get(member));
    let params = [
        SqlParam::Text(address.as_deref()),
        SqlParam::Text(name.as_deref()),
        SqlParam::Text(Some(cluster)),
        SqlParam::Text(Some(&physical)),
        SqlParam::Bool(data.is_coord()),
    ];
    connection.execute(sql, &params).await
}
