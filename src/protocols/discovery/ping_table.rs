//! The ping table of `JDBC_PING2` behind a seam the application implements: [`PingTable`] hands out
//! [`PingConnection`]s, which run the statements the protocol's SQL properties hold. The crate has no database driver;
//! [`MemoryPingTable`] is a table of its own for channels of one process and for tests.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::stack::BoxFuture;

/// What a statement or a connection failed with, `SQLException`'s message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableError(pub String);

impl std::fmt::Display for TableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for TableError {}

/// One `?` of a statement, in order: what `PreparedStatement.setString` or `setBoolean` is given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlParam<'a> {
    /// A `varchar`; `None` is SQL `NULL`.
    Text(Option<&'a str>),
    /// A `boolean`.
    Bool(bool),
}

/// A row of `select_all_pingdata_sql`: its columns `address, name, ip, coord`, in that order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PingRow {
    /// The member's address as `Util.addressToString` writes it.
    pub address: String,
    /// The member's logical name.
    pub name: Option<String>,
    /// The physical address, `ip:port`.
    pub ip: String,
    /// Whether the member is a coordinator.
    pub coord: bool,
}

/// `javax.sql.DataSource`: where `JDBC_PING2` gets its connections.
pub trait PingTable: Send + Sync + 'static {
    /// `DataSource.getConnection()`. The protocol drops the connection when it is done with it.
    fn connection<'a>(&'a self) -> BoxFuture<'a, Result<Box<dyn PingConnection>, TableError>>;
}

/// `java.sql.Connection`, as far as `JDBC_PING2` and Keycloak's subclass of it use one. A statement is the text of a
/// property, with its parameters written `?` as JDBC writes them; a driver with another notation rewrites them.
pub trait PingConnection: Send {
    /// Runs a statement that returns no rows.
    fn execute<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<(), TableError>>;

    /// Runs `select_all_pingdata_sql`.
    fn query<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<Vec<PingRow>, TableError>>;

    /// `Connection.getAutoCommit()`: whether each statement commits by itself. `JDBC_PING2` itself never opens a
    /// transaction; a subclass that does asks this first.
    fn auto_commit(&self) -> bool {
        true
    }

    /// `setAutoCommit(false)`: the statements that follow take effect together at [`commit`](Self::commit).
    fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>>;

    /// `Connection.commit()`, then `setAutoCommit(true)`.
    fn commit<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>>;

    /// `Connection.rollback()`, then `setAutoCommit(true)`.
    fn rollback<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>>;
}

/// The row of `MemoryPingTable` besides its key, the address.
#[derive(Debug, Clone)]
struct Stored {
    name: Option<String>,
    cluster: String,
    ip: String,
    coord: bool,
}

/// A `jgroups` table in memory; clones share it. It reads of a statement only its first word and its number of
/// parameters, so it runs the default SQL properties and ones of the same shape: `CREATE`, `INSERT` of `address, name,
/// cluster, ip, coord`, `DELETE` by address (a statement whose text has `address`) or by cluster, and `SELECT` by
/// cluster.
#[derive(Debug, Clone, Default)]
pub struct MemoryPingTable {
    rows: Arc<Mutex<BTreeMap<String, Stored>>>,
}

impl MemoryPingTable {
    /// An empty table.
    pub fn new() -> MemoryPingTable {
        MemoryPingTable::default()
    }

    /// The rows of `cluster`, ordered by address.
    pub fn rows(&self, cluster: &str) -> Vec<PingRow> {
        let row = |(address, s): (&String, &Stored)| PingRow { address: address.clone(), name: s.name.clone(), ip: s.ip.clone(), coord: s.coord };
        self.lock().iter().filter(|(_, s)| s.cluster == cluster).map(row).collect()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Stored>> {
        self.rows.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn apply(&self, change: Change) -> Result<(), TableError> {
        let mut rows = self.lock();
        match change {
            Change::Insert(address, row) => {
                if rows.contains_key(&address) {
                    return Err(TableError(format!("duplicate key value violates unique constraint: address={address}")));
                }
                rows.insert(address, row);
            }
            Change::Delete(address) => {
                rows.remove(&address);
            }
            Change::Clear(cluster) => rows.retain(|_, r| cluster.as_ref().is_some_and(|c| r.cluster != *c)),
        }
        Ok(())
    }
}

impl PingTable for MemoryPingTable {
    fn connection<'a>(&'a self) -> BoxFuture<'a, Result<Box<dyn PingConnection>, TableError>> {
        let connection = MemoryConnection { table: self.clone(), transaction: None };
        Box::pin(std::future::ready(Ok(Box::new(connection) as Box<dyn PingConnection>)))
    }
}

enum Change {
    Insert(String, Stored),
    Delete(String),
    /// Every row, or those of one cluster.
    Clear(Option<String>),
}

struct MemoryConnection {
    table: MemoryPingTable,
    /// The changes of the open transaction.
    transaction: Option<Vec<Change>>,
}

fn is_statement(sql: &str, verb: &str) -> bool {
    sql.trim_start().get(..verb.len()).is_some_and(|start| start.eq_ignore_ascii_case(verb))
}

fn text(param: &SqlParam<'_>, column: &str) -> Result<String, TableError> {
    match param {
        SqlParam::Text(Some(v)) => Ok(v.to_string()),
        _ => Err(TableError(format!("null value in column \"{column}\" violates not-null constraint"))),
    }
}

impl MemoryConnection {
    fn change(&self, sql: &str, params: &[SqlParam<'_>]) -> Result<Option<Change>, TableError> {
        if is_statement(sql, "CREATE") {
            return Ok(None);
        }
        if is_statement(sql, "INSERT")
            && let [address, name, cluster, ip, SqlParam::Bool(coord)] = params
        {
            let name = match name {
                SqlParam::Text(v) => v.map(str::to_string),
                SqlParam::Bool(b) => Some(b.to_string()),
            };
            let row = Stored { name, cluster: text(cluster, "cluster")?, ip: text(ip, "ip")?, coord: *coord };
            return Ok(Some(Change::Insert(text(address, "address")?, row)));
        }
        if is_statement(sql, "DELETE") {
            match params {
                [] => return Ok(Some(Change::Clear(None))),
                [key] if sql.to_ascii_lowercase().contains("address") => return Ok(Some(Change::Delete(text(key, "address")?))),
                [cluster] => return Ok(Some(Change::Clear(Some(text(cluster, "cluster")?)))),
                _ => {}
            }
        }
        Err(TableError(format!("the in-memory ping table cannot run: {sql}")))
    }
}

impl PingConnection for MemoryConnection {
    fn execute<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<(), TableError>> {
        let done = self.change(sql, params).and_then(|change| match (change, &mut self.transaction) {
            (None, _) => Ok(()),
            (Some(change), Some(open)) => {
                open.push(change);
                Ok(())
            }
            (Some(change), None) => self.table.apply(change),
        });
        Box::pin(std::future::ready(done))
    }

    fn query<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<Vec<PingRow>, TableError>> {
        let rows = match params {
            [cluster] if is_statement(sql, "SELECT") => text(cluster, "cluster").map(|c| self.table.rows(&c)),
            _ => Err(TableError(format!("the in-memory ping table cannot run: {sql}"))),
        };
        Box::pin(std::future::ready(rows))
    }

    fn auto_commit(&self) -> bool {
        self.transaction.is_none()
    }

    fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        self.transaction.get_or_insert_default();
        Box::pin(std::future::ready(Ok(())))
    }

    fn commit<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        let changes = self.transaction.take().unwrap_or_default();
        let done = changes.into_iter().try_for_each(|change| self.table.apply(change));
        Box::pin(std::future::ready(done))
    }

    fn rollback<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        self.transaction = None;
        Box::pin(std::future::ready(Ok(())))
    }
}
