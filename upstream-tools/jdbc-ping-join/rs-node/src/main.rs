//! One jgroups-rs member: `rs-node <config> <cluster> <name>`. It leaves once /tmp/leave exists.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::conf;
use jgroups::protocols::discovery::file_ping::FilePing;
use jgroups::protocols::discovery::jdbc_ping2::{self, JdbcPing2Config};
use jgroups::protocols::discovery::ping_table::{PingConnection, PingRow, PingTable, SqlParam, TableError};
use jgroups::stack::{BoxFuture, ProtocolStack};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls};

/// A data source that connects anew for every connection, as `DriverManager` does.
struct Postgres(String);

struct Connection {
    client: Client,
    in_transaction: bool,
}

fn error(e: tokio_postgres::Error) -> TableError {
    TableError(format!("{e}: {}", e.as_db_error().map_or("", |d| d.message())))
}

impl PingTable for Postgres {
    fn connection<'a>(&'a self) -> BoxFuture<'a, Result<Box<dyn PingConnection>, TableError>> {
        Box::pin(async move {
            let (client, connection) = tokio_postgres::connect(&self.0, NoTls).await.map_err(error)?;
            tokio::spawn(connection);
            Ok(Box::new(Connection { client, in_transaction: false }) as Box<dyn PingConnection>)
        })
    }
}

/// JDBC's `?` as PostgreSQL's `$n`.
fn numbered(sql: &str) -> String {
    let mut parts = sql.split('?');
    let mut out = parts.next().unwrap_or_default().to_string();
    for (i, part) in parts.enumerate() {
        out.push_str(&format!("${}{part}", i + 1));
    }
    out
}

fn bind<'a>(params: &[SqlParam<'a>]) -> Vec<Box<dyn ToSql + Sync + Send + 'a>> {
    params
        .iter()
        .map(|p| match *p {
            SqlParam::Text(v) => Box::new(v) as Box<dyn ToSql + Sync + Send + 'a>,
            SqlParam::Bool(b) => Box::new(b),
        })
        .collect()
}

fn refs<'a>(params: &'a [Box<dyn ToSql + Sync + Send + '_>]) -> Vec<&'a (dyn ToSql + Sync)> {
    params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect()
}

impl Connection {
    fn statement<'a>(&'a mut self, sql: &'static str, in_transaction: bool) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(async move {
            self.client.batch_execute(sql).await.map_err(error)?;
            self.in_transaction = in_transaction;
            Ok(())
        })
    }
}

impl PingConnection for Connection {
    fn execute<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(async move {
            let values = bind(params);
            self.client.execute(numbered(sql).as_str(), &refs(&values)).await.map_err(error)?;
            Ok(())
        })
    }

    fn query<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<Vec<PingRow>, TableError>> {
        Box::pin(async move {
            let values = bind(params);
            let rows = self.client.query(numbered(sql).as_str(), &refs(&values)).await.map_err(error)?;
            Ok(rows
                .iter()
                .map(|r| PingRow { address: r.get(0), name: r.get(1), ip: r.get(2), coord: r.get::<_, Option<bool>>(3) == Some(true) })
                .collect())
        })
    }

    fn auto_commit(&self) -> bool {
        !self.in_transaction
    }
    fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        self.statement("BEGIN", true)
    }
    fn commit<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        self.statement("COMMIT", false)
    }
    fn rollback<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        self.statement("ROLLBACK", false)
    }
}

/// The stack of upstream's `conf/jdbc-pg.xml`, with what the crate does not have left out: `FD_SOCK2` and
/// `STATE_TRANSFER`, and `FRAG2` for `FRAG3`.
fn stack(xml: &str) -> Result<ProtocolStack, Box<dyn std::error::Error>> {
    let mut elements = conf::parse(xml)?;
    elements.retain(|p| p.name != "FD_SOCK2" && p.name != "pbcast.STATE_TRANSFER");
    for element in &mut elements {
        if element.name == "FRAG3" {
            element.name = "FRAG2".into();
        }
    }
    let ping = elements.iter().find(|p| p.name == "JDBC_PING2").ok_or("no JDBC_PING2")?;
    let settings = JdbcPing2Config::from_protocol_config(ping)?;
    let jdbc_url = settings.connection_url.as_deref().ok_or("no connection_url")?;
    let (address, database) = jdbc_url.strip_prefix("jdbc:postgresql://").and_then(|u| u.split_once('/')).ok_or("not a PostgreSQL URL")?;
    let (host, port) = address.split_once(':').ok_or("no port")?;
    let url = format!(
        "host={host} port={port} dbname={database} user={} password={}",
        settings.connection_username.as_deref().ok_or("no user")?,
        settings.connection_password.as_deref().ok_or("no password")?,
    );
    let mut stack = ProtocolStack::from(elements);
    stack.replace("JDBC_PING2", jdbc_ping2::class(settings, Arc::new(Postgres(url))))?;
    Ok(stack)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, config, cluster, name] = &args[..] else { return Err("rs-node <config> <cluster> <name>".into()) };
    let channel = Arc::new(JChannel::builder(stack(&std::fs::read_to_string(config)?)?).name(name).build().await?);
    let reader = channel.clone();
    tokio::spawn(async move {
        while let Some((_, payload)) = reader.receive().await {
            println!("got {}", String::from_utf8_lossy(&payload));
        }
    });
    let watcher = channel.clone();
    let sender_name = name.clone();
    tokio::spawn(async move {
        let mut last = None;
        let mut sent = false;
        loop {
            if let Some(view) = watcher.view().await
                && last.as_ref() != Some(&view.view_id)
            {
                let members: Vec<String> = view.members.iter().map(|m| m.print_name()).collect();
                println!("view {} {} [{}]", view.size(), members[0], members.join(", "));
                last = Some(view.view_id.clone());
                if view.size() == 2 && !sent {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Err(e) = watcher.send(None, format!("hello from {sender_name}").into_bytes()).await {
                        println!("send failed: {e}");
                    }
                    sent = true;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    channel.connect(cluster).await?;
    let mut dumped = false;
    while !Path::new("/tmp/leave").exists() {
        if !dumped && Path::new("/tmp/dump").exists() {
            let ping = channel.stack().find::<FilePing>().ok_or("no JDBC_PING2")?;
            let rows: Vec<String> = ping
                .read_from_db(cluster)
                .await?
                .iter()
                .map(|d| {
                    let member = d.sender.as_ref().map(|a| a.print_name()).unwrap_or_default();
                    let physical = d.physical_addr.as_ref().map(|a| a.print_name()).unwrap_or_default();
                    let coord = if d.is_coord() { "coord" } else { "server" };
                    format!("{member} {} {physical} {coord}", d.logical_name.as_deref().unwrap_or("-"))
                })
                .collect();
            println!("dump {}", rows.join(";"));
            dumped = true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    channel.close().await;
    println!("left");
    Ok(())
}
