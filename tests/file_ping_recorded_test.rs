//! `FILE_PING` and `JDBC_PING2` against what jgroups-5.3.16.Final answers to the same calls
//! (`file_ping/file_ping.expected`, recorded by `file_ping/recorder/`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::protocols::discovery::file_ping::{FilePing, FilePingConfig};
use jgroups::protocols::discovery::jdbc_ping2::{self, JdbcPing2Config};
use jgroups::protocols::discovery::ping_table::{PingConnection, PingRow, PingTable, SqlParam, TableError};
use jgroups::protocols::discovery::ping_text::{address_from_string, address_to_string};
use jgroups::protocols::discovery::{file_ping, unmarshal, Discovery, PingData, Responses};
use jgroups::stack::{BoxFuture, Event, Protocol, ProtocolClass, ProtocolStack, StackProtocol};
use jgroups::util::name_cache;
use jgroups::wire::address::Address;
use jgroups::wire::header::HeaderValue;
use jgroups::wire::message::{Message, Payload};
use jgroups::wire::stream::WireReader;
use jgroups::wire::view::View;

fn expected() -> BTreeMap<String, String> {
    let unescape = |v: &str| {
        let mut out = String::new();
        let mut chars = v.chars();
        while let Some(c) = chars.next() {
            out.push(match c {
                '\\' => match chars.next() {
                    Some('n') => '\n',
                    Some('r') => '\r',
                    other => other.expect("an escape"),
                },
                c => c,
            });
        }
        out
    };
    include_str!("file_ping/file_ping.expected")
        .lines()
        .map(|line| {
            let (key, value) = line.split_once(" = ").expect("key = value");
            (key.to_string(), unescape(value))
        })
        .collect()
}

/// The recorded statements and sends of one step, without the lines about the transport's address cache.
fn recorded(expected: &BTreeMap<String, String>, step: &str) -> Vec<String> {
    (0..).map_while(|i| expected.get(&format!("{step}.{i}"))).filter(|line| !line.starts_with("learn ")).cloned().collect()
}

fn a(n: i64) -> Address {
    Address::uuid(n, 0)
}

// the recorder's members are `new UUID(n, 0)`
fn member(n: i64) -> Address {
    Address::uuid(n, 0)
}

#[test]
fn text_forms_and_equality_are_jgroups_own() {
    let want = expected();
    let extended = Address::ExtendedUuid { most_sig_bits: 1, least_sig_bits: 0, flags: 0, entries: vec![(b"k".to_vec(), vec![1])] };
    let hash = |x: &Address| {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        BuildHasherDefault::<DefaultHasher>::default().hash_one(x)
    };
    assert_eq!(want["equals.uuid_extended"], (a(1) == extended).to_string());
    assert_eq!(want["equals.extended_uuid"], (extended == a(1)).to_string());
    assert_eq!(want["equals.hash"], (hash(&a(1)) == hash(&extended)).to_string());
    assert_ne!(a(2), extended);

    let shown = |x: Option<String>| x.unwrap_or_else(|| "null".into());
    let high = Address::uuid(0xfedc_ba98_7654_3210_u64 as i64, 0x0123_4567_89ab_cdef);
    assert_eq!(want["string.uuid"], shown(address_to_string(&high)));
    assert_eq!(want["string.extended"], shown(address_to_string(&extended)));
    for (key, value) in &want {
        if let Some(ip) = key.strip_prefix("string.ip.") {
            let port = value.rsplit(':').next().expect("a port");
            let parsed = address_from_string(&format!("ip://{ip}:{port}")).expect("an address");
            assert_eq!(*value, shown(address_to_string(&parsed)), "{key}");
        }
        if let Some(text) = key.strip_prefix("parse.") {
            let got = address_from_string(text).map(|parsed| {
                let printed = address_to_string(&parsed).expect("a plain address");
                let (kind, rest) = printed.split_once("://").expect("a prefix");
                let class = if kind == "uuid" { "UUID" } else { "IpAddress" };
                format!("{class} {rest}")
            });
            assert_eq!(*value, shown(got), "{key}");
        }
    }
}

#[test]
fn the_defaults_are_jgroups_own() {
    let want = expected();
    let file = FilePingConfig::default();
    let jdbc = JdbcPing2Config::default();
    let text = |v: &Option<String>| v.clone().unwrap_or_else(|| "null".into());
    let got = [
        ("file_ping.location", file.location.display().to_string()),
        ("file_ping.remove_old_coords_on_view_change", file.remove_old_coords_on_view_change.to_string()),
        ("file_ping.remove_all_data_on_view_change", file.remove_all_data_on_view_change.to_string()),
        ("file_ping.info_writer_max_writes_after_view", file.info_writer_max_writes_after_view.to_string()),
        ("file_ping.info_writer_sleep_time", file.info_writer_sleep_time.as_millis().to_string()),
        ("file_ping.write_data_on_find", file.write_data_on_find.to_string()),
        ("file_ping.register_shutdown_hook", file.register_shutdown_hook.to_string()),
        ("file_ping.update_store_on_view_change", file.update_store_on_view_change.to_string()),
        ("jdbc_ping2.connection_url", text(&jdbc.connection_url)),
        ("jdbc_ping2.connection_username", text(&jdbc.connection_username)),
        ("jdbc_ping2.connection_password", text(&jdbc.connection_password)),
        ("jdbc_ping2.connection_driver", text(&jdbc.connection_driver)),
        ("jdbc_ping2.initialize_sql", text(&jdbc.initialize_sql)),
        ("jdbc_ping2.insert_sp", text(&jdbc.insert_sp)),
        ("jdbc_ping2.call_insert_sp", text(&jdbc.call_insert_sp)),
        ("jdbc_ping2.insert_single_sql", jdbc.insert_single_sql.clone()),
        ("jdbc_ping2.delete_single_sql", jdbc.delete_single_sql.clone()),
        ("jdbc_ping2.clear_sql", jdbc.clear_sql.clone()),
        ("jdbc_ping2.select_all_pingdata_sql", jdbc.select_all_pingdata_sql.clone()),
    ];
    for (key, value) in got {
        assert_eq!(want[key], value, "{key}");
    }
}

#[derive(Default)]
struct Log {
    lines: Mutex<Vec<String>>,
    rows: Mutex<Vec<PingRow>>,
}

impl Log {
    fn statement(&self, sql: &str, params: &[SqlParam<'_>]) {
        let params: Vec<String> = params
            .iter()
            .map(|p| match p {
                SqlParam::Text(v) => v.unwrap_or("null").to_string(),
                SqlParam::Bool(b) => b.to_string(),
            })
            .collect();
        self.lines.lock().unwrap().push(format!("{sql} [{}]", params.join(", ")));
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.lines.lock().unwrap())
    }
}

/// Notes every statement and answers a select with `rows`.
struct Noting(Arc<Log>);

impl PingTable for Noting {
    fn connection<'a>(&'a self) -> BoxFuture<'a, Result<Box<dyn PingConnection>, TableError>> {
        Box::pin(std::future::ready(Ok(Box::new(Noting(self.0.clone())) as Box<dyn PingConnection>)))
    }
}

impl PingConnection for Noting {
    fn execute<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<(), TableError>> {
        self.0.statement(sql, params);
        Box::pin(std::future::ready(Ok(())))
    }
    fn query<'a>(&'a mut self, sql: &'a str, params: &'a [SqlParam<'a>]) -> BoxFuture<'a, Result<Vec<PingRow>, TableError>> {
        self.0.statement(sql, params);
        Box::pin(std::future::ready(Ok(self.0.rows.lock().unwrap().clone())))
    }
    fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn commit<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn rollback<'a>(&'a mut self) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

fn describe(d: &PingData, physical: &str) -> String {
    let text = |a: &Address| {
        let printed = address_to_string(a).expect("a plain address");
        printed.split_once("://").expect("a prefix").1.to_string()
    };
    format!(
        "({} {} {}{}{})",
        text(d.sender.as_ref().expect("a sender")),
        d.logical_name.as_deref().unwrap_or("null"),
        text(d.physical_addr.as_ref().expect("a physical address")).replace(physical, "10.0.0.1:7800"),
        if d.is_coord() { " coord" } else { "" },
        if d.is_server() { " server" } else { "" },
    )
}

/// Below the discovery protocol: notes what it sends.
struct Tap {
    log: Arc<Log>,
    physical: Arc<Mutex<String>>,
}

impl Protocol for Tap {
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        if matches!(msg.get_header(75), Some(HeaderValue::Ping(_)))
            && let Payload::Bytes { array: Some(b), offset, length } = &msg.payload
        {
            let physical = self.physical.lock().unwrap().clone();
            let data = unmarshal(&mut WireReader::new(&b[*offset..*offset + *length])).expect("PingData");
            let data: Vec<String> = data.iter().map(|d| describe(d, &physical)).collect();
            let line = format!("send {} {}", if msg.dest.is_none() { "all" } else { "one" }, data.join(" "));
            let mut lines = self.log.lines.lock().unwrap();
            // the port sends one copy to each address it knows, JGroups one multicast
            if lines.last() != Some(&line) {
                lines.push(line);
            }
        }
        Box::pin(std::future::ready(Some(msg)))
    }
}

async fn channel(protocols: Vec<StackProtocol>) -> JChannel {
    let tcp = jgroups::conf::ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", "0").with("port_range", "0");
    let mut stack: ProtocolStack = [tcp].into_iter().collect();
    for protocol in protocols {
        stack.push(protocol);
    }
    stack.push("pbcast.GMS");
    JChannel::builder(stack).name("A").address_generator(|_| member(1)).build().await.expect("a channel")
}

struct Jdbc {
    channel: JChannel,
    ping: Arc<FilePing>,
    log: Arc<Log>,
    physical: String,
}

impl Jdbc {
    async fn new() -> Jdbc {
        Jdbc::with(|_| {}).await
    }

    /// With `remove_all_data_on_view_change` unless `change` says otherwise.
    async fn with(change: impl FnOnce(&mut FilePingConfig)) -> Jdbc {
        let log = Arc::new(Log::default());
        let physical = Arc::new(Mutex::new(String::new()));
        let tap = Arc::new(Tap { log: log.clone(), physical: physical.clone() });
        let mut config = JdbcPing2Config::default();
        config.file_ping.remove_all_data_on_view_change = true;
        // the first run of the info writer is far away: the statements of a step are the step's own
        config.file_ping.info_writer_max_writes_after_view = 1;
        config.file_ping.info_writer_sleep_time = Duration::from_secs(1_000_000_000);
        change(&mut config.file_ping);
        let class = jdbc_ping2::class(config, Arc::new(Noting(log.clone())));
        let channel = channel(vec![ProtocolClass::instance("org.example.TAP", tap).into(), class.into()]).await;
        let ping = channel.stack().find::<FilePing>().expect("JDBC_PING2");
        let local = address_to_string(&channel.physical_address()).expect("an IpAddress")[5..].to_string();
        *physical.lock().unwrap() = local.clone();
        for (n, ip) in [(2, "10.0.0.2"), (3, "10.0.0.3")] {
            let at = address_from_string(&format!("ip://{ip}:7800")).expect("an address");
            ping.context().transport().remember_physical(member(n), at).await;
        }
        for (n, name) in [(1, "A"), (2, "B"), (3, "C")] {
            name_cache::add(&member(n), name);
        }
        Jdbc { channel, ping, log, physical: local }
    }

    /// Fills the table: `(member, name, ip, coord)`.
    fn rows(&self, rows: &[(i64, &str, &str, bool)]) {
        *self.log.rows.lock().unwrap() = rows
            .iter()
            .map(|&(n, name, ip, coord)| PingRow {
                address: address_to_string(&member(n)).expect("a UUID"),
                name: Some(name.to_string()),
                ip: ip.replace("10.0.0.1:7800", &self.physical),
                coord,
            })
            .collect();
    }

    fn statements(&self) -> Vec<String> {
        self.log.take().into_iter().map(|line| line.replace(&self.physical, "10.0.0.1:7800")).collect()
    }

    async fn find(&self, want: &BTreeMap<String, String>, step: &str, initial: bool) {
        let responses: Responses = Discovery::find_members(&*self.ping, "c", initial, Duration::ZERO).await;
        let got: Vec<String> = responses.iter().map(|d| describe(d, &self.physical)).collect();
        // the sends are tasks of their own
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(recorded(want, step), self.statements(), "{step}");
        assert_eq!(want[&format!("{step}.responses")], format!("[{}]", got.join(", ")), "{step}");
    }

    async fn view(&self, want: &BTreeMap<String, String>, step: &str, view: &View, old: &View, coord_changed: bool) {
        self.ping.handle_view(view, Some(old), coord_changed).await;
        assert_eq!(recorded(want, step), self.statements(), "{step}");
    }
}

#[tokio::test]
async fn jdbc_ping2_runs_the_statements_jgroups_runs() {
    let want = expected();
    let j = Jdbc::new().await;
    j.ping.start().await.expect("start");
    assert_eq!(recorded(&want, "init"), j.statements());
    j.ping.event(&Event::Connect("c".into())).await;

    j.find(&want, "find_empty", true).await;
    j.rows(&[(2, "B", "10.0.0.2:7800", true), (3, "C", "10.0.0.3:7800", false)]);
    j.find(&want, "find_with_coord", true).await;
    j.rows(&[(1, "A", "10.0.0.1:7800", true), (2, "B", "10.0.0.2:7800", false)]);
    j.find(&want, "find_own_coord_row", true).await;
    j.find(&want, "find_again_own_row", false).await;
    j.rows(&[(1, "A", "10.0.0.9:7800", true)]);
    j.find(&want, "find_own_row_old_address", true).await;

    let view = |creator: i64, id, members: &[i64]| View::create(member(creator), id, members.iter().map(|&n| member(n)).collect());
    let (ab, abc, ba) = (view(1, 2, &[1, 2]), view(1, 1, &[1, 2, 3]), view(2, 3, &[2, 1]));
    j.rows(&[]);
    j.view(&want, "view_coord_member_left", &ab, &abc, false).await;
    j.view(&want, "view_lost_coordinator", &ba, &ab, true).await;
    j.channel.close().await;

    // the recorder changes the properties of its one object; the port makes a protocol with the new ones
    let j = Jdbc::with(|c| c.remove_all_data_on_view_change = false).await;
    j.ping.event(&Event::Connect("c".into())).await;
    j.view(&want, "view_keep_data", &view(1, 4, &[1]), &ba, true).await;
    j.channel.close().await;

    let j = Jdbc::with(|c| {
        c.remove_all_data_on_view_change = false;
        c.remove_old_coords_on_view_change = true;
    })
    .await;
    j.ping.event(&Event::Connect("c".into())).await;
    j.view(&want, "view_old_coord_removed", &view(1, 5, &[1, 3]), &view(2, 4, &[2, 1]), true).await;
    j.channel.close().await;

    let j = Jdbc::with(|c| {
        c.remove_all_data_on_view_change = false;
        c.remove_old_coords_on_view_change = true;
        c.write_data_on_find = true;
    })
    .await;
    j.ping.event(&Event::Connect("c".into())).await;
    // the recorder's info writer still runs here, which keeps the find from writing
    j.ping.start_info_writer();
    j.ping.handle_view(&ab, None, false).await;
    j.statements();
    j.rows(&[(2, "B", "10.0.0.2:7800", false)]);
    j.find(&want, "find_write_data", false).await;
    Protocol::stop(&*j.ping).await;
    assert_eq!(recorded(&want, "stop"), j.statements());
    j.channel.close().await;
}

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("jgroups-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("a directory");
    dir
}

#[tokio::test]
async fn file_ping_writes_and_reads_its_files_as_jgroups_does() {
    let want = expected();
    let dir = directory("file-ping-format");
    let config = FilePingConfig { location: dir.clone(), ..FilePingConfig::default() };
    let channel = channel(vec![file_ping::class(config).into()]).await;
    let ping = channel.stack().find::<FilePing>().expect("FILE_PING");
    ping.start().await.expect("start");
    ping.event(&Event::Connect("c".into())).await;

    let ip = |text: &str| address_from_string(&format!("ip://{text}")).expect("an address");
    let entry = |n: i64, name: Option<&str>, at: &str| PingData::full(Some(member(n)), true, name, Some(ip(at)));
    let list = [entry(1, Some("A"), "10.0.0.1:7800").coord(true), entry(2, Some("B"), "::1:7801"), entry(3, None, "10.0.0.3:7800")];
    ping.default_write(&list, "c").await;
    let file = std::fs::read_dir(dir.join("c")).expect("the cluster's directory").next().expect("a file").expect("an entry").path();
    assert_eq!(want["file.write"], std::fs::read_to_string(&file).expect("text"));
    std::fs::remove_file(&file).expect("remove");

    let crafted = "A 00000000-0000-0001-0000-000000000000 10.0.0.1:7800 T\n  B\t7 10.0.0.2:7801 f \r\nbad not-a-uuid 10.0.0.3:1 F\nD 00000000-0000-0004-0000-000000000000 10.0.0.4:2 t\ntrailing 5";
    std::fs::write(dir.join("c").join("crafted.list"), crafted).expect("write");
    let responses = Discovery::find_members(&*ping, "c", false, Duration::ZERO).await;
    let got: Vec<String> = responses.iter().map(|d| describe(d, "no such address")).collect();
    let recorded: Vec<&String> = (0..).map_while(|i| want.get(&format!("file.read.{i}"))).collect();
    assert_eq!(recorded, got.iter().collect::<Vec<_>>());
    channel.close().await;
    std::fs::remove_dir_all(dir).expect("clean up");
}
