//! `FILE_PING_Test` (partition and merge, `removeAll`), on a directory and on `JDBC_PING2` over a table in memory,
//! and the hooks a subclass of `JDBC_PING2` overrides, as Keycloak's `KEYCLOAK_JDBC_PING2` does.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::conf;
use jgroups::protocols::discovery::file_ping::{FilePing, PingHooks};
use jgroups::protocols::discovery::jdbc_ping2::{self, JdbcPing2Config};
use jgroups::protocols::discovery::ping_table::{MemoryPingTable, PingConnection, PingRow, TableError};
use jgroups::protocols::discovery::{PingData, Responses};
use jgroups::stack::{add_protocol, BoxFuture, Protocol, ProtocolClass, ProtocolStack, StackProtocol};
use jgroups::wire::address::Address;
use jgroups::wire::message::Message;
use jgroups::wire::view::View;

/// `DISCARD`, as far as the test uses it: nothing from an ignored member comes up.
#[derive(Default)]
struct Discard(Mutex<HashSet<Address>>);

impl Protocol for Discard {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        let ignored = msg.src.as_ref().is_some_and(|src| self.0.lock().unwrap().contains(src));
        Box::pin(std::future::ready((!ignored).then_some((sender, msg))))
    }
}

/// `TCP`, `DISCARD`, `discovery`, then the protocols of the upstream test that the crate has.
fn stack(discovery: StackProtocol) -> ProtocolStack {
    let xml = r#"<config>
        <TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/>
        <MERGE3 min_interval="2000" max_interval="5000"/>
        <pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout="3000"/>
    </config>"#;
    let mut stack = ProtocolStack::from_xml(xml).expect("a stack");
    stack.insert(discovery, jgroups::stack::Position::Below, "MERGE3").expect("discovery");
    let discard = ProtocolClass::new("org.example.DISCARD", |_, _| Ok(Arc::new(Discard::default())));
    stack.insert(discard, jgroups::stack::Position::Above, "TCP").expect("DISCARD");
    stack
}

/// `new UUID(uuid, 0)`: `base` keeps the addresses of two tests apart, their order stays.
async fn create(discovery: StackProtocol, name: &str, base: i64, uuid: i64) -> JChannel {
    JChannel::builder(stack(discovery)).name(name).address_generator(move |_| Address::uuid(base + uuid, 0)).build().await.expect("a channel")
}

/// `Util.waitUntilAllChannelsHaveSameView`.
async fn same_view(channels: &[&JChannel], size: usize, timeout: Duration) {
    let until = tokio::time::Instant::now() + timeout;
    loop {
        let mut views = Vec::new();
        for channel in channels {
            views.push(channel.view().await);
        }
        let first = views[0].clone();
        if first.as_ref().is_some_and(|v| v.size() == size) && views.iter().all(|v| v.as_ref().map(|v| &v.view_id) == first.as_ref().map(|v| &v.view_id)) {
            return;
        }
        assert!(tokio::time::Instant::now() < until, "no common view of {size}: {views:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn inject_view(channels: &[&JChannel]) {
    let coord = channels[0].local_address().clone();
    let id = channels[0].view().await.expect("a view").view_id.id;
    let view = View::create(coord, id + 1, channels.iter().map(|c| c.local_address().clone()).collect());
    for channel in channels {
        channel.gms().install_view(view.clone(), None).await;
    }
}

const GROUP: &str = "FILE_PING_Test";

async fn partition_and_merge(discovery: impl Fn() -> StackProtocol, base: i64, group: &str) {
    let a = create(discovery(), "A", base, 1).await;
    let b = create(discovery(), "B", base, 3).await;
    let c = create(discovery(), "C", base, 2).await;
    let d = create(discovery(), "D", base, 4).await;
    for channel in [&a, &b, &c, &d] {
        channel.connect(group).await.expect("connect");
    }
    same_view(&[&a, &b, &c, &d], 4, Duration::from_secs(10)).await;
    assert_eq!(a.view().await.expect("a view").coord(), Some(a.local_address()).as_ref());

    for (channels, ignored) in [([&a, &b], [&c, &d]), ([&c, &d], [&a, &b])] {
        for channel in channels {
            let discard = channel.stack().find::<Discard>().expect("DISCARD");
            discard.0.lock().unwrap().extend(ignored.iter().map(|c| c.local_address().clone()));
        }
    }
    inject_view(&[&a, &b]).await;
    inject_view(&[&c, &d]).await;
    same_view(&[&a, &b], 2, Duration::from_secs(10)).await;
    same_view(&[&c, &d], 2, Duration::from_secs(10)).await;

    // remove all data
    b.stack().find::<FilePing>().expect("the discovery protocol").default_remove_all(group).await;

    a.close().await;
    same_view(&[&b], 1, Duration::from_secs(10)).await;

    for channel in [&a, &b, &c, &d] {
        channel.stack().remove("DISCARD").await.expect("remove");
    }
    same_view(&[&b, &c, &d], 3, Duration::from_secs(30)).await;

    for channel in [d, c, b] {
        channel.close().await;
    }
}

fn directory(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("jgroups-{name}-{}", std::process::id()))
}

#[tokio::test(flavor = "multi_thread")]
async fn file_ping_partition_and_merge() {
    let location = directory("file-ping");
    let xml = format!(
        r#"<config><FILE_PING location="{}" remove_all_data_on_view_change="true" write_data_on_find="true"
           info_writer_max_writes_after_view="0" info_writer_sleep_time="2000"/></config>"#,
        location.display()
    );
    let element = conf::parse(&xml).expect("xml").remove(0);
    partition_and_merge(|| element.clone().into(), 100, GROUP).await;
    let left: Vec<_> = std::fs::read_dir(location.join(GROUP)).expect("the cluster's directory").collect();
    assert!(left.is_empty(), "every member that left removed its data: {left:?}");
    std::fs::remove_dir_all(location).expect("clean up");
}

fn upstream_settings() -> JdbcPing2Config {
    let mut config = JdbcPing2Config::default();
    config.file_ping.remove_all_data_on_view_change = true;
    config.file_ping.write_data_on_find = true;
    config.file_ping.info_writer_max_writes_after_view = 0;
    config.file_ping.info_writer_sleep_time = Duration::from_millis(2000);
    config
}

#[tokio::test(flavor = "multi_thread")]
async fn jdbc_ping2_partition_and_merge() {
    let table = MemoryPingTable::new();
    partition_and_merge(|| jdbc_ping2::class(upstream_settings(), Arc::new(table.clone())).into(), 200, GROUP).await;
    assert_eq!(table.rows(GROUP), []);
}

// ------------------------------- KEYCLOAK_JDBC_PING2's hooks -------------------------------

/// `KEYCLOAK_JDBC_PING2`, with a note of every override that runs.
#[derive(Default)]
struct Keycloak {
    called: Mutex<Vec<String>>,
}

impl Keycloak {
    fn note(&self, ping: &FilePing, hook: &str) {
        self.called.lock().unwrap().push(format!("{:?} {hook}", ping.local_address()));
    }

    /// `learnExistingAddresses()`.
    async fn learn_existing_addresses(&self, ping: &FilePing, cluster: &str) {
        for data in ping.read_from_db(cluster).await.expect("rows") {
            if let Some(member) = data.sender.as_ref().filter(|m| **m != ping.local_address()) {
                ping.add_to_caches(member, data.logical_name.as_deref(), data.physical_addr.as_ref()).await;
            }
        }
    }
}

/// `toUUID(addr)`.
fn to_uuid(address: &Address) -> Address {
    match address {
        Address::ExtendedUuid { most_sig_bits, least_sig_bits, .. } => Address::uuid(*most_sig_bits, *least_sig_bits),
        other => other.clone(),
    }
}

impl PingHooks for Keycloak {
    fn address(&self, local: Address) -> Address {
        self.called.lock().unwrap().push("address".into());
        to_uuid(&local)
    }

    fn handle_view<'a>(&'a self, ping: &'a FilePing, view: &'a View, old: Option<&'a View>, coord_changed: bool) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.note(ping, "handle_view");
            let cluster = ping.cluster_name().expect("connected");
            self.learn_existing_addresses(ping, &cluster).await;
            let config = ping.config();
            if ping.is_coord() {
                if config.remove_old_coords_on_view_change
                    && let Some(old_coord) = old.and_then(View::creator)
                {
                    self.remove(ping, &cluster, old_coord).await;
                }
                let left = View::diff(old, view).1;
                if coord_changed || config.update_store_on_view_change || !left.is_empty() {
                    ping.write_all(&left).await;
                    if config.remove_all_data_on_view_change {
                        // `removeAllNotInCurrentView()`
                        for data in ping.read_from_db(&cluster).await.expect("rows") {
                            if let Some(member) = data.sender.filter(|m| !view.contains_member(m)) {
                                self.remove(ping, &cluster, &member).await;
                            }
                        }
                    }
                    if config.remove_all_data_on_view_change || config.remove_old_coords_on_view_change {
                        ping.start_info_writer();
                    }
                }
            }
        })
    }

    fn find_members<'a>(&'a self, ping: &'a FilePing, cluster: &'a str, initial_discovery: bool) -> BoxFuture<'a, Responses> {
        Box::pin(async move {
            self.note(ping, "find_members");
            if initial_discovery {
                let found = ping.read_from_db(cluster).await.expect("rows");
                let physical = ping.context().transport().local_address().clone();
                let mut responses = Responses::new(0, false);
                for data in found {
                    responses.add_response(data, false);
                }
                ping.send_discovery_response(&responses, physical.clone()).await;
                let name = jgroups::util::name_cache::get(&ping.local_address());
                let own = PingData::full(Some(ping.local_address().clone()), true, name.as_deref(), Some(physical)).coord(ping.is_coord());
                self.write(ping, std::slice::from_ref(&own), cluster).await;
            }
            ping.default_find_members(cluster, initial_discovery).await
        })
    }

    fn remove_all<'a>(&'a self, ping: &'a FilePing, _cluster: &'a str) -> BoxFuture<'a, ()> {
        self.note(ping, "remove_all");
        Box::pin(std::future::ready(()))
    }

    fn is_info_writer_running(&self, _ping: &FilePing) -> bool {
        false
    }

    fn write_to_db<'a>(&'a self, ping: &'a FilePing, data: &'a PingData, cluster: &'a str) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(async move {
            self.note(ping, "write_to_db");
            let _lock = ping.lock_table().await;
            let mut connection = ping.connection().await?;
            let own_transaction = connection.auto_commit();
            if own_transaction {
                connection.begin().await?;
            }
            let member = data.sender.as_ref().ok_or_else(|| TableError("no member".into()))?;
            let mut written = self.delete(ping, &mut *connection, cluster, member).await;
            if written.is_ok() {
                written = self.insert(ping, &mut *connection, data, cluster).await;
            }
            match (own_transaction, written) {
                (true, Ok(())) => connection.commit().await,
                (true, Err(e)) => connection.rollback().await.and(Err(e)),
                (false, written) => written,
            }
        })
    }

    fn insert<'a>(
        &'a self, ping: &'a FilePing, connection: &'a mut dyn PingConnection, data: &'a PingData, cluster: &'a str,
    ) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(async move {
            self.note(ping, "insert");
            let mut data = data.clone();
            data.sender = data.sender.as_ref().map(to_uuid);
            ping.default_insert(connection, &data, cluster).await
        })
    }

    fn delete<'a>(
        &'a self, ping: &'a FilePing, connection: &'a mut dyn PingConnection, cluster: &'a str, address: &'a Address,
    ) -> BoxFuture<'a, Result<(), TableError>> {
        Box::pin(async move {
            self.note(ping, "delete");
            ping.default_delete(connection, cluster, &to_uuid(address)).await
        })
    }

    fn error(&self, what: &str, error: &str) {
        panic!("{what}: {error}");
    }
}

/// An address with a site, as Keycloak's is.
fn with_site(n: i64) -> Address {
    Address::ExtendedUuid { most_sig_bits: n, least_sig_bits: n, flags: 0, entries: vec![(b"site".to_vec(), b"x".to_vec())] }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subclass_under_id_1025_has_its_overrides_called() {
    const NAME: &str = "org.example.KEYCLOAK_JDBC_PING2";
    let table = MemoryPingTable::new();
    let hooks = Arc::new(Keycloak::default());
    let class = jdbc_ping2::class_with_hooks(NAME, JdbcPing2Config::default(), Arc::new(table.clone()), hooks.clone());
    add_protocol(1025, class).expect("registered");
    let xml = format!(
        r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/>
           <{NAME} remove_all_data_on_view_change="true" info_writer_max_writes_after_view="0"/><pbcast.GMS/></config>"#
    );
    let mut channels = Vec::new();
    for (name, n) in [("A", 301), ("B", 302)] {
        let stack = ProtocolStack::from_xml(&xml).expect("a stack");
        let channel = JChannel::builder(stack).name(name).address_generator(move |_| with_site(n)).build().await.expect("a channel");
        channel.connect("keycloak").await.expect("connect");
        channels.push(channel);
    }
    let (a, b) = (&channels[0], &channels[1]);
    same_view(&[a, b], 2, Duration::from_secs(10)).await;
    let ping = a.stack().find::<FilePing>().expect("the protocol");
    assert_eq!(ping.context().id(), 1025);
    assert!(matches!(ping.local_address(), Address::Uuid { .. }), "the address hook");

    let rows = |table: &MemoryPingTable| -> Vec<(String, bool)> { table.rows("keycloak").into_iter().map(|r: PingRow| (r.address, r.coord)).collect() };
    let row = |n: i64, coord| (jgroups::protocols::discovery::ping_text::address_to_string(&Address::uuid(n, n)).expect("a UUID"), coord);
    assert_eq!(rows(&table), [row(301, true), row(302, false)]);

    b.close().await;
    same_view(&[a], 1, Duration::from_secs(10)).await;
    assert_eq!(rows(&table), [row(301, true)]);
    a.close().await;
    assert_eq!(rows(&table), []);

    let called = hooks.called.lock().unwrap().clone();
    for n in [301, 302] {
        let member = format!("{:?}", Address::uuid(n, n));
        for hook in ["handle_view", "find_members", "write_to_db", "insert", "delete"] {
            assert!(called.contains(&format!("{member} {hook}")), "{hook} of {n}: {called:?}");
        }
    }
    assert_eq!(called.iter().filter(|c| *c == "address").count(), 2);
    assert!(!called.iter().any(|c| c.ends_with("remove_all")), "Keycloak never clears the table");
}

/// `removeAll` overridden, under the base class's own view change.
#[tokio::test(flavor = "multi_thread")]
async fn an_overridden_remove_all_is_the_one_the_view_change_calls() {
    let hooks = Arc::new(Keycloak::default());
    struct RemoveAll(Arc<Keycloak>);
    impl PingHooks for RemoveAll {
        fn remove_all<'a>(&'a self, ping: &'a FilePing, cluster: &'a str) -> BoxFuture<'a, ()> {
            self.0.remove_all(ping, cluster)
        }
    }
    let table = Arc::new(MemoryPingTable::new());
    let class = jdbc_ping2::class_with_hooks("org.example.REMOVE_ALL", upstream_settings(), table, Arc::new(RemoveAll(hooks.clone())));
    let channel = create(class.into(), "A", 400, 1).await;
    channel.connect("remove-all").await.expect("connect");
    assert!(hooks.called.lock().unwrap().iter().any(|c| c.ends_with("remove_all")));
    channel.close().await;
}
