//! What a `disconnect` and a later `connect` keep and what they drop. JGroups keeps its protocols and starts them again;
//! here the ported ones are made anew, so nothing of the stopped ones may stay and what was set on them has to be there.

mod channel_support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use channel_support::*;
use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::protocols::discovery::file_ping::FilePing;
use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::protocols::discovery::{Discovery, Responses, TcpPing};
use jgroups::protocols::fc::{FlowControlConfig, Ufc};
use jgroups::stack::{BoxFuture, BuildError, Position, Protocol, ProtocolClass, ProtocolContext, ProtocolStack};
use jgroups::wire::address::Address;

fn tasks() -> usize {
    tokio::runtime::Handle::current().metrics().num_alive_tasks()
}

/// Aborted tasks leave when the runtime gets to them.
async fn settled_tasks() -> usize {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    tasks()
}

/// Reconnects `ch` `rounds` times; how many of the stacks it had are still there afterwards.
async fn reconnect(ch: &JChannel, cluster: &str, rounds: usize) -> usize {
    let mut stacks = Vec::new();
    for _ in 0..rounds {
        ch.connect(cluster).await.unwrap();
        let (gms, nakack2, unicast3, stable) = (ch.gms(), ch.nakack2(), ch.unicast3(), ch.stable());
        stacks.push((Arc::downgrade(&gms), Arc::downgrade(&nakack2), Arc::downgrade(&unicast3), Arc::downgrade(&stable)));
        ch.disconnect().await;
    }
    // the channel keeps the stack it stopped last until it connects again
    ch.connect(cluster).await.unwrap();
    settled_tasks().await;
    stacks.iter().filter(|s| s.0.strong_count() + s.1.strong_count() + s.2.strong_count() + s.3.strong_count() > 0).count()
}

#[tokio::test]
async fn a_thousand_reconnects_keep_nothing_of_the_old_stacks() {
    let ch = channel(DEFAULT_STACK, "A").await;
    ch.connect("reconnect.keeps-nothing").await.unwrap();
    let connected = settled_tasks().await;
    ch.disconnect().await;
    let disconnected = settled_tasks().await;

    let kept = reconnect(&ch, "reconnect.keeps-nothing", 1000).await;
    assert_eq!(kept, 0, "stacks kept; {} tasks, {connected} after one connect", tasks());
    assert!(tasks() <= connected + 1, "{} tasks, {connected} after one connect", tasks());
    ch.disconnect().await;
    assert!(settled_tasks().await <= disconnected, "{} tasks, {disconnected} after one disconnect", tasks());
    ch.close().await;
    assert_eq!(settled_tasks().await, 0, "tasks of a closed channel");
}

#[tokio::test]
async fn nothing_of_a_disconnected_channel_runs() {
    let xml = "<config><TCP bind_addr=\"127.0.0.1\"/><TCPPING/><MERGE3/><FD_SOCK2/><FD_ALL3/><VERIFY_SUSPECT2/></config>";
    let (a, b) = (channel(xml, "A").await, channel(DEFAULT_STACK, "B").await);
    for (ch, cluster) in [(&a, "reconnect.stopped.tcp"), (&b, "reconnect.stopped.loopback")] {
        ch.connect(cluster).await.unwrap();
        ch.disconnect().await;
    }
    assert_eq!(settled_tasks().await, 0);
}

/// An application's protocol that notes its life cycle.
#[derive(Default)]
struct Noted {
    starts: AtomicUsize,
    stops: AtomicUsize,
    context: OnceLock<ProtocolContext>,
    text: Mutex<String>,
}

impl Protocol for Noted {
    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(())))
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

fn noted(name: &str) -> ProtocolClass {
    ProtocolClass::new(name, |_, context| {
        let protocol = Arc::new(Noted::default());
        let _ = protocol.context.set(context.clone());
        Ok(protocol)
    })
}

#[tokio::test]
async fn settings_and_protocols_put_in_survive_a_reconnect() {
    let stack = ProtocolStack::from_xml(DEFAULT_STACK).unwrap();
    let ch = JChannel::builder(stack).name("A").build().await.unwrap();
    let cluster = "reconnect.settings";
    ch.connect(cluster).await.unwrap();
    ch.stack().insert(noted("NOTED"), Position::Above, "GMS").await.unwrap();
    let protocol = ch.stack().find::<Noted>().unwrap();
    *protocol.text.lock().unwrap() = "set by hand".into();
    ch.discard().unwrap().discard_all(true);
    let names = ch.stack().protocol_names();
    let first = ch.local_address().clone();

    ch.disconnect().await;
    ch.connect(cluster).await.unwrap();

    assert_eq!(ch.stack().protocol_names(), names);
    let again = ch.stack().find::<Noted>().unwrap();
    assert!(Arc::ptr_eq(&protocol, &again), "the protocol put in is the same one");
    assert_eq!(*again.text.lock().unwrap(), "set by hand");
    assert_eq!((again.starts.load(Ordering::SeqCst), again.stops.load(Ordering::SeqCst)), (2, 1));
    let local = ch.local_address().clone();
    assert_ne!(local, first);
    assert_eq!(again.context.get().unwrap().local_address().clone(), local);
    assert!(ch.discard().unwrap().is_discard_all());

    assert!(ch.stack().remove("NOTED").await.unwrap());
    ch.disconnect().await;
    ch.connect(cluster).await.unwrap();
    assert!(ch.stack().find::<Noted>().is_none(), "one taken out stays out");
    ch.close().await;
}

/// `junit/org/jgroups/tests/UUIDCacheClearTest.java`, over `TCP` and `TCPPING`: `SHARED_LOOPBACK` has no address cache.
mod uuid_cache_clear_test {
    use super::*;

    // UUIDCacheClearTest#testCacheClear
    #[tokio::test]
    async fn cache_clear() {
        let xml = |hosts: &str| {
            format!("<config><TCP bind_addr=\"127.0.0.1\" bind_port=\"0\"/><TCPPING initial_hosts=\"{hosts}\" port_range=\"0\"/></config>")
        };
        let a = channel(&xml(""), "A").await;
        a.connect("UUIDCacheClearTest").await.unwrap();
        let Address::IpAddress { port, .. } = a.physical_address() else { panic!("TCP listens on an IP address") };
        let b = channel(&xml(&format!("127.0.0.1[{port}]")), "B").await;
        b.connect("UUIDCacheClearTest").await.unwrap();
        wait_until_same_view(&[&a, &b]).await;

        a.send(Some(b.local_address()), b"one".to_vec()).await.unwrap();
        b.send(Some(a.local_address()), b"one".to_vec()).await.unwrap();
        assert_eq!(receive(&a, 1).await[0].1, b"one");
        assert_eq!(receive(&b, 1).await[0].1, b"one");

        for ch in [&a, &b] {
            ch.stack().clear_logical_address_cache().await;
        }
        // dropped while the address is unknown, brought by UNICAST3 once discovery has found it
        a.send(Some(b.local_address()), b"one".to_vec()).await.unwrap();
        b.send(Some(a.local_address()), b"two".to_vec()).await.unwrap();
        assert_eq!(receive(&b, 1).await, [(a.local_address(), b"one".to_vec())]);
        assert_eq!(receive(&a, 1).await, [(b.local_address(), b"two".to_vec())]);
        close(&[&b, &a]).await;
    }
}

/// `TCPPING` with a setting of its own.
struct OwnPing {
    base: TcpPing,
    text: Mutex<String>,
}

impl Protocol for OwnPing {
    fn base(&self) -> Option<&dyn Protocol> {
        Some(&self.base)
    }
}

impl Discovery for OwnPing {
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, timeout: Duration) -> BoxFuture<'a, Responses> {
        Discovery::find_members(&self.base, cluster_name, break_on_coord_rsp, timeout)
    }
}

/// `UFC` with a setting of its own.
struct OwnUfc {
    base: Arc<Ufc>,
    text: Mutex<String>,
}

impl Protocol for OwnUfc {
    fn base(&self) -> Option<&dyn Protocol> {
        Some(&*self.base)
    }
}

/// `TCP` under an `OWN_PING` that asks `peer`, and an `OWN_UFC`.
fn extended(peer: Option<u16>) -> ProtocolStack {
    let mut stack = ProtocolStack::from_xml(
        "<config><TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/><TCPPING/>\
         <pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"2000\"/></config>",
    )
    .unwrap();
    let ping = ProtocolClass::discovery("org.example.OWN_PING", move |_, ctx| {
        let mut config = ProtocolConfig::new("TCPPING").with("port_range", "0");
        if let Some(port) = peer {
            config = config.with("initial_hosts", &format!("127.0.0.1[{port}]"));
        }
        let config = TcpPingConfig::from_protocol_config(&config).map_err(|e| BuildError(e.to_string()))?;
        let base = TcpPing::new(ctx.transport().clone(), config, ctx.local_address(), ctx.coordinator_flag().clone());
        Ok(Arc::new(OwnPing { base, text: Mutex::default() }))
    });
    stack.replace("TCPPING", ping).unwrap();
    stack.push(ProtocolClass::new("org.example.OWN_UFC", |_, ctx| {
        let base = Ufc::new(ctx.local_address(), ctx.transport().clone(), FlowControlConfig::default());
        Ok(Arc::new(OwnUfc { base, text: Mutex::default() }))
    }));
    stack
}

// `JChannel.connect` after a `disconnect` starts the protocols it has: an instance keeps what was set on it
#[tokio::test]
async fn a_protocol_that_extends_a_ported_one_is_the_same_after_a_reconnect() {
    let a = JChannel::builder(extended(None)).name("A").build().await.unwrap();
    let cluster = "reconnect.extended";
    a.connect(cluster).await.unwrap();
    let Address::IpAddress { port, .. } = a.physical_address() else { panic!("TCP listens on an IP address") };
    let b = JChannel::builder(extended(Some(port))).name("B").build().await.unwrap();
    b.connect(cluster).await.unwrap();
    wait_until_same_view(&[&a, &b]).await;
    let (ping, ufc) = (b.stack().find::<OwnPing>().unwrap(), b.stack().find::<OwnUfc>().unwrap());
    *ping.text.lock().unwrap() = "ping set by hand".into();
    *ufc.text.lock().unwrap() = "ufc set by hand".into();

    b.disconnect().await;
    b.connect(cluster).await.unwrap();
    wait_until_same_view(&[&a, &b]).await;

    let (ping_again, ufc_again) = (b.stack().find::<OwnPing>().unwrap(), b.stack().find::<OwnUfc>().unwrap());
    assert!(Arc::ptr_eq(&ping, &ping_again), "OWN_PING is another instance: {:?}", ping_again.text);
    assert!(Arc::ptr_eq(&ufc, &ufc_again), "OWN_UFC is another instance: {:?}", ufc_again.text);
    // and both work under the new address
    b.send(Some(a.local_address()), vec![1; 100]).await.unwrap();
    assert_eq!(receive(&a, 1).await, [(b.local_address(), vec![1; 100])]);
    assert_eq!(ufc.base.sender_credits_for(&a.local_address()).await, FlowControlConfig::default().max_credits - 100);
    close(&[&b, &a]).await;
}

#[tokio::test]
async fn file_ping_is_the_same_after_a_reconnect_and_writes_the_new_address() {
    let dir = std::env::temp_dir().join(format!("jgroups-reconnect-{}", std::process::id()));
    let xml = format!(
        "<config><SHARED_LOOPBACK/><FILE_PING location=\"{}\"/><NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout=\"1000\"/></config>",
        dir.display()
    );
    let a = channel(&xml, "A").await;
    let cluster = "reconnect.file_ping";
    a.connect(cluster).await.unwrap();
    let ping = a.stack().find::<FilePing>().unwrap();
    let (written, first) = (ping.writes(), a.local_address());
    assert!(written > 0);

    a.disconnect().await;
    a.connect(cluster).await.unwrap();

    assert!(Arc::ptr_eq(&ping, &a.stack().find::<FilePing>().unwrap()), "FILE_PING is another instance");
    assert!(ping.writes() > written, "{} writes, {written} before", ping.writes());
    assert_ne!(a.local_address(), first);
    assert_eq!(ping.local_address().clone(), a.local_address());
    let b = channel(&xml, "B").await;
    assert_eq!(b.connect(cluster).await.unwrap().size(), 2, "B found A in the store");
    close(&[&b, &a]).await;
    std::fs::remove_dir_all(dir).unwrap();
}
