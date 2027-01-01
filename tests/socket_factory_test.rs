//! `TCP` opens its sockets through the factory the channel was given.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use jgroups::channel::JChannel;
use jgroups::stack::ProtocolStack;
use jgroups::transport::BoxFuture;
use jgroups::transport::tcp::socket::{Connection, Listener, PlainSockets, SocketFactory, SocketOptions};
use jgroups::wire::address::Address;

#[derive(Default)]
struct Counting {
    bound: AtomicUsize,
    connected: AtomicUsize,
}

impl SocketFactory for Counting {
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        self.bound.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Connection>> {
        self.connected.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { PlainSockets.connect(addr, options).await })
    }
}

async fn node(sockets: Arc<Counting>, initial_hosts: &str) -> JChannel {
    let xml = format!(
        r#"<config><TCP bind_addr="127.0.0.1" port_range="0"/><TCPPING initial_hosts="{initial_hosts}" port_range="0"/>
           <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="500"/></config>"#
    );
    let channel = JChannel::builder(ProtocolStack::from_xml(&xml).unwrap()).socket_factory(sockets).build().await.unwrap();
    channel.connect("socket-factory").await.unwrap();
    channel
}

#[tokio::test(flavor = "multi_thread")]
async fn the_transport_takes_its_sockets_from_the_factory() {
    let (first, second) = (Arc::new(Counting::default()), Arc::new(Counting::default()));
    let a = node(first.clone(), "").await;
    let Address::IpAddress { port, .. } = *a.physical_address() else { panic!("TCP's address is an IpAddress") };
    let b = node(second.clone(), &format!("127.0.0.1[{port}]")).await;

    assert_eq!(b.view().await.expect("a view").members.len(), 2);
    assert_eq!((first.bound.load(Ordering::SeqCst), second.bound.load(Ordering::SeqCst)), (1, 1));
    assert!(second.connected.load(Ordering::SeqCst) >= 1, "the joiner connects through its factory");

    b.close().await;
    a.close().await;
}
