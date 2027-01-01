//! Upstream's `FD_SOCK2_Test`. A test target of its own, so that no other test takes a port while it asks for the one
//! just given up.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::protocols::fd_sock2::FdSock2;

fn fd(channel: &JChannel) -> Arc<FdSock2> {
    channel.stack().find().expect("FD_SOCK2")
}

// FD_SOCK2_Test#testSocketClosing (JGRP-2647). A disconnected channel cannot connect again here, so each run is a new
// one, and the server's port is asked for back after each.
#[tokio::test(flavor = "multi_thread")]
async fn socket_closing() {
    let xml = r#"<config><TCP bind_addr="127.0.0.1" port_range="0"/><TCPPING initial_hosts="" port_range="0"/>
           <FD_SOCK2 offset="1" port_range="20"/><NAKACK2/><UNICAST3/><STABLE/>
           <GMS join_timeout="1" print_local_addr="false"/></config>"#;
    for run in 0..1000 {
        let a = JChannel::new(xml).await.unwrap_or_else(|e| panic!("run {run}: {e}"));
        a.connect("FD_SOCK2_Test").await.unwrap_or_else(|e| panic!("run {run}: {e}"));
        let server = fd(&a).actual_bind_port();
        assert_ne!(server, 0, "run {run}");
        a.disconnect().await;
        // a port still held by the server stays so; another program's passing connection on it does not
        let until = Instant::now() + Duration::from_secs(2);
        while let Err(e) = TcpListener::bind(("127.0.0.1", server)) {
            assert!(Instant::now() < until, "run {run}: port {server} not free: {e}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
