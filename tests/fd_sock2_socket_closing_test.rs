//! Upstream's `FD_SOCK2_Test`. Its ports are below the range the system picks a port from (32768 and up on Linux,
//! 49152 and up on macOS and Windows). A released port of that range is the next one the system gives away, so another
//! program on the machine that asks for any port can have the server's before this test asks for it again.

use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;

use jgroups::channel::JChannel;
use jgroups::protocols::fd_sock2::FdSock2;

fn fd(channel: &JChannel) -> Arc<FdSock2> {
    channel.stack().find().expect("FD_SOCK2")
}

// FD_SOCK2_Test#testSocketClosing (JGRP-2647). A disconnected channel cannot connect again here, so each run is a new
// one, and the server's port is asked for back after each.
#[tokio::test(flavor = "multi_thread")]
async fn socket_closing() {
    // 20000..25000 for the transport and 5000 above it for the server; each process has its own start
    let base = 20_000 + std::process::id() % 5_000;
    let xml = format!(
        r#"<config><TCP bind_addr="127.0.0.1" bind_port="{base}" port_range="50"/><TCPPING initial_hosts="" port_range="0"/>
           <FD_SOCK2 offset="5000" port_range="20"/><NAKACK2/><UNICAST3/><STABLE/>
           <GMS join_timeout="1" print_local_addr="false"/></config>"#
    );
    for run in 0..1000 {
        let a = JChannel::new(&xml).await.unwrap_or_else(|e| panic!("run {run}: {e}"));
        a.connect("FD_SOCK2_Test").await.unwrap_or_else(|e| panic!("run {run}: {e}"));
        let server = fd(&a).actual_bind_port();
        assert!((25_000..32_768).contains(&server), "run {run}: server port {server}");
        a.disconnect().await;
        // `stop` closes the listening socket before it returns, so the port is free at once. Asked for on the address the
        // server listens on, every one: macOS lets one address of a port be bound beside a listener on all of them.
        if let Err(e) = TcpListener::bind((Ipv4Addr::UNSPECIFIED, server)) {
            panic!("run {run}: port {server} not free: {e}");
        }
    }
}
