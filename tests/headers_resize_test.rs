//! `HeadersResizeTest` (`upstream/tests/junit-functional/org/jgroups/tests/HeadersResizeTest.java`, JGRP-2120):
//! messages sent to a member arrive with their transport header. Upstream holds them back in a bundler of its own so
//! that they leave as one batch; the bundler here holds nothing back while it has nothing to write. A batch's messages
//! keeping their transport header is `wire::batch`'s test.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::stack::BoxFuture;
use jgroups::wire::address::Address;
use jgroups::wire::ids::PROT_ID_TP;
use jgroups::wire::message::{FLAG_DONT_BUNDLE, FLAG_OOB, Message};

const STACK: &str =
    "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><STABLE/><GMS print_local_addr=\"false\"/></config>";

#[derive(Default)]
struct Got {
    msgs: AtomicUsize,
    transport_headers: AtomicUsize,
}

impl UpHandler for Got {
    fn up<'a>(&'a self, _sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.msgs.fetch_add(1, Ordering::SeqCst);
            if msg.get_header(PROT_ID_TP).is_some() {
                self.transport_headers.fetch_add(1, Ordering::SeqCst);
            }
        })
    }
}

async fn wait_until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn resizing() {
    let a = JChannel::new(STACK).await.unwrap();
    let b = JChannel::new(STACK).await.unwrap();
    let got = Arc::new(Got::default());
    b.set_up_handler(Some(got.clone())).await;
    a.connect("HeadersResizeTest").await.unwrap();
    b.connect("HeadersResizeTest").await.unwrap();
    wait_until("one view of both", async || {
        let (va, vb) = (a.view().await, b.view().await);
        va.as_ref().is_some_and(|v| v.size() == 2) && va == vb
    })
    .await;

    let dest = b.address().unwrap();
    for i in 1..=5u8 {
        let mut msg = Message::bytes(Some(dest.clone()), vec![i]);
        msg.set_flag(FLAG_OOB | FLAG_DONT_BUNDLE);
        a.send_message(msg).await.unwrap();
    }
    wait_until("five messages with their transport header", async || {
        got.msgs.load(Ordering::SeqCst) >= 5 && got.transport_headers.load(Ordering::SeqCst) == 5
    })
    .await;
    b.close().await;
    a.close().await;
}
