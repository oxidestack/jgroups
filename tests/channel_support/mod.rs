//! What the ports of upstream's channel, membership and merge tests share: channels by name, `Util`'s waits and the
//! listeners that record what a channel sees. `SHARED_LOOPBACK` routes by cluster name in the whole process and the
//! tests run in parallel, so every test has cluster names of its own.

#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::protocols::gms::MembershipListener;
use jgroups::stack::{BoxFuture, ProtocolStack};
use jgroups::wire::address::Address;
use jgroups::wire::view::View;

/// What `udp.xml` stacks above its transport and discovery, over `SHARED_LOOPBACK`.
pub const DEFAULT_STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><MERGE3/><FD_ALL3/><VERIFY_SUSPECT2/>\
     <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout=\"1000\"/><UFC/><MFC/><FRAG2/></config>";

/// Long enough for a host at a load of 100; a test that passes leaves as soon as the state is there.
pub const WAIT: Duration = Duration::from_secs(60);

pub async fn channel(xml: &str, name: &str) -> JChannel {
    JChannel::builder(ProtocolStack::from_xml(xml).unwrap())
        .name(name)
        .build()
        .await
        .unwrap()
}

/// A channel whose address is `UUID(0, low)`, so that the order of the members is known.
pub async fn numbered_channel(xml: &str, name: &str, low: i64) -> JChannel {
    JChannel::builder(ProtocolStack::from_xml(xml).unwrap())
        .name(name)
        .address_generator(move |_| Address::uuid(0, low))
        .build()
        .await
        .unwrap()
}

pub async fn wait_until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !done().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn views(channels: &[&JChannel]) -> Vec<Option<View>> {
    let mut views = Vec::with_capacity(channels.len());
    for ch in channels {
        views.push(ch.view().await);
    }
    views
}

pub async fn view_of(ch: &JChannel) -> View {
    ch.view().await.expect("a view")
}

/// `Util.waitUntilAllChannelsHaveSameView`: one view, of exactly these channels.
pub async fn wait_until_same_view(channels: &[&JChannel]) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let all = views(channels).await;
        if let Some(Some(first)) = all.first()
            && first.size() == channels.len()
            && all.iter().all(|v| v.as_ref() == Some(first))
            && channels
                .iter()
                .all(|c| first.contains_member(&c.local_address()))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "channels never agreed on a view: {all:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn wait_for_size(ch: &JChannel, size: usize) {
    wait_until(&format!("a view of {size}"), async || {
        ch.view().await.is_some_and(|v| v.size() == size)
    })
    .await;
}

/// `Util.close(c, b, a)`.
pub async fn close(channels: &[&JChannel]) {
    for ch in channels {
        ch.close().await;
    }
}

/// `Receiver.viewAccepted`: every view, in the order seen.
#[derive(Default)]
pub struct Views(pub Mutex<Vec<View>>);

impl Views {
    pub fn install(ch: &JChannel) -> Arc<Views> {
        let views = Arc::new(Views::default());
        ch.gms().add_membership_listener(views.clone());
        views
    }

    pub fn all(&self) -> Vec<View> {
        self.0.lock().unwrap().clone()
    }

    pub fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl MembershipListener for Views {
    fn view_accepted<'a>(
        &'a self,
        view: &'a View,
        _subgroups: Option<&'a [View]>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move { self.0.lock().unwrap().push(view.clone()) })
    }
}

/// The next `count` messages the channel delivers.
pub async fn receive(ch: &JChannel, count: usize) -> Vec<(Address, Vec<u8>)> {
    let mut got = Vec::with_capacity(count);
    while got.len() < count {
        match tokio::time::timeout(WAIT, ch.receive()).await {
            Ok(Some(msg)) => got.push(msg),
            other => panic!("{} of {count} messages arrived: {other:?}", got.len()),
        }
    }
    got
}
