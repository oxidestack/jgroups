//! `NAKACK_Test` (`tests/junit/org/jgroups/tests/NAKACK_Test.java`), `NakackTest` and `NakackUnitTest`
//! (`tests/junit-functional/org/jgroups/tests/`): NAKACK2 through whole channels, over `SHARED_LOOPBACK`.

mod nakack_support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use jgroups::channel::JChannel;
use jgroups::stack::Position;
use jgroups::wire::message::{FLAG_OOB, TRANSIENT_FLAG_DONT_LOOPBACK};
use nakack_support::*;

async fn three(cluster: &str) -> [JChannel; 3] {
    let channels = [channel(STACK, "A").await, channel(STACK, "B").await, channel(STACK, "C").await];
    for ch in &channels {
        ch.connect(cluster).await.unwrap();
    }
    same_view(&channels.each_ref()).await;
    channels
}

async fn close(channels: &[JChannel]) {
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}

/// JGRP-379: 1, 2, 3, 4 (OOB) and 5 are multicast, 3 is lost twice and comes back by retransmission, after 4. Everything
/// arrives, and in order but for 4.
#[tokio::test(flavor = "multi_thread")]
async fn out_of_band_messages() {
    let channels = [channel(STACK, "A").await, channel(STACK, "B").await, channel(STACK, "C").await];
    let inboxes = [receiver(&channels[0]).await, receiver(&channels[1]).await, receiver(&channels[2]).await];
    // `DISCARD_PAYLOAD`: the multicast carrying 3, twice
    let dropped = Arc::new(AtomicUsize::new(0));
    let count = dropped.clone();
    splice(&channels[0], "DISCARD_PAYLOAD", Position::Below, "NAKACK2", move |_| {
        let count = count.clone();
        DropDown(move |msg: &jgroups::wire::message::Message| number(msg) == 3 && count.fetch_add(1, Ordering::SeqCst) < 2)
    })
    .await;
    for ch in &channels {
        ch.connect("NAKACK_Test-oob").await.unwrap();
    }
    same_view(&channels.each_ref()).await;
    for i in 1..=5 {
        let mut msg = numbered(None, i);
        if i == 4 {
            msg.set_flag(FLAG_OOB);
        }
        channels[0].send_message(msg).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    wait_until(20, "the five messages", || inboxes.iter().all(|i| i.len() >= 5)).await;
    assert!(dropped.load(Ordering::SeqCst) >= 3, "3 was lost twice and sent a third time");
    for inbox in &inboxes {
        let mut seqnos = inbox.numbers();
        seqnos.retain(|n| *n != 4);
        assert_eq!(seqnos, [1, 2, 3, 5]);
    }
    close(&channels).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn oob_batch() {
    let a = channel(STACK, "A").await;
    let b = channel(STACK, "B").await;
    let inbox = receiver(&b).await;
    splice(&b, "MAKE_BATCH", Position::Below, "NAKACK2", |ctx| MakeBatch::new(ctx, false)).await;
    a.connect("NAKACK_Test-batch").await.unwrap();
    b.connect("NAKACK_Test-batch").await.unwrap();
    same_view(&[&a, &b]).await;
    for i in 1..=5 {
        let mut msg = numbered(None, i);
        msg.set_flag(FLAG_OOB);
        a.send_message(msg).await.unwrap();
    }
    wait_until(5, "the five messages", || inbox.len() == 5).await;
    let mut numbers = inbox.numbers();
    numbers.sort_unstable();
    assert_eq!(numbers, [1, 2, 3, 4, 5]);
    b.close().await;
    a.close().await;
}

/// JGRP-2720: A multicasts, leaves, comes back and multicasts again; everyone gets all of it. A channel here is not
/// connected a second time, so A comes back as a new channel, as JGroups's comes back with a new address.
#[tokio::test(flavor = "multi_thread")]
async fn reconnect() {
    let mut channels = three("NAKACK_Test-reconnect").await;
    let mut inboxes = [receiver(&channels[0]).await, receiver(&channels[1]).await, receiver(&channels[2]).await];
    for i in 1..=10 {
        channels[0].send_message(numbered(None, i)).await.unwrap();
    }
    wait_until(5, "ten messages each", || inboxes.iter().all(|i| i.len() == 10)).await;
    channels[0].close().await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    channels[0] = channel(STACK, "A").await;
    inboxes[0] = receiver(&channels[0]).await;
    channels[0].connect("NAKACK_Test-reconnect").await.unwrap();
    same_view(&channels.each_ref()).await;
    for inbox in &inboxes {
        inbox.clear();
    }
    for i in 11..=20 {
        channels[0].send_message(numbered(None, i)).await.unwrap();
    }
    wait_until(5, "ten more messages each", || inboxes.iter().all(|i| i.len() == 10)).await;
    for inbox in &inboxes {
        assert_eq!(inbox.numbers(), (11..=20).collect::<Vec<_>>());
    }
    close(&channels).await;
}

/// `NakackTest#testReceptionOfAllMessages`: of three members two multicast 1000 messages each, and every member gets
/// all of them, each sender's in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reception_of_all_messages() {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
        <MERGE3 min_interval=\"1000\" max_interval=\"3000\"/><NAKACK2/><UNICAST3/><STABLE max_bytes=\"50000\"/>\
        <GMS print_local_addr=\"false\"/><UFC/><MFC/><FRAG2/></config>";
    let channels = [channel(xml, "A").await, channel(xml, "B").await, channel(xml, "C").await];
    for ch in &channels {
        ch.connect("NakackTest").await.unwrap();
    }
    let inboxes = [receiver(&channels[0]).await, receiver(&channels[1]).await, receiver(&channels[2]).await];
    same_view(&channels.each_ref()).await;
    let channels = channels.map(Arc::new);
    let senders: Vec<_> = channels[1..]
        .iter()
        .cloned()
        .map(|ch| {
            tokio::spawn(async move {
                for i in 1..=1000 {
                    ch.send_message(numbered(None, i)).await.unwrap();
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.unwrap();
    }
    wait_until(10, "all messages", || inboxes.iter().map(|i| i.len()).sum::<usize>() >= 2 * 1000 * 3).await;
    assert_eq!(inboxes.iter().map(|i| i.len()).sum::<usize>(), 2 * 1000 * 3);
    for inbox in &inboxes {
        for sender in &channels[1..] {
            assert_eq!(inbox.from(&sender.local_address()), (1..=1000).collect::<Vec<_>>());
        }
    }
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}

/// `NakackUnitTest#_testMessagesToAllWithDontLoopback`: of twelve multicasts, regular and OOB, some `DONT_LOOPBACK`,
/// the sender gets those without the flag and the other member all.
async fn messages_to_all_with_dont_loopback(cluster: &str, batching: bool) {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><STABLE/><GMS/>\
        <FRAG2 frag_size=\"8000\"/></config>";
    let a = channel(xml, "A").await;
    let b = channel(xml, "B").await;
    if batching {
        for ch in [&a, &b] {
            splice(ch, "MAKE_BATCH", Position::Below, "NAKACK2", |ctx| MakeBatch::new(ctx, true)).await;
        }
    }
    let ra = receiver(&a).await;
    let rb = receiver(&b).await;
    a.connect(cluster).await.unwrap();
    b.connect(cluster).await.unwrap();
    same_view(&[&a, &b]).await;

    const REG: (bool, bool) = (false, false);
    const OOB: (bool, bool) = (true, false);
    const OOB_DL: (bool, bool) = (true, true);
    let kinds = [REG, OOB, OOB, OOB_DL, (false, true), OOB, OOB, OOB_DL, OOB_DL, OOB_DL, OOB_DL, OOB];
    for (n, (oob, dont_loopback)) in (1..).zip(kinds) {
        let mut msg = numbered(None, n);
        if oob {
            msg.set_flag(FLAG_OOB);
        }
        if dont_loopback {
            msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;
        }
        a.send_message(msg).await.unwrap();
    }
    for (inbox, expected) in [(&ra, vec![1, 2, 3, 6, 7, 12]), (&rb, (1..=12).collect())] {
        wait_until(5, "the messages", || inbox.len() == expected.len()).await;
        let mut got = inbox.numbers();
        got.sort_unstable();
        assert_eq!(got, expected);
    }
    b.close().await;
    a.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_to_all_with_dont_loopback_unbatched() {
    messages_to_all_with_dont_loopback("NakackUnitTest", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_to_other_batching() {
    messages_to_all_with_dont_loopback("NakackUnitTest-batching", true).await;
}
