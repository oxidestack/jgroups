//! `UNICAST_RetransmitTest` (`tests/junit-functional/org/jgroups/protocols/UNICAST_RetransmitTest.java`). A binary of
//! its own, so that no other test runs beside it, as upstream's single-threaded class: both implementations ask for
//! 5000 sequence numbers every second round of `xmit_interval`, which leaves little of the 10 s it allows.

mod nakack_support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jgroups::stack::Position;
use jgroups::wire::message::Message;
use nakack_support::*;

/// `Util.waitUntilListHasSize`: looks every `interval`, and once more after the sleep that passes `timeout`.
async fn wait_until_list_has_size(list: &Inbox, size: usize, timeout: Duration, interval: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline && list.len() != size {
        tokio::time::sleep(interval).await;
    }
    assert_eq!(list.len(), size);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_retransmission() {
    const NUM_MSGS: u64 = 50_000;
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><MERGE3/><FD_ALL3/><NAKACK2/>\
        <UNICAST3 max_xmit_req_size=\"5000\"/><STABLE/><GMS print_local_addr=\"false\" join_timeout=\"500\"/>\
        <UFC/><MFC/><FRAG2/></config>";
    let (a, b) = (channel(xml, "A").await, channel(xml, "B").await);
    a.connect("UNICAST_RetransmitTest").await.unwrap();
    b.connect("UNICAST_RetransmitTest").await.unwrap();
    same_view(&[&a, &b]).await;
    let list = receiver(&b).await;
    a.unicast3().stop_retransmit_task();
    b.unicast3().stop_retransmit_task();

    // `DiscardEveryOtherUnicastMessage`, directly above the transport
    let discard = Arc::new(AtomicBool::new(false));
    splice(&a, "DiscardEveryOtherUnicastMessage", Position::Above, "SHARED_LOOPBACK", move |_| {
        let discard = discard.clone();
        DropDown(move |msg: &Message| msg.dest.is_some() && !discard.fetch_xor(true, Ordering::SeqCst))
    })
    .await;

    let dest = b.local_address().clone();
    for i in 1..=NUM_MSGS {
        a.send_message(numbered(Some(dest.clone()), i)).await.unwrap();
    }
    // what went out arrives before anything is retransmitted
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(list.len() < NUM_MSGS as usize);

    assert!(a.stack().remove("DiscardEveryOtherUnicastMessage").await.unwrap());
    a.unicast3().start_retransmit_task();
    b.unicast3().start_retransmit_task();

    wait_until_list_has_size(&list, NUM_MSGS as usize, Duration::from_secs(10), Duration::from_secs(1)).await;
    assert!(list.numbers().into_iter().eq(1..=NUM_MSGS));
    b.close().await;
    a.close().await;
}
