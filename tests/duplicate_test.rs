//! `DuplicateTest` (`tests/junit/org/jgroups/tests/DuplicateTest.java`): unicasts and multicasts, regular and OOB, are
//! delivered once although `DUPL` under A's `NAKACK2` sends five extra copies of what A sends and takes in five of
//! what it receives. Upstream's `udp.xml` stack is `SHARED_LOOPBACK` here. A member's message to itself passes no
//! protocol here, so no copy of it is made: what upstream loops back through `DUPL` is checked for arriving once.

mod nakack_support;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use jgroups::channel::JChannel;
use jgroups::stack::Position;
use jgroups::wire::address::Address;
use jgroups::wire::message::FLAG_OOB;
use nakack_support::*;

struct Three {
    channels: [JChannel; 3],
    inboxes: [Arc<Inbox>; 3],
    dupl: Arc<Dupl>,
}

impl Three {
    /// `createChannels(true, true, 5, 5)`.
    async fn new() -> Three {
        static CLUSTER: AtomicU64 = AtomicU64::new(0);
        let cluster = format!("DuplicateTest-{}", CLUSTER.fetch_add(1, Ordering::SeqCst));
        let channels = [channel(STACK, "A").await, channel(STACK, "B").await, channel(STACK, "C").await];
        let dupl = splice(&channels[0], "DUPL", Position::Below, "NAKACK2", |ctx| Dupl::new(ctx, 5, 5)).await;
        let inboxes = [receiver(&channels[0]).await, receiver(&channels[1]).await, receiver(&channels[2]).await];
        for ch in &channels {
            ch.connect(&cluster).await.unwrap();
        }
        let three = Three { channels, inboxes, dupl };
        same_view(&three.channels.each_ref()).await;
        three
    }

    fn address(&self, i: usize) -> Address {
        self.channels[i].local_address().clone()
    }

    async fn send(&self, from: usize, dest: Option<usize>, oob: impl Fn(u64) -> bool) {
        for seqno in 1..=10 {
            let mut msg = numbered(dest.map(|d| self.address(d)), seqno);
            if oob(seqno) {
                msg.set_flag(FLAG_OOB);
            }
            self.channels[from].send_message(msg).await.unwrap();
        }
    }

    async fn stable(&self) {
        for ch in &self.channels {
            ch.stable().gc().await;
        }
    }

    /// `check(receiver, expected_size, oob, (sender, 10)..)`: ten messages from each of `senders` and from nobody else,
    /// 1 to 10, in that order unless they are OOB.
    async fn check(&self, receiver: usize, oob: bool, senders: &[usize]) {
        let inbox = &self.inboxes[receiver];
        wait_until(10, "the messages", || inbox.len() >= 10 * senders.len()).await;
        self.stable().await;
        // a duplicate that got through would arrive after the messages
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(inbox.len(), 10 * senders.len(), "{:?}", inbox.all());
        for &sender in senders {
            let mut list = inbox.from(&self.address(sender));
            if oob {
                list.sort_unstable();
            }
            assert_eq!(list, (1..=10).collect::<Vec<_>>(), "from {sender} at {receiver}");
        }
    }

    async fn close(self) {
        self.dupl.off();
        for ch in self.channels.iter().rev() {
            ch.close().await;
        }
    }
}

async fn unicasts_to_self(oob: bool) {
    let t = Three::new().await;
    t.send(0, Some(0), |_| oob).await;
    t.stable().await;
    t.check(0, oob, &[0]).await;
    t.close().await;
}

async fn unicasts_to_others(oob: bool) {
    let t = Three::new().await;
    t.send(0, Some(1), |_| oob).await;
    t.send(0, Some(2), |_| oob).await;
    t.stable().await;
    t.check(1, oob, &[0]).await;
    t.check(2, oob, &[0]).await;
    t.close().await;
}

async fn multicast_to_all(oob: bool) {
    let t = Three::new().await;
    t.send(0, None, |_| oob).await;
    t.stable().await;
    for receiver in 0..3 {
        t.check(receiver, oob, &[0]).await;
    }
    t.close().await;
}

/// `testRegularMulticastLoopback`, `testOOBMulticastLoopback`: A alone, `DUPL` with two incoming copies and no
/// outgoing one. Upstream batches the copies with `MAKE_BATCH`; there are none here to batch.
async fn multicast_loopback(oob: bool) {
    let t = Three::new().await;
    t.channels[1].close().await;
    t.channels[2].close().await;
    let mut alone = false;
    for _ in 0..250 {
        alone = t.channels[0].view().await.is_some_and(|v| v.size() == 1);
        if alone {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(alone);
    t.send(0, None, |_| oob).await;
    t.check(0, oob, &[0]).await;
    t.close().await;
}

async fn multicast_3_senders(oob: impl Fn(u64) -> bool + Copy, any_order: bool) {
    let t = Three::new().await;
    for from in 0..3 {
        t.send(from, None, oob).await;
    }
    t.stable().await;
    for receiver in 0..3 {
        t.check(receiver, any_order, &[0, 1, 2]).await;
    }
    t.close().await;
}

macro_rules! test {
    ($name:ident, $body:expr) => {
        #[tokio::test(flavor = "multi_thread")]
        async fn $name() {
            $body.await;
        }
    };
}

test!(regular_unicasts_to_self, unicasts_to_self(false));
test!(oob_unicasts_to_self, unicasts_to_self(true));
test!(regular_unicasts_to_others, unicasts_to_others(false));
test!(oob_unicasts_to_others, async {
    // `invocationCount=5`
    for _ in 0..5 {
        unicasts_to_others(true).await;
    }
});
test!(regular_multicast_to_all, multicast_to_all(false));
test!(regular_multicast_loopback, multicast_loopback(false));
test!(oob_multicast_to_all, multicast_to_all(true));
test!(oob_multicast_loopback, multicast_loopback(true));
test!(regular_multicast_to_all_3_senders, multicast_3_senders(|_| false, false));
test!(oob_multicast_to_all_3_senders, async {
    for _ in 0..5 {
        multicast_3_senders(|_| true, true).await;
    }
});
// every second message OOB, from the first on
test!(mixed_multicasts_to_all_3_members, multicast_3_senders(|seqno| seqno % 2 == 1, true));
