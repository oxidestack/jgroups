//! `MaxOneThreadPerSender` (`util/MaxOneThreadPerSender.java`, `SubmitToThreadPool.java`), TP's default message
//! processing policy (`TP.msg_processing_policy`, `TP.java:399-400`), applied where this crate hands a message to the
//! application.
//!
//! Upstream runs the whole up path of a message on the thread the policy picks: an OOB message on any pool thread
//! (`SubmitToThreadPool.process`), a regular one on at most one thread per sender, separately for multicasts and
//! unicasts (`MessageTable mcasts, ucasts`), queueing what arrives while that thread is busy. Here the protocols run on
//! the channel's single receive task, which never blocks on the application; only the delivery is dispatched: an OOB
//! message on a task of its own, a regular one into the ordered queue of its `(sender, multicast)` entry, drained by
//! one task, which runs while there is something in it and takes all that waits at a time, as
//! `MaxOneThreadPerSender.Entry` does with its batch. So a receiver blocked on a regular message from A holds back A's later regular messages of the same kind
//! and nothing else, as upstream (`OOBTest#testNonBlockingUnicastOOBMessage`). Loopback takes the same policy
//! (`MaxOneThreadPerSender.loopback`, `TP.loopback`, `TP.java:1116-1126`).

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::protocols::fc::receipt::{Owed, Tally};
use crate::stack::BoxFuture;
use crate::util::fast_map::HashMap;
use crate::wire::address::Address;
use crate::wire::message::{self, Message, Payload};

/// Delivers one message to the application (`JChannel.up(Message)`).
pub type Deliver = Arc<dyn Fn(Message) -> BoxFuture<'static, ()> + Send + Sync>;

/// A message waiting for its delivery, with what flow control is owed once it, or the last of those it came with, is
/// delivered or dropped.
pub(crate) type Queued = (Message, Option<Owed>);

/// Delivers messages of one sender in order, each once the one before it is done. One that panics takes no other with
/// it ([`unwound`]).
pub(crate) type DeliverAll = Arc<dyn Fn(Vec<Queued>) -> BoxFuture<'static, ()> + Send + Sync>;

/// `MaxOneThreadPerSender.Entry`: what one sender's messages of one kind wait in.
#[derive(Default)]
struct Queue(Mutex<Waiting>);

#[derive(Default)]
struct Waiting {
    messages: Vec<Queued>,
    /// A task is delivering, and takes what is added here when it is through.
    running: bool,
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A task's hold on its queue.
struct Running {
    queue: Arc<Queue>,
    holds: bool,
}

impl Running {
    /// What waits; with nothing there the queue is let go.
    fn next(&mut self) -> Option<Vec<Queued>> {
        let mut waiting = self.queue.lock();
        self.holds = !waiting.messages.is_empty();
        waiting.running = self.holds;
        self.holds.then(|| std::mem::take(&mut waiting.messages))
    }
}

/// A task that ends early, with its runtime, leaves the queue to the next one.
impl Drop for Running {
    fn drop(&mut self) {
        if self.holds {
            self.queue.lock().running = false;
        }
    }
}

/// `MaxOneThreadPerSender`: delivers one sender's messages in order, one at a time, while messages of different senders are delivered concurrently.
pub struct MaxOneThreadPerSender {
    deliver: DeliverAll,
    mcasts: Mutex<HashMap<Address, Arc<Queue>>>,
    ucasts: Mutex<HashMap<Address, Arc<Queue>>>,
}

impl MaxOneThreadPerSender {
    /// A policy that hands each message to `deliver`.
    pub fn new(deliver: Deliver) -> MaxOneThreadPerSender {
        MaxOneThreadPerSender::owing(Arc::new(move |messages| {
            let deliver = deliver.clone();
            Box::pin(async move {
                for (msg, owed) in messages {
                    unwound(async { deliver(msg).await }).await;
                    drop(owed);
                }
            })
        }))
    }

    /// [`new`](Self::new) for a delivery that takes what waits together, and keeps what is owed past its return.
    pub(crate) fn owing(deliver: DeliverAll) -> MaxOneThreadPerSender {
        MaxOneThreadPerSender { deliver, mcasts: Mutex::default(), ucasts: Mutex::default() }
    }

    /// `process(Message, boolean oob)` and `loopback(Message, boolean oob)`, `MaxOneThreadPerSender.java:53-65`.
    pub fn process(&self, msg: Message) {
        self.process_owed(msg, None);
    }

    /// [`process`](Self::process) for a message flow control is owed for: `owed` is dropped once it is delivered.
    pub(crate) fn process_owed(&self, msg: Message, owed: Option<Owed>) {
        if msg.is_flag_set(message::FLAG_OOB) {
            tokio::spawn((self.deliver)(vec![(msg, owed)])); // SubmitToThreadPool.process
            return;
        }
        let Some(sender) = &msg.src else { return };
        let queue = self.queue(sender, msg.dest.is_none());
        self.add(queue, |waiting| waiting.push((msg, owed)));
    }

    /// `process(MessageBatch, boolean oob)`: the messages that came up together, with what is owed for them. Those of
    /// one sender and kind in a row enter their queue at once, and the last of them carries what is owed for them all.
    pub(crate) fn process_all(&self, mut messages: Vec<(Address, Message)>, tally: Tally) {
        if messages.len() <= 1 {
            if let Some((_, msg)) = messages.pop() {
                let owed = tally.take_for(&msg);
                self.process_owed(msg, owed);
            }
            return;
        }
        let shares = tally.share();
        let mut messages = messages.into_iter().map(|(_, msg)| msg).peekable();
        while let Some(first) = messages.next() {
            let owed = shares.of(&first);
            if first.is_flag_set(message::FLAG_OOB) {
                self.process_owed(first, owed);
                continue;
            }
            let Some(sender) = first.src.clone() else { continue };
            let multicast = first.dest.is_none();
            let with_first = |msg: &Message| {
                !msg.is_flag_set(message::FLAG_OOB) && msg.dest.is_none() == multicast && msg.src.as_ref() == Some(&sender)
            };
            self.add(self.queue(&sender, multicast), |waiting| {
                let start = waiting.len();
                waiting.push((first, None));
                while let Some(msg) = messages.next_if(with_first) {
                    waiting.push((msg, None));
                }
                // `receive` takes only messages with a payload, in order: what is owed waits for the last of those
                let run = &mut waiting[start..];
                let last = run.iter().rposition(|(msg, _)| matches!(msg.payload, Payload::Bytes { array: Some(_), .. }));
                let last = last.unwrap_or(run.len() - 1);
                run[last].1 = owed;
            });
        }
    }

    fn queue(&self, sender: &Address, multicast: bool) -> Arc<Queue> {
        let table = if multicast { &self.mcasts } else { &self.ucasts };
        let mut table = table.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(queue) = table.get(sender) {
            return queue.clone();
        }
        table.entry(sender.clone()).or_default().clone()
    }

    /// Adds to a queue, and starts its task if none is at it.
    fn add(&self, queue: Arc<Queue>, add: impl FnOnce(&mut Vec<Queued>)) {
        {
            let mut waiting = queue.lock();
            add(&mut waiting.messages);
            if std::mem::replace(&mut waiting.running, true) {
                return;
            }
        }
        let (mut running, deliver) = (Running { queue, holds: true }, self.deliver.clone());
        tokio::spawn(async move {
            while let Some(messages) = running.next() {
                deliver(messages).await;
            }
        });
    }

    /// `viewChange(List<Address>)`, `MaxOneThreadPerSender.java:74-77` (`MessageTable.viewChange`: `retainAll`). A
    /// removed entry's task still delivers what it had queued, then ends.
    pub fn view_change(&self, members: &[Address]) {
        for table in [&self.mcasts, &self.ucasts] {
            table.lock().unwrap_or_else(PoisonError::into_inner).retain(|k, _| members.contains(k));
        }
    }

    /// `destroy()`, `MaxOneThreadPerSender.java:48-51`.
    pub fn destroy(&self) {
        for table in [&self.mcasts, &self.ucasts] {
            table.lock().unwrap_or_else(PoisonError::into_inner).clear();
        }
    }
}

/// Runs a delivery to its end or its panic. A receiver that panics loses that message only, as one that throws in
/// JGroups; the panic hook has reported it.
pub(crate) async fn unwound(delivery: impl Future<Output = ()>) {
    let mut delivery = std::pin::pin!(delivery);
    std::future::poll_fn(|cx| {
        let poll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| delivery.as_mut().poll(cx)));
        poll.unwrap_or(std::task::Poll::Ready(()))
    })
    .await;
    // a receiver that never waits still lets the other tasks of its thread run
    tokio::task::coop::consume_budget().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocols::fc::{FlowControlConfig, Ufc};
    use crate::protocols::gms::ViewListener;
    use crate::stack::Protocol;
    use std::time::Duration;
    use tokio::sync::Notify;

    fn msg(src: &Address, dest: Option<Address>, n: u8, oob: bool) -> Message {
        let mut m = Message::bytes(dest, vec![n]);
        m.src = Some(src.clone());
        if oob {
            m.set_flag(message::FLAG_OOB);
        }
        m
    }

    fn body(m: &Message) -> u8 {
        match &m.payload {
            message::Payload::Bytes { array: Some(b), offset, .. } => b[*offset],
            _ => unreachable!(),
        }
    }

    /// A delivery that blocks on payload 1 until released, recording the order of everything delivered.
    fn recorder(gate: Arc<Notify>, out: Arc<Mutex<Vec<u8>>>) -> Deliver {
        Arc::new(move |m: Message| {
            let gate = gate.clone();
            let out = out.clone();
            Box::pin(async move {
                if body(&m) == 1 {
                    gate.notified().await;
                }
                out.lock().unwrap().push(body(&m));
            })
        })
    }

    #[tokio::test]
    async fn a_blocked_regular_message_holds_back_only_its_own_senders_regular_queue() {
        let (a, b) = (Address::random_uuid(), Address::random_uuid());
        let gate = Arc::new(Notify::new());
        let out = Arc::new(Mutex::new(Vec::new()));
        let p = MaxOneThreadPerSender::new(recorder(gate.clone(), out.clone()));
        p.process(msg(&a, None, 1, false)); // blocks A's multicast entry
        p.process(msg(&a, None, 2, false)); // queued behind 1
        p.process(msg(&a, None, 3, true)); // OOB: not held back
        p.process(msg(&a, Some(b.clone()), 4, false)); // A's unicasts are another entry
        p.process(msg(&b, None, 5, false)); // another sender
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut first = out.lock().unwrap().clone();
        first.sort();
        assert_eq!(first, vec![3, 4, 5]);
        gate.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(out.lock().unwrap()[3..], [1, 2]);
    }

    // `UFC.up(MessageBatch)` pays once the batch has been passed up. Here the application takes the messages from
    // `receive()` one by one, which never gives it one without a payload.
    #[tokio::test]
    async fn what_a_batch_owes_is_paid_as_the_application_is_done_with_the_last_of_it() {
        let tcp = crate::transport::tcp::TcpConfig {
            bind_addr: std::net::Ipv4Addr::LOCALHOST.into(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: false,
        };
        let (tcp, _frames) = crate::transport::tcp::Tcp::bind(&tcp).await.unwrap();
        let physical = tcp.local_address().clone();
        let (local, sender) = (Address::random_uuid(), Address::random_uuid());
        let config = FlowControlConfig { max_credits: 1000, max_block_time: Duration::from_secs(60), min_credits: 200 };
        let ufc = Ufc::new(local.clone(), Arc::new(tcp), config);
        ufc.on_view_change(&[local.clone(), sender.clone()]).await;
        let flow: Arc<dyn Protocol> = ufc.clone();

        let not_taken = Arc::new(Mutex::new(Vec::new()));
        let receive = not_taken.clone();
        let p = MaxOneThreadPerSender::owing(Arc::new(move |messages| {
            let with_payload = |(msg, _): &Queued| matches!(msg.payload, Payload::Bytes { array: Some(_), .. });
            receive.lock().unwrap().extend(messages.into_iter().filter(with_payload));
            Box::pin(std::future::ready(()))
        }));
        let mut left = 1000;
        for last_has_a_payload in [true, false] {
            let mut batch: Vec<_> = (1..=3).map(|n| (physical.clone(), msg(&sender, Some(local.clone()), n, false))).collect();
            if !last_has_a_payload {
                batch[2].1.payload = Payload::Empty;
            }
            let mut tally = Tally::default();
            tally.count(&flow, &batch);
            p.process_all(batch, tally);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let taken = std::mem::take(&mut *not_taken.lock().unwrap());
            let bytes = taken.len() as i64;
            assert_eq!(bytes, if last_has_a_payload { 3 } else { 2 });
            for message in taken {
                assert_eq!(ufc.receiver_credits_for(&sender).await, left, "last has a payload: {last_has_a_payload}");
                drop(message);
            }
            left -= bytes;
            assert_eq!(ufc.receiver_credits_for(&sender).await, left, "last has a payload: {last_has_a_payload}");
        }
    }

    #[tokio::test]
    async fn view_change_drops_the_entries_of_departed_senders() {
        let (a, b) = (Address::random_uuid(), Address::random_uuid());
        let out = Arc::new(Mutex::new(Vec::new()));
        let p = MaxOneThreadPerSender::new(recorder(Arc::new(Notify::new()), out.clone()));
        p.process(msg(&a, None, 2, false));
        p.process(msg(&b, Some(a.clone()), 3, false));
        p.view_change(std::slice::from_ref(&a));
        assert!(p.mcasts.lock().unwrap().contains_key(&a));
        assert!(p.ucasts.lock().unwrap().is_empty());
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut got = out.lock().unwrap().clone();
        got.sort();
        assert_eq!(got, vec![2, 3]);
    }
}
