//! `Nakack2`: the `stack::Protocol` face of NAKACK2 (`upstream/src/org/jgroups/protocols/pbcast/NAKACK2.java`,
//! 1611 lines), narrowed to what an application-data multicast (`JChannel::send(None, ..)`) needs —
//! in-order, gap-free delivery per originating sender, with unicast retransmission
//! (`use_mcast_xmit=false`, the default). Of GMS's own control traffic, the messages upstream sends
//! without a destination reach this protocol too: the coordinator's `VIEW` and the merge's
//! `GET_DIGEST_REQ` (`Gms::send_multicast`) take a multicast seqno here;
//! every other GMS message goes through `Unicast3` (`Gms::send_reliable`).
//!
//! **Narrowed out of the 1611-line original** (nothing this crate's clusters do needs
//! it): `become_server_queue`
//! (buffering before `JOIN` completes — this crate's `Gms::join` already blocks the whole channel
//! until a view is installed, so there's no message-before-server-ready window to queue for),
//! rebroadcasting after a merge, JMX/stats. OOB delivery (deliver on add, dummy dropped on removal) and both
//! "last message dropped" mechanisms (`LastSeqnoResender` on the retransmit task, `stable()`'s `stable_xmit_map`
//! check in `purge_up_to`) are ported.
//! Per-sender receive tables **are** created and removed on a view change (`ViewListener::on_view_change` below, porting `adjustReceivers`,
//! `NAKACK2.java:1274-1286`) — a departed member's table is dropped, and a `(0, 0)` table is
//! eagerly created for every new member, matching upstream. Once a view is installed (`is_server`), a multicast from a
//! sender without a table is discarded, as upstream's `handleMessage` does.
//!
//! **Retransmission timing** (`triggerXmit`, `NAKACK2.java:1547-1574`): a missing seqno is only
//! requested once a *second* xmit-interval round still finds it missing (`xmit_task_map`'s
//! previous-round bookkeeping, ported verbatim below) — avoids firing an `XMIT_REQ` for a message
//! that's merely still in flight one interval behind.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;


use crate::util::fast_map::HashMap;
use crate::conf::convert::read_duration;
use crate::conf::ProtocolConfig;
use crate::protocols::gms::ViewListener;
use crate::stack::{BoxFuture, Protocol};
use crate::transport::Transport;
use crate::util::lock::Mutex;
use crate::util::seqno_list::SeqnoList;
use crate::util::table::{Table, request_size};
use crate::wire::address::Address;
use crate::wire::header::{HeaderValue, NakAckHeader2, NAKACK_HIGHEST_SEQNO, NAKACK_MSG, NAKACK_XMIT_REQ, NAKACK_XMIT_RSP};
use crate::wire::ids::PROT_ID_NAKACK2;
use crate::wire::message::{self, Message, ObjectPayload, Payload};
use crate::wire::view::Digest;

/// The `@Property` attributes of `NAKACK2` this port reads, with upstream's defaults.
#[derive(Debug, Clone)]
pub struct Nakack2Config {
    /// `NAKACK2.xmit_interval`, `NAKACK2.java:89` (default 1000 ms) — how often the retransmit
    /// task scans every receive table for gaps.
    pub xmit_interval: Duration,
    /// `NAKACK2.max_xmit_req_size` — 0 means unlimited, matching `Table::missing`'s own `max_msgs`
    /// convention.
    pub max_xmit_req_size: usize,
    /// `NAKACK2.resend_last_seqno` (default true, JGRP-1904): the retransmit task multicasts our highest seqno
    /// (`HIGHEST_SEQNO`) when nothing was sent since its previous round, so a dropped last message is noticed.
    pub resend_last_seqno: bool,
    /// `NAKACK2.resend_last_seqno_max_times` (default 1).
    pub resend_last_seqno_max_times: i32,
    /// `NAKACK2.discard_delivered_msgs` (default true): a delivered message of another member goes at once; kept, it
    /// stays until `STABLE` purges it and can be asked for.
    pub discard_delivered_msgs: bool,
    /// `NAKACK2.xmit_from_random_member` (default false): a missing message is asked of a random member of the view,
    /// not of its sender alone. It keeps delivered messages whatever `discard_delivered_msgs` says.
    pub xmit_from_random_member: bool,
}

impl Default for Nakack2Config {
    fn default() -> Nakack2Config {
        Nakack2Config { xmit_interval: Duration::from_millis(1000), max_xmit_req_size: 1024, resend_last_seqno: true, resend_last_seqno_max_times: 1, discard_delivered_msgs: true, xmit_from_random_member: false }
    }
}

impl Nakack2Config {
    /// Reads the `NAKACK2` element's attributes; an attribute left out keeps its default.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Nakack2Config {
        let mut out = Nakack2Config::default();
        if let Some(v) = cfg.get("xmit_interval").and_then(read_duration) {
            out.xmit_interval = v;
        }
        if let Some(v) = cfg.get("max_xmit_req_size").and_then(|v| v.parse().ok()) {
            out.max_xmit_req_size = v;
        }
        if let Some(v) = cfg.get("resend_last_seqno").and_then(|v| v.parse().ok()) {
            out.resend_last_seqno = v;
        }
        if let Some(v) = cfg.get("resend_last_seqno_max_times").and_then(|v| v.parse().ok()) {
            out.resend_last_seqno_max_times = v;
        }
        if let Some(v) = cfg.get("discard_delivered_msgs") {
            out.discard_delivered_msgs = crate::conf::convert::parse_bool(v);
        }
        if let Some(v) = cfg.get("xmit_from_random_member") {
            out.xmit_from_random_member = crate::conf::convert::parse_bool(v);
        }
        out
    }
}

struct State {
    /// `NAKACK2.seqno`, `NAKACK2.java`: the next seqno to hand out to our own multicasts.
    next_seqno: i64,
    /// `NAKACK2.local_xmit_table` / `xmit_table.get(local_addr)`: our own sent messages, so we can
    /// answer an `XMIT_REQ` about them.
    sent: Table<Arc<Message>>,
    /// `NAKACK2.xmit_table`, one receive window per remote sender (own entry excluded — see the
    /// module doc comment: local loopback never reaches this protocol).
    received: HashMap<Address, Table<Message>>,
    /// `NAKACK2.xmit_task_map`: per-sender "highest missing seqno as of the previous round",
    /// `triggerXmit`'s one-round debounce.
    xmit_task_map: HashMap<Address, i64>,
    /// Messages made deliverable by the most recent `up_message`/retransmit-task pass, drained by
    /// `Protocol::drain_ready` (see `stack::mod`'s doc comment on why this exists).
    ready: Vec<(Address, Message)>,
    /// `NAKACK2.stable_xmit_map`: per sender, the highest received seqno of the previous stability digest
    /// (`stable(Digest)`'s "last message dropped" check).
    stable_xmit_map: HashMap<Address, i64>,
    /// `LastSeqnoResender` (`NAKACK2.java:1580-1607`): `num_resends`, `last_seqno_resent`, `skip_next_resend`.
    num_resends: i32,
    last_seqno_resent: i64,
    skip_next_resend: bool,
    /// `NAKACK2.is_server`: set by the first view change (`NAKACK2.java:598-613`). From then on a message from a sender
    /// without a receive table is discarded (`handleMessage`'s `unknownMember`); before it, a table is created on first
    /// contact, which stands in for upstream's `become_server_queue` (see the module doc comment).
    is_server: bool,
    /// The members of the last view, among which a missing message is asked for with `xmit_from_random_member`.
    members: Vec<Address>,
}

/// `NAKACK2`: reliable multicast. Messages from each sender are numbered and delivered in order without gaps; a receiver asks the sender to retransmit what it misses.
pub struct Nakack2 {
    local_logical: Address,
    /// `Arc<dyn Transport>`, so `Nakack2` runs over either `Tcp` or
    /// `transport::shared_loopback::SharedLoopback`.
    tcp: Arc<dyn Transport>,
    config: Nakack2Config,
    state: Mutex<State>,
    timer: std::sync::OnceLock<tokio::task::AbortHandle>,
    /// How often [`up_all`](Protocol::up_all) looked at a message.
    #[cfg(test)]
    looked_at: std::sync::atomic::AtomicUsize,
}

impl Nakack2 {
    /// Builds the protocol over `tcp`.
    pub fn new(local_logical: Address, tcp: Arc<dyn Transport>, config: Nakack2Config) -> Nakack2 {
        Nakack2 {
            local_logical,
            tcp,
            config,
            state: Mutex::new(State {
                next_seqno: 0,
                sent: Table::new(0),
                received: HashMap::default(),
                xmit_task_map: HashMap::default(),
                ready: Vec::new(),
                stable_xmit_map: HashMap::default(),
                num_resends: 0,
                last_seqno_resent: 0,
                skip_next_resend: false,
                is_server: false,
                members: Vec::new(),
            }),
            timer: std::sync::OnceLock::new(),
            #[cfg(test)]
            looked_at: Default::default(),
        }
    }

    /// Ends the periodic task, for a stack that stops.
    pub(crate) fn stop_timer(&self) {
        if let Some(timer) = self.timer.get() {
            timer.abort();
        }
    }

    /// Starts the periodic retransmit-request scan (`NAKACK2.startRetransmitTask`,
    /// `NAKACK2.java:1518-1520`). Takes a `Weak` reference so the task exits on its own once every
    /// strong `Arc<Nakack2>` (the chain's and `BuiltStack`'s) is dropped — no explicit `stop()` is
    /// needed, matching this crate having no protocol-level shutdown hook to plug into yet.
    pub fn spawn_retransmit_task(self: &Arc<Nakack2>) {
        let weak = Arc::downgrade(self);
        let interval = self.config.xmit_interval;
        if interval.is_zero() {
            return; // xmit_interval=0 disables the task, matching upstream
        }
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await; // first tick fires immediately; skip it, nothing to scan yet
            loop {
                ticker.tick().await;
                let Some(this) = weak.upgrade() else { return };
                this.trigger_xmit().await;
            }
        });
        let _ = self.timer.set(task.abort_handle());
    }

    /// `NAKACK2.removeAndDeliver`'s `remove_msgs`, which `NAKACK2.init` turns off for `xmit_from_random_member`.
    fn discards(&self) -> bool {
        self.config.discard_delivered_msgs && !self.config.xmit_from_random_member
    }

    /// `NAKACK2.send`: gives a reliable multicast its seqno and keeps it for those that miss it. What is kept is the
    /// message that goes on, not a copy.
    fn number(&self, msg: &mut Arc<Message>) {
        if msg.dest.is_some() || msg.is_flag_set(message::FLAG_NO_RELIABILITY) {
            return; // not a reliable multicast — not our concern (UNICAST3's or nobody's)
        }
        let numbered = Arc::make_mut(msg);
        numbered.src.get_or_insert_with(|| self.local_logical.clone());
        let mut st = self.state.lock();
        st.next_seqno += 1;
        let seqno = st.next_seqno;
        numbered.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
        st.sent.add(seqno, msg.clone());
        st.skip_next_resend = self.config.resend_last_seqno; // LastSeqnoResender.skipNext, NAKACK2.java:868-869
    }

    async fn handle_down(&self, msg: Message) -> Option<Message> {
        let mut msg = Arc::new(msg);
        self.number(&mut msg);
        Some(Arc::unwrap_or_clone(msg))
    }

    /// `NAKACK2.handleMessage`, `NAKACK2.java:881-908`, minus the loopback branch (own multicasts never reach this
    /// protocol, see the module doc comment). An OOB message is stored as `DUMMY_OOB_MSG` and, when it was added
    /// (not a duplicate, not below the window), passed up at once, ahead of any gap before it (JGRP-379); the
    /// removal below drops the dummy instead of delivering it again.
    async fn handle_message(&self, sender_physical: Address, seqno: i64, msg: Message) {
        self.handle_messages(sender_physical, [(seqno, msg)]).await;
    }

    /// `NAKACK2.handleMessageBatch`: several messages of one sender, in the order they came; what is in order then is
    /// removed from the window once, after them all.
    async fn handle_messages(&self, sender_physical: Address, messages: impl IntoIterator<Item = (i64, Message), IntoIter: Send>) {
        let mut messages = messages.into_iter().peekable();
        let Some(sender) = messages.peek().and_then(|(_, msg)| msg.src.clone()) else { return };
        self.tcp.remember_physical(sender.clone(), sender_physical.clone()).await;
        let mut guard = self.state.lock();
        let st = &mut *guard;
        // `xmit_table.get(sender) == null`: `unknownMember` (whose warning is not ported) and nothing else, so a member
        // the view dropped is never asked to retransmit its history
        if st.is_server && !st.received.contains_key(&sender) {
            return;
        }
        let table = st.received.entry(sender).or_insert_with(|| Table::new(0));
        st.ready.reserve(messages.size_hint().0);
        for (seqno, msg) in messages {
            if !table.admit(seqno) {
                continue;
            }
            if !msg.is_flag_set(message::FLAG_OOB) {
                if self.discards() && table.pass(seqno) {
                    st.ready.push((sender_physical.clone(), msg));
                } else {
                    table.add(seqno, msg);
                }
            } else if table.add(seqno, Message::dummy_oob()) {
                st.ready.push((sender_physical.clone(), msg));
            }
        }
        // With the physical sender, as a message that comes straight off the wire: the protocols above take it for where
        // the sender is (`GMS` for a joiner).
        let drained = table.remove_many(self.discards(), 0, Some(&Message::is_deliverable_on_removal));
        st.ready.extend(drained.into_iter().map(|m| (sender_physical.clone(), m)));
    }

    /// `NAKACK2.up(Message)`'s `XMIT_REQ` case + `handleXmitReq`, `NAKACK2.java:982-1003`.
    async fn handle_xmit_req(&self, sender_physical: Address, msg: &Message) {
        let Some(requester) = msg.src.clone() else { return };
        let Payload::Object(Some(ObjectPayload::SeqnoList(missing))) = &msg.payload else { return };
        self.tcp.remember_physical(requester.clone(), sender_physical).await;
        // whose messages are asked for: our own, or another member's that we still hold
        let original = match msg.get_header(PROT_ID_NAKACK2) {
            Some(HeaderValue::NakAck(hdr)) => hdr.sender.as_deref().filter(|s| **s != self.local_logical),
            _ => None,
        };
        let copies: Vec<(i64, Message)> = {
            let st = self.state.lock();
            let received = match original {
                Some(sender) => match st.received.get(sender) {
                    Some(table) => Some(table),
                    None => return,
                },
                None => None,
            };
            let held = |seqno| match received {
                Some(table) => table.get(seqno),
                None => st.sent.get(seqno).map(|m| &**m),
            };
            // an OOB message of another member leaves a placeholder without a header, which is not resent
            let resendable = |m: &&Message| m.get_header(PROT_ID_NAKACK2).is_some();
            missing.to_vec().into_iter().filter_map(|sq| held(sq).filter(resendable).cloned().map(|m| (sq, m))).collect()
        };
        let Some(physical) = self.tcp.physical_for(&requester).await else { return };
        for (seqno, mut copy) in copies {
            copy.dest = Some(requester.clone());
            copy.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
            copy.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2 { kind: NAKACK_XMIT_RSP, seqno, sender: None }));
            let _ = self.tcp.send_wire(Some(&physical), &copy).await;
        }
    }

    /// `NAKACK2.handleXmitRsp`, `NAKACK2.java:1104-1122`: change the copy back into an ordinary
    /// `MSG` and feed it through the same path as any other arrival.
    async fn handle_xmit_rsp(&self, mut sender_physical: Address, mut msg: Message, seqno: i64) {
        // with `xmit_from_random_member` another member may answer: its address is not the sender's
        if self.config.xmit_from_random_member
            && let Some(sender) = &msg.src
            && let Some(known) = self.tcp.physical_for(sender).await
        {
            sender_physical = known;
        }
        msg.dest = None;
        msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
        self.handle_message(sender_physical, seqno, msg).await;
    }

    /// `NAKACK2.handleHighestSeqno`, `NAKACK2.java:1129-1140`: the "last message dropped" check —
    /// if a peer's `HIGHEST_SEQNO` announcement is ahead of what we've received from them, ask for
    /// that one seqno right away rather than waiting for the periodic scan to notice.
    async fn handle_highest_seqno(&self, sender: Option<Address>, seqno: i64) {
        let Some(sender) = sender else { return };
        let wanted = {
            let mut st = self.state.lock();
            if st.is_server && !st.received.contains_key(&sender) {
                return;
            }
            let table = st.received.entry(sender.clone()).or_insert_with(|| Table::new(0));
            // One past the window would be dropped on arrival: it is noted, and asked for once the window is there.
            table.highest_received() < seqno && table.admit(seqno)
        };
        if wanted {
            let mut list = SeqnoList::new(1, seqno);
            list.add(seqno);
            self.send_xmit_req(&sender, list).await;
        }
    }

    /// `NAKACK2.retransmit`: whom to ask for `sender`'s messages.
    async fn xmit_target(&self, sender: &Address) -> Address {
        if !self.config.xmit_from_random_member || *sender == self.local_logical {
            return sender.clone();
        }
        let st = self.state.lock();
        // `Util.pickRandomElement`; drawing oneself leaves the sender
        let at = RandomState::new().hash_one(0u8) % (st.members.len() as u64).max(1);
        st.members.get(at as usize).filter(|m| **m != self.local_logical).unwrap_or(sender).clone()
    }

    async fn send_xmit_req(&self, sender: &Address, list: SeqnoList) {
        let target = self.xmit_target(sender).await;
        let Some(physical) = self.tcp.physical_for(&target).await else { return };
        let mut msg = Message::object(Some(target), ObjectPayload::SeqnoList(list));
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_NO_FC);
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
        msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_xmit_request_header(sender.clone())));
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    /// `NAKACK2.triggerXmit`, `NAKACK2.java:1547-1574`, minus `resend_last_seqno` (see the module
    /// doc comment).
    /// One round of the retransmit task on the receiving side: what to ask each sender for.
    async fn xmit_requests(&self) -> Vec<(Address, SeqnoList)> {
        let mut st = self.state.lock();
        let mut out = Vec::new();
        let senders: Vec<Address> = st.received.keys().cloned().collect();
        for sender in senders {
            let (num_missing, missing, highest_deliverable) = {
                let table = st.received.get(&sender).unwrap();
                (table.num_missing(), table.missing(request_size(self.config.max_xmit_req_size)), table.highest_deliverable())
            };
            // What was dropped as too far ahead is no gap yet, so it is asked for apart from the gaps.
            if let Some((from, to)) = st.received.get_mut(&sender).unwrap().request_beyond(self.config.max_xmit_req_size) {
                let mut list = SeqnoList::new(to.wrapping_sub(from) as usize + 1, from);
                list.add_range(from, to);
                out.push((sender.clone(), list));
            }
            if num_missing <= 0 {
                st.xmit_task_map.remove(&sender);
                continue;
            }
            let Some(mut missing) = missing else { continue };
            let highest = missing.last();
            match st.xmit_task_map.get(&sender).copied() {
                None => {
                    if let Some(h) = highest {
                        st.xmit_task_map.insert(sender.clone(), h);
                    }
                }
                Some(prev_seqno) => {
                    missing.remove_higher_than(prev_seqno);
                    if let Some(h) = highest
                        && h > prev_seqno
                    {
                        st.xmit_task_map.insert(sender.clone(), h);
                    }
                    if !missing.is_empty() {
                        if let Some(first) = missing.first()
                            && first < highest_deliverable + 1
                        {
                            missing.remove_lower_than(highest_deliverable + 1);
                        }
                        if !missing.is_empty() {
                            out.push((sender.clone(), missing));
                        }
                    }
                }
            }
        }
        out
    }

    async fn trigger_xmit(&self) {
        let requests = self.xmit_requests().await;
        for (sender, missing) in requests {
            self.send_xmit_req(&sender, missing).await;
        }
        if self.config.resend_last_seqno {
            self.resend_last_seqno().await;
        }
    }

    /// `LastSeqnoResender.execute(seqno)`, `NAKACK2.java:1591-1606`, the tail of `triggerXmit`: multicasts
    /// `HIGHEST_SEQNO` (OOB, not looped back) unless a message was sent since the previous round or this seqno was
    /// already announced `resend_last_seqno_max_times` times.
    async fn resend_last_seqno(&self) {
        let seqno = {
            let mut st = self.state.lock();
            let seqno = st.next_seqno;
            if seqno == 0 || std::mem::replace(&mut st.skip_next_resend, false) {
                return;
            }
            if seqno == st.last_seqno_resent && st.num_resends >= self.config.resend_last_seqno_max_times {
                return;
            }
            if seqno > st.last_seqno_resent {
                st.last_seqno_resent = seqno;
                st.num_resends = 1;
            } else {
                st.num_resends += 1;
            }
            seqno
        };
        let mut msg = Message::empty(None);
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_NO_FC);
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
        msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2 { kind: NAKACK_HIGHEST_SEQNO, seqno, sender: None }));
        let _ = self.tcp.send_wire(None, &msg).await;
    }

    /// `NAKACK2.down(Event.GET_DIGEST)` / `Event.GET_DIGEST_EVT`, as `protocols::stable::Stable`
    /// calls it directly rather than through a generic event (this crate's async chain has no
    /// event-passing mechanism below `up_message`/`down_message`/`drain_ready` — see
    /// `stack::Protocol`'s doc comment; `Stable` holds a plain `Arc<Nakack2>`, the same
    /// concrete-reference pattern `stack::build_stack` already uses throughout, e.g. `Gms` holding
    /// `Arc<TcpPing>`). This node's own current `(hd, hr)` for itself (`sent`) plus every remote
    /// sender it has ever received from (`received`) — members it has never heard from are simply
    /// absent, rather than reported at `(0, 0)` or `(-1, -1)`; `Stable` only ever asks for GC
    /// purposes, for which an absent entry and a `(0, 0)` one purge identically (nothing to purge).
    pub async fn digest(&self) -> Digest {
        let st = self.state.lock();
        // Self entry: `(hr, hr)`, not `(hd, hr)`. Upstream's own `hd` for a member's own sent table
        // advances the same way as any other sender's — via real loopback receipt driving
        // `removeAndDeliver` (`handleMessage`'s `loopback` branch, `NAKACK2.java:891-908`). This
        // crate's local loopback bypasses NAKACK2 entirely (`decide_send`'s `loop_back` — see `protocols::nakack2`'s module doc comment), so `sent`'s `hd` never
        // advances through the normal path and would stay at its initial offset forever, making
        // this member's own history un-GC-able by STABLE. Substituting `hr` (everything sent) is
        // the correct adaptation: self-delivery in this crate's design is unconditional (loopback
        // never needs retransmission), so "delivered to myself" and "sent" are the same fact here.
        let mut entries = vec![(self.local_logical.clone(), st.sent.highest_received(), st.sent.highest_received())];
        for (sender, table) in &st.received {
            entries.push((sender.clone(), table.highest_delivered(), table.highest_received()));
        }
        Digest { entries }
    }

    /// `NAKACK2.setDigest(Digest)` for a joiner (`NAKACK2.java`'s `setDigest`, reached from
    /// `GMS.installView(view, digest)` through `ClientGmsImpl.installViewIfValid`): the receive window
    /// for every *other* member starts at that member's highest-delivered seqno in the coordinator's
    /// digest, so the first multicast the joiner sees from a member that has been sending for a while
    /// is the next one expected rather than a message after a gap of history the joiner was never
    /// meant to receive (a gap only retransmission could fill, which stalled the first message after
    /// a join until the xmit rounds recovered it, or for good once STABLE had purged it). The own
    /// window is never touched (JGRP-1251). A message that arrived before the digest did and lies past
    /// the digest's `hd` is kept, as upstream's `become_server_queue` keeps it.
    pub async fn set_digest(&self, digest: &Digest) {
        self.set_digest_inner(digest, false).await;
    }

    /// `NAKACK2.mergeDigest(Digest)` (`Event.MERGE_DIGEST`, `NAKACK2.java:1332-1334`): `setDigest(digest, merge=true)`, so a
    /// window is replaced only when its highest-delivered seqno is lower than the digest's; a member without a window gets
    /// one. `GMS.installView` calls it for the digest of a `MergeView`.
    pub async fn merge_digest(&self, digest: &Digest) {
        self.set_digest_inner(digest, true).await;
    }

    /// `NAKACK2.getDigest(local_addr)` (`Event.GET_DIGEST` with this node's address): the entry for this node alone.
    pub async fn own_digest(&self) -> Digest {
        let st = self.state.lock();
        Digest::one(self.local_logical.clone(), st.sent.highest_received(), st.sent.highest_received())
    }

    async fn set_digest_inner(&self, digest: &Digest, merge: bool) {
        for (member, hd, _hr) in &digest.entries {
            if *member == self.local_logical || *hd < 0 {
                continue;
            }
            let physical = self.tcp.physical_for(member).await.unwrap_or_else(|| member.clone());
            let mut st = self.state.lock();
            // a merge keeps a window that is already at or past the digest's seqno
            if merge && st.received.get(member).is_some_and(|t| t.highest_delivered() >= *hd) {
                continue;
            }
            // A window that already delivered past the digest's seqno starts where it is, not at the digest: the
            // coordinator's own VIEW multicast takes the seqno right after the digest it puts in the
            // JOIN_RSP and can be delivered before the JOIN_RSP arrives; upstream's joiner holds it in
            // `become_server_queue` until `setDigest` has run and delivers it then, so either way it is delivered once
            // and the window ends up past it.
            let start = st.received.get(member).map_or(*hd, |old| old.highest_delivered().max(*hd));
            let mut table = Table::new(start);
            if let Some(old) = st.received.get(member) {
                table.inherit_beyond(old);
                let (low, high) = (start.saturating_add(1), old.highest_received());
                for seqno in low..=high {
                    if let Some(m) = old.get(seqno) {
                        table.add(seqno, m.clone());
                    }
                }
            }
            let drained = table.remove_many(self.discards(), 0, Some(&Message::is_deliverable_on_removal));
            st.received.insert(member.clone(), table);
            st.xmit_task_map.remove(member);
            for m in drained {
                st.ready.push((physical.clone(), m));
            }
        }
    }

    /// `NAKACK2.getWindow(Address)`'s `(low, highest_delivered, highest_received)`: the receive
    /// table for `sender`, or this node's own sent table for the local address (upstream keeps
    /// both in `xmit_table`). `None` when no table exists.
    pub async fn window(&self, sender: &Address) -> Option<(i64, i64, i64)> {
        let st = self.state.lock();
        fn marks<T: Clone>(t: &Table<T>) -> (i64, i64, i64) {
            (t.low(), t.highest_delivered(), t.highest_received())
        }
        if *sender == self.local_logical { Some(marks(&st.sent)) } else { st.received.get(sender).map(marks) }
    }

    /// `NAKACK2.up(Event.STABLE)` -> `stable(Digest)` (`NAKACK2.java`'s `Event.STABLE` case at the
    /// top of `up(Event)`): force-purges every table (`sent`, and each `received` entry that
    /// appears in `stable`) up to the given highest-delivered seqno, reclaiming memory for messages
    /// every member has already seen. A member named in `stable` that this node has no table for
    /// yet (never sent anything, or we've never received from it) is silently skipped, matching
    /// upstream's own `xmit_table.get(sender)==null` guard in the equivalent path.
    ///
    /// Also `stable()`'s "last message dropped" check (`NAKACK2.java:1451-1463`): when the previous stability digest
    /// reported a higher received seqno for a sender than this node has received, that one seqno is requested.
    pub async fn purge_up_to(&self, stable: &Digest) {
        let mut requests = Vec::new();
        {
            let mut st = self.state.lock();
            let st = &mut *st;
            for (member, hd, hr) in &stable.entries {
                if *member == self.local_logical {
                    st.sent.purge(*hd, true);
                } else if let Some(table) = st.received.get_mut(member) {
                    if !self.config.xmit_interval.is_zero() {
                        let my_hr = table.highest_received();
                        if let Some(prev_hr) = st.stable_xmit_map.get(member).copied()
                            && prev_hr > my_hr
                            && table.admit(prev_hr)
                        {
                            requests.push((member.clone(), prev_hr));
                        }
                        st.stable_xmit_map.insert(member.clone(), *hr);
                    }
                    table.purge(*hd, true);
                }
            }
        }
        for (member, seqno) in requests {
            let mut list = SeqnoList::new(1, seqno);
            list.add(seqno);
            self.send_xmit_req(&member, list).await;
        }
    }
}

impl ViewListener for Nakack2 {
    /// `NAKACK2.adjustReceivers`, `NAKACK2.java:1274-1286`, reached from `Event.VIEW_CHANGE`
    /// (`NAKACK2.java:598-608`): removes the per-sender receive table
    /// for anyone no longer a view member (this node's own entry is never in `received` to begin
    /// with — local sends live in `sent`, see the module doc comment — so there's nothing to skip,
    /// unlike upstream's explicit `Objects.equals(local_addr, member)` guard), and eagerly creates
    /// a `(0, 0)` table for every new member that doesn't already have one.
    ///
    /// That eager creation is upstream's actual fix for a class of bug this crate also guards
    /// against narrowly at the STABLE layer (`Stable::fill_missing_view_members`'s own doc
    /// comment: a member this node hasn't received anything from yet was *absent* from its digest
    /// rather than present at `(0, 0)`, leaving the group minimum unconstrained). With this method
    /// wired in, that absence can now only happen for a member this node hasn't processed a
    /// `VIEW_CHANGE` for yet at all (a real upstream possibility too — `adjustReceivers` only runs
    /// when a `VIEW_CHANGE` event actually arrives); `fill_missing_view_members` stays as the
    /// STABLE-layer safety net for that remaining window, now exercised far less often, not made
    /// redundant.
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut st = self.state.lock();
            let departed: Vec<Address> = st.received.keys().filter(|k| !members.contains(k)).cloned().collect();
            for addr in &departed {
                st.received.remove(addr);
            }
            for m in members {
                if m == &self.local_logical {
                    continue;
                }
                st.received.entry(m.clone()).or_insert_with(|| Table::new(0));
            }
            st.xmit_task_map.retain(|k, _| members.contains(k));
            st.is_server = true;
            if self.config.xmit_from_random_member {
                st.members = members.to_vec();
            }
        })
    }
}

impl Protocol for Nakack2 {
    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(PROT_ID_NAKACK2).is_none()
    }

    fn passes_down(&self, msg: &Message) -> bool {
        msg.dest.is_some()
    }

    fn down_now(&self, msg: &mut Arc<Message>) -> bool {
        self.number(msg);
        true
    }

    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        Box::pin(async move { self.handle_down(msg).await })
    }

    fn up_message<'a>(&'a self, sender_physical: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            let Some(HeaderValue::NakAck(hdr)) = msg.get_header(PROT_ID_NAKACK2) else {
                return Some((sender_physical, msg));
            };
            let hdr = hdr.clone();
            match hdr.kind {
                NAKACK_MSG => {
                    self.handle_message(sender_physical, hdr.seqno, msg).await;
                    None
                }
                NAKACK_XMIT_REQ => {
                    self.handle_xmit_req(sender_physical, &msg).await;
                    None
                }
                NAKACK_XMIT_RSP => {
                    self.handle_xmit_rsp(sender_physical, msg, hdr.seqno).await;
                    None
                }
                NAKACK_HIGHEST_SEQNO => {
                    self.handle_highest_seqno(msg.src.clone(), hdr.seqno).await;
                    None
                }
                _ => None,
            }
        })
    }

    /// `NAKACK2.up(MessageBatch)`.
    fn up_all<'a>(&'a self, messages: Vec<(Address, Message)>) -> BoxFuture<'a, Vec<(Address, Message)>> {
        Box::pin(async move {
            let seqno = |msg: &Message| {
                #[cfg(test)]
                self.looked_at.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                match msg.get_header(PROT_ID_NAKACK2) {
                    Some(HeaderValue::NakAck(hdr)) if hdr.kind == NAKACK_MSG => Some(hdr.seqno),
                    _ => None,
                }
            };
            let mut passed = Vec::new();
            let mut messages = messages.into_iter();
            while let Some((physical, first)) = messages.as_slice().first() {
                let of_first = |(from, msg): &&(Address, Message)| from == physical && msg.src == first.src && seqno(msg).is_some();
                let run = messages.as_slice().iter().take_while(of_first).count();
                if run > 0 {
                    let from = physical.clone();
                    let mut run = messages.by_ref().take(run).filter_map(|(_, msg)| Some((seqno(&msg)?, msg)));
                    self.handle_messages(from, &mut run).await;
                    // what it did not take is dropped here, and not looked at again as a run of its own
                    run.for_each(drop);
                } else if let Some((physical, msg)) = messages.next() {
                    passed.extend(self.up_message(physical, msg).await);
                }
            }
            passed
        })
    }

    fn drain_ready<'a>(&'a self) -> BoxFuture<'a, Vec<(Address, Message)>> {
        Box::pin(std::future::ready(std::mem::take(&mut self.state.lock().ready)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::StackConfig;
    use crate::transport::tcp::{Tcp, TcpConfig};

    struct Node {
        nakack2: Arc<Nakack2>,
        tcp: Arc<Tcp>,
        up_rx: tokio::sync::mpsc::UnboundedReceiver<crate::transport::tcp::server::Received>,
    }

    impl Node {
        /// Receives exactly one raw frame, decodes it and drives it through `up_message` —
        /// `channel::Shared::run`'s loop body, one iteration, for a test that wants to control
        /// timing explicitly instead of running the whole channel machinery.
        async fn recv_one(&mut self) {
            let (sender_physical, bytes) = self.up_rx.recv().await.expect("socket closed");
            let Some((sender_physical, msg)) = self.tcp.decode_received(sender_physical, &bytes) else { return };
            let up = self.nakack2.up_message(sender_physical, msg).await;
            assert!(up.is_none(), "NAKACK2 always consumes its own frames");
        }
    }

    async fn new_pair() -> (Node, Node) {
        let cfg_xml = r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/></config>"#;
        let protocols: StackConfig = crate::conf::parse(cfg_xml).unwrap();
        let tcp_cfg = TcpConfig::from_protocol_config(protocols.iter().find(|p| p.short_name() == "TCP").unwrap()).unwrap();
        let (tcp_a, rx_a) = Tcp::bind(&tcp_cfg).await.unwrap();
        let (tcp_b, rx_b) = Tcp::bind(&tcp_cfg).await.unwrap();
        let tcp_a = Arc::new(tcp_a);
        let tcp_b = Arc::new(tcp_b);
        let addr_a = Address::random_uuid();
        let addr_b = Address::random_uuid();
        tcp_a.remember_physical(addr_b.clone(), tcp_b.local_address().clone()).await;
        tcp_b.remember_physical(addr_a.clone(), tcp_a.local_address().clone()).await;
        let cfg = Nakack2Config { xmit_interval: Duration::from_millis(30), ..Default::default() };
        let na = Arc::new(Nakack2::new(addr_a, tcp_a.clone(), cfg.clone()));
        let nb = Arc::new(Nakack2::new(addr_b, tcp_b.clone(), cfg));
        (Node { nakack2: na, tcp: tcp_a, up_rx: rx_a }, Node { nakack2: nb, tcp: tcp_b, up_rx: rx_b })
    }

    // Stamps a seqno and stores it in `sent`; unicast/no-reliability messages pass through untouched.
    #[tokio::test]
    async fn down_message_stamps_a_seqno_for_multicast_only() {
        let (a, _b) = new_pair().await;
        let mc = Message::bytes(None, b"hi".to_vec());
        let stamped = a.nakack2.handle_down(mc).await.unwrap();
        assert!(matches!(stamped.get_header(PROT_ID_NAKACK2), Some(HeaderValue::NakAck(h)) if h.seqno == 1));

        let uc = Message::bytes(Some(Address::random_uuid()), b"hi".to_vec());
        let passthrough = a.nakack2.handle_down(uc.clone()).await.unwrap();
        assert_eq!(passthrough, uc); // untouched: not NAKACK2's business
    }

    // NAKACK_* family, in-order case: consecutive seqnos deliver immediately and in order.
    #[tokio::test]
    async fn in_order_messages_are_delivered_immediately() {
        let (a, b) = new_pair().await;
        let sender = a.tcp.local_address().clone();
        for payload in [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()] {
            let msg = a.nakack2.handle_down(Message::bytes(None, payload)).await.unwrap();
            let up = b.nakack2.up_message(sender.clone(), msg).await;
            assert!(up.is_none(), "NAKACK2 always consumes its own frames");
        }
        let delivered: Vec<_> = b.nakack2.drain_ready().await;
        assert_eq!(delivered.len(), 3);
    }

    // NAKACK_* family, gap case: an out-of-order arrival buffers rather than delivering, and the
    // gap is filled by delivering the buffered message once the missing one lands (the XMIT path
    // proper is exercised at the channel level in tests/reliability_test.rs; this checks the
    // buffering logic in isolation without waiting on the retransmit timer).
    #[tokio::test]
    async fn out_of_order_arrival_buffers_until_the_gap_fills() {
        let (a, b) = new_pair().await;
        let m1 = a.nakack2.handle_down(Message::bytes(None, b"1".to_vec())).await.unwrap();
        let m2 = a.nakack2.handle_down(Message::bytes(None, b"2".to_vec())).await.unwrap();
        let sender = a.tcp.local_address().clone();

        b.nakack2.up_message(sender.clone(), m2).await; // arrives first: buffered, not deliverable yet
        assert!(b.nakack2.drain_ready().await.is_empty());

        b.nakack2.up_message(sender, m1).await; // fills the gap: both become deliverable, in order
        let delivered = b.nakack2.drain_ready().await;
        assert_eq!(delivered.len(), 2);
        let bodies: Vec<_> = delivered
            .iter()
            .map(|(_, m)| match &m.payload {
                Payload::Bytes { array: Some(b), .. } => b.clone(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(bodies, vec![b"1".to_vec(), b"2".to_vec()]);
    }

    // `handleMessage`'s OOB branch (JGRP-379): an OOB message behind a gap is passed up at once, a duplicate of it
    // is not, and filling the gap delivers only the regular messages (the dummy is dropped on removal).
    #[tokio::test]
    async fn oob_message_behind_a_gap_is_delivered_at_once_and_only_once() {
        let (a, b) = new_pair().await;
        let m1 = a.nakack2.handle_down(Message::bytes(None, b"1".to_vec())).await.unwrap();
        let mut oob = Message::bytes(None, b"2".to_vec());
        oob.set_flag(message::FLAG_OOB);
        let m2 = a.nakack2.handle_down(oob).await.unwrap();
        let m3 = a.nakack2.handle_down(Message::bytes(None, b"3".to_vec())).await.unwrap();
        let sender = a.tcp.local_address().clone();
        let body = |m: &Message| match &m.payload {
            Payload::Bytes { array: Some(b), .. } => b.clone(),
            _ => unreachable!(),
        };

        b.nakack2.up_message(sender.clone(), m3).await;
        b.nakack2.up_message(sender.clone(), m2.clone()).await;
        let first: Vec<_> = b.nakack2.drain_ready().await.iter().map(|(_, m)| body(m)).collect();
        assert_eq!(first, vec![b"2".to_vec()]);
        b.nakack2.up_message(sender.clone(), m2).await; // duplicate (a retransmission)
        assert!(b.nakack2.drain_ready().await.is_empty());

        b.nakack2.up_message(sender.clone(), m1).await;
        let rest: Vec<_> = b.nakack2.drain_ready().await.iter().map(|(_, m)| body(m)).collect();
        assert_eq!(rest, vec![b"1".to_vec(), b"3".to_vec()]);
        assert_eq!(b.nakack2.window(&a.nakack2.local_logical).await.map(|w| w.1), Some(3));
    }

    // `stable(Digest)`'s "last message dropped" check: B received A#1 only; the first stability digest saying A's
    // highest received is 2 is remembered, the second triggers an XMIT_REQ for A#2, and A's answer is delivered.
    #[tokio::test]
    async fn a_stability_digest_ahead_of_us_requests_the_last_message() {
        let (mut a, mut b) = new_pair().await;
        let m1 = a.nakack2.handle_down(Message::bytes(None, b"1".to_vec())).await.unwrap();
        let _m2 = a.nakack2.handle_down(Message::bytes(None, b"2".to_vec())).await.unwrap(); // lost
        let sender = a.tcp.local_address().clone();
        b.nakack2.up_message(sender, m1).await;
        assert_eq!(b.nakack2.drain_ready().await.len(), 1);
        let digest = Digest { entries: vec![(a.nakack2.local_logical.clone(), 1, 2)] };
        b.nakack2.purge_up_to(&digest).await; // remembered, nothing requested yet
        b.nakack2.purge_up_to(&digest).await; // still behind: XMIT_REQ for #2
        a.recv_one().await;
        b.recv_one().await;
        let delivered = b.nakack2.drain_ready().await;
        assert_eq!(delivered.len(), 1);
        assert_eq!(b.nakack2.window(&a.nakack2.local_logical).await.map(|w| w.1), Some(2));
    }

    // `LastSeqnoResender.execute`: no announcement right after a send (skipNext), one for a new highest seqno, none
    // after `resend_last_seqno_max_times` (1) for the same seqno.
    #[tokio::test]
    async fn last_seqno_is_announced_once_per_new_seqno_after_a_quiet_round() {
        let (a, _b) = new_pair().await;
        async fn state(n: &Nakack2) -> (i64, i32) {
            let st = n.state.lock();
            (st.last_seqno_resent, st.num_resends)
        }
        a.nakack2.resend_last_seqno().await; // nothing sent yet
        assert_eq!(state(&a.nakack2).await, (0, 0));
        a.nakack2.handle_down(Message::bytes(None, b"1".to_vec())).await.unwrap();
        a.nakack2.resend_last_seqno().await; // skipped: a message was sent this round
        assert_eq!(state(&a.nakack2).await, (0, 0));
        a.nakack2.resend_last_seqno().await;
        assert_eq!(state(&a.nakack2).await, (1, 1));
        a.nakack2.resend_last_seqno().await; // max_times reached
        assert_eq!(state(&a.nakack2).await, (1, 1));
    }

    // XMIT_REQ/XMIT_RSP round trip over real sockets: B never receives A's message directly
    // (simulated loss — it's never even handed to B's `up_message`), asks A for it by seqno, A
    // answers from its own `sent` table, and B ends up delivering it via the XMIT_RSP path.
    #[tokio::test]
    async fn xmit_req_recovers_a_message_never_delivered_directly() {
        let (mut a, mut b) = new_pair().await;
        let msg = a.nakack2.handle_down(Message::bytes(None, b"only".to_vec())).await.unwrap();
        assert!(matches!(msg.get_header(PROT_ID_NAKACK2), Some(HeaderValue::NakAck(h)) if h.seqno == 1));
        // (simulated loss: `msg` is never sent to B at all)

        let mut missing = SeqnoList::new(1, 1);
        missing.add(1);
        b.nakack2.send_xmit_req(&a.nakack2.local_logical.clone(), missing).await;

        a.recv_one().await; // A receives the XMIT_REQ, answers with an XMIT_RSP over the real socket
        b.recv_one().await; // B receives the XMIT_RSP and delivers the recovered message

        let delivered = b.nakack2.drain_ready().await;
        assert_eq!(delivered.len(), 1);
        // `drain_ready`'s Address is the physical sender (matching `up_message`'s own
        // contract, since the stack redrives drained messages through
        // it) — not the logical one. B received this frame from A's physical (bound socket)
        // address, not A's logical UUID.
        assert_eq!(delivered[0].0, *a.tcp.local_address());
        match &delivered[0].1.payload {
            Payload::Bytes { array: Some(body), .. } => assert_eq!(body, b"only"),
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    // `Nakack2::digest`/`purge_up_to`, used by `protocols::stable::Stable`: a member's own `sent`
    // table and a remote sender's `received` table both get force-purged to the digest's `hd` for
    // that member, and only for members the digest actually names.
    #[tokio::test]
    async fn purge_up_to_trims_both_the_sent_table_and_named_received_tables() {
        let (a, b) = new_pair().await;
        let sender = a.tcp.local_address().clone();
        // A stamps seqnos 1..=4, but #3 is never handed to B (simulated loss): 1 and 2 deliver
        // immediately (hd=2), while 4 stays buffered behind the gap at 3 — exactly the case
        // `purge_up_to`'s `force=true` exists for: the group has agreed everything up to some point
        // is stable regardless of a local gap, and it's safe to jump `hd` past it and reclaim that
        // memory anyway.
        let mut stamped = Vec::new();
        for seqno in 1..=4 {
            stamped.push(a.nakack2.handle_down(Message::bytes(None, format!("m{seqno}").into_bytes())).await.unwrap());
        }
        for (i, msg) in stamped.into_iter().enumerate() {
            if i == 2 {
                continue; // drop #3
            }
            b.nakack2.up_message(sender.clone(), msg).await;
        }
        assert_eq!(b.nakack2.drain_ready().await.len(), 2); // 1 and 2 only; 4 is stuck behind the gap at 3

        let a_local = a.nakack2.local_logical.clone();
        let stable = Digest { entries: vec![(a_local.clone(), 4, 4)] };
        b.nakack2.purge_up_to(&stable).await;
        {
            let st = b.nakack2.state.lock();
            let table = st.received.get(&a_local).unwrap();
            assert_eq!(table.low(), 4);
            assert_eq!(table.highest_delivered(), 4); // force=true jumped hd straight past the gap
            assert_eq!(table.get(4), None); // the buffered-but-undelivered #4 was discarded, not delivered
        }

        // A purges its own `sent` table the same way (the self-entry case `protocols::stable`
        // actually relies on — see `Nakack2::digest`'s doc comment on why self always reports
        // `(hr, hr)` rather than a purge-visible `hd`).
        let self_stable = Digest { entries: vec![(a_local.clone(), 2, 4)] };
        a.nakack2.purge_up_to(&self_stable).await;
        assert_eq!(a.nakack2.state.lock().sent.low(), 2);

        // A digest naming a member this node has no table for at all (never sent to, never
        // received from) is silently skipped, not an error.
        let unrelated = Digest { entries: vec![(Address::random_uuid(), 99, 99)] };
        b.nakack2.purge_up_to(&unrelated).await;
    }

    // ============================== Table lifecycle on view change ==============================

    // NAKACK2.adjustReceivers: a receive table for a member no longer in the view is removed.
    #[tokio::test]
    async fn on_view_change_removes_the_table_for_a_departed_member() {
        let (a, _b) = new_pair().await;
        let sender = Address::random_uuid();
        let mut msg = Message::bytes(None, b"x".to_vec());
        msg.src = Some(sender.clone());
        msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(1)));
        a.nakack2.up_message(a.tcp.local_address().clone(), msg).await;
        {
            let st = a.nakack2.state.lock();
            assert!(st.received.contains_key(&sender));
        }

        a.nakack2.on_view_change(std::slice::from_ref(&a.nakack2.local_logical)).await; // sender left the view
        let st = a.nakack2.state.lock();
        assert!(!st.received.contains_key(&sender), "a departed member's table should be removed");
    }

    // NAKACK2.adjustReceivers: a new member gets an eager (0,0) table, even before this node has
    // ever received anything from them — the actual upstream fix for the "absent sender leaves the
    // STABLE minimum unconstrained" class of bug (see this impl's own doc comment).
    #[tokio::test]
    async fn on_view_change_eagerly_creates_a_table_for_a_new_member() {
        let (a, _b) = new_pair().await;
        let new_member = Address::random_uuid();
        a.nakack2.on_view_change(&[a.nakack2.local_logical.clone(), new_member.clone()]).await;

        let st = a.nakack2.state.lock();
        let table = st.received.get(&new_member).expect("a table should have been eagerly created");
        assert_eq!(table.highest_delivered(), 0);
        assert_eq!(table.highest_received(), 0);
    }

    // `NAKACK2.handleMessageBatch` drops the batch of a sender without a table as a whole. Work is counted, not time.
    #[tokio::test]
    async fn a_batch_that_is_dropped_is_gone_through_once() {
        const COUNT: usize = 1000;
        let (a, _b) = new_pair().await;
        let member = Address::random_uuid();
        a.nakack2.on_view_change(&[a.nakack2.local_logical.clone(), member.clone()]).await;
        let physical = a.tcp.local_address().clone();
        for (sender, delivered) in [(Some(Address::random_uuid()), 0), (None, 0), (Some(member), COUNT)] {
            let batch = (1..=COUNT as i64).map(|seqno| {
                let mut msg = Message::bytes(None, b"x".to_vec());
                msg.src = sender.clone();
                msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
                (physical.clone(), msg)
            });
            a.nakack2.looked_at.store(0, std::sync::atomic::Ordering::Relaxed);
            assert!(a.nakack2.up_all(batch.collect()).await.is_empty());
            assert_eq!(a.nakack2.drain_ready().await.len(), delivered);
            let looked_at = a.nakack2.looked_at.load(std::sync::atomic::Ordering::Relaxed);
            assert!(looked_at <= 2 * COUNT, "{looked_at} looks at {COUNT} messages");
        }
    }

    // Our own address is never added to `received` (self never receives its own sends through
    // this protocol — see the module doc comment).
    #[tokio::test]
    async fn on_view_change_never_creates_a_table_for_the_local_address() {
        let (a, _b) = new_pair().await;
        let local = a.nakack2.local_logical.clone();
        a.nakack2.on_view_change(std::slice::from_ref(&local)).await;
        let st = a.nakack2.state.lock();
        assert!(!st.received.contains_key(&local));
    }

    // A member this node has already accumulated real (non-zero) state for is left alone by a view
    // change that still includes them — `on_view_change` must not reset an existing table.
    #[tokio::test]
    async fn on_view_change_leaves_an_existing_members_table_alone() {
        let (a, _b) = new_pair().await;
        let sender = Address::random_uuid();
        let mut msg = Message::bytes(None, b"x".to_vec());
        msg.src = Some(sender.clone());
        msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(1)));
        a.nakack2.up_message(a.tcp.local_address().clone(), msg).await;

        a.nakack2.on_view_change(&[a.nakack2.local_logical.clone(), sender.clone()]).await;
        let st = a.nakack2.state.lock();
        let table = st.received.get(&sender).unwrap();
        assert_eq!(table.highest_received(), 1, "the real received state must survive a view change that keeps the member");
    }

    // ---- NAKACK2_RetransmissionTest (JGRP-1539) ----

    /// `MockTransport` of the upstream test: records the seqnos of every XMIT_REQ sent down.
    struct MockTransport {
        local_addr: Address,
        xmit_requests: std::sync::Mutex<Vec<i64>>,
    }

    impl Transport for MockTransport {
        fn local_address(&self) -> &Address {
            &self.local_addr
        }
        fn remember_physical<'a>(&'a self, _logical: Address, _physical: Address) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
        fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
            Box::pin(async move { Some(logical.clone()) })
        }
        fn send_wire<'a>(&'a self, _dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
            Box::pin(async move {
                if let (Some(HeaderValue::NakAck(h)), Payload::Object(Some(ObjectPayload::SeqnoList(list)))) = (msg.get_header(PROT_ID_NAKACK2), &msg.payload)
                    && h.kind == NAKACK_XMIT_REQ
                {
                    self.xmit_requests.lock().unwrap().extend(list.to_vec());
                }
                Ok(())
            })
        }
        fn decode_received(&self, _sender: Address, _bytes: &[u8]) -> Option<(Address, Message)> {
            None
        }
        fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct XmitHarness {
        nak: Nakack2,
        transport: Arc<MockTransport>,
        sender: Address,
        received: Vec<i64>,
    }

    impl XmitHarness {
        fn new() -> XmitHarness {
            let (a, b) = (Address::uuid(1, 1), Address::uuid(2, 2));
            let transport = Arc::new(MockTransport { local_addr: a.clone(), xmit_requests: std::sync::Mutex::new(Vec::new()) });
            let nak = Nakack2::new(a, transport.clone(), Nakack2Config::default());
            XmitHarness { nak, transport, sender: b, received: Vec::new() }
        }

        /// `injectMessage(seqno)`: NAKACK2 receives a multicast from B with that seqno.
        async fn inject(&mut self, seqnos: &[i64]) {
            for &seqno in seqnos {
                let mut msg = Message::empty(None);
                msg.src = Some(self.sender.clone());
                msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
                assert!(self.nak.up_message(self.sender.clone(), msg).await.is_none());
            }
            for (_, m) in self.nak.drain_ready().await {
                if let Some(HeaderValue::NakAck(h)) = m.get_header(PROT_ID_NAKACK2) {
                    self.received.push(h.seqno);
                }
            }
        }

        fn assert_received(&mut self, expected: &[i64]) {
            assert_eq!(self.received, expected);
            self.received.clear();
        }

        fn assert_xmit_requests(&self, expected: &[i64]) {
            let mut got = self.transport.xmit_requests.lock().unwrap();
            assert_eq!(*got, expected);
            got.clear();
        }
    }

    // NAKACK2_RetransmissionTest#testRetransmission: the first retransmit round after a gap shows
    // up sends nothing, later rounds only ask for what was already missing a round earlier.
    #[tokio::test]
    async fn retransmit_rounds_only_request_what_was_already_missing_a_round_earlier() {
        let mut h = XmitHarness::new();
        h.inject(&[1, 2, 3, 4, 6, 8, 14, 15, 16, 17, 19]).await;
        h.assert_received(&[1, 2, 3, 4]); // a gap at 5

        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[]); // the first time, there are no retransmit requests

        h.inject(&[7, 9, 13, 18, 23, 24, 26, 27, 28, 29, 31]).await;
        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[5, 10, 11, 12]);

        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[5, 10, 11, 12, 20, 21, 22, 25, 30]);

        h.inject(&[5, 10, 11, 12]).await;
        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[20, 21, 22, 25, 30]);

        h.inject(&[20, 21, 22, 25, 30]).await;
        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[]);
    }

    // NAKACK2.handleMessage / handleHighestSeqno (`NAKACK2.java:881-887`, `:1128-1133`): once this node is a server
    // (a view is installed), a multicast or a HIGHEST_SEQNO from a sender with no receive table — one the view dropped,
    // such as a partitioned member that wakes up still in the old view — is discarded (`unknownMember`). Creating a
    // fresh window at 0 instead asks that member to retransmit everything it ever multicast, and delivers it all again
    // (seen in a clustered consumer: a merged-away node's old commands replayed, wiping the survivor's caches).
    #[tokio::test]
    async fn a_server_discards_multicasts_from_a_sender_outside_its_view() {
        let mut h = XmitHarness::new();
        let me = h.nak.local_logical.clone();
        h.nak.on_view_change(&[me.clone(), h.sender.clone()]).await;
        h.inject(&[1, 2]).await;
        h.assert_received(&[1, 2]);
        h.nak.on_view_change(std::slice::from_ref(&me)).await; // the sender is partitioned away
        h.inject(&[5, 6]).await;
        h.assert_received(&[]);
        h.nak.handle_highest_seqno(Some(h.sender.clone()), 9).await;
        h.nak.trigger_xmit().await;
        h.nak.trigger_xmit().await;
        h.assert_xmit_requests(&[]);
        assert_eq!(h.nak.window(&h.sender).await, None, "no receive table for a non-member");
    }

    // No JGroups vector: JGroups has no limit and runs out of memory on such a seqno.
    #[tokio::test]
    async fn a_seqno_far_past_the_window_is_not_stored() {
        let (a, _b) = new_pair().await;
        let peer = Address::random_uuid();
        for seqno in [1 << 24, 1 << 60, i64::MAX] {
            let mut msg = Message::bytes(None, b"x".to_vec());
            msg.src = Some(peer.clone());
            msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
            a.nakack2.up_message(a.tcp.local_address().clone(), msg).await;
            assert_eq!(a.nakack2.window(&peer).await, Some((0, 0, 0)), "seqno {seqno}");
        }
    }

    #[tokio::test]
    async fn a_digest_at_the_largest_seqno_is_installed() {
        let (a, _b) = new_pair().await;
        let peer = Address::random_uuid();
        let digest = Digest::one(peer.clone(), i64::MAX, i64::MAX);
        a.nakack2.set_digest(&digest).await;
        a.nakack2.set_digest(&digest).await;
        assert_eq!(a.nakack2.window(&peer).await, Some((i64::MAX, i64::MAX, i64::MAX)));
    }

    /// Runs `rounds` of `b`'s retransmit task, answering each request from what `a` has sent, as the network would.
    async fn run_rounds(a: &Node, b: &Node, rounds: usize) -> Vec<SeqnoList> {
        let mut requests = Vec::new();
        for _ in 0..rounds {
            for (_, list) in b.nakack2.xmit_requests().await {
                for seqno in list.to_vec() {
                    let stored = a.nakack2.state.lock().sent.get(seqno).cloned().map(Arc::unwrap_or_clone);
                    if let Some(msg) = stored {
                        b.nakack2.up_message(a.tcp.local_address().clone(), msg).await;
                    }
                }
                requests.push(list);
            }
        }
        requests
    }

    fn seqnos(delivered: &[(Address, Message)]) -> Vec<i64> {
        delivered
            .iter()
            .map(|(_, m)| match m.get_header(PROT_ID_NAKACK2) {
                Some(HeaderValue::NakAck(h)) => h.seqno,
                _ => panic!("no NAKACK2 header"),
            })
            .collect()
    }

    /// `b`'s table for `a`, with a window of `window` messages.
    async fn narrow_window(a: &Node, b: &Node, window: i64) {
        let mut table = Table::new(0);
        table.set_window(window);
        b.nakack2.state.lock().received.insert(a.nakack2.local_logical.clone(), table);
    }

    #[tokio::test]
    async fn a_loss_with_more_than_a_window_behind_it_is_recovered() {
        let (a, b) = new_pair().await;
        narrow_window(&a, &b, 8).await;
        let mut sent = Vec::new();
        for _ in 0..100 {
            sent.push(a.nakack2.handle_down(Message::bytes(None, Vec::new())).await.unwrap());
        }
        for msg in sent.iter().skip(1) {
            b.nakack2.up_message(a.tcp.local_address().clone(), msg.clone()).await;
        }
        assert_eq!(b.nakack2.drain_ready().await.len(), 0);

        b.nakack2.up_message(a.tcp.local_address().clone(), sent[0].clone()).await;
        run_rounds(&a, &b, 200).await;

        assert_eq!(seqnos(&b.nakack2.drain_ready().await), (1..=100).collect::<Vec<_>>());
        assert!(run_rounds(&a, &b, 50).await.is_empty());
    }

    // The sender's last messages were all lost, and there are more of them than the window holds.
    #[tokio::test]
    async fn a_highest_seqno_past_the_window_has_everything_asked_for() {
        let (a, b) = new_pair().await;
        narrow_window(&a, &b, 8).await;
        for _ in 0..100 {
            a.nakack2.handle_down(Message::bytes(None, Vec::new())).await.unwrap();
        }
        b.nakack2.handle_highest_seqno(Some(a.nakack2.local_logical.clone()), 100).await;

        run_rounds(&a, &b, 200).await;

        assert_eq!(seqnos(&b.nakack2.drain_ready().await), (1..=100).collect::<Vec<_>>());
    }

    // A forged seqno inside the window is a gap like any other, so only the size of one request can be bounded.
    #[tokio::test]
    async fn a_forged_seqno_inside_the_window_is_asked_for_in_bounded_requests() {
        let (a, b) = new_pair().await;
        let mut forged = Message::empty(None);
        forged.src = Some(a.nakack2.local_logical.clone());
        forged.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(1 << 20)));
        b.nakack2.up_message(a.tcp.local_address().clone(), forged).await;

        let requests = run_rounds(&a, &b, 3).await;

        assert!(!requests.is_empty());
        assert!(requests.iter().all(|list| list.to_vec().len() <= 1 << 16));
    }

    // No message exists at the forged seqno, so the sender has nothing to answer with.
    #[tokio::test]
    async fn a_forged_far_seqno_is_asked_for_a_few_times_at_most() {
        let (a, b) = new_pair().await;
        narrow_window(&a, &b, 8).await;
        for _ in 0..3 {
            let msg = a.nakack2.handle_down(Message::bytes(None, Vec::new())).await.unwrap();
            b.nakack2.up_message(a.tcp.local_address().clone(), msg).await;
        }
        let mut forged = Message::empty(None);
        forged.src = Some(a.nakack2.local_logical.clone());
        forged.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(i64::MAX)));
        b.nakack2.up_message(a.tcp.local_address().clone(), forged).await;

        let requests = run_rounds(&a, &b, 2000).await;

        assert!(requests.len() <= 10, "{} requests", requests.len());
        assert!(requests.iter().all(|list| list.to_vec().len() <= 8));
        assert!(run_rounds(&a, &b, 2000).await.is_empty());
    }

    // The sender goes on sending after the forged seqno: nothing is asked for that has not been sent yet.
    #[tokio::test]
    async fn a_forged_far_seqno_costs_no_request_while_the_sender_is_sending() {
        let (a, b) = new_pair().await;
        narrow_window(&a, &b, 8).await;
        let mut forged = Message::empty(None);
        forged.src = Some(a.nakack2.local_logical.clone());
        forged.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(1 << 60)));
        b.nakack2.up_message(a.tcp.local_address().clone(), forged).await;

        for _ in 0..100 {
            let msg = a.nakack2.handle_down(Message::bytes(None, Vec::new())).await.unwrap();
            b.nakack2.up_message(a.tcp.local_address().clone(), msg).await;
            assert!(run_rounds(&a, &b, 1).await.is_empty());
        }
    }

    // ============================== What the jar does, tests/vectors/attributes.vectors ==============================

    /// Keeps what `NAKACK2` sends: every physical address is the logical one.
    struct Wire {
        local: Address,
        sent: std::sync::Mutex<Vec<Message>>,
    }

    impl Transport for Wire {
        fn local_address(&self) -> &Address {
            &self.local
        }
        fn remember_physical<'a>(&'a self, _logical: Address, _physical: Address) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
        fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
            Box::pin(async move { Some(logical.clone()) })
        }
        fn send_wire<'a>(&'a self, _dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
            self.sent.lock().unwrap().push(msg.clone());
            Box::pin(async { Ok(()) })
        }
        fn decode_received(&self, _sender: Address, _bytes: &[u8]) -> Option<(Address, Message)> {
            None
        }
        fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn discard_delivered_msgs_and_xmit_from_random_member_are_as_the_jar_has_them() {
        let (me, peer, other) = (Address::uuid(9, 9), Address::uuid(0, 1), Address::uuid(0, 2));
        let who = |a: Option<&Address>| match a {
            None => "all",
            Some(a) if *a == peer => "peer",
            Some(a) if *a == other => "other",
            Some(_) => "self",
        };
        let vectors = include_str!("../../tests/vectors/attributes.vectors");
        let lines: Vec<Vec<&str>> =
            vectors.lines().filter(|l| l.starts_with("discard_delivered_msgs=")).map(|l| l.split('\t').collect()).collect();
        assert_eq!(lines.len(), 6);
        for scenario in lines.chunk_by(|a, b| a[0] == b[0]) {
            let mut cfg = ProtocolConfig::new("NAKACK2");
            for setting in scenario[0][0].split(',') {
                let (name, value) = setting.split_once('=').unwrap();
                cfg.attrs.push((name.to_string(), value.to_string()));
            }
            let wire = Arc::new(Wire { local: me.clone(), sent: Default::default() });
            let nak = Nakack2::new(me.clone(), wire.clone(), Nakack2Config::from_protocol_config(&cfg));
            nak.on_view_change(&[me.clone(), peer.clone(), other.clone()]).await;
            let inject = |seqno: i64| {
                let mut msg = Message::bytes(None, vec![0]);
                msg.src = Some(peer.clone());
                msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
                nak.up_message(peer.clone(), msg)
            };
            for seqno in 1..=3 {
                inject(seqno).await;
            }
            let mut list = SeqnoList::new(3, 1);
            list.add_range(1, 3);
            let mut request = Message::object(Some(me.clone()), ObjectPayload::SeqnoList(list));
            request.src = Some(other.clone());
            request.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_xmit_request_header(peer.clone())));
            nak.up_message(other.clone(), request).await;
            let resent: Vec<String> = std::mem::take(&mut *wire.sent.lock().unwrap())
                .iter()
                .filter_map(|m| match m.get_header(PROT_ID_NAKACK2) {
                    Some(HeaderValue::NakAck(h)) if h.kind == NAKACK_XMIT_RSP => {
                        Some(format!("{}:from={}:to={}", h.seqno, who(m.src.as_ref()), who(m.dest.as_ref())))
                    }
                    _ => None,
                })
                .collect();
            let resent = if resent.is_empty() { "-".to_string() } else { resent.join(" ") };
            assert_eq!(resent, scenario[0][2], "{}", scenario[0][0]);

            inject(5).await;
            for _ in 0..200 {
                nak.trigger_xmit().await;
            }
            let asked: std::collections::BTreeSet<&str> = wire
                .sent
                .lock()
                .unwrap()
                .iter()
                .filter(|m| matches!(m.get_header(PROT_ID_NAKACK2), Some(HeaderValue::NakAck(h)) if h.kind == NAKACK_XMIT_REQ))
                .map(|m| who(m.dest.as_ref()))
                .collect();
            assert_eq!(asked.into_iter().collect::<Vec<_>>().join(" "), scenario[1][2], "{}", scenario[0][0]);
        }
    }
}
