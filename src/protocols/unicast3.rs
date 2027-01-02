//! `Unicast3`: the `stack::Protocol` face of UNICAST3 (`upstream/src/org/jgroups/protocols/UNICAST3.java`,
//! 1488 lines) — per-peer reliable, in-order unicast delivery. Same narrowing rationale as
//! `protocols::nakack2` (see its module doc comment): no JMX/stats.
//!
//! **Before the connection** (`msg_cache`): `DATA` that arrives before the first message of its connection asks for that
//! message with `SEND_FIRST_SEQNO` and waits; when the connection is made, what waited goes into its window.
//!
//! **Batches and acks** (`addMessage`, `handleBatchReceived`, `triggerXmit`): what comes up in one pass
//! ([`Protocol::up_all`]) is taken as the batches `TP` makes of a frame, the `OOB` messages of a peer and its regular
//! ones. A batch of at least `ack_threshold` messages is acknowledged at once, and anything less, a single message
//! too, by the next run of the retransmit task or when the protocol stops.
//!
//! **Connection expiry/close** (`UNICAST3.java:610-742,1183-1244`):
//! `State{Open,Closing}` per connection (upstream's third state, `Closed`, is written onto a local
//! variable *after* the entry has already been removed from its map — `removeSendConnection`/
//! `removeReceiveConnection` — so nothing ever reads it back; not modeled here). A view change
//! closes (-> `Closing`) connections to addresses no longer in the view and reopens (-> `Open`) any
//! `Closing` connection to a current member (`adjustReceivers`'s UNICAST3 analogue,
//! `UNICAST3.java:610-637`); sending new data over a `Closing` send connection also reopens it
//! (`getSenderEntry`, `UNICAST3.java:978-990`), and receiving `DATA` reopens a `Closing` receive
//! connection the same way (`update`, `UNICAST3.java:1359-1365`). `close_idle_connections`/
//! `remove_expired_connections` (`UNICAST3.java:1183-1244`) run on the same periodic tick as
//! `trigger_xmit` (upstream piggybacks them on its own retransmit task too,
//! `UNICAST3.java:1338-1343`): an `Open` connection idle `>= conn_expiry_timeout` closes; a
//! non-`Open` one idle `>= conn_close_timeout` is removed, sending `CLOSE` to the peer if it's
//! still a view member (`removeSendConnection`, `UNICAST3.java:728-734`). Receiving `CLOSE`
//! (`UNICAST_CLOSE`) removes the matching receive connection when the `conn_id`s agree
//! (`UNICAST3.java:478-486`) — previously a documented no-op.
//!
//! **Connection identity.** Each peer gets one `conn_id` (an upstream-style single, protocol-wide
//! counter, not per-peer — `getNewConnectionId`, `UNICAST3.java:1157-1164`) the first time this node
//! sends it anything; the very first `DATA` on that connection carries `first=true`
//! (`seqno==DEFAULT_FIRST_SEQNO`, `UNICAST3.java:676`). A receiver that sees a non-`first` `DATA`
//! for a `conn_id` it doesn't recognize (own restart, or simply never having seen the connection's
//! start — including a dropped first message) asks for a resend via `SEND_FIRST_SEQNO`
//! (`getReceiverEntry`, `UNICAST3.java:944-976`) instead of accepting it.

use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::Notify;

use tokio::time::Instant;

use crate::util::fast_map::HashMap;
use crate::conf::convert::read_duration;
use crate::conf::ProtocolConfig;
use crate::protocols::gms::ViewListener;
use crate::stack::{BoxFuture, Protocol};
use crate::transport::Transport;
use crate::util::lock::Mutex;
use crate::util::message_cache::MessageCache;
use crate::util::seqno_list::SeqnoList;
use crate::util::table::{Table, request_size};
use crate::util::expiry_cache::ExpiryCache;
use crate::wire::address::Address;
use crate::wire::header::{HeaderValue, UnicastHeader3, UNICAST_ACK, UNICAST_CLOSE, UNICAST_DATA, UNICAST_SEND_FIRST_SEQNO, UNICAST_XMIT_REQ};
use crate::wire::ids::PROT_ID_UNICAST3;
use crate::wire::message::{self, Message, ObjectPayload, Payload};

/// The `@Property` attributes of `UNICAST3` this port reads, with upstream's defaults.
#[derive(Debug, Clone)]
pub struct Unicast3Config {
    /// `UNICAST3.xmit_interval`, `UNICAST3.java` (default 500 ms).
    pub xmit_interval: Duration,
    /// `UNICAST3.max_xmit_req_size`: the largest retransmission request in bytes; `0` means no limit.
    pub max_xmit_req_size: usize,
    /// `UNICAST3.ack_threshold` (default 100): a batch of at least this many messages of one peer is acknowledged at
    /// once, anything less at the next `xmit_interval`. At 1 or below every message or batch is acknowledged at once.
    pub ack_threshold: i32,
    /// `UNICAST3.sync_min_interval` (default 2000 ms): the least time between two requests to one peer for the first
    /// message of its connection. Zero for no limit.
    pub sync_min_interval: Duration,
    /// `UNICAST3.xmits_enabled` (default true): with `false` nothing is retransmitted and nothing missing is asked for;
    /// messages are still acknowledged and connections still closed.
    pub xmits_enabled: bool,
    /// `UNICAST3.max_retransmit_time` (default 60_000 ms): a connection opened to an address that is not in the view
    /// closes after this time, unless a view with the address comes first. Zero for no limit.
    pub max_retransmit_time: Duration,
    /// `UNICAST3.conn_expiry_timeout`, `UNICAST3.java:44` (upstream default 120_000 ms). Zero
    /// disables idle-connection closing, matching upstream's `if(conn_expiry_timeout > 0)` guards.
    pub conn_expiry_timeout: Duration,
    /// `UNICAST3.conn_close_timeout`, `UNICAST3.java:48` (upstream default 240_000 ms). Zero
    /// disables removal of closed connections.
    pub conn_close_timeout: Duration,
}

impl Default for Unicast3Config {
    fn default() -> Unicast3Config {
        Unicast3Config {
            xmit_interval: Duration::from_millis(500),
            max_xmit_req_size: 0,
            ack_threshold: 100,
            sync_min_interval: Duration::from_millis(2000),
            xmits_enabled: true,
            max_retransmit_time: Duration::from_millis(60_000),
            conn_expiry_timeout: Duration::from_millis(120_000),
            conn_close_timeout: Duration::from_millis(240_000),
        }
    }
}

impl Unicast3Config {
    /// Reads the `UNICAST3` element's attributes; an attribute left out keeps its default.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Unicast3Config {
        let mut out = Unicast3Config::default();
        if let Some(v) = cfg.get("xmit_interval").and_then(read_duration) {
            out.xmit_interval = v;
        }
        if let Some(v) = cfg.get("ack_threshold").and_then(|v| v.parse().ok()) {
            out.ack_threshold = v;
        }
        if let Some(v) = cfg.get("sync_min_interval").and_then(read_duration) {
            out.sync_min_interval = v;
        }
        if let Some(v) = cfg.get("xmits_enabled").and_then(|v| v.parse().ok()) {
            out.xmits_enabled = v;
        }
        if let Some(v) = cfg.get("max_retransmit_time").and_then(read_duration) {
            out.max_retransmit_time = v;
        }
        if let Some(v) = cfg.get("max_xmit_req_size").and_then(|v| v.parse().ok()) {
            out.max_xmit_req_size = v;
        }
        if let Some(v) = cfg.get("conn_expiry_timeout").and_then(read_duration) {
            out.conn_expiry_timeout = v;
        }
        if let Some(v) = cfg.get("conn_close_timeout").and_then(read_duration) {
            out.conn_close_timeout = v;
        }
        out
    }
}

/// `UNICAST3.State` (`OPEN, CLOSING, CLOSED`), minus `Closed` — see the module doc comment for why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnState {
    Open,
    Closing,
}

/// `SenderEntry`, `UNICAST3.java` (inner class): our own outgoing window to one peer.
struct SendConn {
    conn_id: i16,
    seqno: i64,
    sent: Table<Arc<Message>>,
    state: ConnState,
    /// `Entry.timestamp`/`age()`, `UNICAST3.java:1391-1405`: last time this entry's `state` changed
    /// or new data was sent/received on it — what `close_idle_connections`/
    /// `remove_expired_connections` measure against.
    last_update: Instant,
    /// Sent over since [`idle_for`](Self::idle_for) last looked: the clock is read there, once, and not for each message.
    used: bool,
    /// `SenderEntry.watermark`, `UNICAST3.java`: `(highest_acked, highest_sent)` as of the previous
    /// retransmit tick; the highest sent message is resent once neither has moved for a full tick.
    watermark: (i64, i64),
    /// When `UNICAST3.cache` closes a connection opened to an address outside the view (`max_retransmit_time`).
    non_member_until: Option<Instant>,
}

impl SendConn {
    fn new(conn_id: i16) -> SendConn {
        SendConn { conn_id, seqno: 0, sent: Table::new(0), state: ConnState::Open, last_update: Instant::now(), used: false, watermark: (0, 0), non_member_until: None }
    }
    /// `UNICAST3.expired`: closes the connection, as of the moment its time ran out. Returns that moment.
    fn close_non_member(&mut self) -> Option<Instant> {
        let until = self.non_member_until.filter(|t| *t <= Instant::now())?;
        self.non_member_until = None;
        self.state = ConnState::Closing;
        self.last_update = until;
        Some(until)
    }
    /// `Entry.update()`: resets the idle clock.
    fn touch(&mut self) {
        self.last_update = Instant::now();
        self.used = false;
    }
    /// How long nothing was sent, as far as the runs of the retransmit task can tell.
    fn idle_for(&mut self) -> Duration {
        if self.used {
            self.touch();
        }
        self.last_update.elapsed()
    }
}

/// `ReceiverEntry`: the incoming window from one peer.
struct RecvConn {
    conn_id: i16,
    table: Table<Message>,
    state: ConnState,
    last_update: Instant,
    /// `ReceiverEntry.send_ack`: the next run of the retransmit task sends an ack.
    ack_pending: bool,
    pass: Pass,
}

/// The `DATA` a connection got in the pass going on, duplicates included: the sizes of the two batches it makes.
#[derive(Default)]
struct Pass {
    oob: u32,
    regular: u32,
    /// The highest deliverable seqno before the first regular message: the `OOB` batch goes first.
    after_oob: Option<i64>,
}

/// What a pass has to see to before it ends.
#[derive(Default)]
struct Touched {
    /// The peers that sent `DATA`, each with the address it came from.
    peers: Vec<(Address, Address)>,
    /// The peers to ask for the first message of their connection.
    unknown: Vec<Address>,
}

/// What a pass sends once the state is free again.
#[derive(Default)]
struct Replies {
    /// The peers to send an `ACK` to, each with the seqno and the connection's id.
    acks: Vec<(Address, i64, i16)>,
    /// `sendRequestForFirstSeqno`.
    requests: Vec<Address>,
}

/// A message that ends a pass: it is answered, or ends a connection.
struct Control {
    from: Address,
    sender: Address,
    conn_id: i16,
    kind: u8,
    msg: Message,
}

/// The header of a message that is this protocol's.
fn own_header(msg: &Message) -> Option<&UnicastHeader3> {
    match msg.get_header(PROT_ID_UNICAST3) {
        Some(HeaderValue::Unicast(h)) if msg.dest.is_some() && !msg.is_flag_set(message::FLAG_NO_RELIABILITY) => Some(h),
        _ => None,
    }
}

impl RecvConn {
    fn new(conn_id: i16, table: Table<Message>) -> RecvConn {
        RecvConn { conn_id, table, state: ConnState::Open, last_update: Instant::now(), ack_pending: false, pass: Pass::default() }
    }
    fn touch(&mut self) {
        self.last_update = Instant::now();
    }
}

struct State {
    /// `last_conn_id`/`getNewConnectionId`, `UNICAST3.java:1157-1164`: one counter shared across
    /// every peer, not per-destination.
    next_conn_id: i16,
    send_conns: HashMap<Address, SendConn>,
    recv_conns: HashMap<Address, RecvConn>,
    /// `xmit_task_map`: same one-round debounce as `protocols::nakack2::State::xmit_task_map`.
    xmit_task_map: HashMap<Address, i64>,
    ready: Vec<(Address, Message)>,
    /// `UNICAST3.msg_cache`: `DATA` that came before the first message of its connection, per sender, in the order it
    /// came. It goes into the window when the connection is made.
    msg_cache: MessageCache,
    /// `UNICAST3.last_sync_sent`: when each peer was last asked for its first message.
    last_sync_sent: ExpiryCache<Address>,
    /// `UNICAST3.members`, `UNICAST3.java`'s own field, set from every `Event.VIEW_CHANGE` —
    /// `remove_send_connection` needs it to decide whether a removed peer is still worth sending
    /// `CLOSE` to (`UNICAST3.java:728-734`'s `if(members.contains(mbr))`).
    members: Vec<Address>,
}

/// `UNICAST3`: reliable unicast. Messages to each peer are numbered, acknowledged and delivered in order; lost ones are retransmitted.
pub struct Unicast3 {
    local_logical: Address,
    /// `Arc<dyn Transport>`, so `Unicast3` runs over either `Tcp` or
    /// `transport::shared_loopback::SharedLoopback`.
    tcp: Arc<dyn Transport>,
    config: Unicast3Config,
    state: Mutex<State>,
    /// `UNICAST3.stopRetransmitTask`: the task's runs do nothing until it is started again.
    xmit_stopped: AtomicBool,
    /// `UNICAST3.startRetransmitTask`: the task runs at once.
    xmit_started: Arc<Notify>,
    timer: std::sync::OnceLock<tokio::task::AbortHandle>,
}

impl Unicast3 {
    /// Builds the protocol over `tcp`. As in `UNICAST3.init`, an `xmit_interval` of zero becomes the default.
    pub fn new(local_logical: Address, tcp: Arc<dyn Transport>, mut config: Unicast3Config) -> Unicast3 {
        if config.xmit_interval.is_zero() {
            config.xmit_interval = Unicast3Config::default().xmit_interval;
        }
        let sync_min_interval = config.sync_min_interval;
        Unicast3 {
            local_logical,
            tcp,
            config,
            state: Mutex::new(State {
                next_conn_id: 0,
                send_conns: HashMap::default(),
                recv_conns: HashMap::default(),
                xmit_task_map: HashMap::default(),
                ready: Vec::new(),
                msg_cache: MessageCache::new(),
                last_sync_sent: ExpiryCache::new(sync_min_interval),
                members: Vec::new(),
            }),
            xmit_stopped: AtomicBool::new(false),
            xmit_started: Arc::default(),
            timer: std::sync::OnceLock::new(),
        }
    }

    /// Ends the periodic task, for a stack that stops.
    pub(crate) fn stop_timer(&self) {
        if let Some(timer) = self.timer.get() {
            timer.abort();
        }
    }

    /// See `Nakack2::spawn_retransmit_task`'s doc comment — same weak-reference, self-terminating
    /// shape. Also drives `close_idle_connections`/`remove_expired_connections` off the
    /// same tick, exactly as upstream piggybacks them on its own retransmit task
    /// (`UNICAST3.java:1338-1343`).
    pub fn spawn_retransmit_task(self: &Arc<Unicast3>) {
        let weak = Arc::downgrade(self);
        let interval = self.config.xmit_interval;
        let started = self.xmit_started.clone();
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    () = started.notified() => ticker.reset(),
                }
                let Some(this) = weak.upgrade() else { return };
                if !this.xmit_stopped.load(Ordering::Relaxed) {
                    this.tick().await;
                }
            }
        });
        let _ = self.timer.set(task.abort_handle());
    }

    /// `UNICAST3.triggerXmit`, one run of the retransmit task.
    async fn tick(&self) {
        self.close_non_members().await;
        self.trigger_xmit().await;
        self.close_idle_connections().await;
        self.remove_expired_connections().await;
    }

    /// `UNICAST3.down(Message)`, `UNICAST3.java:644-690`, minus the `loopback`/`DONT_LOOPBACK`
    /// branch (`crate::transport::tp::decide_send` already handles local loopback before this
    /// protocol ever sees the message — see `protocols::nakack2`'s module doc comment for the same
    /// point about multicast).
    ///
    /// The message kept until it is acknowledged is the one that goes on, not a copy.
    fn number(&self, msg: &mut Arc<Message>) {
        let Some(dest) = msg.dest.clone() else { return };
        if msg.is_flag_set(message::FLAG_NO_RELIABILITY) {
            return;
        }
        let numbered = Arc::make_mut(msg);
        numbered.src.get_or_insert_with(|| self.local_logical.clone());
        let mut st = self.state.lock();
        let State { send_conns, next_conn_id, members, .. } = &mut *st;
        let entry = match send_conns.entry(dest) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(slot) => {
                let mut conn = SendConn::new(*next_conn_id);
                *next_conn_id = next_conn_id.wrapping_add(1);
                if !self.config.max_retransmit_time.is_zero() && !members.contains(slot.key()) {
                    conn.non_member_until = Some(conn.last_update + self.config.max_retransmit_time);
                }
                slot.insert(conn)
            }
        };
        // `getSenderEntry`, `UNICAST3.java:978-990`: sending fresh data to a `Closing` connection
        // reopens it.
        entry.close_non_member();
        if entry.state == ConnState::Closing {
            entry.state = ConnState::Open;
            entry.touch();
        }
        entry.seqno += 1;
        let (seqno, first) = (entry.seqno, entry.seqno == 1);
        numbered.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(seqno, entry.conn_id, first)));
        entry.sent.add(seqno, msg.clone());
        entry.used = !self.config.conn_expiry_timeout.is_zero();
    }

    async fn handle_down(&self, msg: Message) -> Option<Message> {
        let mut msg = Arc::new(msg);
        self.number(&mut msg);
        Some(Arc::unwrap_or_clone(msg))
    }

    /// `UNICAST3.up(MessageBatch)`, and `up(Message)` for a batch of one. Returns the messages that are not this
    /// protocol's; those that can be delivered wait for [`drain_ready`](Protocol::drain_ready).
    async fn up_pass<M>(&self, messages: M) -> Vec<(Address, Message)>
    where
        M: AsRef<[(Address, Message)]> + IntoIterator<Item = (Address, Message), IntoIter: Send> + Send,
    {
        self.remember_senders(messages.as_ref()).await;
        let mut passed = Vec::new();
        let mut messages = messages.into_iter();
        loop {
            let (stop, replies) = self.take_in(&mut messages, &mut passed);
            for (peer, seqno, conn_id) in replies.acks {
                self.send_ack(&peer, seqno, conn_id).await;
            }
            for peer in replies.requests {
                self.send_request_for_first_seqno(&peer).await;
            }
            let Some(Control { from, sender, conn_id, kind, msg }) = stop else { return passed };
            match kind {
                UNICAST_SEND_FIRST_SEQNO => self.handle_send_first_seqno(from, sender).await,
                UNICAST_XMIT_REQ => self.handle_xmit_req(from, &msg).await,
                UNICAST_CLOSE => self.handle_close(sender, conn_id).await,
                _ => {}
            }
        }
    }

    /// Tells the transport where the senders of `DATA` are, each once for its messages in a row.
    async fn remember_senders(&self, messages: &[(Address, Message)]) {
        let mut last = None;
        for (from, msg) in messages {
            if let Some(header) = own_header(msg)
                && header.kind == UNICAST_DATA
                && let Some(sender) = &msg.src
                && last != Some((sender, from))
            {
                self.tcp.remember_physical(sender.clone(), from.clone()).await;
                last = Some((sender, from));
            }
        }
    }

    /// Takes `DATA` and `ACK` in up to the first message that needs more than the state, or to the end. What came is
    /// delivered then: a `CLOSE` drops the window.
    fn take_in(&self, messages: impl Iterator<Item = (Address, Message)>, passed: &mut Vec<(Address, Message)>) -> (Option<Control>, Replies) {
        let mut touched = Touched::default();
        let mut guard = None;
        let mut stop = None;
        for (from, msg) in messages {
            let Some(header) = own_header(&msg) else {
                passed.push((from, msg)); // a multicast is `NAKACK2`'s concern
                continue;
            };
            let Some(sender) = &msg.src else { continue };
            match header.kind {
                UNICAST_DATA => {
                    let (seqno, conn_id, first) = (header.seqno, header.conn_id, header.first);
                    add_data(guard.get_or_insert_with(|| self.state.lock()), &mut touched, from, seqno, conn_id, first, msg);
                }
                UNICAST_ACK => handle_ack(guard.get_or_insert_with(|| self.state.lock()), sender, header.seqno, header.conn_id),
                kind => {
                    stop = Some(Control { from, sender: sender.clone(), conn_id: header.conn_id, kind, msg });
                    break;
                }
            }
        }
        let replies = guard.map_or_else(Replies::default, |mut st| self.end_pass(&mut st, touched));
        (stop, replies)
    }

    /// The end of `handleBatchReceived` for each peer heard from: acknowledges or marks for the next tick, and makes
    /// what is in order ready. Then whom to ask for a first message: the peers whose connection is not known.
    fn end_pass(&self, st: &mut State, touched: Touched) -> Replies {
        let mut replies = Replies::default();
        for (peer, from) in touched.peers {
            let Some(conn) = st.recv_conns.get_mut(&peer) else { continue };
            // `update(entry, num_received)`: receiving data reopens a `Closing` connection and resets its idle clock
            if conn.state == ConnState::Closing || !self.config.conn_expiry_timeout.is_zero() {
                conn.state = ConnState::Open;
                conn.touch();
            }
            let pass = std::mem::take(&mut conn.pass);
            let (conn_id, threshold) = (conn.conn_id, i64::from(self.config.ack_threshold));
            for (size, deliverable) in [(pass.oob, pass.after_oob), (pass.regular, None)] {
                if size == 0 {
                    continue;
                }
                if i64::from(size) >= threshold {
                    replies.acks.push((peer.clone(), deliverable.unwrap_or_else(|| conn.table.highest_deliverable()), conn_id));
                } else {
                    conn.ack_pending = true;
                }
            }
            deliver(st, &peer, &from);
        }
        replies.requests = touched.unknown;
        if !replies.requests.is_empty() {
            st.last_sync_sent.remove_expired_elements();
            replies.requests.retain(|peer| st.last_sync_sent.add_if_absent_or_expired(peer.clone()));
        }
        replies
    }

    /// `UNICAST3.sendPendingAcks`.
    async fn send_pending_acks(&self) {
        let acks: Vec<(Address, i64, i16)> = {
            let mut st = self.state.lock();
            let pending = st.recv_conns.iter_mut().filter(|(_, conn)| conn.ack_pending);
            pending
                .map(|(peer, conn)| {
                    conn.ack_pending = false;
                    (peer.clone(), conn.table.highest_deliverable(), conn.conn_id)
                })
                .collect()
        };
        for (peer, seqno, conn_id) in acks {
            self.send_ack(&peer, seqno, conn_id).await;
        }
    }

    /// `UNICAST3.expired`, which JGroups calls from an `AgeOutCache`: closes the connections to addresses that have been
    /// outside the view for `max_retransmit_time`.
    async fn close_non_members(&self) {
        let mut st = self.state.lock();
        let State { send_conns, recv_conns, .. } = &mut *st;
        for (peer, conn) in send_conns {
            if let Some(until) = conn.close_non_member()
                && let Some(conn) = recv_conns.get_mut(peer)
            {
                conn.state = ConnState::Closing;
                conn.last_update = until.max(conn.last_update);
            }
        }
    }

    /// `UNICAST3.java:478-486`'s `CLOSE` case: the sender is telling us it has removed its own
    /// send connection to us, so our receive connection for it is now meaningless — remove it too,
    /// if the `conn_id`s still agree (a `CLOSE` for a connection we've already replaced, e.g. via a
    /// fresh `first` `DATA`, is ignored).
    async fn handle_close(&self, sender: Address, conn_id: i16) {
        let mut st = self.state.lock();
        if let Some(entry) = st.recv_conns.get(&sender)
            && entry.conn_id == conn_id
        {
            st.recv_conns.remove(&sender);
        }
    }

    /// `UNICAST3.handleXmitRequest`, `UNICAST3.java:1057-1076`: resends the original `DATA`
    /// messages unchanged (no header-type swap — unlike NAKACK2's `XMIT_RSP`, UNICAST3 has no
    /// separate response kind).
    async fn handle_xmit_req(&self, sender_physical: Address, msg: &Message) {
        let Some(requester) = msg.src.clone() else { return };
        let Payload::Object(Some(ObjectPayload::SeqnoList(missing))) = &msg.payload else { return };
        self.tcp.remember_physical(requester.clone(), sender_physical).await;
        let copies: Vec<Message> = {
            let st = self.state.lock();
            let Some(entry) = st.send_conns.get(&requester) else { return };
            missing.to_vec().into_iter().filter_map(|sq| entry.sent.get(sq).map(|m| Message::clone(m))).collect()
        };
        let Some(physical) = self.tcp.physical_for(&requester).await else { return };
        for mut copy in copies {
            copy.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
            let _ = self.tcp.send_wire(Some(&physical), &copy).await;
        }
    }

    /// `UNICAST3.handleResendingOfFirstMessage`, `UNICAST3.java:1027-1052`: resend our oldest
    /// buffered message for this peer, with `first` forced back on.
    async fn handle_send_first_seqno(&self, sender_physical: Address, requester: Address) {
        self.tcp.remember_physical(requester.clone(), sender_physical).await;
        let candidate = {
            let st = self.state.lock();
            let Some(entry) = st.send_conns.get(&requester) else { return };
            entry.sent.get(entry.sent.low() + 1).cloned()
        };
        let Some(mut msg) = candidate.map(Arc::unwrap_or_clone) else { return };
        if let Some(HeaderValue::Unicast(h)) = msg.get_header(PROT_ID_UNICAST3) {
            let mut nh = h.clone();
            nh.first = true;
            msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(nh));
        }
        let Some(physical) = self.tcp.physical_for(&requester).await else { return };
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    async fn send_request_for_first_seqno(&self, sender: &Address) {
        let Some(physical) = self.tcp.physical_for(sender).await else { return };
        let mut msg = Message::empty(Some(sender.clone()));
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_NO_FC);
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
        msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_send_first_seqno_header(0)));
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    async fn send_ack(&self, dest: &Address, seqno: i64, conn_id: i16) {
        let Some(physical) = self.tcp.physical_for(dest).await else { return };
        let mut msg = Message::empty(Some(dest.clone()));
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_NO_FC);
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
        msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_ack_header(seqno, conn_id, 0)));
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    async fn send_xmit_req(&self, sender: &Address, list: SeqnoList) {
        let Some(physical) = self.tcp.physical_for(sender).await else { return };
        let mut msg = Message::object(Some(sender.clone()), ObjectPayload::SeqnoList(list));
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_NO_FC);
        msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_xmit_req_header()));
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    /// Same one-round debounce as `Nakack2::trigger_xmit` (`triggerXmit`, `UNICAST3.java:1275-1315`
    /// has the equivalent logic for recv windows — this port shares the exact algorithm with
    /// NAKACK2's since both are "per-Table missing-seqno scan with a one-round debounce").
    /// One round of the retransmit task on the receiving side: what to ask each sender for.
    async fn xmit_requests(&self) -> Vec<(Address, SeqnoList)> {
        let mut st = self.state.lock();
        let mut out = Vec::new();
        let peers: Vec<Address> = st.recv_conns.keys().cloned().collect();
        for peer in peers {
            let (num_missing, missing, highest_deliverable) = {
                let conn = st.recv_conns.get(&peer).unwrap();
                (conn.table.num_missing(), conn.table.missing(request_size(self.config.max_xmit_req_size)), conn.table.highest_deliverable())
            };
            // What was dropped as too far ahead is no gap yet, so it is asked for apart from the gaps.
            if let Some((from, to)) = st.recv_conns.get_mut(&peer).unwrap().table.request_beyond(self.config.max_xmit_req_size) {
                let mut list = SeqnoList::new(to.wrapping_sub(from) as usize + 1, from);
                list.add_range(from, to);
                out.push((peer.clone(), list));
            }
            if num_missing <= 0 {
                st.xmit_task_map.remove(&peer);
                continue;
            }
            let Some(mut missing) = missing else { continue };
            let highest = missing.last();
            match st.xmit_task_map.get(&peer).copied() {
                None => {
                    if let Some(h) = highest {
                        st.xmit_task_map.insert(peer.clone(), h);
                    }
                }
                Some(prev_seqno) => {
                    missing.remove_higher_than(prev_seqno);
                    if let Some(h) = highest
                        && h > prev_seqno
                    {
                        st.xmit_task_map.insert(peer.clone(), h);
                    }
                    if !missing.is_empty() {
                        if let Some(first) = missing.first()
                            && first < highest_deliverable + 1
                        {
                            missing.remove_lower_than(highest_deliverable + 1);
                        }
                        if !missing.is_empty() {
                            out.push((peer.clone(), missing));
                        }
                    }
                }
            }
        }
        out
    }

    async fn trigger_xmit(&self) {
        self.send_pending_acks().await;
        if !self.config.xmits_enabled {
            return;
        }
        let requests = self.xmit_requests().await;
        for (peer, missing) in requests {
            self.send_xmit_req(&peer, missing).await;
        }

        // `UNICAST3.triggerXmit`, `UNICAST3.java:1318-1337`: "resend sent messages until ack'ed".
        // Sender side: only the *highest sent* message, and only if highest acked < highest sent
        // and neither moved since the previous run (the receiver acks the highest it has, so
        // resending that one is enough to make it ack, or to ask for a first seqno).
        let resends: Vec<(Address, Arc<Message>)> = {
            let mut st = self.state.lock();
            let mut out = Vec::new();
            for (dest, entry) in st.send_conns.iter_mut() {
                let highest_acked = entry.sent.highest_delivered();
                let highest_sent = entry.sent.highest_received();
                if highest_acked < highest_sent && entry.watermark == (highest_acked, highest_sent) {
                    if let Some(m) = entry.sent.get(highest_sent) {
                        out.push((dest.clone(), m.clone()));
                    }
                } else {
                    entry.watermark = (highest_acked, highest_sent);
                }
            }
            out
        };
        for (dest, msg) in resends {
            let Some(physical) = self.tcp.physical_for(&dest).await else { continue };
            let _ = self.tcp.send_wire(Some(&physical), &msg).await;
        }
    }

    /// `UNICAST3.closeReceiveConnection`, `UNICAST3.java:723-727`: marks the receive connection
    /// `Closing` (it is only removed once `conn_close_timeout` passes without activity).
    pub async fn close_receive_connection(&self, mbr: &Address) {
        if let Some(e) = self.state.lock().recv_conns.get_mut(mbr) {
            e.state = ConnState::Closing;
            e.touch();
        }
    }

    /// `UNICAST3.closeSendConnection`, `UNICAST3.java:717-721`.
    pub async fn close_send_connection(&self, mbr: &Address) {
        if let Some(e) = self.state.lock().send_conns.get_mut(mbr) {
            e.state = ConnState::Closing;
            e.touch();
        }
    }

    /// `UNICAST3.removeSendConnection`: forgets the send connection and what it holds unacknowledged, and tells a
    /// member of the view with `CLOSE`.
    pub async fn remove_send_connection(&self, mbr: &Address) {
        let removed = {
            let mut st = self.state.lock();
            st.send_conns.remove(mbr).filter(|_| st.members.contains(mbr)).map(|e| e.conn_id)
        };
        if let Some(conn_id) = removed {
            self.send_close(mbr, conn_id).await;
        }
    }

    /// `UNICAST3.removeReceiveConnection`: sends the pending acks, then forgets the receive connection.
    pub async fn remove_receive_connection(&self, mbr: &Address) {
        self.send_pending_acks().await;
        self.state.lock().recv_conns.remove(mbr);
    }

    /// `UNICAST3.removeAllConnections`: forgets every connection, telling nobody.
    pub async fn remove_all_connections(&self) {
        let mut st = self.state.lock();
        st.send_conns.clear();
        st.recv_conns.clear();
    }

    /// `UNICAST3.hasSendConnectionTo`: whether there is an open send connection to `dest`.
    pub async fn has_send_connection_to(&self, dest: &Address) -> bool {
        self.state.lock().send_conns.get(dest).is_some_and(|e| e.state == ConnState::Open)
    }

    /// `UNICAST3.getNumUnackedMessages`: the messages sent and not yet acknowledged, over all connections.
    pub async fn num_unacked_messages(&self) -> usize {
        self.state.lock().send_conns.values().map(|e| e.sent.size()).sum()
    }

    /// `UNICAST3.stopRetransmitTask`: nothing is acknowledged late, retransmitted or expired until
    /// [`start_retransmit_task`](Self::start_retransmit_task).
    pub fn stop_retransmit_task(&self) {
        self.xmit_stopped.store(true, Ordering::Relaxed);
    }

    /// `UNICAST3.startRetransmitTask`: a stopped task runs at once, then every `xmit_interval`.
    pub fn start_retransmit_task(&self) {
        if self.xmit_stopped.swap(false, Ordering::Relaxed) {
            self.xmit_started.notify_one();
        }
    }

    /// `UNICAST3.getNumReceiveConnections`, `UNICAST3.java:187`.
    pub async fn num_receive_connections(&self) -> usize {
        self.state.lock().recv_conns.len()
    }

    /// `UNICAST3.getNumSendConnections`.
    pub async fn num_send_connections(&self) -> usize {
        self.state.lock().send_conns.len()
    }

    async fn send_close(&self, dest: &Address, conn_id: i16) {
        let Some(physical) = self.tcp.physical_for(dest).await else { return };
        let mut msg = Message::empty(Some(dest.clone()));
        msg.src = Some(self.local_logical.clone());
        msg.set_flag(message::FLAG_NO_FC);
        msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_close_header(conn_id)));
        let _ = self.tcp.send_wire(Some(&physical), &msg).await;
    }

    /// `UNICAST3.closeIdleConnections`, `UNICAST3.java:1183-1207`: an `Open` connection idle for at
    /// least `conn_expiry_timeout` moves to `Closing`.
    async fn close_idle_connections(&self) {
        if self.config.conn_expiry_timeout.is_zero() {
            return;
        }
        let mut st = self.state.lock();
        let timeout = self.config.conn_expiry_timeout;
        for entry in st.send_conns.values_mut() {
            if entry.state == ConnState::Open && entry.idle_for() >= timeout {
                entry.state = ConnState::Closing;
                entry.touch();
            }
        }
        for entry in st.recv_conns.values_mut() {
            if entry.state == ConnState::Open && entry.last_update.elapsed() >= timeout {
                entry.state = ConnState::Closing;
                entry.touch();
            }
        }
    }

    /// `UNICAST3.removeExpiredConnections`, `UNICAST3.java:1213-1244`: a non-`Open` connection idle
    /// for at least `conn_close_timeout` is removed; a removed send connection to a peer still in
    /// the current view gets a `CLOSE` sent to it (`removeSendConnection`, `UNICAST3.java:728-734`).
    async fn remove_expired_connections(&self) {
        if self.config.conn_close_timeout.is_zero() {
            return;
        }
        let timeout = self.config.conn_close_timeout;
        let (expired_send, expired_recv, members): (Vec<(Address, i16)>, Vec<Address>, Vec<Address>) = {
            let st = self.state.lock();
            let expired_send = st
                .send_conns
                .iter()
                .filter(|(_, e)| e.state != ConnState::Open && e.last_update.elapsed() >= timeout)
                .map(|(a, e)| (a.clone(), e.conn_id))
                .collect();
            let expired_recv =
                st.recv_conns.iter().filter(|(_, e)| e.state != ConnState::Open && e.last_update.elapsed() >= timeout).map(|(a, _)| a.clone()).collect();
            (expired_send, expired_recv, st.members.clone())
        };
        if expired_send.is_empty() && expired_recv.is_empty() {
            return;
        }
        {
            let mut st = self.state.lock();
            for (a, _) in &expired_send {
                st.send_conns.remove(a);
            }
            for a in &expired_recv {
                st.recv_conns.remove(a);
            }
        }
        for (a, conn_id) in expired_send {
            if members.contains(&a) {
                self.send_close(&a, conn_id).await;
            }
        }
    }
}

/// `getReceiverEntry` and `addMessage`: puts one `DATA` into its connection's window.
#[allow(clippy::too_many_arguments)]
fn add_data(
    st: &mut State, touched: &mut Touched, from: Address, seqno: i64, conn_id: i16, first: bool, msg: Message,
) {
    let Some(sender) = &msg.src else { return };
    let known = st.recv_conns.get(sender).map(|c| c.conn_id);
    if known != Some(conn_id) {
        if !first {
            if !touched.unknown.contains(sender) {
                touched.unknown.push(sender.clone());
            }
            st.msg_cache.add(sender.clone(), msg);
            return;
        }
        // a fresh (or freshly restarted) connection always wins, even over an existing different conn_id
        if known.is_some() {
            deliver(st, sender, &from);
        }
        st.recv_conns.insert(sender.clone(), RecvConn::new(conn_id, Table::new(seqno.wrapping_sub(1))));
    }
    let Some(conn) = st.recv_conns.get_mut(sender) else { return };
    if touched.peers.last().is_none_or(|(peer, physical)| peer != sender || *physical != from) {
        touched.peers.push((sender.clone(), from.clone()));
    }
    // `addQueuedMessages`: what waited for this connection goes in before the message that found it
    if !st.msg_cache.is_empty()
        && let Some(queued) = st.msg_cache.drain(sender)
    {
        for queued in queued {
            if let Some(HeaderValue::Unicast(h)) = queued.get_header(PROT_ID_UNICAST3)
                && h.conn_id == conn_id
            {
                let seqno = h.seqno;
                add_message(conn, &mut st.ready, from.clone(), seqno, queued);
            }
        }
    }
    if msg.is_flag_set(message::FLAG_OOB) {
        conn.pass.oob += 1;
    } else {
        if conn.pass.oob > 0 && conn.pass.after_oob.is_none() {
            conn.pass.after_oob = Some(conn.table.highest_deliverable());
        }
        conn.pass.regular += 1;
    }
    add_message(conn, &mut st.ready, from, seqno, msg);
}

/// `UNICAST3.addMessage`. An OOB message is stored as `DUMMY_OOB_MSG` and, when added, passed up at once, ahead of any
/// gap before it (JGRP-377); `removeAndDeliver`'s filter drops the dummy later.
fn add_message(conn: &mut RecvConn, ready: &mut Vec<(Address, Message)>, from: Address, seqno: i64, msg: Message) {
    if !conn.table.admit(seqno) {
        return;
    }
    if !msg.is_flag_set(message::FLAG_OOB) {
        if conn.table.pass(seqno) {
            ready.push((from, msg));
        } else {
            conn.table.add(seqno, msg);
        }
    } else if conn.table.add(seqno, Message::dummy_oob()) {
        ready.push((from, msg));
    }
}

/// `UNICAST3.removeAndDeliver`. `from` is the physical sender, which the stack passes on with a message.
fn deliver(st: &mut State, peer: &Address, from: &Address) {
    let Some(conn) = st.recv_conns.get_mut(peer) else { return };
    let drained = conn.table.remove_many(true, 0, Some(&Message::is_deliverable_on_removal));
    st.ready.extend(drained.into_iter().map(|m| (from.clone(), m)));
}

/// `UNICAST3.handleAckReceived`, `UNICAST3.java:1054-1069`: an ack for a stale `conn_id` is
/// discarded, matching upstream.
fn handle_ack(st: &mut State, sender: &Address, seqno: i64, conn_id: i16) {
    if let Some(entry) = st.send_conns.get_mut(sender)
        && entry.conn_id == conn_id
    {
        entry.sent.purge(seqno, true);
    }
}

impl ViewListener for Unicast3 {
    /// `UNICAST3.down(Event.VIEW_CHANGE)`, `UNICAST3.java:610-637`: close (`-> Closing`) every
    /// connection to an address no longer a view member, reopen (`-> Open`) any `Closing`
    /// connection to a current member (a member that left and rejoined before its connection was
    /// actually removed), and prune `xmit_task_map` to current members.
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut st = self.state.lock();
            st.members = members.to_vec();

            let mut non_members: Vec<Address> = st.send_conns.keys().cloned().collect();
            for k in st.recv_conns.keys() {
                if !non_members.contains(k) {
                    non_members.push(k.clone());
                }
            }
            non_members.retain(|a| !members.contains(a));
            for mbr in &non_members {
                if let Some(e) = st.send_conns.get_mut(mbr) {
                    e.state = ConnState::Closing;
                    e.touch();
                }
                if let Some(e) = st.recv_conns.get_mut(mbr) {
                    e.state = ConnState::Closing;
                    e.touch();
                }
            }
            for mbr in members {
                if let Some(e) = st.send_conns.get_mut(mbr)
                {
                    e.non_member_until = None;
                    if e.state == ConnState::Closing {
                        e.state = ConnState::Open;
                        e.touch();
                    }
                }
                if let Some(e) = st.recv_conns.get_mut(mbr)
                    && e.state == ConnState::Closing
                {
                    e.state = ConnState::Open;
                    e.touch();
                }
            }
            st.xmit_task_map.retain(|k, _| members.contains(k));
            // JGroups keeps these until it stops; those of a member that left would never be used
            st.msg_cache.retain(|sender| members.contains(sender));
            st.last_sync_sent.remove_expired_elements();
        })
    }
}

impl Protocol for Unicast3 {
    fn passes_down(&self, msg: &Message) -> bool {
        msg.dest.is_none()
    }

    fn down_now(&self, msg: &mut Arc<Message>) -> bool {
        self.number(msg);
        true
    }

    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        Box::pin(async move { self.handle_down(msg).await })
    }

    fn up_message<'a>(&'a self, sender_physical: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move { self.up_pass([(sender_physical, msg)]).await.pop() })
    }

    fn up_all<'a>(&'a self, messages: Vec<(Address, Message)>) -> BoxFuture<'a, Vec<(Address, Message)>> {
        Box::pin(self.up_pass(messages))
    }

    /// `UNICAST3.stop`: what was received and not yet acknowledged is acknowledged while the transport still sends.
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.send_pending_acks().await;
            self.state.lock().msg_cache.clear();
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
        unicast3: Arc<Unicast3>,
        tcp: Arc<Tcp>,
        up_rx: tokio::sync::mpsc::UnboundedReceiver<crate::transport::tcp::server::Received>,
    }

    impl Node {
        /// Takes up what the next frame has, and returns how many messages that was.
        async fn recv_one(&mut self) -> i64 {
            let (sender_physical, bytes) = self.up_rx.recv().await.expect("socket closed");
            let messages = self.tcp.decode_received_all(sender_physical, &bytes);
            let count = messages.len() as i64;
            for (sender_physical, msg) in messages {
                let up = self.unicast3.up_message(sender_physical, msg).await;
                assert!(up.is_none(), "UNICAST3 always consumes its own frames");
            }
            count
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
        let cfg = Unicast3Config { xmit_interval: Duration::from_millis(30), ..Default::default() };
        let ua = Arc::new(Unicast3::new(addr_a, tcp_a.clone(), cfg.clone()));
        let ub = Arc::new(Unicast3::new(addr_b, tcp_b.clone(), cfg));
        (Node { unicast3: ua, tcp: tcp_a, up_rx: rx_a }, Node { unicast3: ub, tcp: tcp_b, up_rx: rx_b })
    }

    // UnicastUnitTest: the first DATA on a connection carries first=true and conn_id 0; a second
    // message to the same peer keeps the conn_id and clears `first`.
    #[tokio::test]
    async fn first_message_to_a_peer_is_marked_first() {
        let (a, _b) = new_pair().await;
        let peer = Address::random_uuid();
        let m1 = a.unicast3.handle_down(Message::bytes(Some(peer.clone()), b"1".to_vec())).await.unwrap();
        let HeaderValue::Unicast(h1) = m1.get_header(PROT_ID_UNICAST3).unwrap() else { panic!() };
        assert!(h1.first);
        assert_eq!(h1.seqno, 1);

        let m2 = a.unicast3.handle_down(Message::bytes(Some(peer), b"2".to_vec())).await.unwrap();
        let HeaderValue::Unicast(h2) = m2.get_header(PROT_ID_UNICAST3).unwrap() else { panic!() };
        assert!(!h2.first);
        assert_eq!(h2.seqno, 2);
        assert_eq!(h2.conn_id, h1.conn_id);
    }

    // UNICAST_* family, in-order case.
    #[tokio::test]
    async fn in_order_unicast_messages_are_delivered_in_order() {
        let (a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        for payload in [b"x".to_vec(), b"y".to_vec()] {
            let msg = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), payload)).await.unwrap();
            let up = b.unicast3.up_message(sender.clone(), msg).await;
            assert!(up.is_none());
        }
        let delivered = b.unicast3.drain_ready().await;
        assert_eq!(delivered.len(), 2);
        let bodies: Vec<_> = delivered
            .iter()
            .map(|(_, m)| match &m.payload {
                Payload::Bytes { array: Some(b), .. } => b.clone(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(bodies, vec![b"x".to_vec(), b"y".to_vec()]);
    }

    // Gap buffering *within an already-established connection* (once a connection exists, a later
    // out-of-order seqno buffers in its `Table` exactly like NAKACK2's equivalent test — it's only
    // the very first, connection-establishing message that has the stricter "must be `first`" gate,
    // covered separately by `conn_id_mismatch_without_first_triggers_send_first_seqno` below).
    #[tokio::test]
    async fn out_of_order_unicast_buffers_until_the_gap_fills_once_connected() {
        let (a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let m1 = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"1".to_vec())).await.unwrap();
        let m2 = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"2".to_vec())).await.unwrap();
        let m3 = a.unicast3.handle_down(Message::bytes(Some(peer_b), b"3".to_vec())).await.unwrap();

        b.unicast3.up_message(sender.clone(), m1).await; // establishes the connection
        assert_eq!(b.unicast3.drain_ready().await.len(), 1);

        b.unicast3.up_message(sender.clone(), m3).await; // arrives ahead of #2: buffered, not delivered
        assert!(b.unicast3.drain_ready().await.is_empty());

        b.unicast3.up_message(sender, m2).await; // fills the gap: both #2 and #3 become deliverable
        assert_eq!(b.unicast3.drain_ready().await.len(), 2);
    }

    // `addMessage`'s OOB branch (JGRP-377): an OOB unicast behind a gap is passed up at once and only once; filling
    // the gap delivers the regular messages only.
    #[tokio::test]
    async fn oob_unicast_behind_a_gap_is_delivered_at_once_and_only_once() {
        let (a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let m1 = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"1".to_vec())).await.unwrap();
        let m2 = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"2".to_vec())).await.unwrap();
        let mut oob = Message::bytes(Some(peer_b), b"3".to_vec());
        oob.set_flag(message::FLAG_OOB);
        let m3 = a.unicast3.handle_down(oob).await.unwrap();
        let body = |m: &Message| match &m.payload {
            Payload::Bytes { array: Some(b), .. } => b.clone(),
            _ => unreachable!(),
        };

        b.unicast3.up_message(sender.clone(), m1).await;
        assert_eq!(b.unicast3.drain_ready().await.len(), 1);
        b.unicast3.up_message(sender.clone(), m3.clone()).await;
        let oob: Vec<_> = b.unicast3.drain_ready().await.iter().map(|(_, m)| body(m)).collect();
        assert_eq!(oob, vec![b"3".to_vec()]);
        b.unicast3.up_message(sender.clone(), m3).await; // duplicate
        assert!(b.unicast3.drain_ready().await.is_empty());
        b.unicast3.up_message(sender, m2).await;
        let rest: Vec<_> = b.unicast3.drain_ready().await.iter().map(|(_, m)| body(m)).collect();
        assert_eq!(rest, vec![b"2".to_vec()]);
    }

    // XMIT_REQ/XMIT_RSP round trip over real sockets, same shape as NAKACK2's test: B never gets
    // A's first message directly, asks for it, A resends the exact DATA frame from its sent table.
    #[tokio::test]
    async fn xmit_req_recovers_a_dropped_unicast_message() {
        let (mut a, mut b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let msg = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"only".to_vec())).await.unwrap();
        assert!(matches!(msg.get_header(PROT_ID_UNICAST3), Some(HeaderValue::Unicast(h)) if h.seqno == 1));
        // (simulated loss: `msg` never reaches B)

        let mut missing = SeqnoList::new(1, 1);
        missing.add(1);
        b.unicast3.send_xmit_req(&a.unicast3.local_logical.clone(), missing).await;

        a.recv_one().await; // A answers with the original DATA frame, unchanged
        b.recv_one().await; // B accepts it (first=true) and delivers

        let delivered = b.unicast3.drain_ready().await;
        assert_eq!(delivered.len(), 1);
        match &delivered[0].1.payload {
            Payload::Bytes { array: Some(body), .. } => assert_eq!(body, b"only"),
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    // ACK-driven GC: once B acks up to seqno N, A's sent table is purged up to and including N.
    #[tokio::test]
    async fn ack_purges_the_senders_sent_table() {
        let (mut a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let msg = a.unicast3.handle_down(Message::bytes(Some(peer_b), b"only".to_vec())).await.unwrap();
        b.unicast3.up_message(sender, msg).await;
        assert_eq!(b.unicast3.drain_ready().await.len(), 1);
        b.unicast3.tick().await; // fewer than `ack_threshold`: the tick sends the ACK

        a.recv_one().await; // A processes the ACK
        let st = a.unicast3.state.lock();
        let entry = st.send_conns.values().next().unwrap();
        assert_eq!(entry.sent.low(), 1);
    }

    // SEND_FIRST_SEQNO: a non-first DATA for an unknown conn_id is dropped and triggers a request
    // for A to resend its first message; once that arrives (with first forced back on), B accepts
    // the whole connection from there.
    #[tokio::test]
    async fn conn_id_mismatch_without_first_triggers_send_first_seqno() {
        let (mut a, mut b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let _m1 = a.unicast3.handle_down(Message::bytes(Some(peer_b.clone()), b"1".to_vec())).await.unwrap(); // dropped
        let m2 = a.unicast3.handle_down(Message::bytes(Some(peer_b), b"2".to_vec())).await.unwrap();

        let up = b.unicast3.up_message(sender, m2).await;
        assert!(up.is_none());
        assert!(b.unicast3.drain_ready().await.is_empty()); // nothing accepted yet: no known connection

        a.recv_one().await; // A receives SEND_FIRST_SEQNO, resends #1 with first=true
        b.recv_one().await; // B accepts #1

        // #2 waited for the connection, so both are deliverable
        let delivered = b.unicast3.drain_ready().await;
        assert_eq!(delivered.len(), 2);
        match &delivered[0].1.payload {
            Payload::Bytes { array: Some(body), .. } => assert_eq!(body, b"1"),
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    // ============================== Connection lifecycle ==============================

    // UNICAST3.java:610-637's VIEW_CHANGE handler: a connection to an address no longer in the view
    // closes; a Closing connection to a current (rejoining) member reopens.
    #[tokio::test]
    async fn view_change_closes_non_member_connections_and_reopens_rejoining_members() {
        let (a, _b) = new_pair().await;
        let peer = Address::random_uuid();
        let _m = a.unicast3.handle_down(Message::bytes(Some(peer.clone()), b"x".to_vec())).await.unwrap();
        {
            let st = a.unicast3.state.lock();
            assert_eq!(st.send_conns.get(&peer).unwrap().state, ConnState::Open);
        }

        // `peer` leaves the view: its send connection closes.
        a.unicast3.on_view_change(std::slice::from_ref(&a.unicast3.local_logical)).await;
        {
            let st = a.unicast3.state.lock();
            assert_eq!(st.send_conns.get(&peer).unwrap().state, ConnState::Closing);
        }

        // `peer` rejoins: the Closing connection reopens rather than staying closed.
        a.unicast3.on_view_change(&[a.unicast3.local_logical.clone(), peer.clone()]).await;
        {
            let st = a.unicast3.state.lock();
            assert_eq!(st.send_conns.get(&peer).unwrap().state, ConnState::Open);
        }
    }

    // UNICAST3.closeIdleConnections: an Open connection idle for at least conn_expiry_timeout moves
    // to Closing.
    #[tokio::test]
    async fn idle_open_connection_closes_after_conn_expiry_timeout() {
        let cfg_xml = r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/></config>"#;
        let protocols: StackConfig = crate::conf::parse(cfg_xml).unwrap();
        let tcp_cfg = TcpConfig::from_protocol_config(protocols.iter().find(|p| p.short_name() == "TCP").unwrap()).unwrap();
        let (tcp_a, _rx_a) = Tcp::bind(&tcp_cfg).await.unwrap();
        let cfg = Unicast3Config { conn_expiry_timeout: Duration::from_millis(20), conn_close_timeout: Duration::ZERO, ..Default::default() };
        let a = Unicast3::new(Address::random_uuid(), Arc::new(tcp_a), cfg);
        let peer = Address::random_uuid();
        let _m = a.handle_down(Message::bytes(Some(peer.clone()), b"x".to_vec())).await.unwrap();

        a.close_idle_connections().await; // not idle yet: freshly created
        {
            let st = a.state.lock();
            assert_eq!(st.send_conns.get(&peer).unwrap().state, ConnState::Open);
        }

        tokio::time::sleep(Duration::from_millis(40)).await;
        a.close_idle_connections().await;
        let st = a.state.lock();
        assert_eq!(st.send_conns.get(&peer).unwrap().state, ConnState::Closing);
    }

    // `Entry.update()` in `UNICAST3.down` and `handleDataReceived`: what goes over a connection keeps it open, and opens
    // one that was closing.
    #[tokio::test]
    async fn data_keeps_a_connection_open_and_opens_a_closing_one() {
        let expiry = Duration::from_millis(1200);
        let config = Unicast3Config { conn_expiry_timeout: expiry, conn_close_timeout: expiry, ..Default::default() };
        let (mut a, mut b) = new_pair().await;
        for node in [&mut a, &mut b] {
            node.unicast3 = Arc::new(Unicast3::new(node.unicast3.local_logical.clone(), node.tcp.clone(), config.clone()));
        }
        let (from, to) = (a.unicast3.local_logical.clone(), b.unicast3.local_logical.clone());
        let states = |a: &Node, b: &Node| {
            (a.unicast3.state.lock().send_conns[&to].state, b.unicast3.state.lock().recv_conns[&from].state)
        };
        let send = async |a: &Node, b: &Node| {
            let msg = a.unicast3.handle_down(Message::bytes(Some(to.clone()), b"x".to_vec())).await.unwrap();
            b.unicast3.up_message(a.tcp.local_address().clone(), msg).await;
        };
        let run = async |a: &Node, b: &Node| {
            for node in [a, b] {
                node.unicast3.close_idle_connections().await;
                node.unicast3.remove_expired_connections().await;
            }
        };
        send(&a, &b).await;
        tokio::time::sleep(expiry / 3 * 2).await;
        send(&a, &b).await;
        tokio::time::sleep(expiry / 3 * 2).await;
        run(&a, &b).await;
        assert_eq!(states(&a, &b), (ConnState::Open, ConnState::Open));

        tokio::time::sleep(expiry * 2).await;
        run(&a, &b).await;
        assert_eq!(states(&a, &b), (ConnState::Closing, ConnState::Closing));
        send(&a, &b).await;
        assert_eq!(states(&a, &b), (ConnState::Open, ConnState::Open));
        run(&a, &b).await;
        assert_eq!(states(&a, &b), (ConnState::Open, ConnState::Open));
        assert_eq!(b.unicast3.drain_ready().await.len(), 3);
    }

    // UNICAST3.removeExpiredConnections: a Closing connection idle for at least conn_close_timeout
    // is removed, and CLOSE is sent to the peer if it's still a view member.
    #[tokio::test]
    async fn closing_connection_is_removed_and_close_sent_to_a_view_member() {
        let cfg_xml = r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/></config>"#;
        let protocols: StackConfig = crate::conf::parse(cfg_xml).unwrap();
        let tcp_cfg = TcpConfig::from_protocol_config(protocols.iter().find(|p| p.short_name() == "TCP").unwrap()).unwrap();
        let (tcp_a, _rx_a) = Tcp::bind(&tcp_cfg).await.unwrap();
        let (tcp_b, mut rx_b) = Tcp::bind(&tcp_cfg).await.unwrap();
        let addr_a = Address::random_uuid();
        let addr_b = Address::random_uuid();
        tcp_a.remember_physical(addr_b.clone(), tcp_b.local_address().clone()).await;

        let cfg = Unicast3Config { conn_close_timeout: Duration::from_millis(20), conn_expiry_timeout: Duration::ZERO, ..Default::default() };
        let a = Unicast3::new(addr_a.clone(), Arc::new(tcp_a), cfg);
        a.on_view_change(&[addr_a.clone(), addr_b.clone()]).await; // B is a view member
        let _m = a.handle_down(Message::bytes(Some(addr_b.clone()), b"x".to_vec())).await.unwrap();

        // Force straight to Closing (bypassing the idle wait, which is a separate concern already
        // covered by `idle_open_connection_closes_after_conn_expiry_timeout`) and backdate its
        // clock so `remove_expired_connections` sees it as already past `conn_close_timeout`.
        {
            let mut st = a.state.lock();
            let entry = st.send_conns.get_mut(&addr_b).unwrap();
            entry.state = ConnState::Closing;
            entry.last_update = tokio::time::Instant::now() - Duration::from_millis(50);
        }

        a.remove_expired_connections().await;
        {
            let st = a.state.lock();
            assert!(!st.send_conns.contains_key(&addr_b), "the expired connection should be removed");
        }

        // B should have received CLOSE for the now-removed connection.
        let (sender_physical, bytes) = rx_b.recv().await.expect("socket closed");
        let (sender_physical, msg) = tcp_b.decode_received(sender_physical, &bytes).unwrap();
        let b_unicast3 = Unicast3::new(addr_b.clone(), Arc::new(tcp_b), Unicast3Config::default());
        // Establish B's receive connection for A first (as a real peer would already have one from
        // earlier DATA), then prove CLOSE tears it down.
        {
            let mut st = b_unicast3.state.lock();
            st.recv_conns.insert(addr_a.clone(), RecvConn::new(0, Table::new(0)));
        }
        let up = b_unicast3.up_message(sender_physical, msg).await;
        assert!(up.is_none());
        let st = b_unicast3.state.lock();
        assert!(!st.recv_conns.contains_key(&addr_a), "B's receive connection for A should be gone after CLOSE");
    }

    // Receiving CLOSE removes the matching receive connection (UNICAST3.java:478-486).
    #[tokio::test]
    async fn receiving_close_removes_the_matching_receive_connection() {
        let (a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let msg = a.unicast3.handle_down(Message::bytes(Some(peer_b), b"x".to_vec())).await.unwrap();
        let HeaderValue::Unicast(hdr) = msg.get_header(PROT_ID_UNICAST3).unwrap() else { panic!() };
        let conn_id = hdr.conn_id;

        let up = b.unicast3.up_message(sender.clone(), msg).await;
        assert!(up.is_none());
        {
            let st = b.unicast3.state.lock();
            assert!(st.recv_conns.contains_key(&a.unicast3.local_logical));
        }

        let mut close_msg = Message::empty(Some(b.unicast3.local_logical.clone()));
        close_msg.src = Some(a.unicast3.local_logical.clone());
        close_msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_close_header(conn_id)));
        let up = b.unicast3.up_message(sender, close_msg).await;
        assert!(up.is_none());

        let st = b.unicast3.state.lock();
        assert!(!st.recv_conns.contains_key(&a.unicast3.local_logical), "CLOSE should remove the matching receive connection");
    }

    // A CLOSE naming a stale (already-superseded) conn_id is ignored, matching upstream's
    // `entry.connId() == hdr.conn_id` guard.
    #[tokio::test]
    async fn receiving_close_for_a_stale_conn_id_is_ignored() {
        let (a, b) = new_pair().await;
        let peer_b = b.unicast3.local_logical.clone();
        let sender = a.tcp.local_address().clone();
        let msg = a.unicast3.handle_down(Message::bytes(Some(peer_b), b"x".to_vec())).await.unwrap();
        b.unicast3.up_message(sender.clone(), msg).await;

        let mut close_msg = Message::empty(Some(b.unicast3.local_logical.clone()));
        close_msg.src = Some(a.unicast3.local_logical.clone());
        close_msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_close_header(999))); // wrong conn_id
        b.unicast3.up_message(sender, close_msg).await;

        let st = b.unicast3.state.lock();
        assert!(st.recv_conns.contains_key(&a.unicast3.local_logical), "a CLOSE for a stale conn_id must not remove the current connection");
    }

    // ---- UNICAST3_Test#testDuplicateMessageDelivery (upstream/tests/junit-functional/org/jgroups/protocols/UNICAST3_Test.java:55) ----
    // Upstream splices a `DropUnicastAck` protocol under B's UNICAST3 that rewrites the ACK for seqno 499 to 498
    // and then discards everything it receives. Here ACKs go straight to the transport (not down a chain), so the
    // same effect is produced by rewriting the ACK frame as A's side of the test feeds it to A's UNICAST3 and by
    // not feeding B anything but the retransmission. Then: B closes (not removes) its receive window for A,
    // A's retransmit tick resends the highest sent message (the sender-side half of `triggerXmit`,
    // `UNICAST3.java:1318-1337`), and B must recognise 499 as a duplicate and deliver nothing more.
    #[tokio::test]
    async fn closing_the_receive_window_does_not_cause_duplicate_delivery_of_an_unacked_message() {
        const N: i64 = 499;
        let (mut a, mut b) = new_pair().await;
        let addr_a = a.unicast3.local_logical.clone();
        let addr_b = b.unicast3.local_logical.clone();
        let b_physical = b.tcp.local_address().clone();

        for i in 1..=N {
            let msg = a.unicast3.handle_down(Message::bytes(Some(addr_b.clone()), vec![(i % 251) as u8])).await.unwrap();
            a.tcp.send_wire(Some(&b_physical), &msg).await.unwrap();
        }
        let mut received = 0;
        while received < N {
            received += b.recv_one().await;
        }
        let mut delivered = b.unicast3.drain_ready().await.len() as i64;
        assert_eq!(delivered, N, "B delivers all {N} messages from A");

        // B acks at its next tick; A sees the ACK for 499 rewritten to 498 (DropUnicastAck).
        b.unicast3.tick().await;
        {
            let (sender_physical, bytes) = a.up_rx.recv().await.expect("socket closed");
            let (sender_physical, mut msg) = a.tcp.decode_received(sender_physical, &bytes).unwrap();
            if let Some(HeaderValue::Unicast(h)) = msg.get_header(PROT_ID_UNICAST3)
                && h.kind == crate::wire::header::UNICAST_ACK
                && h.seqno == N
            {
                let mut nh = h.clone();
                nh.seqno = N - 1;
                msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(nh));
            }
            assert!(a.unicast3.up_message(sender_physical, msg).await.is_none());
        }
        {
            let st = a.unicast3.state.lock();
            let sent = &st.send_conns.get(&addr_b).unwrap().sent;
            assert_eq!((sent.highest_delivered(), sent.highest_received()), (N - 1, N), "A never saw the ACK for {N}");
        }

        // "remove A's receive window in B": closeReceiveConnection only marks it CLOSING.
        b.unicast3.close_receive_connection(&addr_a).await;
        assert_eq!(b.unicast3.num_receive_connections().await, 1, "conn_close_timeout is far away: the window stays");

        // A's retransmit tick: the first run records the watermark, the second resends the highest sent.
        a.unicast3.trigger_xmit().await;
        a.unicast3.trigger_xmit().await;
        b.recv_one().await;
        delivered += b.unicast3.drain_ready().await.len() as i64;
        assert_eq!(delivered, N, "the resent {N} is a duplicate and must not be delivered again");
    }

    #[tokio::test]
    async fn the_highest_sent_message_is_resent_only_after_a_full_tick_without_progress() {
        let (a, mut b) = new_pair().await;
        let addr_b = b.unicast3.local_logical.clone();
        let b_physical = b.tcp.local_address().clone();
        let msg = a.unicast3.handle_down(Message::bytes(Some(addr_b.clone()), b"x".to_vec())).await.unwrap();
        a.unicast3.trigger_xmit().await; // records the watermark, resends nothing
        a.unicast3.tcp.send_wire(Some(&b_physical), &msg).await.unwrap(); // stand-in for the original transmission
        b.recv_one().await; // the original arrives
        assert_eq!(b.unicast3.drain_ready().await.len(), 1);
        // The ACK is lost (A's rx is never read). The next tick resends the unchanged highest message.
        a.unicast3.trigger_xmit().await;
        b.recv_one().await;
        assert!(b.unicast3.drain_ready().await.is_empty(), "the resend is a duplicate for B");
    }

    // No JGroups vector: JGroups has no limit and runs out of memory on such a seqno.
    #[tokio::test]
    async fn a_seqno_far_past_the_window_is_not_stored() {
        let (a, _b) = new_pair().await;
        let peer = Address::random_uuid();
        let data = |seqno, first| {
            let mut msg = Message::bytes(Some(Address::random_uuid()), b"x".to_vec());
            msg.src = Some(peer.clone());
            msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(seqno, 1, first)));
            msg
        };
        let from = a.tcp.local_address().clone();
        a.unicast3.up_message(from.clone(), data(1, true)).await;
        for seqno in [1 << 24, 1 << 60, i64::MAX] {
            a.unicast3.up_message(from.clone(), data(seqno, false)).await;
            assert_eq!(a.unicast3.state.lock().recv_conns[&peer].table.highest_received(), 1, "seqno {seqno}");
        }
    }

    #[tokio::test]
    async fn a_connection_opened_at_the_smallest_seqno_does_not_panic() {
        let (a, _b) = new_pair().await;
        let mut msg = Message::bytes(Some(Address::random_uuid()), b"x".to_vec());
        msg.src = Some(Address::random_uuid());
        msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(i64::MIN, 1, true)));
        a.unicast3.up_message(a.tcp.local_address().clone(), msg).await;
    }

    /// Runs `rounds` of `b`'s retransmit task, answering each request from what `a` has sent, as the network would.
    async fn run_rounds(a: &Node, b: &Node, rounds: usize) -> Vec<SeqnoList> {
        let mut requests = Vec::new();
        for _ in 0..rounds {
            for (_, list) in b.unicast3.xmit_requests().await {
                for seqno in list.to_vec() {
                    let stored = a.unicast3.state.lock().send_conns[&b.unicast3.local_logical].sent.get(seqno).cloned().map(Arc::unwrap_or_clone);
                    if let Some(msg) = stored {
                        b.unicast3.up_message(a.tcp.local_address().clone(), msg).await;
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
            .map(|(_, m)| match m.get_header(PROT_ID_UNICAST3) {
                Some(HeaderValue::Unicast(h)) => h.seqno,
                _ => panic!("no UNICAST3 header"),
            })
            .collect()
    }

    /// Delivers the connection's first message, then narrows `b`'s window for `a` to `window` messages.
    async fn narrow_window(a: &Node, b: &Node, window: i64) {
        let first = send(a, b).await;
        b.unicast3.up_message(a.tcp.local_address().clone(), first).await;
        b.unicast3.state.lock().recv_conns.get_mut(&a.unicast3.local_logical).unwrap().table.set_window(window);
    }

    async fn send(a: &Node, b: &Node) -> Message {
        a.unicast3.handle_down(Message::bytes(Some(b.unicast3.local_logical.clone()), Vec::new())).await.unwrap()
    }

    #[tokio::test]
    async fn a_loss_with_more_than_a_window_behind_it_is_recovered() {
        let (a, b) = new_pair().await;
        narrow_window(&a, &b, 8).await;
        let mut sent = Vec::new();
        for _ in 2..=100 {
            sent.push(send(&a, &b).await);
        }
        for msg in sent.iter().skip(1) {
            b.unicast3.up_message(a.tcp.local_address().clone(), msg.clone()).await;
        }
        assert_eq!(b.unicast3.drain_ready().await.len(), 1);

        b.unicast3.up_message(a.tcp.local_address().clone(), sent[0].clone()).await;
        run_rounds(&a, &b, 200).await;

        assert_eq!(seqnos(&b.unicast3.drain_ready().await), (2..=100).collect::<Vec<_>>());
        assert!(run_rounds(&a, &b, 50).await.is_empty());
    }

    // A forged seqno inside the window is a gap like any other, so only the size of one request can be bounded.
    #[tokio::test]
    async fn a_forged_seqno_inside_the_window_is_asked_for_in_bounded_requests() {
        let (a, b) = new_pair().await;
        let first = send(&a, &b).await;
        b.unicast3.up_message(a.tcp.local_address().clone(), first).await;
        let mut forged = Message::empty(Some(b.unicast3.local_logical.clone()));
        forged.src = Some(a.unicast3.local_logical.clone());
        forged.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(1 << 20, 0, false)));
        b.unicast3.up_message(a.tcp.local_address().clone(), forged).await;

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
            let msg = send(&a, &b).await;
            b.unicast3.up_message(a.tcp.local_address().clone(), msg).await;
        }
        let mut forged = Message::empty(Some(b.unicast3.local_logical.clone()));
        forged.src = Some(a.unicast3.local_logical.clone());
        forged.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(i64::MAX, 0, false)));
        b.unicast3.up_message(a.tcp.local_address().clone(), forged).await;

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
        let mut forged = Message::empty(Some(b.unicast3.local_logical.clone()));
        forged.src = Some(a.unicast3.local_logical.clone());
        forged.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(1 << 60, 0, false)));
        b.unicast3.up_message(a.tcp.local_address().clone(), forged).await;

        for _ in 0..100 {
            let msg = send(&a, &b).await;
            b.unicast3.up_message(a.tcp.local_address().clone(), msg).await;
            assert!(run_rounds(&a, &b, 1).await.is_empty());
        }
    }

    // ============================== What the jar sends, tests/vectors/attributes.vectors ==============================

    /// Keeps what `UNICAST3` sends of its own accord.
    struct Below {
        local: Address,
        sent: std::sync::Mutex<Vec<String>>,
    }

    fn peer() -> Address {
        Address::uuid(0, 1)
    }

    /// As `AttributeProbe.Below.down` writes a message.
    fn sent(msg: &Message) -> String {
        let Some(HeaderValue::Unicast(h)) = msg.get_header(PROT_ID_UNICAST3) else { panic!("no UNICAST3 header") };
        let to = if msg.dest == Some(peer()) { "" } else { "other:" };
        match h.kind {
            UNICAST_DATA => format!("{to}data{}", h.seqno),
            UNICAST_ACK => format!("{to}ack{}", h.seqno),
            UNICAST_SEND_FIRST_SEQNO => format!("{to}first?"),
            UNICAST_XMIT_REQ => match &msg.payload {
                Payload::Object(Some(ObjectPayload::SeqnoList(list))) => {
                    let list: Vec<String> = list.to_vec().iter().map(i64::to_string).collect();
                    format!("{to}xmit({}): {{{}}}", list.len(), list.join(", "))
                }
                other => panic!("{other:?}"),
            },
            UNICAST_CLOSE => format!("{to}close"),
            kind => panic!("type {kind}"),
        }
    }

    impl Transport for Below {
        fn local_address(&self) -> &Address {
            &self.local
        }
        fn remember_physical<'a>(&'a self, _logical: Address, _physical: Address) -> BoxFuture<'a, ()> {
            Box::pin(std::future::ready(()))
        }
        fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
            Box::pin(std::future::ready(Some(logical.clone())))
        }
        fn send_wire<'a>(&'a self, _dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
            self.sent.lock().unwrap().push(sent(msg));
            Box::pin(std::future::ready(Ok(())))
        }
        fn decode_received(&self, _sender: Address, _bytes: &[u8]) -> Option<(Address, Message)> {
            None
        }
        fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(std::future::ready(()))
        }
    }

    /// Runs the steps the vectors name under settings starting with `setting`, each on its own `UNICAST3`.
    async fn replay(setting: &str) {
        let vectors = include_str!("../../tests/vectors/attributes.vectors");
        let lines: Vec<Vec<&str>> = vectors.lines().filter(|l| l.starts_with(setting)).map(|l| l.split('\t').collect()).collect();
        assert!(!lines.is_empty());
        let other = Address::uuid(0, 2);
        for scenario in lines.chunk_by(|a, b| a[0] == b[0]) {
            let (name, value) = scenario[0][0].split_once('=').unwrap();
            let mut attributes = ProtocolConfig::new("UNICAST3");
            attributes.attrs.push((name.to_string(), value.to_string()));
            if name == "max_retransmit_time" {
                for (name, value) in [("conn_close_timeout", "1"), ("conn_expiry_timeout", "0"), ("xmits_enabled", "false")] {
                    attributes.attrs.push((name.to_string(), value.to_string()));
                }
            }
            let below = Arc::new(Below { local: Address::uuid(9, 9), sent: Default::default() });
            let u = Unicast3::new(below.local.clone(), below.clone(), Unicast3Config::from_protocol_config(&attributes));
            if name == "max_retransmit_time" {
                u.on_view_change(&[below.local.clone(), peer()]).await;
            }
            let data = |from: &Address, seqno: i64, oob: bool| {
                let mut msg = Message::bytes(Some(below.local.clone()), vec![0]);
                msg.src = Some(from.clone());
                if oob {
                    msg.set_flag(message::FLAG_OOB);
                }
                msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(seqno, 0, seqno == 1)));
                (from.clone(), msg)
            };
            for (at, line) in scenario.iter().enumerate() {
                let (step, arg) = line[1].split_once(' ').unwrap_or((line[1], ""));
                let bounds: Vec<i64> = arg.split("..").filter_map(|n| n.parse().ok()).collect();
                let mut connections = None;
                let frame = match (step, &bounds[..]) {
                    ("one", []) => vec![data(&other, arg.strip_prefix("other ").unwrap().parse().unwrap(), false)],
                    ("one", [seqno]) => vec![data(&peer(), *seqno, false)],
                    ("oob", [seqno]) => vec![data(&peer(), *seqno, true)],
                    ("batch", [from, to]) => (*from..=*to).map(|s| data(&peer(), s, false)).collect(),
                    ("mixed", [from, oob_to, to]) => (*from..=*to).map(|s| data(&peer(), s, s <= *oob_to)).collect(),
                    _ => Vec::new(),
                };
                match step {
                    "one" | "oob" | "batch" | "mixed" => {
                        u.up_all(frame).await;
                        u.drain_ready().await;
                    }
                    "tick" => u.tick().await,
                    "stop" => Protocol::stop(&u).await,
                    "sleep" => tokio::time::advance(Duration::from_millis(arg.parse().unwrap())).await,
                    "send" => {
                        let to = if arg == "other" { other.clone() } else { peer() };
                        let msg = u.handle_down(Message::bytes(Some(to), vec![0])).await.unwrap();
                        below.sent.lock().unwrap().push(sent(&msg));
                    }
                    "connections" => connections = Some(u.num_send_connections().await.to_string()),
                    step => panic!("step {step}"),
                }
                let sent = std::mem::take(&mut *below.sent.lock().unwrap()).join(" ");
                let got = connections.unwrap_or(if sent.is_empty() { "-".into() } else { sent });
                assert_eq!(got, line[2], "{} step {at}: {}", line[0], line[1]);
            }
        }
    }

    #[tokio::test]
    async fn acks_go_out_at_ack_threshold_or_at_the_next_tick_as_the_jar_sends_them() {
        replay("ack_threshold=").await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_seqno_is_asked_for_once_in_sync_min_interval_as_the_jar_does() {
        replay("sync_min_interval=").await;
    }

    #[tokio::test]
    async fn without_xmits_nothing_is_retransmitted_as_in_the_jar() {
        replay("xmits_enabled=").await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_to_a_non_member_closes_after_max_retransmit_time_as_in_the_jar() {
        replay("max_retransmit_time=").await;
    }
}
