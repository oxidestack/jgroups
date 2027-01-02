//! What waits to be written to each peer: `TransferQueueBundler` and `BaseBundler`, with a queue and a writer for each
//! peer where JGroups has one of each for them all, so that a peer that reads slowly, or is being dialled, holds back
//! no other.
//!
//! [`Outgoing::send`] puts the message into the peer's queue, already in the frame it will leave in ([`Bundle`]), and
//! returns. A task writes the frames one after the other and ends with the last one; what arrives while it writes
//! gathers in the next frame. A queue that was quiet is written by the sender itself, as far as the socket takes it
//! without waiting: a task would only run once the sender's own lets go of its thread.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio::task::AbortHandle;

use super::SocketSettings;
use super::server::{Attempt, SendError, TcpServer, Write};
use crate::util::fast_map::HashMap;
use crate::transport::bundler::{self, Bundle, BundlerConfig, TransportHeader};
use crate::wire::address::Address;
use crate::wire::message::{Message, TRANSIENT_FLAG_DONT_BLOCK};

/// The bytes that wait for one peer, at most. JGroups bounds the messages, not their bytes.
const QUEUE_BYTES: usize = 1024 * 1024;
/// What messages marked `DONT_BLOCK` may take on top: heartbeats and acknowledgements reach a peer that reads slowly.
const RESERVE: usize = 64 * 1024;
/// A multicast of this size or more is encoded once for all members; smaller ones gather in each member's frames.
const SHARED: usize = 16 * 1024;
/// A queue not written for this long is quiet: longer than a sender takes from one message to the next, shorter than an
/// answer takes to come back.
const QUIET: Duration = Duration::from_micros(10);
/// How long the queues may take to empty when the transport stops, or a member has left (`TransferQueueBundler.stop`:
/// `join(500)`).
const FLUSH: Duration = Duration::from_millis(500);

/// A frame with its length in front, from `start` on.
enum Frame {
    Own(Vec<u8>, usize),
    Shared(Arc<(Vec<u8>, usize)>),
}

impl Frame {
    fn bytes(&self) -> &[u8] {
        match self {
            Frame::Own(buf, start) => &buf[*start..],
            Frame::Shared(frame) => &frame.0[frame.1..],
        }
    }
}

/// With the room each takes.
enum Queued {
    Open(Bundle, usize),
    Shared(Arc<(Vec<u8>, usize)>, usize),
}

/// What became of a message for a [`Lane`].
enum Offer {
    Queued,
    Full,
    /// The lane is out of use: there is a new one, or the transport has stopped.
    Closed,
}

/// What waits for one peer.
struct Lane {
    peer: Address,
    /// The bytes queued, as [`Outgoing::room`] counts them, until they are written. Changes under `state`'s lock.
    queued: AtomicUsize,
    /// Told when half of the room is free again.
    room: Notify,
    /// The last dial or write succeeded.
    reached: AtomicBool,
    state: Mutex<State>,
    /// Told when the queue has become empty and nothing is being written.
    emptied: Notify,
}

#[derive(Default)]
struct State {
    queue: VecDeque<Queued>,
    /// The buffer of a frame written, for the next one.
    spare: Vec<u8>,
    /// A task or a sender is writing and takes what is queued meanwhile.
    writing: bool,
    writer: Option<AbortHandle>,
    written: Option<Instant>,
    /// Out of the table: a sender that still has it looks again.
    closed: bool,
    /// Its peer has left the view.
    departed: bool,
}

impl State {
    fn is_idle(&self) -> bool {
        !self.writing && self.queue.is_empty()
    }

    /// The next frame and the room it gives back.
    fn next(&mut self) -> Option<(Frame, usize)> {
        Some(match self.queue.pop_front()? {
            Queued::Open(bundle, room) => {
                let (buf, start) = bundle.finish();
                (Frame::Own(buf, start), room)
            }
            Queued::Shared(frame, room) => (Frame::Shared(frame), room),
        })
    }
}

impl Lane {
    fn new(peer: Address) -> Lane {
        Lane { peer, queued: AtomicUsize::new(0), room: Notify::new(), reached: AtomicBool::new(false), state: Mutex::default(), emptied: Notify::new() }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn emptied(&self) {
        loop {
            let emptied = self.emptied.notified();
            if self.state().is_idle() {
                return;
            }
            emptied.await;
        }
    }

    /// Ends the writer if it is still at it, and drops what is queued. Those waiting for room give up.
    fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        state.queue.clear();
        if let Some(writer) = state.writer.take() {
            writer.abort();
        }
        self.room.notify_waiters();
    }
}

/// The queues of a `TCP` transport.
pub(super) struct Outgoing {
    server: Arc<TcpServer>,
    lanes: RwLock<HashMap<Address, Arc<Lane>>>,
    /// The largest frame several messages share; zero when none do.
    max_size: usize,
    /// `BaseBundler.capacity`.
    capacity: usize,
    /// `TransferQueueBundler.drop_when_full`.
    drop_when_full: bool,
    /// `TcpConnectionNonBlocking.max_size`, in frames.
    max_frames: usize,
    stopped: AtomicBool,
}

impl Outgoing {
    pub(super) fn new(server: Arc<TcpServer>, settings: &SocketSettings) -> Arc<Outgoing> {
        let defaults = BundlerConfig::default();
        Arc::new(Outgoing {
            server,
            lanes: RwLock::default(),
            max_size: if settings.no_bundler { 0 } else { settings.bundler_max_size.unwrap_or(defaults.max_size) },
            capacity: settings.bundler_capacity.unwrap_or(defaults.capacity).max(1),
            drop_when_full: settings.bundler_drop_when_full || settings.max_send_queue.is_some(),
            max_frames: settings.max_send_queue.unwrap_or(usize::MAX),
            stopped: AtomicBool::new(false),
        })
    }

    /// The room a message of `size` takes: so much at least that no more than `capacity` messages fit.
    fn room(&self, size: usize) -> usize {
        size.max(QUEUE_BYTES / self.capacity)
    }

    fn lane(&self, peer: &Address) -> Arc<Lane> {
        if let Some(lane) = self.lanes.read().unwrap_or_else(PoisonError::into_inner).get(peer) {
            return lane.clone();
        }
        let mut lanes = self.lanes.write().unwrap_or_else(PoisonError::into_inner);
        lanes.entry(peer.clone()).or_insert_with(|| Arc::new(Lane::new(peer.clone()))).clone()
    }

    /// `TransferQueueBundler.send` for a unicast. Waits while the peer's queue is full, unless the message is one to
    /// drop then. Once the transport has stopped it goes nowhere, as in JGroups.
    pub(super) async fn send(self: &Arc<Self>, peer: &Address, msg: &Message, header: Option<&TransportHeader>) {
        self.queue(peer, msg, header, bundler::size(msg, header), None).await;
    }

    /// The same for a multicast: into the queue of each peer. One that has not been reached and has a full queue gets
    /// none of it: the others do not wait for a dial.
    pub(super) async fn send_to_all(self: &Arc<Self>, peers: &[Address], msg: &Message, header: Option<&TransportHeader>) {
        let size = bundler::size(msg, header);
        let shared = (size >= SHARED && peers.len() > 1).then(|| {
            let mut bundle = Bundle::new(msg, header, Vec::with_capacity(size + 128));
            bundle.add(msg, header, size);
            Arc::new(bundle.finish())
        });
        for peer in peers {
            self.queue(peer, msg, header, size, shared.as_ref()).await;
        }
    }

    /// [`send`](Self::send) without a wait: false when the message has to wait for room.
    pub(super) fn send_now(self: &Arc<Self>, peer: &Address, msg: &Message, header: Option<&TransportHeader>) -> bool {
        self.queue_now(peer, msg, header, bundler::size(msg, header))
    }

    /// [`send_to_all`](Self::send_to_all) without a wait, for a message not worth sharing a frame; the peers it has to
    /// wait for are added to `waiting`. False, with nothing done, for a larger one.
    pub(super) fn send_to_all_now(
        self: &Arc<Self>, peers: &[Address], msg: &Message, header: Option<&TransportHeader>, waiting: &mut Vec<Address>,
    ) -> bool {
        let size = bundler::size(msg, header);
        if size >= SHARED && peers.len() > 1 {
            return false;
        }
        waiting.extend(peers.iter().filter(|peer| !self.queue_now(peer, msg, header, size)).cloned());
        true
    }

    fn queue_now(self: &Arc<Self>, peer: &Address, msg: &Message, header: Option<&TransportHeader>, size: usize) -> bool {
        if self.stopped.load(Ordering::SeqCst) {
            return true;
        }
        let dont_block = msg.is_transient_flag_set(TRANSIENT_FLAG_DONT_BLOCK);
        let most = if dont_block { QUEUE_BYTES + RESERVE } else { QUEUE_BYTES };
        // what is not queued here is offered again, or dropped, by `queue`
        matches!(self.offer(&self.lane(peer), msg, header, size, None, self.room(size), most), Offer::Queued)
    }

    async fn queue(
        self: &Arc<Self>, peer: &Address, msg: &Message, header: Option<&TransportHeader>, size: usize, shared: Option<&Arc<(Vec<u8>, usize)>>,
    ) {
        let dont_block = msg.is_transient_flag_set(TRANSIENT_FLAG_DONT_BLOCK);
        let most = if dont_block { QUEUE_BYTES + RESERVE } else { QUEUE_BYTES };
        let room = self.room(size);
        loop {
            if self.stopped.load(Ordering::SeqCst) {
                return;
            }
            let lane = self.lane(peer);
            // before the lock: what is told after it is released is not missed
            let freed = lane.room.notified();
            match self.offer(&lane, msg, header, size, shared, room, most) {
                Offer::Queued => return,
                Offer::Closed => continue,
                Offer::Full => {}
            }
            if dont_block || self.drop_when_full || (msg.dest.is_none() && !lane.reached.load(Ordering::Relaxed)) {
                return;
            }
            freed.await;
        }
    }

    /// Queues the message if there is room for it, or nothing else waits.
    #[allow(clippy::too_many_arguments)]
    fn offer(
        self: &Arc<Self>, lane: &Arc<Lane>, msg: &Message, header: Option<&TransportHeader>, size: usize, shared: Option<&Arc<(Vec<u8>, usize)>>,
        room: usize, most: usize,
    ) -> Offer {
        let mut state = lane.state();
        if state.closed {
            return Offer::Closed;
        }
        let queued = lane.queued.load(Ordering::Relaxed);
        if queued > 0 && queued + room > most {
            return Offer::Full;
        }
        if let Some(frame) = shared {
            state.queue.push_back(Queued::Shared(frame.clone(), room));
        } else if let Some((bundle, taken)) = self.youngest(&mut state, msg, size) {
            bundle.add(msg, header, size);
            *taken += room;
        } else if state.queue.len() >= self.max_frames {
            return Offer::Full;
        } else {
            let mut buf = std::mem::take(&mut state.spare);
            buf.reserve(size + 128);
            let mut bundle = Bundle::new(msg, header, buf);
            bundle.add(msg, header, size);
            state.queue.push_back(Queued::Open(bundle, room));
        }
        lane.queued.store(queued + room, Ordering::Relaxed);
        if !state.writing {
            state.writing = true;
            self.write(lane, state);
        }
        Offer::Queued
    }

    /// The youngest frame for the message's destination, if it may take the message, and the room it has.
    fn youngest<'a>(&self, state: &'a mut State, msg: &Message, size: usize) -> Option<(&'a mut Bundle, &'a mut usize)> {
        for queued in state.queue.iter_mut().rev() {
            match queued {
                Queued::Open(bundle, room) if bundle.is_for(msg.dest.as_ref()) => {
                    return bundle.has_room(size, self.max_size).then_some((bundle, room));
                }
                // a multicast does not overtake one that was encoded for all
                Queued::Shared(..) if msg.dest.is_none() => return None,
                _ => {}
            }
        }
        None
    }

    /// Starts writing what is queued: at once and here when the queue was quiet, else, or for what the socket did not
    /// take, on a task.
    fn write<'a>(self: &Arc<Self>, lane: &'a Arc<Lane>, mut state: MutexGuard<'a, State>) {
        let mut begun = None;
        if state.written.is_none_or(|at| at.elapsed() >= QUIET)
            && lane.reached.load(Ordering::Relaxed)
            && let Some((frame, room)) = state.next()
        {
            drop(state);
            match self.server.try_write(&lane.peer, frame.bytes()) {
                Attempt::Done => {
                    state = lane.state();
                    self.wrote(lane, &mut state, frame, room);
                    if state.queue.is_empty() {
                        self.rest(lane, state);
                        return;
                    }
                }
                Attempt::Begun(write) => {
                    begun = Some((frame, room, Some(write)));
                    state = lane.state();
                }
                Attempt::NotNow => {
                    begun = Some((frame, room, None));
                    state = lane.state();
                }
            }
            if state.closed {
                return;
            }
        }
        let (this, of) = (self.clone(), lane.clone());
        state.writer = Some(tokio::spawn(async move { this.write_all(&of, begun).await }).abort_handle());
    }

    /// The writer's task.
    async fn write_all(&self, lane: &Lane, mut begun: Option<(Frame, usize, Option<Write>)>) {
        loop {
            let (frame, room, write) = match begun.take() {
                Some(begun) => begun,
                None => {
                    let mut state = lane.state();
                    match state.next() {
                        Some((frame, room)) => (frame, room, None),
                        None => return self.rest(lane, state),
                    }
                }
            };
            let sent = self.server.send_frame(&lane.peer, frame.bytes(), write).await;
            self.sent(lane, frame, room, sent);
            // whoever is ready to send does so first, and it leaves in the next frame
            tokio::task::yield_now().await;
        }
    }

    /// A frame has been written, or not.
    fn sent(&self, lane: &Lane, frame: Frame, room: usize, sent: Result<(), SendError>) {
        let mut state = lane.state();
        self.wrote(lane, &mut state, frame, room);
        lane.reached.store(!sent.as_ref().is_err_and(|e| e.dialling), Ordering::Relaxed);
        let Err(e) = sent else { return };
        log::trace!("JGRP000029: {:?}: failed sending to {:?}: {}", self.server.local_address(), lane.peer, e.error);
        if e.dialling {
            // what waited for the dial fails with it
            while let Some((frame, room)) = state.next() {
                self.wrote(lane, &mut state, frame, room);
            }
        }
    }

    /// Gives back the room a frame took, and keeps its buffer.
    fn wrote(&self, lane: &Lane, state: &mut State, frame: Frame, room: usize) {
        let before = lane.queued.fetch_sub(room, Ordering::Relaxed);
        let left = before - room;
        // once for many: a sender woken for each frame would add one message to the next
        if left == 0 || (left <= QUEUE_BYTES / 2 && before > QUEUE_BYTES / 2) {
            lane.room.notify_waiters();
        }
        if let Frame::Own(buf, _) = frame
            && state.spare.capacity() < buf.capacity()
            && buf.capacity() <= 2 * self.max_size
        {
            state.spare = buf;
        }
    }

    /// Nothing is left to write.
    fn rest(&self, lane: &Lane, mut state: MutexGuard<'_, State>) {
        state.writing = false;
        state.writer = None;
        state.written = Some(Instant::now());
        drop(state);
        lane.emptied.notify_waiters();
    }

    /// `BasicTCP.down(VIEW_CHANGE)`: closes the connections to peers not in `peers`, each once what was queued for it
    /// is written: the answer to a member's leave is sent just before the view without it.
    pub(super) async fn retain(self: &Arc<Self>, peers: &HashSet<Address>) {
        let mut leaving = Vec::new();
        {
            let mut lanes = self.lanes.write().unwrap_or_else(PoisonError::into_inner);
            lanes.retain(|peer, lane| {
                let mut state = lane.state();
                state.departed = !peers.contains(peer);
                if !state.departed {
                    return true;
                }
                state.closed = state.is_idle();
                if !state.closed {
                    leaving.push(lane.clone());
                }
                !state.closed
            });
        }
        let mut stay = peers.clone();
        stay.extend(leaving.iter().map(|lane| lane.peer.clone()));
        self.server.retain(&stay).await;
        for lane in leaving {
            let this = self.clone();
            tokio::spawn(async move { this.part(&lane).await });
        }
    }

    /// Closes the connection to a peer that left once its queue is empty. One that the peer has made since stays: it is
    /// back at its address, and will be in a view.
    async fn part(&self, lane: &Arc<Lane>) {
        let left_with = self.server.connection_id(&lane.peer).await;
        let emptied = tokio::time::timeout(FLUSH, lane.emptied()).await.is_ok();
        // held while the lane closes: no frame is cut off on this one
        let whole = if emptied { None } else { self.server.quiet_connection(&lane.peer).await };
        {
            let mut lanes = self.lanes.write().unwrap_or_else(PoisonError::into_inner);
            if !lane.state().departed {
                return; // back in the view
            }
            if lanes.get(&lane.peer).is_some_and(|l| Arc::ptr_eq(l, lane)) {
                lanes.remove(&lane.peer);
            }
            lane.close();
        }
        let whole = whole.map(|(id, _)| id);
        // a frame may have been cut off: the connection it was on is of no more use
        let cut_off = if emptied { None } else { self.server.connection_id(&lane.peer).await.filter(|id| whole != Some(*id)) };
        // the member may still have been dialled when it left
        let dialled = self.server.dialled_connection(&lane.peer).await;
        for id in [left_with, cut_off, dialled].into_iter().flatten() {
            self.server.remove_connection(&lane.peer, id).await;
        }
    }

    /// `Bundler.getQueueSize()` and the capacity it is measured against: the fullest queue's share of its bound.
    pub(super) fn fill(&self) -> (usize, usize) {
        let lanes = self.lanes.read().unwrap_or_else(PoisonError::into_inner);
        let queued = lanes.values().map(|lane| lane.queued.load(Ordering::Relaxed).min(QUEUE_BYTES)).max().unwrap_or(0);
        ((queued as u64 * self.capacity as u64 / QUEUE_BYTES as u64) as usize, self.capacity)
    }

    /// `TransferQueueBundler.stop`: takes no more messages, and lets what is queued leave.
    pub(super) async fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        let lanes: Vec<Arc<Lane>> = {
            let mut lanes = self.lanes.write().unwrap_or_else(PoisonError::into_inner);
            lanes.drain().map(|(_, lane)| lane).collect()
        };
        let _ = tokio::time::timeout(FLUSH, async {
            for lane in &lanes {
                lane.emptied().await;
            }
        })
        .await;
        for lane in &lanes {
            lane.close();
        }
    }
}
