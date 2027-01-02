//! Transport: `tp.rs` (shared TP-core logic every concrete transport uses), `tcp/` (handshake,
//! framing, connection map), `shared_loopback/` (an in-process,
//! no-socket transport for multi-node tests in one process — same wire framing as `tcp`, see
//! `shared_loopback`'s own module doc comment) and `bundler.rs` (the frames
//! that messages leave in, and the limits `protocols::frag2::Frag2` checks `frag_size` against).

pub mod bundler;
pub mod discard;
pub mod shared_loopback;
pub mod tcp;
pub mod tp;

use std::future::Future;
use std::pin::Pin;

use crate::wire::address::Address;
use crate::wire::message::Message;

/// A boxed, `Send` future — see `stack::BoxFuture`'s identical doc comment (this crate has no
/// `async-trait` dependency; re-declared here rather than re-exported from `stack` so `transport`
/// doesn't have to depend on it — `stack` already depends on `transport`, and the reverse would be
/// a cycle in spirit even though the compiler allows it within one crate).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Asks discovery where some members are (`Event.FIND_MBRS`). The answer is not returned: it goes into the
/// transport's addresses.
pub type AddressFinder = std::sync::Arc<dyn Fn(Vec<Address>) -> BoxFuture<'static, ()> + Send + Sync>;

/// What `Gms` (and, for `Tcp`, `TcpPing`) needs from a transport, object-safe so `Gms`/
/// `crate::channel` can hold either `Tcp` or `SharedLoopback` behind one `Arc<dyn Transport>`.
/// See each concrete impl's own doc comment for what it means for that transport.
pub trait Transport: Send + Sync {
    /// The transport's own address: its physical address for `TCP`, the logical one for `SHARED_LOOPBACK`.
    fn local_address(&self) -> &Address;

    /// `TP.getBindAddr()`: the address the transport listens on, which gives the protocols their address family. It
    /// differs from [`local_address`](Self::local_address) with an `external_addr`. `None`: no IP address.
    fn bind_ip(&self) -> Option<std::net::IpAddr> {
        match *self.local_address() {
            Address::IpAddress { ip, .. } => Some(ip),
            _ => None,
        }
    }

    /// `Event.CONNECT` reaching this transport, fired once per `JChannel::connect`/`Gms::join`
    /// call, before discovery runs. A no-op for `Tcp` (its physical address needs no per-cluster
    /// registration); `SharedLoopback` overrides this to register itself in the process-wide
    /// routing table (`SHARED_LOOPBACK.down(Event.CONNECT)` -> `register`).
    fn connect(&self, _cluster_name: &str) {}

    /// Records that `logical` is reachable at `physical` (`TP.logical_addr_cache`).
    fn remember_physical<'a>(&'a self, logical: Address, physical: Address) -> BoxFuture<'a, ()>;
    /// Where to send what is for `logical`. With no address recorded, the [`AddressFinder`] is asked for one and the
    /// answer is `None`: as `TP.sendTo` does, the caller drops the message and retransmission brings it later.
    fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>>;
    /// The address recorded for `logical`, asking nobody (`GET_PHYSICAL_ADDRESS`).
    fn cached_physical<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        self.physical_for(logical)
    }
    /// `TP.clearLogicalAddressCache`: forgets every address recorded.
    fn clear_logical_address_cache<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    /// Who [`physical_for`](Self::physical_for) asks. The discovery protocol names itself each time it looks for the
    /// members.
    fn set_address_finder(&self, _finder: AddressFinder) {}
    /// The members of the view installed last (`TP.members`), whom a multicast goes to. Connections to others are
    /// closed (`BasicTCP.down(VIEW_CHANGE)`).
    fn set_view_members<'a>(&'a self, _members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    /// Sends `msg` to `physical_dest`, or to every member of the view when `None` (`TP.sendToAll`).
    fn send_wire<'a>(&'a self, physical_dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>>;
    /// Sends `msg` where it is for, its `dest`, without waiting: [`physical_for`](Self::physical_for) and
    /// [`send_wire`](Self::send_wire) in one. True: it is on its way to all but the physical addresses added to
    /// `waiting`, to which it goes with `send_wire`, which waits for room. False: nothing has happened, and the
    /// caller takes the other two.
    #[doc(hidden)]
    fn send_now(&self, _msg: &Message, _waiting: &mut Vec<Address>) -> bool {
        false
    }
    /// Decodes a single-message frame received from `sender`; `None` for the member's own message, an incompatible version or bytes it cannot read.
    fn decode_received(&self, sender: Address, bytes: &[u8]) -> Option<(Address, Message)>;
    /// Like [`decode_received`](Self::decode_received) but also unpacks message batches (`LIST`
    /// frames) sent by JGroups' bundler; every concrete transport gets it from `tp`.
    fn decode_received_all(&self, sender: Address, bytes: &[u8]) -> Vec<(Address, Message)> {
        self.decode_received(sender, bytes).into_iter().collect()
    }
    /// With `rtt.enabled`, takes the messages of a round-trip-time measurement out of what was received and returns
    /// the answers, each with where to send it; the caller names itself as their source.
    fn take_round_trips(&self, _messages: &mut Vec<(Address, Message)>) -> Vec<(Address, Message)> {
        Vec::new()
    }
    /// `Bundler.getQueueSize()` and `getCapacity()`: how many messages wait to be written to the network, and how
    /// many the queue is taken to hold. `None` for a transport without such a queue.
    fn send_queue(&self) -> Option<(usize, usize)> {
        None
    }
    /// Stops the transport and closes its connections.
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()>;
}
