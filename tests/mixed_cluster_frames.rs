//! Frames captured off the wire of two-node clusters: a pair of `jgroups-5.3.16.Final` nodes (`java-pair`), and one
//! such node with a `jgroups-rs` node in both join orders (`java-first`, `rs-first`), over TCP. Recorded by
//! `upstream-tools/vector-harness/capture/capture.sh` into `tests/vectors/mixed_cluster_frames.vectors`.
//!
//! Line shape: `<run>.<sender>.handshake=<hex>` (the connecting side's cookie, version and address) and
//! `<run>.<sender>.frame.<n>=<hex>` (one length-prefixed TCP frame, prefix removed), where `<sender>` is `java`,
//! `java1`, `java2` or `rs`. The same bytes decode here and re-encode to the identical bytes, whichever
//! implementation produced them.

use std::time::Duration;

use jgroups::transport::tcp::{Tcp, TcpConfig};
use jgroups::wire::address;
use jgroups::wire::batch::write_message_list;
use jgroups::wire::message::{Message, read_message, write_message};
use jgroups::wire::stream::WireReader;
use jgroups::wire::version;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// `TP.LIST`: the frame is a bundle of messages.
const LIST: u8 = 1;
/// `TP.MULTICAST`.
const MULTICAST: u8 = 2;
/// The magic ids of `Digest` and `MutableDigest`, which share their bytes.
const MUTABLE_DIGEST_OBJECT: [u8; 3] = [1, 0, 10];

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}

fn lines() -> Vec<(String, Vec<u8>)> {
    let path = format!("{}/tests/vectors/mixed_cluster_frames.vectors", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let (k, v) = l.split_once('=').unwrap();
            (k.to_string(), unhex(v))
        })
        .collect()
}

/// Reads a single-message or bundled frame and writes it back.
fn round_trip(name: &str, frame: &[u8]) -> Vec<u8> {
    let mut r = WireReader::new(frame);
    let mut again = Vec::new();
    if frame[2] & LIST == 0 {
        let (ver, multicast, msg) = read_message(&mut r);
        assert_eq!(ver, version::VERSION, "{name}");
        write_message(&msg, multicast, &mut again);
    } else {
        assert_eq!(r.try_read_i16().unwrap() as u16, version::VERSION, "{name}");
        let multicast = r.try_read_byte().unwrap() & MULTICAST != 0;
        let dest = address::try_read_address(&mut r).unwrap();
        let src = address::try_read_address(&mut r).unwrap();
        let len = r.try_read_i16().unwrap();
        let cluster = (len >= 0).then(|| r.try_read_bytes(len as usize).unwrap().to_vec());
        // in the frame's order: `read_message_batch` would split the OOB messages from the rest
        let count = r.try_read_i32().unwrap();
        let msgs: Vec<Message> = (0..count)
            .map(|_| {
                let kind = r.try_read_i16().unwrap();
                Message::try_read_from(&mut r, kind).unwrap()
            })
            .collect();
        write_message_list(dest.as_ref(), src.as_ref(), cluster.as_deref(), &msgs, multicast, &mut again);
    }
    assert_eq!(r.remaining(), 0, "{name}: decoder left bytes");
    again
}

#[test]
fn the_captured_handshakes_are_cookie_version_and_the_senders_address() {
    let mut senders = Vec::new();
    for (name, bytes) in lines().into_iter().filter(|(k, _)| k.ends_with(".handshake")) {
        assert_eq!(&bytes[..4], b"bela", "{name}");
        assert_eq!(u16::from_be_bytes([bytes[4], bytes[5]]), version::VERSION, "{name}: JGroups 5.3.16");
        let size = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
        assert_eq!(bytes.len(), 8 + size, "{name}");
        let mut r = WireReader::new(&bytes[8..]);
        let a = address::read_ip_address(&mut r);
        let mut again = Vec::new();
        a.write_to(&mut again);
        assert_eq!(again, bytes[8..], "{name}: address re-encodes to the captured bytes");
        senders.push(name);
    }
    assert!(senders.iter().any(|n| n.contains(".java")) && senders.iter().any(|n| n.contains(".rs.")), "{senders:?}");
}

#[test]
fn every_captured_frame_round_trips_through_the_message_codec() {
    let (mut single, mut bundled) = (0, 0);
    for (name, mut frame) in lines().into_iter().filter(|(k, _)| k.contains(".frame.")) {
        if frame[2] & LIST == 0 {
            single += 1;
        } else {
            bundled += 1;
        }
        let again = round_trip(&name, &frame);
        // STABLE gossips a `MutableDigest`, which reads as the `Digest` it is on the wire and is written back as one:
        // the magic id is the one byte that differs.
        if frame != again
            && let Some(at) = frame.windows(3).position(|w| w == MUTABLE_DIGEST_OBJECT)
        {
            frame[at + 2] = 9;
        }
        assert_eq!(again, frame, "{name}: re-encoded frame differs");
    }
    assert!(single >= 20 && bundled >= 1, "single {single}, bundled {bundled}");
}

// `TcpConnection.readPeerAddress`: a 5.3.16 node closes the connection of a 5.2.28 peer without an acknowledgement.
#[tokio::test]
async fn a_5_2_28_handshake_is_refused() {
    let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
    let (server, _received) = Tcp::bind(&cfg).await.unwrap();
    let port = match server.local_address() {
        address::Address::IpAddress { port, .. } => *port,
        other => panic!("expected an IpAddress, got {other:?}"),
    };
    let mut peer = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // as a jgroups-5.2.28.Final node at 172.25.0.3:7800 opened a connection
    peer.write_all(&unhex("62656c61289c000704ac1900031e78")).await.unwrap();
    let mut answer = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), peer.read_to_end(&mut answer)).await.expect("the connection is closed");
    assert!(read.is_err() || answer.is_empty(), "no acknowledgement, got {answer:?}");
    server.stop().await;
}
