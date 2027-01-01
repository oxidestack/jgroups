//! What `TCP` of `jgroups-5.3.16.Final` does with a raw peer, what its channel does with a late name and with a
//! round-trip-time request, and which of `TCPPING`'s hosts it keeps. The expectations are
//! `tests/vectors/behaviour.vectors`, recorded from the jar by `upstream-tools/behaviour-probe`.

use std::net::IpAddr;
use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::transport::tcp::server::TcpServer;
use jgroups::transport::tcp::{TcpConfig, connection};
use jgroups::wire::address::Address;
use jgroups::wire::header::HeaderValue;
use jgroups::wire::ids::PROT_ID_TP;
use jgroups::wire::message::{EMPTY_MSG, Message, read_message};
use jgroups::wire::stream::WireReader;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(5);

fn jar(key: &str) -> String {
    let path = format!("{}/tests/vectors/behaviour.vectors", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).unwrap();
    let prefix = format!("{key}=");
    text.lines().find_map(|l| l.strip_prefix(&prefix)).unwrap_or_else(|| panic!("no {key}")).to_string()
}

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len() / 2).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect()
}

fn local(port: u16) -> Address {
    Address::ip4(127, 0, 0, 1, port)
}

async fn server() -> std::sync::Arc<TcpServer> {
    TcpServer::bind("127.0.0.1".parse().unwrap(), 0, 0, true, false).await.unwrap().0
}

fn port_of(address: &Address) -> u16 {
    match address {
        Address::IpAddress { port, .. } => *port,
        other => panic!("not an IpAddress: {other:?}"),
    }
}

/// A connection as the peer at `127.0.0.1:port` would open it.
async fn dial(to: u16, port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", to)).await.unwrap();
    connection::write_handshake(&mut stream, &local(port)).await.unwrap();
    stream
}

#[test]
fn tcp_nodelay_is_off_unless_asked_for() {
    let cfg = jgroups::conf::parse("<config><TCP/></config>").unwrap();
    let config = TcpConfig::from_protocol_config(&cfg[0]).unwrap();
    assert_eq!(config.tcp_nodelay.to_string(), jar("tcp.tcp_nodelay"));
}

#[tokio::test]
async fn a_second_connection_of_a_peer_is_closed_without_an_answer() {
    let server = server().await;
    let port = port_of(server.local_address());
    let mut first = dial(port, 1).await;
    let ack = timeout(LIMIT, connection::read_frame(&mut first)).await.unwrap().unwrap();
    assert_eq!(ack, bytes(&jar("tcp.first_connection")));

    let mut second = dial(port, 1).await;
    let mut answer = Vec::new();
    timeout(LIMIT, second.read_to_end(&mut answer)).await.unwrap().unwrap();
    assert_eq!(answer, bytes(&jar("tcp.second_connection")));
    server.stop().await;
}

#[tokio::test]
async fn a_peer_that_does_not_say_who_it_is_is_dropped_after_peer_addr_read_timeout() {
    assert_eq!(jar("tcp.silent_peer"), "closed");
    let limit = Duration::from_millis(jar("tcp.peer_addr_read_timeout").parse().unwrap());
    let server = server().await;
    let mut silent = TcpStream::connect(("127.0.0.1", port_of(server.local_address()))).await.unwrap();
    let start = Instant::now();
    let read = timeout(limit * 4, silent.read(&mut [0; 1])).await.expect("closed").unwrap();
    assert_eq!(read, 0);
    assert!(start.elapsed() >= limit / 2, "{:?}", start.elapsed());
    server.stop().await;
}

fn stack(rtt: bool) -> String {
    format!(
        r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" rtt.enabled="{rtt}"/><TCPPING initial_hosts=""/><NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="100"/></config>"#
    )
}

#[tokio::test]
async fn a_connected_channel_keeps_its_name() {
    let channel = JChannel::new(&stack(false)).await.unwrap();
    channel.set_name("first").await;
    channel.connect("probe").await.unwrap();
    channel.set_name("second").await;
    assert_eq!(channel.name().await, Some(jar("name.connected")));
    assert_eq!(channel.local_address().print_name(), jar("name.connected"));
    channel.disconnect().await;
}

fn read(data: &[u8]) -> Message {
    read_message(&mut WireReader::new(data)).2
}

/// A node with `rtt.enabled` answers the request a jar node answered, as it did, and the application sees neither.
#[tokio::test]
async fn a_round_trip_time_request_is_answered_as_jgroups_answers_it() {
    let channel = JChannel::new(&stack(true)).await.unwrap();
    channel.connect("probe").await.unwrap();
    let mut peer = dial(port_of(&channel.physical_address()), 1).await;
    connection::write_frame(&mut peer, &bytes(&jar("rtt.request"))).await.unwrap();
    peer.flush().await.unwrap();

    let answer = read(&timeout(LIMIT, connection::read_frame(&mut peer)).await.expect("an answer").unwrap());
    let java = read(&bytes(&jar("rtt.response")));
    assert_eq!((answer.get_type(), java.get_type()), (EMPTY_MSG, EMPTY_MSG));
    assert_eq!(answer.flags, java.flags);
    assert_eq!(answer.dest, Some(local(1)));
    assert_eq!(answer.src.as_ref(), Some(channel.local_address()).as_ref());
    assert_eq!(answer.get_header(PROT_ID_TP), java.get_header(PROT_ID_TP));
    assert!(matches!(answer.get_header(PROT_ID_TP), Some(HeaderValue::Tp(h)) if h.flag == 2 && h.index == 7));
    assert_eq!(answer.headers.len(), java.headers.len());
    assert!(timeout(Duration::from_millis(200), channel.receive()).await.is_err(), "the request was delivered");
    channel.disconnect().await;
}

#[test]
fn tcpping_keeps_the_hosts_of_the_bind_address_family() {
    let path = format!("{}/tests/vectors/behaviour.vectors", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).unwrap();
    let recorded: Vec<(&str, &str)> = text.lines().filter_map(|l| l.strip_prefix("ipv4hosts.")).map(|l| l.rsplit_once('=').unwrap()).collect();
    assert_eq!(recorded.len(), 2);
    let v4: IpAddr = "127.0.0.1".parse().unwrap();
    for (hosts, want) in recorded {
        let config = TcpPingConfig { initial_hosts_str: hosts.to_string(), ..TcpPingConfig::default() };
        let (resolved, unresolved) = config.resolve_initial_hosts_for(v4);
        let got = resolved.iter().map(ToString::to_string).collect::<Vec<_>>().join(",");
        assert_eq!((got.as_str(), unresolved.len()), (want, 0), "{hosts}");
    }
}
