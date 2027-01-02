//! `TCP`'s `max_length` and `log_accept_error`, as `tests/vectors/attributes.vectors` records the jar.

use std::net::SocketAddr;
use std::time::Duration;

use jgroups::conf::ProtocolConfig;
use jgroups::transport::tcp::socket::PlainSockets;
use jgroups::transport::tcp::{connection, SocketSettings, Tcp, TcpConfig};
use jgroups::wire::address::Address;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Records(Mutex<Vec<String>>);

impl log::Log for Records {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Warn
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0.lock().unwrap().push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

static RECORDS: Records = Records(Mutex::new(Vec::new()));

/// The records of a `TCP` with `log_accept_error` refusing a peer that does not speak its protocol.
async fn refusals(log_accept_error: &str) -> usize {
    let mut cfg = ProtocolConfig::new("TCP");
    for (name, value) in [("bind_addr", "127.0.0.1"), ("bind_port", "0"), ("log_accept_error", log_accept_error)] {
        cfg.attrs.push((name.to_string(), value.to_string()));
    }
    let config = TcpConfig::from_protocol_config(&cfg).unwrap();
    let settings = SocketSettings::from_protocol_config(&cfg).unwrap();
    let (tcp, _frames) = Tcp::bind_configured(&config, &settings, Arc::new(PlainSockets)).await.unwrap();
    let Address::IpAddress { port, .. } = tcp.local_address() else { panic!("no port") };
    let mut peer = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], *port))).await.unwrap();
    peer.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    // the server closes the connection once it has refused it, and it records before it does
    let _ = tokio::time::timeout(Duration::from_secs(5), peer.read_to_end(&mut Vec::new())).await.unwrap();
    let of_this = format!(":{port}: failed accepting");
    tcp.stop().await;
    RECORDS.0.lock().unwrap().iter().filter(|r| r.contains(&of_this)).count()
}

// `TcpServer.Acceptor`: `if(log_accept_error)` around the warning
#[tokio::test]
async fn log_accept_error_false_silences_a_refused_connection() {
    log::set_logger(&RECORDS).unwrap();
    log::set_max_level(log::LevelFilter::Warn);
    assert_eq!(refusals("true").await, 1);
    assert_eq!(refusals("false").await, 0);
}

/// Whether a `TCP` with `max_length` reads on after a frame of `length` bytes.
async fn reads_on(max_length: &str, length: usize) -> bool {
    let mut cfg = ProtocolConfig::new("TCP");
    for (name, value) in [("bind_addr", "127.0.0.1"), ("bind_port", "0"), ("max_length", max_length)] {
        cfg.attrs.push((name.to_string(), value.to_string()));
    }
    let config = TcpConfig::from_protocol_config(&cfg).unwrap();
    let settings = SocketSettings::from_protocol_config(&cfg).unwrap();
    let (tcp, mut frames) = Tcp::bind_configured(&config, &settings, Arc::new(PlainSockets)).await.unwrap();
    let Address::IpAddress { port, .. } = tcp.local_address() else { panic!("no port") };
    let mut peer = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], *port))).await.unwrap();
    let me = Address::ip4(127, 0, 0, 1, peer.local_addr().unwrap().port());
    connection::write_handshake(&mut peer, &me).await.unwrap();
    peer.write_all(&(length as i32).to_be_bytes()).await.unwrap();
    // refused by its length alone, so the body may not be wanted any more
    let _ = peer.write_all(&vec![0; length]).await;
    let open = match tokio::time::timeout(Duration::from_secs(2), frames.recv()).await {
        Ok(Some((_, frame))) => {
            assert_eq!(frame.len(), length);
            true
        }
        _ => tokio::time::timeout(Duration::from_millis(200), peer.read(&mut [0; 1])).await.is_err(),
    };
    tcp.stop().await;
    open
}

#[tokio::test]
async fn a_frame_longer_than_max_length_closes_its_connection() {
    let vectors = include_str!("vectors/attributes.vectors");
    let mut cases = 0;
    for line in vectors.lines().filter(|l| l.starts_with("max_length=")) {
        let [max, frame, after] = line.split('\t').collect::<Vec<_>>()[..] else { panic!("{line}") };
        let (max, length) = (&max["max_length=".len()..], frame["frame ".len()..].parse().unwrap());
        assert_eq!(reads_on(max, length).await, after == "open", "{line}");
        cases += 1;
    }
    assert_eq!(cases, 3);
}
