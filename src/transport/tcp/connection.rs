//! The TCP handshake and length-prefixed framing every connection (outbound or accepted) uses
//! after the socket is open. Port of `upstream/src/org/jgroups/blocks/cs/TcpConnection.java:85-123`
//! (`connect`), `:218-272` (`sendLocalAddress`/`readPeerAddress`) and `:131-175`
//! (`send`/`doSend`, the length-prefixed frame).

use std::io::IoSlice;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::wire::address::{self, Address};
use crate::wire::version;

/// `Connection.cookie`, `blocks/cs/Connection.java:13`: `{'b','e','l','a'}`.
pub const COOKIE: [u8; 4] = *b"bela";

/// `BaseServer.OK`, `blocks/cs/BaseServer.java`.
pub const ACK_OK: [u8; 4] = [1, 2, 3, 4];
/// `BaseServer.FAIL` of JGroups 5.2: the answer to a connection that already exists. 5.3 closes such a connection
/// without an answer, and so does this crate; one that arrives still fails the dial.
pub const ACK_FAIL: [u8; 4] = [4, 3, 2, 1];

/// Why a connection's handshake failed.
#[derive(Debug)]
pub enum HandshakeError {
    /// The socket failed.
    Io(std::io::Error),
    /// The peer did not start with JGroups's cookie: it is not a JGroups node.
    BadCookie,
    /// The peer's JGroups version is not binary compatible with this one.
    IncompatibleVersion(u16),
    /// The peer refused the connection with [`ACK_FAIL`].
    AckFailed,
    /// The peer answered with bytes that are neither [`ACK_OK`] nor [`ACK_FAIL`].
    UnexpectedAck(Vec<u8>),
}
impl From<std::io::Error> for HandshakeError {
    fn from(e: std::io::Error) -> HandshakeError {
        HandshakeError::Io(e)
    }
}
impl std::fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HandshakeError::Io(e) => write!(f, "I/O error during TCP handshake: {e}"),
            HandshakeError::BadCookie => write!(f, "cookie mismatch: peer is not a JGroups node"),
            HandshakeError::IncompatibleVersion(v) => {
                write!(f, "incompatible JGroups wire version: {} (ours: {})", version::print(*v), version::print(version::VERSION))
            }
            HandshakeError::AckFailed => write!(f, "peer rejected the connection (FAIL ack)"),
            HandshakeError::UnexpectedAck(b) => write!(f, "unexpected ack bytes: {b:?}"),
        }
    }
}
impl std::error::Error for HandshakeError {}

/// `TcpConnection.sendLocalAddress`, `:222-238`: cookie, then `short version`, `short addr_size`,
/// then the local `IpAddress` body (no flags byte — `local_addr.writeTo(os)` calls the concrete
/// type's own `writeTo`, not the generic flags-byte dispatch every other address goes through).
pub async fn write_handshake<W: AsyncWrite + Unpin>(out: &mut W, local_addr: &Address) -> Result<(), HandshakeError> {
    let mut body = Vec::new();
    local_addr.write_to(&mut body);

    let mut frame = Vec::with_capacity(4 + 2 + 2 + body.len());
    frame.extend_from_slice(&COOKIE);
    frame.extend_from_slice(&version::VERSION.to_be_bytes());
    frame.extend_from_slice(&(body.len() as u16).to_be_bytes());
    frame.extend_from_slice(&body);
    out.write_all(&frame).await?;
    out.flush().await?;
    Ok(())
}

/// `TcpConnection.readPeerAddress`, `:244-272`: reads and checks the cookie, checks the version
/// (major/minor only — `version_check_micro=false`, matching upstream's own default), reads (and
/// discards, per upstream's own comment "only needed by NioConnection") the address-size short,
/// then the peer's `IpAddress` body.
pub async fn read_handshake<R: AsyncRead + Unpin>(input: &mut R) -> Result<Address, HandshakeError> {
    let mut cookie = [0u8; 4];
    input.read_exact(&mut cookie).await?;
    if cookie != COOKIE {
        return Err(HandshakeError::BadCookie);
    }
    let mut version_buf = [0u8; 2];
    input.read_exact(&mut version_buf).await?;
    let peer_version = u16::from_be_bytes(version_buf);
    if !version::is_binary_compatible(peer_version, version::VERSION, true, false) {
        return Err(HandshakeError::IncompatibleVersion(peer_version));
    }
    let mut size_buf = [0u8; 2];
    input.read_exact(&mut size_buf).await?; // addr_size, unused here
    let addr_size = u16::from_be_bytes(size_buf) as usize;
    let mut body = vec![0u8; addr_size];
    input.read_exact(&mut body).await?;
    let mut r = crate::wire::stream::WireReader::new(&body);
    // a malformed peer address fails the handshake (upstream's `readPeerAddress` throws), never the acceptor
    address::read_ip_address_body(&mut r).map_err(|e| HandshakeError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())))
}

/// `TcpConnection.doSend`, `:168-175`: a 4-byte big-endian length, then the payload. Used both for
/// ordinary messages and for the OK/FAIL ack bytes (`TcpServer.Acceptor.handleAccept`,
/// `:126-135`, sends the ack through the very same `conn.send()`).
///
/// Length and payload reach the socket in one write: with Nagle's algorithm on (`TCP.tcp_nodelay`'s default), a
/// payload written after its length waits for the peer's delayed acknowledgement.
pub async fn write_frame<W: AsyncWrite + Unpin>(out: &mut W, data: &[u8]) -> std::io::Result<()> {
    let len = (data.len() as i32).to_be_bytes();
    if out.is_write_vectored() {
        let mut slices = [IoSlice::new(&len), IoSlice::new(data)];
        let mut left = &mut slices[..];
        while !left.is_empty() {
            let written = out.write_vectored(left).await?;
            if written == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            IoSlice::advance_slices(&mut left, written);
        }
    } else {
        let mut frame = Vec::with_capacity(len.len() + data.len());
        frame.extend_from_slice(&len);
        frame.extend_from_slice(data);
        out.write_all(&frame).await?;
    }
    out.flush().await
}

/// What is reserved for a frame before any of it has arrived; covers JGroups' default `max_bundle_size` (64000).
const MAX_UPFRONT: usize = 64 * 1024;

/// `TcpConnection.Receiver.run`, `:300-306`: `int len=in.readInt()` then that many bytes.
///
/// The length is the peer's claim. A negative one is an error, which ends the connection: it leaves no frame boundary
/// to go on from. A large one reserves no more than `MAX_UPFRONT` and grows only as its bytes arrive.
pub async fn read_frame<R: AsyncRead + Unpin>(input: &mut R) -> std::io::Result<Vec<u8>> {
    read_frame_within(input, 0).await
}

/// A frame announced as longer than `max_length`.
#[derive(Debug)]
pub(crate) struct TooLong {
    length: usize,
    max_length: usize,
}

impl std::fmt::Display for TooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the length of a message ({}) is bigger than the max accepted length ({})", self.length, self.max_length)
    }
}

impl std::error::Error for TooLong {}

/// [`read_frame`] for a server with a `max_length` (0 for none): `BaseServer.receive(Address, DataInput, int)` refuses
/// a longer frame before it reads it (JGRP-2523).
pub(crate) async fn read_frame_within<R: AsyncRead + Unpin>(input: &mut R, max_length: usize) -> std::io::Result<Vec<u8>> {
    let len = input.read_i32().await?;
    let len = usize::try_from(len)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("negative frame length {len}")))?;
    if max_length > 0 && len > max_length {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, TooLong { length: len, max_length }));
    }
    if len <= MAX_UPFRONT {
        let mut buf = vec![0u8; len];
        input.read_exact(&mut buf).await?;
        return Ok(buf);
    }
    let mut buf = Vec::with_capacity(MAX_UPFRONT);
    input.take(len as u64).read_to_end(&mut buf).await?;
    if buf.len() < len {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(buf)
}

/// Reads and interprets a 4-byte-framed OK/FAIL ack (`TcpConnection.connect`, `:103-113`).
pub async fn read_ack<R: AsyncRead + Unpin>(input: &mut R) -> Result<(), HandshakeError> {
    let bytes = read_frame(input).await?;
    if bytes == ACK_OK {
        Ok(())
    } else if bytes == ACK_FAIL {
        Err(HandshakeError::AckFailed)
    } else {
        Err(HandshakeError::UnexpectedAck(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::{TcpListener, TcpStream};

    /// Keeps what each write call was given.
    struct Writes {
        vectored: bool,
        calls: Vec<Vec<u8>>,
        /// At most this many bytes a call takes.
        most: usize,
    }

    impl AsyncWrite for Writes {
        fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            let n = buf.len().min(self.most);
            self.calls.push(buf[..n].to_vec());
            Poll::Ready(Ok(n))
        }
        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> Poll<std::io::Result<usize>> {
            let all: Vec<u8> = bufs.iter().flat_map(|b| b.to_vec()).collect();
            self.as_mut().poll_write(cx, &all)
        }
        fn is_write_vectored(&self) -> bool {
            self.vectored
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    // With Nagle's algorithm on, a length written on its own holds the payload back until the peer acknowledges it.
    #[tokio::test]
    async fn a_frame_goes_to_the_socket_in_one_write() {
        for vectored in [true, false] {
            let mut out = Writes { vectored, calls: Vec::new(), most: usize::MAX };
            write_frame(&mut out, &[7; 100]).await.unwrap();
            assert_eq!(out.calls.len(), 1, "vectored: {vectored}");
            assert_eq!(out.calls[0].len(), 104);

            let mut out = Writes { vectored, calls: Vec::new(), most: 3 };
            write_frame(&mut out, b"abcdef").await.unwrap();
            assert_eq!(out.calls.concat(), [&6_i32.to_be_bytes()[..], b"abcdef"].concat(), "vectored: {vectored}");
        }
    }

    fn ip4(a: u8, b: u8, c: u8, d: u8, port: u16) -> Address {
        Address::ip4(a, b, c, d, port)
    }

    #[tokio::test]
    async fn handshake_roundtrips_over_a_real_loopback_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let client_addr = ip4(127, 0, 0, 1, 4242);
        let client_addr_clone = client_addr.clone();
        let client = tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_r, mut w) = stream.into_split();
            write_handshake(&mut w, &client_addr_clone).await.unwrap();
        });

        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, _w) = stream.into_split();
        let peer = read_handshake(&mut r).await.unwrap();
        client.await.unwrap();
        assert_eq!(peer, client_addr);
    }

    #[tokio::test]
    async fn bad_cookie_is_rejected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_r, mut w) = stream.into_split();
            w.write_all(b"nope").await.unwrap();
            w.write_all(&[0u8; 4]).await.unwrap();
            w.flush().await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, _w) = stream.into_split();
        let err = read_handshake(&mut r).await.unwrap_err();
        assert!(matches!(err, HandshakeError::BadCookie));
    }

    #[tokio::test]
    async fn incompatible_version_is_rejected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_r, mut w) = stream.into_split();
            w.write_all(&COOKIE).await.unwrap();
            w.write_all(&99u16.to_be_bytes()).await.unwrap(); // major=0, minor=1: incompatible
            w.write_all(&0u16.to_be_bytes()).await.unwrap();
            w.flush().await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, _w) = stream.into_split();
        let err = read_handshake(&mut r).await.unwrap_err();
        assert!(matches!(err, HandshakeError::IncompatibleVersion(99)));
    }

    #[tokio::test]
    async fn frame_roundtrips() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = b"hello world".to_vec();
        let payload_clone = payload.clone();
        tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_r, mut w) = stream.into_split();
            write_frame(&mut w, &payload_clone).await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, _w) = stream.into_split();
        let got = read_frame(&mut r).await.unwrap();
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn empty_frame_roundtrips() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_r, mut w) = stream.into_split();
            write_frame(&mut w, &[]).await.unwrap();
        });
        let (stream, _) = listener.accept().await.unwrap();
        let (mut r, _w) = stream.into_split();
        let got = read_frame(&mut r).await.unwrap();
        assert!(got.is_empty());
    }

    #[tokio::test]
    async fn ack_ok_and_fail_are_distinguished() {
        for (bytes, expect_ok) in [(ACK_OK, true), (ACK_FAIL, false)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let stream = TcpStream::connect(addr).await.unwrap();
                let (_r, mut w) = stream.into_split();
                write_frame(&mut w, &bytes).await.unwrap();
            });
            let (stream, _) = listener.accept().await.unwrap();
            let (mut r, _w) = stream.into_split();
            let result = read_ack(&mut r).await;
            assert_eq!(result.is_ok(), expect_ok);
        }
    }
}
