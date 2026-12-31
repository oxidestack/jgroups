//! A frame's length is the peer's claim. A negative one ends the reading with an error (upstream: an exception in
//! `TcpConnection.Receiver.run` closes the connection) instead of a panic, and no length is allocated before the bytes
//! it announces have arrived.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};

use jgroups::transport::tcp::connection::{self, HandshakeError};
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};

/// The largest single request made of the allocator by anything in this test binary.
static LARGEST: AtomicUsize = AtomicUsize::new(0);

struct Largest;

// SAFETY: every call goes to `System` with the arguments it came with; recording a size allocates nothing.
unsafe impl GlobalAlloc for Largest {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LARGEST.fetch_max(new_size, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Largest = Largest;

const BOUND: usize = 1 << 20;

/// The reading side of a connection whose peer sends `bytes` and closes.
async fn reader_of(bytes: Vec<u8>) -> OwnedReadHalf {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
    });
    listener.accept().await.unwrap().0.into_split().0
}

fn claiming(len: i32, body: &[u8]) -> Vec<u8> {
    [&len.to_be_bytes()[..], body].concat()
}

#[tokio::test]
async fn a_negative_length_is_an_error() {
    for len in [-1, i32::MIN] {
        let mut reader = reader_of(claiming(len, b"abc")).await;
        let error = connection::read_frame(&mut reader).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "length {len}");
    }
}

#[tokio::test]
async fn a_length_beyond_what_is_sent_is_not_allocated() {
    let mut reader = reader_of(claiming(i32::MAX, b"abc")).await;
    let error = connection::read_frame(&mut reader).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    let largest = LARGEST.load(Ordering::Relaxed);
    assert!(largest < BOUND, "a single allocation of {largest} bytes");
}

/// The ack of a dialled connection is read the same way (`TcpConnection.connect`).
#[tokio::test]
async fn an_ack_of_negative_length_is_an_error() {
    let mut reader = reader_of(claiming(-1, b"")).await;
    let error = connection::read_ack(&mut reader).await.unwrap_err();
    assert!(matches!(error, HandshakeError::Io(e) if e.kind() == ErrorKind::InvalidData));
}

/// A frame larger than the first allocation still arrives whole, and the next one after it.
#[tokio::test]
async fn a_large_frame_arrives_whole() {
    let body: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
    let mut bytes = claiming(body.len() as i32, &body);
    bytes.extend(claiming(2, b"ok"));
    let mut reader = reader_of(bytes).await;
    assert_eq!(connection::read_frame(&mut reader).await.unwrap(), body);
    assert_eq!(connection::read_frame(&mut reader).await.unwrap(), b"ok");
}
