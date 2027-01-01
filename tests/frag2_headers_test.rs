//! What `FRAG2` does with a fragment header that cannot be right. The expected outcomes are the jar's
//! (`upstream-tools/frag2-probe`); the memory one announcement of fragments may cost is measured here.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use jgroups::protocols::frag2::{Frag2, Frag2Config};
use jgroups::stack::AsyncProtocol;
use jgroups::wire::address::Address;
use jgroups::wire::header::{FragHeader, HeaderValue};
use jgroups::wire::ids::PROT_ID_FRAG2;
use jgroups::wire::message::{Message, Payload};

const VECTORS: &str = include_str!("vectors/frag2_headers.vectors");

/// The system allocator, noting the largest block this thread asked for. It refuses a huge one, so that a receiver
/// that sizes a table by an announced count aborts the test instead of taking the machine's memory.
struct Measuring;

const REFUSED: usize = 256 << 20;

thread_local!(static LARGEST: Cell<usize> = const { Cell::new(0) });

// SAFETY: every block comes from and goes back to `System` with the layout it was given; a refusal is a null
// pointer, which `GlobalAlloc` allows.
unsafe impl GlobalAlloc for Measuring {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = LARGEST.try_with(|l| l.set(l.get().max(layout.size())));
        if layout.size() > REFUSED {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract is passed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System.alloc` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Measuring = Measuring;

fn fragment(id: i64, index: i32, count: i32) -> Message {
    let letter = b'a' + (index.max(0) % 26) as u8;
    let mut msg = Message::bytes(None, vec![letter]);
    msg.src = Some(Address::uuid(1, 1));
    msg.put_header(PROT_ID_FRAG2, HeaderValue::Frag(FragHeader::new(id, index, count)));
    msg
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    line.split(' ').find_map(|f| f.strip_prefix(name)?.strip_prefix('=')).unwrap_or_else(|| panic!("no {name}: {line}"))
}

#[tokio::test]
async fn every_recorded_header_is_answered_as_the_jar_answers_it() {
    let mut receiver = (String::new(), Frag2::new(Frag2Config::default()));
    for line in VECTORS.lines() {
        let (header, outcome) = line.split_once(" -> ").expect("a vector line");
        if receiver.0 != field(header, "case") {
            receiver = (field(header, "case").to_string(), Frag2::new(Frag2Config::default()));
        }
        let number = |name| field(header, name).parse::<i32>().expect("a number");
        let msg = fragment(i64::from(number("id")), number("index"), number("count"));
        let delivered = receiver.1.up_message(Address::uuid(9, 9), msg).await.map(|(_, m)| match m.payload {
            Payload::Bytes { array: Some(a), offset, length } => String::from_utf8_lossy(&a[offset..offset + length]).into_owned(),
            other => panic!("{line}: unexpected payload {other:?}"),
        });
        // Where the jar logs or throws, nothing is delivered either.
        assert_eq!(delivered.as_deref(), outcome.strip_prefix("delivered "), "{line}");
    }
}

#[tokio::test]
async fn an_announced_fragment_count_allocates_nothing_by_itself() {
    for count in [100_000, 100_000_000, i32::MAX] {
        let frag2 = Frag2::new(Frag2Config::default());
        let msg = fragment(1, 0, count);
        LARGEST.set(0);
        assert!(frag2.up_message(Address::uuid(9, 9), msg).await.is_none());
        let largest = LARGEST.get();
        assert!(largest < 16 << 10, "count {count}: a block of {largest} bytes for one fragment of one byte");
    }
}
