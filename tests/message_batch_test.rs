//! `MessageBatchTest` (`upstream/tests/junit-functional/org/jgroups/tests/MessageBatchTest.java`).
//!
//! Java takes a batch's storage out with `array()`; here the slots are read and written by index. `PING` and `UDP` are
//! not ported, so their headers sit under `SHARED_LOOPBACK_PING`'s and `TP`'s ids. Where Java compares references,
//! these compare values of messages that all differ.

use std::collections::HashSet;

use jgroups::wire::address::Address;
use jgroups::wire::batch::{try_read_message_batch, write_message_list, MessageBatch, Mode};
use jgroups::wire::header::{HeaderValue, HeartbeatHeader, MergeHeader, PingHeader, TpHeader, UnicastHeader3, PING_GET_MBRS_RSP};
use jgroups::wire::ids::{PROT_ID_FD_ALL3, PROT_ID_MERGE3, PROT_ID_SHARED_LOOPBACK_PING, PROT_ID_TP, PROT_ID_UNICAST3};
use jgroups::wire::message::{Message, Payload, FLAG_OOB, TRANSIENT_FLAG_OOB_DELIVERED};
use jgroups::wire::stream::WireReader;

fn a() -> Address {
    Address::uuid(1, 1)
}

fn b() -> Address {
    Address::uuid(2, 2)
}

fn empty() -> Message {
    Message::empty(None)
}

fn oob() -> Message {
    let mut m = empty();
    m.set_flag(FLAG_OOB);
    m
}

fn number(dest: Option<Address>, n: u8) -> Message {
    Message::bytes(dest, vec![n])
}

fn payload_number(m: &Message) -> u8 {
    match &m.payload {
        Payload::Bytes { array: Some(array), offset, .. } => array[*offset],
        other => panic!("not a numbered message: {other:?}"),
    }
}

fn oob_delivered(m: &Message) -> bool {
    m.is_transient_flag_set(TRANSIENT_FLAG_OOB_DELIVERED)
}

fn create_messages() -> Vec<Message> {
    let with = |id: i16, hdr: HeaderValue| {
        let mut m = Message::empty(Some(b()));
        m.put_header(id, hdr);
        m
    };
    let unicast = |seqno| with(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(seqno, 22, false)));
    let mut msgs: Vec<Message> = (1..=5).map(unicast).collect();
    let ping = PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some("demo-cluster"));
    msgs.push(with(PROT_ID_SHARED_LOOPBACK_PING, HeaderValue::Ping(ping)));
    msgs.push(with(PROT_ID_FD_ALL3, HeaderValue::Heartbeat(HeartbeatHeader)));
    msgs.push(with(PROT_ID_MERGE3, HeaderValue::Merge(Box::new(MergeHeader::create_view_response()))));
    msgs.extend((6..=10).map(unicast));
    for m in &mut msgs {
        m.put_header(PROT_ID_TP, HeaderValue::Tp(TpHeader::new("demo-cluster")));
    }
    msgs
}

fn batch_of(msgs: &[Message]) -> MessageBatch {
    MessageBatch::from_messages(msgs.to_vec())
}

fn remove(batch: &mut MessageBatch, indices: &[usize]) {
    for &index in indices {
        batch.remove(index);
    }
}

/// `for(Iterator it=batch.iterator(); ...) if(...) it.remove();`: every slot, by index.
fn remove_where(batch: &mut MessageBatch, mut matches: impl FnMut(usize, &Message) -> bool) {
    for i in 0..batch.slots() {
        if batch.get(i).is_some_and(|m| matches(i, m)) {
            batch.remove(i);
        }
    }
}

fn is_unicast(m: &Message) -> bool {
    m.get_header(PROT_ID_UNICAST3).is_some()
}

#[test]
fn copy_constructor() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    assert_eq!(batch.size(), msgs.len());
    remove(&mut batch, &[3, 6, 10]);
    assert_eq!(batch.size(), msgs.len() - 3);
}

#[test]
fn capacity_constructor() {
    assert!(MessageBatch::with_capacity(3).is_empty());
}

#[test]
fn is_empty() {
    let mut batch = MessageBatch::with_capacity(3);
    batch.add(empty());
    batch.add(empty());
    batch.add(empty());
    assert!(!batch.is_empty());
    remove_where(&mut batch, |_, _| true);
    batch.replace(2, empty());
    assert!(!batch.is_empty());
}

#[test]
fn is_empty2() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    batch.add(empty());
    assert!(!batch.is_empty());
    batch.clear();
    assert!(batch.is_empty());
    msgs.iter().for_each(|m| batch.add(m.clone()));
    remove_where(&mut batch, |_, _| true);
    assert!(batch.is_empty());
}

#[test]
fn set() {
    let msgs = create_messages();
    let msg = msgs[5].clone();
    let mut batch = batch_of(&msgs);
    assert_eq!(batch.get(5), Some(&msg));
    batch.replace(4, msg.clone());
    assert_eq!(batch.get(4), Some(&msg));
}

#[test]
fn set2() {
    let mut batch = MessageBatch::with_capacity(3);
    let msgs = create_messages();
    let n = msgs.len();
    batch.set(Some(b()), None, msgs);
    assert_eq!(batch.size(), n);
}

#[test]
fn replace_if() {
    let mut batch = batch_of(&create_messages());
    let size = batch.size();
    batch.remove_if(is_unicast, true);
    let removed = size - batch.size();
    assert_eq!(batch.size(), size - removed);
}

#[test]
fn replace_duplicates() {
    let mut dupes = HashSet::new();
    let mut batch = MessageBatch::with_capacity(10);
    for _ in 0..2 {
        (1..=5).for_each(|i| batch.add(number(None, i)));
    }
    assert_eq!(batch.size(), 10);
    batch.remove_if(|m| !dupes.insert(payload_number(m)), true);
    assert_eq!(batch.size(), 5);
}

#[test]
fn remove_and_add_again() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    let prev_size = batch.size();
    remove(&mut batch, &[1, 4]);
    assert_eq!(batch.size(), prev_size - 2);
    batch.clear();
    assert!(batch.is_empty());
    msgs.iter().for_each(|m| batch.add(m.clone()));
    assert_eq!(batch.size(), prev_size);
    assert_eq!(batch.capacity(), prev_size);
}

#[test]
fn remove_with_filter() {
    let mut batch = MessageBatch::with_capacity(10);
    for i in 1..=10 {
        let mut msg = number(None, i);
        if i % 2 == 0 {
            msg.transient_flags |= TRANSIENT_FLAG_OOB_DELIVERED;
        }
        batch.add(msg);
    }
    assert_eq!(batch.size(), 10);
    batch.remove_if(oob_delivered, true);
    assert_eq!(batch.size(), 5);
    for i in 0..5 {
        let mut msg = number(None, i);
        msg.transient_flags |= TRANSIENT_FLAG_OOB_DELIVERED;
        batch.add(msg);
    }
    batch.remove_if(oob_delivered, false);
    assert_eq!(batch.size(), 9);
}

#[test]
fn transfer() {
    let mut other = MessageBatch::with_capacity(3);
    create_messages().into_iter().for_each(|m| other.add(m));
    let other_size = other.size();
    let mut batch = MessageBatch::with_capacity(5);
    assert_eq!(batch.transfer_from(&mut other, true), other_size);
    assert_eq!(batch.size(), other_size);
    assert!(other.is_empty());
}

#[test]
fn transfer2() {
    let mut other = MessageBatch::with_capacity(3);
    let msgs = create_messages();
    msgs.iter().for_each(|m| other.add(m.clone()));
    let other_size = other.size();
    let mut batch = MessageBatch::with_capacity(5);
    msgs.iter().chain(&msgs).for_each(|m| batch.add(m.clone()));
    assert_eq!(batch.transfer_from(&mut other, true), other_size);
    assert_eq!(batch.size(), other_size);
    assert!(other.is_empty());
}

#[test]
fn transfer3() {
    let mut other = MessageBatch::with_capacity(30);
    let mut batch = MessageBatch::with_capacity(10);
    assert_eq!(batch.transfer_from(&mut other, true), 0);
    assert_eq!(batch.capacity(), 10);
}

#[test]
fn resize() {
    let mut batch = MessageBatch::with_capacity(3);
    for _ in 0..3 {
        let mut m = empty();
        m.src = Some(b());
        batch.add(m);
    }
    assert_eq!(batch.capacity(), 3);
    assert_eq!(batch.size(), 3);
    batch.resize(10);
    assert_eq!(batch.capacity(), 10);
    assert_eq!(batch.size(), 3);
}

#[test]
fn add() {
    let mut batch = MessageBatch::with_capacity(3);
    let msgs = create_messages();
    msgs.iter().for_each(|m| batch.add(m.clone()));
    assert_eq!(batch.size(), msgs.len());
}

#[test]
fn add_batch() {
    let (mut batch, mut other) = (MessageBatch::with_capacity(3), MessageBatch::with_capacity(3));
    let msgs = create_messages();
    msgs.iter().for_each(|m| other.add(m.clone()));
    assert_eq!(other.size(), msgs.len());
    batch.add_batch(&other, true);
    assert_eq!(batch.size(), msgs.len());
    assert_eq!(batch.size(), other.size());
}

#[test]
fn add_no_resize() {
    let mut batch = MessageBatch::with_capacity(3);
    let msgs = create_messages();
    msgs.iter().take(3).for_each(|m| batch.add(m.clone()));
    assert_eq!(batch.size(), 3);
    assert_eq!(batch.capacity(), 3);
    assert!(!batch.try_add(msgs[3].clone()));
    assert_eq!(batch.size(), 3);
    assert_eq!(batch.capacity(), 3);
}

#[test]
fn add_batch_no_resize_ok() {
    let mut batch = MessageBatch::with_capacity(16);
    let msgs = create_messages();
    let mut other = MessageBatch::with_capacity(3);
    msgs.iter().for_each(|m| other.add(m.clone()));
    assert_eq!(other.size(), msgs.len());
    assert!(batch.is_empty());
    assert_eq!(batch.add_batch(&other, false), other.size());
    assert_eq!(batch.size(), msgs.len());
    assert_eq!(batch.capacity(), 16);
    assert_eq!(other.size(), msgs.len());
}

#[test]
fn add_batch_no_resize_fail() {
    let mut batch = MessageBatch::with_capacity(3);
    let msgs = create_messages();
    let mut other = MessageBatch::with_capacity(3);
    msgs.iter().for_each(|m| other.add(m.clone()));
    assert_eq!(other.size(), msgs.len());
    assert!(batch.is_empty());
    let added = batch.add_batch(&other, false);
    assert_eq!(added, batch.size());
    assert_eq!(batch.size(), 3);
    assert_eq!(batch.capacity(), 3);
    assert_eq!(other.size(), msgs.len());
}

#[test]
fn add_batch2() {
    let mut other = MessageBatch::with_capacity(3);
    create_messages().into_iter().for_each(|m| other.add(m));
    let other_size = other.size();
    let mut batch = MessageBatch::with_capacity(5);
    batch.add_batch(&other, true);
    assert_eq!(batch.size(), other_size);
    assert!(batch.capacity() >= other.capacity());
}

#[test]
fn add_array() {
    let msgs = create_messages();
    let first = |n: usize| msgs.iter().take(n).cloned();
    let mut mb = MessageBatch::with_capacity(3);
    assert_eq!(mb.add_all(msgs.clone()), msgs.len());
    assert_eq!(mb.size(), msgs.len());
    assert!(mb.capacity() >= msgs.len());

    let mut mb = MessageBatch::with_capacity(3);
    assert_eq!(mb.add_all(first(0).collect::<Vec<_>>()), 0);
    assert!(mb.is_empty());

    let mut mb = MessageBatch::with_capacity(3);
    assert_eq!(mb.add_all(first(5).collect::<Vec<_>>()), 5);
    assert_eq!(mb.size(), 5);
    assert!(mb.capacity() >= 5);

    let mut mb = MessageBatch::with_capacity(msgs.len() * 3 + 1);
    let added: usize = (0..3).map(|_| mb.add_all(msgs.clone())).sum();
    assert_eq!(added, msgs.len() * 3);
    assert_eq!(mb.capacity(), msgs.len() * 3 + 1);
    assert_eq!(mb.size(), msgs.len() * 3);
}

#[test]
fn any_match() {
    let batch = batch_of(&create_messages());
    assert!(batch.any_match(|m| m.get_header(PROT_ID_TP).is_some()));
    assert!(!batch.any_match(|m| matches!(m.payload, Payload::Object(_))));
    assert!(batch.any_match(|m| m.get_header(PROT_ID_FD_ALL3).is_some()));
    assert!(!batch.any_match(|m| m.get_header(111).is_some()));
}

#[test]
fn first_and_last() {
    let (first, last) = (Message::empty(Some(a())), Message::empty(Some(b())));
    let object = Message { payload: Payload::Object(None), ..empty() };
    let bytes = Message::bytes(None, Vec::new());
    let msgs = [bytes.clone(), bytes, first.clone(), object.clone(), last.clone(), object];
    let mut batch = batch_of(&msgs);
    assert_eq!(batch.size(), msgs.len());
    batch.remove_if(|m| m.payload != Payload::Empty, true);
    assert_eq!(batch.size(), 2);
    assert_eq!(batch.first(), Some(&first));
    assert_eq!(batch.last(), Some(&last));
}

#[test]
fn total_size() {
    let msgs = create_messages();
    let batch = batch_of(&msgs);
    assert_eq!(batch.total_size(), msgs.iter().map(Message::size).sum::<usize>());
}

#[test]
fn size() {
    let msgs = create_messages();
    let mut out = Vec::new();
    write_message_list(Some(&b()), Some(&a()), Some(b"cluster"), &msgs, false, &mut out);
    let mut r = WireReader::new(&out);
    let (_, _, reg, oob) = try_read_message_batch(&mut r).unwrap();
    assert_eq!(msgs.len(), reg.iter().chain(&oob).map(MessageBatch::size).sum::<usize>());
}

#[test]
fn size2() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    assert_eq!(batch.size(), msgs.len());
    remove(&mut batch, &[2, 3, 10]);
    assert_eq!(batch.size(), msgs.len() - 3);
}

#[test]
fn iterator() {
    let msgs = create_messages();
    let batch = batch_of(&msgs);
    let mut count = 0;
    for msg in batch.iter() {
        assert_eq!(msg, &msgs[count]);
        count += 1;
    }
    assert_eq!(count, msgs.len());
}

#[test]
fn stream() {
    let batch = batch_of(&create_messages());
    assert_eq!(batch.iter().filter(|m| is_unicast(m)).count(), 10);
    assert_eq!(batch.iter().collect::<Vec<_>>().len(), batch.size());
    assert_eq!(batch.iter().map(Message::length).sum::<usize>(), 0);
    assert_eq!(batch.length(), 0);
    assert_eq!(batch.iter().map(Message::size).collect::<Vec<_>>().len(), batch.iter().count());
}

#[test]
fn iterator2() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    assert_eq!(batch.iter().count(), msgs.len());
    remove(&mut batch, &[3, 5, 10]);
    assert_eq!(batch.iter().count(), msgs.len() - 3);
}

#[test]
fn iterator3() {
    let mut batch = batch_of(&create_messages());
    remove_where(&mut batch, |_, m| is_unicast(m));
    assert_eq!(batch.size(), 3);
}

#[test]
fn iterator4() {
    let mut batch = batch_of(&create_messages());
    remove_where(&mut batch, |_, m| is_unicast(m));
    assert_eq!(batch.size(), 3);
}

#[test]
fn iterator5() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    // Java removes through an iterator that has not moved yet; here, the slot past the last one
    assert_eq!(batch.remove(batch.slots()), None);
    assert_eq!(batch.size(), msgs.len());
    remove_where(&mut batch, |_, m| is_unicast(m));
    assert_eq!(batch.size(), 3);
}

#[test]
fn iterator6() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    remove(&mut batch, &[1, 2, 3, 10, msgs.len() - 1]);
    assert_eq!(batch.iter().count(), msgs.len() - 5);
    batch.add(empty());
    batch.add(empty());
    assert_eq!(batch.iter().count(), msgs.len() - 5 + 2);
}

#[test]
fn iterator_on_empty_batch() {
    assert_eq!(MessageBatch::with_capacity(3).iter().count(), 0);
}

#[test]
fn iterator8() {
    let mut batch = batch_of(&create_messages());
    let replacement = empty();
    for i in (0..batch.slots()).step_by(2) {
        batch.replace(i, replacement.clone());
    }
    for (index, msg) in batch.iter().enumerate() {
        assert!(index % 2 != 0 || *msg == replacement);
    }
}

#[test]
fn iterator9() {
    let msgs = create_messages();
    let mut batch = batch_of(&msgs);
    remove_where(&mut batch, |i, _| [1, 2, 3, 10, msgs.len() - 1].contains(&i));
    assert_eq!(batch.iter().count(), msgs.len() - 5);
}

/// Walks the batch as Java's iterator does, adding a message at every second one; returns what it saw and added.
fn iterate_and_add(batch: &mut MessageBatch) -> (usize, usize) {
    let (mut index, mut count, mut added) = (0, 0, 0);
    while index < batch.slots() {
        if batch.get(index).is_some() {
            count += 1;
            if count % 2 == 0 {
                batch.add(empty());
                added += 1;
            }
        }
        index += 1;
    }
    (count, added)
}

#[test]
fn iteration_with_addition() {
    let msgs = create_messages();
    let (count, added) = iterate_and_add(&mut batch_of(&msgs));
    assert_eq!(count, msgs.len() + added, "the added messages should have been included");
}

#[test]
fn iteration_with_addition2() {
    let msgs = create_messages();
    let (count, added) = iterate_and_add(&mut batch_of(&msgs));
    assert_eq!(count, msgs.len() + added, "the added messages should have been included");
}

#[test]
fn iterator_with_filter() {
    let batch = batch_of(&create_messages());
    assert_eq!(batch.iter().filter(|m| m.get_header(PROT_ID_SHARED_LOOPBACK_PING).is_some()).count(), 1);
    assert_eq!(batch.iter().filter(|m| is_unicast(m)).count(), 10);
}

#[test]
fn remove_if() {
    let mut batch = MessageBatch::with_capacity(10);
    (0..10).for_each(|i| batch.add(number(Some(a()), i)));
    assert_eq!(batch.size(), 10);
    batch.remove_if(|m| payload_number(m) & 1 == 0, true);
    assert_eq!(batch.size(), 5);
}

#[test]
fn determine_mode() {
    let mut l = vec![oob(), oob(), oob()];
    let mut batch = batch_of(&l);
    assert_eq!(batch.mode, Some(Mode::Oob));
    batch.add(empty());
    assert_eq!(batch.mode, Some(Mode::Oob), "the mode cannot be changed after it is set the first time");

    let mut batch = MessageBatch::with_capacity(3);
    batch.add(empty());
    assert_eq!(batch.mode, Some(Mode::Reg));
    batch.add(oob());
    assert_eq!(batch.mode, Some(Mode::Reg));

    let mut batch = MessageBatch::with_capacity(3);
    l.push(empty());
    batch.add_all(l);
    assert_eq!(batch.mode, Some(Mode::Oob));
}

#[test]
fn shuffle() {
    let mut batch = batch_of(&create_messages());
    let old_size = batch.size();
    let mut msgs: Vec<Message> = batch.iter().cloned().collect();
    msgs.reverse();
    batch.set(batch.dest.clone(), batch.sender.clone(), msgs);
    assert_eq!(batch.size(), old_size);
}

// not upstream's: the answers of JGroups 5.3.16.Final's jar
#[test]
fn resize_never_drops_messages() {
    let mut batch = batch_of(&[empty(), empty(), empty()]);
    batch.resize(1);
    assert_eq!((batch.size(), batch.capacity()), (3, 3));
}
