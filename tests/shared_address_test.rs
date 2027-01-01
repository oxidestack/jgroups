//! An address read once and copied into many places: how much the copies of one frame may hold.

use jgroups::wire::address::Address;
use jgroups::wire::batch::{try_read_message_batch, write_message_list};
use jgroups::wire::message::Message;
use jgroups::wire::stream::WireReader;
use jgroups::wire::header::ViewId;
use jgroups::wire::view::{MergeView, View};

/// An address with the largest data an `ExtendedUUID` holds: about 128 KiB.
fn large() -> Address {
    Address::ExtendedUuid { most_sig_bits: 1, least_sig_bits: 2, flags: 0, entries: vec![(vec![1; 255], vec![2; 255]); 255] }
}

fn batch(src: &Address, messages: usize) -> Vec<u8> {
    let msgs: Vec<Message> = (0..messages)
        .map(|_| {
            let mut m = Message::empty(None);
            m.src = Some(src.clone());
            m
        })
        .collect();
    let mut out = Vec::new();
    write_message_list(None, Some(src), None, &msgs, true, None, &mut out);
    out
}

fn merge_view(member: &Address, subgroups: usize) -> Vec<u8> {
    let view = View { view_id: ViewId { creator: Some(Address::uuid(1, 1)), id: 2 }, members: vec![member.clone()] };
    let subgroup = View { view_id: ViewId { creator: Some(member.clone()), id: 1 }, members: vec![member.clone()] };
    let mut out = Vec::new();
    MergeView::new(view, vec![subgroup; subgroups]).write_to(&mut out);
    out
}

#[test]
fn a_batch_does_not_copy_a_large_sender_address_without_limit() {
    assert!(try_read_message_batch(&mut WireReader::new(&batch(&large(), 4))).is_ok());
    assert!(try_read_message_batch(&mut WireReader::new(&batch(&large(), 1000))).is_err());
    // an ordinary address is copied into any number of messages
    assert!(try_read_message_batch(&mut WireReader::new(&batch(&Address::uuid(3, 3), 1000))).is_ok());
}

#[test]
fn a_merge_view_does_not_copy_a_large_member_address_without_limit() {
    assert!(MergeView::try_read_from(&mut WireReader::new(&merge_view(&large(), 4))).is_ok());
    assert!(MergeView::try_read_from(&mut WireReader::new(&merge_view(&large(), 500))).is_err());
    assert!(MergeView::try_read_from(&mut WireReader::new(&merge_view(&Address::uuid(3, 3), 500))).is_ok());
}
