//! `SizeTest` (`upstream/tests/junit-functional/org/jgroups/tests/SizeTest.java`): the declared serialized size of
//! everything on the wire against the bytes written. Where upstream reads the object back, so does this, and
//! compares the whole of it.

use jgroups::protocols::discovery::PingData;
use jgroups::wire::address::{self, Address};
use jgroups::wire::header::{
    FC_REPLENISH, FD_SOCK2_CONNECT_RSP, FD_SOCK2_SUSPECT, FcHeader, FdSock2Header, FragHeader, GMS_JOIN_REQ,
    GMS_JOIN_RSP, GMS_MERGE_REQ, GMS_MERGE_RSP, GmsHeader, HeaderValue, MergeHeader, MergeId, NakAckHeader2,
    PING_GET_MBRS_REQ, PING_GET_MBRS_RSP, PingHeader, REQCORR_REQ, REQCORR_RSP, RequestCorrelatorHeader, STABILITY,
    STABLE_GOSSIP, StableHeader, TP_RTT_REQ,
    TP_RTT_RSP, TpHeader, UnicastHeader3, ViewId, try_read_header,
};
use jgroups::wire::stream::WireReader;
use jgroups::wire::view::{DeltaView, Digest, JoinRsp, MergeView, View};

fn written(write: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut out = Vec::new();
    write(&mut out);
    out
}

fn header(hdr: HeaderValue) {
    let bytes = written(|out| hdr.write_to(out));
    assert_eq!(hdr.serialized_size(), bytes.len(), "{hdr:?}");
    let mut inp = WireReader::new(&bytes);
    assert_eq!(try_read_header(hdr.magic_id(), &mut inp).unwrap(), hdr);
    assert!(inp.is_empty(), "{hdr:?}");
}

fn addr(n: i64) -> Address {
    Address::uuid(n, n)
}

fn addrs(count: i64) -> Vec<Address> {
    (1..=count).map(addr).collect()
}

/// An `IpAddress` of the local host: what `new IpAddress(port)` takes.
fn local(port: u16) -> Address {
    Address::ip4(127, 0, 0, 1, port)
}

#[test]
fn tp_header() {
    header(HeaderValue::Tp(TpHeader::new("DemoChannel")));
    header(HeaderValue::Tp(TpHeader { flag: TP_RTT_REQ, index: 4, ..TpHeader::new("DemoChannel") }));
    header(HeaderValue::Tp(TpHeader { flag: TP_RTT_RSP, index: 4, ..TpHeader::new("DemoChannel") }));
}

#[test]
fn ping_header() {
    header(HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("bla"))));
    header(HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_RSP)));
    header(HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_RSP).cluster_name(None)));
    header(HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some("cluster"))));
}

#[test]
fn ping_data() {
    let full = PingData::full(Some(addr(1)), true, Some("A"), Some(local(7500))).coord(true);
    for data in [
        PingData::new(None, false),
        PingData::new(Some(addr(1)), true),
        full.clone(),
        full.mbrs(vec![addr(2), addr(3)]),
    ] {
        let bytes = written(|out| data.write_to(out));
        assert_eq!(data.serialized_size(), bytes.len(), "{data:?}");
    }
}

#[test]
fn digest() {
    // both of upstream's cases are a MutableDigest sized with its members: one set, one left at zero
    for digest in [Digest { entries: vec![(addr(1), 200, 205), (addr(2), 104, 105)] }, Digest::zero(&addrs(2))] {
        let bytes = written(|out| digest.write_to(true, out));
        assert_eq!(digest.serialized_size(true), bytes.len(), "{digest:?}");
    }
}

#[test]
fn nakack_header() {
    header(HeaderValue::NakAck(NakAckHeader2::create_message_header(322649)));
    header(HeaderValue::NakAck(NakAckHeader2::create_xmit_request_header(addr(1))));
    header(HeaderValue::NakAck(NakAckHeader2::create_xmit_response_header()));
}

#[test]
fn unicast3_header() {
    let unicast = |h| header(HeaderValue::Unicast(h));
    unicast(UnicastHeader3::create_data_header(322649, 127, false));
    unicast(UnicastHeader3::create_data_header(322649, i16::MAX, false));
    unicast(UnicastHeader3::create_data_header(322649, i16::MAX - 10, true));
    for timestamp in [0, 100, i64::MAX - 1, i64::MAX, i64::MAX.wrapping_add(100)] {
        unicast(UnicastHeader3::create_send_first_seqno_header(timestamp as i32));
    }
    unicast(UnicastHeader3::create_ack_header(322649, 2, 500600));
    unicast(UnicastHeader3::create_xmit_req_header());
}

#[test]
fn stable_header() {
    let view_id = Some(ViewId { creator: Some(addr(1)), id: 1 });
    header(HeaderValue::Stable(Box::new(StableHeader { kind: STABLE_GOSSIP, view_id })));
    header(HeaderValue::Stable(Box::new(StableHeader { kind: STABILITY, view_id: None })));
}

#[test]
fn address_vector() {
    let mut list = Vec::new();
    for port in [None, Some(1111), Some(2222)] {
        list.extend(port.map(local));
        assert_eq!(address::size_addresses(&list), written(|out| address::write_addresses(&list, out)).len());
    }
}

#[test]
fn view_id() {
    for vid in [
        ViewId { creator: None, id: 0 },
        ViewId { creator: Some(addr(1)), id: 0 },
        ViewId { creator: Some(addr(1)), id: 322649 },
    ] {
        assert_eq!(vid.serialized_size(), written(|out| vid.write_to(out)).len(), "{vid:?}");
    }
}

#[test]
fn merge_id() {
    for (initiator, id) in [(1, 1), (2, 2), (3, 3), (3, 4), (3, 5)] {
        let merge_id = MergeId { initiator: Some(addr(initiator)), id };
        assert_eq!(merge_id.serialized_size(), written(|out| merge_id.write_to(out)).len(), "{merge_id:?}");
    }
}

fn view(v: &View) {
    let bytes = written(|out| v.write_to(out));
    assert_eq!(v.serialized_size(), bytes.len());
    assert_eq!(&View::try_read_from(&mut WireReader::new(&bytes)).unwrap(), v);
}

fn delta(v: &DeltaView) {
    let bytes = written(|out| v.write_to(out));
    assert_eq!(v.serialized_size(), bytes.len());
    assert_eq!(&DeltaView::try_read_from(&mut WireReader::new(&bytes)).unwrap(), v);
}

fn merged(v: &MergeView) {
    let bytes = written(|out| v.write_to(out));
    assert_eq!(v.serialized_size(), bytes.len());
    assert_eq!(&MergeView::try_read_from(&mut WireReader::new(&bytes)).unwrap(), v);
}

#[test]
fn plain_view() {
    for count in 1..=3 {
        view(&View::create(addr(1), 322649, addrs(count)));
    }
}

#[test]
fn delta_view() {
    let v1 = View::create(addr(1), 1, addrs(4));
    let v2 = View::create(addr(1), 2, vec![addr(1), addr(2), addr(5), addr(6)]);
    let (joined, left) = View::diff(Some(&v1), &v2);
    delta(&DeltaView::new(v2.view_id, v1.view_id, left, joined));
}

#[test]
fn large_view() {
    let v = View::create(addr(1), 1, addrs(1000));
    view(&v);
    let new_view_id = ViewId { creator: Some(addr(1)), id: 2 };
    delta(&DeltaView::new(new_view_id, v.view_id, vec![addr(5), addr(6)], vec![addr(1001), addr(1002)]));
}

#[test]
fn merge_view() {
    for count in 0..=2 {
        merged(&MergeView::new(View::create(addr(1), 322649, addrs(count)), Vec::new()));
    }
}

#[test]
fn merge_view_2() {
    let [a, b, c, d, e, f] = [1, 2, 3, 4, 5, 6].map(addr);
    let subgroups = vec![
        View::create(a.clone(), 1, vec![a.clone(), b.clone(), c.clone()]),
        View::create(d.clone(), 2, vec![d.clone()]),
        View::create(e.clone(), 3, vec![e.clone(), f.clone()]),
    ];
    merged(&MergeView::new(View::create(a, 5, addrs(6)), subgroups));
}

#[test]
fn merge_view_3() {
    let [a, b, c, d, e, f] = [1000, 2000, 3000, 4000, 5000, 6000].map(local);
    let m3 = vec![e.clone(), f.clone()];
    // the second and fourth subgroups are MergeViews upstream, written as plain views
    let subgroups = vec![
        View::create(a.clone(), 1, vec![a.clone(), b.clone(), c.clone()]),
        View::create(d.clone(), 2, vec![d.clone()]),
        View::create(e.clone(), 3, m3.clone()),
        View::create(e.clone(), 4, m3),
    ];
    merged(&MergeView::new(View::create(a.clone(), 5, vec![a, b, c, d, e, f]), subgroups));
}

#[test]
fn merge_view_with_merge_views_as_subgroups() {
    let [a, b, c, d] = [1, 2, 3, 4].map(addr);
    let subgroups = vec![
        View::create(a.clone(), 2, vec![a.clone(), b]),
        View::create(c.clone(), 2, vec![c, d]),
    ];
    merged(&MergeView::new(View::create(a, 3, addrs(4)), subgroups));
}

#[test]
fn merge_view_with_non_matching_subgroups() {
    let [a, b, c, d, e, f] = [1, 2, 3, 4, 5, 6].map(addr);
    let subgroups = vec![
        View::create(a.clone(), 4, vec![a.clone(), b.clone(), c.clone()]),
        View::create(d.clone(), 4, vec![d.clone(), e.clone(), f.clone()]),
    ];
    // E is missing
    let full = vec![a.clone(), b.clone(), c.clone(), d.clone(), f.clone()];
    merged(&MergeView::new(View::create(a.clone(), 5, full), subgroups.clone()));
    // D, the second subgroup's creator, is missing
    merged(&MergeView::new(View::create(a.clone(), 5, vec![a, b, c, e, f]), subgroups));
}

#[test]
fn large_merge_view() {
    let members = addrs(100);
    let (first, second) = members.split_at(50);
    let subgroups = [first, second].map(|half| View::create(half[0].clone(), 5, half.to_vec())).to_vec();
    merged(&MergeView::new(View::create(first[0].clone(), 6, members.clone()), subgroups));
}

#[test]
fn merge_header() {
    let view_id = ViewId { creator: Some(addr(1)), id: 22 };
    let info = MergeHeader::create_info_bare(view_id.clone());
    for hdr in [
        MergeHeader { kind: 0, view_id: None, logical_name: None, physical_addr: None },
        info.clone(),
        MergeHeader { logical_name: Some("A".into()), ..info },
        MergeHeader::create_info(view_id, "A", local(5002)),
        MergeHeader::create_view_request(),
        MergeHeader::create_view_response(),
    ] {
        header(HeaderValue::Merge(Box::new(hdr)));
    }
}

fn join_rsp(rsp: JoinRsp) {
    let bytes = written(|out| rsp.write_to(out));
    assert_eq!(rsp.serialized_size(), bytes.len());
    assert_eq!(JoinRsp::try_read_from(&mut WireReader::new(&bytes)).unwrap(), rsp);
}

#[test]
fn join_rsp_small() {
    let v = View::create(addr(1), 55, addrs(3));
    let digest = Digest { entries: vec![(addr(1), 1000, 1050), (addr(2), 700, 700), (addr(3), 0, 0)] };
    join_rsp(JoinRsp::success(v.clone(), digest));
    join_rsp(JoinRsp { view: Some(v), digest: None, fail_reason: None });
    join_rsp(JoinRsp::failure("boom"));
}

#[test]
fn large_join_rsp() {
    let v = View::create(addr(1), 53, addrs(1000));
    let digest = Digest { entries: v.members.iter().map(|m| (m.clone(), 70000, 100000)).collect() };
    join_rsp(JoinRsp::success(v.clone(), digest));
    join_rsp(JoinRsp { view: Some(v), digest: None, fail_reason: None });
}

#[test]
fn gms_header() {
    header(HeaderValue::Gms(Box::new(GmsHeader::with_member(GMS_JOIN_REQ, addr(1), true))));
    header(HeaderValue::Gms(Box::new(GmsHeader::new(GMS_JOIN_RSP))));
    header(HeaderValue::Gms(Box::new(GmsHeader::new(GMS_MERGE_REQ))));
    header(HeaderValue::Gms(Box::new(GmsHeader::new(GMS_MERGE_RSP))));
}

#[test]
fn fc_header() {
    header(HeaderValue::Fc(FcHeader { kind: FC_REPLENISH }));
}

#[test]
fn frag_header() {
    let mut hdr = FragHeader::new(322649, 1, 10);
    header(HeaderValue::Frag(hdr));
    hdr.needs_deserialization = true;
    header(HeaderValue::Frag(hdr));
}

fn address(a: &Address) {
    let bytes = written(|out| a.write_to(out));
    assert_eq!(a.serialized_size(), bytes.len(), "{a:?}");
    // behind its flags byte, as every address travels
    let bytes = written(|out| address::write_address(Some(a), out));
    assert_eq!(address::size(Some(a)), bytes.len(), "{a:?}");
    assert_eq!(address::try_read_address(&mut WireReader::new(&bytes)).unwrap().as_ref(), Some(a));
}

// `new IpAddress()`: no host, port 0
#[test]
fn ip_address() {
    address(&Address::IpAddressNoHost { port: 0 });
}

// `new IpAddress(5555, false)`: a port and no host
#[test]
fn ip_address_3() {
    address(&Address::IpAddressNoHost { port: 5555 });
}

#[test]
fn ip_address_1() {
    address(&local(5555));
}

#[test]
fn ip_address_with_high_port() {
    address(&local(65535));
}

#[test]
fn ip_address_2() {
    address(&local(3456));
}

#[test]
fn write_address() {
    address(&Address::random_uuid());
    address(&local(7500));
    address(&local(5678));
}

#[test]
fn write_addresses() {
    let lists = [
        (0..3).map(|_| Address::random_uuid()).collect::<Vec<_>>(),
        vec![local(7500), Address::ip4(192, 168, 1, 5, 4444), local(5674)],
    ];
    for list in lists {
        let bytes = written(|out| address::write_addresses(&list, out));
        assert_eq!(address::size_addresses(&list), bytes.len());
        assert_eq!(address::try_read_addresses(&mut WireReader::new(&bytes)).unwrap(), Some(list));
    }
}

#[test]
fn uuid() {
    address(&Address::random_uuid());
}

#[test]
fn request_correlator_header() {
    let hdr = |kind, req_id, corr_id| header(HeaderValue::RequestCorrelator(RequestCorrelatorHeader { kind, req_id, corr_id }));
    hdr(REQCORR_REQ, 0, 1000);
    hdr(REQCORR_RSP, 322649, 356);
}

// the `FD_SOCK2` half of testFdHeaders; `FD_SOCK` is not ported
#[test]
fn fd_sock2_headers() {
    let two = vec![local(5555), local(6666)];
    let hdr = |kind, mbrs: &[Address], cluster: Option<&str>, server: Option<Address>| {
        HeaderValue::FdSock2(Box::new(FdSock2Header {
            kind,
            mbrs: mbrs.to_vec(),
            cluster: cluster.map(str::to_string),
            server,
        }))
    };
    header(hdr(FD_SOCK2_SUSPECT, &[], None, None));
    header(hdr(FD_SOCK2_SUSPECT, &two, None, None));
    header(hdr(FD_SOCK2_CONNECT_RSP, &[], None, Some(local(5555))));
    header(hdr(
        FD_SOCK2_CONNECT_RSP,
        &[],
        Some("demo"),
        Some(local(5555)),
    ));
}
