//! `DNS_PING` with SRV records: a member is found by its record's port, against a name server of the test's.

mod channel_support;
mod dns_support;

use channel_support::*;
use dns_support::Zone;
use jgroups::wire::address::Address;

#[tokio::test]
async fn a_member_is_found_by_the_port_of_its_srv_record() {
    let (server, zone) = dns_support::serve(Zone::new().a("member.example", [127, 0, 0, 1].into()));
    // a port range that cannot find the other member: only the record's port does
    let xml = format!(
        "<config><TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/>\
         <dns.DNS_PING dns_address=\"{server}\" dns_record_type=\"SRV\" dns_query=\"_jgroups._tcp.example\"/>\
         <pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"2000\"/></config>"
    );
    let a = channel(&xml, "A").await;
    a.connect("dns.srv").await.unwrap();
    let Address::IpAddress { port, .. } = a.physical_address() else { panic!("TCP listens on an IP address") };
    {
        let mut zone = zone.lock().unwrap();
        let records = std::mem::take(&mut *zone);
        *zone = records.srv("_jgroups._tcp.example", port, "member.example");
    }
    let b = channel(&xml, "B").await;
    assert_eq!(b.connect("dns.srv").await.unwrap().size(), 2);
    close(&[&b, &a]).await;
}
