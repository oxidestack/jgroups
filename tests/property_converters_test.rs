//! `PropertyConvertersTest` (`upstream/tests/junit-functional/org/jgroups/tests/PropertyConvertersTest.java`):
//! primitive attribute values are converted to their types and written as they were given.

use jgroups::stack::ProtocolStack;

#[test]
fn primitive_types() {
    let stack = ProtocolStack::from_xml(
        r#"<config><TCP tcp_nodelay="true" port_range="322649" conn_expire_time="322649"/></config>"#,
    )
    .unwrap();
    let tcp = &stack.effective_attributes().unwrap()[0];
    assert_eq!(tcp.get("tcp_nodelay"), Some("true")); // boolean
    assert_eq!(tcp.get("port_range"), Some("322649")); // int
    assert_eq!(tcp.get("conn_expire_time"), Some("322649")); // long
}
