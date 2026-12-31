//! Port of `upstream/tests/junit-functional/org/jgroups/tests/ClassConfiguratorTest.java`.

use std::sync::Arc;

use jgroups::stack::{add_protocol, protocol_id, protocol_name, Protocol, ProtocolClass};

const ID: i16 = 512;

struct MyProtocol;
impl Protocol for MyProtocol {}

// testAddProtocol
#[test]
fn add_protocol_registers_the_id_and_the_class() {
    add_protocol(ID, ProtocolClass::new("org.jgroups.tests.MyProtocol", |_, _| Ok(Arc::new(MyProtocol)))).unwrap();
    assert_eq!(protocol_id("org.jgroups.tests.MyProtocol"), ID);
    assert_eq!(protocol_name(ID), Some("org.jgroups.tests.MyProtocol"));
}
