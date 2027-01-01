//! Ports `ExtendedUUIDTest` (`upstream/tests/junit-functional/org/jgroups/tests/ExtendedUUIDTest.java`) without its two
//! RELAY address types. A value is opaque bytes, so upstream's serialized Java objects are byte strings here, and a
//! `null` value is an empty one.

use jgroups::util::name_cache::set_print_function;
use jgroups::wire::address::{try_read_address, write_address, Address, PutError};
use jgroups::wire::stream::WireReader;

/// `RELAY.can_become_site_master_flag`.
const CAN_BECOME_SITE_MASTER: i16 = 1;

fn random(name: &str) -> Address {
    Address::random_extended_uuid(Some(name))
}

/// The bare `writeTo` body, as `Util.streamableToByteBuffer` writes it.
fn body(uuid: &Address) -> Vec<u8> {
    let mut out = Vec::new();
    uuid.write_to(&mut out);
    out
}

/// Marshals `uuid` and reads it back; `serializedSize` is the number of bytes written.
fn copy_by_wire(uuid: &Address) -> Address {
    assert_eq!(uuid.serialized_size(), body(uuid).len());
    let mut out = Vec::new();
    write_address(Some(uuid), &mut out);
    let mut input = WireReader::new(&out);
    let read = try_read_address(&mut input).unwrap().unwrap();
    assert!(input.is_empty());
    read
}

fn key(i: i32) -> String {
    i.to_string()
}

#[test]
fn test_creation() {
    let uuid = random("A");
    assert!(matches!(uuid, Address::ExtendedUuid { flags: 0, .. }));
    assert_eq!(uuid.print_name(), "A");
}

fn flags() -> Address {
    let mut uuid = random("A");
    uuid.set_flag(CAN_BECOME_SITE_MASTER).set_flag(2).set_flag(4);
    assert!(uuid.is_flag_set(CAN_BECOME_SITE_MASTER));
    assert!(uuid.is_flag_set(2));
    assert!(uuid.is_flag_set(4));
    uuid.clear_flag(2);
    assert!(!uuid.is_flag_set(2));
    uuid
}

#[test]
fn test_flags() {
    flags();
}

/// Upstream's `FlagsUUID`, the superclass, has no type of its own here: the flags are an `ExtendedUUID`'s.
#[test]
fn test_flags_2() {
    let uuid = flags();
    let uuid2 = copy_by_wire(&uuid);
    assert_eq!(uuid, uuid2);
}

#[test]
fn test_put() {
    let mut uuid = random("A");
    uuid.put("name", "Bela").unwrap().put("age", [49]).unwrap().put("bool", [1]).unwrap();
    assert!(uuid.key_exists("name"));
    assert!(uuid.key_exists("bool"));
    assert_eq!(uuid.get("age"), Some(&[49][..]));
}

#[test]
fn test_add_contents() {
    let mut a = random("A");
    a.set_flag(1);
    a.put("name", "Bela").unwrap().put("age", [49]).unwrap().put("bool", [1]).unwrap();
    let mut b = random("B");
    b.set_flag(2).set_flag(4);
    b.put("one", []).unwrap().put("two", "two").unwrap().put("name", "Michelle").unwrap();
    a.add_contents(&b).unwrap();
    for flag in [1, 2, 4] {
        assert!(a.is_flag_set(flag));
    }
    for key in ["name", "age", "bool", "one", "two"] {
        assert!(a.key_exists(key));
    }
    assert_eq!(a.get("two"), Some(&b"two"[..]));
    assert_eq!(a.get("name"), Some(&b"Bela"[..]));
}

#[test]
fn test_remove() {
    let mut uuid = random("A");
    for i in 1..=10 {
        uuid.put(key(i), "tmp").unwrap();
    }
    assert_eq!(uuid.remove(key(5)).as_deref(), Some(&b"tmp"[..]));
    assert_eq!(uuid.get(key(5)), None);
    assert_eq!(uuid.get(key(7)), Some(&b"tmp"[..]));
    uuid.remove(key(7));
    assert!(uuid.key_exists(key(8)));
}

#[test]
fn test_resize() {
    let mut uuid = random("A");
    for i in 1000..=1005 {
        uuid.put(key(i), "tmp").unwrap();
        assert!(uuid.key_exists(key(i)));
    }
}

#[test]
fn test_resize_beyond_255() {
    let mut uuid = random("A");
    for i in 1..=0xff {
        uuid.put(key(i), "tmp").unwrap();
    }
    assert_eq!(uuid.put(key(256), "tmp").err(), Some(PutError::Full));
}

#[test]
fn test_copy() {
    let mut uuid = random("A");
    uuid.set_flag(16).set_flag(32);
    uuid.put("name", "Bela").unwrap().put("age", [49]).unwrap().put("bool", [1]).unwrap();

    let uuid2 = uuid.clone();
    assert_eq!(uuid, uuid2);
    assert!(uuid2.is_flag_set(16) && uuid2.is_flag_set(32));
    assert_eq!(uuid2.entries().len(), 3);
    for key in ["name", "age", "bool"] {
        assert!(uuid2.key_exists(key));
    }
}

#[test]
fn test_marshalling() {
    let mut uuid = random("A");
    uuid.set_flag(16).set_flag(32);
    uuid.put("name", "Bela").unwrap().put("age", [49]).unwrap().put("bool", [1]).unwrap();
    let uuid2 = copy_by_wire(&uuid);
    assert!(uuid2.is_flag_set(16));
    assert!(uuid2.is_flag_set(32));
    for key in ["name", "age", "bool"] {
        assert!(uuid2.key_exists(key));
    }
}

#[test]
fn test_marshalling_null_hash_map() {
    let uuid = random("A");
    copy_by_wire(&uuid);
}

#[test]
fn test_marshalling_large_values() {
    let mut uuid = random("A");
    for i in 1..=5 {
        uuid.put(key(i), [0; 250]).unwrap();
    }
    let uuid2 = copy_by_wire(&uuid);
    for i in 1..=5 {
        assert_eq!(uuid.get(key(i)).map(<[u8]>::len), Some(250));
        assert_eq!(uuid2.get(key(i)).map(<[u8]>::len), Some(250));
    }
}

#[test]
fn test_marshalling_with_null_values() {
    let mut uuid = random("A");
    let value = b"Bela";
    for i in 1..=5 {
        uuid.put(key(i), if i % 2 == 0 { &value[..] } else { &[] }).unwrap();
    }
    let uuid2 = copy_by_wire(&uuid);
    for address in [&uuid, &uuid2] {
        for i in 1..=5 {
            let val = address.get(key(i));
            if i % 2 != 0 {
                assert_eq!(val, None);
            } else {
                assert_eq!(val.map(<[u8]>::len), Some(value.len()));
            }
        }
    }
}

#[test]
fn test_marshalling_with_removal() {
    let mut uuid = random("A");
    for i in 1..=10 {
        uuid.put(key(i), "Bela").unwrap();
    }
    assert_eq!(uuid.entries().len(), 10);

    for i in (2..=10).step_by(2) {
        uuid.remove(key(i));
    }
    assert_eq!(uuid.entries().len(), 5);

    let uuid2 = copy_by_wire(&uuid);
    assert_eq!(uuid2.entries().len(), 5);
    for i in 1..=10 {
        assert_eq!(uuid2.key_exists(key(i)), i % 2 != 0);
    }
}

/// The print function is process-wide: no other test here puts an entry and then prints.
#[test]
fn test_print_function() {
    let mut uuid = random("A");
    uuid.put("name", "Bela").unwrap();

    fn value(e: &Address) -> String {
        String::from_utf8_lossy(e.get("name").unwrap_or_default()).into_owned()
    }

    assert_eq!(uuid.print_name(), "A(name=Bela)");

    set_print_function(Some(value));
    assert_eq!(uuid.print_name(), "Bela");

    let mut uuid2 = random("B");
    uuid2.put("name", "Sabine").unwrap();
    assert_eq!(uuid2.print_name(), "Sabine");

    set_print_function(None);
    assert_eq!(uuid.print_name(), "A(name=Bela)");
}

/// What `ExtendedUUID.toString` of JGroups 5.3.16 printed for these: flags as a signed `int`, a value of 20 bytes or
/// more as its length. An empty value prints as `null`, which is how JGroups prints one it has received.
#[test]
fn an_extended_uuid_prints_as_java_prints_it() {
    let mut uuid = random("A");
    assert_eq!(uuid.print_name(), "A");
    uuid.set_flag(1);
    assert_eq!(uuid.print_name(), "A (flags=1)");
    uuid.put("name", "Bela").unwrap().put("n", []).unwrap().put("19", [b'x'; 19]).unwrap().put("20", [b'x'; 20]).unwrap();
    assert_eq!(uuid.print_name(), "A (flags=1)(name=Bela, n=null, 19=xxxxxxxxxxxxxxxxxxx, 20=20 bytes)");
    let mut high = random("A");
    high.set_flag(i16::MIN).set_flag(1);
    assert!(high.is_flag_set(i16::MIN));
    assert_eq!(high.print_name(), "A (flags=-32767)");
}
