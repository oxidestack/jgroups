//! `BitsTest` (`upstream/tests/junit-functional/org/jgroups/tests/BitsTest.java`). Where upstream reads and writes a
//! `byte[]` at an offset, this goes through [`WireWrite`] and [`WireReader`], which write the same big-endian bytes.

use jgroups::wire::bits::{
    read_int_compressed, read_long_compressed, size_int, size_long, try_read_ascii_string, try_read_string,
    write_ascii_string, write_int_compressed, write_long_compressed, write_string,
};
use jgroups::wire::stream::{WireReader, WireWrite};

fn written(write: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut out = Vec::new();
    write(&mut out);
    out
}

#[test]
fn ascii_string() {
    let strings: [Option<&[u8]>; 3] = [None, Some(b"hello world"), Some(b"1")];
    for s in strings {
        let buf = written(|out| write_ascii_string(s, out));
        assert_eq!(try_read_ascii_string(&mut WireReader::new(&buf)).unwrap(), s);
    }
}

#[test]
fn string() {
    for s in [None, Some("hello world"), Some("1")] {
        let buf = written(|out| write_string(s, out));
        assert_eq!(try_read_string(&mut WireReader::new(&buf)).unwrap().as_deref(), s);
    }
}

#[test]
#[allow(clippy::approx_constant)] // upstream's values
fn float() {
    for f in [-3.421f32, 0.0, 3.14] {
        let buf = written(|out| out.write_f32(f));
        assert_eq!(WireReader::new(&buf).read_f32(), f);
    }
}

#[test]
#[allow(clippy::approx_constant)] // upstream's values
fn double() {
    for d in [-3.421f64, 0.0, 3.14, 0.001, 322649.26635] {
        let buf = written(|out| out.write_f64(d));
        assert_eq!(WireReader::new(&buf).read_f64(), d);
    }
}

#[test]
fn char() {
    for c in ['b', '\u{fc}', '\u{dc}', '\u{eb}'] {
        let buf = written(|out| out.write_char(c));
        assert_eq!(buf.len(), 2);
        assert_eq!(WireReader::new(&buf).read_char(), c);
    }
}

#[test]
fn short() {
    for s in [0i16, -100, 200, i16::MIN, i16::MAX] {
        let buf = written(|out| out.write_i16(s));
        assert_eq!(buf.len(), 2);
        assert_eq!(WireReader::new(&buf).read_i16(), s);
    }
}

#[test]
fn int() {
    for i in [0, -100, 200, i32::MIN, i32::MAX] {
        let buf = written(|out| out.write_i32(i));
        assert_eq!(buf.len(), 4);
        assert_eq!(WireReader::new(&buf).read_i32(), i);
    }
}

#[test]
fn int_compressed() {
    for i in [0, 200, 322649, i32::MIN, i32::MAX] {
        let buf = written(|out| write_int_compressed(i, out));
        assert_eq!(read_int_compressed(&mut WireReader::new(&buf)), i);
        assert_eq!(buf.len(), size_int(i));
    }
}

#[test]
fn long() {
    for i in [0, -100, 200, 322649, i64::MIN, i64::MAX] {
        let buf = written(|out| out.write_i64(i));
        assert_eq!(buf.len(), 8);
        assert_eq!(WireReader::new(&buf).read_i64(), i);
    }
}

#[test]
fn long_compressed() {
    for i in [0, -100, 200, 322649, i64::MIN, i64::MAX] {
        let buf = written(|out| write_long_compressed(i, out));
        assert_eq!(read_long_compressed(&mut WireReader::new(&buf)), i);
        assert_eq!(buf.len(), size_long(i));
    }
}
