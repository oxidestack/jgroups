//! `ByteArrayDataInputOutputStreamTest`
//! (`upstream/tests/junit-functional/org/jgroups/tests/ByteArrayDataInputOutputStreamTest.java`). The output stream is
//! a `Vec<u8>` written through [`WireWrite`], the input stream a [`WireReader`].

use jgroups::wire::bits::{
    read_long_compressed, read_long_sequence, size_utf, write_long_compressed, write_long_sequence,
};
use jgroups::wire::stream::{WireError, WireReader, WireWrite};

/// `buf` of 100 bytes with "Bela" at `at`.
fn bela_at(at: usize) -> [u8; 100] {
    let mut buf = [0u8; 100];
    buf[at..at + 4].copy_from_slice(b"Bela");
    buf
}

#[test]
fn constructors() {
    let mut out = Vec::with_capacity(32);
    let tmp = b"hello world";
    out.write_i32(tmp.len() as i32);
    out.extend_from_slice(tmp);

    let mut inp = WireReader::new(&out);
    let length = inp.read_i32() as usize;
    let mut tmp2 = vec![0; length];
    inp.read_into(&mut tmp2);
    assert_eq!(length, tmp.len());
    assert_eq!(tmp2, tmp);
}

#[test]
fn limit() {
    let mut buf = [0u8; 100];
    buf[..4].copy_from_slice(b"Bela");
    let inp = WireReader::new(&buf);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (0, 100, 100));

    let mut inp = WireReader::with_range(&buf, 0, 4);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (0, 4, 100));
    let mut tmp = [0; 4];
    inp.read_into(&mut tmp);
    assert_eq!(&tmp, b"Bela");
}

#[test]
fn offset_and_limit() {
    let buf = bela_at(10);
    let mut inp = WireReader::with_range(&buf, 10, 4);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (10, 14, 100));
    let mut tmp = [0; 4];
    inp.read_into(&mut tmp);
    assert_eq!(&tmp, b"Bela");
}

#[test]
fn offset_and_limit_2() {
    let data = *b"0123456789";
    let mut out = Vec::with_capacity(4);
    out.extend_from_slice(&data[6..10]);
    assert_eq!(out, data[6..10]);
}

#[test]
fn read_beyond_limit() {
    let buf = bela_at(10);
    let mut inp = WireReader::with_range(&buf, 10, 4);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (10, 14, 100));
    let mut tmp = [0; 5];
    assert!(matches!(inp.read_fully(&mut tmp), Err(WireError::Underflow { .. })));

    inp.set_position(10).unwrap();
    for _ in 0..4 {
        inp.read();
    }
    assert_eq!(inp.read(), None);
}

#[test]
fn advance() {
    let buf = bela_at(10);
    let mut inp = WireReader::with_range(&buf, 10, 4);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (10, 14, 100));
    assert!(inp.advance(5).is_err());
}

#[test]
fn advance_2() {
    let buf = b"Bela";
    let mut inp = WireReader::new(buf);
    assert_eq!((inp.position(), inp.limit(), inp.capacity()), (0, 4, 4));
    assert!(inp.advance(5).is_err());
}

#[test]
fn position() {
    let buf = bela_at(10);
    let mut inp = WireReader::with_range(&buf, 10, 4);
    inp.set_position(13).unwrap();
    // `checkBounds` refuses the limit itself; upstream only asserts the exception's type if one is thrown
    assert!(inp.set_position(14).is_err());
    assert_eq!(inp.position(), 13);
}

#[test]
fn expanding() {
    let mut out = Vec::with_capacity(1);
    for i in b'A'..b'A' + 20 {
        out.write_byte(i);
    }
    assert_eq!(out.len(), 20);
    for _ in 0..5 {
        out.extend_from_slice(&[0; 20]);
    }
    assert_eq!(out.len(), 120);
}

#[test]
fn expanding_2() {
    let mut out = Vec::with_capacity(1);
    out.extend_from_slice(b"bela");
    assert_eq!(out, b"bela");

    let mut out = Vec::with_capacity(1);
    out.write_bool(true);
    out.write_bool(false);
    assert_eq!(out.len(), 2);

    let mut out = Vec::with_capacity(1);
    out.write_i16(22);
    out.write_i16(23);
    assert_eq!(out.len(), 4);

    let mut out = Vec::with_capacity(1);
    out.write_i32(23);
    out.write_i32(24);
    assert_eq!(out.len(), 8);
}

#[test]
fn expanding_3() {
    let mut out = Vec::with_capacity(1024);
    out.write_i32(1);
    assert_eq!(out.len(), 4);
    out.extend_from_slice(&[0; 1024]);
    assert_eq!(out.len(), 1028);
    out.extend_from_slice(&[0; 512]);
    assert_eq!(out.len(), 1028 + 512);
}

#[test]
fn skip_bytes() {
    let buf = *b"hello world";
    let mut inp = WireReader::new(&buf);
    assert_eq!(inp.position(), 0);
    assert_eq!((inp.skip_bytes(6), inp.position()), (6, 6));
    assert_eq!((inp.skip_bytes(0), inp.position()), (0, 6));
    assert_eq!((inp.skip_bytes(-1), inp.position()), (0, 6));
    assert_eq!((inp.skip_bytes(5), inp.position()), (5, 11));
    inp.set_position(6).unwrap();
    assert_eq!((inp.skip_bytes(20), inp.position()), (5, 11));
}

#[test]
fn read() {
    let buf = *b"bela";
    let mut inp = WireReader::new(&buf);
    for b in buf {
        assert_eq!(inp.read(), Some(b));
    }
    assert_eq!(inp.read(), None);

    let mut inp = WireReader::with_range(&buf, 2, 2);
    assert_eq!(inp.read(), Some(b'l'));
    assert_eq!(inp.read(), Some(b'a'));
    assert_eq!(inp.read(), None);
}

#[test]
fn read_fully() {
    let name = b"Bela";
    let mut inp = WireReader::new(name);
    let mut buf = [0; 10];
    assert_eq!(inp.read_into(&mut buf), Some(4));
    assert_eq!(inp.position(), 4);
    inp.set_position(0).unwrap();
    assert!(matches!(inp.read_fully(&mut buf), Err(WireError::Underflow { .. })));
}

#[test]
fn byte() {
    let mut out = Vec::with_capacity(i8::MAX as usize * 2);
    for i in i8::MIN..=i8::MAX {
        out.write_byte(i as u8);
    }
    let mut inp = WireReader::new(&out);
    for i in i8::MIN..=i8::MAX {
        assert_eq!(inp.read_i8(), i);
    }
}

#[test]
fn unsigned_byte() {
    let mut out = Vec::with_capacity(20);
    let bytes: [i8; 6] = [-100, -50, 0, 1, 100, 127];
    for b in bytes {
        out.write_byte(b as u8);
    }
    let mut inp = WireReader::new(&out);
    for b in bytes {
        assert_eq!(i32::from(inp.read_byte()), i32::from(b) & 0xff);
    }
}

#[test]
fn boolean() {
    let mut out = Vec::with_capacity(2);
    out.write_bool(true);
    out.write_bool(false);
    let mut inp = WireReader::new(&out);
    assert!(inp.read_bool());
    assert!(!inp.read_bool());
}

#[test]
fn short() {
    let mut out = Vec::with_capacity(i16::MAX as usize * 4 + 10);
    for i in i16::MIN..=i16::MAX {
        out.write_i16(i);
    }
    let mut inp = WireReader::new(&out);
    for i in i16::MIN..=i16::MAX {
        assert_eq!(inp.read_i16(), i);
    }
}

#[test]
fn unsigned_short() {
    let mut out = Vec::with_capacity(20);
    out.write_i16(-22);
    out.write_i16(22);
    let mut inp = WireReader::new(&out);
    assert_eq!(inp.read_i16(), -22);
    assert_eq!(inp.read_i16(), 22);
    inp.set_position(0).unwrap();
    assert_eq!(inp.read_u16_be(), 65514);
    assert_eq!(inp.read_u16_be(), 22);
}

#[test]
fn char() {
    let chars = || (0..500u32).map(|i| char::from_u32('a' as u32 + i).unwrap());
    let mut out = Vec::with_capacity(1024);
    chars().for_each(|c| out.write_char(c));
    let mut inp = WireReader::new(&out);
    for c in chars() {
        assert_eq!(inp.read_char(), c);
    }
}

#[test]
fn int() {
    let numbers = [i32::MIN, -322649, -500, 0, 1, 100, 322649, i32::MAX];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| out.write_i32(i));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(inp.read_i32(), i);
    }
}

#[test]
fn long() {
    let numbers = [i64::MIN, -322649, -500, 0, 1, 100, 322649, i64::MAX];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| out.write_i64(i));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(inp.read_i64(), i);
    }
}

#[test]
fn compressed_long() {
    let numbers = [i64::MIN, -500, 0, 1, 100, i64::MAX];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| write_long_compressed(i, &mut out));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(read_long_compressed(&mut inp), i);
    }
}

#[test]
fn compressed_long_sequence() {
    let numbers = [0, 1, 100, 322649, i64::MAX - 1000];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| write_long_sequence(i, i + 100, &mut out));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(read_long_sequence(&mut inp), (i, i + 100));
    }
}

#[test]
fn float() {
    let numbers = [-322649.25f32, 100.7531, 0.0, 1.0, 2.75, 3.1425, 322649.0, 322649.75];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| out.write_f32(i));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(inp.read_f32(), i);
    }
}

#[test]
fn double() {
    let numbers = [-322649.25f64, 100.7531, 0.0, 1.5, 2.75, 3.1425, 322649.0, 322649.75];
    let mut out = Vec::with_capacity(1024);
    numbers.iter().for_each(|&i| out.write_f64(i));
    let mut inp = WireReader::new(&out);
    for i in numbers {
        assert_eq!(inp.read_f64(), i);
    }
}

#[test]
fn write_bytes() {
    let name = "Bela";
    let mut out = Vec::with_capacity(2);
    out.write_bytes(name);
    assert_eq!(out.len(), name.len());
    let mut inp = WireReader::new(&out);
    let mut tmp = vec![0; name.len()];
    assert_eq!(inp.read_into(&mut tmp), Some(name.len()));
    assert_eq!(tmp, name.as_bytes());
}

#[test]
fn write_chars() {
    let name = "Bela";
    let mut out = Vec::with_capacity(2);
    out.write_chars(name);
    assert_eq!(out.len(), name.len() * 2);
    let mut inp = WireReader::new(&out);
    let tmp: String = (0..name.len()).map(|_| inp.read_char()).collect();
    assert_eq!(tmp, name);
}

/// `writeUTF`, the position against `Bits.sizeUTF`, and `readUTF`.
fn utf(name: Option<&str>) {
    let mut out = Vec::with_capacity(2);
    out.write_utf(name);
    assert_eq!(out.len(), size_utf(name.unwrap_or("")), "{name:?}");
    assert_eq!(WireReader::new(&out).try_read_utf().unwrap().as_deref(), name);
}

#[test]
fn utf_ascii() {
    let mut out = Vec::with_capacity(2);
    out.write_utf(Some("Bela"));
    assert_eq!(out.len(), "Bela".len() + 2);
    assert_eq!(WireReader::new(&out).try_read_utf().unwrap().as_deref(), Some("Bela"));
}

#[test]
fn utf_with_double_byte_char() {
    utf(Some("Bela\u{9c}")); // Java's "Bela\234" is an octal escape
}

#[test]
fn utf_with_double_byte_char_2() {
    utf(Some("Bela\u{110}")); // "Bela\420"
    utf(Some(""));
    utf(None);
}

#[test]
fn read_line() {
    let s = "Gallia est omnis divisa in partes tres,\n\rquarum unam incolunt Belgae,\naliam Aquitani,\
             \ntertiam qui ipsorum lingua Celtae, nostra Galli appellantur";
    let mut inp = WireReader::new(s.as_bytes());
    let lines: Vec<String> = std::iter::from_fn(|| inp.read_line()).collect();
    assert_eq!(lines.len(), 4, "{lines:?}");
}
