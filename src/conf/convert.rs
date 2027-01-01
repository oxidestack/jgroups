//! Property converters TCP/TCPPING's attributes need. Port of the relevant branches of
//! `upstream/src/org/jgroups/conf/PropertyConverters.java:160-216` (`Default.convert`) and
//! `util/Util.java:2576-2615` (`readBytes`/`readBytesInteger`/`readBytesLong`).
//!
//! Not ported: `float`/`double`/`byte`/enum/`InetAddress`-with-scope-fixup converters (nothing in
//! this crate's protocol set declares a field of those types) and every other `@Property`
//! converter class in the file (`NetworkInterfaceList`, `BindInterface`, etc. — used by protocols
//! this crate does not run).

use std::time::Duration;

/// A property value that does not convert to the type its protocol declares, with JGroups's message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConvertError(pub String);

impl std::fmt::Display for ConvertError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for ConvertError {}

/// `Boolean.parseBoolean` — case-insensitive `"true"`/anything else is false, never an error
/// (matches the JDK method this stands in for, unlike Rust's `str::parse::<bool>`).
pub fn parse_bool(value: &str) -> bool {
    value.eq_ignore_ascii_case("true")
}

/// `Util.readBytesInteger`: a numeric literal (parsed as `f64`, so `"1.5k"` is valid, as upstream
/// allows) with an optional `k`/`kb`/`m`/`mb`/`g`/`gb` suffix (case-insensitive), k=1000,
/// m=1,000,000, g=1,000,000,000 — decimal, not binary (`Util.java:2617-2618`'s own comment on why).
pub fn read_bytes_i32(input: &str) -> Result<i32, ConvertError> {
    Ok(read_bytes_f64(input)? as i32)
}

/// `Util.readBytesLong`: [`read_bytes_i32`]'s syntax, as an `i64`.
pub fn read_bytes_i64(input: &str) -> Result<i64, ConvertError> {
    Ok(read_bytes_f64(input)? as i64)
}

/// `Util.readBytesDouble`: a number `Double.parseDouble` takes, with the factor of the first `k`, `m` or `g` in it;
/// what follows that letter is not looked at. The messages are the `NumberFormatException`'s.
pub(crate) fn read_bytes_f64(input: &str) -> Result<f64, ConvertError> {
    let lower = input.trim().to_lowercase();
    let (number, factor) = [('k', 1e3), ('m', 1e6), ('g', 1e9)]
        .iter()
        .find_map(|(suffix, factor)| lower.find(*suffix).map(|at| (&lower[..at], *factor)))
        .unwrap_or((&lower, 1.0));
    let number = number.trim();
    // `d` and `f` are the type suffixes Java's parser takes; Rust's `inf` and `nan` are not Java's
    let digits = number.strip_suffix(['d', 'f']).unwrap_or(number);
    let java = digits.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e'));
    match digits.parse::<f64>() {
        Ok(n) if java => Ok(n * factor),
        _ if number.is_empty() => Err(ConvertError("empty String".into())),
        _ => Err(ConvertError(format!("For input string: {number:?}"))),
    }
}

/// `Util.readDurationLong` in milliseconds: a decimal number with the factor of the first `ms`, `s`, `m`, `h` or `d`
/// found, in that order. `None` for what is not one.
pub(crate) fn read_millis(input: &str) -> Option<i64> {
    let lower = input.trim().to_ascii_lowercase();
    let suffixes = [("ms", 1.0), ("s", 1e3), ("m", 6e4), ("h", 36e5), ("d", 864e5)];
    let (number, factor) = suffixes
        .iter()
        .find_map(|(suffix, factor)| lower.find(suffix).map(|at| (&lower[..at], *factor)))
        .unwrap_or((&lower, 1.0));
    // a `BigDecimal`: no spaces, no type suffix
    let decimal = number.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e'));
    let millis = number.parse::<f64>().ok().filter(|_| decimal)? * factor;
    millis.is_finite().then_some(millis as i64)
}

/// `Util.readDurationLong` for the times a protocol takes, which are not negative: a number with an optional `ms`,
/// `s`, `m`, `h` or `d`, milliseconds without one.
pub fn read_duration(input: &str) -> Option<Duration> {
    u64::try_from(read_millis(input)?).ok().map(Duration::from_millis)
}

/// `Util.parseCommaDelimitedStrings` as used by the comma-delimited-hosts and bind_addr
/// converters: trims each token, drops empty ones.
pub fn parse_comma_delimited(value: &str) -> Vec<String> {
    value.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bool_true_variants() {
        assert!(parse_bool("true"));
        assert!(parse_bool("TRUE"));
        assert!(parse_bool("True"));
    }

    #[test]
    fn bool_anything_else_is_false() {
        assert!(!parse_bool("false"));
        assert!(!parse_bool("yes"));
        assert!(!parse_bool(""));
    }

    #[test]
    fn plain_integer() {
        assert_eq!(read_bytes_i32("60000").unwrap(), 60000);
    }

    #[test]
    fn k_suffix_is_1000() {
        assert_eq!(read_bytes_i32("60k").unwrap(), 60000);
        assert_eq!(read_bytes_i32("60K").unwrap(), 60000);
    }

    #[test]
    fn m_suffix_is_1_000_000() {
        assert_eq!(read_bytes_i64("2m").unwrap(), 2_000_000);
        assert_eq!(read_bytes_i64("2M").unwrap(), 2_000_000);
    }

    #[test]
    fn fractional_numeric_part() {
        assert_eq!(read_bytes_i32("1.5k").unwrap(), 1500);
    }

    #[test]
    fn invalid_value_errors() {
        assert!(read_bytes_i32("not-a-number").is_err());
    }

    #[test]
    fn comma_delimited_trims_and_drops_empty() {
        assert_eq!(
            parse_comma_delimited(" a , b ,,c"),
            vec!["a".to_string(), "b".to_string(), "c".to_string()]
        );
    }
}
