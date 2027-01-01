//! `${VAR:default}` substitution, port of `upstream/src/org/jgroups/util/Util.java` (`substituteVariable(String,
//! Properties)` and `_getProperty`).
//!
//! A name is looked up in the application's [`Properties`] (Java's system properties), then in the environment. A name
//! may be a comma separated list of alternatives. A variable without a value and without a default disappears, and a
//! value that comes out empty is no value at all. As in JGroups 5.3.16 there is no escape, and a `${` met before the
//! previous one closed leaves the previous one as text.

use super::Properties;

/// [`substitute_with`] from the environment alone.
pub fn substitute_variable(val: &str) -> Option<String> {
    substitute_with(val, &Properties::new())
}

/// `val` with its variables replaced; `None` when nothing is left. One pass: what a value brings in is not looked at
/// again.
pub fn substitute_with(val: &str, properties: &Properties) -> Option<String> {
    let mut out = String::with_capacity(val.len());
    // where the text of the open `${` starts in `val`
    let mut open: Option<usize> = None;
    let mut chars = val.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        match c {
            '$' if chars.peek().is_some_and(|(_, next)| *next == '{') => {
                chars.next();
                if let Some(previous) = open {
                    out.push_str(&val[previous..at]);
                }
                open = Some(at);
            }
            '}' if open.is_some() => {
                let start = open.take().unwrap_or(at);
                if let Some(value) = get_property(&val[start + 2..at], properties) {
                    out.push_str(&value);
                }
            }
            _ if open.is_none() => out.push(c),
            _ => {}
        }
    }
    if let Some(start) = open {
        out.push_str(&val[start..]);
    }
    (!out.is_empty()).then_some(out)
}

/// `spec` is `NAME` or `NAME:default`.
fn get_property(spec: &str, properties: &Properties) -> Option<String> {
    let (names, default) = match spec.split_once(':') {
        Some((names, default)) => (names, Some(default.trim())),
        None => (spec, None),
    };
    for name in names.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(v) = lookup(name, properties) {
            return Some(v);
        }
    }
    default.map(str::to_string)
}

/// `System.getProperty(name)`, then `System.getenv(name)`.
pub(super) fn lookup(name: &str, properties: &Properties) -> Option<String> {
    properties.get(name).cloned().or_else(|| std::env::var(name).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_variable_is_unchanged() {
        assert_eq!(substitute_variable("plain value").as_deref(), Some("plain value"));
    }

    #[test]
    fn resolves_from_environment() {
        // SAFETY: test-local env mutation, single-threaded per-test via serial execution is not
        // guaranteed by cargo, so use a name unlikely to collide.
        unsafe { std::env::set_var("JGROUPS_RS_TEST_VAR_142", "resolved") };
        assert_eq!(substitute_variable("${JGROUPS_RS_TEST_VAR_142}").as_deref(), Some("resolved"));
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142") };
    }

    #[test]
    fn falls_back_to_default_when_unset() {
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142_UNSET") };
        assert_eq!(
            substitute_variable("${JGROUPS_RS_TEST_VAR_142_UNSET:fallback}").as_deref(),
            Some("fallback")
        );
    }

    #[test]
    fn unresolved_without_default_disappears() {
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142_UNSET2") };
        assert_eq!(
            substitute_variable("prefix-${JGROUPS_RS_TEST_VAR_142_UNSET2}-suffix").as_deref(),
            Some("prefix--suffix")
        );
    }

    #[test]
    fn embedded_in_larger_string() {
        unsafe { std::env::set_var("JGROUPS_RS_TEST_VAR_142_HOST", "10.0.0.1") };
        assert_eq!(
            substitute_variable("${JGROUPS_RS_TEST_VAR_142_HOST}[7800]").as_deref(),
            Some("10.0.0.1[7800]")
        );
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142_HOST") };
    }

    #[test]
    fn comma_delimited_alternatives_tried_in_order() {
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142_A") };
        unsafe { std::env::set_var("JGROUPS_RS_TEST_VAR_142_B", "second") };
        assert_eq!(
            substitute_variable("${JGROUPS_RS_TEST_VAR_142_A,JGROUPS_RS_TEST_VAR_142_B:def}").as_deref(),
            Some("second")
        );
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_VAR_142_B") };
    }
}
