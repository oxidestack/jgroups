//! Headers an application adds to the wire format: `ClassConfigurator.add(magic, class)`
//! (`upstream/src/org/jgroups/conf/ClassConfigurator.java`).
//!
//! A header names its type on the wire by a magic id. The ids of the ported headers are known at compile time and
//! matched first ([`try_read_header`](crate::wire::header::try_read_header)); an id from [`MIN_CUSTOM_MAGIC`] up is
//! looked up here. The registry is the process's, as JGroups's is: a frame is decoded before it is known which
//! protocol will take the header.

use std::sync::{Mutex, OnceLock};

use crate::wire::header::{ApplicationHeader, HeaderValue};
use crate::wire::stream::{WireError, WireReader, WireResult};

/// The first magic id an application may register (`ClassConfigurator.MIN_CUSTOM_MAGIC_NUMBER`).
pub const MIN_CUSTOM_MAGIC: i16 = 1024;
const MAX_MAGIC_VALUE: i16 = 100;

/// A registration refused: the id is reserved or taken, or the type is already registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryError(pub String);
impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for RegistryError {}

/// A list that only grows. Reading takes no lock and writes no shared memory, so a lookup per message costs the
/// other threads nothing; adding is serialized.
pub(crate) struct AppendOnly<T> {
    first: OnceLock<Box<Node<T>>>,
    adding: Mutex<()>,
}

struct Node<T> {
    value: T,
    next: OnceLock<Box<Node<T>>>,
}

impl<T> AppendOnly<T> {
    pub(crate) const fn new() -> AppendOnly<T> {
        AppendOnly { first: OnceLock::new(), adding: Mutex::new(()) }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        std::iter::successors(self.first.get(), |n| n.next.get()).map(|n| &n.value)
    }

    /// Appends `value` unless `refuse` finds a reason in an entry already there.
    pub(crate) fn add<E>(&self, value: T, refuse: impl Fn(&T) -> Option<E>) -> Result<(), E> {
        let _adding = self.adding.lock().unwrap_or_else(|e| e.into_inner());
        let mut end = &self.first;
        while let Some(node) = end.get() {
            if let Some(reason) = refuse(&node.value) {
                return Err(reason);
            }
            end = &node.next;
        }
        let _ = end.set(Box::new(Node { value, next: OnceLock::new() }));
        Ok(())
    }
}

struct HeaderClass {
    magic: i16,
    name: &'static str,
    read: fn(&mut WireReader<'_>) -> WireResult<HeaderValue>,
}

static HEADERS: AppendOnly<HeaderClass> = AppendOnly::new();

/// `ClassConfigurator.add(magic, class)`: from now on a header with the magic id [`ApplicationHeader::MAGIC_ID`] is
/// read as an `H`. Register before a channel can receive one, at start-up. A type or an id is registered once.
pub fn add_header<H: ApplicationHeader>() -> Result<(), RegistryError> {
    let (magic, name) = (H::MAGIC_ID, std::any::type_name::<H>());
    if magic < MIN_CUSTOM_MAGIC {
        return Err(RegistryError(format!("magic ID ({magic}) must be >= {MIN_CUSTOM_MAGIC}")));
    }
    let class = HeaderClass { magic, name, read: |inp| Ok(HeaderValue::application(H::try_read_from(inp)?)) };
    // the magic id is a constant of the type, so a type registered twice has its id taken too
    HEADERS.add(class, |c| {
        (c.magic == magic)
            .then(|| RegistryError(format!("key {magic} ({name}) is already in magic map; make sure that all keys are unique")))
    })
}

/// `ClassConfigurator.create(magic)` and `readFrom` for the ids no ported header has.
pub(crate) fn read_application_header(magic: i16, inp: &mut WireReader<'_>) -> WireResult<HeaderValue> {
    if let Some(class) = HEADERS.iter().find(|c| c.magic == magic) {
        return (class.read)(inp);
    }
    Err(WireError::Invalid(if magic >= MIN_CUSTOM_MAGIC {
        let map: Vec<String> = HEADERS.iter().map(|c| format!("{}={}", c.magic, c.name)).collect();
        format!("Class for magic number {magic} cannot be found, map: {{{}}}", map.join(", "))
    } else if !(0..=MAX_MAGIC_VALUE).contains(&magic) {
        format!("invalid magic number {magic}; needs to be in range [0..{MAX_MAGIC_VALUE}]")
    } else if is_assigned(magic) {
        format!("header magic id {magic} is not supported by this crate")
    } else {
        format!("Class for magic number {magic} cannot be found")
    }))
}

/// Whether `conf/jg-magic-map.xml` gives `magic` to a class.
fn is_assigned(magic: i16) -> bool {
    matches!(magic, 1 | 3..=21 | 51..=62 | 64..=69 | 71 | 72 | 74..=78 | 80 | 82..=84 | 86 | 88 | 91..=98)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_only_keeps_order_and_refuses() {
        let list = AppendOnly::new();
        for n in [3, 1, 2] {
            list.add(n, |have| (*have == n).then_some("twice")).unwrap();
        }
        assert_eq!(list.add(1, |have| (*have == 1).then_some("twice")), Err("twice"));
        assert_eq!(list.iter().copied().collect::<Vec<_>>(), [3, 1, 2]);
    }
}
