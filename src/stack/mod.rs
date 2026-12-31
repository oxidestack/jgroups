//! The protocol stack: the protocols between a channel and its transport, and how an application adds its own.
//!
//! - [`Protocol`] is one layer; [`ProtocolClass`] names it and creates it.
//! - [`add_protocol`] registers a class under an id, so that a configuration can name it.
//! - [`ProtocolStack`] is the list of protocols a channel is built from.
//! - [`RunningStack`] is a channel's stack; a protocol reaches it through its [`ProtocolContext`].
//!
//! An application's headers are registered in [`crate::wire::registry`].
//!
//! The transport is not a [`Protocol`]: it owns the connections, has nothing below it, and turns frames into messages
//! before the stack sees them.

use std::future::Future;
use std::pin::Pin;

pub(crate) mod build;
pub(crate) mod plan;
mod protocol;
mod protocol_stack;
mod registry;
mod running;
pub mod timer;
pub use build::BuildError;
pub use plan::{is_supported_protocol, supported_protocols};
pub use protocol::{Event, Protocol};
pub use protocol_stack::{Position, ProtocolStack, StackProtocol};
pub use registry::{add_protocol, protocol_id, protocol_name, ProtocolClass, MIN_CUSTOM_PROTOCOL_ID};
pub use running::{ProtocolContext, RunningStack};

/// A boxed, `Send` future, what an `async fn` of an object-safe trait returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
