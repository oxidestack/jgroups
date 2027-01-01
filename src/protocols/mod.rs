//! Protocols above the transport: `discovery::` (TCPPING, DNS_PING), `gms::`, `fc::`/`frag2`,
//! `fd_all3`/`fd_sock2`/`verify_suspect2`/`merge3`/`gms::merger` and `nakack2`/`unicast3`/`stable`.

pub mod discovery;
pub mod fc;
pub mod fd_all3;
pub mod fd_sock2;
pub mod frag2;
pub mod frag4;
pub mod gms;
pub mod merge3;
pub mod nakack2;
pub mod red;
pub mod stable;
pub mod unicast3;
pub mod verify_suspect2;

use crate::wire::address::Address;

/// Where a member that stays over a reconnect is: its logical address and the one its transport listens at.
struct MemberAddress(std::sync::RwLock<(Address, Address)>);

impl MemberAddress {
    fn new(logical: Address, physical: Address) -> MemberAddress {
        MemberAddress(std::sync::RwLock::new((logical, physical)))
    }
    fn get(&self) -> std::sync::RwLockReadGuard<'_, (Address, Address)> {
        self.0.read().unwrap_or_else(|e| e.into_inner())
    }
    fn logical(&self) -> Address {
        self.get().0.clone()
    }
    fn physical(&self) -> Address {
        self.get().1.clone()
    }
    fn is(&self, logical: &Address) -> bool {
        self.get().0 == *logical
    }
    fn set(&self, logical: &Address, physical: &Address) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = (logical.clone(), physical.clone());
    }
}
