//! A `HashMap` for the addresses every message is looked up by.
//!
//! The standard hasher, SipHash, takes as long over an address as the rest of a lookup. An address comes from the
//! network, so its hash has to stay unpredictable: this one folds multiplications with two secrets of the process.

use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::OnceLock;

/// `std::collections::HashMap` with [`FastState`].
pub(crate) type HashMap<K, V> = std::collections::HashMap<K, V, FastState>;

/// Makes [`FastHasher`]s with the secrets of this process.
#[derive(Clone, Copy)]
pub struct FastState([u64; 2]);

impl Default for FastState {
    fn default() -> FastState {
        static SECRETS: OnceLock<[u64; 2]> = OnceLock::new();
        FastState(*SECRETS.get_or_init(|| {
            let random = RandomState::new();
            // odd: a multiplication by it loses nothing
            [random.hash_one(0u8), random.hash_one(1u8) | 1]
        }))
    }
}

impl BuildHasher for FastState {
    type Hasher = FastHasher;
    fn build_hasher(&self) -> FastHasher {
        FastHasher { hash: self.0[0], secret: self.0[1] }
    }
}

/// See the module.
pub struct FastHasher {
    hash: u64,
    secret: u64,
}

impl FastHasher {
    fn fold(&mut self, word: u64) {
        let product = u128::from(self.hash ^ word) * u128::from(self.secret);
        self.hash = (product as u64) ^ ((product >> 64) as u64);
    }
}

impl Hasher for FastHasher {
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.fold(u64::from_le_bytes(word));
        }
        self.fold(bytes.len() as u64);
    }
    fn write_u8(&mut self, n: u8) {
        self.fold(n.into());
    }
    fn write_u16(&mut self, n: u16) {
        self.fold(n.into());
    }
    fn write_u32(&mut self, n: u32) {
        self.fold(n.into());
    }
    fn write_u64(&mut self, n: u64) {
        self.fold(n);
    }
    fn write_usize(&mut self, n: usize) {
        self.fold(n as u64);
    }
    fn finish(&self) -> u64 {
        // a last round: a difference in the last word reaches every bit
        let product = u128::from(self.hash) * u128::from(self.secret.rotate_left(32) | 1);
        (product as u64) ^ ((product >> 64) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::address::Address;
    use std::collections::HashSet;

    // The map picks its bucket by the low bits of a hash and tells the entries of a bucket apart by the top seven.
    #[test]
    fn addresses_that_differ_in_one_number_spread_over_the_buckets() {
        let state = FastState::default();
        let close: [fn(i64) -> Address; 3] =
            [|n| Address::uuid(n, 0), |n| Address::uuid(0, n), |n| Address::ip4(10, 0, (n >> 8) as u8, n as u8, 7800)];
        for address in close {
            let hashes: Vec<u64> = (0..4096).map(|n| state.hash_one(address(n))).collect();
            let low: HashSet<u64> = hashes.iter().map(|h| h % 4096).collect();
            let top: HashSet<u64> = hashes.iter().map(|h| h >> 57).collect();
            // 4096 random draws from as many buckets leave about 2590 of them used
            assert!(low.len() > 2200, "{} buckets", low.len());
            assert_eq!(top.len(), 128);
        }
    }

    #[test]
    fn a_plain_and_an_extended_uuid_of_the_same_bits_are_one_key() {
        let extended = Address::ExtendedUuid { most_sig_bits: 1, least_sig_bits: 2, flags: 7, entries: Vec::new() };
        assert_eq!(FastState::default().hash_one(Address::uuid(1, 2)), FastState::default().hash_one(extended));
    }
}
