//! Test-supporting utilities that also happen to be useful to embedders.
//!
//! These types are always compiled (not gated behind a feature flag) but
//! are designed to have zero cost when not actively in use — see
//! [`faults::FaultController::inject`], which is a single atomic load on
//! the fast path.
//!
//! Nothing in this module is load-bearing for correctness; it exists so
//! tests can exercise crash / IO-error paths deterministically.

pub mod faults;
pub mod onyx_model;
pub mod two_copies;

/// The mapping of an uncompressed 4 KiB block, different in every field that
/// can be for different `n`.
pub fn l2p_value(n: u64) -> crate::L2pValue {
    let mut v = [0; crate::paged::LEAF_VALUE_SIZE];
    v[0..8].copy_from_slice(&n.to_be_bytes());
    v[8] = n as u8;
    v[9..13].copy_from_slice(&(n as u32 % 4096).to_be_bytes());
    v[13..17].copy_from_slice(&4096u32.to_be_bytes());
    v[17..19].copy_from_slice(&1u16.to_be_bytes());
    v[19..21].copy_from_slice(&(n as u16 % 256).to_be_bytes());
    v[21..25].copy_from_slice(&(n as u32).to_be_bytes());
    v[25..27].copy_from_slice(&(n as u16 % 4096).to_be_bytes());
    v[27] = n as u8;
    v[28..36].copy_from_slice(&n.to_be_bytes());
    v[36..44].copy_from_slice(&n.to_be_bytes());
    crate::L2pValue(v)
}
