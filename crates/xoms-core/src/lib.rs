#![forbid(unsafe_code)]
//! Core domain, protocol, and transport primitives for `xoms-core` / `xoms-rs`.
//!
//! This crate is an independent, unofficial client compatible with Primary API /
//! xOMS market data endpoints. It is unaffiliated with Primary S.A., A3 Mercados
//! (Matba Rofex), or BYMA.
//!
//! Scope is strictly **Market Data only**; order routing is intentionally disabled until an
//! explicit order-routing ADR.

pub mod caucion;
pub mod clock;
pub mod config;
pub mod conflation;
pub mod error;
pub mod journal;
pub mod protocol;
pub mod rest;
pub mod types;
pub mod ws;

/// Indicates whether order-routing endpoints are enabled in this build.
pub const ORDER_ROUTING_ENABLED: bool = false;

/// Returns the semantic version of `xoms-core`.
///
/// # Examples
///
/// ```
/// assert_eq!(xoms_core::core_version(), "0.1.3");
/// assert!(!xoms_core::ORDER_ROUTING_ENABLED);
/// ```
#[must_use]
pub fn core_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::{core_version, ORDER_ROUTING_ENABLED};

    #[test]
    fn stage0_invariants_hold() {
        assert_eq!(core_version(), "0.1.3");
        const { assert!(!ORDER_ROUTING_ENABLED) };
    }
}
