//! Programmable rules engine (T05, T07, T08, T09, T10, T11, T12).
//!
//! Opt-in behind default-off Cargo features:
//! - `rules`: declarative rules compiled via `telorite-dptree` (`declarative` + `hot-reload`).
//! - `rules-djs`: single-file `*.trigger.ts` support via Wasmi 2.0.6 + `djs.wasm`.

pub mod delivery;
#[cfg(feature = "rules-djs")]
pub mod djs;
mod embedded_schema;
pub mod governance;
pub mod ingress;
pub mod loader;
pub mod plan;
pub mod registry;
pub mod scenarios;
pub mod store;
#[cfg(feature = "rules-turso")]
pub mod store_turso;

#[cfg(test)]
mod tests;
