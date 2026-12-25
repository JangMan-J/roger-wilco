//! Declarative translation of vendor extension methods and notifications.
//!
//! Some ACP v1 donors expose extra capability through namespaced methods and
//! notifications rather than standard ACP requests. A target declares how to
//! map an ACPv2 request onto a donor method (and its reply back), and how to
//! unwrap a vendor notification that carries an ordinary session update. No
//! donor or model names live here; they are values in the user's catalog.
//!
//! - [`context`] reads context occupancy from extension metadata.
//! - [`rpc`] claims client requests and projects donor replies.
//! - [`wire`] unwraps vendor notifications into session updates.
//! - [`project`] holds the pure donor-shape -> ACPv2 projections.

mod context;
mod project;
mod rpc;
mod wire;

// Stable public surface of the vendor seam; some items are referenced only by
// catalog specs or tests, so keep the full re-export even when the lib unused.
pub use context::ContextUsageSpec;
#[allow(unused_imports)]
pub use project::{compaction, usage_delta};
pub(crate) use project::{rfc3339, usage_sum};
#[allow(unused_imports)]
pub use rpc::{Mapper, VendorRpcSpec, VendorRule};
#[allow(unused_imports)]
pub use wire::{WireAction, WireEventsSpec, WireRule};
