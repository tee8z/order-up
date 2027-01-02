//! Shared repository policy, workspace blast-radius scoping, candidate integrity
//! diffing, and static dead-dependency scanning for order up.
//!
//! Both `order-up-verifier` and `order-up-controller` depend downward on this crate,
//! breaking the inverted dependency from the verifier onto the controller runtime.

pub mod dead_dep_items;
pub mod integrity;
pub mod scope;
pub mod stages;
pub mod test_weeding;
pub mod workflow_proposals;
