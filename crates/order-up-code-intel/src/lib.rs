#![forbid(unsafe_code)]
//! Local polyglot static code-intelligence index (`SCIP -> SQLite FTS5`) and
//! read-only `stdio` MCP server for the unified `order-up` binary (`LAB-377`).
//!
//! # Consuming typestate guarantees
//!
//! Both [`store::IndexBuilder::ingest_scip`] and [`store::IndexBuilder::finalize`]
//! consume `self`, so a failed ingest automatically discards the staging
//! database and a finalized builder cannot be mutated or published twice:
//!
//! ```compile_fail
//! use std::path::Path;
//! use order_up_code_intel::store::{BuildMetadata, IndexBuilder};
//!
//! async fn cannot_reuse_finalized_builder(dest: &Path) {
//!     let builder = IndexBuilder::create_for(dest, BuildMetadata::default())
//!         .await
//!         .unwrap();
//!     let _published = builder.finalize(dest).await.unwrap();
//!     // Compile error: `builder` was moved by `finalize(self)`.
//!     let _ = builder.finalize(dest).await;
//! }
//! ```
//!
//! ```compile_fail
//! use std::path::Path;
//! use order_up_code_intel::scip::ScipIndex;
//! use order_up_code_intel::store::{BuildMetadata, IndexBuilder};
//!
//! async fn cannot_finalize_after_failed_ingest(dest: &Path, scip: &ScipIndex) {
//!     let builder = IndexBuilder::create_for(dest, BuildMetadata::default())
//!         .await
//!         .unwrap();
//!     let _ = builder.ingest_scip(scip).await;
//!     // Compile error: `builder` was consumed by `ingest_scip(self, ...)`.
//!     let _ = builder.finalize(dest).await;
//! }
//! ```

pub mod cache;
pub mod cli;
pub mod extractors;
pub mod mcp;
pub mod model;
pub mod scip;
pub mod store;
