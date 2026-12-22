//! Layer 1 locked-dependency and cross-repo contract extractors (`LAB-378`).
//!
//! Normalizes Rust (`rustdoc` JSON), TypeScript (`node_modules` `.d.ts`),
//! Python (`griffe` JSON), Go (`go doc`), OpenAPI/JSON Schema, and Protobuf
//! (`.proto`) into one uniform [`ExtractedRecordBatch`] ingested by
//! [`crate::store::IndexBuilder::ingest_records`].

pub mod contracts;
pub mod go_doc;
pub mod python;
pub mod rustdoc;
pub mod typescript;

use std::io::Read;
use std::path::Path;

use anyhow::{bail, Result};

use crate::model::{EdgeKind, IndexScope};

/// Default maximum input file size for a single extractor read (64 MiB).
pub const DEFAULT_MAX_EXTRACT_INPUT_BYTES: u64 = 64 * 1024 * 1024;
/// Default shared heap byte budget for one [`ExtractedRecordBatch`] (64 MiB).
pub const DEFAULT_MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Maximum symbols emitted by one extractor run.
pub const MAX_EXTRACTED_SYMBOLS: usize = 500_000;
/// Maximum edges emitted by one extractor run.
pub const MAX_EXTRACTED_EDGES: usize = 1_000_000;
/// Maximum files crawled by directory extractors (e.g., `node_modules`).
pub const MAX_EXTRACTED_FILES: usize = 10_000;

/// Supported Layer 1 extractor formats (wrapped-struct dispatch in CLI).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtractFormat {
    RustdocJson,
    TsDts,
    GriffeJson,
    GoDoc,
    OpenApi,
    Proto,
}

impl ExtractFormat {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "rustdoc" | "rustdoc-json" => Some(Self::RustdocJson),
            "ts-dts" | "dts" | "typescript" => Some(Self::TsDts),
            "griffe" | "griffe-json" | "python" => Some(Self::GriffeJson),
            "go-doc" | "godoc" | "go" => Some(Self::GoDoc),
            "openapi" | "json-schema" => Some(Self::OpenApi),
            "proto" | "protobuf" => Some(Self::Proto),
            _ => None,
        }
    }

    pub fn default_scope(self) -> IndexScope {
        match self {
            Self::OpenApi | Self::Proto => IndexScope::Contract,
            Self::RustdocJson | Self::TsDts | Self::GriffeJson | Self::GoDoc => IndexScope::Dep,
        }
    }

    pub fn tool_name(self) -> &'static str {
        match self {
            Self::RustdocJson => "order-up-rustdoc-json",
            Self::TsDts => "order-up-ts-dts",
            Self::GriffeJson => "order-up-griffe-json",
            Self::GoDoc => "order-up-go-doc",
            Self::OpenApi => "order-up-openapi",
            Self::Proto => "order-up-proto",
        }
    }
}

/// Extracted file entry recorded alongside symbols.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedFile {
    pub rel_path: String,
    pub language: String,
}

/// Extracted symbol normalized into the common `code-intel.sqlite` schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedSymbol {
    pub symbol: String,
    pub scope: IndexScope,
    pub package: String,
    pub version: String,
    pub name: String,
    pub kind: String,
    pub signature: String,
    pub docs: String,
    pub enclosing_symbol: String,
    pub rel_path: Option<String>,
    pub line: Option<u32>,
    pub col: Option<u32>,
}

/// Extracted symbol graph edge normalized into `edges`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedEdge {
    pub from_symbol: Option<String>,
    pub to_symbol: String,
    pub kind: EdgeKind,
    pub rel_path: Option<String>,
    pub line: Option<u32>,
    pub col: Option<u32>,
}

/// Bounded batch of extracted files, symbols, and edges ready for [`crate::store::IndexBuilder::ingest_records`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedRecordBatch {
    pub tool_name: String,
    pub tool_version: String,
    pub files: Vec<ExtractedFile>,
    pub symbols: Vec<ExtractedSymbol>,
    pub edges: Vec<ExtractedEdge>,
    /// Number of packages omitted when a directory crawler hits its package limit.
    pub truncated_packages: usize,
    max_bytes: usize,
    used_bytes: usize,
}

impl Default for ExtractedRecordBatch {
    fn default() -> Self {
        Self::with_budget(String::new(), String::new(), DEFAULT_MAX_BATCH_BYTES)
    }
}

impl ExtractedRecordBatch {
    pub fn new(tool_name: impl Into<String>, tool_version: impl Into<String>) -> Self {
        Self::with_budget(tool_name, tool_version, DEFAULT_MAX_BATCH_BYTES)
    }

    pub fn with_budget(
        tool_name: impl Into<String>,
        tool_version: impl Into<String>,
        max_bytes: usize,
    ) -> Self {
        let tool_name = tool_name.into();
        let tool_version = tool_version.into();
        let base_bytes = tool_name.len().saturating_add(tool_version.len());
        Self {
            tool_name,
            tool_version,
            files: Vec::new(),
            symbols: Vec::new(),
            edges: Vec::new(),
            truncated_packages: 0,
            max_bytes,
            used_bytes: base_bytes,
        }
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    /// Charge auxiliary extractor state (dedup sets, manifest names, lexical scope tables)
    /// against this batch's shared byte budget before retaining it in memory.
    pub(crate) fn charge_aux_bytes(&mut self, bytes: usize) -> Result<()> {
        self.charge_bytes(bytes)
    }

    fn charge_bytes(&mut self, bytes: usize) -> Result<()> {
        let next = self.used_bytes.saturating_add(bytes);
        if next > self.max_bytes {
            bail!(
                "extractor exceeded batch byte budget ({} bytes)",
                self.max_bytes
            );
        }
        self.used_bytes = next;
        Ok(())
    }

    pub fn push_file(&mut self, file: ExtractedFile) -> Result<()> {
        if self.files.len() >= MAX_EXTRACTED_FILES {
            bail!("extractor exceeded MAX_EXTRACTED_FILES ({MAX_EXTRACTED_FILES})");
        }
        let cost = std::mem::size_of::<ExtractedFile>()
            .saturating_add(file.rel_path.len())
            .saturating_add(file.language.len());
        self.charge_bytes(cost)?;
        self.files.push(file);
        Ok(())
    }

    pub fn push_symbol(&mut self, sym: ExtractedSymbol) -> Result<()> {
        if self.symbols.len() >= MAX_EXTRACTED_SYMBOLS {
            bail!("extractor exceeded MAX_EXTRACTED_SYMBOLS ({MAX_EXTRACTED_SYMBOLS})");
        }
        let cost = std::mem::size_of::<ExtractedSymbol>()
            .saturating_add(sym.symbol.len())
            .saturating_add(sym.package.len())
            .saturating_add(sym.version.len())
            .saturating_add(sym.name.len())
            .saturating_add(sym.kind.len())
            .saturating_add(sym.signature.len())
            .saturating_add(sym.docs.len())
            .saturating_add(sym.enclosing_symbol.len())
            .saturating_add(sym.rel_path.as_ref().map_or(0, String::len));
        self.charge_bytes(cost)?;
        self.symbols.push(sym);
        Ok(())
    }

    pub fn push_edge(&mut self, edge: ExtractedEdge) -> Result<()> {
        if self.edges.len() >= MAX_EXTRACTED_EDGES {
            bail!("extractor exceeded MAX_EXTRACTED_EDGES ({MAX_EXTRACTED_EDGES})");
        }
        let cost = std::mem::size_of::<ExtractedEdge>()
            .saturating_add(edge.from_symbol.as_ref().map_or(0, String::len))
            .saturating_add(edge.to_symbol.len())
            .saturating_add(edge.rel_path.as_ref().map_or(0, String::len));
        self.charge_bytes(cost)?;
        self.edges.push(edge);
        Ok(())
    }
}

/// Read at most `max_bytes + 1` bytes from an already-opened regular file handle.
pub fn read_capped_from_file(file: std::fs::File, label: &str, max_bytes: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if (bytes.len() as u64) > max_bytes {
        bail!("input {label} exceeded {max_bytes} byte budget");
    }
    Ok(bytes)
}

/// Read UTF-8 text up to `max_bytes` from an already-opened regular file handle.
pub fn read_capped_utf8_from_file(
    file: std::fs::File,
    label: &str,
    max_bytes: u64,
) -> Result<String> {
    let bytes = read_capped_from_file(file, label, max_bytes)?;
    String::from_utf8(bytes).map_err(|e| anyhow::anyhow!("input {label} is not valid UTF-8: {e}"))
}

/// Open `path` once nonblocking, verify it is a regular file, and read at most `max_bytes + 1` bytes.
pub fn read_capped_bytes(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let file = crate::store::open_regular_file_nonblocking(path)?;
    let label = path.display().to_string();
    read_capped_from_file(file, &label, max_bytes)
}

/// Open `path` once nonblocking, verify it is a regular file, and read UTF-8 text up to `max_bytes`.
pub fn read_capped_utf8(path: &Path, max_bytes: u64) -> Result<String> {
    let bytes = read_capped_bytes(path, max_bytes)?;
    String::from_utf8(bytes)
        .map_err(|e| anyhow::anyhow!("input {} is not valid UTF-8: {e}", path.display()))
}

/// Format a deterministic, SCIP-like symbol ID for non-SCIP extractors.
pub fn format_synthetic_symbol_id(
    scheme: &str,
    manager: &str,
    package: &str,
    version: &str,
    descriptor: &str,
) -> String {
    let pkg = if package.is_empty() { "." } else { package };
    let ver = if version.is_empty() { "." } else { version };
    let mgr = if manager.is_empty() { "." } else { manager };
    format!(
        "{scheme} {} {} {} {descriptor}",
        escape_scip_space(mgr),
        escape_scip_space(pkg),
        escape_scip_space(ver)
    )
}

fn escape_scip_space(token: &str) -> String {
    token.replace(' ', "  ")
}
