//! Domain models for local static code intelligence.
//!
//! Uses wrapped-struct enums for freshness verdicts and symbol lookup outcomes,
//! and explicit string enums for index scopes and symbol graph edges.

use serde::{Deserialize, Serialize};

/// Partition of indexed symbols: current checkout, locked dependencies, or cross-repo contracts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexScope {
    Workspace,
    Dep,
    Contract,
}

impl IndexScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Dep => "dep",
            Self::Contract => "contract",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "workspace" => Some(Self::Workspace),
            "dep" => Some(Self::Dep),
            "contract" => Some(Self::Contract),
            _ => None,
        }
    }

    /// Precedence rank when promoting stub records to full definitions (`workspace > contract > dep`).
    pub fn rank(self) -> u8 {
        match self {
            Self::Workspace => 3,
            Self::Contract => 2,
            Self::Dep => 1,
        }
    }
}

/// Scope filter accepted by search queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeFilter {
    #[default]
    All,
    Workspace,
    Dep,
    Contract,
}

impl ScopeFilter {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "all" => Some(Self::All),
            "workspace" => Some(Self::Workspace),
            "dep" => Some(Self::Dep),
            "contract" => Some(Self::Contract),
            _ => None,
        }
    }
}

/// Directed edge kind in the static symbol graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    Reference,
    Implements,
    TypeDef,
}

impl EdgeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reference => "reference",
            Self::Implements => "implements",
            Self::TypeDef => "type_def",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "reference" => Some(Self::Reference),
            "implements" => Some(Self::Implements),
            "type_def" => Some(Self::TypeDef),
            _ => None,
        }
    }
}

/// Freshness of an indexed workspace file compared to the live checkout on disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FileFreshness {
    Fresh(FreshFile),
    Modified(ModifiedFile),
    Deleted(DeletedFile),
    Unchecked(UncheckedFile),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FreshFile {
    pub indexed_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModifiedFile {
    pub indexed_sha256: String,
    pub current_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedFile {
    pub indexed_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UncheckedFile {
    pub reason: String,
}

impl FileFreshness {
    /// True when the live file on disk differs from or no longer matches the indexed snapshot.
    pub fn is_stale(&self) -> bool {
        matches!(self, Self::Modified(_) | Self::Deleted(_))
    }

    pub fn short_note(&self) -> Option<&'static str> {
        match self {
            Self::Fresh(_) | Self::Unchecked(_) => None,
            Self::Modified(_) => Some("stale: modified locally since index"),
            Self::Deleted(_) => Some("stale: deleted locally since index"),
        }
    }
}

/// Wrapped-struct enum for `get_symbol` outcomes, surfacing short-name ambiguity explicitly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SymbolLookup {
    Found(Box<SymbolDetail>),
    Ambiguous(AmbiguousSymbol),
    NotFound(MissingSymbol),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmbiguousSymbol {
    pub query: String,
    pub candidates: Vec<SymbolSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingSymbol {
    pub symbol: String,
}

/// Compact 1-row search/API listing entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolSummary {
    pub symbol: String,
    pub scope: IndexScope,
    pub package: String,
    pub version: String,
    pub name: String,
    pub kind: String,
    pub signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    pub stale: bool,
}

/// Detailed symbol inspection result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolDetail {
    pub symbol: String,
    pub scope: IndexScope,
    pub package: String,
    pub version: String,
    pub name: String,
    pub kind: String,
    pub signature: String,
    pub docs: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enclosing_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub col: Option<u32>,
    pub freshness: FileFreshness,
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub implements: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub type_definitions: Vec<String>,
}

/// Callsite reference or implementation hit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceHit {
    pub symbol: String,
    pub edge_kind: EdgeKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub col: Option<u32>,
    pub stale: bool,
}

/// Paginated, bounded result envelope preventing token blowups.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundedList<T> {
    pub items: Vec<T>,
    pub total_matched: u64,
    pub total_is_approximate: bool,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<u64>,
    pub stale_hits: usize,
}

/// Metadata summary for one mounted static index database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDbMeta {
    pub db_role: String,
    pub schema_version: u32,
    pub scope: String,
    pub git_sha: String,
    pub lockfile_sha: String,
    pub tool_name: String,
    pub tool_version: String,
    pub indexed_at: String,
    pub files_count: u64,
    pub symbols_count: u64,
    pub edges_count: u64,
}

/// Status report returned by `index_status` / `order-up code-intel status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexStatusReport {
    pub databases: Vec<IndexDbMeta>,
    pub repo_root_checked: bool,
    pub stale_files_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_files_sample: Vec<String>,
}
