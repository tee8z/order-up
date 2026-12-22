//! Read-only SQLite + FTS5 static code-intelligence store and consuming typestate builder.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::Read;
use std::marker::PhantomData;
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteConnectOptions, ConnectOptions, Connection, Row, SqliteConnection};
use tempfile::NamedTempFile;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tokio::sync::Mutex;

use crate::model::{
    AmbiguousSymbol, BoundedList, DeletedFile, EdgeKind, FileFreshness, FreshFile, IndexDbMeta,
    IndexScope, IndexStatusReport, MissingSymbol, ModifiedFile, ReferenceHit, ScopeFilter,
    SymbolDetail, SymbolLookup, SymbolSummary, UncheckedFile,
};
use crate::scip::{parse_scip_symbol, scip_kind_name, ScipIndex, ScipOccurrence};

pub const SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_LIMIT: usize = 20;
pub const MAX_LIMIT: usize = 50;
pub const MAX_OFFSET: usize = 500;
pub const MAX_SIG_CHARS: usize = 512;
pub const MAX_DOC_CHARS: usize = 4000;
/// Maximum aggregate variable-length byte size hydrated for any single query page or symbol lookup.
pub const MAX_PAGE_LOAD_BYTES: usize = 64 * 1024;
/// Maximum aggregate exact merge-key byte size loaded across multi-mount query windows.
pub const MAX_MERGE_KEYS_BYTES: usize = 256 * 1024;
const MAX_STALE_SAMPLE: usize = 20;
const MAX_AMBIGUOUS_CANDIDATES: usize = 10;

/// Injectable freshness boundary (`Live R` filesystem hashing vs deterministic `Test R`).
pub trait FileFreshnessChecker: Send + Sync {
    fn check(&self, rel_path: &str, indexed_sha256: &str) -> FileFreshness;
    fn is_live_repo_checker(&self) -> bool;
}

/// Live filesystem freshness checker rooted at a checkout directory.
///
/// Rejects absolute paths, `..`, intermediate symlinks, final symlinks, and
/// non-regular files before streaming SHA-256 directly from the opened handle.
#[derive(Debug, Clone)]
pub struct FsFreshnessChecker {
    repo_root: PathBuf,
}

impl FsFreshnessChecker {
    pub fn new(repo_root: impl Into<PathBuf>) -> Self {
        Self {
            repo_root: repo_root.into(),
        }
    }
}

impl FileFreshnessChecker for FsFreshnessChecker {
    fn check(&self, rel_path: &str, indexed_sha256: &str) -> FileFreshness {
        if indexed_sha256.is_empty() {
            return FileFreshness::Unchecked(UncheckedFile {
                reason: "no indexed file hash recorded".to_owned(),
            });
        }
        if indexed_sha256.len() != 64 || !indexed_sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return FileFreshness::Unchecked(UncheckedFile {
                reason: "invalid indexed file digest".to_owned(),
            });
        }
        match open_regular_file_beneath_root(&self.repo_root, rel_path) {
            Ok(file) => match hash_opened_file_sha256(file) {
                Ok(current) if current == indexed_sha256 => FileFreshness::Fresh(FreshFile {
                    indexed_sha256: indexed_sha256.to_owned(),
                }),
                Ok(current) => FileFreshness::Modified(ModifiedFile {
                    indexed_sha256: indexed_sha256.to_owned(),
                    current_sha256: current,
                }),
                Err(err) => FileFreshness::Unchecked(UncheckedFile {
                    reason: format!("unreadable on disk: {err}"),
                }),
            },
            Err(SafeOpenError::NotFound) => FileFreshness::Deleted(DeletedFile {
                indexed_sha256: indexed_sha256.to_owned(),
            }),
            Err(SafeOpenError::PathRejected(reason)) => FileFreshness::Unchecked(UncheckedFile {
                reason: reason.to_owned(),
            }),
            Err(SafeOpenError::Io(err)) => FileFreshness::Unchecked(UncheckedFile {
                reason: format!("unreadable on disk: {err}"),
            }),
        }
    }

    fn is_live_repo_checker(&self) -> bool {
        true
    }
}

/// No-op freshness checker used when no `--repo-root` is provided.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopFreshnessChecker;

impl FileFreshnessChecker for NoopFreshnessChecker {
    fn check(&self, _rel_path: &str, _indexed_sha256: &str) -> FileFreshness {
        FileFreshness::Unchecked(UncheckedFile {
            reason: "repo root not configured".to_owned(),
        })
    }

    fn is_live_repo_checker(&self) -> bool {
        false
    }
}

/// Build metadata attached to a generated static index snapshot.
#[derive(Debug, Clone)]
pub struct BuildMetadata {
    pub scope: IndexScope,
    pub git_sha: String,
    pub lockfile_sha: String,
    pub repo_root: Option<PathBuf>,
}

impl Default for BuildMetadata {
    fn default() -> Self {
        Self {
            scope: IndexScope::Workspace,
            git_sha: String::new(),
            lockfile_sha: String::new(),
            repo_root: None,
        }
    }
}

/// Typestate marker: index is actively staging writes in a private temporary file.
pub struct Staging;

/// Result of atomically publishing a finalized static index file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedIndex {
    pub path: PathBuf,
    pub files_count: u64,
    pub symbols_count: u64,
    pub edges_count: u64,
}

/// Linear consuming typestate builder for `code-intel.sqlite`.
///
/// Both [`IndexBuilder::ingest_scip`] and [`IndexBuilder::finalize`] consume
/// `self`, so a failed ingest automatically discards the private temporary
/// staging database and a finalized index cannot be mutated or double-published.
pub struct IndexBuilder<State = Staging> {
    temp: NamedTempFile,
    conn: SqliteConnection,
    meta: BuildMetadata,
    tool_name: String,
    tool_version: String,
    files_count: u64,
    symbols_count: u64,
    edges_count: u64,
    _state: PhantomData<State>,
}

impl IndexBuilder<Staging> {
    /// Open a private staging database next to `dest` and initialize the schema.
    pub async fn create_for(dest: &Path, meta: BuildMetadata) -> Result<Self> {
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create parent directory {}", parent.display()))?;
        let temp = NamedTempFile::new_in(parent)
            .with_context(|| format!("create temporary index in {}", parent.display()))?;
        let mut conn = SqliteConnectOptions::new()
            .filename(temp.path())
            .create_if_missing(true)
            .connect()
            .await
            .context("open staging SQLite database")?;

        init_schema(&mut conn).await?;

        Ok(Self {
            temp,
            conn,
            meta,
            tool_name: String::new(),
            tool_version: String::new(),
            files_count: 0,
            symbols_count: 0,
            edges_count: 0,
            _state: PhantomData,
        })
    }

    /// Ingest a decoded [`ScipIndex`] inside one atomic transaction.
    ///
    /// Consumes `self` and returns the updated builder only after the SQLite
    /// transaction commits cleanly; on any error the temporary staging file is
    /// discarded automatically.
    pub async fn ingest_scip(mut self, index: &ScipIndex) -> Result<Self> {
        let mut next_tool_name = self.tool_name.clone();
        let mut next_tool_version = self.tool_version.clone();
        if let Some(meta) = &index.metadata {
            if let Some(tool) = &meta.tool_info {
                if !tool.name.is_empty() {
                    next_tool_name = tool.name.clone();
                }
                if !tool.version.is_empty() {
                    next_tool_version = tool.version.clone();
                }
            }
        }

        let mut tx = self.conn.begin().await?;
        let default_scope = self.meta.scope;

        let mut file_ids: HashMap<String, i64> = HashMap::new();
        let mut sym_accum: HashMap<String, StagedSymbol> = HashMap::new();

        // Pass 1: register documents and compute live content SHA-256 safely beneath repo_root.
        for doc in &index.documents {
            let rel_path = normalize_rel_path(&doc.relative_path);
            if rel_path.is_empty() || file_ids.contains_key(&rel_path) {
                continue;
            }
            let sha = self
                .meta
                .repo_root
                .as_deref()
                .and_then(|root| open_regular_file_beneath_root(root, &rel_path).ok())
                .and_then(|file| hash_opened_file_sha256(file).ok())
                .unwrap_or_default();

            let row = sqlx::query(
                "INSERT INTO files(rel_path, content_sha256, language) VALUES(?, ?, ?)
                 ON CONFLICT(rel_path) DO UPDATE SET
                   content_sha256 = CASE WHEN length(excluded.content_sha256) > 0 THEN excluded.content_sha256 ELSE files.content_sha256 END,
                   language = CASE WHEN length(excluded.language) > 0 THEN excluded.language ELSE files.language END
                 RETURNING id",
            )
            .bind(&rel_path)
            .bind(&sha)
            .bind(&doc.language)
            .fetch_one(&mut *tx)
            .await?;
            let id: i64 = row.get(0);
            file_ids.insert(rel_path, id);
        }

        // Pass 2: collect symbol metadata and stream relationship edges directly into SQLite
        // (borrowing symbol strings without cloning per edge).
        for doc in &index.documents {
            let rel_path = normalize_rel_path(&doc.relative_path);
            let file_id = file_ids.get(&rel_path).copied();
            for info in &doc.symbols {
                let parsed = parse_scip_symbol(&info.symbol);
                if parsed.is_local || info.symbol.is_empty() {
                    continue;
                }
                let entry = sym_accum.entry(info.symbol.clone()).or_insert_with(|| {
                    StagedSymbol::from_parsed(&info.symbol, &parsed, default_scope)
                });
                entry.merge_info(info, file_id);
                for rel in &info.relationships {
                    if rel.symbol.is_empty() || parse_scip_symbol(&rel.symbol).is_local {
                        continue;
                    }
                    if rel.is_implementation {
                        insert_edge(
                            &mut tx,
                            Some(&info.symbol),
                            &rel.symbol,
                            EdgeKind::Implements,
                            file_id,
                            None,
                            None,
                        )
                        .await?;
                    }
                    if rel.is_type_definition {
                        insert_edge(
                            &mut tx,
                            Some(&info.symbol),
                            &rel.symbol,
                            EdgeKind::TypeDef,
                            file_id,
                            None,
                            None,
                        )
                        .await?;
                    }
                    if rel.is_reference {
                        insert_edge(
                            &mut tx,
                            Some(&info.symbol),
                            &rel.symbol,
                            EdgeKind::Reference,
                            file_id,
                            None,
                            None,
                        )
                        .await?;
                    }
                }
            }
        }

        for info in &index.external_symbols {
            let parsed = parse_scip_symbol(&info.symbol);
            if parsed.is_local || info.symbol.is_empty() {
                continue;
            }
            let scope = match default_scope {
                IndexScope::Workspace => IndexScope::Dep,
                other => other,
            };
            let entry = sym_accum
                .entry(info.symbol.clone())
                .or_insert_with(|| StagedSymbol::from_parsed(&info.symbol, &parsed, scope));
            entry.merge_info(info, None);
        }

        // Pass 3: walk occurrences for definition locations and stream callsite references into SQLite.
        for doc in &index.documents {
            let rel_path = normalize_rel_path(&doc.relative_path);
            let file_id = file_ids.get(&rel_path).copied();
            for occ in &doc.occurrences {
                if occ.symbol.is_empty() {
                    continue;
                }
                let parsed = parse_scip_symbol(&occ.symbol);
                if parsed.is_local {
                    continue;
                }
                let span = occ.span();
                let line_1based = span.map(|s| s.start_line.saturating_add(1));
                let col_1based = span.map(|s| s.start_col.saturating_add(1));

                if occ.is_definition() {
                    let entry = sym_accum.entry(occ.symbol.clone()).or_insert_with(|| {
                        StagedSymbol::from_parsed(&occ.symbol, &parsed, default_scope)
                    });
                    if default_scope.rank() >= entry.scope.rank() {
                        entry.scope = default_scope;
                    }
                    // Replace `(file_id, line, col)` atomically as one unit.
                    if let Some(fid) = file_id {
                        let should_replace_loc = entry.file_id.is_none()
                            || (entry.line.is_none() && line_1based.is_some());
                        if should_replace_loc {
                            entry.file_id = Some(fid);
                            entry.line = line_1based;
                            entry.col = col_1based;
                        }
                    }
                    if entry.docs.is_empty() && !occ.override_documentation.is_empty() {
                        entry.docs = clean_docs(&occ.override_documentation);
                    }
                } else if !occ.is_import()
                    || (occ.symbol_roles & ScipOccurrence::ROLE_READ_ACCESS) != 0
                {
                    insert_edge(
                        &mut tx,
                        None,
                        &occ.symbol,
                        EdgeKind::Reference,
                        file_id,
                        line_1based,
                        col_1based,
                    )
                    .await?;
                }
            }
        }

        // Persist symbols in deterministic order, promoting definition metadata
        // and `(file_id, line, col)` atomically as one unit across repeated ingests.
        let mut sorted_symbols: Vec<StagedSymbol> = sym_accum.into_values().collect();
        sorted_symbols.sort_by(|a, b| a.symbol.cmp(&b.symbol));

        for sym in &sorted_symbols {
            let sig = clip_chars(&sym.signature, MAX_SIG_CHARS);
            let docs = clip_chars(&sym.docs, MAX_DOC_CHARS);
            sqlx::query(
                "INSERT INTO symbols(symbol, scope, scope_rank, package, version, name, kind, signature, docs, enclosing_symbol, file_id, line, col)
                 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(symbol) DO UPDATE SET
                   scope = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank THEN excluded.scope
                     ELSE symbols.scope
                   END,
                   scope_rank = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank THEN excluded.scope_rank
                     ELSE symbols.scope_rank
                   END,
                   name = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank AND length(excluded.name) > 0 THEN excluded.name
                     WHEN length(symbols.name) = 0 THEN excluded.name
                     ELSE symbols.name
                   END,
                   kind = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank AND excluded.kind != 'symbol' THEN excluded.kind
                     WHEN symbols.kind = 'symbol' AND excluded.kind != 'symbol' THEN excluded.kind
                     ELSE symbols.kind
                   END,
                   signature = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank AND length(excluded.signature) > 0 THEN excluded.signature
                     WHEN length(excluded.signature) > length(symbols.signature) THEN excluded.signature
                     ELSE symbols.signature
                   END,
                   docs = CASE
                     WHEN excluded.scope_rank > symbols.scope_rank AND length(excluded.docs) > 0 THEN excluded.docs
                     WHEN length(excluded.docs) > length(symbols.docs) THEN excluded.docs
                     ELSE symbols.docs
                   END,
                   enclosing_symbol = CASE
                     WHEN length(symbols.enclosing_symbol) = 0 THEN excluded.enclosing_symbol
                     ELSE symbols.enclosing_symbol
                   END,
                   file_id = CASE
                     WHEN excluded.file_id IS NOT NULL AND (
                       symbols.file_id IS NULL
                       OR excluded.scope_rank > symbols.scope_rank
                       OR (symbols.line IS NULL AND excluded.line IS NOT NULL)
                     ) THEN excluded.file_id
                     ELSE symbols.file_id
                   END,
                   line = CASE
                     WHEN excluded.file_id IS NOT NULL AND (
                       symbols.file_id IS NULL
                       OR excluded.scope_rank > symbols.scope_rank
                       OR (symbols.line IS NULL AND excluded.line IS NOT NULL)
                     ) THEN excluded.line
                     ELSE symbols.line
                   END,
                   col = CASE
                     WHEN excluded.file_id IS NOT NULL AND (
                       symbols.file_id IS NULL
                       OR excluded.scope_rank > symbols.scope_rank
                       OR (symbols.line IS NULL AND excluded.line IS NOT NULL)
                     ) THEN excluded.col
                     ELSE symbols.col
                   END",
            )
            .bind(&sym.symbol)
            .bind(sym.scope.as_str())
            .bind(i64::from(sym.scope.rank()))
            .bind(&sym.package)
            .bind(&sym.version)
            .bind(&sym.name)
            .bind(&sym.kind)
            .bind(&sig)
            .bind(&docs)
            .bind(&sym.enclosing_symbol)
            .bind(sym.file_id)
            .bind(sym.line.map(i64::from))
            .bind(sym.col.map(i64::from))
            .execute(&mut *tx)
            .await?;
        }

        let files_total: i64 = sqlx::query_scalar("SELECT count(*) FROM files")
            .fetch_one(&mut *tx)
            .await?;
        let symbols_total: i64 = sqlx::query_scalar("SELECT count(*) FROM symbols")
            .fetch_one(&mut *tx)
            .await?;
        let edges_total: i64 = sqlx::query_scalar("SELECT count(*) FROM edges")
            .fetch_one(&mut *tx)
            .await?;

        tx.commit().await?;

        // Update builder state only after the transaction has durably committed.
        self.tool_name = next_tool_name;
        self.tool_version = next_tool_version;
        self.files_count = u64::try_from(files_total).unwrap_or(0);
        self.symbols_count = u64::try_from(symbols_total).unwrap_or(0);
        self.edges_count = u64::try_from(edges_total).unwrap_or(0);

        Ok(self)
    }

    /// Write final metadata, rebuild the external-content FTS5 index once cleanly,
    /// optimize SQLite indexes, close, and atomically publish to `dest`.
    pub async fn finalize(mut self, dest: &Path) -> Result<PublishedIndex> {
        let now = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_else(|_| "unknown".to_owned());

        let mut tx = self.conn.begin().await?;
        let pairs = [
            ("schema_version", SCHEMA_VERSION.to_string()),
            ("scope", self.meta.scope.as_str().to_owned()),
            ("git_sha", self.meta.git_sha.clone()),
            ("lockfile_sha", self.meta.lockfile_sha.clone()),
            ("tool_name", self.tool_name.clone()),
            ("tool_version", self.tool_version.clone()),
            ("indexed_at", now),
        ];
        for (k, v) in pairs {
            sqlx::query("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)")
                .bind(k)
                .bind(v)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("INSERT INTO symbols_fts(symbols_fts) VALUES('rebuild')")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;

        sqlx::query("PRAGMA optimize")
            .execute(&mut self.conn)
            .await?;
        self.conn.close().await?;

        self.temp
            .persist(dest)
            .map_err(|err| anyhow!("persist index to {}: {}", dest.display(), err.error))?;

        Ok(PublishedIndex {
            path: dest.to_path_buf(),
            files_count: self.files_count,
            symbols_count: self.symbols_count,
            edges_count: self.edges_count,
        })
    }
}

struct StagedSymbol {
    symbol: String,
    scope: IndexScope,
    package: String,
    version: String,
    name: String,
    kind: String,
    signature: String,
    docs: String,
    enclosing_symbol: String,
    file_id: Option<i64>,
    line: Option<u32>,
    col: Option<u32>,
}

impl StagedSymbol {
    fn from_parsed(raw: &str, parsed: &crate::scip::ParsedScipSymbol, scope: IndexScope) -> Self {
        Self {
            symbol: raw.to_owned(),
            scope,
            package: parsed.package.clone(),
            version: parsed.version.clone(),
            name: parsed.short_name.clone(),
            kind: "symbol".to_owned(),
            signature: parsed.descriptors.clone(),
            docs: String::new(),
            enclosing_symbol: String::new(),
            file_id: None,
            line: None,
            col: None,
        }
    }

    fn merge_info(&mut self, info: &crate::scip::ScipSymbolInformation, file_id: Option<i64>) {
        if !info.display_name.is_empty() {
            self.name = info.display_name.clone();
        }
        if info.kind != 0 {
            self.kind = scip_kind_name(info.kind).to_owned();
        }
        if let Some(sig) = &info.signature_documentation {
            let trimmed = sig.text.trim();
            if !trimmed.is_empty() {
                self.signature = trimmed.to_owned();
            }
        }
        if !info.documentation.is_empty() {
            let cleaned = clean_docs(&info.documentation);
            if cleaned.len() > self.docs.len() {
                self.docs = cleaned;
            }
        }
        if !info.enclosing_symbol.is_empty() {
            self.enclosing_symbol = info.enclosing_symbol.clone();
        }
        if self.file_id.is_none() && file_id.is_some() {
            self.file_id = file_id;
            self.line = None;
            self.col = None;
        }
    }
}

async fn insert_edge(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    from_symbol: Option<&str>,
    to_symbol: &str,
    kind: EdgeKind,
    file_id: Option<i64>,
    line: Option<u32>,
    col: Option<u32>,
) -> Result<()> {
    sqlx::query(
        "INSERT OR IGNORE INTO edges(from_symbol, to_symbol, kind, file_id, line, col)
         VALUES(?, ?, ?, ?, ?, ?)",
    )
    .bind(from_symbol)
    .bind(to_symbol)
    .bind(kind.as_str())
    .bind(file_id)
    .bind(line.map(i64::from))
    .bind(col.map(i64::from))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn init_schema(conn: &mut SqliteConnection) -> Result<()> {
    // Keep standard rollback journaling active so failed ingest transactions roll back reliably.
    sqlx::query("PRAGMA journal_mode = DELETE;")
        .execute(&mut *conn)
        .await?;
    sqlx::query("PRAGMA synchronous = NORMAL;")
        .execute(&mut *conn)
        .await?;
    sqlx::query("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "CREATE TABLE files(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rel_path TEXT NOT NULL UNIQUE,
            content_sha256 TEXT NOT NULL DEFAULT '',
            language TEXT NOT NULL DEFAULT ''
        )",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "CREATE TABLE symbols(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL UNIQUE,
            scope TEXT NOT NULL,
            scope_rank INTEGER NOT NULL DEFAULT 1,
            package TEXT NOT NULL DEFAULT '',
            version TEXT NOT NULL DEFAULT '',
            name TEXT NOT NULL DEFAULT '',
            kind TEXT NOT NULL DEFAULT 'symbol',
            signature TEXT NOT NULL DEFAULT '',
            docs TEXT NOT NULL DEFAULT '',
            enclosing_symbol TEXT NOT NULL DEFAULT '',
            file_id INTEGER REFERENCES files(id),
            line INTEGER,
            col INTEGER
        )",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "CREATE TABLE edges(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_symbol TEXT,
            to_symbol TEXT NOT NULL,
            kind TEXT NOT NULL,
            file_id INTEGER REFERENCES files(id),
            line INTEGER,
            col INTEGER
        )",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "CREATE VIRTUAL TABLE symbols_fts USING fts5(
            symbol,
            package,
            name,
            signature,
            docs,
            content='symbols',
            content_rowid='id'
        )",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query("CREATE INDEX idx_symbols_pkg_name ON symbols(package, name)")
        .execute(&mut *conn)
        .await?;
    sqlx::query("CREATE INDEX idx_symbols_name ON symbols(name)")
        .execute(&mut *conn)
        .await?;
    sqlx::query("CREATE INDEX idx_edges_to_kind ON edges(to_symbol, kind)")
        .execute(&mut *conn)
        .await?;
    sqlx::query("CREATE INDEX idx_edges_from_kind ON edges(from_symbol, kind)")
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "CREATE UNIQUE INDEX idx_edges_unique
         ON edges(coalesce(from_symbol, ''), to_symbol, kind, coalesce(file_id, 0), coalesce(line, 0), coalesce(col, 0))",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

struct MountedDb {
    role: &'static str,
    index_scope: Option<IndexScope>,
    conn: Mutex<SqliteConnection>,
}

impl MountedDb {
    fn is_primary_workspace(&self) -> bool {
        self.role == "primary" && self.index_scope == Some(IndexScope::Workspace)
    }
}

/// Strictly read-only query engine over `workspace.sqlite` and an optional cached `deps.sqlite`.
pub struct CodeIntelStore {
    primary: MountedDb,
    deps: Option<MountedDb>,
    freshness: Box<dyn FileFreshnessChecker>,
}

/// Raw summary row held before pagination so file hashing runs only on selected page items.
struct RawSymbolRow {
    is_primary_mount: bool,
    symbol: String,
    scope: IndexScope,
    package: String,
    version: String,
    name: String,
    kind: String,
    signature: String,
    file: Option<String>,
    content_sha256: Option<String>,
    line: Option<u32>,
}

/// Lightweight key row fetched during Phase A before hydrating only the selected page.
struct SymbolKeyRow {
    db_idx: usize,
    row_id: i64,
    rank: f64,
    exact_name: String,
    exact_symbol: String,
    row_bytes: usize,
}

/// Lightweight edge key row fetched during Phase A before hydrating only the selected page.
struct EdgeKeyRow {
    db_idx: usize,
    row_id: i64,
    exact_from_symbol: Option<String>,
    exact_path: Option<String>,
    line: Option<u32>,
    col: Option<u32>,
    row_bytes: usize,
}

/// Raw detail candidate fetched from one mounted DB before cross-mount reconciliation.
struct RawSymbolDetail {
    is_primary_mount: bool,
    symbol: String,
    scope: IndexScope,
    package: String,
    version: String,
    name: String,
    kind: String,
    signature: String,
    docs: String,
    enclosing_symbol: String,
    file: Option<String>,
    content_sha256: Option<String>,
    line: Option<u32>,
    col: Option<u32>,
    implements: Vec<String>,
    type_definitions: Vec<String>,
}

impl RawSymbolDetail {
    /// Score preference for selecting the richest definition across mounted DBs.
    fn quality_key(&self) -> (u8, u8, u8, usize, usize) {
        let has_location = u8::from(self.file.is_some() && self.line.is_some());
        let has_file = u8::from(self.file.is_some());
        let concrete_kind = u8::from(self.kind != "symbol");
        (
            has_location,
            has_file,
            concrete_kind,
            self.signature.len(),
            self.docs.len(),
        )
    }
}

impl CodeIntelStore {
    /// Open one primary static SQLite index and an optional secondary deps SQLite index, both strictly read-only.
    pub async fn open(
        primary_path: &Path,
        deps_path: Option<&Path>,
        freshness: Box<dyn FileFreshnessChecker>,
    ) -> Result<Self> {
        let (primary_conn, primary_scope) = open_readonly_db(primary_path).await?;
        let deps = match deps_path {
            Some(path) => {
                let (conn, scope) = open_readonly_db(path).await?;
                Some(MountedDb {
                    role: "deps",
                    index_scope: scope,
                    conn: Mutex::new(conn),
                })
            }
            None => None,
        };
        Ok(Self {
            primary: MountedDb {
                role: "primary",
                index_scope: primary_scope,
                conn: Mutex::new(primary_conn),
            },
            deps,
            freshness,
        })
    }

    fn mounted_dbs(&self) -> Vec<&MountedDb> {
        let mut out = vec![&self.primary];
        if let Some(deps) = &self.deps {
            out.push(deps);
        }
        out
    }

    fn is_multi_mount(&self) -> bool {
        self.deps.is_some()
    }

    /// Full-text search over symbols, signatures, package names, and docs.
    ///
    /// Uses two-phase key-then-hydrate querying with exact UTF-8 byte lengths
    /// (`length(CAST(... AS BLOB))`) so skipped rows never load oversized strings
    /// and multi-mount merges use exact database-side symbol identities.
    pub async fn search_symbols(
        &self,
        query: &str,
        scope: ScopeFilter,
        package: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<BoundedList<SymbolSummary>> {
        let fts_query = sanitize_fts5_query(query)?;
        let (limit, offset) = validate_page_bounds(limit, offset)?;
        let package = package.map(str::trim).filter(|s| !s.is_empty());

        let per_db_cap = i64::try_from(offset + limit + 1).expect("bounded page window");
        let multi_mount = self.is_multi_mount();
        let mut keys: Vec<SymbolKeyRow> = Vec::new();
        let mut raw_total = 0u64;
        let mut any_db_capped = false;
        let mut merge_key_bytes_budget = 0usize;

        for (db_idx, db) in self.mounted_dbs().into_iter().enumerate() {
            let mut conn = db.conn.lock().await;
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*)
                 FROM symbols_fts f
                 JOIN symbols s ON s.id = f.rowid
                 WHERE symbols_fts MATCH ?
                   AND (? IS NULL OR s.scope = ?)
                   AND (? IS NULL OR s.package = ?)",
            )
            .bind(&fts_query)
            .bind(scope_filter_sql(scope))
            .bind(scope_filter_sql(scope))
            .bind(package)
            .bind(package)
            .fetch_one(&mut *conn)
            .await?;
            raw_total = raw_total.saturating_add(u64::try_from(count).unwrap_or(0));

            if multi_mount {
                let key_bytes: i64 = sqlx::query_scalar(
                    "SELECT coalesce(sum(k_bytes), 0) FROM (
                        SELECT length(CAST(s.symbol AS BLOB)) AS k_bytes
                        FROM symbols_fts f
                        JOIN symbols s ON s.id = f.rowid
                        WHERE symbols_fts MATCH ?
                          AND (? IS NULL OR s.scope = ?)
                          AND (? IS NULL OR s.package = ?)
                        ORDER BY bm25(symbols_fts) ASC, s.symbol ASC
                        LIMIT ?
                    )",
                )
                .bind(&fts_query)
                .bind(scope_filter_sql(scope))
                .bind(scope_filter_sql(scope))
                .bind(package)
                .bind(package)
                .bind(per_db_cap)
                .fetch_one(&mut *conn)
                .await?;
                merge_key_bytes_budget = merge_key_bytes_budget
                    .saturating_add(usize::try_from(key_bytes).unwrap_or(usize::MAX));
                if merge_key_bytes_budget > MAX_MERGE_KEYS_BYTES {
                    bail!(
                        "multi-mount search merge keys exceed {MAX_MERGE_KEYS_BYTES} byte budget; narrow query or reduce offset"
                    );
                }

                let rows = sqlx::query(
                    "SELECT s.id,
                            s.symbol,
                            (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                             + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                             + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                             + length(CAST(s.signature AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes,
                            bm25(symbols_fts) AS rank
                     FROM symbols_fts f
                     JOIN symbols s ON s.id = f.rowid
                     LEFT JOIN files fl ON fl.id = s.file_id
                     WHERE symbols_fts MATCH ?
                       AND (? IS NULL OR s.scope = ?)
                       AND (? IS NULL OR s.package = ?)
                     ORDER BY rank ASC, s.symbol ASC
                     LIMIT ?",
                )
                .bind(&fts_query)
                .bind(scope_filter_sql(scope))
                .bind(scope_filter_sql(scope))
                .bind(package)
                .bind(package)
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(SymbolKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        rank: row.get("rank"),
                        exact_name: String::new(),
                        exact_symbol: row.get("symbol"),
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            } else {
                // Single DB: `symbols.symbol` is UNIQUE and rows arrive in exact SQL order;
                // fetch only row IDs and exact BLOB byte lengths (zero strings for skipped rows).
                let rows = sqlx::query(
                    "SELECT s.id,
                            (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                             + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                             + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                             + length(CAST(s.signature AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                     FROM symbols_fts f
                     JOIN symbols s ON s.id = f.rowid
                     LEFT JOIN files fl ON fl.id = s.file_id
                     WHERE symbols_fts MATCH ?
                       AND (? IS NULL OR s.scope = ?)
                       AND (? IS NULL OR s.package = ?)
                     ORDER BY bm25(symbols_fts) ASC, s.symbol ASC
                     LIMIT ?",
                )
                .bind(&fts_query)
                .bind(scope_filter_sql(scope))
                .bind(scope_filter_sql(scope))
                .bind(package)
                .bind(package)
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(SymbolKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        rank: 0.0,
                        exact_name: String::new(),
                        exact_symbol: String::new(),
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            }
        }

        let deduped = if multi_mount {
            keys.sort_by(|a, b| {
                a.rank
                    .total_cmp(&b.rank)
                    .then_with(|| a.exact_symbol.cmp(&b.exact_symbol))
            });
            let mut out = Vec::new();
            let mut seen = BTreeSet::new();
            for key in keys {
                if seen.insert(key.exact_symbol.clone()) {
                    out.push(key);
                }
            }
            out
        } else {
            keys
        };

        self.hydrate_symbol_page(deduped, any_db_capped, raw_total, offset, limit)
            .await
    }

    /// Inspect one symbol by exact SCIP symbol ID across all mounts (preferring
    /// definition-bearing records and merging relationships), or fall back to
    /// short-name lookup while reporting ambiguity when multiple symbols match.
    pub async fn get_symbol(&self, symbol_or_name: &str) -> Result<SymbolLookup> {
        let needle = symbol_or_name.trim();
        if needle.is_empty() {
            bail!("symbol identifier must not be empty");
        }

        // Phase 1: check exact SCIP ID across ALL mounted DBs first.
        let mut exact_hits = Vec::new();
        for db in self.mounted_dbs() {
            let mut conn = db.conn.lock().await;
            if let Some(hit) =
                fetch_exact_symbol(&mut conn, needle, db.is_primary_workspace()).await?
            {
                exact_hits.push(hit);
            }
        }

        if !exact_hits.is_empty() {
            return Ok(SymbolLookup::Found(Box::new(
                self.merge_and_check_detail(exact_hits),
            )));
        }

        // Phase 2: short-name lookup across all mounted DBs; pre-check total candidate byte budget
        // before loading any variable-length candidate strings.
        let candidate_limit = i64::try_from(MAX_AMBIGUOUS_CANDIDATES + 1).expect("small limit");
        let mut candidate_bytes_total = 0usize;
        for db in self.mounted_dbs() {
            let mut conn = db.conn.lock().await;
            let bytes: i64 = sqlx::query_scalar(
                "SELECT coalesce(sum(row_bytes), 0) FROM (
                    SELECT (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                            + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                            + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                            + length(CAST(s.signature AS BLOB))
                            + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                            + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                    FROM symbols s
                    LEFT JOIN files fl ON fl.id = s.file_id
                    WHERE s.name = ?
                    ORDER BY s.scope_rank DESC, s.symbol ASC
                    LIMIT ?
                )",
            )
            .bind(needle)
            .bind(candidate_limit)
            .fetch_one(&mut *conn)
            .await?;
            candidate_bytes_total =
                candidate_bytes_total.saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
            if candidate_bytes_total > MAX_PAGE_LOAD_BYTES {
                bail!(
                    "short-name candidate set exceeds {MAX_PAGE_LOAD_BYTES} byte load budget; pass an exact SCIP symbol ID"
                );
            }
        }

        let mut candidates: Vec<RawSymbolRow> = Vec::new();
        for db in self.mounted_dbs() {
            let mut conn = db.conn.lock().await;
            let rows = sqlx::query(
                "SELECT s.symbol, s.scope, s.package, s.version, s.name, s.kind, s.signature,
                        fl.rel_path, fl.content_sha256, s.line
                 FROM symbols s
                 LEFT JOIN files fl ON fl.id = s.file_id
                 WHERE s.name = ?
                 ORDER BY s.scope_rank DESC, s.symbol ASC
                 LIMIT ?",
            )
            .bind(needle)
            .bind(candidate_limit)
            .fetch_all(&mut *conn)
            .await?;
            let is_primary = db.is_primary_workspace();
            for row in rows {
                candidates.push(extract_raw_summary(&row, is_primary));
            }
        }

        candidates.sort_by(|a, b| {
            b.scope
                .rank()
                .cmp(&a.scope.rank())
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        let mut distinct = Vec::new();
        let mut seen = BTreeSet::new();
        for c in candidates {
            if seen.insert(c.symbol.clone()) {
                distinct.push(c);
            }
        }

        match distinct.len() {
            0 => Ok(SymbolLookup::NotFound(MissingSymbol {
                symbol: needle.to_owned(),
            })),
            1 => {
                let exact_id = distinct[0].symbol.clone();
                let mut resolved = Vec::new();
                for db in self.mounted_dbs() {
                    let mut conn = db.conn.lock().await;
                    if let Some(hit) =
                        fetch_exact_symbol(&mut conn, &exact_id, db.is_primary_workspace()).await?
                    {
                        resolved.push(hit);
                    }
                }
                Ok(SymbolLookup::Found(Box::new(
                    self.merge_and_check_detail(resolved),
                )))
            }
            _ => {
                let bounded: Vec<RawSymbolRow> = distinct
                    .into_iter()
                    .take(MAX_AMBIGUOUS_CANDIDATES)
                    .collect();
                let summaries = self.materialize_symbol_summaries(bounded);
                Ok(SymbolLookup::Ambiguous(AmbiguousSymbol {
                    query: needle.to_owned(),
                    candidates: summaries,
                }))
            }
        }
    }

    /// Find compiler-resolved references or trait/interface implementations for a target symbol.
    ///
    /// Uses two-phase key-then-hydrate querying so skipped rows never load
    /// variable-length strings into memory, and enforces `MAX_PAGE_LOAD_BYTES`
    /// before hydrating the selected page.
    pub async fn find_edges(
        &self,
        symbol: &str,
        kind: EdgeKind,
        limit: usize,
        offset: usize,
    ) -> Result<BoundedList<ReferenceHit>> {
        let symbol = symbol.trim();
        if symbol.is_empty() {
            bail!("symbol identifier must not be empty");
        }
        let (limit, offset) = validate_page_bounds(limit, offset)?;
        let per_db_cap = i64::try_from(offset + limit + 1).expect("bounded page window");
        let multi_mount = self.is_multi_mount();
        let mut raw_total = 0u64;
        let mut any_db_capped = false;
        let mut merge_key_bytes_budget = 0usize;
        let mut keys: Vec<EdgeKeyRow> = Vec::new();

        for (db_idx, db) in self.mounted_dbs().into_iter().enumerate() {
            let mut conn = db.conn.lock().await;
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM edges WHERE to_symbol = ? AND kind = ?")
                    .bind(symbol)
                    .bind(kind.as_str())
                    .fetch_one(&mut *conn)
                    .await?;
            raw_total = raw_total.saturating_add(u64::try_from(count).unwrap_or(0));

            if multi_mount {
                let key_bytes: i64 = sqlx::query_scalar(
                    "SELECT coalesce(sum(k_bytes), 0) FROM (
                        SELECT (length(CAST(coalesce(e.from_symbol, '') AS BLOB))
                                + length(CAST(coalesce(fl.rel_path, '') AS BLOB))) AS k_bytes
                        FROM edges e
                        LEFT JOIN files fl ON fl.id = e.file_id
                        WHERE e.to_symbol = ? AND e.kind = ?
                        ORDER BY fl.rel_path ASC, e.line ASC, e.col ASC, e.from_symbol ASC
                        LIMIT ?
                    )",
                )
                .bind(symbol)
                .bind(kind.as_str())
                .bind(per_db_cap)
                .fetch_one(&mut *conn)
                .await?;
                merge_key_bytes_budget = merge_key_bytes_budget
                    .saturating_add(usize::try_from(key_bytes).unwrap_or(usize::MAX));
                if merge_key_bytes_budget > MAX_MERGE_KEYS_BYTES {
                    bail!(
                        "multi-mount edge merge keys exceed {MAX_MERGE_KEYS_BYTES} byte budget; reduce offset"
                    );
                }

                let rows = sqlx::query(
                    "SELECT e.id,
                            e.from_symbol,
                            fl.rel_path,
                            e.line,
                            e.col,
                            (length(CAST(e.to_symbol AS BLOB))
                             + length(CAST(coalesce(e.from_symbol, '') AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                     FROM edges e
                     LEFT JOIN files fl ON fl.id = e.file_id
                     WHERE e.to_symbol = ? AND e.kind = ?
                     ORDER BY fl.rel_path ASC, e.line ASC, e.col ASC, e.from_symbol ASC
                     LIMIT ?",
                )
                .bind(symbol)
                .bind(kind.as_str())
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(EdgeKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        exact_from_symbol: row.get("from_symbol"),
                        exact_path: row.get("rel_path"),
                        line: row
                            .get::<Option<i64>, _>("line")
                            .and_then(|v| u32::try_from(v).ok()),
                        col: row
                            .get::<Option<i64>, _>("col")
                            .and_then(|v| u32::try_from(v).ok()),
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            } else {
                let rows = sqlx::query(
                    "SELECT e.id,
                            (length(CAST(e.to_symbol AS BLOB))
                             + length(CAST(coalesce(e.from_symbol, '') AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                     FROM edges e
                     LEFT JOIN files fl ON fl.id = e.file_id
                     WHERE e.to_symbol = ? AND e.kind = ?
                     ORDER BY fl.rel_path ASC, e.line ASC, e.col ASC, e.from_symbol ASC
                     LIMIT ?",
                )
                .bind(symbol)
                .bind(kind.as_str())
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(EdgeKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        exact_from_symbol: None,
                        exact_path: None,
                        line: None,
                        col: None,
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            }
        }

        let deduped = if multi_mount {
            keys.sort_by(|a, b| {
                a.exact_path
                    .cmp(&b.exact_path)
                    .then_with(|| a.line.cmp(&b.line))
                    .then_with(|| a.col.cmp(&b.col))
                    .then_with(|| a.exact_from_symbol.cmp(&b.exact_from_symbol))
            });
            let mut out = Vec::new();
            let mut seen = BTreeSet::new();
            for key in keys {
                let dedup_id = (
                    key.exact_from_symbol.clone(),
                    key.exact_path.clone(),
                    key.line,
                    key.col,
                );
                if seen.insert(dedup_id) {
                    out.push(key);
                }
            }
            out
        } else {
            keys
        };

        let (selected_keys, total_matched, total_is_approximate, truncated, next_offset) =
            slice_deduped_page(
                deduped,
                any_db_capped,
                self.is_multi_mount(),
                raw_total,
                offset,
                limit,
            );

        let total_page_bytes: usize = selected_keys
            .iter()
            .fold(0usize, |acc, k| acc.saturating_add(k.row_bytes));
        if total_page_bytes > MAX_PAGE_LOAD_BYTES {
            bail!(
                "selected page exceeds {MAX_PAGE_LOAD_BYTES} byte load budget ({total_page_bytes} bytes); retry with a smaller limit"
            );
        }

        let dbs = self.mounted_dbs();
        let mut stale_cache: HashMap<String, bool> = HashMap::new();
        let mut page = Vec::with_capacity(selected_keys.len());
        for key in selected_keys {
            let db = dbs[key.db_idx];
            let mut conn = db.conn.lock().await;
            let row = sqlx::query(
                "SELECT e.from_symbol, e.to_symbol, fl.rel_path, fl.content_sha256, e.line, e.col
                 FROM edges e
                 LEFT JOIN files fl ON fl.id = e.file_id
                 WHERE e.id = ?",
            )
            .bind(key.row_id)
            .fetch_one(&mut *conn)
            .await?;
            let rel_path: Option<String> = row.get("rel_path");
            let sha: Option<String> = row.get("content_sha256");
            let stale = if db.is_primary_workspace() {
                self.check_cached_stale(rel_path.as_deref(), sha.as_deref(), &mut stale_cache)
            } else {
                false
            };
            page.push(ReferenceHit {
                symbol: row.get("to_symbol"),
                edge_kind: kind,
                from_symbol: row.get("from_symbol"),
                file: rel_path,
                line: row
                    .get::<Option<i64>, _>("line")
                    .and_then(|v| u32::try_from(v).ok()),
                col: row
                    .get::<Option<i64>, _>("col")
                    .and_then(|v| u32::try_from(v).ok()),
                stale,
            });
        }

        let stale_hits = page.iter().filter(|h| h.stale).count();
        Ok(BoundedList {
            items: page,
            total_matched,
            total_is_approximate,
            truncated,
            next_offset,
            stale_hits,
        })
    }

    /// List exported/indexed API surface for a package, optionally narrowed by path prefix/module.
    pub async fn list_package_api(
        &self,
        package: &str,
        module_prefix: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<BoundedList<SymbolSummary>> {
        let package = package.trim();
        if package.is_empty() {
            bail!("package name must not be empty");
        }
        let (limit, offset) = validate_page_bounds(limit, offset)?;
        let like_pattern = module_prefix
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|m| format!("%{}%", escape_like(m)));
        let per_db_cap = i64::try_from(offset + limit + 1).expect("bounded page window");
        let multi_mount = self.is_multi_mount();
        let mut raw_total = 0u64;
        let mut any_db_capped = false;
        let mut merge_key_bytes_budget = 0usize;
        let mut keys: Vec<SymbolKeyRow> = Vec::new();

        for (db_idx, db) in self.mounted_dbs().into_iter().enumerate() {
            let mut conn = db.conn.lock().await;
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM symbols
                 WHERE package = ?
                   AND (? IS NULL OR symbol LIKE ? ESCAPE '\\')",
            )
            .bind(package)
            .bind(like_pattern.as_deref())
            .bind(like_pattern.as_deref())
            .fetch_one(&mut *conn)
            .await?;
            raw_total = raw_total.saturating_add(u64::try_from(count).unwrap_or(0));

            if multi_mount {
                let key_bytes: i64 = sqlx::query_scalar(
                    "SELECT coalesce(sum(k_bytes), 0) FROM (
                        SELECT (length(CAST(s.name AS BLOB)) + length(CAST(s.symbol AS BLOB))) AS k_bytes
                        FROM symbols s
                        WHERE s.package = ?
                          AND (? IS NULL OR s.symbol LIKE ? ESCAPE '\\')
                        ORDER BY s.name ASC, s.symbol ASC
                        LIMIT ?
                    )",
                )
                .bind(package)
                .bind(like_pattern.as_deref())
                .bind(like_pattern.as_deref())
                .bind(per_db_cap)
                .fetch_one(&mut *conn)
                .await?;
                merge_key_bytes_budget = merge_key_bytes_budget
                    .saturating_add(usize::try_from(key_bytes).unwrap_or(usize::MAX));
                if merge_key_bytes_budget > MAX_MERGE_KEYS_BYTES {
                    bail!(
                        "multi-mount API merge keys exceed {MAX_MERGE_KEYS_BYTES} byte budget; narrow module filter or reduce offset"
                    );
                }

                let rows = sqlx::query(
                    "SELECT s.id,
                            s.name,
                            s.symbol,
                            (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                             + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                             + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                             + length(CAST(s.signature AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                     FROM symbols s
                     LEFT JOIN files fl ON fl.id = s.file_id
                     WHERE s.package = ?
                       AND (? IS NULL OR s.symbol LIKE ? ESCAPE '\\')
                     ORDER BY s.name ASC, s.symbol ASC
                     LIMIT ?",
                )
                .bind(package)
                .bind(like_pattern.as_deref())
                .bind(like_pattern.as_deref())
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(SymbolKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        rank: 0.0,
                        exact_name: row.get("name"),
                        exact_symbol: row.get("symbol"),
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            } else {
                let rows = sqlx::query(
                    "SELECT s.id,
                            (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                             + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                             + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                             + length(CAST(s.signature AS BLOB))
                             + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                             + length(CAST(coalesce(fl.content_sha256, '') AS BLOB))) AS row_bytes
                     FROM symbols s
                     LEFT JOIN files fl ON fl.id = s.file_id
                     WHERE s.package = ?
                       AND (? IS NULL OR s.symbol LIKE ? ESCAPE '\\')
                     ORDER BY s.name ASC, s.symbol ASC
                     LIMIT ?",
                )
                .bind(package)
                .bind(like_pattern.as_deref())
                .bind(like_pattern.as_deref())
                .bind(per_db_cap)
                .fetch_all(&mut *conn)
                .await?;

                if i64::try_from(rows.len()).unwrap_or(0) >= per_db_cap {
                    any_db_capped = true;
                }
                for row in rows {
                    keys.push(SymbolKeyRow {
                        db_idx,
                        row_id: row.get("id"),
                        rank: 0.0,
                        exact_name: String::new(),
                        exact_symbol: String::new(),
                        row_bytes: usize::try_from(row.get::<i64, _>("row_bytes"))
                            .unwrap_or(usize::MAX),
                    });
                }
            }
        }

        let deduped = if multi_mount {
            keys.sort_by(|a, b| {
                a.exact_name
                    .cmp(&b.exact_name)
                    .then_with(|| a.exact_symbol.cmp(&b.exact_symbol))
            });
            let mut out = Vec::new();
            let mut seen = BTreeSet::new();
            for key in keys {
                if seen.insert(key.exact_symbol.clone()) {
                    out.push(key);
                }
            }
            out
        } else {
            keys
        };

        self.hydrate_symbol_page(deduped, any_db_capped, raw_total, offset, limit)
            .await
    }

    /// Return metadata counts and live staleness summary across mounted databases.
    pub async fn status(&self) -> Result<IndexStatusReport> {
        let mut databases = Vec::new();
        let mut stale_files_count = 0usize;
        let mut stale_files_sample = Vec::new();

        for db in self.mounted_dbs() {
            let mut conn = db.conn.lock().await;
            let meta_rows = sqlx::query("SELECT key, value FROM meta")
                .fetch_all(&mut *conn)
                .await?;
            let mut meta_map: HashMap<String, String> = HashMap::new();
            for row in meta_rows {
                meta_map.insert(row.get("key"), row.get("value"));
            }

            let files_count: i64 = sqlx::query_scalar("SELECT count(*) FROM files")
                .fetch_one(&mut *conn)
                .await?;
            let symbols_count: i64 = sqlx::query_scalar("SELECT count(*) FROM symbols")
                .fetch_one(&mut *conn)
                .await?;
            let edges_count: i64 = sqlx::query_scalar("SELECT count(*) FROM edges")
                .fetch_one(&mut *conn)
                .await?;

            if self.freshness.is_live_repo_checker() && db.is_primary_workspace() {
                let files =
                    sqlx::query("SELECT rel_path, content_sha256 FROM files ORDER BY rel_path")
                        .fetch_all(&mut *conn)
                        .await?;
                for row in files {
                    let path: String = row.get("rel_path");
                    let hash: String = row.get("content_sha256");
                    if self.freshness.check(&path, &hash).is_stale() {
                        stale_files_count += 1;
                        if stale_files_sample.len() < MAX_STALE_SAMPLE {
                            stale_files_sample.push(path);
                        }
                    }
                }
            }

            databases.push(IndexDbMeta {
                db_role: db.role.to_owned(),
                schema_version: meta_map
                    .get("schema_version")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0),
                scope: meta_map.get("scope").cloned().unwrap_or_default(),
                git_sha: meta_map.get("git_sha").cloned().unwrap_or_default(),
                lockfile_sha: meta_map.get("lockfile_sha").cloned().unwrap_or_default(),
                tool_name: meta_map.get("tool_name").cloned().unwrap_or_default(),
                tool_version: meta_map.get("tool_version").cloned().unwrap_or_default(),
                indexed_at: meta_map.get("indexed_at").cloned().unwrap_or_default(),
                files_count: u64::try_from(files_count).unwrap_or(0),
                symbols_count: u64::try_from(symbols_count).unwrap_or(0),
                edges_count: u64::try_from(edges_count).unwrap_or(0),
            });
        }

        Ok(IndexStatusReport {
            databases,
            repo_root_checked: self.freshness.is_live_repo_checker(),
            stale_files_count,
            stale_files_sample,
        })
    }

    async fn hydrate_symbol_page(
        &self,
        deduped: Vec<SymbolKeyRow>,
        any_db_capped: bool,
        raw_total: u64,
        offset: usize,
        limit: usize,
    ) -> Result<BoundedList<SymbolSummary>> {
        let (selected_keys, total_matched, total_is_approximate, truncated, next_offset) =
            slice_deduped_page(
                deduped,
                any_db_capped,
                self.is_multi_mount(),
                raw_total,
                offset,
                limit,
            );
        let total_page_bytes: usize = selected_keys
            .iter()
            .fold(0usize, |acc, k| acc.saturating_add(k.row_bytes));
        if total_page_bytes > MAX_PAGE_LOAD_BYTES {
            bail!(
                "selected page exceeds {MAX_PAGE_LOAD_BYTES} byte load budget ({total_page_bytes} bytes); retry with a smaller limit"
            );
        }

        let dbs = self.mounted_dbs();
        let mut raw_rows = Vec::with_capacity(selected_keys.len());
        for key in selected_keys {
            let db = dbs[key.db_idx];
            let mut conn = db.conn.lock().await;
            let row = sqlx::query(
                "SELECT s.symbol, s.scope, s.package, s.version, s.name, s.kind, s.signature,
                        fl.rel_path, fl.content_sha256, s.line
                 FROM symbols s
                 LEFT JOIN files fl ON fl.id = s.file_id
                 WHERE s.id = ?",
            )
            .bind(key.row_id)
            .fetch_one(&mut *conn)
            .await?;
            raw_rows.push(extract_raw_summary(&row, db.is_primary_workspace()));
        }

        let page = self.materialize_symbol_summaries(raw_rows);
        let stale_hits = page.iter().filter(|s| s.stale).count();
        Ok(BoundedList {
            items: page,
            total_matched,
            total_is_approximate,
            truncated,
            next_offset,
            stale_hits,
        })
    }

    fn materialize_symbol_summaries(&self, rows: Vec<RawSymbolRow>) -> Vec<SymbolSummary> {
        let mut stale_cache: HashMap<String, bool> = HashMap::new();
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let stale = if row.is_primary_mount && row.scope == IndexScope::Workspace {
                self.check_cached_stale(
                    row.file.as_deref(),
                    row.content_sha256.as_deref(),
                    &mut stale_cache,
                )
            } else {
                false
            };
            out.push(SymbolSummary {
                symbol: row.symbol,
                scope: row.scope,
                package: row.package,
                version: row.version,
                name: row.name,
                kind: row.kind,
                signature: row.signature,
                file: row.file,
                line: row.line,
                stale,
            });
        }
        out
    }

    fn check_cached_stale(
        &self,
        rel_path: Option<&str>,
        sha: Option<&str>,
        cache: &mut HashMap<String, bool>,
    ) -> bool {
        let (Some(path), Some(hash)) = (rel_path, sha) else {
            return false;
        };
        if let Some(&cached) = cache.get(path) {
            return cached;
        }
        let stale = self.freshness.check(path, hash).is_stale();
        cache.insert(path.to_owned(), stale);
        stale
    }

    fn merge_and_check_detail(&self, mut hits: Vec<RawSymbolDetail>) -> SymbolDetail {
        hits.sort_by_key(|h| std::cmp::Reverse(h.quality_key()));
        let mut impls = BTreeSet::new();
        let mut type_defs = BTreeSet::new();
        for h in &hits {
            for i in &h.implements {
                impls.insert(i.clone());
            }
            for t in &h.type_definitions {
                type_defs.insert(t.clone());
            }
        }
        let best = hits.remove(0);
        let freshness = match (
            best.is_primary_mount,
            best.scope,
            best.file.as_deref(),
            best.content_sha256.as_deref(),
        ) {
            (true, IndexScope::Workspace, Some(path), Some(hash)) => {
                self.freshness.check(path, hash)
            }
            _ => FileFreshness::Unchecked(UncheckedFile {
                reason: "external or dependency-mount symbol".to_owned(),
            }),
        };
        let stale = freshness.is_stale();
        SymbolDetail {
            symbol: best.symbol,
            scope: best.scope,
            package: best.package,
            version: best.version,
            name: best.name,
            kind: best.kind,
            signature: best.signature,
            docs: best.docs,
            enclosing_symbol: (!best.enclosing_symbol.is_empty()).then_some(best.enclosing_symbol),
            file: best.file,
            line: best.line,
            col: best.col,
            freshness,
            stale,
            implements: impls.into_iter().take(32).collect(),
            type_definitions: type_defs.into_iter().take(16).collect(),
        }
    }
}

async fn fetch_exact_symbol(
    conn: &mut SqliteConnection,
    symbol: &str,
    is_primary_mount: bool,
) -> Result<Option<RawSymbolDetail>> {
    let Some(base_bytes): Option<i64> = sqlx::query_scalar(
        "SELECT (length(CAST(s.symbol AS BLOB)) + length(CAST(s.scope AS BLOB))
                 + length(CAST(s.package AS BLOB)) + length(CAST(s.version AS BLOB))
                 + length(CAST(s.name AS BLOB)) + length(CAST(s.kind AS BLOB))
                 + length(CAST(s.signature AS BLOB)) + length(CAST(s.docs AS BLOB))
                 + length(CAST(s.enclosing_symbol AS BLOB))
                 + length(CAST(coalesce(fl.rel_path, '') AS BLOB))
                 + length(CAST(coalesce(fl.content_sha256, '') AS BLOB)))
         FROM symbols s
         LEFT JOIN files fl ON fl.id = s.file_id
         WHERE s.symbol = ?
         LIMIT 1",
    )
    .bind(symbol)
    .fetch_optional(&mut *conn)
    .await?
    else {
        return Ok(None);
    };
    let impl_bytes: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(b), 0) FROM (
            SELECT length(CAST(to_symbol AS BLOB)) AS b
            FROM edges WHERE from_symbol = ? AND kind = 'implements'
            ORDER BY to_symbol LIMIT 32
        )",
    )
    .bind(symbol)
    .fetch_one(&mut *conn)
    .await?;
    let td_bytes: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(b), 0) FROM (
            SELECT length(CAST(to_symbol AS BLOB)) AS b
            FROM edges WHERE from_symbol = ? AND kind = 'type_def'
            ORDER BY to_symbol LIMIT 16
        )",
    )
    .bind(symbol)
    .fetch_one(&mut *conn)
    .await?;

    let total_bytes = usize::try_from(base_bytes)
        .unwrap_or(usize::MAX)
        .saturating_add(usize::try_from(impl_bytes).unwrap_or(usize::MAX))
        .saturating_add(usize::try_from(td_bytes).unwrap_or(usize::MAX));
    if total_bytes > MAX_PAGE_LOAD_BYTES {
        bail!("symbol record exceeds {MAX_PAGE_LOAD_BYTES} byte load budget ({total_bytes} bytes)");
    }

    let Some(row) = sqlx::query(
        "SELECT s.symbol, s.scope, s.package, s.version, s.name, s.kind, s.signature,
                s.docs, s.enclosing_symbol, fl.rel_path, fl.content_sha256, s.line, s.col
         FROM symbols s
         LEFT JOIN files fl ON fl.id = s.file_id
         WHERE s.symbol = ?
         LIMIT 1",
    )
    .bind(symbol)
    .fetch_optional(&mut *conn)
    .await?
    else {
        return Ok(None);
    };

    let implements: Vec<String> = sqlx::query_scalar(
        "SELECT to_symbol FROM edges WHERE from_symbol = ? AND kind = 'implements' ORDER BY to_symbol LIMIT 32",
    )
    .bind(symbol)
    .fetch_all(&mut *conn)
    .await?;

    let type_definitions: Vec<String> = sqlx::query_scalar(
        "SELECT to_symbol FROM edges WHERE from_symbol = ? AND kind = 'type_def' ORDER BY to_symbol LIMIT 16",
    )
    .bind(symbol)
    .fetch_all(&mut *conn)
    .await?;

    let scope =
        IndexScope::parse(row.get::<String, _>("scope").as_str()).unwrap_or(IndexScope::Workspace);

    Ok(Some(RawSymbolDetail {
        is_primary_mount,
        symbol: row.get("symbol"),
        scope,
        package: row.get("package"),
        version: row.get("version"),
        name: row.get("name"),
        kind: row.get("kind"),
        signature: row.get("signature"),
        docs: row.get("docs"),
        enclosing_symbol: row.get("enclosing_symbol"),
        file: row.get("rel_path"),
        content_sha256: row.get("content_sha256"),
        line: row
            .get::<Option<i64>, _>("line")
            .and_then(|v| u32::try_from(v).ok()),
        col: row
            .get::<Option<i64>, _>("col")
            .and_then(|v| u32::try_from(v).ok()),
        implements,
        type_definitions,
    }))
}

fn extract_raw_summary(row: &sqlx::sqlite::SqliteRow, is_primary_mount: bool) -> RawSymbolRow {
    let scope =
        IndexScope::parse(row.get::<String, _>("scope").as_str()).unwrap_or(IndexScope::Workspace);
    RawSymbolRow {
        is_primary_mount,
        symbol: row.get("symbol"),
        scope,
        package: row.get("package"),
        version: row.get("version"),
        name: row.get("name"),
        kind: row.get("kind"),
        signature: row.get("signature"),
        file: row.get("rel_path"),
        content_sha256: row.get("content_sha256"),
        line: row
            .get::<Option<i64>, _>("line")
            .and_then(|v| u32::try_from(v).ok()),
    }
}

async fn open_readonly_db(path: &Path) -> Result<(SqliteConnection, Option<IndexScope>)> {
    if !path.exists() {
        bail!("code-intel database does not exist: {}", path.display());
    }
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .connect()
        .await
        .with_context(|| format!("open read-only code-intel DB {}", path.display()))?;
    let version: Option<String> =
        sqlx::query_scalar("SELECT value FROM meta WHERE key = 'schema_version'")
            .fetch_optional(&mut conn)
            .await
            .with_context(|| format!("verify schema_version in {}", path.display()))?;
    let parsed_version = version.and_then(|v| v.parse::<u32>().ok()).unwrap_or(0);
    if parsed_version != SCHEMA_VERSION {
        bail!(
            "unsupported code-intel schema version {parsed_version} in {} (expected {SCHEMA_VERSION})",
            path.display()
        );
    }
    let scope_raw: Option<String> =
        sqlx::query_scalar("SELECT value FROM meta WHERE key = 'scope'")
            .fetch_optional(&mut conn)
            .await
            .with_context(|| format!("read scope metadata in {}", path.display()))?;
    // Fail closed: missing or unrecognized scope never qualifies for live checkout hashing.
    let scope = scope_raw.as_deref().and_then(IndexScope::parse);
    Ok((conn, scope))
}

fn scope_filter_sql(filter: ScopeFilter) -> Option<&'static str> {
    match filter {
        ScopeFilter::All => None,
        ScopeFilter::Workspace => Some("workspace"),
        ScopeFilter::Dep => Some("dep"),
        ScopeFilter::Contract => Some("contract"),
    }
}

/// Validate page `limit` (`1..=MAX_LIMIT`) and `offset` (`0..=MAX_OFFSET`) strictly.
pub fn validate_page_bounds(limit: usize, offset: usize) -> Result<(usize, usize)> {
    if limit == 0 || limit > MAX_LIMIT {
        bail!("limit must be between 1 and {MAX_LIMIT} (got {limit})");
    }
    if offset > MAX_OFFSET {
        bail!("offset must be between 0 and {MAX_OFFSET} (got {offset})");
    }
    Ok((limit, offset))
}

fn slice_deduped_page<T>(
    deduped: Vec<T>,
    any_db_capped: bool,
    multi_mount: bool,
    raw_total: u64,
    offset: usize,
    limit: usize,
) -> (Vec<T>, u64, bool, bool, Option<u64>) {
    let deduped_len = deduped.len();
    let page: Vec<T> = deduped.into_iter().skip(offset).take(limit).collect();
    let returned_end = offset + page.len();
    // Continuation is derived strictly from an actual additional distinct result in the merged window.
    let has_more_distinct = returned_end < deduped_len;
    let (total_matched, total_is_approximate) = if !any_db_capped {
        (u64::try_from(deduped_len).unwrap_or(u64::MAX), false)
    } else if !multi_mount {
        (raw_total, false)
    } else {
        (
            raw_total.max(u64::try_from(deduped_len).unwrap_or(u64::MAX)),
            true,
        )
    };
    let next_offset = if has_more_distinct && returned_end <= MAX_OFFSET {
        Some(u64::try_from(returned_end).unwrap_or(u64::MAX))
    } else {
        None
    };
    (
        page,
        total_matched,
        total_is_approximate,
        has_more_distinct,
        next_offset,
    )
}

/// Convert arbitrary user/agent search text into a safe FTS5 literal-token query.
pub fn sanitize_fts5_query(raw: &str) -> Result<String> {
    let tokens: Vec<String> = raw
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|tok| !tok.is_empty())
        .take(12)
        .map(|tok| format!("\"{}\"*", tok.replace('"', "")))
        .collect();
    if tokens.is_empty() {
        bail!("search query must contain at least one alphanumeric token");
    }
    Ok(tokens.join(" AND "))
}

fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn normalize_rel_path(path: &str) -> String {
    path.trim().trim_start_matches("./").replace('\\', "/")
}

enum SafeOpenError {
    NotFound,
    PathRejected(&'static str),
    Io(std::io::Error),
}

/// Open a regular file strictly beneath a pinned `repo_root` directory handle.
///
/// On Unix, resolves every path segment step-by-step via `openat(..., O_NOFOLLOW)`
/// from a pinned root directory FD (eliminating TOCTOU symlink-swap races) and
/// opens the final file with `O_NONBLOCK` so FIFOs/devices fail immediately
/// before regular-file verification.
#[cfg(unix)]
fn open_regular_file_beneath_root(
    repo_root: &Path,
    rel_path: &str,
) -> std::result::Result<File, SafeOpenError> {
    use rustix::fs::{open, openat, Mode, OFlags};
    use rustix::io::Errno;

    let rel = Path::new(rel_path);
    if rel.is_absolute() {
        return Err(SafeOpenError::PathRejected("absolute path rejected"));
    }

    let mut segments = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => segments.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(SafeOpenError::PathRejected("path outside repository root"));
            }
        }
    }
    if segments.is_empty() {
        return Err(SafeOpenError::PathRejected("empty relative path"));
    }

    let mut dir_fd = open(
        repo_root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|e| map_unix_open_err(e, "unable to open repo root"))?;

    for dir_seg in &segments[..segments.len() - 1] {
        dir_fd = openat(
            &dir_fd,
            *dir_seg,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| match e {
            Errno::LOOP | Errno::NOTDIR => SafeOpenError::PathRejected(
                "intermediate symlink or non-directory rejected beneath repo root",
            ),
            other => map_unix_open_err(other, "intermediate openat failed"),
        })?;
    }

    let final_fd = openat(
        &dir_fd,
        segments[segments.len() - 1],
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|e| match e {
        Errno::LOOP => SafeOpenError::PathRejected("final symlink rejected beneath repo root"),
        Errno::NXIO => SafeOpenError::PathRejected("non-regular special file rejected"),
        other => map_unix_open_err(other, "final openat failed"),
    })?;

    let file = File::from(final_fd);
    let meta = file.metadata().map_err(SafeOpenError::Io)?;
    if !meta.is_file() {
        return Err(SafeOpenError::PathRejected("target is not a regular file"));
    }
    Ok(file)
}

#[cfg(unix)]
fn map_unix_open_err(err: rustix::io::Errno, _ctx: &'static str) -> SafeOpenError {
    if err == rustix::io::Errno::NOENT {
        SafeOpenError::NotFound
    } else {
        SafeOpenError::Io(std::io::Error::from_raw_os_error(err.raw_os_error()))
    }
}

#[cfg(not(unix))]
fn open_regular_file_beneath_root(
    repo_root: &Path,
    rel_path: &str,
) -> std::result::Result<File, SafeOpenError> {
    let rel = Path::new(rel_path);
    if rel.is_absolute() {
        return Err(SafeOpenError::PathRejected("absolute path rejected"));
    }
    let mut segments = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => segments.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(SafeOpenError::PathRejected("path outside repository root"));
            }
        }
    }
    if segments.is_empty() {
        return Err(SafeOpenError::PathRejected("empty relative path"));
    }
    let canonical_root = std::fs::canonicalize(repo_root).map_err(SafeOpenError::Io)?;
    let mut current = canonical_root.clone();
    for seg in &segments {
        current.push(seg);
        let meta = match std::fs::symlink_metadata(&current) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(SafeOpenError::NotFound);
            }
            Err(err) => return Err(SafeOpenError::Io(err)),
        };
        if meta.file_type().is_symlink() {
            return Err(SafeOpenError::PathRejected(
                "symlink rejected beneath repo root",
            ));
        }
    }
    let file = File::open(&current).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            SafeOpenError::NotFound
        } else {
            SafeOpenError::Io(err)
        }
    })?;
    let meta = file.metadata().map_err(SafeOpenError::Io)?;
    if !meta.is_file() {
        return Err(SafeOpenError::PathRejected("target is not a regular file"));
    }
    Ok(file)
}

/// Stream lowercase hex SHA-256 directly from an opened regular file handle.
fn hash_opened_file_sha256(mut file: File) -> std::io::Result<String> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Compute lowercase hex SHA-256 of an explicit CLI path (e.g. `--lockfile`).
pub fn hash_file_sha256(path: &Path) -> std::io::Result<String> {
    let file = File::open(path)?;
    hash_opened_file_sha256(file)
}

fn clean_docs(docs: &[String]) -> String {
    docs.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scip::{
        ScipDocument, ScipMetadata, ScipOccurrence, ScipRelationship, ScipSignature,
        ScipSymbolInformation, ScipToolInfo, SourceSpan,
    };

    fn sample_scip_index() -> ScipIndex {
        ScipIndex {
            metadata: Some(ScipMetadata {
                version: 0,
                tool_info: Some(ScipToolInfo {
                    name: "rust-analyzer".to_owned(),
                    version: "0.3.test".to_owned(),
                    arguments: vec![],
                }),
                project_root: "file:///repo".to_owned(),
                text_document_encoding: 1,
            }),
            documents: vec![
                ScipDocument {
                    relative_path: "src/engine.rs".to_owned(),
                    language: "rust".to_owned(),
                    position_encoding: 1,
                    occurrences: vec![
                        ScipOccurrence {
                            legacy_range: vec![],
                            typed_range: Some(SourceSpan {
                                start_line: 11,
                                start_col: 0,
                                end_line: 11,
                                end_col: 20,
                            }),
                            symbol: "rust-analyzer cargo order-up-core 0.1.0 engine/Planner#"
                                .to_owned(),
                            symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                            override_documentation: vec![],
                            ..Default::default()
                        },
                        ScipOccurrence {
                            legacy_range: vec![20, 4, 10],
                            typed_range: None,
                            symbol: "local 0".to_owned(),
                            symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                            override_documentation: vec![],
                            ..Default::default()
                        },
                    ],
                    symbols: vec![ScipSymbolInformation {
                        symbol: "rust-analyzer cargo order-up-core 0.1.0 engine/Planner#"
                            .to_owned(),
                        documentation: vec!["Computes transitive verification plans.".to_owned()],
                        relationships: vec![ScipRelationship {
                            symbol: "rust-analyzer cargo order-up-core 0.1.0 engine/Runnable#"
                                .to_owned(),
                            is_reference: false,
                            is_implementation: true,
                            is_type_definition: false,
                            is_definition: false,
                        }],
                        kind: 49,
                        display_name: "Planner".to_owned(),
                        signature_documentation: Some(ScipSignature {
                            language: "rust".to_owned(),
                            text: "pub struct Planner".to_owned(),
                        }),
                        enclosing_symbol: String::new(),
                    }],
                },
                ScipDocument {
                    relative_path: "src/main.rs".to_owned(),
                    language: "rust".to_owned(),
                    position_encoding: 1,
                    occurrences: vec![ScipOccurrence {
                        legacy_range: vec![4, 12, 19],
                        typed_range: None,
                        symbol: "rust-analyzer cargo order-up-core 0.1.0 engine/Planner#"
                            .to_owned(),
                        symbol_roles: ScipOccurrence::ROLE_READ_ACCESS,
                        override_documentation: vec![],
                        ..Default::default()
                    }],
                    symbols: vec![],
                },
            ],
            external_symbols: vec![ScipSymbolInformation {
                symbol: "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#".to_owned(),
                documentation: vec!["Stub doc.".to_owned()],
                relationships: vec![],
                kind: 0,
                display_name: String::new(),
                signature_documentation: None,
                enclosing_symbol: String::new(),
            }],
        }
    }

    #[tokio::test]
    async fn builds_queries_prefers_deps_definition_and_detects_staleness() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        std::fs::create_dir_all(repo_root.join("src")).unwrap();
        std::fs::write(repo_root.join("src/engine.rs"), "pub struct Planner;\n").unwrap();
        std::fs::write(repo_root.join("src/main.rs"), "fn main() {}\n").unwrap();

        let ws_db = dir.path().join("workspace.sqlite");
        let builder = IndexBuilder::create_for(
            &ws_db,
            BuildMetadata {
                scope: IndexScope::Workspace,
                git_sha: "deadbeef".to_owned(),
                lockfile_sha: "cafebabe".to_owned(),
                repo_root: Some(repo_root.clone()),
            },
        )
        .await
        .unwrap();
        let published = builder
            .ingest_scip(&sample_scip_index())
            .await
            .unwrap()
            .finalize(&ws_db)
            .await
            .unwrap();
        assert_eq!(published.files_count, 2);
        assert_eq!(published.symbols_count, 2); // local 0 filtered out

        // Build a deps DB with a full definition for SqliteConnectOptions (which primary only had as a stub)
        // AND an edge referencing a file named `src/engine.rs` inside the dep crate.
        let deps_db = dir.path().join("deps.sqlite");
        let dep_builder = IndexBuilder::create_for(
            &deps_db,
            BuildMetadata {
                scope: IndexScope::Dep,
                git_sha: String::new(),
                lockfile_sha: "cafebabe".to_owned(),
                repo_root: None,
            },
        )
        .await
        .unwrap();
        dep_builder
            .ingest_scip(&ScipIndex {
                metadata: None,
                documents: vec![ScipDocument {
                    relative_path: "src/engine.rs".to_owned(),
                    language: "rust".to_owned(),
                    position_encoding: 1,
                    occurrences: vec![
                        ScipOccurrence {
                            legacy_range: vec![10, 0, 20],
                            typed_range: None,
                            symbol: "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#"
                                .to_owned(),
                            symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                            override_documentation: vec![],
                            ..Default::default()
                        },
                        ScipOccurrence {
                            legacy_range: vec![30, 2, 22],
                            typed_range: None,
                            symbol: "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#"
                                .to_owned(),
                            symbol_roles: ScipOccurrence::ROLE_READ_ACCESS,
                            override_documentation: vec![],
                            ..Default::default()
                        },
                    ],
                    symbols: vec![ScipSymbolInformation {
                        symbol: "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#"
                            .to_owned(),
                        documentation: vec!["Full SQLite connect options definition.".to_owned()],
                        relationships: vec![ScipRelationship {
                            symbol: "rust-analyzer cargo core 1.0.0 clone/Clone#".to_owned(),
                            is_reference: false,
                            is_implementation: true,
                            is_type_definition: false,
                            is_definition: false,
                        }],
                        kind: 49,
                        display_name: "SqliteConnectOptions".to_owned(),
                        signature_documentation: Some(ScipSignature {
                            language: "rust".to_owned(),
                            text: "pub struct SqliteConnectOptions".to_owned(),
                        }),
                        enclosing_symbol: String::new(),
                    }],
                }],
                external_symbols: vec![],
            })
            .await
            .unwrap()
            .finalize(&deps_db)
            .await
            .unwrap();

        let store = CodeIntelStore::open(
            &ws_db,
            Some(&deps_db),
            Box::new(FsFreshnessChecker::new(&repo_root)),
        )
        .await
        .unwrap();

        // Exact ID lookup must prefer deps full definition over primary external stub.
        let SymbolLookup::Found(sqlx_detail) = store
            .get_symbol("rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#")
            .await
            .unwrap()
        else {
            panic!("expected exact symbol hit");
        };
        assert_eq!(sqlx_detail.signature, "pub struct SqliteConnectOptions");
        assert_eq!(sqlx_detail.file.as_deref(), Some("src/engine.rs"));
        assert_eq!(sqlx_detail.line, Some(11));
        assert_eq!(
            sqlx_detail.implements,
            vec!["rust-analyzer cargo core 1.0.0 clone/Clone#"]
        );

        // Modify primary workspace src/engine.rs -> workspace symbol becomes stale,
        // while deps edge referencing dep-mount `src/engine.rs` stays non-stale.
        std::fs::write(
            repo_root.join("src/engine.rs"),
            "pub struct Planner { edited: bool }\n",
        )
        .unwrap();

        let SymbolLookup::Found(planner) = store.get_symbol("Planner").await.unwrap() else {
            panic!("expected unique Planner");
        };
        assert!(planner.stale);
        assert!(matches!(planner.freshness, FileFreshness::Modified(_)));

        let dep_refs = store
            .find_edges(
                "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#",
                EdgeKind::Reference,
                10,
                0,
            )
            .await
            .unwrap();
        assert_eq!(dep_refs.items.len(), 1);
        // Primary DB built with `--scope dep` must NEVER invoke the freshness checker.
        struct RecordingFreshnessChecker {
            calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        impl FileFreshnessChecker for RecordingFreshnessChecker {
            fn check(&self, _rel_path: &str, _indexed_sha256: &str) -> FileFreshness {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                FileFreshness::Deleted(DeletedFile {
                    indexed_sha256: "recorded".to_owned(),
                })
            }
            fn is_live_repo_checker(&self) -> bool {
                true
            }
        }
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dep_only_store = CodeIntelStore::open(
            &deps_db,
            None,
            Box::new(RecordingFreshnessChecker {
                calls: std::sync::Arc::clone(&calls),
            }),
        )
        .await
        .unwrap();
        let dep_primary_refs = dep_only_store
            .find_edges(
                "rust-analyzer cargo sqlx 0.9.0 sqlite/SqliteConnectOptions#",
                EdgeKind::Reference,
                10,
                0,
            )
            .await
            .unwrap();
        assert_eq!(dep_primary_refs.items.len(), 1);
        assert!(!dep_primary_refs.items[0].stale);
        let _ = dep_only_store.status().await.unwrap();
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "primary DB built with --scope dep must never call freshness checker"
        );
    }

    #[tokio::test]
    async fn reports_short_name_ambiguity_instead_of_silently_picking_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("ambig.sqlite");
        let builder = IndexBuilder::create_for(&db, BuildMetadata::default())
            .await
            .unwrap();
        builder
            .ingest_scip(&ScipIndex {
                metadata: None,
                documents: vec![ScipDocument {
                    relative_path: "src/lib.rs".to_owned(),
                    language: "rust".to_owned(),
                    position_encoding: 1,
                    occurrences: vec![],
                    symbols: vec![
                        ScipSymbolInformation {
                            symbol: "rust-analyzer cargo a 0.1.0 Config#".to_owned(),
                            kind: 49,
                            display_name: "Config".to_owned(),
                            ..Default::default()
                        },
                        ScipSymbolInformation {
                            symbol: "rust-analyzer cargo b 0.1.0 Config#".to_owned(),
                            kind: 49,
                            display_name: "Config".to_owned(),
                            ..Default::default()
                        },
                    ],
                }],
                external_symbols: vec![],
            })
            .await
            .unwrap()
            .finalize(&db)
            .await
            .unwrap();

        let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
            .await
            .unwrap();
        match store.get_symbol("Config").await.unwrap() {
            SymbolLookup::Ambiguous(amb) => {
                assert_eq!(amb.query, "Config");
                assert_eq!(amb.candidates.len(), 2);
            }
            other => panic!("expected Ambiguous, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn repeated_ingestion_promotes_scope_kind_and_location_atomically_in_both_orders() {
        let stub_index = ScipIndex {
            metadata: None,
            documents: vec![],
            external_symbols: vec![ScipSymbolInformation {
                symbol: "rust-analyzer cargo demo 0.1.0 Widget#".to_owned(),
                documentation: vec!["short".to_owned()],
                kind: 0,
                display_name: String::new(),
                ..Default::default()
            }],
        };
        let def_index = ScipIndex {
            metadata: None,
            documents: vec![ScipDocument {
                relative_path: "src/widget.rs".to_owned(),
                language: "rust".to_owned(),
                position_encoding: 1,
                occurrences: vec![ScipOccurrence {
                    legacy_range: vec![7, 4, 10],
                    typed_range: None,
                    symbol: "rust-analyzer cargo demo 0.1.0 Widget#".to_owned(),
                    symbol_roles: ScipOccurrence::ROLE_DEFINITION,
                    override_documentation: vec![],
                    ..Default::default()
                }],
                symbols: vec![ScipSymbolInformation {
                    symbol: "rust-analyzer cargo demo 0.1.0 Widget#".to_owned(),
                    documentation: vec!["Full workspace widget docs.".to_owned()],
                    kind: 49,
                    display_name: "Widget".to_owned(),
                    signature_documentation: Some(ScipSignature {
                        language: "rust".to_owned(),
                        text: "pub struct Widget".to_owned(),
                    }),
                    ..Default::default()
                }],
            }],
            external_symbols: vec![],
        };

        for (label, first, second) in [
            ("stub_then_def", &stub_index, &def_index),
            ("def_then_stub", &def_index, &stub_index),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join(format!("{label}.sqlite"));
            let builder = IndexBuilder::create_for(&db, BuildMetadata::default())
                .await
                .unwrap();
            builder
                .ingest_scip(first)
                .await
                .unwrap()
                .ingest_scip(second)
                .await
                .unwrap()
                .finalize(&db)
                .await
                .unwrap();

            // Verify external-content FTS5 agreement against `symbols` (`rank = 1`).
            let mut check_conn = SqliteConnectOptions::new()
                .filename(&db)
                .connect()
                .await
                .unwrap();
            sqlx::query("INSERT INTO symbols_fts(symbols_fts, rank) VALUES('integrity-check', 1)")
                .execute(&mut check_conn)
                .await
                .unwrap();
            check_conn.close().await.unwrap();

            let store = CodeIntelStore::open(&db, None, Box::new(NoopFreshnessChecker))
                .await
                .unwrap();
            let SymbolLookup::Found(detail) = store
                .get_symbol("rust-analyzer cargo demo 0.1.0 Widget#")
                .await
                .unwrap()
            else {
                panic!("{label}: expected Found");
            };
            assert_eq!(detail.scope, IndexScope::Workspace, "{label}");
            assert_eq!(detail.kind, "struct", "{label}");
            assert_eq!(detail.name, "Widget", "{label}");
            assert_eq!(detail.file.as_deref(), Some("src/widget.rs"), "{label}");
            assert_eq!(detail.line, Some(8), "{label}");
            assert_eq!(detail.col, Some(5), "{label}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn freshness_checker_rejects_intermediate_and_final_symlinks_outside_repo_root() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().join("outside");
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::create_dir_all(repo.join("src")).unwrap();
        std::fs::write(outside.join("secret.txt"), "top-secret-outside-repo\n").unwrap();

        // Final symlink pointing outside repo.
        symlink(outside.join("secret.txt"), repo.join("src/final_link.rs")).unwrap();
        // Intermediate directory symlink pointing outside repo.
        symlink(&outside, repo.join("linked_dir")).unwrap();

        // FIFO inside repo root must fail immediately without blocking on open.
        rustix::fs::mknodat(
            rustix::fs::CWD,
            repo.join("src/pipe.rs"),
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();

        let checker = FsFreshnessChecker::new(&repo);
        let final_res = checker.check("src/final_link.rs", "0000");
        assert!(
            matches!(final_res, FileFreshness::Unchecked(_)),
            "final symlink must not be hashed: {final_res:?}"
        );

        let inter_res = checker.check("linked_dir/secret.txt", "0000");
        assert!(
            matches!(inter_res, FileFreshness::Unchecked(_)),
            "intermediate symlink must not be traversed: {inter_res:?}"
        );

        let fifo_res = checker.check("src/pipe.rs", "0000");
        assert!(
            matches!(fifo_res, FileFreshness::Unchecked(_)),
            "FIFO must fail nonblocking as Unchecked: {fifo_res:?}"
        );
    }
}
