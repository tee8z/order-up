//! Go Layer 1 locked-dependency extractor from `go doc -all` output (`volt`).
//!
//! Parses standard `go doc -all <import-path>` output into `IndexScope::Dep`
//! symbols for exported types, standalone functions, receiver methods, and both
//! standalone and grouped `const (...)` / `var (...)` blocks along with doc comments.

use anyhow::Result;

use crate::extractors::{
    format_synthetic_symbol_id, ExtractedRecordBatch, ExtractedSymbol, DEFAULT_MAX_BATCH_BYTES,
};
use crate::model::IndexScope;

/// Extract exported Go declarations and doc comments from `go doc -all` text.
pub fn extract_go_doc(
    text: &str,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
) -> Result<ExtractedRecordBatch> {
    extract_go_doc_with_budget(
        text,
        scope,
        package_override,
        version_override,
        DEFAULT_MAX_BATCH_BYTES,
    )
}

/// Configurable variant of [`extract_go_doc`] enforcing a shared batch byte budget
/// including buffered grouped spec state.
pub fn extract_go_doc_with_budget(
    text: &str,
    scope: IndexScope,
    package_override: Option<&str>,
    version_override: Option<&str>,
    max_batch_bytes: usize,
) -> Result<ExtractedRecordBatch> {
    let mut package = package_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("")
        .to_owned();
    let version = version_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(".")
        .to_owned();

    // Detect `package foo // import "example.com/foo"` header line.
    if package.is_empty() {
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if let Some(rest) = line.strip_prefix("package ") {
                if let Some(imp_idx) = rest.find("// import \"") {
                    let after = &rest[imp_idx + "// import \"".len()..];
                    if let Some(end) = after.find('"') {
                        package = after[..end].to_owned();
                        break;
                    }
                }
                if let Some(name) = rest.split_whitespace().next() {
                    package = name.to_owned();
                    break;
                }
            }
        }
        if package.is_empty() {
            package = "go".to_owned();
        }
    }

    let mut batch =
        ExtractedRecordBatch::with_budget("order-up-go-doc", "go-doc-v1", max_batch_bytes);
    let lines: Vec<&str> = text.lines().collect();
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        let is_top_level = !line.starts_with(' ') && !line.starts_with('\t');
        let decl_line = u32::try_from(i + 1).ok();

        if is_top_level && trimmed.starts_with("func ") {
            if let Some((name, receiver, kind)) = parse_go_func_header(trimmed) {
                let docs = collect_indented_doc_block(&lines, &mut i);
                let descriptor = match receiver {
                    Some(recv) => format!("{recv}#{name}()."),
                    None => format!("{name}()."),
                };
                let enclosing = receiver
                    .map(|r| {
                        format_synthetic_symbol_id(
                            "go-doc",
                            "gomod",
                            &package,
                            &version,
                            &format!("{r}#"),
                        )
                    })
                    .unwrap_or_default();
                let sym_id =
                    format_synthetic_symbol_id("go-doc", "gomod", &package, &version, &descriptor);
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id,
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: name.to_owned(),
                    kind: kind.to_owned(),
                    signature: trimmed.to_owned(),
                    docs,
                    enclosing_symbol: enclosing,
                    rel_path: None,
                    line: decl_line,
                    col: Some(1),
                })?;
                continue;
            }
        } else if is_top_level && trimmed.starts_with("type ") {
            if let Some((name, kind)) = parse_go_type_header(trimmed) {
                let mut sig = trimmed.to_owned();
                let mut j = i + 1;
                // Skip struct/interface body lines until closing `}` before collecting doc block.
                if trimmed.ends_with('{') {
                    while j < lines.len() && lines[j].trim() != "}" {
                        j += 1;
                    }
                    if j < lines.len() {
                        sig.push_str(" ... }");
                        i = j;
                    }
                }
                let docs = collect_indented_doc_block(&lines, &mut i);
                let sym_id = format_synthetic_symbol_id(
                    "go-doc",
                    "gomod",
                    &package,
                    &version,
                    &format!("{name}#"),
                );
                batch.push_symbol(ExtractedSymbol {
                    symbol: sym_id,
                    scope,
                    package: package.clone(),
                    version: version.clone(),
                    name: name.to_owned(),
                    kind: kind.to_owned(),
                    signature: sig,
                    docs,
                    enclosing_symbol: String::new(),
                    rel_path: None,
                    line: decl_line,
                    col: Some(1),
                })?;
                continue;
            }
        } else if is_top_level && (trimmed.starts_with("const (") || trimmed.starts_with("var (")) {
            let (kind, kw) = if trimmed.starts_with("const ") {
                ("constant", "const")
            } else {
                ("variable", "var")
            };
            i += 1;
            struct BufferedGoSpec {
                idents: Vec<String>,
                sig: String,
                doc: String,
                line: Option<u32>,
            }
            let mut block_specs: Vec<BufferedGoSpec> = Vec::new();
            let mut pending_comments: Vec<String> = Vec::new();
            while i < lines.len() {
                let inner = lines[i].trim();
                let entry_line = u32::try_from(i + 1).ok();
                if inner == ")" {
                    break;
                }
                if inner.is_empty() {
                    pending_comments.clear();
                    i += 1;
                    continue;
                }
                if let Some(c) = inner.strip_prefix("//") {
                    let trimmed_c = c.trim();
                    batch.charge_aux_bytes(std::mem::size_of::<String>() + trimmed_c.len())?;
                    pending_comments.push(trimmed_c.to_owned());
                    i += 1;
                    continue;
                }
                let (code_part, inline_comment) = match inner.split_once("//") {
                    Some((c, doc)) => (c.trim(), Some(doc.trim())),
                    None => (inner, None),
                };
                let mut scanned_idents = 0usize;
                let owned_idents =
                    collect_go_idents_budgeted(code_part, &mut batch, &mut scanned_idents)?;
                if !owned_idents.is_empty() {
                    let mut docs_parts = std::mem::take(&mut pending_comments);
                    if let Some(ic) = inline_comment {
                        if !ic.is_empty() {
                            batch.charge_aux_bytes(std::mem::size_of::<String>() + ic.len())?;
                            docs_parts.push(ic.to_owned());
                        }
                    }
                    let doc_len: usize = docs_parts
                        .iter()
                        .map(String::len)
                        .sum::<usize>()
                        .saturating_add(docs_parts.len().saturating_sub(1));
                    let sig_len = kw.len() + 1 + code_part.len();
                    batch.charge_aux_bytes(
                        std::mem::size_of::<BufferedGoSpec>() + sig_len + doc_len,
                    )?;
                    let doc_joined = docs_parts.join("\n");
                    let sig = format!("{kw} {code_part}");
                    block_specs.push(BufferedGoSpec {
                        idents: owned_idents,
                        sig,
                        doc: doc_joined,
                        line: entry_line,
                    });
                } else {
                    pending_comments.clear();
                }
                i += 1;
            }
            let block_doc = if i < lines.len() && lines[i].trim() == ")" {
                collect_indented_doc_block(&lines, &mut i)
            } else {
                String::new()
            };
            for spec in block_specs {
                let docs = if !spec.doc.is_empty() {
                    spec.doc
                } else {
                    block_doc.clone()
                };
                for name in spec.idents {
                    let sym_id = format_synthetic_symbol_id(
                        "go-doc",
                        "gomod",
                        &package,
                        &version,
                        &format!("{name}."),
                    );
                    batch.push_symbol(ExtractedSymbol {
                        symbol: sym_id,
                        scope,
                        package: package.clone(),
                        version: version.clone(),
                        name,
                        kind: kind.to_owned(),
                        signature: spec.sig.clone(),
                        docs: docs.clone(),
                        enclosing_symbol: String::new(),
                        rel_path: None,
                        line: spec.line,
                        col: Some(1),
                    })?;
                }
            }
            continue;
        } else if is_top_level && (trimmed.starts_with("const ") || trimmed.starts_with("var ")) {
            let (kind, rest) = if let Some(r) = trimmed.strip_prefix("const ") {
                ("constant", r)
            } else {
                ("variable", trimmed.strip_prefix("var ").unwrap_or(""))
            };
            let mut scanned_idents = 0usize;
            let idents = collect_go_idents_budgeted(rest, &mut batch, &mut scanned_idents)?;
            if !idents.is_empty() {
                let docs = collect_indented_doc_block(&lines, &mut i);
                for name in idents {
                    let sym_id = format_synthetic_symbol_id(
                        "go-doc",
                        "gomod",
                        &package,
                        &version,
                        &format!("{name}."),
                    );
                    batch.push_symbol(ExtractedSymbol {
                        symbol: sym_id,
                        scope,
                        package: package.clone(),
                        version: version.clone(),
                        name,
                        kind: kind.to_owned(),
                        signature: trimmed.to_owned(),
                        docs: docs.clone(),
                        enclosing_symbol: String::new(),
                        rel_path: None,
                        line: decl_line,
                        col: Some(1),
                    })?;
                }
                continue;
            }
        }
        i += 1;
    }

    Ok(batch)
}

/// Incrementally scan Go identifiers from a `const`/`var` spec LHS (`A = 1`, `A, B = 1, 2`,
/// `A, B int = 1, 2`), charging `batch` BEFORE allocating each owned identifier so large
/// lists terminate early without exhausting memory. Increments `scanned` per token visited.
fn collect_go_idents_budgeted(
    code: &str,
    batch: &mut ExtractedRecordBatch,
    scanned: &mut usize,
) -> Result<Vec<String>> {
    let lhs = code.split('=').next().unwrap_or(code).trim();
    if lhs.is_empty() {
        return Ok(Vec::new());
    }
    if lhs.contains(',') {
        // Streaming validation without collecting all slices into a Vec first.
        let mut iter = lhs.split(',').map(str::trim).peekable();
        let mut out = Vec::new();
        let mut valid_list = true;
        while let Some(part) = iter.next() {
            *scanned += 1;
            let is_last = iter.peek().is_none();
            let ident_opt = if is_last {
                parse_go_ident(part)
            } else {
                parse_go_ident(part).filter(|&id| id == part)
            };
            let Some(ident) = ident_opt else {
                valid_list = false;
                break;
            };
            if ident != "_" {
                batch.charge_aux_bytes(std::mem::size_of::<String>() + ident.len())?;
                out.push(ident.to_owned());
            }
        }
        if valid_list {
            return Ok(out);
        }
    }
    *scanned += 1;
    match parse_go_ident(lhs) {
        Some(ident) if ident != "_" => {
            batch.charge_aux_bytes(std::mem::size_of::<String>() + ident.len())?;
            Ok(vec![ident.to_owned()])
        }
        _ => Ok(Vec::new()),
    }
}

fn parse_go_ident(code: &str) -> Option<&str> {
    let trimmed = code.trim();
    let len = trimmed
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    if len == 0 {
        return None;
    }
    let ident = &trimmed[..len];
    if ident.as_bytes()[0].is_ascii_digit() {
        return None;
    }
    Some(ident)
}

fn collect_indented_doc_block(lines: &[&str], idx: &mut usize) -> String {
    let mut docs = Vec::new();
    let mut j = *idx + 1;
    while j < lines.len() {
        let l = lines[j];
        if l.starts_with("    ") || l.starts_with('\t') {
            docs.push(l.trim());
            j += 1;
        } else if l.trim().is_empty()
            && j + 1 < lines.len()
            && (lines[j + 1].starts_with("    ") || lines[j + 1].starts_with('\t'))
        {
            docs.push("");
            j += 1;
        } else {
            break;
        }
    }
    *idx = j;
    docs.join("\n").trim().to_owned()
}

fn parse_go_func_header(trimmed: &str) -> Option<(&str, Option<&str>, &'static str)> {
    let rest = trimmed.strip_prefix("func ")?.trim();
    if let Some(after_open) = rest.strip_prefix('(') {
        let close = after_open.find(')')?;
        let recv_clause = after_open[..close].trim();
        let recv_type = recv_clause
            .split_whitespace()
            .last()?
            .trim_start_matches('*')
            .split('[')
            .next()?;
        let after_recv = after_open[close + 1..].trim();
        let name = after_recv.split(['(', '[']).next()?.trim();
        if name.is_empty() {
            return None;
        }
        Some((name, Some(recv_type), "method"))
    } else {
        let name = rest.split(['(', '[']).next()?.trim();
        if name.is_empty() {
            return None;
        }
        Some((name, None, "function"))
    }
}

fn parse_go_type_header(trimmed: &str) -> Option<(&str, &'static str)> {
    let rest = trimmed.strip_prefix("type ")?.trim();
    let mut parts = rest.split_whitespace();
    let raw_name = parts.next()?;
    let name = raw_name.split('[').next()?;
    if name.is_empty() {
        return None;
    }
    let next = parts.next().unwrap_or("");
    let kind = if next.starts_with("struct") {
        "struct"
    } else if next.starts_with("interface") {
        "interface"
    } else {
        "type_alias"
    };
    Some((name, kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_go_doc_types_functions_methods_and_grouped_const_var_blocks() {
        let output = r#"package channel // import "github.com/lightningnetwork/lnd/channel"

CONSTANTS

const (
    // DefaultTimeout is the channel open timeout.
    DefaultTimeout = 30
    MaxPending     = 10 // maximum pending channels
    AlphaConst, BetaConst = 1, 2
)

VARIABLES

var (
    ErrChannelClosed = errors.New("closed")
)
    ErrChannelClosed signals that the channel has already been closed.

FUNCTIONS

func OpenChannel(ctx context.Context, amt int64) (*Channel, error)
    OpenChannel initiates a new Lightning channel with the target peer.

TYPES

type Channel struct {
    ID string
}
    Channel tracks an active Lightning payment channel.

func (c *Channel) Balance() int64
    Balance returns the local spendable satoshis.
"#;

        let batch = extract_go_doc(output, IndexScope::Dep, None, Some("v0.18.0")).unwrap();
        assert_eq!(batch.symbols.len(), 8);
        assert!(batch
            .symbols
            .iter()
            .any(|s| s.name == "AlphaConst" && s.kind == "constant"));
        assert!(batch
            .symbols
            .iter()
            .any(|s| s.name == "BetaConst" && s.kind == "constant"));

        let timeout = batch
            .symbols
            .iter()
            .find(|s| s.name == "DefaultTimeout")
            .unwrap();
        assert_eq!(timeout.kind, "constant");
        assert_eq!(timeout.line, Some(7));
        assert!(timeout.docs.contains("channel open timeout"));

        let max_pending = batch
            .symbols
            .iter()
            .find(|s| s.name == "MaxPending")
            .unwrap();
        assert_eq!(max_pending.kind, "constant");
        assert_eq!(max_pending.docs, "maximum pending channels");

        let err_closed = batch
            .symbols
            .iter()
            .find(|s| s.name == "ErrChannelClosed")
            .unwrap();
        assert_eq!(err_closed.kind, "variable");
        assert!(err_closed.docs.contains("already been closed"));

        let open = batch
            .symbols
            .iter()
            .find(|s| s.name == "OpenChannel")
            .unwrap();
        assert_eq!(open.package, "github.com/lightningnetwork/lnd/channel");
        assert_eq!(open.version, "v0.18.0");
        assert_eq!(open.line, Some(21));
        assert!(open.docs.contains("initiates a new Lightning channel"));

        let chan = batch.symbols.iter().find(|s| s.name == "Channel").unwrap();
        assert_eq!(chan.line, Some(26));

        let bal = batch.symbols.iter().find(|s| s.name == "Balance").unwrap();
        assert_eq!(bal.kind, "method");
        assert_eq!(bal.line, Some(31));
        assert!(bal.enclosing_symbol.contains("Channel#"));
    }

    #[test]
    fn grouped_go_large_identifier_list_terminates_early_under_small_batch_budget() {
        let mut names = Vec::new();
        let mut vals = Vec::new();
        for idx in 0..500 {
            names.push(format!("IdentNameNumber{idx:04}"));
            vals.push(idx.to_string());
        }
        let spec_line = format!("{} = {}", names.join(", "), vals.join(", "));

        // Verify incremental scanning stops immediately when the budget is hit (never scans all 500).
        let mut tiny_batch = ExtractedRecordBatch::with_budget("go", "1", 200);
        let mut scanned = 0usize;
        let err = collect_go_idents_budgeted(&spec_line, &mut tiny_batch, &mut scanned)
            .unwrap_err()
            .to_string();
        assert!(err.contains("batch byte budget"), "unexpected err: {err}");
        assert!(
            scanned < 10,
            "scanner must terminate early on budget exhaustion, scanned {scanned} of 500"
        );
        assert!(
            tiny_batch.used_bytes() <= 200,
            "budget must not be exceeded before stopping: {}",
            tiny_batch.used_bytes()
        );

        let doc =
            format!("package big // import \"example.com/big\"\n\nconst (\n    {spec_line}\n)\n");
        let err2 = extract_go_doc_with_budget(&doc, IndexScope::Dep, None, None, 200)
            .unwrap_err()
            .to_string();
        assert!(err2.contains("batch byte budget"), "unexpected err: {err2}");
    }
}
