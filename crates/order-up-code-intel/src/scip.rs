//! Zero-dependency, bounds-checked SCIP protobuf3 decoder, encoder, and symbol parser.
//!
//! Conforms to `sourcegraph/scip`'s `scip.proto` wire format so `index.scip`
//! files emitted by `rust-analyzer scip`, `scip-typescript`, `scip-python`,
//! and `scip-go` ingest identically without requiring `protoc` or extra crates.

use thiserror::Error;

const MAX_NESTING_DEPTH: usize = 32;
const MAX_VARINT_BYTES: usize = 10;
/// Protobuf maximum valid field number (`2^29 - 1`).
const MAX_PROTO_FIELD_NUMBER: u64 = (1 << 29) - 1;

/// Default maximum SCIP file size accepted by CLI build (128 MiB).
pub const DEFAULT_MAX_SCIP_INPUT_BYTES: u64 = 128 * 1024 * 1024;

/// Aggregate decode budgets preventing allocation amplification from hostile inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScipDecodeLimits {
    pub max_input_bytes: usize,
    pub max_documents: usize,
    pub max_symbols: usize,
    pub max_occurrences: usize,
    pub max_relationships: usize,
    pub max_string_bytes: usize,
}

impl Default for ScipDecodeLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 128 * 1024 * 1024,
            max_documents: 250_000,
            max_symbols: 2_000_000,
            max_occurrences: 10_000_000,
            max_relationships: 4_000_000,
            max_string_bytes: 256 * 1024 * 1024,
        }
    }
}

/// Wire decoding errors for malformed or hostile SCIP protobuf payloads.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ScipDecodeError {
    #[error("unexpected end of SCIP protobuf buffer")]
    UnexpectedEof,
    #[error("varint exceeded 64 bits")]
    VarintOverflow,
    #[error("invalid protobuf field tag {0}")]
    InvalidTag(u64),
    #[error("unsupported protobuf wire type {0}")]
    UnsupportedWireType(u8),
    #[error("nested protobuf message exceeded depth limit ({MAX_NESTING_DEPTH})")]
    MaxDepthExceeded,
    #[error("invalid UTF-8 in SCIP string field")]
    InvalidUtf8,
    #[error("length-delimited field length {0} exceeds remaining buffer")]
    LengthOutOfBounds(u64),
    #[error("SCIP decode budget exceeded: {0}")]
    BudgetExceeded(&'static str),
}

/// Top-level `scip.Index` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipIndex {
    pub metadata: Option<ScipMetadata>,
    pub documents: Vec<ScipDocument>,
    pub external_symbols: Vec<ScipSymbolInformation>,
}

/// `scip.Metadata` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipMetadata {
    pub version: i32,
    pub tool_info: Option<ScipToolInfo>,
    pub project_root: String,
    pub text_document_encoding: i32,
}

/// `scip.ToolInfo` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipToolInfo {
    pub name: String,
    pub version: String,
    pub arguments: Vec<String>,
}

/// `scip.Document` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipDocument {
    pub relative_path: String,
    pub language: String,
    pub occurrences: Vec<ScipOccurrence>,
    pub symbols: Vec<ScipSymbolInformation>,
    pub position_encoding: i32,
}

/// `scip.Signature` message (`signature_documentation`).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipSignature {
    pub language: String,
    pub text: String,
}

/// `scip.SymbolInformation` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipSymbolInformation {
    pub symbol: String,
    pub documentation: Vec<String>,
    pub relationships: Vec<ScipRelationship>,
    pub kind: i32,
    pub display_name: String,
    pub signature_documentation: Option<ScipSignature>,
    pub enclosing_symbol: String,
}

/// `scip.Relationship` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipRelationship {
    pub symbol: String,
    pub is_reference: bool,
    pub is_implementation: bool,
    pub is_type_definition: bool,
    pub is_definition: bool,
}

/// Validated nonnegative, ordered source range decoded from SCIP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSpan {
    /// 0-based start line.
    pub start_line: u32,
    /// 0-based start column.
    pub start_col: u32,
    /// 0-based end line.
    pub end_line: u32,
    /// 0-based end column.
    pub end_col: u32,
}

impl SourceSpan {
    /// Validate nonnegativity and half-open range ordering.
    pub fn from_i32(start_line: i32, start_col: i32, end_line: i32, end_col: i32) -> Option<Self> {
        let start_line = u32::try_from(start_line).ok()?;
        let start_col = u32::try_from(start_col).ok()?;
        let end_line = u32::try_from(end_line).ok()?;
        let end_col = u32::try_from(end_col).ok()?;
        if end_line < start_line || (end_line == start_line && end_col < start_col) {
            return None;
        }
        Some(Self {
            start_line,
            start_col,
            end_line,
            end_col,
        })
    }
}

/// `scip.Occurrence` message.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScipOccurrence {
    /// Legacy `[startLine, startChar, endChar]` or `[startLine, startChar, endLine, endChar]`.
    pub legacy_range: Vec<i32>,
    /// Set when >4 elements were decoded in legacy `range`, marking it malformed.
    pub legacy_range_overflow: bool,
    /// Preferred typed range (`single_line_range` or `multi_line_range`).
    pub typed_range: Option<SourceSpan>,
    pub symbol: String,
    pub symbol_roles: i32,
    pub override_documentation: Vec<String>,
}

impl ScipOccurrence {
    /// Bitflag `SymbolRole.Definition` (`0x1`).
    pub const ROLE_DEFINITION: i32 = 0x1;
    /// Bitflag `SymbolRole.Import` (`0x2`).
    pub const ROLE_IMPORT: i32 = 0x2;
    /// Bitflag `SymbolRole.WriteAccess` (`0x4`).
    pub const ROLE_WRITE_ACCESS: i32 = 0x4;
    /// Bitflag `SymbolRole.ReadAccess` (`0x8`).
    pub const ROLE_READ_ACCESS: i32 = 0x8;
    /// Bitflag `SymbolRole.ForwardDefinition` (`0x40`).
    pub const ROLE_FORWARD_DEFINITION: i32 = 0x40;

    pub fn is_definition(&self) -> bool {
        (self.symbol_roles & Self::ROLE_DEFINITION) != 0
    }

    pub fn is_import(&self) -> bool {
        (self.symbol_roles & Self::ROLE_IMPORT) != 0
    }

    /// Resolve preferred validated `typed_range`, falling back to validated `legacy_range`.
    /// Malformed negative, inverted, or >4-element ranges return `None`.
    pub fn span(&self) -> Option<SourceSpan> {
        if let Some(span) = self.typed_range {
            return Some(span);
        }
        if self.legacy_range_overflow {
            return None;
        }
        match self.legacy_range.as_slice() {
            [line, start_col, end_col] => SourceSpan::from_i32(*line, *start_col, *line, *end_col),
            [start_line, start_col, end_line, end_col] => {
                SourceSpan::from_i32(*start_line, *start_col, *end_line, *end_col)
            }
            _ => None,
        }
    }
}

/// Structured components parsed from a SCIP symbol string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedScipSymbol {
    pub is_local: bool,
    pub scheme: String,
    pub manager: String,
    pub package: String,
    pub version: String,
    pub descriptors: String,
    pub short_name: String,
}

/// Parse a SCIP symbol string (`"<scheme> <manager> <pkg> <version> <descriptors>"` or `"local <id>"`).
pub fn parse_scip_symbol(raw: &str) -> ParsedScipSymbol {
    if raw.starts_with("local ") || raw == "local" {
        return ParsedScipSymbol {
            is_local: true,
            scheme: "local".to_owned(),
            manager: String::new(),
            package: String::new(),
            version: String::new(),
            descriptors: raw.to_owned(),
            short_name: raw.to_owned(),
        };
    }

    let (scheme, rest) = split_scip_token(raw);
    let (manager, rest) = split_scip_token(rest);
    let (package, rest) = split_scip_token(rest);
    let (version, descriptors) = split_scip_token(rest);

    let package = if package == "." {
        String::new()
    } else {
        package
    };
    let version = if version == "." {
        String::new()
    } else {
        version
    };
    let manager = if manager == "." {
        String::new()
    } else {
        manager
    };

    let short_name = parse_descriptor_leaf_name(descriptors);

    ParsedScipSymbol {
        is_local: false,
        scheme,
        manager,
        package,
        version,
        descriptors: descriptors.to_owned(),
        short_name,
    }
}

/// Split one space-delimited SCIP header token, unescaping SCIP's double-space (`"  "`) encoding.
fn split_scip_token(input: &str) -> (String, &str) {
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b' ' {
            if i + 1 < bytes.len() && bytes[i + 1] == b' ' {
                out.push(' ');
                i += 2;
                continue;
            }
            return (out, &input[i + 1..]);
        }
        let ch = input[i..].chars().next().expect("valid UTF-8 slice");
        out.push(ch);
        i += ch.len_utf8();
    }
    (out, "")
}

/// Parse a SCIP descriptor sequence left-to-right according to the `scip.proto`
/// descriptor grammar (backtick-escaped identifiers, method disambiguators
/// `name(disambig).`, parameters `(param)`, and type parameters `[T]`) and
/// return the final descriptor's identifier name.
fn parse_descriptor_leaf_name(descriptors: &str) -> String {
    let mut rest = descriptors;
    let mut last_name: Option<String> = None;

    while !rest.is_empty() {
        if let Some(after_open) = rest.strip_prefix('(') {
            // Parameter descriptor: `(<name>)`
            let (name, rem) = parse_scip_identifier(after_open, b')');
            if let Some(after_close) = rem.strip_prefix(')') {
                if !name.is_empty() {
                    last_name = Some(name);
                }
                rest = after_close;
                continue;
            }
            break;
        }
        if let Some(after_open) = rest.strip_prefix('[') {
            // Type parameter descriptor: `[<name>]`
            let (name, rem) = parse_scip_identifier(after_open, b']');
            if let Some(after_close) = rem.strip_prefix(']') {
                if !name.is_empty() {
                    last_name = Some(name);
                }
                rest = after_close;
                continue;
            }
            break;
        }

        let (name, rem) = parse_scip_descriptor_name(rest);
        if name.is_empty() && rem.len() == rest.len() {
            break;
        }
        if !name.is_empty() {
            last_name = Some(name);
        }

        if let Some(after_open) = rem.strip_prefix('(') {
            // Method descriptor: `<name>(<disambiguator>).`
            let (_disambig, after_disambig) = parse_scip_identifier(after_open, b')');
            if let Some(after_close) = after_disambig.strip_prefix(").") {
                rest = after_close;
                continue;
            }
            if let Some(after_close) = after_disambig.strip_prefix(')') {
                rest = after_close;
                continue;
            }
            break;
        }

        // Standard single-character descriptor suffixes: `/`, `#`, `.`, `:`, `!`
        if let Some(next) = rem.strip_prefix(['/', '#', '.', ':', '!']) {
            rest = next;
        } else {
            break;
        }
    }

    last_name.unwrap_or_else(|| descriptors.to_owned())
}

/// Parse a SCIP identifier (either backtick-quoted with ` `` ` escaping, or
/// simple identifier characters) stopping before a descriptor suffix.
fn parse_scip_descriptor_name(input: &str) -> (String, &str) {
    if let Some(after_tick) = input.strip_prefix('`') {
        return parse_backtick_identifier(after_tick);
    }
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if matches!(
            b,
            b'/' | b'#' | b'.' | b':' | b'!' | b'(' | b'[' | b')' | b']'
        ) {
            break;
        }
        i += 1;
    }
    (input[..i].to_owned(), &input[i..])
}

/// Parse an identifier inside `(...)` or `[...]`, supporting backtick quoting.
fn parse_scip_identifier(input: &str, closing: u8) -> (String, &str) {
    if let Some(after_tick) = input.strip_prefix('`') {
        return parse_backtick_identifier(after_tick);
    }
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i] != closing {
        i += 1;
    }
    (input[..i].to_owned(), &input[i..])
}

fn parse_backtick_identifier(after_open_tick: &str) -> (String, &str) {
    let bytes = after_open_tick.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                out.push('`');
                i += 2;
                continue;
            }
            return (out, &after_open_tick[i + 1..]);
        }
        let ch = after_open_tick[i..]
            .chars()
            .next()
            .expect("valid UTF-8 slice");
        out.push(ch);
        i += ch.len_utf8();
    }
    (out, "")
}

/// Map `scip.SymbolInformation.Kind` enum numbers to concise canonical lowercase names.
pub fn scip_kind_name(kind: i32) -> &'static str {
    match kind {
        1 => "array",
        2 => "assertion",
        3 => "associated_type",
        4 => "attribute",
        7 => "class",
        8 => "constant",
        9 => "constructor",
        11 => "enum",
        12 => "enum_member",
        13 => "event",
        15 => "field",
        16 => "file",
        17 => "function",
        18 => "getter",
        21 => "interface",
        25 => "macro",
        26 => "method",
        28 => "message",
        29 => "module",
        30 => "namespace",
        33 => "object",
        34 => "operator",
        35 => "package",
        37 => "parameter",
        41 => "property",
        42 => "protocol",
        45 => "setter",
        46 => "signature",
        49 => "struct",
        53 => "trait",
        54 => "type",
        55 => "type_alias",
        56 => "type_class",
        58 => "type_parameter",
        59 => "union",
        60 => "value",
        61 => "variable",
        62 => "contract",
        63 => "error",
        64 => "library",
        66 => "abstract_method",
        67 => "method_spec",
        68 => "protocol_method",
        70 => "trait_method",
        79 => "static_field",
        80 => "static_method",
        81 => "static_property",
        82 => "static_variable",
        _ => "symbol",
    }
}

struct DecodeBudget {
    limits: ScipDecodeLimits,
    documents: usize,
    symbols: usize,
    occurrences: usize,
    relationships: usize,
    string_bytes: usize,
}

impl DecodeBudget {
    fn new(limits: ScipDecodeLimits) -> Self {
        Self {
            limits,
            documents: 0,
            symbols: 0,
            occurrences: 0,
            relationships: 0,
            string_bytes: 0,
        }
    }

    fn charge_document(&mut self) -> Result<(), ScipDecodeError> {
        self.documents += 1;
        if self.documents > self.limits.max_documents {
            return Err(ScipDecodeError::BudgetExceeded("max_documents"));
        }
        Ok(())
    }

    fn charge_symbol(&mut self) -> Result<(), ScipDecodeError> {
        self.symbols += 1;
        if self.symbols > self.limits.max_symbols {
            return Err(ScipDecodeError::BudgetExceeded("max_symbols"));
        }
        Ok(())
    }

    fn charge_occurrence(&mut self) -> Result<(), ScipDecodeError> {
        self.occurrences += 1;
        if self.occurrences > self.limits.max_occurrences {
            return Err(ScipDecodeError::BudgetExceeded("max_occurrences"));
        }
        Ok(())
    }

    fn charge_relationship(&mut self) -> Result<(), ScipDecodeError> {
        self.relationships += 1;
        if self.relationships > self.limits.max_relationships {
            return Err(ScipDecodeError::BudgetExceeded("max_relationships"));
        }
        Ok(())
    }

    fn charge_string(&mut self, len: usize) -> Result<(), ScipDecodeError> {
        // Charge both payload bytes and per-String slot overhead so empty repeated strings cannot exhaust heap.
        let cost = len.saturating_add(std::mem::size_of::<String>());
        self.string_bytes = self.string_bytes.saturating_add(cost);
        if self.string_bytes > self.limits.max_string_bytes {
            return Err(ScipDecodeError::BudgetExceeded("max_string_bytes"));
        }
        Ok(())
    }
}

/// Decode a binary `index.scip` buffer into [`ScipIndex`] using default safety budgets.
pub fn decode_index(bytes: &[u8]) -> Result<ScipIndex, ScipDecodeError> {
    decode_index_with_limits(bytes, ScipDecodeLimits::default())
}

/// Decode a binary `index.scip` buffer with explicit allocation/record budgets.
pub fn decode_index_with_limits(
    bytes: &[u8],
    limits: ScipDecodeLimits,
) -> Result<ScipIndex, ScipDecodeError> {
    if bytes.len() > limits.max_input_bytes {
        return Err(ScipDecodeError::BudgetExceeded("max_input_bytes"));
    }
    let mut budget = DecodeBudget::new(limits);
    let mut cursor = WireCursor::new(bytes, 0);
    let mut index = ScipIndex::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Len) => {
                let slice = cursor.read_len_delimited()?;
                index.metadata = Some(decode_metadata(slice, cursor.depth + 1, &mut budget)?);
            }
            (2, WireType::Len) => {
                budget.charge_document()?;
                let slice = cursor.read_len_delimited()?;
                index
                    .documents
                    .push(decode_document(slice, cursor.depth + 1, &mut budget)?);
            }
            (3, WireType::Len) => {
                budget.charge_symbol()?;
                let slice = cursor.read_len_delimited()?;
                index.external_symbols.push(decode_symbol_info(
                    slice,
                    cursor.depth + 1,
                    &mut budget,
                )?);
            }
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(index)
}

fn decode_metadata(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipMetadata, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut meta = ScipMetadata::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Varint) => meta.version = cursor.read_varint()? as i32,
            (2, WireType::Len) => {
                let slice = cursor.read_len_delimited()?;
                meta.tool_info = Some(decode_tool_info(slice, depth + 1, budget)?);
            }
            (3, WireType::Len) => meta.project_root = cursor.read_string(budget)?,
            (4, WireType::Varint) => meta.text_document_encoding = cursor.read_varint()? as i32,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(meta)
}

fn decode_tool_info(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipToolInfo, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut info = ScipToolInfo::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Len) => info.name = cursor.read_string(budget)?,
            (2, WireType::Len) => info.version = cursor.read_string(budget)?,
            (3, WireType::Len) => info.arguments.push(cursor.read_string(budget)?),
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(info)
}

fn decode_document(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipDocument, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut doc = ScipDocument::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Len) => doc.relative_path = cursor.read_string(budget)?,
            (2, WireType::Len) => {
                budget.charge_occurrence()?;
                let slice = cursor.read_len_delimited()?;
                doc.occurrences
                    .push(decode_occurrence(slice, depth + 1, budget)?);
            }
            (3, WireType::Len) => {
                budget.charge_symbol()?;
                let slice = cursor.read_len_delimited()?;
                doc.symbols
                    .push(decode_symbol_info(slice, depth + 1, budget)?);
            }
            (4, WireType::Len) => doc.language = cursor.read_string(budget)?,
            (6, WireType::Varint) => doc.position_encoding = cursor.read_varint()? as i32,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(doc)
}

fn decode_signature(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipSignature, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut sig = ScipSignature::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (4, WireType::Len) => sig.language = cursor.read_string(budget)?,
            (5, WireType::Len) => sig.text = cursor.read_string(budget)?,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(sig)
}

fn decode_symbol_info(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipSymbolInformation, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut sym = ScipSymbolInformation::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Len) => sym.symbol = cursor.read_string(budget)?,
            (3, WireType::Len) => sym.documentation.push(cursor.read_string(budget)?),
            (4, WireType::Len) => {
                budget.charge_relationship()?;
                let slice = cursor.read_len_delimited()?;
                sym.relationships
                    .push(decode_relationship(slice, depth + 1, budget)?);
            }
            (5, WireType::Varint) => sym.kind = cursor.read_varint()? as i32,
            (6, WireType::Len) => sym.display_name = cursor.read_string(budget)?,
            (7, WireType::Len) => {
                let slice = cursor.read_len_delimited()?;
                sym.signature_documentation = Some(decode_signature(slice, depth + 1, budget)?);
            }
            (8, WireType::Len) => sym.enclosing_symbol = cursor.read_string(budget)?,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(sym)
}

fn decode_relationship(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipRelationship, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut rel = ScipRelationship::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Len) => rel.symbol = cursor.read_string(budget)?,
            (2, WireType::Varint) => rel.is_reference = cursor.read_varint()? != 0,
            (3, WireType::Varint) => rel.is_implementation = cursor.read_varint()? != 0,
            (4, WireType::Varint) => rel.is_type_definition = cursor.read_varint()? != 0,
            (5, WireType::Varint) => rel.is_definition = cursor.read_varint()? != 0,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(rel)
}

fn decode_occurrence(
    bytes: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<ScipOccurrence, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut occ = ScipOccurrence::default();
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Varint) => {
                let val = cursor.read_varint()? as i32;
                if occ.legacy_range.len() < 4 {
                    occ.legacy_range.push(val);
                } else {
                    occ.legacy_range_overflow = true;
                }
            }
            (1, WireType::Len) => {
                let packed = cursor.read_len_delimited()?;
                let mut pcur = WireCursor::new(packed, depth + 1);
                while !pcur.is_eof() {
                    let val = pcur.read_varint()? as i32;
                    if occ.legacy_range.len() < 4 {
                        occ.legacy_range.push(val);
                    } else {
                        occ.legacy_range_overflow = true;
                    }
                }
            }
            (2, WireType::Len) => occ.symbol = cursor.read_string(budget)?,
            (3, WireType::Varint) => occ.symbol_roles = cursor.read_varint()? as i32,
            (4, WireType::Len) => occ.override_documentation.push(cursor.read_string(budget)?),
            (8, WireType::Len) => {
                let slice = cursor.read_len_delimited()?;
                occ.typed_range = decode_single_line_range(slice, depth + 1)?;
            }
            (9, WireType::Len) => {
                let slice = cursor.read_len_delimited()?;
                occ.typed_range = decode_multi_line_range(slice, depth + 1)?;
            }
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(occ)
}

fn decode_single_line_range(
    bytes: &[u8],
    depth: usize,
) -> Result<Option<SourceSpan>, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut line = 0i32;
    let mut start_col = 0i32;
    let mut end_col = 0i32;
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Varint) => line = cursor.read_varint()? as i32,
            (2, WireType::Varint) => start_col = cursor.read_varint()? as i32,
            (3, WireType::Varint) => end_col = cursor.read_varint()? as i32,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(SourceSpan::from_i32(line, start_col, line, end_col))
}

fn decode_multi_line_range(
    bytes: &[u8],
    depth: usize,
) -> Result<Option<SourceSpan>, ScipDecodeError> {
    let mut cursor = WireCursor::new(bytes, depth);
    cursor.check_depth()?;
    let mut start_line = 0i32;
    let mut start_col = 0i32;
    let mut end_line = 0i32;
    let mut end_col = 0i32;
    while !cursor.is_eof() {
        let (field_num, wire_type) = cursor.read_tag()?;
        match (field_num, wire_type) {
            (1, WireType::Varint) => start_line = cursor.read_varint()? as i32,
            (2, WireType::Varint) => start_col = cursor.read_varint()? as i32,
            (3, WireType::Varint) => end_line = cursor.read_varint()? as i32,
            (4, WireType::Varint) => end_col = cursor.read_varint()? as i32,
            _ => cursor.skip_field(wire_type)?,
        }
    }
    Ok(SourceSpan::from_i32(
        start_line, start_col, end_line, end_col,
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireType {
    Varint,
    Fixed64,
    Len,
    Fixed32,
}

struct WireCursor<'a> {
    buf: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> WireCursor<'a> {
    fn new(buf: &'a [u8], depth: usize) -> Self {
        Self { buf, pos: 0, depth }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn check_depth(&self) -> Result<(), ScipDecodeError> {
        if self.depth > MAX_NESTING_DEPTH {
            return Err(ScipDecodeError::MaxDepthExceeded);
        }
        Ok(())
    }

    fn read_varint(&mut self) -> Result<u64, ScipDecodeError> {
        let mut value = 0u64;
        let mut shift = 0u32;
        for _ in 0..MAX_VARINT_BYTES {
            let byte = *self
                .buf
                .get(self.pos)
                .ok_or(ScipDecodeError::UnexpectedEof)?;
            self.pos += 1;
            if shift == 63 && byte > 1 {
                return Err(ScipDecodeError::VarintOverflow);
            }
            value |= u64::from(byte & 0x7f) << shift;
            if (byte & 0x80) == 0 {
                return Ok(value);
            }
            shift += 7;
        }
        Err(ScipDecodeError::VarintOverflow)
    }

    fn read_tag(&mut self) -> Result<(u32, WireType), ScipDecodeError> {
        let raw = self.read_varint()?;
        let field_num = raw >> 3;
        if field_num == 0 || field_num > MAX_PROTO_FIELD_NUMBER {
            return Err(ScipDecodeError::InvalidTag(raw));
        }
        let wire_raw = (raw & 0x07) as u8;
        let wire_type = match wire_raw {
            0 => WireType::Varint,
            1 => WireType::Fixed64,
            2 => WireType::Len,
            5 => WireType::Fixed32,
            other => return Err(ScipDecodeError::UnsupportedWireType(other)),
        };
        Ok((field_num as u32, wire_type))
    }

    fn read_len_delimited(&mut self) -> Result<&'a [u8], ScipDecodeError> {
        let len_u64 = self.read_varint()?;
        let len =
            usize::try_from(len_u64).map_err(|_| ScipDecodeError::LengthOutOfBounds(len_u64))?;
        let end = self
            .pos
            .checked_add(len)
            .ok_or(ScipDecodeError::LengthOutOfBounds(len_u64))?;
        if end > self.buf.len() {
            return Err(ScipDecodeError::LengthOutOfBounds(len_u64));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_string(&mut self, budget: &mut DecodeBudget) -> Result<String, ScipDecodeError> {
        let slice = self.read_len_delimited()?;
        budget.charge_string(slice.len())?;
        let text = std::str::from_utf8(slice).map_err(|_| ScipDecodeError::InvalidUtf8)?;
        Ok(text.to_owned())
    }

    fn skip_bytes(&mut self, n: usize) -> Result<(), ScipDecodeError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(ScipDecodeError::UnexpectedEof)?;
        if end > self.buf.len() {
            return Err(ScipDecodeError::UnexpectedEof);
        }
        self.pos = end;
        Ok(())
    }

    fn skip_field(&mut self, wire_type: WireType) -> Result<(), ScipDecodeError> {
        match wire_type {
            WireType::Varint => {
                self.read_varint()?;
                Ok(())
            }
            WireType::Fixed64 => self.skip_bytes(8),
            WireType::Len => {
                self.read_len_delimited()?;
                Ok(())
            }
            WireType::Fixed32 => self.skip_bytes(4),
        }
    }
}

/// Encode a [`ScipIndex`] to standard SCIP protobuf3 wire bytes (useful for fixtures and tests).
pub fn encode_index(index: &ScipIndex) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(meta) = &index.metadata {
        let mut buf = Vec::new();
        if meta.version != 0 {
            write_varint_field(&mut buf, 1, meta.version as u64);
        }
        if let Some(tool) = &meta.tool_info {
            let mut tbuf = Vec::new();
            write_string_field(&mut tbuf, 1, &tool.name);
            write_string_field(&mut tbuf, 2, &tool.version);
            for arg in &tool.arguments {
                write_string_field(&mut tbuf, 3, arg);
            }
            write_bytes_field(&mut buf, 2, &tbuf);
        }
        write_string_field(&mut buf, 3, &meta.project_root);
        if meta.text_document_encoding != 0 {
            write_varint_field(&mut buf, 4, meta.text_document_encoding as u64);
        }
        write_bytes_field(&mut out, 1, &buf);
    }
    for doc in &index.documents {
        let mut dbuf = Vec::new();
        write_string_field(&mut dbuf, 1, &doc.relative_path);
        for occ in &doc.occurrences {
            let mut obuf = Vec::new();
            if !occ.legacy_range.is_empty() && !occ.legacy_range_overflow {
                let mut packed = Vec::new();
                for &v in &occ.legacy_range {
                    write_varint(&mut packed, v as u64);
                }
                write_bytes_field(&mut obuf, 1, &packed);
            }
            write_string_field(&mut obuf, 2, &occ.symbol);
            if occ.symbol_roles != 0 {
                write_varint_field(&mut obuf, 3, occ.symbol_roles as u64);
            }
            for odoc in &occ.override_documentation {
                write_string_field(&mut obuf, 4, odoc);
            }
            if let Some(span) = occ.typed_range {
                let mut rbuf = Vec::new();
                if span.start_line == span.end_line {
                    write_varint_field(&mut rbuf, 1, u64::from(span.start_line));
                    write_varint_field(&mut rbuf, 2, u64::from(span.start_col));
                    write_varint_field(&mut rbuf, 3, u64::from(span.end_col));
                    write_bytes_field(&mut obuf, 8, &rbuf);
                } else {
                    write_varint_field(&mut rbuf, 1, u64::from(span.start_line));
                    write_varint_field(&mut rbuf, 2, u64::from(span.start_col));
                    write_varint_field(&mut rbuf, 3, u64::from(span.end_line));
                    write_varint_field(&mut rbuf, 4, u64::from(span.end_col));
                    write_bytes_field(&mut obuf, 9, &rbuf);
                }
            }
            write_bytes_field(&mut dbuf, 2, &obuf);
        }
        for sym in &doc.symbols {
            let sbuf = encode_symbol_info(sym);
            write_bytes_field(&mut dbuf, 3, &sbuf);
        }
        write_string_field(&mut dbuf, 4, &doc.language);
        if doc.position_encoding != 0 {
            write_varint_field(&mut dbuf, 6, doc.position_encoding as u64);
        }
        write_bytes_field(&mut out, 2, &dbuf);
    }
    for sym in &index.external_symbols {
        let sbuf = encode_symbol_info(sym);
        write_bytes_field(&mut out, 3, &sbuf);
    }
    out
}

fn encode_symbol_info(sym: &ScipSymbolInformation) -> Vec<u8> {
    let mut buf = Vec::new();
    write_string_field(&mut buf, 1, &sym.symbol);
    for doc in &sym.documentation {
        write_string_field(&mut buf, 3, doc);
    }
    for rel in &sym.relationships {
        let mut rbuf = Vec::new();
        write_string_field(&mut rbuf, 1, &rel.symbol);
        if rel.is_reference {
            write_varint_field(&mut rbuf, 2, 1);
        }
        if rel.is_implementation {
            write_varint_field(&mut rbuf, 3, 1);
        }
        if rel.is_type_definition {
            write_varint_field(&mut rbuf, 4, 1);
        }
        if rel.is_definition {
            write_varint_field(&mut rbuf, 5, 1);
        }
        write_bytes_field(&mut buf, 4, &rbuf);
    }
    if sym.kind != 0 {
        write_varint_field(&mut buf, 5, sym.kind as u64);
    }
    write_string_field(&mut buf, 6, &sym.display_name);
    if let Some(sig) = &sym.signature_documentation {
        let mut sigbuf = Vec::new();
        write_string_field(&mut sigbuf, 4, &sig.language);
        write_string_field(&mut sigbuf, 5, &sig.text);
        write_bytes_field(&mut buf, 7, &sigbuf);
    }
    write_string_field(&mut buf, 8, &sym.enclosing_symbol);
    buf
}

fn write_varint(out: &mut Vec<u8>, mut val: u64) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        if val == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

fn write_varint_field(out: &mut Vec<u8>, field_num: u32, val: u64) {
    write_varint(out, u64::from(field_num) << 3);
    write_varint(out, val);
}

fn write_bytes_field(out: &mut Vec<u8>, field_num: u32, bytes: &[u8]) {
    write_varint(out, (u64::from(field_num) << 3) | 2);
    write_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn write_string_field(out: &mut Vec<u8>, field_num: u32, text: &str) {
    if !text.is_empty() {
        write_bytes_field(out, field_num, text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_independent_hand_constructed_scip_protobuf_wire_bytes() {
        // Independent wire fixture built directly from `scip.proto` field numbers
        // (without calling `encode_index`):
        // Index {
        //   documents (field 2, len): Document {
        //     relative_path (field 1): "a.rs"
        //     language (field 4): "rust"
        //     occurrences (field 2): Occurrence {
        //       range (field 1, packed): [2, 4, 9]
        //       symbol (field 2): "scip-go gomod example.com/v 1.0.0 pkg/Run()."
        //       symbol_roles (field 3): 1 (Definition)
        //     }
        //   }
        // }
        let sym = b"scip-go gomod example.com/v 1.0.0 pkg/Run().";
        let mut occ = Vec::new();
        occ.extend_from_slice(&[0x0a, 0x03, 0x02, 0x04, 0x09]); // field 1 packed [2,4,9]
        occ.push(0x12); // field 2 len
        occ.push(sym.len() as u8);
        occ.extend_from_slice(sym);
        occ.extend_from_slice(&[0x18, 0x01]); // field 3 varint 1

        let mut doc = Vec::new();
        doc.extend_from_slice(&[0x0a, 0x04, b'a', b'.', b'r', b's']); // field 1 "a.rs"
        doc.push(0x12); // field 2 len
        doc.push(occ.len() as u8);
        doc.extend_from_slice(&occ);
        doc.extend_from_slice(&[0x22, 0x04, b'r', b'u', b's', b't']); // field 4 "rust"

        let mut index_wire = Vec::new();
        index_wire.push(0x12); // Index.documents = field 2 len
        index_wire.push(doc.len() as u8);
        index_wire.extend_from_slice(&doc);

        let decoded = decode_index(&index_wire).expect("decode independent wire bytes");
        assert_eq!(decoded.documents.len(), 1);
        assert_eq!(decoded.documents[0].relative_path, "a.rs");
        assert_eq!(decoded.documents[0].language, "rust");
        let o = &decoded.documents[0].occurrences[0];
        assert!(o.is_definition());
        assert_eq!(
            o.span(),
            Some(SourceSpan {
                start_line: 2,
                start_col: 4,
                end_line: 2,
                end_col: 9,
            })
        );
    }

    #[test]
    fn parses_scip_descriptor_grammar_including_quoted_dots_and_params() {
        let rust = parse_scip_symbol("rust-analyzer cargo order-up-core 0.1.0 config/RuntimeMode#");
        assert!(!rust.is_local);
        assert_eq!(rust.package, "order-up-core");
        assert_eq!(rust.short_name, "RuntimeMode");

        let quoted_leaf = parse_scip_symbol("scip-typescript npm app 1.0.0 src/`index.ts`.");
        assert_eq!(quoted_leaf.short_name, "index.ts");

        let method_in_quoted =
            parse_scip_symbol("scip-typescript npm @scope/pkg 2.3.1 src/`index.ts`/run(1).");
        assert_eq!(method_in_quoted.package, "@scope/pkg");
        assert_eq!(method_in_quoted.short_name, "run");

        let param = parse_scip_symbol("rust-analyzer cargo demo 0.1.0 foo().(arg)");
        assert_eq!(param.short_name, "arg");

        let type_param = parse_scip_symbol("rust-analyzer cargo demo 0.1.0 Map#[K]");
        assert_eq!(type_param.short_name, "K");

        let escaped_tick = parse_scip_symbol("scip-python pypi app 1.0.0 `a``b`.");
        assert_eq!(escaped_tick.short_name, "a`b");

        assert!(parse_scip_symbol("local 42").is_local);
    }

    #[test]
    fn rejects_negative_or_inverted_spans_and_enforces_29bit_field_limit_and_budgets() {
        // Negative legacy range must not silently map to line 0.
        let neg = ScipOccurrence {
            legacy_range: vec![-1, 0, 5],
            ..Default::default()
        };
        assert_eq!(neg.span(), None);

        // Inverted range must return None.
        let inv = ScipOccurrence {
            legacy_range: vec![5, 10, 5, 2],
            ..Default::default()
        };
        assert_eq!(inv.span(), None);

        // 29-bit field number overflow: field_num = 1 << 29 => tag = (1 << 32) | 0.
        let mut bad_tag = Vec::new();
        write_varint(&mut bad_tag, 1u64 << 32);
        assert!(matches!(
            decode_index(&bad_tag),
            Err(ScipDecodeError::InvalidTag(_))
        ));

        // Decode budget enforcement.
        let index = ScipIndex {
            documents: vec![ScipDocument::default(), ScipDocument::default()],
            ..Default::default()
        };
        let wire = encode_index(&index);
        let tight = ScipDecodeLimits {
            max_documents: 1,
            ..Default::default()
        };
        assert_eq!(
            decode_index_with_limits(&wire, tight),
            Err(ScipDecodeError::BudgetExceeded("max_documents"))
        );

        // Empty repeated strings must still consume string budget.
        let mut empty_docs_occ = Vec::new();
        for _ in 0..8 {
            write_bytes_field(&mut empty_docs_occ, 4, b"");
        }
        let mut doc = Vec::new();
        write_bytes_field(&mut doc, 2, &empty_docs_occ);
        let mut wire_empty = Vec::new();
        write_bytes_field(&mut wire_empty, 2, &doc);
        let tight_strings = ScipDecodeLimits {
            max_string_bytes: 64,
            ..Default::default()
        };
        assert_eq!(
            decode_index_with_limits(&wire_empty, tight_strings),
            Err(ScipDecodeError::BudgetExceeded("max_string_bytes"))
        );

        // Malformed 5-element legacy ranges (packed, unpacked, and mixed) must yield None.
        let mut packed_5 = Vec::new();
        write_bytes_field(&mut packed_5, 1, &[1, 2, 3, 4, 5]);
        let mut unpacked_5 = Vec::new();
        for v in 1..=5 {
            write_varint_field(&mut unpacked_5, 1, v);
        }
        let mut mixed_5 = Vec::new();
        write_bytes_field(&mut mixed_5, 1, &[1, 2, 3]);
        write_varint_field(&mut mixed_5, 1, 4);
        write_varint_field(&mut mixed_5, 1, 5);

        for occ_bytes in [packed_5, unpacked_5, mixed_5] {
            let mut d = Vec::new();
            write_bytes_field(&mut d, 2, &occ_bytes);
            let mut w = Vec::new();
            write_bytes_field(&mut w, 2, &d);
            let parsed = decode_index(&w).unwrap();
            assert_eq!(parsed.documents[0].occurrences[0].span(), None);
            // Round-trip encode -> decode must not rehabilitate a malformed legacy range.
            let round_tripped = decode_index(&encode_index(&parsed)).unwrap();
            assert_eq!(round_tripped.documents[0].occurrences[0].span(), None);
        }
    }
}
