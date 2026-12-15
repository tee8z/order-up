//! Strict, zero-dependency YAML subset parser for benchmark suite and task manifests.
//!
//! Supports the Open Kitchen Spec YAML constructs: block mappings, block sequences
//! (including inline `- key: value` map items), flow arrays/objects (`[...]`, `{...}`),
//! literal/folded block scalars (`|`, `|-`, `|+`, `>`, `>-`, `>+`), single/double quoted
//! strings, booleans, integers, floats, null, and `#` comments. Rejects duplicate keys,
//! tab indentation, and ambiguous structures fail-closed.

use anyhow::{anyhow, bail, Result};
use serde_json::{Map, Number, Value};

#[derive(Debug, Clone)]
struct RawLine<'a> {
    number: usize,
    raw: &'a str,
}

/// Parse a YAML document into a [`serde_json::Value`].
pub fn parse_yaml_to_value(input: &str) -> Result<Value> {
    let normalized = input.strip_prefix('\u{feff}').unwrap_or(input);
    let lines: Vec<RawLine<'_>> = normalized
        .lines()
        .enumerate()
        .map(|(idx, line)| RawLine {
            number: idx + 1,
            raw: line.strip_suffix('\r').unwrap_or(line),
        })
        .collect();

    let mut cursor = 0usize;
    skip_blank_and_comments(&lines, &mut cursor)?;
    if cursor < lines.len() && lines[cursor].raw.trim() == "---" {
        cursor += 1;
        skip_blank_and_comments(&lines, &mut cursor)?;
    }
    if cursor >= lines.len() {
        return Ok(Value::Object(Map::new()));
    }
    let base_indent = measure_indent(&lines[cursor])?;
    let value = parse_node(&lines, &mut cursor, base_indent)?;
    skip_blank_and_comments(&lines, &mut cursor)?;
    if cursor < lines.len() && lines[cursor].raw.trim() == "..." {
        cursor += 1;
        skip_blank_and_comments(&lines, &mut cursor)?;
    }
    if cursor < lines.len() {
        bail!(
            "line {}: unexpected trailing YAML content: {}",
            lines[cursor].number,
            lines[cursor].raw.trim()
        );
    }
    Ok(value)
}

fn measure_indent(line: &RawLine<'_>) -> Result<usize> {
    let mut spaces = 0usize;
    for ch in line.raw.chars() {
        match ch {
            ' ' => spaces += 1,
            '\t' => bail!(
                "line {}: tab characters are not allowed for YAML indentation",
                line.number
            ),
            _ => break,
        }
    }
    Ok(spaces)
}

fn is_blank_or_comment(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.is_empty() || trimmed.starts_with('#')
}

fn skip_blank_and_comments(lines: &[RawLine<'_>], cursor: &mut usize) -> Result<()> {
    while *cursor < lines.len() {
        let trimmed = lines[*cursor].raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            *cursor += 1;
            continue;
        }
        break;
    }
    Ok(())
}

fn parse_node(lines: &[RawLine<'_>], cursor: &mut usize, min_indent: usize) -> Result<Value> {
    skip_blank_and_comments(lines, cursor)?;
    if *cursor >= lines.len() {
        return Ok(Value::Null);
    }
    let indent = measure_indent(&lines[*cursor])?;
    if indent < min_indent {
        return Ok(Value::Null);
    }
    let content = &lines[*cursor].raw[indent..];
    if is_sequence_item(content) {
        parse_sequence(lines, cursor, indent)
    } else if find_mapping_colon(content).is_some() {
        parse_mapping(lines, cursor, indent)
    } else {
        let stripped = strip_inline_comment(content).trim();
        let line_no = lines[*cursor].number;
        *cursor += 1;
        parse_scalar_or_flow(stripped, line_no)
    }
}

fn is_sequence_item(content: &str) -> bool {
    content == "-" || content.starts_with("- ")
}

fn parse_sequence(lines: &[RawLine<'_>], cursor: &mut usize, seq_indent: usize) -> Result<Value> {
    let mut items = Vec::new();
    while *cursor < lines.len() {
        skip_blank_and_comments(lines, cursor)?;
        if *cursor >= lines.len() {
            break;
        }
        let indent = measure_indent(&lines[*cursor])?;
        if indent < seq_indent {
            break;
        }
        if indent > seq_indent {
            bail!(
                "line {}: unexpected indentation {} inside sequence at indent {}",
                lines[*cursor].number,
                indent,
                seq_indent
            );
        }
        let content = &lines[*cursor].raw[indent..];
        if !is_sequence_item(content) {
            break;
        }
        let line_no = lines[*cursor].number;
        let rest = if content == "-" { "" } else { &content[2..] };
        let rest_trimmed = rest.trim_start();
        let leading_after_dash = rest.len() - rest_trimmed.len();
        let item_indent = indent + 2 + leading_after_dash;

        if is_blank_or_comment(rest_trimmed) {
            *cursor += 1;
            skip_blank_and_comments(lines, cursor)?;
            if *cursor < lines.len() && measure_indent(&lines[*cursor])? > seq_indent {
                let child_indent = measure_indent(&lines[*cursor])?;
                items.push(parse_node(lines, cursor, child_indent)?);
            } else {
                items.push(Value::Null);
            }
            continue;
        }

        if let Some(block_header) =
            parse_block_scalar_header(strip_inline_comment(rest_trimmed).trim())
        {
            *cursor += 1;
            let text = parse_block_scalar(lines, cursor, seq_indent, block_header)?;
            items.push(Value::String(text));
            continue;
        }

        if is_sequence_item(rest_trimmed) {
            // Nested sequence starting on the same line is uncommon; reject cleanly.
            bail!(
                "line {}: inline nested sequence after `-` is not supported; put nested items on the next line",
                line_no
            );
        }

        if let Some(colon_idx) = find_mapping_colon(rest_trimmed) {
            let mut map = Map::new();
            let key = parse_key(&rest_trimmed[..colon_idx], line_no)?;
            let val_part = rest_trimmed[colon_idx + 1..].trim_start();
            *cursor += 1;
            let val = parse_mapping_value(lines, cursor, item_indent, val_part, line_no)?;
            map.insert(key, val);

            // Continue reading sibling keys of this sequence-item mapping at `item_indent`.
            parse_mapping_entries(lines, cursor, item_indent, &mut map)?;
            items.push(Value::Object(map));
        } else {
            let val_str = strip_inline_comment(rest_trimmed).trim();
            *cursor += 1;
            items.push(parse_scalar_or_flow(val_str, line_no)?);
        }
    }
    Ok(Value::Array(items))
}

fn parse_mapping(lines: &[RawLine<'_>], cursor: &mut usize, map_indent: usize) -> Result<Value> {
    let mut map = Map::new();
    parse_mapping_entries(lines, cursor, map_indent, &mut map)?;
    Ok(Value::Object(map))
}

fn parse_mapping_entries(
    lines: &[RawLine<'_>],
    cursor: &mut usize,
    map_indent: usize,
    map: &mut Map<String, Value>,
) -> Result<()> {
    while *cursor < lines.len() {
        skip_blank_and_comments(lines, cursor)?;
        if *cursor >= lines.len() {
            break;
        }
        let indent = measure_indent(&lines[*cursor])?;
        if indent < map_indent {
            break;
        }
        if indent > map_indent {
            bail!(
                "line {}: unexpected indentation {} inside mapping at indent {}",
                lines[*cursor].number,
                indent,
                map_indent
            );
        }
        let content = &lines[*cursor].raw[indent..];
        if is_sequence_item(content) {
            break;
        }
        let line_no = lines[*cursor].number;
        let colon_idx = find_mapping_colon(content).ok_or_else(|| {
            anyhow!(
                "line {}: expected `key: value` mapping entry, got `{}`",
                line_no,
                content.trim()
            )
        })?;
        let key = parse_key(&content[..colon_idx], line_no)?;
        if map.contains_key(&key) {
            bail!("line {}: duplicate YAML key `{key}`", line_no);
        }
        let val_part = content[colon_idx + 1..].trim_start();
        *cursor += 1;
        let val = parse_mapping_value(lines, cursor, map_indent, val_part, line_no)?;
        map.insert(key, val);
    }
    Ok(())
}

fn parse_mapping_value(
    lines: &[RawLine<'_>],
    cursor: &mut usize,
    parent_indent: usize,
    val_part: &str,
    line_no: usize,
) -> Result<Value> {
    let stripped = strip_inline_comment(val_part).trim();
    if stripped.is_empty() {
        skip_blank_and_comments(lines, cursor)?;
        if *cursor >= lines.len() {
            return Ok(Value::Null);
        }
        let next_indent = measure_indent(&lines[*cursor])?;
        let next_content = &lines[*cursor].raw[next_indent..];
        if next_indent > parent_indent
            || (next_indent == parent_indent && is_sequence_item(next_content))
        {
            parse_node(lines, cursor, next_indent)
        } else {
            Ok(Value::Null)
        }
    } else if let Some(header) = parse_block_scalar_header(stripped) {
        let text = parse_block_scalar(lines, cursor, parent_indent, header)?;
        Ok(Value::String(text))
    } else {
        parse_scalar_or_flow(stripped, line_no)
    }
}

#[derive(Debug, Clone, Copy)]
struct BlockScalarHeader {
    folded: bool,
    chomp: BlockChomp,
}

#[derive(Debug, Clone, Copy)]
enum BlockChomp {
    Clip,
    Strip,
    Keep,
}

fn parse_block_scalar_header(s: &str) -> Option<BlockScalarHeader> {
    match s {
        "|" => Some(BlockScalarHeader {
            folded: false,
            chomp: BlockChomp::Clip,
        }),
        "|-" => Some(BlockScalarHeader {
            folded: false,
            chomp: BlockChomp::Strip,
        }),
        "|+" => Some(BlockScalarHeader {
            folded: false,
            chomp: BlockChomp::Keep,
        }),
        ">" => Some(BlockScalarHeader {
            folded: true,
            chomp: BlockChomp::Clip,
        }),
        ">-" => Some(BlockScalarHeader {
            folded: true,
            chomp: BlockChomp::Strip,
        }),
        ">+" => Some(BlockScalarHeader {
            folded: true,
            chomp: BlockChomp::Keep,
        }),
        _ => None,
    }
}

fn parse_block_scalar(
    lines: &[RawLine<'_>],
    cursor: &mut usize,
    parent_indent: usize,
    header: BlockScalarHeader,
) -> Result<String> {
    let mut block_indent: Option<usize> = None;
    let mut collected: Vec<String> = Vec::new();

    while *cursor < lines.len() {
        let raw = lines[*cursor].raw;
        if raw.trim().is_empty() {
            if raw.contains('\t') {
                bail!(
                    "line {}: tab characters are not allowed for YAML indentation",
                    lines[*cursor].number
                );
            }
            if let Some(target) = block_indent {
                if raw.len() > target {
                    collected.push(raw[target..].to_owned());
                } else {
                    collected.push(String::new());
                }
            } else {
                collected.push(String::new());
            }
            *cursor += 1;
            continue;
        }
        let indent = measure_indent(&lines[*cursor])?;
        if indent <= parent_indent {
            break;
        }
        let target = *block_indent.get_or_insert(indent);
        if indent < target {
            break;
        }
        collected.push(raw[target..].to_owned());
        *cursor += 1;
    }

    let mut trailing_empty = 0usize;
    while collected.last().is_some_and(|l| l.is_empty()) {
        collected.pop();
        trailing_empty += 1;
    }

    let mut text = if header.folded {
        fold_block_lines(&collected)
    } else {
        collected.join("\n")
    };

    match header.chomp {
        BlockChomp::Strip => {}
        BlockChomp::Clip => {
            if !collected.is_empty() {
                text.push('\n');
            }
        }
        BlockChomp::Keep => {
            if !collected.is_empty() {
                text.push('\n');
            }
            for _ in 0..trailing_empty {
                text.push('\n');
            }
        }
    }
    Ok(text)
}

fn fold_block_lines(lines: &[String]) -> String {
    let mut out = String::new();
    for (idx, line) in lines.iter().enumerate() {
        if idx == 0 {
            out.push_str(line);
            continue;
        }
        let prev = &lines[idx - 1];
        if line.is_empty() {
            out.push('\n');
        } else if prev.is_empty() || prev.starts_with(' ') || line.starts_with(' ') {
            out.push('\n');
            out.push_str(line);
        } else {
            out.push(' ');
            out.push_str(line);
        }
    }
    out
}

fn parse_key(raw: &str, line_no: usize) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("line {}: empty YAML mapping key", line_no);
    }
    if (trimmed.starts_with('"') && trimmed.ends_with('"'))
        || (trimmed.starts_with('\'') && trimmed.ends_with('\''))
    {
        return parse_quoted_string(trimmed, line_no);
    }
    Ok(trimmed.to_owned())
}

fn find_mapping_colon(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut bracket_depth = 0usize;
    let mut brace_depth = 0usize;

    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'"' => in_double = true,
            b'\'' => in_single = true,
            b'[' => bracket_depth += 1,
            b']' => {
                if bracket_depth == 0 {
                    return None;
                }
                bracket_depth -= 1;
            }
            b'{' => brace_depth += 1,
            b'}' => {
                if brace_depth == 0 {
                    return None;
                }
                brace_depth -= 1;
            }
            b'#' if i == 0 || bytes[i - 1].is_ascii_whitespace() => break,
            b':' if bracket_depth == 0 && brace_depth == 0 => {
                let next_is_boundary = i + 1 == bytes.len() || bytes[i + 1].is_ascii_whitespace();
                if next_is_boundary {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

fn strip_inline_comment(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;

    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'"' => in_double = true,
            b'\'' => in_single = true,
            b'#' if i == 0 || bytes[i - 1].is_ascii_whitespace() => return &s[..i],
            _ => {}
        }
    }
    s
}

fn parse_scalar_or_flow(s: &str, line_no: usize) -> Result<Value> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(Value::Null);
    }
    if trimmed.starts_with('[') {
        if !trimmed.ends_with(']') {
            bail!("line {}: unterminated inline sequence `{trimmed}`", line_no);
        }
        let inner = trimmed[1..trimmed.len() - 1].trim();
        if inner.is_empty() {
            return Ok(Value::Array(Vec::new()));
        }
        let parts = split_flow_items(inner, line_no)?;
        let mut out = Vec::with_capacity(parts.len());
        for part in parts {
            out.push(parse_scalar_or_flow(part, line_no)?);
        }
        return Ok(Value::Array(out));
    }
    if trimmed.starts_with('{') {
        if !trimmed.ends_with('}') {
            bail!("line {}: unterminated inline mapping `{trimmed}`", line_no);
        }
        let inner = trimmed[1..trimmed.len() - 1].trim();
        if inner.is_empty() {
            return Ok(Value::Object(Map::new()));
        }
        let parts = split_flow_items(inner, line_no)?;
        let mut map = Map::new();
        for part in parts {
            let colon_idx = find_mapping_colon(part).ok_or_else(|| {
                anyhow!("line {}: invalid inline mapping entry `{part}`", line_no)
            })?;
            let key = parse_key(&part[..colon_idx], line_no)?;
            if map.contains_key(&key) {
                bail!("line {}: duplicate YAML key `{key}`", line_no);
            }
            let val = parse_scalar_or_flow(part[colon_idx + 1..].trim(), line_no)?;
            map.insert(key, val);
        }
        return Ok(Value::Object(map));
    }
    if trimmed.starts_with('"') || trimmed.starts_with('\'') {
        return Ok(Value::String(parse_quoted_string(trimmed, line_no)?));
    }
    match trimmed {
        "null" | "Null" | "NULL" | "~" => Ok(Value::Null),
        "true" | "True" | "TRUE" => Ok(Value::Bool(true)),
        "false" | "False" | "FALSE" => Ok(Value::Bool(false)),
        _ => {
            if let Ok(n) = trimmed.parse::<i64>() {
                return Ok(Value::Number(Number::from(n)));
            }
            if trimmed.contains('.') {
                if let Ok(f) = trimmed.parse::<f64>() {
                    if let Some(num) = Number::from_f64(f) {
                        return Ok(Value::Number(num));
                    }
                }
            }
            Ok(Value::String(trimmed.to_owned()))
        }
    }
}

fn split_flow_items(inner: &str, line_no: usize) -> Result<Vec<&str>> {
    let bytes = inner.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut bracket_depth = 0usize;
    let mut brace_depth = 0usize;

    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'"' => in_double = true,
            b'\'' => in_single = true,
            b'[' => bracket_depth += 1,
            b']' => {
                if bracket_depth == 0 {
                    bail!("line {}: unmatched `]` in `{inner}`", line_no);
                }
                bracket_depth -= 1;
            }
            b'{' => brace_depth += 1,
            b'}' => {
                if brace_depth == 0 {
                    bail!("line {}: unmatched `}}` in `{inner}`", line_no);
                }
                brace_depth -= 1;
            }
            b',' if bracket_depth == 0 && brace_depth == 0 => {
                let piece = inner[start..i].trim();
                if piece.is_empty() {
                    bail!("line {}: empty element in inline flow collection", line_no);
                }
                parts.push(piece);
                start = i + 1;
            }
            _ => {}
        }
    }
    if in_single || in_double || bracket_depth != 0 || brace_depth != 0 {
        bail!(
            "line {}: unbalanced quotes or brackets in `{inner}`",
            line_no
        );
    }
    let tail = inner[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    Ok(parts)
}

fn parse_quoted_string(s: &str, line_no: usize) -> Result<String> {
    if s.starts_with('\'') {
        if s.len() < 2 || !s.ends_with('\'') {
            bail!("line {}: unterminated single-quoted string", line_no);
        }
        let inner = &s[1..s.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                    out.push('\'');
                } else {
                    bail!(
                        "line {}: unexpected unescaped `'` inside single-quoted string",
                        line_no
                    );
                }
            } else {
                out.push(ch);
            }
        }
        return Ok(out);
    }
    if s.starts_with('"') {
        if s.len() < 2 || !s.ends_with('"') {
            bail!("line {}: unterminated double-quoted string", line_no);
        }
        let inner = &s[1..s.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '"' {
                bail!(
                    "line {}: unexpected unescaped `\"` inside double-quoted string",
                    line_no
                );
            }
            if ch != '\\' {
                out.push(ch);
                continue;
            }
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('/') => out.push('/'),
                Some(other) => {
                    bail!("line {}: unsupported escape sequence `\\{other}`", line_no);
                }
                None => bail!(
                    "line {}: trailing backslash in double-quoted string",
                    line_no
                ),
            }
        }
        return Ok(out);
    }
    bail!("line {}: expected quoted string", line_no)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_nested_maps_sequences_flow_and_block_scalars() {
        let doc = r#"
# Suite manifest
version: 1
slug: order-up-core
starting_refs:
  base: 0d0db91790cda69c4bfc54ef953eb7719b76aeda
tags: [rust, "bugfix"]
profiles:
  - id: sonnet-opus-advisor
    prompt_version: implement-v2
    coder:
      provider: kitchen-claude
      model: claude-sonnet-5
    advisor: {provider: kitchen-codex, model: gpt-6.2-astra}
    advisor_policy:
      max_calls: 3
      require_other_family: true
      checkpoints:
        - plan_lock
        - repeated_error
instructions: |
  Line one with # not a comment.
  Line two.
summary: >-
  Folded line one
  folded line two
"#;
        let val = parse_yaml_to_value(doc).expect("valid yaml");
        assert_eq!(val["version"], json!(1));
        assert_eq!(val["slug"], json!("order-up-core"));
        assert_eq!(
            val["starting_refs"]["base"],
            json!("0d0db91790cda69c4bfc54ef953eb7719b76aeda")
        );
        assert_eq!(val["tags"], json!(["rust", "bugfix"]));
        assert_eq!(val["profiles"][0]["id"], json!("sonnet-opus-advisor"));
        assert_eq!(
            val["profiles"][0]["advisor"]["provider"],
            json!("kitchen-codex")
        );
        assert_eq!(val["profiles"][0]["advisor_policy"]["max_calls"], json!(3));
        assert_eq!(
            val["profiles"][0]["advisor_policy"]["checkpoints"],
            json!(["plan_lock", "repeated_error"])
        );
        assert_eq!(
            val["instructions"],
            json!("Line one with # not a comment.\nLine two.\n")
        );
        assert_eq!(val["summary"], json!("Folded line one folded line two"));
    }

    #[test]
    fn rejects_duplicate_keys_and_tabs() {
        let dup = "version: 1\nversion: 2\n";
        let err = parse_yaml_to_value(dup).unwrap_err().to_string();
        assert!(err.contains("duplicate YAML key"), "unexpected: {err}");

        let tabbed = "a:\n\tb: 1\n";
        let err = parse_yaml_to_value(tabbed).unwrap_err().to_string();
        assert!(err.contains("tab characters"), "unexpected: {err}");

        let unmatched = "tags: [a], [b]\n";
        assert!(parse_yaml_to_value(unmatched).is_err());

        let inner_quote = "title: \"a\" \"b\"\n";
        assert!(parse_yaml_to_value(inner_quote).is_err());

        let tab_block = "instructions: |\n  line1\n\t\n  line2\n";
        let err = parse_yaml_to_value(tab_block).unwrap_err().to_string();
        assert!(err.contains("tab characters"), "unexpected: {err}");
    }
}
