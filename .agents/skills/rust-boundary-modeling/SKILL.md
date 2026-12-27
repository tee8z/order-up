---
name: rust-boundary-modeling
description: Invariants for validated Rust boundary types, wrapped-struct enums, constructor-sanitizer-parser parity, strict JSON/layered parsers, and forge identity types.
---

# Rust Boundary Modeling and Forge Identity

Use this skill when adding or editing validated Rust domain types, wrapped-struct enums, sanitizer-validator boundaries, or strict boundary parsers.

- [CONTRIBUTING.md](../../../CONTRIBUTING.md#rust-modeling-and-control-flow)
- [forge.rs](../../../crates/order-up-core/src/forge.rs)
- [paseo.rs](../../../crates/order-up-adapters/src/paseo.rs) and [paseo_threads.rs](../../../crates/order-up-db/src/paseo_threads.rs)

## Constructor and parser round-trip parity

- **Enforce identical invariants in constructors and parsers**: Every public constructor (`new`, `from_*`) must enforce the same domain constraints as its boundary parser. Use non-zero types (`NonZeroU64`) or return `Option`/`Result` so callers cannot construct unparseable values.
- **Reject framing and URL delimiters at parse time**: Authority and identifier parsers must reject characters that alter downstream formatting or re-parsing. In `ForgeAuthority::parse`, reject `@`, `/`, `?`, `#`, ASCII control bytes, and whitespace so `ForgeRepo` and `PrRef::canonical_url` never embed query strings or fragments.
- **Guarantee lossless canonical round-trips**: Any constructed value must re-parse back to an equal value through every canonical serializer (`PrRef::parse(&pr.canonical_url()) == Some(pr)` and `Forge::from_column(forge.to_column()) == Some(forge)`).
- **Validate post-sanitization with identical caps**: Run nonempty and length checks on sanitized output using the same cap as persisted revalidation. Control-character stripping (such as a NUL byte passing `trim()`) or secret-redaction expansion must never turn an accepted proof or field into one that fails revalidation.
- **Check truncation before post-trim normalization**: When a persistence sanitizer trims trailing whitespace after applying a character cap, detect truncation against the pre-trim input so trailing whitespace at the boundary never hides lossy truncation.

## Wrapped-struct enum variant exclusivity

- **Guard every inner variant constructor**: When a wrapped-struct enum partitions a domain across variants (such as `Forge::GitHub(GitHubForge)` and `Forge::Generic(GenericForge)`), each inner constructor must reject inputs belonging to sibling variants. For example, `GenericForge::from_authority` must reject `ForgeAuthority::github_dotcom()` so column round-trips never change enum variants.
- **Keep sentinel handling at one boundary**: Restrict database or wire sentinels (such as `""` for `Forge::Local`) to dedicated boundary codecs (`Forge::from_column`, `Forge::to_column`) rather than leaking raw string checks into callers.
- **Match specified public enum and variant names**: Preserve exact public variant names requested by the specification or callers (for example, `Forge::Generic`, not `Forge::Other`).

## Layered strict parsers

- **Pin discriminant fields explicitly**: When a strict parser delegates to a permissive parser (such as `PrRef::parse_github_canonical` and `PrRef::parse_github_pr` delegating to `PrRef::parse`), explicitly assert every constrained field (`self.route == PrRoute::Pull`). Never rely solely on comparing the input against a self-generated canonical string, which can accept wrong routes like `https://github.com/acme/repo/-/merge_requests/42`.
- **Enforce caller-specific path restrictions at the narrow entry point**: Layer extra adapter rules (optional trailing slash, rejecting `.` and `..` via `RepoPath::has_dot_segment()`) in the narrow parser without duplicating URL tokenization.
- **Reject duplicate JSON keys and non-object shapes before struct decoding**: Never pass untrusted JSON through `serde_json::Value` before strict validation, because `Value` silently collapses duplicate object keys. Require a JSON object shape before deserializing structs so positional JSON arrays (such as `["pass", [], ...]`) cannot decode into a valid verdict.
- **Do not reuse tolerant read decoders for authorization or budgets**: Validate security- and budget-relevant markers strictly at the decision boundary. For example, reject non-boolean `carried_forward` values (like `"true"`) instead of letting a tolerant decoder coerce them to `false` and grant a fresh reservation.

## Verification tests for boundary types

- **Constructor and serializer round-trips**: Test invalid boundary inputs at direct constructors (zero numbers in `PrRef::new`, `github.com` in `GenericForge::from_authority`, URL delimiters `?` and `#` in `ForgeAuthority::parse`) and assert round-trips through `canonical_url()` and `to_column()`/`from_column()`.
- **Post-sanitization and strict-JSON edge cases**: Test control-character-only inputs (such as NUL bytes), redaction expansion across length caps, whitespace at truncation boundaries, duplicate JSON object keys, positional-array struct inputs, and non-boolean decision markers.
- **Table-driven strict parser equivalence**: Test narrow parsers (`parse_github_canonical`, `parse_github_pr`) against existing adapter and delivery contracts, covering non-matching routes (`/-/merge_requests/`, `/pulls/`), scheme variants, trailing slashes, dot segments, and malformed spellings.
