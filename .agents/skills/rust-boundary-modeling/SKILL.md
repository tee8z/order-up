---
name: rust-boundary-modeling
description: Invariants for validated Rust boundary types, wrapped-struct enums, linear consuming typestates, constructor-sanitizer-parser parity, strict JSON/layered parsers, and forge identity types.
---

# Rust Boundary Modeling and Forge Identity

Use this skill when adding or editing validated Rust domain types, wrapped-struct enums, linear typestates, sanitizer-validator boundaries, or strict boundary parsers.

- [CONTRIBUTING.md](../../../CONTRIBUTING.md#rust-modeling-and-control-flow)
- [forge.rs](../../../crates/order-up-core/src/forge.rs) and [pr_advance.rs](../../../crates/order-up-core/src/pr_advance.rs)
- [paseo.rs](../../../crates/order-up-adapters/src/paseo.rs) and [paseo_threads.rs](../../../crates/order-up-db/src/paseo_threads.rs)
- [coder_launch.rs](../../../crates/order-up-verifier/src/coder_launch.rs)

## Constructor and parser round-trip parity

- **Enforce identical invariants in constructors, write tokens, and read parsers**: Every public constructor (`new`, `try_new`, `from_*`) and persisted-state reader must enforce the exact same constraints as its write token (including ID format, timestamp validity, and cross-field consistency). Use non-zero types (`NonZeroU64`) or return `Option`/`Result` so callers cannot build unparseable values, and ensure malformed persisted IDs fail closed instead of triggering silent replacement or multibyte UTF-8 slicing panics.
- **Reject framing and URL delimiters at parse time**: Authority and identifier parsers must reject characters that alter downstream formatting or re-parsing. In `ForgeAuthority::parse`, reject `@`, `/`, `?`, `#`, ASCII control bytes, and whitespace so `ForgeRepo` and `PrRef::canonical_url` never embed query strings or fragments.
- **Do not trim or normalize fields in strict validators**: When canonical equality or fixed formats are required (such as exact 40-char hexadecimal SHAs, batch keys, branch names, URLs, or task `kind`), validate the raw input before accepting it. Keep classification parity across callers (for example, do not trim `kind` in `run_task_kind` while comparing raw `kind` in a strict parser).
- **Guarantee lossless canonical round-trips**: Any constructed value must re-parse back to an equal value through every canonical serializer (`PrRef::parse(&pr.canonical_url()) == Some(pr)` and `Forge::from_column(forge.to_column()) == Some(forge)`).
- **Validate post-sanitization with identical caps**: Run nonempty and length checks on sanitized output using the same cap as persisted revalidation. Control-character stripping (such as a NUL byte passing `trim()`) or secret-redaction expansion must never turn an accepted proof or field into one that fails revalidation.
- **Check truncation before post-trim normalization**: When a persistence sanitizer trims trailing whitespace after applying a character cap, detect truncation against the pre-trim input so trailing whitespace at the boundary never hides lossy truncation.

## Wrapped-struct enum variant exclusivity

- **Wrap every stateful or multi-field variant in a dedicated payload struct**: Never use inline struct variants (`Variant { a, b }`), multi-field tuple payloads (`Variant(A, B)`), or raw integer/string exit payloads for runtime states, actions, or outcomes (such as `NetworkMode`, `SupervisedExit`, or thread actions). Move variant-specific data and validation into named payload structs (`Variant(VariantStruct)` or `Box<VariantStruct>`).
- **Guard every inner variant constructor**: When a wrapped-struct enum partitions a domain across variants (such as `Forge::GitHub(GitHubForge)` and `Forge::Generic(GenericForge)`), each inner constructor must reject inputs belonging to sibling variants. For example, `GenericForge::from_authority` must reject `ForgeAuthority::github_dotcom()` so column round-trips never change enum variants.
- **Keep sentinel handling at one boundary**: Restrict database or wire sentinels (such as `""` for `Forge::Local`) to dedicated boundary codecs (`Forge::from_column`, `Forge::to_column`) rather than leaking raw string checks into callers.
- **Match specified public enum and variant names**: Preserve exact public variant names requested by the specification or callers (for example, `Forge::Generic`, not `Forge::Other`).

## Linear consuming typestates

- **Validate every precondition inside the private-field token constructor**: Enforce mode guards (rejecting proposals under disabled/off modes), timestamp bounds (preventing zero or backdated cooldown timestamps), and cross-field identity checks inside `try_new` rather than trusting caller-supplied fields at commit time.
- **Consume tokens by value with `compile_fail` coverage**: Keep token fields private and accept `self` by value at the executing boundary. Add `compile_fail` doctests proving callers cannot construct the token directly or submit it twice.

## Layered strict parsers

- **Pin discriminant fields explicitly**: When a strict parser delegates to a permissive parser (such as `PrRef::parse_github_canonical` and `PrRef::parse_github_pr` delegating to `PrRef::parse`), explicitly assert every constrained field (`self.route == PrRoute::Pull`). Never rely solely on comparing the input against a self-generated canonical string, which can accept wrong routes like `https://github.com/acme/repo/-/merge_requests/42`.
- **Enforce caller-specific path restrictions at the narrow entry point**: Layer extra adapter rules (optional trailing slash, rejecting `.` and `..` via `RepoPath::has_dot_segment()`) in the narrow parser without duplicating URL tokenization.
- **Reject duplicate JSON keys and positional arrays before struct decoding**: Never pass untrusted or persisted JSON through `serde_json::Value` (on either snapshot or transactional reads) before duplicate-key rejection, because `Value` silently collapses duplicate object keys (letting a second empty object reset cooldowns). Require a JSON object shape before derived-Serde struct decoding so positional JSON arrays (such as `[{}]`, `[0,0,0]`, or `["pass", [], ...]`) fail closed.
- **Distinguish absent from malformed persisted state**: Never silently substitute an empty ledger or default healthy status when a persisted setting fails to parse. Preserve the 3-way distinction between absent (`None`), valid (`Some`), and corrupt (`Err`) so recovery, budgets, holds, and operator health views fail closed.
- **Do not treat blank non-sentinel columns as absent or coerce decision markers**: For persisted text fields without a documented boundary sentinel (such as `run_provenance.repository`), treat only SQL `NULL` or a missing row as absent and treat empty or whitespace-only strings as malformed. Reserve blank-string sentinels exclusively for dedicated codecs (such as `""` for `Forge::Local` in `Forge::from_column`/`Forge::to_column`). Validate security- and budget-relevant markers strictly at the decision boundary (rejecting `"true"` where a boolean is required).

## Verification tests for boundary types

- **Constructor, typestate, and serializer round-trips**: Test invalid boundary inputs at direct constructors (zero numbers in `PrRef::new`, `github.com` in `GenericForge::from_authority`, URL delimiters `?` and `#` in `ForgeAuthority::parse`), mutate each token field independently including whitespace padding, add `compile_fail` doctests for linear tokens, and assert canonical round-trips.
- **Post-sanitization and strict-JSON edge cases**: Test control-character-only inputs (such as NUL bytes), multibyte UTF-8 IDs, redaction expansion across length caps, whitespace at truncation boundaries, duplicate JSON object keys, positional-array struct inputs (`[{}]`, `[0,0,0]`), absent-vs-corrupt persisted settings, and non-boolean decision markers.
- **Table-driven strict parser equivalence**: Test narrow parsers (`parse_github_canonical`, `parse_github_pr`) against existing adapter and delivery contracts, covering non-matching routes (`/-/merge_requests/`, `/pulls/`), scheme variants, trailing slashes, dot segments, and malformed spellings.
