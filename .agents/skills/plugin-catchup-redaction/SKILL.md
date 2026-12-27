---
name: plugin-catchup-redaction
description: Invariants for Paseo plugin catch-up credential redaction, stored receipt projection, RPC error sanitization, and redaction test preservation.
---

# Paseo Plugin Catch-Up Redaction

Use this skill when editing Paseo plugin catch-up state, text scrubbing, RPC error formatting, or redaction tests.

- [catchup.ts (shared)](../../../plugin/shared/catchup.ts)
- [catchup.ts (server)](../../../plugin/server/catchup.ts)
- [board-error.ts](../../../plugin/client/board-error.ts) and [board.tsx](../../../plugin/client/board.tsx)
- [catchup-redaction.test.mjs](../../../plugin/tests/catchup-redaction.test.mjs)

## Shared credential parsing and display sanitization

- **Preserve the shared credential parser**: Do not replace `scrubCatchupText` or `cleanReceiptText` with narrow regexes. Retain full handling for quoted `Bearer` values (such as `Bearer "private value"`), escaped-quote assignment suffixes, credentialed URLs, host paths, and final display sanitization after formatting.

## Server RPC state projection and generic errors

- **Project and re-sanitize stored state on every RPC read**: Never return raw persisted catch-up state directly from RPC handlers. Re-sanitize stored receipt text on read so legacy entries written before current redaction rules cannot expose credentials.
- **Return generic errors for invalid state**: When persisted catch-up state is unreadable or fails schema validation, return a generic error (`Invalid catch-up state file.`) rather than leaking filesystem paths or raw parser diagnostics.

## Client RPC error sanitization

- **Keep shared error sanitization on board notices and banners**: Keep `cleanRpcError` and `formatCatchupError` from [board-error.ts](../../../plugin/client/board-error.ts) active in [board.tsx](../../../plugin/client/board.tsx). Never replace them with transport-only metadata stripping; preserve credential scrubbing, private filesystem path removal, and safe handling of unknown error values.

## Redaction test integrity

- **Retain the full redaction regression suite**: Never delete, replace with a smaller suite, or weaken assertions in [catchup-redaction.test.mjs](../../../plugin/tests/catchup-redaction.test.mjs). Refactoring catch-up code must keep existing assertions for credential masking, persisted-receipt re-sanitization, and rendered RPC errors intact.
