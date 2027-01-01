# Owner-Authorized Workflow Draft Proposals

This document specifies the controller-side contract for owner-authorized workflow
draft proposals in Order Up.

The feature is disabled by default. Both controller configuration and target
configuration must opt in explicitly before any proposal can proceed.

## Scope and Authority Separation

Workflow proposals separate authority across four distinct roles:

- **Worker**: produces an isolated candidate patch and tree metadata. Workers
  never supply repository, base, branch, owner, tokens, grants, or approval
  authority.
- **Observer**: inspects sanitized proposal metadata and audit entries read-only
  through `WorkflowProposalObserver`. Observers never receive raw patch bytes or
  raw approval payloads.
- **Verifier**: retrieves retained patch bytes through restricted access and
  runs independent complete diff validation plus structural YAML policy review
  without executing repository code.
- **Signed Draft Publisher**: requires both a `VerifiedWorkflowCandidate` proof
  and a `ConsumedWorkflowDraftApproval` proof to sign, push, and open a draft
  pull request.

Ready promotion and automated landing are forbidden for workflow proposals. Every
published pull request enforces `draft_only = true` and
`merge_mode = "human_manual"`.

## Signed Approval Contract (Kind 24212)

Order Up preserves Ghost Kitchen `#281` `buzz:workflow-draft:v1` verification
semantics and adds `buzz:workflow-draft:v2` for controller-managed proposals.

Production verification uses RustCrypto `k256` BIP-340 Schnorr verification over
the canonical NIP-01 event ID. Fixture signing helpers are gated strictly to
`test` and `test-support` builds.

Required event tags (exact allowlist, no duplicates):

- `["purpose", "buzz:workflow-draft:v2"]`
- `["expiration", "<unix-seconds>"]`

The signed JSON payload in `event.content` rejects unknown fields and duplicate
keys. It binds the enrolled owner, developer, agent, channel, thread root,
`ScopeIds`, repository, `base_ref`, `base`, managed `branch`, `expires`,
`paths`, `candidate_tree`, `patch_sha256`, `draft_only: true`, and
`merge_mode: "human_manual"`.

Interoperability fixtures:

- Ghost Kitchen `#311` public fixture (imported unchanged):
  `crates/order-up-core/tests/fixtures/workflow_draft_v2.golden.json`
- Order Up controller fixture:
  [workflow-draft-v2.golden.json](fixtures/workflow-draft-v2.golden.json)

## Controller API and Trusted Publisher Peer Contract

Authenticated controller endpoints (guarded by `x-order-up-local` and
`x-order-up-token`, disabled by default):

- `POST /api/v1/workflow-proposals`: binds authoritative controller run, attempt,
  target, base, and managed branch; retains candidate and runs verification.
- `GET /api/v1/workflow-proposals/{id}`: returns sanitized metadata and audit
  entries only (no patch bytes).
- `POST /api/v1/workflow-proposals/{id}/approve`: verifies and durably consumes
  an authentic post-proposal owner-signed `kind: 24212` v2 event once.
- `POST /api/v1/workflow-proposals/{id}/handoff`: rechecks live binding and
  hands off to the separate authenticated trusted publisher peer.
- `POST /api/v1/workflow-proposals/{id}/reconcile`: reconciles an ambiguous
  publish outcome (`publish_uncertain`) without re-pushing or replaying.

The controller never sends v2 workflow approvals through the worker launcher.
When `workflow_proposals.publisher_url` or `publisher_token_file` is absent,
handoff fails closed with `permission_denied` and no fallback.

### Separate Trusted Publisher Peer HTTP Contract

Endpoint: `POST <publisher_url>/v1/workflow-proposals/publish`

Authentication: `Authorization: Bearer <dedicated-publisher-token>` read per
request from `publisher_token_file`.

Request JSON (`TrustedPublisherHttpRequest`):

```json
{
  "proposal_id": "wfp-...",
  "candidate_ref": "refs/order-up/private/workflow-proposals/wfp-...",
  "candidate_tree": "<40 lowercase hex>",
  "patch_sha256": "<64 lowercase hex>",
  "patch_hex": "<hex-encoded exact retained patch bytes>",
  "approval_event": { "id": "...", "pubkey": "...", "kind": 24212, "sig": "..." },
  "commit_message": "ci: ...",
  "pr_title": "ci: ...",
  "pr_body": "...",
  "draft_only": true,
  "merge_mode": "human_manual"
}
```

The peer must independently verify `approval_event`'s BIP-340 signature,
`patch_sha256`, and `candidate_tree` from `patch_hex` before signing or pushing.

Success response (`200 OK`):

```json
{
  "head_commit": "<40 lowercase hex>",
  "pr_url": "https://github.com/OWNER/REPO/pull/123",
  "draft_only": true,
  "merge_mode": "human_manual"
}
```

Typed error responses return JSON `{"code": "...", "error": "...", "pushed_head": null}`
with `code` in `sign_failed`, `push_failed`, `pr_failed`, or `ambiguous_outcome`.
Transport timeouts or `503`/`504` responses transition the proposal to
`publish_uncertain` while keeping `event.id` durably consumed.

## Structural YAML Policy Review and Ghost Kitchen Workflow Shapes

Workflow YAML files are parsed structurally with `yaml-rust2` and an event-level
syntax guard. Unsupported YAML constructs (anchors, aliases, merge keys, explicit
tags, multi-document streams, duplicate keys) fail closed.

Offline checks against representative Ghost Kitchen workflows establish the exact
policy boundary without weakening controls:

- **Proposable**: read-only `pull_request`, `workflow_dispatch`, or
  branch-pinned `push` workflows using explicit read-only `permissions`,
  40-hex SHA-pinned non-privileged actions, and standard GitHub-hosted runners
  (`ubuntu-latest`, `ubuntu-24.04-arm`, etc.).
- **Blocked (must remain blocked)**: Ghost Kitchen `ci.yml` shapes using YAML
  anchors (`&hermit`), dynamic runner expressions (`vars.*`), or `secrets.*`
  cache credentials; and `images.yml` shapes using cloud OIDC (`id-token: write`,
  `aws-actions/configure-aws-credentials`) or deployment secrets.
