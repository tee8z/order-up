# Owner-Authorized Workflow Draft Proposals

This document specifies the controller-side contract for owner-authorized workflow
draft proposals in Order Up.

The feature is disabled by default. Both controller configuration and target
configuration must opt in explicitly before any proposal can proceed.

## Scope and Authority Separation

Workflow proposals separate authority across four distinct roles:

- **Worker**: produces an isolated candidate patch and tree metadata under an
  active trusted assignment. Workers never supply repository, base, branch,
  owner, tokens, grants, or approval authority.
- **Observer**: inspects sanitized proposal metadata and audit entries read-only
  through `WorkflowProposalObserver`. Observers never receive raw patch bytes or
  raw approval payloads.
- **Verifier**: retrieves retained patch bytes through restricted access and
  runs independent complete diff validation plus structural YAML policy review
  without executing repository code.
- **Signed Draft Publisher**: requires both a `VerifiedWorkflowCandidate` proof,
  a `ConsumedWorkflowDraftApproval` proof, and an atomic single-flight claim
  (`approved -> publishing`) before any publisher I/O.

Denied proposals remain persisted for restricted review with zero publication
capability. Ready promotion and automated landing are forbidden. Every published
pull request enforces `draft_only = true` and `merge_mode = "human_manual"`.

### Deny-Only `review_only` Private Review Path

Scoped edits to existing deployment workflows (for example, containing
`id-token: write`) remain permanently ineligible for publication. Workers and
private metadata may report `status: "review_only"` alongside `draft_only: true`
and sanitized `reviews` entries. Denied entries must use
`{"path": "...", "passed": false, "reason": "publication_policy_denied"}` with
no raw findings. Passing entries may include bounded `checked_dimensions` from
`permissions`, `triggers`, `runner`, `external_actions`, `reusable_workflows`,
`oidc`, `environments`, and `pr_push_safety`.

Canonical `attempt` is private-only inside `ProposalStore` metadata and is
required for `review_only` artifacts. Normal `status: "proposed"` artifacts
remain compatible with older peers that omit `attempt` or `checked_dimensions`.

Publishable and deny-only private stores use separate opt-in roots with zero
fallback:

- `workflow_proposals.private_artifact_dir` (publishable `proposed`):
  `<private_artifact_dir>/<run_id>/<attempt>/<64-hex>.{json,patch}`
- `workflow_proposals.private_review_dir` (deny-only `review_only`):
  `<private_review_dir>/review-only/<run_id>/<attempt>/<64-hex>.{json,patch}`

The controller persists canonical denied workflow paths across delayed recovery
and restarts, cross-checking private metadata against worker metadata, active
trusted assignment, exact allowed paths, tree OID, and patch SHA-256. Full
structural YAML validation and independent policy review always run before
persistence. Invalid, unscoped, or status-mismatched diffs fail closed without
persisting. Confirmed `review_only` proposals persist permanently in
`review_only` state for owner-authenticated `no-store` review and remain
ineligible for approval, retry promotion, publishing, ready promotion, or
land-queue transitions even with a valid signature.

## Signed Approval Contract (Kind 24212)

Order Up preserves Ghost Kitchen `#281` `buzz:workflow-draft:v1` verification
semantics and adds `buzz:workflow-draft:v2` for controller-managed proposals.

Production verification uses RustCrypto `k256` BIP-340 Schnorr verification over
the canonical NIP-01 event ID. Fixture signing helpers are gated strictly to
`test` and `test-support` builds.

Required event tags (exact allowlist, no duplicates):

- `["purpose", "buzz:workflow-draft:v2"]`
- `["expiration", "<unix-seconds>"]`

Interoperability fixtures:

- Ghost Kitchen `#311` public fixture (imported unchanged):
  `crates/order-up-core/tests/fixtures/workflow_draft_v2.golden.json`
- Order Up controller fixture:
  [workflow-draft-v2.golden.json](fixtures/workflow-draft-v2.golden.json)

## Controller API and Trusted Publisher Peer Contract

Authenticated controller endpoints (guarded by `x-order-up-local` and
`x-order-up-token`, disabled by default):

- `POST /api/v1/runs` (and verified Paseo intake) with `kind: "workflow-proposal"`:
  enqueues a dedicated `workflow-proposal` task and rejects mixed PR or
  specialized task modes.
- `POST /api/v1/workflow-proposals/scopes`: records an explicit owner-scoped
  authorization for a `workflow-proposal` run's `(run_id, attempt, base,
  allowed_paths, expires_at)`. Never inferred from task text or worker input.
- `POST /api/v1/workflow-proposals/runs/{run_id}/continue`: continues a run
  waiting solely for scope authorization on the exact same attempt and pinned
  base, at most once.
- `POST /api/v1/workflow-proposals/runs/{run_id}/ingest`: recovers a pending
  `workflow-proposal` delivery once private `ProposalStore` files arrive later,
  without re-running the coder or automatically handing off.
- `POST /api/v1/workflow-proposals`: binds authoritative run, active attempt,
  trusted assignment, target, base, managed branch, and exact allowed paths;
  supports private artifact intake (`artifact_ref`) and verifies candidate.
- `GET /api/v1/workflow-proposals/{id}`: returns sanitized metadata and audit
  entries only (no patch bytes).
- `GET`/`HEAD /api/v1/workflow-proposals/{id}/review`: strongly owner-authenticated
  restricted review path (requires loopback host, `x-order-up-local`, configured
  `x-order-up-token`, and returns `Cache-Control: no-store`). Surfaces exact
  candidate digests and a bounded diff preview before signing `kind: 24212`.
- `POST /api/v1/workflow-proposals/{id}/approve`: verifies and durably consumes
  an authentic post-proposal owner-signed `kind: 24212` v2 event once.
- `POST /api/v1/workflow-proposals/{id}/handoff`: rechecks active attempt,
  assignment, allowed paths, expiry, and current remote base, atomically claims
  `approved -> publishing`, and hands off to the trusted publisher peer.
- `POST /api/v1/workflow-proposals/{id}/reconcile`: reconciles `publishing`,
  `publish_uncertain`, or `failed` proposals using independent read-only forge
  evidence (exact parent OID, tree OID, signed head, branch, draft, canonical PR).

Proposal runs use task kind `workflow-proposal` and a dedicated
`Handoff::WorkflowProposal` contract from the start (no `WorkerPublishes`, no
`order-up-result`, and no `publication_unavailable` wording). Before dispatch,
the controller pins `base` and gates on authenticated direct isolated sandbox
manager support, controller and target opt-in, and an active non-expired
`WorkflowProposalScope`. Missing or expired scope stops the proposal cleanly
without falling through to ordinary publication.

### Pending Direct Sandbox Manager Proposal-Only Peer Contract

For `workflow-proposal` jobs only, Order Up sends `job_events.workflow_proposal`
on `POST /v1/jobs/start`:

```json
{
  "base": "<40 lowercase hex>",
  "paths": [".github/workflows/ci.yml"],
  "expires_at": 1800001800
}
```

Order Up requires the sandbox manager's `POST /v1/jobs/start` response to
include `"workflow_proposal_only": true` before releasing the worker. If
unsupported or unacknowledged, Order Up immediately stops the sandbox via
`POST /v1/jobs/stop` and fails closed with no fallback. Ordinary and review job
wires omit `job_events.workflow_proposal` and remain unchanged. This per-job
restriction is pending on the Ghost Kitchen sandbox manager peer.

Scoped proposal prompts instruct `buzz-job-git status` verification, checkout,
edits strictly inside approved paths, isolated tests, and
`buzz-job-git propose-workflow` (never `buzz-job-git publish`). The worker returns
only bounded metadata in a fenced `order-up-workflow-proposal` block.

After `bind_job_thread` verifies the real `(agent, channel_id, thread_root)`,
the controller registers `WorkflowProposalAssignment` with the canonical
sanitized `project`. On completion, the controller cross-checks metadata against
the assignment, persists `workflow_proposal_pending_deliveries` if private files
have not arrived yet, and surfaces verified candidates for restricted owner
review without automatic handoff. Ordinary jobs receive no workflow scope and
remain unchanged. Cancellation, closure, replacement, retry, or launch
withdrawal revokes active scopes and assignments atomically.

## Production Adapters and Private Artifact Handoff

`Controller::new` wires concrete read-only GitHub adapters by default:

- `GitHubRemoteBaseChecker`: reads `GET /repos/{repo}/git/ref/heads/{base_ref}`.
- `GitHubReadOnlyForgeEvidence`: reads `GET /repos/{repo}/pulls` and
  `GET /repos/{repo}/commits/{head}` to verify repo, branch, `base_ref`, draft
  state, canonical PR URL, signature verification, tree OID, and exact single
  parent OID against pinned `base`.

Order Up does not yet have a live job-artifact transport from Ghost Kitchen.
When `workflow_proposals.private_artifact_dir` is explicitly configured (off by
default), `ControllerPrivateProposalStoreSource` imports Ghost Kitchen `31bf619c`
`ProposalStore` artifacts read-only from
`<private_artifact_dir>/<run_id>/<attempt>/<64-hex>.{json,patch}`.

Required external handoff until a trusted artifact transport exists: an external
controller-trusted delivery process must copy each job's `<64-hex>.json` and
`<64-hex>.patch` files into that controller-private directory outside any shared
worker mount. The importer rejects symlinks, path traversal, oversized reads,
digest mismatches, derived ID mismatches, and out-of-scope paths.

The controller never sends v2 workflow approvals through the worker launcher.
When `workflow_proposals.publisher_url` or `publisher_token_file` is absent,
handoff fails closed with `permission_denied` and no fallback.

### Separate Trusted Publisher Peer HTTP Contract

Endpoint: `POST <publisher_url>/v1/workflow-proposals/publish`

Transport: production builds enforce `https://` with redirects disabled.
Loopback `http://` is permitted only in `test` and `test-support` builds.

Authentication: `Authorization: Bearer <dedicated-service-token>` read per
request from `publisher_token_file`. Never log credentials or patch bytes.

Request JSON (`TrustedPublisherHttpRequest`, `deny_unknown_fields`):

```json
{
  "proposal_id": "wfp-0123456789abcdef0123456789abcdef",
  "candidate_ref": "refs/order-up/private/workflow-proposals/wfp-0123456789abcdef0123456789abcdef",
  "candidate_tree": "<40 lowercase hex>",
  "patch_sha256": "<64 lowercase hex>",
  "patch_hex": "<hex-encoded exact retained patch bytes>",
  "approval_event": { "id": "...", "pubkey": "...", "created_at": 1800000010, "kind": 24212, "tags": [], "content": "...", "sig": "..." },
  "proposal_created_at": 1800000000,
  "expected_launch": {
    "developer": "tee8z",
    "owner": "<64 lowercase hex>",
    "agent": "<64 lowercase hex>",
    "channel_id": "33333333-3333-3333-3333-333333333333",
    "thread_root": "<64 lowercase hex>",
    "scope": { "kitchen": "k", "run": "<uuid>", "session": "s", "attempt": "1", "project": "OU" },
    "repository": "tee8z/order-up",
    "base_ref": "main",
    "base": "<40 lowercase hex>",
    "branch": "order-up/pa-<run8>-<run8>",
    "paths": [".github/workflows/ci.yml"],
    "max_expires": 1800001800
  },
  "commit_message": "ci: ...",
  "pr_title": "ci: ...",
  "pr_body": "...",
  "draft_only": true,
  "merge_mode": "human_manual"
}
```

Success response (`HTTP 200`):

```json
{
  "head_commit": "<40 lowercase hex>",
  "pr_url": "https://github.com/OWNER/REPO/pull/123",
  "draft_only": true,
  "merge_mode": "human_manual"
}
```

Error response (`HTTP 4xx`/`5xx`):

```json
{
  "code": "policy_denied | permission_denied | sign_failed | push_failed | pr_failed | ambiguous_outcome",
  "error": "<sanitized error message>",
  "pushed_head": null
}
```

Transport errors and `503`/`504` responses record `publish_uncertain` while
keeping the single-use approval consumed.

## Structural YAML Policy Review and Ghost Kitchen Workflow Shapes

Workflow YAML files are parsed structurally with `yaml-rust2` and an event-level
syntax guard. Unsupported YAML constructs (anchors, aliases, merge keys, explicit
tags, multi-document streams, duplicate keys) fail closed.

- **Proposable**: read-only `pull_request`, `workflow_dispatch`, or
  branch-pinned `push` workflows using explicit read-only `permissions`,
  40-hex SHA-pinned non-privileged actions, and standard GitHub-hosted runners.
- **Blocked (must remain blocked)**: Ghost Kitchen `ci.yml` shapes using YAML
  anchors (`&hermit`), dynamic runner expressions (`vars.*`), or `secrets.*`
  cache credentials; and `images.yml` shapes using cloud OIDC (`id-token: write`,
  `aws-actions/configure-aws-credentials`) or deployment secrets.
