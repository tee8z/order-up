# Owner-Authorized Workflow Draft Proposals

This document specifies the controller-side contract for owner-authorized workflow
draft proposals in Order Up.

The feature is disabled by default. Both controller configuration and target
configuration must opt in explicitly before any proposal can proceed.

## Scope and Authority Separation

Workflow proposals separate authority across four distinct roles:

- **Worker**: produces an isolated candidate patch and tree metadata. Workers
  never hold publish tokens, grants, or approval authority.
- **Observer**: inspects proposals and audit entries read-only through
  `OrderUpReadDb`.
- **Verifier**: runs independent complete diff validation and trusted YAML
  policy review without executing repository code.
- **Signed Draft Publisher**: requires both a `VerifiedWorkflowCandidate` proof
  and a `ConsumedWorkflowDraftApproval` proof to sign, push, and open a draft
  pull request.

Ready promotion and automated landing are forbidden for workflow proposals. Every
published pull request enforces `draft_only = true` and
`merge_mode = "human_manual"`.

## Signed Approval Contract (Kind 24212)

Order Up preserves Ghost Kitchen `#281` `buzz:workflow-draft:v1` verification
semantics and adds `buzz:workflow-draft:v2` for controller-managed proposals.

Both versions use ephemeral Nostr event kind `24212` with BIP-340 Schnorr
signatures over the canonical NIP-01 event ID. Events are never sent to or
stored on a Buzz relay.

Required event tags (exact allowlist, no duplicates):

- `["purpose", "buzz:workflow-draft:v2"]`
- `["expiration", "<unix-seconds>"]`

The signed JSON payload in `event.content` rejects unknown fields and duplicate
keys. It binds the enrolled owner, developer, agent, channel, thread root,
`ScopeIds`, repository, `base_ref`, `base`, managed `branch`, `expires`,
`paths`, `candidate_tree`, `patch_sha256`, `draft_only: true`, and
`merge_mode: "human_manual"`.

Approval events must satisfy all checks:

1. Valid BIP-340 signature from the enrolled owner public key.
2. Timestamp at or after proposal creation (`created_at >= proposal.created_at`).
3. Fresh wall-clock expiry within the bounded lifetime ceiling (maximum 4 hours).
4. Exact match on repository, base, branch, sorted unique `paths`,
   `candidate_tree`, and `patch_sha256`.
5. Single-use durable consumption of `event.id` in SQLite
   (`workflow_proposal_consumed_events`).

See [workflow-draft-v2.golden.json](fixtures/workflow-draft-v2.golden.json) for
a complete cryptographically verified v2 golden event fixture.

## Transport

Owner-signed `kind: 24212` events travel out-of-band over authenticated
controller-to-sandbox-manager direct HTTP requests, never through Buzz relay
channels or untrusted worker text.

For Ghost Kitchen integration (`#281` / `#282`), a separate Ghost Kitchen run
wires `buzz:workflow-draft:v2` parsing into `buzz-sdk`, `buzz-sandbox-reaper`,
and `buzz-job-git`. Until that integration lands, Order Up keeps the controller
flow off by default and verified via isolated offline tests.

## Policy Review and Recoverability

Independent diff validation reconstructs `candidate_tree` from `base` plus the
exact retained patch bytes in an isolated Git index. It rejects any path drift,
blanket `.github` edits, case collisions, mode changes, or deletions.

Trusted workflow YAML review fails closed on unsafe triggers
(`pull_request_target`, `workflow_run`, `issue_comment`, unrestricted `push`),
cloud identity (`id-token: write`, OIDC auth actions), non-allowlisted runners,
unpinned or privileged actions, reusable workflows, deployment environments,
write permissions, and secret or untrusted-context expressions.

Failures are typed as `policy`, `permission`, `sign`, `push`, or `pull_request`
and appended to `workflow_proposal_audit`. On any failure, the controller
retains `candidate_ref`, `candidate_tree`, `patch_sha256`, `retained_patch`,
and any pushed commit SHA for operator recovery.
