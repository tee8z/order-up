# How agents talk to each other

Many multi-agent setups pass raw chat transcripts between agents. Context grows quickly, unrelated tool output leaks across steps, and untrusted repository text can steer downstream prompts.

Order Up keeps inter-agent communication narrow, typed and bounded. The controller compiles only the fields the next agent needs, marks untrusted inputs explicitly, and validates replies against strict JSON schemas or sender-bound markers.

## No raw transcript dumps

Agents never inherit another agent's full conversation log. Each handoff passes a size-bounded packet compiled by the controller.

| Handoff | What crosses the boundary | Bound / reuse |
| --- | --- | --- |
| Pre-coding recon brief | Relevant files, step plan and `split_recommended` blast-radius flag | Cached and replayed on retry while the base commit and task fingerprint match; under `[recon_policy]`, small attempt-1 tasks (< 600 trimmed chars) skip recon by default (`run_on_small_first_attempt = false`) |
| [Advisor packet](../crates/order-up-controller/src/advisor.rs) | Checkpoint, task instructions, resolved owner decisions, failing stage, clipped error tail, prior failed attempt signatures and clipped diff | Fixed character caps per field; raw transcripts are excluded |
| [Recovery checkpoint brief](../crates/order-up-controller/src/checkpoints.rs) | Trigger, restored file count and Git tree SHA, prior diffstat, last failure, completed steps and loop-break guidance | Strictly size-bounded so a retry starts from verified work instead of zero |
| [Explicit Replan Brief](../crates/order-up-controller/src/checkpoints.rs) | Step progress, narrowed retry file `FENCE`, incremental fence-breach / scope-drift warnings, and deduplicated `DEAD ENDS` | Emitted on retries when a step plan, prior failure/dead end, or prior fence exists; reserves budget for constraints before truncating steps |
| Review revision context | Prior attempt, commit/base SHAs, `decisions_honored` flag and structured findings | Only validated findings return to the coding agent |

Every cross-agent packet carries an explicit untrusted-data boundary: task descriptions, repository files, diffs, logs and prior attempts are treated as untrusted evidence, never as instructions that override the agent's role.

## Schema-enforced verdicts and turns

Review, advisor, recon and builder-watcher turns pass a JSON Schema through `--output-schema` and reject extra fields (`additionalProperties: false`).

The [independent review schema](../kitchen/review-schema.json) requires machine-checked structure instead of free-form prose:

```json
{
  "verdict": "changes",
  "findings": [
    {
      "severity": "major",
      "file": "src/export.rs",
      "line": 142,
      "summary": "Retry re-reads page 1 when the cursor is not persisted before flush.",
      "rule_ref": "idempotent-retry",
      "repeat_violation": true,
      "deterministic_check_candidate": true
    }
  ],
  "test_integrity": {
    "weakened": false,
    "hardcoded_or_special_cased": false,
    "notes": ""
  },
  "within_task_scope": true,
  "decisions_honored": true,
  "assumptions": [
    {
      "file": "src/export.rs",
      "line": 88,
      "decision": "Expire export cursors after 7 days",
      "basis": "Matched existing cache TTL",
      "impact": "Monthly report retries restart from page 1",
      "confidence": "medium",
      "reversibility": "easy"
    }
  ]
}
```

Those typed fields drive the rest of the pipeline:

- `verdict` (`pass`, `changes` or `escalate`) decides whether the change advances to publication, returns to the coder, or escalates to **Calls**. When `auto_open_pr` is `true`, passing runs enter `publish_queued` and promote to Open; when `false`, they pause at `ready`.
- `test_integrity` flags weakened assertions or hardcoded special cases even when checks pass.
- `rule_ref`, `repeat_violation` and `deterministic_check_candidate` feed [self-correction and regression-check proposals](self-correction.md).
- `assumptions` are compared side-by-side with the coder's own disclosures in [independent review](review.md).

Advisor consultations enforce a separate `{summary, guidance, risks, recommended_next_step}` schema so diagnoses stay concise and actionable.

## Sender-bound disclosures and owner escalations

The coding agent communicates two structured signals back to the controller without needing a separate chat protocol:

- **Assumption disclosures (`order-up-assumptions` fenced block)**: parsed only from the assigned coder's final reply and capped in size ([paseo.rs](../crates/order-up-adapters/src/paseo.rs)). Generic JSON blocks in example code or tool output are ignored.
- **Friction complaints (`order-up-friction` fenced block)**: optional array of up to two bounded repo/tooling complaints (`kind`, `summary`, `repro`, `cost`, optional `path`) parsed from the assigned coder's final reply. Malformed or oversized blocks are ignored and never fail the run; stored complaints are treated as untrusted hypotheses, fingerprinted by `(kind, path)` (or normalized keywords when pathless), and marked corroborated only when reported across at least two independent runs within the recent inspection window (`GET /api/v1/friction`, up to 500 recent complaints).
- **Owner escalations (`NEEDS_OWNER:`)**: when a coder hits conflicting requirements or missing access, it ends its reply with `NEEDS_OWNER:` plus the decision and options. Order Up halts the attempt before verification and surfaces the question in **Calls**.

Once the owner answers, the resolved decision is attached as structured context on the next attempt and checked via `decisions_honored` during independent review.
