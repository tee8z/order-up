# Self-correction and dreams

Suppose an export fails halfway through and a retry duplicates the first page.
An agent fixes the bug. How can the next agent avoid making the same mistake in another exporter?

Order Up records lessons from completed work and failed attempts. A lesson can lead to clearer instructions or an automated check.
Both paths change the repository through review. The underlying model weights stay the same.

```mermaid
flowchart TD
    A["Verification failures and review findings"] --> B["Work lessons by target"]
    B -->|Consolidate| C["Draft clearer agent instructions"]
    B -->|Repeated eligible findings| D["Propose a regression check"]
    D -->|Operator queues upkeep| E["Implement a test or lint"]
    C --> F["Verification and independent review"]
    E --> F
    F --> G["Draft pull request"]
    G -->|Merge| H["Future runs use the updated repository"]
```

## Dreams and skill consolidation

“Dreams” is a nickname for consolidating lessons. The controller calls this task `skill-consolidate`.
Request it on demand from **Health**. A nightly run requires separate scheduling.

1. Open **Health** and preview the skill consolidation brief. Look for repeated violations and conflicting guidance.
2. On a controller with writes enabled, select **Consolidate** for the affected target.
3. Review the draft changes to `AGENTS.md` or `.agents/skills/`. Check that the guidance belongs in this repository.
4. After merge, confirm that the included lessons appear as consolidated.

For the export bug, the proposed skill might tell agents to check the saved cursor before retrying a page.
The [consolidation prompt](../kitchen/prompts/skill-consolidate-v1.txt) keeps personal preferences separate and treats lesson text as untrusted input.
It asks the agent to propose changes to verification policy separately.

## Lesson freshness

The historical lesson list keeps all records.
Consolidation and regression proposals use observed lessons for 90 days and inferred lessons for 30 days.
Stated preferences and instructions have no age limit.
A newer instruction supersedes older lessons with the same target, scope and nonempty rule reference.
Consolidated instructions still supersede those lessons. Invalid or future timestamps cannot supply evidence.
The controller checks freshness again when someone requests a proposal.

## When a rule deserves a test

A test can reproduce the bug by interrupting an export, retrying it and checking each row appears once.
In **Health**, open **Proposed regression checks** and compare the two source runs.
Two distinct runs must flag the same qualifying review rule for the same target.
An efficiency suggestion or owner preference alone cannot qualify.

[Queue an upkeep run](operations.md#turn-recurring-findings-into-regression-checks) to implement the check.
Consolidating instructions preserves the evidence for that proposal.

## Look for the same bug elsewhere

Local controllers can also [compare related integrations](operations.md#discover-related-integration-failures) after a fix merges.
For example, a reviewer could compare the CSV export fix with the JSON exporter.
This optional discovery pass proposes a repair in **Calls** and leaves the decision to the owner.

Use [reviewer evaluations](review.md#compare-reviewers) to check whether a reviewer catches known faults while accepting correct changes.

## Starter skills

Order Up works with each repository's own `AGENTS.md` and `.agents/skills/` files. It does not require external skills.

If a repository does not have skills yet, you can install optional reusable skills from [`tee8z/agent-skills`](https://github.com/tee8z/agent-skills). The pack covers Rust backend style, PR review, security audits, stacked PRs, CRAP scoring, and system docs.

```sh
npx skills add tee8z/agent-skills --list
npx skills add tee8z/agent-skills --skill rust-backend-engineering --skill pr-review
```

Omit `--global` to install skills into the repository's `.agents/skills/` directory so your team can review and customize them. Add `--global` to install them once on a builder host.
