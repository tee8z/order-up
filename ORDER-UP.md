# Order Up

## Choose a review pairing

Use the [review guide](docs/review.md) to configure reviewer selection in `agents.toml`.
The default floor keeps `two-fresh-reviews`. Set `below_other_provider = "mixed"` on a second-opinion floor to request both same-model and cross-model review.
If the other model is unavailable, the floor still requires two independent sessions.

Compare verdicts, findings by severity and overlap by coder, reviewer, role and independence.
Overlap matches one finding per reviewer on the same file within three lines.
The [monitoring report](docs/review.md) shows sample counts and withholds ranks below `minimum_runs`.

`factory_review_escapes_total` counts each signal once per published run and source for each reviewer pairing.
Signals include reverts, follow-up fixes, failed post-merge stages, owner findings and required CI failures.
Investigate each signal before changing policy. The measurements never change reviewer selection automatically.

## Land a change

See [The Pass for Git branches](docs/order-up.md) for per-target review and approval
requirements, signed candidate verification and fast-forward landing. Order Up never releases.
The [operations guide](docs/operations.md) covers the optional pull request workflow.
