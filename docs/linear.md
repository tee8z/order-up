# Use Linear as the issue tracker

Use a separate controller state directory for each tracker. Existing Lific issue IDs do not identify Linear issues.
Stop the controller before changing its configuration.

In the controller configuration, omit both top-level `lific_url` and `key_file`. Add the following `linear` section.
Replace the example UUID with a Linear team UUID. Store the personal API key in a file readable only by the controller user.

```json
{
  "linear": {
    "key_file": "~/.config/order-up/linear.key",
    "teams": {
      "12340000-0000-4000-8000-000000000000": 1
    },
    "question_label": "needs-call"
  }
}
```

Each team needs a distinct integer from 1 through 2097151. Keep each assignment permanent.
Order Up combines this number with the issue number to identify a task across restarts.
Reusing an assignment can redirect old work to a different team.
Configure 1 to 100 teams. Use their Linear team keys as project identifiers in the repository registry.

The adapter lists open tasks, reads comments, posts notes and moves issues between workflow states.
For a person blocker, it adds the question label and posts a comment that names the owner.
It creates the team label if needed. Remove the label in Linear to clear the question.
If posting fails after labeling, check the issue in Linear before retrying.
Identical comments on one task reuse a client ID. A duplicate may return a refusal.

Status changes check the last update time before writing. A concurrent edit can still occur between these requests.
Creating issues, editing descriptions, linking issues and searching for previously created issues are unsupported.
Use a key with access only to the selected teams and required operations.
See the [Linear GraphQL guide](https://linear.app/developers/graphql) for key setup.
