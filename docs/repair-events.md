# Event-driven repairs

Event intake is off by default. Configure it only for checks and alerts that identify a single Rust test. A general build failure or service outage cannot tell the controller which test failed.

| Sender | Destination | Credential |
| --- | --- | --- |
| GitHub | HTTPS proxy to the isolated receiver, only `POST /github` | Webhook secret |
| Isolated receiver | Private loopback endpoint `POST /github` | Forwarding bearer token |
| Alertmanager | Private loopback endpoint `POST /alertmanager` | Separate alert bearer token |

Keep the controller, its event listener and all agent tools private. Run the receiver in a separate account or container with only its configuration, webhook secret and forwarding token. Restrict its egress to the private GitHub intake route. Use a private authenticated tunnel for a remote receiver or Alertmanager. Both ends of the tunnel should present loopback addresses. Never publish the private listener through the public proxy.

## Configure the controller

Pass `--repair-events /etc/order-up/repairs.json` to a writable `order-up-server` with its controller enabled. The following example opts in one existing target from `projects.toml`. Replace the example app ID with the trusted GitHub App's numeric ID.

```json
{
  "listen": "127.0.0.1:8941",
  "github_token_file": "/run/secrets/forward",
  "alertmanager_token_file": "/run/secrets/alerts",
  "targets": {
    "demo": {
      "repository": "acme/demo",
      "github_app_id": 7,
      "checks": {"billing-rounding": "billing::test_rounding"},
      "alerts": {"InvoiceTestFailed": "billing::test_invoice"},
      "max_per_hour": 3
    }
  }
}
```

Use independent random credentials of at least 32 printable bytes each. Omit a source's token file and mappings to disable it. Use one target per repository. Restart after changing this configuration. Removing the flag disables the entire listener.

## Configure GitHub

Run `order-up-github-receiver /etc/receiver/github.json` behind an HTTPS proxy. Limit request rates, body size and timeouts at the proxy. Forward the original JSON body and GitHub headers unchanged. Subscribe only to [check runs](https://docs.github.com/en/webhooks/webhook-events-and-payloads#check_run) and configure the same [webhook secret](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries) on both sides.

```json
{
  "listen": "127.0.0.1:8940",
  "forward": "127.0.0.1:8941",
  "secret_file": "/run/secrets/webhook",
  "token_file": "/run/secrets/forward",
  "sources": [{"repository": "acme/demo", "branch": "main", "app_id": 7}]
}
```

The receiver checks the raw body signature before parsing JSON. It accepts completed failures from the configured app on the default branch within 15 minutes, excluding checks associated with pull requests. It forwards only repository, branch, revision, app and run IDs, check name, completion time and delivery ID. The controller verifies the current remote default branch and revision at intake.

## Configure Alertmanager

Add a webhook to the existing matching [Alertmanager receiver](https://prometheus.io/docs/alerting/latest/configuration/#webhook_config). Keep its other notification destinations. Include the `order_up_target` label on each eligible alert, for example `demo`. The controller matches the individual alert's `alertname` in that target's configuration.

```yaml
webhook_configs:
  - url: http://127.0.0.1:8941/alertmanager
    send_resolved: false
    http_config:
      authorization:
        type: Bearer
        credentials_file: /run/secrets/alerts
```

Only firing alerts that started within the last hour qualify. Send at most 32 alerts per request. The current remote default branch supplies the revision. Alert descriptions and check output never become instructions.

## Delivery and limits

The controller logs unmapped check run IDs and alert fingerprints. A successful HTTP response acknowledges processing and can include an ignored or duplicate event. The controller records delivery and failure identities and allows 1 to 20 distinct mapped events per target per rolling hour across both sources. An admitted event uses capacity even when a flaky test or an open repair suppresses the run. Rate-limited requests return HTTP 429. Retry transient failures using the original event identity within its freshness window.

The controller shares the [nightly repair rules](self-correction.md) for known flakes, open repairs and one run per test and revision. Event delivery grants no review, merge or release approval.
