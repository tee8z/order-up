# Provider onboarding

Order Up provides one provider onboarding contract across the Paseo plugin, web UI, and `order-up provider` CLI.
The workflow separates authentication, coding verification, usage reporting, and job enrollment into independent states.
Status refreshes and usage updates never run model inference.

## Connection dimensions and host modes

Each provider instance tracks five independent dimensions in `order-up-core`.
This prevents a missing usage meter or temporary proxy error from hiding a saved credential.

| Dimension | States | Behavior |
| --- | --- | --- |
| Installation | `missing`, `ready`, `incompatible_version` | Detects installed binaries and adapter versions. |
| Authentication | `missing`, `awaiting_user`, `connected`, `locked`, `expired` | Tracks operator or cook sign-in state without storing secrets. |
| Verification | `never_checked`, `running`, `passed`, `failed` | Runs only on explicit verify calls and preserves saved keys. |
| Usage | `unsupported`, `needs_authorization`, `fresh`, `stale`, `rate_limited`, `insufficient_scope`, `unavailable` | Retains the last known reading during temporary outages. |
| Enrollment | `disabled`, `awaiting_deployment`, `enabled` | Follows declarative deployment policy rather than login alone. |

Order Up inspects `ControllerConfig::runtime` and surfaces two host modes.

```mermaid
flowchart LR
    Host["order-up-server host mode"] --> Local["local_builder"]
    Host --> Remote["ghost_kitchen_remote"]
    Local --> Cook["Isolated cook (kitchen-*)"]
    Local --> Op["Operator sessions & Paseo meters"]
    Remote --> GK["Hosted accounts in Ghost Kitchen Setup"]
    Remote --> OpMeters["Local operator Paseo meters only"]
```

On `local_builder` hosts, operators connect isolated cook keys and local interactive sessions through Order Up.
On `ghost_kitchen_remote` hosts, Order Up refuses local cook verification, onboarding, and disconnect requests.
Use Ghost Kitchen Setup to connect, rotate, or disconnect hosted accounts on remote hosts.

## CLI and UI workflow

Both the Paseo Providers tab and `order-up provider` talk only to loopback `order-up-server` routes under `/api/v1/providers/*`.
The CLI refuses non-loopback server URLs and rejects secret flags such as `--api-key` or `--token`.

```sh
order-up provider status
order-up provider status --json --refresh
order-up provider connect maple --use usage --ssh-host lab-builder
order-up-cook-login maple
order-up provider verify kitchen-maple
order-up provider disconnect maple
order-up provider disconnect kitchen-maple --use coding --force
```

Expected output from `order-up provider status` shows each provider ID, host mode, auth state, verification state, and next action.
The command completes without sending any model prompt.
For isolated cook providers, run `order-up-cook-login <slug>` with the unprefixed manifest key (for example `maple`) on the builder host first.
Then run `order-up provider verify kitchen-<slug>` (for example `kitchen-maple`) using the prefixed cook provider ID.

## Maple desktop browser onboarding

Maple separates inference API keys from native account sessions used for billing usage and interactive ACP sessions.
For usage reporting or interactive access, use the version-checked Maple adapter (`maple-agent 0.0.34`, pinned to commit `8f17ecdecf3869a50f621e18517f89c8ce491d93`, IPC protocol v3).
Order Up verifies the installed build before starting authentication and fails closed on incompatible versions.

1. Run `order-up provider connect maple --use usage --ssh-host <builder>` from your workstation or builder session.
2. Confirm that the adapter starts the native host with `BROWSER=/bin/true` so the builder opens no server-side browser.
3. Open the printed SSH loopback tunnel command (`ssh -N -L 127.0.0.1:<port>:127.0.0.1:<port> <builder>`) on your desktop.
4. Complete Google, GitHub, or Apple sign-in in your existing desktop browser.
5. Wait for Maple's native host to persist the session and for Order Up to record `connected`.
6. Run `order-up provider status --refresh` to confirm the Maple meter reports credits and reset window.

Keep credential persistence with Maple's native host.
Never copy operator browser sessions into `/var/lib/order-up-cook/home`.

## Remote and mobile browser boundaries

Desktop SSH loopback tunneling is qualified for Maple browser OAuth on remote builders.
Phone browsers and browser-only remote clients cannot reach a desktop loopback listener directly.
Order Up does not claim universal remote-browser callback support yet.

Until an upstream device flow or a separately qualified state-bound callback relay exists, the Providers screen displays the desktop CLI command before starting browser sign-in.
Remote callback relays require bounded session expiry, single-use state verification, strict origin allowlists, and operator identity binding.

## Bundled Paseo usage sources

The Order Up Paseo plugin bundles hardened `maple` and `openrouter-key` usage sources in [plugin/server/usage/index.ts](../plugin/server/usage/index.ts).
Both sources remain discoverable when configured even if signed out or temporarily unreachable.
Rate limits emit `error` with clamped `retryAt` windows while retaining last successful readings in Order Up.

During NixOS migration, each bundled source yields automatically if a legacy standalone plugin exists under `/etc/paseo-plugins/`.
Set `ORDER_UP_BUNDLED_USAGE=1` or `ORDER_UP_BUNDLED_USAGE=0` to override that guard explicitly.
Order Up ingests normalized readings via `paseo usage ls --json` and deduplicates balances only when verified provider identity proves two entries share one billing account.

## Credential rotation, expiry, and disconnect

Failed coding verification preserves saved credentials and reports `Credential saved; verification failed`.
Use **Retry verification** or `order-up provider verify <provider>` without re-entering the key.
Only authentication failures suggest reconnecting.

- **Currently supported cook credential workflow**: Production controllers construct `NoopCredentialStager` and do not wire an external credential broker yet.
  To install or rotate isolated cook credentials today, run `order-up-cook-login <slug>` using the unprefixed manifest key on the builder host.
  Then verify the prefixed cook provider ID with `order-up provider verify kitchen-<slug>`.
- **In-band key submission and staged replacement (future broker integration)**: Without a wired credential broker, Order Up rejects in-band API-key submissions, setup-token submissions, and `--stage-replacement` with HTTP `409 Conflict`.
  Existing credentials and connection revisions remain unchanged and no probe runs.
  When a future integration wires an authorized credential staging broker, `--stage-replacement` will probe the candidate first and retain the working connection on failure.
- **In-place replacement disclosure**: Native clients replace credentials in place.
  Both the Providers drawer and `order-up provider connect` display the `in_place_replacement_required` disclosure before rotation begins.
- **Account-change cache isolation**: Reconnecting under a different or previously unlabeled account clears persisted usage and invalidates the controller's in-memory Paseo usage cache immediately.
- **Active-run-coordinated disconnect**: `POST /api/v1/providers/{id}/disconnect` and `order-up provider disconnect` inspect executing runs and update `settings.agents` atomically inside one SQLite write transaction.
  Omit `--use` (or pass every supported use for that provider) when disconnecting shared operator sessions such as `maple`.
  Unsupported uses (such as `maple --use coding`) and partial shared-session disconnects return HTTP `400 Bad Request` before mutating state or logging out.
  For isolated cook providers, Order Up refuses unforced disconnect with HTTP `409 Conflict` while runs are executing.
  Passing `--force` (`force: true`) disables future dispatch in `settings.agents` immediately without auto-cancelling in-flight runs and reports `active_runs_in_flight`.
  Isolated cook credentials under `/var/lib/order-up-cook/home` are not deleted by `order-up-server`, and `order-up-cook-login` only installs or replaces credentials.
  For API-key and setup-token cooks, delete the provider's configured `credentialFile` (default `claude-setup-token` for Claude) on the builder host directly.
  For isolated Codex, run the isolated Codex launcher `logout` command (`order-up-cook-<provider> logout`) on the builder host to sign out locally.
  For isolated Antigravity, remove only that provider's native Google sign-in state under `/var/lib/order-up-cook/home` without deleting shared cook directories.
  Revoke API keys, setup tokens, or Google OAuth grants in the provider dashboard when needed.
  For local operator Maple sessions, disconnect runs `maple logout`, clears cached usage, and leaves isolated cook credentials untouched.
  For operator API-key providers such as OpenRouter or Gemini, remove the local key file or environment variable and revoke the key in the provider dashboard.
  To reconnect a disconnected operator provider after restoring its local key or session, run `order-up provider verify <provider>` (for example `openrouter` or `gemini`).
  Operator reconnection checks live Paseo availability or fresh usage without running coding inference and invalidates prior account usage.

## Ghost Kitchen hosted Maple follow-up

Ghost Kitchen remote hosts already use the shared `ProviderHostMode::GhostKitchenRemote` contract and `hosted:<slug>:<account_id>` identifier format.
Hosted Maple workers and enclave proxies remain a separate follow-up in `voltagecloud/ghost-kitchen` once non-loopback proxy attestation and hosted secret injection are qualified.
Order Up enforces host-mode boundaries now so remote deployments never invoke local `order-up-cook-*` helpers.

## Troubleshooting

| Observable signal | Action | Healthy state |
| --- | --- | --- |
| `Credential saved; verification failed (proxy_outage)` | Check the local proxy service and run `order-up provider verify <provider>`. | `VerificationState::Passed` without re-entering the key. |
| `Incompatible Maple build` during connect | Confirm `maple-agent --version` matches the pinned version or update the adapter pin. | Version check passes and OAuth URL prints cleanly. |
| `Cannot disconnect: N active run(s) executing` | Wait for active runs to finish, or pass `--force` to disconnect explicitly. | `ProviderDisconnectOutcome` returned with revocation disclosure. |
| `Usage stale` badge on Providers view | Run `paseo usage ls --json` and refresh Providers status. | Fresh observation timestamp with current balance and reset window. |

## Related references

- [Run Order Up on NixOS](nixos.md)
- [Operate Order Up](operations.md)
- [Hosted Paseo and Buzz setup](buzz-paseo.md)
- [Provider policy](../kitchen/agents.toml)
