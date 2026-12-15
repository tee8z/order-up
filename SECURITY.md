# Security policy

## Keep the dashboard private

The server and board listen on loopback. Put an authenticated tunnel or reverse proxy in front of them.
The server treats accepted browser requests as the owner. An allowed hostname alone does not authenticate a user.

The server defaults to read-only. When writes are enabled, browser forms require a matching origin.
Local API writes require `X-Order-Up-Local: 1`. Configure `--api-token` to require a token as well.
The standalone board stays read-only.

## Separate coding, verification and publishing

- The Line Cook (`order-up-cook`) works in a sandbox with restricted network access. Keep publishing and release credentials out of its home.
- The Expeditor (`order-up-expo`) runs checks without provider credentials. It uses the stage manifest from the frozen base commit.
- The Sous Chef reviews the verified candidate independently. The Pass must respect protected branches. A production release always requires fresh owner approval.

For hosted agents, restrict sandbox credentials to the target repository. Set `remote_ci_require_checks` to `true` so missing checks fail verification.

## Reporting a vulnerability

Use **Security → Report a vulnerability** on GitHub to contact the maintainers privately.
If that option is unavailable, ask a maintainer for a private reporting channel. Keep vulnerability details out of public issues.

In the private report, include the following details.

- affected crate, binary, module, or plugin path
- reproduction steps or proof of concept
- potential impact and suggested mitigation if known.

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.
