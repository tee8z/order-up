# Security policy

## Architectural security boundaries

order up separates untrusted code authoring from verification, publishing, and human release approval:

- **Isolated coding (`factory-coder`):** coding agents run inside a dedicated unprivileged account with bubblewrap, Landlock IPC/signal isolation, and an outbound SNI allowlist proxy. Coding sessions hold no GitHub publishing or release credentials.
- **Credential-free verification (`factory-check`):** the verifier reads repository stage manifests only from the frozen base commit and verifies policy hashes before executing checks. Candidate patches that modify `.order-up.toml` or CI workflows stop for human review.
- **Loopback-only HTTP and strict CSP:** `order-up-server` and `order-up-board` bind strictly to loopback addresses (`127.0.0.1` / `::1`) and enforce strict `Host` validation (HTTP `421` on unknown hosts), read-only mode by default (HTTP `405` on mutations unless `--read-write` is set), same-origin CSRF checks on browser forms, and `X-Order-Up-Local: 1` (+ optional `--api-token`) on loopback API writes.
- **Single-owner tunnel assumption:** `order-up-server` assumes every request passing `--allow-host` has already been authenticated by a tunnel or reverse proxy (such as an authenticated WireGuard/Tailscale/Cloudflare Access ingress) and resolves to `Actor::Owner`. Never expose `order-up-server` directly on an untrusted or unauthenticated network interface.
- **Protected merges & human-gated releases:** verified PRs that pass independent review and branch protection (such as test or staging deployments via the Land Queue) may merge automatically without bypassing branch protection (never `--admin`). Production releases and signed release tags always require explicit human approval, and order up alerts the human driver via **Calls** / **Now** and configured push channels (`ntfy` / Buzz) whenever release approval is needed.

## Reporting a vulnerability

Use **Security → Report a vulnerability** on GitHub to contact the maintainers privately.
If that option is unavailable, ask a maintainer for a private reporting channel. Keep vulnerability details out of public issues.

Include these details in the private report.

- affected crate, binary, module, or plugin path;
- reproduction steps or proof of concept;
- potential impact and suggested mitigation if known.

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.
