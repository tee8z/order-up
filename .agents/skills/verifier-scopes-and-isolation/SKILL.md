---
name: verifier-scopes-and-isolation
description: Invariants for verifier Git diff scope checks, cook subprocess SIGTERM/SIGKILL supervision, and NixOS remote proxy URL validation.
---

# Verifier Scopes, Subprocess Supervision, and Proxy Isolation

Use this skill when editing verifier path-scope checks, cook process/network isolation, or NixOS remote proxy URL validation.

- [rust-boundary-modeling](../rust-boundary-modeling/SKILL.md)
- [check.rs](../../../crates/order-up-verifier/src/check.rs)
- [coder_launch.rs](../../../crates/order-up-verifier/src/coder_launch.rs)
- [order-up-cook.nix](../../../nix/order-up-cook.nix) and [flake.nix](../../../flake.nix)

## Reviewed Git diff scopes

- **Preserve rename and copy detection for restricted paths**: Do not invoke Git diff with `--no-renames` when policy forbids renames or copies across protected prefixes (such as `nix/`). Turning off rename detection reports a rename as an allowed deletion plus addition and hides copies.
- **Test scopes against real temporary Git repositories**: Exercise reviewed scopes through the production Git diff invocation in temporary repositories containing real renames and copies so synthetic status-list fixtures cannot hide option mismatches.

## Subprocess supervision and signal escalation

- **Model runtime network modes and exit outcomes with wrapped-struct enums**: Keep `NetworkMode` and `SupervisedExit` in [coder_launch.rs](../../../crates/order-up-verifier/src/coder_launch.rs) compliant with [rust-boundary-modeling](../rust-boundary-modeling/SKILL.md) by wrapping variant payloads in dedicated validated structs rather than inline struct variants or raw integers/strings.
- **Prove real `SIGTERM` grace timeout and `SIGKILL` escalation in tests**: Do not use plain `sleep` (which exits immediately on `SIGTERM`) to test escalation or bridge failures. Spawn a child that confirms it is ignoring `SIGTERM` before injecting failure, wait for bounded termination, and assert `child.wait().unwrap().signal() == Some(libc::SIGKILL)`.

## NixOS remote proxy URL validation

- **Match URL validation to managed Squid and nftables rules**: Restrict remote `opencodeBaseUrl` validation in [order-up-cook.nix](../../../nix/order-up-cook.nix) to match the proxy's actual allowed egress (HTTPS on port 443 when Squid allows `CONNECT` only to port 443 and nftables blocks direct connections).
- **Assert specific NixOS failure messages and HTTPS loopback cases**: In [flake.nix](../../../flake.nix) negative URL tests, assert the exact expected assertion message and include HTTPS loopback fixtures so the HTTPS-only rule cannot mask a broken loopback check.
