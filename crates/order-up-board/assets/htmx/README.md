# htmx

`htmx-4.0.0.min.js` is `dist/htmx.min.js` from the htmx.org 4.0.0 npm package (36,716 bytes).
It is the same file that Demo vendors in `crates/orchestrator/assets/htmx/`.
The board serves it itself, so its pages allow same-origin scripts only.

Source: [npm registry tarball](https://registry.npmjs.org/htmx.org/-/htmx.org-4.0.0.tgz).
License: [Zero-Clause BSD](LICENSE).

| Artifact | Hash |
|---|---|
| `htmx-4.0.0.min.js` | SHA-256 `e484d9171a9db30a39c8f16e3d709d4137f3211c659f8e6125816635033d593f` |

The test `the_served_htmx_is_the_pinned_release` in `src/web.rs` checks the served bytes against this SHA-256.
