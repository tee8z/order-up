---
name: review-pairing-and-independence
description: Invariants for overlapping review floors, cross-family model resolution, Antigravity orchestrator guards, specialist selection, and auto-merge independence bounds.
---

# Review Pairing and Cross-Family Independence

Use this skill when editing reviewer floor resolution, model-family inference, specialist selection, or auto-merge cross-family checks.

- [ORDER-UP.md](../../../ORDER-UP.md#choose-a-review-pairing)
- [autonomy.rs](../../../crates/order-up-core/src/autonomy.rs)
- [config.rs](../../../crates/order-up-controller/src/config.rs)
- [auto_bounds.rs](../../../crates/order-up-controller/src/controller/auto_bounds.rs)
- [review_fanout.rs](../../../crates/order-up-controller/src/review_fanout.rs)

## Overlapping review floors

- **Resolve preferences and `second_opinion` floors independently**: Never select the first matching floor before filtering for `second_opinion`. A preference-only floor with `second_opinion = false` must never shadow a later matching mixed floor and suppress its mandatory second review.

## Canonical model-family resolution and orchestrator guards

- **Check unknown-composition guards before fixed-vendor provider matches**: In `infer_model_family` ([autonomy.rs](../../../crates/order-up-core/src/autonomy.rs)) and `model_family_for` ([config.rs](../../../crates/order-up-controller/src/config.rs)), reject unversioned bare IDs (such as `gemini-pro`) and Antigravity orchestrator IDs (such as `gemini-pro-orchestrator`) before falling back to fixed-vendor provider names (such as `kitchen-google`).
- **Do not key orchestrator guards on a single provider name**: Arbitrary provider aliases (including `kitchen-antigravity`, `kitchen-antigravity-real`, `kitchen-google`, and `kitchen-custom`) can run bare orchestrator models. Guard the model ID pattern itself rather than requiring an exact provider name match.
- **Share one family-resolution decision across selection and auto-merge**: Reviewer selection, specialist selection, and `evaluate_auto_merge_bounds` ([auto_bounds.rs](../../../crates/order-up-controller/src/controller/auto_bounds.rs)) must all obey `model_family_for`. When `model_family_for` returns `None`, never retry leaf inference to classify an orchestrator as a known vendor family or accept it as a known-family `OtherModel` satisfying `require_cross_family`.

## Specialist and catalog selection

- **Preserve cross-family independence for unpinned two-part catalog slugs**: Resolve family from recognized catalog leaves (such as `gateway/kimi-k3-1-pro` vs `gateway/glm-5-3`) without collapsing distinct unpinned gateway models or bypassing `model_family_for`.
- **Honor `prefs.review_models` for catalog specialists**: Use `preferred_review_model` before scanning pinned models or default `review_model` so catalog providers configured only through `prefs.review_models` still contribute valid specialist candidates.
- **Keep fallback `specialist_model` overrides active with lens preferences**: A nonempty lens preference list must not suppress a valid cross-family `specialist_model` override on a fallback provider when the preferred provider is on cooldown.

## Shared regression test matrix

- **Test all four provider aliases and both bare and orchestrator IDs**: Cover `kitchen-custom`, `kitchen-google`, `kitchen-antigravity`, and `kitchen-antigravity-real` with both `gemini-pro-orchestrator` and an unversioned bare ID without `orchestrator` (`gemini-pro`) so the nonnumeric-version guard is exercised independently.
- **Keep selection, specialist, and auto-merge parity table-driven**: Share family-resolution test cases across `model_family_for`, specialist eligibility, and `evaluate_auto_merge_bounds` covering recognized catalog leaves, unknown leaves, explicit family mappings, gateway aliases, and bare orchestrator IDs.
