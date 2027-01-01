//! Independent complete diff validation and fail-closed trusted policy review
//! for owner-authorized workflow draft proposals.
//!
//! Never executes repository code. Inspects Git tree/blob objects directly and
//! fails closed on malformed YAML, unsafe triggers, cloud identity, custom or
//! self-hosted runners, unpinned or privileged actions, reusable workflows,
//! deployment environments, write permissions, secrets, or path drift.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};
use order_up_core::workflow_proposals::{
    is_valid_ci_test_path, is_valid_oid, is_valid_sha256, is_valid_workflow_path, sha256_hex,
    validate_v2_paths, MAX_PATCH_BYTES,
};

use crate::integrity::GitFileMode;

/// Maximum accepted byte length of a single workflow YAML file (1 MiB).
pub const MAX_WORKFLOW_BYTES: usize = 1024 * 1024;

/// Allowed GitHub-hosted runner labels. Anything else (including `self-hosted`,
/// runner groups, or dynamic `${{ ... }}` expressions) is refused fail-closed.
const ALLOWED_RUNNERS: &[&str] = &[
    "ubuntu-latest",
    "ubuntu-24.04",
    "ubuntu-22.04",
    "ubuntu-20.04",
    "ubuntu-24.04-arm",
    "macos-latest",
    "macos-14",
    "macos-15",
    "windows-latest",
    "windows-2022",
];

/// Read-only permission scopes permitted in workflow proposals.
const ALLOWED_READ_SCOPES: &[&str] = &["contents", "checks", "statuses", "pull-requests"];

/// Known cloud identity / OIDC / credential-minting action prefixes (lowercase).
const BLOCKED_CLOUD_IDENTITY_ACTIONS: &[&str] = &[
    "aws-actions/configure-aws-credentials",
    "google-github-actions/auth",
    "azure/login",
    "hashicorp/vault-action",
    "cloudflare/wrangler-action",
    "docker/login-action",
    "pypa/gh-action-pypi-publish",
];

/// Known privileged / mutating / release / PR-opening actions (lowercase).
const BLOCKED_PRIVILEGED_ACTIONS: &[&str] = &[
    "actions/github-script",
    "peter-evans/create-pull-request",
    "softprops/action-gh-release",
    "ncipollo/release-action",
    "dawidd6/action-download-artifact",
    "ad-m/github-push-action",
    "stefanzweifel/git-auto-commit-action",
];

/// Untrusted GitHub context expressions forbidden in `run:` scripts.
const UNTRUSTED_CONTEXT_EXPRESSIONS: &[&str] = &[
    "github.event.pull_request.title",
    "github.event.pull_request.body",
    "github.event.pull_request.head.ref",
    "github.event.pull_request.head.label",
    "github.event.issue.title",
    "github.event.issue.body",
    "github.event.comment.body",
    "github.event.review.body",
    "github.event.discussion.title",
    "github.event.discussion.body",
    "github.event.head_commit.message",
    "github.event.commits",
    "github.head_ref",
];

/// Typed policy review violation produced by the trusted workflow reviewer or
/// independent complete diff validator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkflowPolicyViolation {
    MalformedWorkflow {
        path: String,
        reason: String,
    },
    UnsafeTrigger {
        path: String,
        trigger: String,
        reason: String,
    },
    CloudIdentity {
        path: String,
        detail: String,
    },
    UnsafeRunner {
        path: String,
        runner: String,
    },
    UnpinnedOrPrivilegedAction {
        path: String,
        action: String,
        reason: String,
    },
    ReusableWorkflow {
        path: String,
        reference: String,
    },
    DeploymentEnvironment {
        path: String,
        environment: String,
    },
    UnsafePermissions {
        path: String,
        detail: String,
    },
    SecretOrInjection {
        path: String,
        detail: String,
    },
    PathScopeViolation {
        path: String,
        reason: String,
    },
    CandidateIntegrityMismatch {
        reason: String,
    },
}

impl WorkflowPolicyViolation {
    pub fn summary(&self) -> String {
        match self {
            Self::MalformedWorkflow { path, reason } => {
                format!("malformed workflow `{path}`: {reason}")
            }
            Self::UnsafeTrigger {
                path,
                trigger,
                reason,
            } => format!("unsafe trigger `{trigger}` in `{path}`: {reason}"),
            Self::CloudIdentity { path, detail } => {
                format!("cloud identity forbidden in `{path}`: {detail}")
            }
            Self::UnsafeRunner { path, runner } => {
                format!("disallowed runner `{runner}` in `{path}`")
            }
            Self::UnpinnedOrPrivilegedAction {
                path,
                action,
                reason,
            } => format!("disallowed action `{action}` in `{path}`: {reason}"),
            Self::ReusableWorkflow { path, reference } => {
                format!("reusable workflow `{reference}` forbidden in `{path}`")
            }
            Self::DeploymentEnvironment { path, environment } => {
                format!("deployment environment `{environment}` forbidden in `{path}`")
            }
            Self::UnsafePermissions { path, detail } => {
                format!("unsafe permissions in `{path}`: {detail}")
            }
            Self::SecretOrInjection { path, detail } => {
                format!("secret or script injection forbidden in `{path}`: {detail}")
            }
            Self::PathScopeViolation { path, reason } => {
                format!("path scope violation `{path}`: {reason}")
            }
            Self::CandidateIntegrityMismatch { reason } => {
                format!("candidate integrity mismatch: {reason}")
            }
        }
    }
}

/// Linear non-`Clone` proof issued exclusively by [`validate_workflow_candidate_diff`]
/// after complete diff validation and trusted policy review pass with zero violations.
#[derive(Debug)]
pub struct VerifiedWorkflowCandidate {
    base: String,
    candidate_tree: String,
    patch_sha256: String,
    paths: Vec<String>,
    workflow_paths: Vec<String>,
}

impl VerifiedWorkflowCandidate {
    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn candidate_tree(&self) -> &str {
        &self.candidate_tree
    }

    pub fn patch_sha256(&self) -> &str {
        &self.patch_sha256
    }

    pub fn paths(&self) -> &[String] {
        &self.paths
    }

    pub fn workflow_paths(&self) -> &[String] {
        &self.workflow_paths
    }
}

/// Performs independent complete diff validation and trusted policy review for
/// a workflow proposal candidate against `base` in `repo`.
///
/// Recomputes `patch_sha256`, applies the exact retained patch to `base` in an
/// isolated temporary Git index to verify `candidate_tree`, verifies every
/// changed path and file mode (`100644` `A`/`M` only), checks `.github` case
/// collisions, and runs [`review_workflow_yaml`] on every workflow file.
#[allow(clippy::too_many_arguments)]
pub async fn validate_workflow_candidate_diff(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    candidate_tree: &str,
    expected_paths: &[String],
    allowed_ci_test_paths: &[String],
    retained_patch: &[u8],
    expected_patch_sha256: &str,
) -> Result<VerifiedWorkflowCandidate, Vec<WorkflowPolicyViolation>> {
    let mut violations = Vec::new();

    if !is_valid_oid(base) {
        violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "invalid base commit OID".to_owned(),
        });
    }
    if !is_valid_oid(candidate_tree) {
        violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "invalid candidate_tree OID".to_owned(),
        });
    }
    if !is_valid_sha256(expected_patch_sha256) {
        violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "invalid patch_sha256 digest".to_owned(),
        });
    }
    if validate_v2_paths(expected_paths).is_err() {
        violations.push(WorkflowPolicyViolation::PathScopeViolation {
            path: expected_paths.join(", "),
            reason: "expected paths list is invalid, unsorted, duplicate, or lacks a workflow file"
                .to_owned(),
        });
    }
    if retained_patch.is_empty() || retained_patch.len() > MAX_PATCH_BYTES {
        violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "retained patch is empty or exceeds 16 MiB".to_owned(),
        });
    } else if sha256_hex(retained_patch) != expected_patch_sha256 {
        violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "retained patch SHA-256 does not match expected patch_sha256".to_owned(),
        });
    }
    if !violations.is_empty() {
        return Err(violations);
    }

    // Reconstruct the tree from `base` + `retained_patch` in an isolated temporary index.
    let tmp = match tempfile::tempdir() {
        Ok(dir) => dir,
        Err(err) => {
            return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: format!("could not create temporary verification directory: {err}"),
            }]);
        }
    };
    let index_file = tmp.path().join("verify.index");
    let index_str = index_file.to_string_lossy().into_owned();
    let repo_str = repo.to_string_lossy().into_owned();

    if let Err(err) = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo_str.clone(),
                "read-tree".into(),
                base.into(),
            ],
        )
        .with_env("GIT_INDEX_FILE", index_str.clone())
        .with_timeout(Duration::from_secs(30)),
    )
    .await
    {
        return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: format!("failed to load base commit `{base}` into isolated index: {err}"),
        }]);
    }

    if let Err(err) = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo_str.clone(),
                "apply".into(),
                "--cached".into(),
                "--binary".into(),
                "--whitespace=nowarn".into(),
                "-".into(),
            ],
        )
        .with_env("GIT_INDEX_FILE", index_str.clone())
        .with_stdin(retained_patch.to_vec())
        .with_timeout(Duration::from_secs(60)),
    )
    .await
    {
        return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: format!("retained patch failed to apply cleanly to base `{base}`: {err}"),
        }]);
    }

    let rebuilt_tree = match run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec!["-C".into(), repo_str.clone(), "write-tree".into()],
        )
        .with_env("GIT_INDEX_FILE", index_str)
        .with_timeout(Duration::from_secs(30)),
    )
    .await
    .and_then(|out| out.stdout_utf8().map(|s| s.trim().to_owned()))
    {
        Ok(tree) => tree,
        Err(err) => {
            return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: format!("failed to compute candidate tree from retained patch: {err}"),
            }]);
        }
    };

    if rebuilt_tree != candidate_tree {
        return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: format!(
                "rebuilt tree `{rebuilt_tree}` does not match declared candidate_tree `{candidate_tree}`"
            ),
        }]);
    }

    // Complete diff-tree validation against `base` -> `candidate_tree`.
    let raw_diff = match run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo_str.clone(),
                "diff-tree".into(),
                "--no-renames".into(),
                "--raw".into(),
                "-r".into(),
                "-z".into(),
                base.into(),
                candidate_tree.into(),
            ],
        )
        .with_timeout(Duration::from_secs(30)),
    )
    .await
    {
        Ok(out) => out.stdout,
        Err(err) => {
            return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: format!("failed to diff base against candidate_tree: {err}"),
            }]);
        }
    };

    let allowed_ci_set: BTreeSet<&str> = allowed_ci_test_paths.iter().map(String::as_str).collect();
    let expected_set: BTreeSet<&str> = expected_paths.iter().map(String::as_str).collect();
    let mut actual_set: BTreeSet<String> = BTreeSet::new();
    let mut workflow_blobs: BTreeMap<String, String> = BTreeMap::new();

    let mut fields = raw_diff.split(|&b| b == 0).peekable();
    while let Some(header_bytes) = fields.next() {
        if header_bytes.is_empty() {
            continue;
        }
        let Ok(header) = std::str::from_utf8(header_bytes) else {
            violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: "non-UTF-8 diff-tree header".to_owned(),
            });
            continue;
        };
        let parts: Vec<&str> = header.trim_start_matches(':').split_whitespace().collect();
        if parts.len() != 5 {
            violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: format!("unexpected diff-tree header `{header}`"),
            });
            continue;
        }
        let Some(path_bytes) = fields.next() else {
            violations.push(WorkflowPolicyViolation::CandidateIntegrityMismatch {
                reason: "truncated diff-tree output".to_owned(),
            });
            break;
        };
        let Ok(path) = std::str::from_utf8(path_bytes) else {
            violations.push(WorkflowPolicyViolation::PathScopeViolation {
                path: "<non-utf8>".to_owned(),
                reason: "changed path is not valid UTF-8".to_owned(),
            });
            continue;
        };
        actual_set.insert(path.to_owned());

        let old_mode = GitFileMode::parse(parts[0]).ok();
        let new_mode = GitFileMode::parse(parts[1]).ok();
        let old_oid = parts[2];
        let new_oid = parts[3];
        let status = parts[4];

        if !expected_set.contains(path) {
            violations.push(WorkflowPolicyViolation::PathScopeViolation {
                path: path.to_owned(),
                reason: "changed path is outside owner-authorized proposal scope".to_owned(),
            });
            continue;
        }

        let is_wf = is_valid_workflow_path(path);
        if !is_wf && (!is_valid_ci_test_path(path) || !allowed_ci_set.contains(path)) {
            violations.push(WorkflowPolicyViolation::PathScopeViolation {
                path: path.to_owned(),
                reason: "non-workflow path is not in target allowed_ci_test_paths".to_owned(),
            });
            continue;
        }

        // Only regular 100644 file additions (`A`) or in-place modifications (`M`).
        let mode_ok = match status {
            "A" => {
                old_mode == Some(GitFileMode::Absent)
                    && new_mode == Some(GitFileMode::Regular)
                    && old_oid == "0".repeat(40)
            }
            "M" => {
                old_mode == Some(GitFileMode::Regular)
                    && new_mode == Some(GitFileMode::Regular)
                    && old_oid != new_oid
            }
            _ => false,
        };
        if !mode_ok {
            violations.push(WorkflowPolicyViolation::PathScopeViolation {
                path: path.to_owned(),
                reason: format!(
                    "only regular 100644 file addition or edit is permitted (got status `{status}`, modes `{}` -> `{}`)",
                    parts[0], parts[1]
                ),
            });
            continue;
        }

        if is_wf {
            workflow_blobs.insert(path.to_owned(), new_oid.to_owned());
        }
    }

    for expected_path in expected_paths {
        if !actual_set.contains(expected_path) {
            violations.push(WorkflowPolicyViolation::PathScopeViolation {
                path: expected_path.clone(),
                reason: "authorized path was not modified in candidate_tree".to_owned(),
            });
        }
    }

    // Check case collisions under `.github` and `.github/workflows`.
    if let Err(mut collision_violations) =
        check_workflow_case_collisions(runner, &repo_str, candidate_tree, &workflow_blobs).await
    {
        violations.append(&mut collision_violations);
    }

    // Read and policy-review every workflow blob in `candidate_tree`.
    for (wf_path, blob_oid) in &workflow_blobs {
        let size_out = run_checked(
            runner,
            CommandSpec::new(
                "git",
                vec![
                    "-C".into(),
                    repo_str.clone(),
                    "cat-file".into(),
                    "-s".into(),
                    blob_oid.clone(),
                ],
            )
            .with_timeout(Duration::from_secs(15)),
        )
        .await;
        let Ok(size_bytes) = size_out
            .and_then(|o| o.stdout_utf8())
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .ok_or(())
        else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: wf_path.clone(),
                reason: "could not determine workflow blob size".to_owned(),
            });
            continue;
        };
        if size_bytes == 0 || size_bytes > MAX_WORKFLOW_BYTES {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: wf_path.clone(),
                reason: format!("workflow blob size {size_bytes} is empty or exceeds 1 MiB"),
            });
            continue;
        }
        let blob = match run_checked(
            runner,
            CommandSpec::new(
                "git",
                vec![
                    "-C".into(),
                    repo_str.clone(),
                    "cat-file".into(),
                    "blob".into(),
                    blob_oid.clone(),
                ],
            )
            .with_max_stdout(MAX_WORKFLOW_BYTES)
            .with_timeout(Duration::from_secs(15)),
        )
        .await
        {
            Ok(out) => out.stdout,
            Err(err) => {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: wf_path.clone(),
                    reason: format!("could not read workflow blob: {err}"),
                });
                continue;
            }
        };
        if let Err(mut wf_violations) = review_workflow_yaml(wf_path, &blob) {
            violations.append(&mut wf_violations);
        }
    }

    if !violations.is_empty() {
        return Err(violations);
    }

    Ok(VerifiedWorkflowCandidate {
        base: base.to_owned(),
        candidate_tree: candidate_tree.to_owned(),
        patch_sha256: expected_patch_sha256.to_owned(),
        paths: expected_paths.to_vec(),
        workflow_paths: workflow_blobs.into_keys().collect(),
    })
}

async fn check_workflow_case_collisions(
    runner: &dyn CommandRunner,
    repo_str: &str,
    tree: &str,
    workflow_blobs: &BTreeMap<String, String>,
) -> Result<(), Vec<WorkflowPolicyViolation>> {
    let mut violations = Vec::new();

    let ls = |prefix: Option<&str>| {
        let mut args = vec![
            "-C".into(),
            repo_str.to_owned(),
            "ls-tree".into(),
            "-z".into(),
            "--name-only".into(),
            tree.to_owned(),
        ];
        if let Some(p) = prefix {
            args.push("--".into());
            args.push(p.to_owned());
        }
        CommandSpec::new("git", args).with_timeout(Duration::from_secs(15))
    };

    if let Ok(top) = run_checked(runner, ls(None)).await {
        for raw in top.stdout.split(|&b| b == 0).filter(|b| !b.is_empty()) {
            if raw.eq_ignore_ascii_case(b".github") && raw != b".github" {
                violations.push(WorkflowPolicyViolation::PathScopeViolation {
                    path: String::from_utf8_lossy(raw).into_owned(),
                    reason: "case-colliding `.github` directory".to_owned(),
                });
            }
        }
    }
    if let Ok(gh) = run_checked(runner, ls(Some(".github/"))).await {
        for raw in gh.stdout.split(|&b| b == 0).filter(|b| !b.is_empty()) {
            if raw.eq_ignore_ascii_case(b".github/workflows") && raw != b".github/workflows" {
                violations.push(WorkflowPolicyViolation::PathScopeViolation {
                    path: String::from_utf8_lossy(raw).into_owned(),
                    reason: "case-colliding `.github/workflows` directory".to_owned(),
                });
            }
        }
    }
    if let Ok(wf) = run_checked(runner, ls(Some(".github/workflows/"))).await {
        let entries: Vec<String> = wf
            .stdout
            .split(|&b| b == 0)
            .filter(|b| !b.is_empty())
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect();
        for target in workflow_blobs.keys() {
            for entry in &entries {
                if entry.eq_ignore_ascii_case(target) && entry != target {
                    violations.push(WorkflowPolicyViolation::PathScopeViolation {
                        path: entry.clone(),
                        reason: format!("case-colliding workflow filename with `{target}`"),
                    });
                }
            }
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

/// Fail-closed trusted policy review of a single `.github/workflows/*.y(a)ml` file.
///
/// Reviews:
/// - YAML structural safety (UTF-8, no NUL, <= 1 MiB, no tabs/anchors/aliases/merge keys/duplicate keys)
/// - Triggers (`pull_request`, `workflow_dispatch`, and strictly branch-pinned read-only `push` only;
///   blocks `pull_request_target`, `workflow_run`, `issue_comment`, unrestricted `push`, etc.)
/// - Cloud identity (`id-token: write`, AWS/GCP/Azure OIDC actions, `role-to-assume`, etc.)
/// - Runners (standard GitHub-hosted allowlist only; blocks `self-hosted` and dynamic expressions)
/// - Actions (strict 40-hex commit SHA pinning; blocks tags/branches/docker/local/privileged actions)
/// - Reusable workflows (blocks job-level `uses:`)
/// - Environments (blocks `environment:`)
/// - Permissions (requires explicit read-only permissions; blocks any `: write`, `write-all`, `read-all`)
/// - Secrets & script injection (blocks `${{ secrets.* }}` and untrusted PR/issue context interpolation)
pub fn review_workflow_yaml(path: &str, bytes: &[u8]) -> Result<(), Vec<WorkflowPolicyViolation>> {
    let mut violations = Vec::new();
    if bytes.is_empty() || bytes.len() > MAX_WORKFLOW_BYTES {
        return Err(vec![WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow file is empty or exceeds 1 MiB".to_owned(),
        }]);
    }
    if bytes.contains(&0) {
        return Err(vec![WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow file contains NUL byte".to_owned(),
        }]);
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Err(vec![WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow file is not valid UTF-8".to_owned(),
        }]);
    };

    // Raw text guards (catch secrets / OIDC / injection even inside multiline block scalars).
    let lower_text = text.to_ascii_lowercase();
    if lower_text.contains("actions_id_token_request_url")
        || lower_text.contains("actions_id_token_request_token")
    {
        violations.push(WorkflowPolicyViolation::CloudIdentity {
            path: path.to_owned(),
            detail: "references GitHub OIDC token request environment variables".to_owned(),
        });
    }
    if has_secrets_expression(&lower_text) {
        violations.push(WorkflowPolicyViolation::SecretOrInjection {
            path: path.to_owned(),
            detail: "workflow references `${{ secrets.* }}`".to_owned(),
        });
    }
    for expr in UNTRUSTED_CONTEXT_EXPRESSIONS {
        if has_expression_containing(&lower_text, expr) {
            violations.push(WorkflowPolicyViolation::SecretOrInjection {
                path: path.to_owned(),
                detail: format!("untrusted expression `${{{{ ... {expr} ... }}}}`"),
            });
        }
    }

    // Parse lines with strict YAML safety checks.
    let lines: Vec<&str> = text.lines().collect();
    let mut in_block_scalar_indent: Option<usize> = None;
    let mut doc_started = false;

    let mut has_fatal_syntax = false;
    for (idx, raw_line) in lines.iter().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if let Some(base_indent) = in_block_scalar_indent {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let indent = line.bytes().take_while(|&b| b == b' ').count();
            if indent > base_indent {
                continue;
            }
            in_block_scalar_indent = None;
        }
        if line.starts_with('\t') || line.trim_start_matches(' ').starts_with('\t') {
            has_fatal_syntax = true;
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("line {line_no}: tab indentation is forbidden"),
            });
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed == "---" {
            if doc_started {
                has_fatal_syntax = true;
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: format!("line {line_no}: multi-document YAML is forbidden"),
                });
            }
            doc_started = true;
            continue;
        }
        if trimmed == "..." {
            has_fatal_syntax = true;
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("line {line_no}: YAML document end marker is forbidden"),
            });
            continue;
        }
        doc_started = true;

        let code = strip_inline_comment(line);
        let code_trimmed = code.trim();
        if code_trimmed.starts_with("<<:") || contains_yaml_anchor_or_alias(code_trimmed) {
            has_fatal_syntax = true;
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!(
                    "line {line_no}: YAML anchors, aliases, and merge keys are forbidden"
                ),
            });
        }
        if ends_with_block_scalar(code_trimmed) {
            let indent = line.bytes().take_while(|&b| b == b' ').count();
            in_block_scalar_indent = Some(indent);
        }
    }

    if has_fatal_syntax {
        return Err(violations);
    }

    // Structural walk of top-level keys, triggers, permissions, jobs, runners, and steps.
    let mut top_keys: BTreeSet<String> = BTreeSet::new();
    let mut has_on = false;
    let mut has_jobs = false;
    let mut has_top_permissions = false;

    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i].strip_suffix('\r').unwrap_or(lines[i]);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed == "---" {
            i += 1;
            continue;
        }
        let indent = leading_spaces(line);
        if indent != 0 {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("line {}: unexpected indentation at top level", i + 1),
            });
            i += 1;
            continue;
        }
        let code = strip_inline_comment(line).trim();
        let Some((key, rest)) = split_yaml_kv(code) else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("line {}: expected top-level key: value", i + 1),
            });
            i += 1;
            continue;
        };
        let key_norm = unquote(key);
        if !top_keys.insert(key_norm.clone()) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("duplicate top-level key `{key_norm}`"),
            });
        }
        let block_end = find_block_end(&lines, i + 1, 0);
        match key_norm.as_str() {
            "name" | "run-name" | "concurrency" | "defaults" | "env" => {}
            "on" => {
                has_on = true;
                review_triggers(path, rest, &lines[i + 1..block_end], &mut violations);
            }
            "permissions" => {
                has_top_permissions = true;
                review_permissions(path, rest, &lines[i + 1..block_end], &mut violations);
            }
            "jobs" => {
                has_jobs = true;
                review_jobs(
                    path,
                    &lines[i + 1..block_end],
                    has_top_permissions,
                    &mut violations,
                );
            }
            other => {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: format!("unsupported top-level workflow key `{other}`"),
                });
            }
        }
        i = block_end;
    }

    if !has_on {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow missing `on:` trigger block".to_owned(),
        });
    }
    if !has_jobs {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow missing `jobs:` block".to_owned(),
        });
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

fn review_triggers(
    path: &str,
    inline_rest: &str,
    block_lines: &[&str],
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let rest = inline_rest.trim();
    if !rest.is_empty() {
        if rest.starts_with('[') && rest.ends_with(']') {
            let inner = &rest[1..rest.len() - 1];
            let items: Vec<String> = inner
                .split(',')
                .map(|s| unquote(s.trim()))
                .filter(|s| !s.is_empty())
                .collect();
            if items.is_empty() {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: "empty `on:` trigger list".to_owned(),
                });
                return;
            }
            for trigger in items {
                validate_trigger_name(path, &trigger, &[], violations);
            }
        } else {
            let trigger = unquote(rest);
            validate_trigger_name(path, &trigger, &[], violations);
        }
        return;
    }

    let Some(base_indent) = first_content_indent(block_lines) else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "empty `on:` trigger block".to_owned(),
        });
        return;
    };

    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut i = 0usize;
    while i < block_lines.len() {
        let line = block_lines[i].strip_suffix('\r').unwrap_or(block_lines[i]);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        let indent = leading_spaces(line);
        if indent != base_indent {
            i += 1;
            continue;
        }
        let code = strip_inline_comment(line).trim();
        if let Some(item) = code.strip_prefix("- ") {
            let trigger = unquote(item.trim());
            if !seen.insert(trigger.clone()) {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: format!("duplicate trigger `{trigger}`"),
                });
            }
            validate_trigger_name(path, &trigger, &[], violations);
            i += 1;
            continue;
        }
        let Some((k, _)) = split_yaml_kv(code) else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("invalid `on:` trigger entry `{code}`"),
            });
            i += 1;
            continue;
        };
        let trigger = unquote(k);
        if !seen.insert(trigger.clone()) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("duplicate trigger `{trigger}`"),
            });
        }
        let end = find_block_end(block_lines, i + 1, base_indent);
        validate_trigger_name(path, &trigger, &block_lines[i + 1..end], violations);
        i = end;
    }
}

fn validate_trigger_name(
    path: &str,
    trigger: &str,
    sub_lines: &[&str],
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    match trigger {
        "pull_request" | "workflow_dispatch" => {}
        "push" => {
            // Block unrestricted `push:` (e.g. `on: push` or `push:` without explicit
            // non-wildcard `branches:`) so pushing a draft branch or tag cannot execute
            // unsafe push workflows before human review.
            let mut has_branches = false;
            let mut has_forbidden_push_filter = false;
            for raw in sub_lines {
                let code = strip_inline_comment(raw).trim();
                if code.is_empty() {
                    continue;
                }
                if let Some((k, v)) = split_yaml_kv(code) {
                    let key = unquote(k);
                    if matches!(key.as_str(), "tags" | "tags-ignore" | "branches-ignore") {
                        has_forbidden_push_filter = true;
                    }
                    if key == "branches" {
                        has_branches = true;
                        if v.contains('*') || v.contains('?') {
                            has_forbidden_push_filter = true;
                        }
                    }
                } else if let Some(item) = code.strip_prefix("- ") {
                    let val = unquote(item.trim());
                    if val.contains('*') || val.contains('?') {
                        has_forbidden_push_filter = true;
                    }
                }
            }
            if !has_branches || has_forbidden_push_filter {
                violations.push(WorkflowPolicyViolation::UnsafeTrigger {
                    path: path.to_owned(),
                    trigger: "push".to_owned(),
                    reason: "unrestricted or wildcard `push` trigger is blocked before publication; pin explicit non-wildcard `branches:`".to_owned(),
                });
            }
        }
        "pull_request_target"
        | "workflow_run"
        | "issue_comment"
        | "discussion"
        | "discussion_comment"
        | "repository_dispatch"
        | "release"
        | "deployment"
        | "deployment_status"
        | "fork"
        | "merge_group" => {
            violations.push(WorkflowPolicyViolation::UnsafeTrigger {
                path: path.to_owned(),
                trigger: trigger.to_owned(),
                reason: "privileged or unsafe event trigger is forbidden in workflow proposals"
                    .to_owned(),
            });
        }
        other => {
            violations.push(WorkflowPolicyViolation::UnsafeTrigger {
                path: path.to_owned(),
                trigger: other.to_owned(),
                reason: "trigger is outside the safe workflow proposal allowlist".to_owned(),
            });
        }
    }
}

fn review_permissions(
    path: &str,
    inline_rest: &str,
    block_lines: &[&str],
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let rest = inline_rest.trim();
    if !rest.is_empty() {
        let val = unquote(rest);
        if val == "{}" {
            return;
        }
        violations.push(WorkflowPolicyViolation::UnsafePermissions {
            path: path.to_owned(),
            detail: format!(
                "shorthand `permissions: {val}` is forbidden; declare explicit read-only scopes or `{{}}`"
            ),
        });
        return;
    }

    let Some(base_indent) = first_content_indent(block_lines) else {
        violations.push(WorkflowPolicyViolation::UnsafePermissions {
            path: path.to_owned(),
            detail: "empty `permissions:` block".to_owned(),
        });
        return;
    };

    let mut seen: BTreeSet<String> = BTreeSet::new();
    for raw in block_lines {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if leading_spaces(line) != base_indent {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: "invalid indentation inside `permissions:` block".to_owned(),
            });
            continue;
        }
        let code = strip_inline_comment(line).trim();
        let Some((k, v)) = split_yaml_kv(code) else {
            violations.push(WorkflowPolicyViolation::UnsafePermissions {
                path: path.to_owned(),
                detail: format!("invalid permissions entry `{code}`"),
            });
            continue;
        };
        let scope = unquote(k);
        let level = unquote(v.trim());
        if !seen.insert(scope.clone()) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("duplicate permission scope `{scope}`"),
            });
        }
        if scope == "id-token" && level != "none" {
            violations.push(WorkflowPolicyViolation::CloudIdentity {
                path: path.to_owned(),
                detail: format!("`id-token: {level}` permission is forbidden"),
            });
            continue;
        }
        match level.as_str() {
            "none" => {}
            "read" if ALLOWED_READ_SCOPES.contains(&scope.as_str()) => {}
            _ => {
                violations.push(WorkflowPolicyViolation::UnsafePermissions {
                    path: path.to_owned(),
                    detail: format!("permission `{scope}: {level}` is not allowed"),
                });
            }
        }
    }
}

fn review_jobs(
    path: &str,
    block_lines: &[&str],
    has_top_permissions: bool,
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let Some(job_indent) = first_content_indent(block_lines) else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "empty `jobs:` block".to_owned(),
        });
        return;
    };

    let mut seen_jobs: BTreeSet<String> = BTreeSet::new();
    let mut i = 0usize;
    while i < block_lines.len() {
        let line = block_lines[i].strip_suffix('\r').unwrap_or(block_lines[i]);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        if leading_spaces(line) != job_indent {
            i += 1;
            continue;
        }
        let code = strip_inline_comment(line).trim();
        let Some((job_id, _)) = split_yaml_kv(code) else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("invalid job definition `{code}`"),
            });
            i += 1;
            continue;
        };
        let job_name = unquote(job_id);
        if !seen_jobs.insert(job_name.clone()) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("duplicate job `{job_name}`"),
            });
        }
        let end = find_block_end(block_lines, i + 1, job_indent);
        review_single_job(
            path,
            &job_name,
            &block_lines[i + 1..end],
            has_top_permissions,
            violations,
        );
        i = end;
    }
}

fn review_single_job(
    path: &str,
    job_name: &str,
    job_lines: &[&str],
    has_top_permissions: bool,
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let Some(prop_indent) = first_content_indent(job_lines) else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: format!("job `{job_name}` is empty"),
        });
        return;
    };

    let mut seen_props: BTreeSet<String> = BTreeSet::new();
    let mut has_job_permissions = false;
    let mut has_runs_on = false;
    let mut has_uses = false;

    let mut i = 0usize;
    while i < job_lines.len() {
        let line = job_lines[i].strip_suffix('\r').unwrap_or(job_lines[i]);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        if leading_spaces(line) != prop_indent {
            i += 1;
            continue;
        }
        let code = strip_inline_comment(line).trim();
        let Some((k, rest)) = split_yaml_kv(code) else {
            i += 1;
            continue;
        };
        let key = unquote(k);
        if !seen_props.insert(key.clone()) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("duplicate key `{key}` in job `{job_name}`"),
            });
        }
        let end = find_block_end(job_lines, i + 1, prop_indent);
        match key.as_str() {
            "uses" => {
                has_uses = true;
                violations.push(WorkflowPolicyViolation::ReusableWorkflow {
                    path: path.to_owned(),
                    reference: unquote(rest.trim()),
                });
            }
            "environment" => {
                let env_name = if rest.trim().is_empty() {
                    job_name.to_owned()
                } else {
                    unquote(rest.trim())
                };
                violations.push(WorkflowPolicyViolation::DeploymentEnvironment {
                    path: path.to_owned(),
                    environment: env_name,
                });
            }
            "secrets" => {
                violations.push(WorkflowPolicyViolation::SecretOrInjection {
                    path: path.to_owned(),
                    detail: format!("job `{job_name}` declares `secrets:`"),
                });
            }
            "permissions" => {
                has_job_permissions = true;
                review_permissions(path, rest, &job_lines[i + 1..end], violations);
            }
            "runs-on" => {
                has_runs_on = true;
                review_runs_on(path, rest, &job_lines[i + 1..end], violations);
            }
            "container" | "services" => {
                for sub in &job_lines[i + 1..end] {
                    if strip_inline_comment(sub).trim().starts_with("credentials:") {
                        violations.push(WorkflowPolicyViolation::SecretOrInjection {
                            path: path.to_owned(),
                            detail: format!("job `{job_name}` `{key}` declares credentials"),
                        });
                    }
                }
            }
            "steps" => {
                review_steps(path, &job_lines[i + 1..end], violations);
            }
            _ => {}
        }
        i = end;
    }

    if !has_top_permissions && !has_job_permissions {
        violations.push(WorkflowPolicyViolation::UnsafePermissions {
            path: path.to_owned(),
            detail: format!("job `{job_name}` has no explicit read-only `permissions:` block"),
        });
    }
    if !has_runs_on && !has_uses {
        violations.push(WorkflowPolicyViolation::UnsafeRunner {
            path: path.to_owned(),
            runner: format!("<missing runs-on in job `{job_name}`>"),
        });
    }
}

fn review_runs_on(
    path: &str,
    inline_rest: &str,
    block_lines: &[&str],
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let rest = inline_rest.trim();
    if !rest.is_empty() {
        if rest.starts_with('[') && rest.ends_with(']') {
            let inner = &rest[1..rest.len() - 1];
            let labels: Vec<String> = inner
                .split(',')
                .map(|s| unquote(s.trim()))
                .filter(|s| !s.is_empty())
                .collect();
            if labels.len() != 1 || !ALLOWED_RUNNERS.contains(&labels[0].as_str()) {
                violations.push(WorkflowPolicyViolation::UnsafeRunner {
                    path: path.to_owned(),
                    runner: rest.to_owned(),
                });
            }
        } else {
            let label = unquote(rest);
            if !ALLOWED_RUNNERS.contains(&label.as_str()) {
                violations.push(WorkflowPolicyViolation::UnsafeRunner {
                    path: path.to_owned(),
                    runner: label,
                });
            }
        }
        return;
    }

    let mut labels = Vec::new();
    for raw in block_lines {
        let code = strip_inline_comment(raw).trim();
        if code.is_empty() {
            continue;
        }
        if let Some(item) = code.strip_prefix("- ") {
            labels.push(unquote(item.trim()));
        } else {
            // Mapping form (`group:`, `labels:`) is disallowed.
            violations.push(WorkflowPolicyViolation::UnsafeRunner {
                path: path.to_owned(),
                runner: code.to_owned(),
            });
            return;
        }
    }
    if labels.len() != 1 || !ALLOWED_RUNNERS.contains(&labels[0].as_str()) {
        violations.push(WorkflowPolicyViolation::UnsafeRunner {
            path: path.to_owned(),
            runner: labels.join(", "),
        });
    }
}

fn review_steps(path: &str, step_lines: &[&str], violations: &mut Vec<WorkflowPolicyViolation>) {
    let mut in_block_scalar_indent: Option<usize> = None;
    for raw in step_lines {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let indent = leading_spaces(line);
        if let Some(base) = in_block_scalar_indent {
            if line.trim().is_empty() || indent > base {
                continue;
            }
            in_block_scalar_indent = None;
        }
        let code = strip_inline_comment(line).trim();
        if code.is_empty() {
            continue;
        }
        let normalized = code.strip_prefix("- ").unwrap_or(code).trim();
        if ends_with_block_scalar(normalized) {
            in_block_scalar_indent = Some(indent);
        }
        let Some((k, rest)) = split_yaml_kv(normalized) else {
            continue;
        };
        let key = unquote(k);
        let val = unquote(rest.trim());
        match key.as_str() {
            "uses" => review_action_uses(path, &val, violations),
            "role-to-assume"
            | "workload_identity_provider"
            | "service_account"
            | "aws-access-key-id"
            | "aws-secret-access-key" => {
                violations.push(WorkflowPolicyViolation::CloudIdentity {
                    path: path.to_owned(),
                    detail: format!("step input `{key}` references cloud identity credentials"),
                });
            }
            _ => {}
        }
    }
}

fn review_action_uses(path: &str, action: &str, violations: &mut Vec<WorkflowPolicyViolation>) {
    let lower = action.to_ascii_lowercase();
    if lower.starts_with("docker://") {
        violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
            path: path.to_owned(),
            action: action.to_owned(),
            reason: "docker:// actions are forbidden".to_owned(),
        });
        return;
    }
    if lower.starts_with("./") || lower.starts_with("../") {
        violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
            path: path.to_owned(),
            action: action.to_owned(),
            reason: "local repository actions are forbidden in workflow proposals".to_owned(),
        });
        return;
    }
    let Some((repo_ref, pin)) = action.split_once('@') else {
        violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
            path: path.to_owned(),
            action: action.to_owned(),
            reason: "action missing `@<40-hex-sha>` commit pin".to_owned(),
        });
        return;
    };
    let repo_lower = repo_ref.to_ascii_lowercase();
    for blocked in BLOCKED_CLOUD_IDENTITY_ACTIONS {
        if repo_lower == *blocked || repo_lower.starts_with(&format!("{blocked}/")) {
            violations.push(WorkflowPolicyViolation::CloudIdentity {
                path: path.to_owned(),
                detail: format!("cloud identity action `{action}` is forbidden"),
            });
            return;
        }
    }
    for blocked in BLOCKED_PRIVILEGED_ACTIONS {
        if repo_lower == *blocked || repo_lower.starts_with(&format!("{blocked}/")) {
            violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
                path: path.to_owned(),
                action: action.to_owned(),
                reason: "privileged or repository-mutating action is forbidden".to_owned(),
            });
            return;
        }
    }
    if !is_valid_oid(pin) {
        violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
            path: path.to_owned(),
            action: action.to_owned(),
            reason: "action must be pinned to a full 40-character lowercase hex commit SHA"
                .to_owned(),
        });
    }
    let parts: Vec<&str> = repo_ref.split('/').collect();
    if parts.len() < 2
        || parts
            .iter()
            .any(|p| p.is_empty() || *p == "." || *p == "..")
    {
        violations.push(WorkflowPolicyViolation::UnpinnedOrPrivilegedAction {
            path: path.to_owned(),
            action: action.to_owned(),
            reason: "malformed action reference".to_owned(),
        });
    }
}

fn leading_spaces(line: &str) -> usize {
    line.bytes().take_while(|&b| b == b' ').count()
}

fn first_content_indent(lines: &[&str]) -> Option<usize> {
    for raw in lines {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        return Some(leading_spaces(line));
    }
    None
}

fn find_block_end(lines: &[&str], start: usize, parent_indent: usize) -> usize {
    let mut i = start;
    while i < lines.len() {
        let line = lines[i].strip_suffix('\r').unwrap_or(lines[i]);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        if leading_spaces(line) <= parent_indent {
            break;
        }
        i += 1;
    }
    i
}

fn strip_inline_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = line.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single
                && !in_double
                && (idx == 0 || bytes[idx - 1].is_ascii_whitespace()) =>
            {
                return &line[..idx];
            }
            _ => {}
        }
    }
    line
}

fn split_yaml_kv(code: &str) -> Option<(&str, &str)> {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = code.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b':' if !in_single
                && !in_double
                && (idx + 1 == bytes.len() || bytes[idx + 1].is_ascii_whitespace()) =>
            {
                let key = code[..idx].trim();
                let rest = code[idx + 1..].trim();
                if key.is_empty() {
                    return None;
                }
                return Some((key, rest));
            }
            _ => {}
        }
    }
    None
}

fn unquote(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        trimmed[1..trimmed.len() - 1].to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn ends_with_block_scalar(code: &str) -> bool {
    let Some((_, rest)) = split_yaml_kv(code.strip_prefix("- ").unwrap_or(code).trim()) else {
        return false;
    };
    matches!(rest, "|" | "|-" | "|+" | ">" | ">-" | ">+")
}

fn contains_yaml_anchor_or_alias(code: &str) -> bool {
    let Some((_, rest)) = split_yaml_kv(code.strip_prefix("- ").unwrap_or(code).trim()) else {
        return false;
    };
    let v = rest.trim();
    (v.starts_with('&') || v.starts_with('*'))
        && v.len() > 1
        && v.as_bytes()[1].is_ascii_alphanumeric()
}

fn has_secrets_expression(lower_text: &str) -> bool {
    let mut rest = lower_text;
    while let Some(start) = rest.find("${{") {
        let after = &rest[start + 3..];
        let Some(end) = after.find("}}") else {
            return true; // Unclosed expression: fail closed.
        };
        let expr = &after[..end];
        if expr.contains("secrets.") || expr.contains("secrets[") {
            return true;
        }
        rest = &after[end + 2..];
    }
    false
}

fn has_expression_containing(lower_text: &str, needle: &str) -> bool {
    let mut rest = lower_text;
    while let Some(start) = rest.find("${{") {
        let after = &rest[start + 3..];
        let Some(end) = after.find("}}") else {
            return true;
        };
        let expr = &after[..end];
        if expr.contains(needle) {
            return true;
        }
        rest = &after[end + 2..];
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAFE_WORKFLOW: &str = r#"name: CI Check
on:
  pull_request:
    branches:
      - main
  workflow_dispatch:

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - name: Run tests
        run: cargo test --locked --workspace
"#;

    #[test]
    fn safe_workflow_passes_policy_review() {
        assert_eq!(
            review_workflow_yaml(".github/workflows/ci.yml", SAFE_WORKFLOW.as_bytes()),
            Ok(())
        );
    }

    #[test]
    fn blocks_unsafe_triggers_and_unrestricted_push() {
        for bad_trigger in [
            "on: pull_request_target\npermissions:\n  contents: read\njobs:\n  t:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
            "on: workflow_run\npermissions:\n  contents: read\njobs:\n  t:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
            "on: issue_comment\npermissions:\n  contents: read\njobs:\n  t:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
            "on: push\npermissions:\n  contents: read\njobs:\n  t:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
            "on:\n  push:\n    branches:\n      - '**'\npermissions:\n  contents: read\njobs:\n  t:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
        ] {
            let errs = review_workflow_yaml(".github/workflows/bad.yml", bad_trigger.as_bytes())
                .expect_err("must reject unsafe trigger");
            assert!(
                errs.iter()
                    .any(|e| matches!(e, WorkflowPolicyViolation::UnsafeTrigger { .. })),
                "expected UnsafeTrigger, got {errs:?}"
            );
        }
    }

    #[test]
    fn blocks_cloud_identity_self_hosted_unpinned_reusable_env_write_perms_and_secrets() {
        // Cloud identity: id-token: write + aws OIDC action
        let oidc = SAFE_WORKFLOW.replace("contents: read", "contents: read\n  id-token: write");
        let errs = review_workflow_yaml(".github/workflows/oidc.yml", oidc.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::CloudIdentity { .. })));

        let aws = SAFE_WORKFLOW.replace(
            "actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683",
            "aws-actions/configure-aws-credentials@e3dd6a429d7300a6a4c196c26e071d42e0343502",
        );
        let errs = review_workflow_yaml(".github/workflows/aws.yml", aws.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::CloudIdentity { .. })));

        // Self-hosted runner
        let sh = SAFE_WORKFLOW.replace("ubuntu-latest", "self-hosted");
        let errs = review_workflow_yaml(".github/workflows/sh.yml", sh.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::UnsafeRunner { .. })));

        // Unpinned action (@v4)
        let unpinned = SAFE_WORKFLOW.replace(
            "actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683",
            "actions/checkout@v4",
        );
        let errs = review_workflow_yaml(".github/workflows/unpinned.yml", unpinned.as_bytes())
            .unwrap_err();
        assert!(errs.iter().any(|e| matches!(
            e,
            WorkflowPolicyViolation::UnpinnedOrPrivilegedAction { .. }
        )));

        // Privileged action (even if SHA-pinned)
        let priv_act = SAFE_WORKFLOW.replace(
            "actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683",
            "actions/github-script@60a0d83039c74a4aee543508d2ffcb1c3799cdea",
        );
        let errs =
            review_workflow_yaml(".github/workflows/priv.yml", priv_act.as_bytes()).unwrap_err();
        assert!(errs.iter().any(|e| matches!(
            e,
            WorkflowPolicyViolation::UnpinnedOrPrivilegedAction { .. }
        )));

        // Reusable workflow
        let reusable = r#"name: Reuse
on:
  pull_request:
permissions:
  contents: read
jobs:
  call:
    uses: org/repo/.github/workflows/reusable.yml@11bd71901bbe5b1630ceea73d27597364c9af683
"#;
        let errs =
            review_workflow_yaml(".github/workflows/reuse.yml", reusable.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::ReusableWorkflow { .. })));

        // Deployment environment
        let env_wf = SAFE_WORKFLOW.replace(
            "runs-on: ubuntu-latest",
            "runs-on: ubuntu-latest\n    environment: production",
        );
        let errs =
            review_workflow_yaml(".github/workflows/env.yml", env_wf.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::DeploymentEnvironment { .. })));

        // Write permissions
        let write_perm = SAFE_WORKFLOW.replace("contents: read", "contents: write");
        let errs =
            review_workflow_yaml(".github/workflows/w.yml", write_perm.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::UnsafePermissions { .. })));

        // Secrets & PR title injection
        let secret_wf = SAFE_WORKFLOW.replace(
            "cargo test --locked --workspace",
            "echo ${{ secrets.DEPLOY_KEY }}",
        );
        let errs =
            review_workflow_yaml(".github/workflows/sec.yml", secret_wf.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::SecretOrInjection { .. })));

        let inject_wf = SAFE_WORKFLOW.replace(
            "cargo test --locked --workspace",
            "echo ${{ github.event.pull_request.title }}",
        );
        let errs =
            review_workflow_yaml(".github/workflows/inj.yml", inject_wf.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::SecretOrInjection { .. })));
    }
}
