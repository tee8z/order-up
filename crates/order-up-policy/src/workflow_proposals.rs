//! Independent complete diff validation and fail-closed structural YAML policy
//! review for owner-authorized workflow draft proposals.
//!
//! Never executes repository code. Inspects Git tree/blob objects directly,
//! parses workflow YAML structurally with `yaml-rust2`, and fails closed on
//! malformed or unsupported YAML syntax (anchors, aliases, merge keys,
//! duplicate mapping keys, tabs, multi-document streams), unsafe triggers,
//! cloud identity, non-allowlisted runners, unpinned or privileged actions,
//! reusable workflows, deployment environments, write permissions, secrets,
//! script injection, or path drift.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use yaml_rust2::parser::{Event as YamlEvent, MarkedEventReceiver, Parser as YamlParser};
use yaml_rust2::scanner::Marker;
use yaml_rust2::{Yaml, YamlLoader};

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

/// Allowed top-level workflow keys.
const ALLOWED_TOP_LEVEL_KEYS: &[&str] = &[
    "name",
    "run-name",
    "on",
    "permissions",
    "env",
    "defaults",
    "concurrency",
    "jobs",
];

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

/// Untrusted GitHub context expressions forbidden in workflow expressions.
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
    /// Returns true if this violation is a publication-policy denial on a
    /// structurally valid, properly scoped, integrity-verified candidate
    /// (as opposed to an integrity, path-scope, mode, or malformed-YAML failure).
    pub const fn is_publication_policy_denial(&self) -> bool {
        matches!(
            self,
            Self::UnsafeTrigger { .. }
                | Self::CloudIdentity { .. }
                | Self::UnsafeRunner { .. }
                | Self::UnpinnedOrPrivilegedAction { .. }
                | Self::ReusableWorkflow { .. }
                | Self::DeploymentEnvironment { .. }
                | Self::UnsafePermissions { .. }
                | Self::SecretOrInjection { .. }
        )
    }

    pub fn path(&self) -> Option<&str> {
        match self {
            Self::MalformedWorkflow { path, .. }
            | Self::UnsafeTrigger { path, .. }
            | Self::CloudIdentity { path, .. }
            | Self::UnsafeRunner { path, .. }
            | Self::UnpinnedOrPrivilegedAction { path, .. }
            | Self::ReusableWorkflow { path, .. }
            | Self::DeploymentEnvironment { path, .. }
            | Self::UnsafePermissions { path, .. }
            | Self::SecretOrInjection { path, .. }
            | Self::PathScopeViolation { path, .. } => Some(path.as_str()),
            Self::CandidateIntegrityMismatch { .. } => None,
        }
    }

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

/// Linear non-`Clone` proof issued exclusively by [`validate_review_only_workflow_candidate_diff`]
/// after complete diff validation, path scope verification, and full structural YAML
/// validation ALL pass, AND independent policy review confirms publication-policy
/// denial matching `expected_denied_paths`. Permanently ineligible for publication;
/// eligible solely for restricted owner review.
#[derive(Debug)]
pub struct VerifiedReviewOnlyWorkflowCandidate {
    base: String,
    candidate_tree: String,
    patch_sha256: String,
    paths: Vec<String>,
    denied_workflow_paths: Vec<String>,
}

impl VerifiedReviewOnlyWorkflowCandidate {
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

    pub fn denied_workflow_paths(&self) -> &[String] {
        &self.denied_workflow_paths
    }
}

/// Independent complete diff validation, full structural YAML validation, and
/// publication-policy review for a deny-only `status = "review_only"` candidate.
///
/// Fails closed if:
/// - Any integrity, patch-apply, tree, path-scope, mode, case-collision, or
///   structural YAML (`MalformedWorkflow`) violation occurs.
/// - Independent policy review unexpectedly passes with zero policy violations
///   (status mismatch; never upgrades `review_only` to publishable).
/// - The set of independently policy-denied workflow paths does not match
///   `expected_denied_paths` from private metadata.
#[allow(clippy::too_many_arguments)]
pub async fn validate_review_only_workflow_candidate_diff(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    candidate_tree: &str,
    expected_paths: &[String],
    allowed_ci_test_paths: &[String],
    retained_patch: &[u8],
    expected_patch_sha256: &str,
    expected_denied_paths: &[String],
) -> Result<VerifiedReviewOnlyWorkflowCandidate, Vec<WorkflowPolicyViolation>> {
    match validate_workflow_candidate_diff(
        runner,
        repo,
        base,
        candidate_tree,
        expected_paths,
        allowed_ci_test_paths,
        retained_patch,
        expected_patch_sha256,
    )
    .await
    {
        Ok(_) => Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
            reason: "review_only candidate passed independent publication policy review (status mismatch; fail closed)"
                .to_owned(),
        }]),
        Err(violations) => {
            if violations.is_empty()
                || violations
                    .iter()
                    .any(|v| !v.is_publication_policy_denial())
            {
                return Err(violations);
            }
            let denied_set: BTreeSet<String> = violations
                .iter()
                .filter_map(|v| v.path().map(ToOwned::to_owned))
                .collect();
            let expected_set: BTreeSet<String> =
                expected_denied_paths.iter().cloned().collect();
            if denied_set.is_empty() || denied_set != expected_set {
                return Err(vec![WorkflowPolicyViolation::CandidateIntegrityMismatch {
                    reason: "review_only denied workflow paths did not match independent policy review"
                        .to_owned(),
                }]);
            }
            Ok(VerifiedReviewOnlyWorkflowCandidate {
                base: base.to_owned(),
                candidate_tree: candidate_tree.to_owned(),
                patch_sha256: expected_patch_sha256.to_owned(),
                paths: expected_paths.to_vec(),
                denied_workflow_paths: denied_set.into_iter().collect(),
            })
        }
    }
}

/// Performs independent complete diff validation and trusted policy review for
/// a workflow proposal candidate against `base` in `repo`.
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

    if let Err(mut collision_violations) =
        check_workflow_case_collisions(runner, &repo_str, candidate_tree, &workflow_blobs).await
    {
        violations.append(&mut collision_violations);
    }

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

/// Event-level YAML structural guard rejecting anchors, aliases, merge keys,
/// multi-document streams, duplicate mapping keys, and non-scalar mapping keys.
struct StrictYamlSyntaxGuard {
    path: String,
    documents: usize,
    /// Stack of containers; `Some((expecting_key, seen_keys))` for mappings, `None` for sequences.
    containers: Vec<Option<(bool, BTreeSet<String>)>>,
    violations: Vec<WorkflowPolicyViolation>,
}

impl StrictYamlSyntaxGuard {
    fn new(path: &str) -> Self {
        Self {
            path: path.to_owned(),
            documents: 0,
            containers: Vec::new(),
            violations: Vec::new(),
        }
    }

    fn record(&mut self, reason: String) {
        self.violations
            .push(WorkflowPolicyViolation::MalformedWorkflow {
                path: self.path.clone(),
                reason,
            });
    }

    fn on_value_start(&mut self, is_scalar_key: Option<&str>, marker: Marker) {
        let mut err_msg = None;
        if let Some(Some((expecting_key, seen))) = self.containers.last_mut() {
            if *expecting_key {
                match is_scalar_key {
                    Some(k) => {
                        if k == "<<" {
                            err_msg = Some(format!(
                                "line {}: YAML merge key `<<` is forbidden",
                                marker.line()
                            ));
                        } else if !seen.insert(k.to_owned()) {
                            err_msg = Some(format!(
                                "line {}: duplicate YAML mapping key `{k}`",
                                marker.line()
                            ));
                        }
                    }
                    None => {
                        err_msg = Some(format!(
                            "line {}: non-scalar YAML mapping key is forbidden",
                            marker.line()
                        ));
                    }
                }
                *expecting_key = false;
            } else {
                *expecting_key = true;
            }
        }
        if let Some(msg) = err_msg {
            self.record(msg);
        }
    }
}

impl MarkedEventReceiver for StrictYamlSyntaxGuard {
    fn on_event(&mut self, ev: YamlEvent, mark: Marker) {
        match ev {
            YamlEvent::DocumentStart => {
                self.documents += 1;
                if self.documents > 1 {
                    self.record(format!(
                        "line {}: multi-document YAML is forbidden",
                        mark.line()
                    ));
                }
            }
            YamlEvent::Alias(_) => {
                self.record(format!("line {}: YAML aliases are forbidden", mark.line()));
                self.on_value_start(None, mark);
            }
            YamlEvent::Scalar(val, _style, anchor_id, tag) => {
                if anchor_id != 0 {
                    self.record(format!("line {}: YAML anchors are forbidden", mark.line()));
                }
                if tag.is_some() {
                    self.record(format!(
                        "line {}: explicit YAML tags are forbidden",
                        mark.line()
                    ));
                }
                self.on_value_start(Some(&val), mark);
            }
            YamlEvent::SequenceStart(anchor_id, tag) => {
                if anchor_id != 0 {
                    self.record(format!("line {}: YAML anchors are forbidden", mark.line()));
                }
                if tag.is_some() {
                    self.record(format!(
                        "line {}: explicit YAML tags are forbidden",
                        mark.line()
                    ));
                }
                self.on_value_start(None, mark);
                self.containers.push(None);
            }
            YamlEvent::SequenceEnd => {
                self.containers.pop();
            }
            YamlEvent::MappingStart(anchor_id, tag) => {
                if anchor_id != 0 {
                    self.record(format!("line {}: YAML anchors are forbidden", mark.line()));
                }
                if tag.is_some() {
                    self.record(format!(
                        "line {}: explicit YAML tags are forbidden",
                        mark.line()
                    ));
                }
                self.on_value_start(None, mark);
                self.containers.push(Some((true, BTreeSet::new())));
            }
            YamlEvent::MappingEnd => {
                self.containers.pop();
            }
            YamlEvent::StreamStart
            | YamlEvent::StreamEnd
            | YamlEvent::DocumentEnd
            | YamlEvent::Nothing => {}
        }
    }
}

/// Fail-closed structural YAML policy review of a single `.github/workflows/*.y(a)ml` file.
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

    // Event-level strict YAML syntax check (rejects anchors, aliases, merge keys,
    // tags, multi-doc streams, duplicate keys, and parse errors).
    let mut guard = StrictYamlSyntaxGuard::new(path);
    let mut parser = YamlParser::new_from_str(text);
    if let Err(err) = parser.load(&mut guard, true) {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: format!("YAML parse error: {err}"),
        });
        return Err(violations);
    }
    violations.append(&mut guard.violations);

    // Structural AST load via `yaml-rust2`.
    let docs = match YamlLoader::load_from_str(text) {
        Ok(docs) => docs,
        Err(err) => {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("YAML AST error: {err}"),
            });
            return Err(violations);
        }
    };
    if docs.len() != 1 {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: format!("expected exactly 1 YAML document, found {}", docs.len()),
        });
        return Err(violations);
    }
    let Some(root) = docs[0].as_hash() else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "workflow root must be a YAML mapping".to_owned(),
        });
        return Err(violations);
    };

    let mut has_on = false;
    let mut has_jobs = false;
    let mut has_top_permissions = false;

    for (k, v) in root {
        let Some(key) = yaml_key_str(k) else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: "non-string top-level workflow key".to_owned(),
            });
            continue;
        };
        if !ALLOWED_TOP_LEVEL_KEYS.contains(&key) {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("unsupported top-level workflow key `{key}`"),
            });
            continue;
        }
        match key {
            "on" => {
                has_on = true;
                review_triggers_ast(path, v, &mut violations);
            }
            "permissions" => {
                has_top_permissions = true;
                review_permissions_ast(path, v, &mut violations);
            }
            "jobs" => {
                has_jobs = true;
                review_jobs_ast(path, v, has_top_permissions, &mut violations);
            }
            _ => {}
        }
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

fn yaml_key_str(y: &Yaml) -> Option<&str> {
    match y {
        Yaml::String(s) => Some(s.as_str()),
        // YAML 1.1 parsers may parse unquoted `on` as bool `true`; GitHub Actions
        // uses `on:` as a key. `yaml-rust2` parses `on` as String, so keep strict.
        _ => None,
    }
}

fn review_triggers_ast(path: &str, node: &Yaml, violations: &mut Vec<WorkflowPolicyViolation>) {
    match node {
        Yaml::String(s) => validate_trigger_ast(path, s, None, violations),
        Yaml::Array(arr) => {
            if arr.is_empty() {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: "empty `on:` trigger list".to_owned(),
                });
                return;
            }
            for item in arr {
                match item.as_str() {
                    Some(name) => validate_trigger_ast(path, name, None, violations),
                    None => violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                        path: path.to_owned(),
                        reason: "non-string trigger entry in `on:` list".to_owned(),
                    }),
                }
            }
        }
        Yaml::Hash(map) => {
            if map.is_empty() {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: "empty `on:` trigger mapping".to_owned(),
                });
                return;
            }
            for (k, v) in map {
                let Some(trigger) = yaml_key_str(k) else {
                    violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                        path: path.to_owned(),
                        reason: "non-string trigger key in `on:`".to_owned(),
                    });
                    continue;
                };
                validate_trigger_ast(path, trigger, Some(v), violations);
            }
        }
        _ => violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "`on:` must be a string, list, or mapping".to_owned(),
        }),
    }
}

fn validate_trigger_ast(
    path: &str,
    trigger: &str,
    config: Option<&Yaml>,
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    match trigger {
        "pull_request" | "workflow_dispatch" => {}
        "push" => {
            let mut has_branches = false;
            let mut has_forbidden = false;
            if let Some(Yaml::Hash(map)) = config {
                for (k, v) in map {
                    let Some(key) = yaml_key_str(k) else {
                        has_forbidden = true;
                        continue;
                    };
                    if matches!(key, "tags" | "tags-ignore" | "branches-ignore") {
                        has_forbidden = true;
                    }
                    if key == "branches" {
                        if let Some(arr) = v.as_vec() {
                            if !arr.is_empty() {
                                has_branches = true;
                            }
                            for item in arr {
                                match item.as_str() {
                                    Some(b) if !b.contains('*') && !b.contains('?') => {}
                                    _ => has_forbidden = true,
                                }
                            }
                        } else {
                            has_forbidden = true;
                        }
                    }
                }
            }
            if !has_branches || has_forbidden {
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

fn review_permissions_ast(path: &str, node: &Yaml, violations: &mut Vec<WorkflowPolicyViolation>) {
    match node {
        Yaml::Hash(map) => {
            for (k, v) in map {
                let (Some(scope), Some(level)) = (yaml_key_str(k), v.as_str()) else {
                    violations.push(WorkflowPolicyViolation::UnsafePermissions {
                        path: path.to_owned(),
                        detail: "permissions entries must be string scope: level pairs".to_owned(),
                    });
                    continue;
                };
                if scope == "id-token" && level != "none" {
                    violations.push(WorkflowPolicyViolation::CloudIdentity {
                        path: path.to_owned(),
                        detail: format!("`id-token: {level}` permission is forbidden"),
                    });
                    continue;
                }
                match level {
                    "none" => {}
                    "read" if ALLOWED_READ_SCOPES.contains(&scope) => {}
                    _ => {
                        violations.push(WorkflowPolicyViolation::UnsafePermissions {
                            path: path.to_owned(),
                            detail: format!("permission `{scope}: {level}` is not allowed"),
                        });
                    }
                }
            }
        }
        Yaml::String(s) => {
            violations.push(WorkflowPolicyViolation::UnsafePermissions {
                path: path.to_owned(),
                detail: format!(
                    "shorthand `permissions: {s}` is forbidden; declare explicit read-only scopes or `{{}}`"
                ),
            });
        }
        _ => {
            violations.push(WorkflowPolicyViolation::UnsafePermissions {
                path: path.to_owned(),
                detail: "invalid `permissions:` value".to_owned(),
            });
        }
    }
}

fn review_jobs_ast(
    path: &str,
    node: &Yaml,
    has_top_permissions: bool,
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let Some(jobs) = node.as_hash() else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "`jobs:` must be a YAML mapping".to_owned(),
        });
        return;
    };
    if jobs.is_empty() {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: "empty `jobs:` block".to_owned(),
        });
        return;
    }

    for (job_key, job_val) in jobs {
        let Some(job_name) = yaml_key_str(job_key) else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: "non-string job ID".to_owned(),
            });
            continue;
        };
        let Some(job) = job_val.as_hash() else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("job `{job_name}` must be a YAML mapping"),
            });
            continue;
        };

        let mut has_job_permissions = false;
        let mut has_runs_on = false;
        let mut has_uses = false;

        for (pk, pv) in job {
            let Some(prop) = yaml_key_str(pk) else {
                violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                    path: path.to_owned(),
                    reason: format!("non-string key in job `{job_name}`"),
                });
                continue;
            };
            match prop {
                "uses" => {
                    has_uses = true;
                    violations.push(WorkflowPolicyViolation::ReusableWorkflow {
                        path: path.to_owned(),
                        reference: pv.as_str().unwrap_or("<non-string>").to_owned(),
                    });
                }
                "environment" => {
                    let env_name = pv
                        .as_str()
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| job_name.to_owned());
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
                    review_permissions_ast(path, pv, violations);
                }
                "runs-on" => {
                    has_runs_on = true;
                    review_runs_on_ast(path, pv, violations);
                }
                "container" | "services" if contains_credentials_key(pv) => {
                    violations.push(WorkflowPolicyViolation::SecretOrInjection {
                        path: path.to_owned(),
                        detail: format!("job `{job_name}` `{prop}` declares credentials"),
                    });
                }
                "steps" => review_steps_ast(path, job_name, pv, violations),
                _ => {}
            }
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
}

fn contains_credentials_key(node: &Yaml) -> bool {
    match node {
        Yaml::Hash(map) => map
            .iter()
            .any(|(k, v)| yaml_key_str(k) == Some("credentials") || contains_credentials_key(v)),
        Yaml::Array(arr) => arr.iter().any(contains_credentials_key),
        _ => false,
    }
}

fn review_runs_on_ast(path: &str, node: &Yaml, violations: &mut Vec<WorkflowPolicyViolation>) {
    match node {
        Yaml::String(label) => {
            if !ALLOWED_RUNNERS.contains(&label.as_str()) {
                violations.push(WorkflowPolicyViolation::UnsafeRunner {
                    path: path.to_owned(),
                    runner: label.clone(),
                });
            }
        }
        Yaml::Array(arr) => {
            let labels: Vec<&str> = arr.iter().filter_map(Yaml::as_str).collect();
            if labels.len() != 1 || arr.len() != 1 || !ALLOWED_RUNNERS.contains(&labels[0]) {
                violations.push(WorkflowPolicyViolation::UnsafeRunner {
                    path: path.to_owned(),
                    runner: format!("{labels:?}"),
                });
            }
        }
        _ => {
            violations.push(WorkflowPolicyViolation::UnsafeRunner {
                path: path.to_owned(),
                runner: "<non-standard runner object>".to_owned(),
            });
        }
    }
}

fn review_steps_ast(
    path: &str,
    job_name: &str,
    node: &Yaml,
    violations: &mut Vec<WorkflowPolicyViolation>,
) {
    let Some(steps) = node.as_vec() else {
        violations.push(WorkflowPolicyViolation::MalformedWorkflow {
            path: path.to_owned(),
            reason: format!("`steps:` in job `{job_name}` must be a YAML sequence"),
        });
        return;
    };
    for step in steps {
        let Some(map) = step.as_hash() else {
            violations.push(WorkflowPolicyViolation::MalformedWorkflow {
                path: path.to_owned(),
                reason: format!("step in job `{job_name}` must be a YAML mapping"),
            });
            continue;
        };
        for (sk, sv) in map {
            let Some(key) = yaml_key_str(sk) else {
                continue;
            };
            match key {
                "uses" => {
                    let action = sv.as_str().unwrap_or("<non-string>");
                    review_action_uses(path, action, violations);
                }
                "with" => {
                    if let Some(with_map) = sv.as_hash() {
                        for (wk, _) in with_map {
                            if let Some(wkey) = yaml_key_str(wk) {
                                if matches!(
                                    wkey,
                                    "role-to-assume"
                                        | "workload_identity_provider"
                                        | "service_account"
                                        | "aws-access-key-id"
                                        | "aws-secret-access-key"
                                ) {
                                    violations.push(WorkflowPolicyViolation::CloudIdentity {
                                        path: path.to_owned(),
                                        detail: format!(
                                            "step input `{wkey}` references cloud identity credentials"
                                        ),
                                    });
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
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

fn has_secrets_expression(lower_text: &str) -> bool {
    let mut rest = lower_text;
    while let Some(start) = rest.find("${{") {
        let after = &rest[start + 3..];
        let Some(end) = after.find("}}") else {
            return true;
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
    fn structural_yaml_rejects_anchors_aliases_merge_keys_duplicate_keys_and_multidoc() {
        let anchored = r#"name: Anchored
on: pull_request
permissions:
  contents: read
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - &checkout
        uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - *checkout
"#;
        let errs =
            review_workflow_yaml(".github/workflows/a.yml", anchored.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::MalformedWorkflow { .. })));

        let dup_keys = r#"name: Dup
on: pull_request
permissions:
  contents: read
  contents: read
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
"#;
        let errs =
            review_workflow_yaml(".github/workflows/d.yml", dup_keys.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::MalformedWorkflow { reason, .. } if reason.contains("duplicate"))));

        let multidoc = format!("{SAFE_WORKFLOW}\n---\nname: Second\n");
        let errs =
            review_workflow_yaml(".github/workflows/m.yml", multidoc.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::MalformedWorkflow { .. })));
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

        let sh = SAFE_WORKFLOW.replace("ubuntu-latest", "self-hosted");
        let errs = review_workflow_yaml(".github/workflows/sh.yml", sh.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::UnsafeRunner { .. })));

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

        let env_wf = SAFE_WORKFLOW.replace(
            "runs-on: ubuntu-latest",
            "runs-on: ubuntu-latest\n    environment: production",
        );
        let errs =
            review_workflow_yaml(".github/workflows/env.yml", env_wf.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::DeploymentEnvironment { .. })));

        let write_perm = SAFE_WORKFLOW.replace("contents: read", "contents: write");
        let errs =
            review_workflow_yaml(".github/workflows/w.yml", write_perm.as_bytes()).unwrap_err();
        assert!(errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::UnsafePermissions { .. })));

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

    #[test]
    fn representative_ghost_kitchen_ci_and_images_workflow_shapes() {
        // Proposable shape: read-only PR + main-branch push CI check with pinned SHA actions
        // and standard GitHub-hosted runner (no anchors, no secrets, no OIDC, no dynamic runners).
        let proposable_ci = r#"name: ghost-kitchen read-only check
on:
  push:
    branches:
      - main
  pull_request:
permissions:
  contents: read
jobs:
  checks:
    runs-on: ubuntu-24.04-arm
    permissions:
      contents: read
      pull-requests: read
    steps:
      - uses: actions/checkout@df4cb1c069e1874edd31b4311f1884172cec0e10
      - name: Run offline tests
        run: python3 voltage/images/buzz-agent/test-workflow-proposals.py
"#;
        assert_eq!(
            review_workflow_yaml(".github/workflows/gk-check.yml", proposable_ci.as_bytes()),
            Ok(())
        );

        // Blocked shape 1: Ghost Kitchen ci.yml uses YAML anchors (`&hermit`), dynamic runner
        // expression (`vars.GHOST_KITCHEN_RUST_TEST_RUNNER`), and sccache secrets.
        let gk_ci_shape = r#"name: ghost-kitchen CI
on:
  push:
    branches: [main]
  pull_request:
permissions:
  contents: read
jobs:
  lint:
    runs-on: ${{ vars.GHOST_KITCHEN_RUST_TEST_RUNNER || 'ubuntu-latest' }}
    steps:
      - &hermit
        uses: cashapp/activate-hermit@cea9af7913204a965fd488637a8d1811bba2e616
      - name: Build
        env:
          SCCACHE_WEBDAV_PASSWORD: ${{ secrets.SCCACHE_WEBDAV_PASSWORD }}
        run: cargo clippy --workspace
"#;
        let ci_errs = review_workflow_yaml(".github/workflows/ci.yml", gk_ci_shape.as_bytes())
            .expect_err("ci.yml with anchors, dynamic runner, and secrets must remain blocked");
        assert!(ci_errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::MalformedWorkflow { .. })));
        assert!(ci_errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::UnsafeRunner { .. })));
        assert!(ci_errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::SecretOrInjection { .. })));

        // Blocked shape 2: Ghost Kitchen images.yml uses cloud OIDC (`id-token: write`,
        // `aws-actions/configure-aws-credentials`) and repository secrets.
        let gk_images_shape = r#"name: Ghost Kitchen images
on:
  pull_request:
  workflow_dispatch:
permissions:
  contents: read
jobs:
  publish:
    runs-on: ubuntu-24.04-arm
    permissions:
      contents: read
      id-token: write
    steps:
      - uses: actions/checkout@df4cb1c069e1874edd31b4311f1884172cec0e10
      - uses: aws-actions/configure-aws-credentials@e3dd6a429d7300a6a4c196c26e071d42e0343502
        with:
          role-to-assume: ${{ secrets.STAGING_ECR_ROLE_ARN }}
"#;
        let img_errs =
            review_workflow_yaml(".github/workflows/images.yml", gk_images_shape.as_bytes())
                .expect_err("images.yml with OIDC and cloud secrets must remain blocked");
        assert!(img_errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::CloudIdentity { .. })));
        assert!(img_errs
            .iter()
            .any(|e| matches!(e, WorkflowPolicyViolation::SecretOrInjection { .. })));
    }
}
