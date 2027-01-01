use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::command::{run_checked, CommandRunner, CommandSpec};
use crate::error::{AdapterError, AdapterResult};

/// Non-blocking `flock(2)` guard mirroring `pipeline.py::mirror_lock`.
#[derive(Debug)]
pub struct MirrorLock {
    _file: File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorLockMode {
    Shared,
    Exclusive,
}

/// Maximum bytes of conflict hunk diff retained from a failed rebase before aborting.
const MAX_CONFLICT_DIFF_BYTES: usize = 8192;

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n... (truncated)", &s[..end])
}

/// Result of attempting a clean rebase onto an updated base branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebaseOutcome {
    Clean {
        new_head: String,
    },
    Conflict {
        detail: String,
        conflicting_files: Vec<String>,
        conflict_diff: String,
    },
}

/// A verified candidate can be squash-merged under a different commit SHA.
#[derive(Debug)]
pub struct VerifiedPrTree {
    pub number: u64,
    pub base: String,
    pub tree: String,
}

/// First-parent target history used to attribute post-review failures.
#[derive(Debug)]
pub struct ReviewCommit {
    pub sha: String,
    pub tree: String,
    pub reverts: Option<String>,
    pub subject: String,
}

impl ReviewCommit {
    pub fn matches_pr(&self, number: u64) -> bool {
        is_pr_subject(&self.subject, number)
    }
}

fn is_pr_subject(subject: &str, pr: u64) -> bool {
    subject.ends_with(&format!("(#{pr})"))
        || subject.starts_with(&format!("Merge pull request #{pr} "))
}

/// Parameters for [`GitOps::rebase_onto`].
#[derive(Debug, Clone, Copy)]
pub struct RebaseRequest<'a> {
    pub onto: &'a str,
    pub upstream_base: &'a str,
    pub head: &'a str,
    pub sign: bool,
    pub signing_key: Option<&'a Path>,
    pub signoff: bool,
}

impl MirrorLock {
    /// Acquire a non-blocking shared or exclusive lock on `<mirror>.lock`.
    /// Returns [`AdapterError::Conflict`] immediately if another writer/reader
    /// holds an incompatible lock.
    pub fn try_acquire(mirror: &Path, mode: MirrorLockMode) -> AdapterResult<Self> {
        let lock_path = mirror.with_extension("lock");
        if let Some(parent) = lock_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&lock_path)?;
        let op = match mode {
            MirrorLockMode::Shared => libc::LOCK_SH | libc::LOCK_NB,
            MirrorLockMode::Exclusive => libc::LOCK_EX | libc::LOCK_NB,
        };
        // SAFETY: `file.as_raw_fd()` is a valid open descriptor owned by `file`.
        let rc = unsafe { libc::flock(file.as_raw_fd(), op) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::WouldBlock {
                return Err(AdapterError::conflict(
                    None,
                    format!("mirror lock busy: {}", lock_path.display()),
                ));
            }
            return Err(AdapterError::Io(err));
        }
        Ok(Self { _file: file })
    }
}

/// Deterministic bare-mirror path matching `pipeline.py::mirror_path` byte-for-byte.
///
/// Python's `json.dumps([repository, branch])` uses `", "` separators, so we
/// serialize the 2-element array with identical spacing before hashing with SHA-256.
pub fn mirror_path(state_dir: &Path, target_id: &str, repository: &str, branch: &str) -> PathBuf {
    let repo_json = serde_json::to_string(repository).expect("string serializes");
    let branch_json = serde_json::to_string(branch).expect("string serializes");
    let identity = format!("[{repo_json}, {branch_json}]");
    let digest = hex::encode(Sha256::digest(identity.as_bytes()));
    state_dir
        .join("mirrors")
        .join(format!("{target_id}-{digest}.git"))
}

/// Hardened git operations for mirror caching, checkout preparation, bundle
/// staging, and branch publication.
#[derive(Clone)]
pub struct GitOps {
    runner: Arc<dyn CommandRunner>,
    git_bin: String,
    use_gh_credential_helper: bool,
}

/// Per-file diff line count summary parsed from `git diff --numstat --no-renames -z`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffFileStat {
    pub path: String,
    pub additions: usize,
    pub deletions: usize,
    pub is_binary: bool,
}

impl GitOps {
    pub fn new(runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            runner,
            git_bin: "git".to_string(),
            use_gh_credential_helper: true,
        }
    }

    /// Explicit Git sources use the deployment's native Git credentials.
    pub fn for_target(&self, profile: &order_up_core::config::TargetProfile) -> Self {
        if profile.uses_git_queue() {
            self.clone().without_gh_credential_helper()
        } else {
            self.clone()
        }
    }

    /// Disable `!gh auth git-credential` (useful for hermetic local-repo tests).
    pub fn without_gh_credential_helper(mut self) -> Self {
        self.use_gh_credential_helper = false;
        self
    }

    async fn run_git(
        &self,
        repo: &Path,
        extra_args: &[&str],
        timeout: Duration,
    ) -> AdapterResult<String> {
        let mut args: Vec<String> = Vec::with_capacity(extra_args.len() + 8);
        if self.use_gh_credential_helper {
            args.push("-c".into());
            args.push("credential.helper=!gh auth git-credential".into());
        }
        args.extend([
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
        ]);
        args.extend(extra_args.iter().map(|s| (*s).to_string()));
        let mut spec = CommandSpec::new(&self.git_bin, args).with_timeout(timeout);
        if self.use_gh_credential_helper
            && std::env::var_os("GH_TOKEN").is_none()
            && std::env::var_os("GITHUB_TOKEN").is_none()
        {
            if let Ok(token) = std::env::var("GITHUB_READ_TOKEN") {
                if !token.trim().is_empty() {
                    spec = spec.with_env("GH_TOKEN", token);
                }
            }
        }
        let out = run_checked(self.runner.as_ref(), spec).await?;
        Ok(out.stdout_utf8()?.trim().to_string())
    }

    /// Read the remote's symbolic HEAD and revision together without touching a checkout.
    pub async fn default_revision(
        &self,
        state: &Path,
        remote: &str,
        branch: &str,
    ) -> AdapterResult<Option<String>> {
        let refs = self
            .run_git(
                state,
                &["ls-remote", "--symref", "--", remote, "HEAD"],
                Duration::from_secs(6),
            )
            .await?;
        let expected = format!("ref: refs/heads/{branch}\tHEAD");
        if !refs.lines().any(|line| line == expected) {
            return Ok(None);
        }
        Ok(refs
            .lines()
            .filter_map(|line| line.strip_suffix("\tHEAD"))
            .find(|sha| sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(str::to_owned))
    }

    pub async fn rev_parse(&self, repo: &Path, rev: &str) -> AdapterResult<String> {
        self.run_git(
            repo,
            &["rev-parse", "--verify", rev],
            Duration::from_secs(30),
        )
        .await
    }

    /// Newest first, including the standard Git revert trailer.
    pub async fn review_history(&self, repo: &Path) -> AdapterResult<Vec<ReviewCommit>> {
        let log = self
            .run_git(
                repo,
                &[
                    "log",
                    "--first-parent",
                    "--max-count=1000",
                    "--format=%H%x00%T%x00%s%x00%b%x00",
                    "HEAD",
                ],
                Duration::from_secs(10),
            )
            .await?;
        let fields: Vec<_> = log.split('\0').collect();
        Ok(fields
            .chunks_exact(4)
            .map(|entry| ReviewCommit {
                sha: entry[0].trim().to_owned(),
                tree: entry[1].to_owned(),
                subject: entry[2].to_owned(),
                reverts: entry[3].lines().find_map(|line| {
                    let sha = line
                        .strip_prefix("This reverts commit ")?
                        .trim_end_matches(['.', ',']);
                    (sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()))
                        .then(|| sha.to_owned())
                }),
            })
            .collect())
    }

    /// Match recent first-parent commits against both sides of a verified change.
    /// A PR number in a commit body or a stale receipt alone cannot select a title.
    pub async fn verified_pr_titles(
        &self,
        repo: &Path,
        candidates: &[VerifiedPrTree],
    ) -> AdapterResult<BTreeMap<u64, String>> {
        let mut titles = BTreeMap::new();
        if candidates.is_empty() {
            return Ok(titles);
        }
        let history = self
            .run_git(
                repo,
                &[
                    "log",
                    "--first-parent",
                    "--max-count=200",
                    "--format=%T%x09%P%x09%s",
                    "HEAD",
                ],
                Duration::from_secs(30),
            )
            .await?;
        for line in history.lines() {
            let mut fields = line.splitn(3, '\t');
            let (Some(tree), Some(parents), Some(subject)) =
                (fields.next(), fields.next(), fields.next())
            else {
                continue;
            };
            let Some(parent) = parents.split_whitespace().next() else {
                continue;
            };
            for pr in candidates {
                if tree == pr.tree && parent == pr.base && is_pr_subject(subject, pr.number) {
                    titles
                        .entry(pr.number)
                        .or_insert_with(|| subject.to_owned());
                }
            }
        }
        Ok(titles)
    }

    /// Find a first-parent merge or squash that mentions this PR and
    /// changed the cited source file. Exclude unrelated body references.
    pub async fn pr_touched_file(&self, repo: &Path, pr: u64, file: &str) -> AdapterResult<bool> {
        let subjects = self
            .run_git(
                repo,
                &[
                    "--literal-pathspecs",
                    "log",
                    "--first-parent",
                    "--max-count=20",
                    "--format=%s",
                    "--fixed-strings",
                    &format!("--grep=#{pr}"),
                    "HEAD",
                    "--",
                    file,
                ],
                Duration::from_secs(30),
            )
            .await?;
        Ok(subjects.lines().any(|s| is_pr_subject(s, pr)))
    }

    pub async fn status_porcelain(&self, repo: &Path) -> AdapterResult<String> {
        self.run_git(repo, &["status", "--porcelain"], Duration::from_secs(30))
            .await
    }

    /// Return the list of repository-relative file paths changed between `base` and `head`.
    pub async fn diff_name_only(
        &self,
        repo: &Path,
        base: &str,
        head: &str,
    ) -> AdapterResult<Vec<String>> {
        let mut args: Vec<String> = Vec::with_capacity(14);
        if self.use_gh_credential_helper {
            args.push("-c".into());
            args.push("credential.helper=!gh auth git-credential".into());
        }
        args.extend([
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
            "diff".into(),
            "--name-only".into(),
            "--no-renames".into(),
            "-z".into(),
            base.to_owned(),
            head.to_owned(),
        ]);
        let spec = CommandSpec::new(&self.git_bin, args).with_timeout(Duration::from_secs(30));
        let out = run_checked(self.runner.as_ref(), spec).await?;
        let text = out.stdout_utf8()?;
        Ok(text
            .split('\0')
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Return per-file additions/deletions for `base..head` via `git diff --numstat --no-renames -z`.
    pub async fn diff_numstat(
        &self,
        repo: &Path,
        base: &str,
        head: &str,
    ) -> AdapterResult<Vec<DiffFileStat>> {
        let mut args: Vec<String> = Vec::with_capacity(14);
        if self.use_gh_credential_helper {
            args.push("-c".into());
            args.push("credential.helper=!gh auth git-credential".into());
        }
        args.extend([
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
            "diff".into(),
            "--numstat".into(),
            "--no-renames".into(),
            "-z".into(),
            base.to_owned(),
            head.to_owned(),
        ]);
        let spec = CommandSpec::new(&self.git_bin, args).with_timeout(Duration::from_secs(30));
        let out = run_checked(self.runner.as_ref(), spec).await?;
        let text = out.stdout_utf8()?;
        let mut stats = Vec::new();
        for entry in text.split('\0').filter(|s| !s.is_empty()) {
            let mut parts = entry.splitn(3, '\t');
            let (Some(add_s), Some(del_s), Some(path)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(AdapterError::malformed(format!(
                    "Unexpected git diff --numstat entry: {entry:?}"
                )));
            };
            let is_binary = add_s == "-" || del_s == "-";
            let additions = if is_binary {
                0
            } else {
                add_s.parse::<usize>().map_err(|_| {
                    AdapterError::malformed(format!("Invalid numstat additions: {add_s:?}"))
                })?
            };
            let deletions = if is_binary {
                0
            } else {
                del_s.parse::<usize>().map_err(|_| {
                    AdapterError::malformed(format!("Invalid numstat deletions: {del_s:?}"))
                })?
            };
            stats.push(DiffFileStat {
                path: path.to_owned(),
                additions,
                deletions,
                is_binary,
            });
        }
        Ok(stats)
    }

    pub async fn push_branch(&self, repo: &Path, head: &str, branch: &str) -> AdapterResult<()> {
        let refspec = format!("{head}:refs/heads/{branch}");
        self.run_git(
            repo,
            &["push", "origin", &refspec],
            Duration::from_secs(120),
        )
        .await?;
        Ok(())
    }

    /// Force-push `head` to `refs/heads/<branch>` guarded by `--force-with-lease`
    /// against `expected_remote_sha` so concurrent pushes to the PR branch are never clobbered.
    pub async fn force_push_lease(
        &self,
        repo: &Path,
        head: &str,
        branch: &str,
        expected_remote_sha: &str,
    ) -> AdapterResult<()> {
        let lease = format!("--force-with-lease=refs/heads/{branch}:{expected_remote_sha}");
        let refspec = format!("{head}:refs/heads/{branch}");
        self.run_git(
            repo,
            &["push", &lease, "origin", &refspec],
            Duration::from_secs(120),
        )
        .await?;
        Ok(())
    }

    pub async fn merge_base(&self, repo: &Path, a: &str, b: &str) -> AdapterResult<String> {
        self.run_git(repo, &["merge-base", a, b], Duration::from_secs(30))
            .await
    }

    /// Return `true` iff commit `ancestor` is an ancestor of `descendant` in `repo`.
    pub async fn is_ancestor(
        &self,
        repo: &Path,
        ancestor: &str,
        descendant: &str,
    ) -> AdapterResult<bool> {
        let spec = CommandSpec::new(
            &self.git_bin,
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-c".into(),
                "core.fsmonitor=false".into(),
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "merge-base".into(),
                "--is-ancestor".into(),
                ancestor.to_owned(),
                descendant.to_owned(),
            ],
        )
        .with_timeout(Duration::from_secs(30));
        let out = self.runner.run(spec).await?;
        match out.status_code {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            code => Err(AdapterError::refused(
                None,
                format!(
                    "git merge-base --is-ancestor failed (exit {:?}): {}",
                    code,
                    out.stderr_tail()
                ),
            )),
        }
    }

    /// Perform an in-memory 3-way merge (`git merge-tree --write-tree`) of `branch1` and
    /// `branch2` using explicit `merge_base`.
    ///
    /// Returns `Ok(Some(tree_sha))` when the merge is completely conflict-free, `Ok(None)`
    /// when `git merge-tree` reports conflicts (exit code 1), or `Err` on git errors.
    pub async fn merge_tree_clean(
        &self,
        repo: &Path,
        merge_base: &str,
        branch1: &str,
        branch2: &str,
    ) -> AdapterResult<Option<String>> {
        let spec = CommandSpec::new(
            &self.git_bin,
            vec![
                "-c".into(),
                "core.hooksPath=/dev/null".into(),
                "-c".into(),
                "core.fsmonitor=false".into(),
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "merge-tree".into(),
                "--write-tree".into(),
                "--no-messages".into(),
                format!("--merge-base={merge_base}"),
                branch1.to_owned(),
                branch2.to_owned(),
            ],
        )
        .with_timeout(Duration::from_secs(60));
        let out = self.runner.run(spec).await?;
        match out.status_code {
            Some(0) => {
                let text = out.stdout_utf8()?;
                let first_line = text.lines().next().unwrap_or_default().trim();
                if first_line.len() == 40
                    && first_line
                        .bytes()
                        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                {
                    Ok(Some(first_line.to_owned()))
                } else {
                    Err(AdapterError::malformed(format!(
                        "git merge-tree returned unexpected tree SHA: `{first_line}`"
                    )))
                }
            }
            Some(1) => Ok(None),
            code => Err(AdapterError::refused(
                None,
                format!(
                    "git merge-tree --write-tree failed (exit {:?}): {}",
                    code,
                    out.stderr_tail()
                ),
            )),
        }
    }

    pub async fn checkout_detach(&self, repo: &Path, rev: &str) -> AdapterResult<()> {
        self.run_git(
            repo,
            &["checkout", "--detach", rev],
            Duration::from_secs(30),
        )
        .await?;
        Ok(())
    }

    /// Create an isolated local checkout at `dest_repo` detached at commit `rev` from `src_repo`.
    /// Used by speculative parallel landing lanes so each concurrent verifier has a private
    /// object store and working tree without duplicating remote fetches.
    pub async fn clone_local_commit(
        &self,
        src_repo: &Path,
        dest_repo: &Path,
        rev: &str,
    ) -> AdapterResult<()> {
        let dest_parent = dest_repo
            .parent()
            .ok_or_else(|| AdapterError::refused(None, "dest_repo must have a parent directory"))?;
        std::fs::create_dir_all(dest_parent)?;
        if dest_repo.exists() {
            let _ = std::fs::remove_dir_all(dest_repo);
        }
        let export_ref = "refs/heads/__order_up_spec_export";
        self.run_git(
            src_repo,
            &["update-ref", export_ref, rev],
            Duration::from_secs(30),
        )
        .await?;
        let clone_res = self
            .run_git(
                dest_parent,
                &[
                    "clone",
                    "--local",
                    "--no-hardlinks",
                    "--no-checkout",
                    "--",
                    &src_repo.to_string_lossy(),
                    &dest_repo.to_string_lossy(),
                ],
                Duration::from_secs(120),
            )
            .await;
        let _ = self
            .run_git(
                src_repo,
                &["update-ref", "-d", export_ref],
                Duration::from_secs(30),
            )
            .await;
        clone_res?;
        self.checkout_detach(dest_repo, rev).await
    }

    /// Fetch a remote branch ref into `FETCH_HEAD` and return its commit SHA.
    pub async fn fetch_branch(
        &self,
        repo: &Path,
        remote_url: &str,
        branch: &str,
    ) -> AdapterResult<String> {
        let refspec = format!("refs/heads/{branch}");
        self.run_git(
            repo,
            &[
                "fetch",
                "--no-auto-maintenance",
                "--no-tags",
                "--no-recurse-submodules",
                remote_url,
                &refspec,
            ],
            Duration::from_secs(180),
        )
        .await?;
        self.rev_parse(repo, "FETCH_HEAD").await
    }

    /// Fetch a remote pull request head ref (`refs/pull/<n>/head`) into `FETCH_HEAD` and return its commit SHA.
    pub async fn fetch_pull_request(
        &self,
        repo: &Path,
        remote_url: &str,
        pr_number: u64,
    ) -> AdapterResult<String> {
        let refspec = format!("refs/pull/{pr_number}/head");
        self.run_git(
            repo,
            &[
                "fetch",
                "--no-auto-maintenance",
                "--no-tags",
                "--no-recurse-submodules",
                remote_url,
                &refspec,
            ],
            Duration::from_secs(180),
        )
        .await?;
        self.rev_parse(repo, "FETCH_HEAD").await
    }

    /// Compute the stable logical change identity (`git patch-id --stable`) of `base..head`.
    /// Returns an empty string if the diff is empty.
    pub async fn patch_id(&self, repo: &Path, base: &str, head: &str) -> AdapterResult<String> {
        let mut diff_args: Vec<String> = Vec::with_capacity(14);
        diff_args.extend([
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
            "diff".into(),
            "--no-ext-diff".into(),
            "--no-textconv".into(),
            base.to_owned(),
            head.to_owned(),
        ]);
        let diff_spec =
            CommandSpec::new(&self.git_bin, diff_args).with_timeout(Duration::from_secs(60));
        let diff_out = run_checked(self.runner.as_ref(), diff_spec).await?;
        if diff_out.stdout.is_empty() {
            return Ok(String::new());
        }
        let pid_spec = CommandSpec::new(&self.git_bin, vec!["patch-id".into(), "--stable".into()])
            .with_stdin(diff_out.stdout)
            .with_timeout(Duration::from_secs(30));
        let pid_out = run_checked(self.runner.as_ref(), pid_spec).await?;
        let text = pid_out.stdout_utf8()?;
        let token = text
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_owned();
        if token.len() == 40
            && token
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            Ok(token)
        } else {
            Ok(String::new())
        }
    }

    /// Rebase commits `upstream_base..head` onto `onto` in a detached checkout.
    /// Preserves SSH signing when `sign` is true and aborts cleanly on conflict.
    pub async fn rebase_onto(
        &self,
        repo: &Path,
        req: RebaseRequest<'_>,
    ) -> AdapterResult<RebaseOutcome> {
        self.run_git(
            repo,
            &["checkout", "--detach", req.head],
            Duration::from_secs(30),
        )
        .await?;
        let mut args: Vec<String> = vec![
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
        ];
        if req.sign {
            if let Some(key) = req.signing_key {
                args.extend([
                    "-c".into(),
                    "gpg.format=ssh".into(),
                    "-c".into(),
                    format!("user.signingkey={}", key.display()),
                ]);
            }
            args.extend(["-c".into(), "commit.gpgsign=true".into()]);
        } else {
            args.extend(["-c".into(), "commit.gpgsign=false".into()]);
        }
        args.push("rebase".into());
        if req.signoff {
            args.push("--signoff".into());
        }
        args.extend([
            "--onto".into(),
            req.onto.to_owned(),
            req.upstream_base.to_owned(),
        ]);
        let mut spec = CommandSpec::new(&self.git_bin, args).with_timeout(Duration::from_secs(120));
        if !req.sign {
            spec = spec
                .with_env("GIT_CONFIG_NOSYSTEM", "1")
                .with_env("GIT_CONFIG_GLOBAL", "/dev/null")
                .with_env("GIT_AUTHOR_NAME", "order up")
                .with_env("GIT_AUTHOR_EMAIL", "order-up@local")
                .with_env("GIT_COMMITTER_NAME", "order up")
                .with_env("GIT_COMMITTER_EMAIL", "order-up@local");
        }
        match run_checked(self.runner.as_ref(), spec).await {
            Ok(_) => {
                let new_head = self.rev_parse(repo, "HEAD").await?;
                Ok(RebaseOutcome::Clean { new_head })
            }
            Err(err) => {
                let conflicting_files: Vec<String> = self
                    .run_git(
                        repo,
                        &["diff", "--name-only", "--diff-filter=U"],
                        Duration::from_secs(10),
                    )
                    .await
                    .ok()
                    .map(|out| {
                        let mut files: Vec<String> = out
                            .lines()
                            .map(str::trim)
                            .filter(|l| !l.is_empty())
                            .map(ToOwned::to_owned)
                            .collect();
                        files.sort();
                        files.dedup();
                        files
                    })
                    .unwrap_or_default();
                let conflict_diff = self
                    .run_git(repo, &["diff", "--no-color"], Duration::from_secs(10))
                    .await
                    .ok()
                    .map(|raw| truncate_utf8(&raw, MAX_CONFLICT_DIFF_BYTES))
                    .unwrap_or_default();
                let _ = self
                    .run_git(repo, &["rebase", "--abort"], Duration::from_secs(30))
                    .await;
                Ok(RebaseOutcome::Conflict {
                    detail: err.to_string(),
                    conflicting_files,
                    conflict_diff,
                })
            }
        }
    }

    /// Return up to `max_count` one-line commit summaries in `from..to`.
    pub async fn log_oneline_range(
        &self,
        repo: &Path,
        from: &str,
        to: &str,
        max_count: usize,
    ) -> AdapterResult<Vec<String>> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let range = format!("{from}..{to}");
        let max_arg = format!("-n{max_count}");
        let out = self
            .run_git(
                repo,
                &["log", "--no-decorate", "--oneline", &max_arg, &range],
                Duration::from_secs(15),
            )
            .await?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Return a bounded `--no-color` diff excerpt between `from` and `to` scoped to `paths`.
    pub async fn diff_excerpt_for_paths(
        &self,
        repo: &Path,
        from: &str,
        to: &str,
        paths: &[String],
        max_bytes: usize,
    ) -> AdapterResult<String> {
        if paths.is_empty() || max_bytes == 0 {
            return Ok(String::new());
        }
        let mut args: Vec<String> = vec![
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
            "diff".into(),
            "--no-color".into(),
            "--unified=3".into(),
            "--no-ext-diff".into(),
            "--no-textconv".into(),
            "--no-renames".into(),
            from.to_owned(),
            to.to_owned(),
            "--".into(),
        ];
        args.extend(paths.iter().map(|path| format!(":(literal){path}")));
        let spec = CommandSpec::new(&self.git_bin, args).with_timeout(Duration::from_secs(15));
        let out = run_checked(self.runner.as_ref(), spec).await?;
        Ok(truncate_utf8(&out.stdout_utf8()?, max_bytes))
    }

    /// Read a committed UTF-8 file blob at `<commit>:<path>` without modifying the
    /// worktree or executing hooks. Returns `Ok(None)` if the path does not exist at
    /// `commit`.
    pub async fn show_file_at_commit(
        &self,
        repo: &Path,
        commit: &str,
        path: &str,
        max_bytes: usize,
    ) -> AdapterResult<Option<String>> {
        if !order_up_core::external_feedback::is_valid_sha40(commit) {
            return Err(AdapterError::malformed(
                "invalid commit SHA for read-only blob inspection",
            ));
        }
        let clean_path = order_up_core::external_feedback::validate_repo_relative_path(path)
            .map_err(|_| AdapterError::malformed("invalid repo-relative path for blob read"))?;
        // Symlinks are blobs too, so check the tree mode as well as the object type.
        let literal = format!(":(literal){clean_path}");
        let listing = self
            .run_git(
                repo,
                &["ls-tree", "-z", commit, "--", &literal],
                Duration::from_secs(15),
            )
            .await?;
        let Some((metadata, name)) = listing.trim_end_matches('\0').split_once('\t') else {
            return Ok(None);
        };
        if name != clean_path
            || !(metadata.starts_with("100644 blob ") || metadata.starts_with("100755 blob "))
        {
            return Ok(None);
        }
        let spec_arg = format!("{commit}:{clean_path}");
        let args = vec![
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-C".into(),
            repo.to_string_lossy().into_owned(),
            "cat-file".into(),
            "blob".into(),
            spec_arg,
        ];
        let spec = CommandSpec::new(&self.git_bin, args)
            .with_timeout(Duration::from_secs(15))
            .with_max_stdout(max_bytes.saturating_add(1));
        let out = self.runner.run(spec).await?;
        if !out.success() {
            return Ok(None);
        }
        if out.stdout.len() > max_bytes {
            return Err(AdapterError::malformed(
                "committed file exceeded read-only inspection byte cap",
            ));
        }
        Ok(Some(out.stdout_utf8()?))
    }

    /// Fetch a commit or branch from `remote_url` into a local ref (e.g., `refs/order-up/prior-head`).
    pub async fn fetch_ref_to_local(
        &self,
        repo: &Path,
        remote_url: &str,
        remote_ref: &str,
        local_ref: &str,
    ) -> AdapterResult<()> {
        let refspec = format!("+{remote_ref}:{local_ref}");
        self.run_git(
            repo,
            &["fetch", "--no-tags", remote_url, &refspec],
            Duration::from_secs(60),
        )
        .await?;
        Ok(())
    }

    /// Refresh or atomically initialize a bare mirror for `(target_id, repository, branch)`.
    pub async fn refresh_mirror(
        &self,
        state_dir: &Path,
        target_id: &str,
        repository: &str,
        branch: &str,
        remote_url: &str,
        expected_head: Option<&str>,
    ) -> AdapterResult<PathBuf> {
        let mirror = mirror_path(state_dir, target_id, repository, branch);
        let mirrors_parent = mirror
            .parent()
            .expect("mirror path always has mirrors/ parent");
        std::fs::create_dir_all(mirrors_parent)?;
        let _ = std::fs::set_permissions(mirrors_parent, std::fs::Permissions::from_mode(0o700));

        let branch_ref = format!("refs/heads/{branch}");
        let fetch_refspec = format!("+{branch_ref}:{branch_ref}");
        let repair = mirror.with_extension("repair");

        let _guard = MirrorLock::try_acquire(&mirror, MirrorLockMode::Exclusive)?;
        let mut rebuild = repair.exists() || !mirror.is_dir();
        if !rebuild {
            match self.rev_parse(&mirror, &branch_ref).await {
                Ok(current) if expected_head == Some(current.as_str()) => return Ok(mirror),
                Ok(_) => {}
                Err(_) => rebuild = true,
            }
        }

        if !rebuild {
            self.run_git(
                &mirror,
                &[
                    "fetch",
                    "--no-auto-maintenance",
                    "--no-tags",
                    "--no-recurse-submodules",
                    remote_url,
                    &fetch_refspec,
                ],
                Duration::from_secs(180),
            )
            .await?;
            return Ok(mirror);
        }

        let scratch = tempfile::tempdir_in(mirrors_parent)?;
        let staging = scratch.path().join("repo.git");
        let init_branch = format!("--initial-branch={branch}");
        self.run_git(
            scratch.path(),
            &["init", "--bare", &init_branch, &staging.to_string_lossy()],
            Duration::from_secs(30),
        )
        .await?;
        self.run_git(
            &staging,
            &[
                "fetch",
                "--no-auto-maintenance",
                "--no-tags",
                "--no-recurse-submodules",
                remote_url,
                &fetch_refspec,
            ],
            Duration::from_secs(180),
        )
        .await?;
        if mirror.exists() {
            std::fs::rename(&mirror, scratch.path().join("previous.git"))?;
        }
        std::fs::rename(&staging, &mirror)?;
        let _ = std::fs::remove_file(&repair);
        Ok(mirror)
    }

    /// Prepare a detached checkout at `dest_repo`, preferring a verified bare
    /// mirror and falling back to a fresh clone if the mirror is missing, busy,
    /// or corrupt (touching `<mirror>.repair` on fsck failure).
    ///
    /// Returns `Ok(true)` if the mirror was used, `Ok(false)` on cold-clone fallback.
    pub async fn prepare_checkout(
        &self,
        state_dir: &Path,
        target_id: &str,
        repository: &str,
        branch: &str,
        remote_url: &str,
        dest_repo: &Path,
    ) -> AdapterResult<bool> {
        let dest_parent = dest_repo
            .parent()
            .ok_or_else(|| AdapterError::refused(None, "dest_repo must have a parent directory"))?;
        std::fs::create_dir_all(dest_parent)?;

        let mirror = mirror_path(state_dir, target_id, repository, branch);
        let repair = mirror.with_extension("repair");

        if mirror.is_dir() && !repair.exists() {
            if let Ok(used) = self
                .try_checkout_from_mirror(&mirror, &repair, branch, remote_url, dest_repo)
                .await
            {
                if used {
                    return Ok(true);
                }
            }
        }

        self.run_git(
            dest_parent,
            &[
                "clone",
                "--no-local",
                "--no-hardlinks",
                "--no-checkout",
                "--",
                remote_url,
                &dest_repo.to_string_lossy(),
            ],
            Duration::from_secs(180),
        )
        .await?;
        self.checkout_remote_base(dest_repo, remote_url, branch)
            .await?;
        Ok(false)
    }

    async fn try_checkout_from_mirror(
        &self,
        mirror: &Path,
        repair: &Path,
        branch: &str,
        remote_url: &str,
        dest_repo: &Path,
    ) -> AdapterResult<bool> {
        let dest_parent = dest_repo.parent().expect("checked parent");
        let scratch = tempfile::tempdir_in(dest_parent)?;
        let copy = scratch.path().join("checkout");
        {
            let _shared = MirrorLock::try_acquire(mirror, MirrorLockMode::Shared)?;
            let mirror_res = async {
                self.run_git(
                    scratch.path(),
                    &[
                        "clone",
                        "--local",
                        "--no-hardlinks",
                        "--no-checkout",
                        "--",
                        &mirror.to_string_lossy(),
                        &copy.to_string_lossy(),
                    ],
                    Duration::from_secs(180),
                )
                .await?;
                let remote_ref = format!("refs/remotes/origin/{branch}");
                self.run_git(
                    &copy,
                    &["fsck", "--full", "--no-dangling", &remote_ref],
                    Duration::from_secs(180),
                )
                .await?;
                Ok::<(), AdapterError>(())
            }
            .await;

            if let Err(err) = mirror_res {
                let _ = OpenOptions::new().create(true).append(true).open(repair);
                return Err(err);
            }
        }

        self.checkout_remote_base(&copy, remote_url, branch).await?;
        std::fs::rename(&copy, dest_repo)?;
        Ok(true)
    }

    async fn checkout_remote_base(
        &self,
        repo: &Path,
        remote_url: &str,
        branch: &str,
    ) -> AdapterResult<()> {
        self.run_git(
            repo,
            &["remote", "set-url", "origin", remote_url],
            Duration::from_secs(30),
        )
        .await?;
        let fetch_refspec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
        self.run_git(
            repo,
            &["fetch", "--no-tags", "origin", &fetch_refspec],
            Duration::from_secs(120),
        )
        .await?;
        let detach_ref = format!("refs/remotes/origin/{branch}");
        self.run_git(
            repo,
            &["checkout", "--detach", &detach_ref],
            Duration::from_secs(60),
        )
        .await?;
        Ok(())
    }

    /// Create a git bundle of `HEAD` inside a private temporary directory under
    /// `output_dir`, set mode `0o640`, and atomically rename to `output_dir/bundle_name`
    /// (`pipeline.py::public_input`).
    pub async fn create_bundle_atomic(
        &self,
        repo: &Path,
        output_dir: &Path,
        bundle_name: &str,
    ) -> AdapterResult<PathBuf> {
        if bundle_name.is_empty()
            || bundle_name.contains('/')
            || bundle_name == "."
            || bundle_name == ".."
        {
            return Err(AdapterError::refused(None, "Invalid bundle file name"));
        }
        std::fs::create_dir_all(output_dir)?;
        let scratch = tempfile::tempdir_in(output_dir)?;
        let staging = scratch.path().join(bundle_name);
        let dest = output_dir.join(bundle_name);

        self.run_git(
            repo,
            &["bundle", "create", &staging.to_string_lossy(), "HEAD"],
            Duration::from_secs(120),
        )
        .await?;
        std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o640))?;
        std::fs::rename(&staging, &dest)?;
        Ok(dest)
    }

    /// Unpack objects from a local git bundle into `repo`'s object database
    /// without creating or updating any local refs.
    pub async fn unbundle(&self, repo: &Path, bundle_path: &Path) -> AdapterResult<()> {
        self.run_git(
            repo,
            &["bundle", "unbundle", &bundle_path.to_string_lossy()],
            Duration::from_secs(120),
        )
        .await?;
        Ok(())
    }
}
