//! Pure mirror-ref branch watcher: diffs `refs/heads/*` snapshots from an in-cluster
//! Git mirror, deduplicates repeat observations, and routes linear-history `main` updates
//! onto the cache-warm fast-path when `(tree_sha, stage_hash)` already carries a passing
//! Land Queue or `git_queue` receipt.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

/// Snapshot of branch refs (`refs/heads/<branch>` -> 40-char lowercase hex commit SHA).
pub type BranchRefSnapshot = BTreeMap<String, String>;

/// Default cap on remembered deduplication keys per watcher instance.
pub const DEFAULT_MAX_DEDUP_ENTRIES: usize = 4096;

/// Classification of a branch ref movement between two mirror snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchChangeKind {
    /// Branch did not exist in the previous snapshot.
    Created,
    /// Previous commit is an ancestor of the new commit (linear / fast-forward history).
    Advanced,
    /// Previous commit is NOT an ancestor of the new commit (force-push or history rewrite).
    ForceUpdated,
}

/// One observed branch ref change between two mirror snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchRefChange {
    pub ref_name: String,
    pub branch: String,
    pub previous_sha: Option<String>,
    pub head_sha: String,
    pub kind: BranchChangeKind,
}

/// Origin of a trusted passing landing receipt eligible to authorize the `main` cache-warm fast-path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptOrigin {
    LandQueue,
    GitQueue,
}

/// Summary of an existing passing Land Queue or `git_queue` verification receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassingLandReceipt {
    pub receipt_id: String,
    pub origin: ReceiptOrigin,
    pub target_id: String,
    pub tree_sha: String,
    pub stage_hash: String,
    pub head_sha: String,
}

/// Resolved commit metadata for one changed ref (tree SHA + frozen policy digest).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBranchCommit {
    pub tree_sha: String,
    pub stage_hash: String,
}

/// Action planned by the branch watcher for one observed ref change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum BranchTriggerAction {
    /// Linear-history default-branch update whose exact `(tree_sha, stage_hash)` already
    /// passed Land Queue or `git_queue` verification: trigger only the `main` cache/seed
    /// warmer fast-path instead of re-running the full verification suite.
    WarmMainCacheFastPath {
        target_id: String,
        repository: String,
        branch: String,
        head_sha: String,
        tree_sha: String,
        stage_hash: String,
        matched_receipt_id: String,
        matched_origin: ReceiptOrigin,
        dedup_key: String,
    },
    /// Standard verification run required (feature branch, force-push, or unverified tree/policy).
    EnqueueVerification {
        target_id: String,
        repository: String,
        branch: String,
        head_sha: String,
        tree_sha: Option<String>,
        stage_hash: String,
        dedup_key: String,
    },
    /// Already dispatched for the exact `(target_id, branch, head_sha, stage_hash)`.
    SkipDuplicate {
        target_id: String,
        branch: String,
        head_sha: String,
        dedup_key: String,
    },
}

fn is_valid_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// Parse `git ls-remote --heads` output into a clean [`BranchRefSnapshot`].
///
/// Ignores malformed lines, peeled `^{}` entries, non-`refs/heads/` refs (including
/// internal `refs/order-up/verify/*` refs), and non-40-char SHAs.
pub fn parse_ls_remote_heads(raw: &str) -> BranchRefSnapshot {
    let mut snapshot = BranchRefSnapshot::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((sha, ref_name)) = trimmed.split_once('\t').or_else(|| trimmed.split_once(' '))
        else {
            continue;
        };
        let sha_lower = sha.trim().to_ascii_lowercase();
        let ref_name = ref_name.trim();
        if !is_valid_lower_hex(&sha_lower, 40) {
            continue;
        }
        if !ref_name.starts_with("refs/heads/") || ref_name.ends_with("^{}") {
            continue;
        }
        let branch = &ref_name["refs/heads/".len()..];
        if branch.is_empty() || branch.contains("..") || branch.chars().any(char::is_control) {
            continue;
        }
        snapshot.insert(ref_name.to_owned(), sha_lower);
    }
    snapshot
}

fn branch_matches_filter(branch: &str, default_branch: &str, watched_prefixes: &[String]) -> bool {
    if branch == default_branch {
        return true;
    }
    if watched_prefixes.is_empty() {
        return true;
    }
    watched_prefixes
        .iter()
        .any(|prefix| !prefix.is_empty() && branch.starts_with(prefix.as_str()))
}

/// Pure diff between two mirror `refs/heads/*` snapshots.
///
/// - Skips unchanged refs (`previous == current`) and deleted refs.
/// - Filters to `default_branch` plus any branch matching `watched_prefixes` (empty watches all).
/// - Classifies changes via `is_ancestor(previous_sha, current_sha)`:
///   `Created`, `Advanced` (linear history), or `ForceUpdated` (non-ancestor rewrite).
/// - Orders deterministically with `default_branch` first, then lexicographically by `ref_name`.
pub fn diff_mirror_refs<F>(
    previous: &BranchRefSnapshot,
    current: &BranchRefSnapshot,
    default_branch: &str,
    watched_prefixes: &[String],
    mut is_ancestor: F,
) -> Vec<BranchRefChange>
where
    F: FnMut(&str, &str) -> bool,
{
    let mut changes = Vec::new();
    for (ref_name, head_sha) in current {
        let Some(branch) = ref_name.strip_prefix("refs/heads/") else {
            continue;
        };
        if !branch_matches_filter(branch, default_branch, watched_prefixes) {
            continue;
        }
        match previous.get(ref_name) {
            Some(prev_sha) if prev_sha == head_sha => continue,
            Some(prev_sha) => {
                let kind = if is_ancestor(prev_sha, head_sha) {
                    BranchChangeKind::Advanced
                } else {
                    BranchChangeKind::ForceUpdated
                };
                changes.push(BranchRefChange {
                    ref_name: ref_name.clone(),
                    branch: branch.to_owned(),
                    previous_sha: Some(prev_sha.clone()),
                    head_sha: head_sha.clone(),
                    kind,
                });
            }
            None => {
                changes.push(BranchRefChange {
                    ref_name: ref_name.clone(),
                    branch: branch.to_owned(),
                    previous_sha: None,
                    head_sha: head_sha.clone(),
                    kind: BranchChangeKind::Created,
                });
            }
        }
    }
    changes.sort_by(|a, b| {
        let a_default = a.branch == default_branch;
        let b_default = b.branch == default_branch;
        b_default
            .cmp(&a_default)
            .then_with(|| a.ref_name.cmp(&b.ref_name))
    });
    changes
}

/// Deterministic deduplication key for a branch trigger.
pub fn branch_dedup_key(target_id: &str, branch: &str, head_sha: &str, stage_hash: &str) -> String {
    format!("{target_id}:{branch}:{head_sha}:{stage_hash}")
}

/// Bounded in-memory watcher state tracking last-seen mirror snapshots per target
/// and recently dispatched deduplication keys.
#[derive(Debug, Clone)]
pub struct BranchWatcherState {
    last_seen: BTreeMap<String, BranchRefSnapshot>,
    dedup_set: BTreeSet<String>,
    dedup_order: VecDeque<String>,
    max_dedup_entries: usize,
}

impl Default for BranchWatcherState {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_DEDUP_ENTRIES)
    }
}

impl BranchWatcherState {
    pub fn new(max_dedup_entries: usize) -> Self {
        Self {
            last_seen: BTreeMap::new(),
            dedup_set: BTreeSet::new(),
            dedup_order: VecDeque::new(),
            max_dedup_entries: max_dedup_entries.max(1),
        }
    }

    /// Last recorded mirror ref snapshot for `target_id`.
    pub fn snapshot(&self, target_id: &str) -> Option<&BranchRefSnapshot> {
        self.last_seen.get(target_id)
    }

    /// Record the latest mirror ref snapshot for `target_id`.
    pub fn update_snapshot(&mut self, target_id: &str, snapshot: BranchRefSnapshot) {
        self.last_seen.insert(target_id.to_owned(), snapshot);
    }

    /// Returns true if `key` was already dispatched.
    pub fn has_dispatched(&self, key: &str) -> bool {
        self.dedup_set.contains(key)
    }

    /// Insert `key` into the bounded deduplication cache, evicting the oldest entry if full.
    /// Returns `true` if newly inserted, `false` if already present.
    pub fn record_dispatched(&mut self, key: String) -> bool {
        if !self.dedup_set.insert(key.clone()) {
            return false;
        }
        self.dedup_order.push_back(key);
        while self.dedup_order.len() > self.max_dedup_entries {
            if let Some(evicted) = self.dedup_order.pop_front() {
                self.dedup_set.remove(&evicted);
            }
        }
        true
    }
}

/// Pure planner converting observed [`BranchRefChange`]s into deduplicated
/// [`BranchTriggerAction`]s.
///
/// Linear-history `main` cache-warm fast-path criteria (all must hold, fail-closed):
/// 1. `change.branch == default_branch`
/// 2. `change.kind == BranchChangeKind::Advanced` (linear fast-forward; NEVER on `ForceUpdated` or `Created`)
/// 3. `resolved_commit` provides valid 40-hex `tree_sha` and 64-hex `stage_hash`
/// 4. `receipts` contains a passing [`PassingLandReceipt`] from `LandQueue` or `GitQueue`
///    matching `(target_id, tree_sha, stage_hash)`.
#[allow(clippy::too_many_arguments)]
pub fn plan_branch_actions<R>(
    state: &mut BranchWatcherState,
    target_id: &str,
    repository: &str,
    default_branch: &str,
    changes: &[BranchRefChange],
    mut resolve_commit: R,
    receipts: &[PassingLandReceipt],
) -> Vec<BranchTriggerAction>
where
    R: FnMut(&BranchRefChange) -> Option<ResolvedBranchCommit>,
{
    let mut actions = Vec::with_capacity(changes.len());
    for change in changes {
        let resolved = resolve_commit(change);
        let stage_hash = resolved
            .as_ref()
            .map(|r| r.stage_hash.clone())
            .unwrap_or_default();
        let dedup_key = branch_dedup_key(target_id, &change.branch, &change.head_sha, &stage_hash);
        if !state.record_dispatched(dedup_key.clone()) {
            actions.push(BranchTriggerAction::SkipDuplicate {
                target_id: target_id.to_owned(),
                branch: change.branch.clone(),
                head_sha: change.head_sha.clone(),
                dedup_key,
            });
            continue;
        }

        let is_linear_default =
            change.branch == default_branch && change.kind == BranchChangeKind::Advanced;
        if is_linear_default {
            if let Some(ref commit) = resolved {
                if is_valid_lower_hex(&commit.tree_sha, 40)
                    && is_valid_lower_hex(&commit.stage_hash, 64)
                {
                    if let Some(matched) = receipts.iter().find(|r| {
                        r.target_id == target_id
                            && r.tree_sha == commit.tree_sha
                            && r.stage_hash == commit.stage_hash
                    }) {
                        actions.push(BranchTriggerAction::WarmMainCacheFastPath {
                            target_id: target_id.to_owned(),
                            repository: repository.to_owned(),
                            branch: change.branch.clone(),
                            head_sha: change.head_sha.clone(),
                            tree_sha: commit.tree_sha.clone(),
                            stage_hash: commit.stage_hash.clone(),
                            matched_receipt_id: matched.receipt_id.clone(),
                            matched_origin: matched.origin,
                            dedup_key,
                        });
                        continue;
                    }
                }
            }
        }

        actions.push(BranchTriggerAction::EnqueueVerification {
            target_id: target_id.to_owned(),
            repository: repository.to_owned(),
            branch: change.branch.clone(),
            head_sha: change.head_sha.clone(),
            tree_sha: resolved.map(|r| r.tree_sha),
            stage_hash,
            dedup_key,
        });
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(ch: char) -> String {
        std::iter::repeat_n(ch, 40).collect()
    }

    fn hash64(ch: char) -> String {
        std::iter::repeat_n(ch, 64).collect()
    }

    #[test]
    fn parse_ls_remote_heads_filters_only_valid_branch_heads() {
        let raw = format!(
            "{}\trefs/heads/main\n\
             {}\trefs/heads/feat/fast-ci\n\
             {}\trefs/order-up/verify/{}\n\
             {}\trefs/tags/v1.0.0\n\
             {}\trefs/heads/bad^{{}}\n\
             not-a-sha\trefs/heads/broken\n\
             {}\trefs/heads/../escape\n",
            sha('a'),
            sha('b').to_ascii_uppercase(),
            sha('c'),
            sha('c'),
            sha('d'),
            sha('e'),
            sha('f'),
        );
        let snap = parse_ls_remote_heads(&raw);
        assert_eq!(snap.len(), 2);
        assert_eq!(snap["refs/heads/main"], sha('a'));
        assert_eq!(snap["refs/heads/feat/fast-ci"], sha('b'));
    }

    #[test]
    fn diff_mirror_refs_classifies_changes_filters_prefixes_and_orders_default_first() {
        let prev = BranchRefSnapshot::from([
            ("refs/heads/main".to_owned(), sha('1')),
            ("refs/heads/feat/keep".to_owned(), sha('2')),
            ("refs/heads/feat/rewrite".to_owned(), sha('3')),
            ("refs/heads/wip/ignored".to_owned(), sha('4')),
        ]);
        let curr = BranchRefSnapshot::from([
            ("refs/heads/main".to_owned(), sha('a')),
            ("refs/heads/feat/keep".to_owned(), sha('2')),
            ("refs/heads/feat/rewrite".to_owned(), sha('b')),
            ("refs/heads/feat/new".to_owned(), sha('c')),
            ("refs/heads/wip/ignored".to_owned(), sha('d')),
        ]);

        let changes = diff_mirror_refs(&prev, &curr, "main", &["feat/".to_owned()], |old, new| {
            old == sha('1') && new == sha('a')
        });
        assert_eq!(changes.len(), 3);
        assert_eq!(changes[0].branch, "main");
        assert_eq!(changes[0].kind, BranchChangeKind::Advanced);
        assert_eq!(changes[1].branch, "feat/new");
        assert_eq!(changes[1].kind, BranchChangeKind::Created);
        assert_eq!(changes[2].branch, "feat/rewrite");
        assert_eq!(changes[2].kind, BranchChangeKind::ForceUpdated);
    }

    #[test]
    fn linear_main_cache_warm_fast_path_requires_matching_receipt_and_linear_history() {
        let mut state = BranchWatcherState::default();
        let tree_a = sha('a');
        let tree_b = sha('b');
        let policy_1 = hash64('1');
        let policy_2 = hash64('2');

        let receipts = vec![
            PassingLandReceipt {
                receipt_id: "lq-42".to_owned(),
                origin: ReceiptOrigin::LandQueue,
                target_id: "buzz".to_owned(),
                tree_sha: tree_a.clone(),
                stage_hash: policy_1.clone(),
                head_sha: sha('9'),
            },
            PassingLandReceipt {
                receipt_id: "gq-7".to_owned(),
                origin: ReceiptOrigin::GitQueue,
                target_id: "buzz".to_owned(),
                tree_sha: tree_b.clone(),
                stage_hash: policy_1.clone(),
                head_sha: sha('8'),
            },
        ];

        // 1. Linear main advance matching LandQueue receipt -> WarmMainCacheFastPath.
        let main_advance = BranchRefChange {
            ref_name: "refs/heads/main".into(),
            branch: "main".into(),
            previous_sha: Some(sha('0')),
            head_sha: sha('9'),
            kind: BranchChangeKind::Advanced,
        };
        let actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            std::slice::from_ref(&main_advance),
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_a.clone(),
                    stage_hash: policy_1.clone(),
                })
            },
            &receipts,
        );
        assert_eq!(
            actions,
            vec![BranchTriggerAction::WarmMainCacheFastPath {
                target_id: "buzz".into(),
                repository: "voltagecloud/buzz".into(),
                branch: "main".into(),
                head_sha: sha('9'),
                tree_sha: tree_a.clone(),
                stage_hash: policy_1.clone(),
                matched_receipt_id: "lq-42".into(),
                matched_origin: ReceiptOrigin::LandQueue,
                dedup_key: branch_dedup_key("buzz", "main", &sha('9'), &policy_1),
            }]
        );

        // 2. Re-observing the exact same (head, stage_hash) -> SkipDuplicate.
        let dup_actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            std::slice::from_ref(&main_advance),
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_a.clone(),
                    stage_hash: policy_1.clone(),
                })
            },
            &receipts,
        );
        assert!(matches!(
            dup_actions.as_slice(),
            [BranchTriggerAction::SkipDuplicate { .. }]
        ));

        // 3. Linear main advance matching GitQueue receipt -> WarmMainCacheFastPath.
        let main_advance_gq = BranchRefChange {
            ref_name: "refs/heads/main".into(),
            branch: "main".into(),
            previous_sha: Some(sha('9')),
            head_sha: sha('8'),
            kind: BranchChangeKind::Advanced,
        };
        let gq_actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            &[main_advance_gq],
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_b.clone(),
                    stage_hash: policy_1.clone(),
                })
            },
            &receipts,
        );
        assert!(matches!(
            gq_actions.as_slice(),
            [BranchTriggerAction::WarmMainCacheFastPath {
                matched_origin: ReceiptOrigin::GitQueue,
                ..
            }]
        ));

        // 4. Force-push on main MUST NOT take fast-path even if tree/policy match!
        let main_force = BranchRefChange {
            ref_name: "refs/heads/main".into(),
            branch: "main".into(),
            previous_sha: Some(sha('8')),
            head_sha: sha('7'),
            kind: BranchChangeKind::ForceUpdated,
        };
        let force_actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            &[main_force],
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_a.clone(),
                    stage_hash: policy_1.clone(),
                })
            },
            &receipts,
        );
        assert!(matches!(
            force_actions.as_slice(),
            [BranchTriggerAction::EnqueueVerification { .. }]
        ));

        // 5. Stage policy hash changed -> full verification required (no fast-path).
        let policy_changed_actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            &[main_advance],
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_a.clone(),
                    stage_hash: policy_2.clone(),
                })
            },
            &receipts,
        );
        assert!(matches!(
            policy_changed_actions.as_slice(),
            [BranchTriggerAction::EnqueueVerification { .. }]
        ));

        // 6. Non-default branch with matching tree/policy still runs full verification.
        let feat_change = BranchRefChange {
            ref_name: "refs/heads/feat/x".into(),
            branch: "feat/x".into(),
            previous_sha: Some(sha('0')),
            head_sha: sha('6'),
            kind: BranchChangeKind::Advanced,
        };
        let feat_actions = plan_branch_actions(
            &mut state,
            "buzz",
            "voltagecloud/buzz",
            "main",
            &[feat_change],
            |_| {
                Some(ResolvedBranchCommit {
                    tree_sha: tree_a.clone(),
                    stage_hash: policy_1.clone(),
                })
            },
            &receipts,
        );
        assert!(matches!(
            feat_actions.as_slice(),
            [BranchTriggerAction::EnqueueVerification { .. }]
        ));
    }

    #[test]
    fn dedup_state_evicts_oldest_entries_when_bounded() {
        let mut state = BranchWatcherState::new(2);
        assert!(state.record_dispatched("k1".into()));
        assert!(state.record_dispatched("k2".into()));
        assert!(!state.record_dispatched("k1".into()));
        assert!(state.record_dispatched("k3".into()));
        assert!(!state.has_dispatched("k1"));
        assert!(state.has_dispatched("k2"));
        assert!(state.has_dispatched("k3"));
    }
}
