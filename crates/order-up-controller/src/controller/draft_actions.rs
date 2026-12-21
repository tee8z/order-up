//! Metadata-only operations bound to the signed, originating Paseo conversation.
use super::{req_str, Controller};
use crate::paseo_origin::{VerifiedPaseoOrigin, INTERNAL_ORIGIN_FIELD};
use anyhow::{ensure, Context, Result};
use order_up_adapters::github::parse_pr_url;
use order_up_core::{config::RuntimeMode, git_queue::MergeMode, lessons::ORDER_UP_BRANCH_PREFIX};
use order_up_db::{AppendRunThreadEventRequest, ACTIVE_STAGES};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

impl Controller {
    async fn require_source_chat(&self, id: &str, origin: &VerifiedPaseoOrigin) -> Result<()> {
        let binding = self
            .deps
            .db
            .read_handle()
            .paseo_binding_for_run(id)
            .await?
            .context("Expected a conversation-bound run")?;
        ensure!(
            binding.owner == origin.owner
                && binding.paseo_server_id == origin.server_id
                && binding.conversation_agent_id == origin.conversation_agent_id,
            "Use the conversation that submitted this run"
        );
        Ok(())
    }

    pub(super) async fn rpc_draft_action(&self, action: &str, req: &Value) -> Result<Value> {
        let origin: VerifiedPaseoOrigin =
            serde_json::from_value(req[INTERNAL_ORIGIN_FIELD].clone())
                .context("A signed Paseo conversation is required")?;
        let id = req_str(req, "run_id")?;
        self.require_source_chat(id, &origin).await?;
        let allowed: &[&str] = match action {
            "link_replacement" => &["replacement_run_id", "attempt"],
            "draft_description" => &["head"],
            _ => &["head", "body_sha256", "old_text", "new_text"],
        };
        ensure!(
            req.as_object().is_some_and(|o| o.keys().all(|k| matches!(
                k.as_str(),
                "action" | "run_id" | INTERNAL_ORIGIN_FIELD
            ) || allowed.contains(&k.as_str()))),
            "Unsupported field for {action}"
        );
        if action == "link_replacement" {
            let replacement = req_str(req, "replacement_run_id")?;
            let attempt = req["attempt"]
                .as_i64()
                .context("Expected the stopped run attempt")?;
            self.require_source_chat(replacement, &origin).await?;
            let closed = self
                .deps
                .db
                .link_replacement(id.into(), attempt, replacement.into())
                .await?;
            return Ok(
                json!({"status":if closed {"superseded"} else {"waiting_for_merge"},
                "run_id":id,"replacement_run_id":replacement}),
            );
        }

        let head = req_str(req, "head")?;
        let db = &self.deps.db;
        let run = db
            .read_handle()
            .run_by_id(id)
            .await?
            .context("Run not found")?;
        let profile = self
            .git_target(&run.target_id)
            .context("Target not enrolled")?;
        let url = run
            .pr_url
            .as_deref()
            .context("Expected an existing draft")?;
        let (repo, number) = parse_pr_url(url)?;
        let branch = run
            .published_branch
            .as_deref()
            .context("Missing published branch")?;
        ensure!(
            matches!(
                run.stage.as_str(),
                "needs_you" | "failed" | "interrupted" | "pr_open"
            ) && !run.is_cancelled()
                && run.head.as_deref() == Some(head)
                && head.len() == 40
                && head.bytes().all(|c| c.is_ascii_hexdigit())
                && branch.starts_with(ORDER_UP_BRANCH_PREFIX)
                && run.profile_hash == profile.digest()
                && profile.repository.eq_ignore_ascii_case(&repo)
                && !profile.uses_git_queue()
                && profile.merge.mode == MergeMode::Review,
            "Expected a stopped run or open PR with the current target, branch and full commit SHA"
        );
        let github = &self.deps.github;
        let read = || github.draft_body(&repo, number, branch, &profile.branch, head);
        if action == "draft_description" {
            let body = read().await?;
            return Ok(json!({"pr_url":url,"head":head,"body":body,
                "body_sha256":format!("{:x}",Sha256::digest(body.as_bytes()))}));
        }
        // Serialize local description writers per PR. GitHub's body PATCH has no expected-head parameter.
        let _guard = self
            .draft_edit_locks
            .lock((repo.to_ascii_lowercase(), number))
            .await;
        let cfg = &self.deps.config;
        ensure!(
            cfg.runtime != RuntimeMode::Remote
                || (cfg.github_write_enabled && cfg.remote_ci_require_checks),
            "Hosted PR actions require GitHub writes and required CI checks"
        );
        let active = db.runs_in_stages(ACTIVE_STAGES).await?;
        ensure!(
            crate::pr_revise::conflicting_revision_owner(
                &active,
                Some(id),
                &run.target_id,
                url,
                branch
            )
            .is_none(),
            "Another run is working on this PR"
        );
        ensure!(
            !self.git_paused().await?
                && db.read_handle().run_by_id(id).await?.as_ref() == Some(&run),
            "Run changed or execution paused"
        );
        let old = req_str(req, "old_text")?;
        let new = req_str(req, "new_text")?;
        let expected = req_str(req, "body_sha256")?;
        let body = read().await?;
        ensure!(
            format!("{:x}", Sha256::digest(body.as_bytes())) == expected,
            "Description changed. Read the draft again before editing."
        );
        ensure!(
            !old.trim().is_empty()
                && old != new
                && !new.contains('\0')
                && body
                    .find(old)
                    .is_some_and(|start| Some(start) == body.rfind(old)),
            "Provide a unique, nonempty excerpt and different replacement text"
        );
        let updated = body.replacen(old, new, 1);
        ensure!(
            !updated.trim().is_empty() && updated.len() <= 60_000,
            "Invalid draft description size"
        );
        github.update_pr_body(&repo, number, &updated).await?;
        ensure!(
            read().await? == updated,
            "Could not confirm the edit. Inspect the draft before retrying."
        );
        let digest = format!("{:x}", Sha256::digest(updated.as_bytes()));
        db.append_run_thread_event(AppendRunThreadEventRequest {
            run_id: id.into(),
            attempt: run.attempt,
            stage: run.stage,
            event_id: format!("run:{id}:description:{head}:{expected}:{digest}"),
            kind: "draft_description_updated".into(),
            summary: format!(
                "Updated the description of draft #{number}. Review status is unchanged."
            ),
            payload_json: json!({"head":head,"previous":expected,"body_sha256":digest}).to_string(),
            record_in_history: false,
        })
        .await?;
        Ok(json!({"status":"description_updated","pr_url":url,"head":head,"body_sha256":digest}))
    }
}
