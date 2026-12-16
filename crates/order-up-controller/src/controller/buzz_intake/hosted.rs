//! Opt-in host boundary. No client-supplied viewer, command, permission or task.
//! Only the trusted host classifies original delivery. Ambiguity always reads.
use super::{canonical, Access, BuzzIntake, IntentAuthority, VerifiedTask};
use anyhow::{ensure, Result};
use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};
use serde::{de::DeserializeOwned, Deserialize};
use std::time::Duration;
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Original,
    ReplyLost,
    Reconnect,
    Import,
    Attach,
    Replay,
}

/// Pinned by the authenticated host, independent of the message and UI.
#[derive(Clone, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub community: Uuid,
    pub destination: Uuid,
    pub owner_key: String,
    pub gateway: String,
    pub channel: Uuid,
    pub root: String,
    pub owner: String,
    pub target: String,
    pub repository: String,
}

#[derive(Clone, PartialEq, Eq)]
pub enum Permission {
    /// Requires the original durable dispatch reservation for this intent.
    Dispatch,
    Lookup,
    ReadRun(String),
}

#[derive(Clone, PartialEq, Eq)]
pub struct Request {
    pub delivery_id: Uuid,
    pub scope: Scope,
    pub handoff_id: String,
    pub permission: Permission,
    pub nonce: Uuid,
}

pub struct Permit {
    pub request: Request,
    pub expires: OffsetDateTime,
}

/// Trusted issuer boundary. Missing evidence denies access.
/// Consult the authenticated caller's current scoped grant and original delivery
/// evidence. Missing, revoked or ambiguous evidence must return no permit.
#[async_trait::async_trait]
pub trait Grants: Sync {
    async fn current(&self, request: &Request) -> Option<Permit>;
}

/// Supplied only by the trusted original-delivery store. Never deserialize
/// from viewer input, channel history, a linked run or a transport retry.
#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Original {
    pub scope: Scope,
    pub handoff_id: String,
    pub delivery_id: Uuid,
}

/// Read only. No create-on-miss.
#[async_trait::async_trait]
pub trait Originals: Sync {
    async fn find(&self, scope: &Scope, handoff_id: &str) -> Option<Original>;
}

pub struct Hosted<'a> {
    pub originals: Option<&'a dyn Originals>,
    pub scope: &'a Scope,
    pub runner: &'a dyn CommandRunner,
    pub grants: &'a dyn Grants,
}

#[derive(Deserialize)]
struct Speaker {
    id: String,
    root: String,
    author: String,
    kind: u16,
    agent: bool,
    content: String,
}

// Signed task payload. Ordinary thread text never implies an instruction.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    operation: String,
    channel: Uuid,
    root: String,
    owner: String,
    target: String,
    repository: String,
    title: String,
    instructions: String,
}

impl Hosted<'_> {
    async fn command<T: DeserializeOwned>(&self, verb: &str, args: Vec<String>) -> Result<T> {
        let mut argv = vec![
            "--format".into(),
            "json".into(),
            "paseo".into(),
            verb.into(),
        ];
        argv.extend(args);
        let cli = std::env::var_os("ORDER_UP_DISPATCH_CLI")
            .unwrap_or_else(|| order_up_adapters::buzz::DEFAULT_BUZZ_CLI.into());
        ensure!(
            std::path::Path::new(&cli).is_absolute(),
            "absolute Buzz CLI path required"
        );
        let spec = CommandSpec::new(
            cli.into_string()
                .map_err(|_| anyhow::anyhow!("invalid CLI path"))?,
            argv,
        )
        .with_timeout(Duration::from_secs(10))
        .with_max_stdout(512 * 1024);
        let result = run_checked(self.runner, spec)
            .await
            .map_err(|_| anyhow::anyhow!("Buzz evidence unavailable"))?;
        Ok(serde_json::from_slice(&result.stdout)?)
    }

    async fn channel(&self) -> Result<()> {
        let decision = relay::command(
            self,
            &"0".repeat(64),
            None,
            serde_json::json!("channel"),
            Uuid::new_v4(),
        )
        .await;
        ensure!(
            decision.is_some_and(|value| value["allowed"] == true),
            "channel access denied"
        );
        Ok(())
    }

    async fn permit(
        &self,
        delivery_id: Uuid,
        id: &str,
        permission: Permission,
    ) -> Result<OffsetDateTime> {
        let request = Request {
            delivery_id,
            scope: self.scope.clone(),
            handoff_id: id.into(),
            permission,
            nonce: Uuid::new_v4(),
        };
        let permit = self
            .grants
            .current(&request)
            .await
            .ok_or_else(|| anyhow::anyhow!("permission unavailable"))?;
        ensure!(
            permit.request == request && permit.expires > OffsetDateTime::now_utc(),
            "permission denied"
        );
        Ok(permit.expires)
    }

    async fn task(&self, id: &str) -> Result<Task> {
        let s = self.scope;
        ensure!(
            canonical(&s.owner_key)
                && canonical(&s.gateway)
                && s.gateway != s.owner_key
                && canonical(&s.root)
                && !s.channel.is_nil(),
            "invalid hosted scope"
        );
        self.channel().await?;
        // speakers verifies each persisted kind-9 event and signed thread bounds.
        let [row]: [Speaker; 1] = self
            .command(
                "speakers",
                vec![format!("--channel={}", s.channel), format!("--event={id}")],
            )
            .await?;
        ensure!(
            row.id == id
                && row.root == s.root
                && row.author == s.owner_key
                && row.kind == 9
                && !row.agent,
            "owner intent required"
        );
        let task: Task = serde_json::from_str(&row.content)?;
        ensure!(
            task.operation == "order-up.enqueue.v1"
                && task.channel == s.channel
                && task.root == s.root
                && task.owner == s.owner
                && task.repository == s.repository
                && task.target == s.target,
            "intent scope mismatch"
        );
        Ok(task)
    }
}

// Keep the authority private so a read-only delivery cannot be promoted by callers.
struct Authority<'a>(&'a Hosted<'a>, Uuid);

#[async_trait::async_trait]
impl IntentAuthority for Authority<'_> {
    async fn resolve(&self, id: &str, access: Access) -> Result<VerifiedTask> {
        let host = self.0;
        let task = host.task(id).await?;
        let permission = match access {
            Access::Admit => Permission::Dispatch,
            Access::Lookup => Permission::Lookup,
        };
        let expires = host.permit(self.1, id, permission).await?;
        // Do not use the channel decision from before the event and grant reads.
        host.channel().await?;
        ensure!(expires > OffsetDateTime::now_utc(), "expired");
        Ok(VerifiedTask {
            delivery: Some(DeliveryBinding {
                community: host.scope.community,
                destination: host.scope.destination,
                gateway: host.scope.gateway.clone(),
                delivery_id: self.1,
                planning_scope: host.scope.build_scope()?.scope_hash,
            }),
            handoff_id: id.into(),
            author: host.scope.owner_key.clone(),
            channel: task.channel,
            root: task.root,
            owner: task.owner,
            repository: task.repository,
            target_id: task.target,
            title: task.title,
            instructions: task.instructions,
            valid_until: Some(expires),
        })
    }

    async fn authorize_run(&self, id: &str, run: &str) -> Result<()> {
        self.0.permit(self.1, id, Permission::Lookup).await?;
        let expires = self
            .0
            .permit(self.1, id, Permission::ReadRun(run.into()))
            .await?;
        self.0.channel().await?;
        ensure!(expires > OffsetDateTime::now_utc(), "expired");
        Ok(())
    }
}

#[derive(Clone, serde::Serialize)]
pub struct DeliveryBinding {
    // Preserve the historical hosted task fingerprint for lookup and launch.
    #[serde(skip)]
    pub(super) planning_scope: String,
    community: Uuid,
    destination: Uuid,
    gateway: String,
    delivery_id: Uuid,
}

impl BuzzIntake<'_> {
    /// None covers disabled, pending, missing and denied. Never fall back to
    /// unbound enqueue or disclose a run ID from an error.
    pub async fn hosted(
        &self,
        host: Option<&Hosted<'_>>,
        delivery: Delivery,
        handoff_id: &str,
    ) -> Option<String> {
        let host = host?;
        if matches!(
            delivery,
            Delivery::Import | Delivery::Attach | Delivery::Replay
        ) || !canonical(handoff_id)
            || host.scope.community.is_nil()
            || host.scope.destination.is_nil()
        {
            return None;
        }
        let original = host.originals?.find(host.scope, handoff_id).await?;
        if original.scope != *host.scope
            || original.handoff_id != handoff_id
            || original.delivery_id.is_nil()
        {
            return None;
        }
        let authority = Authority(host, original.delivery_id);
        match delivery {
            Delivery::Original => {
                self.claim_reviewer(host.scope, handoff_id).await.ok()?;
                self.admit(&authority, handoff_id).await.ok()
            }
            Delivery::ReplyLost | Delivery::Reconnect => {
                self.lookup(&authority, handoff_id).await.ok().flatten()
            }
            Delivery::Import | Delivery::Attach | Delivery::Replay => None,
        }
    }
}

pub mod planning;
mod relay;
pub mod review;
pub use relay::reconcile;
