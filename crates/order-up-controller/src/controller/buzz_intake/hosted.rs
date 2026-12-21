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

#[derive(Deserialize, PartialEq, Eq)]
#[serde(try_from = "String")]
enum TaskOperation {
    Enqueue,
    Lific,
}

impl TryFrom<String> for TaskOperation {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "order-up.enqueue.v1" => Ok(Self::Enqueue),
            "order-up.enqueue.lific.v1" => Ok(Self::Lific),
            _ => Err("unknown Order Up task operation"),
        }
    }
}

// Signed task payload. Ordinary thread text never implies an instruction.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    operation: TaskOperation,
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
        ensure!(relay::channel(self).await, "channel access denied");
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
        self.scoped_task(id, None).await
    }

    async fn scoped_task(&self, id: &str, approval: Option<&LificApproval>) -> Result<Task> {
        let task = self.signed_task(id).await?;
        ensure!(
            match approval {
                None => task.operation == TaskOperation::Enqueue,
                Some(a) => task.operation == TaskOperation::Lific && a.matches(&task),
            },
            "unapproved operation"
        );
        Ok(task)
    }

    async fn signed_task(&self, id: &str) -> Result<Task> {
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
            task.channel == s.channel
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
struct Authority<'a>(&'a Hosted<'a>, Uuid, Option<&'a LificApproval>);

#[async_trait::async_trait]
impl IntentAuthority for Authority<'_> {
    async fn resolve(&self, id: &str, access: Access) -> Result<VerifiedTask> {
        let host = self.0;
        let task = host.scoped_task(id, self.2).await?;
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
                lific_issue: self.2.map(|a| a.issue),
                lific_profile: self.2.map(|a| (a.project_key.clone(), a.branch.clone())),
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
        self.read_deadline(id, run).await.map(|_| ())
    }
}

impl Authority<'_> {
    async fn read_deadline(&self, id: &str, run: &str) -> Result<OffsetDateTime> {
        let lookup = self.0.permit(self.1, id, Permission::Lookup).await?;
        let expires = self
            .0
            .permit(self.1, id, Permission::ReadRun(run.into()))
            .await?;
        self.0.channel().await?;
        let deadline = lookup.min(expires);
        ensure!(deadline > OffsetDateTime::now_utc(), "expired");
        Ok(deadline)
    }
}

#[derive(Clone, serde::Serialize)]
pub struct DeliveryBinding {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) lific_issue: Option<i64>,
    #[serde(skip)]
    pub(super) lific_profile: Option<(String, String)>,
    // Preserve the historical hosted task fingerprint for lookup and launch.
    #[serde(skip)]
    pub(super) planning_scope: String,
    community: Uuid,
    destination: Uuid,
    gateway: String,
    delivery_id: Uuid,
}

/// Structured internal outcome for [`BuzzIntake::hosted`], logged internally
/// while keeping the public boundary opaque (`Option<String>`) so errors never
/// disclose run IDs or admission details to untrusted callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostedOutcome {
    Disabled,
    UnsupportedDelivery,
    InvalidRequest,
    OriginalNotFound,
    OriginalScopeMismatch,
    ClaimReviewerFailed(String),
    AdmitFailed(String),
    LookupFailed(String),
    NotFound,
    Run(String),
}

/// Structured internal outcome for [`BuzzIntake::lific`], preserving opaque
/// `Option<serde_json::Value>` externally while surfacing refusal causes to logs/tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LificOutcome {
    InvalidRequest,
    OriginalNotFound,
    OriginalScopeMismatch,
    TargetProfileMismatch,
    ClaimReviewerFailed(String),
    AdmitFailed(String),
    LookupFailed(String),
    RunNotFound,
    RunInvalid,
    PrEvidenceInvalid,
    DeadlineUnavailable,
    RunChangedConcurrently,
    DeadlineExpired,
    Evidence(serde_json::Value),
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
        match self.hosted_outcome(host, delivery, handoff_id).await {
            HostedOutcome::Run(run_id) => Some(run_id),
            HostedOutcome::Disabled | HostedOutcome::NotFound => None,
            HostedOutcome::UnsupportedDelivery => {
                tracing::debug!("hosted buzz intake ignored unsupported delivery mode");
                None
            }
            HostedOutcome::InvalidRequest => {
                tracing::debug!("hosted buzz intake rejected invalid handoff id or nil scope");
                None
            }
            HostedOutcome::OriginalNotFound => {
                tracing::debug!("hosted buzz intake: original delivery not found");
                None
            }
            HostedOutcome::OriginalScopeMismatch => {
                tracing::warn!("hosted buzz intake rejected: original scope/handoff mismatch");
                None
            }
            HostedOutcome::ClaimReviewerFailed(err) => {
                tracing::debug!(error = %err, "hosted buzz intake: reviewer claim failed");
                None
            }
            HostedOutcome::AdmitFailed(err) => {
                tracing::warn!(error = %err, "hosted buzz intake: admission failed");
                None
            }
            HostedOutcome::LookupFailed(err) => {
                tracing::debug!(error = %err, "hosted buzz intake: lookup failed");
                None
            }
        }
    }

    /// Execute hosted intake/lookup and return its structured outcome.
    pub async fn hosted_outcome(
        &self,
        host: Option<&Hosted<'_>>,
        delivery: Delivery,
        handoff_id: &str,
    ) -> HostedOutcome {
        let Some(host) = host else {
            return HostedOutcome::Disabled;
        };
        if matches!(
            delivery,
            Delivery::Import | Delivery::Attach | Delivery::Replay
        ) {
            return HostedOutcome::UnsupportedDelivery;
        }
        if !canonical(handoff_id)
            || host.scope.community.is_nil()
            || host.scope.destination.is_nil()
        {
            return HostedOutcome::InvalidRequest;
        }
        let Some(originals) = host.originals else {
            return HostedOutcome::OriginalNotFound;
        };
        let Some(original) = originals.find(host.scope, handoff_id).await else {
            return HostedOutcome::OriginalNotFound;
        };
        if original.scope != *host.scope
            || original.handoff_id != handoff_id
            || original.delivery_id.is_nil()
        {
            return HostedOutcome::OriginalScopeMismatch;
        }
        let authority = Authority(host, original.delivery_id, None);
        match delivery {
            Delivery::Original => {
                if let Err(err) = self.claim_reviewer(host.scope, handoff_id).await {
                    return HostedOutcome::ClaimReviewerFailed(format!("{err:#}"));
                }
                match self.admit(&authority, handoff_id).await {
                    Ok(run_id) => HostedOutcome::Run(run_id),
                    Err(err) => HostedOutcome::AdmitFailed(format!("{err:#}")),
                }
            }
            Delivery::ReplyLost | Delivery::Reconnect => {
                match self.lookup(&authority, handoff_id).await {
                    Ok(Some(run_id)) => HostedOutcome::Run(run_id),
                    Ok(None) => HostedOutcome::NotFound,
                    Err(err) => HostedOutcome::LookupFailed(format!("{err:#}")),
                }
            }
            Delivery::Import | Delivery::Attach | Delivery::Replay => {
                HostedOutcome::UnsupportedDelivery
            }
        }
    }
}

pub mod planning;
mod relay;
pub mod review;
pub(crate) use relay::pilot_enabled;
pub use relay::{reconcile, ReceiveOutcome};

/// Trusted host snapshot of a private backlog issue at confirmation. Never
/// construct from chat arguments. Keep the original snapshot for readback.
pub struct LificApproval {
    pub origin: String,
    pub project_key: String,
    pub branch: String,
    pub project: i64,
    pub issue: i64,
    pub seq: i64,
    pub title: String,
    pub work: String,
}

impl LificApproval {
    fn matches(&self, task: &Task) -> bool {
        let Ok(url) = reqwest::Url::parse(&self.origin) else {
            return false;
        };
        url.scheme() == "https"
            && url.origin().ascii_serialization() == self.origin
            && self.project > 0
            && self.issue > 0
            && self.seq > 0
            && self.title == task.title
            && !self.work.trim().is_empty()
            && task.instructions
                == format!(
                    "Lific issue: {} {} {} {}\n{}",
                    self.origin, self.project, self.issue, self.seq, self.work
                )
    }
}

impl BuzzIntake<'_> {
    /// In-process only. The hosted adapter supplies the verified snapshot.
    pub async fn lific(
        &self,
        host: &Hosted<'_>,
        delivery: Delivery,
        id: &str,
        a: &LificApproval,
    ) -> Option<serde_json::Value> {
        match self.lific_outcome(host, delivery, id, a).await {
            LificOutcome::Evidence(val) => Some(val),
            other => {
                tracing::debug!(outcome = ?other, "lific hosted intake returned no evidence");
                None
            }
        }
    }

    /// Execute in-process Lific hosted intake/readback and return its structured outcome.
    pub async fn lific_outcome(
        &self,
        host: &Hosted<'_>,
        delivery: Delivery,
        id: &str,
        a: &LificApproval,
    ) -> LificOutcome {
        let s = host.scope;
        if !canonical(id)
            || s.community.is_nil()
            || s.destination.is_nil()
            || !matches!(
                delivery,
                Delivery::Original | Delivery::ReplyLost | Delivery::Reconnect
            )
        {
            return LificOutcome::InvalidRequest;
        }
        let Some(originals) = host.originals else {
            return LificOutcome::OriginalNotFound;
        };
        let Some(original) = originals.find(s, id).await else {
            return LificOutcome::OriginalNotFound;
        };
        if original.scope != *s || original.handoff_id != id || original.delivery_id.is_nil() {
            return LificOutcome::OriginalScopeMismatch;
        }
        let registry = self.config.load_registry();
        let Some(profile) = registry.targets.get(&s.target) else {
            return LificOutcome::TargetProfileMismatch;
        };
        if profile.branch != a.branch || profile.project != a.project_key {
            return LificOutcome::TargetProfileMismatch;
        }
        let auth = Authority(host, original.delivery_id, Some(a));
        if delivery == Delivery::Original {
            if let Err(err) = self.claim_reviewer(s, id).await {
                return LificOutcome::ClaimReviewerFailed(format!("{err:#}"));
            }
            if let Err(err) = self.admit(&auth, id).await {
                return LificOutcome::AdmitFailed(format!("{err:#}"));
            }
        }
        let run = match self.lookup(&auth, id).await {
            Ok(Some(run_id)) => run_id,
            Ok(None) => return LificOutcome::RunNotFound,
            Err(err) => return LificOutcome::LookupFailed(format!("{err:#}")),
        };
        let Ok(Some(row)) = self.db.read_handle().run_by_id(&run).await else {
            return LificOutcome::RunNotFound;
        };
        if profile.digest() != row.profile_hash
            || profile.repository != s.repository
            || row.is_cancelled()
        {
            return LificOutcome::RunInvalid;
        }
        let mut evidence = serde_json::json!({
            "owner":s.owner_key,"channel":s.channel,"root":s.root,"repository":s.repository,
            "branch":profile.branch,"target":s.target,"handoff":id,"run":run,
            "origin":a.origin,"project":a.project,"issue":a.issue,"seq":a.seq,"stage":row.stage
        });
        if row.stage == "pr_open" {
            let Some(head) = row.head.as_ref() else {
                return LificOutcome::PrEvidenceInvalid;
            };
            let Some(url) = row.pr_url.as_deref() else {
                return LificOutcome::PrEvidenceInvalid;
            };
            let Ok((repo, number)) = order_up_adapters::github::parse_pr_url(url) else {
                return LificOutcome::PrEvidenceInvalid;
            };
            if !repo.eq_ignore_ascii_case(&s.repository)
                || row.published_head.as_ref() != Some(head)
                || head.len() != 40
                || !head.bytes().all(|c| c.is_ascii_hexdigit())
            {
                return LificOutcome::PrEvidenceInvalid;
            }
            evidence["pr"] = format!("https://github.com/{repo}/pull/{number}").into();
            evidence["head"] = head.to_ascii_lowercase().into();
        }
        let Ok(deadline) = auth.read_deadline(id, &run).await else {
            return LificOutcome::DeadlineUnavailable;
        };
        let Ok(Some(recheck_row)) = self.db.read_handle().run_by_id(&run).await else {
            return LificOutcome::RunChangedConcurrently;
        };
        if recheck_row != row {
            return LificOutcome::RunChangedConcurrently;
        }
        if deadline > OffsetDateTime::now_utc() {
            LificOutcome::Evidence(evidence)
        } else {
            LificOutcome::DeadlineExpired
        }
    }
}
