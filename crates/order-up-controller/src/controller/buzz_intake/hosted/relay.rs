//! Trusted local configuration plus the gateway's authenticated Buzz CLI.
//! No owner operation is reachable through this adapter.
use super::*;
use crate::pipeline::PipelineContext;
use order_up_core::model::RunRow;
use serde_json::{json, Value};

struct Relay<'a>(&'a dyn CommandRunner);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    request: Value,
    caller: String,
    result: Value,
}

fn enrolled(root: &str) -> Option<Scope> {
    let mut value: Value =
        serde_json::from_str(&std::env::var("ORDER_UP_DISPATCH_SCOPE").ok()?).ok()?;
    if value
        .as_object_mut()?
        .insert("root".into(), json!(root))
        .is_some()
    {
        return None;
    }
    let scope: Scope = serde_json::from_value(value).ok()?;
    // Reject disagreement with a separately configured daemon owner.
    if let Some(owner) = std::env::var_os("BUZZ_PASEO_OWNER") {
        if owner.to_str()? != scope.owner_key {
            return None;
        }
    }
    Some(scope)
}

pub(super) async fn command(
    host: &Hosted<'_>,
    id: &str,
    delivery: Option<Uuid>,
    action: Value,
    nonce: Uuid,
) -> Option<Value> {
    let scope = host.scope;
    let mut pin = serde_json::to_value(scope).ok()?;
    pin.as_object_mut()?.remove("root");
    let request = json!({"scope":pin,"handoff_id":id,"root":scope.root,"nonce":nonce,
        "delivery_id":delivery,"action":action});
    let reply: Decision = host
        .command("order-up", vec![format!("--request={request}")])
        .await
        .ok()?;
    (reply.request == request && reply.caller == scope.gateway).then_some(reply.result)
}

impl Relay<'_> {
    fn host<'a>(&'a self, scope: &'a Scope) -> Hosted<'a> {
        Hosted {
            originals: Some(self),
            scope,
            runner: self.0,
            grants: self,
        }
    }
    async fn check(
        &self,
        scope: &Scope,
        id: &str,
        delivery: Option<Uuid>,
        action: Value,
        nonce: Uuid,
    ) -> Option<(Uuid, OffsetDateTime)> {
        let result = command(&self.host(scope), id, delivery, action, nonce).await?;
        let receipt: Uuid = serde_json::from_value(result["delivery_id"].clone()).ok()?;
        let expires = OffsetDateTime::from_unix_timestamp(result["expires"].as_i64()?).ok()?;
        (!receipt.is_nil()
            && delivery.is_none_or(|expected| expected == receipt)
            && expires > OffsetDateTime::now_utc())
        .then_some((receipt, expires))
    }
}

#[async_trait::async_trait]
impl Originals for Relay<'_> {
    async fn find(&self, scope: &Scope, id: &str) -> Option<Original> {
        let (delivery_id, _) = self
            .check(scope, id, None, json!("original"), Uuid::new_v4())
            .await?;
        Some(Original {
            scope: scope.clone(),
            handoff_id: id.into(),
            delivery_id,
        })
    }
}

#[async_trait::async_trait]
impl Grants for Relay<'_> {
    async fn current(&self, r: &Request) -> Option<Permit> {
        let action = match &r.permission {
            Permission::Dispatch => json!("dispatch"),
            Permission::Lookup => json!("lookup"),
            Permission::ReadRun(run) => json!({"read_run":run}),
        };
        let (_, expires) = self
            .check(
                &r.scope,
                &r.handoff_id,
                Some(r.delivery_id),
                action,
                r.nonce,
            )
            .await?;
        Some(Permit {
            request: r.clone(),
            expires,
        })
    }
}

impl BuzzIntake<'_> {
    /// One native scheduler callback. The relay returns a success to exactly
    /// one take. Never retry an uncertain take or synthesize it from a lookup.
    pub async fn receive_one(&self, runner: &dyn CommandRunner) -> Option<()> {
        let placeholder = "0".repeat(64);
        let mut scope = enrolled(&placeholder)?;
        if scope.owner != self.config.owner
            || self
                .config
                .load_registry()
                .targets
                .get(&scope.target)?
                .repository
                != scope.repository
        {
            return None;
        }
        let relay = Relay(runner);
        let pending = command(
            &relay.host(&scope),
            &placeholder,
            None,
            json!("pending"),
            Uuid::new_v4(),
        )
        .await?;
        let id = pending["handoff_id"].as_str()?;
        scope.root = pending["root"].as_str()?.to_owned();
        if !canonical(id) || !canonical(&scope.root) {
            return None;
        }
        let mut claim = scope.build_scope().ok()?;
        claim.claim_reviewer = self.claim_reviewer(&scope, id).await.ok()?;
        // Commit the attempt before sending. A transport failure cannot
        // establish whether the relay committed, even after process restart.
        if !self.db.begin_buzz_claim(claim, id.to_owned()).await.ok()? {
            return None;
        }
        let (receipt, expires) = relay
            .check(&scope, id, None, json!("take"), Uuid::new_v4())
            .await?;
        let host = relay.host(&scope);
        let original = relay.find(&scope, id).await?;
        if receipt != original.delivery_id || expires <= OffsetDateTime::now_utc() {
            return None;
        }
        self.admit(&Authority(&host, receipt), id).await.ok()?;
        Some(())
    }

    /// Public reconciliation cannot start a run, even on an explicit miss.
    pub async fn relay_delivery(
        &self,
        runner: &dyn CommandRunner,
        delivery: Delivery,
        root: &str,
        id: &str,
    ) -> Option<String> {
        if !matches!(delivery, Delivery::Reconnect | Delivery::ReplyLost) {
            return None;
        }
        let scope = enrolled(root)?;
        self.hosted(Some(&Relay(runner).host(&scope)), delivery, id)
            .await
    }
}

/// Operator readback after an ambiguous take. Only an authorized miss
/// produces pending. No writer, scheduler or retry path is opened here.
pub async fn reconcile(
    config: &crate::ControllerConfig,
    root: &str,
    id: &str,
) -> Result<Option<String>> {
    ensure!(canonical(root) && canonical(id), "invalid intent");
    let scope = enrolled(root).ok_or_else(|| anyhow::anyhow!("not enrolled"))?;
    let runner = order_up_adapters::command::TokioCommandRunner::new();
    let relay = Relay(&runner);
    let host = relay.host(&scope);
    let original = relay
        .find(&scope, id)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing delivery"))?;
    let auth = Authority(&host, original.delivery_id);
    let (intent, _, _) = BuzzIntake::resolve_for(config, &auth, id, Access::Lookup).await?;
    let db = order_up_db::OrderUpReadDb::open(&config.state.join("runs.sqlite3")).await?;
    let found = db.lookup_buzz_intent(&intent).await?;
    db.close().await;
    if let Some(run) = &found {
        auth.authorize_run(id, run).await?;
    } else {
        host.permit(original.delivery_id, id, Permission::Lookup)
            .await?;
    }
    Ok(found)
}

impl PipelineContext {
    /// Check current permission. Callers must never cache this decision.
    pub async fn buzz_execution_allowed(&self, run: &RunRow) -> Result<bool> {
        let Some((id, root)) = self.db.buzz_origin(&run.id).await? else {
            return Ok(true);
        };
        if self.db.buzz_review(&run.id).await?.is_some()
            && (self.review_authority.is_none() || !self.review_route_supported(&run.target_id))
        {
            return Ok(false);
        }
        let Some(scope) = enrolled(&root) else {
            return Ok(false);
        };
        let relay = Relay(self.runner.as_ref());
        let Some(original) = relay.find(&scope, &id).await else {
            return Ok(false);
        };
        let host = relay.host(&scope);
        let intake = BuzzIntake::new(&self.config, &self.db);
        // Reconstruct and compare the entire admission fingerprint, including
        // destination, original delivery, task and current target profile.
        let Ok((intent, task, profile)) = intake
            .resolve(&Authority(&host, original.delivery_id), &id, Access::Admit)
            .await
        else {
            return Ok(false);
        };
        let matches = run.profile_hash == profile
            && run.target_id == task.target_id
            && run.title == task.title
            && run.instructions == task.instructions
            && self.db.lookup_buzz_intent(&intent).await?.as_deref() == Some(&run.id)
            && intent
                .valid_until
                .is_some_and(|t| t > OffsetDateTime::now_utc());
        if !matches {
            return Ok(false);
        }
        // Last awaited operation before returning control to the launcher.
        Ok(host
            .permit(original.delivery_id, &id, Permission::Dispatch)
            .await
            .is_ok())
    }
}
