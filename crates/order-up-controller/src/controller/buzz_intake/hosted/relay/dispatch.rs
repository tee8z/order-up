//! Gateway-only subset of Ghost Kitchen's dispatch protocol. Keep owner
//! operations out of the controller and preserve the existing JSON shapes.
use super::*;
use serde::Serialize;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Enrollment {
    community: Uuid,
    destination: Uuid,
    owner_key: String,
    gateway: String,
    channel: Uuid,
    owner: String,
    target: String,
    repository: String,
}

impl From<&Scope> for Enrollment {
    fn from(s: &Scope) -> Self {
        Self {
            community: s.community,
            destination: s.destination,
            owner_key: s.owner_key.clone(),
            gateway: s.gateway.clone(),
            channel: s.channel,
            owner: s.owner.clone(),
            target: s.target.clone(),
            repository: s.repository.clone(),
        }
    }
}

pub(super) fn enrolled(root: &str) -> Option<Scope> {
    let pin: Enrollment =
        serde_json::from_str(&std::env::var("ORDER_UP_DISPATCH_SCOPE").ok()?).ok()?;
    if let Some(owner) = std::env::var_os("BUZZ_PASEO_OWNER") {
        if owner.to_str()? != pin.owner_key {
            return None;
        }
    }
    Some(Scope {
        community: pin.community,
        destination: pin.destination,
        owner_key: pin.owner_key,
        gateway: pin.gateway,
        channel: pin.channel,
        owner: pin.owner,
        target: pin.target,
        repository: pin.repository,
        root: root.into(),
    })
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Channel,
    Pending,
    Original,
    Take,
    Dispatch,
    Lookup,
    ReadRun(String),
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Query {
    scope: Enrollment,
    root: String,
    handoff_id: String,
    nonce: Uuid,
    // Even a null pin must be echoed explicitly.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    delivery_id: Option<Uuid>,
    action: Action,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision<T> {
    request: Query,
    caller: String,
    result: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Channel {
    allowed: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    handoff_id: String,
    root: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    delivery_id: Uuid,
    expires: i64,
}

impl Receipt {
    fn verify(self, expected: Option<Uuid>, now: OffsetDateTime) -> Option<(Uuid, OffsetDateTime)> {
        let expires = OffsetDateTime::from_unix_timestamp(self.expires).ok()?;
        (!self.delivery_id.is_nil()
            && expected.is_none_or(|id| id == self.delivery_id)
            && expires > now)
            .then_some((self.delivery_id, expires))
    }
}

async fn command<T: DeserializeOwned>(
    host: &Hosted<'_>,
    id: &str,
    delivery_id: Option<Uuid>,
    action: Action,
    nonce: Uuid,
) -> Option<T> {
    let request = Query {
        scope: host.scope.into(),
        root: host.scope.root.clone(),
        handoff_id: id.into(),
        delivery_id,
        action,
        nonce,
    };
    let wire = serde_json::to_string(&request).ok()?;
    let reply: Decision<T> = host
        .command("order-up", vec![format!("--request={wire}")])
        .await
        .ok()?;
    (reply.request == request && reply.caller == host.scope.gateway).then_some(reply.result)
}

pub(in super::super) async fn channel(host: &Hosted<'_>) -> bool {
    command::<Channel>(host, &"0".repeat(64), None, Action::Channel, Uuid::new_v4())
        .await
        .is_some_and(|decision| decision.allowed)
}

impl Relay<'_> {
    pub(super) async fn original(&self, scope: &Scope, id: &str) -> Option<Uuid> {
        let receipt: Receipt = command(
            &self.host(scope),
            id,
            None,
            Action::Original,
            Uuid::new_v4(),
        )
        .await?;
        Some(receipt.verify(None, OffsetDateTime::now_utc())?.0)
    }

    pub(super) async fn permission(&self, r: &Request) -> Option<OffsetDateTime> {
        let action = match &r.permission {
            Permission::Dispatch => Action::Dispatch,
            Permission::Lookup => Action::Lookup,
            Permission::ReadRun(run) => Action::ReadRun(run.clone()),
        };
        let pin = Some(r.delivery_id);
        let receipt: Receipt =
            command(&self.host(&r.scope), &r.handoff_id, pin, action, r.nonce).await?;
        Some(receipt.verify(pin, OffsetDateTime::now_utc())?.1)
    }

    pub(super) async fn pending(&self, mut scope: Scope) -> Option<Candidate> {
        let pending = command::<Option<Pending>>(
            &self.host(&scope),
            &scope.root,
            None,
            Action::Pending,
            Uuid::new_v4(),
        )
        .await??;
        if !canonical(&pending.handoff_id) || !canonical(&pending.root) {
            return None;
        }
        scope.root = pending.root;
        Some(Candidate {
            scope,
            id: pending.handoff_id,
        })
    }
}

pub(super) struct Candidate {
    scope: Scope,
    id: String,
}

/// The database has recorded this attempt. Never reconstruct it on restart.
pub(super) struct Claimed(Candidate);

impl Candidate {
    pub(super) async fn claim(self, intake: &BuzzIntake<'_>, relay: &Relay<'_>) -> Option<Claimed> {
        if pilot_enabled() {
            pilot_approval(intake.config, &relay.host(&self.scope), &self.id, true).await?;
        }
        let mut claim = self.scope.build_scope().ok()?;
        claim.claim_reviewer = intake.claim_reviewer(&self.scope, &self.id).await.ok()?;
        intake
            .db
            .begin_buzz_claim(claim, self.id.clone())
            .await
            .ok()?
            .then_some(Claimed(self))
    }
}

impl Claimed {
    /// Consume the attempt even on transport failure. Only a fresh receipt
    /// matching the independently recovered original can reach admission.
    pub(super) async fn take(self, relay: &Relay<'_>) -> Option<Original> {
        let Candidate { scope, id } = self.0;
        let receipt: Receipt =
            command(&relay.host(&scope), &id, None, Action::Take, Uuid::new_v4()).await?;
        let (delivery_id, expires) = receipt.verify(None, OffsetDateTime::now_utc())?;
        let original = relay.find(&scope, &id).await?;
        (delivery_id == original.delivery_id && expires > OffsetDateTime::now_utc())
            .then_some(original)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::{command::CommandOutput, AdapterResult};
    use serde_json::json;

    fn scope() -> Scope {
        Scope {
            community: Uuid::new_v4(),
            destination: Uuid::new_v4(),
            owner_key: "a".repeat(64),
            gateway: "b".repeat(64),
            channel: Uuid::new_v4(),
            root: "0".repeat(64),
            owner: "operator".into(),
            target: "demo".into(),
            repository: "example/demo".into(),
        }
    }

    struct Gateway {
        taken: Uuid,
        original: Uuid,
    }

    #[async_trait::async_trait]
    impl CommandRunner for Gateway {
        async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
            let req: Value = serde_json::from_str(
                spec.args
                    .last()
                    .unwrap()
                    .strip_prefix("--request=")
                    .unwrap(),
            )
            .unwrap();
            assert!(req["scope"].get("root").is_none());
            assert_eq!(req.get("delivery_id"), Some(&Value::Null));
            let result = match req["action"].as_str().unwrap() {
                "pending" => {
                    assert_eq!(req["root"], "0".repeat(64));
                    json!({"root":"c".repeat(64),"handoff_id":"d".repeat(64)})
                }
                action @ ("take" | "original") => {
                    assert_eq!(req["root"], "c".repeat(64));
                    assert_eq!(req["handoff_id"], "d".repeat(64));
                    let id = if action == "take" {
                        self.taken
                    } else {
                        self.original
                    };
                    json!({"delivery_id":id,"expires":OffsetDateTime::now_utc().unix_timestamp()+60})
                }
                other => panic!("unexpected action {other}"),
            };
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: serde_json::to_vec(
                    &json!({"caller":req["scope"]["gateway"],"request":req,"result":result}),
                )
                .unwrap(),
                stderr: vec![],
            })
        }
        async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn take_requires_the_same_durable_original() {
        let taken = Uuid::new_v4();
        for original in [taken, Uuid::new_v4()] {
            let gateway = Gateway { taken, original };
            let relay = Relay(&gateway);
            let candidate = relay.pending(scope()).await.unwrap();
            let recovered = Claimed(candidate).take(&relay).await;
            assert_eq!(
                recovered.map(|o| o.delivery_id),
                (taken == original).then_some(taken)
            );
        }
    }

    #[test]
    fn receipts_reject_wrong_shapes_expiry_and_wrong_pins() {
        let id = Uuid::new_v4();
        for invalid in [
            json!({"allowed":true}),
            json!({"delivery_id":id}),
            json!({"delivery_id":id,"expires":10,"allowed":true}),
            json!({"delivery_id":id,"expires":"10"}),
        ] {
            assert!(serde_json::from_value::<Receipt>(invalid).is_err());
        }
        let now = OffsetDateTime::UNIX_EPOCH;
        let verify = |delivery_id, expires| {
            Receipt {
                delivery_id,
                expires,
            }
            .verify(Some(id), now)
        };
        assert!(verify(id, 0).is_none());
        assert!(verify(Uuid::nil(), 10).is_none());
        assert!(verify(Uuid::new_v4(), 10).is_none());
        assert_eq!(
            verify(id, 10),
            Some((id, now + time::Duration::seconds(10)))
        );
    }

    #[test]
    fn read_run_keeps_external_tag_and_owner_actions_are_unavailable() {
        let run = Uuid::new_v4().to_string();
        assert_eq!(
            serde_json::to_value(Action::ReadRun(run.clone())).unwrap(),
            json!({"read_run":run})
        );
        for bad in [
            json!("revoke_read"),
            json!("revoke_dispatch"),
            json!({"reserve":{}}),
        ] {
            assert!(serde_json::from_value::<Action>(bad).is_err());
        }
        let mut pin = serde_json::to_value(Enrollment::from(&scope())).unwrap();
        pin["root"] = json!("0".repeat(64));
        assert!(serde_json::from_value::<Enrollment>(pin).is_err());
    }
}
