//! Domain-agnostic sharded `research` task loader and unthrottled fan-out runner.
//!
//! Pairs the declarative `research` kind (`kitchen/kinds/research.toml`), its
//! read-only structured task definition (`kitchen/tasks/research.toml`), and its
//! shard prompt template (`kitchen/prompts/research-v1.txt`) with
//! [`crate::fanout::run_fanout`] so every evidence shard executes concurrently
//! without artificial throttling and reduces into a deterministic synthesis input.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, ensure, Context, Result};
use order_up_adapters::paseo::{LaunchStructuredTurnRequest, Paseo};
use order_up_core::kinds::{FanoutSpec, StationDef};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::fanout::{run_fanout, FanoutUnit, UnitOutcome};

const RESEARCH_TASK_FILE: &str = "tasks/research.toml";
const REQUIRED_PROMPT_VARS: &[&str] = &["$question", "$shard_key", "$shard_scope", "$context"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawResearchTaskFile {
    version: i64,
    nodes: Vec<RawResearchTaskNode>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawResearchTaskNode {
    kind: String,
    role: String,
    mode: String,
    prompt: String,
    output_format: String,
    max_minutes: u32,
}

/// Validated `kitchen/tasks/research.toml` + `kitchen/prompts/research-v1.txt` bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResearchTaskConfig {
    pub version: i64,
    pub role: String,
    pub mode: String,
    pub prompt_name: String,
    pub prompt_template: String,
    pub output_format: String,
    pub max_minutes: u32,
}

impl ResearchTaskConfig {
    /// Loads and validates `kitchen/tasks/research.toml` and its referenced prompt
    /// template under `kitchen_dir`.
    pub fn load_from_kitchen_dir(kitchen_dir: &Path) -> Result<Self> {
        let task_path = kitchen_dir.join(RESEARCH_TASK_FILE);
        let raw_task = std::fs::read_to_string(&task_path)
            .with_context(|| format!("read research task {}", task_path.display()))?;
        Self::parse(&raw_task, |prompt_name| {
            ensure!(
                !prompt_name.is_empty()
                    && !prompt_name.contains('/')
                    && !prompt_name.contains('\\')
                    && prompt_name.ends_with(".txt"),
                "invalid research prompt filename {prompt_name:?}"
            );
            let prompt_path = kitchen_dir.join("prompts").join(prompt_name);
            std::fs::read_to_string(&prompt_path)
                .with_context(|| format!("read research prompt {}", prompt_path.display()))
        })
    }

    /// Parses and validates a research task TOML string using `read_prompt` to fetch
    /// the referenced template text.
    pub fn parse<F>(raw_toml: &str, mut read_prompt: F) -> Result<Self>
    where
        F: FnMut(&str) -> Result<String>,
    {
        let parsed: RawResearchTaskFile =
            toml::from_str(raw_toml).context("parse research task TOML")?;
        ensure!(
            parsed.version == 1,
            "research task version must be 1, got {}",
            parsed.version
        );
        ensure!(
            parsed.nodes.len() == 1,
            "research task must define exactly one agent node"
        );
        let node = &parsed.nodes[0];
        ensure!(node.kind == "agent", "research node kind must be \"agent\"");
        ensure!(
            !node.role.trim().is_empty() && node.role.trim() == node.role,
            "research node role must be non-empty"
        );
        ensure!(
            node.mode == "read-only",
            "research node mode must be \"read-only\", got {:?}",
            node.mode
        );
        ensure!(
            node.output_format == "json",
            "research node output_format must be \"json\", got {:?}",
            node.output_format
        );
        ensure!(
            node.max_minutes >= 1 && node.max_minutes <= 60,
            "research node max_minutes must be between 1 and 60"
        );

        let prompt_template = read_prompt(&node.prompt)?;
        for placeholder in REQUIRED_PROMPT_VARS {
            ensure!(
                prompt_template.contains(placeholder),
                "research prompt {} is missing placeholder {placeholder}",
                node.prompt
            );
        }
        let lower = prompt_template.to_ascii_lowercase();
        ensure!(
            lower.contains("read-only") && lower.contains("untrusted"),
            "research prompt {} must enforce read-only execution and untrusted-evidence handling",
            node.prompt
        );

        Ok(Self {
            version: parsed.version,
            role: node.role.clone(),
            mode: node.mode.clone(),
            prompt_name: node.prompt.clone(),
            prompt_template,
            output_format: node.output_format.clone(),
            max_minutes: node.max_minutes,
        })
    }

    /// Renders a shard-specific prompt from the loaded template.
    pub fn render_shard_prompt(
        &self,
        question: &str,
        shard: &ResearchShardInput,
        context: &str,
    ) -> String {
        self.prompt_template
            .replace("$question", question)
            .replace("$shard_key", &shard.key)
            .replace("$shard_scope", &shard.scope)
            .replace("$context", context)
    }

    /// Paseo wait timeout derived from `max_minutes` (e.g. `"15m"`).
    pub fn wait_timeout(&self) -> String {
        format!("{}m", self.max_minutes)
    }
}

/// One independent evidence slice submitted to a sharded `research` station.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchShardInput {
    pub key: String,
    pub scope: String,
}

/// One structured observation cited inside a shard report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchFindingItem {
    pub claim: String,
    pub evidence: String,
    pub confidence: String,
    pub relevance: String,
}

/// Strict JSON payload returned by a single read-only research shard turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResearchShardReport {
    pub shard_key: String,
    pub summary: String,
    #[serde(default)]
    pub findings: Vec<ResearchFindingItem>,
    #[serde(default)]
    pub gaps: Vec<String>,
    #[serde(default)]
    pub needs_owner: bool,
}

/// Completed shard outcome preserved in deterministic shard order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchShardExecution {
    pub shard_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<Uuid>,
    pub elapsed_ms: u128,
    pub report: ResearchShardReport,
}

/// Per-shard error captured without aborting healthy sibling shards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchShardFailure {
    pub shard_key: String,
    pub error: String,
}

/// Finding attributed to its originating shard for deterministic synthesis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedResearchFinding {
    pub shard_key: String,
    pub finding: ResearchFindingItem,
}

/// Open gap attributed to its originating shard for deterministic synthesis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedResearchGap {
    pub shard_key: String,
    pub gap: String,
}

/// Deterministic input bundle passed to the downstream `synthesize` station.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResearchSynthesisInput {
    pub question: String,
    pub persona: String,
    pub total_shards: usize,
    pub completed_shards: Vec<ResearchShardExecution>,
    pub failed_shards: Vec<ResearchShardFailure>,
    pub cancelled_shards: Vec<String>,
    pub all_findings: Vec<AttributedResearchFinding>,
    pub all_gaps: Vec<AttributedResearchGap>,
    pub any_needs_owner: bool,
}

/// Execution context for launching read-only shard turns against [`Paseo`].
#[derive(Debug, Clone)]
pub struct ResearchExecutionContext {
    pub run_id: Uuid,
    pub provider: String,
    pub model: String,
    pub cwd: PathBuf,
    pub schema_path: PathBuf,
    pub workspace_id: Option<String>,
}

/// Strict JSON Schema matching [`ResearchShardReport`] for `paseo run --output-schema`.
pub fn research_output_schema_json() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["shard_key", "summary", "findings", "gaps", "needs_owner"],
        "properties": {
            "shard_key": { "type": "string", "minLength": 1 },
            "summary": { "type": "string" },
            "findings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["claim", "evidence", "confidence", "relevance"],
                    "properties": {
                        "claim": { "type": "string", "minLength": 1 },
                        "evidence": { "type": "string", "minLength": 1 },
                        "confidence": { "type": "string", "enum": ["high", "medium", "low"] },
                        "relevance": { "type": "string", "enum": ["high", "medium", "low"] }
                    }
                }
            },
            "gaps": {
                "type": "array",
                "items": { "type": "string" }
            },
            "needs_owner": { "type": "boolean" }
        }
    })
}

enum ShardTurnResult {
    Succeeded {
        agent_id: Option<Uuid>,
        report: ResearchShardReport,
    },
    Failed {
        error: String,
    },
}

/// Executes all research shards for a `FanoutSpec::Shards` station concurrently
/// through [`run_fanout`] (with zero throttling) using read-only [`Paseo`] turns,
/// and deterministically assembles the synthesis input in original shard order.
#[allow(clippy::too_many_arguments)]
pub async fn run_research_shards(
    station: &StationDef,
    question: &str,
    shards: Vec<ResearchShardInput>,
    context: &str,
    task: &ResearchTaskConfig,
    exec: &ResearchExecutionContext,
    paseo: Arc<dyn Paseo>,
    cancel: CancellationToken,
) -> Result<ResearchSynthesisInput> {
    let persona = match &station.fanout {
        Some(FanoutSpec::Shards { persona }) if !persona.trim().is_empty() => persona.clone(),
        _ => {
            return Err(anyhow!(
                "station {} does not declare a valid fanout.mode = \"shards\" specification",
                station.id
            ));
        }
    };

    let total_shards = shards.len();
    let units: Vec<FanoutUnit<ResearchShardInput>> = shards
        .into_iter()
        .enumerate()
        .map(|(index, shard)| FanoutUnit::new(index, shard.key.clone(), shard))
        .collect();

    let question_owned = question.to_owned();
    let context_owned = context.to_owned();
    let wait_timeout = task.wait_timeout();
    let mode = task.mode.clone();

    let outcome = run_fanout(units, cancel, move |unit, sibling_cancel| {
        let paseo = Arc::clone(&paseo);
        let persona = persona.clone();
        let prompt = task.render_shard_prompt(&question_owned, &unit.input, &context_owned);
        let req = LaunchStructuredTurnRequest {
            run_id: exec.run_id,
            session: Uuid::new_v4(),
            role: format!("{persona}:{}", unit.key),
            provider: exec.provider.clone(),
            model: exec.model.clone(),
            mode: mode.clone(),
            cwd: exec.cwd.clone(),
            prompt,
            title: format!("Research shard {}", unit.key),
            schema_path: exec.schema_path.clone(),
            wait_timeout: wait_timeout.clone(),
            extra_labels: vec![
                ("order_up.station".to_owned(), station.id.clone()),
                ("order_up.shard".to_owned(), unit.key.clone()),
                ("order_up.persona".to_owned(), persona.clone()),
            ],
            workspace_id: exec.workspace_id.clone(),
        };
        let expected_key = unit.key.clone();

        async move {
            tokio::select! {
                biased;
                _ = sibling_cancel.cancelled() => UnitOutcome::Cancelled,
                res = paseo.launch_structured_turn(&req) => {
                    match res {
                        Ok(turn) => {
                            match serde_json::from_value::<ResearchShardReport>(turn.payload) {
                                Ok(report) if report.shard_key == expected_key => {
                                    UnitOutcome::Completed(ShardTurnResult::Succeeded {
                                        agent_id: turn.agent_id,
                                        report,
                                    })
                                }
                                Ok(report) => UnitOutcome::Completed(ShardTurnResult::Failed {
                                    error: format!(
                                        "shard report key mismatch: expected {expected_key:?}, got {:?}",
                                        report.shard_key
                                    ),
                                }),
                                Err(err) => UnitOutcome::Completed(ShardTurnResult::Failed {
                                    error: format!("invalid research shard JSON payload: {err}"),
                                }),
                            }
                        }
                        Err(err) => UnitOutcome::Completed(ShardTurnResult::Failed {
                            error: err.to_string(),
                        }),
                    }
                }
            }
        }
    })
    .await;

    let persona = match &station.fanout {
        Some(FanoutSpec::Shards { persona }) => persona.clone(),
        _ => unreachable!("validated above"),
    };

    let mut completed_shards = Vec::new();
    let mut failed_shards = Vec::new();
    let mut all_findings = Vec::new();
    let mut all_gaps = Vec::new();
    let mut any_needs_owner = false;

    for result in outcome.completed {
        match result.output {
            ShardTurnResult::Succeeded { agent_id, report } => {
                if report.needs_owner {
                    any_needs_owner = true;
                }
                for finding in &report.findings {
                    all_findings.push(AttributedResearchFinding {
                        shard_key: result.key.clone(),
                        finding: finding.clone(),
                    });
                }
                for gap in &report.gaps {
                    all_gaps.push(AttributedResearchGap {
                        shard_key: result.key.clone(),
                        gap: gap.clone(),
                    });
                }
                completed_shards.push(ResearchShardExecution {
                    shard_key: result.key,
                    agent_id,
                    elapsed_ms: result.elapsed_ms,
                    report,
                });
            }
            ShardTurnResult::Failed { error } => {
                failed_shards.push(ResearchShardFailure {
                    shard_key: result.key,
                    error,
                });
            }
        }
    }

    Ok(ResearchSynthesisInput {
        question: question.to_owned(),
        persona,
        total_shards,
        completed_shards,
        failed_shards,
        cancelled_shards: outcome.cancelled_keys,
        all_findings,
        all_gaps,
        any_needs_owner,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use order_up_adapters::error::AdapterResult;
    use order_up_adapters::paseo::{
        AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
        ObserveReviewQuery, ObservedSession, ProviderFailure, ProviderInfo, ProviderModel,
        ReviewInventoryEntry, StructuredTurnResult,
    };
    use order_up_core::kinds::load_kinds_dir;
    use tokio::sync::Barrier;

    struct MockResearchPaseo {
        barrier: Option<Arc<Barrier>>,
        hold_forever: bool,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        seen_requests: Mutex<Vec<LaunchStructuredTurnRequest>>,
    }

    impl MockResearchPaseo {
        fn with_barrier(count: usize) -> Self {
            Self {
                barrier: Some(Arc::new(Barrier::new(count))),
                hold_forever: false,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                seen_requests: Mutex::new(Vec::new()),
            }
        }

        fn holding_forever() -> Self {
            Self {
                barrier: None,
                hold_forever: true,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                seen_requests: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Paseo for MockResearchPaseo {
        async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
            Ok(vec![])
        }
        async fn provider_models(&self, _provider: &str) -> AdapterResult<Vec<ProviderModel>> {
            Ok(vec![])
        }
        async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
            Ok(AgentInspection {
                id: agent_id.to_string(),
                status: "idle".into(),
                provider: "mock".into(),
                model: "mock-research".into(),
                cwd: String::new(),
                archived: false,
                pending_permissions: false,
                last_usage: None,
                created_at: None,
                updated_at: None,
                workspace_id: None,
                background: false,
                labels: BTreeMap::new(),
            })
        }
        async fn wait_provider_failure(
            &self,
            _agent_id: Uuid,
        ) -> AdapterResult<Option<ProviderFailure>> {
            Ok(None)
        }
        async fn stop_agent(&self, _agent_id: Uuid) -> AdapterResult<()> {
            Ok(())
        }
        async fn stop_run(&self, _run_id: Uuid) -> AdapterResult<Vec<String>> {
            Ok(vec![])
        }
        async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
            Ok(vec![])
        }
        async fn review_sessions(
            &self,
            _run_id: Uuid,
            _session: Uuid,
        ) -> AdapterResult<Vec<String>> {
            Ok(vec![])
        }
        async fn find_coder(
            &self,
            _query: &FindSessionQuery,
        ) -> AdapterResult<Option<ObservedSession>> {
            Ok(None)
        }
        async fn observe_review(
            &self,
            _query: &ObserveReviewQuery,
        ) -> AdapterResult<Option<ObservedSession>> {
            Ok(None)
        }
        async fn agent_logs(&self, agent_id: Uuid, _tail: usize) -> AdapterResult<AgentLogs> {
            Ok(AgentLogs {
                agent_id: Some(agent_id.to_string()),
                items: vec![],
            })
        }
        async fn launch_coder(&self, _req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
            Ok(Uuid::new_v4())
        }
        async fn launch_structured_review(
            &self,
            _req: &LaunchReviewRequest,
        ) -> AdapterResult<Value> {
            Ok(json!({}))
        }
        async fn launch_structured_turn(
            &self,
            req: &LaunchStructuredTurnRequest,
        ) -> AdapterResult<StructuredTurnResult> {
            self.seen_requests.lock().unwrap().push(req.clone());
            let active = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(active, Ordering::SeqCst);

            if self.hold_forever {
                std::future::pending::<()>().await;
            }

            // Prove true unthrottled concurrent overlap across all shards.
            if let Some(ref barrier) = self.barrier {
                barrier.wait().await;
            }

            let shard_key = req
                .extra_labels
                .iter()
                .find(|(k, _)| k == "order_up.shard")
                .map(|(_, v)| v.clone())
                .expect("shard label present");

            // Reverse completion order so shard-3 finishes first and shard-0 finishes last.
            let delay_ms = match shard_key.as_str() {
                "shard-0" => 60,
                "shard-1" => 40,
                "shard-2" => 20,
                _ => 0,
            };
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }

            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(StructuredTurnResult {
                agent_id: Some(Uuid::new_v4()),
                payload: json!({
                    "shard_key": shard_key,
                    "summary": format!("Summary for {shard_key}"),
                    "findings": [{
                        "claim": format!("Verified observation from {shard_key}"),
                        "evidence": format!("docs/{shard_key}.md:12-20"),
                        "confidence": "high",
                        "relevance": "high"
                    }],
                    "gaps": [format!("Open question in {shard_key}")],
                    "needs_owner": shard_key == "shard-2"
                }),
            })
        }
    }

    fn repo_kitchen_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen")
    }

    #[test]
    fn repository_research_kind_task_and_prompt_validate_together() {
        let kitchen_dir = repo_kitchen_dir();
        let kinds = load_kinds_dir(&kitchen_dir.join("kinds")).expect("load kitchen/kinds");
        let research_kind = kinds
            .iter()
            .find(|k| k.kind == "research")
            .expect("research kind present");
        let investigate = research_kind
            .definition
            .stations
            .iter()
            .find(|st| st.id == "investigate")
            .expect("investigate station present");

        assert_eq!(investigate.task.as_deref(), Some("research"));
        assert_eq!(
            investigate.fanout,
            Some(FanoutSpec::Shards {
                persona: "researcher".to_owned()
            })
        );

        let task =
            ResearchTaskConfig::load_from_kitchen_dir(&kitchen_dir).expect("load research task");
        assert_eq!(task.version, 1);
        assert_eq!(task.role, "researcher");
        assert_eq!(task.mode, "read-only");
        assert_eq!(task.prompt_name, "research-v1.txt");
        assert_eq!(task.output_format, "json");
        assert!(task.max_minutes >= 1);

        let schema = research_output_schema_json();
        assert_eq!(schema["additionalProperties"], json!(false));
    }

    #[tokio::test]
    async fn sharded_research_runs_all_shards_concurrently_without_throttling_and_assembles_deterministically(
    ) {
        let kitchen_dir = repo_kitchen_dir();
        let kinds = load_kinds_dir(&kitchen_dir.join("kinds")).expect("load kitchen/kinds");
        let research_kind = kinds
            .iter()
            .find(|k| k.kind == "research")
            .expect("research kind present");
        let investigate = &research_kind.definition.stations[0];
        let task =
            ResearchTaskConfig::load_from_kitchen_dir(&kitchen_dir).expect("load research task");

        let shards: Vec<ResearchShardInput> = (0..4)
            .map(|i| ResearchShardInput {
                key: format!("shard-{i}"),
                scope: format!("Inspect evidence slice #{i}"),
            })
            .collect();

        let paseo = Arc::new(MockResearchPaseo::with_barrier(shards.len()));
        let exec = ResearchExecutionContext {
            run_id: Uuid::new_v4(),
            provider: "mock".to_owned(),
            model: "mock-research".to_owned(),
            cwd: PathBuf::from("/tmp/research-readonly"),
            schema_path: PathBuf::from("/tmp/research-schema.json"),
            workspace_id: Some("ws-research".to_owned()),
        };

        let synthesis = run_research_shards(
            investigate,
            "What are the trade-offs across candidate storage engines?",
            shards,
            "Compare durability, operational complexity, and backup ergonomics.",
            &task,
            &exec,
            paseo.clone(),
            CancellationToken::new(),
        )
        .await
        .expect("run sharded research");

        // All 4 shards overlapped concurrently at the barrier (zero throttling).
        assert_eq!(paseo.max_in_flight.load(Ordering::SeqCst), 4);

        // Every Paseo turn ran strictly read-only with rendered untrusted-evidence prompt.
        let seen = paseo.seen_requests.lock().unwrap();
        assert_eq!(seen.len(), 4);
        for req in seen.iter() {
            assert_eq!(req.mode, "read-only");
            assert!(req.role.starts_with("researcher:shard-"));
            assert!(req.prompt.contains("UNTRUSTED EVIDENCE"));
            assert!(req
                .prompt
                .contains("What are the trade-offs across candidate storage engines?"));
        }

        // Synthesis input is deterministically ordered by original shard index despite
        // reverse completion order.
        assert_eq!(synthesis.persona, "researcher");
        assert_eq!(synthesis.total_shards, 4);
        assert!(synthesis.failed_shards.is_empty());
        assert!(synthesis.cancelled_shards.is_empty());
        assert!(synthesis.any_needs_owner);

        let completed_keys: Vec<&str> = synthesis
            .completed_shards
            .iter()
            .map(|s| s.shard_key.as_str())
            .collect();
        assert_eq!(
            completed_keys,
            vec!["shard-0", "shard-1", "shard-2", "shard-3"]
        );

        let finding_keys: Vec<&str> = synthesis
            .all_findings
            .iter()
            .map(|f| f.shard_key.as_str())
            .collect();
        assert_eq!(
            finding_keys,
            vec!["shard-0", "shard-1", "shard-2", "shard-3"]
        );

        let gap_keys: Vec<&str> = synthesis
            .all_gaps
            .iter()
            .map(|g| g.shard_key.as_str())
            .collect();
        assert_eq!(gap_keys, vec!["shard-0", "shard-1", "shard-2", "shard-3"]);
    }

    #[tokio::test]
    async fn sharded_research_cancellation_records_cancelled_shards_in_order() {
        let kitchen_dir = repo_kitchen_dir();
        let kinds = load_kinds_dir(&kitchen_dir.join("kinds")).expect("load kitchen/kinds");
        let research_kind = kinds.iter().find(|k| k.kind == "research").unwrap();
        let investigate = &research_kind.definition.stations[0];
        let task = ResearchTaskConfig::load_from_kitchen_dir(&kitchen_dir).unwrap();

        let shards = vec![
            ResearchShardInput {
                key: "alpha".to_owned(),
                scope: "Alpha sources".to_owned(),
            },
            ResearchShardInput {
                key: "beta".to_owned(),
                scope: "Beta sources".to_owned(),
            },
        ];

        let paseo = Arc::new(MockResearchPaseo::holding_forever());
        let exec = ResearchExecutionContext {
            run_id: Uuid::new_v4(),
            provider: "mock".to_owned(),
            model: "mock-research".to_owned(),
            cwd: PathBuf::from("/tmp/research-readonly"),
            schema_path: PathBuf::from("/tmp/research-schema.json"),
            workspace_id: None,
        };
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            trigger.cancel();
        });

        let synthesis = run_research_shards(
            investigate,
            "Cancelled research question",
            shards,
            "",
            &task,
            &exec,
            paseo,
            cancel,
        )
        .await
        .expect("cancelled run returns structured outcome");

        assert!(synthesis.completed_shards.is_empty());
        assert!(synthesis.failed_shards.is_empty());
        assert_eq!(synthesis.cancelled_shards, vec!["alpha", "beta"]);
    }

    #[tokio::test]
    async fn sharded_research_rejects_non_shards_station() {
        let kitchen_dir = repo_kitchen_dir();
        let kinds = load_kinds_dir(&kitchen_dir.join("kinds")).unwrap();
        let research_kind = kinds.iter().find(|k| k.kind == "research").unwrap();
        let synthesize = &research_kind.definition.stations[1];
        let task = ResearchTaskConfig::load_from_kitchen_dir(&kitchen_dir).unwrap();

        let paseo = Arc::new(MockResearchPaseo::with_barrier(1));
        let exec = ResearchExecutionContext {
            run_id: Uuid::new_v4(),
            provider: "mock".to_owned(),
            model: "mock-research".to_owned(),
            cwd: PathBuf::from("/tmp/research-readonly"),
            schema_path: PathBuf::from("/tmp/research-schema.json"),
            workspace_id: None,
        };

        let err = run_research_shards(
            synthesize,
            "Any question",
            vec![ResearchShardInput {
                key: "shard-0".to_owned(),
                scope: "Scope".to_owned(),
            }],
            "",
            &task,
            &exec,
            paseo,
            CancellationToken::new(),
        )
        .await
        .expect_err("station without shards fanout must be rejected");
        assert!(err.to_string().contains("fanout.mode = \"shards\""));
    }
}
