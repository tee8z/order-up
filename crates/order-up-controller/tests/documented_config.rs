//! Exercise the configuration snippets readers copy into config.json and Nix-generated agents.toml.

use order_up_adapters::paseo::ProviderInfo;
use order_up_controller::benchmark::spec::AdvisorCheckpoint;
use order_up_controller::builder_watcher::{select_watcher_actor, BuilderWatcherConfig};
use order_up_controller::config::{AgentPolicy, ControllerConfig, RemoteVerifier};
use order_up_core::config::RuntimeMode;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn load_example(file: &str, heading: &str) -> ControllerConfig {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let doc = std::fs::read_to_string(root.join(file)).unwrap();
    let section = doc.split_once(heading).expect("documented section").1;
    let section = section.split("\n## ").next().unwrap();
    let json = section.split_once("```json\n").expect("JSON example").1;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    std::fs::write(&path, json.split_once("\n```").unwrap().0).unwrap();
    ControllerConfig::from_json_file(&path).unwrap()
}

#[test]
fn local_example_uses_controller_state_and_local_runtime() {
    let cfg = load_example("README.md", "## Configuring it");
    assert_eq!(cfg.runtime, RuntimeMode::Local);
    assert!(cfg.state.ends_with(".local/state/order-up"));
    assert!(!cfg.owner.is_empty());
}

#[test]
fn hosted_example_requires_checks_and_limits_daemon_permissions() {
    let cfg = load_example("docs/buzz-paseo.md", "## Configure the controller");
    assert_eq!(cfg.runtime, RuntimeMode::Remote);
    assert!(cfg.remote_ci_require_checks);
    assert_eq!(
        cfg.remote_ci_required_actions_check,
        Some(order_up_core::config::ActionsCheckGate::from("CI Result"))
    );
    assert_eq!(cfg.remote_verifier, RemoteVerifier::ForgeCi);
    assert_eq!(cfg.remote_verifier_template, None);
    assert!(!cfg.github_write_enabled);
    assert_eq!(
        cfg.projects_file.as_deref(),
        Some(Path::new("/data/order-up/projects.toml"))
    );
}

#[test]
fn nix_generated_model_tier_agents_toml_parses_through_agent_policy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("agents.toml");
    // Mirrors the exact schema emitted by `nix/order-up-cook-registry.nix`.
    std::fs::write(
        &path,
        r#"
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-claude", "kitchen-gemini"]
version = 2

[advisor_policy]
checkpoints = ["plan_lock", "repeated_error"]
enabled = true
kinds = ["feature"]
max_calls = 2
require_other_family = true
retry_diagnosis = true
targets = ["order-up"]

[defaults]
advisor = ["kitchen-claude", "kitchen-codex"]
coder = ["kitchen-codex", "kitchen-claude", "kitchen-gemini"]
recon = ["kitchen-gemini", "kitchen-claude"]
reviewer = "other-provider"

[[floors]]
below_other_provider = "two-fresh-reviews"
second_opinion = true
targets = ["coordinator", "keymeld", "oracle"]

[providers.kitchen-claude]
adapter = "claude"
advisor = true
advisor_model = "claude-opus-5"
family = "anthropic"
models = ["claude-opus-5", "claude-sonnet-5", "claude-haiku-5"]
recon = true
recon_model = "claude-haiku-5"
review = true
review_model = "claude-opus-5"

[providers.kitchen-codex]
adapter = "codex"
advisor = true
advisor_model = "gpt-6.2-astra"
family = "openai"
models = ["gpt-6.2-sol", "gpt-6.2-astra"]
recon = false
review = true
review_model = "gpt-6.2-astra"

[providers.kitchen-gemini]
adapter = "gemini"
advisor = false
family = "google"
models = ["gemini-2.5-pro", "gemini-2.5-flash"]
recon = true
recon_model = "gemini-2.5-flash"
review = false
review_model = "gemini-2.5-pro"

[recon_policy]
enabled = true
kinds = ["bug", "feature"]
min_first_attempt_instructions_chars = 400
run_on_small_first_attempt = false
targets = ["order-up"]
"#,
    )
    .unwrap();

    let policy = AgentPolicy::load_from_path(&path).expect("v2 model-tier agents.toml parses");
    assert_eq!(policy.cooldown_hours, 4);
    assert_eq!(
        policy.default_order,
        vec!["kitchen-codex", "kitchen-claude", "kitchen-gemini"]
    );
    let defaults = policy.defaults.as_ref().expect("defaults");
    assert_eq!(defaults.recon, vec!["kitchen-gemini", "kitchen-claude"]);
    assert_eq!(defaults.advisor, vec!["kitchen-claude", "kitchen-codex"]);

    let recon_policy = policy.recon_policy.as_ref().expect("recon_policy");
    assert!(recon_policy.enabled);
    assert_eq!(recon_policy.targets, vec!["order-up"]);
    assert_eq!(recon_policy.kinds, vec!["bug", "feature"]);
    assert!(!recon_policy.run_on_small_first_attempt);
    assert_eq!(recon_policy.min_first_attempt_instructions_chars, 400);

    let advisor_policy = policy.advisor_policy.as_ref().expect("advisor_policy");
    assert!(advisor_policy.enabled);
    assert_eq!(advisor_policy.max_calls, 2);
    assert_eq!(
        advisor_policy.checkpoints,
        vec![
            AdvisorCheckpoint::PlanLock,
            AdvisorCheckpoint::RepeatedError
        ]
    );
    assert!(advisor_policy.require_other_family);
    assert!(advisor_policy.retry_diagnosis);
    assert_eq!(advisor_policy.targets, vec!["order-up"]);
    assert_eq!(advisor_policy.kinds, vec!["feature"]);

    let gemini = &policy.providers["kitchen-gemini"];
    assert_eq!(gemini.recon_model.as_deref(), Some("gemini-2.5-flash"));
    assert_eq!(gemini.recon, Some(true));
    assert_eq!(gemini.review, Some(false));
    assert_eq!(gemini.advisor, Some(false));

    let prefs = policy.effective_preferences(None);
    let available: BTreeSet<String> = ["kitchen-codex", "kitchen-claude", "kitchen-gemini"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let recon = policy
        .select_recon(&prefs, &available, &BTreeSet::new())
        .expect("select_recon");
    assert_eq!(recon.provider, "kitchen-gemini");
    assert_eq!(recon.model, "gemini-2.5-flash");

    let live: Vec<ProviderInfo> = available
        .iter()
        .map(|p| ProviderInfo {
            provider: p.clone(),
            available: Some(true),
            extra: serde_json::Map::new(),
        })
        .collect();
    let (watcher_provider, watcher_model, watcher_mode) = select_watcher_actor(
        &BuilderWatcherConfig::default(),
        &policy,
        &prefs,
        &live,
        &BTreeMap::new(),
    )
    .expect("watcher selects configured recon actor");
    assert_eq!(watcher_provider, "kitchen-gemini");
    assert_eq!(watcher_model, "gemini-2.5-flash");
    assert_eq!(watcher_mode, "plan");
}
