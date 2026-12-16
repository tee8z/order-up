//! Exercise the configuration snippets readers copy into config.json.

use order_up_controller::config::{ControllerConfig, RemoteVerifier};
use order_up_core::config::RuntimeMode;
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
