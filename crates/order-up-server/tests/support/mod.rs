//! Shared hermetic test helpers for `order-up-server` integration tests.
//!
//! Avoids [`order_up_controller::ControllerDeps::production`] in `local` mode,
//! which resolves host NixOS paths (`/run/current-system/sw/bin/order-up-verifier`)
//! and reads host `HOME`/`PASEO_HOME`/`PASEO_HOST` environment variables that are
//! absent inside pure Nix build sandboxes.

use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::GhCliClient;
use order_up_adapters::paseo::{PaseoCliClient, PaseoConfig};
use order_up_adapters::tracker::NoopTracker;
use order_up_adapters::verifier::KitchenCheckRunner;
use order_up_adapters::{AdapterError, AdapterResult};
use order_up_controller::{ControllerConfig, ControllerDeps};
use order_up_core::config::RuntimeMode;
use order_up_db::OrderUpWriteDb;

/// Hermetic test double that records every attempted subprocess before refusing
/// execution, so integration tests can assert zero coding probes or commands.
#[derive(Default)]
pub struct RecordingOfflineCommandRunner {
    calls: Mutex<Vec<CommandSpec>>,
}

impl RecordingOfflineCommandRunner {
    #[allow(dead_code)]
    pub fn calls(&self) -> Vec<CommandSpec> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl CommandRunner for RecordingOfflineCommandRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        self.calls.lock().unwrap().push(spec.clone());
        Err(AdapterError::Unavailable {
            status: None,
            retry_after: None,
            message: format!("offline test runner refused subprocess: {}", spec.program),
        })
    }

    async fn run_tail(
        &self,
        spec: CommandSpec,
        _tail_bytes: usize,
    ) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

/// Builds a hermetic [`ControllerDeps`] with a caller-provided [`CommandRunner`]
/// suitable for both `local` and `remote` integration tests inside pure Nix
/// sandboxes without touching host state.
pub fn build_hermetic_controller_deps_with_runner(
    cfg: ControllerConfig,
    db: Arc<OrderUpWriteDb>,
    root: &Path,
    runner: Arc<dyn CommandRunner>,
) -> ControllerDeps {
    let is_local = cfg.runtime == RuntimeMode::Local;
    let paseo_cfg = if is_local {
        PaseoConfig::new(root.join("paseo"))
    } else {
        PaseoConfig::hosted(root.join("paseo"))
    };
    let verifier =
        KitchenCheckRunner::with_argv(vec!["/nonexistent/order-up-verifier".to_owned()]).unwrap();
    ControllerDeps {
        config: Arc::new(cfg),
        db,
        tracker: Arc::new(NoopTracker),
        github: Arc::new(GhCliClient::new(runner.clone())),
        paseo: Arc::new(PaseoCliClient::new(runner.clone(), paseo_cfg)),
        verifier: Arc::new(verifier),
        git: GitOps::new(runner.clone()),
        runner,
        channels: Vec::new(),
        inputs_dir: Arc::from(root.join("inputs")),
        enforce_signing: is_local,
        enforce_secret_scan: is_local,
        rollout_owner_uid: is_local.then_some(0),
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    }
}

/// Builds a hermetic [`ControllerDeps`] suitable for both `local` and `remote`
/// integration tests inside pure Nix sandboxes without touching host state.
#[allow(dead_code)]
pub fn build_hermetic_controller_deps(
    cfg: ControllerConfig,
    db: Arc<OrderUpWriteDb>,
    root: &Path,
) -> ControllerDeps {
    build_hermetic_controller_deps_with_runner(
        cfg,
        db,
        root,
        Arc::new(RecordingOfflineCommandRunner::default()),
    )
}
