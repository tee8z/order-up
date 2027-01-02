use super::*;
use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn fixture(home: &Path) -> AutoDeployer {
    let mut opts = Options::with_defaults(home.into());
    // A custom deployment scratch directory must not select another lock.
    opts.state_dir = home.join("scratch");
    opts.server_enabled = true;
    opts.server_unit = "isolated-test.service".into();
    opts.plugin_dir = None;
    // Only this directory is on the subprocess path. These tests cannot run
    // the actual service manager or touch a host unit.
    let stub = home.join("systemctl");
    fs::write(
        &stub,
        r#"#!/bin/sh
case "$2" in
  restart) printf 'restart\n' >> "$TEST_RESTARTS" ;;
  show) printf 'active\nrunning\n4242\n' ;;
  reset-failed) ;;
  *) exit 1 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(stub, fs::Permissions::from_mode(0o755)).unwrap();
    opts.env.insert("PATH".into(), home.display().to_string());
    opts.env.insert(
        "TEST_RESTARTS".into(),
        home.join("restarts").display().to_string(),
    );
    AutoDeployer::new(opts).unwrap()
}

#[tokio::test]
async fn rollout_resumes_after_mid_build_verification_and_excludes_health_window() {
    for healthy in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let mut deployer = fixture(home);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        deployer.opts.server_port = listener.local_addr().unwrap().port();
        deployer.opts.health_timeout_secs = if healthy { 5 } else { 1 };

        // A build already owns the ordinary deployment lock.
        let build = deployer.acquire_lock().unwrap().unwrap();
        let check = RolloutGuard::verification(home).unwrap().unwrap();
        let blocked = deployer.apply_release(home, None, None).await;
        let Err(DeployError::Wait(reason)) = blocked else {
            panic!("expected verification to defer switchover, got {blocked:?}");
        };
        assert!(reason.contains("standalone PR verification"));
        assert!(!home.join("restarts").exists());
        assert!(!deployer.backups_dir().join("staging").exists());
        deployer.record_waiting(&"a".repeat(40), &reason).unwrap();
        drop(build);
        let mut resumed = AutoDeployer::new(deployer.opts.clone()).unwrap();
        assert_eq!(resumed.status_value()["verification_deferrals"], 1);
        assert!(resumed.status_value()["waiting_secs"].is_number());
        drop(check);

        let probe = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 512];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            // The new server can answer requests but its generation is undecided.
            assert!(RolloutGuard::verification(home).unwrap().is_none());
            let status = if healthy { 200 } else { 503 };
            socket
                .write_all(format!("HTTP/1.1 {status} test\r\n\r\n").as_bytes())
                .await
                .unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(resumed.apply_release(home, None, None), probe)
        })
        .await
        .unwrap();
        if healthy {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(DeployError::Failure(msg)) if msg.contains("health check failed"))
            );
        }
        let restarts = fs::read_to_string(home.join("restarts")).unwrap();
        assert_eq!(restarts.lines().count(), if healthy { 1 } else { 2 });
        assert!(RolloutGuard::verification(home).unwrap().is_some());
    }
}

#[tokio::test]
async fn rollout_refuses_unavailable_controller_state_and_preserves_old_wait_records() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let mut deployer = fixture(home);
    let old: State =
        serde_json::from_str(r#"{"waiting":{"revision":"abc","since":1,"reason":"busy"}}"#)
            .unwrap();
    assert_eq!(old.verification_deferrals, 0);
    assert_eq!(old.waiting.unwrap().since, 1);
    fs::create_dir(home.join(".local")).unwrap();
    fs::write(home.join(".local/state"), "unavailable").unwrap();
    assert!(matches!(
        deployer.apply_release(home, None, None).await,
        Err(DeployError::Wait(_))
    ));
    assert_eq!(deployer.state.verification_deferrals, 0);
    assert!(!home.join("restarts").exists());
}
