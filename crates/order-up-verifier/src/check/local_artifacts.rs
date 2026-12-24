//! A cache sweep can retire a managed target between stage commands. Keep each
//! shared archive inside the attempt checkout so even an interrupted pass is
//! covered by checkout retirement.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Result};
use order_up_policy::stages::{stage_consumes_artifact, stage_produces_artifact, StageEntry};
use serde_json::Value;
use tempfile::{Builder, TempDir};

use super::StageRunError;

#[derive(Default)]
pub(super) struct LocalArtifacts {
    directories: BTreeMap<String, TempDir>,
}

impl LocalArtifacts {
    pub(super) fn for_pass(work: &Path, selected: &[StageEntry]) -> Result<Self> {
        let inputs: BTreeSet<_> = selected
            .iter()
            .filter_map(|(_, stage)| stage_consumes_artifact(stage))
            .collect();
        let mut directories = BTreeMap::new();
        for (key, stage) in selected {
            let Some(name) = stage_produces_artifact(stage).filter(|name| inputs.contains(name))
            else {
                continue;
            };
            // The manifest validator already rejects duplicate producers. A
            // matrix can still run a single declared producer multiple times.
            ensure!(
                stage
                    .get("env_matrix")
                    .and_then(Value::as_array)
                    .is_none_or(|m| m.len() <= 1),
                "Local artifact {name} requires a single writer in stage {key}"
            );
            let dir = Builder::new()
                .prefix(".order-up-artifact-")
                .permissions(Permissions::from_mode(0o700))
                .tempdir_in(work)?;
            directories.insert(name.to_owned(), dir);
        }
        Ok(Self { directories })
    }

    fn path(&self, name: &str) -> Option<PathBuf> {
        self.directories
            .get(name)
            .map(|dir| dir.path().join("archive.tar.zst"))
    }

    pub(super) fn run(
        &self,
        stage: &Value,
        mut env: BTreeMap<String, String>,
        execute: impl FnOnce(&BTreeMap<String, String>) -> Result<(), StageRunError>,
    ) -> Result<(), StageRunError> {
        let input = stage_consumes_artifact(stage).and_then(|name| self.path(name));
        let output = stage_produces_artifact(stage).and_then(|name| self.path(name));
        if let Some(path) = &input {
            require_archive(path)?;
            bind(&mut env, "ORDER_UP_ARTIFACT_IN", path)?;
        }
        if let Some(path) = &output {
            // Earlier stages share this checkout. Never hand a producer a
            // pre-existing output or a redirected scratch directory.
            if !path
                .parent()
                .is_some_and(|dir| dir.canonicalize().is_ok_and(|p| p == dir))
                || !path
                    .symlink_metadata()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            {
                return Err(StageRunError::CommandFailed(format!(
                    "Invalid local archive destination at {}",
                    path.display()
                )));
            }
            bind(&mut env, "ORDER_UP_ARTIFACT_OUT", path)?;
        }
        execute(&env)?;
        if let Some(path) = &output {
            require_archive(path)?;
        }
        Ok(())
    }
}

fn bind(env: &mut BTreeMap<String, String>, key: &str, path: &Path) -> Result<(), StageRunError> {
    let value = path
        .to_str()
        .ok_or_else(|| anyhow!("Non-UTF-8 archive path"))?;
    if env.insert(key.to_owned(), value.to_owned()).is_some() {
        return Err(StageRunError::CommandFailed(format!(
            "Conflicting local {key}"
        )));
    }
    Ok(())
}

fn require_archive(path: &Path) -> Result<(), StageRunError> {
    if path.symlink_metadata().is_ok_and(|m| m.is_file())
        && path.canonicalize().is_ok_and(|canonical| canonical == path)
    {
        return Ok(());
    }
    Err(StageRunError::CommandFailed(format!(
        "Expected a regular local archive at {}",
        path.display()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stages() -> [StageEntry; 2] {
        [
            ("build".into(), json!({"produces_artifact": "tests"})),
            ("unit".into(), json!({"consumes_artifact": "tests"})),
        ]
    }

    #[test]
    fn only_matched_stages_share_a_path_and_each_pass_gets_a_fresh_one() {
        let work = tempfile::tempdir().unwrap();
        let selected = stages();
        let plan = |stages| LocalArtifacts::for_pass(work.path(), stages).unwrap();
        for single in [&selected[..1], &selected[1..]] {
            assert!(plan(single).path("tests").is_none());
        }
        let first = plan(&selected);
        let second = plan(&selected);
        let path = first.path("tests").unwrap();
        assert_ne!(second.path("tests").unwrap(), path);
        first
            .run(&json!({}), BTreeMap::new(), |env| {
                assert!(env.is_empty());
                Ok(())
            })
            .unwrap();
        drop(first);
        assert!(!path.parent().unwrap().try_exists().unwrap());
        assert!(second.path("tests").unwrap().parent().unwrap().is_dir());
    }

    #[test]
    fn missing_or_symlinked_archives_cannot_reach_a_consumer() {
        let work = tempfile::tempdir().unwrap();
        let selected = stages();
        let plan = LocalArtifacts::for_pass(work.path(), &selected).unwrap();
        let path = plan.path("tests").unwrap();
        let check = || {
            assert!(matches!(
                plan.run(&selected[0].1, BTreeMap::new(), |_| Ok(())),
                Err(StageRunError::CommandFailed(_))
            ));
            assert!(matches!(
                plan.run(&selected[1].1, BTreeMap::new(), |_| panic!(
                    "ran with invalid input"
                )),
                Err(StageRunError::CommandFailed(_))
            ));
        };
        check();
        let other = tempfile::NamedTempFile::new().unwrap();
        assert!(matches!(
            plan.run(&selected[0].1, BTreeMap::new(), |_| {
                std::os::unix::fs::symlink(other.path(), &path).unwrap();
                Ok(())
            }),
            Err(StageRunError::CommandFailed(_))
        ));
        check();
        assert!(matches!(
            plan.run(&selected[0].1, BTreeMap::new(), |_| panic!(
                "reused symlink"
            )),
            Err(StageRunError::CommandFailed(_))
        ));
    }

    #[test]
    fn rejects_multiple_writers_and_conflicting_bindings() {
        let work = tempfile::tempdir().unwrap();
        let mut selected = stages();
        let plan = LocalArtifacts::for_pass(work.path(), &selected).unwrap();
        let env = BTreeMap::from([("ORDER_UP_ARTIFACT_OUT".into(), "other".into())]);
        assert!(matches!(
            plan.run(&selected[0].1, env, |_| panic!(
                "ran with conflicting output"
            )),
            Err(StageRunError::CommandFailed(_))
        ));
        selected[0].1["env_matrix"] = json!([{"TZ":"UTC"}, {"TZ":"Asia/Tokyo"}]);
        assert!(LocalArtifacts::for_pass(work.path(), &selected).is_err());
    }

    #[test]
    fn interrupted_producer_drops_its_partial_archive() {
        let work = tempfile::tempdir().unwrap();
        let selected = stages();
        let run = || {
            let plan = LocalArtifacts::for_pass(work.path(), &selected)?;
            plan.run(&selected[0].1, BTreeMap::new(), |env| {
                std::fs::write(&env["ORDER_UP_ARTIFACT_OUT"], b"partial").unwrap();
                Err(StageRunError::Internal(anyhow!("verification interrupted")))
            })
        };
        assert!(matches!(run(), Err(StageRunError::Internal(_))));
        assert!(work.path().read_dir().unwrap().next().is_none());
    }
}
