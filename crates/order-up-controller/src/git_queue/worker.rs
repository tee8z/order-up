//! The trusted session launcher is configured outside the checkout. Each
//! operation takes literal argv. Only the worker holds the private key.
use super::*;
use std::path::PathBuf;

fn command(profile: &TargetProfile, args: &[&str]) -> Result<CommandSpec> {
    let path = profile
        .merge
        .worker
        .as_deref()
        .context("Remote Git landing needs a worker session launcher")?;
    ensure!(path.is_absolute(), "Expected absolute worker path");
    Ok(CommandSpec::new(
        path.to_str().context("Invalid worker path")?,
        args.iter().map(|a| (*a).to_owned()).collect(),
    )
    .with_timeout(Duration::from_secs(if args[0] == "verify" {
        1800
    } else {
        180
    }))
    .with_max_stdout(16 * 1024))
}

async fn invoke(runner: &dyn CommandRunner, spec: CommandSpec) -> Result<String> {
    let action = spec.args[0].clone();
    let result = runner.run(spec).await?;
    // Remote tools can emit private transport details on stderr.
    ensure!(
        result.success(),
        "Worker {action} failed, check the worker session"
    );
    Ok(result.stdout_utf8()?.trim().to_owned())
}

pub(super) async fn publish(
    runner: &dyn CommandRunner,
    profile: &TargetProfile,
    repo: &Path,
    head: &str,
    reference: &str,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("source.bundle");
    let bundle = file.to_str().context("Invalid bundle path")?;
    ensure!(
        execute(runner, git(repo, &["rev-parse", "HEAD"])).await? == head,
        "Source checkout changed"
    );
    execute(runner, git(repo, &["bundle", "create", bundle, "HEAD"])).await?;
    let remote = profile.git_remote();
    let spec = command(profile, &["publish", &remote, head, bundle, reference])?;
    let result = invoke(runner, spec).await;
    if tip(runner, repo, &remote, reference).await?.as_deref() != Some(head) {
        result?;
        bail!("Worker did not publish the requested source SHA");
    }
    Ok(())
}

/// Ask for a detached signature, never a replacement commit. The controller
/// constructs the signed object and checks it against a pinned public key.
pub(super) async fn sign(
    deps: &LandQueueDeps,
    profile: &TargetProfile,
    repo: &Path,
    remote: &str,
    base: &str,
    head: &str,
    unsigned: &str,
) -> Result<String> {
    let runner = deps.runner.as_ref();
    let raw = runner
        .run(git(repo, &["cat-file", "commit", unsigned]))
        .await?;
    ensure!(raw.success(), "Cannot read unsigned commit");
    let text = raw.stdout_utf8()?;
    let (headers, message) = text.split_once("\n\n").context("Malformed commit")?;
    let spec = command(profile, &["sign", remote, base, head])?.with_stdin(raw.stdout);
    let signature = invoke(runner, spec).await?;
    ensure!(
        signature.starts_with("-----BEGIN SSH SIGNATURE-----\n")
            && signature.ends_with("\n-----END SSH SIGNATURE-----"),
        "Missing worker SSH signature"
    );
    let signature = signature.replace('\n', "\n ");
    let signed = format!("{headers}\ngpgsig {signature}\n\n{message}");
    execute(
        runner,
        git(repo, &["hash-object", "-t", "commit", "-w", "--stdin"])
            .with_stdin(signed.into_bytes()),
    )
    .await
}

pub(super) async fn verify_signature(
    deps: &LandQueueDeps,
    repo: &Path,
    candidate: &str,
) -> Result<()> {
    let key = deps
        .config
        .signing_key
        .as_deref()
        .context("SSH commit signing key required")?;
    let runner = deps.runner.as_ref();
    let public = if deps.config.runtime == RuntimeMode::Remote
        || key.extension().is_some_and(|ext| ext == "pub")
    {
        std::fs::read_to_string(key).context("Cannot read trusted SSH public signing key")?
    } else {
        execute(
            runner,
            CommandSpec::new(
                "ssh-keygen",
                vec![
                    "-y".into(),
                    "-P".into(),
                    String::new(),
                    "-f".into(),
                    key.to_string_lossy().into_owned(),
                ],
            ),
        )
        .await?
    };
    let mut fields = public.split_whitespace();
    let kind = fields.next().context("Empty signing key")?;
    let data = fields.next().context("Invalid signing key")?;
    ensure!(
        kind.starts_with("ssh-") || kind.starts_with("ecdsa-") || kind.starts_with("sk-"),
        "Expected a trusted SSH public signing key"
    );
    let allowed = tempfile::NamedTempFile::new()?;
    std::fs::write(allowed.path(), format!("order-up {kind} {data}\n"))?;
    let result = runner
        .run(git(
            repo,
            &[
                "-c",
                "gpg.format=ssh",
                "-c",
                &format!("gpg.ssh.allowedSignersFile={}", allowed.path().display()),
                "verify-commit",
                candidate,
            ],
        ))
        .await?;
    ensure!(
        result.success(),
        "Candidate is unsigned or its SSH signature is not trusted"
    );
    Ok(())
}

pub(crate) struct Candidate<'a> {
    pub deps: &'a LandQueueDeps,
    pub profile: &'a TargetProfile,
    pub repo: &'a Path,
    pub remote: &'a str,
    pub base: &'a str,
    pub source: &'a str,
    pub head: &'a str,
}

impl Candidate<'_> {
    // Raw Git owns a durable checkout until the queue entry settles. PRs use
    // private checkouts with cleanup guards, including on errors or cancellation.
    fn bundle(&self) -> PathBuf {
        self.repo.join(".git").join("worker.bundle")
    }

    async fn stage_bundle(&self) -> Result<()> {
        self.deps
            .git
            .create_bundle_atomic(self.repo, &self.repo.join(".git"), "worker.bundle")
            .await?;
        Ok(())
    }

    pub(crate) async fn verify(&self) -> Result<()> {
        self.stage_bundle().await?;
        let spec = self.spec("verify", &[]).await?;
        let verified = invoke(self.deps.runner.as_ref(), spec).await?;
        ensure!(
            verified == self.head,
            "Worker verification did not confirm the candidate SHA"
        );
        Ok(())
    }

    async fn spec(&self, action: &str, extra: &[&str]) -> Result<CommandSpec> {
        let bundle = self.bundle();
        let path = bundle.to_str().context("Invalid worker bundle path")?;
        let listed = execute(
            self.deps.runner.as_ref(),
            git(self.repo, &["bundle", "list-heads", path, "HEAD"]),
        )
        .await?;
        ensure!(
            listed == format!("{} HEAD", self.head),
            "Worker bundle changed"
        );
        let mut args = vec![action, self.remote, self.base, self.source, self.head, path];
        args.extend_from_slice(extra);
        command(self.profile, &args)
    }

    pub(crate) async fn push(&self, target: &str, source: &str, mode: &str) -> Result<()> {
        if mode == "base" && !self.profile.uses_git_queue() {
            // Checks may have taken many ticks. Recreate the bundle in this
            // fresh scratch clone from the already verified PR branch object.
            self.deps.git.checkout_detach(self.repo, self.head).await?;
            self.stage_bundle().await?;
        }
        let spec = self.spec("push", &[target, source, mode]).await?;
        self.check_live_refs(target, source).await?;
        invoke(self.deps.runner.as_ref(), spec).await?;
        Ok(())
    }
}
