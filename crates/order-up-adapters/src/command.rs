pub mod interview;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::error::{bounded_utf8_tail, AdapterError, AdapterResult};

/// Default upper bound on buffered stdout (16 MiB) for CLI JSON commands.
pub const DEFAULT_MAX_STDOUT_BYTES: usize = 16 * 1024 * 1024;
/// Default upper bound on buffered stderr (256 KiB).
pub const DEFAULT_MAX_STDERR_BYTES: usize = 256 * 1024;
/// Default bounded stderr excerpt included in `CommandFailed`.
pub const DEFAULT_STDERR_TAIL_BYTES: usize = 1000;

/// Declarative specification for an external subprocess invocation.
#[derive(Debug, Clone)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: Vec<(String, String)>,
    pub env_remove: Vec<String>,
    pub env_clear: bool,
    pub stdin: Option<Vec<u8>>,
    pub timeout: Duration,
    pub max_stdout_bytes: usize,
    pub max_stderr_bytes: usize,
}

impl CommandSpec {
    pub fn new(program: impl Into<String>, args: Vec<String>) -> Self {
        Self {
            program: program.into(),
            args,
            cwd: None,
            env: Vec::new(),
            env_remove: Vec::new(),
            env_clear: false,
            stdin: None,
            timeout: Duration::from_secs(30),
            max_stdout_bytes: DEFAULT_MAX_STDOUT_BYTES,
            max_stderr_bytes: DEFAULT_MAX_STDERR_BYTES,
        }
    }

    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    pub fn without_env(mut self, key: impl Into<String>) -> Self {
        self.env_remove.push(key.into());
        self
    }

    pub fn with_env_clear(mut self) -> Self {
        self.env_clear = true;
        self
    }

    pub fn with_stdin(mut self, data: Vec<u8>) -> Self {
        self.stdin = Some(data);
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_max_stdout(mut self, bytes: usize) -> Self {
        self.max_stdout_bytes = bytes;
        self
    }
}

/// Captured subprocess exit status and bounded output buffers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub status_code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.status_code == Some(0)
    }

    pub fn stdout_utf8(&self) -> AdapterResult<String> {
        String::from_utf8(self.stdout.clone())
            .map_err(|err| AdapterError::malformed(format!("invalid UTF-8 stdout: {err}")))
    }

    pub fn stderr_tail(&self) -> String {
        bounded_utf8_tail(&self.stderr, DEFAULT_STDERR_TAIL_BYTES)
    }
}

/// Injectable async subprocess runner so CLI adapters can be unit-tested without
/// executing external binaries.
#[async_trait]
pub trait CommandRunner: Send + Sync {
    /// Execute a command, returning its exit code and bounded stdout/stderr.
    /// Does not convert non-zero exit codes into errors; call [`run_checked`]
    /// when non-zero should return [`AdapterError::CommandFailed`].
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput>;

    /// Execute a command while retaining only the final `tail_bytes` of stdout
    /// in a fixed-size ring buffer, bounding memory even for multi-gigabyte
    /// job logs.
    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput>;
}

/// Helper to execute a command and require exit code 0.
pub async fn run_checked(
    runner: &dyn CommandRunner,
    spec: CommandSpec,
) -> AdapterResult<CommandOutput> {
    let program = spec.program.clone();
    let out = runner.run(spec).await?;
    if !out.success() {
        return Err(AdapterError::CommandFailed {
            program,
            code: out.status_code,
            stderr_tail: out.stderr_tail(),
        });
    }
    Ok(out)
}

/// Helper to execute a tail-streaming command and require exit code 0.
pub async fn run_tail_checked(
    runner: &dyn CommandRunner,
    spec: CommandSpec,
    tail_bytes: usize,
) -> AdapterResult<CommandOutput> {
    let program = spec.program.clone();
    let out = runner.run_tail(spec, tail_bytes).await?;
    if !out.success() {
        return Err(AdapterError::CommandFailed {
            program,
            code: out.status_code,
            stderr_tail: out.stderr_tail(),
        });
    }
    Ok(out)
}

/// Production subprocess runner backed by `tokio::process::Command`.
#[derive(Debug, Default, Clone)]
pub struct TokioCommandRunner;

impl TokioCommandRunner {
    pub fn new() -> Self {
        Self
    }

    async fn execute(
        &self,
        spec: CommandSpec,
        tail_stdout: Option<usize>,
    ) -> AdapterResult<CommandOutput> {
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .stdin(if spec.stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        if let Some(ref cwd) = spec.cwd {
            cmd.current_dir(cwd);
        }
        if spec.env_clear {
            cmd.env_clear();
        }
        for key in &spec.env_remove {
            cmd.env_remove(key);
        }
        for (key, value) in &spec.env {
            cmd.env(key, value);
        }

        // Put the child in its own process group so timeouts reap descendants cleanly.
        cmd.process_group(0);

        let mut child = cmd.spawn()?;
        let child_pid = child.id();

        let stdin_task = if let Some(input) = spec.stdin {
            let mut stdin = child.stdin.take();
            Some(tokio::spawn(async move {
                if let Some(ref mut writer) = stdin {
                    let _ = writer.write_all(&input).await;
                    let _ = writer.shutdown().await;
                }
            }))
        } else {
            None
        };

        let stdout = child.stdout.take().expect("stdout piped");
        let stderr = child.stderr.take().expect("stderr piped");
        let max_stdout = spec.max_stdout_bytes;
        let max_stderr = spec.max_stderr_bytes;

        let stdout_task = tokio::spawn(async move {
            match tail_stdout {
                Some(cap) => read_tail(stdout, cap).await,
                None => read_capped(stdout, max_stdout).await,
            }
        });
        let stderr_task = tokio::spawn(async move { read_tail(stderr, max_stderr).await });

        let wait_fut = async {
            if let Some(handle) = stdin_task {
                let _ = handle.await;
            }
            let status = child.wait().await?;
            let out = stdout_task.await.map_err(|err| {
                AdapterError::Io(std::io::Error::other(format!("stdout task failed: {err}")))
            })??;
            let err = stderr_task.await.map_err(|err| {
                AdapterError::Io(std::io::Error::other(format!("stderr task failed: {err}")))
            })??;
            Ok::<CommandOutput, AdapterError>(CommandOutput {
                status_code: status.code(),
                stdout: out,
                stderr: err,
            })
        };

        match tokio::time::timeout(spec.timeout, wait_fut).await {
            Ok(result) => result,
            Err(_) => {
                kill_process_group(child_pid);
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(AdapterError::Timeout {
                    operation: format!("command `{}`", spec.program),
                    timeout: spec.timeout,
                })
            }
        }
    }
}

#[async_trait]
impl CommandRunner for TokioCommandRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        self.execute(spec, None).await
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        self.execute(spec, Some(tail_bytes)).await
    }
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> AdapterResult<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if buf.len().saturating_add(n) > max_bytes {
            return Err(AdapterError::malformed(format!(
                "subprocess stdout exceeded {max_bytes}-byte limit"
            )));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok(buf)
}

async fn read_tail<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> AdapterResult<Vec<u8>> {
    let mut ring: VecDeque<u8> = VecDeque::with_capacity(max_bytes.min(65536));
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if max_bytes == 0 {
            continue;
        }
        if n >= max_bytes {
            ring.clear();
            ring.extend(&chunk[n - max_bytes..n]);
        } else {
            let overflow = ring.len().saturating_add(n).saturating_sub(max_bytes);
            if overflow > 0 {
                ring.drain(..overflow);
            }
            ring.extend(&chunk[..n]);
        }
    }
    Ok(ring.into_iter().collect())
}

pub(crate) fn kill_process_group(pid: Option<u32>) {
    if let Some(pid) = pid {
        if let Ok(pgid) = i32::try_from(pid) {
            // SAFETY: pgid is a positive PID of a child spawned in its own
            // process group via `process_group(0)`. Negating it signals that
            // process group only.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
}
