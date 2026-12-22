//! One isolated pipe per reservation. Only the trusted billing launcher
//! can reach the provider. Never route these requests through CommandRunner.
use super::{kill_process_group, read_capped, AdapterError, AdapterResult, Command, Stdio};
use std::{os::unix::fs::MetadataExt, path::Path};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout};
use uuid::Uuid;

pub struct Reservation {
    child: Child,
    reader: BufReader<ChildStdout>,
    id: Uuid,
    expires_at: i64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // Before wait completes the leader cannot have its PID recycled.
        // This also covers task abort, timeout and malformed handshakes.
        kill_process_group(self.child.id());
    }
}

impl Reservation {
    pub async fn reserve(
        path: &Path,
        scope: serde_json::Value,
        expires_at: i64,
    ) -> AdapterResult<Option<Self>> {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if expires_at <= now
            || expires_at > now + 60
            || !path.is_absolute()
            || tokio::fs::canonicalize(path).await? != path
        {
            return Ok(None);
        }
        let meta = tokio::fs::symlink_metadata(path).await?;
        if !meta.is_file() || meta.mode() & 0o022 != 0 || meta.mode() & 0o111 == 0 {
            return Ok(None);
        }
        let request = serde_json::json!({
            "action":"reserve", "version":1, "scope":scope, "expires_at":expires_at,
            "max_cost_microusd":500_000, "max_turns":1, "max_output_tokens":1024,
            "provider":"claude", "fork_only":true, "tools":[]
        })
        .to_string();
        if request.len() > 8192 {
            return Ok(None);
        }
        let mut child = Command::new(path)
            .current_dir("/")
            .env_clear()
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let reader = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut session = Self {
            child,
            reader,
            id: Uuid::nil(),
            expires_at,
        };
        let stdin = session.child.stdin.as_mut().expect("piped stdin");
        stdin.write_all(request.as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        let mut line = String::new();
        (&mut session.reader)
            .take(8300)
            .read_line(&mut line)
            .await?;
        if line == "denied\n" {
            return Ok(None);
        }
        let invalid = || AdapterError::malformed("invalid interview reservation");
        let (id, echo) = line
            .strip_suffix('\n')
            .and_then(|l| l.strip_prefix("reserved "))
            .and_then(|l| l.split_once(' '))
            .ok_or_else(invalid)?;
        let token = Uuid::parse_str(id).map_err(|_| invalid())?;
        if token.get_version_num() != 4
            || token.get_variant() != uuid::Variant::RFC4122
            || token.to_string() != id
            || echo != request
        {
            return Err(invalid());
        }
        session.id = token;
        Ok(Some(session))
    }

    /// Consume this reservation once. The provider binary and credentials
    /// belong to the launcher. The caller cannot supply a command or flags.
    pub async fn fork(mut self, native: Uuid, instruction: &str) -> AdapterResult<(Vec<u8>, bool)> {
        if self.expires_at <= time::OffsetDateTime::now_utc().unix_timestamp()
            || instruction.len() > 2048
        {
            return Err(AdapterError::malformed("expired or oversized interview"));
        }
        let fork = serde_json::json!({"action":"fork","reservation_id":self.id.to_string(),
            "argv":["--print","--bare","--safe-mode","--resume",native.to_string(),
                "--fork-session","--no-session-persistence","--tools","","--strict-mcp-config",
                "--disable-slash-commands","--max-turns","1","--output-format","json",instruction]
        });
        let mut stdin = self.child.stdin.take().expect("piped stdin");
        stdin.write_all(fork.to_string().as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        drop(stdin);
        let bytes = read_capped(&mut self.reader, 65536).await?;
        let status = self.child.wait().await?;
        Ok((bytes, status.success()))
    }
}
