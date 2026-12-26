//! Sandboxed coding-account launcher (`order-up-cook-launch`).
//! Ports `nix/order-up-cook-run.py` to pure Rust with descriptor-pinned directory traversal
//! (`O_PATH | O_DIRECTORY | O_NOFOLLOW`), `memfd_create` virtual files, `RLIMIT_AS` enforcement
//! for patch collection, and Bubblewrap (`bwrap`) execution.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::FromRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use anyhow::{anyhow, bail, ensure, Context, Result};
use regex::Regex;
use serde::Deserialize;
use uuid::Uuid;

pub const DEFAULT_HOME: &str = "/var/lib/order-up-cook/home";
pub const DEFAULT_WORK: &str = "/var/lib/order-up-cook/work";

const DIR_FLAGS: libc::c_int = libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW;

fn opencode_pw_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9_-]{16,128}$").expect("valid regex"))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LauncherConfig {
    pub operator: String,
    pub collect: String,
    pub collect_closure: String,
    pub providers_manifest: String,
    pub ipc_scope: String,
    pub bwrap: String,
    pub bash: String,
    pub env_bin: String,
    pub ca_bundle: String,
    pub tool_path: String,
    pub proxy: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSpec {
    pub adapter: String,
    pub binary: String,
    pub closure: String,
    pub managed_config: String,
    pub state_dir: String,
    pub credential_file: Option<String>,
}

struct PasswdInfo {
    uid: libc::uid_t,
    gid: libc::gid_t,
}

fn lookup_passwd(username: &str) -> Result<PasswdInfo> {
    let c_name = CString::new(username).context("invalid username")?;
    // SAFETY: single-threaded process before exec; getpwnam returns static struct pointer or null.
    let ptr = unsafe { libc::getpwnam(c_name.as_ptr()) };
    if ptr.is_null() {
        bail!("Unknown system account: {username}");
    }
    // SAFETY: ptr is non-null from getpwnam.
    let pw = unsafe { &*ptr };
    Ok(PasswdInfo {
        uid: pw.pw_uid,
        gid: pw.pw_gid,
    })
}

fn set_inheritable(fd: libc::c_int) -> Result<()> {
    // SAFETY: clears FD_CLOEXEC so bwrap inherits the descriptor across execve.
    let rc = unsafe { libc::fcntl(fd, libc::F_SETFD, 0) };
    ensure!(rc != -1, "fcntl(F_SETFD, 0) failed");
    Ok(())
}

/// Opens a directory component relative to `parent` (or absolute when `parent` is None)
/// with `O_PATH | O_DIRECTORY | O_NOFOLLOW` and checks ownership and write permission bits.
pub fn owned_directory(
    parent: Option<libc::c_int>,
    name: &Path,
    owner: libc::uid_t,
    writable: bool,
) -> Result<libc::c_int> {
    let c_name = CString::new(name.as_os_str().as_bytes())?;
    let dir_fd = parent.unwrap_or(libc::AT_FDCWD);
    // SAFETY: openat with O_PATH | O_DIRECTORY | O_NOFOLLOW never follows symlinks.
    let fd = unsafe { libc::openat(dir_fd, c_name.as_ptr(), DIR_FLAGS) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: libc::stat is a plain C struct; zero-initialization before fstat is valid.
    let mut info: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat on the valid open descriptor.
    if unsafe { libc::fstat(fd, &mut info) } != 0 {
        let err = std::io::Error::last_os_error();
        // SAFETY: fd is an owned open descriptor being released on error.
        unsafe { libc::close(fd) };
        return Err(err.into());
    }
    let mask = if writable { 0o002 } else { 0o022 };
    if info.st_uid != owner || (info.st_mode & mask) != 0 {
        // SAFETY: fd is an owned open descriptor being released on validation failure.
        unsafe { libc::close(fd) };
        bail!("Invalid ownership or permissions on the session checkout");
    }
    Ok(fd)
}

fn browser_channel(
    metadata_fd: libc::c_int,
    path: &Path,
    owner: libc::uid_t,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    match owned_directory(
        Some(metadata_fd),
        Path::new("order-up-browser"),
        owner,
        false,
    ) {
        Ok(channel) => {
            set_inheritable(channel)?;
            kept_fds.push(channel);
            Ok(vec![
                "--ro-bind-fd".to_owned(),
                channel.to_string(),
                path.join(".git")
                    .join("order-up-browser")
                    .to_string_lossy()
                    .into_owned(),
            ])
        }
        Err(err) => {
            if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
                if io_err.kind() == std::io::ErrorKind::NotFound {
                    return Ok(Vec::new());
                }
            }
            Err(err)
        }
    }
}

/// Validates session checkout hierarchy under `work_root` and builds descriptor-pinned bwrap mount args.
pub fn workspace_mounts(
    work_root: &Path,
    path: &Path,
    owner: libc::uid_t,
    collect: bool,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    let relative = path
        .strip_prefix(work_root)
        .map_err(|_| anyhow!("Expected a kitchen session checkout"))?;
    let parts: Vec<&str> = relative
        .components()
        .map(|c| c.as_os_str().to_str())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| anyhow!("Invalid kitchen session checkout"))?;
    ensure!(parts.len() == 4, "Expected a kitchen session checkout");
    let (run, attempt, role, session) = (parts[0], parts[1], parts[2], parts[3]);
    let run_uuid = Uuid::parse_str(run)
        .map(|u| u.hyphenated().to_string())
        .unwrap_or_default();
    let sess_uuid = Uuid::parse_str(session)
        .map(|u| u.hyphenated().to_string())
        .unwrap_or_default();
    ensure!(
        path == work_root.join(relative)
            && run_uuid == run
            && sess_uuid == session
            && matches!(attempt, "1" | "2" | "3")
            && matches!(role, "implement" | "review" | "second-review"),
        "Invalid kitchen session checkout"
    );
    if collect {
        ensure!(
            role == "implement",
            "Patch collection requires an implementation checkout"
        );
    }

    let c_work = CString::new(work_root.as_os_str().as_bytes())?;
    // SAFETY: open work root with O_PATH | O_DIRECTORY | O_NOFOLLOW.
    let mut fd = unsafe { libc::open(c_work.as_ptr(), DIR_FLAGS) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    for (index, name) in parts.iter().enumerate() {
        let child = match owned_directory(Some(fd), Path::new(name), owner, index == 3) {
            Ok(c) => c,
            Err(err) => {
                // SAFETY: fd is an owned directory descriptor being closed on error.
                unsafe { libc::close(fd) };
                return Err(err);
            }
        };
        // SAFETY: fd is replaced by child and no longer referenced.
        unsafe { libc::close(fd) };
        fd = child;
    }
    let metadata = match owned_directory(Some(fd), Path::new(".git"), owner, false) {
        Ok(m) => m,
        Err(err) => {
            // SAFETY: fd is an owned directory descriptor being closed on error.
            unsafe { libc::close(fd) };
            return Err(err);
        }
    };
    set_inheritable(fd)?;
    set_inheritable(metadata)?;
    kept_fds.push(fd);
    kept_fds.push(metadata);

    let path_str = path.to_string_lossy().into_owned();
    let git_str = path.join(".git").to_string_lossy().into_owned();

    if collect {
        // Patch collection reads the finished implement checkout only.
        return Ok(vec![
            "--ro-bind-fd".to_owned(),
            fd.to_string(),
            path_str,
            "--ro-bind-fd".to_owned(),
            metadata.to_string(),
            git_str,
        ]);
    }

    // Implement sessions write the candidate directly. Review sessions get a
    // throwaway tmpfs overlay over the checkout: the coder's own workspace
    // sandbox needs a writable root (it creates protected mountpoints such as
    // `.agents` inside it), but nothing a reviewer writes reaches the host
    // checkout that the controller later gates and lands.
    let mut mounts = if role == "implement" {
        vec!["--bind-fd".to_owned(), fd.to_string(), path_str]
    } else {
        vec![
            "--overlay-src".to_owned(),
            format!("/proc/self/fd/{fd}"),
            "--tmp-overlay".to_owned(),
            path_str,
        ]
    };
    mounts.extend([
        "--overlay-src".to_owned(),
        format!("/proc/self/fd/{metadata}"),
        "--tmp-overlay".to_owned(),
        git_str,
    ]);
    if role != "implement" {
        mounts.extend(browser_channel(metadata, path, owner, kept_fds)?);
    }
    Ok(mounts)
}

fn ro_bind_text(
    name: &str,
    content: &str,
    dest: &str,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    let c_name = CString::new(name)?;
    // SAFETY: memfd_create(name, 0) creates an anonymous inheritable in-memory file.
    let fd = unsafe { libc::syscall(libc::SYS_memfd_create, c_name.as_ptr(), 0 as libc::c_uint) }
        as libc::c_int;
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let bytes = content.as_bytes();
    let mut written = 0usize;
    while written < bytes.len() {
        // SAFETY: writing to freshly created memfd.
        let n = unsafe { libc::write(fd, bytes[written..].as_ptr().cast(), bytes.len() - written) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            // SAFETY: fd is an owned memfd being closed on write error.
            unsafe { libc::close(fd) };
            return Err(err.into());
        }
        written += n as usize;
    }
    // SAFETY: rewind memfd to start so bwrap reads from byte 0.
    if unsafe { libc::lseek(fd, 0, libc::SEEK_SET) } < 0 {
        let err = std::io::Error::last_os_error();
        // SAFETY: fd is an owned memfd being closed on lseek error.
        unsafe { libc::close(fd) };
        return Err(err.into());
    }
    set_inheritable(fd)?;
    kept_fds.push(fd);
    Ok(vec![
        "--ro-bind-data".to_owned(),
        fd.to_string(),
        dest.to_owned(),
    ])
}

fn account_file(name: &str, content: &str, kept_fds: &mut Vec<libc::c_int>) -> Result<Vec<String>> {
    ro_bind_text(name, content, &format!("/etc/{name}"), kept_fds)
}

fn secret_file(home: &Path, filename: &str, label: &str) -> Result<Option<String>> {
    if filename.is_empty() || filename.contains('/') || matches!(filename, "." | "..") {
        bail!("Invalid {label} credential filename");
    }
    let full = home.join(filename);
    let c_path = CString::new(full.as_os_str().as_bytes())?;
    // SAFETY: open credential file with O_RDONLY | O_NOFOLLOW | O_NONBLOCK.
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        )
    };
    if fd < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::NotFound {
            return Ok(None);
        }
        return Err(err.into());
    }
    // SAFETY: fd is an owned open descriptor.
    let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
    // SAFETY: libc::stat is a plain C struct; zero-initialization before fstat is valid.
    let mut info: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat on open descriptor.
    if unsafe { libc::fstat(fd, &mut info) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: getuid() is always safe and side-effect free.
    let my_uid = unsafe { libc::getuid() };
    let is_reg = (info.st_mode & libc::S_IFMT) == libc::S_IFREG;
    if !is_reg || info.st_uid != my_uid || (info.st_mode & 0o077) != 0 {
        bail!("Use a private, coder-owned {label} credential file");
    }
    let mut data = Vec::new();
    file.by_ref().take(16_385).read_to_end(&mut data)?;
    ensure!(data.len() <= 16_384, "Invalid {label} credential file");
    while matches!(data.last(), Some(b'\r' | b'\n')) {
        data.pop();
    }
    ensure!(
        !data.is_empty() && data.iter().all(|&b| (33..=126).contains(&b)),
        "Invalid {label} credential file"
    );
    Ok(Some(String::from_utf8(data)?))
}

pub fn run_coder_launch(
    cfg: &LauncherConfig,
    provider: &str,
    workspace: &str,
    arguments: &[String],
) -> Result<()> {
    let home = Path::new(DEFAULT_HOME);
    let work = Path::new(DEFAULT_WORK);
    let account = lookup_passwd("order-up-cook")?;
    let collect = provider == "patch";

    // SAFETY: reading process uid/euid.
    let (uid, euid) = unsafe { (libc::getuid(), libc::geteuid()) };
    ensure!(
        account.uid == uid && euid == account.uid,
        "Expected a fixed provider under the order-up-cook account"
    );
    if collect {
        ensure!(
            !workspace.is_empty() && arguments.is_empty(),
            "Patch collection takes a session checkout"
        );
    }

    let providers: BTreeMap<String, ProviderSpec> = if collect {
        BTreeMap::new()
    } else {
        let raw = std::fs::read_to_string(&cfg.providers_manifest)
            .with_context(|| format!("read providers manifest {}", cfg.providers_manifest))?;
        serde_json::from_str(&raw)?
    };
    let spec = if collect {
        None
    } else {
        Some(
            providers
                .get(provider)
                .ok_or_else(|| anyhow!("Unknown provider: {provider}"))?,
        )
    };
    let (binary, closure) = match spec {
        None => (cfg.collect.as_str(), cfg.collect_closure.as_str()),
        Some(s) => (s.binary.as_str(), s.closure.as_str()),
    };

    // SAFETY: set group-friendly umask 0007 and chdir("/") before assembling sandbox args.
    unsafe {
        libc::umask(0o007);
    }
    std::env::set_current_dir("/")?;

    let mut kept_fds: Vec<libc::c_int> = Vec::new();
    let mut args: Vec<String> = vec![
        "--unshare-all".into(),
        "--new-session".into(),
        "--die-with-parent".into(),
        "--cap-drop".into(),
        "ALL".into(),
        "--proc".into(),
        "/proc".into(),
        "--dev".into(),
        "/dev".into(),
    ];

    if collect {
        args.extend(["--size".into(), (64 * 1024 * 1024).to_string()]);
        // SAFETY: libc::rlimit is a plain C struct; zero-initialization before getrlimit is valid.
        let mut rlim: libc::rlimit = unsafe { std::mem::zeroed() };
        // SAFETY: read current RLIMIT_AS and cap to 512 MiB.
        if unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut rlim) } == 0 {
            let cap: libc::rlim_t = 512 * 1024 * 1024;
            let mut target = cap;
            if rlim.rlim_cur != libc::RLIM_INFINITY {
                target = target.min(rlim.rlim_cur);
            }
            if rlim.rlim_max != libc::RLIM_INFINITY {
                target = target.min(rlim.rlim_max);
            }
            let next = libc::rlimit {
                rlim_cur: target,
                rlim_max: target,
            };
            // SAFETY: next is a valid initialized rlimit with rlim_cur <= rlim_max.
            if unsafe { libc::setrlimit(libc::RLIMIT_AS, &next) } != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
    }

    args.extend([
        "--tmpfs".into(),
        "/tmp".into(),
        "--dir".into(),
        "/etc".into(),
        "--dir".into(),
        "/bin".into(),
        "--dir".into(),
        "/usr/bin".into(),
        "--dir".into(),
        "/nix/store".into(),
    ]);

    let closure_text = std::fs::read_to_string(closure)?;
    for pkg in closure_text.lines() {
        if !pkg.is_empty() {
            args.extend(["--ro-bind".into(), pkg.to_owned(), pkg.to_owned()]);
        }
    }

    args.extend([
        "--symlink".into(),
        cfg.bash.clone(),
        "/bin/sh".into(),
        "--symlink".into(),
        cfg.bash.clone(),
        "/bin/bash".into(),
        "--symlink".into(),
        cfg.env_bin.clone(),
        "/usr/bin/env".into(),
        "--ro-bind".into(),
        cfg.ca_bundle.clone(),
        "/etc/ssl/certs/ca-certificates.crt".into(),
    ]);

    args.extend(account_file(
        "passwd",
        &format!(
            "order-up-cook:x:{}:{}:Line Cook:{}:/bin/bash\n",
            account.uid,
            account.gid,
            home.display()
        ),
        &mut kept_fds,
    )?);
    args.extend(account_file(
        "group",
        &format!("order-up-cook:x:{}:\n", account.gid),
        &mut kept_fds,
    )?);
    args.extend(["--tmpfs".into(), home.to_string_lossy().into_owned()]);

    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("HOME".into(), home.to_string_lossy().into_owned());
    env.insert("USER".into(), "order-up-cook".into());
    env.insert("LOGNAME".into(), "order-up-cook".into());
    env.insert("PATH".into(), cfg.tool_path.clone());
    env.insert("SHELL".into(), "/bin/bash".into());
    env.insert("LANG".into(), "C.UTF-8".into());
    env.insert("TERM".into(), "dumb".into());
    env.insert("SSL_CERT_FILE".into(), cfg.ca_bundle.clone());
    env.insert("NODE_EXTRA_CA_CERTS".into(), cfg.ca_bundle.clone());
    env.insert("GIT_TERMINAL_PROMPT".into(), "0".into());

    if let Some(spec) = spec {
        let state_host = home.join(&spec.state_dir);
        let state_fd = owned_directory(None, &state_host, account.uid, false)?;
        set_inheritable(state_fd)?;
        kept_fds.push(state_fd);

        args.push("--share-net".into());
        env.insert("HTTPS_PROXY".into(), cfg.proxy.clone());
        env.insert("HTTP_PROXY".into(), cfg.proxy.clone());

        match spec.adapter.as_str() {
            "codex" => {
                args.extend([
                    "--bind-fd".into(),
                    state_fd.to_string(),
                    state_host.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/codex/config.toml".into(),
                ]);
                env.insert(
                    "CODEX_HOME".into(),
                    state_host.to_string_lossy().into_owned(),
                );
            }
            "claude" => {
                args.extend([
                    "--bind-fd".into(),
                    state_fd.to_string(),
                    state_host.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/claude-code/managed-settings.json".into(),
                ]);
                env.insert(
                    "CLAUDE_CONFIG_DIR".into(),
                    state_host.to_string_lossy().into_owned(),
                );
                env.insert(
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
                    "1".into(),
                );
                env.insert("ENABLE_CLAUDEAI_MCP_SERVERS".into(), "false".into());
                if let Some(ref cred) = spec.credential_file {
                    if let Some(token) = secret_file(home, cred, "Claude")? {
                        env.insert("CLAUDE_CODE_OAUTH_TOKEN".into(), token);
                    }
                }
            }
            "antigravity" => {
                let settings_host = state_host.join("settings.json");
                match std::fs::symlink_metadata(&settings_host) {
                    Ok(meta) => {
                        ensure!(
                            meta.file_type().is_file(),
                            "Refusing non-regular settings.json in Antigravity state directory"
                        );
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
                let state_guest = home.join(".gemini").join("antigravity-cli");
                args.extend([
                    "--dir".into(),
                    home.join(".gemini").to_string_lossy().into_owned(),
                    "--bind-fd".into(),
                    state_fd.to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    state_guest
                        .join("settings.json")
                        .to_string_lossy()
                        .into_owned(),
                ]);
                env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
                env.insert("SSH_CONNECTION".into(), "127.0.0.1 0 127.0.0.1 0".into());
            }
            "opencode" => {
                let state_guest = home.join(".local").join("share").join("opencode");
                args.extend([
                    "--dir".into(),
                    home.join(".config").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local/share").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local/state").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".cache").to_string_lossy().into_owned(),
                    "--bind-fd".into(),
                    state_fd.to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/opencode/config.json".into(),
                ]);
                env.insert("OPENCODE_CONFIG".into(), "/etc/opencode/config.json".into());
                env.insert("OPENCODE_DISABLE_MODELS_FETCH".into(), "true".into());
                env.insert("NO_PROXY".into(), "127.0.0.1,localhost".into());
                env.insert(
                    "XDG_CONFIG_HOME".into(),
                    home.join(".config").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_DATA_HOME".into(),
                    home.join(".local/share").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_STATE_HOME".into(),
                    home.join(".local/state").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_CACHE_HOME".into(),
                    home.join(".cache").to_string_lossy().into_owned(),
                );
                if let Ok(pw) = std::env::var("OPENCODE_PASSWORD") {
                    if !pw.is_empty() {
                        ensure!(
                            opencode_pw_re().is_match(&pw),
                            "Invalid OPENCODE_PASSWORD format"
                        );
                        env.insert("OPENCODE_PASSWORD".into(), pw);
                    } else if arguments.first().map(String::as_str) == Some("serve") {
                        bail!("OpenCode serve requires OPENCODE_PASSWORD");
                    }
                } else if arguments.first().map(String::as_str) == Some("serve") {
                    bail!("OpenCode serve requires OPENCODE_PASSWORD");
                }
                if let Some(ref cred) = spec.credential_file {
                    if let Some(key) = secret_file(home, cred, provider)? {
                        args.extend(ro_bind_text(
                            "opencode-api-key",
                            &key,
                            "/etc/opencode-api-key",
                            &mut kept_fds,
                        )?);
                    } else if arguments.first().map(String::as_str) != Some("--version") {
                        bail!(
                            "No API key stored for {provider}; run order-up-cook-login {provider}"
                        );
                    }
                }
            }
            "gemini" => {
                let state_guest = home.join(".gemini");
                args.extend([
                    "--bind-fd".into(),
                    state_fd.to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/gemini-cli/system-settings.json".into(),
                ]);
                env.insert(
                    "GEMINI_CLI_SYSTEM_SETTINGS_PATH".into(),
                    "/etc/gemini-cli/system-settings.json".into(),
                );
                env.insert("NO_BROWSER".into(), "1".into());
                if let Some(ref cred) = spec.credential_file {
                    if let Some(key) = secret_file(home, cred, provider)? {
                        env.insert("GEMINI_API_KEY".into(), key);
                    }
                }
            }
            other => bail!("Unknown provider adapter: {other}"),
        }
    }

    let chdir_path = if !workspace.is_empty() {
        let path = PathBuf::from(workspace);
        let op = lookup_passwd(&cfg.operator)?;
        args.extend(workspace_mounts(
            work,
            &path,
            op.uid,
            collect,
            &mut kept_fds,
        )?);
        args.extend(account_file(
            "gitconfig",
            &format!("[safe]\n\tdirectory = {}\n", path.display()),
            &mut kept_fds,
        )?);
        env.insert("GIT_CONFIG_SYSTEM".into(), "/etc/gitconfig".into());
        path
    } else {
        PathBuf::from("/tmp")
    };

    args.extend([
        "--chdir".into(),
        chdir_path.to_string_lossy().into_owned(),
        "--remount-ro".into(),
        "/".into(),
        "--".into(),
        cfg.ipc_scope.clone(),
        binary.to_owned(),
    ]);
    args.extend(arguments.iter().cloned());

    // Keep all inherited descriptors open across exec.
    let err = Command::new(&cfg.bwrap)
        .args(&args)
        .env_clear()
        .envs(&env)
        .exec();

    // Only reached if execve fails; close descriptors cleanly before returning error.
    for fd in kept_fds {
        // SAFETY: each fd in kept_fds is uniquely owned by this launcher until exec.
        unsafe { libc::close(fd) };
    }
    Err(anyhow!("exec {} failed: {err}", cfg.bwrap))
}

const MAX_REFUSAL_LOG_CHARS: usize = 512;

/// Sanitize a launcher refusal message for single-line syslog output by collapsing
/// ASCII control characters (including newlines and NULs) and bounding length.
pub fn sanitize_refusal_message(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_space = false;
    let mut chars = 0usize;
    for ch in raw.chars() {
        let mapped = if ch.is_control() { ' ' } else { ch };
        if mapped.is_whitespace() {
            if !out.is_empty() && !prev_space {
                if chars >= MAX_REFUSAL_LOG_CHARS {
                    break;
                }
                out.push(' ');
                chars += 1;
                prev_space = true;
            }
        } else {
            if chars >= MAX_REFUSAL_LOG_CHARS {
                break;
            }
            out.push(mapped);
            chars += 1;
            prev_space = false;
        }
    }
    let trimmed = out.trim_end().to_owned();
    if trimmed.is_empty() {
        "unknown launch refusal".to_owned()
    } else {
        trimmed
    }
}

/// Record a non-secret Line Cook launch refusal in syslog (`order-up-cook-launch`)
/// so callers that drain helper stderr (such as Paseo's OpenCode v2 runtime) still
/// leave an actionable diagnostic in `journalctl`.
pub fn log_launch_refusal(message: &str) {
    let clean = sanitize_refusal_message(message);
    let Ok(c_msg) = CString::new(clean) else {
        return;
    };
    // SAFETY: static NUL-terminated ident and format strings; `c_msg` is a valid CString
    // passed as `%s` (never as a format string), and `closelog` balances `openlog`.
    unsafe {
        libc::openlog(
            c"order-up-cook-launch".as_ptr(),
            libc::LOG_PID,
            libc::LOG_USER,
        );
        libc::syslog(
            libc::LOG_ERR,
            c"Line Cook launch refused: %s".as_ptr(),
            c_msg.as_ptr(),
        );
        libc::closelog();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn sanitize_refusal_message_collapses_controls_and_bounds_length() {
        assert_eq!(
            sanitize_refusal_message(
                "No API key stored for openrouter;\n\trun order-up-cook-login openrouter\0"
            ),
            "No API key stored for openrouter; run order-up-cook-login openrouter"
        );
        assert_eq!(
            sanitize_refusal_message("  \n\t\0  "),
            "unknown launch refusal"
        );
        let long = "a".repeat(800);
        assert_eq!(
            sanitize_refusal_message(&long).chars().count(),
            MAX_REFUSAL_LOG_CHARS
        );
    }

    #[test]
    fn workspace_mounts_binds_browser_channel_past_git_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let rid = Uuid::new_v4().hyphenated().to_string();
        let sess = Uuid::new_v4().hyphenated().to_string();
        let checkout = work.join(&rid).join("1").join("review").join(&sess);
        let git_dir = checkout.join(".git");
        let channel = git_dir.join("order-up-browser");
        std::fs::create_dir_all(&channel).unwrap();

        let mut p = work.clone();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        for comp in [&rid, "1", "review", &sess, ".git"] {
            p = p.join(comp);
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        }
        std::fs::set_permissions(&channel, std::fs::Permissions::from_mode(0o750)).unwrap();

        let uid = unsafe { libc::getuid() };
        let mut fds = Vec::new();
        let mounts = workspace_mounts(&work, &checkout, uid, false, &mut fds).unwrap();
        // The review checkout is a throwaway overlay, never a host bind.
        assert_eq!(mounts[0], "--overlay-src");
        assert_eq!(mounts[1], format!("/proc/self/fd/{}", fds[0]));
        assert_eq!(mounts[2], "--tmp-overlay");
        assert_eq!(mounts[3], checkout.to_string_lossy());
        assert!(!mounts.iter().any(|a| a == "--bind-fd"));
        let overlay_pos = mounts.iter().rposition(|a| a == "--tmp-overlay").unwrap();
        assert_eq!(mounts[overlay_pos + 1], git_dir.to_string_lossy());
        let chan_pos = mounts
            .iter()
            .position(|a| a == &channel.to_string_lossy().into_owned())
            .unwrap();
        assert!(chan_pos > overlay_pos);
        assert_eq!(mounts[chan_pos - 2], "--ro-bind-fd");

        for fd in fds {
            unsafe { libc::close(fd) };
        }
    }

    #[test]
    fn workspace_mounts_binds_implement_checkout_writable() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let rid = Uuid::new_v4().hyphenated().to_string();
        let sess = Uuid::new_v4().hyphenated().to_string();
        let checkout = work.join(&rid).join("1").join("implement").join(&sess);
        let git_dir = checkout.join(".git");
        std::fs::create_dir_all(&git_dir).unwrap();

        let mut p = work.clone();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        for comp in [&rid, "1", "implement", &sess, ".git"] {
            p = p.join(comp);
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        }

        let uid = unsafe { libc::getuid() };
        let mut fds = Vec::new();
        let mounts = workspace_mounts(&work, &checkout, uid, false, &mut fds).unwrap();
        assert_eq!(mounts[0], "--bind-fd");
        assert_eq!(mounts[2], checkout.to_string_lossy());
        assert_eq!(
            mounts.iter().filter(|a| *a == "--tmp-overlay").count(),
            1,
            "only .git is overlaid for implement sessions"
        );
        let overlay_pos = mounts.iter().position(|a| a == "--tmp-overlay").unwrap();
        assert_eq!(mounts[overlay_pos + 1], git_dir.to_string_lossy());
        assert!(!mounts.iter().any(|a| a.ends_with("order-up-browser")));

        for fd in fds {
            unsafe { libc::close(fd) };
        }
    }
}
