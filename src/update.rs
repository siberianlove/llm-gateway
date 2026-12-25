//! Self-update (ADR-026): check GitHub Releases for a newer version, let the
//! operator download and install it from the dashboard, and hand the restart
//! off to a short-lived child process.
//!
//! Why a child process: a running executable cannot be replaced while the
//! process is alive (Windows locks the image file; on any OS an in-place swap
//! risks a half-written binary if the process dies mid-write). So the running
//! gateway never touches its own binary. Instead:
//!
//! 1. `check`    - one HTTPS GET to the GitHub Releases API (opt-out:
//!    `updates.enabled: false`), comparing the latest tag with
//!    `CARGO_PKG_VERSION`. Runs periodically in the background
//!    and on demand from the dashboard.
//! 2. `download` - explicit dashboard action: stream the release asset
//!    (`.tar.gz` on unix, `.zip` on Windows) into a staging
//!    directory under the system temp dir, verify its SHA256
//!    against the release's `SHA256SUMS.txt`, and extract the
//!    binary.
//! 3. `install`  - explicit dashboard action: spawn the staged (new) binary
//!    with the hidden `--update-apply` flag and the gateway's
//!    original arguments, holding the write end of its stdin
//!    pipe open. The gateway then drains and exits; the child
//!    sees EOF on stdin, copies itself over the old executable
//!    and restarts it.
//!
//! Nothing here is automatic: checks are periodic and cheap, but downloads
//! and installs only ever happen on an explicit operator action.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use sha2::Digest as _;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::UpdatesConfig;

/// Release assets are named `llm-gateway-<platform>.<ext>` by
/// `.github/workflows/release.yml`; the platform strings must match it.
fn asset_name_for(os: &str, arch: &str) -> Option<String> {
    let platform = match (os, arch) {
        ("linux", "x86_64") => "linux-x86_64",
        ("linux", "aarch64") => "linux-aarch64",
        ("macos", "x86_64") => "macos-x86_64",
        ("macos", "aarch64") => "macos-aarch64",
        ("windows", "x86_64") => "windows-x86_64",
        ("windows", "aarch64") => "windows-aarch64",
        _ => return None,
    };
    let ext = if os == "windows" { "zip" } else { "tar.gz" };
    Some(format!("llm-gateway-{platform}.{ext}"))
}

/// The update lifecycle phase, serialized for the dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// `updates.enabled: false` - no checks, no endpoints.
    Disabled,
    /// Nothing happening; a check may run at any time.
    Idle,
    /// A version check is in flight.
    Checking,
    /// The latest release is not newer than the running version.
    UpToDate,
    /// A newer release exists and its asset is downloadable.
    Available,
    /// The asset is being streamed to the staging directory.
    Downloading,
    /// The asset was downloaded, verified and extracted; awaiting install.
    Ready,
    /// The apply child was spawned; the gateway is draining and will exit.
    Installing,
}

/// Serializable snapshot of the update state machine, embedded in
/// `/admin/status` so the dashboard can poll it like everything else.
#[derive(Debug, Clone, Serialize)]
pub struct UpdateState {
    pub enabled: bool,
    pub phase: Phase,
    pub current_version: String,
    pub latest_version: Option<String>,
    /// Release notes of the latest release, truncated for the UI.
    pub notes: Option<String>,
    /// Download progress (bytes), while `phase == downloading`.
    pub received_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    /// Path of the verified staged binary, while ready/installing.
    pub staged_path: Option<String>,
    pub last_error: Option<String>,
    pub last_checked_unix: Option<u64>,
    /// Internal: resolved asset URL for the latest release (not serialized;
    /// the dashboard never needs it - it only ever triggers actions).
    #[serde(skip)]
    asset_url: Option<String>,
    /// Internal: resolved asset name for the latest release.
    #[serde(skip)]
    asset_name: Option<String>,
}

/// One GitHub release entry (only the fields we use).
#[derive(Debug, Deserialize)]
struct Release {
    tag_name: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    assets: Vec<Asset>,
}

#[derive(Debug, Deserialize)]
struct Asset {
    name: String,
    browser_download_url: String,
}

/// Parse a version tag into a comparable `[major, minor, patch]` tuple.
/// Tolerates a leading `v`/`V` and strips prerelease/build metadata
/// (`1.2.3-rc1` -> `[1, 2, 3]`). Missing components default to 0, so
/// `"1"` and `"1.0.0"` compare equal. Garbage (`""`, `"abc"`) is `None`.
fn parse_version(s: &str) -> Option<Vec<u64>> {
    let s = s.trim().trim_start_matches(['v', 'V']);
    let core = s.split(['-', '+']).next().unwrap_or(s);
    let mut parts = core.split('.');
    let major = parts.next()?.trim().parse().ok()?;
    let (minor, patch) = match (parts.next(), parts.next()) {
        (Some(a), Some(b)) => (a.trim().parse().ok()?, b.trim().parse().ok()?),
        (Some(a), None) => (a.trim().parse().ok()?, 0),
        (None, _) => (0, 0),
    };
    Some(vec![major, minor, patch])
}

/// `true` when `candidate` is strictly newer than `current`. Unparseable
/// input is never newer (fail-safe: a broken tag cannot trigger updates).
fn is_newer(candidate: &str, current: &str) -> bool {
    match (parse_version(candidate), parse_version(current)) {
        (Some(a), Some(b)) => a > b,
        _ => false,
    }
}

/// Extract the SHA256 for `asset` from a `SHA256SUMS.txt` body. Handles the
/// `sha256sum` text format (`<hash>  <name>`) and the binary marker form
/// (`<hash> *<name>`); the hash match is case-insensitive.
fn parse_sums(text: &str, asset: &str) -> Option<String> {
    for line in text.lines() {
        let mut it = line.split_whitespace();
        let (Some(hash), Some(name)) = (it.next(), it.next()) else {
            continue;
        };
        let name = name.trim_start_matches('*');
        if name == asset && hash.len() == 64 && hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

/// Truncate release notes to a UI-friendly bound on a char boundary.
fn truncate_notes(s: &str) -> String {
    const LIMIT: usize = 4000;
    if s.len() <= LIMIT {
        return s.to_string();
    }
    // Back off to the last char boundary at or below LIMIT so a multibyte
    // character is never split.
    let mut end = LIMIT;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = s[..end].to_string();
    out.push('…');
    out
}

/// Sanitized staging directory for a release version, under the system temp
/// dir: `<temp>/llm-gateway-update/<version>`.
fn staging_dir(version: &str) -> PathBuf {
    let mapped: String = version
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    // Collapse runs of dots: names like ".." or "a..b" can be treated
    // specially by tooling that interpolates paths. One run -> one
    // underscore; single dots ("v1.2.3") survive untouched.
    let mut safe = String::with_capacity(mapped.len());
    let mut dots = 0usize;
    for c in mapped.chars() {
        if c == '.' {
            dots += 1;
        } else {
            if dots > 0 {
                safe.push(if dots == 1 { '.' } else { '_' });
                dots = 0;
            }
            safe.push(c);
        }
    }
    if dots > 0 {
        safe.push(if dots == 1 { '.' } else { '_' });
    }
    std::env::temp_dir().join("llm-gateway-update").join(safe)
}

/// Sibling temp path used by the apply child while swapping binaries.
fn sibling_tmp(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(".update-new");
    PathBuf::from(s)
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Build the shared HTTP client: GitHub API headers, optional
/// `GITHUB_TOKEN` (raises the rate limit from 60/h to 5000/h).
fn http_client() -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::USER_AGENT,
        reqwest::header::HeaderValue::from_static(concat!(
            "llm-gateway/",
            env!("CARGO_PKG_VERSION")
        )),
    );
    headers.insert(
        reqwest::header::ACCEPT,
        reqwest::header::HeaderValue::from_static("application/vnd.github+json"),
    );
    if let Ok(token) = std::env::var("GITHUB_TOKEN")
        && let Ok(value) = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
    {
        headers.insert(reqwest::header::AUTHORIZATION, value);
    }
    reqwest::Client::builder()
        .default_headers(headers)
        .connect_timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default()
}

/// The self-update state machine. One instance lives in `AppState`; the
/// admin endpoints and the periodic checker drive it.
pub struct UpdateManager {
    cfg: UpdatesConfig,
    http: reqwest::Client,
    state: Mutex<UpdateState>,
    /// Serializes check/download/install so phases cannot race.
    op: Mutex<()>,
    /// Write end of the apply child's stdin pipe, held for the manager's
    /// lifetime: the child sees EOF exactly when this gateway exits.
    apply_stdin: std::sync::Mutex<Option<std::process::ChildStdin>>,
}

impl UpdateManager {
    pub fn new(cfg: UpdatesConfig) -> Self {
        let phase = if cfg.enabled {
            Phase::Idle
        } else {
            Phase::Disabled
        };
        let state = UpdateState {
            enabled: cfg.enabled,
            phase,
            current_version: env!("CARGO_PKG_VERSION").to_string(),
            latest_version: None,
            notes: None,
            received_bytes: None,
            total_bytes: None,
            staged_path: None,
            last_error: None,
            last_checked_unix: None,
            asset_url: None,
            asset_name: None,
        };
        Self {
            cfg,
            http: http_client(),
            state: Mutex::new(state),
            op: Mutex::new(()),
            apply_stdin: std::sync::Mutex::new(None),
        }
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    pub fn check_interval(&self) -> Duration {
        self.cfg.check_interval
    }

    /// Snapshot for `/admin/status`.
    pub async fn state(&self) -> UpdateState {
        self.state.lock().await.clone()
    }

    /// One version check. Errors when disabled or when another update
    /// operation owns the state machine; a staged (`ready`) update is left
    /// untouched - installing it takes precedence over re-checking.
    pub async fn check(&self) -> Result<(), String> {
        let _guard = self.op.lock().await;
        let prev_phase = {
            let mut st = self.state.lock().await;
            if !st.enabled {
                return Err("update checks are disabled (updates.enabled: false)".into());
            }
            match st.phase {
                Phase::Downloading | Phase::Installing => {
                    return Err("another update operation is in progress".into());
                }
                Phase::Ready => {
                    // A staged update takes precedence; do not disturb it.
                    st.last_checked_unix = Some(now_unix());
                    return Ok(());
                }
                _ => {}
            }
            let prev = st.phase;
            st.phase = Phase::Checking;
            st.last_error = None;
            prev
        };

        let release = match self.fetch_latest().await {
            Ok(r) => r,
            Err(e) => {
                let mut st = self.state.lock().await;
                st.phase = prev_phase;
                st.last_error = Some(e);
                return Err(st.last_error.clone().unwrap_or_default());
            }
        };

        let tag = release.tag_name.trim().to_string();
        let current = env!("CARGO_PKG_VERSION").to_string();
        let newer = is_newer(&tag, &current);
        let mut st = self.state.lock().await;
        st.last_checked_unix = Some(now_unix());
        st.latest_version = Some(tag.trim_start_matches(['v', 'V']).to_string());
        st.notes = release.body.as_deref().map(truncate_notes);
        if !newer {
            st.phase = Phase::UpToDate;
            st.asset_url = None;
            st.asset_name = None;
            return Ok(());
        }
        let (os, arch) = (std::env::consts::OS, std::env::consts::ARCH);
        match asset_name_for(os, arch) {
            Some(name) => match release.assets.iter().find(|a| a.name == name) {
                Some(asset) => {
                    st.phase = Phase::Available;
                    st.asset_url = Some(asset.browser_download_url.clone());
                    st.asset_name = Some(name);
                }
                None => {
                    st.phase = Phase::UpToDate;
                    st.last_error = Some(format!(
                        "release {tag} has no asset '{name}' for {os}-{arch}"
                    ));
                }
            },
            None => {
                st.phase = Phase::UpToDate;
                st.last_error = Some(format!("no release asset for {os}-{arch}"));
            }
        }
        Ok(())
    }

    /// `GET /repos/<repo>/releases/latest` - the single cheap HTTPS GET the
    /// whole feature rests on.
    async fn fetch_latest(&self) -> Result<Release, String> {
        let url = format!(
            "https://api.github.com/repos/{}/releases/latest",
            self.cfg.repo
        );
        let resp = self
            .http
            .get(&url)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|e| format!("GitHub API request failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            let code = status.as_u16();
            let hint = match code {
                404 => " (repository or latest release not found)",
                403 => " (rate limited - set GITHUB_TOKEN to raise the limit)",
                _ => "",
            };
            return Err(format!("GitHub API returned HTTP {code}{hint}"));
        }
        resp.json::<Release>()
            .await
            .map_err(|e| format!("malformed GitHub API response: {e}"))
    }

    /// Transition to `downloading` if an update is available. The actual
    /// work runs in a background task (`spawn_download`); this only gates
    /// the phase so concurrent calls cannot double-download.
    pub async fn begin_download(&self) -> Result<(), String> {
        let _guard = self.op.lock().await;
        let mut st = self.state.lock().await;
        if !st.enabled {
            return Err("updates are disabled".into());
        }
        if st.phase != Phase::Available {
            return Err(format!(
                "no update available to download (phase: {:?})",
                st.phase
            ));
        }
        st.phase = Phase::Downloading;
        st.received_bytes = Some(0);
        st.total_bytes = None;
        st.last_error = None;
        Ok(())
    }

    /// Run the download in the background (call right after `begin_download`).
    pub fn spawn_download(self: Arc<Self>) {
        tokio::spawn(async move {
            match self.run_download().await {
                Ok(binary) => {
                    let mut st = self.state.lock().await;
                    st.phase = Phase::Ready;
                    st.staged_path = Some(binary.to_string_lossy().into_owned());
                    st.received_bytes = None;
                    st.total_bytes = None;
                }
                Err(e) => {
                    let mut st = self.state.lock().await;
                    st.phase = Phase::Available;
                    st.received_bytes = None;
                    st.total_bytes = None;
                    st.last_error = Some(e);
                }
            }
        });
    }

    /// Stream the asset into the staging dir, verify SHA256 against the
    /// release's `SHA256SUMS.txt`, extract the binary, return its path.
    async fn run_download(&self) -> Result<PathBuf, String> {
        let (asset_url, asset_name) = {
            let st = self.state.lock().await;
            match (&st.asset_url, &st.asset_name) {
                (Some(url), Some(name)) => (url.clone(), name.clone()),
                _ => return Err("no asset resolved for download".into()),
            }
        };
        let tag = {
            let st = self.state.lock().await;
            st.latest_version.clone().unwrap_or_default()
        };
        let stage = staging_dir(&tag);
        tokio::fs::create_dir_all(&stage)
            .await
            .map_err(|e| format!("cannot create staging dir: {e}"))?;

        // 1. Stream the archive to a `.part` file, tracking progress.
        let archive_path = stage.join(format!("{asset_name}.part"));
        let mut file = tokio::fs::File::create(&archive_path)
            .await
            .map_err(|e| format!("cannot create {}: {e}", archive_path.display()))?;
        let mut resp = self
            .http
            .get(&asset_url)
            .send()
            .await
            .map_err(|e| format!("asset download failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("asset download returned HTTP {}", resp.status()));
        }
        let total = resp.content_length();
        let mut received: u64 = 0;
        let mut hasher = sha2::Sha256::new();
        use tokio::io::AsyncWriteExt;
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| format!("asset download failed: {e}"))?
        {
            use sha2::Digest;
            hasher.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|e| format!("write failed: {e}"))?;
            received += chunk.len() as u64;
            let mut st = self.state.lock().await;
            st.received_bytes = Some(received);
            st.total_bytes = total;
        }
        file.flush()
            .await
            .map_err(|e| format!("flush failed: {e}"))?;
        drop(file);
        let hex = {
            use sha2::Digest;
            let digest = hasher.finalize();
            digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };

        // 2. Verify against SHA256SUMS.txt published with the release.
        let sums_url = format!(
            "{}/SHA256SUMS.txt",
            asset_url
                .rsplit_once('/')
                .map(|(base, _)| base)
                .unwrap_or("")
        );
        let expected = match self.http.get(&sums_url).send().await {
            Ok(resp) if resp.status().is_success() => {
                let text = resp.text().await.unwrap_or_default();
                parse_sums(&text, &asset_name)
            }
            _ => None,
        };
        match expected {
            Some(expected) if expected == hex => {}
            Some(expected) => {
                let _ = tokio::fs::remove_file(&archive_path).await;
                return Err(format!(
                    "SHA256 mismatch for {asset_name}: expected {expected}, got {hex}"
                ));
            }
            None => {
                let _ = tokio::fs::remove_file(&archive_path).await;
                return Err(format!(
                    "no SHA256 entry for {asset_name} in {sums_url} - refusing to run unverified code"
                ));
            }
        }

        // 3. Extract the binary from the archive.
        let binary_name = if cfg!(windows) {
            "llm-gateway.exe"
        } else {
            "llm-gateway"
        };
        let binary_path = stage.join(binary_name);
        extract_archive(&archive_path, &binary_path, &asset_name).await?;
        let _ = tokio::fs::remove_file(&archive_path).await; // archive no longer needed
        Ok(binary_path)
    }

    /// Spawn the staged binary with `--update-apply` and the gateway's
    /// original arguments, holding its stdin pipe open. The caller (admin
    /// endpoint) then cancels the gateway shutdown token so the gateway
    /// drains and exits; the child sees EOF and performs the swap.
    pub async fn install(&self) -> Result<(), String> {
        let _guard = self.op.lock().await;
        let (staged, replay) = {
            let st = self.state.lock().await;
            if !st.enabled {
                return Err("updates are disabled".into());
            }
            if st.phase != Phase::Ready {
                return Err(format!(
                    "no verified update is staged (phase: {:?})",
                    st.phase
                ));
            }
            let staged = st
                .staged_path
                .clone()
                .ok_or_else(|| "staged binary path missing".to_string())?;
            (staged, std::env::args_os().skip(1).collect::<Vec<_>>())
        };
        let staged = PathBuf::from(staged);
        if !staged.is_file() {
            return Err(format!("staged binary vanished: {}", staged.display()));
        }
        let old_exe = std::env::current_exe()
            .map_err(|e| format!("cannot resolve current executable: {e}"))?;
        let mut child = std::process::Command::new(&staged)
            .arg("--update-apply")
            .arg(&old_exe)
            .args(&replay)
            .stdin(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot spawn update applier: {e}"))?;
        // Hold the write end of the pipe: the child waits for EOF on it,
        // which happens exactly when this gateway process exits.
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "apply child has no stdin pipe".to_string())?;
        *self.apply_stdin.lock().unwrap_or_else(|e| e.into_inner()) = Some(stdin);
        let mut st = self.state.lock().await;
        st.phase = Phase::Installing;
        Ok(())
    }
}

/// Extract `binary_name` from a `.tar.gz` (unix) or `.zip` (Windows)
/// archive into `binary_path`, preserving the executable bit on unix.
async fn extract_archive(
    archive_path: &Path,
    binary_path: &Path,
    asset_name: &str,
) -> Result<(), String> {
    if asset_name.ends_with(".zip") {
        #[cfg(windows)]
        {
            let file = std::fs::File::open(archive_path)
                .map_err(|e| format!("cannot open archive: {e}"))?;
            let mut zip =
                zip::ZipArchive::new(file).map_err(|e| format!("cannot read zip archive: {e}"))?;
            let mut entry = zip
                .by_name("llm-gateway.exe")
                .map_err(|e| format!("llm-gateway.exe not found in archive: {e}"))?;
            let mut dest = std::fs::File::create(binary_path)
                .map_err(|e| format!("cannot create {}: {e}", binary_path.display()))?;
            std::io::copy(&mut entry, &mut dest).map_err(|e| format!("extraction failed: {e}"))?;
        }
        #[cfg(not(windows))]
        {
            let _ = (archive_path, binary_path);
            return Err("zip assets are only supported on Windows".into());
        }
    } else {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file = std::fs::File::open(archive_path)
                .map_err(|e| format!("cannot open archive: {e}"))?;
            let decoder = flate2::read::GzDecoder::new(file);
            let mut archive = tar::Archive::new(decoder);
            let stage = binary_path
                .parent()
                .ok_or_else(|| "binary path has no parent".to_string())?;
            let mut found = false;
            for entry in archive
                .entries()
                .map_err(|e| format!("cannot read tar archive: {e}"))?
            {
                let mut entry = entry.map_err(|e| format!("tar entry error: {e}"))?;
                let path = entry
                    .path()
                    .map_err(|e| format!("tar path error: {e}"))?
                    .to_path_buf();
                if path
                    .file_name()
                    .map(|n| n == std::ffi::OsStr::new("llm-gateway"))
                    == Some(true)
                {
                    entry
                        .unpack_in(stage)
                        .map_err(|e| format!("extraction failed: {e}"))?;
                    found = true;
                }
            }
            if !found {
                return Err("llm-gateway not found in archive".into());
            }
            std::fs::set_permissions(binary_path, std::fs::Permissions::from_mode(0o755))
                .map_err(|e| format!("cannot set permissions: {e}"))?;
        }
        #[cfg(not(unix))]
        {
            let _ = (archive_path, binary_path);
            return Err("tar.gz assets are only supported on unix".into());
        }
    }
    if !binary_path.is_file() {
        return Err(format!(
            "extraction produced no binary at {}",
            binary_path.display()
        ));
    }
    Ok(())
}

/// Periodic background checks (ADR-026): first check 30s after startup,
/// then every `updates.check_interval_secs`. No-op when disabled. The
/// token cancels the loop on gateway shutdown.
pub fn spawn_periodic_checks(manager: Arc<UpdateManager>, shutdown: CancellationToken) {
    if !manager.enabled() {
        return;
    }
    let interval = manager.check_interval();
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(30)) => {}
            _ = shutdown.cancelled() => return,
        }
        loop {
            if let Err(e) = manager.check().await {
                tracing::warn!(error = %e, "update check failed");
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.cancelled() => return,
            }
        }
    });
}

/// Hidden `--update-apply` mode (ADR-026): the staged new binary, spawned
/// by the old gateway as `--update-apply <old-exe> <original args...>`.
///
/// Protocol:
/// 1. Wait for EOF on stdin - the old gateway holds the write end of the
///    pipe open, so EOF means it has exited.
/// 2. Copy this (new) binary over the old executable: first to a sibling
///    temp path, then rename over the target, so a crash mid-copy can never
///    leave the old binary half-written.
/// 3. Restart the gateway with the original arguments, inheriting stdio.
///
/// Returns the process exit code. Never touches the config: this runs
/// before any config is loaded.
pub fn run_apply(args: &[std::ffi::OsString]) -> i32 {
    let Some((old_exe, replay)) = args.split_first() else {
        eprintln!("update-apply: missing arguments (expected <old-exe> [args...])");
        return 2;
    };
    eprintln!("update-apply: waiting for the old gateway to exit...");
    // 1. Wait for the old gateway to exit: EOF on the inherited stdin pipe.
    let mut stdin = std::io::stdin();
    let mut buf = [0u8; 64];
    loop {
        match stdin.read(&mut buf) {
            Ok(0) | Err(_) => break, // EOF (or closed): the old process is gone.
            Ok(_) => {}              // Unexpected bytes: drain and keep waiting.
        }
    }
    // 2. Replace the old executable with this (new) binary.
    let me = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("update-apply: cannot resolve own path: {e}");
            return 1;
        }
    };
    let tmp = sibling_tmp(Path::new(old_exe));
    if let Err(e) = std::fs::copy(&me, &tmp) {
        eprintln!(
            "update-apply: cannot stage new binary ({}): {e}",
            tmp.display()
        );
        return 1;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(e) = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)) {
            eprintln!("update-apply: warning: cannot set permissions: {e}");
        }
    }
    if let Err(e) = std::fs::rename(&tmp, old_exe) {
        let _ = std::fs::remove_file(&tmp);
        eprintln!(
            "update-apply: cannot replace {} with the new binary: {e}",
            old_exe.display()
        );
        return 1;
    }
    eprintln!("update-apply: replaced {} - restarting", old_exe.display());
    // 3. Restart with the original arguments, inheriting stdio.
    match std::process::Command::new(old_exe).args(replay).spawn() {
        Ok(_) => {
            eprintln!("update-apply: restarted");
            0
        }
        Err(e) => {
            eprintln!("update-apply: binary replaced but restart failed: {e}");
            eprintln!(
                "update-apply: start it manually: {} {}",
                old_exe.display(),
                replay
                    .iter()
                    .map(|a| a.to_string_lossy())
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_version_basics() {
        assert_eq!(parse_version("0.3.4"), Some(vec![0, 3, 4]));
        assert_eq!(parse_version("v0.3.4"), Some(vec![0, 3, 4]));
        assert_eq!(parse_version("V1.2"), Some(vec![1, 2, 0]));
        assert_eq!(parse_version("1"), Some(vec![1, 0, 0]));
        // Prerelease/build metadata is stripped for comparison.
        assert_eq!(parse_version("1.2.3-rc1"), Some(vec![1, 2, 3]));
        assert_eq!(parse_version("1.2.3+build5"), Some(vec![1, 2, 3]));
        // Garbage is None.
        assert_eq!(parse_version(""), None);
        assert_eq!(parse_version("abc"), None);
        assert_eq!(parse_version("1.x.3"), None);
    }

    #[test]
    fn is_newer_is_strict_and_fail_safe() {
        assert!(is_newer("v0.3.5", "0.3.4"));
        assert!(is_newer("0.4.0", "0.3.99"));
        assert!(is_newer("1.0.0", "0.99.99"));
        assert!(!is_newer("0.3.4", "0.3.4"));
        assert!(!is_newer("0.3.3", "0.3.4"));
        // Unparseable tags are never newer (fail-safe).
        assert!(!is_newer("nightly", "0.3.4"));
        assert!(!is_newer("0.3.5", "garbage"));
    }

    #[test]
    fn parse_sums_formats() {
        let body = "deadbeef".repeat(8); // 64 hex chars
        let sums = format!(
            "{body}  llm-gateway-linux-x86_64.tar.gz\n\
             aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  other.tar.gz\n"
        );
        assert_eq!(
            parse_sums(&sums, "llm-gateway-linux-x86_64.tar.gz"),
            Some(body.clone())
        );
        assert_eq!(parse_sums(&sums, "missing.tar.gz"), None);
        // Binary marker form and uppercase hashes.
        let sums = format!("{} *llm-gateway-macos-aarch64.tar.gz", body.to_uppercase());
        assert_eq!(
            parse_sums(&sums, "llm-gateway-macos-aarch64.tar.gz"),
            Some(body)
        );
        // Wrong-length hash is rejected.
        assert_eq!(parse_sums("abcd  x.tar.gz", "x.tar.gz"), None);
    }

    #[test]
    fn truncate_notes_respects_char_boundaries() {
        assert_eq!(truncate_notes("short"), "short");
        let long = "ю".repeat(5000); // 2 bytes per char
        let out = truncate_notes(&long);
        assert!(out.ends_with('…'));
        // The cut lands exactly on the boundary: 2000 full chars + the
        // ellipsis. A split char would make this count impossible.
        assert_eq!(out.chars().count(), 2001);
        assert!(out.chars().all(|c| c != '\u{fffd}'));
    }

    #[test]
    fn asset_names_match_release_workflow() {
        // Must match `.github/workflows/release.yml` PLATFORM values.
        assert_eq!(
            asset_name_for("linux", "x86_64").as_deref(),
            Some("llm-gateway-linux-x86_64.tar.gz")
        );
        assert_eq!(
            asset_name_for("linux", "aarch64").as_deref(),
            Some("llm-gateway-linux-aarch64.tar.gz")
        );
        assert_eq!(
            asset_name_for("macos", "x86_64").as_deref(),
            Some("llm-gateway-macos-x86_64.tar.gz")
        );
        assert_eq!(
            asset_name_for("macos", "aarch64").as_deref(),
            Some("llm-gateway-macos-aarch64.tar.gz")
        );
        assert_eq!(
            asset_name_for("windows", "x86_64").as_deref(),
            Some("llm-gateway-windows-x86_64.zip")
        );
        assert_eq!(
            asset_name_for("windows", "aarch64").as_deref(),
            Some("llm-gateway-windows-aarch64.zip")
        );
        assert_eq!(asset_name_for("freebsd", "x86_64"), None);
        assert_eq!(asset_name_for("linux", "riscv64"), None);
    }

    #[test]
    fn staging_dir_is_sanitized() {
        let dir = staging_dir("v0.3.5");
        assert!(dir.ends_with("llm-gateway-update/v0.3.5"));
        let dir = staging_dir("../../etc/passwd");
        // No path traversal: every component is sanitized.
        assert!(!dir.to_string_lossy().contains(".."));
    }

    #[test]
    fn sibling_tmp_is_sibling() {
        let tmp = sibling_tmp(Path::new("/usr/local/bin/llm-gateway"));
        assert_eq!(
            tmp.to_string_lossy(),
            "/usr/local/bin/llm-gateway.update-new"
        );
    }

    #[tokio::test]
    async fn disabled_manager_rejects_everything() {
        let mgr = UpdateManager::new(UpdatesConfig {
            enabled: false,
            ..Default::default()
        });
        let st = mgr.state().await;
        assert!(!st.enabled);
        assert_eq!(st.phase, Phase::Disabled);
        assert!(mgr.check().await.is_err());
        assert!(mgr.begin_download().await.is_err());
        assert!(mgr.install().await.is_err());
    }

    #[tokio::test]
    async fn idle_manager_has_nothing_to_download_or_install() {
        let mgr = UpdateManager::new(UpdatesConfig::default());
        let st = mgr.state().await;
        assert_eq!(st.phase, Phase::Idle);
        assert_eq!(st.current_version, env!("CARGO_PKG_VERSION"));
        // No update available: download/install are refused (409 material).
        assert!(mgr.begin_download().await.is_err());
        assert!(mgr.install().await.is_err());
    }

    #[tokio::test]
    async fn periodic_checker_is_noop_when_disabled() {
        let mgr = Arc::new(UpdateManager::new(UpdatesConfig {
            enabled: false,
            ..Default::default()
        }));
        let shutdown = CancellationToken::new();
        // Must not panic and must return immediately (no task spawned).
        spawn_periodic_checks(mgr, shutdown);
    }
}
