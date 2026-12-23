use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use parking_lot::Mutex;
use reqwest::header::{ACCEPT, LOCATION};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::state::ShutdownAction;

pub const GITHUB_REPO: &str = "Fartmaster14/torrserver-rs";
const RELEASE_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_API_BYTES: usize = 1024 * 1024;
const MAX_CHECKSUMS_BYTES: usize = 256 * 1024;
const MAX_BINARY_BYTES: usize = 64 * 1024 * 1024;
const MAX_REDIRECT_HOPS: usize = 5;
const API_TIMEOUT: Duration = Duration::from_secs(10);
const BINARY_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_NOTES_BYTES: usize = 4096;

#[derive(Debug, Clone, Serialize)]
pub struct UpdateCheckResult {
    pub current_version: String,
    pub latest_version: String,
    pub update_available: bool,
    pub release_url: String,
    pub published_at: String,
    pub notes: String,
    pub asset_name: Option<String>,
    pub asset_size: Option<u64>,
    pub has_checksums: bool,
    pub can_self_update: bool,
    pub self_update_reason: Option<String>,
    #[serde(skip_serializing)]
    pub(crate) asset_download_url: Option<String>,
    #[serde(skip_serializing)]
    pub(crate) checksums_download_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpdateApplyResult {
    pub status: &'static str,
    pub version: String,
}

#[derive(Debug)]
pub enum UpdateApplyError {
    Conflict(String),
    BadRequest(String),
    Internal(anyhow::Error),
}

struct ApplyGuard(Arc<AtomicBool>);

impl Drop for ApplyGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct TempFileGuard(Option<PathBuf>);

impl TempFileGuard {
    fn disarm(&mut self) -> Option<PathBuf> {
        self.0.take()
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(ref p) = self.0 {
            let _ = fs::remove_file(p);
        }
    }
}

/// Maps current OS/arch to release asset filename matching `scripts/build-all.ps1`.
pub fn expected_asset_name() -> Option<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("windows", "x86_64") => Some("torrserver-rs-windows-amd64.exe"),
        ("windows", "aarch64") => Some("torrserver-rs-windows-arm64.exe"),
        ("linux", "x86_64") => Some("torrserver-rs-linux-amd64"),
        ("linux", "aarch64") => Some("torrserver-rs-linux-arm64"),
        ("linux", "arm") => Some("torrserver-rs-linux-armv7"),
        ("android", "aarch64") => Some("torrserver-rs-android-arm64"),
        ("android", "arm") => Some("torrserver-rs-android-armv7"),
        ("android", "x86_64") => Some("torrserver-rs-android-amd64"),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemverParts {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
    pub pre: Option<String>,
}

/// Parses `v?MAJOR.MINOR.PATCH[-PRERELEASE][+BUILD]` tags.
pub fn parse_semver(raw: &str) -> Option<SemverParts> {
    let trimmed = raw.trim();
    let no_v = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    let no_build = no_v.split('+').next()?.trim();
    let (core, pre) = match no_build.split_once('-') {
        Some((c, p)) => {
            let p_trim = p.trim();
            if p_trim.is_empty() {
                return None;
            }
            (c, Some(p_trim.to_owned()))
        }
        None => (no_build, None),
    };
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some(SemverParts {
        major,
        minor,
        patch,
        pre,
    })
}

fn compare_prerelease(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let mut ia = a.split('.');
    let mut ib = b.split('.');
    loop {
        match (ia.next(), ib.next()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(sa), Some(sb)) => {
                let ord = match (sa.parse::<u64>(), sb.parse::<u64>()) {
                    (Ok(na), Ok(nb)) => na.cmp(&nb),
                    (Ok(_), Err(_)) => Ordering::Less,
                    (Err(_), Ok(_)) => Ordering::Greater,
                    (Err(_), Err(_)) => sa.cmp(sb),
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
        }
    }
}

/// Returns `true` iff `latest` is strictly newer than `current`.
pub fn is_newer_version(current: &str, latest: &str) -> bool {
    let (Some(cur), Some(lat)) = (parse_semver(current), parse_semver(latest)) else {
        return false;
    };
    let core_ord = (lat.major, lat.minor, lat.patch).cmp(&(cur.major, cur.minor, cur.patch));
    if core_ord != std::cmp::Ordering::Equal {
        return core_ord == std::cmp::Ordering::Greater;
    }
    match (&cur.pre, &lat.pre) {
        (None, None) => false,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (Some(cp), Some(lp)) => compare_prerelease(lp, cp) == std::cmp::Ordering::Greater,
    }
}

/// Strictly validates that `raw` is an `https://` GitHub / GitHub CDN URL.
pub fn validate_github_https_url(raw: &str) -> anyhow::Result<url::Url> {
    let parsed = url::Url::parse(raw.trim()).context("invalid GitHub URL")?;
    if parsed.scheme() != "https" {
        bail!("GitHub updater only allows https:// URLs");
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("URL credentials are not allowed");
    }
    let host = parsed
        .host_str()
        .map(|h| h.to_ascii_lowercase())
        .context("GitHub URL missing host")?;
    let allowed = host == "api.github.com"
        || host == "github.com"
        || (host.ends_with(".githubusercontent.com")
            && host.len() > ".githubusercontent.com".len());
    if !allowed {
        bail!("blocked non-GitHub host {host:?}");
    }
    Ok(parsed)
}

/// Parses `SHA256SUMS.txt` and extracts the 32-byte digest matching `asset_name`.
pub fn parse_sha256sums(raw: &str, asset_name: &str) -> anyhow::Result<[u8; 32]> {
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let hex_digest = parts.next().unwrap_or("").trim();
        let raw_name = parts
            .next()
            .unwrap_or("")
            .trim()
            .trim_start_matches('*')
            .trim_start_matches("./");
        if raw_name == asset_name {
            if hex_digest.len() != 64 || !hex_digest.bytes().all(|b| b.is_ascii_hexdigit()) {
                bail!("malformed SHA-256 digest for {asset_name}");
            }
            let decoded = hex::decode(hex_digest)
                .map_err(|err| anyhow::anyhow!("invalid SHA-256 hex for {asset_name}: {err}"))?;
            let arr: [u8; 32] = decoded
                .try_into()
                .map_err(|_| anyhow::anyhow!("unexpected SHA-256 length for {asset_name}"))?;
            return Ok(arr);
        }
    }
    bail!("SHA256SUMS.txt does not contain checksum for {asset_name}")
}

pub const EMBEDDED_ANDROID_UPDATE_REASON: &str = "Embedded Android build updates via APK";

/// Checks whether this running instance can atomically replace its own executable.
pub fn check_self_update_capability(
    exe_path: Option<&Path>,
    read_only: bool,
) -> (bool, Option<String>) {
    check_self_update_capability_for(exe_path, read_only, false)
}

/// Checks self-update capability, disabling in-place updates for embedded Android builds.
pub fn check_self_update_capability_for(
    exe_path: Option<&Path>,
    read_only: bool,
    embedded_android: bool,
) -> (bool, Option<String>) {
    if embedded_android {
        return (false, Some(EMBEDDED_ANDROID_UPDATE_REASON.to_owned()));
    }
    if read_only {
        return (false, Some("Read-only mode (--rdb) is active".to_owned()));
    }
    if expected_asset_name().is_none() {
        return (
            false,
            Some("Unsupported OS/architecture for automatic binary matching".to_owned()),
        );
    }
    #[cfg(target_os = "linux")]
    if Path::new("/.dockerenv").exists() {
        return (
            false,
            Some("Running inside Docker; update the container image instead".to_owned()),
        );
    }
    let Some(exe) = exe_path else {
        return (
            false,
            Some("Unable to resolve current executable path".to_owned()),
        );
    };
    let Some(parent) = exe.parent() else {
        return (
            false,
            Some("Executable path has no parent directory".to_owned()),
        );
    };

    let probe_path = parent.join(format!(".torrserver-update-probe-{}", std::process::id()));
    match fs::File::create(&probe_path) {
        Ok(f) => {
            drop(f);
            let _ = fs::remove_file(&probe_path);
            (true, None)
        }
        Err(_) => (
            false,
            Some(
                "Executable directory is not writable (e.g. systemd ProtectSystem=strict); update binary manually"
                    .to_owned(),
            ),
        ),
    }
}

fn truncate_utf8_bytes(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = raw[..end].to_owned();
    out.push_str("...");
    out
}

#[derive(Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
    size: u64,
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    html_url: String,
    #[serde(default)]
    published_at: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

/// Manages manual GitHub release checks and verified in-place binary updates.
#[derive(Clone)]
pub struct UpdateManager {
    exe_path: Option<PathBuf>,
    read_only: bool,
    embedded_android: bool,
    self_update_capability: Arc<OnceLock<(bool, Option<String>)>>,
    cache: Arc<Mutex<Option<(Instant, UpdateCheckResult)>>>,
    apply_in_progress: Arc<AtomicBool>,
}

impl UpdateManager {
    pub fn new(exe_path: Option<PathBuf>, read_only: bool, embedded_android: bool) -> Self {
        Self {
            exe_path,
            read_only,
            embedded_android,
            self_update_capability: Arc::new(OnceLock::new()),
            cache: Arc::new(Mutex::new(None)),
            apply_in_progress: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn check_update(&self, _force: bool) -> anyhow::Result<UpdateCheckResult> {
        if self.embedded_android {
            let current_version = env!("CARGO_PKG_VERSION").to_owned();
            return Ok(UpdateCheckResult {
                current_version: current_version.clone(),
                latest_version: current_version,
                update_available: false,
                release_url: String::new(),
                published_at: String::new(),
                notes: String::new(),
                asset_name: None,
                asset_size: None,
                has_checksums: false,
                can_self_update: false,
                self_update_reason: Some(EMBEDDED_ANDROID_UPDATE_REASON.to_owned()),
                asset_download_url: None,
                checksums_download_url: None,
            });
        }
        let force = _force;
        if !force
            && let Some((fetched_at, cached)) = self.cache.lock().as_ref()
            && Instant::now().saturating_duration_since(*fetched_at) < RELEASE_CACHE_TTL
        {
            return Ok(cached.clone());
        }

        let api_url = format!("https://api.github.com/repos/{GITHUB_REPO}/releases/latest");
        let raw_json = self
            .fetch_github_bytes(
                &api_url,
                Some("application/vnd.github+json"),
                API_TIMEOUT,
                MAX_API_BYTES,
            )
            .await?;
        let release: GitHubRelease = serde_json::from_slice(&raw_json)
            .context("failed to parse GitHub releases/latest JSON")?;

        let current_version = env!("CARGO_PKG_VERSION").to_owned();
        let latest_version = release.tag_name.trim().to_owned();
        let update_available = is_newer_version(&current_version, &latest_version);

        let target_asset = expected_asset_name();
        let matched_asset =
            target_asset.and_then(|name| release.assets.iter().find(|a| a.name == name));
        let checksums_asset = release.assets.iter().find(|a| a.name == "SHA256SUMS.txt");

        let (can_self_update, self_update_reason) = self
            .self_update_capability
            .get_or_init(|| {
                check_self_update_capability_for(
                    self.exe_path.as_deref(),
                    self.read_only,
                    self.embedded_android,
                )
            })
            .clone();

        let result = UpdateCheckResult {
            current_version,
            latest_version,
            update_available,
            release_url: release.html_url,
            published_at: release.published_at,
            notes: truncate_utf8_bytes(release.body.trim(), MAX_NOTES_BYTES),
            asset_name: target_asset.map(ToOwned::to_owned),
            asset_size: matched_asset.map(|a| a.size),
            has_checksums: checksums_asset.is_some(),
            can_self_update,
            self_update_reason,
            asset_download_url: matched_asset.map(|a| a.browser_download_url.clone()),
            checksums_download_url: checksums_asset.map(|a| a.browser_download_url.clone()),
        };

        *self.cache.lock() = Some((Instant::now(), result.clone()));
        Ok(result)
    }

    pub async fn apply_update(
        &self,
        shutdown_tx: watch::Sender<ShutdownAction>,
    ) -> Result<UpdateApplyResult, UpdateApplyError> {
        if self
            .apply_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(UpdateApplyError::Conflict(
                "an update is already in progress".to_owned(),
            ));
        }
        let _apply_guard = ApplyGuard(Arc::clone(&self.apply_in_progress));

        let (can_self_update, reason) = check_self_update_capability_for(
            self.exe_path.as_deref(),
            self.read_only,
            self.embedded_android,
        );
        if !can_self_update {
            return Err(UpdateApplyError::BadRequest(
                reason.unwrap_or_else(|| "self-update is disabled".to_owned()),
            ));
        }
        let exe_path = self.exe_path.as_ref().ok_or_else(|| {
            UpdateApplyError::BadRequest("executable path unavailable".to_owned())
        })?;
        let exe_dir = exe_path.parent().ok_or_else(|| {
            UpdateApplyError::BadRequest("executable parent directory unavailable".to_owned())
        })?;

        let check = self
            .check_update(true)
            .await
            .map_err(UpdateApplyError::Internal)?;
        if !check.update_available {
            return Err(UpdateApplyError::BadRequest(format!(
                "already running latest version ({})",
                check.current_version
            )));
        }
        let asset_name = check.asset_name.as_deref().ok_or_else(|| {
            UpdateApplyError::BadRequest("no matching asset name for current platform".to_owned())
        })?;
        let binary_url = check.asset_download_url.as_deref().ok_or_else(|| {
            UpdateApplyError::BadRequest(format!(
                "release {} is missing asset {asset_name}",
                check.latest_version
            ))
        })?;
        let checksums_url = check.checksums_download_url.as_deref().ok_or_else(|| {
            UpdateApplyError::BadRequest(format!(
                "release {} is missing SHA256SUMS.txt",
                check.latest_version
            ))
        })?;

        let checksums_bytes = self
            .fetch_github_bytes(checksums_url, None, API_TIMEOUT, MAX_CHECKSUMS_BYTES)
            .await
            .map_err(UpdateApplyError::Internal)?;
        let checksums_str = std::str::from_utf8(&checksums_bytes).map_err(|err| {
            UpdateApplyError::Internal(anyhow::anyhow!("invalid UTF-8 in SHA256SUMS.txt: {err}"))
        })?;
        let expected_sha256 =
            parse_sha256sums(checksums_str, asset_name).map_err(UpdateApplyError::Internal)?;

        let tmp_path = exe_dir.join(format!(".torrserver-rs.update-{}.tmp", std::process::id()));
        let _ = fs::remove_file(&tmp_path);
        let mut tmp_guard = TempFileGuard(Some(tmp_path.clone()));

        let computed_sha256 = self
            .download_github_to_file(binary_url, &tmp_path, BINARY_TIMEOUT, MAX_BINARY_BYTES)
            .await
            .map_err(UpdateApplyError::Internal)?;
        if computed_sha256 != expected_sha256 {
            return Err(UpdateApplyError::Internal(anyhow::anyhow!(
                "SHA-256 verification failed for {asset_name}"
            )));
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755))
                .map_err(|err| UpdateApplyError::Internal(err.into()))?;
        }

        let smoke_path = tmp_path.clone();
        tokio::task::spawn_blocking(move || smoke_test_binary(&smoke_path))
            .await
            .map_err(|err| UpdateApplyError::Internal(err.into()))?
            .map_err(UpdateApplyError::Internal)?;

        let exe_owned = exe_path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            swap_binary_in_place(&exe_owned, &tmp_path)?;
            let _ = tmp_guard.disarm();
            Ok::<(), anyhow::Error>(())
        })
        .await
        .map_err(|err| UpdateApplyError::Internal(err.into()))?
        .map_err(UpdateApplyError::Internal)?;

        let latest_version = check.latest_version.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = shutdown_tx.send(ShutdownAction::Restart);
        });

        Ok(UpdateApplyResult {
            status: "updating",
            version: latest_version,
        })
    }

    async fn send_github_get(
        &self,
        initial_url: &str,
        accept: Option<&str>,
        timeout: Duration,
    ) -> anyhow::Result<reqwest::Response> {
        crate::init_crypto_provider();
        let mut current = initial_url.trim().to_owned();
        let ua = format!("torrserver-rs/{}", env!("CARGO_PKG_VERSION"));

        for hop in 0..=MAX_REDIRECT_HOPS {
            let parsed_gh = validate_github_https_url(&current)?;
            let validated = crate::net_guard::validate_public_http_url(parsed_gh.as_str()).await?;
            let mut builder = reqwest::Client::builder()
                .timeout(timeout)
                .redirect(reqwest::redirect::Policy::none())
                .user_agent(&ua);
            if !validated.is_ip_literal {
                builder = builder.resolve_to_addrs(&validated.host, &validated.addrs);
            }
            let client = builder.build().context("build GitHub HTTP client")?;
            let mut req = client.get(validated.url.clone());
            if let Some(acc) = accept {
                req = req.header(ACCEPT, acc);
            }
            let resp = req
                .send()
                .await
                .with_context(|| format!("GitHub GET {} failed", validated.url))?;

            if resp.status().is_redirection() {
                if hop == MAX_REDIRECT_HOPS {
                    bail!("too many GitHub redirects");
                }
                let loc = resp
                    .headers()
                    .get(LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .context("GitHub redirect missing Location header")?;
                let next_url = validated
                    .url
                    .join(loc)
                    .context("invalid GitHub redirect Location")?;
                current = next_url.to_string();
                continue;
            }

            if !resp.status().is_success() {
                bail!("GitHub returned HTTP {}", resp.status());
            }
            return Ok(resp);
        }

        bail!("GitHub redirect loop exhausted")
    }

    async fn fetch_github_bytes(
        &self,
        url: &str,
        accept: Option<&str>,
        timeout: Duration,
        max_bytes: usize,
    ) -> anyhow::Result<Vec<u8>> {
        let mut resp = self.send_github_get(url, accept, timeout).await?;
        if let Some(cl) = resp.content_length()
            && cl > max_bytes as u64
        {
            bail!("GitHub response Content-Length {cl} exceeds limit {max_bytes}");
        }
        let mut out = Vec::new();
        while let Some(chunk) = resp.chunk().await.context("read GitHub response chunk")? {
            if out.len().saturating_add(chunk.len()) > max_bytes {
                bail!("GitHub response exceeded limit of {max_bytes} bytes");
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }

    async fn download_github_to_file(
        &self,
        url: &str,
        dest: &Path,
        timeout: Duration,
        max_bytes: usize,
    ) -> anyhow::Result<[u8; 32]> {
        use tokio::io::AsyncWriteExt;
        let mut resp = self.send_github_get(url, None, timeout).await?;
        if let Some(cl) = resp.content_length()
            && cl > max_bytes as u64
        {
            bail!("binary Content-Length {cl} exceeds limit {max_bytes}");
        }

        let mut file = tokio::fs::File::create(dest)
            .await
            .with_context(|| format!("failed to create {}", dest.display()))?;
        let mut hasher = Sha256::new();
        let mut total: usize = 0;

        while let Some(chunk) = resp.chunk().await.context("read binary chunk")? {
            total = total
                .checked_add(chunk.len())
                .ok_or_else(|| anyhow::anyhow!("downloaded binary size overflow"))?;
            if total > max_bytes {
                bail!("downloaded binary exceeded limit of {max_bytes} bytes");
            }
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
        }
        if total == 0 {
            bail!("downloaded binary is empty");
        }
        file.flush().await?;
        file.sync_all().await?;
        drop(file);

        let digest: [u8; 32] = hasher.finalize().into();
        Ok(digest)
    }
}

fn smoke_test_binary(bin_path: &Path) -> anyhow::Result<()> {
    let mut child = std::process::Command::new(bin_path)
        .arg("--version")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .with_context(|| format!("failed to execute {}", bin_path.display()))?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match child.try_wait()? {
            Some(status) => {
                if !status.success() {
                    bail!("downloaded binary --version exited with {status}");
                }
                let mut stdout_str = String::new();
                if let Some(mut out) = child.stdout.take() {
                    let _ = out.read_to_string(&mut stdout_str);
                }
                if !stdout_str.contains("torrserver-rs") {
                    bail!("downloaded binary --version output did not contain torrserver-rs");
                }
                return Ok(());
            }
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    bail!("downloaded binary --version smoke test timed out");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

fn swap_binary_in_place(exe_path: &Path, tmp_path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        fs::rename(tmp_path, exe_path).with_context(|| {
            format!(
                "failed to replace executable {} with {}",
                exe_path.display(),
                tmp_path.display()
            )
        })?;
        Ok(())
    }

    #[cfg(windows)]
    {
        let mut old_os = exe_path.as_os_str().to_os_string();
        old_os.push(".old");
        let old_path = PathBuf::from(old_os);
        let _ = fs::remove_file(&old_path);
        fs::rename(exe_path, &old_path).with_context(|| {
            format!(
                "failed to move current executable {} aside",
                exe_path.display()
            )
        })?;
        if let Err(install_err) = fs::rename(tmp_path, exe_path) {
            let mut rollback_err = None;
            for attempt in 0..5 {
                match fs::rename(&old_path, exe_path) {
                    Ok(()) => {
                        rollback_err = None;
                        break;
                    }
                    Err(err) => {
                        let transient = err.kind() == std::io::ErrorKind::PermissionDenied
                            || matches!(err.raw_os_error(), Some(5 | 32 | 33));
                        rollback_err = Some(err);
                        if !transient || attempt == 4 {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }
            if let Some(rb_err) = rollback_err {
                bail!(
                    "failed to install new executable {}: {install_err}; rollback from {} also failed: {rb_err} (backup retained at {})",
                    exe_path.display(),
                    old_path.display(),
                    old_path.display()
                );
            }
            bail!(
                "failed to install new executable {}: {install_err}",
                exe_path.display()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_semver_and_is_newer_version_cover_all_cases() {
        assert_eq!(
            parse_semver("v1.2.3"),
            Some(SemverParts {
                major: 1,
                minor: 2,
                patch: 3,
                pre: None,
            })
        );
        assert_eq!(
            parse_semver("V0.2.0-rc.1"),
            Some(SemverParts {
                major: 0,
                minor: 2,
                patch: 0,
                pre: Some("rc.1".to_owned()),
            })
        );
        assert!(parse_semver("invalid").is_none());
        assert!(parse_semver("1.2").is_none());
        assert!(parse_semver("1.2.3-").is_none());

        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("0.9.9", "v1.0.0"));
        assert!(!is_newer_version("0.2.0", "0.2.0"));
        assert!(!is_newer_version("0.2.0", "v0.1.9"));
        // Pre-release vs stable semantics.
        assert!(is_newer_version("0.2.0-rc1", "0.2.0"));
        assert!(!is_newer_version("0.2.0", "0.2.0-rc1"));
        assert!(is_newer_version("0.2.0-rc.1", "0.2.0-rc.2"));
        assert!(!is_newer_version("0.1.0", "not-a-tag"));
    }

    #[test]
    fn parse_sha256sums_validates_format_and_asset() {
        let digest = "a".repeat(64);
        let sums = format!(
            "# comment\n{digest}  torrserver-rs-linux-amd64\n{}  other-file\n",
            "b".repeat(64)
        );
        let parsed = parse_sha256sums(&sums, "torrserver-rs-linux-amd64").expect("valid checksum");
        assert_eq!(parsed, [0xaa; 32]);

        assert!(parse_sha256sums(&sums, "missing-asset").is_err());

        let bad_hex = format!("{}zz  torrserver-rs-linux-amd64\n", "a".repeat(62));
        assert!(parse_sha256sums(&bad_hex, "torrserver-rs-linux-amd64").is_err());

        let short_hex = "abcd  torrserver-rs-linux-amd64\n";
        assert!(parse_sha256sums(short_hex, "torrserver-rs-linux-amd64").is_err());
    }

    #[test]
    fn validate_github_https_url_allows_github_hosts_and_blocks_others() {
        assert!(
            validate_github_https_url(
                "https://api.github.com/repos/Fartmaster14/torrserver-rs/releases/latest"
            )
            .is_ok()
        );
        assert!(
            validate_github_https_url(
                "https://github.com/Fartmaster14/torrserver-rs/releases/download/v0.2.0/a"
            )
            .is_ok()
        );
        assert!(
            validate_github_https_url(
                "https://objects.githubusercontent.com/github-production-release-asset/123"
            )
            .is_ok()
        );

        assert!(validate_github_https_url("http://github.com/Fartmaster14/torrserver-rs").is_err());
        assert!(validate_github_https_url("https://evil.com/payload").is_err());
        assert!(validate_github_https_url("https://github.com.evil.com/payload").is_err());
        assert!(validate_github_https_url("https://githubusercontent.com/bad").is_err());
        assert!(validate_github_https_url("https://user:pass@github.com/bad").is_err());
    }

    #[test]
    fn check_self_update_capability_respects_read_only_and_writable_dir() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let fake_exe = dir.path().join("torrserver-rs");

        let (ro_ok, ro_reason) = check_self_update_capability(Some(&fake_exe), true);
        assert!(!ro_ok);
        assert!(ro_reason.is_some());

        if expected_asset_name().is_some() && !Path::new("/.dockerenv").exists() {
            let (ok, reason) = check_self_update_capability(Some(&fake_exe), false);
            assert!(ok, "expected writable dir ok, got {reason:?}");
            assert!(reason.is_none());
        }

        let (emb_ok, emb_reason) = check_self_update_capability_for(Some(&fake_exe), false, true);
        assert!(!emb_ok);
        assert_eq!(emb_reason.as_deref(), Some(EMBEDDED_ANDROID_UPDATE_REASON));
    }

    #[tokio::test]
    async fn embedded_android_apply_update_returns_bad_request() {
        let mgr = UpdateManager::new(None, false, true);
        let (tx, _rx) = watch::channel(ShutdownAction::None);
        match mgr.apply_update(tx).await {
            Err(UpdateApplyError::BadRequest(msg)) => {
                assert_eq!(msg, EMBEDDED_ANDROID_UPDATE_REASON);
            }
            other => panic!("expected BadRequest for embedded Android update, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn embedded_android_check_update_short_circuits_offline() {
        let mgr = UpdateManager::new(None, false, true);
        let res = mgr
            .check_update(true)
            .await
            .expect("offline embedded check");
        assert_eq!(res.current_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(res.latest_version, env!("CARGO_PKG_VERSION"));
        assert!(!res.update_available);
        assert!(!res.can_self_update);
        assert_eq!(
            res.self_update_reason.as_deref(),
            Some(EMBEDDED_ANDROID_UPDATE_REASON)
        );
    }
}
