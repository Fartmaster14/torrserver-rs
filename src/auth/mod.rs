use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::Write,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use parking_lot::{Mutex, RwLock};
use tracing::{info, warn};

use crate::{models::WafLists, state::AppState};

static ACCS_WRITE_LOCK: Mutex<()> = Mutex::new(());

pub const MAX_AUTH_FAILURES: u32 = 10;
pub const AUTH_FAIL_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const AUTH_LOCKOUT_DURATION: Duration = Duration::from_secs(5 * 60);
pub const MAX_AUTH_RATE_LIMIT_ENTRIES: usize = 4096;

#[derive(Debug, Clone)]
struct AuthFailWindow {
    first_fail: Instant,
    count: u32,
    locked_until: Option<Instant>,
    last_seen: Instant,
}

/// Per-IP Basic Auth brute-force rate limiter (10 invalid credential attempts in 5m -> 5m lockout).
#[derive(Debug, Clone, Default)]
pub struct AuthRateLimiter {
    entries: Arc<Mutex<HashMap<IpAddr, AuthFailWindow>>>,
}

impl AuthRateLimiter {
    /// Returns remaining lockout seconds if `ip` is currently locked out.
    pub fn check_lockout(&self, ip: IpAddr) -> Option<u64> {
        let now = Instant::now();
        let mut map = self.entries.lock();
        let until = map.get(&ip)?.locked_until?;
        if until > now {
            let secs = until.saturating_duration_since(now).as_secs().max(1);
            Some(secs)
        } else {
            map.remove(&ip);
            None
        }
    }

    /// Records a failed credential verification attempt (only call when `Authorization` was supplied).
    pub fn record_failure(&self, ip: IpAddr) {
        let now = Instant::now();
        let mut map = self.entries.lock();
        if !map.contains_key(&ip) && map.len() >= MAX_AUTH_RATE_LIMIT_ENTRIES {
            map.retain(|_, w| match w.locked_until {
                Some(until) => until > now,
                None => now.saturating_duration_since(w.first_fail) < AUTH_FAIL_WINDOW,
            });
            while map.len() >= MAX_AUTH_RATE_LIMIT_ENTRIES {
                let oldest_ip = map.iter().min_by_key(|(_, w)| w.last_seen).map(|(k, _)| *k);
                if let Some(k) = oldest_ip {
                    map.remove(&k);
                } else {
                    break;
                }
            }
        }

        let entry = map.entry(ip).or_insert(AuthFailWindow {
            first_fail: now,
            count: 0,
            locked_until: None,
            last_seen: now,
        });

        let window_expired = entry
            .locked_until
            .map(|until| until <= now)
            .unwrap_or_else(|| now.saturating_duration_since(entry.first_fail) >= AUTH_FAIL_WINDOW);
        if window_expired {
            entry.first_fail = now;
            entry.count = 1;
            entry.locked_until = None;
            entry.last_seen = now;
            return;
        }

        entry.count = entry.count.saturating_add(1);
        entry.last_seen = now;
        if entry.count >= MAX_AUTH_FAILURES && entry.locked_until.is_none() {
            entry.locked_until = Some(now + AUTH_LOCKOUT_DURATION);
        }
    }

    /// Clears failure history for `ip` after valid authentication.
    pub fn reset(&self, ip: IpAddr) {
        self.entries.lock().remove(&ip);
    }
}

/// Per-request client IP captured from socket `ConnectInfo` by `attach_auth_context`.
#[derive(Debug, Clone, Copy)]
pub struct PeerIp(pub Option<IpAddr>);

/// Per-request authentication status attached by [`auth_middleware`].
#[derive(Debug, Clone)]
pub struct AuthContext {
    pub required: bool,
    pub user: Option<String>,
}

/// Precomputed `Basic <base64>` header tokens loaded from `<data_dir>/accs.db`.
#[derive(Debug, Clone, Default)]
pub struct AuthStore {
    enabled: bool,
    accounts: BTreeMap<String, String>,
    pairs: Vec<(String, String)>, // (header_value, username)
}

impl AuthStore {
    /// Loads `<data_dir>/accs.db`.
    /// Fails closed on startup when `--httpauth` is enabled and `accs.db` is missing,
    /// invalid JSON, or contains no accounts. When `--httpauth` is disabled, loads any valid
    /// existing `accs.db` so accounts can be inspected/prepared in UI (`enabled = false`).
    pub fn load(data_dir: &Path, http_auth: bool) -> anyhow::Result<Self> {
        let accs_path = data_dir.join("accs.db");
        if !http_auth {
            let Ok(raw) = fs::read(&accs_path) else {
                return Ok(Self::default());
            };
            return match serde_json::from_slice::<BTreeMap<String, String>>(&raw) {
                Ok(accounts) => Ok(Self::from_btreemap(accounts, false)),
                Err(err) => {
                    warn!(
                        path = %accs_path.display(),
                        error = %err,
                        "ignoring unreadable accs.db while --httpauth is disabled"
                    );
                    Ok(Self::default())
                }
            };
        }

        Self::load_strict(&accs_path, true)
    }

    /// Strictly reads `<data_dir>/accs.db` from disk (used by startup with `--httpauth` and `POST /auth/accounts` reload).
    pub fn reload_from_disk(data_dir: &Path, http_auth: bool) -> anyhow::Result<Self> {
        let accs_path = data_dir.join("accs.db");
        Self::load_strict(&accs_path, http_auth)
    }

    fn load_strict(accs_path: &Path, http_auth: bool) -> anyhow::Result<Self> {
        let raw = fs::read(accs_path)
            .map_err(|err| anyhow::anyhow!("failed to read {}: {err}", accs_path.display()))?;

        let accounts: BTreeMap<String, String> = serde_json::from_slice(&raw).map_err(|err| {
            anyhow::anyhow!("failed to parse {} JSON: {err}", accs_path.display())
        })?;

        if http_auth && accounts.is_empty() {
            anyhow::bail!(
                "httpauth enabled but {} contains zero accounts",
                accs_path.display()
            );
        }

        info!(
            path = %accs_path.display(),
            count = accounts.len(),
            enabled = http_auth,
            "loaded HTTP Basic Auth accounts"
        );
        Ok(Self::from_btreemap(accounts, http_auth))
    }

    pub fn from_accounts(accounts: &HashMap<String, String>) -> Self {
        let btree: BTreeMap<String, String> = accounts
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Self::from_btreemap(btree, true)
    }

    pub fn from_btreemap(accounts: BTreeMap<String, String>, enabled: bool) -> Self {
        let pairs = accounts
            .iter()
            .map(|(user, pass)| {
                let token = STANDARD.encode(format!("{user}:{pass}").as_bytes());
                (format!("Basic {token}"), user.clone())
            })
            .collect();
        Self {
            enabled,
            accounts,
            pairs,
        }
    }

    /// Atomically writes `<data_dir>/accs.db` via `.tmp` (`sync_all` + `0o600` on Unix before rename).
    pub fn save_accounts_atomic(
        data_dir: &Path,
        accounts: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        let _guard = ACCS_WRITE_LOCK.lock();
        Self::save_accounts_atomic_locked(data_dir, accounts)
    }

    fn save_accounts_atomic_locked(
        data_dir: &Path,
        accounts: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        fs::create_dir_all(data_dir)?;
        let pretty = serde_json::to_vec_pretty(accounts)?;
        let accs_path = data_dir.join("accs.db");
        let tmp_path = data_dir.join("accs.db.tmp");
        {
            let mut file = fs::File::create(&tmp_path)?;
            file.write_all(&pretty)?;
            file.sync_all()?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
        }
        fs::rename(&tmp_path, &accs_path)?;
        Ok(())
    }

    /// Atomically adds/updates an account in `accs.db` and updates `store` under `ACCS_WRITE_LOCK`.
    pub fn upsert_account(
        store: &RwLock<Self>,
        data_dir: &Path,
        http_auth: bool,
        username: &str,
        password: &str,
    ) -> Result<Self, AuthMutationError> {
        let user = username.trim();
        if user.is_empty()
            || user.len() > 128
            || user.contains(':')
            || user.chars().any(|c| c.is_control())
        {
            return Err(AuthMutationError::BadRequest(
                "invalid username (must be 1..=128 bytes without ':' or control chars)".to_owned(),
            ));
        }
        if password.is_empty() || password.chars().count() < 4 || password.len() > 256 {
            return Err(AuthMutationError::BadRequest(
                "invalid password (must be 4..=256 chars/bytes)".to_owned(),
            ));
        }

        let _guard = ACCS_WRITE_LOCK.lock();
        let mut next_accounts = store.read().accounts_snapshot();
        next_accounts.insert(user.to_owned(), password.to_owned());
        Self::save_accounts_atomic_locked(data_dir, &next_accounts)
            .map_err(|err| AuthMutationError::Internal(format!("failed to save accs.db: {err}")))?;
        let updated = Self::from_btreemap(next_accounts, http_auth);
        *store.write() = updated.clone();
        Ok(updated)
    }

    /// Atomically removes an account in `accs.db` and updates `store` under `ACCS_WRITE_LOCK`.
    pub fn remove_account(
        store: &RwLock<Self>,
        data_dir: &Path,
        http_auth: bool,
        username: &str,
    ) -> Result<Self, AuthMutationError> {
        let user = username.trim();
        if user.is_empty() {
            return Err(AuthMutationError::BadRequest(
                "username is empty".to_owned(),
            ));
        }

        let _guard = ACCS_WRITE_LOCK.lock();
        let mut next_accounts = store.read().accounts_snapshot();
        if !next_accounts.contains_key(user) {
            return Err(AuthMutationError::NotFound(format!(
                "user {user:?} not found"
            )));
        }
        if http_auth && next_accounts.len() <= 1 {
            return Err(AuthMutationError::BadRequest(
                "cannot remove the last account while --httpauth is enabled".to_owned(),
            ));
        }
        next_accounts.remove(user);
        Self::save_accounts_atomic_locked(data_dir, &next_accounts)
            .map_err(|err| AuthMutationError::Internal(format!("failed to save accs.db: {err}")))?;
        let updated = Self::from_btreemap(next_accounts, http_auth);
        *store.write() = updated.clone();
        Ok(updated)
    }

    /// Atomically reloads `accs.db` from disk and updates `store` under `ACCS_WRITE_LOCK`.
    pub fn reload_accounts(
        store: &RwLock<Self>,
        data_dir: &Path,
        http_auth: bool,
    ) -> anyhow::Result<Self> {
        let _guard = ACCS_WRITE_LOCK.lock();
        let reloaded = Self::reload_from_disk(data_dir, http_auth)?;
        *store.write() = reloaded.clone();
        Ok(reloaded)
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn usernames(&self) -> Vec<String> {
        self.accounts.keys().cloned().collect()
    }

    pub fn accounts_snapshot(&self) -> BTreeMap<String, String> {
        self.accounts.clone()
    }

    pub fn verify_header(&self, header_value: Option<&str>) -> Option<String> {
        let value = header_value?;
        let mut matched: Option<&str> = None;
        for (expected, user) in &self.pairs {
            if constant_time_eq(value.as_bytes(), expected.as_bytes()) {
                matched = Some(user.as_str());
            }
        }
        matched.map(ToOwned::to_owned)
    }
}

pub enum AuthMutationError {
    BadRequest(String),
    NotFound(String),
    Internal(String),
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn unauthorized_response() -> Response {
    let mut resp = StatusCode::UNAUTHORIZED.into_response();
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=Authorization Required"),
    );
    resp
}

#[derive(Debug, Clone)]
enum IpRule {
    Exact(IpAddr),
    CidrV4 { net: u32, mask: u32 },
    CidrV6 { net: u128, mask: u128 },
    Prefix(String),
}

impl IpRule {
    fn parse(entry: &str) -> Option<Self> {
        if let Ok(exact) = entry.parse::<IpAddr>() {
            return Some(Self::Exact(exact));
        }
        if let Ok(sock) = entry.parse::<SocketAddr>() {
            return Some(Self::Exact(sock.ip()));
        }
        if let Some((net_str, prefix_str)) = entry.split_once('/')
            && let (Ok(net_ip), Ok(prefix)) = (
                net_str.trim().parse::<IpAddr>(),
                prefix_str.trim().parse::<u32>(),
            )
        {
            return match net_ip {
                IpAddr::V4(b) if prefix <= 32 => {
                    let mask = if prefix == 0 {
                        0u32
                    } else {
                        u32::MAX << (32 - prefix)
                    };
                    Some(Self::CidrV4 {
                        net: u32::from(b) & mask,
                        mask,
                    })
                }
                IpAddr::V6(b) if prefix <= 128 => {
                    let mask = if prefix == 0 {
                        0u128
                    } else {
                        u128::MAX << (128 - prefix)
                    };
                    Some(Self::CidrV6 {
                        net: u128::from(b) & mask,
                        mask,
                    })
                }
                _ => None,
            };
        }
        entry
            .strip_suffix('*')
            .map(|prefix| Self::Prefix(prefix.to_owned()))
    }

    fn matches(&self, ip: IpAddr) -> bool {
        match self {
            Self::Exact(exact) => ip == *exact,
            Self::CidrV4 { net, mask } => {
                matches!(ip, IpAddr::V4(a) if (u32::from(a) & *mask) == *net)
            }
            Self::CidrV6 { net, mask } => {
                matches!(ip, IpAddr::V6(a) if (u128::from(a) & *mask) == *net)
            }
            Self::Prefix(prefix) => ip.to_string().starts_with(prefix),
        }
    }
}

/// Pre-compiled WAF IP/CIDR/prefix rules and normalized referer hosts for zero-alloc per-request checks.
#[derive(Debug, Clone, Default)]
pub struct CompiledWaf {
    lists: WafLists,
    blacklist: Vec<IpRule>,
    whitelist: Vec<IpRule>,
    referer_hosts: HashSet<String>,
}

impl CompiledWaf {
    pub fn from_lists(lists: WafLists) -> Self {
        let blacklist = split_waf_entries(&lists.blacklist)
            .filter_map(IpRule::parse)
            .collect();
        let whitelist = split_waf_entries(&lists.whitelist)
            .filter_map(IpRule::parse)
            .collect();
        let referer_hosts = split_waf_entries(&lists.referers)
            .filter_map(normalize_allowed_referer_host)
            .collect();
        Self {
            lists,
            blacklist,
            whitelist,
            referer_hosts,
        }
    }

    pub fn lists(&self) -> &WafLists {
        &self.lists
    }
}

fn split_waf_entries(raw: &str) -> impl Iterator<Item = &str> {
    raw.split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub(crate) fn extract_client_ip(headers: &HeaderMap, connect_ip: Option<IpAddr>) -> Option<IpAddr> {
    // Only trust X-Forwarded-For when the direct TCP peer is loopback (local reverse proxy);
    // use the rightmost entry appended by the local proxy so clients cannot spoof left entries.
    let from_trusted_proxy = connect_ip.is_some_and(|ip| ip.is_loopback());
    if from_trusted_proxy
        && let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(last) = xff.rsplit(',').map(str::trim).find(|s| !s.is_empty())
    {
        if let Ok(ip) = last.parse::<IpAddr>() {
            return Some(ip);
        }
        if let Ok(sock) = last.parse::<SocketAddr>() {
            return Some(sock.ip());
        }
    }
    connect_ip
}

fn normalize_allowed_referer_host(entry: &str) -> Option<String> {
    let trimmed = entry.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains("://") {
        return url::Url::parse(trimmed)
            .ok()
            .and_then(|u| {
                u.host_str()
                    .map(|h| h.trim_start_matches('.').to_ascii_lowercase())
            })
            .filter(|h| !h.is_empty());
    }
    let without_path = trimmed.split('/').next().unwrap_or(trimmed);
    let host_only = if without_path.starts_with('[') {
        without_path
            .strip_prefix('[')
            .and_then(|s| s.split(']').next())
            .unwrap_or(without_path)
    } else {
        without_path.split(':').next().unwrap_or(without_path)
    };
    let clean = host_only.trim_start_matches('.').to_ascii_lowercase();
    (!clean.is_empty()).then_some(clean)
}

fn referer_host_allowed(referer_header: &str, allowed_hosts: &HashSet<String>) -> bool {
    let Ok(parsed) = url::Url::parse(referer_header.trim()) else {
        return false;
    };
    let Some(raw_host) = parsed.host_str() else {
        return false;
    };
    let host: Cow<'_, str> = if raw_host.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(raw_host.to_ascii_lowercase())
    } else {
        Cow::Borrowed(raw_host)
    };
    if allowed_hosts.contains(host.as_ref()) {
        return true;
    }
    let mut rest = host.as_ref();
    while let Some((_, parent)) = rest.split_once('.') {
        if allowed_hosts.contains(parent) {
            return true;
        }
        rest = parent;
    }
    false
}

/// Evaluates pre-compiled WAF IP whitelist/blacklist and allowed referers against an incoming request.
pub fn waf_allows_request(
    compiled: &CompiledWaf,
    path: &str,
    headers: &HeaderMap,
    connect_ip: Option<IpAddr>,
) -> bool {
    if path == "/echo" {
        return true;
    }
    if path == "/waf" && extract_client_ip(headers, connect_ip).is_some_and(|ip| ip.is_loopback()) {
        return true;
    }

    let has_blacklist = !compiled.blacklist.is_empty();
    let has_whitelist = !compiled.lists.whitelist.trim().is_empty();
    if has_blacklist || has_whitelist {
        let client_ip = extract_client_ip(headers, connect_ip);
        if has_blacklist
            && let Some(ip) = client_ip
            && compiled.blacklist.iter().any(|rule| rule.matches(ip))
        {
            return false;
        }
        if has_whitelist {
            // Whitelist must fail closed when client IP cannot be determined or contains no valid rule.
            let Some(ip) = client_ip else {
                return false;
            };
            if !compiled.whitelist.iter().any(|rule| rule.matches(ip)) {
                return false;
            }
        }
    }

    // Empty/missing Referer stays allowed by default so direct media players (Kodi/VLC/mpv)
    // continue working when WAF referer restrictions are enabled for browser embeds.
    if !compiled.referer_hosts.is_empty()
        && let Some(referer) = headers.get(header::REFERER).and_then(|v| v.to_str().ok())
    {
        let referer_trimmed = referer.trim();
        if !referer_trimmed.is_empty()
            && !referer_host_allowed(referer_trimmed, &compiled.referer_hosts)
        {
            return false;
        }
    }

    true
}

/// Global middleware that enforces `/waf` lists and populates [`AuthContext`] from `Authorization` header.
pub async fn attach_auth_context(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let connect_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let path = req.uri().path();
    let waf_ok = {
        let compiled = state.waf.read();
        waf_allows_request(&compiled, path, req.headers(), connect_ip)
    };
    if !waf_ok {
        return StatusCode::FORBIDDEN.into_response();
    }

    let client_ip = extract_client_ip(req.headers(), connect_ip);
    let effective_ip = client_ip.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    let auth_hdr = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    let has_nonempty_auth = auth_hdr.as_deref().is_some_and(|s| !s.trim().is_empty());

    let required = state.auth.read().is_enabled();
    if required
        && path != "/echo"
        && req.headers().contains_key(header::AUTHORIZATION)
        && let Some(remaining_secs) = state.auth_rate_limit.check_lockout(effective_ip)
    {
        let mut resp = StatusCode::TOO_MANY_REQUESTS.into_response();
        if let Ok(val) = HeaderValue::from_str(&remaining_secs.to_string()) {
            resp.headers_mut().insert(header::RETRY_AFTER, val);
        }
        return resp;
    }

    let user = if required {
        let verified = state.auth.read().verify_header(auth_hdr.as_deref());
        if verified.is_some() {
            state.auth_rate_limit.reset(effective_ip);
        } else if has_nonempty_auth {
            state.auth_rate_limit.record_failure(effective_ip);
        }
        verified
    } else {
        None
    };

    req.extensions_mut().insert(PeerIp(connect_ip));
    req.extensions_mut().insert(AuthContext { required, user });
    next.run(req).await
}

/// Route-group middleware enforcing Basic Auth on protected routes.
pub async fn require_auth(req: Request, next: Next) -> Response {
    if let Some(ctx) = req.extensions().get::<AuthContext>()
        && ctx.required
        && ctx.user.is_none()
    {
        return unauthorized_response();
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_valid_and_rejects_invalid_basic_auth() {
        let mut map = HashMap::new();
        map.insert("admin".to_owned(), "secret123".to_owned());
        let store = AuthStore::from_accounts(&map);

        let valid = format!("Basic {}", STANDARD.encode(b"admin:secret123"));
        let wrong = format!("Basic {}", STANDARD.encode(b"admin:wrong"));

        assert_eq!(store.verify_header(Some(&valid)), Some("admin".to_owned()));
        assert_eq!(store.verify_header(Some(&wrong)), None);
        assert_eq!(store.verify_header(None), None);
    }

    #[test]
    fn waf_enforces_ip_lists_and_referers_except_echo_and_waf() {
        let lists = CompiledWaf::from_lists(WafLists {
            whitelist: "127.0.0.1, 10.0.0.0/24".to_owned(),
            blacklist: "10.0.0.99".to_owned(),
            referers: "example.com, localhost".to_owned(),
        });

        let mut hdrs = HeaderMap::new();
        assert!(waf_allows_request(
            &lists,
            "/stat",
            &hdrs,
            Some("127.0.0.1".parse().unwrap())
        ));
        assert!(!waf_allows_request(
            &lists,
            "/stat",
            &hdrs,
            Some("192.168.1.50".parse().unwrap())
        ));
        assert!(!waf_allows_request(
            &lists,
            "/stat",
            &hdrs,
            Some("10.0.0.99".parse().unwrap())
        ));
        assert!(waf_allows_request(
            &lists,
            "/stat",
            &hdrs,
            Some("10.0.0.5".parse().unwrap())
        ));

        hdrs.insert(
            header::REFERER,
            HeaderValue::from_static("https://evil.test/page"),
        );
        assert!(!waf_allows_request(
            &lists,
            "/stream",
            &hdrs,
            Some("127.0.0.1".parse().unwrap())
        ));
        assert!(waf_allows_request(
            &lists,
            "/echo",
            &hdrs,
            Some("192.168.1.50".parse().unwrap())
        ));
        // /waf bypass is restricted to loopback peers (or requests passing normal WAF rules).
        assert!(!waf_allows_request(
            &lists,
            "/waf",
            &hdrs,
            Some("192.168.1.50".parse().unwrap())
        ));
        assert!(waf_allows_request(
            &lists,
            "/waf",
            &hdrs,
            Some("127.0.0.1".parse().unwrap())
        ));
        let clean_whitelist_hdrs = HeaderMap::new();
        assert!(waf_allows_request(
            &lists,
            "/waf",
            &clean_whitelist_hdrs,
            Some("10.0.0.5".parse().unwrap())
        ));

        hdrs.insert(
            header::REFERER,
            HeaderValue::from_static("https://app.example.com/watch"),
        );
        assert!(waf_allows_request(
            &lists,
            "/stream",
            &hdrs,
            Some("127.0.0.1".parse().unwrap())
        ));
    }

    #[test]
    fn waf_blocks_spoofed_xff_missing_ip_whitelist_and_referer_suffix_bypass() {
        let lists = CompiledWaf::from_lists(WafLists {
            whitelist: "127.0.0.1, 10.0.0.5".to_owned(),
            blacklist: String::new(),
            referers: "example.com".to_owned(),
        });

        // Untrusted remote peer spoofing X-Forwarded-For with a whitelisted IP must fail.
        let mut hdrs = HeaderMap::new();
        hdrs.insert("x-forwarded-for", HeaderValue::from_static("10.0.0.5"));
        assert!(!waf_allows_request(
            &lists,
            "/stream",
            &hdrs,
            Some("198.51.100.20".parse().unwrap())
        ));

        // Direct loopback reverse proxy may forward an allowed client IP.
        assert!(waf_allows_request(
            &lists,
            "/stream",
            &hdrs,
            Some("127.0.0.1".parse().unwrap())
        ));

        // Missing client IP must fail closed when whitelist is configured.
        let clean_hdrs = HeaderMap::new();
        assert!(!waf_allows_request(&lists, "/stream", &clean_hdrs, None));

        // Suffix/subdomain trickery (example.com.evil.test) must be rejected; exact/subdomain allowed.
        let mut ref_hdrs = HeaderMap::new();
        ref_hdrs.insert(
            header::REFERER,
            HeaderValue::from_static("https://example.com.evil.test/play"),
        );
        assert!(!waf_allows_request(
            &lists,
            "/stream",
            &ref_hdrs,
            Some("10.0.0.5".parse().unwrap())
        ));

        ref_hdrs.insert(
            header::REFERER,
            HeaderValue::from_static("https://sub.example.com/play"),
        );
        assert!(waf_allows_request(
            &lists,
            "/stream",
            &ref_hdrs,
            Some("10.0.0.5".parse().unwrap())
        ));
    }

    #[test]
    fn auth_store_load_fails_closed_on_missing_invalid_and_empty_accs_db() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        assert!(
            !AuthStore::load(dir.path(), false)
                .expect("disabled load")
                .is_enabled()
        );

        // Missing accs.db when http_auth is true -> error
        assert!(AuthStore::load(dir.path(), true).is_err());

        // Corrupt JSON -> error
        std::fs::write(dir.path().join("accs.db"), b"{not valid json").expect("write corrupt");
        assert!(AuthStore::load(dir.path(), true).is_err());

        // Empty JSON object -> error
        std::fs::write(dir.path().join("accs.db"), b"{}").expect("write empty");
        assert!(AuthStore::load(dir.path(), true).is_err());

        // Valid non-empty accounts -> ok
        std::fs::write(dir.path().join("accs.db"), br#"{"admin":"pass"}"#).expect("write valid");
        let loaded = AuthStore::load(dir.path(), true).expect("valid load");
        assert!(loaded.is_enabled());
    }

    #[test]
    fn waf_via_loopback_proxy_uses_forwarded_ip_for_waf_exemption() {
        let lists = CompiledWaf::from_lists(WafLists {
            whitelist: "127.0.0.1".to_owned(),
            blacklist: String::new(),
            referers: String::new(),
        });

        let mut remote_proxied = HeaderMap::new();
        remote_proxied.insert("x-forwarded-for", HeaderValue::from_static("198.51.100.5"));
        assert!(!waf_allows_request(
            &lists,
            "/waf",
            &remote_proxied,
            Some("127.0.0.1".parse().unwrap())
        ));

        let mut local_proxied = HeaderMap::new();
        local_proxied.insert("x-forwarded-for", HeaderValue::from_static("127.0.0.1"));
        assert!(waf_allows_request(
            &lists,
            "/waf",
            &local_proxied,
            Some("127.0.0.1".parse().unwrap())
        ));
    }

    #[test]
    fn waf_uses_rightmost_xff_to_prevent_left_side_spoofing() {
        let lists = CompiledWaf::from_lists(WafLists {
            whitelist: "127.0.0.1".to_owned(),
            blacklist: String::new(),
            referers: String::new(),
        });

        // Client spoofed leftmost IP = 127.0.0.1, proxy appended true client IP on the right.
        let mut spoofed_left = HeaderMap::new();
        spoofed_left.insert(
            "x-forwarded-for",
            HeaderValue::from_static("127.0.0.1, 198.51.100.5"),
        );
        assert!(!waf_allows_request(
            &lists,
            "/waf",
            &spoofed_left,
            Some("127.0.0.1".parse().unwrap())
        ));
        assert!(!waf_allows_request(
            &lists,
            "/stream",
            &spoofed_left,
            Some("127.0.0.1".parse().unwrap())
        ));

        // Rightmost non-empty entry determines client IP even with trailing delimiter/whitespace.
        let mut genuine_right = HeaderMap::new();
        genuine_right.insert(
            "x-forwarded-for",
            HeaderValue::from_static("198.51.100.5, 127.0.0.1, "),
        );
        assert!(waf_allows_request(
            &lists,
            "/waf",
            &genuine_right,
            Some("127.0.0.1".parse().unwrap())
        ));
    }

    #[test]
    fn auth_rate_limiter_enforces_lockout_reset_and_max_entries_cap() {
        let limiter = AuthRateLimiter::default();
        let target: IpAddr = "203.0.113.10".parse().unwrap();

        for _ in 0..9 {
            limiter.record_failure(target);
            assert!(limiter.check_lockout(target).is_none());
        }
        limiter.record_failure(target);
        assert!(limiter.check_lockout(target).is_some());

        limiter.reset(target);
        assert!(limiter.check_lockout(target).is_none());

        // Cap size must stay bounded at MAX_AUTH_RATE_LIMIT_ENTRIES under distributed attacks.
        for i in 0..(MAX_AUTH_RATE_LIMIT_ENTRIES + 50) {
            let ip = IpAddr::V4(std::net::Ipv4Addr::from((i as u32) + 1));
            limiter.record_failure(ip);
        }
        assert!(limiter.entries.lock().len() <= MAX_AUTH_RATE_LIMIT_ENTRIES);
    }

    #[test]
    fn auth_store_atomic_save_and_disabled_preload() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let mut accounts = BTreeMap::new();
        accounts.insert("alice".to_owned(), "hunter22".to_owned());
        AuthStore::save_accounts_atomic(dir.path(), &accounts).expect("atomic save");
        assert!(!dir.path().join("accs.db.tmp").exists());

        let inactive = AuthStore::load(dir.path(), false).expect("load disabled");
        assert!(!inactive.is_enabled());
        assert_eq!(inactive.usernames(), vec!["alice".to_owned()]);
    }
}
