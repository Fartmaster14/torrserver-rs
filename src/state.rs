use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, Ipv4Addr},
    path::PathBuf,
    sync::{Arc, LazyLock, OnceLock},
    time::{Duration, Instant},
};

use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use tokio::sync::watch;
use tracing_subscriber::{EnvFilter, Registry, reload};

use crate::{
    auth::{AuthRateLimiter, AuthStore, CompiledWaf},
    cli::Args,
    db::TorrDb,
    engine::TorrEngine,
    models::{BTSets, Viewed},
    tls::{TlsRuntimeStatus, TlsServerManager},
    updater::UpdateManager,
};

/// Live UPnP port-forwarding telemetry captured from tracing events.
#[derive(Debug, Clone, Serialize)]
pub struct UpnpRuntimeStatus {
    pub state: String,
    pub last_error: Option<String>,
    pub error_count: u64,
    pub success_count: u64,
    pub last_attempt_unix: Option<i64>,
    pub mapped_port: Option<u16>,
    pub local_ip: Option<String>,
}

impl Default for UpnpRuntimeStatus {
    fn default() -> Self {
        Self {
            state: "idle".to_owned(),
            last_error: None,
            error_count: 0,
            success_count: 0,
            last_attempt_unix: None,
            mapped_port: None,
            local_ip: None,
        }
    }
}

static UPNP_TELEMETRY: LazyLock<RwLock<UpnpRuntimeStatus>> =
    LazyLock::new(|| RwLock::new(UpnpRuntimeStatus::default()));

pub fn upnp_telemetry() -> &'static RwLock<UpnpRuntimeStatus> {
    &UPNP_TELEMETRY
}

pub fn reset_upnp_telemetry() {
    *UPNP_TELEMETRY.write() = UpnpRuntimeStatus::default();
}

pub type LogReloadHandle = reload::Handle<EnvFilter, Registry>;
static LOG_RELOAD_HANDLE: OnceLock<LogReloadHandle> = OnceLock::new();

pub fn register_log_reload_handle(handle: LogReloadHandle) {
    let _ = LOG_RELOAD_HANDLE.set(handle);
}

pub fn apply_debug_logging(enable_debug: bool) {
    if std::env::var_os("RUST_LOG").is_some() {
        return;
    }
    let Some(handle) = LOG_RELOAD_HANDLE.get() else {
        return;
    };
    let spec = if enable_debug {
        "debug,librqbit_upnp=error"
    } else {
        "info,librqbit_upnp=error"
    };
    if let Ok(filter) = EnvFilter::try_new(spec) {
        let _ = handle.reload(filter);
    }
}

/// Snapshot returned by `GET /network/status`.
#[derive(Debug, Clone, Serialize)]
pub struct NetworkStatus {
    pub upnp_enabled: bool,
    pub upnp_state: String,
    pub upnp_last_error: Option<String>,
    pub upnp_error_count: u64,
    pub upnp_success_count: u64,
    pub upnp_last_attempt_unix: Option<i64>,
    pub mapped_port: Option<u16>,
    pub local_ip: Option<String>,
    pub listen_port: Option<u16>,
    pub incoming_connections: u64,
    pub active_peers: u32,
    pub total_peers: u32,
    pub dht_enabled: bool,
    pub utp_enabled: bool,
    pub tcp_enabled: bool,
    pub tls: TlsRuntimeStatus,
}

/// Server version string returned by `GET /echo` when TorrServe compatibility is enabled.
/// Keeps the `MatriX.<num>` prefix required by Kodi `plugin.video.torrserve` (`ver[0] == 'MatriX'`).
pub const SERVER_VERSION: &str = concat!("MatriX.150.rs-", env!("CARGO_PKG_VERSION"));

/// Native server version string returned by `GET /echo` when TorrServe compatibility is disabled.
pub const NATIVE_SERVER_VERSION: &str = concat!("torrserver-rs/", env!("CARGO_PKG_VERSION"));

/// Process shutdown disposition triggered by signals, `/shutdown`, `/restart`, or `/update/apply`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShutdownAction {
    #[default]
    None,
    Stop,
    Restart,
}

/// Immutable runtime configuration derived from CLI arguments.
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub port: u16,
    pub ips: Vec<String>,
    pub data_dir: PathBuf,
    pub http_auth: bool,
    pub read_only: bool,
    pub search_without_auth: bool,
    pub max_size: u64,
    pub web_dir: Option<PathBuf>,
    pub torrent_addr: Option<String>,
    pub proxy_url: Option<String>,
    pub torrents_dir: Option<PathBuf>,
    pub ssl: bool,
    pub ssl_port: Option<u16>,
    pub ssl_cert: Option<PathBuf>,
    pub ssl_key: Option<PathBuf>,
    pub ssl_ips: Vec<String>,
    pub ssl_only: bool,
    pub exe_path: Option<PathBuf>,
    pub embedded_android: bool,
}

impl From<&Args> for AppConfig {
    fn from(args: &Args) -> Self {
        Self {
            port: args.port,
            ips: args.ips.clone(),
            data_dir: args.effective_path(),
            http_auth: args.http_auth,
            read_only: args.read_only,
            search_without_auth: args.search_without_auth,
            max_size: args.max_size,
            web_dir: args.web_dir.clone(),
            torrent_addr: args.torrent_addr.clone().filter(|s| !s.trim().is_empty()),
            proxy_url: args.proxy_url.clone().filter(|s| !s.trim().is_empty()),
            torrents_dir: args.torrents_dir.clone(),
            ssl: args.ssl,
            ssl_port: args.ssl_port,
            ssl_cert: args.ssl_cert.clone(),
            ssl_key: args.ssl_key.clone(),
            ssl_ips: args.ssl_ips.clone(),
            ssl_only: args.ssl_only,
            exe_path: std::env::current_exe().ok(),
            embedded_android: false,
        }
    }
}

impl AppConfig {
    pub fn effective_tls_ips(&self) -> &[String] {
        if self.ssl_ips.is_empty() {
            &self.ips
        } else {
            &self.ssl_ips
        }
    }
}

pub type ViewedCacheMap = HashMap<String, BTreeMap<i32, f64>>;

/// Shared application state injected into Axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub db: TorrDb,
    pub settings: Arc<RwLock<BTSets>>,
    pub waf: Arc<RwLock<CompiledWaf>>,
    pub viewed_cache: Arc<RwLock<ViewedCacheMap>>,
    pub viewed_write_lock: Arc<Mutex<()>>,
    pub poster_rate_limit: Arc<Mutex<HashMap<IpAddr, (Instant, u32)>>>,
    pub auth: Arc<RwLock<AuthStore>>,
    pub auth_rate_limit: AuthRateLimiter,
    pub engine: TorrEngine,
    pub tls: TlsServerManager,
    pub updater: UpdateManager,
    pub settings_op_lock: Arc<tokio::sync::Mutex<()>>,
    pub shutdown_tx: watch::Sender<ShutdownAction>,
    pub shutdown_reason: Arc<Mutex<Option<String>>>,
}

const POSTER_SEARCH_RATE_LIMIT_PER_MIN: u32 = 20;
const POSTER_SEARCH_RATE_WINDOW: Duration = Duration::from_secs(60);

impl AppState {
    pub fn build_viewed_cache_from_db(db: &TorrDb) -> anyhow::Result<ViewedCacheMap> {
        let mut map: ViewedCacheMap = HashMap::new();
        for v in db.list_viewed("")? {
            map.entry(v.hash.to_ascii_lowercase())
                .or_default()
                .insert(v.file_index, v.timecode);
        }
        Ok(map)
    }

    pub fn initialize(
        config: AppConfig,
    ) -> anyhow::Result<(Self, watch::Receiver<ShutdownAction>)> {
        crate::init_crypto_provider();
        let db = TorrDb::open(&config.data_dir, config.read_only)?;
        let mut initial_sets = db.load_btsets()?;
        if let Some(p) = config.ssl_port {
            initial_sets.ssl_port = i32::from(p);
        } else if config.ssl && initial_sets.ssl_port <= 0 {
            initial_sets.ssl_port = 8091;
        }
        if let Some(ref c) = config.ssl_cert {
            initial_sets.ssl_cert = c.to_string_lossy().into_owned();
        }
        if let Some(ref k) = config.ssl_key {
            initial_sets.ssl_key = k.to_string_lossy().into_owned();
        }
        initial_sets.normalize();

        let initial_waf = db.load_waf()?;
        let initial_viewed = Self::build_viewed_cache_from_db(&db)?;
        let settings = Arc::new(RwLock::new(initial_sets));
        let waf = Arc::new(RwLock::new(CompiledWaf::from_lists(initial_waf)));
        let viewed_cache = Arc::new(RwLock::new(initial_viewed));
        let auth = Arc::new(RwLock::new(AuthStore::load(
            &config.data_dir,
            config.http_auth,
        )?));
        let http_listen_port = if config.ssl_only { 0 } else { config.port };
        let tls = TlsServerManager::new(
            config.effective_tls_ips().to_vec(),
            http_listen_port,
            config.ssl_only,
        );
        let updater = UpdateManager::new(
            config.exe_path.clone(),
            config.read_only,
            config.embedded_android,
        );
        let config_arc = Arc::new(config);
        let engine = TorrEngine::new(Arc::clone(&config_arc), db.clone(), Arc::clone(&settings))?;
        let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownAction::None);
        Ok((
            Self {
                config: config_arc,
                db,
                settings,
                waf,
                viewed_cache,
                viewed_write_lock: Arc::new(Mutex::new(())),
                poster_rate_limit: Arc::new(Mutex::new(HashMap::new())),
                auth,
                auth_rate_limit: AuthRateLimiter::default(),
                engine,
                tls,
                updater,
                settings_op_lock: Arc::new(tokio::sync::Mutex::new(())),
                shutdown_tx,
                shutdown_reason: Arc::new(Mutex::new(None)),
            },
            shutdown_rx,
        ))
    }

    /// Fixed-window per-IP rate limiter (20 req/min) for unauthenticated `--searchwa` poster searches.
    pub fn allow_poster_search(&self, peer_ip: Option<IpAddr>) -> bool {
        if !self.config.search_without_auth {
            return true;
        }
        let key = peer_ip.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let now = Instant::now();
        let mut guard = self.poster_rate_limit.lock();
        if guard.len() > 256 {
            guard.retain(|_, (started, _)| {
                now.saturating_duration_since(*started) < POSTER_SEARCH_RATE_WINDOW
            });
        }
        let entry = guard.entry(key).or_insert((now, 0));
        if now.saturating_duration_since(entry.0) >= POSTER_SEARCH_RATE_WINDOW {
            *entry = (now, 1);
            return true;
        }
        if entry.1 >= POSTER_SEARCH_RATE_LIMIT_PER_MIN {
            return false;
        }
        entry.1 += 1;
        true
    }

    pub fn is_file_viewed(&self, hash: &str, file_index: i32) -> bool {
        let key = hash.to_ascii_lowercase();
        self.viewed_cache
            .read()
            .get(&key)
            .is_some_and(|m| m.contains_key(&file_index))
    }

    pub fn list_viewed_cached(&self, hash: &str) -> Vec<Viewed> {
        let cache = self.viewed_cache.read();
        let mut out = Vec::new();
        if !hash.is_empty() {
            let key = hash.to_ascii_lowercase();
            if let Some(files) = cache.get(&key) {
                for (&file_index, &timecode) in files {
                    out.push(Viewed {
                        hash: key.clone(),
                        file_index,
                        timecode,
                    });
                }
            }
            return out;
        }
        for (key, files) in &*cache {
            for (&file_index, &timecode) in files {
                out.push(Viewed {
                    hash: key.clone(),
                    file_index,
                    timecode,
                });
            }
        }
        out
    }

    pub fn set_viewed_cached(
        &self,
        hash: &str,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
    ) {
        let key = hash.to_ascii_lowercase();
        let tc = if track_timecode { timecode } else { 0.0 };
        self.viewed_cache
            .write()
            .entry(key)
            .or_default()
            .insert(file_index, tc);
    }

    pub fn set_viewed_cached_if_absent(
        &self,
        hash: &str,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
    ) {
        let key = hash.to_ascii_lowercase();
        let tc = if track_timecode { timecode } else { 0.0 };
        self.viewed_cache
            .write()
            .entry(key)
            .or_default()
            .entry(file_index)
            .or_insert(tc);
    }

    pub fn remove_viewed_cached(&self, hash: &str, file_index: i32) {
        let key = hash.to_ascii_lowercase();
        let mut cache = self.viewed_cache.write();
        if file_index == -1 {
            cache.remove(&key);
        } else if let Some(files) = cache.get_mut(&key) {
            files.remove(&file_index);
            if files.is_empty() {
                cache.remove(&key);
            }
        }
    }

    pub fn remove_torrent_viewed_cached(&self, hash: &str) {
        let key = hash.to_ascii_lowercase();
        self.viewed_cache.write().remove(&key);
    }

    pub fn clear_viewed_cache(&self) {
        self.viewed_cache.write().clear();
    }

    pub fn reload_viewed_cache(&self) -> anyhow::Result<()> {
        let _guard = self.viewed_write_lock.lock();
        let rebuilt = Self::build_viewed_cache_from_db(&self.db)?;
        *self.viewed_cache.write() = rebuilt;
        Ok(())
    }

    pub async fn persist_viewed_set(
        &self,
        hash: String,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
    ) -> anyhow::Result<()> {
        let state = self.clone();
        tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _guard = state.viewed_write_lock.lock();
                state
                    .db
                    .set_viewed(&hash, file_index, timecode, track_timecode)?;
                state.set_viewed_cached(&hash, file_index, timecode, track_timecode);
                Ok::<(), anyhow::Error>(())
            })
            .await?
        })
        .await?
    }

    pub async fn persist_viewed_remove(&self, hash: String, file_index: i32) -> anyhow::Result<()> {
        let state = self.clone();
        tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _guard = state.viewed_write_lock.lock();
                state.db.remove_viewed(&hash, file_index)?;
                state.remove_viewed_cached(&hash, file_index);
                Ok::<(), anyhow::Error>(())
            })
            .await?
        })
        .await?
    }

    pub async fn persist_viewed_if_absent(
        &self,
        hash: String,
        file_index: i32,
    ) -> anyhow::Result<()> {
        let state = self.clone();
        tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _guard = state.viewed_write_lock.lock();
                let inserted = state
                    .db
                    .set_viewed_if_absent(&hash, file_index, 0.0, false)?;
                if inserted {
                    state.set_viewed_cached_if_absent(&hash, file_index, 0.0, false);
                } else if let Some(v) = state
                    .db
                    .list_viewed(&hash)?
                    .into_iter()
                    .find(|v| v.file_index == file_index)
                {
                    state.set_viewed_cached_if_absent(&hash, file_index, v.timecode, true);
                }
                Ok::<(), anyhow::Error>(())
            })
            .await?
        })
        .await?
    }

    pub async fn reload_viewed_cache_async(&self) -> anyhow::Result<()> {
        let state = self.clone();
        tokio::spawn(async move {
            tokio::task::spawn_blocking(move || state.reload_viewed_cache()).await?
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn app_config_from_cli_args_maps_fields() {
        let args = Args::parse_from([
            "torrserver-rs",
            "--port",
            "9090",
            "--ip",
            "127.0.0.1",
            "--path",
            "/tmp/ts",
            "--httpauth",
            "--rdb",
            "--searchwa",
            "--maxsize",
            "1024",
            "--web-dir",
            "./web-ui/dist",
            "--torrentaddr",
            "127.0.0.1:1337",
            "--proxyurl",
            "socks5://127.0.0.1:9050",
            "--torrentsdir",
            "/tmp/torrents",
            "--ssl",
            "--sslport",
            "8443",
            "--sslcert",
            "/tmp/cert.pem",
            "--sslkey",
            "/tmp/key.pem",
            "--ssl-ip",
            "0.0.0.0",
            "--ssl-only",
        ]);
        let cfg = AppConfig::from(&args);
        assert_eq!(cfg.port, 9090);
        assert_eq!(cfg.ips, vec!["127.0.0.1"]);
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/ts"));
        assert!(cfg.http_auth);
        assert!(cfg.read_only);
        assert!(cfg.search_without_auth);
        assert_eq!(cfg.max_size, 1024);
        assert_eq!(cfg.web_dir, Some(PathBuf::from("./web-ui/dist")));
        assert_eq!(cfg.torrent_addr.as_deref(), Some("127.0.0.1:1337"));
        assert_eq!(cfg.proxy_url.as_deref(), Some("socks5://127.0.0.1:9050"));
        assert_eq!(cfg.torrents_dir, Some(PathBuf::from("/tmp/torrents")));
        assert!(cfg.ssl);
        assert_eq!(cfg.ssl_port, Some(8443));
        assert_eq!(cfg.ssl_cert, Some(PathBuf::from("/tmp/cert.pem")));
        assert_eq!(cfg.ssl_key, Some(PathBuf::from("/tmp/key.pem")));
        assert_eq!(cfg.ssl_ips, vec!["0.0.0.0"]);
        assert!(cfg.ssl_only);
    }
}
