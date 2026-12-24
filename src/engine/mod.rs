use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, bail};
use bytes::Bytes;
use dashmap::DashMap;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, CloneToOwned, ConnectionOptions,
    DhtSessionConfig, FileStream, ListenerMode, ListenerOptions, ManagedTorrentHandle,
    PeerConnectionOptions, Session, SessionOptions, TorrentStats, TorrentStatsState,
    api::TorrentIdOrHash,
    limits::LimitsConfig,
    storage::{StorageFactoryExt, filesystem::FilesystemStorageFactory},
    torrent_from_bytes,
};
use librqbit_core::hash_id::Id20;
use parking_lot::RwLock;
use tokio::{
    io::AsyncReadExt,
    sync::{Mutex as AsyncMutex, Notify},
};
use tracing::warn;

use crate::{
    db::TorrDb,
    models::{BTSets, CacheState, TorrentDBRecord, TorrentFileStat, TorrentStat, TorrentStatus},
    state::{AppConfig, NetworkStatus, upnp_telemetry},
    storage::{TorrRamCache, TorrRamStorageFactory},
};

/// TTL for cached host memory statistics used by `GET /stat`.
const MEM_STATS_TTL: Duration = Duration::from_secs(2);

struct MemStatsCache {
    sys: Option<sysinfo::System>,
    last_refresh: Option<std::time::Instant>,
    used_mb: u64,
    total_mb: u64,
}

static MEM_STATS_CACHE: std::sync::LazyLock<parking_lot::Mutex<MemStatsCache>> =
    std::sync::LazyLock::new(|| {
        parking_lot::Mutex::new(MemStatsCache {
            sys: sysinfo::System::new().ok(),
            last_refresh: None,
            used_mb: 0,
            total_mb: 0,
        })
    });

/// Returns cached `(used_mb, total_mb)` host memory statistics, refreshing at most once per `MEM_STATS_TTL`.
fn cached_memory_mb() -> (u64, u64) {
    let mut cache = MEM_STATS_CACHE.lock();
    if cache
        .last_refresh
        .is_some_and(|last| last.elapsed() < MEM_STATS_TTL)
    {
        return (cache.used_mb, cache.total_mb);
    }
    let (used_mb, total_mb) = {
        let Some(sys) = cache.sys.as_mut() else {
            cache.last_refresh = Some(std::time::Instant::now());
            return (0, 0);
        };
        sys.refresh_memory();
        (
            sys.used_memory() / (1024 * 1024),
            sys.total_memory() / (1024 * 1024),
        )
    };
    cache.used_mb = used_mb;
    cache.total_mb = total_mb;
    cache.last_refresh = Some(std::time::Instant::now());
    (cache.used_mb, cache.total_mb)
}

/// Mapped file entry bridging 1-based TorrServer file IDs and 0-based `librqbit` file IDs.
#[derive(Debug, Clone)]
pub struct MappedTorrentFile {
    pub ts_id: i32,
    pub rqbit_id: usize,
    pub path: String,
    pub length: i64,
}

#[derive(Debug, Clone)]
pub struct ResolvedFileForStream {
    pub file: MappedTorrentFile,
    pub timestamp: i64,
    pub entry_generation: u64,
    pub session_generation: u64,
}

#[derive(Debug, Clone)]
pub struct ParsedLink {
    pub hash: Option<String>,
    pub normalized_url: String,
    pub display_name: Option<String>,
    pub poster: Option<String>,
    pub category: Option<String>,
    pub trackers: Vec<String>,
}

struct ManagedEntry {
    hash: String,
    id20: Option<Id20>,
    title: String,
    name: String,
    category: String,
    poster: String,
    data: String,
    timestamp: i64,
    size: i64,
    trackers: Vec<String>,
    info_bytes: Bytes,
    stat: TorrentStat,
    saved_in_db: bool,
    handle: Option<ManagedTorrentHandle>,
    file_map: Vec<MappedTorrentFile>,
    file_stats_cache: Arc<[TorrentFileStat]>,
    preloaded_bytes: Arc<AtomicI64>,
    preload_size: i64,
    preload_generation: u64,
    preload_file_id: Option<usize>,
    preload_ranges: Vec<(u64, u64)>,
    preload_cancel: Option<tokio::sync::watch::Sender<bool>>,
    activate_cancel: Option<tokio_util::sync::CancellationToken>,
    last_active: Arc<AtomicI64>,
    poster_lookup_started: bool,
    waking: bool,
    cleanup_pending: usize,
    removed: bool,
    generation: u64,
    active_streams: Arc<AtomicUsize>,
    info_notify: Arc<Notify>,
}

/// Decrements `cleanup_pending` and wakes waiters even if the owning future is cancelled.
struct EntryCleanupGuard {
    entry: Arc<RwLock<ManagedEntry>>,
}

impl Drop for EntryCleanupGuard {
    fn drop(&mut self) {
        let notify = {
            let mut entry = self.entry.write();
            entry.cleanup_pending = entry.cleanup_pending.saturating_sub(1);
            Arc::clone(&entry.info_notify)
        };
        notify.notify_waiters();
    }
}

/// Releases a `waking` claim on drop unless explicitly disarmed after handoff or completion.
struct WakeClaimGuard {
    entry: Arc<RwLock<ManagedEntry>>,
    wake_gen: u64,
    armed: bool,
}

impl WakeClaimGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WakeClaimGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let notify = {
            let mut entry = self.entry.write();
            if entry.removed {
                entry.waking = false;
                entry.activate_cancel = None;
                Some(Arc::clone(&entry.info_notify))
            } else if entry.generation == self.wake_gen {
                entry.waking = false;
                entry.activate_cancel = None;
                if entry.handle.is_none() {
                    entry.stat = if entry.saved_in_db {
                        TorrentStat::TorrentInDB
                    } else {
                        TorrentStat::TorrentClosed
                    };
                }
                Some(Arc::clone(&entry.info_notify))
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }
}
#[derive(Clone, Copy)]
struct TorrentMeta<'a> {
    title: &'a str,
    poster: &'a str,
    category: &'a str,
    data: &'a str,
    save_to_db: bool,
}

fn build_file_stats_cache(file_map: &[MappedTorrentFile]) -> Arc<[TorrentFileStat]> {
    if file_map.is_empty() {
        return Arc::from([]);
    }
    file_map
        .iter()
        .map(|f| TorrentFileStat {
            id: f.ts_id,
            path: f.path.clone(),
            length: f.length,
        })
        .collect::<Vec<_>>()
        .into()
}

impl ManagedEntry {
    fn from_db_record(rec: TorrentDBRecord) -> Self {
        let hash = rec.hash.to_ascii_lowercase();
        let id20 = parse_id20(&hash).ok();
        let poster_lookup_started = !rec.poster.is_empty();
        let info_bytes =
            crate::db::bbolt::normalize_torrent_bytes(rec.info_bytes).unwrap_or_default();
        let file_map = if info_bytes.is_empty() {
            Vec::new()
        } else {
            parse_file_map_from_torrent_bytes(&info_bytes)
        };
        let file_stats_cache = build_file_stats_cache(&file_map);
        let size = if rec.size > 0 {
            rec.size
        } else {
            file_map.iter().map(|f| f.length).sum()
        };
        Self {
            hash,
            id20,
            name: rec.title.clone(),
            title: rec.title,
            category: rec.category,
            poster: rec.poster,
            data: rec.data,
            timestamp: rec.timestamp,
            size,
            trackers: rec.trackers,
            info_bytes,
            stat: TorrentStat::TorrentInDB,
            saved_in_db: true,
            handle: None,
            file_map,
            file_stats_cache,
            preloaded_bytes: Arc::new(AtomicI64::new(0)),
            preload_size: 0,
            preload_generation: 0,
            preload_file_id: None,
            preload_ranges: Vec::new(),
            preload_cancel: None,
            activate_cancel: None,
            last_active: Arc::new(AtomicI64::new(rec.timestamp)),
            poster_lookup_started,
            waking: false,
            cleanup_pending: 0,
            removed: false,
            generation: 0,
            active_streams: Arc::new(AtomicUsize::new(0)),
            info_notify: Arc::new(Notify::new()),
        }
    }

    fn cancel_preload(&mut self) {
        if let Some(tx) = self.preload_cancel.take() {
            let _ = tx.send(true);
        }
        self.preload_generation = self.preload_generation.wrapping_add(1);
        self.preload_file_id = None;
        self.preload_ranges.clear();
        // Replace the Arc so superseded preload tasks can never overwrite the next generation's progress.
        self.preloaded_bytes = Arc::new(AtomicI64::new(0));
        self.preload_size = 0;
    }

    fn cancel_activate(&mut self) {
        if let Some(tok) = self.activate_cancel.take() {
            tok.cancel();
        }
    }

    fn sync_from_handle(&mut self, handle: &ManagedTorrentHandle) {
        let id20 = handle.info_hash();
        let hex_hash = hex::encode(id20.0);
        self.hash = hex_hash;
        self.id20 = Some(id20);
        self.handle = Some(handle.clone());

        if let Some(meta_name) = handle.name()
            && !meta_name.is_empty()
        {
            self.name = meta_name.clone();
            if self.title.is_empty() {
                self.title = meta_name;
            }
        }

        let _ = handle.with_metadata(|meta| {
            self.size = meta.lengths().total_length().min(i64::MAX as u64) as i64;
            if self.info_bytes.is_empty() {
                self.info_bytes = meta.torrent_bytes.clone();
            }
            if self.file_map.is_empty() {
                let mut files: Vec<(usize, String, i64)> = meta
                    .file_infos
                    .iter()
                    .enumerate()
                    .filter(|(_, fi)| !fi.attrs.padding)
                    .map(|(rqbit_id, fi)| {
                        let path = fi.relative_filename.to_string_lossy().replace('\\', "/");
                        (rqbit_id, path, fi.len.min(i64::MAX as u64) as i64)
                    })
                    .collect();
                files.sort_by(|a, b| compare_torrent_paths(&a.1, &b.1));
                self.file_map = files
                    .into_iter()
                    .enumerate()
                    .map(|(idx, (rqbit_id, path, length))| MappedTorrentFile {
                        ts_id: (idx + 1) as i32,
                        rqbit_id,
                        path,
                        length,
                    })
                    .collect();
                self.file_stats_cache = build_file_stats_cache(&self.file_map);
            }
        });
    }

    fn to_db_record(&self) -> TorrentDBRecord {
        TorrentDBRecord {
            hash: self.hash.clone(),
            title: if self.title.is_empty() {
                self.name.clone()
            } else {
                self.title.clone()
            },
            category: self.category.clone(),
            poster: self.poster.clone(),
            data: self.data.clone(),
            timestamp: self.timestamp,
            size: self.size,
            trackers: self.trackers.clone(),
            info_bytes: self.info_bytes.clone(),
        }
    }

    fn compute_preloaded(&self, ram_cache: Option<&TorrRamCache>) -> i64 {
        if self.preload_size <= 0 {
            return 0;
        }
        if let Some(cache) = ram_cache
            && let Some(fid) = self.preload_file_id
            && !self.preload_ranges.is_empty()
        {
            let cached = cache
                .cached_bytes_in_file_ranges(fid, &self.preload_ranges)
                .min(self.preload_size as u64) as i64;
            let prev = self.preloaded_bytes.load(Ordering::Acquire);
            let best = prev.max(cached).min(self.preload_size);
            if best > prev {
                self.preloaded_bytes.store(best, Ordering::Release);
            }
            return best;
        }
        self.preloaded_bytes
            .load(Ordering::Acquire)
            .min(self.preload_size)
    }

    fn effective_stat(&self, handle_stats: Option<&TorrentStats>, preloaded: i64) -> TorrentStat {
        if let Some(stats) = handle_stats {
            match stats.state {
                TorrentStatsState::Initializing { .. } => {
                    if self.file_map.is_empty() {
                        TorrentStat::TorrentGettingInfo
                    } else if self.preload_cancel.is_some()
                        && self.preload_size > 0
                        && preloaded < self.preload_size
                    {
                        TorrentStat::TorrentPreload
                    } else {
                        TorrentStat::TorrentWorking
                    }
                }
                TorrentStatsState::Live => {
                    if self.preload_cancel.is_some()
                        && self.preload_size > 0
                        && preloaded < self.preload_size
                        && !stats.finished
                    {
                        TorrentStat::TorrentPreload
                    } else {
                        TorrentStat::TorrentWorking
                    }
                }
                TorrentStatsState::Paused | TorrentStatsState::Error => {
                    if self.saved_in_db {
                        TorrentStat::TorrentInDB
                    } else {
                        TorrentStat::TorrentClosed
                    }
                }
            }
        } else {
            self.stat
        }
    }

    fn to_status(&self, ram_cache: Option<&TorrRamCache>) -> TorrentStatus {
        let stats_opt = self.handle.as_ref().map(|h| h.stats());
        let preloaded = self.compute_preloaded(ram_cache);
        let stat = self.effective_stat(stats_opt.as_ref(), preloaded);

        let file_stats = Arc::clone(&self.file_stats_cache);

        let (
            loaded_size,
            torrent_size,
            download_speed,
            upload_speed,
            total_peers,
            pending_peers,
            active_peers,
            connected_seeders,
            half_open_peers,
            bytes_written,
            bytes_written_data,
            bytes_read,
            bytes_read_useful_data,
            pieces_dirtied_good,
        ) = if let Some(ref st) = stats_opt {
            let loaded = ram_cache
                .map(|c| c.allocated_bytes())
                .unwrap_or(st.progress_bytes)
                .min(i64::MAX as u64) as i64;
            let total = if st.total_bytes > 0 {
                st.total_bytes.min(i64::MAX as u64) as i64
            } else {
                self.size
            };

            if let Some(ref live) = st.live {
                let ps = &live.snapshot.peer_stats;
                let uploaded = live.snapshot.uploaded_bytes.min(i64::MAX as u64) as i64;
                let downloaded = live.snapshot.fetched_bytes.min(i64::MAX as u64) as i64;
                let checked = live
                    .snapshot
                    .downloaded_and_checked_bytes
                    .min(i64::MAX as u64) as i64;
                (
                    loaded,
                    total,
                    live.download_speed.as_bytes() as f64,
                    live.upload_speed.as_bytes() as f64,
                    ps.seen as i32,
                    ps.queued as i32,
                    ps.live as i32,
                    ps.live_seeders as i32,
                    ps.connecting as i32,
                    // Go TorrServer (anacrolix/torrent) semantics:
                    // BytesWritten* = uploaded to peers; BytesRead* = downloaded from peers.
                    uploaded,
                    uploaded,
                    downloaded,
                    checked,
                    live.snapshot
                        .downloaded_and_checked_pieces
                        .min(i64::MAX as u64) as i64,
                )
            } else {
                let uploaded = st.uploaded_bytes.min(i64::MAX as u64) as i64;
                (
                    loaded, total, 0.0, 0.0, 0, 0, 0, 0, 0, uploaded, uploaded, 0, 0, 0,
                )
            }
        } else {
            (0, self.size, 0.0, 0.0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        };

        TorrentStatus {
            title: self.title.clone(),
            category: self.category.clone(),
            poster: self.poster.clone(),
            data: self.data.clone(),
            timestamp: self.timestamp,
            name: if self.name.is_empty() {
                self.title.clone()
            } else {
                self.name.clone()
            },
            hash: self.hash.clone(),
            torrs_hash: String::new(),
            stat,
            stat_string: stat.as_str().to_owned(),
            loaded_size,
            torrent_size,
            preloaded_bytes: preloaded,
            preload_size: self.preload_size,
            download_speed,
            upload_speed,
            total_peers,
            pending_peers,
            active_peers,
            connected_seeders,
            half_open_peers,
            bytes_written,
            bytes_written_data,
            bytes_read,
            bytes_read_data: bytes_read,
            bytes_read_useful_data,
            chunks_written: 0,
            chunks_read: 0,
            chunks_read_useful: 0,
            chunks_read_wasted: 0,
            pieces_dirtied_good,
            pieces_dirtied_bad: 0,
            duration_seconds: 0.0,
            bit_rate: String::new(),
            file_stats,
        }
    }
}

/// RAII guard tracking currently open HTTP media streams (global + optional per-torrent).
pub struct ActiveStreamGuard {
    counter: Arc<AtomicUsize>,
    torrent_counter: Option<Arc<AtomicUsize>>,
    torrent_last_active: Option<Arc<AtomicI64>>,
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
        if let Some(ref la) = self.torrent_last_active {
            la.store(unix_now(), Ordering::Release);
        }
        if let Some(ref tc) = self.torrent_counter {
            tc.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Multi-core `librqbit` engine managing torrents, RAM/disk storage, and lifecycle.
#[derive(Clone)]
pub struct TorrEngine {
    inner: Arc<TorrEngineInner>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SessionNetworkFingerprint {
    peers_listen_port: i32,
    connections_limit: i32,
    disable_upnp: bool,
    enable_ipv6: bool,
    disable_dht: bool,
    disable_pex: bool,
    disable_tcp: bool,
    disable_utp: bool,
    enable_lpd: bool,
    torrent_disconnect_timeout: i32,
    use_disk: bool,
    torrents_save_path: String,
    retrackers_mode: i32,
    trackers_list_url: String,
    default_trackers: String,
}

impl SessionNetworkFingerprint {
    fn from_config_and_sets(config: &AppConfig, sets: &BTSets) -> Self {
        let has_explicit_addr = config
            .torrent_addr
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        Self {
            peers_listen_port: if has_explicit_addr {
                -1
            } else {
                sets.peers_listen_port.max(0)
            },
            connections_limit: sets.connections_limit.max(1),
            disable_upnp: sets.disable_upnp,
            enable_ipv6: sets.enable_ipv6,
            disable_dht: sets.disable_dht,
            disable_pex: sets.disable_pex,
            disable_tcp: sets.disable_tcp,
            disable_utp: sets.disable_utp,
            enable_lpd: sets.enable_lpd,
            torrent_disconnect_timeout: sets.torrent_disconnect_timeout.max(5),
            use_disk: sets.use_disk,
            torrents_save_path: sets.torrents_save_path.trim().to_owned(),
            retrackers_mode: sets.retrackers_mode,
            trackers_list_url: sets.trackers_list_url.trim().to_owned(),
            default_trackers: sets.default_trackers.clone(),
        }
    }

    fn diff_fields(&self, other: &Self) -> Vec<&'static str> {
        let mut changed = Vec::new();
        if self.peers_listen_port != other.peers_listen_port {
            changed.push("PeersListenPort");
        }
        if self.connections_limit != other.connections_limit {
            changed.push("ConnectionsLimit");
        }
        if self.disable_upnp != other.disable_upnp {
            changed.push("DisableUPNP");
        }
        if self.enable_ipv6 != other.enable_ipv6 {
            changed.push("EnableIPv6");
        }
        if self.disable_dht != other.disable_dht {
            changed.push("DisableDHT");
        }
        if self.disable_pex != other.disable_pex {
            changed.push("DisablePEX");
        }
        if self.disable_tcp != other.disable_tcp {
            changed.push("DisableTCP");
        }
        if self.disable_utp != other.disable_utp {
            changed.push("DisableUTP");
        }
        if self.enable_lpd != other.enable_lpd {
            changed.push("EnableLPD");
        }
        if self.torrent_disconnect_timeout != other.torrent_disconnect_timeout {
            changed.push("TorrentDisconnectTimeout");
        }
        if self.use_disk != other.use_disk {
            changed.push("UseDisk");
        }
        if self.torrents_save_path != other.torrents_save_path {
            changed.push("TorrentsSavePath");
        }
        if self.retrackers_mode != other.retrackers_mode {
            changed.push("RetrackersMode");
        }
        if self.trackers_list_url != other.trackers_list_url {
            changed.push("TrackersListURL");
        }
        if self.default_trackers != other.default_trackers {
            changed.push("DefaultTrackers");
        }
        changed
    }
}

struct TorrEngineInner {
    config: Arc<AppConfig>,
    db: TorrDb,
    settings: Arc<RwLock<BTSets>>,
    ram_factory: TorrRamStorageFactory,
    isolated_test_mode: bool,
    session_init_lock: AsyncMutex<()>,
    db_mutation_lock: parking_lot::Mutex<()>,
    session: RwLock<Option<Arc<Session>>>,
    applied_session_fp: RwLock<Option<SessionNetworkFingerprint>>,
    fetched_trackers_cache: RwLock<Option<(String, Vec<String>)>>,
    startup_error: RwLock<Option<String>>,
    reaper_started: AtomicBool,
    session_generation: AtomicU64,
    stopped: AtomicBool,
    torrents: DashMap<String, Arc<RwLock<ManagedEntry>>>,
    active_streams: Arc<AtomicUsize>,
    poster_semaphore: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    ensure_session_barrier: parking_lot::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

impl TorrEngine {
    /// Creates a new engine instance and restores persisted torrents as `TorrentInDB`.
    pub fn new(
        config: Arc<AppConfig>,
        db: TorrDb,
        settings: Arc<RwLock<BTSets>>,
    ) -> anyhow::Result<Self> {
        Self::new_with_mode(config, db, settings, false)
    }

    /// Creates an engine configured for offline/hermetic unit & integration tests.
    pub fn new_isolated_for_tests(
        config: Arc<AppConfig>,
        db: TorrDb,
        settings: Arc<RwLock<BTSets>>,
    ) -> anyhow::Result<Self> {
        Self::new_with_mode(config, db, settings, true)
    }

    fn new_with_mode(
        config: Arc<AppConfig>,
        db: TorrDb,
        settings: Arc<RwLock<BTSets>>,
        isolated_test_mode: bool,
    ) -> anyhow::Result<Self> {
        crate::init_crypto_provider();
        let initial_sets = settings.read().clone();
        let cap = initial_sets.cache_size.max(1024 * 1024) as u64;
        let readahead = initial_sets.reader_read_a_head.clamp(5, 100) as u8;
        let ram_factory = TorrRamStorageFactory::new(cap, readahead);

        let torrents = DashMap::new();
        for rec in db.list_torrents()? {
            let key = rec.hash.to_ascii_lowercase();
            torrents.insert(
                key,
                Arc::new(RwLock::new(ManagedEntry::from_db_record(rec))),
            );
        }

        Ok(Self {
            inner: Arc::new(TorrEngineInner {
                config,
                db,
                settings,
                ram_factory,
                isolated_test_mode,
                session_init_lock: AsyncMutex::new(()),
                db_mutation_lock: parking_lot::Mutex::new(()),
                session: RwLock::new(None),
                applied_session_fp: RwLock::new(None),
                fetched_trackers_cache: RwLock::new(None),
                startup_error: RwLock::new(None),
                reaper_started: AtomicBool::new(false),
                session_generation: AtomicU64::new(0),
                stopped: AtomicBool::new(false),
                torrents,
                active_streams: Arc::new(AtomicUsize::new(0)),
                poster_semaphore: Arc::new(tokio::sync::Semaphore::new(4)),
                #[cfg(test)]
                ensure_session_barrier: parking_lot::Mutex::new(None),
            }),
        })
    }

    /// Returns the most recent session startup error recorded during `start()` or `ensure_session()`.
    pub fn last_startup_error(&self) -> Option<String> {
        self.inner.startup_error.read().clone()
    }

    fn ensure_reaper_started(&self) {
        if self
            .inner
            .reaper_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let engine = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                if engine.inner.stopped.load(Ordering::Acquire) {
                    engine.inner.reaper_started.store(false, Ordering::Release);
                    break;
                }
                let timeout_secs = engine
                    .inner
                    .settings
                    .read()
                    .torrent_disconnect_timeout
                    .max(5) as i64;
                let now = unix_now();
                let mut to_drop = Vec::new();

                for kv in engine.inner.torrents.iter() {
                    let entry = kv.value().read();
                    if entry.handle.is_none() || entry.file_map.is_empty() {
                        continue;
                    }
                    let has_open_streams = entry.active_streams.load(Ordering::Relaxed) > 0;
                    let cache_opt = entry
                        .id20
                        .as_ref()
                        .and_then(|id| engine.inner.ram_factory.get_cache(id));
                    let has_readers = cache_opt.as_ref().is_some_and(|c| c.has_active_readers());
                    if has_open_streams || has_readers {
                        continue;
                    }
                    let entry_last = entry.last_active.load(Ordering::Acquire);
                    let last_touch = cache_opt.as_ref().map_or(entry_last, |c| {
                        entry_last.max(c.last_reader_activity_unix() as i64)
                    });
                    if now.saturating_sub(last_touch) >= timeout_secs {
                        to_drop.push(kv.key().clone());
                    }
                }

                for h in to_drop {
                    if let Some(entry_arc) = engine.inner.torrents.get(&h) {
                        let still_idle = {
                            let entry = entry_arc.read();
                            let has_open_streams = entry.active_streams.load(Ordering::Relaxed) > 0;
                            let cache_opt = entry
                                .id20
                                .as_ref()
                                .and_then(|id| engine.inner.ram_factory.get_cache(id));
                            let has_readers =
                                cache_opt.as_ref().is_some_and(|c| c.has_active_readers());
                            let entry_last = entry.last_active.load(Ordering::Acquire);
                            let last_touch = cache_opt.as_ref().map_or(entry_last, |c| {
                                entry_last.max(c.last_reader_activity_unix() as i64)
                            });
                            entry.handle.is_some()
                                && !has_open_streams
                                && !has_readers
                                && unix_now().saturating_sub(last_touch) >= timeout_secs
                        };
                        if still_idle {
                            let _ = engine.drop_torrent(&h).await;
                        }
                    }
                }
            }
        });
    }

    /// Starts the underlying `librqbit::Session` if not already running and monitors idle torrents.
    pub async fn start(&self) -> anyhow::Result<()> {
        self.inner.stopped.store(false, Ordering::Release);
        let sets = self.inner.settings.read().clone();
        let bg_engine = self.clone();
        tokio::spawn(async move {
            if bg_engine.inner.stopped.load(Ordering::Acquire) {
                return;
            }
            bg_engine.refresh_trackers_list_if_needed(&sets).await;
        });
        if let Err(err) = self.ensure_session().await {
            *self.inner.startup_error.write() = Some(format!("{err:#}"));
            return Err(err);
        }
        if let Some(dir) = self.inner.config.torrents_dir.clone()
            && dir.exists()
        {
            self.load_torrents_from_dir(&dir).await;
        }
        self.ensure_reaper_started();
        Ok(())
    }

    /// Gracefully stops the BitTorrent session and releases all buffered RAM pieces.
    pub async fn stop(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        let _init_guard = self.inner.session_init_lock.lock().await;
        self.inner.session_generation.fetch_add(1, Ordering::AcqRel);
        let session = self.inner.session.write().take();
        *self.inner.applied_session_fp.write() = None;
        if let Some(sess) = session {
            sess.stop().await;
        }
        for kv in self.inner.torrents.iter() {
            let mut entry = kv.value().write();
            entry.generation = entry.generation.wrapping_add(1);
            entry.handle = None;
            entry.waking = false;
            entry.cancel_activate();
            entry.cancel_preload();
            entry.stat = if entry.saved_in_db {
                TorrentStat::TorrentInDB
            } else {
                TorrentStat::TorrentClosed
            };
            entry.info_notify.notify_waiters();
        }
        self.inner.ram_factory.clear_all();
    }

    fn apply_live_reconfigure(&self, sets: &BTSets) {
        *self.inner.settings.write() = sets.clone();
        crate::state::apply_debug_logging(sets.enable_debug);
        let cap = sets.cache_size.max(1024 * 1024) as u64;
        let readahead = sets.reader_read_a_head.clamp(5, 100) as u8;
        self.inner.ram_factory.update_defaults(cap, readahead);

        if let Some(sess) = self.inner.session.read().as_ref().cloned() {
            sess.ratelimits
                .set_download_bps(positive_kib_to_bps(sets.download_rate_limit));
            sess.ratelimits
                .set_upload_bps(positive_kib_to_bps(sets.upload_rate_limit));
            sess.ratelimits.set_disable_upload(sets.disable_upload);
        }
    }

    /// Dynamically applies updated `BTSets` and hot-restarts only the BitTorrent session
    /// when network or session-level storage fields changed (HTTP server stays online).
    pub async fn reconfigure(&self, sets: &BTSets) -> anyhow::Result<()> {
        let new_fp = SessionNetworkFingerprint::from_config_and_sets(&self.inner.config, sets);
        let session_running = self.inner.session.read().is_some();
        let changed_fields = self
            .inner
            .applied_session_fp
            .read()
            .as_ref()
            .map(|old| old.diff_fields(&new_fp))
            .unwrap_or_default();

        if sets.use_disk {
            validate_torrents_save_path(&self.inner.config, sets).await?;
        }

        if changed_fields
            .iter()
            .any(|f| matches!(*f, "TrackersListURL" | "RetrackersMode"))
        {
            self.refresh_trackers_list_if_needed(sets).await;
        }

        let prev_sets = self.inner.settings.read().clone();
        self.apply_live_reconfigure(sets);

        if !session_running || changed_fields.is_empty() {
            return Ok(());
        }

        if let Err(err) = self.hot_restart_session().await {
            self.apply_live_reconfigure(&prev_sets);
            return Err(err);
        }
        Ok(())
    }

    /// Returns the monotonic BitTorrent session generation counter (incremented on teardown/hot-restart).
    pub fn session_generation(&self) -> u64 {
        self.inner.session_generation.load(Ordering::Acquire)
    }

    async fn create_session_with_options(
        &self,
        sets: &BTSets,
        rebind_retries: usize,
    ) -> anyhow::Result<Arc<Session>> {
        let output_dir = resolve_default_output_dir(&self.inner.config, sets);
        tokio::fs::create_dir_all(&output_dir)
            .await
            .with_context(|| format!("create engine output dir {}", output_dir.display()))?;

        let extra_trackers = self.extra_trackers_for_sets(sets);
        let explicit_listen = resolve_torrent_addr(self.inner.config.torrent_addr.as_deref()).await;
        let opts = build_session_options(
            &self.inner.config,
            sets,
            &self.inner.ram_factory,
            self.inner.isolated_test_mode,
            explicit_listen,
            &extra_trackers,
        );

        let mut last_err = match Session::new_with_opts(output_dir.clone(), opts).await {
            Ok(sess) => return Ok(sess),
            Err(err) => err,
        };

        let is_bind_conflict = |err: &anyhow::Error| -> bool {
            let err_chain = format!("{err:#}");
            err.chain().any(|cause| {
                cause.downcast_ref::<std::io::Error>().is_some_and(|io| {
                    matches!(
                        io.kind(),
                        std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
                    ) || matches!(io.raw_os_error(), Some(98 | 10013 | 10048))
                })
            }) || err_chain.contains("error starting listeners")
                || err_chain.contains("error binding")
                || err_chain.contains("in use")
        };

        if is_bind_conflict(&last_err) {
            for attempt in 1..=rebind_retries {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let retry_opts = build_session_options(
                    &self.inner.config,
                    sets,
                    &self.inner.ram_factory,
                    self.inner.isolated_test_mode,
                    explicit_listen,
                    &extra_trackers,
                );
                match Session::new_with_opts(output_dir.clone(), retry_opts).await {
                    Ok(sess) => return Ok(sess),
                    Err(err) => {
                        tracing::debug!(
                            attempt,
                            error = %err,
                            "BitTorrent port still closing after hot-restart; retrying"
                        );
                        last_err = err;
                        if !is_bind_conflict(&last_err) {
                            break;
                        }
                    }
                }
            }
        }

        let mut fallback_opts = build_session_options(
            &self.inner.config,
            sets,
            &self.inner.ram_factory,
            self.inner.isolated_test_mode,
            explicit_listen,
            &extra_trackers,
        );
        if is_bind_conflict(&last_err)
            && let Some(ref mut listen) = fallback_opts.listen
            && listen.listen_addr.port() != 0
        {
            let conflicted = listen.listen_addr;
            listen.listen_addr.set_port(0);
            tracing::warn!(
                listen_addr = %conflicted,
                error = %last_err,
                "BitTorrent listen port unavailable; falling back to ephemeral port 0"
            );
            Session::new_with_opts(output_dir, fallback_opts)
                .await
                .context("initialize librqbit Session after ephemeral port fallback")
        } else {
            Err(last_err).context("initialize librqbit Session")
        }
    }

    async fn hot_restart_session(&self) -> anyhow::Result<()> {
        let engine = self.clone();
        tokio::spawn(async move {
            let _guard = engine.inner.session_init_lock.lock().await;
            if engine.inner.stopped.load(Ordering::Acquire) {
                bail!("torrent engine is stopped");
            }
            if engine.inner.session.read().is_none() {
                *engine.inner.applied_session_fp.write() = None;
                return Ok(());
            }

            let latest_sets = engine.inner.settings.read().clone();
            let new_fp =
                SessionNetworkFingerprint::from_config_and_sets(&engine.inner.config, &latest_sets);
            let changed_fields = {
                let applied = engine.inner.applied_session_fp.read();
                let Some(old) = applied.as_ref() else {
                    return Ok(());
                };
                old.diff_fields(&new_fp)
            };
            if changed_fields.is_empty() {
                return Ok(());
            }

            engine
                .restart_session_locked(&latest_sets, new_fp, changed_fields)
                .await
        })
        .await
        .context("hot restart task panicked")?
    }

    /// Unconditionally hot-restarts the internal `librqbit` session without restarting the process.
    pub async fn force_hot_restart(&self) -> anyhow::Result<()> {
        let engine = self.clone();
        tokio::spawn(async move {
            let _guard = engine.inner.session_init_lock.lock().await;
            if engine.inner.stopped.load(Ordering::Acquire) {
                bail!("torrent engine is stopped");
            }
            let latest_sets = engine.inner.settings.read().clone();
            let new_fp =
                SessionNetworkFingerprint::from_config_and_sets(&engine.inner.config, &latest_sets);
            if engine.inner.session.read().is_none() {
                if latest_sets.use_disk {
                    validate_torrents_save_path(&engine.inner.config, &latest_sets).await?;
                }
                let sess = match engine.create_session_with_options(&latest_sets, 5).await {
                    Ok(s) => s,
                    Err(err) => {
                        *engine.inner.startup_error.write() = Some(format!("{err:#}"));
                        return Err(err);
                    }
                };
                *engine.inner.session.write() = Some(Arc::clone(&sess));
                *engine.inner.applied_session_fp.write() = Some(new_fp);
                *engine.inner.startup_error.write() = None;
                engine.ensure_reaper_started();
                return Ok(());
            }
            engine
                .restart_session_locked(&latest_sets, new_fp, vec!["manual_restart"])
                .await
        })
        .await
        .context("force hot restart task panicked")?
    }

    async fn restart_session_locked(
        &self,
        latest_sets: &BTSets,
        new_fp: SessionNetworkFingerprint,
        changed_fields: Vec<&'static str>,
    ) -> anyhow::Result<()> {
        if latest_sets.use_disk {
            validate_torrents_save_path(&self.inner.config, latest_sets).await?;
        }

        // Unpublish the old session BEFORE bumping session_generation so concurrent wakes
        // observe `None` and block on `session_init_lock` instead of reusing the dying session.
        let old_session = self.inner.session.write().take();
        *self.inner.applied_session_fp.write() = None;

        let new_gen = self
            .inner
            .session_generation
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);

        // Detach live handles & cancel preloads/activations while keeping catalog entries + redb intact.
        for kv in self.inner.torrents.iter() {
            let mut entry = kv.value().write();
            entry.generation = entry.generation.wrapping_add(1);
            entry.handle = None;
            entry.waking = false;
            entry.cancel_activate();
            entry.cancel_preload();
            entry.stat = if entry.saved_in_db {
                TorrentStat::TorrentInDB
            } else {
                TorrentStat::TorrentClosed
            };
            entry.info_notify.notify_waiters();
        }

        if let Some(old_sess) = old_session {
            old_sess.stop().await;
            drop(old_sess);
        }
        self.inner.ram_factory.clear_all();

        crate::state::reset_upnp_telemetry();

        if self.inner.stopped.load(Ordering::Acquire) {
            bail!("torrent engine stopped during hot restart");
        }

        let new_sess = match self.create_session_with_options(latest_sets, 5).await {
            Ok(s) => s,
            Err(err) => {
                *self.inner.startup_error.write() = Some(format!("{err:#}"));
                return Err(err);
            }
        };
        *self.inner.session.write() = Some(Arc::clone(&new_sess));
        *self.inner.applied_session_fp.write() = Some(new_fp);
        *self.inner.startup_error.write() = None;
        self.ensure_reaper_started();

        tracing::info!(
            session_generation = new_gen,
            changed_fields = ?changed_fields,
            "hot-restarted librqbit session without restarting HTTP server"
        );
        Ok(())
    }

    pub fn ram_factory(&self) -> &TorrRamStorageFactory {
        &self.inner.ram_factory
    }

    pub async fn ensure_session(&self) -> anyhow::Result<Arc<Session>> {
        if self.inner.stopped.load(Ordering::Acquire) {
            bail!("torrent engine is stopped");
        }
        if let Some(sess) = self.inner.session.read().as_ref().cloned() {
            return Ok(sess);
        }

        let _guard = self.inner.session_init_lock.lock().await;
        if self.inner.stopped.load(Ordering::Acquire) {
            bail!("torrent engine is stopped");
        }
        if let Some(sess) = self.inner.session.read().as_ref().cloned() {
            return Ok(sess);
        }

        let sets = self.inner.settings.read().clone();
        let fp = SessionNetworkFingerprint::from_config_and_sets(&self.inner.config, &sets);
        let sess = match self.create_session_with_options(&sets, 0).await {
            Ok(s) => s,
            Err(err) => {
                *self.inner.startup_error.write() = Some(format!("{err:#}"));
                return Err(err);
            }
        };
        #[cfg(test)]
        {
            let barrier = self.inner.ensure_session_barrier.lock().take();
            if let Some((entered_tx, release_rx)) = barrier {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }
        }
        if self.inner.stopped.load(Ordering::Acquire) {
            sess.stop().await;
            bail!("torrent engine is stopped");
        }
        *self.inner.session.write() = Some(Arc::clone(&sess));
        *self.inner.applied_session_fp.write() = Some(fp);
        *self.inner.startup_error.write() = None;
        self.ensure_reaper_started();
        Ok(sess)
    }

    async fn load_torrents_from_dir(&self, dir: &Path) {
        let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
            return;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            let is_torrent = path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("torrent"));
            if !is_torrent {
                continue;
            }
            match tokio::fs::read(&path).await {
                Ok(raw) => {
                    let title = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or_default();
                    if let Err(err) = self
                        .add_torrent_bytes(Bytes::from(raw), title, "", "", "", false)
                        .await
                    {
                        tracing::warn!(
                            path = %path.display(),
                            error = %err,
                            "failed to load .torrent from torrentsdir"
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "failed to read .torrent from torrentsdir"
                    );
                }
            }
        }
    }

    async fn wait_for_entry_cleanup(&self, hash: &str, timeout: Duration) -> anyhow::Result<()> {
        let key = hash.to_ascii_lowercase();
        let Some(entry_arc) = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value())) else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + timeout;
        let info_notify = Arc::clone(&entry_arc.read().info_notify);
        loop {
            let notified = info_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let entry = entry_arc.read();
                if entry.cleanup_pending == 0 {
                    return Ok(());
                }
            }

            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                bail!("timed out waiting for torrent {key} cleanup to finish");
            }
        }
    }

    async fn add_and_register_torrent_bytes(
        &self,
        hash_hint: Option<&str>,
        prepared_bytes: Bytes,
        extra: Option<Vec<String>>,
        meta: TorrentMeta<'_>,
    ) -> anyhow::Result<TorrentStatus> {
        let hint_lc = hash_hint.map(|h| h.to_ascii_lowercase());
        for attempt in 0..4 {
            if let Some(ref hash) = hint_lc {
                self.wait_for_entry_cleanup(hash, Duration::from_secs(5))
                    .await?;
            }
            let sess = self.ensure_session().await?;
            let session_gen_before = self.inner.session_generation.load(Ordering::Acquire);
            let opts = self.build_add_options(hash_hint, extra.clone())?;
            let resp = sess
                .add_torrent(
                    AddTorrent::TorrentFileBytes(prepared_bytes.clone()),
                    Some(opts),
                )
                .await?;
            let handle = match resp {
                AddTorrentResponse::Added(_, h) | AddTorrentResponse::AlreadyManaged(_, h) => h,
                AddTorrentResponse::ListOnly(_) => bail!("unexpected list_only response"),
            };

            if let Some(status) = self
                .try_register_handle(&sess, session_gen_before, handle.clone(), meta)
                .await?
            {
                return Ok(status);
            }

            let session_still_current = self.inner.session_generation.load(Ordering::Acquire)
                == session_gen_before
                && self
                    .inner
                    .session
                    .read()
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, &sess));
            if !session_still_current || attempt == 3 {
                let hash_str = hex::encode(handle.info_hash().0);
                self.cleanup_stale_orphan(&hash_str, &sess, session_still_current, handle, None)
                    .await;
                if attempt == 3 {
                    bail!(
                        "concurrent drop or session restart interrupted torrent addition for {hash_str}"
                    );
                }
            }
        }
        unreachable!("add_and_register_torrent_bytes loop always returns or bails")
    }

    /// Adds a torrent from magnet link, bare infohash, or HTTP `.torrent` URL.
    ///
    /// Magnets resolve metainfo asynchronously so callers receive an immediate `TorrentGettingInfo`
    /// status matching Go TorrServer behavior.
    pub async fn add_torrent(
        &self,
        link: &str,
        title: &str,
        poster: &str,
        category: &str,
        data: &str,
        save_to_db: bool,
    ) -> anyhow::Result<TorrentStatus> {
        let parsed = parse_link(link)?;
        let now = unix_now();
        let sess = self.ensure_session().await?;

        if let Some(hash) = parsed.hash.clone() {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                self.wait_for_entry_cleanup(&hash, remaining).await?;
                let Some(entry_arc) = self
                    .inner
                    .torrents
                    .get(&hash)
                    .map(|e| Arc::clone(e.value()))
                else {
                    break;
                };

                let existing_outcome = {
                    let mut entry = entry_arc.write();
                    if entry.cleanup_pending > 0 {
                        Err(true)
                    } else if entry.removed {
                        Err(false)
                    } else {
                        if !title.is_empty() {
                            entry.title = title.to_owned();
                        } else if entry.title.is_empty()
                            && let Some(ref dn) = parsed.display_name
                        {
                            entry.title = dn.clone();
                        }
                        if !poster.is_empty() {
                            entry.poster = poster.to_owned();
                        } else if entry.poster.is_empty()
                            && let Some(ref p) = parsed.poster
                        {
                            entry.poster = p.clone();
                        }
                        if !category.is_empty() {
                            entry.category = category.to_owned();
                        } else if entry.category.is_empty()
                            && let Some(ref c) = parsed.category
                        {
                            entry.category = c.clone();
                        }
                        if !data.is_empty() {
                            entry.data = data.to_owned();
                        }
                        entry.last_active.store(now, Ordering::Release);
                        let wake_claim = if entry.handle.is_none() && !entry.waking {
                            entry.waking = true;
                            entry.stat = TorrentStat::TorrentGettingInfo;
                            let tok = tokio_util::sync::CancellationToken::new();
                            entry.cancel_activate();
                            entry.activate_cancel = Some(tok.clone());
                            Some((entry.generation, tok))
                        } else {
                            None
                        };
                        Ok(wake_claim)
                    }
                };

                match existing_outcome {
                    Ok(wake_claim_opt) => {
                        if save_to_db && !self.inner.config.read_only {
                            let db_res = {
                                let _db_guard = self.inner.db_mutation_lock.lock();
                                let still_valid = self
                                    .inner
                                    .torrents
                                    .get(&hash)
                                    .is_some_and(|cur| Arc::ptr_eq(cur.value(), &entry_arc));
                                if still_valid {
                                    let rec_opt = {
                                        let entry = entry_arc.read();
                                        if entry.removed {
                                            None
                                        } else {
                                            let mut rec = entry.to_db_record();
                                            rec.hash = entry.hash.clone();
                                            Some(rec)
                                        }
                                    };
                                    match rec_opt {
                                        Some(rec) => self.inner.db.upsert_torrent(&rec),
                                        None => Ok(()),
                                    }
                                } else {
                                    Ok(())
                                }
                            };
                            if let Err(err) = db_res {
                                if let Some((wake_gen, _)) = wake_claim_opt {
                                    let notify = {
                                        let mut entry = entry_arc.write();
                                        if entry.generation == wake_gen && !entry.removed {
                                            entry.waking = false;
                                            entry.cancel_activate();
                                            entry.stat = if entry.saved_in_db {
                                                TorrentStat::TorrentInDB
                                            } else {
                                                TorrentStat::TorrentClosed
                                            };
                                            Some(Arc::clone(&entry.info_notify))
                                        } else {
                                            None
                                        }
                                    };
                                    if let Some(n) = notify {
                                        n.notify_waiters();
                                    }
                                }
                                return Err(err);
                            }
                            let mut entry = entry_arc.write();
                            if !entry.removed {
                                entry.saved_in_db = true;
                            }
                        }

                        if let Some((wake_gen, activate_cancel)) = wake_claim_opt {
                            let session_gen_before =
                                self.inner.session_generation.load(Ordering::Acquire);
                            self.spawn_activate_entry(
                                sess,
                                entry_arc.clone(),
                                parsed,
                                save_to_db,
                                wake_gen,
                                session_gen_before,
                                activate_cancel,
                            );
                        }

                        let cache = self.get_ram_cache_for_hash(&hash);
                        return Ok(entry_arc.read().to_status(cache.as_deref()));
                    }
                    Err(true) => {
                        if tokio::time::Instant::now() >= deadline {
                            bail!("timed out waiting for torrent {hash} cleanup to finish");
                        }
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Err(false) => break,
                }
            }

            let id20 = parse_id20(&hash).ok();
            let activate_cancel = tokio_util::sync::CancellationToken::new();
            let eff_poster = if poster.is_empty() {
                parsed.poster.clone().unwrap_or_default()
            } else {
                poster.to_owned()
            };
            let entry = ManagedEntry {
                hash: hash.clone(),
                id20,
                title: if title.is_empty() {
                    parsed.display_name.clone().unwrap_or_default()
                } else {
                    title.to_owned()
                },
                name: parsed.display_name.clone().unwrap_or_default(),
                category: if category.is_empty() {
                    parsed.category.clone().unwrap_or_default()
                } else {
                    category.to_owned()
                },
                poster_lookup_started: !eff_poster.is_empty(),
                poster: eff_poster,
                data: data.to_owned(),
                timestamp: now,
                size: 0,
                trackers: parsed.trackers.clone(),
                info_bytes: Bytes::new(),
                stat: TorrentStat::TorrentGettingInfo,
                saved_in_db: save_to_db,
                handle: None,
                file_map: Vec::new(),
                file_stats_cache: Arc::from([]),
                preloaded_bytes: Arc::new(AtomicI64::new(0)),
                preload_size: 0,
                preload_generation: 0,
                preload_file_id: None,
                preload_ranges: Vec::new(),
                preload_cancel: None,
                activate_cancel: Some(activate_cancel.clone()),
                last_active: Arc::new(AtomicI64::new(now)),
                waking: true,
                cleanup_pending: 0,
                removed: false,
                generation: 0,
                active_streams: Arc::new(AtomicUsize::new(0)),
                info_notify: Arc::new(Notify::new()),
            };
            let entry_arc = Arc::new(RwLock::new(entry));
            self.inner
                .torrents
                .insert(hash.clone(), Arc::clone(&entry_arc));

            if save_to_db && !self.inner.config.read_only {
                let save_res = {
                    let _db_guard = self.inner.db_mutation_lock.lock();
                    let rec = entry_arc.read().to_db_record();
                    self.inner.db.upsert_torrent(&rec)
                };
                if let Err(err) = save_res {
                    let notify = {
                        let mut entry = entry_arc.write();
                        entry.removed = true;
                        entry.waking = false;
                        entry.cancel_activate();
                        entry.generation = entry.generation.wrapping_add(1);
                        Arc::clone(&entry.info_notify)
                    };
                    let _ = self
                        .inner
                        .torrents
                        .remove_if(&hash, |_, v| Arc::ptr_eq(v, &entry_arc));
                    notify.notify_waiters();
                    return Err(err);
                }
            }

            self.maybe_spawn_poster_enrichment(&entry_arc);
            let session_gen_before = self.inner.session_generation.load(Ordering::Acquire);
            self.spawn_activate_entry(
                sess,
                entry_arc.clone(),
                parsed,
                save_to_db,
                0,
                session_gen_before,
                activate_cancel,
            );
            return Ok(entry_arc.read().to_status(None));
        }

        // Non-hash URL (e.g. HTTP(S) .torrent download): fetch safely via SSRF guard first.
        let raw_bytes = crate::net_guard::fetch_public_url_bytes(
            &parsed.normalized_url,
            Duration::from_secs(5),
            32 * 1024 * 1024,
            "TorrServer-RS/0.1",
        )
        .await?;
        let bytes = crate::db::bbolt::normalize_torrent_bytes(raw_bytes)
            .context("remote URL did not return a valid .torrent payload")?;
        let hash_hint = torrent_from_bytes(&bytes)
            .ok()
            .map(|p| p.info_hash.as_string());
        let (prepared_bytes, extra) =
            self.prepare_torrent_bytes_for_mode(bytes, Some(parsed.trackers.clone()));
        drop(sess);
        self.add_and_register_torrent_bytes(
            hash_hint.as_deref(),
            prepared_bytes,
            extra,
            TorrentMeta {
                title,
                poster,
                category,
                data,
                save_to_db,
            },
        )
        .await
    }

    /// Adds a torrent synchronously from raw `.torrent` bencoded bytes.
    pub async fn add_torrent_bytes(
        &self,
        bytes: Bytes,
        title: &str,
        poster: &str,
        category: &str,
        data: &str,
        save_to_db: bool,
    ) -> anyhow::Result<TorrentStatus> {
        let hash_hint = torrent_from_bytes(&bytes)
            .ok()
            .map(|parsed| parsed.info_hash.as_string());
        let (prepared_bytes, extra) = self.prepare_torrent_bytes_for_mode(bytes, None);
        self.add_and_register_torrent_bytes(
            hash_hint.as_deref(),
            prepared_bytes,
            extra,
            TorrentMeta {
                title,
                poster,
                category,
                data,
                save_to_db,
            },
        )
        .await
    }

    async fn cleanup_stale_orphan(
        &self,
        hash: &str,
        sess: &Arc<Session>,
        session_still_current: bool,
        handle: ManagedTorrentHandle,
        pre_guard: Option<EntryCleanupGuard>,
    ) {
        if !session_still_current {
            if sess
                .get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
            {
                let _ = sess.delete(TorrentIdOrHash::Id(handle.id()), false).await;
            }
            return;
        }

        if let Some(_guard) = pre_guard {
            if sess
                .get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
            {
                let _ = sess.delete(TorrentIdOrHash::Id(handle.id()), false).await;
            }
            self.inner.ram_factory.remove_cache(&handle.info_hash());
            return;
        }

        let (cache_by_bound_only, _guard) = {
            if let Some(cur_entry_arc) =
                self.inner.torrents.get(hash).map(|e| Arc::clone(e.value()))
            {
                let mut cur_entry = cur_entry_arc.write();
                if cur_entry
                    .handle
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, &handle))
                    || (!cur_entry.removed && cur_entry.waking)
                {
                    return;
                }
                if cur_entry.handle.is_some() {
                    (true, None)
                } else {
                    cur_entry.cleanup_pending += 1;
                    (
                        false,
                        Some(EntryCleanupGuard {
                            entry: Arc::clone(&cur_entry_arc),
                        }),
                    )
                }
            } else {
                (true, None)
            }
        };

        if sess
            .get(TorrentIdOrHash::Id(handle.id()))
            .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
        {
            let _ = sess.delete(TorrentIdOrHash::Id(handle.id()), false).await;
        }
        if cache_by_bound_only {
            self.inner
                .ram_factory
                .remove_cache_if_bound_to(&handle.info_hash(), &handle);
        } else {
            self.inner.ram_factory.remove_cache(&handle.info_hash());
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_activate_entry(
        &self,
        sess: Arc<Session>,
        entry_arc: Arc<RwLock<ManagedEntry>>,
        parsed: ParsedLink,
        save_to_db: bool,
        wake_gen: u64,
        session_gen_before: u64,
        cancel_token: tokio_util::sync::CancellationToken,
    ) {
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            let mut wake_guard = WakeClaimGuard {
                entry: Arc::clone(&entry_arc),
                wake_gen,
                armed: true,
            };

            let (hash, info_bytes, extra_trackers, aborted_early) = {
                let e = entry_arc.read();
                let still_current = !e.removed
                    && e.generation == wake_gen
                    && inner.session_generation.load(Ordering::Acquire) == session_gen_before;
                (
                    e.hash.clone(),
                    e.info_bytes.clone(),
                    e.trackers.clone(),
                    !still_current,
                )
            };
            if aborted_early || cancel_token.is_cancelled() {
                drop(wake_guard);
                return;
            }

            let raw_trackers = if !parsed.trackers.is_empty() {
                parsed.trackers
            } else {
                extra_trackers
            };

            let engine = TorrEngine {
                inner: Arc::clone(&inner),
            };
            let (add_src, opt_trackers) = if !info_bytes.is_empty() {
                let (b, t) = engine.prepare_torrent_bytes_for_mode(
                    info_bytes,
                    if raw_trackers.is_empty() {
                        None
                    } else {
                        Some(raw_trackers)
                    },
                );
                (AddTorrent::TorrentFileBytes(b), t)
            } else {
                let (m, t) = engine.prepare_magnet_for_mode(
                    &parsed.normalized_url,
                    Some(&hash),
                    &raw_trackers,
                );
                (AddTorrent::Url(Cow::Owned(m)), t)
            };
            let opts = match engine.build_add_options(Some(&hash), opt_trackers) {
                Ok(o) => o,
                Err(err) => {
                    warn!(%hash, error = %err, "failed building add options");
                    drop(wake_guard);
                    return;
                }
            };

            let meta_timeout =
                Duration::from_secs(inner.settings.read().torrent_disconnect_timeout.max(5) as u64);
            let add_fut = sess.add_torrent(add_src, Some(opts));
            let add_outcome = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => {
                    drop(wake_guard);
                    return;
                }
                _ = tokio::time::sleep(meta_timeout) => {
                    warn!(%hash, timeout_secs = meta_timeout.as_secs(), "background torrent activation timed out");
                    drop(wake_guard);
                    return;
                }
                res = add_fut => res,
            };

            match add_outcome {
                Ok(resp) => {
                    if let Some(handle) = resp.into_handle() {
                        let session_still_current =
                            inner.session_generation.load(Ordering::Acquire) == session_gen_before
                                && inner
                                    .session
                                    .read()
                                    .as_ref()
                                    .is_some_and(|cur| Arc::ptr_eq(cur, &sess));
                        let (rec_opt, info_notify, orphan_cleanup) = {
                            let still_tracked = inner
                                .torrents
                                .get(&hash)
                                .is_some_and(|e| Arc::ptr_eq(e.value(), &entry_arc));
                            let mut entry = entry_arc.write();
                            if !still_tracked
                                || entry.removed
                                || entry.generation != wake_gen
                                || !session_still_current
                            {
                                if entry.generation == wake_gen || entry.removed {
                                    entry.waking = false;
                                }
                                wake_guard.disarm();
                                let cleanup = if !session_still_current || !still_tracked {
                                    Some(None)
                                } else if entry
                                    .handle
                                    .as_ref()
                                    .is_some_and(|cur| Arc::ptr_eq(cur, &handle))
                                    || (!entry.removed && entry.waking)
                                {
                                    // Live handle reused or newer wake running (AlreadyManaged): skip delete/cache eviction.
                                    None
                                } else if entry.handle.is_some() {
                                    Some(None)
                                } else {
                                    entry.cleanup_pending += 1;
                                    Some(Some(EntryCleanupGuard {
                                        entry: Arc::clone(&entry_arc),
                                    }))
                                };
                                (None, Arc::clone(&entry.info_notify), cleanup)
                            } else {
                                entry.waking = false;
                                entry.activate_cancel = None;
                                wake_guard.disarm();
                                entry.sync_from_handle(&handle);
                                entry.stat = TorrentStat::TorrentWorking;
                                let rec = if save_to_db && !inner.config.read_only {
                                    Some(entry.to_db_record())
                                } else {
                                    None
                                };
                                (rec, Arc::clone(&entry.info_notify), None)
                            }
                        };
                        info_notify.notify_waiters();
                        if let Some(pre_guard) = orphan_cleanup {
                            engine
                                .cleanup_stale_orphan(
                                    &hash,
                                    &sess,
                                    session_still_current,
                                    handle,
                                    pre_guard,
                                )
                                .await;
                            return;
                        }
                        if let Some(cache) = inner.ram_factory.get_cache(&handle.info_hash()) {
                            cache.bind_torrent(&handle);
                        }
                        if let Some(rec) = rec_opt {
                            let _db_guard = inner.db_mutation_lock.lock();
                            let still_valid = inner
                                .torrents
                                .get(&hash)
                                .is_some_and(|cur| Arc::ptr_eq(cur.value(), &entry_arc));
                            if still_valid {
                                let e = entry_arc.read();
                                if !e.removed && e.saved_in_db {
                                    drop(e);
                                    let _ = inner.db.upsert_torrent(&rec);
                                }
                            }
                        }
                        engine.maybe_spawn_poster_enrichment(&entry_arc);
                    } else {
                        drop(wake_guard);
                    }
                }
                Err(err) => {
                    warn!(%hash, error = %err, "background torrent activation failed");
                    drop(wake_guard);
                }
            }
        });
    }

    async fn try_register_handle(
        &self,
        sess: &Arc<Session>,
        session_gen_before: u64,
        handle: ManagedTorrentHandle,
        meta: TorrentMeta<'_>,
    ) -> anyhow::Result<Option<TorrentStatus>> {
        let id20 = handle.info_hash();
        let hash = hex::encode(id20.0);
        let now = unix_now();

        let _ = self
            .inner
            .torrents
            .remove_if(&hash, |_, v| v.read().removed);
        let mut created_new_entry = false;
        let entry_arc = self
            .inner
            .torrents
            .entry(hash.clone())
            .or_insert_with(|| {
                created_new_entry = true;
                Arc::new(RwLock::new(ManagedEntry {
                    hash: hash.clone(),
                    id20: Some(id20),
                    title: String::new(),
                    name: String::new(),
                    category: String::new(),
                    poster: String::new(),
                    data: String::new(),
                    timestamp: now,
                    size: 0,
                    trackers: Vec::new(),
                    info_bytes: Bytes::new(),
                    stat: TorrentStat::TorrentAdded,
                    saved_in_db: false,
                    handle: None,
                    file_map: Vec::new(),
                    file_stats_cache: Arc::from([]),
                    preloaded_bytes: Arc::new(AtomicI64::new(0)),
                    preload_size: 0,
                    preload_generation: 0,
                    preload_file_id: None,
                    preload_ranges: Vec::new(),
                    preload_cancel: None,
                    activate_cancel: None,
                    last_active: Arc::new(AtomicI64::new(now)),
                    poster_lookup_started: false,
                    waking: false,
                    cleanup_pending: 0,
                    removed: false,
                    generation: 0,
                    active_streams: Arc::new(AtomicUsize::new(0)),
                    info_notify: Arc::new(Notify::new()),
                }))
            })
            .clone();

        let prev_snapshot = {
            let mut entry = entry_arc.write();
            let session_still_current = self.inner.session_generation.load(Ordering::Acquire)
                == session_gen_before
                && self
                    .inner
                    .session
                    .read()
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, sess));
            let handle_live = sess
                .get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle));
            let cache_ok = self.inner.settings.read().use_disk
                || self.inner.ram_factory.get_cache(&id20).is_some();
            if !session_still_current
                || entry.removed
                || entry.cleanup_pending > 0
                || !handle_live
                || !cache_ok
            {
                return Ok(None);
            }
            let snap = (
                entry.title.clone(),
                entry.poster.clone(),
                entry.poster_lookup_started,
                entry.category.clone(),
                entry.data.clone(),
                entry.trackers.clone(),
                entry.stat,
                entry.saved_in_db,
                entry.handle.clone(),
            );
            if !meta.title.is_empty() {
                entry.title = meta.title.to_owned();
            }
            if !meta.poster.is_empty() {
                entry.poster = meta.poster.to_owned();
                entry.poster_lookup_started = true;
            }
            if !meta.category.is_empty() {
                entry.category = meta.category.to_owned();
            }
            if !meta.data.is_empty() {
                entry.data = meta.data.to_owned();
            }
            entry.last_active.store(now, Ordering::Release);
            entry.waking = false;
            entry.stat = TorrentStat::TorrentWorking;
            if self.inner.settings.read().retrackers_mode == 2 {
                entry.trackers.clear();
            }
            entry.sync_from_handle(&handle);
            snap
        };

        if meta.save_to_db && !self.inner.config.read_only {
            let db_res = {
                let _db_guard = self.inner.db_mutation_lock.lock();
                let rec = entry_arc.read().to_db_record();
                self.inner.db.upsert_torrent(&rec)
            };
            match db_res {
                Ok(()) => {
                    let mut entry = entry_arc.write();
                    if !entry.removed {
                        entry.saved_in_db = true;
                    }
                }
                Err(err) => {
                    let prev_handle = prev_snapshot.8;
                    if created_new_entry {
                        let _cleanup_guard = {
                            let mut entry = entry_arc.write();
                            entry.removed = true;
                            entry.handle = None;
                            entry.cleanup_pending += 1;
                            entry.info_notify.notify_waiters();
                            EntryCleanupGuard {
                                entry: Arc::clone(&entry_arc),
                            }
                        };
                        if sess
                            .get(TorrentIdOrHash::Id(handle.id()))
                            .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
                        {
                            let _ = sess.delete(TorrentIdOrHash::Id(handle.id()), false).await;
                        }
                        self.inner.ram_factory.remove_cache(&id20);
                        let _ = self
                            .inner
                            .torrents
                            .remove_if(&hash, |_, v| Arc::ptr_eq(v, &entry_arc));
                    } else {
                        let cleanup_guard = {
                            let mut entry = entry_arc.write();
                            entry.title = prev_snapshot.0;
                            entry.poster = prev_snapshot.1;
                            entry.poster_lookup_started = prev_snapshot.2;
                            entry.category = prev_snapshot.3;
                            entry.data = prev_snapshot.4;
                            entry.trackers = prev_snapshot.5;
                            entry.stat = prev_snapshot.6;
                            entry.saved_in_db = prev_snapshot.7;
                            entry.handle = prev_handle.clone();
                            let cg = prev_handle.is_none().then(|| {
                                entry.cleanup_pending += 1;
                                EntryCleanupGuard {
                                    entry: Arc::clone(&entry_arc),
                                }
                            });
                            entry.info_notify.notify_waiters();
                            cg
                        };
                        if let Some(_cg) = cleanup_guard {
                            if sess
                                .get(TorrentIdOrHash::Id(handle.id()))
                                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
                            {
                                let _ = sess.delete(TorrentIdOrHash::Id(handle.id()), false).await;
                            }
                            self.inner.ram_factory.remove_cache(&id20);
                        }
                    }
                    return Err(err);
                }
            }
        }

        self.maybe_spawn_poster_enrichment(&entry_arc);

        let cache = self.inner.ram_factory.get_cache(&id20);
        if let Some(ref c) = cache {
            c.bind_torrent(&handle);
        }
        Ok(Some(entry_arc.read().to_status(cache.as_deref())))
    }

    /// Wakes a dormant (`TorrentInDB` or `TorrentClosed`) torrent into the live `Session`.
    /// Single-flight guarded by `ManagedEntry::waking` under `entry_arc.write()`.
    pub async fn wake_torrent(&self, hash: &str) -> anyhow::Result<TorrentStatus> {
        self.wake_torrent_inner(hash, None).await
    }

    async fn wake_torrent_inner(
        &self,
        hash: &str,
        claimed_gen: Option<u64>,
    ) -> anyhow::Result<TorrentStatus> {
        let key = hash.to_ascii_lowercase();
        let entry_arc = self
            .inner
            .torrents
            .get(&key)
            .map(|e| Arc::clone(e.value()))
            .with_context(|| format!("torrent {key} not found"))?;

        enum WakeWaitReason {
            Cleanup,
            ConcurrentWake(u64),
        }

        let wait_timeout_secs = self.inner.settings.read().torrent_disconnect_timeout.max(5) as u64;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(wait_timeout_secs);
        let info_notify = Arc::clone(&entry_arc.read().info_notify);
        let (info_bytes, trackers, saved_in_db, wake_gen, activate_cancel) = loop {
            let notified = info_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let wait_reason = {
                let mut entry = entry_arc.write();
                if let Some(g) = claimed_gen
                    && (entry.removed || entry.generation != g || !entry.waking)
                {
                    bail!("stale wake claim for {key} (claimed_gen={g})");
                }
                if entry.removed {
                    entry.waking = false;
                    entry.info_notify.notify_waiters();
                    bail!("torrent {key} was removed");
                }
                if entry.cleanup_pending > 0 {
                    Some(WakeWaitReason::Cleanup)
                } else if entry.handle.is_some() {
                    if let Some(g) = claimed_gen
                        && entry.generation == g
                    {
                        entry.waking = false;
                        entry.info_notify.notify_waiters();
                    }
                    let cache = entry
                        .id20
                        .as_ref()
                        .and_then(|id| self.inner.ram_factory.get_cache(id));
                    return Ok(entry.to_status(cache.as_deref()));
                } else if claimed_gen.is_none() && entry.waking {
                    Some(WakeWaitReason::ConcurrentWake(entry.generation))
                } else {
                    entry.stat = TorrentStat::TorrentGettingInfo;
                    entry.waking = true;
                    entry.last_active.store(unix_now(), Ordering::Release);
                    let tok = tokio_util::sync::CancellationToken::new();
                    entry.cancel_activate();
                    entry.activate_cancel = Some(tok.clone());
                    break (
                        entry.info_bytes.clone(),
                        entry.trackers.clone(),
                        entry.saved_in_db,
                        entry.generation,
                        tok,
                    );
                }
            };

            if let Some(reason) = wait_reason {
                if tokio::time::Instant::now() >= deadline {
                    if let Some(g) = claimed_gen {
                        let mut entry = entry_arc.write();
                        if entry.generation == g {
                            entry.waking = false;
                            entry.info_notify.notify_waiters();
                        }
                    }
                    bail!("timed out waiting for torrent {key} wake");
                }
                let timed_out = tokio::time::timeout_at(deadline, notified).await.is_err();
                match reason {
                    WakeWaitReason::Cleanup => {
                        if entry_arc.read().removed {
                            bail!("torrent {key} was removed while waiting for cleanup");
                        }
                        if timed_out {
                            if let Some(g) = claimed_gen {
                                let mut entry = entry_arc.write();
                                if entry.generation == g {
                                    entry.waking = false;
                                    entry.info_notify.notify_waiters();
                                }
                            }
                            bail!("timed out waiting for torrent {key} cleanup");
                        }
                    }
                    WakeWaitReason::ConcurrentWake(observed_gen) => {
                        let entry = entry_arc.read();
                        if entry.removed {
                            bail!("torrent {key} was removed while waiting for concurrent wake");
                        }
                        if entry.handle.is_some() {
                            let cache = entry
                                .id20
                                .as_ref()
                                .and_then(|id| self.inner.ram_factory.get_cache(id));
                            return Ok(entry.to_status(cache.as_deref()));
                        }
                        if !entry.waking || entry.generation != observed_gen {
                            bail!("concurrent wake for {key} was interrupted before completing");
                        }
                        if timed_out {
                            bail!("timed out waiting for concurrent wake of {key}");
                        }
                    }
                }
            }
        };

        let mut wake_guard = WakeClaimGuard {
            entry: Arc::clone(&entry_arc),
            wake_gen,
            armed: true,
        };

        let session_gen_before = self.inner.session_generation.load(Ordering::Acquire);
        let sess = self.ensure_session().await?;
        if activate_cancel.is_cancelled() {
            bail!("torrent {key} wake was cancelled");
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("timed out waiting for torrent {key} wake");
        }
        if self.inner.session_generation.load(Ordering::Acquire) != session_gen_before
            || self
                .inner
                .session
                .read()
                .as_ref()
                .is_none_or(|cur| !Arc::ptr_eq(cur, &sess))
        {
            bail!("librqbit session hot-restarted while waking torrent {key}");
        }
        let (add_src, opt_trackers) = if !info_bytes.is_empty() {
            let (b, t) = self.prepare_torrent_bytes_for_mode(
                info_bytes,
                if trackers.is_empty() {
                    None
                } else {
                    Some(trackers.clone())
                },
            );
            (AddTorrent::TorrentFileBytes(b), t)
        } else {
            let magnet = build_magnet_uri(&key, &trackers);
            let (m, t) = self.prepare_magnet_for_mode(&magnet, Some(&key), &trackers);
            (AddTorrent::Url(Cow::Owned(m)), t)
        };
        let opts = self.build_add_options(Some(&key), opt_trackers)?;

        let resp = tokio::select! {
            biased;
            _ = activate_cancel.cancelled() => {
                bail!("torrent {key} wake was cancelled");
            }
            _ = tokio::time::sleep_until(deadline) => {
                bail!("timed out waiting for torrent {key} wake");
            }
            res = sess.add_torrent(add_src, Some(opts)) => res?,
        };
        let handle = resp
            .into_handle()
            .context("librqbit did not return handle while waking torrent")?;

        let session_still_current = self.inner.session_generation.load(Ordering::Acquire)
            == session_gen_before
            && self
                .inner
                .session
                .read()
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, &sess));
        let mut meta_changed = false;
        let stale_outcome = {
            let still_tracked = self
                .inner
                .torrents
                .get(&key)
                .is_some_and(|e| Arc::ptr_eq(e.value(), &entry_arc));
            let mut entry = entry_arc.write();
            if !still_tracked || entry.removed || entry.generation != wake_gen {
                if entry.generation == wake_gen || entry.removed {
                    entry.waking = false;
                    entry.activate_cancel = None;
                }
                wake_guard.disarm();
                entry.info_notify.notify_waiters();
                let orphan_cleanup = if !session_still_current || !still_tracked {
                    Some(None)
                } else if entry
                    .handle
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, &handle))
                    || (!entry.removed && entry.waking)
                {
                    None
                } else if entry.handle.is_some() {
                    Some(None)
                } else {
                    entry.cleanup_pending += 1;
                    Some(Some(EntryCleanupGuard {
                        entry: Arc::clone(&entry_arc),
                    }))
                };
                Some((
                    format!("torrent {key} was dropped or removed while waking"),
                    orphan_cleanup,
                ))
            } else if !session_still_current {
                entry.waking = false;
                entry.activate_cancel = None;
                entry.stat = if entry.saved_in_db {
                    TorrentStat::TorrentInDB
                } else {
                    TorrentStat::TorrentClosed
                };
                wake_guard.disarm();
                entry.info_notify.notify_waiters();
                Some((
                    format!("librqbit session hot-restarted while waking torrent {key}"),
                    Some(None),
                ))
            } else {
                let before = WakeMetaSnapshot::from_entry(&entry);
                entry.waking = false;
                entry.activate_cancel = None;
                entry.stat = TorrentStat::TorrentWorking;
                entry.sync_from_handle(&handle);
                let after = WakeMetaSnapshot::from_entry(&entry);
                meta_changed = wake_meta_changed(&before, &after);
                wake_guard.disarm();
                entry.info_notify.notify_waiters();
                None
            }
        };
        if let Some((reason, orphan_cleanup)) = stale_outcome {
            if let Some(pre_guard) = orphan_cleanup {
                self.cleanup_stale_orphan(&key, &sess, session_still_current, handle, pre_guard)
                    .await;
            }
            bail!(reason);
        }

        if saved_in_db && meta_changed && !self.inner.config.read_only {
            let inner = Arc::clone(&self.inner);
            let entry_arc_db = Arc::clone(&entry_arc);
            let key_db = key.clone();
            let join_res = tokio::task::spawn_blocking(move || {
                let _db_guard = inner.db_mutation_lock.lock();
                let still_valid = inner
                    .torrents
                    .get(&key_db)
                    .is_some_and(|cur| Arc::ptr_eq(cur.value(), &entry_arc_db));
                if still_valid {
                    let rec_opt = {
                        let e = entry_arc_db.read();
                        (!e.removed && e.saved_in_db).then(|| e.to_db_record())
                    };
                    if let Some(rec) = rec_opt
                        && let Err(err) = inner.db.upsert_torrent(&rec)
                    {
                        tracing::warn!(
                            hash = %key_db,
                            error = %err,
                            "failed to persist updated metadata after waking torrent"
                        );
                    }
                }
            })
            .await;
            if let Err(err) = join_res {
                tracing::warn!(
                    hash = %key,
                    error = %err,
                    "wake metadata persistence task failed to join"
                );
            }
        }

        self.maybe_spawn_poster_enrichment(&entry_arc);

        let cache = self.get_ram_cache_for_hash(&key);
        if let Some(ref c) = cache {
            c.bind_torrent(&handle);
        }
        Ok(entry_arc.read().to_status(cache.as_deref()))
    }

    pub fn get_status(&self, hash: &str) -> Option<TorrentStatus> {
        let key = hash.to_ascii_lowercase();
        let entry_arc = self.inner.torrents.get(&key)?;
        let cache = self.get_ram_cache_for_hash(&key);
        Some(entry_arc.read().to_status(cache.as_deref()))
    }

    /// Returns torrent status and triggers background metadata/session wake if dormant (Go `GetTorrent` parity).
    pub fn get_or_wake_status(&self, hash: &str) -> Option<TorrentStatus> {
        let key = hash.to_ascii_lowercase();
        let entry_arc = self
            .inner
            .torrents
            .get(&key)
            .map(|e| Arc::clone(e.value()))?;

        let claimed_gen = {
            let mut entry = entry_arc.write();
            if entry.handle.is_none()
                && !entry.removed
                && !entry.waking
                && entry.cleanup_pending == 0
                && !self.inner.isolated_test_mode
            {
                entry.waking = true;
                entry.stat = TorrentStat::TorrentGettingInfo;
                entry.last_active.store(unix_now(), Ordering::Release);
                Some(entry.generation)
            } else {
                None
            }
        };

        if let Some(gen_claimed) = claimed_gen {
            let engine = self.clone();
            let wake_hash = key.clone();
            tokio::spawn(async move {
                if let Err(err) = engine
                    .wake_torrent_inner(&wake_hash, Some(gen_claimed))
                    .await
                {
                    warn!(hash = %wake_hash, error = %err, "background get-wake failed");
                }
            });
        }

        let cache = self.get_ram_cache_for_hash(&key);
        Some(entry_arc.read().to_status(cache.as_deref()))
    }

    pub fn has_torrent(&self, hash: &str) -> bool {
        self.inner.torrents.contains_key(&hash.to_ascii_lowercase())
    }

    pub fn list_torrents(&self) -> Vec<TorrentStatus> {
        let mut list: Vec<TorrentStatus> = self
            .inner
            .torrents
            .iter()
            .map(|e| {
                let cache = e
                    .value()
                    .read()
                    .id20
                    .as_ref()
                    .and_then(|id| self.inner.ram_factory.get_cache(id));
                e.value().read().to_status(cache.as_deref())
            })
            .collect();
        list.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| b.title.cmp(&a.title))
        });
        list
    }

    pub fn set_torrent(
        &self,
        hash: &str,
        title: &str,
        poster: &str,
        category: &str,
        data: &str,
    ) -> anyhow::Result<Option<TorrentStatus>> {
        let key = hash.to_ascii_lowercase();
        let _db_guard = self.inner.db_mutation_lock.lock();
        let Some(entry_arc) = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value())) else {
            return Ok(None);
        };

        let (rec_opt, status) = {
            let mut entry = entry_arc.write();
            if entry.removed {
                return Ok(None);
            }
            if !title.is_empty() {
                entry.title = title.to_owned();
            }
            if !poster.is_empty() {
                entry.poster = poster.to_owned();
            }
            if !category.is_empty() {
                entry.category = category.to_owned();
            }
            if !data.is_empty() {
                entry.data = data.to_owned();
            }
            let rec_opt = if entry.saved_in_db && !self.inner.config.read_only {
                Some(entry.to_db_record())
            } else {
                None
            };
            let cache = entry
                .id20
                .as_ref()
                .and_then(|id| self.inner.ram_factory.get_cache(id));
            (rec_opt, entry.to_status(cache.as_deref()))
        };

        if let Some(rec) = rec_opt {
            self.inner.db.upsert_torrent(&rec)?;
        }
        Ok(Some(status))
    }

    /// Stops torrent activity and drops buffered pieces while preserving DB metadata if saved.
    pub async fn drop_torrent(&self, hash: &str) -> anyhow::Result<bool> {
        let key = hash.to_ascii_lowercase();
        let Some(entry_arc) = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value())) else {
            return Ok(false);
        };

        let (_cleanup_guard, old_handle, id20_opt, remove_disk_dir) = {
            let mut entry = entry_arc.write();
            entry.generation = entry.generation.wrapping_add(1);
            entry.waking = false;
            entry.cancel_activate();
            let old_handle = entry.handle.take();
            entry.cleanup_pending += 1;
            let guard = EntryCleanupGuard {
                entry: Arc::clone(&entry_arc),
            };
            entry.cancel_preload();
            entry.stat = if entry.saved_in_db {
                TorrentStat::TorrentInDB
            } else {
                TorrentStat::TorrentClosed
            };
            entry.info_notify.notify_waiters();
            let sets = self.inner.settings.read();
            let remove_dir = if sets.use_disk && sets.remove_cache_on_drop {
                disk_torrent_dir(&self.inner.config, &sets, &key)
            } else {
                None
            };
            (guard, old_handle, entry.id20, remove_dir)
        };

        let sess_opt = self.inner.session.read().clone();
        if let Some(sess) = sess_opt {
            if let Some(ref old_h) = old_handle {
                if sess
                    .get(TorrentIdOrHash::Id(old_h.id()))
                    .is_some_and(|cur| Arc::ptr_eq(&cur, old_h))
                {
                    let _ = sess.delete(TorrentIdOrHash::Id(old_h.id()), false).await;
                }
            } else if let Some(id20) = id20_opt {
                let safe_hash_delete = match self.inner.torrents.get(&key) {
                    None => true,
                    Some(cur_ref) => {
                        Arc::ptr_eq(cur_ref.value(), &entry_arc)
                            && entry_arc.read().handle.is_none()
                    }
                };
                if safe_hash_delete {
                    let _ = sess.delete(TorrentIdOrHash::Hash(id20), false).await;
                }
            }
        }

        let safe_to_wipe = match self.inner.torrents.get(&key) {
            None => true,
            Some(cur_ref) => {
                if Arc::ptr_eq(cur_ref.value(), &entry_arc) {
                    let cur_entry = entry_arc.read();
                    cur_entry.handle.is_none() && !cur_entry.waking
                } else {
                    false
                }
            }
        };

        if let Some(id20) = id20_opt {
            if safe_to_wipe {
                self.inner.ram_factory.remove_cache(&id20);
            } else if let Some(ref old_h) = old_handle {
                self.inner
                    .ram_factory
                    .remove_cache_if_bound_to(&id20, old_h);
            }
        }

        if safe_to_wipe
            && let Some(dir) = remove_disk_dir
            && dir.exists()
        {
            let _ = tokio::fs::remove_dir_all(&dir).await;
        }

        drop(_cleanup_guard);
        Ok(true)
    }

    /// Deletes a torrent completely from session, cache, disk storage, and `redb`.
    pub async fn remove_torrent(&self, hash: &str) -> anyhow::Result<bool> {
        let key = hash.to_ascii_lowercase();
        let removed_arc = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value()));
        if let Some(ref entry_arc) = removed_arc {
            let mut entry = entry_arc.write();
            entry.removed = true;
            entry.waking = false;
            entry.cancel_activate();
            entry.generation = entry.generation.wrapping_add(1);
            entry.info_notify.notify_waiters();
        }
        let existed = self.drop_torrent(&key).await?;
        let removed_map = if let Some(ref arc) = removed_arc {
            self.inner
                .torrents
                .remove_if(&key, |_, v| Arc::ptr_eq(v, arc))
                .is_some()
        } else {
            false
        };

        if !self.inner.torrents.contains_key(&key) {
            if !self.inner.config.read_only {
                let _db_guard = self.inner.db_mutation_lock.lock();
                if !self.inner.torrents.contains_key(&key) {
                    self.inner.db.remove_torrent(&key)?;
                }
            }

            if existed || removed_map {
                let sets = self.inner.settings.read().clone();
                if let Some(dir) = disk_torrent_dir(&self.inner.config, &sets, &key)
                    && (sets.use_disk || dir.exists())
                    && dir.exists()
                {
                    let _ = tokio::fs::remove_dir_all(&dir).await;
                }
            }
        }

        Ok(existed || removed_map)
    }

    /// Returns `CacheState` for `POST /cache`, or `None` if no cache telemetry exists yet.
    pub fn cache_state(&self, hash: &str) -> Option<Option<CacheState>> {
        let key = hash.to_ascii_lowercase();
        let entry_arc = self.inner.torrents.get(&key)?;
        let entry = entry_arc.read();
        let id20 = entry.id20?;
        let cache = match self.inner.ram_factory.get_cache(&id20) {
            Some(c) => c,
            None => return Some(None),
        };
        let (inflight, priority) = entry
            .handle
            .as_ref()
            .map(|h| h.piece_priority_snapshot())
            .unwrap_or_default();
        let status = entry.to_status(Some(&cache));
        Some(Some(cache.cache_state(Some(status), &inflight, &priority)))
    }

    /// Opens a lookahead stream for 1-based TorrServer file ID `ts_file_id`.
    pub async fn open_stream(
        &self,
        hash: &str,
        ts_file_id: i32,
    ) -> anyhow::Result<(FileStream, MappedTorrentFile)> {
        let (stream, mapped, _) = self.open_stream_with_info(hash, ts_file_id).await?;
        Ok((stream, mapped))
    }

    /// Resolves mapped file metadata without creating a `FileStream` (used by `HEAD` requests).
    pub async fn resolve_file_metadata(
        &self,
        hash: &str,
        ts_file_id: i32,
    ) -> anyhow::Result<(MappedTorrentFile, i64)> {
        let key = hash.to_ascii_lowercase();
        let timeout_secs = self.inner.settings.read().torrent_disconnect_timeout.max(5) as u64;
        let _ = self
            .wait_for_info(&key, Duration::from_secs(timeout_secs))
            .await?;

        let entry_arc = self
            .inner
            .torrents
            .get(&key)
            .map(|e| Arc::clone(e.value()))
            .with_context(|| format!("torrent {key} missing"))?;

        let mut entry = entry_arc.write();
        entry.last_active.store(unix_now(), Ordering::Release);
        if entry.file_map.is_empty()
            && let Some(handle) = entry.handle.clone()
        {
            entry.sync_from_handle(&handle);
        }
        let mapped = if entry.file_map.len() == 1 && ts_file_id <= 1 {
            entry.file_map.first().cloned()
        } else {
            entry
                .file_map
                .iter()
                .find(|f| f.ts_id == ts_file_id)
                .cloned()
        }
        .with_context(|| format!("file index {ts_file_id} not found in {key}"))?;
        Ok((mapped, entry.timestamp))
    }

    async fn wake_entry_ready(
        &self,
        key: &str,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<Arc<RwLock<ManagedEntry>>> {
        let entry_arc = self
            .inner
            .torrents
            .get(key)
            .map(|e| Arc::clone(e.value()))
            .with_context(|| format!("torrent {key} not found"))?;
        let ready = {
            let entry = entry_arc.read();
            entry.handle.is_some() && !entry.file_map.is_empty()
        };
        if ready {
            return Ok(entry_arc);
        }
        match tokio::time::timeout_at(deadline, self.wake_torrent(key)).await {
            Ok(res) => {
                let _ = res?;
            }
            Err(_) => bail!("timeout waiting for torrent {key} metadata"),
        }
        loop {
            let info_notify = {
                let mut entry = entry_arc.write();
                if entry.removed {
                    bail!("torrent {key} was removed");
                }
                if entry.file_map.is_empty()
                    && let Some(handle) = entry.handle.clone()
                {
                    entry.sync_from_handle(&handle);
                }
                if entry.handle.is_some() && !entry.file_map.is_empty() {
                    return Ok(Arc::clone(&entry_arc));
                }
                Arc::clone(&entry.info_notify)
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("timeout waiting for torrent {key} metadata");
            }
            let _ = tokio::time::timeout(
                remaining.min(Duration::from_millis(250)),
                info_notify.notified(),
            )
            .await;
        }
    }

    pub async fn resolve_file_for_stream(
        &self,
        hash: &str,
        ts_file_id: i32,
    ) -> anyhow::Result<ResolvedFileForStream> {
        let key = hash.to_ascii_lowercase();
        let timeout_secs = self.inner.settings.read().torrent_disconnect_timeout.max(5) as u64;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
        let entry_arc = self.wake_entry_ready(&key, deadline).await?;
        let session_generation = self.inner.session_generation.load(Ordering::Acquire);
        let mut entry = entry_arc.write();
        entry.last_active.store(unix_now(), Ordering::Release);
        if entry.file_map.is_empty()
            && let Some(handle) = entry.handle.clone()
        {
            entry.sync_from_handle(&handle);
        }
        let mapped = if entry.file_map.len() == 1 && ts_file_id <= 1 {
            entry.file_map.first().cloned()
        } else {
            entry
                .file_map
                .iter()
                .find(|f| f.ts_id == ts_file_id)
                .cloned()
        }
        .with_context(|| format!("file index {ts_file_id} not found in {key}"))?;
        Ok(ResolvedFileForStream {
            file: mapped,
            timestamp: entry.timestamp,
            entry_generation: entry.generation,
            session_generation,
        })
    }

    pub async fn resolve_stream_file_id(
        &self,
        hash: &str,
        index_str: &str,
        timeout: Duration,
    ) -> anyhow::Result<i32> {
        let key = hash.to_ascii_lowercase();
        let deadline = tokio::time::Instant::now() + timeout;
        let entry_arc = self.wake_entry_ready(&key, deadline).await?;
        let entry = entry_arc.read();
        if entry.file_map.len() == 1 {
            Ok(entry.file_map[0].ts_id)
        } else {
            Ok(index_str.parse::<i32>().unwrap_or(-1))
        }
    }

    pub async fn open_stream_resolved(
        &self,
        hash: &str,
        resolved: &ResolvedFileForStream,
        start_pos: u64,
        explicit_end: Option<u64>,
    ) -> anyhow::Result<FileStream> {
        let key = hash.to_ascii_lowercase();
        let handle_opt = self
            .inner
            .torrents
            .get(&key)
            .map(|e| Arc::clone(e.value()))
            .and_then(|entry_arc| {
                let mut entry = entry_arc.write();
                if entry.removed
                    || entry.generation != resolved.entry_generation
                    || self.inner.session_generation.load(Ordering::Acquire)
                        != resolved.session_generation
                {
                    return None;
                }
                let handle = entry.handle.clone()?;
                entry.last_active.store(unix_now(), Ordering::Release);
                let is_bounded_probe = explicit_end
                    .is_some_and(|end| end >= start_pos && end - start_pos < 2 * 1024 * 1024);
                if !is_bounded_probe {
                    entry.cancel_preload();
                }
                if entry.file_map.is_empty() {
                    entry.sync_from_handle(&handle);
                }
                Some(handle)
            });

        let Some(handle) = handle_opt else {
            let (stream, _, _) = self
                .open_stream_range(hash, resolved.file.ts_id, start_pos, explicit_end)
                .await?;
            return Ok(stream);
        };

        let (cache_size, readahead, allow_dirty) = {
            let sets = self.inner.settings.read();
            (
                sets.cache_size,
                sets.reader_read_a_head.clamp(5, 100),
                sets.responsive_mode,
            )
        };
        let full_lookahead = scaled_cache_pct(cache_size, readahead);
        let lookahead = match explicit_end {
            Some(end) if end >= start_pos => {
                let span = end.saturating_sub(start_pos).saturating_add(1);
                span.max(2 * 1024 * 1024u64).min(full_lookahead)
            }
            _ => full_lookahead,
        };
        handle
            .stream_with_options(
                resolved.file.rqbit_id,
                start_pos,
                lookahead,
                None,
                allow_dirty,
            )
            .await
    }

    /// Opens a lookahead stream and returns `(stream, mapped_file, torrent_timestamp)`.
    pub async fn open_stream_with_info(
        &self,
        hash: &str,
        ts_file_id: i32,
    ) -> anyhow::Result<(FileStream, MappedTorrentFile, i64)> {
        self.open_stream_inner(hash, ts_file_id, 0, None, false)
            .await
    }

    /// Opens a stream anchored at `start_pos` with bounded lookahead for closed `Range` requests.
    pub async fn open_stream_range(
        &self,
        hash: &str,
        ts_file_id: i32,
        start_pos: u64,
        explicit_end: Option<u64>,
    ) -> anyhow::Result<(FileStream, MappedTorrentFile, i64)> {
        let allow_dirty = self.inner.settings.read().responsive_mode;
        self.open_stream_inner(hash, ts_file_id, start_pos, explicit_end, allow_dirty)
            .await
    }

    async fn open_stream_inner(
        &self,
        hash: &str,
        ts_file_id: i32,
        start_pos: u64,
        explicit_end: Option<u64>,
        allow_dirty: bool,
    ) -> anyhow::Result<(FileStream, MappedTorrentFile, i64)> {
        let key = hash.to_ascii_lowercase();
        let timeout_secs = self.inner.settings.read().torrent_disconnect_timeout.max(5) as u64;
        let _ = self
            .wait_for_info(&key, Duration::from_secs(timeout_secs))
            .await?;

        let entry_arc = self
            .inner
            .torrents
            .get(&key)
            .map(|e| Arc::clone(e.value()))
            .with_context(|| format!("torrent {key} missing"))?;

        let (handle, mapped, timestamp) = {
            let mut entry = entry_arc.write();
            entry.last_active.store(unix_now(), Ordering::Release);
            // Drop any active background preload whenever playback opens (including byte 0),
            // skipping only tiny bounded header/footer probes so they don't abort a preload.
            let is_bounded_probe = explicit_end
                .is_some_and(|end| end >= start_pos && end - start_pos < 2 * 1024 * 1024);
            if !is_bounded_probe {
                entry.cancel_preload();
            }
            let handle = entry
                .handle
                .clone()
                .context("torrent handle missing after wake")?;
            if entry.file_map.is_empty() {
                entry.sync_from_handle(&handle);
            }
            let mapped = if entry.file_map.len() == 1 && ts_file_id <= 1 {
                entry.file_map.first().cloned()
            } else {
                entry
                    .file_map
                    .iter()
                    .find(|f| f.ts_id == ts_file_id)
                    .cloned()
            }
            .with_context(|| format!("file index {ts_file_id} not found in {key}"))?;
            (handle, mapped, entry.timestamp)
        };

        let sets = self.inner.settings.read().clone();
        let full_lookahead =
            scaled_cache_pct(sets.cache_size, sets.reader_read_a_head.clamp(5, 100));
        let lookahead = match explicit_end {
            Some(end) if end >= start_pos => {
                // Keep short bounded probe ranges (e.g. 64 KiB header/footer probes) tight
                // so they don't pre-queue tens of MiB across peers.
                let span = end.saturating_sub(start_pos).saturating_add(1);
                let min_window = 2 * 1024 * 1024u64;
                span.max(min_window).min(full_lookahead)
            }
            _ => full_lookahead,
        };
        let stream = handle
            .stream_with_options(mapped.rqbit_id, start_pos, lookahead, None, allow_dirty)
            .await?;
        Ok((stream, mapped, timestamp))
    }

    /// Ensures the torrent is active and its metadata (`file_map`) is available within `timeout`.
    pub async fn wait_for_info(
        &self,
        hash: &str,
        timeout: Duration,
    ) -> anyhow::Result<TorrentStatus> {
        let key = hash.to_ascii_lowercase();
        let deadline = tokio::time::Instant::now() + timeout;
        match tokio::time::timeout_at(deadline, self.wake_torrent(&key)).await {
            Ok(res) => {
                let _ = res?;
            }
            Err(_) => bail!("timeout waiting for torrent {key} metadata"),
        }

        loop {
            let info_notify = if let Some(entry_arc) =
                self.inner.torrents.get(&key).map(|e| Arc::clone(e.value()))
            {
                let mut entry = entry_arc.write();
                if let Some(handle) = entry.handle.clone() {
                    entry.sync_from_handle(&handle);
                }
                if !entry.file_map.is_empty() {
                    let cache = self.get_ram_cache_for_hash(&key);
                    return Ok(entry.to_status(cache.as_deref()));
                }
                Arc::clone(&entry.info_notify)
            } else {
                bail!("torrent {key} not found");
            };

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("timeout waiting for torrent {key} metadata");
            }
            let _ = tokio::time::timeout(
                remaining.min(Duration::from_millis(250)),
                info_notify.notified(),
            )
            .await;
        }
    }

    async fn drain_preload_stream(
        &self,
        mut stream: librqbit::FileStream,
        span: u64,
        ctx: &PreloadSegmentCtx<'_>,
        total_read_acc: &AtomicU64,
        cancel_rx: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), bool> {
        if *cancel_rx.borrow() {
            return Err(false);
        }
        let mut seg_read = 0u64;
        let mut last_sync = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        while seg_read < span {
            let max_chunk = (span - seg_read).min(buf.len() as u64) as usize;
            let read_res = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|v| *v) => return Err(false),
                res = tokio::time::timeout(ctx.stall_timeout, stream.read(&mut buf[..max_chunk])) => match res {
                    Ok(io_res) => io_res,
                    Err(_) => return Err(true),
                },
            };
            match read_res {
                Ok(0) => break,
                Ok(n) => {
                    if *cancel_rx.borrow() {
                        return Err(false);
                    }
                    seg_read += n as u64;
                    let total = total_read_acc.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
                    if seg_read.saturating_sub(last_sync) >= 1024 * 1024 || seg_read >= span {
                        last_sync = seg_read;
                        let cached = self
                            .get_ram_cache_for_hash(ctx.key)
                            .map(|c| c.cached_bytes_in_file_ranges(ctx.rqbit_id, ctx.all_ranges))
                            .unwrap_or(total);
                        ctx.preload_atomic
                            .fetch_max(cached.min(i64::MAX as u64) as i64, Ordering::AcqRel);
                    }
                }
                Err(_) => return Err(true),
            }
        }
        Ok(())
    }

    /// Spawns a bounded background preload of the requested file according to `PreloadCache`.
    pub fn preload(&self, hash: &str, ts_file_id: i32) {
        let sets = self.inner.settings.read().clone();
        let preload_pct = sets.preload_cache.clamp(0, 100);
        if preload_pct == 0 {
            return;
        }
        let target_bytes = scaled_cache_pct(sets.cache_size, preload_pct);
        let key = hash.to_ascii_lowercase();

        let (cancel_tx, mut cancel_rx) = tokio::sync::watch::channel(false);
        let Some(entry_arc) = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value())) else {
            return;
        };
        let (my_gen, preload_atomic) = {
            let mut entry = entry_arc.write();
            if entry.removed {
                return;
            }
            entry.cancel_preload();
            entry.preload_size = target_bytes as i64;
            entry.preload_cancel = Some(cancel_tx);
            (entry.preload_generation, Arc::clone(&entry.preloaded_bytes))
        };

        let engine = self.clone();
        tokio::spawn(async move {
            let file_id = if ts_file_id <= 0 { 1 } else { ts_file_id };
            let finalize_error = |entry_arc: &Arc<RwLock<ManagedEntry>>| {
                let mut entry = entry_arc.write();
                if entry.preload_generation == my_gen {
                    entry.preload_size = 0;
                    entry.preload_file_id = None;
                    entry.preload_ranges.clear();
                    entry.preloaded_bytes.store(0, Ordering::Release);
                    entry.preload_cancel = None;
                }
            };

            if *cancel_rx.borrow() {
                let mut entry = entry_arc.write();
                if entry.preload_generation == my_gen {
                    entry.preload_cancel = None;
                }
                return;
            }

            let timeout_secs = engine
                .inner
                .settings
                .read()
                .torrent_disconnect_timeout
                .max(5) as u64;
            let info_res = tokio::select! {
                _ = cancel_rx.wait_for(|v| *v) => {
                    let mut entry = entry_arc.write();
                    if entry.preload_generation == my_gen {
                        entry.preload_cancel = None;
                    }
                    return;
                }
                res = engine.wait_for_info(&key, Duration::from_secs(timeout_secs)) => res,
            };
            if info_res.is_err() {
                if !*cancel_rx.borrow() {
                    finalize_error(&entry_arc);
                }
                return;
            }

            let meta_opt = {
                let entry = entry_arc.read();
                if entry.removed || entry.preload_generation != my_gen || *cancel_rx.borrow() {
                    None
                } else {
                    let mapped = if entry.file_map.len() == 1 && file_id <= 1 {
                        entry.file_map.first().cloned()
                    } else {
                        entry.file_map.iter().find(|f| f.ts_id == file_id).cloned()
                    };
                    entry.handle.clone().zip(mapped)
                }
            };
            let Some((handle, mapped)) = meta_opt else {
                if !*cancel_rx.borrow() {
                    finalize_error(&entry_arc);
                }
                return;
            };

            let file_len = mapped.length.max(0) as u64;
            let goal = target_bytes.min(file_len);
            if goal == 0 {
                let mut entry = entry_arc.write();
                if entry.preload_generation == my_gen {
                    entry.preload_size = 0;
                    entry.preload_file_id = None;
                    entry.preload_ranges.clear();
                    entry.preloaded_bytes.store(0, Ordering::Release);
                    entry.preload_cancel = None;
                }
                return;
            }

            let piece_len = handle
                .with_metadata(|m| m.lengths().default_piece_length() as u64)
                .unwrap_or(1024 * 1024)
                .max(1);
            let tail_bytes = if file_len > goal {
                piece_len
                    .max(8 * 1024 * 1024)
                    .min(goal / 4)
                    .min(file_len / 2)
            } else {
                0
            };
            let head_goal = goal.saturating_sub(tail_bytes);
            let mut ranges = Vec::with_capacity(2);
            if head_goal > 0 {
                ranges.push((0u64, head_goal));
            }
            if tail_bytes > 0 {
                ranges.push((file_len - tail_bytes, file_len));
            }

            {
                let mut entry = entry_arc.write();
                if entry.removed || entry.preload_generation != my_gen || *cancel_rx.borrow() {
                    return;
                }
                entry.preload_size = goal as i64;
                entry.preload_file_id = Some(mapped.rqbit_id);
                entry.preload_ranges = ranges.clone();
            }

            let total_read = AtomicU64::new(0);
            let mut read_failed = false;
            let seg_ctx = PreloadSegmentCtx {
                key: &key,
                rqbit_id: mapped.rqbit_id,
                all_ranges: &ranges,
                preload_atomic: &preload_atomic,
                stall_timeout: Duration::from_secs(timeout_secs),
            };

            let lookahead_for = |span: u64| {
                piece_len
                    .saturating_mul(16)
                    .clamp(8 * 1024 * 1024, 64 * 1024 * 1024)
                    .min(span)
            };

            // Open tail stream FIRST and head stream SECOND so head deterministically receives
            // the higher stream_id and stays priority #0.
            let tail_stream = if tail_bytes > 0 {
                let tail_start = file_len - tail_bytes;
                let tail_lookahead = lookahead_for(tail_bytes);
                tokio::select! {
                    _ = cancel_rx.wait_for(|v| *v) => {
                        let mut entry = entry_arc.write();
                        if entry.preload_generation == my_gen {
                            entry.preload_cancel = None;
                        }
                        return;
                    }
                    res = handle.clone().stream_with_bounds_at(
                        mapped.rqbit_id,
                        tail_start,
                        tail_lookahead,
                        Some(file_len),
                    ) => match res {
                        Ok(s) => Some(s),
                        Err(_) => {
                            read_failed = true;
                            None
                        }
                    }
                }
            } else {
                None
            };

            let head_stream = if !read_failed && head_goal > 0 {
                let head_lookahead = lookahead_for(head_goal);
                tokio::select! {
                    _ = cancel_rx.wait_for(|v| *v) => {
                        drop(tail_stream);
                        let mut entry = entry_arc.write();
                        if entry.preload_generation == my_gen {
                            entry.preload_cancel = None;
                        }
                        return;
                    }
                    res = handle.clone().stream_with_bounds_at(
                        mapped.rqbit_id,
                        0,
                        head_lookahead,
                        Some(head_goal),
                    ) => match res {
                        Ok(s) => Some(s),
                        Err(_) => {
                            read_failed = true;
                            None
                        }
                    }
                }
            } else {
                None
            };

            if !read_failed && !*cancel_rx.borrow() {
                let mut head_cancel = cancel_rx.clone();
                let mut tail_cancel = cancel_rx.clone();
                let head_fut = async {
                    if let Some(s) = head_stream {
                        engine
                            .drain_preload_stream(
                                s,
                                head_goal,
                                &seg_ctx,
                                &total_read,
                                &mut head_cancel,
                            )
                            .await
                    } else {
                        Ok(())
                    }
                };
                let tail_fut = async {
                    if let Some(s) = tail_stream {
                        engine
                            .drain_preload_stream(
                                s,
                                tail_bytes,
                                &seg_ctx,
                                &total_read,
                                &mut tail_cancel,
                            )
                            .await
                    } else {
                        Ok(())
                    }
                };
                if let Err(true) =
                    Self::run_preload_segments(head_fut, tail_fut, seg_ctx.stall_timeout).await
                {
                    read_failed = true;
                }
            }

            let final_cached = engine
                .get_ram_cache_for_hash(&key)
                .map(|c| c.cached_bytes_in_file_ranges(mapped.rqbit_id, &ranges))
                .unwrap_or_else(|| total_read.load(Ordering::Relaxed))
                .min(goal) as i64;

            let mut entry = entry_arc.write();
            if entry.preload_generation != my_gen {
                return;
            }
            if read_failed && !*cancel_rx.borrow() {
                entry.preload_size = 0;
                entry.preload_file_id = None;
                entry.preload_ranges.clear();
                entry.preloaded_bytes.store(0, Ordering::Release);
                entry.preload_cancel = None;
            } else if !*cancel_rx.borrow() {
                entry
                    .preloaded_bytes
                    .fetch_max(final_cached, Ordering::AcqRel);
                entry.preload_cancel = None;
            } else {
                entry.preload_cancel = None;
            }
        });
    }

    async fn run_preload_segments<H, T>(
        head_fut: H,
        tail_fut: T,
        _stall_timeout: Duration,
    ) -> Result<(), bool>
    where
        H: std::future::Future<Output = Result<(), bool>>,
        T: std::future::Future<Output = Result<(), bool>>,
    {
        tokio::try_join!(head_fut, tail_fut).map(|((), ())| ())
    }

    /// Saves an active or cached torrent record into `redb`.
    pub fn save_torrent_to_db(&self, hash: &str) -> anyhow::Result<bool> {
        if self.inner.config.read_only {
            bail!("read-only DB mode");
        }
        let key = hash.to_ascii_lowercase();
        let _db_guard = self.inner.db_mutation_lock.lock();
        let Some(entry_arc) = self.inner.torrents.get(&key).map(|e| Arc::clone(e.value())) else {
            return Ok(false);
        };
        let rec = {
            let entry = entry_arc.read();
            if entry.removed {
                return Ok(false);
            }
            entry.to_db_record()
        };
        self.inner.db.upsert_torrent(&rec)?;
        let mut entry = entry_arc.write();
        if !entry.removed {
            entry.saved_in_db = true;
        }
        Ok(true)
    }

    pub fn track_stream(&self) -> ActiveStreamGuard {
        self.inner.active_streams.fetch_add(1, Ordering::Relaxed);
        ActiveStreamGuard {
            counter: Arc::clone(&self.inner.active_streams),
            torrent_counter: None,
            torrent_last_active: None,
        }
    }

    pub fn track_stream_for(&self, hash: &str) -> ActiveStreamGuard {
        let key = hash.to_ascii_lowercase();
        self.inner.active_streams.fetch_add(1, Ordering::Relaxed);
        let (torrent_counter, torrent_last_active) = match self.inner.torrents.get(&key) {
            Some(entry_arc) => {
                let entry = entry_arc.read();
                entry.last_active.store(unix_now(), Ordering::Release);
                entry.active_streams.fetch_add(1, Ordering::Relaxed);
                (
                    Some(Arc::clone(&entry.active_streams)),
                    Some(Arc::clone(&entry.last_active)),
                )
            }
            None => (None, None),
        };
        ActiveStreamGuard {
            counter: Arc::clone(&self.inner.active_streams),
            torrent_counter,
            torrent_last_active,
        }
    }

    pub fn active_streams(&self) -> usize {
        self.inner.active_streams.load(Ordering::Relaxed)
    }

    /// Removes every torrent from the active session, caches, and database.
    pub async fn wipe_all(&self) -> anyhow::Result<()> {
        let hashes: Vec<String> = self
            .inner
            .torrents
            .iter()
            .map(|e| e.key().clone())
            .collect();
        for hash in hashes {
            self.remove_torrent(&hash).await?;
        }
        Ok(())
    }

    pub fn list_db_records(&self) -> Vec<TorrentDBRecord> {
        self.inner
            .torrents
            .iter()
            .filter_map(|e| {
                let guard = e.value().read();
                guard.saved_in_db.then(|| guard.to_db_record())
            })
            .collect()
    }

    /// Merges newly imported DB records into memory without restarting active torrents.
    pub fn sync_imported_torrents_from_db(&self) -> anyhow::Result<usize> {
        let mut added = 0usize;
        for rec in self.inner.db.list_torrents()? {
            let key = rec.hash.to_ascii_lowercase();
            let entry = ManagedEntry::from_db_record(rec);
            if let Some(existing_arc) = self.inner.torrents.get(&key) {
                let mut existing = existing_arc.write();
                if existing.handle.is_none() && !existing.waking {
                    *existing = entry;
                } else {
                    if existing.file_map.is_empty() && !entry.file_map.is_empty() {
                        existing.file_map = entry.file_map;
                        existing.file_stats_cache = entry.file_stats_cache;
                    }
                    if existing.info_bytes.is_empty() && !entry.info_bytes.is_empty() {
                        existing.info_bytes = entry.info_bytes;
                    }
                    if existing.poster.is_empty() && !entry.poster.is_empty() {
                        existing.poster = entry.poster;
                    }
                }
                continue;
            }
            self.inner
                .torrents
                .insert(key, Arc::new(RwLock::new(entry)));
            added += 1;
        }
        Ok(added)
    }

    /// Returns live UPnP forwarding and incoming peer reachability telemetry.
    pub fn network_status(&self) -> NetworkStatus {
        let sets = self.inner.settings.read().clone();
        let upnp = upnp_telemetry().read().clone();
        let upnp_enabled = !sets.disable_upnp;
        let upnp_state = if !upnp_enabled {
            "disabled".to_owned()
        } else {
            upnp.state.clone()
        };

        let (listen_port, incoming_connections, active_peers, total_peers) =
            if let Some(sess) = self.inner.session.read().as_ref() {
                let snap = sess.stats_snapshot();
                (
                    sess.announce_port()
                        .or_else(|| sess.listen_addr().map(|a| a.port())),
                    snap.counters.incoming_connections,
                    snap.peers.live,
                    snap.peers.seen,
                )
            } else {
                (
                    u16::try_from(sets.peers_listen_port.max(0))
                        .ok()
                        .filter(|&p| p > 0),
                    0,
                    0,
                    0,
                )
            };

        NetworkStatus {
            upnp_enabled,
            upnp_state,
            upnp_last_error: if upnp_enabled { upnp.last_error } else { None },
            upnp_error_count: upnp.error_count,
            upnp_success_count: upnp.success_count,
            upnp_last_attempt_unix: upnp.last_attempt_unix,
            mapped_port: upnp.mapped_port,
            local_ip: upnp.local_ip,
            listen_port,
            incoming_connections,
            active_peers,
            total_peers,
            dht_enabled: !sets.disable_dht,
            utp_enabled: !sets.disable_utp,
            tcp_enabled: !sets.disable_tcp,
            tls: Default::default(),
        }
    }

    fn maybe_spawn_poster_enrichment(&self, entry_arc: &Arc<RwLock<ManagedEntry>>) {
        if self.inner.isolated_test_mode {
            return;
        }
        let (key, lookup_title) = {
            let mut entry = entry_arc.write();
            if entry.removed || !entry.poster.trim().is_empty() || entry.poster_lookup_started {
                return;
            }
            let raw = if !entry.title.trim().is_empty() {
                entry.title.trim().to_owned()
            } else {
                entry.name.trim().to_owned()
            };
            if crate::posters::parse_release_title(&raw)
                .candidates
                .is_empty()
            {
                return;
            }
            entry.poster_lookup_started = true;
            (entry.hash.clone(), raw)
        };

        let inner = Arc::clone(&self.inner);
        let entry_arc = Arc::clone(entry_arc);
        let tmdb = inner.settings.read().tmdb_settings.clone();
        tokio::spawn(async move {
            let Ok(_permit) = inner.poster_semaphore.acquire().await else {
                return;
            };
            let Some(poster_url) = crate::posters::resolve_best_poster(&lookup_title, &tmdb).await
            else {
                return;
            };
            let _db_guard = inner.db_mutation_lock.lock();
            let still_current = inner
                .torrents
                .get(&key)
                .is_some_and(|cur| Arc::ptr_eq(cur.value(), &entry_arc));
            if !still_current {
                return;
            }
            let rec_opt = {
                let mut entry = entry_arc.write();
                if entry.removed || !entry.poster.trim().is_empty() {
                    return;
                }
                entry.poster = poster_url;
                if entry.saved_in_db && !inner.config.read_only {
                    Some(entry.to_db_record())
                } else {
                    None
                }
            };
            if let Some(rec) = rec_opt {
                let _ = inner.db.upsert_torrent(&rec);
            }
        });
    }

    /// Renders human-readable engine and host statistics for `GET /stat`.
    pub fn stat_text(&self) -> String {
        use std::fmt::Write;
        let (used_mem_mb, total_mem_mb) = cached_memory_mb();
        let list = self.list_torrents();

        let mut out = String::new();
        let _ = writeln!(
            out,
            "torrserver-rs | active_streams={} | torrents={} | mem={used_mem_mb}/{total_mem_mb} MiB",
            self.active_streams(),
            list.len()
        );
        for t in list {
            let _ = writeln!(
                out,
                "  [{}] {} | {} | peers={}/{} (seeders={}) | loaded={} / {} | dl={:.0} B/s",
                t.stat.as_str(),
                t.hash,
                t.title,
                t.active_peers,
                t.total_peers,
                t.connected_seeders,
                t.loaded_size,
                t.torrent_size,
                t.download_speed
            );
        }
        out
    }

    #[cfg(test)]
    pub async fn add_torrent_bytes_with_peers(
        &self,
        bytes: Bytes,
        title: &str,
        save_to_db: bool,
        initial_peers: Vec<SocketAddr>,
    ) -> anyhow::Result<TorrentStatus> {
        let sess = self.ensure_session().await?;
        let session_gen_before = self.inner.session_generation.load(Ordering::Acquire);
        let hash_hint = torrent_from_bytes(&bytes)
            .ok()
            .map(|parsed| parsed.info_hash.as_string());
        let mut opts = self.build_add_options(hash_hint.as_deref(), None)?;
        opts.initial_peers = Some(initial_peers);
        let resp = sess
            .add_torrent(AddTorrent::TorrentFileBytes(bytes), Some(opts))
            .await?;
        let handle = match resp {
            AddTorrentResponse::Added(_, h) | AddTorrentResponse::AlreadyManaged(_, h) => h,
            AddTorrentResponse::ListOnly(_) => bail!("unexpected list_only response"),
        };
        self.try_register_handle(
            &sess,
            session_gen_before,
            handle,
            TorrentMeta {
                title,
                poster: "",
                category: "",
                data: "",
                save_to_db,
            },
        )
        .await?
        .context("concurrent drop interrupted add_torrent_bytes_with_peers")
    }

    pub fn resolve_file_map(&self, hash: &str) -> Vec<MappedTorrentFile> {
        let key = hash.to_ascii_lowercase();
        self.inner
            .torrents
            .get(&key)
            .map(|e| e.read().file_map.clone())
            .unwrap_or_default()
    }

    fn get_ram_cache_for_hash(&self, hash: &str) -> Option<Arc<TorrRamCache>> {
        let id20 = parse_id20(hash).ok()?;
        self.inner.ram_factory.get_cache(&id20)
    }

    fn build_add_options(
        &self,
        hash_hint: Option<&str>,
        trackers: Option<Vec<String>>,
    ) -> anyhow::Result<AddTorrentOptions> {
        let sets = self.inner.settings.read().clone();
        let save_root = resolve_save_root(&self.inner.config, &sets);
        let use_disk = sets.use_disk && save_root.is_some();

        let (storage_factory, output_folder) = if use_disk {
            let root = save_root.expect("checked is_some");
            let folder = match hash_hint {
                Some(h) => root.join(h),
                None => root,
            };
            std::fs::create_dir_all(&folder)
                .with_context(|| format!("create disk torrent dir {}", folder.display()))?;
            (
                Some(FilesystemStorageFactory::default().boxed()),
                Some(folder.to_string_lossy().into_owned()),
            )
        } else {
            (Some(self.inner.ram_factory.clone().boxed()), None)
        };

        Ok(AddTorrentOptions {
            paused: false,
            overwrite: true,
            output_folder,
            storage_factory,
            trackers,
            disable_pex: sets.disable_pex,
            ..Default::default()
        })
    }

    async fn refresh_trackers_list_if_needed(&self, sets: &BTSets) {
        if self.inner.isolated_test_mode {
            return;
        }
        let url = sets.trackers_list_url.trim();
        if url.is_empty() {
            *self.inner.fetched_trackers_cache.write() = None;
            return;
        }
        if !matches!(sets.retrackers_mode, 1 | 3) {
            return;
        }
        match crate::net_guard::fetch_public_url_bytes(
            url,
            Duration::from_secs(5),
            512 * 1024,
            "TorrServer-RS/0.1",
        )
        .await
        {
            Ok(bytes) => {
                let text = String::from_utf8_lossy(&bytes);
                let parsed = parse_tracker_list(&text);
                if parsed.is_empty() {
                    tracing::warn!(
                        url = %url,
                        "TrackersListURL returned no supported http/https/udp trackers; falling back to DefaultTrackers"
                    );
                } else {
                    if self.inner.stopped.load(Ordering::Acquire) {
                        return;
                    }
                    tracing::info!(
                        url = %url,
                        count = parsed.len(),
                        "loaded trackers from TrackersListURL"
                    );
                    *self.inner.fetched_trackers_cache.write() = Some((url.to_owned(), parsed));
                }
            }
            Err(err) => {
                tracing::warn!(
                    url = %url,
                    error = %err,
                    "failed to fetch TrackersListURL; falling back to DefaultTrackers"
                );
            }
        }
    }

    fn extra_trackers_for_sets(&self, sets: &BTSets) -> Vec<String> {
        if !matches!(sets.retrackers_mode, 1 | 3) {
            return Vec::new();
        }
        let mut combined = parse_tracker_list(&sets.default_trackers);
        let url = sets.trackers_list_url.trim();
        if !url.is_empty()
            && let Some((cached_url, cached_list)) =
                self.inner.fetched_trackers_cache.read().as_ref()
            && cached_url == url
        {
            for item in cached_list {
                if !combined.iter().any(|existing| existing == item) {
                    combined.push(item.clone());
                }
            }
        }
        combined
    }

    fn prepare_torrent_bytes_for_mode(
        &self,
        bytes: Bytes,
        existing_trackers: Option<Vec<String>>,
    ) -> (Bytes, Option<Vec<String>>) {
        let sets = self.inner.settings.read().clone();
        match sets.retrackers_mode {
            0 => (bytes, existing_trackers),
            2 => (
                strip_trackers_from_torrent_bytes(&bytes).unwrap_or(bytes),
                None,
            ),
            3 => {
                let extra = self.extra_trackers_for_sets(&sets);
                (
                    strip_trackers_from_torrent_bytes(&bytes).unwrap_or(bytes),
                    if extra.is_empty() { None } else { Some(extra) },
                )
            }
            _ => (bytes, existing_trackers),
        }
    }

    fn prepare_magnet_for_mode(
        &self,
        url: &str,
        hash: Option<&str>,
        torrent_trackers: &[String],
    ) -> (String, Option<Vec<String>>) {
        let sets = self.inner.settings.read().clone();
        match sets.retrackers_mode {
            0 => (
                url.to_owned(),
                if torrent_trackers.is_empty() {
                    None
                } else {
                    Some(torrent_trackers.to_vec())
                },
            ),
            2 => (strip_magnet_trackers(url, hash), None),
            3 => {
                let extra = self.extra_trackers_for_sets(&sets);
                (
                    strip_magnet_trackers(url, hash),
                    if extra.is_empty() { None } else { Some(extra) },
                )
            }
            _ => (
                url.to_owned(),
                if torrent_trackers.is_empty() {
                    None
                } else {
                    Some(torrent_trackers.to_vec())
                },
            ),
        }
    }
}

fn scaled_cache_pct(cache_size: i64, pct: i32) -> u64 {
    let base = cache_size.max(1024 * 1024) as u128;
    let factor = pct.max(0) as u128;
    (base.saturating_mul(factor) / 100).min(u64::MAX as u128) as u64
}

async fn resolve_torrent_addr(raw: Option<&str>) -> Option<SocketAddr> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(addr) = s.parse::<SocketAddr>() {
        return Some(addr);
    }
    if let Some(port_str) = s.strip_prefix(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        return Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port));
    }
    match tokio::time::timeout(Duration::from_secs(5), tokio::net::lookup_host(s)).await {
        Ok(Ok(mut it)) => it.next(),
        Ok(Err(err)) => {
            tracing::warn!(torrent_addr = %s, error = %err, "invalid --torrentaddr; falling back to PeersListenPort");
            None
        }
        Err(_) => {
            tracing::warn!(torrent_addr = %s, "DNS lookup timed out for --torrentaddr; falling back to PeersListenPort");
            None
        }
    }
}

fn build_session_options(
    config: &AppConfig,
    sets: &BTSets,
    ram_factory: &TorrRamStorageFactory,
    isolated_test_mode: bool,
    explicit_listen: Option<SocketAddr>,
    extra_trackers: &[String],
) -> SessionOptions {
    let default_storage_factory = if sets.use_disk && !sets.torrents_save_path.trim().is_empty() {
        Some(FilesystemStorageFactory::default().boxed())
    } else {
        Some(ram_factory.clone().boxed())
    };

    let trackers = if isolated_test_mode || !matches!(sets.retrackers_mode, 1 | 3) {
        HashSet::new()
    } else {
        extra_trackers
            .iter()
            .filter_map(|line| url::Url::parse(line).ok())
            .collect()
    };

    let dht = if isolated_test_mode || sets.disable_dht {
        None
    } else {
        Some(DhtSessionConfig {
            bootstrap_addrs: None,
            port: None,
            persistence: None,
        })
    };

    let listen = if let Some(addr) = explicit_listen {
        let mode = if isolated_test_mode {
            ListenerMode::TcpOnly
        } else {
            match (sets.disable_tcp, sets.disable_utp) {
                (true, false) => ListenerMode::UtpOnly,
                (false, false) => ListenerMode::TcpAndUtp,
                _ => ListenerMode::TcpOnly,
            }
        };
        Some(ListenerOptions {
            mode,
            listen_addr: addr,
            enable_upnp_port_forwarding: !isolated_test_mode && !sets.disable_upnp,
            ipv4_only: addr.is_ipv4() && !sets.enable_ipv6,
            ..Default::default()
        })
    } else if isolated_test_mode {
        None
    } else {
        let mode = match (sets.disable_tcp, sets.disable_utp) {
            (true, false) => ListenerMode::UtpOnly,
            (false, false) => ListenerMode::TcpAndUtp,
            _ => ListenerMode::TcpOnly,
        };
        let ip: IpAddr = if sets.enable_ipv6 {
            Ipv6Addr::UNSPECIFIED.into()
        } else {
            Ipv4Addr::UNSPECIFIED.into()
        };
        let port = u16::try_from(sets.peers_listen_port.max(0)).unwrap_or(0);
        Some(ListenerOptions {
            mode,
            listen_addr: SocketAddr::new(ip, port),
            enable_upnp_port_forwarding: !sets.disable_upnp,
            ipv4_only: !sets.enable_ipv6,
            ..Default::default()
        })
    };

    let timeout_secs = sets.torrent_disconnect_timeout.max(5) as u64;
    let connect = Some(ConnectionOptions {
        enable_tcp: !sets.disable_tcp,
        proxy_url: config.proxy_url.clone(),
        peer_opts: Some(PeerConnectionOptions {
            connect_timeout: Some(Duration::from_secs(timeout_secs.min(4))),
            read_write_timeout: Some(Duration::from_secs(timeout_secs.clamp(5, 10))),
            keep_alive_interval: None,
            max_request_window: Some(256),
        }),
    });

    SessionOptions {
        dht,
        bind_device_name: None,
        disable_trackers: isolated_test_mode,
        fastresume: false,
        persistence: None,
        peer_id: None,
        listen,
        connect,
        default_storage_factory,
        cancellation_token: None,
        concurrent_init_limit: Some(8),
        runtime_worker_threads: Some(
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
                .clamp(2, 16),
        ),
        root_span: None,
        ratelimits: LimitsConfig {
            download_bps: positive_kib_to_bps(sets.download_rate_limit),
            upload_bps: positive_kib_to_bps(sets.upload_rate_limit),
            disable_upload: sets.disable_upload,
        },
        blocklist_url: None,
        allowlist_url: None,
        trackers,
        peer_limit: Some(sets.connections_limit.max(1) as usize),
        disable_upload: sets.disable_upload,
        disable_pex: sets.disable_pex,
        disable_local_service_discovery: isolated_test_mode || !sets.enable_lpd,
        ipv4_only: !sets.enable_ipv6,
        client_name_and_version: Some("qBittorrent/4.3.9".to_owned()),
    }
}

fn build_magnet_uri(hash: &str, trackers: &[String]) -> String {
    let mut uri = format!("magnet:?xt=urn:btih:{hash}");
    for tr in trackers {
        let trimmed = tr.trim();
        if !trimmed.is_empty() {
            let encoded: String =
                url::form_urlencoded::byte_serialize(trimmed.as_bytes()).collect();
            uri.push_str("&tr=");
            uri.push_str(&encoded);
        }
    }
    uri
}

fn parse_file_map_from_torrent_bytes(bytes: &[u8]) -> Vec<MappedTorrentFile> {
    let buf = Bytes::copy_from_slice(bytes);
    let Ok(parsed) = torrent_from_bytes(&buf) else {
        return Vec::new();
    };
    let owned = parsed.clone_to_owned(Some(&buf));
    let Ok(info) = owned.info.data.validate() else {
        return Vec::new();
    };

    let mut files: Vec<(usize, String, i64)> = info
        .iter_file_details()
        .enumerate()
        .filter(|(_, fd)| !fd.attrs().padding)
        .map(|(rqbit_id, fd)| {
            let path = fd.filename.to_string().replace('\\', "/");
            (rqbit_id, path, fd.len.min(i64::MAX as u64) as i64)
        })
        .collect();
    files.sort_by(|a, b| compare_torrent_paths(&a.1, &b.1));
    files
        .into_iter()
        .enumerate()
        .map(|(idx, (rqbit_id, path, length))| MappedTorrentFile {
            ts_id: (idx + 1) as i32,
            rqbit_id,
            path,
            length,
        })
        .collect()
}

/// Natural path comparator matching Go TorrServer's `utils.CompareStrings` (`FileStats` ordering).
fn compare_torrent_paths(first: &str, second: &str) -> std::cmp::Ordering {
    let a = first.as_bytes();
    let b = second.as_bytes();
    let common = a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count();
    let mut prefix_len = common;
    while prefix_len > 0 && a[prefix_len - 1].is_ascii_digit() {
        prefix_len -= 1;
    }
    while prefix_len > 0
        && (!first.is_char_boundary(prefix_len) || !second.is_char_boundary(prefix_len))
    {
        prefix_len -= 1;
    }
    let rem_a = &first[prefix_len..];
    let rem_b = &second[prefix_len..];

    let num_len_a = rem_a.bytes().take_while(|c| c.is_ascii_digit()).count();
    let num_len_b = rem_b.bytes().take_while(|c| c.is_ascii_digit()).count();

    match (num_len_a > 0, num_len_b > 0) {
        (true, true) => {
            let dig_a = rem_a[..num_len_a].trim_start_matches('0');
            let dig_b = rem_b[..num_len_b].trim_start_matches('0');
            dig_a
                .len()
                .cmp(&dig_b.len())
                .then_with(|| dig_a.cmp(dig_b))
                .then_with(|| rem_a.cmp(rem_b))
        }
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => rem_a.cmp(rem_b),
    }
}

fn positive_kib_to_bps(kib_per_sec: i32) -> Option<NonZeroU32> {
    if kib_per_sec <= 0 {
        return None;
    }
    let bps = (kib_per_sec as u64)
        .saturating_mul(1024)
        .min(u32::MAX as u64) as u32;
    NonZeroU32::new(bps)
}

fn parse_tracker_list(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Ok(url) = url::Url::parse(trimmed) else {
            continue;
        };
        if !matches!(url.scheme(), "http" | "https" | "udp") {
            continue;
        }
        let s = trimmed.to_owned();
        if seen.insert(s.clone()) {
            out.push(s);
        }
    }
    out
}

/// Resolves effective tracker list under Go `RetrackersMode` (`0`=None, `1`=Add, `2`=Remove, `3`=Replace).
pub fn resolve_effective_trackers(
    mode: i32,
    torrent_trackers: &[String],
    extra_trackers: &[String],
) -> Vec<String> {
    let dedup = |items: &[String]| {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for t in items {
            let trimmed = t.trim();
            if trimmed.is_empty() {
                continue;
            }
            let own = trimmed.to_owned();
            if seen.insert(own.clone()) {
                out.push(own);
            }
        }
        out
    };
    match mode {
        0 => dedup(torrent_trackers),
        2 => Vec::new(),
        3 => dedup(extra_trackers),
        _ => {
            let mut combined = torrent_trackers.to_vec();
            combined.extend_from_slice(extra_trackers);
            dedup(&combined)
        }
    }
}

fn strip_trackers_from_torrent_bytes(bytes: &Bytes) -> Option<Bytes> {
    let parsed = torrent_from_bytes(bytes).ok()?;
    let info_raw = parsed.info.raw_bytes.0;
    let mut wrapped = Vec::with_capacity(info_raw.len() + 8);
    wrapped.extend_from_slice(b"d4:info");
    wrapped.extend_from_slice(info_raw);
    wrapped.push(b'e');
    let out = Bytes::from(wrapped);
    if torrent_from_bytes(&out).is_ok() {
        Some(out)
    } else {
        None
    }
}

fn strip_magnet_trackers(url: &str, hash: Option<&str>) -> String {
    let Ok(parsed) = url::Url::parse(url) else {
        return hash
            .map(|h| format!("magnet:?xt=urn:btih:{h}"))
            .unwrap_or_else(|| url.to_owned());
    };
    let mut parts = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k == "tr" {
            continue;
        }
        if k == "xt" {
            parts.push(format!("xt={v}"));
        } else {
            let encoded: String = url::form_urlencoded::byte_serialize(v.as_bytes()).collect();
            let key_enc: String = url::form_urlencoded::byte_serialize(k.as_bytes()).collect();
            parts.push(format!("{key_enc}={encoded}"));
        }
    }
    if parts.is_empty() {
        hash.map(|h| format!("magnet:?xt=urn:btih:{h}"))
            .unwrap_or_else(|| url.to_owned())
    } else {
        format!("magnet:?{}", parts.join("&"))
    }
}

#[derive(Clone)]
struct WakeMetaSnapshot {
    info_len: usize,
    size: i64,
    title: String,
    name: String,
}

impl WakeMetaSnapshot {
    fn from_entry(entry: &ManagedEntry) -> Self {
        Self {
            info_len: entry.info_bytes.len(),
            size: entry.size,
            title: entry.title.clone(),
            name: entry.name.clone(),
        }
    }
}

fn wake_meta_changed(before: &WakeMetaSnapshot, after: &WakeMetaSnapshot) -> bool {
    before.info_len != after.info_len
        || before.size != after.size
        || before.title != after.title
        || before.name != after.name
}

struct PreloadSegmentCtx<'a> {
    key: &'a str,
    rqbit_id: usize,
    all_ranges: &'a [(u64, u64)],
    preload_atomic: &'a Arc<AtomicI64>,
    stall_timeout: Duration,
}

pub(crate) fn resolve_save_root(config: &AppConfig, sets: &BTSets) -> Option<PathBuf> {
    let trimmed = sets.torrents_save_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = Path::new(trimmed);
    if config.embedded_android && path.is_relative() {
        Some(config.data_dir.join(path))
    } else {
        Some(path.to_path_buf())
    }
}

fn resolve_default_output_dir(config: &AppConfig, sets: &BTSets) -> PathBuf {
    if sets.use_disk
        && let Some(root) = resolve_save_root(config, sets)
    {
        root
    } else {
        config.data_dir.join(".session-scratch")
    }
}

async fn validate_torrents_save_path(config: &AppConfig, sets: &BTSets) -> anyhow::Result<()> {
    let Some(dir) = resolve_save_root(config, sets) else {
        bail!("TorrentsSavePath must not be empty when UseDisk is enabled");
    };
    tokio::fs::create_dir_all(&dir)
        .await
        .with_context(|| format!("failed to create TorrentsSavePath {}", dir.display()))?;
    let probe = dir.join(".torrserver-write-probe");
    tokio::fs::write(&probe, b"ok")
        .await
        .with_context(|| format!("TorrentsSavePath {} is not writable", dir.display()))?;
    let _ = tokio::fs::remove_file(&probe).await;
    Ok(())
}

fn disk_torrent_dir(config: &AppConfig, sets: &BTSets, hash: &str) -> Option<PathBuf> {
    if !is_hex_hash(hash) {
        return None;
    }
    resolve_save_root(config, sets).map(|root| root.join(hash.to_ascii_lowercase()))
}

fn decode_base62(input: &str) -> anyhow::Result<Vec<u8>> {
    let mut out = vec![0u8];
    for b in input.bytes() {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u32,
            b'A'..=b'Z' => (b - b'A' + 10) as u32,
            b'a'..=b'z' => (b - b'a' + 36) as u32,
            _ => bail!("invalid base62 character in torrs:// link"),
        };
        let mut carry = digit;
        for byte in out.iter_mut().rev() {
            let val = (*byte as u32) * 62 + carry;
            *byte = (val & 0xff) as u8;
            carry = val >> 8;
        }
        while carry > 0 {
            out.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    let first_nz = out
        .iter()
        .position(|&b| b != 0)
        .unwrap_or(out.len().saturating_sub(1));
    Ok(out.split_off(first_nz))
}

fn decode_torrshash(raw: &str) -> anyhow::Result<ParsedLink> {
    const MAX_TORRSHASH_TOKEN_LEN: usize = 16 * 1024;
    const MAX_TORRSHASH_INFLATED_LEN: usize = 64 * 1024;

    let trimmed = raw.trim();
    let rest = if trimmed
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("torrs://"))
    {
        trimmed[8..].trim()
    } else {
        bail!("not a torrs:// link");
    };
    if rest.is_empty() {
        bail!("torrs:// token is empty");
    }
    if rest.len() > MAX_TORRSHASH_TOKEN_LEN {
        bail!("torrs:// token exceeds maximum length");
    }
    let compressed = decode_base62(rest)?;
    let data = miniz_oxide::inflate::decompress_to_vec_zlib_with_limit(
        &compressed,
        MAX_TORRSHASH_INFLATED_LEN,
    )
    .map_err(|err| anyhow::anyhow!("failed to inflate torrs:// payload: {err:?}"))?;

    if data.len() < 20 {
        bail!("torrs:// payload too short for infohash");
    }
    let hash = hex::encode(&data[..20]);
    let mut pos = 20usize;
    let mut display_name: Option<String> = None;
    let mut poster: Option<String> = None;
    let mut category: Option<String> = None;
    let mut trackers: Vec<String> = Vec::new();
    let mut seen_trackers = HashMap::<String, ()>::new();

    while pos < data.len() {
        let tag = data[pos];
        pos += 1;
        if tag == 4 {
            // TagSize: i64 little-endian
            if pos + 8 > data.len() {
                bail!("truncated torrs:// TagSize field");
            }
            pos += 8;
            continue;
        }
        if pos + 2 > data.len() {
            bail!("truncated torrs:// TLV length");
        }
        let len = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if pos + len > data.len() {
            bail!("truncated torrs:// TLV value");
        }
        let s = String::from_utf8_lossy(&data[pos..pos + len]).into_owned();
        pos += len;
        match tag {
            0 if display_name.is_none() && !s.is_empty() => {
                display_name = Some(s);
            }
            1 if poster.is_none() && !s.is_empty() => {
                poster = Some(s);
            }
            2 if !s.is_empty() && seen_trackers.insert(s.clone(), ()).is_none() => {
                trackers.push(s);
            }
            3 if category.is_none() && !s.is_empty() => {
                category = Some(s);
            }
            _ => {}
        }
    }

    let normalized_url = build_magnet_uri(&hash, &trackers);
    Ok(ParsedLink {
        hash: Some(hash),
        normalized_url,
        display_name,
        poster,
        category,
        trackers,
    })
}

/// Parses a bare 40-char infohash, `torrs://` link, `magnet:` URI, or HTTP(S) URL into normalized fields.
pub fn parse_link(raw: &str) -> anyhow::Result<ParsedLink> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("torrent link is empty");
    }

    if trimmed
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("torrs://"))
    {
        return decode_torrshash(trimmed);
    }

    if is_hex_hash(trimmed) {
        let lower = trimmed.to_ascii_lowercase();
        return Ok(ParsedLink {
            hash: Some(lower.clone()),
            normalized_url: format!("magnet:?xt=urn:btih:{lower}"),
            display_name: None,
            poster: None,
            category: None,
            trackers: Vec::new(),
        });
    }

    if trimmed.to_ascii_lowercase().starts_with("magnet:?") {
        let parsed = url::Url::parse(trimmed).context("invalid magnet URI")?;
        let mut hash: Option<String> = None;
        let mut display_name: Option<String> = None;
        let mut trackers = Vec::new();
        let mut seen_trackers = HashMap::<String, ()>::new();

        for (k, v) in parsed.query_pairs() {
            match k.as_ref() {
                "xt" => {
                    if let Some(rest) = v
                        .strip_prefix("urn:btih:")
                        .or_else(|| v.strip_prefix("URN:BTIH:"))
                    {
                        if is_hex_hash(rest) {
                            hash = Some(rest.to_ascii_lowercase());
                        } else if rest.len() == 32
                            && let Some(bytes) = decode_base32_20(rest)
                        {
                            hash = Some(hex::encode(bytes));
                        }
                    }
                }
                "dn" if !v.is_empty() => {
                    display_name = Some(v.into_owned());
                }
                "tr" if !v.is_empty() => {
                    let tr = v.into_owned();
                    if seen_trackers.insert(tr.clone(), ()).is_none() {
                        trackers.push(tr);
                    }
                }
                _ => {}
            }
        }

        if hash.is_none() {
            bail!("magnet URI missing valid btih infohash");
        }
        return Ok(ParsedLink {
            hash,
            normalized_url: trimmed.to_owned(),
            display_name,
            poster: None,
            category: None,
            trackers,
        });
    }

    Ok(ParsedLink {
        hash: None,
        normalized_url: trimmed.to_owned(),
        display_name: None,
        poster: None,
        category: None,
        trackers: Vec::new(),
    })
}

pub fn parse_id20(hash: &str) -> anyhow::Result<Id20> {
    let trimmed = hash.trim();
    if !is_hex_hash(trimmed) {
        bail!("invalid 40-char hex infohash: {trimmed}");
    }
    let bytes = hex::decode(trimmed)?;
    let arr: [u8; 20] = bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("infohash length != 20"))?;
    Ok(Id20::new(arr))
}

fn is_hex_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn decode_base32_20(input: &str) -> Option<[u8; 20]> {
    if input.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    let mut bit_buf: u32 = 0;
    let mut bits: u8 = 0;
    let mut out_idx = 0usize;

    for b in input.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a',
            b'2'..=b'7' => 26 + (b - b'2'),
            _ => return None,
        };
        bit_buf = (bit_buf << 5) | val as u32;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out[out_idx] = ((bit_buf >> bits) & 0xFF) as u8;
            out_idx += 1;
            bit_buf &= (1u32 << bits) - 1;
        }
    }
    (out_idx == 20).then_some(out)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn build_minimal_single_file_torrent(name: &str, payload: &[u8]) -> (Bytes, String) {
        use sha1::{Digest, Sha1};

        let piece_len = 16 * 1024usize;
        let pieces_sha1 = {
            let mut hashes = Vec::new();
            for chunk in payload.chunks(piece_len) {
                hashes.extend_from_slice(&Sha1::digest(chunk));
            }
            hashes
        };

        // Bencode: d4:infod6:lengthi<L>e4:name<N>:<name>12:piece lengthi<P>e6:pieces<H>:<hashes>ee
        let mut info = Vec::new();
        info.extend_from_slice(b"d");
        info.extend_from_slice(format!("6:lengthi{}e", payload.len()).as_bytes());
        info.extend_from_slice(format!("4:name{}:{}", name.len(), name).as_bytes());
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        info.extend_from_slice(b"e");

        let info_hash = hex::encode(Sha1::digest(&info));

        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.extend_from_slice(b"e");
        (Bytes::from(torrent), info_hash)
    }

    #[test]
    fn parses_bare_hash_magnet_and_base32_links() {
        let bare = "08ADA5A7A6183AAE1E09D831DF6748D566095A10";
        let p = parse_link(bare).expect("bare");
        assert_eq!(
            p.hash.as_deref(),
            Some("08ada5a7a6183aae1e09d831df6748d566095a10")
        );
        assert!(p.normalized_url.starts_with("magnet:?xt=urn:btih:"));

        let mag = "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel&tr=http%3A%2F%2Fexample.com%2Fann";
        let pm = parse_link(mag).expect("magnet");
        assert_eq!(pm.display_name.as_deref(), Some("Sintel"));
        assert_eq!(pm.trackers, vec!["http://example.com/ann"]);

        // Base32 Sintel hash
        let b32 = "magnet:?xt=urn:btih:BCW2LJ5GDA5K4HQJ3AY56Z2I2VTASWQQ";
        let pb = parse_link(b32).expect("base32");
        assert_eq!(
            pb.hash.as_deref(),
            Some("08ada5a7a6183aae1e09d831df6748d566095a10")
        );
    }

    #[tokio::test]
    async fn engine_adds_bytes_persists_db_exports_cache_and_reconfigures() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets = db.load_btsets().expect("sets");
        let sets_lock = Arc::new(RwLock::new(sets));
        let engine = TorrEngine::new_isolated_for_tests(cfg.clone(), db.clone(), sets_lock.clone())
            .expect("engine");

        let (torrent_bytes, expected_hash) =
            build_minimal_single_file_torrent("sample.mkv", &vec![0xCDu8; 32 * 1024]);

        let status = engine
            .add_torrent_bytes(torrent_bytes, "Sample Movie", "", "movie", "", true)
            .await
            .expect("add bytes");

        assert_eq!(status.hash, expected_hash);
        assert_eq!(status.title, "Sample Movie");
        assert_eq!(status.torrent_size, 32 * 1024);
        assert_eq!(status.file_stats.len(), 1);
        assert_eq!(status.file_stats[0].id, 1);
        assert_eq!(status.file_stats[0].path, "sample.mkv");

        // Persisted in redb
        let stored = db
            .get_torrent(&expected_hash)
            .expect("get")
            .expect("present");
        assert!(!stored.info_bytes.is_empty());

        // Cache state telemetry available
        let cache = engine
            .cache_state(&expected_hash)
            .expect("torrent exists")
            .expect("ram cache allocated");
        assert_eq!(cache.hash, expected_hash);
        assert_eq!(cache.pieces_count, 2);

        // Reconfigure updates CacheSize live
        let mut updated = sets_lock.read().clone();
        updated.cache_size = 16 * 1024 * 1024;
        engine.reconfigure(&updated).await.expect("reconfigure");
        let cache2 = engine
            .cache_state(&expected_hash)
            .expect("exists")
            .expect("cache");
        assert_eq!(cache2.capacity, 16 * 1024 * 1024);

        // Drop reverts saved torrent back to TorrentInDB and clears RAM buffers
        assert!(engine.drop_torrent(&expected_hash).await.expect("drop"));
        let after_drop = engine.get_status(&expected_hash).expect("still in list");
        assert_eq!(after_drop.stat, TorrentStat::TorrentInDB);

        // Remove deletes everywhere
        assert!(engine.remove_torrent(&expected_hash).await.expect("remove"));
        assert!(engine.get_status(&expected_hash).is_none());
        assert!(db.get_torrent(&expected_hash).expect("db").is_none());

        engine.stop().await;
    }

    #[tokio::test]
    async fn restarts_engine_from_non_empty_redb_without_buffer_panic() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });

        let (torrent_bytes, expected_hash) =
            build_minimal_single_file_torrent("restart_test.mkv", &vec![0x11u8; 32 * 1024]);

        {
            let db = TorrDb::open(dir.path(), false).expect("db1");
            let sets = Arc::new(RwLock::new(db.load_btsets().expect("sets1")));
            let engine =
                TorrEngine::new_isolated_for_tests(Arc::clone(&cfg), db, sets).expect("engine1");
            let st = engine
                .add_torrent_bytes(torrent_bytes, "Restart Movie", "", "movie", "", true)
                .await
                .expect("add");
            assert_eq!(st.hash, expected_hash);
            engine.stop().await;
        }

        // Simulate server restart loading persisted info_bytes from redb
        let db2 = TorrDb::open(dir.path(), false).expect("db2");
        let sets2 = Arc::new(RwLock::new(db2.load_btsets().expect("sets2")));
        let engine2 = TorrEngine::new_isolated_for_tests(cfg, db2, sets2).expect("engine2");
        let restored = engine2.get_status(&expected_hash).expect("restored");
        assert_eq!(restored.stat, TorrentStat::TorrentInDB);
        assert_eq!(restored.file_stats.len(), 1);
        assert_eq!(restored.file_stats[0].path, "restart_test.mkv");
        engine2.stop().await;
    }

    #[tokio::test]
    async fn engine_metadata_save_wipe_stat_and_link_helpers() {
        // parse_link & parse_id20 edge cases
        assert!(parse_link("   ").is_err());
        assert!(parse_link("magnet:?xt=urn:btih:invalid").is_err());
        assert!(parse_id20("short").is_err());
        let http_link = parse_link("https://example.com/file.torrent").expect("http");
        assert!(http_link.hash.is_none());
        assert_eq!(http_link.normalized_url, "https://example.com/file.torrent");

        let trackers =
            parse_tracker_list("udp://t1.example:6969/announce\nnot-a-url\nhttp://t2.example/ann");
        assert_eq!(trackers.len(), 2);

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db.clone(), sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("helpers_test.mkv", &vec![0x55u8; 32 * 1024]);
        let _ = engine
            .add_torrent_bytes(torrent_bytes, "Initial", "", "other", "", false)
            .await
            .expect("add unsaved");
        assert!(engine.list_db_records().is_empty());

        // set_torrent updates metadata; save_torrent_to_db persists
        let updated = engine
            .set_torrent(
                &hash,
                "Updated Title",
                "https://img/p.jpg",
                "tv",
                "{\"k\":1}",
            )
            .expect("set")
            .expect("found");
        assert_eq!(updated.title, "Updated Title");
        assert_eq!(updated.poster, "https://img/p.jpg");
        assert_eq!(updated.category, "tv");
        assert!(engine.save_torrent_to_db(&hash).expect("save"));
        assert_eq!(engine.list_db_records().len(), 1);

        // track_stream & stat_text
        {
            let _guard = engine.track_stream();
            assert_eq!(engine.active_streams(), 1);
            let txt = engine.stat_text();
            assert!(txt.contains("active_streams=1"));
            assert!(txt.contains(&hash));
        }
        assert_eq!(engine.active_streams(), 0);

        // wait_for_info & resolve_file_metadata
        let waited = engine
            .wait_for_info(&hash, Duration::from_secs(2))
            .await
            .expect("wait");
        assert_eq!(waited.hash, hash);
        let mapped = engine
            .resolve_file_metadata(&hash, 1)
            .await
            .expect("resolve meta");
        assert_eq!(mapped.0.ts_id, 1);

        // wipe_all removes everything cleanly
        engine.wipe_all().await.expect("wipe");
        assert!(engine.list_torrents().is_empty());
        assert!(db.get_torrent(&hash).expect("db").is_none());
        engine.stop().await;
    }

    #[tokio::test]
    async fn torrent_addr_binds_and_falls_back_on_addr_in_use() {
        let blocker = std::net::TcpListener::bind("127.0.0.1:0").expect("bind blocker");
        let blocked_port = blocker.local_addr().expect("blocker addr").port();

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: Some(format!("127.0.0.1:{blocked_port}")),
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let sess = engine
            .ensure_session()
            .await
            .expect("should fall back to ephemeral port when configured port is in use");
        let bound_port = sess.listen_addr().expect("listen addr").port();
        assert_ne!(bound_port, 0);
        assert_ne!(bound_port, blocked_port);
        engine.stop().await;
        drop(blocker);

        let dir2 = tempdir().expect("tempdir2");
        let free_probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe");
        let free_port = free_probe.local_addr().expect("probe addr").port();
        drop(free_probe);

        let cfg2 = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir2.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: Some(format!("127.0.0.1:{free_port}")),
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db2 = TorrDb::open(dir2.path(), false).expect("db2");
        let sets_lock2 = Arc::new(RwLock::new(db2.load_btsets().expect("sets2")));
        let engine2 = TorrEngine::new_isolated_for_tests(cfg2, db2, sets_lock2).expect("engine2");
        let sess2 = engine2
            .ensure_session()
            .await
            .expect("bind explicit free port");
        assert_eq!(sess2.listen_addr().map(|a| a.port()), Some(free_port));
        engine2.stop().await;
    }

    #[tokio::test]
    async fn use_disk_add_torrent_bytes_writes_to_hash_dir_and_drops_cleanly() {
        let dir = tempdir().expect("tempdir");
        let save_dir = dir.path().join("disk_cache");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.use_disk = true;
        sets.remove_cache_on_drop = true;
        sets.torrents_save_path = save_dir.to_string_lossy().into_owned();
        db.save_btsets(&sets).expect("save btsets");
        let sets_lock = Arc::new(RwLock::new(sets));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("disk_folder_test.mkv", &vec![0x77u8; 32 * 1024]);
        let _ = engine
            .add_torrent_bytes(torrent_bytes, "Disk Test", "", "", "", true)
            .await
            .expect("add bytes");

        let hash_dir = save_dir.join(&hash);
        assert!(
            hash_dir.exists(),
            "expected per-hash dir {}",
            hash_dir.display()
        );
        assert!(!save_dir.join("disk_folder_test.mkv").exists());

        assert!(engine.drop_torrent(&hash).await.expect("drop"));
        assert!(
            !hash_dir.exists(),
            "expected per-hash dir {} removed on drop",
            hash_dir.display()
        );
        engine.stop().await;
    }

    #[tokio::test]
    async fn preload_smaller_than_target_transitions_to_working() {
        let payload = vec![0x42u8; 32 * 1024];
        let (torrent_bytes, hash) = build_minimal_single_file_torrent("tiny_preload.mkv", &payload);

        let seeder_dir = tempdir().expect("seeder_dir");
        std::fs::write(seeder_dir.path().join("tiny_preload.mkv"), &payload)
            .expect("write payload");
        let seeder = librqbit::Session::new_with_opts(
            seeder_dir.path().to_path_buf(),
            librqbit::SessionOptions {
                dht: None,
                disable_trackers: true,
                fastresume: false,
                persistence: None,
                listen: Some(ListenerOptions {
                    mode: ListenerMode::TcpOnly,
                    listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                    enable_upnp_port_forwarding: false,
                    ipv4_only: true,
                    ..Default::default()
                }),
                connect: Some(ConnectionOptions {
                    enable_tcp: true,
                    proxy_url: None,
                    peer_opts: None,
                }),
                default_storage_factory: Some(FilesystemStorageFactory::default().boxed()),
                disable_local_service_discovery: true,
                ipv4_only: true,
                ..Default::default()
            },
        )
        .await
        .expect("seeder");

        let seeder_handle = seeder
            .add_torrent(
                AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .expect("add seeder")
            .into_handle()
            .expect("seeder handle");
        let t_test = std::time::Instant::now();
        seeder_handle
            .wait_until_completed()
            .await
            .expect("seeder done");
        let seeder_addr = seeder.listen_addr().expect("seeder addr");
        eprintln!("PRELOAD_DBG seeder ready at {:?}", t_test.elapsed());

        let dir = tempdir().expect("client_dir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.cache_size = 64 * 1024 * 1024;
        sets.preload_cache = 25; // target_bytes = 16 MiB >> 32 KiB file length
        db.save_btsets(&sets).expect("save btsets");
        let sets_lock = Arc::new(RwLock::new(sets));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let _ = engine
            .add_torrent_bytes_with_peers(torrent_bytes, "Tiny", false, vec![seeder_addr])
            .await
            .expect("add client");

        engine.preload(&hash, 1);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let final_status = loop {
            let st = engine.get_status(&hash).expect("status");
            if st.preload_size == payload.len() as i64
                && st.preloaded_bytes == payload.len() as i64
                && st.stat == TorrentStat::TorrentWorking
            {
                break st;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for preload completion: stat={:?} preloaded={}/{}",
                st.stat,
                st.preloaded_bytes,
                st.preload_size
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert_eq!(final_status.preloaded_bytes, payload.len() as i64);
        assert_eq!(final_status.preload_size, payload.len() as i64);
        assert_eq!(final_status.stat, TorrentStat::TorrentWorking);

        engine.stop().await;
        seeder.stop().await;
    }

    #[test]
    fn multifile_ts_id_ordering_matches_go_natural_sort() {
        assert_eq!(
            compare_torrent_paths("Show/Ep2.mkv", "Show/Ep10.mkv"),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_torrent_paths("Сезон 1/Серия 2.mkv", "Сезон 1/Серия 10.mkv"),
            std::cmp::Ordering::Less
        );

        let rt = tokio::runtime::Runtime::new().expect("rt");
        rt.block_on(async {
            let src_dir = tempdir().expect("src_dir");
            let root = src_dir.path().join("Series");
            std::fs::create_dir_all(&root).expect("mkdir");
            std::fs::write(root.join("ep10.mkv"), vec![1u8; 64]).expect("ep10");
            std::fs::write(root.join("ep2.mkv"), vec![2u8; 64]).expect("ep2");
            std::fs::write(root.join("ep1.mkv"), vec![3u8; 64]).expect("ep1");

            let spawner = librqbit::spawn_utils::BlockingSpawner::new(2);
            let created = librqbit::create_torrent(
                &root,
                librqbit::CreateTorrentOptions {
                    name: Some("Series"),
                    piece_length: Some(32 * 1024),
                    ..Default::default()
                },
                &spawner,
            )
            .await
            .expect("create_torrent");
            let bytes = created.as_bytes().expect("as_bytes").to_vec();
            let file_map = parse_file_map_from_torrent_bytes(&bytes);
            assert_eq!(file_map.len(), 3);
            let names: Vec<(i32, &str)> = file_map
                .iter()
                .map(|f| (f.ts_id, f.path.as_str()))
                .collect();
            assert_eq!(names[0].0, 1);
            assert!(names[0].1.ends_with("ep1.mkv"), "got {names:?}");
            assert_eq!(names[1].0, 2);
            assert!(names[1].1.ends_with("ep2.mkv"), "got {names:?}");
            assert_eq!(names[2].0, 3);
            assert!(names[2].1.ends_with("ep10.mkv"), "got {names:?}");
        });
    }

    #[tokio::test]
    async fn wake_vs_drop_and_remove_race_leaves_zero_orphaned_handles() {
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("sample.bin", &vec![0xABu8; 64 * 1024]);

        let dir = tempdir().expect("engine_dir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");
        let sess = engine.ensure_session().await.expect("sess");

        for iter in 0..5 {
            let status = engine
                .add_torrent_bytes(torrent_bytes.clone(), "Sample", "", "", "", true)
                .await
                .expect("add");
            assert_eq!(status.hash, hash);
            assert!(engine.drop_torrent(&hash).await.expect("drop to in-db"));

            // Race concurrent wake_torrent against remove_torrent + drop_torrent.
            let e1 = engine.clone();
            let e2 = engine.clone();
            let h1 = hash.clone();
            let h2 = hash.clone();
            let wake_task = tokio::spawn(async move { e1.wake_torrent(&h1).await });
            if iter % 2 == 0 {
                tokio::task::yield_now().await;
            }
            let rem_task = tokio::spawn(async move { e2.remove_torrent(&h2).await });

            let _ = wake_task.await.expect("wake join");
            let _ = rem_task.await.expect("remove join");

            assert!(
                !engine.has_torrent(&hash),
                "iter {iter}: entry still in map"
            );
            let id20 = parse_id20(&hash).expect("id20");
            assert!(
                sess.get(TorrentIdOrHash::Hash(id20)).is_none(),
                "iter {iter}: orphaned handle leaked inside librqbit Session"
            );
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn reconfigure_non_network_keeps_session_and_handles_intact() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("live_keep.mkv", &vec![0x7Au8; 64 * 1024]);

        let st0 = engine
            .add_torrent_bytes(torrent_bytes, "Keep Live", "", "", "", true)
            .await
            .expect("add");
        assert_eq!(st0.stat, TorrentStat::TorrentWorking);
        let gen0 = engine.session_generation();
        let sess0 = engine.ensure_session().await.expect("sess0");

        let mut updated = sets_lock.read().clone();
        updated.cache_size = 24 * 1024 * 1024;
        updated.reader_read_a_head = 80;
        updated.preload_cache = 10;
        engine
            .reconfigure(&updated)
            .await
            .expect("live reconfigure");

        assert_eq!(engine.session_generation(), gen0);
        let sess1 = engine.ensure_session().await.expect("sess1");
        assert!(Arc::ptr_eq(&sess0, &sess1));
        assert_eq!(
            engine.get_status(&hash).expect("status").stat,
            TorrentStat::TorrentWorking
        );

        engine.stop().await;
    }

    #[tokio::test]
    async fn reconfigure_network_hot_restarts_session_preserving_catalog_and_re_wakes() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("hot_restart.mkv", &vec![0x55u8; 64 * 1024]);

        engine
            .add_torrent_bytes(torrent_bytes, "Hot Restart", "", "", "", true)
            .await
            .expect("add");
        let gen0 = engine.session_generation();
        let sess0 = engine.ensure_session().await.expect("sess0");

        let mut net_sets = sets_lock.read().clone();
        net_sets.connections_limit += 5;
        net_sets.disable_dht = !net_sets.disable_dht;
        engine
            .reconfigure(&net_sets)
            .await
            .expect("network reconfigure");

        assert_eq!(engine.session_generation(), gen0 + 1);
        let sess1 = engine.ensure_session().await.expect("sess1");
        assert!(!Arc::ptr_eq(&sess0, &sess1));
        assert!(engine.has_torrent(&hash));
        assert_eq!(
            engine.get_status(&hash).expect("catalog preserved").stat,
            TorrentStat::TorrentInDB
        );

        // Transparently re-wakes into the newly rebuilt session.
        let woken = engine.wake_torrent(&hash).await.expect("re-wake");
        assert_eq!(woken.stat, TorrentStat::TorrentWorking);
        let id20 = parse_id20(&hash).expect("id20");
        let new_h = sess1.get(TorrentIdOrHash::Hash(id20)).expect("in sess1");
        let attached = engine
            .inner
            .torrents
            .get(&hash)
            .and_then(|e| e.read().handle.clone())
            .expect("attached handle");
        assert!(Arc::ptr_eq(&attached, &new_h));
        if let Some(old_h) = sess0.get(TorrentIdOrHash::Hash(id20)) {
            assert!(!Arc::ptr_eq(&attached, &old_h));
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn reconfigure_network_rebinds_same_nonzero_listen_port() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
        let port = probe.local_addr().expect("local_addr").port();
        drop(probe);

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut init_sets = db.load_btsets().expect("sets");
        init_sets.peers_listen_port = port as i32;
        init_sets.disable_dht = true;
        init_sets.disable_upnp = true;
        init_sets.enable_lpd = false;
        let sets_lock = Arc::new(RwLock::new(init_sets.clone()));
        let engine = TorrEngine::new(cfg, db, sets_lock).expect("engine");

        let _ = engine.ensure_session().await.expect("initial session");
        assert_eq!(engine.network_status().listen_port, Some(port));
        let gen0 = engine.session_generation();

        // Toggle DisableDHT while preserving the exact same non-zero PeersListenPort.
        init_sets.disable_dht = false;
        engine
            .reconfigure(&init_sets)
            .await
            .expect("hot restart same port");

        assert_eq!(engine.session_generation(), gen0 + 1);
        assert_eq!(engine.network_status().listen_port, Some(port));

        engine.stop().await;
    }

    #[tokio::test]
    async fn wake_torrent_racing_hot_restart_never_attaches_stopped_session_handle() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("wake_race.mkv", &vec![0x3Cu8; 64 * 1024]);
        let id20 = parse_id20(&hash).expect("id20");

        engine
            .add_torrent_bytes(torrent_bytes, "Wake Race", "", "", "", true)
            .await
            .expect("add");

        for iter in 0..5 {
            assert!(engine.drop_torrent(&hash).await.expect("drop to db"));
            let old_sess = engine.ensure_session().await.expect("old_sess");

            let mut next_sets = sets_lock.read().clone();
            next_sets.connections_limit += 1;

            let e_wake = engine.clone();
            let e_reconf = engine.clone();
            let h_wake = hash.clone();

            let wake_fut = tokio::spawn(async move { e_wake.wake_torrent(&h_wake).await });
            if iter % 2 == 0 {
                tokio::task::yield_now().await;
            }
            let reconf_fut = tokio::spawn(async move { e_reconf.reconfigure(&next_sets).await });

            let _ = wake_fut.await.expect("wake join");
            reconf_fut.await.expect("reconf join").expect("reconf ok");

            // If ManagedEntry currently holds a handle, it MUST belong strictly to the active
            // new session and never to the stopped session.
            let current_sess = engine.ensure_session().await.expect("current_sess");
            assert!(!Arc::ptr_eq(&old_sess, &current_sess));
            let attached_opt = engine
                .inner
                .torrents
                .get(&hash)
                .and_then(|e| e.read().handle.clone());
            if let Some(attached) = attached_opt {
                let cur_h = current_sess
                    .get(TorrentIdOrHash::Hash(id20))
                    .expect("attached handle must exist in active current_sess");
                assert!(
                    Arc::ptr_eq(&attached, &cur_h),
                    "iter {iter}: attached handle does not belong to current_sess"
                );
                if let Some(old_h) = old_sess.get(TorrentIdOrHash::Hash(id20)) {
                    assert!(
                        !Arc::ptr_eq(&attached, &old_h),
                        "iter {iter}: attached handle still points to stopped old_sess"
                    );
                }
            }
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn remove_torrent_and_disk_dir_rejects_traversal_and_absolute_paths() {
        let dir = tempdir().expect("tempdir");
        let save_root = dir.path().join("cache");
        let sibling_dir = dir.path().join("important");
        std::fs::create_dir_all(&save_root).expect("mkdir save_root");
        std::fs::create_dir_all(&sibling_dir).expect("mkdir sibling");
        let sibling_marker = sibling_dir.join("keep.txt");
        std::fs::write(&sibling_marker, b"keep").expect("write marker");

        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.use_disk = true;
        sets.torrents_save_path = save_root.to_string_lossy().into_owned();
        let sets_lock = Arc::new(RwLock::new(sets.clone()));
        let engine =
            TorrEngine::new_isolated_for_tests(Arc::clone(&cfg), db, sets_lock).expect("engine");

        assert!(disk_torrent_dir(&cfg, &sets, "../important").is_none());
        assert!(disk_torrent_dir(&cfg, &sets, "..\\important").is_none());
        assert!(disk_torrent_dir(&cfg, &sets, "/etc/passwd").is_none());
        assert!(disk_torrent_dir(&cfg, &sets, "0123456789abcdef").is_none());

        let valid_hash = "0123456789abcdef0123456789abcdef01234567";
        let expected = disk_torrent_dir(&cfg, &sets, valid_hash).expect("valid hash dir");
        assert_eq!(expected, save_root.join(valid_hash));

        assert!(!engine.remove_torrent("../important").await.expect("ok"));
        assert!(
            !engine
                .remove_torrent(&sibling_dir.to_string_lossy())
                .await
                .expect("ok")
        );
        assert!(sibling_marker.exists(), "sibling dir must never be touched");
    }

    #[tokio::test]
    async fn use_disk_active_stream_guard_survives_hot_restart() {
        let dir = tempdir().expect("tempdir");
        let save_root = dir.path().join("disk_cache");
        std::fs::create_dir_all(&save_root).expect("mkdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.use_disk = true;
        sets.torrents_save_path = save_root.to_string_lossy().into_owned();
        let sets_lock = Arc::new(RwLock::new(sets.clone()));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("stream.mkv", &vec![0x5Au8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Stream", "", "", "", true)
            .await
            .expect("add");
        let _guard = engine.track_stream_for(&hash);
        assert_eq!(engine.inner.active_streams.load(Ordering::Acquire), 1);

        // Hot-restarting session detaches handles, while active stream guard remains live across restart.
        sets.connections_limit += 2;
        engine.reconfigure(&sets).await.expect("reconfigure");
        assert_eq!(engine.inner.active_streams.load(Ordering::Acquire), 1);

        drop(_guard);
        assert_eq!(engine.inner.active_streams.load(Ordering::Acquire), 0);
        engine.stop().await;
    }

    #[tokio::test]
    async fn disable_upload_and_low_rate_limits_work_without_hanging() {
        use librqbit::limits::{Limits, LimitsConfig};
        let lim = Limits::new(LimitsConfig {
            upload_bps: NonZeroU32::new(5 * 1024),
            download_bps: NonZeroU32::new(5 * 1024),
            disable_upload: true,
        });
        assert!(lim.is_upload_disabled());
        // Must not panic or block forever on 16 KiB CHUNK_SIZE acquire when bps < CHUNK_SIZE.
        let chunk = NonZeroU32::new(16 * 1024).unwrap();
        tokio::time::timeout(Duration::from_secs(2), lim.prepare_for_upload(chunk))
            .await
            .expect("burst quota allows single CHUNK_SIZE without hanging")
            .expect("upload limiter ok");

        let mut sets = BTSets {
            disable_tcp: true,
            disable_utp: true,
            connections_limit: 9999,
            ..Default::default()
        };
        sets.normalize();
        assert!(!sets.disable_tcp);
        assert!(sets.disable_utp);
        assert_eq!(sets.connections_limit, crate::models::MAX_CONNECTIONS_LIMIT);
    }

    #[test]
    fn retrackers_mode_all_variants_and_trackers_list_parsing() {
        let raw_list = "\n# comment\nwss://tracker.openwebtorrent.com\nws://bad.example\nhttp://t1.example/ann\nudp://t2.example:6969/ann\nhttp://t1.example/ann\n";
        let parsed = parse_tracker_list(raw_list);
        assert_eq!(
            parsed,
            vec![
                "http://t1.example/ann".to_owned(),
                "udp://t2.example:6969/ann".to_owned()
            ]
        );

        let own = vec!["http://own.example/ann".to_owned()];
        let extra = vec!["udp://extra.example:6969/ann".to_owned()];

        assert_eq!(resolve_effective_trackers(0, &own, &extra), own);
        assert_eq!(
            resolve_effective_trackers(1, &own, &extra),
            vec![
                "http://own.example/ann".to_owned(),
                "udp://extra.example:6969/ann".to_owned()
            ]
        );
        assert!(resolve_effective_trackers(2, &own, &extra).is_empty());
        assert_eq!(resolve_effective_trackers(3, &own, &extra), extra);

        let stripped = strip_magnet_trackers(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Movie&tr=udp://a:1/ann&tr=http://b/ann",
            None,
        );
        assert!(!stripped.contains("tr="));
        assert!(stripped.contains("xt=urn:btih:0123456789abcdef0123456789abcdef01234567"));
    }

    #[tokio::test]
    async fn active_stream_guard_drop_updates_last_active_for_usedisk() {
        let dir = tempdir().expect("tempdir");
        let save_root = dir.path().join("disk_cache");
        std::fs::create_dir_all(&save_root).expect("mkdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.use_disk = true;
        sets.torrent_disconnect_timeout = 30;
        sets.torrents_save_path = save_root.to_string_lossy().into_owned();
        let sets_lock = Arc::new(RwLock::new(sets.clone()));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("seek_gap.mkv", &vec![0x77u8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Seek Gap", "", "", "", true)
            .await
            .expect("add");

        let guard = engine.track_stream_for(&hash);
        let stale_ts = unix_now() - 3600;
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            entry_arc
                .read()
                .last_active
                .store(stale_ts, Ordering::Release);
        }

        drop(guard);

        let (updated_ts, streams_after) = {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let entry = entry_arc.read();
            (
                entry.last_active.load(Ordering::Acquire),
                entry.active_streams.load(Ordering::Acquire),
            )
        };
        let idle_elapsed = unix_now().saturating_sub(updated_ts);
        assert!(
            updated_ts > stale_ts && idle_elapsed < sets.torrent_disconnect_timeout as i64,
            "drop must refresh last_active so torrent is not immediately idle (updated_ts={updated_ts}, stale={stale_ts})"
        );
        assert_eq!(streams_after, 0);

        engine.stop().await;
    }

    #[tokio::test]
    async fn drop_and_remove_mid_activation_clear_waking_and_unblock_waiters() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("waking_drop.mkv", &vec![0x5Au8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Waking Drop", "", "", "", true)
            .await
            .expect("add");
        assert!(engine.drop_torrent(&hash).await.expect("initial drop"));

        // Simulate in-flight wake holding waking=true; concurrent waiter in wake_torrent must
        // wake immediately when drop_torrent resets waking=false and finishes activation.
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            entry_arc.write().waking = true;
        }
        let e_waiter = engine.clone();
        let h_waiter = hash.clone();
        let waiter = tokio::spawn(async move { e_waiter.wake_torrent(&h_waiter).await });
        tokio::time::sleep(Duration::from_millis(30)).await;

        assert!(engine.drop_torrent(&hash).await.expect("drop mid wake"));
        assert!(
            !engine
                .inner
                .torrents
                .get(&hash)
                .expect("entry")
                .read()
                .waking,
            "drop_torrent must reset entry.waking = false"
        );

        let wake_res = tokio::time::timeout(Duration::from_secs(3), waiter)
            .await
            .expect("waiter must not hang after drop_torrent")
            .expect("waiter join");
        assert!(
            wake_res.is_err(),
            "waiter interrupted by drop_torrent must return Err rather than resurrecting dropped torrent"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(3), engine.wake_torrent(&hash))
                .await
                .expect("subsequent wake after drop must not hang on stale waking")
                .is_ok(),
            "subsequent wake_torrent must succeed cleanly after drop cleared waking"
        );

        // Now simulate in-flight activation + remove_torrent: waiter must exit quickly with Err.
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let mut e = entry_arc.write();
            e.handle = None;
            e.waking = true;
        }
        let e_waiter2 = engine.clone();
        let h_waiter2 = hash.clone();
        let waiter2 = tokio::spawn(async move { e_waiter2.wake_torrent(&h_waiter2).await });
        tokio::time::sleep(Duration::from_millis(30)).await;

        assert!(engine.remove_torrent(&hash).await.expect("remove mid wake"));
        let wake_res2 = tokio::time::timeout(Duration::from_secs(3), waiter2)
            .await
            .expect("waiter must not hang after remove_torrent")
            .expect("waiter2 join");
        assert!(wake_res2.is_err());

        engine.stop().await;
    }

    #[tokio::test]
    async fn hot_restart_unblocks_pending_file_stream_and_clears_ram_caches() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("hot_stream.mkv", &vec![0x11u8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Hot Stream", "", "", "", true)
            .await
            .expect("add");
        assert!(
            engine.get_ram_cache_for_hash(&hash).is_some(),
            "RAM cache must exist before hot restart"
        );

        let (mut stream, _file, _len) = engine
            .open_stream_range(&hash, 1, 0, None)
            .await
            .expect("open stream");

        let read_task = tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buf = [0u8; 32];
            stream.read(&mut buf).await
        });
        tokio::time::sleep(Duration::from_millis(40)).await;

        let mut next_sets = sets_lock.read().clone();
        next_sets.connections_limit += 1;
        engine.reconfigure(&next_sets).await.expect("reconfigure");

        let read_res = tokio::time::timeout(Duration::from_secs(3), read_task)
            .await
            .expect("pending FileStream must unblock on session pause/restart")
            .expect("read task join");
        let err = read_res.expect_err("stream with uncompleted data must return error on pause");
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
        assert!(
            engine.get_ram_cache_for_hash(&hash).is_none(),
            "hot_restart_session must clear stale RAM caches"
        );

        engine.stop().await;
    }

    #[tokio::test]
    async fn orphan_handle_cleanup_preserves_newly_bound_ram_cache() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("m1_cache.mkv", &vec![0x42u8; 64 * 1024]);
        let id20 = parse_id20(&hash).expect("id20");
        engine
            .add_torrent_bytes(torrent_bytes, "M1 Cache", "", "", "", true)
            .await
            .expect("add");
        let old_handle = engine
            .inner
            .torrents
            .get(&hash)
            .expect("entry")
            .read()
            .handle
            .as_ref()
            .expect("old handle")
            .clone();

        // Trigger hot restart + wake so a brand-new ManagedTorrent & TorrRamCache are bound.
        let mut next_sets = sets_lock.read().clone();
        next_sets.connections_limit += 1;
        engine.reconfigure(&next_sets).await.expect("reconfigure");
        engine.wake_torrent(&hash).await.expect("wake new session");

        let new_handle = engine
            .inner
            .torrents
            .get(&hash)
            .expect("entry")
            .read()
            .handle
            .as_ref()
            .expect("new handle")
            .clone();
        let new_cache = engine.get_ram_cache_for_hash(&hash).expect("new ram cache");
        assert!(!Arc::ptr_eq(&old_handle, &new_handle));

        // Cleanup conditioned on old_handle MUST NOT evict new_cache bound to new_handle.
        engine
            .inner
            .ram_factory
            .remove_cache_if_bound_to(&id20, &old_handle);
        let still_there = engine
            .get_ram_cache_for_hash(&hash)
            .expect("new ram cache must remain bound");
        assert!(Arc::ptr_eq(&new_cache, &still_there));

        // Cleanup conditioned on new_handle removes it cleanly.
        engine
            .inner
            .ram_factory
            .remove_cache_if_bound_to(&id20, &new_handle);
        assert!(engine.get_ram_cache_for_hash(&hash).is_none());

        engine.stop().await;
    }

    #[tokio::test]
    async fn drop_torrent_racing_with_wake_torrent_keeps_healthy_session_handle_and_cache() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("s1_race.mkv", &vec![0x6Bu8; 64 * 1024]);
        let id20 = parse_id20(&hash).expect("id20");
        engine
            .add_torrent_bytes(torrent_bytes, "S1 Race", "", "", "", true)
            .await
            .expect("add");

        let sess = engine.ensure_session().await.expect("sess");
        for iter in 0..12 {
            let e_drop = engine.clone();
            let e_wake = engine.clone();
            let h_drop = hash.clone();
            let h_wake = hash.clone();

            let drop_task = tokio::spawn(async move {
                if iter % 3 == 0 {
                    tokio::task::yield_now().await;
                }
                e_drop.drop_torrent(&h_drop).await
            });
            let wake_task = tokio::spawn(async move {
                if iter % 3 == 1 {
                    tokio::task::yield_now().await;
                }
                e_wake.wake_torrent(&h_wake).await
            });

            let (drop_res, wake_res) = tokio::join!(drop_task, wake_task);
            assert!(drop_res.expect("drop join").expect("drop ok"));
            let wake_ok = wake_res.expect("wake join").is_ok();

            let (active_h, waking_after, pending_after) = {
                let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
                let e = entry_arc.read();
                (e.handle.clone(), e.waking, e.cleanup_pending)
            };
            assert!(!waking_after, "iter {iter}: waking must not stick true");
            assert_eq!(
                pending_after, 0,
                "iter {iter}: cleanup_pending must return to 0"
            );
            if let Some(h) = active_h {
                assert!(
                    sess.get(TorrentIdOrHash::Id(h.id()))
                        .is_some_and(|cur| Arc::ptr_eq(&cur, &h)),
                    "iter {iter}: live entry handle was deleted from session!"
                );
                assert!(
                    engine.get_ram_cache_for_hash(&hash).is_some(),
                    "iter {iter}: live entry RAM cache is missing!"
                );
            } else if wake_ok {
                // wake_torrent succeeded before drop_torrent ran afterward; ensure cleanup was complete.
                assert!(sess.get(TorrentIdOrHash::Hash(id20)).is_none());
            }
        }

        // Final wake after race must produce a completely healthy handle, session entry, cache, and stream.
        let status = engine.wake_torrent(&hash).await.expect("final wake ok");
        assert_eq!(status.stat, TorrentStat::TorrentWorking);
        let h = engine
            .inner
            .torrents
            .get(&hash)
            .expect("entry")
            .read()
            .handle
            .clone()
            .expect("final handle");
        assert!(
            sess.get(TorrentIdOrHash::Id(h.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &h))
        );
        assert!(engine.get_ram_cache_for_hash(&hash).is_some());
        drop(
            engine
                .open_stream_range(&hash, 1, 0, Some(1024))
                .await
                .expect("stream healthy"),
        );

        engine.stop().await;
    }

    #[tokio::test]
    async fn late_orphan_cleanup_preserves_live_handle_and_cache_on_newer_wake() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("s1_orphan.mkv", &vec![0x7Du8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "S1 Orphan", "", "", "", true)
            .await
            .expect("add");

        let sess = engine.ensure_session().await.expect("sess");
        let entry_arc = engine.inner.torrents.get(&hash).expect("entry").clone();
        let handle = entry_arc.read().handle.as_ref().expect("handle").clone();
        let cache = engine.get_ram_cache_for_hash(&hash).expect("cache");

        // 1) Newer wake in flight in the same session (waking == true): late orphan cleanup
        // must skip both sess.delete and ram_factory removal (AlreadyManaged reuse protection).
        {
            let mut e = entry_arc.write();
            e.handle = None;
            e.waking = true;
        }
        engine
            .cleanup_stale_orphan(&hash, &sess, true, handle.clone(), None)
            .await;
        assert!(
            sess.get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle)),
            "handle must not be deleted while newer wake is running"
        );
        assert!(
            engine
                .get_ram_cache_for_hash(&hash)
                .is_some_and(|c| Arc::ptr_eq(&c, &cache)),
            "RAM cache must not be removed while newer wake is running"
        );
        assert!(entry_arc.read().waking);
        assert_eq!(entry_arc.read().cleanup_pending, 0);

        // 2) Current entry already owns this handle: cleanup must skip delete & cache removal.
        {
            let mut e = entry_arc.write();
            e.waking = false;
            e.handle = Some(handle.clone());
        }
        engine
            .cleanup_stale_orphan(&hash, &sess, true, handle.clone(), None)
            .await;
        assert!(
            sess.get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &handle))
        );
        assert!(
            engine
                .get_ram_cache_for_hash(&hash)
                .is_some_and(|c| Arc::ptr_eq(&c, &cache))
        );

        // 3) Stale session (!session_still_current): delete from old session only, preserve ram_factory.
        engine
            .cleanup_stale_orphan(&hash, &sess, false, handle.clone(), None)
            .await;
        assert!(sess.get(TorrentIdOrHash::Id(handle.id())).is_none());
        assert!(
            engine
                .get_ram_cache_for_hash(&hash)
                .is_some_and(|c| Arc::ptr_eq(&c, &cache)),
            "stale session cleanup must not touch active ram_factory"
        );

        // 4) Genuine orphan when dormant (handle == None, !waking): clean up cache and reset pending.
        {
            let mut e = entry_arc.write();
            e.handle = None;
            e.waking = false;
        }
        engine
            .cleanup_stale_orphan(&hash, &sess, true, handle.clone(), None)
            .await;
        assert!(engine.get_ram_cache_for_hash(&hash).is_none());
        assert_eq!(entry_arc.read().cleanup_pending, 0);

        engine.stop().await;
    }

    #[tokio::test]
    async fn drop_torrent_racing_with_add_torrent_bytes_upload_preserves_live_torrent_and_cache() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("upload_race.mkv", &vec![0x3Au8; 64 * 1024]);
        let id20 = parse_id20(&hash).expect("id20");
        let sess = engine.ensure_session().await.expect("sess");

        // Case A: drop_torrent begins while add_torrent_bytes uploads for the same torrent;
        // upload must wait for cleanup and finish with a live handle, Session entry, and RAM cache.
        for iter in 0..8 {
            engine
                .add_torrent_bytes(torrent_bytes.clone(), "Upload Race", "", "", "", true)
                .await
                .expect("seed add");

            let e_drop = engine.clone();
            let e_upload = engine.clone();
            let h_drop = hash.clone();
            let b_upload = torrent_bytes.clone();

            let drop_task = tokio::spawn(async move { e_drop.drop_torrent(&h_drop).await });
            let upload_task = tokio::spawn(async move {
                if iter % 2 == 0 {
                    tokio::task::yield_now().await;
                }
                e_upload
                    .add_torrent_bytes(b_upload, "Upload Race", "", "", "", true)
                    .await
            });

            let (drop_res, upload_res) = tokio::join!(drop_task, upload_task);
            assert!(drop_res.expect("drop join").expect("drop ok"));
            assert!(
                upload_res.expect("upload join").is_ok(),
                "iter {iter}: concurrent add_torrent_bytes should succeed"
            );

            let entry_arc = engine.inner.torrents.get(&hash).expect("entry").clone();
            let (handle_opt, pending) = {
                let e = entry_arc.read();
                (e.handle.clone(), e.cleanup_pending)
            };
            assert_eq!(pending, 0);
            if iter % 2 == 0 {
                // When upload yields until drop starts, upload runs second and must be fully live.
                let h = handle_opt.expect("iter yielded upload must leave entry.handle Some");
                assert!(
                    sess.get(TorrentIdOrHash::Id(h.id()))
                        .is_some_and(|cur| Arc::ptr_eq(&cur, &h)),
                    "iter {iter}: uploaded handle must exist in Session"
                );
                assert!(
                    engine.get_ram_cache_for_hash(&hash).is_some(),
                    "iter {iter}: uploaded RAM cache must exist"
                );
            } else if let Some(h) = handle_opt {
                // Whenever upload wins or runs after drop, entry.handle must never point to a dead handle.
                assert!(
                    sess.get(TorrentIdOrHash::Id(h.id()))
                        .is_some_and(|cur| Arc::ptr_eq(&cur, &h)),
                    "iter {iter}: entry.handle present without live Session entry"
                );
                assert!(
                    engine.get_ram_cache_for_hash(&hash).is_some(),
                    "iter {iter}: entry.handle present without RAM cache"
                );
            } else {
                // drop finished strictly after upload; verify no stale Session/cache remains.
                assert!(sess.get(TorrentIdOrHash::Hash(id20)).is_none());
            }
        }

        // Case B: remove_torrent vs add_torrent_bytes must not remove a freshly inserted entry.
        engine
            .add_torrent_bytes(torrent_bytes.clone(), "Remove Race", "", "", "", true)
            .await
            .expect("seed before remove race");
        let e_rem = engine.clone();
        let e_up = engine.clone();
        let h_rem = hash.clone();
        let b_up = torrent_bytes;
        let rem_task = tokio::spawn(async move { e_rem.remove_torrent(&h_rem).await });
        let up_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
            e_up.add_torrent_bytes(b_up, "Remove Race Fresh", "", "", "", true)
                .await
        });
        let (rem_res, up_res) = tokio::join!(rem_task, up_task);
        let _ = rem_res.expect("rem join").expect("rem ok");
        assert!(up_res.expect("up join").is_ok());

        let final_entry = engine
            .inner
            .torrents
            .get(&hash)
            .expect("newly uploaded entry must remain in map after concurrent remove_torrent");
        let final_h = final_entry
            .read()
            .handle
            .clone()
            .expect("freshly uploaded entry must hold handle");
        assert!(
            sess.get(TorrentIdOrHash::Id(final_h.id()))
                .is_some_and(|cur| Arc::ptr_eq(&cur, &final_h))
        );
        assert!(engine.get_ram_cache_for_hash(&hash).is_some());

        engine.stop().await;
    }

    #[tokio::test]
    async fn add_torrent_after_drop_preserves_existing_info_bytes_and_file_map() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("keep_info.mkv", &vec![0x99u8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Keep Info", "", "", "", true)
            .await
            .expect("initial add");

        let (saved_info_len, saved_files_len) = {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let e = entry_arc.read();
            assert!(!e.info_bytes.is_empty());
            assert!(!e.file_map.is_empty());
            (e.info_bytes.len(), e.file_map.len())
        };

        // Hold cleanup_pending > 0 briefly while add_torrent(hash) arrives so wait_for_entry_cleanup runs
        // and loops back to inspect the surviving dormant entry.
        assert!(engine.drop_torrent(&hash).await.expect("drop"));
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry").clone();
            entry_arc.write().cleanup_pending = 1;
            let e_release = entry_arc.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let notify = {
                    let mut e = e_release.write();
                    e.cleanup_pending = 0;
                    Arc::clone(&e.info_notify)
                };
                notify.notify_waiters();
            });
        }

        let status = engine
            .add_torrent(
                &format!("magnet:?xt=urn:btih:{hash}"),
                "",
                "",
                "",
                "",
                false,
            )
            .await
            .expect("re-add magnet after cleanup wait");
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let e = entry_arc.read();
            assert_eq!(e.info_bytes.len(), saved_info_len);
            assert_eq!(e.file_map.len(), saved_files_len);
        }
        assert_eq!(status.file_stats.len(), saved_files_len);

        engine.stop().await;
    }

    #[tokio::test]
    async fn wait_for_entry_cleanup_waits_for_pending_cleanup_even_when_removed_true() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("m1_removed_cleanup.mkv", &vec![0x12u8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "M1 Removed", "", "", "", true)
            .await
            .expect("initial add");

        let entry_arc = engine
            .inner
            .torrents
            .get(&hash)
            .expect("entry")
            .value()
            .clone();
        {
            let mut e = entry_arc.write();
            e.removed = true;
            e.cleanup_pending = 1;
            e.handle = None;
        }

        let e_release = Arc::clone(&entry_arc);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            let notify = {
                let mut e = e_release.write();
                e.cleanup_pending = 0;
                Arc::clone(&e.info_notify)
            };
            notify.notify_waiters();
        });

        let started = tokio::time::Instant::now();
        engine
            .add_torrent(
                &format!("magnet:?xt=urn:btih:{hash}"),
                "",
                "",
                "",
                "",
                false,
            )
            .await
            .expect("add_torrent waits cleanly on Notify without spinning");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(60),
            "must NOT return early on removed=true while cleanup_pending > 0 (elapsed={elapsed:?})"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "must wake via Notify promptly when cleanup_pending reaches 0 (elapsed={elapsed:?})"
        );

        engine.stop().await;
    }

    #[tokio::test]
    async fn add_torrent_bytes_racing_hot_restart_never_attaches_stopped_session_handle() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, sets_lock.clone()).expect("engine");
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("m2_upload_restart.mkv", &vec![0x7Au8; 64 * 1024]);

        for iter in 0..6 {
            let old_sess = engine.ensure_session().await.expect("old_sess");
            let mut next_sets = sets_lock.read().clone();
            next_sets.connections_limit += 1;

            let e_up = engine.clone();
            let e_reconf = engine.clone();
            let bytes = torrent_bytes.clone();

            let up_fut = tokio::spawn(async move {
                e_up.add_torrent_bytes(bytes, "M2 Upload", "", "", "", true)
                    .await
            });
            if iter % 2 == 0 {
                tokio::task::yield_now().await;
            }
            let reconf_fut = tokio::spawn(async move { e_reconf.reconfigure(&next_sets).await });

            let _ = up_fut.await.expect("upload join");
            reconf_fut.await.expect("reconf join").expect("reconf ok");

            let current_sess = engine.ensure_session().await.expect("current_sess");
            assert!(!Arc::ptr_eq(&old_sess, &current_sess));

            let attached_opt = engine
                .inner
                .torrents
                .get(&hash)
                .and_then(|e| e.read().handle.clone());
            if let Some(attached) = attached_opt {
                assert!(
                    current_sess
                        .get(TorrentIdOrHash::Id(attached.id()))
                        .is_some_and(|cur| Arc::ptr_eq(&cur, &attached)),
                    "iter {iter}: attached handle must belong strictly to current session"
                );
                assert!(
                    old_sess.get(TorrentIdOrHash::Id(attached.id())).is_none(),
                    "iter {iter}: stale handle must not remain in old session"
                );
            }
            let _ = engine.drop_torrent(&hash).await;
        }

        engine.stop().await;
    }

    #[test]
    fn embedded_android_resolves_relative_save_path_under_data_dir() {
        let dir = tempdir().expect("tempdir");
        let cfg = AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: true,
        };
        let sets = BTSets {
            use_disk: true,
            torrents_save_path: "disk_cache".to_owned(),
            ..BTSets::default()
        };
        let hash = "0123456789abcdef0123456789abcdef01234567";

        assert_eq!(
            resolve_save_root(&cfg, &sets),
            Some(dir.path().join("disk_cache"))
        );
        assert_eq!(
            resolve_default_output_dir(&cfg, &sets),
            dir.path().join("disk_cache")
        );
        assert_eq!(
            disk_torrent_dir(&cfg, &sets, hash),
            Some(dir.path().join("disk_cache").join(hash))
        );
    }

    #[tokio::test]
    async fn wake_cancellation_and_drop_clear_waking_and_cancel_magnet_resolver() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let hash = "1111111111111111111111111111111111111111";
        let magnet = format!("magnet:?xt=urn:btih:{hash}&dn=CancelTest");
        let _ = engine
            .add_torrent(&magnet, "CancelTest", "", "", "", true)
            .await
            .expect("add magnet");

        let tok = engine
            .inner
            .torrents
            .get(hash)
            .and_then(|e| e.read().activate_cancel.clone())
            .expect("activate_cancel installed");
        assert!(!tok.is_cancelled());

        assert!(engine.drop_torrent(hash).await.expect("drop"));
        assert!(
            tok.is_cancelled(),
            "drop_torrent must cancel magnet resolver"
        );
        assert!(!engine.inner.torrents.get(hash).unwrap().read().waking);

        // Cancel wake_torrent mid-flight (simulate blocking cleanup/ensure_session via abort):
        {
            let entry_arc = engine.inner.torrents.get(hash).expect("entry").clone();
            entry_arc.write().cleanup_pending = 1;
            let e_w = engine.clone();
            let wake_task = tokio::spawn(async move { e_w.wake_torrent(hash).await });
            tokio::time::sleep(Duration::from_millis(20)).await;
            wake_task.abort();
            let _ = wake_task.await;
            let mut e = entry_arc.write();
            e.cleanup_pending = 0;
            assert!(
                !e.waking,
                "aborted wake_torrent must never leave waking = true"
            );
        }

        // Also test WakeClaimGuard Drop directly when armed during a cancelled wake.
        {
            let entry_arc = engine.inner.torrents.get(hash).expect("entry").clone();
            let wake_gen = {
                let mut e = entry_arc.write();
                e.waking = true;
                e.generation
            };
            let guard = WakeClaimGuard {
                entry: Arc::clone(&entry_arc),
                wake_gen,
                armed: true,
            };
            drop(guard);
            assert!(
                !entry_arc.read().waking,
                "WakeClaimGuard drop must clear waking = false"
            );
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn add_torrent_rolls_back_waking_and_entry_on_db_save_failure() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        // Open DB in read-only mode while AppConfig claims read_only=false to force upsert_torrent Err.
        let rw_db = TorrDb::open(dir.path(), false).expect("rw db");
        drop(rw_db);
        let ro_db = TorrDb::open(dir.path(), true).expect("ro db");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let sets_lock = Arc::new(RwLock::new(BTSets::default()));
        let engine = TorrEngine::new_isolated_for_tests(cfg, ro_db, sets_lock).expect("engine");

        let hash = "2222222222222222222222222222222222222222";
        let magnet = format!("magnet:?xt=urn:btih:{hash}&dn=FailSave");
        let err = engine
            .add_torrent(&magnet, "FailSave", "", "", "", true)
            .await
            .expect_err("DB write failure must propagate");
        assert!(err.to_string().contains("read-only"));
        assert!(
            !engine.has_torrent(hash),
            "new entry must be rolled back when initial DB save fails"
        );

        // Existing non-saved entry attempting save_to_db=true must roll back waking & saved_in_db.
        engine
            .add_torrent(&magnet, "Existing", "", "", "", false)
            .await
            .expect("add unsaved");
        assert!(engine.drop_torrent(hash).await.expect("drop"));
        let err2 = engine
            .add_torrent(&magnet, "Existing", "", "", "", true)
            .await
            .expect_err("existing entry save failure must propagate");
        assert!(err2.to_string().contains("read-only"));
        {
            let entry_arc = engine.inner.torrents.get(hash).expect("entry");
            let e = entry_arc.read();
            assert!(!e.waking, "waking must be rolled back on save error");
            assert!(!e.saved_in_db, "saved_in_db must stay false on save error");
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn dropped_force_hot_restart_completes_without_stranding_session() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");

        let old_sess = engine.ensure_session().await.expect("initial sess");
        {
            let fut = engine.force_hot_restart();
            tokio::pin!(fut);
            // Poll once so the spawned restart task starts, then drop the caller future immediately.
            let _ = tokio::time::timeout(Duration::from_millis(5), &mut fut).await;
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(cur) = engine.inner.session.read().as_ref().cloned()
                && !Arc::ptr_eq(&cur, &old_sess)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "cancelled caller future stranded engine without a replacement session"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        engine.stop().await;
    }

    #[tokio::test]
    async fn remove_torrent_prevents_late_poster_resurrection_and_propagates_db_error() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets_lock = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let engine = TorrEngine::new_isolated_for_tests(Arc::clone(&cfg), db.clone(), sets_lock)
            .expect("engine");

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("poster_race.mkv", &vec![0x77u8; 64 * 1024]);
        engine
            .add_torrent_bytes(torrent_bytes, "Poster Race", "", "", "", true)
            .await
            .expect("add");
        let stale_entry_arc = engine.inner.torrents.get(&hash).expect("entry").clone();

        assert!(engine.remove_torrent(&hash).await.expect("remove"));
        assert!(db.get_torrent(&hash).expect("get").is_none());

        // Simulate late poster task holding stale_entry_arc trying to persist under db_mutation_lock.
        {
            let _db_guard = engine.inner.db_mutation_lock.lock();
            let still_current = engine
                .inner
                .torrents
                .get(&hash)
                .is_some_and(|cur| Arc::ptr_eq(cur.value(), &stale_entry_arc));
            assert!(!still_current);
            assert!(stale_entry_arc.read().removed);
        }
        assert!(
            db.get_torrent(&hash)
                .expect("get after late poster")
                .is_none()
        );
        drop(db);
        engine.stop().await;
        drop(engine);

        // Propagate DB delete error even when torrent is absent from in-memory map.
        let ro_db = TorrDb::open(dir.path(), true).expect("ro db");
        let ro_engine = TorrEngine::new_isolated_for_tests(
            cfg,
            ro_db,
            Arc::new(RwLock::new(BTSets::default())),
        )
        .expect("ro engine");
        let err = ro_engine
            .remove_torrent(&hash)
            .await
            .expect_err("DB delete error must propagate");
        assert!(err.to_string().contains("read-only"));
    }

    #[tokio::test]
    async fn preload_head_tail_bounded_monotonic_supersede_and_cancel_on_play() {
        crate::init_crypto_provider();
        let piece_len = 64 * 1024usize;
        // 24 MiB file (> small 10 MiB CacheSize) + 2 MiB second episode to detect cross-file leakage.
        let ep1_len = 24 * 1024 * 1024usize;
        let ep2_len = 2 * 1024 * 1024usize;
        let mut ep1 = vec![0u8; ep1_len];
        for (i, b) in ep1.iter_mut().enumerate() {
            *b = (i.wrapping_mul(31) & 0xFF) as u8;
        }
        let ep2 = vec![0xCDu8; ep2_len];

        // Build 2-file torrent with 64 KiB pieces.
        use sha1::{Digest, Sha1};
        let mut concat = Vec::with_capacity(ep1_len + ep2_len);
        concat.extend_from_slice(&ep1);
        concat.extend_from_slice(&ep2);
        let mut pieces_sha1 = Vec::new();
        for chunk in concat.chunks(piece_len) {
            pieces_sha1.extend_from_slice(&Sha1::digest(chunk));
        }
        let mut info = Vec::new();
        info.extend_from_slice(b"d5:filesl");
        for (name, len) in [("ep1.mkv", ep1_len), ("ep2.mkv", ep2_len)] {
            info.extend_from_slice(
                format!("d6:lengthi{len}e4:pathl{}:{name}ee", name.len()).as_bytes(),
            );
        }
        info.extend_from_slice(b"e");
        info.extend_from_slice(b"4:name13:PreloadBundle");
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        info.extend_from_slice(b"e");
        let info_hash_bytes: [u8; 20] = Sha1::digest(&info).into();
        let hash = hex::encode(info_hash_bytes);
        let mut raw_torrent = Vec::new();
        raw_torrent.extend_from_slice(b"d4:info");
        raw_torrent.extend_from_slice(&info);
        raw_torrent.extend_from_slice(b"e");
        let torrent_bytes = Bytes::from(raw_torrent);

        // Minimal in-memory BEP-3 seeder so the test avoids librqbit's per-uploader
        // MAX_PENDING_UPLOAD_REQUESTS (64) drop when max_request_window is 256.
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind seeder");
        let seeder_addr = listener.local_addr().expect("seeder addr");
        let seeder_data = Arc::new(concat);
        let num_pieces = seeder_data.len().div_ceil(piece_len);
        let seeder_task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let _ = sock.set_nodelay(true);
                let data = seeder_data.clone();
                tokio::spawn(async move {
                    let mut hs = [0u8; 68];
                    if sock.read_exact(&mut hs).await.is_err() {
                        return;
                    }
                    let mut reply_hs = [0u8; 68];
                    reply_hs[0] = 19;
                    reply_hs[1..20].copy_from_slice(b"BitTorrent protocol");
                    reply_hs[28..48].copy_from_slice(&info_hash_bytes);
                    reply_hs[48..68].copy_from_slice(b"-RS0001-000000000001");
                    if sock.write_all(&reply_hs).await.is_err() {
                        return;
                    }
                    let bf_len = num_pieces.div_ceil(8);
                    let mut bf = vec![0xFFu8; bf_len];
                    let rem = num_pieces % 8;
                    if rem != 0 {
                        bf[bf_len - 1] = 0xFFu8 << (8 - rem);
                    }
                    let mut initial = Vec::with_capacity(5 + bf_len + 5);
                    initial.extend_from_slice(&((1 + bf_len) as u32).to_be_bytes());
                    initial.push(5);
                    initial.extend_from_slice(&bf);
                    initial.extend_from_slice(&1u32.to_be_bytes());
                    initial.push(1); // unchoke
                    if sock.write_all(&initial).await.is_err() {
                        return;
                    }
                    let mut len_buf = [0u8; 4];
                    while sock.read_exact(&mut len_buf).await.is_ok() {
                        let msg_len = u32::from_be_bytes(len_buf) as usize;
                        if msg_len == 0 {
                            continue;
                        }
                        if msg_len > 65_536 {
                            break;
                        }
                        let mut payload = vec![0u8; msg_len];
                        if sock.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        if payload[0] == 6 && msg_len == 13 {
                            let idx =
                                u32::from_be_bytes(payload[1..5].try_into().unwrap()) as usize;
                            let begin =
                                u32::from_be_bytes(payload[5..9].try_into().unwrap()) as usize;
                            let req_len =
                                u32::from_be_bytes(payload[9..13].try_into().unwrap()) as usize;
                            let offset = idx * piece_len + begin;
                            if offset + req_len <= data.len() {
                                let mut frame = Vec::with_capacity(13 + req_len);
                                frame.extend_from_slice(&((9 + req_len) as u32).to_be_bytes());
                                frame.push(7);
                                frame.extend_from_slice(&payload[1..9]);
                                frame.extend_from_slice(&data[offset..offset + req_len]);
                                if sock.write_all(&frame).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });

        let dir = tempdir().expect("client_dir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.cache_size = 10 * 1024 * 1024; // 10 MiB small cache
        sets.preload_cache = 80; // goal = 8 MiB -> tail_bytes = 2 MiB, head_goal = 6 MiB
        db.save_btsets(&sets).expect("save btsets");
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, Arc::new(RwLock::new(sets)))
            .expect("engine");

        engine
            .add_torrent_bytes_with_peers(torrent_bytes, "PreloadBundle", false, vec![seeder_addr])
            .await
            .expect("add client");

        // Warm ep2 first so cache has 2 MiB from file 2.
        let (mut ep2_stream, _) = engine.open_stream(&hash, 2).await.expect("ep2 stream");
        let mut discard = vec![0u8; 64 * 1024];
        let mut ep2_read = 0usize;
        while ep2_read < ep2_len {
            let n = ep2_stream.read(&mut discard).await.expect("read ep2");
            if n == 0 {
                break;
            }
            ep2_read += n;
        }
        drop(ep2_stream);
        assert!(engine.get_status(&hash).unwrap().loaded_size >= ep2_len as i64);

        // Start overlapping preload on ep1 and immediately supersede with ep1 again;
        // verify neither leaks ep2 cache into preloaded_bytes nor cancels the newer generation.
        engine.preload(&hash, 1);
        engine.preload(&hash, 1);

        let initial_st = engine.get_status(&hash).expect("initial preload status");
        assert!(
            initial_st.preloaded_bytes < initial_st.preload_size,
            "ep2 cache must not make ep1 preload jump to 100%: {:?}",
            initial_st
        );

        let goal = 8 * 1024 * 1024u64;
        let tail_bytes = 2 * 1024 * 1024u64;
        let head_goal = goal - tail_bytes;
        let mut last_preloaded = 0i64;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let done_st = loop {
            let st = engine.get_status(&hash).expect("status");
            assert!(
                st.preloaded_bytes >= last_preloaded,
                "preloaded_bytes regressed: {} < {}",
                st.preloaded_bytes,
                last_preloaded
            );
            last_preloaded = st.preloaded_bytes;
            if st.preloaded_bytes == goal as i64 && st.stat == TorrentStat::TorrentWorking {
                break st;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for head+tail preload: stat={:?} preloaded={}/{} loaded={}",
                st.stat,
                st.preloaded_bytes,
                st.preload_size,
                st.loaded_size
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        let cache = engine.get_ram_cache_for_hash(&hash).expect("ram cache");
        assert!(
            cache.allocated_bytes() <= 10 * 1024 * 1024 + piece_len as u64,
            "allocated_bytes {} exceeded cache + piece_len",
            cache.allocated_bytes()
        );
        assert_eq!(
            cache.cached_bytes_in_file_ranges(0, &[(0, head_goal)]),
            head_goal,
            "head [0..head_goal) must stay cached"
        );
        assert_eq!(
            cache.cached_bytes_in_file_ranges(0, &[(ep1_len as u64 - tail_bytes, ep1_len as u64)]),
            tail_bytes,
            "tail [file_len - tail_bytes..file_len) must be cached"
        );
        assert_eq!(done_st.preload_size, goal as i64);

        // Opening playback stream at byte 0 must cancel an active preload.
        engine.preload(&hash, 1);
        let (stream, _, _) = engine
            .open_stream_range(&hash, 1, 0, None)
            .await
            .expect("open play at 0");
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let e = entry_arc.read();
            assert!(
                e.preload_cancel.is_none() && e.preload_size == 0,
                "opening play at byte 0 must cancel active preload"
            );
        }
        drop(stream);

        engine.stop().await;
        seeder_task.abort();
    }

    #[tokio::test]
    async fn wake_timeout_on_unresponsive_magnet_clears_waking_and_allows_subsequent_ops() {
        crate::init_crypto_provider();
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.torrent_disconnect_timeout = 5; // minimum enforced wake deadline (5s)
        sets.disable_dht = true;
        sets.disable_upnp = true;
        sets.enable_lpd = false;
        sets.disable_pex = true;
        sets.peers_listen_port = 0;
        sets.retrackers_mode = 0;
        sets.default_trackers.clear();
        let engine = TorrEngine::new(cfg, db, Arc::new(RwLock::new(sets))).expect("engine");

        // Local blackhole tracker: accepts TCP connections and never replies, keeping magnet wake stalled offline.
        let blackhole = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind blackhole");
        let blackhole_addr = blackhole.local_addr().expect("blackhole addr");
        let blackhole_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = blackhole.accept().await {
                held.push(sock);
            }
        });

        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("unresponsive_magnet.mkv", &vec![0xABu8; 64 * 1024]);
        let tracker_url = format!("http://{blackhole_addr}/announce");
        let encoded_tr: String =
            url::form_urlencoded::byte_serialize(tracker_url.as_bytes()).collect();
        let magnet = format!("magnet:?xt=urn:btih:{hash}&dn=Unresponsive&tr={encoded_tr}");
        let _ = engine
            .add_torrent(&magnet, "Unresponsive", "", "", "", true)
            .await
            .expect("add magnet");

        // Cancel initial background activation cleanly, then test `wake_torrent_inner` deadline path.
        assert!(engine.drop_torrent(&hash).await.expect("drop initial"));
        assert!(!engine.inner.torrents.get(&hash).unwrap().read().waking);

        // Make entry uncached-info dormant so wake_torrent_inner runs sess.add_torrent on unresponsive magnet.
        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let mut e = entry_arc.write();
            e.info_bytes = Bytes::new();
            e.file_map.clear();
        }
        let wake_err = engine
            .wake_torrent(&hash)
            .await
            .expect_err("unresponsive magnet wake must time out");
        assert!(
            wake_err.to_string().contains("timed out waiting for"),
            "unexpected wake error: {wake_err}"
        );

        {
            let entry_arc = engine.inner.torrents.get(&hash).expect("entry");
            let e = entry_arc.read();
            assert!(!e.waking, "waking flag must be reset after timeout");
            assert!(
                e.activate_cancel.is_none(),
                "activate_cancel must be cleared after timeout"
            );
        }

        // Subsequent operations on the same hash succeed cleanly.
        let added = engine
            .add_torrent_bytes(torrent_bytes, "Recovered", "", "", "", true)
            .await
            .expect("subsequent add_torrent_bytes must succeed after wake timeout");
        assert_eq!(added.hash, hash);
        assert_eq!(added.stat, TorrentStat::TorrentWorking);

        engine.stop().await;
        blackhole_task.abort();
    }

    #[tokio::test]
    async fn seek_rotates_stalled_partial_peer_to_queued_seeder() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        crate::init_crypto_provider();
        let piece_len = 16 * 1024usize;
        let num_pieces = 8usize;
        let mut payload = vec![0u8; piece_len * num_pieces];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i * 31 + 7) % 251) as u8;
        }
        let (torrent_bytes, hash) =
            build_minimal_single_file_torrent("stall_rotate_e2e.bin", &payload);
        let info_hash_bytes: [u8; 20] = hex::decode(&hash)
            .expect("hash hex")
            .try_into()
            .expect("20 bytes");
        let payload = Arc::new(payload);

        async fn spawn_bep3_peer(
            data: Arc<Vec<u8>>,
            piece_len: usize,
            num_pieces: usize,
            info_hash_bytes: [u8; 20],
            peer_id: [u8; 20],
            only_piece_zero: bool,
        ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("bind seeder");
            let addr = listener.local_addr().expect("seeder addr");
            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let _ = sock.set_nodelay(true);
                    let data = data.clone();
                    tokio::spawn(async move {
                        let mut hs = [0u8; 68];
                        if sock.read_exact(&mut hs).await.is_err() {
                            return;
                        }
                        let mut reply_hs = [0u8; 68];
                        reply_hs[0] = 19;
                        reply_hs[1..20].copy_from_slice(b"BitTorrent protocol");
                        reply_hs[28..48].copy_from_slice(&info_hash_bytes);
                        reply_hs[48..68].copy_from_slice(&peer_id);
                        if sock.write_all(&reply_hs).await.is_err() {
                            return;
                        }
                        let bf_len = num_pieces.div_ceil(8);
                        let mut bf = if only_piece_zero {
                            let mut v = vec![0u8; bf_len];
                            v[0] = 0x80;
                            v
                        } else {
                            let mut v = vec![0xFFu8; bf_len];
                            let rem = num_pieces % 8;
                            if rem != 0 {
                                v[bf_len - 1] = 0xFFu8 << (8 - rem);
                            }
                            v
                        };
                        let mut initial = Vec::with_capacity(5 + bf_len + 5);
                        initial.extend_from_slice(&((1 + bf.len()) as u32).to_be_bytes());
                        initial.push(5);
                        initial.append(&mut bf);
                        initial.extend_from_slice(&1u32.to_be_bytes());
                        initial.push(1); // unchoke
                        if sock.write_all(&initial).await.is_err() {
                            return;
                        }
                        let mut len_buf = [0u8; 4];
                        while sock.read_exact(&mut len_buf).await.is_ok() {
                            let msg_len = u32::from_be_bytes(len_buf) as usize;
                            if msg_len == 0 {
                                continue;
                            }
                            if msg_len > 65_536 {
                                break;
                            }
                            let mut msg = vec![0u8; msg_len];
                            if sock.read_exact(&mut msg).await.is_err() {
                                break;
                            }
                            if msg[0] == 6 && msg_len == 13 {
                                let idx =
                                    u32::from_be_bytes(msg[1..5].try_into().unwrap()) as usize;
                                if only_piece_zero && idx != 0 {
                                    continue;
                                }
                                let begin =
                                    u32::from_be_bytes(msg[5..9].try_into().unwrap()) as usize;
                                let req_len =
                                    u32::from_be_bytes(msg[9..13].try_into().unwrap()) as usize;
                                let offset = idx * piece_len + begin;
                                if offset + req_len <= data.len() {
                                    let mut frame = Vec::with_capacity(13 + req_len);
                                    frame.extend_from_slice(&((9 + req_len) as u32).to_be_bytes());
                                    frame.push(7);
                                    frame.extend_from_slice(&msg[1..9]);
                                    frame.extend_from_slice(&data[offset..offset + req_len]);
                                    if sock.write_all(&frame).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
            });
            (addr, task)
        }

        let (peer_a_addr, peer_a_task) = spawn_bep3_peer(
            payload.clone(),
            piece_len,
            num_pieces,
            info_hash_bytes,
            *b"-RS0001-00000000000A",
            true,
        )
        .await;
        let (peer_b_addr, peer_b_task) = spawn_bep3_peer(
            payload.clone(),
            piece_len,
            num_pieces,
            info_hash_bytes,
            *b"-RS0001-00000000000B",
            false,
        )
        .await;

        let dir = tempdir().expect("client_dir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.connections_limit = 1;
        sets.cache_size = 16 * 1024 * 1024;
        sets.disable_dht = true;
        sets.disable_upnp = true;
        sets.enable_lpd = false;
        sets.disable_pex = true;
        sets.peers_listen_port = 0;
        sets.retrackers_mode = 0;
        sets.default_trackers.clear();
        db.save_btsets(&sets).expect("save btsets");
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, Arc::new(RwLock::new(sets)))
            .expect("engine");

        engine
            .add_torrent_bytes_with_peers(torrent_bytes, "StallRotateE2E", false, vec![peer_a_addr])
            .await
            .expect("add torrent");

        // Read piece 0 from Peer A so fetched_bytes > 0 on Peer A.
        let (mut s0, _, _) = engine
            .open_stream_range(&hash, 1, 0, Some(piece_len as u64 - 1))
            .await
            .expect("open piece 0 stream");
        let mut piece0 = vec![0u8; piece_len];
        tokio::time::timeout(Duration::from_secs(10), s0.read_exact(&mut piece0))
            .await
            .expect("piece 0 timeout")
            .expect("piece 0 read");
        assert_eq!(&piece0[..], &payload[0..piece_len]);
        drop(s0);

        // Queue Peer B while ConnectionsLimit = 1 is saturated by Peer A.
        let handle = {
            let entry = engine.inner.torrents.get(&hash).expect("entry");
            let e = entry.read();
            e.handle.clone().expect("handle")
        };
        assert!(
            handle.add_peer_addr(peer_b_addr),
            "Peer B should be queued via add_peer_addr"
        );

        // Seek to piece 4 (missing on Peer A). Peer A must rotate out after ~10s and Peer B must serve piece 4.
        let seek_offset = 4 * piece_len;
        let (mut s4, _, _) = engine
            .open_stream_range(
                &hash,
                1,
                seek_offset as u64,
                Some((seek_offset + piece_len - 1) as u64),
            )
            .await
            .expect("open seek stream");
        let mut piece4 = vec![0u8; piece_len];
        tokio::time::timeout(Duration::from_secs(25), s4.read_exact(&mut piece4))
            .await
            .expect("seek read should complete after Peer A rotates to Peer B")
            .expect("piece 4 read");
        assert_eq!(&piece4[..], &payload[seek_offset..seek_offset + piece_len]);
        drop(s4);

        engine.stop().await;
        peer_a_task.abort();
        peer_b_task.abort();
    }

    #[tokio::test]
    async fn stat_text_uses_cached_memory_mb_and_preserves_format() {
        let first = cached_memory_mb();
        let second = cached_memory_mb();
        assert_eq!(
            first, second,
            "back-to-back cached_memory_mb() calls within TTL must return identical values"
        );

        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let sets = db.load_btsets().expect("sets");
        let sets_lock = Arc::new(RwLock::new(sets));
        let engine = TorrEngine::new_isolated_for_tests(cfg, db, sets_lock).expect("engine");
        // Snapshot immediately before/after stat_text() so engine/DB init cannot cross the 2s TTL.
        let before = cached_memory_mb();
        let text = engine.stat_text();
        let after = cached_memory_mb();
        let expected_before = format!("mem={}/{} MiB", before.0, before.1);
        let expected_after = format!("mem={}/{} MiB", after.0, after.1);
        let header = text.lines().next().unwrap_or("");
        assert!(
            header.contains(&expected_before) || header.contains(&expected_after),
            "stat_text header must contain '{expected_before}' or '{expected_after}', got: {text:?}"
        );
    }

    #[tokio::test]
    async fn preload_watch_wait_for_resolves_after_cancel_before_clone() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let _ = tx.send(true);
        let mut cloned_after_cancel = rx.clone();
        let res = tokio::time::timeout(
            Duration::from_millis(200),
            cloned_after_cancel.wait_for(|v| *v),
        )
        .await;
        assert!(
            matches!(res, Ok(Ok(_))),
            "wait_for(|v| *v) on a receiver cloned after send(true) must resolve immediately"
        );
    }

    #[tokio::test]
    async fn get_or_wake_status_after_drop_does_not_wake_or_cancel_newer_wake() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: Some("127.0.0.1:0".to_owned()),
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("db");
        let mut sets = db.load_btsets().expect("sets");
        sets.disable_dht = true;
        sets.disable_upnp = true;
        sets.retrackers_mode = 0;
        let sets_lock = Arc::new(RwLock::new(sets));
        let engine = TorrEngine::new(cfg, db, sets_lock).expect("engine");

        let mut info = Vec::new();
        info.extend_from_slice(
            b"d6:lengthi16384e4:name8:demo.mkv12:piece lengthi16384e6:pieces20:",
        );
        info.extend_from_slice(&[0x11u8; 20]);
        info.push(b'e');
        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.push(b'e');

        let added = engine
            .add_torrent_bytes(Bytes::from(torrent), "Wake Gen Test", "", "", "", true)
            .await
            .expect("add torrent");
        let hash = added.hash.clone();

        // Drop the torrent to make it dormant and bump its generation.
        assert!(engine.drop_torrent(&hash).await.expect("drop torrent"));

        // Pause the runtime by testing both:
        // 1) Stale claimed_gen from before drop must bail without waking or cancelling a newer wake.
        // 2) get_or_wake_status followed immediately by drop_torrent leaves the dropped torrent dormant.
        let entry_arc = Arc::clone(engine.inner.torrents.get(&hash).expect("entry").value());
        let old_gen = entry_arc.read().generation;

        assert!(engine.drop_torrent(&hash).await.expect("second drop"));
        let newer_tok = tokio_util::sync::CancellationToken::new();
        {
            let mut entry = entry_arc.write();
            entry.waking = true;
            entry.activate_cancel = Some(newer_tok.clone());
        }

        let err = engine
            .wake_torrent_inner(&hash, Some(old_gen))
            .await
            .expect_err("stale wake claim must bail");
        assert!(
            err.to_string().contains("stale wake claim"),
            "unexpected error: {err}"
        );
        assert!(
            !newer_tok.is_cancelled(),
            "stale wake claim must not cancel newer wake token"
        );
        assert!(
            entry_arc.read().waking,
            "stale wake claim must not clear newer wake's waking flag"
        );
        assert!(
            entry_arc.read().handle.is_none(),
            "stale wake claim must not attach a handle"
        );

        // Reset waking flag, trigger get_or_wake_status, then immediately drop_torrent.
        {
            let mut entry = entry_arc.write();
            entry.waking = false;
            entry.activate_cancel = None;
        }
        let status = engine.get_or_wake_status(&hash).expect("status");
        assert_eq!(status.hash, hash);
        assert!(
            engine
                .drop_torrent(&hash)
                .await
                .expect("drop after get_or_wake")
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            entry_arc.read().handle.is_none(),
            "dropped torrent must remain dormant after stale get_or_wake_status"
        );

        engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dirty_prefix_serves_before_sha1_while_non_dirty_waits() {
        crate::init_crypto_provider();
        use sha1::{Digest, Sha1};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let piece_len = 64 * 1024usize; // 4 * 16 KiB chunks per piece
        let total_len = piece_len * 2;
        let mut payload = vec![0u8; total_len];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i * 17 + 5) & 0xFF) as u8;
        }
        let mut pieces_sha1 = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces_sha1.extend_from_slice(&Sha1::digest(chunk));
        }
        let mut info = Vec::new();
        info.extend_from_slice(format!("6:lengthi{total_len}e").as_bytes());
        info.extend_from_slice(b"4:name13:DirtyTest.bin");
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        let mut info_dict = b"d".to_vec();
        info_dict.extend_from_slice(&info);
        info_dict.push(b'e');
        let info_hash_bytes: [u8; 20] = Sha1::digest(&info_dict).into();
        let mut raw_torrent = Vec::new();
        raw_torrent.extend_from_slice(b"d4:info");
        raw_torrent.extend_from_slice(&info_dict);
        raw_torrent.push(b'e');

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind seeder");
        let seeder_addr = listener.local_addr().expect("seeder addr");
        let seeder_data = Arc::new(payload.clone());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);

        let seeder_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let _ = sock.set_nodelay(true);
                let data = seeder_data.clone();
                let mut rx = release_rx.clone();
                tokio::spawn(async move {
                    let mut hs = [0u8; 68];
                    if sock.read_exact(&mut hs).await.is_err() {
                        return;
                    }
                    let mut reply = [0u8; 68];
                    reply[0] = 19;
                    reply[1..20].copy_from_slice(b"BitTorrent protocol");
                    reply[28..48].copy_from_slice(&info_hash_bytes);
                    reply[48..68].copy_from_slice(b"-RS0001-000000000002");
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    // Bitfield (2 pieces -> 1 byte 0xC0) + Unchoke
                    let init = [
                        0, 0, 0, 2, 5, 0xC0, // bitfield
                        0, 0, 0, 1, 1, // unchoke
                    ];
                    if sock.write_all(&init).await.is_err() {
                        return;
                    }
                    let mut held: Vec<(u32, u32, u32)> = Vec::new();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if sock.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let msg_len = u32::from_be_bytes(len_buf) as usize;
                        if msg_len == 0 {
                            continue;
                        }
                        let mut msg = vec![0u8; msg_len];
                        if sock.read_exact(&mut msg).await.is_err() {
                            break;
                        }
                        if msg[0] == 6 && msg.len() == 13 {
                            let idx = u32::from_be_bytes(msg[1..5].try_into().unwrap());
                            let begin = u32::from_be_bytes(msg[5..9].try_into().unwrap());
                            let len = u32::from_be_bytes(msg[9..13].try_into().unwrap());
                            if idx == 0 && begin > 0 && !*rx.borrow() {
                                held.push((idx, begin, len));
                                // Spawn or wait only once released? Wait inline on channel if all 3 held,
                                // or check whenever a message arrives.
                                if held.len() >= 3 {
                                    let _ = rx.wait_for(|&v| v).await;
                                    for (hi, hb, hl) in held.drain(..) {
                                        let off = hi as usize * piece_len + hb as usize;
                                        let mut frame = Vec::with_capacity(13 + hl as usize);
                                        frame.extend_from_slice(&(9 + hl).to_be_bytes());
                                        frame.push(7);
                                        frame.extend_from_slice(&hi.to_be_bytes());
                                        frame.extend_from_slice(&hb.to_be_bytes());
                                        frame.extend_from_slice(&data[off..off + hl as usize]);
                                        if sock.write_all(&frame).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                continue;
                            }
                            let off = idx as usize * piece_len + begin as usize;
                            let mut frame = Vec::with_capacity(13 + len as usize);
                            frame.extend_from_slice(&(9 + len).to_be_bytes());
                            frame.push(7);
                            frame.extend_from_slice(&idx.to_be_bytes());
                            frame.extend_from_slice(&begin.to_be_bytes());
                            frame.extend_from_slice(&data[off..off + len as usize]);
                            if sock.write_all(&frame).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let settings = BTSets {
            responsive_mode: true,
            disable_dht: true,
            disable_upnp: true,
            enable_dlna: false,
            peers_listen_port: 0,
            ..Default::default()
        };

        let engine = TorrEngine::new_isolated_for_tests(cfg, db, Arc::new(RwLock::new(settings)))
            .expect("engine");

        let added = engine
            .add_torrent_bytes(Bytes::from(raw_torrent), "DirtyTest", "", "", "", true)
            .await
            .expect("add torrent");
        let hash = added.hash.clone();

        let (mut dirty_stream, _, _) = engine
            .open_stream_range(&hash, 1, 0, None)
            .await
            .expect("open dirty stream");
        let (mut clean_stream, _, _) = engine
            .open_stream_with_info(&hash, 1)
            .await
            .expect("open non-dirty stream");

        let handle = {
            let e = engine.inner.torrents.get(&hash).unwrap();
            e.value().read().handle.clone().unwrap()
        };
        assert!(handle.add_peer_addr(seeder_addr), "add peer");

        // Dirty stream must read the first 16 KiB chunk BEFORE SHA-1 completes.
        let mut dirty_buf = vec![0u8; 16 * 1024];
        tokio::time::timeout(
            Duration::from_secs(5),
            dirty_stream.read_exact(&mut dirty_buf),
        )
        .await
        .expect("dirty prefix read timeout")
        .expect("dirty prefix read");
        assert_eq!(&dirty_buf[..], &payload[..16 * 1024]);

        // Non-dirty stream (open_stream_with_info) must still wait for SHA-1 while chunks 1..3 are held.
        let mut clean_buf = vec![0u8; 16 * 1024];
        let clean_pending = tokio::time::timeout(
            Duration::from_millis(200),
            clean_stream.read_exact(&mut clean_buf),
        )
        .await;
        assert!(
            clean_pending.is_err(),
            "allow_dirty=false stream must wait for SHA-1 before serving chunk 0"
        );

        // Release remaining chunks of piece 0 -> SHA-1 completes -> non-dirty stream serves!
        let _ = release_tx.send(true);
        tokio::time::timeout(
            Duration::from_secs(5),
            clean_stream.read_exact(&mut clean_buf),
        )
        .await
        .expect("clean read timeout after release")
        .expect("clean read");
        assert_eq!(&clean_buf[..], &payload[..16 * 1024]);

        drop(dirty_stream);
        drop(clean_stream);
        seeder_task.abort();
        engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dirty_stream_empty_read_buf_returns_ready_without_parking() {
        use sha1::{Digest, Sha1};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll, Wake, Waker};
        use tokio::io::{AsyncRead, ReadBuf};

        struct CountWaker(AtomicUsize);
        impl Wake for CountWaker {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let piece_len = 64 * 1024usize;
        let payload = vec![0x5Au8; piece_len];
        let pieces_sha1: Vec<u8> = Sha1::digest(&payload).to_vec();

        let mut info = Vec::new();
        info.extend_from_slice(format!("6:lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(b"4:name13:EmptyRead.bin");
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        let mut info_dict = b"d".to_vec();
        info_dict.extend_from_slice(&info);
        info_dict.push(b'e');
        let mut raw_torrent = Vec::new();
        raw_torrent.extend_from_slice(b"d4:info");
        raw_torrent.extend_from_slice(&info_dict);
        raw_torrent.push(b'e');

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let settings = BTSets {
            responsive_mode: true,
            disable_dht: true,
            disable_upnp: true,
            enable_dlna: false,
            peers_listen_port: 0,
            ..Default::default()
        };

        let engine = TorrEngine::new_isolated_for_tests(cfg, db, Arc::new(RwLock::new(settings)))
            .expect("engine");
        let added = engine
            .add_torrent_bytes(Bytes::from(raw_torrent), "EmptyRead", "", "", "", true)
            .await
            .expect("add torrent");

        let (mut dirty_stream, _, _) = engine
            .open_stream_range(&added.hash, 1, 0, None)
            .await
            .expect("open dirty stream");

        let counter = Arc::new(CountWaker(AtomicUsize::new(0)));
        let waker = Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);

        let mut empty = [];
        let mut empty_buf = ReadBuf::new(&mut empty);
        let poll_empty = std::pin::Pin::new(&mut dirty_stream).poll_read(&mut cx, &mut empty_buf);
        assert!(
            matches!(poll_empty, Poll::Ready(Ok(()))),
            "empty ReadBuf must return Poll::Ready(Ok(())) without parking, got {poll_empty:?}"
        );
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        let mut non_empty = [0u8; 16];
        let mut non_empty_buf = ReadBuf::new(&mut non_empty);
        let poll_non_empty =
            std::pin::Pin::new(&mut dirty_stream).poll_read(&mut cx, &mut non_empty_buf);
        assert!(
            matches!(poll_non_empty, Poll::Pending),
            "incomplete piece with non-empty ReadBuf must park with Poll::Pending, got {poll_non_empty:?}"
        );

        drop(dirty_stream);
        engine.stop().await;
    }

    #[test]
    fn build_session_options_leaves_keep_alive_interval_none() {
        let dir = tempdir().expect("tempdir");
        let cfg = AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        };
        let sets = BTSets::default();
        let ram_factory = TorrRamStorageFactory::new(
            sets.cache_size.max(64 * 1024 * 1024) as u64,
            sets.reader_read_a_head as u8,
        );
        let opts = build_session_options(&cfg, &sets, &ram_factory, false, None, &[]);
        let peer_opts = opts
            .connect
            .expect("connect options")
            .peer_opts
            .expect("peer options");
        assert_eq!(peer_opts.keep_alive_interval, None);
    }

    #[test]
    fn cancel_preload_replaces_atomic_so_superseded_task_cannot_overwrite() {
        let mut entry = ManagedEntry::from_db_record(TorrentDBRecord {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            title: String::new(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 0,
            size: 0,
            trackers: Vec::new(),
            info_bytes: Bytes::new(),
        });
        let old_atomic = Arc::clone(&entry.preloaded_bytes);
        entry.preload_size = 1024;
        entry.cancel_preload();
        let new_atomic = Arc::clone(&entry.preloaded_bytes);
        assert!(
            !Arc::ptr_eq(&old_atomic, &new_atomic),
            "cancel_preload must swap in a fresh Arc<AtomicI64>"
        );
        // Superseded preload writes to its captured atomic; new generation must stay 0.
        old_atomic.fetch_max(512, Ordering::AcqRel);
        assert_eq!(entry.preloaded_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_preload_stream_hits_stall_timeout_and_try_join_drops_sibling() {
        use sha1::{Digest, Sha1};

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let sets = Arc::new(RwLock::new(BTSets {
            cache_size: 16 * 1024 * 1024,
            ..BTSets::default()
        }));
        let engine = TorrEngine::new_with_mode(cfg, db, sets, false).expect("engine");
        let piece_len = 16 * 1024usize;
        let data = vec![0x33u8; piece_len * 2];
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece_len) {
            hashes.extend_from_slice(&Sha1::digest(chunk));
        }
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name9:stall.bin12:piece lengthi{piece_len}e6:pieces{}:",
                data.len(),
                hashes.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hashes);
        torrent_bytes.extend_from_slice(b"ee");
        let sess = engine.ensure_session().await.expect("session");
        let added = sess
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .expect("add");
        let handle = added.into_handle().expect("handle");
        handle.wait_until_initialized().await.expect("init");

        let tail_stream = handle
            .clone()
            .stream_with_bounds_at(
                0,
                piece_len as u64,
                piece_len as u64,
                Some(data.len() as u64),
            )
            .await
            .expect("tail stream");
        let head_stream = handle
            .clone()
            .stream_with_bounds_at(0, 0, piece_len as u64, Some(piece_len as u64))
            .await
            .expect("head stream");
        let key = hex::encode(handle.info_hash().0);
        let ranges = vec![
            (0u64, piece_len as u64),
            (piece_len as u64, data.len() as u64),
        ];
        let preload_atomic = Arc::new(AtomicI64::new(0));
        let seg_ctx = PreloadSegmentCtx {
            key: &key,
            rqbit_id: 0,
            all_ranges: &ranges,
            preload_atomic: &preload_atomic,
            stall_timeout: Duration::from_millis(120),
        };
        let total_read = AtomicU64::new(0);
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let mut head_cancel = rx.clone();
        let mut tail_cancel = rx.clone();
        let head_fut = engine.drain_preload_stream(
            head_stream,
            piece_len as u64,
            &seg_ctx,
            &total_read,
            &mut head_cancel,
        );
        let tail_fut = engine.drain_preload_stream(
            tail_stream,
            piece_len as u64,
            &seg_ctx,
            &total_read,
            &mut tail_cancel,
        );
        let res = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::try_join!(head_fut, tail_fut)
        })
        .await
        .expect("stall_timeout must fire promptly");
        assert!(matches!(res, Err(true)));
        engine.stop().await;
    }

    #[tokio::test]
    async fn ensure_session_after_stop_returns_err_and_never_publishes() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), false)
                .expect("engine");
        engine.stop().await;
        assert!(engine.ensure_session().await.is_err());
        assert!(engine.inner.session.read().is_none());

        // Race against session_init_lock held while stopped.
        let lock_guard = engine.inner.session_init_lock.lock().await;
        let engine_clone = engine.clone();
        let waiter = tokio::spawn(async move { engine_clone.ensure_session().await });
        tokio::task::yield_now().await;
        drop(lock_guard);
        assert!(waiter.await.expect("join ok").is_err());
        assert!(engine.inner.session.read().is_none());
    }

    #[test]
    fn wake_meta_changed_detects_changes() {
        let base = WakeMetaSnapshot {
            info_len: 10,
            size: 100,
            title: "A".to_owned(),
            name: "a.mkv".to_owned(),
        };
        assert!(!wake_meta_changed(&base, &base));
        assert!(wake_meta_changed(
            &base,
            &WakeMetaSnapshot {
                info_len: 11,
                ..base.clone()
            }
        ));
        assert!(wake_meta_changed(
            &base,
            &WakeMetaSnapshot {
                size: 200,
                ..base.clone()
            }
        ));
        assert!(wake_meta_changed(
            &base,
            &WakeMetaSnapshot {
                title: "B".to_owned(),
                ..base.clone()
            }
        ));
        assert!(wake_meta_changed(
            &base,
            &WakeMetaSnapshot {
                name: "b.mkv".to_owned(),
                ..base.clone()
            }
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_torrent_bytes_db_failure_rolls_back_new_and_preserves_existing() {
        use sha1::{Digest, Sha1};

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), false)
                .expect("engine");

        let piece_len = 16 * 1024usize;
        let data = vec![0x77u8; piece_len];
        let hash_bytes = Sha1::digest(&data);
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name12:rollback.bin12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hash_bytes);
        torrent_bytes.extend_from_slice(b"ee");
        let raw = Bytes::from(torrent_bytes);

        // (a) New entry: DB failure rolls back entry, session handle, and RAM cache.
        engine.inner.db.set_fail_upsert(true);
        let err = engine
            .add_torrent_bytes(raw.clone(), "NewTitle", "", "", "", true)
            .await;
        assert!(err.is_err(), "expected DB failure to propagate");
        assert!(engine.list_torrents().is_empty());
        let sess = engine.ensure_session().await.expect("session");
        assert_eq!(sess.with_torrents(|it| it.count()), 0);
        engine.inner.db.set_fail_upsert(false);

        // (b) Existing AlreadyManaged entry: DB failure restores title/saved_in_db and keeps handle/cache.
        let added = engine
            .add_torrent_bytes(raw.clone(), "OriginalTitle", "", "", "", true)
            .await
            .expect("add original");
        let hash = added.hash.clone();
        engine.inner.db.set_fail_upsert(true);
        let err2 = engine
            .add_torrent_bytes(raw, "OverwrittenTitle", "", "", "", true)
            .await;
        assert!(err2.is_err());
        engine.inner.db.set_fail_upsert(false);

        let entry_arc = engine
            .inner
            .torrents
            .get(&hash)
            .expect("entry preserved")
            .clone();
        {
            let entry = entry_arc.read();
            assert_eq!(entry.title, "OriginalTitle");
            assert!(entry.saved_in_db);
            assert!(entry.handle.is_some());
        }
        assert!(engine.get_ram_cache_for_hash(&hash).is_some());
        engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wake_saved_torrent_with_empty_info_bytes_persists_updated_metadata() {
        use sha1::{Digest, Sha1};

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), false)
                .expect("engine");

        let piece_len = 16 * 1024usize;
        let data = vec![0x44u8; piece_len];
        let hash_bytes = Sha1::digest(&data);
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name12:wakemeta.bin12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hash_bytes);
        torrent_bytes.extend_from_slice(b"ee");
        let raw = Bytes::from(torrent_bytes);

        let added = engine
            .add_torrent_bytes(raw.clone(), "", "", "", "", true)
            .await
            .expect("add torrent");
        let hash = added.hash.clone();
        // Drop handle from session, clear size/name while keeping entry.info_bytes so wake refreshes
        // against the stale empty redb record seeded below.
        {
            let entry_arc = engine.inner.torrents.get(&hash).unwrap().clone();
            let mut e = entry_arc.write();
            e.handle = None;
            e.stat = TorrentStat::TorrentInDB;
            e.info_bytes = raw;
            e.size = 0;
            e.name.clear();
        }
        let stale_rec = TorrentDBRecord {
            hash: hash.clone(),
            title: String::new(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 1,
            size: 0,
            trackers: Vec::new(),
            info_bytes: Bytes::new(),
        };
        engine
            .inner
            .db
            .upsert_torrent(&stale_rec)
            .expect("seed stale rec");

        // Pre-add to session as handle-less wake: wake_torrent_inner will re-add from entry.info_bytes.
        let sess = engine.ensure_session().await.expect("session");
        let id20 = <librqbit_core::hash_id::Id20 as std::str::FromStr>::from_str(&hash).unwrap();
        let _ = sess
            .delete(librqbit::api::TorrentIdOrHash::Hash(id20), false)
            .await;

        let woken = engine.wake_torrent(&hash).await.expect("wake_torrent");
        assert!(woken.torrent_size > 0);
        let stored = engine
            .inner
            .db
            .get_torrent(&hash)
            .expect("get_torrent")
            .expect("record exists");
        assert_eq!(stored.size, piece_len as i64);
        assert!(!stored.info_bytes.is_empty());
        engine.stop().await;
    }

    #[test]
    fn torrshash_decodes_go_zlib_base62_with_tagsize_and_unknown_tlv() {
        fn encode_base62(bytes: &[u8]) -> String {
            const ALPHABET: &[u8; 62] =
                b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
            let mut num = bytes.to_vec();
            let mut out = Vec::new();
            while num.iter().any(|&b| b != 0) {
                let mut rem = 0u32;
                for b in &mut num {
                    let cur = (rem << 8) | (*b as u32);
                    *b = (cur / 62) as u8;
                    rem = cur % 62;
                }
                out.push(ALPHABET[rem as usize]);
            }
            if out.is_empty() {
                return "0".to_owned();
            }
            out.reverse();
            String::from_utf8(out).unwrap()
        }
        fn push_tlv(buf: &mut Vec<u8>, tag: u8, val: &str) {
            buf.push(tag);
            buf.extend_from_slice(&(val.len() as u16).to_le_bytes());
            buf.extend_from_slice(val.as_bytes());
        }

        let infohash = [0xabu8; 20];
        let mut payload = Vec::new();
        payload.extend_from_slice(&infohash);
        push_tlv(&mut payload, 0, "FirstTitle");
        push_tlv(&mut payload, 0, "SecondTitleIgnored");
        push_tlv(&mut payload, 1, "https://example.com/poster.jpg");
        push_tlv(&mut payload, 2, "udp://tracker1.example:6969/announce");
        push_tlv(&mut payload, 2, "http://tracker2.example/announce");
        push_tlv(&mut payload, 3, "movie");
        payload.push(4); // TagSize
        payload.extend_from_slice(&42_000_000i64.to_le_bytes());
        push_tlv(&mut payload, 99, "unknown-future-tag");

        let compressed = miniz_oxide::deflate::compress_to_vec_zlib(&payload, 6);
        let link = format!("torrs://{}", encode_base62(&compressed));
        let parsed = parse_link(&link).expect("decode torrs://");
        assert_eq!(
            parsed.hash.as_deref(),
            Some("abababababababababababababababababababab")
        );
        assert_eq!(parsed.display_name.as_deref(), Some("FirstTitle"));
        assert_eq!(
            parsed.poster.as_deref(),
            Some("https://example.com/poster.jpg")
        );
        assert_eq!(parsed.category.as_deref(), Some("movie"));
        assert_eq!(parsed.trackers.len(), 2);
        assert!(
            parsed
                .normalized_url
                .starts_with("magnet:?xt=urn:btih:abab")
        );
        assert!(parsed.normalized_url.contains("tr=udp"));

        // Bare base62 (without torrs://) is NOT treated as torrs://.
        assert!(
            parse_link(&encode_base62(&compressed))
                .unwrap()
                .hash
                .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_stream_resolved_warm_cancels_preload_and_falls_back_on_stale_gen() {
        use sha1::{Digest, Sha1};

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), false)
                .expect("engine");

        let piece_len = 16 * 1024usize;
        let data = vec![0x55u8; piece_len];
        let hash_bytes = Sha1::digest(&data);
        let mut raw = Vec::new();
        raw.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name8:warm.bin12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        raw.extend_from_slice(&hash_bytes);
        raw.extend_from_slice(b"ee");
        let added = engine
            .add_torrent_bytes(Bytes::from(raw), "Warm", "", "", "", false)
            .await
            .expect("add");
        let hash = added.hash;

        // Seed active preload generation and verify non-probe play cancels it.
        let resolved = engine
            .resolve_file_for_stream(&hash, 1)
            .await
            .expect("resolve");
        let (tx, rx) = tokio::sync::watch::channel(false);
        {
            let entry_arc = engine.inner.torrents.get(&hash).unwrap().clone();
            let mut e = entry_arc.write();
            e.preload_cancel = Some(tx);
            e.preload_size = 4096;
        }
        let s = engine
            .open_stream_resolved(&hash, &resolved, 0, None)
            .await
            .expect("warm open_stream_resolved");
        assert!(*rx.borrow(), "non-probe play must cancel active preload");
        drop(s);

        // Stale entry_generation falls back transparently to open_stream_range.
        let mut stale = resolved;
        stale.entry_generation = stale.entry_generation.wrapping_add(1);
        let s2 = engine
            .open_stream_resolved(&hash, &stale, 0, None)
            .await
            .expect("stale gen fallback");
        drop(s2);
        engine.stop().await;
    }

    #[test]
    fn parse_link_multibyte_utf8_near_byte_8_does_not_panic() {
        // NB-0: multibyte characters straddling byte index 8 must never panic.
        let euro = parse_link("€€€€€€€€").expect("euro string");
        assert!(euro.hash.is_none());
        let cyr = parse_link("aФильм12345").expect("cyrillic string");
        assert!(cyr.hash.is_none());
        // Upper-case TORRS:// still dispatches case-insensitively to decode_torrshash.
        assert!(decode_torrshash("€€€€€€€€").is_err());
        assert!(parse_link("TORRS://").is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_duplicate_upload_with_failing_db_leaves_consistent_state() {
        use sha1::{Digest, Sha1};

        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), false)
                .expect("engine");

        let piece_len = 16 * 1024usize;
        let data = vec![0x66u8; piece_len];
        let digest = Sha1::digest(&data);
        let mut raw = Vec::new();
        raw.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name11:duprace.bin12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        raw.extend_from_slice(&digest);
        raw.extend_from_slice(b"ee");
        let raw_bytes = Bytes::from(raw);

        engine.inner.db.set_fail_upsert(true);
        let e1 = engine.clone();
        let e2 = engine.clone();
        let b1 = raw_bytes.clone();
        let b2 = raw_bytes.clone();
        let (r1, r2) = tokio::join!(
            e1.add_torrent_bytes(b1, "Race1", "", "", "", true),
            e2.add_torrent_bytes(b2, "Race2", "", "", "", true),
        );
        assert!(r1.is_err() || r2.is_err());
        engine.inner.db.set_fail_upsert(false);

        // Either completely rolled back or clean retry succeeds with consistent state.
        let ok = engine
            .add_torrent_bytes(raw_bytes, "Clean", "", "", "", true)
            .await
            .expect("clean retry after concurrent failure");
        let entry_arc = engine.inner.torrents.get(&ok.hash).expect("entry").clone();
        assert!(entry_arc.read().saved_in_db);
        assert!(entry_arc.read().handle.is_some());
        assert!(engine.get_ram_cache_for_hash(&ok.hash).is_some());
        engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn engine_stop_completes_cleanly_after_start_with_tracker_refresh() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let sets = Arc::new(RwLock::new(BTSets {
            trackers_list_url: "http://127.0.0.1:9/trackers.txt".to_owned(),
            ..BTSets::default()
        }));
        let engine = TorrEngine::new_with_mode(cfg, db, sets, false).expect("engine");
        engine.start().await.expect("start");
        tokio::time::timeout(Duration::from_secs(3), engine.stop())
            .await
            .expect("engine.stop must not block on background tracker refresh");
        assert!(engine.inner.stopped.load(Ordering::Acquire));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ensure_session_stopped_after_create_before_publish_returns_err() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let engine =
            TorrEngine::new_isolated_for_tests(cfg, db, Arc::new(RwLock::new(BTSets::default())))
                .expect("engine");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *engine.inner.ensure_session_barrier.lock() = Some((entered_tx, release_rx));

        let ensure_engine = engine.clone();
        let ensure_task = tokio::spawn(async move { ensure_engine.ensure_session().await });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("ensure_session must reach post-create barrier")
            .expect("entered_tx dropped");

        let stop_engine = engine.clone();
        let stop_task = tokio::spawn(async move {
            stop_engine.stop().await;
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !engine.inner.stopped.load(Ordering::Acquire) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "engine.stop must set stopped flag"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        release_tx.send(()).expect("release barrier");
        let ensure_res = ensure_task.await.expect("ensure join");
        assert!(
            ensure_res.is_err(),
            "ensure_session must return Err when stopped before publish"
        );
        stop_task.await.expect("stop join");
        assert!(
            engine.inner.session.read().is_none(),
            "stopped engine must never publish session"
        );
    }

    #[tokio::test]
    async fn preload_segments_fast_failure_drops_stalled_sibling() {
        let stall_timeout = Duration::from_secs(30);
        let head_fut = async { Err::<(), bool>(false) };
        let tail_fut = async {
            tokio::time::sleep(stall_timeout).await;
            Err::<(), bool>(true)
        };
        let res = tokio::time::timeout(
            Duration::from_secs(1),
            TorrEngine::run_preload_segments(head_fut, tail_fut, stall_timeout),
        )
        .await
        .expect("try_join! must drop stalled sibling immediately on fast error");
        assert_eq!(res, Err(false));
    }

    #[test]
    fn new_with_mode_propagates_list_raw_failure() {
        let dir = tempdir().expect("tempdir");
        let cfg = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        db.set_fail_list_raw(true);
        let err =
            TorrEngine::new_with_mode(cfg, db, Arc::new(RwLock::new(BTSets::default())), true)
                .err()
                .expect("new_with_mode must propagate list_raw failure");
        assert!(
            format!("{err:#}").contains("injected list_raw failure"),
            "unexpected error: {err:#}"
        );
    }
}
