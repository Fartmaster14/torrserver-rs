use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Default newline-separated fallback trackers matching `settings/btsets.go`.
pub const DEFAULT_TRACKERS_TEXT: &str = "\
http://retracker.local/announce
http://bt4.t-ru.org/ann?magnet
http://retracker.mgts.by:80/announce
http://tracker.city9x.com:2710/announce
http://tracker.electro-torrent.pl:80/announce
http://tracker.internetwarriors.net:1337/announce
http://tracker2.itzmx.com:6961/announce
udp://opentor.org:2710
udp://public.popcorn-tracker.org:6969/announce
udp://tracker.opentrackr.org:1337/announce
http://bt.svao-ix.ru/announce
udp://explodie.org:6969/announce";

pub const DEFAULT_CACHE_SIZE: i64 = 64 * 1024 * 1024;
pub const MAX_CACHE_SIZE: i64 = 16 * 1024 * 1024 * 1024;
pub const MAX_CONNECTIONS_LIMIT: i32 = 500;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CategoryType {
    #[default]
    Default,
    Manual,
    All,
    Other(String),
}

impl Serialize for CategoryType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Default => serializer.serialize_str("default"),
            Self::Manual => serializer.serialize_str("manual"),
            Self::All => serializer.serialize_str("all"),
            Self::Other(s) => serializer.serialize_str(s),
        }
    }
}

impl<'de> Deserialize<'de> for CategoryType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let Some(raw) = Option::<String>::deserialize(deserializer)? else {
            return Ok(Self::Default);
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(Self::Default);
        }
        match trimmed.to_ascii_lowercase().as_str() {
            "default" => Ok(Self::Default),
            "manual" => Ok(Self::Manual),
            "all" => Ok(Self::All),
            _ => Ok(Self::Other(raw)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TorznabConfig {
    #[serde(rename = "Host", default)]
    pub host: String,
    #[serde(rename = "Key", default)]
    pub key: String,
    #[serde(rename = "Name", default)]
    pub name: String,
    #[serde(rename = "Categories", default)]
    pub categories: String,
    #[serde(rename = "CatType", default)]
    pub cat_type: CategoryType,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TMDBConfig {
    #[serde(rename = "APIKey", default)]
    pub api_key: String,
    #[serde(rename = "APIURL", default = "default_tmdb_api_url")]
    pub api_url: String,
    #[serde(rename = "ImageURL", default = "default_tmdb_image_url")]
    pub image_url: String,
    #[serde(rename = "ImageURLRu", default = "default_tmdb_image_url_ru")]
    pub image_url_ru: String,
}

fn default_tmdb_api_url() -> String {
    "https://api.themoviedb.org".to_owned()
}

fn default_tmdb_image_url() -> String {
    "https://image.tmdb.org".to_owned()
}

fn default_tmdb_image_url_ru() -> String {
    "https://imagetmdb.com".to_owned()
}

impl Default for TMDBConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            api_url: default_tmdb_api_url(),
            image_url: default_tmdb_image_url(),
            image_url_ru: default_tmdb_image_url_ru(),
        }
    }
}

/// BitTorrent and server configuration matching Go `settings.BTSets` JSON tags.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BTSets {
    // Cache
    #[serde(rename = "CacheSize")]
    pub cache_size: i64,
    #[serde(rename = "ReaderReadAHead")]
    pub reader_read_a_head: i32,
    #[serde(rename = "PreloadCache")]
    pub preload_cache: i32,

    // Disk
    #[serde(rename = "UseDisk")]
    pub use_disk: bool,
    #[serde(rename = "TorrentsSavePath")]
    pub torrents_save_path: String,
    #[serde(rename = "RemoveCacheOnDrop")]
    pub remove_cache_on_drop: bool,

    // Torrent
    #[serde(rename = "ForceEncrypt")]
    pub force_encrypt: bool,
    #[serde(rename = "RetrackersMode")]
    pub retrackers_mode: i32,
    #[serde(rename = "TrackersListURL")]
    pub trackers_list_url: String,
    #[serde(rename = "DefaultTrackers")]
    pub default_trackers: String,
    #[serde(rename = "TorrentDisconnectTimeout")]
    pub torrent_disconnect_timeout: i32,
    #[serde(rename = "EnableDebug")]
    pub enable_debug: bool,

    // DLNA / Bonjour
    #[serde(rename = "EnableDLNA")]
    pub enable_dlna: bool,
    #[serde(rename = "EnableBonjour")]
    pub enable_bonjour: bool,
    #[serde(rename = "FriendlyName")]
    pub friendly_name: String,

    // Rutor
    #[serde(rename = "EnableRutorSearch")]
    pub enable_rutor_search: bool,

    // Torznab
    #[serde(rename = "EnableTorznabSearch")]
    pub enable_torznab_search: bool,
    #[serde(rename = "TorznabUrls", deserialize_with = "deserialize_null_default")]
    pub torznab_urls: Vec<TorznabConfig>,

    // TMDB
    #[serde(rename = "TMDBSettings", deserialize_with = "deserialize_null_default")]
    pub tmdb_settings: TMDBConfig,

    // BT Config
    #[serde(rename = "EnableIPv6")]
    pub enable_ipv6: bool,
    #[serde(rename = "DisableTCP")]
    pub disable_tcp: bool,
    #[serde(rename = "DisableUTP")]
    pub disable_utp: bool,
    #[serde(rename = "DisableUPNP")]
    pub disable_upnp: bool,
    #[serde(rename = "DisableDHT")]
    pub disable_dht: bool,
    #[serde(rename = "DisablePEX")]
    pub disable_pex: bool,
    #[serde(rename = "DisableUpload")]
    pub disable_upload: bool,
    #[serde(rename = "DownloadRateLimit")]
    pub download_rate_limit: i32,
    #[serde(rename = "UploadRateLimit")]
    pub upload_rate_limit: i32,
    #[serde(rename = "ConnectionsLimit")]
    pub connections_limit: i32,
    #[serde(rename = "PeersListenPort")]
    pub peers_listen_port: i32,

    // LPD
    #[serde(rename = "EnableLPD")]
    pub enable_lpd: bool,
    #[serde(rename = "LPDIPv6")]
    pub lpd_ipv6: bool,

    // HTTPS
    #[serde(rename = "SslPort")]
    pub ssl_port: i32,
    #[serde(rename = "SslCert")]
    pub ssl_cert: String,
    #[serde(rename = "SslKey")]
    pub ssl_key: String,

    // Reader
    #[serde(rename = "ResponsiveMode")]
    pub responsive_mode: bool,

    // FS
    #[serde(rename = "ShowFSActiveTorr")]
    pub show_fs_active_torr: bool,

    // Storage preferences
    #[serde(rename = "StoreSettingsInJson")]
    pub store_settings_in_json: bool,
    #[serde(rename = "StoreViewedInJson")]
    pub store_viewed_in_json: bool,

    // Viewed timecodes
    #[serde(rename = "TrackTimecode")]
    pub track_timecode: bool,

    // M3U
    #[serde(rename = "MergeAllM3U")]
    pub merge_all_m3u: bool,

    // Client compatibility (`/echo` MatriX prefix)
    #[serde(rename = "TorrServeCompat", deserialize_with = "deserialize_null_true")]
    pub torrserve_compat: bool,
}

fn canonicalize_object_keys(
    map: &mut serde_json::Map<String, serde_json::Value>,
    canonical_keys: &[&str],
) {
    let old = std::mem::take(map);
    let mut exact = Vec::new();
    let mut folded = Vec::new();
    for (k, v) in old {
        if let Some(&canon) = canonical_keys.iter().find(|&&c| c == k) {
            exact.push((canon.to_owned(), v));
        } else if let Some(&canon) = canonical_keys.iter().find(|&&c| c.eq_ignore_ascii_case(&k)) {
            folded.push((canon.to_owned(), v));
        } else {
            exact.push((k, v));
        }
    }
    // Insert case-folded matches first so exact-case keys always take precedence.
    for (k, v) in folded {
        map.entry(k).or_insert(v);
    }
    for (k, v) in exact {
        map.insert(k, v);
    }
}

/// Canonicalizes `BTSets`, `TMDBSettings`, and `TorznabUrls` JSON keys case-insensitively
/// with exact-case precedence, matching Go `encoding/json` behavior.
pub(crate) fn canonicalize_btsets_json(val: &mut serde_json::Value) {
    const BTSETS_KEYS: &[&str] = &[
        "CacheSize",
        "ReaderReadAHead",
        "PreloadCache",
        "UseDisk",
        "TorrentsSavePath",
        "RemoveCacheOnDrop",
        "ForceEncrypt",
        "RetrackersMode",
        "TrackersListURL",
        "DefaultTrackers",
        "TorrentDisconnectTimeout",
        "EnableDebug",
        "EnableDLNA",
        "EnableBonjour",
        "FriendlyName",
        "EnableRutorSearch",
        "EnableTorznabSearch",
        "TorznabUrls",
        "TMDBSettings",
        "EnableIPv6",
        "DisableTCP",
        "DisableUTP",
        "DisableUPNP",
        "DisableDHT",
        "DisablePEX",
        "DisableUpload",
        "DownloadRateLimit",
        "UploadRateLimit",
        "ConnectionsLimit",
        "PeersListenPort",
        "EnableLPD",
        "LPDIPv6",
        "SslPort",
        "SslCert",
        "SslKey",
        "ResponsiveMode",
        "ShowFSActiveTorr",
        "StoreSettingsInJson",
        "StoreViewedInJson",
        "TrackTimecode",
        "MergeAllM3U",
        "TorrServeCompat",
    ];
    const TMDB_KEYS: &[&str] = &["APIKey", "APIURL", "ImageURL", "ImageURLRu"];
    const TORZNAB_KEYS: &[&str] = &["Host", "Key", "Name", "Categories", "CatType"];

    let Some(root) = val.as_object_mut() else {
        return;
    };
    canonicalize_object_keys(root, BTSETS_KEYS);
    if let Some(serde_json::Value::Object(tmdb)) = root.get_mut("TMDBSettings") {
        canonicalize_object_keys(tmdb, TMDB_KEYS);
    }
    if let Some(serde_json::Value::Array(items)) = root.get_mut("TorznabUrls") {
        for item in items {
            if let serde_json::Value::Object(tz) = item {
                canonicalize_object_keys(tz, TORZNAB_KEYS);
            }
        }
    }
}

impl Default for BTSets {
    fn default() -> Self {
        Self {
            cache_size: DEFAULT_CACHE_SIZE,
            reader_read_a_head: 95,
            preload_cache: 50,
            use_disk: false,
            torrents_save_path: String::new(),
            remove_cache_on_drop: false,
            force_encrypt: false,
            retrackers_mode: 1,
            trackers_list_url: String::new(),
            default_trackers: DEFAULT_TRACKERS_TEXT.to_owned(),
            torrent_disconnect_timeout: 30,
            enable_debug: false,
            enable_dlna: false,
            enable_bonjour: true,
            friendly_name: String::new(),
            enable_rutor_search: false,
            enable_torznab_search: false,
            torznab_urls: Vec::new(),
            tmdb_settings: TMDBConfig::default(),
            enable_ipv6: false,
            disable_tcp: false,
            disable_utp: false,
            disable_upnp: false,
            disable_dht: false,
            disable_pex: false,
            disable_upload: false,
            download_rate_limit: 0,
            upload_rate_limit: 0,
            connections_limit: 25,
            peers_listen_port: 0,
            enable_lpd: true,
            lpd_ipv6: false,
            ssl_port: 0,
            ssl_cert: String::new(),
            ssl_key: String::new(),
            responsive_mode: true,
            show_fs_active_torr: true,
            store_settings_in_json: true,
            store_viewed_in_json: false,
            track_timecode: false,
            merge_all_m3u: false,
            torrserve_compat: true,
        }
    }
}

impl BTSets {
    /// Applies Go `SetBTSets` validation and failsafe bounds.
    pub fn normalize(&mut self) {
        if self.cache_size <= 0 {
            self.cache_size = DEFAULT_CACHE_SIZE;
        } else {
            self.cache_size = self.cache_size.min(MAX_CACHE_SIZE);
        }
        if self.connections_limit <= 0 {
            self.connections_limit = 25;
        } else {
            self.connections_limit = self.connections_limit.clamp(1, MAX_CONNECTIONS_LIMIT);
        }
        if self.torrent_disconnect_timeout <= 0 {
            self.torrent_disconnect_timeout = 30;
        }
        if self.disable_tcp && self.disable_utp {
            // Prevent unstartable StreamConnector configuration.
            self.disable_tcp = false;
        }
        self.reader_read_a_head = self.reader_read_a_head.clamp(5, 100);
        self.preload_cache = self.preload_cache.clamp(0, 100);
        self.ssl_port = self.ssl_port.clamp(0, 65535);
        if self.torrents_save_path.trim().is_empty() {
            self.use_disk = false;
        }
        if self.tmdb_settings.api_url.is_empty() {
            self.tmdb_settings = TMDBConfig::default();
        }
        if self.trackers_list_url.is_empty() && self.default_trackers.is_empty() {
            self.default_trackers = DEFAULT_TRACKERS_TEXT.to_owned();
        }
    }
}

/// Torrent lifecycle state matching Go `state.TorrentStat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum TorrentStat {
    TorrentAdded = 0,
    TorrentGettingInfo = 1,
    TorrentPreload = 2,
    TorrentWorking = 3,
    TorrentClosed = 4,
    TorrentInDB = 5,
}

impl TorrentStat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TorrentAdded => "Torrent added",
            Self::TorrentGettingInfo => "Torrent getting info",
            Self::TorrentPreload => "Torrent preload",
            Self::TorrentWorking => "Torrent working",
            Self::TorrentClosed => "Torrent closed",
            Self::TorrentInDB => "Torrent in db",
        }
    }
}

impl Serialize for TorrentStat {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_i32(*self as i32)
    }
}

impl<'de> Deserialize<'de> for TorrentStat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = i32::deserialize(deserializer)?;
        match value {
            0 => Ok(Self::TorrentAdded),
            1 => Ok(Self::TorrentGettingInfo),
            2 => Ok(Self::TorrentPreload),
            3 => Ok(Self::TorrentWorking),
            4 => Ok(Self::TorrentClosed),
            5 => Ok(Self::TorrentInDB),
            other => Err(serde::de::Error::custom(format!(
                "invalid TorrentStat: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TorrentFileStat {
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub id: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub length: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TorrentStatus {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub poster: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,
    #[serde(default)]
    pub timestamp: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub torrs_hash: String,
    pub stat: TorrentStat,
    #[serde(default)]
    pub stat_string: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub loaded_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub torrent_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub preloaded_bytes: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub preload_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub download_speed: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub upload_speed: f64,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub total_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub pending_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub active_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub connected_seeders: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub half_open_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_written: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_written_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read_useful_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_written: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read_useful: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read_wasted: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub pieces_dirtied_good: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub pieces_dirtied_bad: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub duration_seconds: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bit_rate: String,
    #[serde(default, skip_serializing_if = "is_empty_slice")]
    pub file_stats: Arc<[TorrentFileStat]>,
}

/// Persisted torrent metadata record stored in `redb`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentDBRecord {
    pub hash: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub poster: String,
    #[serde(default)]
    pub data: String,
    #[serde(default)]
    pub timestamp: i64,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub trackers: Vec<String>,
    #[serde(default, with = "serde_bytes_b64")]
    pub info_bytes: Bytes,
}

pub fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + serde::Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn deserialize_null_true<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

pub mod serde_bytes_b64 {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use bytes::Bytes;
    use serde::{Deserializer, Serializer, de};

    pub fn serialize<S>(bytes: &Bytes, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if bytes.is_empty() {
            serializer.serialize_str("")
        } else {
            serializer.serialize_str(&STANDARD.encode(bytes))
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Bytes, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BytesVisitor;

        impl<'de> de::Visitor<'de> for BytesVisitor {
            type Value = Bytes;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a base64 string or byte sequence")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if v.is_empty() {
                    return Ok(Bytes::new());
                }
                STANDARD
                    .decode(v)
                    .map(Bytes::from)
                    .map_err(de::Error::custom)
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Bytes::copy_from_slice(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
            {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(Bytes::from(out))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Bytes::new())
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(Bytes::new())
            }
        }

        deserializer.deserialize_any(BytesVisitor)
    }
}

impl TorrentDBRecord {
    pub fn to_status(&self) -> TorrentStatus {
        TorrentStatus {
            title: self.title.clone(),
            category: self.category.clone(),
            poster: self.poster.clone(),
            data: self.data.clone(),
            timestamp: self.timestamp,
            name: self.title.clone(),
            hash: self.hash.clone(),
            torrs_hash: String::new(),
            stat: TorrentStat::TorrentInDB,
            stat_string: TorrentStat::TorrentInDB.as_str().to_owned(),
            loaded_size: 0,
            torrent_size: self.size,
            preloaded_bytes: 0,
            preload_size: 0,
            download_speed: 0.0,
            upload_speed: 0.0,
            total_peers: 0,
            pending_peers: 0,
            active_peers: 0,
            connected_seeders: 0,
            half_open_peers: 0,
            bytes_written: 0,
            bytes_written_data: 0,
            bytes_read: 0,
            bytes_read_data: 0,
            bytes_read_useful_data: 0,
            chunks_written: 0,
            chunks_read: 0,
            chunks_read_useful: 0,
            chunks_read_wasted: 0,
            pieces_dirtied_good: 0,
            pieces_dirtied_bad: 0,
            duration_seconds: 0.0,
            bit_rate: String::new(),
            file_stats: Arc::from([]),
        }
    }
}

/// Piece cache telemetry matching Go `storage/state.CacheState` PascalCase JSON keys.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheState {
    #[serde(rename = "Hash")]
    pub hash: String,
    #[serde(rename = "Capacity")]
    pub capacity: i64,
    #[serde(rename = "Filled")]
    pub filled: i64,
    #[serde(rename = "PiecesLength")]
    pub pieces_length: i64,
    #[serde(rename = "PiecesCount")]
    pub pieces_count: i32,
    #[serde(rename = "Torrent")]
    pub torrent: Option<TorrentStatus>,
    #[serde(rename = "Pieces")]
    pub pieces: std::collections::BTreeMap<i32, ItemState>,
    #[serde(rename = "Readers")]
    pub readers: Vec<ReaderState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemState {
    #[serde(rename = "Id")]
    pub id: i32,
    #[serde(rename = "Length")]
    pub length: i64,
    #[serde(rename = "Size")]
    pub size: i64,
    #[serde(rename = "Completed")]
    pub completed: bool,
    #[serde(rename = "Priority")]
    pub priority: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReaderState {
    #[serde(rename = "Start")]
    pub start: i32,
    #[serde(rename = "End")]
    pub end: i32,
    #[serde(rename = "Reader")]
    pub reader: i32,
}

/// Viewed file entry matching Go `settings.Viewed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Viewed {
    #[serde(default)]
    pub hash: String,
    #[serde(default)]
    pub file_index: i32,
    #[serde(default)]
    pub timecode: f64,
}

/// WAF lists payload matching Go `/waf` API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WafLists {
    #[serde(default)]
    pub whitelist: String,
    #[serde(default)]
    pub blacklist: String,
    #[serde(default)]
    pub referers: String,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

fn is_empty_slice<T>(v: &[T]) -> bool {
    v.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn btsets_partial_json_parity_with_go() {
        let go_payload = r#"{"CacheSize":67108864,"TrackTimecode":true}"#;
        let mut parsed: BTSets =
            serde_json::from_str(go_payload).expect("partial BTSets JSON should deserialize");
        assert_eq!(parsed.cache_size, 67_108_864);
        assert!(parsed.track_timecode);
        assert_eq!(parsed.reader_read_a_head, 95);
        assert!(parsed.enable_bonjour);

        parsed.reader_read_a_head = 1;
        parsed.preload_cache = 200;
        parsed.torrents_save_path.clear();
        parsed.use_disk = true;
        parsed.normalize();
        assert_eq!(parsed.reader_read_a_head, 5);
        assert_eq!(parsed.preload_cache, 100);
        assert!(!parsed.use_disk);
    }

    #[test]
    fn btsets_serializes_with_pascal_case_keys() {
        let sets = BTSets::default();
        let val = serde_json::to_value(&sets).expect("BTSets serialize");
        assert_eq!(val["CacheSize"], DEFAULT_CACHE_SIZE);
        assert_eq!(val["ReaderReadAHead"], 95);
        assert_eq!(val["PreloadCache"], 50);
        assert_eq!(val["TMDBSettings"]["APIURL"], "https://api.themoviedb.org");
        assert_eq!(val["StoreSettingsInJson"], true);
        assert_eq!(val["TorrServeCompat"], true);
    }

    #[test]
    fn torrent_status_and_cache_state_json_tags_match_go() {
        let record = TorrentDBRecord {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            title: "Sample".to_owned(),
            category: "movie".to_owned(),
            poster: "https://example.com/p.jpg".to_owned(),
            data: String::new(),
            timestamp: 1_700_000_000,
            size: 1024,
            trackers: vec![],
            info_bytes: Bytes::new(),
        };
        let st = record.to_status();
        let json = serde_json::to_value(&st).expect("TorrentStatus serialize");
        assert_eq!(json["stat"], 5);
        assert_eq!(json["stat_string"], "Torrent in db");
        assert_eq!(json["torrent_size"], 1024);
        assert!(
            json.get("file_stats").is_none(),
            "empty file_stats Arc<[TorrentFileStat]> must be omitted like Go omitempty"
        );

        let mut st_with_files = st.clone();
        st_with_files.file_stats = Arc::from([TorrentFileStat {
            id: 1,
            path: "Sample.mkv".to_owned(),
            length: 1024,
        }]);
        let json_with_files = serde_json::to_value(&st_with_files).expect("TorrentStatus files");
        assert_eq!(json_with_files["file_stats"][0]["id"], 1);
        assert_eq!(json_with_files["file_stats"][0]["path"], "Sample.mkv");
        assert_eq!(json_with_files["file_stats"][0]["length"], 1024);

        let cache = CacheState {
            hash: record.hash.clone(),
            capacity: 67_108_864,
            filled: 1024,
            pieces_length: 524_288,
            pieces_count: 10,
            torrent: Some(st),
            pieces: [(
                0,
                ItemState {
                    id: 0,
                    length: 524_288,
                    size: 524_288,
                    completed: true,
                    priority: 5,
                },
            )]
            .into_iter()
            .collect(),
            readers: vec![ReaderState {
                start: 0,
                end: 4,
                reader: 1,
            }],
        };
        let cjson = serde_json::to_value(&cache).expect("CacheState serialize");
        assert_eq!(cjson["PiecesCount"], 10);
        assert_eq!(cjson["Pieces"]["0"]["Completed"], true);
        assert_eq!(cjson["Readers"][0]["Reader"], 1);
    }

    #[test]
    fn info_bytes_serializes_as_compact_base64_and_reads_legacy_array() {
        let raw_vec: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
        let payload = Bytes::from(raw_vec.clone());
        let rec = TorrentDBRecord {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            title: "CompactTest".to_owned(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 1,
            size: 1024,
            trackers: vec![],
            info_bytes: payload.clone(),
        };
        let compact_json = serde_json::to_vec(&rec).expect("serialize compact");
        let val: serde_json::Value = serde_json::from_slice(&compact_json).expect("value");
        assert!(val["info_bytes"].is_string());

        let parsed_compact: TorrentDBRecord =
            serde_json::from_slice(&compact_json).expect("parse compact");
        assert_eq!(parsed_compact.info_bytes, payload);

        let legacy_json = serde_json::json!({
            "hash": rec.hash,
            "title": "Legacy",
            "info_bytes": raw_vec,
        });
        let legacy_bytes = serde_json::to_vec(&legacy_json).expect("legacy json");
        assert!(compact_json.len() * 2 < legacy_bytes.len());
        let parsed_legacy: TorrentDBRecord =
            serde_json::from_slice(&legacy_bytes).expect("parse legacy [u8]");
        assert_eq!(parsed_legacy.info_bytes, payload);
    }

    #[test]
    fn btsets_accepts_null_torznab_urls_from_go_config_db() {
        let raw = r#"{"CacheSize":1073741824,"TorznabUrls":null,"TMDBSettings":null,"PeersListenPort":65524,"TorrServeCompat":null}"#;
        let sets: BTSets = serde_json::from_str(raw).expect("parse Go BTSets with nulls");
        assert_eq!(sets.cache_size, 1_073_741_824);
        assert!(sets.torznab_urls.is_empty());
        assert_eq!(sets.peers_listen_port, 65524);
        assert!(sets.torrserve_compat);
    }

    #[test]
    fn category_type_accepts_empty_string_and_preserves_unknown_strings() {
        let raw = r#"{"TorznabUrls":[{"Host":"https://jackett.local","CatType":""},{"Host":"https://prowlarr.local","CatType":"custom-tv"},{"Host":"https://m.local","CatType":"manual"}]}"#;
        let sets: BTSets = serde_json::from_str(raw).expect("parse TorznabUrls CatType variants");
        assert_eq!(sets.torznab_urls.len(), 3);
        assert_eq!(sets.torznab_urls[0].cat_type, CategoryType::Default);
        assert_eq!(
            sets.torznab_urls[1].cat_type,
            CategoryType::Other("custom-tv".to_owned())
        );
        assert_eq!(sets.torznab_urls[2].cat_type, CategoryType::Manual);

        let rt_json = serde_json::to_string(&sets).expect("serialize");
        let rt: BTSets = serde_json::from_str(&rt_json).expect("roundtrip");
        assert_eq!(rt.torznab_urls[0].cat_type, CategoryType::Default);
        assert_eq!(
            rt.torznab_urls[1].cat_type,
            CategoryType::Other("custom-tv".to_owned())
        );
    }
}
