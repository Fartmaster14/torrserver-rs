export enum TorrentStat {
  TorrentAdded = 0,
  TorrentGettingInfo = 1,
  TorrentPreload = 2,
  TorrentWorking = 3,
  TorrentClosed = 4,
  TorrentInDB = 5,
}

export interface TorrentFileStat {
  id: number;
  path: string;
  length: number;
}

export interface TorrentStatus {
  title: string;
  category: string;
  poster: string;
  data?: string;
  timestamp: number;
  name?: string;
  hash: string;
  torrs_hash?: string;
  stat: TorrentStat;
  stat_string: string;
  loaded_size?: number;
  torrent_size?: number;
  preloaded_bytes?: number;
  preload_size?: number;
  download_speed?: number;
  upload_speed?: number;
  total_peers?: number;
  pending_peers?: number;
  active_peers?: number;
  connected_seeders?: number;
  half_open_peers?: number;
  bytes_written?: number;
  bytes_written_data?: number;
  bytes_read?: number;
  bytes_read_data?: number;
  bytes_read_useful_data?: number;
  pieces_dirtied_good?: number;
  file_stats?: TorrentFileStat[];
}

export interface ItemState {
  Id: number;
  Length: number;
  Size: number;
  Completed: boolean;
  Priority: number;
}

export interface ReaderState {
  Start: number;
  End: number;
  Reader: number;
}

export interface CacheState {
  Hash: string;
  Capacity: number;
  Filled: number;
  PiecesLength: number;
  PiecesCount: number;
  Torrent?: TorrentStatus | null;
  Pieces: Record<string, ItemState>;
  Readers: ReaderState[];
}

export interface Viewed {
  hash: string;
  file_index: number;
  timecode: number;
}

export interface TorznabConfig {
  Host: string;
  Key: string;
  Name: string;
  Categories: string;
  CatType: 'default' | 'manual' | 'all';
}

export interface TMDBConfig {
  APIKey: string;
  APIURL: string;
  ImageURL: string;
  ImageURLRu: string;
}

export interface BTSets {
  CacheSize: number;
  ReaderReadAHead: number;
  PreloadCache: number;
  UseDisk: boolean;
  TorrentsSavePath: string;
  RemoveCacheOnDrop: boolean;
  ForceEncrypt: boolean;
  RetrackersMode: number;
  TrackersListURL: string;
  DefaultTrackers: string;
  TorrentDisconnectTimeout: number;
  EnableDebug: boolean;
  EnableDLNA: boolean;
  EnableBonjour: boolean;
  FriendlyName: string;
  EnableRutorSearch: boolean;
  EnableTorznabSearch: boolean;
  TorznabUrls: TorznabConfig[];
  TMDBSettings: TMDBConfig;
  EnableIPv6: boolean;
  DisableTCP: boolean;
  DisableUTP: boolean;
  DisableUPNP: boolean;
  DisableDHT: boolean;
  DisablePEX: boolean;
  DisableUpload: boolean;
  DownloadRateLimit: number;
  UploadRateLimit: number;
  ConnectionsLimit: number;
  PeersListenPort: number;
  EnableLPD: boolean;
  LPDIPv6: boolean;
  SslPort: number;
  SslCert: string;
  SslKey: string;
  ResponsiveMode: boolean;
  ShowFSActiveTorr: boolean;
  StoreSettingsInJson: boolean;
  StoreViewedInJson: boolean;
  TrackTimecode: boolean;
  MergeAllM3U: boolean;
  TorrServeCompat: boolean;
}

export interface SubtitleTrack {
  index: number;
  label: string;
  url: string;
}

export interface TlsRuntimeStatus {
  enabled: boolean;
  active: boolean;
  port: number;
  last_error?: string | null;
}

export interface AuthAccountsStatus {
  enabled: boolean;
  read_only: boolean;
  current_user?: string | null;
  users: string[];
}

export interface NetworkStatus {
  upnp_enabled: boolean;
  upnp_state: string;
  upnp_last_error?: string | null;
  upnp_error_count: number;
  upnp_success_count: number;
  upnp_last_attempt_unix?: number | null;
  mapped_port?: number | null;
  local_ip?: string | null;
  listen_port?: number | null;
  incoming_connections: number;
  active_peers: number;
  total_peers: number;
  dht_enabled: boolean;
  utp_enabled: boolean;
  tcp_enabled: boolean;
  tls?: TlsRuntimeStatus;
}

export interface PosterCandidate {
  poster: string;
  title: string;
  year?: string;
  source: string;
}

export interface ImportStats {
  imported_settings: boolean;
  imported_torrents: number;
  imported_viewed: number;
}

export interface UpdateCheckResult {
  current_version: string;
  latest_version: string;
  update_available: boolean;
  release_url: string;
  published_at: string;
  notes: string;
  asset_name?: string | null;
  asset_size?: number | null;
  has_checksums: boolean;
  can_self_update: boolean;
  self_update_reason?: string | null;
}

export interface UpdateApplyResult {
  status: string;
  version: string;
}
