import { useEffect, useRef, useState } from 'preact/hooks';
import { api } from '../api';
import type { BTSets, CacheState, TorrentFileStat, TorrentStatus, Viewed } from '../types';
import {
  buildStreamUrl,
  fileBasename,
  formatBytes,
  formatSpeed,
  groupFilesBySeason,
  isPlayableFile,
  isVideoFile,
  statLabelKey,
} from '../utils/format';
import { t, type Lang } from '../i18n';
import { CacheCanvas } from './CacheCanvas';
import {
  Activity,
  ArrowDown,
  Check,
  Copy,
  Film,
  ListMusic,
  Play,
  RotateCcw,
  X,
} from './Icons';
import { PosterImage } from './PosterImage';

interface DetailsModalProps {
  torrent: TorrentStatus;
  initialTab?: 'files' | 'cache';
  settings: BTSets | null;
  mediaBase: string;
  lang: Lang;
  onClose: () => void;
  onPlayFile: (file: TorrentFileStat, timecode: number) => void;
  onRefresh: () => void;
  onNotify: (msg: string, isError?: boolean) => void;
}

export function DetailsModal({
  torrent,
  initialTab = 'files',
  settings,
  mediaBase,
  lang,
  onClose,
  onPlayFile,
  onRefresh,
  onNotify,
}: DetailsModalProps) {
  const [cache, setCache] = useState<CacheState | null>(null);
  const [fetchedTorrent, setFetchedTorrent] = useState<TorrentStatus | null>(null);
  const [viewed, setViewed] = useState<Viewed[]>([]);
  const [mainTab, setMainTab] = useState<'files' | 'cache'>(initialTab);
  const [fileFilter, setFileFilter] = useState<'playable' | 'all'>('playable');

  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const onRefreshRef = useRef(onRefresh);
  onRefreshRef.current = onRefresh;

  useEffect(() => {
    setFetchedTorrent(null);
    let active = true;
    let needMetadata = (torrent.file_stats ?? []).length === 0;
    let tick = 0;
    const poll = async () => {
      const fetchTor = needMetadata && tick % 10 === 0;
      tick += 1;
      try {
        const [c, v, tor] = await Promise.all([
          api.getCache(torrent.hash),
          api.listViewed(torrent.hash),
          fetchTor ? api.getTorrent(torrent.hash) : Promise.resolve(null),
        ]);
        if (!active) return;
        setCache(c);
        setViewed(v);
        if (tor) {
          setFetchedTorrent(tor);
          if ((tor.file_stats ?? []).length > 0) {
            needMetadata = false;
            onRefreshRef.current();
          }
        }
      } catch {
        // ignore transient poll failures
      }
    };
    void poll();
    const timer = window.setInterval(poll, 100);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [torrent.hash]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  const liveTorrent = cache?.Torrent ?? fetchedTorrent ?? torrent;
  const allFiles = liveTorrent.file_stats ?? [];
  const playableFiles = allFiles.filter((f) => isPlayableFile(f.path));
  const shownFiles =
    fileFilter === 'playable' && playableFiles.length > 0 ? playableFiles : allFiles;
  const groups = groupFilesBySeason(shownFiles);

  const cacheCap = cache?.Capacity ?? settings?.CacheSize ?? 64 * 1024 * 1024;
  const filled = cache?.Filled ?? liveTorrent.loaded_size ?? 0;
  const fillRatio = cacheCap > 0 ? Math.min(100, Math.round((filled / cacheCap) * 100)) : 0;

  const viewedMap = new Map<number, Viewed>();
  for (const v of viewed) viewedMap.set(v.file_index, v);

  const toggleViewed = async (fileId: number) => {
    try {
      if (viewedMap.has(fileId)) {
        await api.clearViewed(liveTorrent.hash, fileId);
        setViewed((prev) => prev.filter((x) => x.file_index !== fileId));
      } else {
        await api.markViewed(liveTorrent.hash, fileId, 0);
        setViewed((prev) => [...prev, { hash: liveTorrent.hash, file_index: fileId, timecode: 0 }]);
      }
    } catch (err) {
      onNotify(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCopy = async (text: string, msgKey: 'copiedLink' | 'copiedMagnet') => {
    await navigator.clipboard.writeText(text).catch(() => {});
    onNotify(t(lang, msgKey));
  };

  const activeWindowText =
    cache?.Readers && cache.Readers.length > 0
      ? cache.Readers.map((r) => `#${r.Reader} [${r.Start}–${r.End}]`).join(', ')
      : '—';

  return (
    <div
      className="fixed inset-0 z-40 flex items-center justify-center bg-black/60 p-3 sm:p-5 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCloseRef.current();
      }}
    >
      <div className="m3-dialog-enter w-full max-w-4xl max-h-[85vh] rounded-[28px] bg-[var(--md-surface-high)] shadow-2xl flex flex-col overflow-hidden">
        {/* Header */}
        <div className="flex items-start justify-between gap-4 px-6 pt-5 pb-4">
          <div className="flex items-center gap-3.5 min-w-0">
            <div className="w-12 h-16 rounded-xl overflow-hidden shrink-0 bg-[var(--md-primary-container)]/40 flex items-center justify-center text-[var(--md-on-primary-container)]">
              <PosterImage
                src={liveTorrent.poster}
                alt=""
                fallback={<Film className="w-5 h-5" />}
              />
            </div>
            <div className="min-w-0">
              <h2 className="text-base sm:text-lg font-semibold text-[var(--md-on-surface)] truncate">
                {liveTorrent.title || liveTorrent.name || liveTorrent.hash}
              </h2>
              <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-[var(--md-on-surface-variant)] tabular-nums">
                <span className="px-2.5 py-0.5 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-semibold">
                  {t(lang, statLabelKey(liveTorrent.stat))}
                </span>
                <span>{formatBytes(liveTorrent.torrent_size)}</span>
                <span className="font-mono text-[11px] opacity-75 truncate max-w-[210px]">
                  {liveTorrent.hash}
                </span>
              </div>
            </div>
          </div>

          <button
            type="button"
            onClick={() => onCloseRef.current()}
            aria-label={t(lang, 'close')}
            className="p-2 rounded-full text-[var(--md-on-surface-variant)] hover:bg-[var(--md-surface-highest)] cursor-pointer"
          >
            <X className="w-5 h-5" />
          </button>
        </div>

        {/* M3 Segmented Primary Tabs */}
        <div className="px-6 pb-3 flex flex-wrap items-center justify-between gap-3">
          <div className="inline-grid grid-cols-2 p-1 rounded-full bg-[var(--md-surface)]">
            <button
              type="button"
              onClick={() => setMainTab('files')}
              className={`inline-flex items-center justify-center gap-1.5 px-4 py-1.5 rounded-full text-xs font-semibold transition cursor-pointer ${
                mainTab === 'files'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <Play className="w-3.5 h-3.5" />
              {t(lang, 'tabFiles')} ({allFiles.length})
            </button>
            <button
              type="button"
              onClick={() => setMainTab('cache')}
              className={`inline-flex items-center justify-center gap-1.5 px-4 py-1.5 rounded-full text-xs font-semibold transition cursor-pointer ${
                mainTab === 'cache'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <Activity className="w-3.5 h-3.5" />
              {t(lang, 'tabCache')}
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-1.5 text-xs">
            <a
              href={`/playlist?hash=${encodeURIComponent(liveTorrent.hash)}`}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] font-medium text-[var(--md-on-surface)]"
            >
              <ListMusic className="w-3.5 h-3.5 text-[var(--md-primary)]" />
              {t(lang, 'm3uFull')}
            </a>
            <button
              type="button"
              onClick={() =>
                void handleCopy(
                  `magnet:?xt=urn:btih:${liveTorrent.hash}&dn=${encodeURIComponent(
                    liveTorrent.title || liveTorrent.name || '',
                  )}`,
                  'copiedMagnet',
                )
              }
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] font-medium text-[var(--md-on-surface)] cursor-pointer"
            >
              <Copy className="w-3.5 h-3.5" />
              {t(lang, 'copyMagnet')}
            </button>
            <button
              type="button"
              onClick={async () => {
                await api.dropTorrent(liveTorrent.hash);
                onNotify(t(lang, 'cacheDropped'));
                onRefresh();
              }}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] font-medium text-amber-400 cursor-pointer"
            >
              <RotateCcw className="w-3.5 h-3.5" />
              {t(lang, 'drop')}
            </button>
          </div>
        </div>

        {/* Content Body */}
        <div className="flex-1 overflow-y-auto px-6 pb-6 space-y-4">
          {mainTab === 'files' ? (
            <>
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex gap-1.5 text-xs">
                  <button
                    type="button"
                    onClick={() => setFileFilter('playable')}
                    className={`px-3 py-1 rounded-full font-medium cursor-pointer transition ${
                      fileFilter === 'playable'
                        ? 'bg-[var(--md-primary)] text-[var(--md-on-primary)]'
                        : 'bg-[var(--md-surface)] text-[var(--md-on-surface-variant)]'
                    }`}
                  >
                    {t(lang, 'playableFiles')} ({playableFiles.length})
                  </button>
                  <button
                    type="button"
                    onClick={() => setFileFilter('all')}
                    className={`px-3 py-1 rounded-full font-medium cursor-pointer transition ${
                      fileFilter === 'all'
                        ? 'bg-[var(--md-primary)] text-[var(--md-on-primary)]'
                        : 'bg-[var(--md-surface)] text-[var(--md-on-surface-variant)]'
                    }`}
                  >
                    {t(lang, 'allFiles')} ({allFiles.length})
                  </button>
                </div>

                {viewed.length > 0 && (
                  <button
                    type="button"
                    onClick={async () => {
                      await api.clearViewed(liveTorrent.hash, -1);
                      setViewed([]);
                    }}
                    className="px-3 py-1 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] text-xs font-medium text-[var(--md-on-surface-variant)] cursor-pointer"
                  >
                    {t(lang, 'clearViewed')}
                  </button>
                )}
              </div>

              <div className="space-y-4">
                {groups.length === 0 ? (
                  <div className="rounded-2xl bg-[var(--md-surface)] p-6 text-center space-y-3">
                    <p className="text-sm text-[var(--md-on-surface-variant)]">
                      {t(lang, 'fetchingFilesHint')}
                    </p>
                    <button
                      type="button"
                      onClick={() => {
                        void api.getTorrent(liveTorrent.hash).then((tor) => {
                          if (tor) setFetchedTorrent(tor);
                        });
                      }}
                      className="inline-flex items-center gap-1.5 px-4 py-1.5 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] text-xs font-semibold cursor-pointer"
                    >
                      <RotateCcw className="w-3.5 h-3.5" />
                      {t(lang, 'retryFetchFiles')}
                    </button>
                  </div>
                ) : (
                  groups.map((grp, gIdx) => (
                  <div key={grp.seasonLabel ?? `grp-${gIdx}`} className="space-y-2">
                    {grp.seasonLabel && (
                      <div className="text-xs font-semibold uppercase tracking-wider text-[var(--md-primary)] px-1">
                        {grp.seasonLabel}
                      </div>
                    )}
                    {grp.files.map((f) => {
                      const v = viewedMap.get(f.id);
                      const streamUrl = buildStreamUrl(mediaBase, liveTorrent.hash, f);
                      const playable = isVideoFile(f.path) || isPlayableFile(f.path);
                      return (
                        <div
                          key={f.id}
                          className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 rounded-2xl bg-[var(--md-surface)] px-4 py-3"
                        >
                          <div className="flex items-center gap-2.5 min-w-0">
                            <span className="text-xs font-mono tabular-nums text-[var(--md-on-surface-variant)] shrink-0">
                              #{f.id}
                            </span>
                            <span className="text-sm font-medium text-[var(--md-on-surface)] truncate">
                              {fileBasename(f.path)}
                            </span>
                            <span className="text-xs tabular-nums text-[var(--md-on-surface-variant)] shrink-0">
                              {formatBytes(f.length)}
                            </span>
                          </div>

                          <div className="flex flex-wrap items-center gap-1.5 text-xs shrink-0">
                            <button
                              type="button"
                              onClick={() => void toggleViewed(f.id)}
                              className={`inline-flex items-center gap-1 px-2.5 py-1 rounded-full font-medium transition cursor-pointer ${
                                v
                                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                                  : 'bg-[var(--md-surface-high)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
                              }`}
                            >
                              <Check className="w-3 h-3" />
                              {v ? t(lang, 'viewed') : t(lang, 'markViewed')}
                            </button>

                            {playable && (
                              <button
                                type="button"
                                onClick={() => onPlayFile(f, v?.timecode ?? 0)}
                                className="inline-flex items-center gap-1 px-3.5 py-1 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] hover:opacity-90 font-semibold cursor-pointer"
                              >
                                <Play className="w-3.5 h-3.5 fill-current" />
                                {t(lang, 'play')}
                              </button>
                            )}

                            <button
                              type="button"
                              onClick={() => {
                                void api.preloadFile(liveTorrent.hash, f.id);
                                onNotify(t(lang, 'preload'));
                              }}
                              title={t(lang, 'preload')}
                              className="p-1.5 rounded-full bg-[var(--md-surface-high)] hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] cursor-pointer"
                            >
                              <ArrowDown className="w-3.5 h-3.5" />
                            </button>

                            <button
                              type="button"
                              onClick={() => void handleCopy(streamUrl, 'copiedLink')}
                              title={t(lang, 'copyLink')}
                              className="inline-flex items-center gap-1 px-2.5 py-1 rounded-full bg-[var(--md-surface-high)] hover:bg-[var(--md-surface-highest)] font-medium text-[var(--md-on-surface)] cursor-pointer"
                            >
                              <Copy className="w-3 h-3" />
                              URL
                            </button>

                            <a
                              href={`vlc://${streamUrl}`}
                              className="px-2.5 py-1 rounded-full bg-orange-500/15 text-orange-400 hover:bg-orange-500/25 font-medium"
                            >
                              VLC
                            </a>
                          </div>
                        </div>
                      );
                    })}
                  </div>
                ))
                )}
              </div>
            </>
          ) : (
            <div className="space-y-4">
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-xs tabular-nums">
                <div className="rounded-2xl bg-[var(--md-surface)] p-3.5">
                  <div className="text-[var(--md-on-surface-variant)]">
                    {t(lang, 'preloadBuffer')}
                  </div>
                  <div className="text-sm font-semibold text-[var(--md-on-surface)] mt-1">
                    {formatBytes(filled)} / {formatBytes(cacheCap)}
                  </div>
                </div>
                <div className="rounded-2xl bg-[var(--md-surface)] p-3.5">
                  <div className="text-[var(--md-on-surface-variant)]">
                    {t(lang, 'readAheadWindow')}
                  </div>
                  <div className="text-sm font-semibold text-[var(--md-on-surface)] mt-1 truncate">
                    {activeWindowText}
                  </div>
                </div>
                <div className="rounded-2xl bg-[var(--md-surface)] p-3.5">
                  <div className="text-[var(--md-on-surface-variant)]">{t(lang, 'peers')}</div>
                  <div className="text-sm font-semibold text-[var(--md-on-surface)] mt-1">
                    {liveTorrent.active_peers ?? 0} / {liveTorrent.total_peers ?? 0} [
                    {liveTorrent.connected_seeders ?? 0}]
                  </div>
                </div>
                <div className="rounded-2xl bg-[var(--md-surface)] p-3.5">
                  <div className="text-[var(--md-on-surface-variant)]">
                    {t(lang, 'dlSpeed')} / {t(lang, 'ulSpeed')}
                  </div>
                  <div className="text-sm font-semibold text-[var(--md-primary)] mt-1">
                    {formatSpeed(liveTorrent.download_speed)} ·{' '}
                    <span className="text-[var(--md-on-surface-variant)]">
                      {formatSpeed(liveTorrent.upload_speed)}
                    </span>
                  </div>
                </div>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-3.5 space-y-1.5">
                <div className="flex justify-between text-xs tabular-nums">
                  <span className="text-[var(--md-on-surface-variant)]">
                    {t(lang, 'preloadBuffer')}
                  </span>
                  <span className="font-semibold text-[var(--md-on-surface)]">{fillRatio}%</span>
                </div>
                <div className="h-2 rounded-full bg-[var(--md-surface-highest)] overflow-hidden">
                  <div
                    className="h-full rounded-full bg-[var(--md-primary)] transition-all duration-150"
                    style={{ width: `${fillRatio}%` }}
                  />
                </div>
              </div>

              <CacheCanvas cache={cache} lang={lang} />
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
