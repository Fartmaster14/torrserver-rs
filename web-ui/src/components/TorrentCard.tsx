import { TorrentStat, type TorrentStatus } from '../types';
import {
  buildStreamUrl,
  formatBytes,
  formatSpeed,
  isPlayableFile,
  parseTitleMeta,
  statLabelKey,
} from '../utils/format';
import { t, type Lang } from '../i18n';
import {
  Activity,
  ArrowDown,
  Copy,
  Film,
  ListMusic,
  Pencil,
  Play,
  RotateCcw,
  Trash2,
  Users,
} from './Icons';
import { PosterImage } from './PosterImage';

interface TorrentCardProps {
  torrent: TorrentStatus;
  mediaBase: string;
  lang: Lang;
  onOpenFiles: (tor: TorrentStatus) => void;
  onOpenCache: (tor: TorrentStatus) => void;
  onEdit: (tor: TorrentStatus) => void;
  onDropCache: (hash: string) => void;
  onRemove: (tor: TorrentStatus) => void;
  onCopyLink: (text: string, isMagnet: boolean) => void;
}

function statusPillStyle(stat: TorrentStat): string {
  switch (stat) {
    case TorrentStat.TorrentWorking:
      return 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]';
    case TorrentStat.TorrentPreload:
      return 'bg-amber-500/20 text-amber-400';
    case TorrentStat.TorrentGettingInfo:
      return 'bg-sky-500/20 text-sky-400';
    case TorrentStat.TorrentClosed:
      return 'bg-[var(--md-error-container)] text-[var(--md-on-error-container)]';
    default:
      return 'bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)]';
  }
}

export function TorrentCard({
  torrent,
  mediaBase,
  lang,
  onOpenFiles,
  onOpenCache,
  onEdit,
  onDropCache,
  onRemove,
  onCopyLink,
}: TorrentCardProps) {
  const displayTitle = torrent.title || torrent.name || torrent.hash;
  const meta = parseTitleMeta(displayTitle);
  const firstMedia = (torrent.file_stats ?? []).find((f) => isPlayableFile(f.path));

  const isPreloading = (torrent.preload_size ?? 0) > 0;
  const fallbackCapacity = torrent.torrent_size && torrent.torrent_size > 0
    ? Math.min(torrent.torrent_size, 64 * 1024 * 1024)
    : 64 * 1024 * 1024;
  const preloadGoal = isPreloading ? torrent.preload_size! : fallbackCapacity;
  const filled = torrent.loaded_size ?? 0;
  const progressNumerator = isPreloading ? (torrent.preloaded_bytes ?? 0) : filled;
  const progressPct =
    progressNumerator > 0 && preloadGoal > 0
      ? Math.min(100, Math.round((progressNumerator / preloadGoal) * 100))
      : 0;

  const handleCopyQuick = () => {
    if (firstMedia) {
      onCopyLink(buildStreamUrl(mediaBase, torrent.hash, firstMedia), false);
    } else {
      const mag = `magnet:?xt=urn:btih:${torrent.hash}&dn=${encodeURIComponent(displayTitle)}`;
      onCopyLink(mag, true);
    }
  };

  return (
    <article className="group rounded-2xl bg-[var(--md-surface)] hover:bg-[var(--md-surface-high)] transition-colors duration-150 p-4 flex gap-4 shadow-xs overflow-hidden">
      <button
        type="button"
        onClick={() => onOpenFiles(torrent)}
        aria-label={meta.clean}
        className="relative shrink-0 w-24 h-36 rounded-xl overflow-hidden bg-gradient-to-br from-[var(--md-primary-container)]/50 to-[var(--md-surface-highest)] flex flex-col items-center justify-center text-[var(--md-on-primary-container)] cursor-pointer"
      >
        {torrent.poster ? (
          <PosterImage
            src={torrent.poster}
            alt={meta.clean}
            fallback={
              <div className="flex flex-col items-center gap-1.5 opacity-80">
                <Film className="w-7 h-7" />
                {meta.tags[0] && (
                  <span className="text-[10px] font-bold tracking-wider uppercase">{meta.tags[0]}</span>
                )}
              </div>
            }
          />
        ) : (
          <div className="flex flex-col items-center gap-1.5 opacity-80">
            <Film className="w-7 h-7" />
            {meta.tags[0] && (
              <span className="text-[10px] font-bold tracking-wider uppercase">{meta.tags[0]}</span>
            )}
          </div>
        )}
      </button>

      <div className="flex-1 min-w-0 flex flex-col justify-between">
        <div className="space-y-2">
          <div className="flex items-start justify-between gap-2">
            <button
              type="button"
              onClick={() => onOpenFiles(torrent)}
              className="w-full text-left font-medium text-base leading-snug text-[var(--md-on-surface)] line-clamp-2 [overflow-wrap:anywhere] hover:text-[var(--md-primary)] transition-colors cursor-pointer"
            >
              {meta.clean}
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-1.5 text-xs text-[var(--md-on-surface-variant)] tabular-nums">
            <span
              className={`px-2.5 py-0.5 rounded-full text-[11px] font-semibold ${statusPillStyle(
                torrent.stat,
              )}`}
            >
              {t(lang, statLabelKey(torrent.stat))}
            </span>
            <span className="font-medium text-[var(--md-on-surface)]">
              {formatBytes(torrent.torrent_size)}
            </span>
            {torrent.category && (
              <span className="px-2 py-0.5 rounded-full bg-[var(--md-surface-highest)] text-[11px] uppercase font-medium">
                {torrent.category}
              </span>
            )}
            {(torrent.total_peers ?? 0) > 0 && (
              <span className="inline-flex items-center gap-1">
                <Users className="w-3.5 h-3.5 opacity-75" />
                {torrent.active_peers ?? 0}/{torrent.total_peers ?? 0}
              </span>
            )}
            {(torrent.download_speed ?? 0) > 0 && (
              <span className="inline-flex items-center gap-0.5 text-[var(--md-primary)] font-semibold">
                <ArrowDown className="w-3.5 h-3.5" />
                {formatSpeed(torrent.download_speed)}
              </span>
            )}
          </div>

          <div className="h-[3px] w-full rounded-full bg-[var(--md-surface-highest)] overflow-hidden">
            <div
              className="h-full rounded-full bg-[var(--md-primary)] transition-all duration-300"
              style={{ width: `${progressPct}%` }}
            />
          </div>
        </div>

        <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
          <button
            type="button"
            onClick={() => onOpenFiles(torrent)}
            className="inline-flex items-center gap-1.5 px-4 py-1.5 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] hover:opacity-90 text-xs font-semibold transition cursor-pointer"
          >
            <Play className="w-3.5 h-3.5 fill-current" />
            {t(lang, 'filesPlay')}
          </button>

          <div className="flex items-center gap-0.5 text-[var(--md-on-surface-variant)]">
            <button
              type="button"
              onClick={() => onOpenCache(torrent)}
              title={t(lang, 'cacheMap')}
              className="p-2 rounded-full hover:bg-[var(--md-surface-highest)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <Activity className="w-4 h-4" />
            </button>
            <a
              href={`/playlist?hash=${encodeURIComponent(torrent.hash)}`}
              title={t(lang, 'playlist')}
              className="p-2 rounded-full hover:bg-[var(--md-surface-highest)] hover:text-[var(--md-on-surface)] transition"
            >
              <ListMusic className="w-4 h-4" />
            </a>
            <button
              type="button"
              onClick={handleCopyQuick}
              title={t(lang, 'copyLink')}
              className="p-2 rounded-full hover:bg-[var(--md-surface-highest)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <Copy className="w-4 h-4" />
            </button>
            <button
              type="button"
              onClick={() => onEdit(torrent)}
              title={t(lang, 'edit')}
              className="p-2 rounded-full hover:bg-[var(--md-surface-highest)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <Pencil className="w-4 h-4" />
            </button>
            {filled > 0 && (
              <button
                type="button"
                onClick={() => onDropCache(torrent.hash)}
                title={t(lang, 'drop')}
                className="p-2 rounded-full hover:bg-[var(--md-surface-highest)] hover:text-amber-400 transition cursor-pointer"
              >
                <RotateCcw className="w-4 h-4" />
              </button>
            )}
            <button
              type="button"
              onClick={() => onRemove(torrent)}
              title={t(lang, 'remove')}
              className="p-2 rounded-full hover:bg-[var(--md-error-container)] hover:text-[var(--md-on-error-container)] transition cursor-pointer"
            >
              <Trash2 className="w-4 h-4" />
            </button>
          </div>
        </div>
      </div>
    </article>
  );
}
