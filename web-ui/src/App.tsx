import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import { api } from './api';
import type { BTSets, TorrentFileStat, TorrentStatus, UpdateCheckResult } from './types';
import { t, type Lang } from './i18n';
import { AddModal } from './components/AddModal';
import { ConfirmDialog } from './components/ConfirmDialog';
import { DetailsModal } from './components/DetailsModal';
import {
  ArrowUpDown,
  ExternalLink,
  Film,
  Info,
  Languages,
  ListMusic,
  Monitor,
  Moon,
  MoreVertical,
  Plus,
  Power,
  RefreshCw,
  RotateCcw,
  Search,
  Settings,
  Sun,
  Trash2,
  X,
} from './components/Icons';
import { SettingsModal } from './components/SettingsModal';
import { Snackbar, type ToastMessage } from './components/Snackbar';
import { TorrentCard } from './components/TorrentCard';
import { VideoPlayerModal } from './components/VideoPlayerModal';

type ThemeMode = 'dark' | 'light' | 'auto';
type CategoryFilter = 'all' | 'movie' | 'tv' | 'music' | 'other' | 'uncat';

export function App() {
  const [version, setVersion] = useState('torrserver-rs');
  const [torrents, setTorrents] = useState<TorrentStatus[]>([]);
  const [settings, setSettings] = useState<BTSets | null>(null);
  const [mediaBase, setMediaBase] = useState(window.location.origin);

  const [search, setSearch] = useState('');
  const [sortBy, setSortBy] = useState<'date' | 'name'>('date');
  const [category, setCategory] = useState<CategoryFilter>('all');
  const [lang, setLang] = useState<Lang>(
    () =>
      (localStorage.getItem('ts_lang') as Lang) ||
      (navigator.language.startsWith('ru') ? 'ru' : 'en'),
  );
  const [theme, setTheme] = useState<ThemeMode>(
    () => (localStorage.getItem('ts_theme') as ThemeMode) || 'dark',
  );

  const [showAdd, setShowAdd] = useState(false);
  const [editing, setEditing] = useState<TorrentStatus | null>(null);
  const [detailsTarget, setDetailsTarget] = useState<{
    hash: string;
    tab: 'files' | 'cache';
  } | null>(null);
  const [showSettings, setShowSettings] = useState(false);
  const [showAbout, setShowAbout] = useState(false);
  const [menuOpen, setMenuOpen] = useState(false);
  const [confirmAction, setConfirmAction] = useState<
    | { kind: 'wipe' }
    | { kind: 'shutdown' }
    | { kind: 'restart' }
    | { kind: 'apply-update'; version: string }
    | { kind: 'delete'; torrent: TorrentStatus }
    | null
  >(null);
  const [reconnecting, setReconnecting] = useState<'none' | 'waiting' | 'slow'>('none');
  const [updateInfo, setUpdateInfo] = useState<UpdateCheckResult | null>(null);
  const [updateChecking, setUpdateChecking] = useState(false);
  const [updateApplying, setUpdateApplying] = useState(false);
  const [updateError, setUpdateError] = useState<string | null>(null);
  const [playing, setPlaying] = useState<{
    hash: string;
    file: TorrentFileStat;
    timecode: number;
  } | null>(null);
  const [toast, setToast] = useState<ToastMessage | null>(null);
  const toastTimerRef = useRef<number | null>(null);
  const menuRef = useRef<HTMLDivElement | null>(null);
  const refreshInFlightRef = useRef(false);
  const lastPollErrorRef = useRef<string | null>(null);
  const reconnectingRef = useRef<'none' | 'waiting' | 'slow'>('none');
  reconnectingRef.current = reconnecting;

  const showToast = (text: string, isError = false) => {
    if (toastTimerRef.current) window.clearTimeout(toastTimerRef.current);
    setToast({ id: Date.now(), text, isError });
    toastTimerRef.current = window.setTimeout(() => setToast(null), 3000);
  };

  useEffect(() => {
    localStorage.setItem('ts_lang', lang);
  }, [lang]);

  useEffect(() => {
    localStorage.setItem('ts_theme', theme);
    const root = document.documentElement;
    const isDark =
      theme === 'dark' ||
      (theme === 'auto' && window.matchMedia('(prefers-color-scheme: dark)').matches);
    root.classList.toggle('dark', isDark);
  }, [theme]);

  useEffect(() => {
    const onDocClick = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        setMenuOpen(false);
      }
    };
    window.addEventListener('click', onDocClick);
    return () => window.removeEventListener('click', onDocClick);
  }, []);

  const refreshAll = async () => {
    if (refreshInFlightRef.current || reconnectingRef.current !== 'none') return;
    refreshInFlightRef.current = true;
    try {
      const list = await api.listTorrents();
      setTorrents(list);
      lastPollErrorRef.current = null;
    } catch (err) {
      if (reconnectingRef.current !== 'none') return;
      const msg = err instanceof Error ? err.message : String(err);
      if (lastPollErrorRef.current !== msg) {
        lastPollErrorRef.current = msg;
        showToast(msg, true);
      }
    } finally {
      refreshInFlightRef.current = false;
    }
  };

  useEffect(() => {
    if (reconnecting === 'none') return;
    let cancelled = false;
    let pollTimer: number | null = null;
    const startedAt = Date.now();
    const delayTimer = window.setTimeout(() => {
      const probe = async () => {
        if (cancelled) return;
        try {
          await api.echo();
          if (!cancelled) {
            window.location.reload();
            return;
          }
        } catch {
          // expected while server restarts
        }
        if (!cancelled && Date.now() - startedAt >= 45_000) {
          setReconnecting('slow');
        }
      };
      void probe();
      pollTimer = window.setInterval(() => {
        void probe();
      }, 1000);
    }, 1200);
    return () => {
      cancelled = true;
      window.clearTimeout(delayTimer);
      if (pollTimer !== null) window.clearInterval(pollTimer);
    };
  }, [reconnecting]);

  const handleCheckUpdate = async (force: boolean) => {
    setUpdateChecking(true);
    setUpdateError(null);
    try {
      const res = await api.checkUpdate(force);
      setUpdateInfo(res);
    } catch (err) {
      setUpdateError(err instanceof Error ? err.message : String(err));
    } finally {
      setUpdateChecking(false);
    }
  };

  useEffect(() => {
    void api.echo().then(setVersion).catch(() => { });
    void api.getMediaBase().then(setMediaBase);
    void api.getSettings().then(setSettings).catch(() => { });
    void refreshAll();
    const timer = window.setInterval(() => {
      if (!document.hidden) {
        void refreshAll();
      }
    }, 1000);
    const onVisible = () => {
      if (!document.hidden) {
        void refreshAll();
      }
    };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, []);

  const existingHashes = useMemo(
    () => new Set(torrents.map((tor) => tor.hash.toLowerCase())),
    [torrents],
  );

  const categoryCounts = useMemo(() => {
    const counts: Record<CategoryFilter, number> = {
      all: torrents.length,
      movie: 0,
      tv: 0,
      music: 0,
      other: 0,
      uncat: 0,
    };
    for (const tor of torrents) {
      if (!tor.category) counts.uncat++;
      else if (tor.category === 'movie') counts.movie++;
      else if (tor.category === 'tv') counts.tv++;
      else if (tor.category === 'music') counts.music++;
      else counts.other++;
    }
    return counts;
  }, [torrents]);

  const filteredTorrents = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = torrents.filter((tor) => {
      if (category === 'uncat' && tor.category) return false;
      if (category !== 'all' && category !== 'uncat' && tor.category !== category) return false;
      if (q) {
        const hay = `${tor.title} ${tor.name ?? ''} ${tor.hash}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    list.sort((a, b) => {
      if (sortBy === 'name') {
        return (a.title || a.name || a.hash).localeCompare(b.title || b.name || b.hash);
      }
      return (b.timestamp || 0) - (a.timestamp || 0);
    });
    return list;
  }, [torrents, search, category, sortBy]);

  const activeDetails = useMemo(
    () => (detailsTarget ? torrents.find((x) => x.hash === detailsTarget.hash) ?? null : null),
    [torrents, detailsTarget],
  );

  const cycleTheme = () => {
    setTheme((prev) => (prev === 'dark' ? 'light' : prev === 'light' ? 'auto' : 'dark'));
  };

  const ThemeIcon = theme === 'dark' ? Moon : theme === 'light' ? Sun : Monitor;

  return (
    <div
      className="min-h-screen bg-[var(--md-bg)] text-[var(--md-on-surface)] flex flex-col"
      onDragOver={(e) => e.preventDefault()}
      onDrop={async (e) => {
        e.preventDefault();
        const files = e.dataTransfer?.files;
        if (files && files.length > 0) {
          const torrentFiles = Array.from(files).filter((f) => f.name.endsWith('.torrent'));
          if (torrentFiles.length > 0) {
            try {
              await api.uploadTorrents(torrentFiles, { save: true });
              showToast(t(lang, 'torrentAdded'));
              void refreshAll();
            } catch (err) {
              showToast(err instanceof Error ? err.message : String(err), true);
            }
          }
        }
      }}
    >
      {/* Top App Bar */}
      <header className="sticky top-0 z-30 bg-[var(--md-surface-low)]/90 backdrop-blur-md">
        <div className="max-w-7xl mx-auto h-16 px-4 flex items-center justify-between gap-2 sm:gap-3">
          {/* Left: Brand & Live Status */}
          <div className="flex items-center gap-2.5 min-w-0">
            <div className="w-9 h-9 rounded-xl shrink-0 bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] flex items-center justify-center shadow-xs">
              <Film className="w-5 h-5" />
            </div>
            <div className="flex flex-col min-w-0">
              <h1 className="font-semibold text-base leading-tight tracking-tight truncate">TorrServer</h1>
              <span className="inline-flex items-center gap-1.5 text-[11px] font-mono text-[var(--md-on-surface-variant)] truncate">
                <span className="w-1.5 h-1.5 rounded-full shrink-0 bg-[var(--md-primary)]" />
                <span className="truncate">{version}</span>
              </span>
            </div>
          </div>

          {/* Center: M3 Pill Search */}
          <div className="hidden sm:flex flex-1 max-w-md items-center rounded-full bg-[var(--md-surface-high)] px-4 h-10 focus-within:ring-2 focus-within:ring-[var(--md-primary)] transition">
            <Search className="w-4 h-4 text-[var(--md-on-surface-variant)] shrink-0" />
            <input
              type="search"
              value={search}
              onInput={(e) => setSearch((e.target as HTMLInputElement).value)}
              placeholder={t(lang, 'searchPlaceholder')}
              className="flex-1 bg-transparent px-2.5 text-sm text-[var(--md-on-surface)] placeholder:text-[var(--md-on-surface-variant)] outline-none"
            />
            {search && (
              <button
                type="button"
                onClick={() => setSearch('')}
                className="p-0.5 rounded-full text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] cursor-pointer"
              >
                <X className="w-3.5 h-3.5" />
              </button>
            )}
          </div>

          {/* Right: Clean Icon Actions + Overflow Menu */}
          <div className="flex items-center gap-0.5 sm:gap-1 shrink-0">
            <button
              type="button"
              onClick={() => setSortBy((s) => (s === 'date' ? 'name' : 'date'))}
              title={t(lang, sortBy === 'date' ? 'sortByDate' : 'sortByName')}
              className="hidden sm:inline-flex items-center gap-1.5 px-3 h-9 rounded-full hover:bg-[var(--md-surface-highest)] text-xs font-medium text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <ArrowUpDown className="w-4 h-4" />
              <span className="hidden lg:inline">
                {t(lang, sortBy === 'date' ? 'sortByDate' : 'sortByName')}
              </span>
            </button>

            <a
              href="/playlistall/all.m3u"
              title={t(lang, 'allPlaylists')}
              className="hidden sm:inline-flex p-2.5 rounded-full hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition"
            >
              <ListMusic className="w-4 h-4" />
            </a>

            <button
              type="button"
              onClick={() => setShowSettings(true)}
              title={t(lang, 'settings')}
              className="p-2.5 rounded-full hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <Settings className="w-4 h-4" />
            </button>

            <button
              type="button"
              onClick={cycleTheme}
              title={
                theme === 'dark'
                  ? t(lang, 'themeDark')
                  : theme === 'light'
                    ? t(lang, 'themeLight')
                    : t(lang, 'themeAuto')
              }
              className="p-2.5 rounded-full hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <ThemeIcon className="w-4 h-4" />
            </button>

            <button
              type="button"
              onClick={() => setLang((l) => (l === 'ru' ? 'en' : 'ru'))}
              title="RU / EN"
              className="hidden sm:inline-flex items-center gap-1 px-2.5 h-9 rounded-full hover:bg-[var(--md-surface-highest)] text-xs font-semibold uppercase text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
            >
              <Languages className="w-4 h-4" />
              {lang}
            </button>

            {/* Overflow Admin Menu */}
            <div className="relative" ref={menuRef}>
              <button
                type="button"
                aria-label="More actions"
                onClick={(e) => {
                  e.stopPropagation();
                  setMenuOpen((v) => !v);
                }}
                className="p-2.5 rounded-full hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)] transition cursor-pointer"
              >
                <MoreVertical className="w-4 h-4" />
              </button>

              {menuOpen && (
                <div className="m3-dialog-enter absolute right-0 mt-1.5 w-56 rounded-2xl bg-[var(--md-surface-high)] shadow-2xl py-1.5 z-40">
                  <div className="sm:hidden border-b border-[var(--md-outline-variant)]/40 pb-1 mb-1">
                    <button
                      type="button"
                      onClick={() => {
                        setMenuOpen(false);
                        setSortBy((s) => (s === 'date' ? 'name' : 'date'));
                      }}
                      className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium hover:bg-[var(--md-surface-highest)] cursor-pointer"
                    >
                      <ArrowUpDown className="w-4 h-4 text-[var(--md-primary)]" />
                      {t(lang, sortBy === 'date' ? 'sortByDate' : 'sortByName')}
                    </button>
                    <a
                      href="/playlistall/all.m3u"
                      onClick={() => setMenuOpen(false)}
                      className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium hover:bg-[var(--md-surface-highest)]"
                    >
                      <ListMusic className="w-4 h-4 text-[var(--md-primary)]" />
                      {t(lang, 'allPlaylists')}
                    </a>
                    <button
                      type="button"
                      onClick={() => {
                        setMenuOpen(false);
                        setLang((l) => (l === 'ru' ? 'en' : 'ru'));
                      }}
                      className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium hover:bg-[var(--md-surface-highest)] cursor-pointer"
                    >
                      <Languages className="w-4 h-4 text-[var(--md-primary)]" />
                      RU / EN ({lang.toUpperCase()})
                    </button>
                  </div>
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      setShowAbout(true);
                    }}
                    className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium hover:bg-[var(--md-surface-highest)] cursor-pointer"
                  >
                    <Info className="w-4 h-4 text-[var(--md-primary)]" />
                    {t(lang, 'about')}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      setConfirmAction({ kind: 'wipe' });
                    }}
                    className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium text-[var(--md-error)] hover:bg-[var(--md-surface-highest)] cursor-pointer"
                  >
                    <Trash2 className="w-4 h-4" />
                    {t(lang, 'removeAll')}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      setConfirmAction({ kind: 'restart' });
                    }}
                    className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium hover:bg-[var(--md-surface-highest)] cursor-pointer"
                  >
                    <RotateCcw className="w-4 h-4 text-[var(--md-primary)]" />
                    {t(lang, 'restartServer')}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setMenuOpen(false);
                      setConfirmAction({ kind: 'shutdown' });
                    }}
                    className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left text-xs font-medium text-[var(--md-error)] hover:bg-[var(--md-surface-highest)] cursor-pointer"
                  >
                    <Power className="w-4 h-4" />
                    {t(lang, 'shutdown')}
                  </button>
                </div>
              )}
            </div>
          </div>
        </div>

        {/* Mobile Search Bar */}
        <div className="sm:hidden px-4 pb-3">
          <div className="flex items-center rounded-full bg-[var(--md-surface-high)] px-4 h-10 focus-within:ring-2 focus-within:ring-[var(--md-primary)]">
            <Search className="w-4 h-4 text-[var(--md-on-surface-variant)] shrink-0" />
            <input
              type="search"
              value={search}
              onInput={(e) => setSearch((e.target as HTMLInputElement).value)}
              placeholder={t(lang, 'searchPlaceholder')}
              className="flex-1 min-w-0 bg-transparent px-2.5 text-sm text-[var(--md-on-surface)] placeholder:text-[var(--md-on-surface-variant)] outline-none"
            />
          </div>
        </div>
      </header>

      {/* Main Workspace */}
      <div className="flex-1 max-w-7xl w-full mx-auto px-4 pt-4 pb-24 space-y-5">
        {/* Category Filter Chips */}
        <nav className="no-scrollbar flex items-center gap-2 overflow-x-auto pb-1">
          {(
            [
              ['all', 'catAll'],
              ['movie', 'catMovie'],
              ['tv', 'catTv'],
              ['music', 'catMusic'],
              ['other', 'catOther'],
              ['uncat', 'catUncat'],
            ] as const
          ).map(([catKey, labelKey]) => {
            const selected = category === catKey;
            const count = categoryCounts[catKey];
            return (
              <button
                key={catKey}
                type="button"
                onClick={() => setCategory(catKey)}
                className={`inline-flex items-center gap-1.5 px-4 py-1.5 rounded-full text-xs font-semibold whitespace-nowrap transition cursor-pointer ${selected
                    ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                    : 'bg-[var(--md-surface)] text-[var(--md-on-surface-variant)] hover:bg-[var(--md-surface-high)] hover:text-[var(--md-on-surface)]'
                  }`}
              >
                <span>{t(lang, labelKey)}</span>
                <span className="tabular-nums opacity-75">{count}</span>
              </button>
            );
          })}
        </nav>

        {/* Dashboard Grid or M3 Empty State */}
        <main>
          {filteredTorrents.length === 0 ? (
            <div className="mx-auto max-w-md rounded-[28px] bg-[var(--md-surface)] p-10 text-center space-y-4 mt-8">
              <div className="mx-auto w-14 h-14 rounded-2xl bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] flex items-center justify-center">
                <Film className="w-7 h-7" />
              </div>
              <div className="space-y-1">
                <h2 className="text-lg font-semibold text-[var(--md-on-surface)]">
                  {t(lang, 'emptyList')}
                </h2>
                <p className="text-xs text-[var(--md-on-surface-variant)] leading-relaxed">
                  {t(lang, 'emptyHint')}
                </p>
              </div>
              <button
                type="button"
                onClick={() => setShowAdd(true)}
                className="inline-flex items-center gap-2 px-5 py-2.5 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] hover:opacity-90 text-xs font-semibold transition cursor-pointer"
              >
                <Plus className="w-4 h-4" />
                {t(lang, 'addFirst')}
              </button>
            </div>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-4">
              {filteredTorrents.map((tor) => (
                <TorrentCard
                  key={tor.hash}
                  torrent={tor}
                  mediaBase={mediaBase}
                  lang={lang}
                  onOpenFiles={(item) => setDetailsTarget({ hash: item.hash, tab: 'files' })}
                  onOpenCache={(item) => setDetailsTarget({ hash: item.hash, tab: 'cache' })}
                  onEdit={(item) => {
                    setEditing(item);
                    setShowAdd(true);
                  }}
                  onDropCache={async (hash) => {
                    try {
                      await api.dropTorrent(hash);
                      showToast(t(lang, 'cacheDropped'));
                      void refreshAll();
                    } catch (err) {
                      showToast(err instanceof Error ? err.message : String(err), true);
                    }
                  }}
                  onRemove={(item) => setConfirmAction({ kind: 'delete', torrent: item })}
                  onCopyLink={async (text, isMagnet) => {
                    await navigator.clipboard.writeText(text).catch(() => { });
                    showToast(t(lang, isMagnet ? 'copiedMagnet' : 'copiedLink'));
                  }}
                />
              ))}
            </div>
          )}
        </main>
      </div>

      {/* M3 Extended Floating Action Button */}
      <button
        type="button"
        onClick={() => setShowAdd(true)}
        className="fixed bottom-6 right-6 z-30 inline-flex items-center gap-2.5 px-5 h-14 rounded-2xl bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] hover:brightness-105 shadow-xl text-sm font-semibold transition cursor-pointer"
      >
        <Plus className="w-5 h-5" />
        <span>{t(lang, 'addTorrent')}</span>
      </button>

      {showAdd && (
        <AddModal
          lang={lang}
          existingHashes={existingHashes}
          editing={editing}
          onClose={() => {
            setShowAdd(false);
            setEditing(null);
          }}
          onSuccess={(msg) => {
            showToast(msg);
            void refreshAll();
          }}
        />
      )}

      {activeDetails && detailsTarget && (
        <DetailsModal
          torrent={activeDetails}
          initialTab={detailsTarget.tab}
          settings={settings}
          mediaBase={mediaBase}
          lang={lang}
          onClose={() => setDetailsTarget(null)}
          onPlayFile={(file, timecode) =>
            setPlaying({ hash: activeDetails.hash, file, timecode })
          }
          onRefresh={() => void refreshAll()}
          onNotify={(msg, isErr) => showToast(msg, Boolean(isErr))}
        />
      )}

      {showSettings && (
        <SettingsModal
          lang={lang}
          onClose={() => setShowSettings(false)}
          onSaved={(updated, msg) => {
            setSettings(updated);
            void api.echo().then(setVersion).catch(() => { });
            showToast(msg);
          }}
        />
      )}

      {playing && (
        <VideoPlayerModal
          hash={playing.hash}
          file={playing.file}
          mediaBase={mediaBase}
          trackTimecode={Boolean(settings?.TrackTimecode)}
          initialTimecode={playing.timecode}
          lang={lang}
          onClose={() => setPlaying(null)}
        />
      )}

      {showAbout && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4 backdrop-blur-sm"
          onClick={(e) => {
            if (e.target === e.currentTarget) setShowAbout(false);
          }}
        >
          <div className="m3-dialog-enter w-full max-w-md max-h-[90vh] overflow-y-auto rounded-[28px] bg-[var(--md-surface-high)] p-6 shadow-2xl space-y-4">
            <h2 className="text-lg font-semibold">TorrServer ({version})</h2>
            <p className="text-xs text-[var(--md-on-surface-variant)] leading-relaxed">
              Pure-Rust multi-core TorrServer powered by librqbit, redb, and Axum.
            </p>
            <div className="flex flex-wrap gap-2 text-xs">
              <a
                href="/download/20"
                className="px-3.5 py-2 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-semibold"
              >
                {t(lang, 'speedTest')}
              </a>
              <a
                href="/stat"
                target="_blank"
                rel="noreferrer"
                className="px-3.5 py-2 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] font-semibold"
              >
                /stat
              </a>
              <a
                href="/magnets"
                target="_blank"
                rel="noreferrer"
                className="px-3.5 py-2 rounded-full bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)] font-semibold"
              >
                /magnets
              </a>
            </div>

            <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs font-semibold">{t(lang, 'updatesTitle')}</span>
                <button
                  type="button"
                  disabled={updateChecking || updateApplying}
                  onClick={() => void handleCheckUpdate(updateInfo !== null)}
                  className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-[var(--md-surface-high)] hover:bg-[var(--md-surface-highest)] text-xs font-semibold cursor-pointer disabled:opacity-50"
                >
                  <RefreshCw className={`w-3.5 h-3.5 ${updateChecking ? 'animate-spin' : ''}`} />
                  {updateChecking ? t(lang, 'checkingUpdates') : t(lang, 'checkForUpdates')}
                </button>
              </div>

              {updateError && (
                <p className="text-xs text-[var(--md-error)] break-words">{updateError}</p>
              )}

              {updateApplying && (
                <p className="text-xs text-[var(--md-primary)]">{t(lang, 'applyingUpdate')}</p>
              )}

              {updateInfo && (
                <div className="space-y-2 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="text-[var(--md-on-surface-variant)]">
                      {t(lang, 'currentVersionLabel')}: <code>{updateInfo.current_version}</code>{' '}
                      · {t(lang, 'latestVersionLabel')}: <code>{updateInfo.latest_version}</code>
                    </div>
                    <span
                      className={`px-2.5 py-0.5 rounded-full font-semibold ${
                        updateInfo.update_available
                          ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                          : 'bg-[var(--md-surface-high)] text-[var(--md-on-surface-variant)]'
                      }`}
                    >
                      {updateInfo.update_available ? t(lang, 'updateAvailable') : t(lang, 'upToDate')}
                    </span>
                  </div>

                  {updateInfo.notes && (
                    <div className="space-y-1">
                      <div className="text-[11px] font-medium text-[var(--md-on-surface-variant)]">
                        {t(lang, 'releaseNotesLabel')}
                      </div>
                      <pre className="max-h-28 overflow-y-auto whitespace-pre-wrap break-words rounded-xl bg-[var(--md-surface-high)] p-2.5 text-[11px] text-[var(--md-on-surface-variant)]">
                        {updateInfo.notes}
                      </pre>
                    </div>
                  )}

                  {updateInfo.update_available && updateInfo.can_self_update && (
                    <div className="flex items-center justify-end gap-2 pt-1">
                      <a
                        href={updateInfo.release_url}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex items-center gap-1 px-3 py-1.5 rounded-full bg-[var(--md-surface-high)] hover:bg-[var(--md-surface-highest)] font-medium"
                      >
                        <ExternalLink className="w-3.5 h-3.5" />
                        {t(lang, 'openReleasePage')}
                      </a>
                      <button
                        type="button"
                        disabled={updateApplying}
                        onClick={() =>
                          setConfirmAction({
                            kind: 'apply-update',
                            version: updateInfo.latest_version,
                          })
                        }
                        className="px-4 py-1.5 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] font-semibold cursor-pointer disabled:opacity-50"
                      >
                        {t(lang, 'updateAndRestart')}
                      </button>
                    </div>
                  )}

                  {updateInfo.update_available && !updateInfo.can_self_update && (
                    <div className="space-y-2 pt-1">
                      <p className="text-[11px] text-[var(--md-on-surface-variant)]">
                        {updateInfo.self_update_reason || t(lang, 'manualUpdateHint')}
                      </p>
                      <a
                        href={updateInfo.release_url}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-semibold"
                      >
                        <ExternalLink className="w-3.5 h-3.5" />
                        {t(lang, 'openReleasePage')}
                      </a>
                    </div>
                  )}
                </div>
              )}
            </div>

            <div className="flex justify-end pt-1">
              <button
                type="button"
                onClick={() => setShowAbout(false)}
                className="px-5 py-2 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] text-xs font-semibold cursor-pointer"
              >
                {t(lang, 'close')}
              </button>
            </div>
          </div>
        </div>
      )}

      {confirmAction?.kind === 'wipe' && (
        <ConfirmDialog
          title={t(lang, 'confirmWipeTitle')}
          body={t(lang, 'confirmWipeBody')}
          confirmLabel={t(lang, 'removeAll')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={async () => {
            setConfirmAction(null);
            try {
              await api.wipeTorrents();
              showToast(t(lang, 'torrentDeleted'));
              void refreshAll();
            } catch (err) {
              showToast(err instanceof Error ? err.message : String(err), true);
            }
          }}
          onCancel={() => setConfirmAction(null)}
        />
      )}

      {confirmAction?.kind === 'shutdown' && (
        <ConfirmDialog
          title={t(lang, 'confirmShutdownTitle')}
          body={t(lang, 'confirmShutdownBody')}
          confirmLabel={t(lang, 'shutdown')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={async () => {
            setConfirmAction(null);
            try {
              await api.shutdown();
            } catch (err) {
              showToast(err instanceof Error ? err.message : String(err), true);
            }
          }}
          onCancel={() => setConfirmAction(null)}
        />
      )}

      {confirmAction?.kind === 'delete' && (
        <ConfirmDialog
          title={t(lang, 'confirmDeleteTitle')}
          body={t(lang, 'confirmDeleteBody')}
          confirmLabel={t(lang, 'remove')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={async () => {
            const targetHash = confirmAction.torrent.hash;
            setConfirmAction(null);
            try {
              await api.removeTorrent(targetHash);
              showToast(t(lang, 'torrentDeleted'));
              void refreshAll();
            } catch (err) {
              showToast(err instanceof Error ? err.message : String(err), true);
            }
          }}
          onCancel={() => setConfirmAction(null)}
        />
      )}

      {confirmAction?.kind === 'restart' && (
        <ConfirmDialog
          title={t(lang, 'confirmRestartTitle')}
          body={t(lang, 'confirmRestartBody')}
          confirmLabel={t(lang, 'restartServer')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={async () => {
            setConfirmAction(null);
            try {
              setReconnecting('waiting');
              await api.restartServer();
            } catch (err) {
              setReconnecting('none');
              showToast(err instanceof Error ? err.message : String(err), true);
            }
          }}
          onCancel={() => setConfirmAction(null)}
        />
      )}

      {confirmAction?.kind === 'apply-update' && (
        <ConfirmDialog
          title={t(lang, 'confirmUpdateTitle')}
          body={`${t(lang, 'confirmUpdateBody')} (${confirmAction.version})`}
          confirmLabel={t(lang, 'updateAndRestart')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={async () => {
            setConfirmAction(null);
            setUpdateApplying(true);
            setUpdateError(null);
            try {
              await api.applyUpdate();
              setShowAbout(false);
              setReconnecting('waiting');
            } catch (err) {
              const msg = err instanceof Error ? err.message : String(err);
              setUpdateError(msg);
              showToast(msg, true);
            } finally {
              setUpdateApplying(false);
            }
          }}
          onCancel={() => setConfirmAction(null)}
        />
      )}

      {reconnecting !== 'none' && (
        <div className="fixed inset-0 z-[60] flex items-center justify-center bg-black/75 p-4 backdrop-blur-sm">
          <div className="m3-dialog-enter w-full max-w-sm rounded-[28px] bg-[var(--md-surface-high)] p-6 shadow-2xl text-center space-y-4">
            <div className="mx-auto w-12 h-12 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] flex items-center justify-center">
              <RotateCcw className="w-6 h-6 animate-spin" />
            </div>
            <div className="space-y-1.5">
              <h2 className="text-base font-semibold">{t(lang, 'reconnectingTitle')}</h2>
              <p className="text-xs text-[var(--md-on-surface-variant)] leading-relaxed">
                {reconnecting === 'slow' ? t(lang, 'reconnectingSlowHint') : t(lang, 'reconnectingBody')}
              </p>
            </div>
            {reconnecting === 'slow' && (
              <div className="flex justify-center pt-1">
                <button
                  type="button"
                  onClick={() => window.location.reload()}
                  className="px-5 py-2 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] text-xs font-semibold cursor-pointer"
                >
                  {t(lang, 'reconnectingReload')}
                </button>
              </div>
            )}
          </div>
        </div>
      )}

      <Snackbar toast={toast} onDismiss={() => setToast(null)} />
    </div>
  );
}
