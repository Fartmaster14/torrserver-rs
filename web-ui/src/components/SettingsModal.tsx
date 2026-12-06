import { useEffect, useRef, useState } from 'preact/hooks';
import { api } from '../api';
import type { AuthAccountsStatus, BTSets, NetworkStatus } from '../types';
import { t, type Lang } from '../i18n';
import { ConfirmDialog } from './ConfirmDialog';
import {
  HardDrive,
  RefreshCw,
  Settings,
  Shield,
  SlidersHorizontal,
  Trash2,
  Upload,
  X,
} from './Icons';
import { M3Switch } from './M3Switch';

interface SettingsModalProps {
  lang: Lang;
  onClose: () => void;
  onSaved: (sets: BTSets, message: string) => void;
}

const CACHE_PRESETS_MB = [32, 64, 128, 200] as const;

export function SettingsModal({ lang, onClose, onSaved }: SettingsModalProps) {
  const [sets, setSets] = useState<BTSets | null>(null);
  const [netStatus, setNetStatus] = useState<NetworkStatus | null>(null);
  const [authInfo, setAuthInfo] = useState<AuthAccountsStatus | null>(null);
  const [tab, setTab] = useState<'cache' | 'network' | 'system' | 'security'>('cache');
  const [busy, setBusy] = useState(false);
  const [authBusy, setAuthBusy] = useState(false);
  const [tlsReloadBusy, setTlsReloadBusy] = useState(false);
  const [newUser, setNewUser] = useState('');
  const [newPass, setNewPass] = useState('');
  const [secNotice, setSecNotice] = useState('');
  const [importing, setImporting] = useState(false);
  const [importResult, setImportResult] = useState('');
  const [confirmReset, setConfirmReset] = useState(false);
  const [pendingRemoveUser, setPendingRemoveUser] = useState<string | null>(null);
  const [error, setError] = useState('');

  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const importInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    void api
      .getSettings()
      .then(setSets)
      .catch((err) => setError(String(err)));
    const loadNet = () => {
      void api.getNetworkStatus().then((st) => {
        if (st) setNetStatus(st);
      });
    };
    loadNet();
    void api.getAuthAccounts().then(setAuthInfo).catch(() => {});
    const timer = window.setInterval(loadNet, 4000);
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current();
    };
    window.addEventListener('keydown', onKey);
    return () => {
      window.clearInterval(timer);
      window.removeEventListener('keydown', onKey);
    };
  }, []);

  const updateField = <K extends keyof BTSets>(key: K, val: BTSets[K]) => {
    setSets((prev) => (prev ? { ...prev, [key]: val } : prev));
  };

  const handleSave = async (e: Event) => {
    e.preventDefault();
    if (!sets) return;
    if (sets.UseDisk && !sets.TorrentsSavePath.trim()) {
      setError(
        lang === 'ru'
          ? 'Укажите папку для дискового кэша при включённом UseDisk'
          : 'Disk Cache Folder is required when Use Disk Cache is enabled',
      );
      return;
    }
    setBusy(true);
    setError('');
    try {
      const normalizedSets: BTSets = {
        ...sets,
        CacheSize: Math.max(16 * 1024 * 1024, sets.CacheSize),
      };
      await api.saveSettings(normalizedSets);
      onSaved(normalizedSets, t(lang, 'settingsSaved'));
      onCloseRef.current();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleReset = async () => {
    setConfirmReset(false);
    setBusy(true);
    setError('');
    try {
      await api.resetSettings();
      const fresh = await api.getSettings();
      setSets(fresh);
      onSaved(fresh, t(lang, 'settingsReset'));
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleSaveAccount = async () => {
    const username = newUser.trim();
    if (!username || !newPass) return;
    setAuthBusy(true);
    setError('');
    setSecNotice('');
    try {
      const updated = await api.setAuthAccount(username, newPass);
      setAuthInfo(updated);
      setNewPass('');
      setSecNotice(
        lang === 'ru' ? `Пользователь "${username}" сохранён` : `Saved account "${username}"`,
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleRemoveAccount = async (username: string) => {
    setPendingRemoveUser(null);
    setAuthBusy(true);
    setError('');
    setSecNotice('');
    try {
      const updated = await api.removeAuthAccount(username);
      setAuthInfo(updated);
      setSecNotice(
        lang === 'ru' ? `Пользователь "${username}" удалён` : `Removed account "${username}"`,
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleReloadAccounts = async () => {
    setAuthBusy(true);
    setError('');
    setSecNotice('');
    try {
      const updated = await api.reloadAuthAccounts();
      setAuthInfo(updated);
      setSecNotice(
        lang === 'ru'
          ? `accs.db перезагружен (${updated.users.length})`
          : `Reloaded accs.db (${updated.users.length} users)`,
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleReloadCerts = async () => {
    setTlsReloadBusy(true);
    setError('');
    setSecNotice('');
    try {
      const tlsStatus = await api.reloadTlsCertificates();
      setNetStatus((prev) => (prev ? { ...prev, tls: tlsStatus } : prev));
      setSecNotice(
        lang === 'ru' ? 'TLS-сертификаты перезагружены' : 'TLS certificates reloaded',
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setTlsReloadBusy(false);
    }
  };

  const cacheMb = sets ? Math.max(1, Math.round(sets.CacheSize / (1024 * 1024))) : 64;
  const readAhead = sets?.ReaderReadAHead ?? 95;

  return (
    <div
      className="fixed inset-0 z-40 flex items-center justify-center bg-black/60 p-4 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCloseRef.current();
      }}
    >
      <form
        onSubmit={handleSave}
        className="m3-dialog-enter w-full max-w-2xl rounded-[28px] bg-[var(--md-surface-high)] shadow-2xl flex flex-col max-h-[88vh] overflow-hidden"
      >
        <div className="flex items-center justify-between px-6 pt-6 pb-3">
          <h2 className="text-xl font-semibold text-[var(--md-on-surface)]">
            {t(lang, 'settings')}
          </h2>
          <button
            type="button"
            onClick={() => onCloseRef.current()}
            aria-label={t(lang, 'close')}
            className="p-2 rounded-full text-[var(--md-on-surface-variant)] hover:bg-[var(--md-surface-highest)] cursor-pointer"
          >
            <X className="w-5 h-5" />
          </button>
        </div>

        {/* 4 M3 Section Tabs */}
        <div className="px-6 pb-4">
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-1 p-1 rounded-2xl sm:rounded-full bg-[var(--md-surface)] text-xs font-semibold">
            <button
              type="button"
              onClick={() => setTab('cache')}
              className={`inline-flex items-center justify-center gap-1.5 py-2 px-3 rounded-full transition cursor-pointer ${
                tab === 'cache'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <HardDrive className="w-3.5 h-3.5 hidden sm:inline" />
              <span className="truncate">{t(lang, 'tabCacheStreaming')}</span>
            </button>
            <button
              type="button"
              onClick={() => setTab('network')}
              className={`inline-flex items-center justify-center gap-1.5 py-2 px-3 rounded-full transition cursor-pointer ${
                tab === 'network'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <SlidersHorizontal className="w-3.5 h-3.5 hidden sm:inline" />
              <span className="truncate">{t(lang, 'tabNetworkPeers')}</span>
            </button>
            <button
              type="button"
              onClick={() => setTab('system')}
              className={`inline-flex items-center justify-center gap-1.5 py-2 px-3 rounded-full transition cursor-pointer ${
                tab === 'system'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <Settings className="w-3.5 h-3.5 hidden sm:inline" />
              <span className="truncate">{t(lang, 'tabSystem')}</span>
            </button>
            <button
              type="button"
              onClick={() => setTab('security')}
              className={`inline-flex items-center justify-center gap-1.5 py-2 px-3 rounded-full transition cursor-pointer ${
                tab === 'security'
                  ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                  : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
              }`}
            >
              <Shield className="w-3.5 h-3.5 hidden sm:inline" />
              <span className="truncate">{t(lang, 'tabSecurity')}</span>
            </button>
          </div>
        </div>

        <div className="flex-1 px-6 pb-4 space-y-4 overflow-y-auto text-sm">
          {!sets ? (
            <div className="py-12 text-center text-sm text-[var(--md-on-surface-variant)]">
              Loading...
            </div>
          ) : tab === 'cache' ? (
            <>
              <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="text-xs font-semibold text-[var(--md-on-surface)]">
                    {t(lang, 'cacheSizeMb')}
                  </span>
                  <div className="flex items-center gap-1.5">
                    {CACHE_PRESETS_MB.map((mb) => (
                      <button
                        key={mb}
                        type="button"
                        onClick={() => updateField('CacheSize', mb * 1024 * 1024)}
                        className={`px-2.5 py-1 rounded-full text-xs font-medium tabular-nums transition cursor-pointer ${
                          cacheMb === mb
                            ? 'bg-[var(--md-primary)] text-[var(--md-on-primary)]'
                            : 'bg-[var(--md-surface-high)] text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
                        }`}
                      >
                        {mb} MB
                      </button>
                    ))}
                  </div>
                </div>

                <div className="flex items-center gap-3">
                  <input
                    type="range"
                    min={16}
                    max={2048}
                    step={8}
                    value={Math.min(2048, cacheMb)}
                    onInput={(e) =>
                      updateField(
                        'CacheSize',
                        Number((e.target as HTMLInputElement).value) * 1024 * 1024,
                      )
                    }
                    className="m3-range flex-1"
                  />
                  <input
                    type="number"
                    min={16}
                    max={8192}
                    value={cacheMb}
                    onInput={(e) => {
                      const v = Number((e.target as HTMLInputElement).value);
                      if (Number.isFinite(v) && v > 0) {
                        updateField('CacheSize', Math.round(v) * 1024 * 1024);
                      }
                    }}
                    className="w-24 rounded-xl bg-[var(--md-surface-high)] px-3 py-1.5 text-xs font-mono tabular-nums text-[var(--md-on-surface)] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3">
                <div className="flex justify-between text-xs font-semibold">
                  <span>{t(lang, 'readAheadPct')}</span>
                  <span className="font-mono tabular-nums text-[var(--md-primary)]">
                    {readAhead}%
                  </span>
                </div>
                <input
                  type="range"
                  min={5}
                  max={100}
                  value={readAhead}
                  onInput={(e) =>
                    updateField('ReaderReadAHead', Number((e.target as HTMLInputElement).value))
                  }
                  className="m3-range w-full"
                />
                <div className="h-2.5 w-full rounded-full overflow-hidden flex bg-[var(--md-surface-highest)]">
                  <div className="bg-amber-400" style={{ width: `${100 - readAhead}%` }} />
                  <div className="bg-[var(--md-primary)]" style={{ width: `${readAhead}%` }} />
                </div>
                <div className="flex justify-between text-[11px] tabular-nums text-[var(--md-on-surface-variant)]">
                  <span>
                    {t(lang, 'beforeReader')}: {100 - readAhead}%
                  </span>
                  <span>
                    {t(lang, 'afterReader')}: {readAhead}%
                  </span>
                </div>

                <div className="pt-2 border-t border-[var(--md-outline-variant)]/30 space-y-2">
                  <div className="flex justify-between text-xs font-semibold">
                    <span>{t(lang, 'preloadPct')}</span>
                    <span className="font-mono tabular-nums text-[var(--md-primary)]">
                      {sets.PreloadCache}%
                    </span>
                  </div>
                  <input
                    type="range"
                    min={0}
                    max={100}
                    value={sets.PreloadCache}
                    onInput={(e) =>
                      updateField('PreloadCache', Number((e.target as HTMLInputElement).value))
                    }
                    className="m3-range w-full"
                  />
                </div>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-3 space-y-2">
                <M3Switch
                  checked={sets.UseDisk}
                  onChange={(v) => updateField('UseDisk', v)}
                  label={t(lang, 'useDisk')}
                />
                {sets.UseDisk && (
                  <div className="px-3 pb-2 space-y-2">
                    <label className="block text-xs text-[var(--md-on-surface-variant)]">
                      {t(lang, 'savePath')}
                    </label>
                    <input
                      type="text"
                      value={sets.TorrentsSavePath}
                      onInput={(e) =>
                        updateField('TorrentsSavePath', (e.target as HTMLInputElement).value)
                      }
                      placeholder="/tmp/torrserver"
                      className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                    />
                    <M3Switch
                      checked={sets.RemoveCacheOnDrop}
                      onChange={(v) => updateField('RemoveCacheOnDrop', v)}
                      label={t(lang, 'removeOnDrop')}
                    />
                  </div>
                )}
              </div>
            </>
          ) : tab === 'network' ? (
            <>
              <div className="rounded-2xl bg-[var(--md-surface)] p-4 grid grid-cols-2 sm:grid-cols-4 gap-3 text-xs">
                <div>
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    Connections
                  </label>
                  <input
                    type="number"
                    min={1}
                    max={500}
                    value={sets.ConnectionsLimit}
                    onInput={(e) =>
                      updateField('ConnectionsLimit', Number((e.target as HTMLInputElement).value))
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 tabular-nums outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
                <div>
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    DL Limit (KiB/s)
                  </label>
                  <input
                    type="number"
                    min={0}
                    value={sets.DownloadRateLimit}
                    onInput={(e) =>
                      updateField('DownloadRateLimit', Number((e.target as HTMLInputElement).value))
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 tabular-nums outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
                <div>
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    UL Limit (KiB/s)
                  </label>
                  <input
                    type="number"
                    min={0}
                    value={sets.UploadRateLimit}
                    onInput={(e) =>
                      updateField('UploadRateLimit', Number((e.target as HTMLInputElement).value))
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 tabular-nums outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
                <div>
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    Listen Port
                  </label>
                  <input
                    type="number"
                    min={0}
                    max={65535}
                    value={sets.PeersListenPort}
                    onInput={(e) =>
                      updateField('PeersListenPort', Number((e.target as HTMLInputElement).value))
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 tabular-nums outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-2 grid grid-cols-1 sm:grid-cols-2 gap-1">
                <M3Switch
                  checked={!sets.DisableDHT}
                  onChange={(v) => updateField('DisableDHT', !v)}
                  label="DHT"
                />
                <M3Switch
                  checked={sets.EnableIPv6}
                  onChange={(v) => updateField('EnableIPv6', v)}
                  label="IPv6"
                />
                <div className="flex items-center justify-between gap-2">
                  <div className="flex-1 min-w-0">
                    <M3Switch
                      checked={!sets.DisableUPNP}
                      onChange={(v) => updateField('DisableUPNP', !v)}
                      label="UPnP Port Mapping"
                    />
                  </div>
                  {(() => {
                    const st = netStatus;
                    const upnpEnabled = !sets.DisableUPNP;
                    const incoming = st?.incoming_connections ?? 0;
                    const mapped = st?.upnp_state === 'mapped';
                    const isErr = st?.upnp_state === 'error';
                    const dotClass =
                      incoming > 0 || mapped
                        ? 'bg-emerald-400'
                        : upnpEnabled && (isErr || st?.upnp_state === 'discovering')
                          ? 'bg-amber-400'
                          : 'bg-slate-400';
                    const shortLabel =
                      incoming > 0
                        ? `${incoming} in`
                        : mapped
                          ? t(lang, 'upnpStatusMapped')
                          : !upnpEnabled
                            ? t(lang, 'upnpStatusDisabled')
                            : isErr
                              ? t(lang, 'upnpStatusError')
                              : t(lang, 'upnpStatusDiscovering');
                    const tooltipLines = [
                      `UPnP: ${st?.upnp_state ?? (upnpEnabled ? 'idle' : 'disabled')}`,
                      st?.mapped_port ? `Port: ${st.mapped_port}` : st?.listen_port ? `Port: ${st.listen_port}` : null,
                      st?.local_ip ? `Local IP: ${st.local_ip}` : null,
                      `Incoming connections: ${incoming}`,
                      st ? `Active peers: ${st.active_peers}/${st.total_peers}` : null,
                      st?.upnp_last_error ? `Last error: ${st.upnp_last_error}` : null,
                    ].filter(Boolean);
                    return (
                      <span
                        title={tooltipLines.join('\n')}
                        className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-[var(--md-surface-high)] text-[11px] font-medium text-[var(--md-on-surface-variant)] shrink-0 cursor-help tabular-nums"
                      >
                        <span className={`w-2.5 h-2.5 rounded-full shrink-0 ${dotClass}`} />
                        <span>{shortLabel}</span>
                      </span>
                    );
                  })()}
                </div>
                <M3Switch
                  checked={!sets.DisableTCP}
                  onChange={(v) => {
                    if (!v && sets.DisableUTP) return;
                    updateField('DisableTCP', !v);
                  }}
                  label="TCP Transport"
                />
                <M3Switch
                  checked={!sets.DisableUTP}
                  onChange={(v) => {
                    if (!v && sets.DisableTCP) return;
                    updateField('DisableUTP', !v);
                  }}
                  label="uTP Transport"
                />
                {(sets.DisableTCP || sets.DisableUTP) && (
                  <p className="sm:col-span-2 px-3 pb-1 text-[11px] text-[var(--md-on-surface-variant)]">
                    {lang === 'ru'
                      ? 'Хотя бы один транспорт (TCP или uTP) должен оставаться включённым.'
                      : 'At least one transport (TCP or uTP) must remain enabled.'}
                  </p>
                )}
                <M3Switch
                  checked={!sets.DisablePEX}
                  onChange={(v) => updateField('DisablePEX', !v)}
                  label="Peer Exchange (PEX)"
                />
                <M3Switch
                  checked={sets.EnableLPD}
                  onChange={(v) => updateField('EnableLPD', v)}
                  label="Local Peer Discovery"
                />
                <M3Switch
                  checked={sets.DisableUpload}
                  onChange={(v) => updateField('DisableUpload', v)}
                  label="Disable Upload"
                />
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3 text-xs">
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                  <div>
                    <label className="block text-[var(--md-on-surface-variant)] mb-1">
                      {t(lang, 'retrackersMode')}
                    </label>
                    <select
                      value={sets.RetrackersMode}
                      onChange={(e) =>
                        updateField('RetrackersMode', Number((e.target as HTMLSelectElement).value))
                      }
                      className="w-full rounded-xl bg-[var(--md-surface-high)] pl-3 pr-8 py-2 outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                    >
                      <option value={0}>0 · Disabled</option>
                      <option value={1}>1 · Add</option>
                      <option value={2}>2 · Remove</option>
                      <option value={3}>3 · Replace</option>
                    </select>
                  </div>
                  <div>
                    <label className="block text-[var(--md-on-surface-variant)] mb-1">
                      {t(lang, 'trackersListUrl')}
                    </label>
                    <input
                      type="url"
                      value={sets.TrackersListURL}
                      onInput={(e) =>
                        updateField('TrackersListURL', (e.target as HTMLInputElement).value)
                      }
                      placeholder="https://..."
                      className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                    />
                  </div>
                </div>
                <div>
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    {t(lang, 'defaultTrackers')}
                  </label>
                  <textarea
                    rows={3}
                    value={sets.DefaultTrackers}
                    onInput={(e) =>
                      updateField('DefaultTrackers', (e.target as HTMLTextAreaElement).value)
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 font-mono text-[11px] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
              </div>
            </>
          ) : tab === 'system' ? (
            <>
              <div className="rounded-2xl bg-[var(--md-surface)] p-4 grid grid-cols-1 sm:grid-cols-2 gap-3 text-xs">
                <div className="sm:col-span-2">
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    {t(lang, 'disconnectTimeout')}
                  </label>
                  <input
                    type="number"
                    min={5}
                    value={sets.TorrentDisconnectTimeout}
                    onInput={(e) =>
                      updateField(
                        'TorrentDisconnectTimeout',
                        Number((e.target as HTMLInputElement).value),
                      )
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 tabular-nums outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
                <div className="sm:col-span-2">
                  <label className="block text-[var(--md-on-surface-variant)] mb-1">
                    TMDB API Key
                  </label>
                  <input
                    type="text"
                    value={sets.TMDBSettings?.APIKey ?? ''}
                    onInput={(e) =>
                      updateField('TMDBSettings', {
                        ...sets.TMDBSettings,
                        APIKey: (e.target as HTMLInputElement).value,
                      })
                    }
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-4 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs">
                <div className="space-y-0.5 min-w-0">
                  <div className="font-medium text-[var(--md-on-surface)]">
                    {t(lang, 'importDbTitle')}
                  </div>
                  <p className="text-[11px] text-[var(--md-on-surface-variant)]">
                    {t(lang, 'importDbHint')}
                  </p>
                  {importResult && (
                    <p className="text-[11px] font-medium text-emerald-400 pt-1">
                      {importResult}
                    </p>
                  )}
                </div>
                <input
                  ref={importInputRef}
                  type="file"
                  accept=".db"
                  className="hidden"
                  onChange={async (e) => {
                    const file = (e.target as HTMLInputElement).files?.[0];
                    if (!file) return;
                    setImporting(true);
                    setError('');
                    setImportResult('');
                    try {
                      const stats = await api.importBboltDb(file);
                      setImportResult(
                        `${t(lang, 'importDbDone')}: ${stats.imported_torrents} torrents, ${stats.imported_viewed} viewed`,
                      );
                      const refreshed = await api.getSettings();
                      setSets(refreshed);
                      onSaved(refreshed, t(lang, 'importDbDone'));
                    } catch (err) {
                      setError(err instanceof Error ? err.message : String(err));
                    } finally {
                      setImporting(false);
                      (e.target as HTMLInputElement).value = '';
                    }
                  }}
                />
                <button
                  type="button"
                  disabled={importing}
                  onClick={() => importInputRef.current?.click()}
                  className="inline-flex items-center gap-1.5 px-4 py-2 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-semibold hover:opacity-90 disabled:opacity-60 shrink-0 cursor-pointer"
                >
                  <Upload className="w-3.5 h-3.5" />
                  {importing ? '...' : t(lang, 'importDbButton')}
                </button>
              </div>

              <div className="rounded-2xl bg-[var(--md-surface)] p-2 space-y-1">
                <M3Switch
                  checked={sets.TorrServeCompat ?? true}
                  onChange={(v) => updateField('TorrServeCompat', v)}
                  label={t(lang, 'torrserveCompat')}
                />
                <M3Switch
                  checked={sets.MergeAllM3U}
                  onChange={(v) => updateField('MergeAllM3U', v)}
                  label={t(lang, 'mergeAllM3u')}
                />
                <M3Switch
                  checked={sets.TrackTimecode}
                  onChange={(v) => updateField('TrackTimecode', v)}
                  label={t(lang, 'trackTimecode')}
                />
                <M3Switch
                  checked={sets.EnableDebug}
                  onChange={(v) => updateField('EnableDebug', v)}
                  label="Debug Logs"
                />
              </div>
            </>
          ) : (
            <>
              {/* Card 1: HTTP Basic Auth (accs.db) */}
              <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-semibold text-[var(--md-on-surface)]">
                    {t(lang, 'authCardTitle')}
                  </span>
                  <div className="flex items-center gap-2">
                    <span
                      className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-[11px] font-semibold ${
                        authInfo?.enabled
                          ? 'bg-emerald-500/15 text-emerald-400'
                          : 'bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)]'
                      }`}
                    >
                      <span
                        className={`w-2 h-2 rounded-full ${
                          authInfo?.enabled ? 'bg-emerald-400' : 'bg-[var(--md-outline)]'
                        }`}
                      />
                      {authInfo?.enabled
                        ? t(lang, 'authActiveBadge')
                        : t(lang, 'authInactiveBadge')}
                    </span>
                    <button
                      type="button"
                      disabled={authBusy || authInfo?.read_only}
                      onClick={() => void handleReloadAccounts()}
                      className="inline-flex items-center gap-1 px-2.5 py-1 rounded-full bg-[var(--md-surface-highest)] text-[var(--md-on-surface)] hover:opacity-90 disabled:opacity-50 cursor-pointer"
                    >
                      <RefreshCw className="w-3 h-3" />
                      {t(lang, 'authReloadDb')}
                    </button>
                  </div>
                </div>

                {authInfo && authInfo.users.length > 0 ? (
                  <div className="space-y-1.5">
                    {authInfo.users.map((uname) => {
                      const cantRemoveLast = authInfo.enabled && authInfo.users.length <= 1;
                      return (
                        <div
                          key={uname}
                          className="flex items-center justify-between rounded-xl bg-[var(--md-surface-high)] px-3 py-2"
                        >
                          <div className="flex items-center gap-2 min-w-0">
                            <span className="font-medium text-[var(--md-on-surface)] truncate">
                              {uname}
                            </span>
                            {authInfo.current_user === uname && (
                              <span className="px-2 py-0.5 rounded-full text-[10px] bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]">
                                you
                              </span>
                            )}
                          </div>
                          <button
                            type="button"
                            disabled={authBusy || authInfo.read_only || cantRemoveLast}
                            onClick={() => setPendingRemoveUser(uname)}
                            title={
                              cantRemoveLast
                                ? 'Cannot remove the last account while --httpauth is enabled'
                                : `Remove ${uname}`
                            }
                            className="p-1.5 rounded-full text-[var(--md-error)] hover:bg-[var(--md-error-container)]/40 disabled:opacity-40 cursor-pointer"
                          >
                            <Trash2 className="w-3.5 h-3.5" />
                          </button>
                        </div>
                      );
                    })}
                  </div>
                ) : (
                  <p className="text-[11px] text-[var(--md-on-surface-variant)]">
                    {t(lang, 'authUsersEmpty')}
                  </p>
                )}

                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2 pt-1">
                  <input
                    type="text"
                    placeholder={t(lang, 'usernameLabel')}
                    value={newUser}
                    disabled={authBusy || authInfo?.read_only}
                    onInput={(e) => setNewUser((e.target as HTMLInputElement).value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') {
                        e.preventDefault();
                        void handleSaveAccount();
                      }
                    }}
                    className="rounded-xl bg-[var(--md-surface-highest)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none"
                  />
                  <input
                    type="password"
                    placeholder={t(lang, 'passwordLabel')}
                    value={newPass}
                    disabled={authBusy || authInfo?.read_only}
                    onInput={(e) => setNewPass((e.target as HTMLInputElement).value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') {
                        e.preventDefault();
                        void handleSaveAccount();
                      }
                    }}
                    className="rounded-xl bg-[var(--md-surface-highest)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none"
                  />
                  <button
                    type="button"
                    disabled={authBusy || authInfo?.read_only || !newUser.trim() || !newPass}
                    onClick={() => void handleSaveAccount()}
                    className="px-3 py-2 rounded-xl bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-semibold hover:opacity-90 disabled:opacity-50 cursor-pointer"
                  >
                    {t(lang, 'authSaveAccount')}
                  </button>
                </div>
              </div>

              {/* Card 2: Built-in HTTPS / TLS */}
              <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-semibold text-[var(--md-on-surface)]">
                    {t(lang, 'tlsCardTitle')}
                  </span>
                  <div className="flex items-center gap-2">
                    <span
                      title={netStatus?.tls?.last_error ?? undefined}
                      className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-[11px] font-semibold ${
                        netStatus?.tls?.last_error
                          ? 'bg-[var(--md-error-container)] text-[var(--md-on-error-container)]'
                          : netStatus?.tls?.active
                            ? 'bg-emerald-500/15 text-emerald-400'
                            : 'bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)]'
                      }`}
                    >
                      <span
                        className={`w-2 h-2 rounded-full ${
                          netStatus?.tls?.last_error
                            ? 'bg-[var(--md-error)]'
                            : netStatus?.tls?.active
                              ? 'bg-emerald-400'
                              : 'bg-[var(--md-outline)]'
                        }`}
                      />
                      {netStatus?.tls?.last_error
                        ? `${t(lang, 'tlsErrorBadge')}: ${netStatus.tls.last_error}`
                        : netStatus?.tls?.active
                          ? `${t(lang, 'tlsActiveBadge')} :${netStatus.tls.port}`
                          : t(lang, 'tlsDisabledBadge')}
                    </span>
                    <button
                      type="button"
                      disabled={tlsReloadBusy || sets.SslPort <= 0}
                      onClick={() => void handleReloadCerts()}
                      className="inline-flex items-center gap-1 px-2.5 py-1 rounded-full bg-[var(--md-surface-highest)] text-[var(--md-on-surface)] hover:opacity-90 disabled:opacity-50 cursor-pointer"
                    >
                      <RefreshCw className="w-3 h-3" />
                      {t(lang, 'tlsReloadCerts')}
                    </button>
                  </div>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                  <label className="space-y-1">
                    <span className="text-[11px] text-[var(--md-on-surface-variant)]">
                      {t(lang, 'sslPortLabel')}
                    </span>
                    <input
                      type="number"
                      min={0}
                      max={65535}
                      value={sets.SslPort}
                      onInput={(e) =>
                        updateField(
                          'SslPort',
                          Math.max(0, Math.min(65535, Number((e.target as HTMLInputElement).value) || 0)),
                        )
                      }
                      className="w-full rounded-xl bg-[var(--md-surface-highest)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none tabular-nums"
                    />
                  </label>
                  <label className="space-y-1 sm:col-span-2">
                    <span className="text-[11px] text-[var(--md-on-surface-variant)]">
                      {t(lang, 'sslCertLabel')}
                    </span>
                    <input
                      type="text"
                      placeholder="/etc/letsencrypt/live/.../fullchain.pem"
                      value={sets.SslCert}
                      onInput={(e) =>
                        updateField('SslCert', (e.target as HTMLInputElement).value)
                      }
                      className="w-full rounded-xl bg-[var(--md-surface-highest)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none"
                    />
                  </label>
                </div>

                <label className="block space-y-1">
                  <span className="text-[11px] text-[var(--md-on-surface-variant)]">
                    {t(lang, 'sslKeyLabel')}
                  </span>
                  <input
                    type="text"
                    placeholder="/etc/letsencrypt/live/.../privkey.pem"
                    value={sets.SslKey}
                    onInput={(e) => updateField('SslKey', (e.target as HTMLInputElement).value)}
                    className="w-full rounded-xl bg-[var(--md-surface-highest)] px-3 py-2 text-xs text-[var(--md-on-surface)] outline-none"
                  />
                </label>

                <p className="text-[11px] text-[var(--md-on-surface-variant)]">
                  {t(lang, 'tlsSaveHint')}
                </p>
              </div>

              {secNotice && (
                <p className="rounded-xl bg-emerald-500/15 text-emerald-400 px-3.5 py-2 text-xs font-medium">
                  {secNotice}
                </p>
              )}
            </>
          )}

          {error && (
            <p className="rounded-xl bg-[var(--md-error-container)] text-[var(--md-on-error-container)] px-3.5 py-2.5 text-xs font-medium">
              {error}
            </p>
          )}
        </div>

        {/* Sticky Footer */}
        <div className="flex flex-wrap justify-between items-center gap-2 px-6 py-4 bg-[var(--md-surface-high)] border-t border-[var(--md-outline-variant)]/30">
          <button
            type="button"
            disabled={busy || !sets}
            onClick={() => setConfirmReset(true)}
            className="px-3.5 py-2 rounded-full text-xs font-semibold text-[var(--md-error)] hover:bg-[var(--md-error-container)]/40 transition cursor-pointer"
          >
            {t(lang, 'resetDefaults')}
          </button>
          <div className="flex gap-2">
            <button
              type="button"
              onClick={() => onCloseRef.current()}
              className="px-4 py-2 rounded-full text-xs font-semibold text-[var(--md-primary)] hover:bg-[var(--md-surface-highest)] transition cursor-pointer"
            >
              {t(lang, 'cancel')}
            </button>
            <button
              type="submit"
              disabled={busy || !sets}
              className="px-6 py-2 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] hover:opacity-90 text-xs font-semibold transition cursor-pointer"
            >
              {busy ? '...' : t(lang, 'save')}
            </button>
          </div>
        </div>
      </form>

      {confirmReset && (
        <ConfirmDialog
          title={t(lang, 'confirmResetTitle')}
          body={t(lang, 'confirmResetBody')}
          confirmLabel={t(lang, 'resetDefaults')}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={() => void handleReset()}
          onCancel={() => setConfirmReset(false)}
        />
      )}

      {pendingRemoveUser && (
        <ConfirmDialog
          title={lang === 'ru' ? `Удалить пользователя «${pendingRemoveUser}»?` : `Delete account "${pendingRemoveUser}"?`}
          body={
            lang === 'ru'
              ? 'Учётная запись будет удалена из accs.db и немедленно потеряет доступ.'
              : 'This account will be removed from accs.db and lose access immediately.'
          }
          confirmLabel={lang === 'ru' ? 'Удалить' : 'Delete'}
          cancelLabel={t(lang, 'cancel')}
          onConfirm={() => void handleRemoveAccount(pendingRemoveUser)}
          onCancel={() => setPendingRemoveUser(null)}
        />
      )}
    </div>
  );
}
