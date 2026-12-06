import { useEffect, useRef, useState } from 'preact/hooks';
import { api } from '../api';
import type { PosterCandidate, TorrentStatus } from '../types';
import { extractHashFromLink } from '../utils/format';
import { t, type Lang } from '../i18n';
import { ChevronDown, ChevronUp, Link, Plus, Upload, X } from './Icons';
import { M3Switch } from './M3Switch';
import { PosterImage } from './PosterImage';

function extractMagnetName(raw: string): string {
  try {
    if (raw.trim().toLowerCase().startsWith('magnet:')) {
      const q = raw.split('?')[1] ?? '';
      return new URLSearchParams(q).get('dn') ?? '';
    }
  } catch {
    // ignore invalid query strings
  }
  return '';
}

interface AddModalProps {
  lang: Lang;
  existingHashes: Set<string>;
  editing?: TorrentStatus | null;
  onClose: () => void;
  onSuccess: (message: string) => void;
}

export function AddModal({
  lang,
  existingHashes,
  editing,
  onClose,
  onSuccess,
}: AddModalProps) {
  const [sourceTab, setSourceTab] = useState<'link' | 'upload'>('link');
  const [link, setLink] = useState('');
  const [files, setFiles] = useState<File[]>([]);
  const [title, setTitle] = useState(editing?.title ?? '');
  const [category, setCategory] = useState(editing?.category ?? '');
  const [poster, setPoster] = useState(editing?.poster ?? '');
  const [saveToDb, setSaveToDb] = useState(true);
  const [showAdvanced, setShowAdvanced] = useState(Boolean(editing));
  const [dragging, setDragging] = useState(false);
  const [busy, setBusy] = useState(false);
  const [searchingPoster, setSearchingPoster] = useState(false);
  const [error, setError] = useState('');
  const [postersFound, setPostersFound] = useState<PosterCandidate[]>([]);

  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  const parsedHash = !editing ? extractHashFromLink(link) : null;
  const isDuplicate = Boolean(parsedHash && existingHashes.has(parsedHash));

  const handlePosterSearch = async () => {
    const fallbackName = extractMagnetName(link) || (files[0]?.name ?? '').replace(/\.torrent$/i, '');
    const query = title.trim() || fallbackName.trim();
    if (!query) return;
    setSearchingPoster(true);
    setPostersFound([]);
    try {
      const results = await api.searchPosters(query);
      setPostersFound(results);
      if (results[0]?.poster && !poster) {
        setPoster(results[0].poster);
      }
    } catch {
      // ignore poster lookup errors
    } finally {
      setSearchingPoster(false);
    }
  };

  const handleSubmit = async (e: Event) => {
    e.preventDefault();
    setError('');
    setBusy(true);
    try {
      if (editing) {
        await api.updateTorrent({
          hash: editing.hash,
          title: title.trim(),
          category,
          poster: poster.trim(),
        });
        onSuccess(t(lang, 'torrentUpdated'));
      } else if (sourceTab === 'upload' || (files.length > 0 && !link.trim())) {
        if (files.length === 0) {
          setError(t(lang, 'dropFilesHere'));
          setBusy(false);
          return;
        }
        await api.uploadTorrents(files, {
          save: saveToDb,
          title: files.length === 1 ? title.trim() : undefined,
          category,
          poster: files.length === 1 ? poster.trim() : undefined,
        });
        onSuccess(t(lang, 'torrentAdded'));
      } else {
        if (!link.trim()) {
          setError(t(lang, 'linkPlaceholder'));
          setBusy(false);
          return;
        }
        await api.addTorrent({
          link: link.trim(),
          title: title.trim(),
          category,
          poster: poster.trim(),
          save_to_db: saveToDb,
        });
        onSuccess(t(lang, 'torrentAdded'));
      }
      onCloseRef.current();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-40 flex items-center justify-center bg-black/60 p-4 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCloseRef.current();
      }}
    >
      <form
        onSubmit={handleSubmit}
        className="m3-dialog-enter w-full max-w-lg rounded-[28px] bg-[var(--md-surface-high)] shadow-2xl flex flex-col max-h-[90vh] overflow-hidden"
      >
        <div className="flex items-center justify-between px-6 pt-6 pb-4">
          <h2 className="text-xl font-semibold text-[var(--md-on-surface)]">
            {t(lang, editing ? 'editTorrent' : 'addTorrent')}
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

        <div className="px-6 pb-4 space-y-4 overflow-y-auto">
          {!editing && (
            <>
              <div className="grid grid-cols-2 gap-1 p-1 rounded-full bg-[var(--md-surface)]">
                <button
                  type="button"
                  onClick={() => setSourceTab('link')}
                  className={`inline-flex items-center justify-center gap-2 py-2 px-3 rounded-full text-xs font-semibold transition cursor-pointer ${
                    sourceTab === 'link'
                      ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                      : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
                  }`}
                >
                  <Link className="w-3.5 h-3.5" />
                  {t(lang, 'tabLink')}
                </button>
                <button
                  type="button"
                  onClick={() => setSourceTab('upload')}
                  className={`inline-flex items-center justify-center gap-2 py-2 px-3 rounded-full text-xs font-semibold transition cursor-pointer ${
                    sourceTab === 'upload'
                      ? 'bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)]'
                      : 'text-[var(--md-on-surface-variant)] hover:text-[var(--md-on-surface)]'
                  }`}
                >
                  <Upload className="w-3.5 h-3.5" />
                  {t(lang, 'tabUpload')}
                </button>
              </div>

              {sourceTab === 'link' ? (
                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[var(--md-on-surface-variant)]">
                    {t(lang, 'linkLabel')}
                  </label>
                  <input
                    type="text"
                    autoFocus
                    value={link}
                    onInput={(e) => setLink((e.target as HTMLInputElement).value)}
                    placeholder={t(lang, 'linkPlaceholder')}
                    className="w-full rounded-xl bg-[var(--md-surface)] px-3.5 py-2.5 text-sm text-[var(--md-on-surface)] placeholder:text-[var(--md-on-surface-variant)]/60 ring-1 ring-inset ring-[var(--md-outline-variant)]/50 focus:ring-2 focus:ring-[var(--md-primary)] outline-none"
                  />
                  {isDuplicate && (
                    <p className="text-xs text-amber-400 font-medium pt-0.5">
                      {t(lang, 'duplicateWarning')}
                    </p>
                  )}
                </div>
              ) : (
                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[var(--md-on-surface-variant)]">
                    {t(lang, 'uploadLabel')}
                  </label>
                  <label
                    onDragOver={(e) => {
                      e.preventDefault();
                      setDragging(true);
                    }}
                    onDragLeave={() => setDragging(false)}
                    onDrop={(e) => {
                      e.preventDefault();
                      setDragging(false);
                      if (e.dataTransfer?.files?.length) {
                        setFiles(Array.from(e.dataTransfer.files));
                      }
                    }}
                    className={`flex flex-col items-center justify-center gap-2 rounded-2xl border-2 border-dashed px-5 py-7 text-center text-xs cursor-pointer transition ${
                      dragging
                        ? 'border-[var(--md-primary)] bg-[var(--md-primary-container)]/20 text-[var(--md-on-surface)]'
                        : 'border-[var(--md-outline-variant)] bg-[var(--md-surface)]/70 hover:border-[var(--md-primary)]/70 text-[var(--md-on-surface-variant)]'
                    }`}
                  >
                    <Upload className="w-6 h-6 text-[var(--md-primary)]" />
                    <input
                      type="file"
                      multiple
                      accept=".torrent"
                      className="hidden"
                      onChange={(e) => {
                        const list = (e.target as HTMLInputElement).files;
                        if (list) setFiles(Array.from(list));
                      }}
                    />
                    <span className="font-medium">
                      {files.length > 0
                        ? files.map((f) => f.name).join(', ')
                        : t(lang, 'dropFilesHere')}
                    </span>
                  </label>
                </div>
              )}
            </>
          )}

          {!editing && (
            <button
              type="button"
              onClick={() => setShowAdvanced((v) => !v)}
              className="w-full flex items-center justify-between px-3 py-2 rounded-xl bg-[var(--md-surface)] hover:bg-[var(--md-surface-highest)]/50 text-xs font-semibold text-[var(--md-on-surface-variant)] transition cursor-pointer"
            >
              <span>{t(lang, 'advancedMeta')}</span>
              {showAdvanced ? <ChevronUp className="w-4 h-4" /> : <ChevronDown className="w-4 h-4" />}
            </button>
          )}

          {showAdvanced && (
            <div className="space-y-3 rounded-2xl bg-[var(--md-surface)] p-4">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                <div>
                  <label className="block text-xs font-medium text-[var(--md-on-surface-variant)] mb-1">
                    {t(lang, 'titleLabel')}
                  </label>
                  <input
                    type="text"
                    value={title}
                    onInput={(e) => setTitle((e.target as HTMLInputElement).value)}
                    className="w-full rounded-xl bg-[var(--md-surface-high)] px-3 py-2 text-sm text-[var(--md-on-surface)] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                </div>

                <div>
                  <label className="block text-xs font-medium text-[var(--md-on-surface-variant)] mb-1">
                    {t(lang, 'category')}
                  </label>
                  <select
                    value={category}
                    onChange={(e) => setCategory((e.target as HTMLSelectElement).value)}
                    className="w-full rounded-xl bg-[var(--md-surface-high)] pl-3 pr-8 py-2 text-sm text-[var(--md-on-surface)] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  >
                    <option value="">{t(lang, 'catUncat')}</option>
                    <option value="movie">{t(lang, 'catMovie')}</option>
                    <option value="tv">{t(lang, 'catTv')}</option>
                    <option value="music">{t(lang, 'catMusic')}</option>
                    <option value="other">{t(lang, 'catOther')}</option>
                  </select>
                </div>
              </div>

              <div>
                <label className="block text-xs font-medium text-[var(--md-on-surface-variant)] mb-1">
                  {t(lang, 'posterLabel')}
                </label>
                <div className="flex gap-2">
                  <input
                    type="url"
                    value={poster}
                    onInput={(e) => setPoster((e.target as HTMLInputElement).value)}
                    placeholder="https://..."
                    className="flex-1 rounded-xl bg-[var(--md-surface-high)] px-3 py-2 text-sm text-[var(--md-on-surface)] outline-none focus:ring-2 focus:ring-[var(--md-primary)]"
                  />
                  <button
                    type="button"
                    disabled={searchingPoster}
                    onClick={() => void handlePosterSearch()}
                    className="px-3.5 py-2 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] text-xs font-semibold disabled:opacity-60 cursor-pointer shrink-0"
                  >
                    {searchingPoster ? '...' : t(lang, 'tmdbSearch')}
                  </button>
                </div>
                {poster && (
                  <div className="mt-2 h-24 w-16 rounded-xl overflow-hidden bg-[var(--md-surface-high)]">
                    <PosterImage
                      src={poster}
                      alt="poster preview"
                      fallback={<div className="w-full h-full" />}
                    />
                  </div>
                )}
                {postersFound.length > 0 && (
                  <div className="mt-2 flex gap-2 overflow-x-auto pb-1">
                    {postersFound.map((item) => (
                      <button
                        key={item.poster}
                        type="button"
                        title={`${item.title}${item.year ? ` (${item.year})` : ''} · ${item.source}`}
                        onClick={() => setPoster(item.poster)}
                        className="shrink-0 w-14 h-20 rounded-xl overflow-hidden ring-2 ring-transparent hover:ring-[var(--md-primary)] cursor-pointer bg-[var(--md-surface-high)]"
                      >
                        <PosterImage
                          src={item.poster}
                          alt={item.title}
                          fallback={<div className="w-full h-full" />}
                        />
                      </button>
                    ))}
                  </div>
                )}
              </div>

              {!editing && (
                <M3Switch
                  checked={saveToDb}
                  onChange={setSaveToDb}
                  label={t(lang, 'saveToDb')}
                />
              )}
            </div>
          )}

          {error && (
            <p className="rounded-xl bg-[var(--md-error-container)] text-[var(--md-on-error-container)] px-3.5 py-2.5 text-xs font-medium">
              {error}
            </p>
          )}
        </div>

        <div className="flex justify-end gap-2 px-6 py-4 bg-[var(--md-surface-high)] border-t border-[var(--md-outline-variant)]/30">
          <button
            type="button"
            onClick={() => onCloseRef.current()}
            className="px-4 py-2 rounded-full text-sm font-medium text-[var(--md-primary)] hover:bg-[var(--md-surface-highest)] transition cursor-pointer"
          >
            {t(lang, 'cancel')}
          </button>
          <button
            type="submit"
            disabled={busy}
            className="inline-flex items-center gap-1.5 px-6 py-2 rounded-full bg-[var(--md-primary)] text-[var(--md-on-primary)] hover:opacity-90 disabled:opacity-60 text-sm font-semibold transition cursor-pointer"
          >
            {!editing && <Plus className="w-4 h-4" />}
            {busy ? '...' : t(lang, editing ? 'save' : 'addTorrent')}
          </button>
        </div>
      </form>
    </div>
  );
}
