import { useEffect, useRef, useState } from 'preact/hooks';
import { api } from '../api';
import type { SubtitleTrack, TorrentFileStat } from '../types';
import { buildStreamUrl, fileBasename } from '../utils/format';
import { t, type Lang } from '../i18n';
import { X } from './Icons';

interface VideoPlayerModalProps {
  hash: string;
  file: TorrentFileStat;
  mediaBase: string;
  trackTimecode: boolean;
  initialTimecode?: number;
  lang: Lang;
  onClose: () => void;
}

export function VideoPlayerModal({
  hash,
  file,
  mediaBase,
  trackTimecode,
  initialTimecode = 0,
  lang,
  onClose,
}: VideoPlayerModalProps) {
  const videoRef = useRef<HTMLVideoElement | null>(null);
  const lastSavedRef = useRef<number>(0);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const [subs, setSubs] = useState<SubtitleTrack[]>([]);

  useEffect(() => {
    void api.markViewed(hash, file.id, initialTimecode).catch(() => {});
    void api.getSubtitles(hash, file.id).then(setSubs);
  }, [hash, file.id, initialTimecode]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  const src = buildStreamUrl(mediaBase, hash, file);

  const handleLoadedMetadata = () => {
    const el = videoRef.current;
    if (el && trackTimecode && initialTimecode > 3 && initialTimecode < el.duration - 5) {
      el.currentTime = initialTimecode;
    }
  };

  const handleTimeUpdate = () => {
    if (!trackTimecode) return;
    const el = videoRef.current;
    if (!el) return;
    const now = Date.now();
    if (now - lastSavedRef.current > 5000) {
      lastSavedRef.current = now;
      void api.markViewed(hash, file.id, el.currentTime).catch(() => {});
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-3 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCloseRef.current();
      }}
    >
      <div className="m3-dialog-enter w-full max-w-5xl rounded-[28px] bg-[var(--md-surface-high)] shadow-2xl overflow-hidden">
        <div className="flex items-center justify-between px-5 py-3.5">
          <h3 className="text-sm font-semibold text-[var(--md-on-surface)] truncate pr-4">
            {fileBasename(file.path)}
          </h3>
          <button
            type="button"
            onClick={() => onCloseRef.current()}
            aria-label={t(lang, 'close')}
            className="p-1.5 rounded-full text-[var(--md-on-surface-variant)] hover:bg-[var(--md-surface-highest)] cursor-pointer"
          >
            <X className="w-5 h-5" />
          </button>
        </div>
        <div className="bg-black flex items-center justify-center">
          <video
            ref={videoRef}
            src={src}
            controls
            autoPlay
            playsInline
            onLoadedMetadata={handleLoadedMetadata}
            onTimeUpdate={handleTimeUpdate}
            className="w-full max-h-[78vh] outline-none"
          >
            {subs.map((tr) => (
              <track key={tr.index} kind="subtitles" label={tr.label} src={tr.url} />
            ))}
          </video>
        </div>
      </div>
    </div>
  );
}
