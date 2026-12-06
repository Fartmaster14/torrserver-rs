import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import type { CacheState, ItemState } from '../types';
import { t, type Lang } from '../i18n';

interface CacheCanvasProps {
  cache: CacheState | null;
  lang: Lang;
}

interface BucketCell {
  startPiece: number;
  endPiece: number;
  completedFraction: number;
  partialFraction: number;
  hasReader: boolean;
  inWindow: boolean;
  maxPriority: number;
}

const PRIORITY_LABELS: Record<number, string> = {
  2: 'H',
  3: 'R',
  4: 'N',
  5: 'A',
};

function mergeBuckets(cache: CacheState, maxCells: number): BucketCell[] {
  const count = Math.max(0, cache.PiecesCount || 0);
  if (count === 0) return [];
  const step = Math.max(1, Math.ceil(count / maxCells));
  const numBuckets = Math.ceil(count / step);
  const cells: BucketCell[] = new Array(numBuckets);

  for (let b = 0; b < numBuckets; b++) {
    const startPiece = b * step;
    const endPiece = Math.min(count - 1, startPiece + step - 1);
    const span = endPiece - startPiece + 1;

    let completedCount = 0;
    let fillSum = 0;
    let maxPriority = 0;

    for (let p = startPiece; p <= endPiece; p++) {
      const piece: ItemState | undefined = cache.Pieces?.[String(p)];
      if (!piece) continue;
      if (piece.Completed) {
        completedCount++;
        fillSum += 1;
      } else if (piece.Length > 0 && piece.Size > 0) {
        fillSum += Math.min(1, piece.Size / piece.Length);
      }
      if (piece.Priority > maxPriority) maxPriority = piece.Priority;
    }

    let hasReader = false;
    let inWindow = false;
    for (const r of cache.Readers ?? []) {
      if (r.Reader >= startPiece && r.Reader <= endPiece) hasReader = true;
      if (r.End >= startPiece && r.Start <= endPiece) inWindow = true;
    }

    cells[b] = {
      startPiece,
      endPiece,
      completedFraction: completedCount / span,
      partialFraction: fillSum / span,
      hasReader,
      inWindow,
      maxPriority,
    };
  }
  return cells;
}

export function CacheCanvas({ cache, lang }: CacheCanvasProps) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const [expanded, setExpanded] = useState(false);
  const [hoverInfo, setHoverInfo] = useState<string>('');

  const isIdle = !cache || (cache.PiecesCount || 0) === 0;
  const maxCells = expanded ? 1200 : 320;
  const buckets = useMemo(() => {
    if (!cache || (cache.PiecesCount || 0) === 0) {
      // Draw a subtle empty piece matrix so the Canvas Map & legend remain informative while Idle.
      return Array.from({ length: 64 }, (_, i): BucketCell => ({
        startPiece: i,
        endPiece: i,
        completedFraction: 0,
        partialFraction: 0,
        hasReader: false,
        inWindow: false,
        maxPriority: 0,
      }));
    }
    return mergeBuckets(cache, maxCells);
  }, [cache, maxCells]);
  const cols = expanded ? 48 : 32;
  const rows = Math.max(1, Math.ceil(buckets.length / cols));
  const cellSize = expanded ? 12 : 11;
  const gap = 3;

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const width = cols * (cellSize + gap) + gap;
    const height = rows * (cellSize + gap) + gap;

    canvas.width = Math.floor(width * dpr);
    canvas.height = Math.floor(height * dpr);
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;

    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const styles = getComputedStyle(document.documentElement);
    const emptyBg = styles.getPropertyValue('--md-surface-highest').trim() || '#303838';
    const primaryCol = styles.getPropertyValue('--md-primary').trim() || '#6BD8CB';
    const textCol = styles.getPropertyValue('--md-on-surface').trim() || '#E0E3E2';

    for (let i = 0; i < buckets.length; i++) {
      const cell = buckets[i];
      const c = i % cols;
      const r = Math.floor(i / cols);
      const x = gap + c * (cellSize + gap);
      const y = gap + r * (cellSize + gap);

      ctx.fillStyle = emptyBg;
      ctx.beginPath();
      ctx.roundRect(x, y, cellSize, cellSize, 2.5);
      ctx.fill();

      if (cell.completedFraction >= 0.999) {
        ctx.fillStyle = primaryCol;
        ctx.beginPath();
        ctx.roundRect(x, y, cellSize, cellSize, 2.5);
        ctx.fill();
      } else if (cell.partialFraction > 0.01) {
        const fillH = Math.max(3, Math.round(cellSize * cell.partialFraction));
        ctx.fillStyle = cell.completedFraction > 0 ? primaryCol : '#38bdf8';
        ctx.beginPath();
        ctx.roundRect(x, y + (cellSize - fillH), cellSize, fillH, 2);
        ctx.fill();
      }

      if (cell.hasReader) {
        ctx.strokeStyle = '#fbbf24';
        ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.roundRect(x + 0.5, y + 0.5, cellSize - 1, cellSize - 1, 2.5);
        ctx.stroke();
      } else if (cell.inWindow) {
        ctx.strokeStyle = '#f59e0b';
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.roundRect(x + 0.5, y + 0.5, cellSize - 1, cellSize - 1, 2.5);
        ctx.stroke();
      }

      const prioLabel = PRIORITY_LABELS[cell.maxPriority];
      if (expanded && prioLabel && !cell.completedFraction) {
        ctx.fillStyle = textCol;
        ctx.font = 'bold 8px monospace';
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(prioLabel, x + cellSize / 2, y + cellSize / 2 + 0.5);
      }
    }
  }, [buckets, cols, rows, cellSize, expanded]);

  const handleMouseMove = (e: MouseEvent) => {
    const canvas = canvasRef.current;
    if (!canvas || isIdle || buckets.length === 0) return;
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;
    const c = Math.floor(x / (cellSize + gap));
    const r = Math.floor(y / (cellSize + gap));
    const idx = r * cols + c;
    const b = buckets[idx];
    if (!b) {
      setHoverInfo('');
      return;
    }
    const pieceRange =
      b.startPiece === b.endPiece ? `#${b.startPiece}` : `#${b.startPiece}-${b.endPiece}`;
    const pct = Math.round(b.partialFraction * 100);
    setHoverInfo(`${pieceRange} · ${pct}%`);
  };

  return (
    <div className="rounded-2xl bg-[var(--md-surface)] p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
        <div className="flex items-center gap-3">
          <span className="font-semibold text-[var(--md-on-surface)]">
            {t(lang, 'cacheMap')}{' '}
            <span className="tabular-nums text-[var(--md-on-surface-variant)]">
              ({cache?.PiecesCount ?? 0})
            </span>
          </span>
          {isIdle && (
            <span className="px-2.5 py-0.5 rounded-full bg-[var(--md-surface-highest)] text-[var(--md-on-surface-variant)] text-[11px] font-medium">
              {t(lang, 'statInDb')}
            </span>
          )}
          {hoverInfo && (
            <span className="px-2.5 py-0.5 rounded-full bg-[var(--md-primary-container)] text-[var(--md-on-primary-container)] font-mono tabular-nums font-medium">
              {hoverInfo}
            </span>
          )}
        </div>
        <button
          type="button"
          onClick={() => setExpanded((v) => !v)}
          className="px-3 py-1 rounded-full bg-[var(--md-surface-high)] hover:bg-[var(--md-surface-highest)] text-[var(--md-on-surface)] font-medium transition cursor-pointer"
        >
          {t(lang, expanded ? 'collapseMap' : 'expandMap')}
        </button>
      </div>

      <div className="overflow-x-auto max-h-60 overflow-y-auto rounded-xl bg-[var(--md-surface-low)] p-2">
        <canvas
          ref={canvasRef}
          onMouseMove={handleMouseMove}
          onMouseLeave={() => setHoverInfo('')}
          className="block mx-auto"
        />
      </div>

      <div className="flex flex-wrap items-center gap-4 text-[11px] text-[var(--md-on-surface-variant)]">
        <span className="inline-flex items-center gap-1.5">
          <span className="w-2.5 h-2.5 rounded-xs bg-[var(--md-primary)] inline-block" />
          {t(lang, 'legendCompleted')}
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="w-2.5 h-2.5 rounded-xs border-2 border-amber-400 inline-block" />
          {t(lang, 'legendWindow')}
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="w-2.5 h-2.5 rounded-xs bg-sky-400 inline-block" />
          {t(lang, 'legendPartial')}
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="w-2.5 h-2.5 rounded-xs bg-[var(--md-surface-highest)] inline-block" />
          {t(lang, 'legendEmpty')}
        </span>
      </div>
    </div>
  );
}
