import { TorrentStat, type TorrentFileStat } from '../types';
import type { I18nKey } from '../i18n';

export function formatBytes(bytes?: number): string {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let idx = 0;
  let val = bytes;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx++;
  }
  return `${val >= 100 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[idx]}`;
}

export function formatSpeed(bytesPerSec?: number): string {
  return `${formatBytes(bytesPerSec)}/s`;
}

export function extractHashFromLink(link: string): string | null {
  const trimmed = link.trim();
  if (/^[0-9a-fA-F]{40}$/.test(trimmed)) return trimmed.toLowerCase();
  const match = trimmed.match(/urn:btih:([0-9a-fA-F]{40})/i);
  return match ? match[1].toLowerCase() : null;
}

export function isPlayableFile(path: string): boolean {
  return /\.(mkv|mp4|m4v|avi|mov|ts|m2ts|mts|webm|wmv|flv|mpg|mpeg|vob|ogv|3gp|mp3|flac|aac|m4a|ogg|opus|wav)$/i.test(
    path,
  );
}

export function isVideoFile(path: string): boolean {
  return /\.(mkv|mp4|m4v|avi|mov|ts|m2ts|mts|webm|wmv|flv|mpg|mpeg|vob|ogv|3gp)$/i.test(path);
}

export function fileBasename(path: string): string {
  const idx = path.lastIndexOf('/');
  return idx >= 0 ? path.slice(idx + 1) : path;
}

export function statLabelKey(stat: TorrentStat): I18nKey {
  switch (stat) {
    case TorrentStat.TorrentAdded:
      return 'statAdded';
    case TorrentStat.TorrentGettingInfo:
      return 'statGettingInfo';
    case TorrentStat.TorrentPreload:
      return 'statPreload';
    case TorrentStat.TorrentWorking:
      return 'statWorking';
    case TorrentStat.TorrentClosed:
      return 'statClosed';
    case TorrentStat.TorrentInDB:
      return 'statInDb';
  }
}

export function statBadgeClass(stat: TorrentStat): string {
  switch (stat) {
    case TorrentStat.TorrentGettingInfo:
      return 'bg-sky-500';
    case TorrentStat.TorrentPreload:
      return 'bg-amber-400';
    case TorrentStat.TorrentWorking:
      return 'bg-lime-500';
    case TorrentStat.TorrentClosed:
      return 'bg-rose-500';
    default:
      return 'bg-slate-400';
  }
}

export function parseTitleMeta(raw: string): { clean: string; year?: string; tags: string[] } {
  const yearMatch = raw.match(/\b(19\d{2}|20\d{2})\b/);
  const tags: string[] = [];
  if (/\b(2160p|4k|uhd)\b/i.test(raw)) tags.push('4K');
  else if (/\b1080p\b/i.test(raw)) tags.push('1080p');
  else if (/\b720p\b/i.test(raw)) tags.push('720p');
  if (/\b(hdr|dv|dolby\s*vision)\b/i.test(raw)) tags.push('HDR');
  if (/\bhevc|x265|h\.?265\b/i.test(raw)) tags.push('HEVC');

  const clean = raw
    .replace(/\./g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  return { clean, year: yearMatch?.[1], tags };
}

export interface FileGroup {
  seasonLabel: string | null;
  files: TorrentFileStat[];
}

export function groupFilesBySeason(files: TorrentFileStat[]): FileGroup[] {
  const map = new Map<string, TorrentFileStat[]>();
  for (const f of files) {
    const sMatch =
      f.path.match(/Season[\s._-]*(\d{1,2})/i) ||
      f.path.match(/\bS(\d{1,2})E\d{1,3}/i) ||
      f.path.match(/\b(\d{1,2})x\d{1,3}\b/i);
    const key = sMatch ? `Season ${parseInt(sMatch[1], 10)}` : '';
    const arr = map.get(key) ?? [];
    arr.push(f);
    map.set(key, arr);
  }
  const entries = Array.from(map.entries());
  if (entries.length <= 1 && entries[0]?.[0] === '') {
    return [{ seasonLabel: null, files }];
  }
  return entries.map(([k, list]) => ({
    seasonLabel: k || null,
    files: list,
  }));
}

export function buildStreamUrl(base: string, hash: string, f: TorrentFileStat): string {
  const name = encodeURIComponent(fileBasename(f.path));
  return `${base}/stream/${name}?link=${encodeURIComponent(hash)}&index=${f.id}&play`;
}
