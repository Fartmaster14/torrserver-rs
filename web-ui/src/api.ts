import type {
  AuthAccountsStatus,
  BTSets,
  CacheState,
  ImportStats,
  NetworkStatus,
  PosterCandidate,
  SubtitleTrack,
  TlsRuntimeStatus,
  TMDBConfig,
  TorrentStatus,
  UpdateApplyResult,
  UpdateCheckResult,
  Viewed,
} from './types';

async function parseError(resp: Response): Promise<string> {
  const txt = await resp.text().catch(() => '');
  try {
    const parsed = JSON.parse(txt);
    if (parsed && typeof parsed.error === 'string') return parsed.error;
  } catch {
    // ignore JSON parse failure
  }
  return txt || `${resp.status} ${resp.statusText}`;
}

async function postJson<T>(url: string, body: unknown): Promise<T> {
  const resp = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!resp.ok) {
    throw new Error(await parseError(resp));
  }
  const text = await resp.text();
  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

export const api = {
  async echo(): Promise<string> {
    const resp = await fetch('/echo');
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.text()).trim();
  },

  async listTorrents(): Promise<TorrentStatus[]> {
    return (await postJson<TorrentStatus[]>('/torrents', { action: 'list' })) ?? [];
  },

  async getTorrent(hash: string): Promise<TorrentStatus | null> {
    const resp = await fetch('/torrents', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ action: 'get', hash }),
    });
    if (resp.status === 404) return null;
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.json()) as TorrentStatus;
  },

  async addTorrent(params: {
    link: string;
    title?: string;
    poster?: string;
    category?: string;
    data?: string;
    save_to_db?: boolean;
  }): Promise<TorrentStatus> {
    return postJson<TorrentStatus>('/torrents', {
      action: 'add',
      save_to_db: true,
      ...params,
    });
  },

  async updateTorrent(params: {
    hash: string;
    title?: string;
    poster?: string;
    category?: string;
    data?: string;
  }): Promise<void> {
    await postJson<void>('/torrents', { action: 'set', ...params });
  },

  async dropTorrent(hash: string): Promise<void> {
    await postJson<void>('/torrents', { action: 'drop', hash });
  },

  async removeTorrent(hash: string): Promise<void> {
    await postJson<void>('/torrents', { action: 'rem', hash });
  },

  async wipeTorrents(): Promise<void> {
    await postJson<void>('/torrents', { action: 'wipe' });
  },

  async uploadTorrents(
    files: File[],
    meta: { save: boolean; title?: string; category?: string; poster?: string },
  ): Promise<TorrentStatus | TorrentStatus[]> {
    const fd = new FormData();
    if (meta.save) fd.append('save', 'true');
    if (meta.title) fd.append('title', meta.title);
    if (meta.category) fd.append('category', meta.category);
    if (meta.poster) fd.append('poster', meta.poster);
    for (const file of files) {
      fd.append('file', file);
    }
    const resp = await fetch('/torrent/upload', { method: 'POST', body: fd });
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.json()) as TorrentStatus | TorrentStatus[];
  },

  async getCache(hash: string): Promise<CacheState | null> {
    const resp = await fetch('/cache', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ action: 'get', hash }),
    });
    if (resp.status === 404) return null;
    if (!resp.ok) throw new Error(await parseError(resp));
    const obj = (await resp.json()) as Partial<CacheState>;
    if (!obj || typeof obj.PiecesCount !== 'number') return null;
    return obj as CacheState;
  },

  async listViewed(hash = ''): Promise<Viewed[]> {
    return (await postJson<Viewed[]>('/viewed', { action: 'list', hash })) ?? [];
  },

  async markViewed(hash: string, file_index: number, timecode = 0): Promise<void> {
    await postJson<void>('/viewed', { action: 'set', hash, file_index, timecode });
  },

  async clearViewed(hash: string, file_index = -1): Promise<void> {
    await postJson<void>('/viewed', { action: 'rem', hash, file_index });
  },

  async getSettings(): Promise<BTSets> {
    return postJson<BTSets>('/settings', { action: 'get' });
  },

  async saveSettings(sets: BTSets): Promise<void> {
    await postJson<void>('/settings', { action: 'set', sets });
  },

  async resetSettings(): Promise<void> {
    await postJson<void>('/settings', { action: 'def' });
  },

  async getMediaBase(): Promise<string> {
    try {
      const resp = await fetch('/mediabase');
      if (!resp.ok) return window.location.origin;
      const data = (await resp.json()) as { base?: string };
      return data.base || window.location.origin;
    } catch {
      return window.location.origin;
    }
  },

  async getTmdbSettings(): Promise<TMDBConfig | null> {
    try {
      const resp = await fetch('/tmdb/settings');
      if (!resp.ok) return null;
      return (await resp.json()) as TMDBConfig;
    } catch {
      return null;
    }
  },

  async getSubtitles(hash: string, id: number): Promise<SubtitleTrack[]> {
    try {
      const resp = await fetch(`/subs/${hash}/${id}`);
      if (!resp.ok) return [];
      return (await resp.json()) as SubtitleTrack[];
    } catch {
      return [];
    }
  },

  async preloadFile(hash: string, index: number): Promise<void> {
    await fetch(`/stream?link=${encodeURIComponent(hash)}&index=${index}&preload`);
  },

  async getNetworkStatus(): Promise<NetworkStatus | null> {
    try {
      const resp = await fetch('/network/status');
      if (!resp.ok) return null;
      return (await resp.json()) as NetworkStatus;
    } catch {
      return null;
    }
  },

  async searchPosters(query: string): Promise<PosterCandidate[]> {
    const resp = await fetch(`/poster/search?q=${encodeURIComponent(query)}`);
    if (!resp.ok) return [];
    const data = (await resp.json()) as { results?: PosterCandidate[] };
    return data.results ?? [];
  },

  async importBboltDb(file: File): Promise<ImportStats> {
    const fd = new FormData();
    fd.append('file', file);
    const resp = await fetch('/db/import', { method: 'POST', body: fd });
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.json()) as ImportStats;
  },

  async getAuthAccounts(): Promise<AuthAccountsStatus> {
    const resp = await fetch('/auth/accounts');
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.json()) as AuthAccountsStatus;
  },

  async setAuthAccount(username: string, password: string): Promise<AuthAccountsStatus> {
    return postJson<AuthAccountsStatus>('/auth/accounts', {
      action: 'set',
      username,
      password,
    });
  },

  async removeAuthAccount(username: string): Promise<AuthAccountsStatus> {
    return postJson<AuthAccountsStatus>('/auth/accounts', {
      action: 'rem',
      username,
    });
  },

  async reloadAuthAccounts(): Promise<AuthAccountsStatus> {
    return postJson<AuthAccountsStatus>('/auth/accounts', {
      action: 'reload',
    });
  },

  async reloadTlsCertificates(): Promise<TlsRuntimeStatus> {
    return postJson<TlsRuntimeStatus>('/tls/reload', {});
  },

  async shutdown(): Promise<void> {
    const resp = await fetch('/shutdown/user');
    if (!resp.ok) throw new Error(await parseError(resp));
  },

  async restartServer(): Promise<{ status: string }> {
    return postJson<{ status: string }>('/restart', {});
  },

  async checkUpdate(force = false): Promise<UpdateCheckResult> {
    const url = force ? '/update/check?force=1' : '/update/check';
    const resp = await fetch(url);
    if (!resp.ok) throw new Error(await parseError(resp));
    return (await resp.json()) as UpdateCheckResult;
  },

  async applyUpdate(): Promise<UpdateApplyResult> {
    return postJson<UpdateApplyResult>('/update/apply', {});
  },
};
