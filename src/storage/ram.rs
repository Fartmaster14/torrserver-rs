use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    path::Path,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, bail};
use dashmap::DashMap;
use librqbit::{
    ManagedTorrent, ManagedTorrentShared, TorrentMetadata,
    storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage},
};
use librqbit_core::{
    hash_id::Id20,
    lengths::{Lengths, ValidPieceIndex},
};
use parking_lot::{Mutex, RwLock};

use crate::models::{CacheState, ItemState, ReaderState, TorrentStatus};

const MAX_INLINE_READER_WINDOWS: usize = 4;

enum ReaderWindows {
    Inline {
        buf: [(u32, u32, u32); MAX_INLINE_READER_WINDOWS],
        len: usize,
    },
    Heap(Vec<(u32, u32, u32)>),
}

impl ReaderWindows {
    fn new() -> Self {
        Self::Inline {
            buf: [(0, 0, 0); MAX_INLINE_READER_WINDOWS],
            len: 0,
        }
    }

    fn push(&mut self, window: (u32, u32, u32)) {
        match self {
            Self::Inline { buf, len } => {
                if *len < MAX_INLINE_READER_WINDOWS {
                    buf[*len] = window;
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(MAX_INLINE_READER_WINDOWS + 4);
                    vec.extend_from_slice(&buf[..*len]);
                    vec.push(window);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(window),
        }
    }

    fn as_slice(&self) -> &[(u32, u32, u32)] {
        match self {
            Self::Inline { buf, len } => &buf[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

const POOL_MAX_BYTES: u64 = 16 * 1024 * 1024;

fn compute_max_pooled(effective_cap: u64, piece_len: usize) -> usize {
    ((effective_cap / 4).min(POOL_MAX_BYTES) / piece_len.max(1) as u64).clamp(1, 8) as usize
}

/// Bounded pool of piece buffers to avoid heap fragmentation on embedded devices.
struct BufferPool {
    piece_len: usize,
    max_pooled: AtomicUsize,
    free: Mutex<Vec<Box<[u8]>>>,
}

impl BufferPool {
    fn new(piece_len: usize, max_pooled: usize) -> Self {
        Self {
            piece_len,
            max_pooled: AtomicUsize::new(max_pooled),
            free: Mutex::new(Vec::new()),
        }
    }

    fn set_max_pooled(&self, max_pooled: usize) {
        self.max_pooled.store(max_pooled, Ordering::Release);
        let mut pool = self.free.lock();
        if pool.len() > max_pooled {
            pool.truncate(max_pooled);
        }
    }

    fn acquire(&self) -> Box<[u8]> {
        let popped = self.free.lock().pop();
        popped.unwrap_or_else(|| vec![0u8; self.piece_len].into_boxed_slice())
    }

    fn release(&self, buf: Box<[u8]>) {
        if buf.len() != self.piece_len {
            return;
        }
        let max_pooled = self.max_pooled.load(Ordering::Acquire);
        let mut pool = self.free.lock();
        if pool.len() < max_pooled {
            pool.push(buf);
        }
    }

    fn clear_free(&self) {
        self.free.lock().clear();
    }
}

struct PieceSlot {
    data: RwLock<Option<Box<[u8]>>>,
    allocated: AtomicBool,
    written_bytes: AtomicU64,
    completed: AtomicBool,
    last_access: AtomicU64,
}

impl PieceSlot {
    fn new() -> Self {
        Self {
            data: RwLock::new(None),
            allocated: AtomicBool::new(false),
            written_bytes: AtomicU64::new(0),
            completed: AtomicBool::new(false),
            last_access: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ReaderCursor {
    file_id: usize,
    position: u64,
    lookahead_bytes: u64,
}

/// Thread-safe sliding-window ring-buffer cache for a single torrent.
///
/// Strictly enforces `capacity_bytes` (`BTSets.CacheSize`), pools piece buffers,
/// tracks active reader cursors for read-ahead/eviction, and exports `/cache` telemetry.
pub struct TorrRamCache {
    info_hash: Id20,
    lengths: Lengths,
    file_offsets: Vec<(u64, u64)>, // (offset_in_torrent, len)
    capacity_bytes: AtomicU64,
    readahead_pct: AtomicU8,
    allocated_bytes: AtomicU64,
    inflight_allocated_bytes: AtomicU64,
    access_seq: AtomicU64,
    last_reader_activity: AtomicU64,
    pool: BufferPool,
    slots: Vec<PieceSlot>,
    allocated_slots: RwLock<HashSet<usize>>,
    reserved_pieces: Mutex<HashMap<u32, Instant>>,
    has_reserved_pieces: AtomicBool,
    readers: RwLock<HashMap<usize, ReaderCursor>>,
    last_active_file: RwLock<Option<usize>>,
    eviction_lock: Mutex<()>,
    pending_evictions: Mutex<VecDeque<ValidPieceIndex>>,
    has_pending_evictions: AtomicBool,
    torrent_handle: RwLock<Option<Weak<ManagedTorrent>>>,
}

impl TorrRamCache {
    pub fn new(
        info_hash: Id20,
        lengths: Lengths,
        file_offsets: Vec<(u64, u64)>,
        capacity_bytes: u64,
        readahead_pct: u8,
    ) -> Self {
        let piece_len = lengths.default_piece_length().max(1) as usize;
        let total_pieces = lengths.total_pieces() as usize;
        let effective_cap = capacity_bytes.max(piece_len as u64);
        let max_pooled = compute_max_pooled(effective_cap, piece_len);

        let mut slots = Vec::with_capacity(total_pieces);
        for _ in 0..total_pieces {
            slots.push(PieceSlot::new());
        }

        Self {
            info_hash,
            lengths,
            file_offsets,
            capacity_bytes: AtomicU64::new(effective_cap),
            readahead_pct: AtomicU8::new(readahead_pct.clamp(5, 100)),
            allocated_bytes: AtomicU64::new(0),
            inflight_allocated_bytes: AtomicU64::new(0),
            access_seq: AtomicU64::new(1),
            last_reader_activity: AtomicU64::new(unix_now_secs()),
            pool: BufferPool::new(piece_len, max_pooled),
            slots,
            allocated_slots: RwLock::new(HashSet::new()),
            reserved_pieces: Mutex::new(HashMap::new()),
            has_reserved_pieces: AtomicBool::new(false),
            readers: RwLock::new(HashMap::new()),
            last_active_file: RwLock::new(None),
            eviction_lock: Mutex::new(()),
            pending_evictions: Mutex::new(VecDeque::new()),
            has_pending_evictions: AtomicBool::new(false),
            torrent_handle: RwLock::new(None),
        }
    }

    pub fn bind_torrent(&self, handle: &Arc<ManagedTorrent>) {
        *self.torrent_handle.write() = Some(Arc::downgrade(handle));
    }

    pub fn update_limits(&self, capacity_bytes: u64, readahead_pct: u8) {
        let piece_len = self.lengths.default_piece_length().max(1) as u64;
        let effective_cap = capacity_bytes.max(piece_len);
        let old_cap = self.capacity_bytes.swap(effective_cap, Ordering::AcqRel);
        self.readahead_pct
            .store(readahead_pct.clamp(5, 100), Ordering::Release);
        let new_max = compute_max_pooled(effective_cap, self.pool.piece_len);
        self.pool.set_max_pooled(new_max);
        if effective_cap < old_cap {
            {
                let _evict_guard = self.eviction_lock.lock();
                self.evict_completed_pieces_down_to_locked(effective_cap, None);
            }
            self.flush_pending_evictions();
        }
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes.load(Ordering::Acquire)
    }

    pub fn allocated_bytes(&self) -> u64 {
        self.allocated_bytes.load(Ordering::Acquire)
    }

    pub fn max_cache_pieces(&self) -> usize {
        ((self.capacity_bytes() / (self.pool.piece_len as u64)).max(2)) as usize
    }

    pub fn update_reader(&self, stream_id: usize, file_id: usize, position: Option<(u64, u64)>) {
        self.last_reader_activity
            .store(unix_now_secs(), Ordering::Release);
        let (became_empty, prune_windows) = {
            let mut readers = self.readers.write();
            match position {
                Some((pos, lookahead_bytes)) => {
                    *self.last_active_file.write() = Some(file_id);
                    readers.insert(
                        stream_id,
                        ReaderCursor {
                            file_id,
                            position: pos,
                            lookahead_bytes,
                        },
                    );
                }
                None => {
                    readers.remove(&stream_id);
                }
            }
            let became_empty = position.is_none() && readers.is_empty();
            let prune_windows = if self.has_reserved_pieces.load(Ordering::Acquire) {
                let (dpl, total_pieces, behind, ahead) = self.reader_window_params(readers.len());
                let mut windows = ReaderWindows::new();
                for cursor in readers.values() {
                    if let Some(w) = self.cursor_window(cursor, dpl, total_pieces, behind, ahead) {
                        windows.push(w);
                    }
                }
                Some(windows)
            } else {
                None
            };
            (became_empty, prune_windows)
        };
        if became_empty {
            self.pool.clear_free();
        }
        if let Some(windows) = prune_windows {
            let mut reserved = self.reserved_pieces.lock();
            let slice = windows.as_slice();
            reserved.retain(|&rp, _| {
                slice
                    .iter()
                    .any(|&(_s, e, reader_p)| rp >= reader_p && rp < e)
            });
            if reserved.is_empty() {
                self.has_reserved_pieces.store(false, Ordering::Release);
            }
        }
        self.flush_pending_evictions();
    }

    pub fn last_reader_activity_unix(&self) -> u64 {
        self.last_reader_activity.load(Ordering::Acquire)
    }

    fn reader_window_params(&self, reader_count: usize) -> (u64, u32, u64, u64) {
        let dpl = self.lengths.default_piece_length().max(1) as u64;
        let total_pieces = self.lengths.total_pieces();
        let cap = self.capacity_bytes.load(Ordering::Acquire);
        let per_reader = (cap / reader_count.max(1) as u64).max(dpl);
        let pct = self.readahead_pct.load(Ordering::Acquire) as u64;
        let ahead = per_reader * pct / 100;
        let behind = per_reader.saturating_sub(ahead);
        (dpl, total_pieces, behind, ahead)
    }

    fn cursor_window(
        &self,
        cursor: &ReaderCursor,
        dpl: u64,
        total_pieces: u32,
        behind: u64,
        ahead: u64,
    ) -> Option<(u32, u32, u32)> {
        if total_pieces == 0 {
            return None;
        }
        let &(file_off, file_len) = self.file_offsets.get(cursor.file_id)?;
        let abs_pos = file_off.saturating_add(cursor.position);
        let effective_ahead = if cursor.lookahead_bytes > 0 {
            ahead.min(cursor.lookahead_bytes)
        } else {
            ahead
        };
        let start_off = abs_pos.saturating_sub(behind).max(file_off);
        let end_off = abs_pos
            .saturating_add(effective_ahead)
            .min(file_off.saturating_add(file_len));

        let max_piece = total_pieces - 1;
        let start_piece = ((start_off / dpl).min(u32::MAX as u64) as u32).min(max_piece);
        let end_piece = (end_off.div_ceil(dpl).min(u32::MAX as u64) as u32)
            .max(start_piece.saturating_add(1))
            .min(total_pieces);
        let reader_piece = ((abs_pos / dpl).min(u32::MAX as u64) as u32).min(max_piece);
        Some((start_piece, end_piece, reader_piece))
    }

    pub fn active_reader_windows(&self) -> Vec<(u32, u32, u32)> {
        let readers = self.readers.read();
        if readers.is_empty() {
            return Vec::new();
        }
        let (dpl, total_pieces, behind, ahead) = self.reader_window_params(readers.len());
        let mut windows = Vec::with_capacity(readers.len());
        for cursor in readers.values() {
            if let Some(w) = self.cursor_window(cursor, dpl, total_pieces, behind, ahead) {
                windows.push(w);
            }
        }
        windows
    }

    /// Writes bytes for `(file_id, offset)` into the piece ring buffer, evicting old completed
    /// pieces if necessary so allocated RAM never exceeds `capacity_bytes`.
    pub fn write_at(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let &(file_off, file_len) = self
            .file_offsets
            .get(file_id)
            .with_context(|| format!("invalid file_id {file_id}"))?;
        if offset.saturating_add(buf.len() as u64) > file_len {
            bail!("write out of file bounds");
        }

        let mut remaining = buf;
        let mut cur_abs = file_off + offset;
        let dpl = self.lengths.default_piece_length() as u64;

        while !remaining.is_empty() {
            let piece_idx = (cur_abs / dpl) as u32;
            let piece_off = (cur_abs % dpl) as usize;
            let valid_idx = self
                .lengths
                .validate_piece_index(piece_idx)
                .with_context(|| format!("invalid piece index {piece_idx}"))?;
            let piece_len = self.lengths.piece_length(valid_idx) as usize;
            let to_copy = remaining.len().min(piece_len.saturating_sub(piece_off));
            if to_copy == 0 {
                bail!("zero write progress at piece {piece_idx}");
            }

            self.write_piece_slice(piece_idx as usize, piece_off, &remaining[..to_copy])?;
            remaining = &remaining[to_copy..];
            cur_abs += to_copy as u64;
        }
        Ok(())
    }

    fn write_piece_slice(
        &self,
        piece_idx: usize,
        piece_off: usize,
        data: &[u8],
    ) -> anyhow::Result<()> {
        let slot = self
            .slots
            .get(piece_idx)
            .with_context(|| format!("piece index {piece_idx} out of range"))?;

        let piece_alloc = self.pool.piece_len as u64;
        let cap = self.capacity_bytes.load(Ordering::Acquire);

        // Fast path: piece already has a buffer allocated.
        {
            let mut guard = slot.data.write();
            if let Some(buf) = guard.as_mut() {
                buf[piece_off..piece_off + data.len()].copy_from_slice(data);
                let end_written = (piece_off + data.len()) as u64;
                slot.written_bytes.fetch_max(end_written, Ordering::Release);
                let seq = self.access_seq.fetch_add(1, Ordering::Relaxed);
                slot.last_access.store(seq, Ordering::Relaxed);
                return Ok(());
            }
        }

        // Slow path: hold eviction_lock across capacity check, eviction, and allocation reservation
        // so concurrent writers cannot overshoot CacheSize in a TOCTOU race.
        self.allocate_piece_under_ceiling(cap, piece_alloc, piece_idx)?;

        let mut guard = slot.data.write();
        if let Some(buf) = guard.as_mut() {
            buf[piece_off..piece_off + data.len()].copy_from_slice(data);
            let end_written = (piece_off + data.len()) as u64;
            slot.written_bytes.fetch_max(end_written, Ordering::Release);
            let seq = self.access_seq.fetch_add(1, Ordering::Relaxed);
            slot.last_access.store(seq, Ordering::Relaxed);
        } else {
            bail!("piece {piece_idx} buffer unexpectedly missing after allocation");
        }
        Ok(())
    }

    fn protected_files_snapshot(&self) -> Vec<usize> {
        let mut files: Vec<usize> = {
            let readers = self.readers.read();
            let mut out = Vec::with_capacity(readers.len());
            for cursor in readers.values() {
                if !out.contains(&cursor.file_id) {
                    out.push(cursor.file_id);
                }
            }
            out
        };
        if files.is_empty()
            && let Some(fid) = *self.last_active_file.read()
        {
            files.push(fid);
        }
        files
    }

    fn is_piece_head_or_tail_protected(
        &self,
        piece_idx: u32,
        protected_files: &[usize],
        protect_bytes: u64,
    ) -> bool {
        if protect_bytes == 0 || protected_files.is_empty() {
            return false;
        }
        let dpl = self.lengths.default_piece_length().max(1) as u64;
        let p_start = (piece_idx as u64).saturating_mul(dpl);
        let p_end = p_start.saturating_add(dpl);
        for &fid in protected_files {
            let Some(&(file_off, file_len)) = self.file_offsets.get(fid) else {
                continue;
            };
            if file_len == 0 {
                continue;
            }
            let prot = protect_bytes.min(file_len);
            let head_start = file_off;
            let head_end = file_off.saturating_add(prot);
            let tail_end = file_off.saturating_add(file_len);
            let tail_start = tail_end.saturating_sub(prot);
            if (p_start < head_end && p_end > head_start)
                || (p_start < tail_end && p_end > tail_start)
            {
                return true;
            }
        }
        false
    }

    fn evict_completed_pieces_down_to_locked(
        &self,
        target_bytes: u64,
        protect_piece: Option<usize>,
    ) {
        let piece_alloc = self.pool.piece_len as u64;
        if self.allocated_bytes.load(Ordering::Acquire) <= target_bytes {
            return;
        }

        let windows = self.active_reader_windows();
        let effective_cap = self.capacity_bytes.load(Ordering::Acquire).max(piece_alloc);
        let protect_bytes = (self.pool.piece_len as u64)
            .max(8 * 1024 * 1024)
            .min(effective_cap / 4);
        let protected_files = self.protected_files_snapshot();

        // Sort priority:
        // tier 0: outside all active reader windows, unprotected (oldest-accessed first)
        // tier 1: inside a reader window, behind the active reader cursor, unprotected (oldest first)
        // tier 2: ahead of the active reader cursor, unprotected (evict furthest lookahead tail first)
        // tier 3: head/tail protected pieces (evicted ONLY as a last resort)
        let alloc_indices: Vec<usize> = self.allocated_slots.read().iter().copied().collect();
        let mut candidates: Vec<(u8, u32, u64, usize)> = Vec::with_capacity(alloc_indices.len());

        for idx in alloc_indices {
            let slot = &self.slots[idx];
            if protect_piece == Some(idx) || !slot.completed.load(Ordering::Acquire) {
                continue;
            }
            let p = idx as u32;
            // Never evict the exact piece an active reader is currently reading.
            if windows.iter().any(|&(_, _, reader_p)| reader_p == p) {
                continue;
            }
            let seq = slot.last_access.load(Ordering::Acquire);
            let is_protected =
                self.is_piece_head_or_tail_protected(p, &protected_files, protect_bytes);
            let mut any_match = false;
            let mut all_behind = true;
            let mut min_dist = u32::MAX;
            for &(s, e, rp) in &windows {
                if p >= s && p < e {
                    any_match = true;
                    if p >= rp {
                        all_behind = false;
                        min_dist = min_dist.min(p - rp);
                    }
                }
            }
            let key = if is_protected {
                (3, u32::from(any_match), seq, idx)
            } else if !any_match {
                (0, 0, seq, idx)
            } else if all_behind {
                (1, 0, seq, idx)
            } else {
                (2, u32::MAX - min_dist, seq, idx)
            };
            candidates.push(key);
        }

        candidates.sort_by_key(|&(tier, dist_rev, seq, _)| (tier, dist_rev, seq));

        let mut evicted_slots = Vec::new();
        let mut evicted_indices = Vec::new();
        for (_, _, _, idx) in candidates {
            if self.allocated_bytes.load(Ordering::Acquire) <= target_bytes {
                break;
            }
            if let Some(buf) = self.slots[idx].data.write().take() {
                self.slots[idx].allocated.store(false, Ordering::Release);
                self.slots[idx].written_bytes.store(0, Ordering::Release);
                self.slots[idx].completed.store(false, Ordering::Release);
                self.allocated_bytes
                    .fetch_sub(piece_alloc, Ordering::AcqRel);
                self.pool.release(buf);
                evicted_slots.push(idx);
                if let Some(valid) = self.lengths.validate_piece_index(idx as u32) {
                    evicted_indices.push(valid);
                }
            }
        }

        if !evicted_slots.is_empty() {
            let mut allocated = self.allocated_slots.write();
            for idx in evicted_slots {
                allocated.remove(&idx);
            }
        }
        if !evicted_indices.is_empty() {
            self.pending_evictions.lock().extend(evicted_indices);
            self.has_pending_evictions.store(true, Ordering::Release);
        }
    }

    /// Returns total cached bytes within the given `[start, end)` byte ranges of `file_id`.
    pub fn cached_bytes_in_file_ranges(&self, file_id: usize, ranges: &[(u64, u64)]) -> u64 {
        let Some(&(file_off, file_len)) = self.file_offsets.get(file_id) else {
            return 0;
        };
        if file_len == 0 || ranges.is_empty() {
            return 0;
        }
        let dpl = self.lengths.default_piece_length().max(1) as u64;
        let total_pieces = self.lengths.total_pieces() as u64;
        if total_pieces == 0 {
            return 0;
        }
        let mut counted_pieces: HashSet<u32> = HashSet::new();
        let mut sum = 0u64;
        for &(rel_start, rel_end) in ranges {
            let s = rel_start.min(file_len);
            let e = rel_end.min(file_len);
            if e <= s {
                continue;
            }
            let abs_s = file_off.saturating_add(s);
            let abs_e = file_off.saturating_add(e);
            let first_p = (abs_s / dpl).min(total_pieces - 1) as u32;
            let last_p = (abs_e.saturating_sub(1) / dpl).min(total_pieces - 1) as u32;
            for p in first_p..=last_p {
                if !counted_pieces.insert(p) {
                    continue;
                }
                let Some(slot) = self.slots.get(p as usize) else {
                    continue;
                };
                if !slot.completed.load(Ordering::Acquire) {
                    continue;
                }
                let p_abs_start = (p as u64).saturating_mul(dpl);
                let p_len = self
                    .lengths
                    .validate_piece_index(p)
                    .map(|v| self.lengths.piece_length(v) as u64)
                    .unwrap_or(dpl);
                let p_abs_end = p_abs_start.saturating_add(p_len);
                // Count intersection of verified completed [p_abs_start, p_abs_end) with target ranges.
                for &(r_s, r_e) in ranges {
                    let rs = file_off.saturating_add(r_s.min(file_len));
                    let re = file_off.saturating_add(r_e.min(file_len));
                    let overlap_s = rs.max(p_abs_start);
                    let overlap_e = re.min(p_abs_end);
                    if overlap_e > overlap_s {
                        sum = sum.saturating_add(overlap_e - overlap_s);
                    }
                }
            }
        }
        sum
    }

    fn allocate_piece_under_ceiling(
        &self,
        cap: u64,
        piece_alloc: u64,
        piece_idx: usize,
    ) -> anyhow::Result<()> {
        let _evict_guard = self.eviction_lock.lock();
        if self.slots[piece_idx].data.read().is_some() {
            return Ok(());
        }

        if self.allocated_bytes.load(Ordering::Acquire) + piece_alloc > cap {
            // Note: never evict uncompleted/in-flight piece buffers, as ChunkTracker still counts
            // their partial chunks and evicting them would cause SHA-1 validation failures.
            self.evict_completed_pieces_down_to_locked(
                cap.saturating_sub(piece_alloc),
                Some(piece_idx),
            );
        }

        let newly_allocated = {
            let slot = &self.slots[piece_idx];
            let mut guard = slot.data.write();
            if guard.is_none() {
                self.allocated_bytes
                    .fetch_add(piece_alloc, Ordering::AcqRel);
                if !slot.completed.load(Ordering::Acquire) {
                    self.inflight_allocated_bytes
                        .fetch_add(piece_alloc, Ordering::AcqRel);
                }
                *guard = Some(self.pool.acquire());
                slot.allocated.store(true, Ordering::Release);
                true
            } else {
                false
            }
        };
        if newly_allocated {
            self.allocated_slots.write().insert(piece_idx);
        }
        self.reserved_pieces.lock().remove(&(piece_idx as u32));

        Ok(())
    }

    /// Reads bytes for `(file_id, offset)` from the RAM piece buffer.
    ///
    /// Invariant: do NOT reject pieces with `slot.completed == false`; `librqbit` calls
    /// `pread_exact` -> `read_at` to verify SHA-1 checksums *before* calling `mark_piece_completed`.
    pub fn read_at(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let &(file_off, file_len) = self
            .file_offsets
            .get(file_id)
            .with_context(|| format!("invalid file_id {file_id}"))?;
        if offset.saturating_add(buf.len() as u64) > file_len {
            bail!("read out of file bounds");
        }

        let mut remaining = buf;
        let mut cur_abs = file_off + offset;
        let dpl = self.lengths.default_piece_length() as u64;

        while !remaining.is_empty() {
            let piece_idx = (cur_abs / dpl) as usize;
            let piece_off = (cur_abs % dpl) as usize;
            let valid_idx = self
                .lengths
                .validate_piece_index(piece_idx as u32)
                .with_context(|| format!("invalid piece index {piece_idx}"))?;
            let piece_len = self.lengths.piece_length(valid_idx) as usize;
            let to_copy = remaining.len().min(piece_len.saturating_sub(piece_off));
            if to_copy == 0 {
                bail!("zero read progress at piece {piece_idx}");
            }

            let slot = self
                .slots
                .get(piece_idx)
                .with_context(|| format!("piece index {piece_idx} out of range"))?;
            let guard = slot.data.read();
            let piece_buf = guard
                .as_ref()
                .with_context(|| format!("piece {piece_idx} evicted or not buffered"))?;
            remaining[..to_copy].copy_from_slice(&piece_buf[piece_off..piece_off + to_copy]);

            let seq = self.access_seq.fetch_add(1, Ordering::Relaxed);
            slot.last_access.store(seq, Ordering::Relaxed);

            remaining = &mut remaining[to_copy..];
            cur_abs += to_copy as u64;
        }
        Ok(())
    }

    pub fn mark_piece_completed(&self, piece_index: ValidPieceIndex) {
        self.reserved_pieces.lock().remove(&piece_index.get());
        if let Some(slot) = self.slots.get(piece_index.get_usize()) {
            // Synchronize against `discard_uncompleted_piece` (`slot.data.write()`) while keeping
            // lock order I6: drop `slot.data.read()` BEFORE calling `flush_pending_evictions()`.
            {
                let guard = slot.data.read();
                if guard.is_some() {
                    let was_completed = slot.completed.swap(true, Ordering::AcqRel);
                    if !was_completed && slot.allocated.load(Ordering::Acquire) {
                        let piece_alloc = self.pool.piece_len as u64;
                        let _ = self.inflight_allocated_bytes.try_update(
                            Ordering::AcqRel,
                            Ordering::Acquire,
                            |v| Some(v.saturating_sub(piece_alloc)),
                        );
                    }
                    let piece_len = self.lengths.piece_length(piece_index) as u64;
                    slot.written_bytes.store(piece_len, Ordering::Release);
                    let seq = self.access_seq.fetch_add(1, Ordering::Relaxed);
                    slot.last_access.store(seq, Ordering::Relaxed);
                }
            }
        }
        self.flush_pending_evictions();
    }

    /// Synchronizes evicted pieces back into `librqbit` `ChunkTracker` (safe outside `pwrite_all`).
    pub fn flush_pending_evictions(&self) {
        if !self.has_pending_evictions.load(Ordering::Acquire) {
            return;
        }
        let Some(handle) = self
            .torrent_handle
            .read()
            .as_ref()
            .and_then(|w| w.upgrade())
        else {
            return;
        };
        let to_evict: Vec<ValidPieceIndex> = {
            let mut q = self.pending_evictions.lock();
            if q.is_empty() {
                self.has_pending_evictions.store(false, Ordering::Release);
                return;
            }
            let drained = q.drain(..).collect();
            self.has_pending_evictions.store(false, Ordering::Release);
            drained
        };
        if handle.evict_pieces(&to_evict).is_err() {
            let mut q = self.pending_evictions.lock();
            q.extend(to_evict);
            self.has_pending_evictions.store(true, Ordering::Release);
        }
    }

    pub fn has_active_readers(&self) -> bool {
        !self.readers.read().is_empty()
    }

    /// Returns true when `piece_index` falls within any active reader's lookahead window.
    pub fn is_piece_in_any_window(&self, piece_index: ValidPieceIndex) -> bool {
        let p = piece_index.get();
        let readers = self.readers.read();
        if readers.is_empty() {
            return false;
        }
        let (dpl, total_pieces, behind, ahead) = self.reader_window_params(readers.len());
        readers.values().any(|cursor| {
            self.cursor_window(cursor, dpl, total_pieces, behind, ahead)
                .is_some_and(|(_s, e, reader_p)| p >= reader_p && p < e)
        })
    }

    /// Releases partial RAM buffer for an abandoned in-flight piece so rapid seeks don't stall.
    pub fn discard_uncompleted_piece(&self, piece_index: ValidPieceIndex) {
        self.reserved_pieces.lock().remove(&piece_index.get());
        let Some(slot) = self.slots.get(piece_index.get_usize()) else {
            return;
        };
        if slot.completed.load(Ordering::Acquire) {
            return;
        }
        let mut guard = slot.data.write();
        if slot.completed.load(Ordering::Acquire) {
            return;
        }
        let evicted = guard.take();
        if evicted.is_some() {
            slot.allocated.store(false, Ordering::Release);
            slot.written_bytes.store(0, Ordering::Release);
        }
        drop(guard);
        if let Some(buf) = evicted {
            let piece_alloc = self.pool.piece_len as u64;
            self.allocated_slots
                .write()
                .remove(&piece_index.get_usize());
            let _ = self
                .allocated_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                    Some(v.saturating_sub(piece_alloc))
                });
            let _ = self.inflight_allocated_bytes.try_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |v| Some(v.saturating_sub(piece_alloc)),
            );
            self.pool.release(buf);
        }
    }

    /// Returns whether `librqbit` should acquire `piece_index` given `CacheSize` and active windows.
    pub fn allow_piece_acquire(&self, piece_index: ValidPieceIndex) -> bool {
        let p = piece_index.get();
        let need_windows = self.has_reserved_pieces.load(Ordering::Acquire);
        let (window_count, in_lookahead, is_head_or_next, active_windows) = {
            let readers = self.readers.read();
            if readers.is_empty() {
                return false;
            }
            let (dpl, total_pieces, behind, ahead) = self.reader_window_params(readers.len());
            let mut count = 0usize;
            let mut lookahead = false;
            let mut head_next = false;
            let mut windows = need_windows.then(ReaderWindows::new);
            for cursor in readers.values() {
                if let Some((s, e, reader_p)) =
                    self.cursor_window(cursor, dpl, total_pieces, behind, ahead)
                {
                    count += 1;
                    if p >= reader_p && p < e {
                        lookahead = true;
                        if p == reader_p || p == reader_p.saturating_add(1) {
                            head_next = true;
                        }
                    }
                    if let Some(w) = windows.as_mut() {
                        w.push((s, e, reader_p));
                    }
                }
            }
            (count, lookahead, head_next, windows)
        };

        // Never download pieces in the background when nobody is playing or preloading.
        if window_count == 0 || !in_lookahead {
            return false;
        }

        let total_len = self.lengths.total_length();
        let cap = self.capacity_bytes.load(Ordering::Acquire);
        if cap >= total_len {
            return true;
        }

        let already_allocated = self
            .slots
            .get(p as usize)
            .is_some_and(|s| s.allocated.load(Ordering::Acquire));
        if already_allocated {
            return true;
        }

        let piece_alloc = self.pool.piece_len as u64;
        let now = Instant::now();
        let mut reserved = self.reserved_pieces.lock();
        if !reserved.is_empty() {
            if let Some(windows) = active_windows.as_ref().map(ReaderWindows::as_slice) {
                reserved.retain(|&rp, ts| {
                    ts.elapsed() < Duration::from_secs(15)
                        && windows
                            .iter()
                            .any(|&(_s, e, reader_p)| rp >= reader_p && rp < e)
                        && self.slots.get(rp as usize).is_some_and(|s| {
                            !s.completed.load(Ordering::Acquire)
                                && !s.allocated.load(Ordering::Acquire)
                        })
                });
            }
            if reserved.is_empty() {
                self.has_reserved_pieces.store(false, Ordering::Release);
            }
        }

        let reserved_unalloc = reserved.len() as u64 * piece_alloc;
        let inflight_bytes = self.inflight_allocated_bytes.load(Ordering::Acquire);
        let effective_inflight = inflight_bytes.saturating_add(reserved_unalloc);

        if reserved.contains_key(&p) {
            return true;
        }

        // Allow immediate playback head and next piece so Play/Seek never stalls,
        // subject to a hard overshoot ceiling of CacheSize + 2 * piece_len.
        let head_hard_ceiling = cap.saturating_add(piece_alloc.saturating_mul(2));
        if is_head_or_next {
            if effective_inflight.saturating_add(piece_alloc) <= head_hard_ceiling {
                reserved.entry(p).or_insert(now);
                self.has_reserved_pieces.store(true, Ordering::Release);
                return true;
            }
            return false;
        }

        // Prevent uncompleted in-flight + reserved pieces from over-committing past CacheSize.
        let inflight_limit = cap
            .saturating_sub(piece_alloc)
            .max(piece_alloc * 2)
            .min(cap);
        if effective_inflight.saturating_add(piece_alloc) > inflight_limit {
            return false;
        }

        // Allow if within cache cap or at least one completed piece can be evicted.
        let alloc = self.allocated_bytes.load(Ordering::Acquire);
        if alloc
            .saturating_add(reserved_unalloc)
            .saturating_add(piece_alloc)
            <= cap
        {
            reserved.insert(p, now);
            self.has_reserved_pieces.store(true, Ordering::Release);
            return true;
        }

        let completed_bytes = alloc.saturating_sub(inflight_bytes);
        if completed_bytes >= piece_alloc * (window_count as u64 + 1) {
            reserved.insert(p, now);
            self.has_reserved_pieces.store(true, Ordering::Release);
            true
        } else {
            false
        }
    }

    /// Releases all buffers when torrent is paused/dropped.
    pub fn clear(&self) {
        let _evict_guard = self.eviction_lock.lock();
        let piece_alloc = self.pool.piece_len as u64;
        let alloc_indices: Vec<usize> = self.allocated_slots.write().drain().collect();
        for idx in alloc_indices {
            if let Some(slot) = self.slots.get(idx)
                && let Some(buf) = slot.data.write().take()
            {
                slot.allocated.store(false, Ordering::Release);
                slot.written_bytes.store(0, Ordering::Release);
                slot.completed.store(false, Ordering::Release);
                let _ = self
                    .allocated_bytes
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                        Some(v.saturating_sub(piece_alloc))
                    });
                self.pool.release(buf);
            }
        }
        self.pending_evictions.lock().clear();
        self.has_pending_evictions.store(false, Ordering::Release);
        self.reserved_pieces.lock().clear();
        self.has_reserved_pieces.store(false, Ordering::Release);
        self.inflight_allocated_bytes.store(0, Ordering::Release);
        self.pool.free.lock().clear();
    }

    /// Exports real-time telemetry matching Go `CacheState` for `POST /cache`.
    pub fn cache_state(
        &self,
        torrent_status: Option<TorrentStatus>,
        inflight_pieces: &[u32],
        priority_pieces: &[u32],
    ) -> CacheState {
        let mut pieces = BTreeMap::new();
        let mut filled: i64 = 0;
        let dpl = self.lengths.default_piece_length() as i64;
        let total_pieces = self.lengths.total_pieces() as i32;

        let inflight_set: HashSet<u32> = inflight_pieces.iter().copied().collect();
        let mut priority_map: HashMap<u32, usize> = HashMap::with_capacity(priority_pieces.len());
        for (pos, &p) in priority_pieces.iter().enumerate() {
            priority_map.entry(p).or_insert(pos);
        }

        let mut active_indices: BTreeSet<usize> =
            self.allocated_slots.read().iter().copied().collect();
        active_indices.extend(inflight_pieces.iter().map(|&p| p as usize));
        active_indices.extend(priority_pieces.iter().map(|&p| p as usize));

        for idx in active_indices {
            let Some(slot) = self.slots.get(idx) else {
                continue;
            };
            let written = slot.written_bytes.load(Ordering::Acquire) as i64;
            let completed = slot.completed.load(Ordering::Acquire);
            let is_inflight = inflight_set.contains(&(idx as u32));
            let priority_pos = priority_map.get(&(idx as u32)).copied();

            if written > 0 || completed || is_inflight || priority_pos.is_some() {
                let len = self
                    .lengths
                    .validate_piece_index(idx as u32)
                    .map(|v| self.lengths.piece_length(v) as i64)
                    .unwrap_or(dpl);
                let size = if completed { len } else { written.min(len) };
                filled += size;

                let priority = if completed {
                    0
                } else if priority_pos == Some(0) {
                    5 // Now ('A')
                } else if priority_pos == Some(1) {
                    4 // Next ('N')
                } else if priority_pos.is_some() {
                    3 // Readahead ('R')
                } else if is_inflight {
                    2 // High ('H')
                } else {
                    1 // Normal
                };

                pieces.insert(
                    idx as i32,
                    ItemState {
                        id: idx as i32,
                        length: len,
                        size,
                        completed,
                        priority,
                    },
                );
            }
        }

        let readers = self
            .active_reader_windows()
            .into_iter()
            .map(|(start, end, reader)| ReaderState {
                start: start as i32,
                end: end as i32,
                reader: reader as i32,
            })
            .collect();

        CacheState {
            hash: self.info_hash.as_string(),
            capacity: self.capacity_bytes.load(Ordering::Acquire) as i64,
            filled,
            pieces_length: dpl,
            pieces_count: total_pieces,
            torrent: torrent_status,
            pieces,
            readers,
        }
    }
}

/// Factory creating [`TorrRamStorage`] instances backed by shared [`TorrRamCache`] entries.
#[derive(Clone)]
pub struct TorrRamStorageFactory {
    caches: Arc<DashMap<Id20, Arc<TorrRamCache>>>,
    default_capacity: Arc<AtomicU64>,
    default_readahead_pct: Arc<AtomicU8>,
}

impl TorrRamStorageFactory {
    pub fn new(capacity_bytes: u64, readahead_pct: u8) -> Self {
        Self {
            caches: Arc::new(DashMap::new()),
            default_capacity: Arc::new(AtomicU64::new(capacity_bytes)),
            default_readahead_pct: Arc::new(AtomicU8::new(readahead_pct.clamp(5, 100))),
        }
    }

    pub fn update_defaults(&self, capacity_bytes: u64, readahead_pct: u8) {
        self.default_capacity
            .store(capacity_bytes, Ordering::Release);
        self.default_readahead_pct
            .store(readahead_pct.clamp(5, 100), Ordering::Release);
        for entry in self.caches.iter() {
            entry.value().update_limits(capacity_bytes, readahead_pct);
        }
    }

    pub fn get_cache(&self, info_hash: &Id20) -> Option<Arc<TorrRamCache>> {
        self.caches.get(info_hash).map(|e| Arc::clone(e.value()))
    }

    pub fn remove_cache(&self, info_hash: &Id20) {
        if let Some((_, cache)) = self.caches.remove(info_hash) {
            cache.clear();
        }
    }

    /// Removes a cache entry only if it is actively bound to `handle`,
    /// preventing stale orphan cleanup from evicting an unbound or newer cache.
    pub fn remove_cache_if_bound_to(&self, info_hash: &Id20, handle: &Arc<ManagedTorrent>) {
        let target_weak = Arc::downgrade(handle);
        if let Some((_, cache)) = self.caches.remove_if(info_hash, |_, cache| {
            let guard = cache.torrent_handle.read();
            guard
                .as_ref()
                .is_some_and(|weak| std::sync::Weak::ptr_eq(weak, &target_weak))
        }) {
            cache.clear();
        }
    }

    pub fn clear_all(&self) {
        let keys: Vec<Id20> = self.caches.iter().map(|e| *e.key()).collect();
        for k in keys {
            self.remove_cache(&k);
        }
    }
}

impl StorageFactory for TorrRamStorageFactory {
    type Storage = TorrRamStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let cache = self
            .caches
            .entry(shared.info_hash)
            .or_insert_with(|| {
                let file_offsets = metadata
                    .file_infos
                    .iter()
                    .map(|fi| (fi.offset_in_torrent, fi.len))
                    .collect();
                Arc::new(TorrRamCache::new(
                    shared.info_hash,
                    *metadata.lengths(),
                    file_offsets,
                    self.default_capacity.load(Ordering::Acquire),
                    self.default_readahead_pct.load(Ordering::Acquire),
                ))
            })
            .clone();

        Ok(TorrRamStorage { cache })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

/// `librqbit::storage::TorrentStorage` adapter over [`TorrRamCache`].
#[derive(Clone)]
pub struct TorrRamStorage {
    pub cache: Arc<TorrRamCache>,
}

impl TorrentStorage for TorrRamStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.cache.read_at(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.cache.write_at(file_id, offset, buf)
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(self.clone()))
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.cache.mark_piece_completed(piece_index);
        Ok(())
    }

    fn allow_piece_acquire(&self, piece_index: ValidPieceIndex) -> bool {
        self.cache.allow_piece_acquire(piece_index)
    }

    fn on_stream_event(&self, stream_id: usize, file_id: usize, position: Option<(u64, u64)>) {
        self.cache.update_reader(stream_id, file_id, position);
    }

    fn supports_piece_eviction(&self) -> bool {
        true
    }

    fn wants_pieces(&self) -> bool {
        self.cache.has_active_readers()
    }

    fn is_piece_active_window(&self, piece_index: ValidPieceIndex) -> bool {
        self.cache.is_piece_in_any_window(piece_index)
    }

    fn discard_abandoned_piece(&self, piece_index: ValidPieceIndex) {
        self.cache.discard_uncompleted_piece(piece_index);
    }

    fn max_inflight_pieces(&self) -> Option<usize> {
        Some(self.cache.max_cache_pieces().saturating_sub(1).clamp(2, 24))
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn sliding_window_evicts_and_respects_cache_ceiling() {
        let piece_len = 1024 * 1024u32; // 1 MiB
        let total_len = 16 * 1024 * 1024u64; // 16 MiB (16 pieces)
        let cap = 4 * 1024 * 1024u64; // 4 MiB ceiling
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(Id20::new([1u8; 20]), lengths, vec![(0, total_len)], cap, 75);

        cache.update_reader(1, 0, Some((0, 0)));

        let payload = vec![0xABu8; piece_len as usize];
        for p in 0..10u64 {
            // Advance reader ahead as pieces are written
            cache.update_reader(1, 0, Some((p * piece_len as u64, 0)));
            cache
                .write_at(0, p * piece_len as u64, &payload)
                .expect("write piece");
            let idx = lengths.validate_piece_index(p as u32).expect("valid");
            cache.mark_piece_completed(idx);
            assert!(
                cache.allocated_bytes() <= cap,
                "allocated {} exceeded cap {}",
                cache.allocated_bytes(),
                cap
            );
        }

        // Piece 1 (unprotected middle piece) must be evicted while latest piece 9 and head piece 0 survive.
        let mut out = vec![0u8; piece_len as usize];
        cache
            .read_at(0, 9 * piece_len as u64, &mut out)
            .expect("read latest piece");
        assert_eq!(out[0], 0xAB);
        assert!(cache.read_at(0, 0, &mut out).is_ok());
        assert!(cache.read_at(0, piece_len as u64, &mut out).is_err());
    }

    #[test]
    fn stress_test_8_concurrent_readers_writers_2gb_through_32mb_ceiling() {
        // 8 concurrent threads each streaming 256 MiB = 2 GiB total through a 32 MiB ceiling.
        // Piece size = 1 MiB, total virtual file = 2 GiB (2048 pieces).
        let piece_len = 1024 * 1024u32; // 1 MiB
        let per_worker_bytes = 256 * 1024 * 1024u64; // 256 MiB per worker
        let workers = 8usize;
        let total_len = per_worker_bytes * workers as u64; // 2 GiB total
        let cap = 32 * 1024 * 1024u64; // 32 MiB ceiling

        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([7u8; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        ));

        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let cache = Arc::clone(&cache);
            handles.push(thread::spawn(move || {
                let base_offset = w as u64 * per_worker_bytes;
                let pieces_per_worker = (per_worker_bytes / piece_len as u64) as u32;
                let mut write_buf = vec![0u8; 64 * 1024]; // 64 KiB chunk writes
                let mut read_buf = vec![0u8; 64 * 1024];

                for local_p in 0..pieces_per_worker {
                    let piece_off = base_offset + local_p as u64 * piece_len as u64;
                    let global_piece = (piece_off / piece_len as u64) as u32;
                    cache.update_reader(w, 0, Some((piece_off, 0)));

                    // Write piece in 64 KiB chunks (simulating peer chunk ingestion)
                    for chunk in 0..16u64 {
                        let fill = ((global_piece as u8).wrapping_add(chunk as u8)) ^ (w as u8);
                        write_buf.fill(fill);
                        cache
                            .write_at(0, piece_off + chunk * 64 * 1024, &write_buf)
                            .expect("concurrent write");
                    }

                    let valid = lengths
                        .validate_piece_index(global_piece)
                        .expect("valid piece");
                    cache.mark_piece_completed(valid);

                    assert!(
                        cache.allocated_bytes() <= cap,
                        "RAM ceiling violated: {} > {}",
                        cache.allocated_bytes(),
                        cap
                    );

                    // Immediately verify reader can read its current piece while cache is bounded.
                    for chunk in 0..16u64 {
                        let expected = ((global_piece as u8).wrapping_add(chunk as u8)) ^ (w as u8);
                        cache
                            .read_at(0, piece_off + chunk * 64 * 1024, &mut read_buf)
                            .expect("reader read current piece");
                        assert_eq!(read_buf[0], expected);
                        assert_eq!(read_buf[read_buf.len() - 1], expected);
                    }
                }
                cache.update_reader(w, 0, None);
            }));
        }

        for h in handles {
            h.join().expect("worker join");
        }

        assert!(cache.allocated_bytes() <= cap);
        let state = cache.cache_state(None, &[], &[]);
        assert!(state.filled <= cap as i64);
        assert_eq!(state.capacity, cap as i64);
        assert!(state.readers.is_empty());
    }

    #[test]
    fn no_pieces_acquired_without_active_readers() {
        let piece_len = 1024 * 1024u32;
        let total_len = 4 * 1024 * 1024u64;
        let cap = 64 * 1024 * 1024u64; // larger than torrent
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([3u8; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        ));
        let storage = TorrRamStorage {
            cache: Arc::clone(&cache),
        };
        let p0 = lengths.validate_piece_index(0).expect("p0");

        assert!(!storage.wants_pieces());
        assert!(!cache.allow_piece_acquire(p0));

        cache.update_reader(1, 0, Some((0, 0)));
        assert!(storage.wants_pieces());
        assert!(cache.allow_piece_acquire(p0));

        cache.update_reader(1, 0, None);
        assert!(!storage.wants_pieces());
        assert!(!cache.allow_piece_acquire(p0));
    }

    #[test]
    fn rapid_seek_discards_abandoned_piece_budget() {
        let piece_len = 1024 * 1024u32;
        let total_len = 32 * 1024 * 1024u64;
        let cap = 8 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([4u8; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        ));
        let p0 = lengths.validate_piece_index(0).expect("p0");
        let p20 = lengths.validate_piece_index(20).expect("p20");

        cache.update_reader(1, 0, Some((0, 0)));
        assert!(cache.is_piece_in_any_window(p0));
        cache.write_at(0, 0, &[1u8; 4096]).expect("partial write");
        assert_eq!(cache.allocated_bytes(), piece_len as u64);

        // Seek far ahead to piece 20: p0 leaves the active window and discarding it frees budget.
        cache.update_reader(1, 0, Some((20 * piece_len as u64, 0)));
        assert!(!cache.is_piece_in_any_window(p0));
        assert!(cache.is_piece_in_any_window(p20));

        cache.discard_uncompleted_piece(p0);
        assert_eq!(cache.allocated_bytes(), 0);

        // Completed piece must NOT be discarded by discard_uncompleted_piece.
        cache
            .write_at(0, 20 * piece_len as u64, &[2u8; 4096])
            .expect("write p20");
        cache.mark_piece_completed(p20);
        cache.discard_uncompleted_piece(p20);
        assert_eq!(cache.allocated_bytes(), piece_len as u64);
    }

    #[test]
    fn reservation_cap_prevents_overshooting_cache_size() {
        let piece_len = 16 * 1024 * 1024u32; // 16 MiB pieces
        let total_len = 24 * piece_len as u64; // 384 MiB
        let cap = 64 * 1024 * 1024u64; // 64 MiB (4 slots)
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([9u8; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        ));
        let storage = TorrRamStorage {
            cache: Arc::clone(&cache),
        };
        assert_eq!(cache.max_cache_pieces(), 4);
        assert_eq!(storage.max_inflight_pieces(), Some(3));

        cache.update_reader(1, 0, Some((0, 0)));

        let mut admitted = Vec::new();
        for i in 0..24u32 {
            let p = lengths.validate_piece_index(i).expect("valid piece");
            if cache.allow_piece_acquire(p) {
                admitted.push(i);
            }
        }
        assert!(
            admitted.len() <= 3,
            "admitted {} pieces before first chunk write on 4-slot cache",
            admitted.len()
        );

        for &i in &admitted {
            cache
                .write_at(0, i as u64 * piece_len as u64, &[0x3Cu8; 16 * 1024])
                .expect("write first chunk");
        }
        assert!(
            cache.allocated_bytes() <= cap,
            "allocated {} exceeded cap {}",
            cache.allocated_bytes(),
            cap
        );

        let st = cache.cache_state(None, &admitted, &admitted);
        assert_eq!(st.pieces.len(), admitted.len());

        cache.clear();
        assert_eq!(cache.allocated_bytes(), 0);
        assert!(!cache.has_pending_evictions.load(Ordering::Acquire));
    }

    #[test]
    fn update_reader_prunes_stale_out_of_window_reservations() {
        let piece_len = 16 * 1024 * 1024u32;
        let total_len = 32 * piece_len as u64;
        let cap = 64 * 1024 * 1024u64; // 4 slots -> max 3 unallocated reservations
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(Id20::new([5u8; 20]), lengths, vec![(0, total_len)], cap, 95);

        cache.update_reader(1, 0, Some((0, 0)));
        for i in 0..3u32 {
            assert!(cache.allow_piece_acquire(lengths.validate_piece_index(i).unwrap()));
        }
        assert!(!cache.allow_piece_acquire(lengths.validate_piece_index(3).unwrap()));

        // Seeking far ahead must prune old 0..3 reservations immediately, and explicit lookahead caps window.
        cache.update_reader(1, 0, Some((20 * piece_len as u64, 2 * piece_len as u64)));
        assert!(cache.allow_piece_acquire(lengths.validate_piece_index(20).unwrap()));
        assert!(cache.allow_piece_acquire(lengths.validate_piece_index(21).unwrap()));
        assert!(!cache.is_piece_in_any_window(lengths.validate_piece_index(22).unwrap()));

        cache.update_reader(1, 0, Some((20 * piece_len as u64, 0)));
        assert!(cache.allow_piece_acquire(lengths.validate_piece_index(22).unwrap()));
    }

    #[test]
    fn concurrent_discard_and_mark_completed_never_leaves_completed_without_data() {
        let piece_len = 1024 * 1024u32;
        let total_len = 8 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([0x11; 20]),
            lengths,
            vec![(0, total_len)],
            8 * 1024 * 1024,
            95,
        ));
        let p0 = lengths.validate_piece_index(0).unwrap();

        for iter in 0..200u64 {
            cache
                .write_at(0, 0, &[0x5Au8; 4096])
                .expect("write partial piece");
            let c1 = Arc::clone(&cache);
            let c2 = Arc::clone(&cache);
            let t1 = thread::spawn(move || c1.mark_piece_completed(p0));
            let t2 = thread::spawn(move || c2.discard_uncompleted_piece(p0));
            t1.join().unwrap();
            t2.join().unwrap();

            let slot = &cache.slots[0];
            let completed = slot.completed.load(Ordering::Acquire);
            let has_data = slot.data.read().is_some();
            assert!(
                !completed || has_data,
                "iter {iter}: completed=true with data=None!"
            );
            slot.completed.store(false, Ordering::Release);
            cache.discard_uncompleted_piece(p0);
        }
    }

    #[test]
    fn concurrent_head_reservations_respect_hard_overshoot_budget() {
        let piece_len = 8 * 1024 * 1024u32;
        let total_len = 32 * piece_len as u64;
        let cap = 16 * 1024 * 1024u64; // 2 slots -> hard head ceiling = cap + 2 * piece_len = 4 slots
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = Arc::new(TorrRamCache::new(
            Id20::new([0x22; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        ));

        for reader_id in 0..8usize {
            let piece_idx = (reader_id * 2) as u64;
            cache.update_reader(reader_id, 0, Some((piece_idx * piece_len as u64, 0)));
        }

        let mut handles = Vec::new();
        for t in 0..8usize {
            let c = Arc::clone(&cache);
            handles.push(thread::spawn(move || {
                let p = lengths.validate_piece_index((t * 2) as u32).unwrap();
                c.allow_piece_acquire(p)
            }));
        }
        let admitted: usize = handles
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum();

        let max_slots = ((cap + 2 * piece_len as u64) / piece_len as u64) as usize;
        assert!(
            admitted <= max_slots,
            "admitted {admitted} concurrent head pieces exceeding hard overshoot cap {max_slots}"
        );
    }

    #[test]
    fn cursor_window_eof_readahead_100_and_zero_pieces_never_panic() {
        let piece_len = 64 * 1024u32;
        let total_len = 8 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x33; 20]),
            lengths,
            vec![(0, total_len)],
            4 * piece_len as u64,
            100,
        );

        // ReaderReadAHead=100 at EOF (position == file_len) previously panicked in u32::clamp.
        cache.update_reader(1, 0, Some((total_len, 0)));
        let windows = cache.active_reader_windows();
        assert_eq!(windows.len(), 1);
        let (start, end, reader_p) = windows[0];
        assert!(start < end);
        assert!(end <= lengths.total_pieces());
        assert!(reader_p < lengths.total_pieces());

        // total_pieces == 0 must return None instead of panicking.
        let cursor = ReaderCursor {
            file_id: 0,
            position: 0,
            lookahead_bytes: 0,
        };
        assert_eq!(
            cache.cursor_window(&cursor, 64 * 1024, 0, 0, 64 * 1024),
            None
        );
    }

    #[test]
    fn allow_piece_acquire_does_not_wipe_concurrent_reservation_when_flag_lagged() {
        let piece_len = 64 * 1024u32;
        let total_len = 32 * piece_len as u64;
        let cap = 2 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x44; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        );
        cache.update_reader(1, 0, Some((0, 0)));

        // Simulate a concurrent reservation inserted before `has_reserved_pieces` became true.
        cache.reserved_pieces.lock().insert(0, Instant::now());
        cache.has_reserved_pieces.store(false, Ordering::Release);

        let p1 = lengths.validate_piece_index(1).expect("p1");
        assert!(cache.allow_piece_acquire(p1));
        let reserved = cache.reserved_pieces.lock();
        assert!(
            reserved.contains_key(&0),
            "concurrent reservation for piece 0 was mistakenly wiped!"
        );
        assert!(reserved.contains_key(&1));
    }

    #[test]
    fn clear_empties_buffer_pool_and_update_limits_trims_free_buffers() {
        let piece_len = 64 * 1024u32;
        let total_len = 40 * piece_len as u64;
        let cap = 32 * piece_len as u64; // (cap/4).min(16 MiB) / 64 KiB = 8
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x55; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        );

        let bufs: Vec<_> = (0..6).map(|_| cache.pool.acquire()).collect();
        for b in bufs {
            cache.pool.release(b);
        }
        assert_eq!(cache.pool.free.lock().len(), 6);

        // Shrinking capacity to 4 pieces reduces max_pooled to (4/4).clamp(1, 8) = 1 and trims immediately.
        cache.update_limits(4 * piece_len as u64, 95);
        assert_eq!(cache.pool.free.lock().len(), 1);

        cache.clear();
        assert!(cache.pool.free.lock().is_empty());

        let mib = 1024 * 1024usize;
        assert_eq!(compute_max_pooled(2 * 1024 * mib as u64, mib), 8);
        assert_eq!(compute_max_pooled(2 * 1024 * mib as u64, 4 * mib), 4);
        assert_eq!(compute_max_pooled(2 * 1024 * mib as u64, 8 * mib), 2);
        assert_eq!(compute_max_pooled(2 * 1024 * mib as u64, 16 * mib), 1);
        assert_eq!(compute_max_pooled(32 * mib as u64, mib), 8);
    }

    #[test]
    fn last_reader_update_none_clears_free_pool_and_keeps_cached_pieces() {
        let piece_len = 64 * 1024u32;
        let total_len = 8 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x57; 20]),
            lengths,
            vec![(0, total_len)],
            8 * piece_len as u64,
            95,
        );

        let payload = vec![0xABu8; piece_len as usize];
        cache.write_at(0, 0, &payload).expect("write p0");
        cache.mark_piece_completed(lengths.validate_piece_index(0).unwrap());

        let buf = cache.pool.acquire();
        cache.pool.release(buf);
        assert_eq!(cache.pool.free.lock().len(), 1);

        cache.update_reader(1, 0, Some((0, piece_len as u64)));
        cache.update_reader(2, 0, Some((0, piece_len as u64)));
        // Removing one reader while another remains must not drain free pool.
        cache.update_reader(1, 0, None);
        assert_eq!(cache.pool.free.lock().len(), 1);
        // Removing last reader must drain free pool while keeping cached piece 0 intact.
        cache.update_reader(2, 0, None);
        assert!(cache.pool.free.lock().is_empty());

        let mut read_back = vec![0u8; piece_len as usize];
        cache.read_at(0, 0, &mut read_back).expect("read p0");
        assert_eq!(read_back, payload);
    }

    #[test]
    fn update_limits_shrinks_completed_buffers_immediately_protecting_head_and_incomplete() {
        let piece_len = 64 * 1024u32;
        let total_len = 12 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x66; 20]),
            lengths,
            vec![(0, total_len)],
            10 * piece_len as u64,
            95,
        );

        let payload = vec![0x7Eu8; piece_len as usize];
        // Write and complete pieces 0..6 (piece 0 = head, 1..5 = completed, 6 = incomplete).
        for p in 0..6u64 {
            cache
                .write_at(0, p * piece_len as u64, &payload)
                .expect("write completed piece");
            cache.mark_piece_completed(lengths.validate_piece_index(p as u32).unwrap());
        }
        cache
            .write_at(0, 6 * piece_len as u64, &payload[..4096])
            .expect("write incomplete piece 6");
        // Active reader at piece 5.
        cache.update_reader(1, 0, Some((5 * piece_len as u64, 0)));

        assert_eq!(cache.allocated_bytes(), 7 * piece_len as u64);

        // Shrink capacity down to 4 pieces -> must evict completed unprotected pieces immediately
        // while keeping active reader head (piece 5), head-protected piece 0, and incomplete piece 6.
        cache.update_limits(4 * piece_len as u64, 95);
        assert!(
            cache.allocated_bytes() <= 4 * piece_len as u64,
            "update_limits must shrink allocated_bytes immediately, got {}",
            cache.allocated_bytes()
        );
        let mut out = vec![0u8; 4096];
        assert!(
            cache.read_at(0, 5 * piece_len as u64, &mut out).is_ok(),
            "active head piece 5 must survive"
        );
        assert!(
            cache.read_at(0, 6 * piece_len as u64, &mut out).is_ok(),
            "incomplete piece 6 must survive"
        );
        assert!(
            cache.read_at(0, 0, &mut out).is_ok(),
            "head-protected piece 0 must survive"
        );
    }

    #[test]
    fn adaptive_head_and_tail_eviction_protection_preserves_file_ends() {
        let piece_len = 64 * 1024u32;
        let total_len = 16 * piece_len as u64;
        let cap = 8 * piece_len as u64; // protect_bytes = max(64 KiB, 8 MiB).min(cap / 4) = 2 pieces
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x77; 20]),
            lengths,
            vec![(0, total_len)],
            cap,
            95,
        );

        let payload = vec![0x9Au8; piece_len as usize];
        cache.update_reader(1, 0, Some((0, 0)));
        // Write head (0, 1) and tail (14, 15).
        for p in [0u64, 1, 14, 15] {
            cache.write_at(0, p * piece_len as u64, &payload).unwrap();
            cache.mark_piece_completed(lengths.validate_piece_index(p as u32).unwrap());
        }
        // Now stream middle pieces 4..10 forcing eviction pressure under 8-piece cap.
        for p in 4..10u64 {
            cache.update_reader(1, 0, Some((p * piece_len as u64, 0)));
            cache.write_at(0, p * piece_len as u64, &payload).unwrap();
            cache.mark_piece_completed(lengths.validate_piece_index(p as u32).unwrap());
        }

        let mut out = vec![0u8; 1024];
        for protected_p in [0u64, 1, 14, 15] {
            assert!(
                cache
                    .read_at(0, protected_p * piece_len as u64, &mut out)
                    .is_ok(),
                "protected head/tail piece {protected_p} should survive eviction before middle pieces"
            );
        }
    }

    #[test]
    fn cached_bytes_in_file_ranges_ignores_incomplete_second_half_until_completed() {
        let piece_len = 64 * 1024u32;
        let total_len = 2 * piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).expect("lengths");
        let cache = TorrRamCache::new(
            Id20::new([0x88; 20]),
            lengths,
            vec![(0, total_len)],
            4 * piece_len as u64,
            95,
        );

        let half = (piece_len / 2) as usize;
        let second_half = vec![0x5Au8; half];
        cache
            .write_at(0, half as u64, &second_half)
            .expect("write second half only");

        assert_eq!(
            cache.cached_bytes_in_file_ranges(0, &[(0, piece_len as u64)]),
            0,
            "incomplete piece must report 0 bytes in cached_bytes_in_file_ranges"
        );

        let first_half = vec![0x4Bu8; half];
        cache.write_at(0, 0, &first_half).expect("write first half");
        cache.mark_piece_completed(lengths.validate_piece_index(0).unwrap());

        assert_eq!(
            cache.cached_bytes_in_file_ranges(0, &[(0, piece_len as u64)]),
            piece_len as u64,
            "verified completed piece must report full piece length"
        );
    }

    #[test]
    fn reader_windows_inline_up_to_four_and_spills_to_heap_above_four() {
        let mut rw = ReaderWindows::new();
        assert!(matches!(rw, ReaderWindows::Inline { len: 0, .. }));
        assert_eq!(rw.as_slice().len(), 0);

        for i in 0..4u32 {
            rw.push((i, i + 1, i));
            assert!(matches!(rw, ReaderWindows::Inline { .. }));
            assert_eq!(rw.as_slice().len(), (i + 1) as usize);
        }

        rw.push((4, 5, 4));
        assert!(matches!(rw, ReaderWindows::Heap(_)));
        assert_eq!(
            rw.as_slice(),
            &[(0, 1, 0), (1, 2, 1), (2, 3, 2), (3, 4, 3), (4, 5, 4)]
        );
    }

    #[test]
    fn flush_pending_evictions_requeues_when_handle_unbound() {
        let piece_len = 64 * 1024u32;
        let total_len = piece_len as u64 * 4;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let cache = TorrRamCache::new(
            Id20::new([9u8; 20]),
            lengths,
            vec![(0, total_len)],
            4 * piece_len as u64,
            95,
        );
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();
        {
            let mut q = cache.pending_evictions.lock();
            q.push_back(p0);
            q.push_back(p1);
        }
        cache.has_pending_evictions.store(true, Ordering::Release);

        // With `torrent_handle == None`, both queue items and the flag must be preserved.
        cache.flush_pending_evictions();
        assert!(cache.has_pending_evictions.load(Ordering::Acquire));
        assert_eq!(
            cache
                .pending_evictions
                .lock()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![p0, p1]
        );
    }
}
