use std::{
    collections::{HashSet, VecDeque},
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Instant,
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::io::{AsyncRead, AsyncSeek};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

static NEXT_STREAM_ID: AtomicUsize = AtomicUsize::new(1);

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;

pub(crate) const IDLE_READER_PARK_TIMEOUT_MS: u64 = 60_000;
const POLL_TOUCH_INTERVAL_MS: u64 = 5_000;
const PARK_CHECK_INTERVAL_MS: u64 = 1_000;
const MAX_EVICT_ERR_RETRIES: u8 = 4;

pub(crate) struct StreamActivity {
    last_poll_ms: AtomicU64,
    pub(crate) parked: AtomicBool,
    /// Outermost per-stream lock serializing `on_stream_event` calls between
    /// `park_idle_streams`, `FileStream::resume_if_parked`, `advance`, `set_position`, and `Drop`.
    /// NEVER acquire while holding `DashMap` guards, `TorrentStateLive::_locked`, `peers`, or `TorrRamCache`.
    pub(crate) storage_sync_lock: parking_lot::Mutex<()>,
}

impl StreamActivity {
    fn new(now_ms: u64) -> Self {
        Self {
            last_poll_ms: AtomicU64::new(now_ms),
            parked: AtomicBool::new(false),
            storage_sync_lock: parking_lot::Mutex::new(()),
        }
    }

    pub(crate) fn is_parked(&self) -> bool {
        self.parked.load(Ordering::Acquire)
    }
}

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    lookahead_bytes: u64,
    pub max_end: Option<u64>,
    allow_dirty: bool,
    waiting_dirty: bool,
    waker: Option<Waker>,
    activity: Arc<StreamActivity>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn piece_range(&self, lengths: &Lengths) -> std::ops::Range<u32> {
        let eff_end = self.max_end.map_or(self.file_len, |m| m.min(self.file_len));
        let start = self.file_abs_offset.saturating_add(self.position);
        let abs_end = self.file_abs_offset.saturating_add(eff_end);
        let end = start.saturating_add(self.lookahead_bytes).min(abs_end);
        let dpl = lengths.default_piece_length().max(1) as u64;
        if end <= start {
            0..0
        } else {
            let start_id = u32::try_from(start / dpl).unwrap_or(u32::MAX);
            let end_id = u32::try_from(end.div_ceil(dpl)).unwrap_or(u32::MAX);
            start_id..end_id
        }
    }
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    streams: DashMap<StreamId, StreamState>,
    dirty_waiters: AtomicUsize,
    last_park_check_ms: AtomicU64,
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn has_dirty_waiters(&self) -> bool {
        self.dirty_waiters.load(Ordering::Acquire) > 0
    }

    pub(crate) fn head_chunk_offset(&self, lengths: &Lengths) -> Option<(ValidPieceIndex, u32)> {
        self.streams
            .iter()
            .filter(|s| s.value().allow_dirty && !s.value().activity.is_parked())
            .max_by_key(|s| *s.key())
            .and_then(|s| s.value().current_piece(lengths))
            .map(|cur| {
                (
                    cur.id,
                    cur.piece_offset / librqbit_core::constants::CHUNK_SIZE,
                )
            })
    }

    pub(crate) fn should_check_idle_streams(&self, now_ms: u64) -> bool {
        let prev = self.last_park_check_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < PARK_CHECK_INTERVAL_MS {
            return false;
        }
        self.last_park_check_ms
            .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    pub(crate) fn is_stream_parkable(
        &self,
        stream_id: StreamId,
        now_ms: u64,
        idle_timeout_ms: u64,
    ) -> bool {
        if self.streams.len() <= 1 {
            return false;
        }
        self.streams.get(&stream_id).is_some_and(|s| {
            let vm = s.value();
            vm.waker.is_none()
                && now_ms.saturating_sub(vm.activity.last_poll_ms.load(Ordering::SeqCst))
                    >= idle_timeout_ms
        })
    }

    pub(crate) fn collect_parkable_streams(
        &self,
        now_ms: u64,
        idle_timeout_ms: u64,
    ) -> Vec<(StreamId, usize, Arc<StreamActivity>)> {
        if self.streams.len() <= 1 {
            return Vec::new();
        }
        self.streams
            .iter()
            .filter_map(|s| {
                let vm = s.value();
                if !vm.activity.is_parked()
                    && vm.waker.is_none()
                    && now_ms.saturating_sub(vm.activity.last_poll_ms.load(Ordering::Acquire))
                        >= idle_timeout_ms
                {
                    Some((*s.key(), vm.file_id, Arc::clone(&vm.activity)))
                } else {
                    None
                }
            })
            .collect()
    }

    fn clear_waiting_dirty(&self, vm: &mut StreamState) {
        if std::mem::take(&mut vm.waiting_dirty) {
            self.dirty_waiters.fetch_sub(1, Ordering::AcqRel);
        }
    }

    pub(crate) fn wake_all(&self) {
        for mut w in self.streams.iter_mut() {
            let vm = w.value_mut();
            self.clear_waiting_dirty(vm);
            if let Some(waker) = vm.waker.take() {
                waker.wake();
            }
        }
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker, is_dirty: bool) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
            if is_dirty {
                if !vm.waiting_dirty {
                    vm.waiting_dirty = true;
                    self.dirty_waiters.fetch_add(1, Ordering::AcqRel);
                }
            } else {
                self.clear_waiting_dirty(vm);
            }
        }
    }

    /// True iff at least one unparked stream has `max_end.is_some()` and no unparked stream has `max_end.is_none()`.
    pub(crate) fn is_bounded_preload_only(&self) -> bool {
        let mut any_bounded = false;
        let mut any_unbounded = false;
        for s in self.streams.iter() {
            let vm = s.value();
            if vm.activity.is_parked() {
                continue;
            }
            if vm.max_end.is_some() {
                any_bounded = true;
            } else {
                any_unbounded = true;
            }
        }
        any_bounded && !any_unbounded
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        enum StreamPiecesIter<'a> {
            Empty,
            Single {
                range: std::ops::Range<u32>,
                lengths: &'a Lengths,
            },
            Interleave {
                all: VecDeque<std::ops::Range<u32>>,
                seen: HashSet<ValidPieceIndex>,
                lengths: &'a Lengths,
            },
        }

        impl Iterator for StreamPiecesIter<'_> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                match self {
                    Self::Empty => None,
                    Self::Single { range, lengths } => {
                        for id in range.by_ref() {
                            if let Some(valid) = lengths.validate_piece_index(id) {
                                return Some(valid);
                            }
                        }
                        None
                    }
                    Self::Interleave { all, seen, lengths } => {
                        while let Some(mut range) = all.pop_front() {
                            for id in range.by_ref() {
                                if let Some(piece) = lengths.validate_piece_index(id)
                                    && seen.insert(piece)
                                {
                                    all.push_back(range);
                                    return Some(piece);
                                }
                            }
                        }
                        None
                    }
                }
            }
        }

        let mut first: Option<(StreamId, std::ops::Range<u32>)> = None;
        let mut second: Option<(StreamId, std::ops::Range<u32>)> = None;
        let mut multi: Option<Vec<(StreamId, std::ops::Range<u32>)>> = None;

        for s in self.streams.iter() {
            let vm = s.value();
            if vm.activity.is_parked() {
                continue;
            }
            let item = (*s.key(), vm.piece_range(lengths));
            if let Some(v) = multi.as_mut() {
                v.push(item);
            } else if first.is_none() {
                first = Some(item);
            } else if second.is_none() {
                second = Some(item);
            } else {
                let mut v = Vec::with_capacity(4);
                v.push(first.take().expect("first checked"));
                v.push(second.take().expect("second checked"));
                v.push(item);
                multi = Some(v);
            }
        }

        match (multi, first, second) {
            (None, None, None) => StreamPiecesIter::Empty,
            (None, Some((_, range)), None) => StreamPiecesIter::Single { range, lengths },
            (multi, first, second) => {
                let mut entries = multi.unwrap_or_else(|| {
                    let mut v = Vec::with_capacity(2);
                    if let Some(f) = first {
                        v.push(f);
                    }
                    if let Some(s) = second {
                        v.push(s);
                    }
                    v
                });
                // Always prioritize the most recently opened/seeked stream deterministically.
                entries.sort_by_key(|a| std::cmp::Reverse(a.0));
                let all: VecDeque<_> = entries.into_iter().map(|(_, r)| r).collect();
                StreamPiecesIter::Interleave {
                    all,
                    seen: HashSet::new(),
                    lengths,
                }
            }
        }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            let vm = w.value_mut();
            if vm.current_piece(lengths).map(|p| p.id) == Some(piece_id) {
                self.clear_waiting_dirty(vm);
                if let Some(waker) = vm.waker.take() {
                    debug!(
                        stream_id = *w.key(),
                        piece_id = piece_id.get(),
                        "waking stream"
                    );
                    waker.wake();
                }
            }
        }
    }

    pub(crate) fn wake_streams_on_chunk_downloaded(
        &self,
        piece_id: ValidPieceIndex,
        chunk_offset: u32,
        chunk_size: u32,
        lengths: &Lengths,
    ) {
        let chunk_end = chunk_offset.saturating_add(chunk_size);
        for mut w in self.streams.iter_mut() {
            let vm = w.value_mut();
            if vm.allow_dirty
                && vm.waiting_dirty
                && let Some(cur) = vm.current_piece(lengths)
                && cur.id == piece_id
                && cur.piece_offset >= chunk_offset
                && cur.piece_offset < chunk_end
            {
                self.clear_waiting_dirty(vm);
                if let Some(waker) = vm.waker.take() {
                    trace!(
                        stream_id = *w.key(),
                        piece_id = piece_id.get(),
                        chunk_offset,
                        "waking dirty stream"
                    );
                    waker.wake();
                }
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|(_, mut s)| {
            self.clear_waiting_dirty(&mut s);
            s
        })
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,
    lookahead_bytes: u64,
    pub max_end: Option<u64>,
    allow_dirty: bool,
    activity: Arc<StreamActivity>,
    last_poll_sync_ms: u64,
    evict_err_retries: u8,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirtyReadErrAction {
    Evicted,
    RetryNow,
    ParkDirty,
}

fn classify_dirty_read_err(have_now: bool, avail_now: usize) -> DirtyReadErrAction {
    if have_now {
        DirtyReadErrAction::Evicted
    } else if avail_now > 0 {
        DirtyReadErrAction::RetryNow
    } else {
        DirtyReadErrAction::ParkDirty
    }
}

fn crossed_piece_boundary(file_abs_offset: u64, prev_pos: u64, new_pos: u64, dpl: u64) -> bool {
    let dpl = dpl.max(1);
    (file_abs_offset.saturating_add(prev_pos) / dpl)
        != (file_abs_offset.saturating_add(new_pos) / dpl)
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file (or bounded window) is over, return 0
        let eff_len = self.max_end.map_or(self.file_len, |m| m.min(self.file_len));
        if self.position >= eff_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        let file_remaining = eff_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (tbuf.remaining() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .try_into()
        );
        if bytes_to_read == 0 {
            return Poll::Ready(Ok(()));
        }

        let now_ms = super::live::peer::stats::atomic::monotonic_now_ms();
        if now_ms.saturating_sub(self.last_poll_sync_ms) >= POLL_TOUCH_INTERVAL_MS {
            self.activity.last_poll_ms.store(now_ms, Ordering::SeqCst);
            self.last_poll_sync_ms = now_ms;
        }
        if self.activity.parked.load(Ordering::SeqCst) {
            self.resume_if_parked(now_ms);
        }

        let start = Instant::now();
        enum ReadAttempt {
            NotHave,
            DirtyPending,
            Paused,
            Evicted(anyhow::Error),
            Done(usize),
            NeedDiskRead(usize),
        }

        let read_len = loop {
        let attempt = poll_try_io!(self.torrent.with_state(|s| {
            let (ct, files): (&crate::chunk_tracker::ChunkTracker, &dyn TorrentStorage) = match s {
                crate::ManagedTorrentState::Paused(p) => (&p.chunk_tracker, &*p.files),
                crate::ManagedTorrentState::Live(l) => {
                    let g = l.lock_read("poll_read");
                    let pieces = g.get_pieces().ok();
                    let have = pieces
                        .map(|pieces| {
                            pieces.chunks().get_have_pieces().as_slice()[current.id.get() as usize]
                        })
                        .unwrap_or(false);
                    let read_len = if have {
                        bytes_to_read
                    } else if self.allow_dirty {
                        let avail = pieces
                            .map(|pieces| {
                                if pieces.is_retiring(current.id) {
                                    0
                                } else {
                                    pieces
                                        .chunks()
                                        .contiguous_downloaded_bytes(current.id, current.piece_offset)
                                }
                            })
                            .unwrap_or(0);
                        if avail == 0 {
                            self.streams
                                .register_waker(self.stream_id, cx.waker().clone(), true);
                            return Ok(ReadAttempt::DirtyPending);
                        }
                        bytes_to_read.min(avail)
                    } else {
                        self.streams
                            .register_waker(self.stream_id, cx.waker().clone(), false);
                        return Ok(ReadAttempt::NotHave);
                    };
                    let ppl = if !have && l.files.supports_piece_eviction() {
                        match l
                            .per_piece_locks
                            .get(current.id.get_usize())
                            .map(|lock| lock.try_read())
                        {
                            Some(None) => {
                                cx.waker().wake_by_ref();
                                return Ok(ReadAttempt::DirtyPending);
                            }
                            Some(Some(guard)) => Some(guard),
                            None => None,
                        }
                    } else {
                        None
                    };
                    drop(g);
                    if l.files.supports_piece_eviction() {
                        let buf = tbuf.initialize_unfilled_to(read_len);
                        let res = l.files.pread_exact(self.file_id, self.position, buf);
                        drop(ppl);
                        return Ok(match res {
                            Ok(()) => ReadAttempt::Done(read_len),
                            Err(e) => {
                                if have {
                                    ReadAttempt::Evicted(e)
                                } else {
                                    let g2 = l.lock_read("poll_read_dirty_err_recheck");
                                    let pieces2 = g2.get_pieces().ok();
                                    let have_now = pieces2
                                        .map(|pieces| {
                                            pieces.chunks().get_have_pieces().as_slice()
                                                [current.id.get() as usize]
                                        })
                                        .unwrap_or(false);
                                    let avail_now = pieces2
                                        .map(|pieces| {
                                            pieces.chunks().contiguous_downloaded_bytes(
                                                current.id,
                                                current.piece_offset,
                                            )
                                        })
                                        .unwrap_or(0);
                                    match classify_dirty_read_err(have_now, avail_now) {
                                        DirtyReadErrAction::Evicted => {
                                            drop(g2);
                                            ReadAttempt::Evicted(e)
                                        }
                                        DirtyReadErrAction::RetryNow => {
                                            drop(g2);
                                            cx.waker().wake_by_ref();
                                            ReadAttempt::DirtyPending
                                        }
                                        DirtyReadErrAction::ParkDirty => {
                                            self.streams.register_waker(
                                                self.stream_id,
                                                cx.waker().clone(),
                                                true,
                                            );
                                            drop(g2);
                                            ReadAttempt::DirtyPending
                                        }
                                    }
                                }
                            }
                        });
                    }
                    return Ok(ReadAttempt::NeedDiskRead(read_len));
                }
                other => anyhow::bail!("poll_read: invalid state {}", other.name()),
            };
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                return Ok(ReadAttempt::Paused);
            }
            if files.supports_piece_eviction() {
                let buf = tbuf.initialize_unfilled_to(bytes_to_read);
                return Ok(match files.pread_exact(self.file_id, self.position, buf) {
                    Ok(()) => ReadAttempt::Done(bytes_to_read),
                    Err(e) => ReadAttempt::Evicted(e),
                });
            }
            Ok(ReadAttempt::NeedDiskRead(bytes_to_read))
        }));

        let (read_len, read_outcome) = match attempt {
            ReadAttempt::NotHave => {
                self.touch_before_pending();
                debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
                return Poll::Pending;
            }
            ReadAttempt::DirtyPending => {
                self.touch_before_pending();
                trace!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, dirty");
                return Poll::Pending;
            }
            ReadAttempt::Paused => {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "torrent paused or session restarted",
                )));
            }
            ReadAttempt::Evicted(err) => (bytes_to_read, Err(err)),
            ReadAttempt::Done(n) => {
                self.evict_err_retries = 0;
                (n, Ok(()))
            }
            ReadAttempt::NeedDiskRead(n) => {
                let buf = tbuf.initialize_unfilled_to(n);
                let disk_res = poll_try_io!(self.torrent.with_storage_and_file(
                    self.file_id,
                    |files, _fi| {
                        self.torrent
                            .shared
                            .spawner
                            .block_in_place(|| files.pread_exact(self.file_id, self.position, buf))
                    },
                    &self.metadata,
                ));
                poll_try_io!(disk_res);
                (n, Ok(()))
            }
        };

        if let Err(err) = read_outcome {
            if self.torrent.live().is_some() {
                self.touch_before_pending();
                debug!(
                    stream_id = self.stream_id,
                    piece_id = %current.id,
                    error = %err,
                    "evicted piece miss during stream read; re-queueing"
                );
                match self.torrent.evict_pieces(&[current.id]) {
                    Ok(_) => {
                        self.evict_err_retries = 0;
                        self.torrent.wake_downloaders();
                        // Re-enter the locked `have`-check + register-first waker path so a
                        // completion racing between `evict_pieces` and `register_waker` cannot hang.
                        continue;
                    }
                    Err(evict_err) => {
                        if self.evict_err_retries < MAX_EVICT_ERR_RETRIES {
                            self.evict_err_retries = self.evict_err_retries.saturating_add(1);
                            debug!(
                                stream_id = self.stream_id,
                                piece_id = %current.id,
                                retries = self.evict_err_retries,
                                error = %evict_err,
                                "evict_pieces failed during stream read; retrying"
                            );
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        self.evict_err_retries = 0;
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "evicted piece requeue failed; torrent paused or busy",
                        )));
                    }
                }
            }
            return Poll::Ready(Err(std::io::Error::other(err)));
        }
        break read_len;
        };

        trace!(
            buflen = read_len,
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(read_len as u64);
        tbuf.advance(read_len);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
        let _sync = self.activity.storage_sync_lock.lock();
        self.torrent
            .notify_storage_stream_event(self.stream_id, self.file_id, None);
        drop(_sync);
        self.torrent.notify_stream_seek();
    }
}

impl ManagedTorrent {
    fn notify_storage_stream_event(
        &self,
        stream_id: usize,
        file_id: usize,
        range: Option<(u64, u64)>,
    ) {
        if let Some(live) = self.live() {
            live.files.on_stream_event(stream_id, file_id, range);
            return;
        }
        let g = self.locked.read();
        if let crate::ManagedTorrentState::Paused(p) = &g.state {
            p.files.on_stream_event(stream_id, file_id, range);
        }
    }
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        self.stream_with_lookahead(file_id, PER_STREAM_BUF_DEFAULT)
            .await
    }

    pub async fn stream_with_lookahead(
        self: Arc<Self>,
        file_id: usize,
        lookahead_bytes: u64,
    ) -> anyhow::Result<FileStream> {
        self.stream_with_lookahead_at(file_id, 0, lookahead_bytes)
            .await
    }

    pub async fn stream_with_lookahead_at(
        self: Arc<Self>,
        file_id: usize,
        start_pos: u64,
        lookahead_bytes: u64,
    ) -> anyhow::Result<FileStream> {
        self.stream_with_bounds_at(file_id, start_pos, lookahead_bytes, None)
            .await
    }

    pub async fn stream_with_bounds_at(
        self: Arc<Self>,
        file_id: usize,
        start_pos: u64,
        lookahead_bytes: u64,
        max_end: Option<u64>,
    ) -> anyhow::Result<FileStream> {
        self.stream_with_options(file_id, start_pos, lookahead_bytes, max_end, false)
            .await
    }

    pub async fn stream_with_options(
        self: Arc<Self>,
        file_id: usize,
        start_pos: u64,
        lookahead_bytes: u64,
        max_end: Option<u64>,
        allow_dirty: bool,
    ) -> anyhow::Result<FileStream> {
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let stream_id = {
            let streams = self.streams()?;
            streams.next_id()
        };
        let eff_lookahead = if max_end.is_some() {
            lookahead_bytes.max(1)
        } else {
            lookahead_bytes.max(1024 * 1024)
        };
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_files, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        let eff_end = max_end.map_or(fd_len, |m| m.min(fd_len));
        let clamped_start = start_pos.min(eff_end);
        let initial_window = eff_end.saturating_sub(clamped_start).min(eff_lookahead);
        let streams = self.streams()?;
        let now_ms = super::live::peer::stats::atomic::monotonic_now_ms();
        let activity = Arc::new(StreamActivity::new(now_ms));
        let s = FileStream {
            stream_id,
            streams: streams.clone(),
            file_id,
            position: clamped_start,
            lookahead_bytes: eff_lookahead,
            max_end,
            allow_dirty,
            activity: Arc::clone(&activity),
            last_poll_sync_ms: now_ms,
            evict_err_retries: 0,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            torrent: self,
            metadata,
        };
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: clamped_start,
                lookahead_bytes: eff_lookahead,
                max_end,
                allow_dirty,
                waiting_dirty: false,
                waker: None,
                activity,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );
        let event_range = if max_end.is_some() && clamped_start >= eff_end {
            None
        } else {
            Some((clamped_start, initial_window))
        };
        s.torrent
            .notify_storage_stream_event(s.stream_id, file_id, event_range);
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        s.torrent.notify_stream_seek();

        debug!(stream_id = s.stream_id, file_id, start = clamped_start, ?max_end, "started stream");

        Ok(s)
    }
}

impl FileStream {
    pub fn position(&self) -> u64 {
        self.position
    }

    fn effective_lookahead_at(&self, pos: u64) -> Option<(u64, u64)> {
        let eff_end = self.max_end.map_or(self.file_len, |m| m.min(self.file_len));
        if self.max_end.is_some() && pos >= eff_end {
            return None;
        }
        let eff_lookahead = eff_end.saturating_sub(pos).min(self.lookahead_bytes);
        Some((pos, eff_lookahead))
    }

    fn resume_if_parked(&mut self, now_ms: u64) {
        let _sync = self.activity.storage_sync_lock.lock();
        self.activity.last_poll_ms.store(now_ms, Ordering::SeqCst);
        self.last_poll_sync_ms = now_ms;
        if self.activity.parked.swap(false, Ordering::AcqRel) {
            self.torrent.notify_storage_stream_event(
                self.stream_id,
                self.file_id,
                self.effective_lookahead_at(self.position),
            );
            drop(_sync);
            self.torrent.wake_downloaders();
        }
    }

    fn touch_before_pending(&mut self) {
        let now_ms = super::live::peer::stats::atomic::monotonic_now_ms();
        self.activity.last_poll_ms.store(now_ms, Ordering::SeqCst);
        self.last_poll_sync_ms = now_ms;
        if self.activity.parked.load(Ordering::SeqCst) {
            self.resume_if_parked(now_ms);
        }
    }

    fn advance(&mut self, diff: u64) {
        let prev_pos = self.position;
        let new_pos = prev_pos + diff;
        let dpl = self.metadata.lengths().default_piece_length() as u64;
        let crossed_piece =
            crossed_piece_boundary(self.file_torrent_abs_offset, prev_pos, new_pos, dpl);
        let hit_bound = self
            .max_end
            .is_some_and(|m| new_pos >= m.min(self.file_len));
        self.position = new_pos;
        if let Some(mut entry) = self.streams.streams.get_mut(&self.stream_id) {
            let vm = entry.value_mut();
            vm.position = new_pos;
            vm.waker = None;
            self.streams.clear_waiting_dirty(vm);
        }
        if crossed_piece || hit_bound {
            let _sync = self.activity.storage_sync_lock.lock();
            self.torrent.notify_storage_stream_event(
                self.stream_id,
                self.file_id,
                self.effective_lookahead_at(new_pos),
            );
            drop(_sync);
            self.torrent.wake_downloaders();
        }
    }

    fn set_position(&mut self, new_pos: u64) {
        let _sync = self.activity.storage_sync_lock.lock();
        let now_ms = super::live::peer::stats::atomic::monotonic_now_ms();
        self.activity.last_poll_ms.store(now_ms, Ordering::SeqCst);
        self.last_poll_sync_ms = now_ms;
        self.activity.parked.store(false, Ordering::Release);
        self.evict_err_retries = 0;
        self.position = new_pos;
        if let Some(mut entry) = self.streams.streams.get_mut(&self.stream_id) {
            let vm = entry.value_mut();
            vm.position = new_pos;
            vm.waker = None;
            self.streams.clear_waiting_dirty(vm);
        }
        self.torrent.notify_storage_stream_event(
            self.stream_id,
            self.file_id,
            self.effective_lookahead_at(new_pos),
        );
        drop(_sync);
        self.torrent.notify_stream_seek();
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iter_next_pieces_prioritizes_newest_stream_deterministically() {
        let total_len = 128 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, 1024 * 1024).expect("lengths");
        let streams = TorrentStreams::default();

        for (id, pos_mb) in [(0usize, 0u64), (1, 50), (2, 100)] {
            streams.streams.insert(
                id,
                StreamState {
                    file_id: 0,
                    file_len: total_len,
                    file_abs_offset: 0,
                    position: pos_mb * 1024 * 1024,
                    lookahead_bytes: 16 * 1024 * 1024,
                    max_end: None,
                    allow_dirty: false,
                    waiting_dirty: false,
                    waker: None,
                    activity: Arc::new(StreamActivity::new(0)),
                },
            );
        }

        for _ in 0..20 {
            let first_three: Vec<u32> = streams
                .iter_next_pieces(&lengths)
                .take(3)
                .map(|p| p.get())
                .collect();
            assert_eq!(first_three, vec![100, 50, 0]);
        }
    }

    #[test]
    fn head_chunk_offset_ignores_non_dirty_and_picks_newest_dirty() {
        let total_len = 64 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, 4 * 1024 * 1024).expect("lengths");
        let streams = TorrentStreams::default();

        // Stream 10: allow_dirty = true at piece 2, chunk 3
        streams.streams.insert(
            10,
            StreamState {
                file_id: 0,
                file_len: total_len,
                file_abs_offset: 0,
                position: 2 * 4 * 1024 * 1024 + 3 * 16 * 1024 + 500,
                lookahead_bytes: 16 * 1024 * 1024,
                max_end: None,
                allow_dirty: true,
                waiting_dirty: false,
                waker: None,
                activity: Arc::new(StreamActivity::new(0)),
            },
        );
        // Stream 20: allow_dirty = false (higher id, must be ignored)
        streams.streams.insert(
            20,
            StreamState {
                file_id: 0,
                file_len: total_len,
                file_abs_offset: 0,
                position: 5 * 4 * 1024 * 1024 + 7 * 16 * 1024,
                lookahead_bytes: 16 * 1024 * 1024,
                max_end: None,
                allow_dirty: false,
                waiting_dirty: false,
                waker: None,
                activity: Arc::new(StreamActivity::new(0)),
            },
        );

        let (p, c) = streams.head_chunk_offset(&lengths).expect("head chunk");
        assert_eq!(p.get(), 2);
        assert_eq!(c, 3);

        // Stream 30: allow_dirty = true (highest id, overrides stream 10)
        streams.streams.insert(
            30,
            StreamState {
                file_id: 0,
                file_len: total_len,
                file_abs_offset: 0,
                position: 4 * 4 * 1024 * 1024 + 9 * 16 * 1024,
                lookahead_bytes: 16 * 1024 * 1024,
                max_end: None,
                allow_dirty: true,
                waiting_dirty: false,
                waker: None,
                activity: Arc::new(StreamActivity::new(0)),
            },
        );
        let (p2, c2) = streams.head_chunk_offset(&lengths).expect("head chunk 2");
        assert_eq!(p2.get(), 4);
        assert_eq!(c2, 9);

        // Only non-dirty streams -> None
        streams.drop_stream(10);
        streams.drop_stream(30);
        assert!(streams.head_chunk_offset(&lengths).is_none());
    }

    #[test]
    fn dirty_waiters_idempotent_across_repoll_wake_seek_drop() {
        let total_len = 8 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, 4 * 1024 * 1024).expect("lengths");
        let streams = TorrentStreams::default();
        let waker = std::task::Waker::noop();

        streams.streams.insert(
            1,
            StreamState {
                file_id: 0,
                file_len: total_len,
                file_abs_offset: 0,
                position: 0,
                lookahead_bytes: 4 * 1024 * 1024,
                max_end: None,
                allow_dirty: true,
                waiting_dirty: false,
                waker: None,
                activity: Arc::new(StreamActivity::new(0)),
            },
        );

        // Repolling dirty waker multiple times must increment dirty_waiters only once.
        streams.register_waker(1, waker.clone(), true);
        streams.register_waker(1, waker.clone(), true);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 1);
        assert!(streams.has_dirty_waiters());

        // wake_streams_on_chunk_downloaded resets waiting_dirty -> 0.
        let p0 = lengths.validate_piece_index(0).unwrap();
        streams.wake_streams_on_chunk_downloaded(p0, 0, 16 * 1024, &lengths);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 0);
        assert!(!streams.has_dirty_waiters());

        // Re-register dirty, then wake_streams_on_piece_completed -> 0.
        streams.register_waker(1, waker.clone(), true);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 1);
        streams.wake_streams_on_piece_completed(p0, &lengths);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 0);

        // Re-register dirty, then register_waker(..., false) -> 0.
        streams.register_waker(1, waker.clone(), true);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 1);
        streams.register_waker(1, waker.clone(), false);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 0);

        // Re-register dirty, then wake_all -> 0.
        streams.register_waker(1, waker.clone(), true);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 1);
        streams.wake_all();
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 0);

        // Re-register dirty, then drop_stream -> 0.
        streams.register_waker(1, waker.clone(), true);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 1);
        streams.drop_stream(1);
        assert_eq!(streams.dirty_waiters.load(Ordering::Acquire), 0);
    }

    fn make_test_stream_state(
        total_len: u64,
        position: u64,
        allow_dirty: bool,
        waker: Option<Waker>,
        last_poll_ms: u64,
    ) -> StreamState {
        StreamState {
            file_id: 0,
            file_len: total_len,
            file_abs_offset: 0,
            position,
            lookahead_bytes: 16 * 1024 * 1024,
            max_end: None,
            allow_dirty,
            waiting_dirty: false,
            waker,
            activity: Arc::new(StreamActivity::new(last_poll_ms)),
        }
    }

    #[test]
    fn idle_parking_skips_single_stream_and_in_flight_waker() {
        let total_len = 64 * 1024 * 1024u64;
        let streams = TorrentStreams::default();
        let now_ms = 100_000u64;

        // (a) Single stream idle > 60s must never be collected.
        streams.streams.insert(
            1,
            make_test_stream_state(total_len, 0, true, None, now_ms - 70_000),
        );
        assert!(
            streams
                .collect_parkable_streams(now_ms, IDLE_READER_PARK_TIMEOUT_MS)
                .is_empty()
        );
        assert!(!streams.is_stream_parkable(1, now_ms, IDLE_READER_PARK_TIMEOUT_MS));

        // (b) Two streams: stream 1 has waker = Some(...) and idle > 60s -> NOT parkable.
        if let Some(mut s1) = streams.streams.get_mut(&1) {
            s1.waker = Some(std::task::Waker::noop().clone());
        }
        streams.streams.insert(
            2,
            make_test_stream_state(total_len, 16 * 1024 * 1024, true, None, now_ms - 1_000),
        );
        assert!(
            streams
                .collect_parkable_streams(now_ms, IDLE_READER_PARK_TIMEOUT_MS)
                .is_empty()
        );
        assert!(!streams.is_stream_parkable(1, now_ms, IDLE_READER_PARK_TIMEOUT_MS));
    }

    #[test]
    fn idle_parking_excludes_parked_stream_from_priorities_and_head_chunk() {
        let total_len = 64 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, 4 * 1024 * 1024).expect("lengths");
        let streams = TorrentStreams::default();
        let now_ms = 100_000u64;

        // Older active stream at piece 1, chunk 2.
        streams.streams.insert(
            10,
            make_test_stream_state(
                total_len,
                4 * 1024 * 1024 + 2 * 16 * 1024,
                true,
                None,
                now_ms - 1_000,
            ),
        );
        // Newer idle stream (> 60s) at piece 10, chunk 4 (outside stream 10's lookahead).
        streams.streams.insert(
            20,
            make_test_stream_state(
                total_len,
                10 * 4 * 1024 * 1024 + 4 * 16 * 1024,
                true,
                None,
                now_ms - 70_000,
            ),
        );

        // Before parking, newer stream 20 wins head_chunk_offset and leads iter_next_pieces.
        assert_eq!(
            streams.head_chunk_offset(&lengths).map(|(p, c)| (p.get(), c)),
            Some((10, 4))
        );
        assert_eq!(
            streams.iter_next_pieces(&lengths).next().map(|p| p.get()),
            Some(10)
        );

        let candidates = streams.collect_parkable_streams(now_ms, IDLE_READER_PARK_TIMEOUT_MS);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].0, 20);

        // Mark stream 20 parked -> both iter_next_pieces and head_chunk_offset skip it.
        candidates[0].2.parked.store(true, Ordering::Release);
        assert_eq!(
            streams.head_chunk_offset(&lengths).map(|(p, c)| (p.get(), c)),
            Some((1, 2))
        );
        let pieces: Vec<u32> = streams.iter_next_pieces(&lengths).map(|p| p.get()).collect();
        assert!(!pieces.contains(&10));
        assert_eq!(pieces.first().copied(), Some(1));

        // Unparking restores stream 20.
        candidates[0].2.parked.store(false, Ordering::Release);
        assert_eq!(
            streams.head_chunk_offset(&lengths).map(|(p, c)| (p.get(), c)),
            Some((10, 4))
        );
        assert_eq!(
            streams.iter_next_pieces(&lengths).next().map(|p| p.get()),
            Some(10)
        );
    }

    #[test]
    fn idle_park_check_throttle_fires_once_per_interval() {
        let streams = TorrentStreams::default();
        assert!(streams.should_check_idle_streams(1_000));
        assert!(!streams.should_check_idle_streams(1_500));
        assert!(streams.should_check_idle_streams(2_000));
    }

    #[test]
    fn dirty_read_err_classification_handles_completed_evicted_retry_and_discard() {
        assert_eq!(
            classify_dirty_read_err(true, 0),
            DirtyReadErrAction::Evicted
        );
        assert_eq!(
            classify_dirty_read_err(true, 65536),
            DirtyReadErrAction::Evicted
        );
        assert_eq!(
            classify_dirty_read_err(false, 16384),
            DirtyReadErrAction::RetryNow
        );
        assert_eq!(
            classify_dirty_read_err(false, 0),
            DirtyReadErrAction::ParkDirty
        );
    }

    #[test]
    fn crossed_piece_boundary_accounts_for_multifile_abs_offset() {
        let dpl = 4 * 1024 * 1024u64;
        let abs = 3 * 1024 * 1024u64;
        // File starts at 3 MiB into piece 0; advancing 512 KiB -> 1.5 MiB crosses 4 MiB boundary.
        assert!(crossed_piece_boundary(
            abs,
            512 * 1024,
            1536 * 1024,
            dpl
        ));
        // Advancing within the same piece (128 KiB -> 512 KiB, abs 3 MiB) does not cross.
        assert!(!crossed_piece_boundary(abs, 128 * 1024, 512 * 1024, dpl));
    }

    #[test]
    fn iter_next_pieces_single_stream_fast_path_and_empty_when_all_parked() {
        let total_len = 64 * 1024 * 1024u64;
        let lengths = Lengths::new(total_len, 4 * 1024 * 1024).expect("lengths");
        let streams = TorrentStreams::default();
        let now_ms = super::super::live::peer::stats::atomic::monotonic_now_ms();

        // 0 streams -> Empty
        assert!(streams.iter_next_pieces(&lengths).next().is_none());

        // 1 unparked stream -> Single fast path
        let mut s1 = make_test_stream_state(total_len, 0, true, None, now_ms);
        s1.max_end = Some(8 * 1024 * 1024);
        streams.streams.insert(1, s1);
        let single: Vec<u32> = streams
            .iter_next_pieces(&lengths)
            .map(|p| p.get())
            .collect();
        assert_eq!(single, vec![0, 1]);

        // All parked -> Empty
        streams
            .streams
            .get(&1)
            .unwrap()
            .activity
            .parked
            .store(true, Ordering::Release);
        assert!(streams.iter_next_pieces(&lengths).next().is_none());

        // 2 unparked streams -> Interleave newest-first with dedup
        streams
            .streams
            .get(&1)
            .unwrap()
            .activity
            .parked
            .store(false, Ordering::Release);
        let mut s2 = make_test_stream_state(total_len, 4 * 1024 * 1024, true, None, now_ms);
        s2.max_end = Some(12 * 1024 * 1024);
        streams.streams.insert(2, s2);
        let interleaved: Vec<u32> = streams
            .iter_next_pieces(&lengths)
            .map(|p| p.get())
            .collect();
        assert_eq!(interleaved, vec![1, 0, 2]);
    }

    #[test]
    fn is_bounded_preload_only_distinguishes_preload_from_playback() {
        let total_len = 64 * 1024 * 1024u64;
        let streams = TorrentStreams::default();
        let now_ms = super::super::live::peer::stats::atomic::monotonic_now_ms();

        // Empty -> false
        assert!(!streams.is_bounded_preload_only());

        // Bounded only -> true
        let mut s1 = make_test_stream_state(total_len, 0, false, None, now_ms);
        s1.max_end = Some(16 * 1024 * 1024);
        streams.streams.insert(1, s1);
        assert!(streams.is_bounded_preload_only());

        // Mixed (bounded + unparked playback) -> false
        streams.streams.insert(
            2,
            make_test_stream_state(total_len, 0, true, None, now_ms),
        );
        assert!(!streams.is_bounded_preload_only());

        // Parked playback + active bounded preload -> true
        streams
            .streams
            .get(&2)
            .unwrap()
            .activity
            .parked
            .store(true, Ordering::Release);
        assert!(streams.is_bounded_preload_only());

        // Only unparked playback -> false
        streams.streams.remove(&1);
        streams
            .streams
            .get(&2)
            .unwrap()
            .activity
            .parked
            .store(false, Ordering::Release);
        assert!(!streams.is_bounded_preload_only());
    }

    #[derive(Clone)]
    struct EvictingTestStorageFactory {
        fail_first_pread: Arc<AtomicBool>,
        on_evict: Arc<std::sync::Mutex<Option<Box<dyn Fn() + Send>>>>,
    }

    impl crate::storage::StorageFactory for EvictingTestStorageFactory {
        type Storage = EvictingTestStorage;
        fn create(
            &self,
            _shared: &crate::torrent_state::ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<Self::Storage> {
            Ok(EvictingTestStorage {
                fail_first_pread: Arc::clone(&self.fail_first_pread),
                on_evict: Arc::clone(&self.on_evict),
            })
        }
        fn clone_box(&self) -> crate::storage::BoxStorageFactory {
            crate::storage::StorageFactoryExt::boxed(self.clone())
        }
    }

    struct EvictingTestStorage {
        fail_first_pread: Arc<AtomicBool>,
        on_evict: Arc<std::sync::Mutex<Option<Box<dyn Fn() + Send>>>>,
    }

    impl TorrentStorage for EvictingTestStorage {
        fn init(
            &mut self,
            _shared: &crate::torrent_state::ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(&self, _file_id: usize, _offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            if self.fail_first_pread.swap(false, Ordering::AcqRel) {
                anyhow::bail!("simulated evicted piece");
            }
            buf.fill(0x55);
            Ok(())
        }
        fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_file(&self, _file_id: usize, _filename: &std::path::Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_directory_if_empty(&self, _path: &std::path::Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
            Ok(())
        }
        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            Ok(Box::new(EvictingTestStorage {
                fail_first_pread: Arc::clone(&self.fail_first_pread),
                on_evict: Arc::clone(&self.on_evict),
            }))
        }
        fn supports_piece_eviction(&self) -> bool {
            true
        }
        fn on_stream_event(
            &self,
            _stream_id: usize,
            _file_id: usize,
            _position: Option<(u64, u64)>,
        ) {
            if let Some(cb) = self.on_evict.lock().unwrap().take() {
                cb();
            }
        }
    }

    async fn make_streaming_test_handle(
        factory: EvictingTestStorageFactory,
    ) -> (tempfile::TempDir, Arc<crate::Session>, Arc<ManagedTorrent>) {
        use crate::storage::StorageFactoryExt;
        use crate::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
        use sha1w::{ISha1, Sha1};

        let piece_len = 16384usize;
        let data = vec![0x55u8; piece_len];
        let mut h = Sha1::new();
        h.update(&data);
        let hash = h.finish();
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name4:test12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hash);
        torrent_bytes.extend_from_slice(b"ee");

        let dir = tempfile::tempdir().expect("tempdir");
        let opts = SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
            default_storage_factory: Some(factory.boxed()),
            ..Default::default()
        };
        let session = Session::new_with_opts(dir.path().to_path_buf(), opts)
            .await
            .expect("session");
        let added = session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .expect("add_torrent");
        let handle = added.into_handle().expect("handle");
        handle.wait_until_initialized().await.expect("init");
        (dir, session, handle)
    }

    #[tokio::test]
    async fn dirty_read_on_retiring_piece_returns_pending() {
        let factory = EvictingTestStorageFactory {
            fail_first_pread: Arc::new(AtomicBool::new(true)),
            on_evict: Arc::new(std::sync::Mutex::new(None)),
        };
        let (_tmp, _session, handle) = make_streaming_test_handle(factory).await;
        let live = handle.live().expect("live");
        let p0 = handle
            .with_metadata(|m| m.lengths().validate_piece_index(0).unwrap())
            .unwrap();
        let buf = vec![0x55u8; 16384];
        {
            let mut g = live.lock_write("seed_retiring");
            let pt = g.get_pieces_mut().unwrap();
            let peer_addr: std::net::SocketAddr = "127.0.0.1:6894".parse().unwrap();
            pt.reserve_piece_for_test(p0, peer_addr);
            let _ = pt.mark_chunk_downloaded(&peer_binary_protocol::Piece::from_data(0, 0, &buf));
            let _ = pt.take_inflight_with_coop_owners(p0);
            assert!(pt.requeue_checking_piece(p0));
            assert!(pt.is_retiring(p0));
        }

        let mut stream = handle
            .stream_with_bounds_at(0, 0, 16384, None)
            .await
            .expect("stream");
        stream.allow_dirty = true;
        let mut out = [0u8; 64];
        let mut read_buf = tokio::io::ReadBuf::new(&mut out);
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let poll = std::pin::Pin::new(&mut stream).poll_read(&mut cx, &mut read_buf);
        assert!(
            matches!(poll, Poll::Pending),
            "dirty read on retiring piece must return Pending"
        );
    }

    #[tokio::test]
    async fn evict_pieces_completion_repoll_does_not_hang() {
        let fail_first_pread = Arc::new(AtomicBool::new(false));
        let factory = EvictingTestStorageFactory {
            fail_first_pread: Arc::clone(&fail_first_pread),
            on_evict: Arc::new(std::sync::Mutex::new(None)),
        };
        let (_tmp, _session, handle) = make_streaming_test_handle(factory).await;
        fail_first_pread.store(true, Ordering::Release);
        let live = handle.live().expect("live");
        let p0 = handle
            .with_metadata(|m| m.lengths().validate_piece_index(0).unwrap())
            .unwrap();
        {
            let mut g = live.lock_write("mark_have");
            g.get_pieces_mut().unwrap().mark_piece_hash_ok(p0);
        }

        // Inject completion strictly after evict_pieces drops _locked and before waking downloaders.
        let hook_live = Arc::clone(&live);
        let hook_fired = Arc::new(AtomicBool::new(false));
        let hook_fired_clone = Arc::clone(&hook_fired);
        *live.test_on_evict_after_unlock.lock().unwrap() = Some(Box::new(move || {
            hook_fired_clone.store(true, Ordering::Release);
            let mut g = hook_live.lock_write("recomplete_during_evict");
            g.get_pieces_mut().unwrap().mark_piece_hash_ok(p0);
        }));

        let mut stream = handle
            .stream_with_bounds_at(0, 0, 16384, None)
            .await
            .expect("stream");
        let mut out = [0u8; 64];
        let mut read_buf = tokio::io::ReadBuf::new(&mut out);
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        // First read hits simulated eviction, calls evict_pieces, hook recompletes p0 before waker
        // registration, and poll_read loops back through the locked have-check and returns Ready(Ok).
        let poll = std::pin::Pin::new(&mut stream).poll_read(&mut cx, &mut read_buf);
        assert!(hook_fired.load(Ordering::Acquire), "evict hook must fire");
        assert!(
            matches!(poll, Poll::Ready(Ok(()))),
            "poll_read must repoll through locked have-check and succeed without hanging, got {poll:?}"
        );
        assert_eq!(read_buf.filled().len(), 64);
    }
}
