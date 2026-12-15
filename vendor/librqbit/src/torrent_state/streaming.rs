use std::{
    collections::{HashSet, VecDeque},
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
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

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    lookahead_bytes: u64,
    pub max_end: Option<u64>,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn queue<'a>(&self, lengths: &'a Lengths) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let eff_end = self.max_end.map_or(self.file_len, |m| m.min(self.file_len));
        let start = self.file_abs_offset.saturating_add(self.position);
        let abs_end = self.file_abs_offset.saturating_add(eff_end);
        let end = start.saturating_add(self.lookahead_bytes).min(abs_end);
        let dpl = lengths.default_piece_length().max(1) as u64;
        let range = if end <= start {
            0..0
        } else {
            let start_id = u32::try_from(start / dpl).unwrap_or(u32::MAX);
            let end_id = u32::try_from(end.div_ceil(dpl)).unwrap_or(u32::MAX);
            start_id..end_id
        };
        range.filter_map(|i| lengths.validate_piece_index(i))
    }
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    streams: DashMap<StreamId, StreamState>,
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn wake_all(&self) {
        for mut w in self.streams.iter_mut() {
            if let Some(waker) = w.value_mut().waker.take() {
                waker.wake();
            }
        }
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        struct Interleave<I> {
            all: VecDeque<I>,
            seen: HashSet<ValidPieceIndex>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    for piece in it.by_ref() {
                        if self.seen.insert(piece) {
                            self.all.push_back(it);
                            return Some(piece);
                        }
                    }
                }
                None
            }
        }

        let mut entries: Vec<_> = self
            .streams
            .iter()
            .map(|s| (*s.key(), s.value().queue(lengths)))
            .collect();

        // Always prioritize the most recently opened/seeked stream deterministically.
        entries.sort_by_key(|a| std::cmp::Reverse(a.0));
        let all: VecDeque<_> = entries.into_iter().map(|(_, q)| q).collect();

        Interleave {
            all,
            seen: HashSet::new(),
        }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|s| s.1)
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

        let start = Instant::now();
        enum ReadAttempt {
            NotHave,
            Paused,
            Evicted(anyhow::Error),
            Done,
            NeedDiskRead,
        }

        let attempt = poll_try_io!(self.torrent.with_state(|s| {
            let (ct, files): (&crate::chunk_tracker::ChunkTracker, &dyn TorrentStorage) = match s {
                crate::ManagedTorrentState::Paused(p) => (&p.chunk_tracker, &*p.files),
                crate::ManagedTorrentState::Live(l) => {
                    let g = l.lock_read("poll_read");
                    let have = g
                        .get_pieces()
                        .map(|pieces| pieces.chunks().get_have_pieces().as_slice()[current.id.get() as usize])
                        .unwrap_or(false);
                    if !have {
                        self.streams
                            .register_waker(self.stream_id, cx.waker().clone());
                        return Ok(ReadAttempt::NotHave);
                    }
                    drop(g);
                    if l.files.supports_piece_eviction() {
                        let buf = &mut tbuf.initialize_unfilled()[..bytes_to_read];
                        return Ok(match l.files.pread_exact(self.file_id, self.position, buf) {
                            Ok(()) => ReadAttempt::Done,
                            Err(e) => ReadAttempt::Evicted(e),
                        });
                    }
                    return Ok(ReadAttempt::NeedDiskRead);
                }
                other => anyhow::bail!("poll_read: invalid state {}", other.name()),
            };
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                return Ok(ReadAttempt::Paused);
            }
            if files.supports_piece_eviction() {
                let buf = &mut tbuf.initialize_unfilled()[..bytes_to_read];
                return Ok(match files.pread_exact(self.file_id, self.position, buf) {
                    Ok(()) => ReadAttempt::Done,
                    Err(e) => ReadAttempt::Evicted(e),
                });
            }
            Ok(ReadAttempt::NeedDiskRead)
        }));

        let read_outcome = match attempt {
            ReadAttempt::NotHave => {
                debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
                return Poll::Pending;
            }
            ReadAttempt::Paused => {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "torrent paused or session restarted",
                )));
            }
            ReadAttempt::Evicted(err) => Err(err),
            ReadAttempt::Done => Ok(()),
            ReadAttempt::NeedDiskRead => {
                let buf = &mut tbuf.initialize_unfilled()[..bytes_to_read];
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
                Ok(())
            }
        };

        if let Err(err) = read_outcome {
            if self.torrent.live().is_some() {
                debug!(
                    stream_id = self.stream_id,
                    piece_id = %current.id,
                    error = %err,
                    "evicted piece miss during stream read; re-queueing"
                );
                let _ = self.torrent.evict_pieces(&[current.id]);
                self.streams
                    .register_waker(self.stream_id, cx.waker().clone());
                self.torrent.wake_downloaders();
                return Poll::Pending;
            }
            return Poll::Ready(Err(std::io::Error::other(err)));
        }

        trace!(
            buflen = bytes_to_read,
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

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
        self.torrent
            .notify_storage_stream_event(self.stream_id, self.file_id, None);
        self.streams.drop_stream(self.stream_id);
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
        let s = FileStream {
            stream_id,
            streams: streams.clone(),
            file_id,
            position: clamped_start,
            lookahead_bytes: eff_lookahead,
            max_end,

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
                waker: None,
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

    fn advance(&mut self, diff: u64) {
        let prev_pos = self.position;
        let new_pos = prev_pos + diff;
        let dpl = self.metadata.lengths().default_piece_length().max(1) as u64;
        let crossed_piece = (prev_pos / dpl) != (new_pos / dpl);
        let hit_bound = self
            .max_end
            .is_some_and(|m| new_pos >= m.min(self.file_len));
        self.position = new_pos;
        if let Some(mut entry) = self.streams.streams.get_mut(&self.stream_id) {
            entry.value_mut().position = new_pos;
        }
        if crossed_piece || hit_bound {
            self.torrent.notify_storage_stream_event(
                self.stream_id,
                self.file_id,
                self.effective_lookahead_at(new_pos),
            );
            self.torrent.wake_downloaders();
        }
    }

    fn set_position(&mut self, new_pos: u64) {
        self.position = new_pos;
        if let Some(mut entry) = self.streams.streams.get_mut(&self.stream_id) {
            entry.value_mut().position = new_pos;
        }
        self.torrent.notify_storage_stream_event(
            self.stream_id,
            self.file_id,
            self.effective_lookahead_at(new_pos),
        );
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
                    waker: None,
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
}
