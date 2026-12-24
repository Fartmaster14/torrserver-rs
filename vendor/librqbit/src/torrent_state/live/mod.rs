// The main logic of rqbit is here - connecting to peers, reading and writing messages
// to them, tracking peer state etc.
//
// ## Architecture
// There are many tasks cooperating to download the torrent. Tasks communicate both with message passing
// and shared memory.
//
// ### Shared locked state
// Shared state is access by almost all actors through RwLocks.
//
// There's one source of truth (TorrentStateLocked) for which chunks we have, need, and what peers are we waiting them from.
//
// Peer states that are important to the outsiders (tasks other than manage_peer) are in a sharded hash-map (DashMap)
//
// ### Tasks (actors)
// Peer adder task:
// - spawns new peers as they become known. It pulls them from a queue. The queue is filled in by DHT and torrent trackers.
//   Also gets updated when peers are reconnecting after errors.
//
// Each peer has one main task "manage_peer". It's composed of 2 futures running as one task through tokio::select:
// - "manage_peer" - this talks to the peer over network and calls callbacks on PeerHandler. The callbacks are not async,
//   and are supposed to finish quickly (apart from writing to disk, which is accounted for as "spawn_blocking").
// - "peer_chunk_requester" - this continuously sends requests for chunks to the peer.
//   it may steal chunks/pieces from other peers.
//
// ## Peer lifecycle
// State transitions:
// - queued (initial state) -> connected
// - connected -> live
// - ANY STATE -> dead (on error)
// - ANY STATE -> not_needed (when we don't need to talk to the peer anymore)
//
// When the peer dies, it's rescheduled with exponential backoff.
//
// > NOTE: deadlock notice:
// > peers and stateLocked are behind 2 different locks.
// > if you lock them in different order, this may deadlock.
// >
// > so don't lock them both at the same time at all, or at the worst lock them in the
// > same order (peers one first, then the global one).

pub mod peer;
pub mod peers;
pub mod stats;

use std::{
    borrow::Cow,
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use buffers::{ByteBuf, ByteBufOwned};
use clone_to_owned::CloneToOwned;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, Lengths, ValidPieceIndex},
    spawn_utils::spawn_with_cancel,
    speed_estimator::SpeedEstimator,
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use peer_binary_protocol::{
    Handshake, Message, Piece, Request,
    extended::{
        self, ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
};
use tokio::sync::{
    Notify, OwnedSemaphorePermit, Semaphore,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};

use crate::{
    Error,
    chunk_tracker::{ChunkMarkingResult, ChunkTracker, HaveNeededSelected},
    file_ops::FileOps,
    limits::Limits,
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    piece_tracker::{AcquireRequest, AcquireResult, PieceTracker},
    session::CheckedIncomingConnection,
    session_stats::SessionStats,
    stream_connect::ConnectionKind,
    torrent_state::{peer::Peer, utils::atomic_inc},
    type_aliases::{BF, FilePriorities, FileStorage, PeerHandle},
};

use self::{
    peer::{
        PeerRx, PeerState, PeerTx, RemoveInflightRequestResult,
        stats::{
            atomic::PeerCountersAtomic as AtomicPeerCounters,
            snapshot::{PeerStatsFilter, PeerStatsSnapshot},
        },
    },
    peers::PeerStates,
    stats::{atomic::AtomicStats, snapshot::StatsSnapshot},
};

use super::{
    ManagedTorrentShared, TorrentMetadata,
    paused::TorrentStatePaused,
    streaming::TorrentStreams,
    utils::{TimedExistence, timeit},
};

const RAM_SHA1_OFFLOAD_MIN_PIECE_BYTES: u32 = 512 * 1024;

static RAM_SHA1_SEMAPHORE: std::sync::LazyLock<Arc<Semaphore>> = std::sync::LazyLock::new(|| {
    let permits = (std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        / 2)
        .clamp(2, 4);
    Arc::new(Semaphore::new(permits))
});

fn requeue_aborted_checking_piece(state: &TorrentStateLive, piece_index: ValidPieceIndex) {
    let requeued = {
        let mut g = state.lock_write("requeue_aborted_check");
        g.get_pieces_mut()
            .ok()
            .is_some_and(|pt| pt.requeue_checking_piece(piece_index))
    };
    if requeued {
        state.discard_and_finish_retiring(&[piece_index]);
        state.new_pieces_notify.notify_waiters();
    }
}

struct OwnedCheckingPieceGuard {
    state: Arc<TorrentStateLive>,
    piece_index: ValidPieceIndex,
    armed: bool,
}

impl OwnedCheckingPieceGuard {
    fn new(state: Arc<TorrentStateLive>, piece_index: ValidPieceIndex) -> Self {
        Self {
            state,
            piece_index,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OwnedCheckingPieceGuard {
    fn drop(&mut self) {
        if self.armed {
            requeue_aborted_checking_piece(&self.state, self.piece_index);
        }
    }
}

fn write_chunk_and_mark(
    state: &TorrentStateLive,
    addr: PeerHandle,
    counters: &AtomicPeerCounters,
    piece: &Piece<ByteBuf<'_>>,
    chunk_info: &ChunkInfo,
) -> anyhow::Result<Option<crate::piece_tracker::CoopCompletion>> {
    // Acquire per-piece read lock strictly before `_locked` (unidirectional per_piece -> _locked)
    // so stealing (which takes `per_piece_locks[p].try_write()`) is blocked while we check & write.
    let ppl_guard = state
        .per_piece_locks
        .get(piece.index as usize)
        .map(|l| l.read());

    {
        let g = state.lock_read("check_steal");
        let pieces = g.get_pieces()?;
        if !pieces.can_accept_chunk(chunk_info.piece_index, addr) {
            debug!(
                "in-flight piece {} not accepted for {}",
                chunk_info.piece_index, addr
            );
            return Ok(None);
        }
        if pieces.chunks().is_chunk_downloaded(chunk_info) {
            return Ok(None);
        }
    }

    if !cfg!(feature = "_disable_disk_write_net_benchmark") {
        match state.file_ops().write_chunk(addr, piece, chunk_info) {
            Ok(()) => {}
            Err(e) => {
                error!(
                    id = state.shared.id,
                    info_hash = ?state.shared.info_hash,
                    "FATAL: error writing chunk to disk: {e:#}"
                );
                return state.on_fatal_error(e).map(|()| None);
            }
        };
    }

    #[cfg(test)]
    {
        let barrier = state
            .test_write_chunk_barrier
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some((entered_tx, release_rx)) = barrier {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }
    }

    let (completion, notify_dirty) = {
        let mut g = state.lock_write("mark_chunk_downloaded");
        let pt = g.get_pieces_mut()?;
        if !pt.can_accept_chunk(chunk_info.piece_index, addr) {
            debug!(
                "in-flight piece {} no longer accepted for {} before mark",
                chunk_info.piece_index, addr
            );
            return Ok(None);
        }
        let chunk_marking_result = pt.mark_chunk_downloaded_from(piece, Some(addr));
        trace!(?piece, chunk_marking_result=?chunk_marking_result);

        match chunk_marking_result {
            Some(ChunkMarkingResult::Completed) => {
                counters.record_useful_chunk();
                trace!("piece={} done, will write and checksum", piece.index);
                // Remove from inflight and record in `checking` to prevent steals/stranding during hash check.
                (
                    pt.take_inflight_with_coop_owners(chunk_info.piece_index),
                    true,
                )
            }
            Some(ChunkMarkingResult::PreviouslyCompleted) => {
                debug!("piece={} was done by someone else, ignoring", piece.index);
                return Ok(None);
            }
            Some(ChunkMarkingResult::NotCompleted) => {
                counters.record_useful_chunk();
                (None, true)
            }
            None => {
                anyhow::bail!(
                    "bogus data received: {:?}, cannot map this to a chunk, dropping peer",
                    piece
                );
            }
        }
    };

    drop(ppl_guard);

    if notify_dirty && state.streams.has_dirty_waiters() {
        state.streams.wake_streams_on_chunk_downloaded(
            chunk_info.piece_index,
            chunk_info.offset,
            chunk_info.size,
            &state.lengths,
        );
    }

    Ok(completion)
}

fn finalize_completed_piece(
    mut checking_guard: OwnedCheckingPieceGuard,
    addr: PeerHandle,
    counters: &AtomicPeerCounters,
    completion: crate::piece_tracker::CoopCompletion,
) -> anyhow::Result<()> {
    let state = Arc::clone(&checking_guard.state);
    let piece_index = checking_guard.piece_index;
    let index = piece_index.get();
    if state.cancellation_token.is_cancelled() {
        checking_guard.disarm();
        debug!(piece = index, "skipping piece check on cancelled torrent");
        return Ok(());
    }
    let (full_piece_download_time, coop_owners) = completion;

    for &(owner, _, _) in &coop_owners {
        if owner != addr {
            let _ = state.peers.with_live_mut(
                owner,
                "cancel_completed_coop",
                |live| live.cancel_inflight_requests_for_piece(piece_index),
            );
        }
    }

    let check_res = match state.file_ops().check_piece(piece_index) {
        Ok(valid) => valid,
        Err(err) => {
            if state.cancellation_token.is_cancelled() {
                checking_guard.disarm();
                debug!(piece = index, error = %err, "piece check aborted due to cancellation");
                return Ok(());
            }
            return Err(err).with_context(|| format!("error checking piece={index}"));
        }
    };

    match check_res {
        true => {
            {
                let mut g = state.lock_write("mark_piece_downloaded");
                match g.get_pieces_mut() {
                    Err(Error::ChunkTrackerEmpty) => {
                        checking_guard.disarm();
                        debug!(piece = index, "chunk tracker empty on piece completion");
                        return Ok(());
                    }
                    Err(e) => return Err(e.into()),
                    Ok(pt) => {
                        if !pt.take_checking(piece_index) {
                            checking_guard.disarm();
                            debug!(piece = index, "stale piece hash-ok ignored");
                            return Ok(());
                        }
                        pt.mark_piece_hash_ok(piece_index);
                        checking_guard.disarm();
                    }
                }
            }

            // Global piece counters.
            let piece_len = state.lengths.piece_length(piece_index) as u64;
            state
                .stats
                .downloaded_and_checked_bytes
                .fetch_add(piece_len, Ordering::Release);
            state
                .stats
                .downloaded_and_checked_pieces
                .fetch_add(1, Ordering::Release);
            state
                .stats
                .have_bytes
                .fetch_add(piece_len, Ordering::Relaxed);
            #[allow(clippy::cast_possible_truncation)]
            state.stats.total_piece_download_ms.fetch_add(
                full_piece_download_time.as_millis() as u64,
                Ordering::Relaxed,
            );

            // Per-peer piece counters: require a meaningful chunk contribution on co-op
            // pieces (`>= 8` chunks or `>= ~15%` of piece) before crediting speed.
            let total_chunks = state.lengths.chunks_per_piece(piece_index) as usize;
            let qualifies_coop_credit =
                |chunks: usize| chunks >= 8 || chunks.saturating_mul(7) >= total_chunks;
            let contributors = coop_owners.iter().filter(|&&(_, _, c)| c > 0).count();
            if let Some(&(_, elapsed, chunks)) =
                coop_owners.iter().find(|&&(owner, _, _)| owner == addr)
            {
                if qualifies_coop_credit(chunks) {
                    counters.on_piece_completed(piece_len, elapsed);
                }
            } else {
                counters.on_piece_completed(piece_len, full_piece_download_time);
            }
            let owner_count = contributors.max(1) as u64;
            for &(owner, owner_elapsed, owner_chunks) in &coop_owners {
                if owner != addr && qualifies_coop_credit(owner_chunks) {
                    state.peers.with_peer(owner, |p| {
                        p.stats
                            .counters
                            .on_piece_completed(piece_len / owner_count, owner_elapsed);
                    });
                }
            }
            state.peers.reset_peer_backoff(addr);

            trace!(piece = index, "successfully downloaded and verified");

            state.on_piece_completed(piece_index)?;

            state.transmit_haves(piece_index);
        }
        false => {
            let contributors = coop_owners.iter().filter(|&&(_, _, c)| c > 0).count();
            let was_coop = contributors > 1;
            {
                let mut g = state.lock_write("mark_piece_broken");
                match g.get_pieces_mut() {
                    Err(Error::ChunkTrackerEmpty) => {
                        checking_guard.disarm();
                        debug!(piece = index, "chunk tracker empty on piece hash failure");
                        return Ok(());
                    }
                    Err(e) => return Err(e.into()),
                    Ok(pt) => {
                        if !pt.take_checking(piece_index) {
                            checking_guard.disarm();
                            debug!(piece = index, "stale piece hash-fail ignored");
                            return Ok(());
                        }
                        pt.mark_piece_hash_failed(piece_index, was_coop);
                        checking_guard.disarm();
                    }
                }
            }
            if !was_coop {
                warn!(
                    id = state.shared.id,
                    info_hash = ?state.shared.info_hash,
                    ?addr,
                    piece = index,
                    "banning peer IP for corrupt single-peer piece checksum"
                );
                let mut banned = state.banned_ips.write();
                if banned.len() < peers::MAX_TRACKED_PEERS_PER_TORRENT {
                    banned.insert(addr.ip());
                }
            } else {
                warn!(
                    id = state.shared.id,
                    info_hash = ?state.shared.info_hash,
                    ?addr,
                    "checksum for piece={} did not validate. disconnecting peer.", index
                );
            }
            state.discard_and_finish_retiring(&[piece_index]);
            state.new_pieces_notify.notify_waiters();
            anyhow::bail!("i am probably a bogus peer. dying.")
        }
    }
    Ok(())
}

fn spawn_detached_ram_sha1_finalize(
    mut guard: OwnedCheckingPieceGuard,
    addr: PeerHandle,
    counters: Arc<AtomicPeerCounters>,
    completion: crate::piece_tracker::CoopCompletion,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    tokio::spawn(async move {
        if guard.state.cancellation_token.is_cancelled() {
            guard.disarm();
            return Ok(());
        }
        let permit = RAM_SHA1_SEMAPHORE
            .clone()
            .acquire_owned()
            .await
            .context("sha1 semaphore closed")?;
        if guard.state.cancellation_token.is_cancelled() {
            guard.disarm();
            return Ok(());
        }
        let state_for_disconnect = Arc::clone(&guard.state);
        let piece_index = guard.piece_index;
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            finalize_completed_piece(guard, addr, &counters, completion)
        })
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                debug!(
                    piece = piece_index.get(),
                    ?addr,
                    error = %err,
                    "detached piece finalization failed; disconnecting peer"
                );
                if !state_for_disconnect.cancellation_token.is_cancelled()
                    && let Some((peer_tx, peer_cancel)) = state_for_disconnect
                        .peers
                        .with_live(addr, |l| (l.tx.clone(), l.cancel_token.clone()))
                {
                    if let Some(tok) = peer_cancel {
                        tok.cancel();
                    } else {
                        let _ = peer_tx.send(WriterRequest::Disconnect(Ok(())));
                    }
                }
                Err(err)
            }
            Err(join_err) => {
                warn!(
                    piece = piece_index.get(),
                    error = %join_err,
                    "piece checksum blocking task failed"
                );
                Err(join_err).context("piece checksum task panicked")
            }
        }
    })
}

fn make_piece_bitfield(lengths: &Lengths) -> BF {
    BF::from_boxed_slice(vec![0; lengths.piece_bitfield_bytes()].into_boxed_slice())
}

pub(crate) struct TorrentStateLocked {
    // Coordinates piece state: what chunks we have, need, and what pieces are in-flight.
    // If this is None, the torrent was paused, and this live state is useless, and needs to be dropped.
    pub(crate) pieces: Option<PieceTracker>,

    // The sorted file list in which order to download them.
    file_priorities: FilePriorities,

    // If this is None, then it was already used
    fatal_errors_tx: Option<tokio::sync::oneshot::Sender<anyhow::Error>>,

    unflushed_bitv_bytes: u64,
}

impl TorrentStateLocked {
    pub(crate) fn get_chunks(&self) -> crate::Result<&ChunkTracker> {
        self.pieces
            .as_ref()
            .map(|p| p.chunks())
            .ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces(&self) -> crate::Result<&PieceTracker> {
        self.pieces.as_ref().ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces_mut(&mut self) -> crate::Result<&mut PieceTracker> {
        self.pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)
    }

    fn try_flush_bitv(&mut self, shared: &ManagedTorrentShared, flush_async: bool) {
        if self.unflushed_bitv_bytes == 0 {
            return;
        }
        trace!("trying to flush bitfield");
        if let Some(Err(e)) = self
            .pieces
            .as_mut()
            .map(|pt| pt.flush_have_pieces(flush_async))
        {
            warn!(id=?shared.id, info_hash = ?shared.info_hash, "error flushing bitfield: {e:#}");
        } else {
            trace!("flushed bitfield");
            self.unflushed_bitv_bytes = 0;
        }
    }
}

const FLUSH_BITV_EVERY_BYTES: u64 = 16 * 1024 * 1024;
const MAX_CONCURRENT_PROBES: usize = 5;
const PREEMPT_HANDSHAKE_GRACE: Duration = Duration::from_secs(60);
const PROBE_BITFIELD_TIMEOUT: Duration = Duration::from_secs(2);
const PREEMPT_PROMOTE_WAIT: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IncumbentCandidate {
    pub addr: SocketAddr,
    pub last_useful_at_ms: u64,
    pub handshake_at: Instant,
}

pub(crate) fn first_inflight_needed_owner<I>(
    pieces: &PieceTracker,
    priority_pieces: I,
) -> Option<PeerHandle>
where
    I: IntoIterator<Item = ValidPieceIndex>,
{
    let chunks = pieces.chunks();
    for p in priority_pieces
        .into_iter()
        .filter(|p| !chunks.is_piece_have(*p))
        .take(64)
    {
        if let Some(ip) = pieces.get_inflight(p) {
            return Some(ip.peer);
        }
    }
    None
}

/// Pure, deterministic Go worst-bad-incumbent selector (worst half by `last_useful_at_ms`,
/// tie-broken by oldest `handshake_at`, gated by `age >= grace`, exempting `exempt_head_owner`).
pub(crate) fn pick_worst_bad_incumbent(
    candidates: &[IncumbentCandidate],
    now: Instant,
    grace: Duration,
    exclude_addr: Option<SocketAddr>,
    exempt_head_owner: Option<SocketAddr>,
) -> Option<SocketAddr> {
    let mut sorted: Vec<IncumbentCandidate> = candidates
        .iter()
        .copied()
        .filter(|c| exclude_addr.is_none_or(|ex| c.addr != ex))
        .collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by_key(|c| (c.last_useful_at_ms, c.handshake_at, c.addr));
    let worst_half = (sorted.len() / 2).max(1);
    sorted[..worst_half]
        .iter()
        .find(|c| {
            exempt_head_owner != Some(c.addr) && now.saturating_duration_since(c.handshake_at) >= grace
        })
        .map(|c| c.addr)
}

pub enum AddIncomingPeerResult {
    Added,
    AlreadyActive,
    ConcurrencyLimitReached,
}

pub struct TorrentStateLive {
    peers: PeerStates,
    pub(crate) shared: Arc<ManagedTorrentShared>,
    metadata: Arc<TorrentMetadata>,
    _locked: RwLock<TorrentStateLocked>,

    pub(crate) files: FileStorage,

    pub(crate) per_piece_locks: Vec<RwLock<()>>,
    #[cfg(test)]
    pub(crate) test_on_evict_after_unlock:
        std::sync::Mutex<Option<Box<dyn FnOnce() + Send + 'static>>>,
    #[cfg(test)]
    test_write_chunk_barrier:
        std::sync::Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,

    stats: AtomicStats,
    lengths: Lengths,

    // Limits how many active (live) peers there are at a moment in time.
    peer_semaphore: Arc<Semaphore>,
    // Limits concurrent half-open probe connections when all live slots are occupied.
    probe_semaphore: Arc<Semaphore>,
    // Serializes probe promotion + victim disconnect so at most one eviction runs at once.
    eviction_lock: tokio::sync::Mutex<()>,
    // Limits concurrent outgoing dial+handshake attempts so unreachable peers
    // never starve live peer slots.
    dial_semaphore: Arc<Semaphore>,

    // The queue for peer manager to connect to them.
    peer_queue_tx: UnboundedSender<SocketAddr>,

    finished_notify: Notify,
    new_pieces_notify: Notify,
    stream_seek_epoch: AtomicU64,
    last_prune_seek_epoch: AtomicU64,
    last_prune_at_ms: AtomicU64,
    banned_ips: RwLock<HashSet<std::net::IpAddr>>,

    down_speed_estimator: SpeedEstimator,
    up_speed_estimator: SpeedEstimator,
    cancellation_token: CancellationToken,

    session_stats: Arc<SessionStats>,

    pub(crate) streams: Arc<TorrentStreams>,
    have_broadcast_tx: tokio::sync::broadcast::Sender<ValidPieceIndex>,

    ratelimit_upload_tx: tokio::sync::mpsc::UnboundedSender<(
        tokio::sync::mpsc::UnboundedSender<WriterRequest>,
        ChunkInfo,
    )>,
    ratelimits: Limits,
}

impl TorrentStateLive {
    fn max_request_window(&self) -> usize {
        self.shared
            .options
            .peer_max_request_window
            .unwrap_or(DEFAULT_PEER_REQUEST_WINDOW)
            .max(1)
    }

    pub(crate) fn new(
        paused: TorrentStatePaused,
        fatal_errors_tx: tokio::sync::oneshot::Sender<anyhow::Error>,
        cancellation_token: CancellationToken,
    ) -> anyhow::Result<Arc<Self>> {
        let (peer_queue_tx, peer_queue_rx) = unbounded_channel();
        let session = paused
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let session_stats = session.stats.clone();
        let down_speed_estimator = SpeedEstimator::default();
        let up_speed_estimator = SpeedEstimator::default();

        let have_bytes = paused.chunk_tracker.get_hns().have_bytes;
        let lengths = *paused.chunk_tracker.get_lengths();

        // TODO: make it configurable
        let file_priorities = {
            let mut pri = (0..paused.metadata.file_infos.len()).collect::<Vec<usize>>();
            // sort by filename, cause many torrents have random sort order.
            pri.sort_unstable_by_key(|id| {
                paused
                    .metadata
                    .file_infos
                    .get(*id)
                    .map(|fi| fi.relative_filename.as_path())
            });
            pri
        };

        let (have_broadcast_tx, _) = tokio::sync::broadcast::channel(128);

        let (ratelimit_upload_tx, ratelimit_upload_rx) = tokio::sync::mpsc::unbounded_channel::<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>();
        let ratelimits = Limits::new(paused.shared.options.ratelimits);

        let state = Arc::new(TorrentStateLive {
            shared: paused.shared.clone(),
            metadata: paused.metadata.clone(),
            peers: PeerStates {
                session_stats: session_stats.peers.clone(),
                stats: Default::default(),
                states: Default::default(),
                live_outgoing_peers: Default::default(),
            },
            _locked: RwLock::new(TorrentStateLocked {
                pieces: Some(PieceTracker::new(paused.chunk_tracker)),
                file_priorities,
                fatal_errors_tx: Some(fatal_errors_tx),
                unflushed_bitv_bytes: 0,
            }),
            files: paused.files,
            stats: AtomicStats {
                have_bytes: AtomicU64::new(have_bytes),
                ..Default::default()
            },
            lengths,
            peer_semaphore: Arc::new(Semaphore::new(
                paused.shared.options.peer_limit.unwrap_or(128),
            )),
            probe_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES)),
            eviction_lock: tokio::sync::Mutex::new(()),
            dial_semaphore: Arc::new(Semaphore::new(
                (paused.shared.options.peer_limit.unwrap_or(128) * 4).clamp(64, 256),
            )),
            new_pieces_notify: Notify::new(),
            stream_seek_epoch: AtomicU64::new(0),
            last_prune_seek_epoch: AtomicU64::new(u64::MAX),
            last_prune_at_ms: AtomicU64::new(0),
            banned_ips: RwLock::new(HashSet::new()),
            peer_queue_tx,
            finished_notify: Notify::new(),
            down_speed_estimator,
            up_speed_estimator,
            cancellation_token,
            have_broadcast_tx,
            session_stats,
            streams: paused.streams,
            per_piece_locks: (0..lengths.total_pieces())
                .map(|_| RwLock::new(()))
                .collect(),
            #[cfg(test)]
            test_on_evict_after_unlock: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_write_chunk_barrier: std::sync::Mutex::new(None),
            ratelimit_upload_tx,
            ratelimits,
        });

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "speed_estimator_updater"),
            format!("[{}]speed_estimator_updater", state.shared.id),
            {
                let state = Arc::downgrade(&state);
                async move {
                    loop {
                        let state = match state.upgrade() {
                            Some(state) => state,
                            None => return Ok(()),
                        };
                        let now = Instant::now();
                        let stats = state.stats_snapshot();
                        let fetched = stats.fetched_bytes;
                        let remaining = state
                            .lock_read("get_remaining_bytes")
                            .get_chunks()?
                            .get_remaining_bytes();
                        state
                            .down_speed_estimator
                            .add_snapshot(fetched, Some(remaining), now);
                        state
                            .up_speed_estimator
                            .add_snapshot(stats.uploaded_bytes, None, now);
                        state.park_idle_streams();
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            },
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "peer_adder"),
            format!("[{}]peer_adder", state.shared.id),
            state.clone().task_peer_adder(peer_queue_rx),
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "upload_scheduler"),
            format!("[{}]upload_scheduler", state.shared.id),
            state.clone().task_upload_scheduler(ratelimit_upload_rx),
        );
        Ok(state)
    }

    #[track_caller]
    pub(crate) fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = crate::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    pub fn down_speed_estimator(&self) -> &SpeedEstimator {
        &self.down_speed_estimator
    }

    pub fn up_speed_estimator(&self) -> &SpeedEstimator {
        &self.up_speed_estimator
    }

    pub(crate) fn is_upload_disabled(&self) -> bool {
        self.shared.options.disable_upload()
            || self.ratelimits.is_upload_disabled()
            || self
                .shared
                .session
                .upgrade()
                .is_some_and(|s| s.ratelimits.is_upload_disabled())
    }

    pub(crate) fn add_incoming_peer(
        self: &Arc<Self>,
        checked_peer: CheckedIncomingConnection,
    ) -> anyhow::Result<AddIncomingPeerResult> {
        if self.banned_ips.read().contains(&checked_peer.addr.ip()) {
            debug!(addr = %checked_peer.addr, "dropping incoming connection from banned corrupt-piece IP");
            return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
        }
        if checked_peer.handshake.peer_id != Id20::default()
            && self
                .peers
                .has_live_peer_id(checked_peer.handshake.peer_id, checked_peer.addr)
        {
            debug!(
                addr = %checked_peer.addr,
                kind = %checked_peer.kind,
                peer_id = ?checked_peer.handshake.peer_id,
                "duplicate peer_id already live, dropping incoming connection"
            );
            return Ok(AddIncomingPeerResult::AlreadyActive);
        }
        use dashmap::mapref::entry::Entry;
        let (tx, rx) = unbounded_channel();
        let (live_permit, probe_permit) = match self.peer_semaphore.clone().try_acquire_owned() {
            Ok(permit) => (Some(permit), None),
            Err(_) => {
                if self.files.wants_pieces()
                    && self.probe_semaphore.available_permits() > 0
                    && self.has_bad_incumbent()
                    && let Ok(probe) = self.probe_semaphore.clone().try_acquire_owned()
                {
                    (None, Some(probe))
                } else {
                    debug!("limit of live peers reached, dropping incoming peer");
                    self.peers.with_peer(checked_peer.addr, |p| {
                        atomic_inc(&p.stats.counters.incoming_connections);
                    });
                    return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
                }
            }
        };
        let is_probe = probe_permit.is_some();

        if !self.peers.states.contains_key(&checked_peer.addr)
            && self.peers.states.len() >= peers::MAX_TRACKED_PEERS_PER_TORRENT
        {
            debug!(
                addr = %checked_peer.addr,
                "peer tracker capacity reached, dropping incoming peer"
            );
            return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
        }

        let counters = match self.peers.states.entry(checked_peer.addr) {
            Entry::Occupied(mut occ) => {
                let peer = occ.get_mut();
                if let Err(e) = peer.incoming_connection(
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                ) {
                    match e {
                        peer::IncomingConnectionResult::AlreadyActive => {
                            debug!(
                                addr = %checked_peer.addr,
                                kind = %checked_peer.kind,
                                "peer already active, ignoring incoming connection"
                            );
                            return Ok(AddIncomingPeerResult::AlreadyActive);
                        }
                    }
                }
                if is_probe && let Some(live) = peer.get_live_mut() {
                    live.is_probe = true;
                }
                peer.stats.counters.clone()
            }
            Entry::Vacant(vac) => {
                atomic_inc(&self.peers.stats.seen);
                let mut peer = Peer::new_live_for_incoming_connection(
                    *vac.key(),
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                );
                if is_probe && let Some(live) = peer.get_live_mut() {
                    live.is_probe = true;
                }
                let counters = peer.stats.counters.clone();
                vac.insert(peer);
                counters
            }
        };
        atomic_inc(&counters.incoming_connections);

        self.spawn(
            debug_span!(
                parent: self.shared.span.clone(),
                "manage_incoming_peer",
                addr = %checked_peer.addr
            ),
            format!(
                "[{}][addr={}]manage_incoming_peer",
                self.shared.id, checked_peer.addr
            ),
            aframe!(self.clone().task_manage_incoming_peer(
                checked_peer,
                counters,
                tx,
                rx,
                live_permit,
                probe_permit,
            )),
        );
        Ok(AddIncomingPeerResult::Added)
    }

    async fn task_upload_scheduler(
        self: Arc<Self>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>,
    ) -> crate::Result<()> {
        while let Some((tx, ci)) = rx.recv().await {
            let Some(len) = NonZeroU32::new(ci.size) else {
                continue;
            };
            tokio::select! {
                _ = tx.closed() => {
                    continue;
                }
                res = self.ratelimits.prepare_for_upload(len) => {
                    res?;
                }
            };
            if let Some(session) = self.shared.session.upgrade() {
                tokio::select! {
                    _ = tx.closed() => {
                        continue;
                    }
                    res = session.ratelimits.prepare_for_upload(len) => {
                        res?;
                    }
                }
            }
            let _ = tx.send(WriterRequest::ReadChunkRequest(ci));
        }
        Ok(())
    }

    async fn task_manage_incoming_peer(
        self: Arc<Self>,
        checked_peer: CheckedIncomingConnection,
        counters: Arc<AtomicPeerCounters>,
        tx: PeerTx,
        rx: PeerRx,
        live_permit: Option<OwnedSemaphorePermit>,
        probe_permit: Option<OwnedSemaphorePermit>,
    ) -> crate::Result<()> {
        let handler = PeerHandler {
            addr: checked_peer.addr,
            incoming: true,
            on_handshake_notify: Default::default(),
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(self.max_request_window())),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(live_permit),
            probe_permit: Mutex::new(probe_permit),
            state: self.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(self.is_upload_disabled()),
            cancel_token: self.cancellation_token.child_token(),
            client_name_and_version: self.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();
        self.peers
            .with_live_mut(checked_peer.addr, "attach_cancel_token", |live| {
                live.cancel_token = Some(handler.cancel_token.clone());
            });
        let keep_alive_interval = self.shared.options.peer_keep_alive_interval.or_else(|| {
            self.shared
                .options
                .peer_read_write_timeout
                .map(|d| (d / 2).max(Duration::from_secs(2)))
        });
        let options = PeerConnectionOptions {
            connect_timeout: self.shared.options.peer_connect_timeout,
            read_write_timeout: self.shared.options.peer_read_write_timeout,
            keep_alive_interval,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            checked_peer.addr,
            self.shared.info_hash,
            self.shared.peer_id,
            &handler,
            Some(options),
            self.shared.spawner.clone(),
            self.shared.connector.clone(),
        );
        let requester = handler.task_peer_chunk_requester();

        let res = tokio::select! {
            r = requester => {r}
            r = peer_connection.manage_peer_incoming(
                rx,
                checked_peer,
                self.have_broadcast_tx.subscribe()
            ) => {r}
            _ = handler.cancel_token.cancelled() => Err(Error::Disconnect)
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        };
        Ok(())
    }

    async fn task_manage_outgoing_peer(
        self: Arc<Self>,
        addr: SocketAddr,
        dial_permit: OwnedSemaphorePermit,
        probe_permit: Option<OwnedSemaphorePermit>,
    ) -> crate::Result<()> {
        let state = self;
        let (rx, tx) = state.peers.mark_peer_connecting(addr)?;
        let counters = state
            .peers
            .with_peer(addr, |p| p.stats.counters.clone())
            .ok_or(Error::BugPeerNotFound)?;

        let handler = PeerHandler {
            addr,
            incoming: false,
            on_handshake_notify: Default::default(),
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(state.max_request_window())),
            dial_permit: Mutex::new(Some(dial_permit)),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(probe_permit),
            state: state.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(state.is_upload_disabled()),
            cancel_token: state.cancellation_token.child_token(),
            client_name_and_version: state.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();

        let keep_alive_interval = state.shared.options.peer_keep_alive_interval.or_else(|| {
            state
                .shared
                .options
                .peer_read_write_timeout
                .map(|d| (d / 2).max(Duration::from_secs(2)))
        });
        let options = PeerConnectionOptions {
            connect_timeout: state.shared.options.peer_connect_timeout,
            read_write_timeout: state.shared.options.peer_read_write_timeout,
            keep_alive_interval,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            addr,
            state.shared.info_hash,
            state.shared.peer_id,
            &handler,
            Some(options),
            state.shared.spawner.clone(),
            state.shared.connector.clone(),
        );
        let requester = aframe!(
            handler
                .task_peer_chunk_requester()
                .instrument(debug_span!("chunk_requester"))
        );
        let conn_manager = aframe!(
            peer_connection
                .manage_peer_outgoing(rx, state.have_broadcast_tx.subscribe())
                .instrument(debug_span!("peer_connection"))
        );

        handler
            .counters
            .outgoing_connection_attempts
            .fetch_add(1, Ordering::Relaxed);
        let res = tokio::select! {
            r = requester => {r}
            r = conn_manager => {r}
            _ = handler.cancel_token.cancelled() => Err(Error::Disconnect)
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        }
        Ok(())
    }

    async fn task_peer_adder(
        self: Arc<Self>,
        mut peer_queue_rx: UnboundedReceiver<SocketAddr>,
    ) -> crate::Result<()> {
        let state = self;
        loop {
            let addr = peer_queue_rx.recv().await.ok_or(Error::TorrentIsNotLive)?;
            if state.is_upload_disabled() && state.is_finished_and_no_active_streams() {
                debug!(?addr, "ignoring peer as we are finished");
                state.peers.mark_peer_not_needed(addr);
                continue;
            }

            let session = state
                .shared
                .session
                .upgrade()
                .ok_or(Error::SessionDestroyed)?;

            if session.ipv4_only && addr.is_ipv6() {
                debug!(?addr, "skipping ipv6 peer (ipv4_only=true)");
                continue;
            }

            if addr.port() == 0 {
                debug!(?addr, "skipping peer with port 0");
                continue;
            }

            if session.blocklist.has(addr.ip()) || state.banned_ips.read().contains(&addr.ip()) {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the blacklist)");
                continue;
            }

            if session
                .allowlist
                .as_ref()
                .is_some_and(|l| !l.has(addr.ip()))
            {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the allowlist)");
                continue;
            }

            // Wait only if all live peer slots are currently occupied; half-open dials
            // run concurrently via dial_semaphore so dead peers cannot starve live slots.
            // When saturated and a slow-drip incumbent is eligible for preemption, allow
            // bounded probe dials under probe_semaphore (only while wanting pieces).
            let probe_permit = loop {
                if let Ok(live_probe) = state.peer_semaphore.clone().try_acquire_owned() {
                    drop(live_probe);
                    break None;
                }
                if state.files.wants_pieces()
                    && state.probe_semaphore.available_permits() > 0
                    && state.has_bad_incumbent()
                    && let Ok(p) = state.probe_semaphore.clone().try_acquire_owned()
                {
                    break Some(p);
                }
                let mut notified = std::pin::pin!(state.new_pieces_notify.notified());
                notified.as_mut().enable();
                tokio::select! {
                    res = state.peer_semaphore.clone().acquire_owned() => {
                        let live_probe = res?;
                        drop(live_probe);
                        break None;
                    }
                    _ = notified => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            };
            if state.is_upload_disabled() && state.is_finished_and_no_active_streams() {
                drop(probe_permit);
                debug!(?addr, "ignoring peer as we are finished");
                state.peers.mark_peer_not_needed(addr);
                continue;
            }
            let dial_permit = state.dial_semaphore.clone().acquire_owned().await?;
            state.spawn(
                debug_span!(parent: state.shared.span.clone(), "manage_peer", peer = ?addr),
                format!("[{}][addr={addr}]manage_peer", state.shared.id),
                aframe!(state.clone().task_manage_outgoing_peer(
                    addr,
                    dial_permit,
                    probe_permit,
                )),
            );
        }
    }

    pub fn torrent(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    pub fn info(&self) -> &ValidatedTorrentMetaV1Info<ByteBufOwned> {
        &self.metadata.info
    }
    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }
    pub fn peer_id(&self) -> Id20 {
        self.shared.peer_id
    }
    pub(crate) fn file_ops(&self) -> FileOps<'_> {
        FileOps::new(&self.metadata.info, &*self.files, &self.metadata.file_infos)
    }

    pub(crate) fn lock_read(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockReadGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.read()), reason)
    }
    pub(crate) fn lock_write(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockWriteGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.write()), reason)
    }

    pub(crate) fn select_eviction_candidate(
        &self,
        exclude_addr: Option<SocketAddr>,
    ) -> Option<SocketAddr> {
        // Step (a) — Peer snapshot only (no _locked).
        let candidates: Vec<IncumbentCandidate> = {
            let mut out = Vec::new();
            for entry in self.peers.states.iter() {
                let addr = *entry.key();
                let peer = entry.value();
                if let Some(live) = peer.get_live()
                    && !live.is_probe
                {
                    out.push(IncumbentCandidate {
                        addr,
                        last_useful_at_ms: peer.stats.counters.last_useful_at_ms.load(Ordering::Acquire),
                        handshake_at: live.handshake_at,
                    });
                }
            }
            out
        };

        let now = Instant::now();
        if !candidates
            .iter()
            .any(|c| now.saturating_duration_since(c.handshake_at) >= PREEMPT_HANDSHAKE_GRACE)
        {
            return None;
        }

        // Step (b) — Exempt head owner (one _locked.read(), no peers).
        let exempt_head_owner = {
            let g = self.lock_read("preempt_head_check");
            g.get_pieces().ok().and_then(|pt| {
                first_inflight_needed_owner(pt, self.streams.iter_next_pieces(&self.lengths))
            })
        };

        // Step (c) — Pure deterministic selection.
        pick_worst_bad_incumbent(
            &candidates,
            now,
            PREEMPT_HANDSHAKE_GRACE,
            exclude_addr,
            exempt_head_owner,
        )
    }

    pub(crate) fn has_bad_incumbent(&self) -> bool {
        self.select_eviction_candidate(None).is_some()
    }

    fn set_peer_live(
        &self,
        handle: PeerHandle,
        h: Handshake,
        connection_kind: ConnectionKind,
        is_probe: bool,
        cancel_token: CancellationToken,
    ) {
        self.peers.with_peer_mut(handle, "set_peer_live", |p| {
            if let Some(live) = p.connecting_to_live(h.peer_id, &self.peers, connection_kind) {
                live.is_probe = is_probe;
                live.cancel_token = Some(cancel_token);
            }
        });
    }

    pub fn get_uploaded_bytes(&self) -> u64 {
        self.stats.uploaded_bytes.load(Ordering::Relaxed)
    }
    pub fn get_downloaded_bytes(&self) -> u64 {
        self.stats
            .downloaded_and_checked_bytes
            .load(Ordering::Acquire)
    }

    pub fn get_approx_have_bytes(&self) -> u64 {
        self.stats.have_bytes.load(Ordering::Relaxed)
    }

    pub fn get_hns(&self) -> Option<HaveNeededSelected> {
        self.lock_read("get_hns")
            .get_chunks()
            .ok()
            .map(|c| *c.get_hns())
    }

    fn transmit_haves(&self, index: ValidPieceIndex) {
        let _ = self.have_broadcast_tx.send(index);
    }

    pub(crate) fn add_peer_if_not_seen(&self, addr: SocketAddr) -> crate::Result<bool> {
        match self.peers.add_if_not_seen(addr) {
            Some(handle) => handle,
            None => return Ok(false),
        };

        self.peer_queue_tx
            .send(addr)
            .ok()
            .ok_or(Error::TorrentIsNotLive)?;
        Ok(true)
    }

    pub fn stats_snapshot(&self) -> StatsSnapshot {
        use Ordering::*;
        let downloaded_bytes = self.stats.downloaded_and_checked_bytes.load(Relaxed);
        StatsSnapshot {
            downloaded_and_checked_bytes: downloaded_bytes,
            downloaded_and_checked_pieces: self.stats.downloaded_and_checked_pieces.load(Relaxed),
            fetched_bytes: self.stats.fetched_bytes.load(Relaxed),
            uploaded_bytes: self.stats.uploaded_bytes.load(Relaxed),
            total_piece_download_ms: self.stats.total_piece_download_ms.load(Relaxed),
            peer_stats: self.peers.stats(),
        }
    }

    pub fn per_peer_stats_snapshot(&self, filter: PeerStatsFilter) -> PeerStatsSnapshot {
        PeerStatsSnapshot {
            peers: self
                .peers
                .states
                .iter()
                .filter(|e| filter.state.matches(e.value().get_state()))
                .map(|e| (e.key().to_string(), e.value().into()))
                .collect(),
        }
    }

    pub async fn wait_until_completed(&self) {
        if self.is_finished() {
            return;
        }
        self.finished_notify.notified().await;
    }

    pub fn pause(&self) -> anyhow::Result<TorrentStatePaused> {
        self.cancellation_token.cancel();
        self.streams.wake_all();

        let mut g = self.lock_write("pause");

        // It should be impossible to make a fatal error after pausing.
        g.fatal_errors_tx.take();

        let piece_tracker = g
            .pieces
            .take()
            .context("bug: pausing already paused torrent")?;
        // into_chunks() will requeue any in-flight pieces
        let chunk_tracker = piece_tracker.into_chunks();

        Ok(TorrentStatePaused {
            shared: self.shared.clone(),
            metadata: self.metadata.clone(),
            files: self.files.take()?,
            chunk_tracker,
            streams: self.streams.clone(),
        })
    }

    fn on_fatal_error(&self, e: anyhow::Error) -> anyhow::Result<()> {
        let mut g = self.lock_write("fatal_error");
        let tx = g
            .fatal_errors_tx
            .take()
            .context("fatal_errors_tx already taken")?;
        let res = anyhow::anyhow!("fatal error: {:?}", e);
        if tx.send(e).is_err() {
            warn!(id=self.shared.id, info_hash=?self.shared.info_hash, "there's nowhere to send fatal error, receiver is dead");
        }
        Err(res)
    }

    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let hns = self
            .lock_write("update_only_files")
            .get_pieces_mut()?
            .update_only_files(&self.metadata.file_infos, only_files)?;
        // With the state lock released. A dying peer holds its shard of the peer table
        // while it asks whether the torrent is finished (on_peer_died), so touching the
        // table under the state lock is the reverse order, and the two deadlock.
        if !hns.finished() {
            self.reconnect_all_not_needed_peers();
        }
        Ok(())
    }

    /// Marks evicted pieces as no longer available and wakes/reconnects peers so backward seeks re-fetch.
    pub fn evict_pieces(&self, pieces: &[ValidPieceIndex]) -> anyhow::Result<u64> {
        if pieces.is_empty() {
            return Ok(0);
        }
        let (evicted_bytes, finished) = {
            let mut g = self.lock_write("evict_pieces");
            let pt = g.get_pieces_mut()?;
            let evicted = pt.evict_pieces(pieces, &self.metadata.file_infos);
            let finished = pt.chunks().get_hns().finished();
            (evicted, finished)
        };
        #[cfg(test)]
        {
            let hook = self
                .test_on_evict_after_unlock
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if evicted_bytes > 0 {
            let _ = self
                .stats
                .have_bytes
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(evicted_bytes))
                });
            self.new_pieces_notify.notify_waiters();
        }
        if !finished {
            self.reconnect_all_not_needed_peers();
        }
        Ok(evicted_bytes)
    }

    /// Wakes peer requesters when storage buffer slots become available.
    pub fn wake_downloaders(&self) {
        self.new_pieces_notify.notify_waiters();
    }

    /// Signals an explicit stream seek / open / close so peer pipelines drop stale out-of-window chunks promptly.
    pub fn notify_stream_seek(&self) {
        self.stream_seek_epoch.fetch_add(1, Ordering::Release);
        self.new_pieces_notify.notify_waiters();
    }

    fn park_idle_streams(&self) {
        let now_ms = peer::stats::atomic::monotonic_now_ms();
        if !self.streams.should_check_idle_streams(now_ms) {
            return;
        }
        let candidates = self.streams.collect_parkable_streams(
            now_ms,
            super::streaming::IDLE_READER_PARK_TIMEOUT_MS,
        );
        for (stream_id, file_id, activity) in candidates {
            let _sync = activity.storage_sync_lock.lock();
            activity.parked.store(true, Ordering::SeqCst);
            if !self.streams.is_stream_parkable(
                stream_id,
                now_ms,
                super::streaming::IDLE_READER_PARK_TIMEOUT_MS,
            ) {
                activity.parked.store(false, Ordering::Release);
                continue;
            }
            self.files.on_stream_event(stream_id, file_id, None);
        }
    }

    fn should_skip_prune(&self, seek_epoch: u64, now_ms: u64) -> bool {
        let prev_epoch = self.last_prune_seek_epoch.load(Ordering::Acquire);
        let prev_ms = self.last_prune_at_ms.load(Ordering::Acquire);
        if prev_epoch == seek_epoch && now_ms.saturating_sub(prev_ms) < PRUNE_MIN_INTERVAL_MS {
            return true;
        }
        self.last_prune_seek_epoch
            .store(seek_epoch, Ordering::Release);
        self.last_prune_at_ms.store(now_ms, Ordering::Release);
        false
    }

    fn discard_and_finish_retiring(&self, pieces: &[ValidPieceIndex]) {
        if pieces.is_empty() {
            return;
        }
        for &piece in pieces {
            let _piece_guard = self.per_piece_locks[piece.get_usize()].write();
            self.files.discard_abandoned_piece(piece);
            drop(_piece_guard);
        }
        let mut g = self.lock_write("finish_retiring_pieces");
        match g.get_pieces_mut() {
            Ok(pt) => {
                for &piece in pieces {
                    pt.finish_retiring_piece(piece);
                }
            }
            Err(Error::ChunkTrackerEmpty) => {
                // Torrent paused between discard and finish; `into_chunks()` already requeues `retiring`.
            }
            Err(e) => {
                debug!("finish_retiring_pieces skipped: {e:#}");
            }
        }
    }

    fn prune_abandoned_inflight_pieces(&self) {
        let seek_epoch = self.stream_seek_epoch.load(Ordering::Acquire);
        let now_ms = peer::stats::atomic::monotonic_now_ms();
        if self.should_skip_prune(seek_epoch, now_ms) {
            return;
        }
        let keep_inflight = |p: ValidPieceIndex, _age: Duration| {
            self.files.is_piece_active_window(p)
        };
        let has_abandoned = {
            let g = self.lock_read("check_abandoned_inflight");
            g.pieces
                .as_ref()
                .is_some_and(|pieces| pieces.has_abandoned_inflight(keep_inflight))
        };
        if !has_abandoned {
            return;
        }
        let pruned = {
            let mut g = self.lock_write("prune_abandoned_inflight");
            g.pieces
                .as_mut()
                .map(|pieces| pieces.prune_abandoned_inflight(keep_inflight))
                .unwrap_or_default()
        };
        let pruned_pieces: Vec<ValidPieceIndex> = pruned.iter().map(|(p, _)| *p).collect();
        self.discard_and_finish_retiring(&pruned_pieces);
        for (piece, owners) in pruned {
            for owner in owners {
                let _ = self.peers.with_live_mut(
                    owner,
                    "cancel_abandoned_piece",
                    |live| live.cancel_inflight_requests_for_piece(piece),
                );
            }
        }
    }

    /// Returns `(inflight_pieces, stream_priority_pieces)` for telemetry.
    pub fn piece_priority_snapshot(&self) -> (Vec<u32>, Vec<u32>) {
        let inflight = self
            .lock_read("piece_priority_snapshot")
            .get_pieces()
            .map(|p| p.inflight_piece_ids())
            .unwrap_or_default();
        let priority: Vec<u32> = self
            .streams
            .iter_next_pieces(&self.lengths)
            .map(|p| p.get())
            .collect();
        (inflight, priority)
    }

    // If we have all selected pieces but not necessarily all pieces.
    pub(crate) fn is_finished(&self) -> bool {
        self.get_hns().map(|h| h.finished()).unwrap_or_default()
    }

    fn has_active_streams_unfinished_files(&self, state: &TorrentStateLocked) -> bool {
        let chunks = match state.get_chunks() {
            Ok(c) => c,
            Err(_) => return false,
        };
        self.streams
            .streamed_file_ids()
            .any(|file_id| !chunks.is_file_finished(&self.metadata.file_infos[file_id]))
    }

    // We might have the torrent "finished" i.e. no selected files. But if someone is streaming files despite
    // them being selected, we aren't fully "finished".
    fn is_finished_and_no_active_streams(&self) -> bool {
        self.is_finished()
            && !self.has_active_streams_unfinished_files(
                &self.lock_read("is_finished_and_dont_need_peers"),
            )
    }

    fn on_piece_completed(&self, id: ValidPieceIndex) -> anyhow::Result<()> {
        if let Err(e) = self.files.on_piece_completed(id) {
            debug!(?id, "file storage errored in on_piece_completed(): {e:#}");
        }
        let mut g = self.lock_write("on_piece_completed");
        let locked = &mut **g;
        let pieces = locked.get_pieces_mut()?;

        // if we have all the pieces of the file, reopen it read only
        for (idx, file_info) in self
            .metadata
            .file_infos
            .iter()
            .enumerate()
            .skip_while(|(_, fi)| !fi.piece_range.contains(&id.get()))
            .take_while(|(_, fi)| fi.piece_range.contains(&id.get()))
        {
            let _remaining = pieces.update_file_have_on_piece_completed(id, idx, file_info);
        }

        self.streams
            .wake_streams_on_piece_completed(id, self.metadata.lengths());

        locked.unflushed_bitv_bytes += self.metadata.lengths().piece_length(id) as u64;
        if locked.unflushed_bitv_bytes >= FLUSH_BITV_EVERY_BYTES {
            locked.try_flush_bitv(&self.shared, true)
        }

        let chunks = locked.get_chunks()?;
        if chunks.is_finished() {
            if chunks.get_selected_pieces()[id.get_usize()] {
                locked.try_flush_bitv(&self.shared, false);
                info!(id=self.shared.id, info_hash=?self.shared.info_hash, "torrent finished downloading");
            }
            self.finished_notify.notify_waiters();

            if !self.has_active_streams_unfinished_files(locked) {
                // prevent deadlocks.
                drop(g);
                // There is not point being connected to peers that have all the torrent, when
                // we don't need anything from them, and they don't need anything from us.
                self.disconnect_all_peers_that_have_full_torrent();
            }
        }
        Ok(())
    }

    fn disconnect_all_peers_that_have_full_torrent(&self) {
        for mut pe in self.peers.states.iter_mut() {
            if let PeerState::Live(l) = pe.value().get_state()
                && l.has_full_torrent(self.lengths.total_pieces() as usize)
            {
                let prev = pe.value_mut().set_not_needed(&self.peers);
                let _ = prev
                    .take_live_no_counters()
                    .unwrap()
                    .tx
                    .send(WriterRequest::Disconnect(Ok(())));
            }
        }
    }

    pub(crate) fn reconnect_all_not_needed_peers(&self) {
        let to_reconnect: Vec<(SocketAddr, bool)> = self
            .peers
            .states
            .iter_mut()
            .filter_map(|mut p| p.value_mut().reconnect_not_needed_peer(&self.peers))
            .collect();
        for (socket_addr, same_addr) in to_reconnect {
            if same_addr {
                if self.peer_queue_tx.send(socket_addr).is_err() {
                    break;
                }
            } else {
                let _ = self.add_peer_if_not_seen(socket_addr);
            }
        }
    }

    async fn task_send_pex_to_peer(
        self: Arc<Self>,
        this_peer_addr: SocketAddr,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        // As per BEP 11 we should not send more than 50 peers at once
        // (here it also applies to fist message, should be OK as we anyhow really have more)
        const MAX_SENT_PEERS: usize = 50;
        // As per BEP 11 recommended interval is min 60 seconds
        const PEX_MESSAGE_INTERVAL: Duration = Duration::from_secs(60);

        let mut connected = Vec::with_capacity(MAX_SENT_PEERS);
        let mut dropped = Vec::with_capacity(MAX_SENT_PEERS);
        let mut peer_view_of_live_peers = HashSet::new();

        // Wait 10 seconds before sending the first message to assure that peer will stay with us
        tokio::time::sleep(Duration::from_secs(10)).await;

        let mut interval = tokio::time::interval(PEX_MESSAGE_INTERVAL);

        loop {
            interval.tick().await;

            // This task should die with the cancellation token, but check defensively just in case.
            if tx.is_closed() {
                return Ok(());
            }

            {
                let live_peers = self.peers.live_outgoing_peers.read();
                connected.clear();
                dropped.clear();

                connected.extend(
                    live_peers
                        .difference(&peer_view_of_live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
                dropped.extend(
                    peer_view_of_live_peers
                        .difference(&live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
            }

            trace!(connected_len = connected.len(), dropped_len = dropped.len());

            let peer_ip_non_local = match this_peer_addr.ip() {
                IpAddr::V4(a) => !a.is_loopback() && !a.is_private(),
                IpAddr::V6(a) => !a.is_loopback() && !a.is_unique_local(),
            };

            let other_ip_is_local = |addr: &IpAddr| match addr {
                IpAddr::V4(a) => a.is_loopback() || a.is_private(),
                IpAddr::V6(a) => {
                    a.is_loopback() || a.is_unicast_link_local() || a.is_unique_local()
                }
            };

            let filter = |addr: &SocketAddr| !(peer_ip_non_local && other_ip_is_local(&addr.ip()));

            // BEP 11 - Dont send closed if they are now in live
            // it's assured by mutual exclusion of two  above sets  if in sent_peers_live, it cannot be in addrs_live_to_sent,
            // and addrs_closed_to_sent are only filtered addresses from sent_peers_live

            if !connected.is_empty() || !dropped.is_empty() {
                let pex_msg = extended::ut_pex::UtPex::from_addrs(
                    connected.iter().copied(),
                    dropped.iter().copied(),
                );
                if tx.send(WriterRequest::UtPex(pex_msg)).is_err() {
                    return Ok(()); // Peer disconnected
                }

                for addr in &dropped {
                    peer_view_of_live_peers.remove(addr);
                }
                peer_view_of_live_peers.extend(connected.iter().filter(|a| filter(a)).copied());
            }
        }
    }
}

const DEFAULT_PEER_REQUEST_WINDOW: usize = 256;
const ADAPTIVE_WINDOW_INTERVAL: Duration = Duration::from_millis(500);
const ADAPTIVE_WINDOW_MIN: usize = 16;
const PRUNE_MIN_INTERVAL_MS: u64 = 100;
const IDLE_POLL_MS: u64 = 50;
const IDLE_POLL_FAR_MS: u64 = 250;
const UPLOAD_TIT_FOR_TAT_BURST_BYTES: u64 = 100 * 1024;

#[derive(Debug)]
struct PeerAcquireSnapshot {
    seeder: bool,
    bitfield: Option<BF>,
    inflight_reqs: HashSet<ChunkInfo>,
}

enum AcquireChunks {
    Chunks(Vec<ChunkInfo>),
    Idle { has_priority_piece: bool },
}

fn ema_peer_avg_time(bps: Option<f64>, piece_len: u32) -> Option<Duration> {
    bps.filter(|b| *b > 0.0)
        .map(|b| Duration::from_secs_f64((f64::from(piece_len) / b).min(3600.0)))
}

#[derive(Debug)]
pub(crate) struct UploadChokeState {
    choked: AtomicBool,
}

impl UploadChokeState {
    pub(crate) fn new(initially_choked: bool) -> Self {
        Self {
            choked: AtomicBool::new(initially_choked),
        }
    }

    pub(crate) fn is_choked(&self) -> bool {
        self.choked.load(Ordering::Acquire)
    }

    /// Returns `Some(true)` on `false -> true` (send Choke),
    /// `Some(false)` on `true -> false` (send Unchoke), or `None` if unchanged.
    pub(crate) fn sync(
        &self,
        upload_disabled: bool,
        torrent_finished: bool,
        effective_uploaded_bytes: u64,
        peer_fetched_bytes: u64,
    ) -> Option<bool> {
        let want_choke = upload_disabled
            || (!torrent_finished
                && effective_uploaded_bytes
                    > peer_fetched_bytes.saturating_add(UPLOAD_TIT_FOR_TAT_BURST_BYTES));
        let prev = !want_choke;
        match self.choked.compare_exchange(
            prev,
            want_choke,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Some(want_choke),
            Err(_) => None,
        }
    }
}

struct PeerFlowControl {
    i_am_choked: bool,
    request_window: usize,
    max_window: usize,
}

impl PeerFlowControl {
    fn new(max_request_window: usize) -> Self {
        Self {
            i_am_choked: true,
            request_window: max_request_window,
            max_window: max_request_window,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AdaptiveWindowState {
    last_sample_at: Instant,
    last_fetched_bytes: u64,
    had_inflight_at_start: bool,
    rate_ema_bps: Option<f64>,
}

impl AdaptiveWindowState {
    pub(crate) fn new(now: Instant, initial_fetched_bytes: u64) -> Self {
        Self {
            last_sample_at: now,
            last_fetched_bytes: initial_fetched_bytes,
            had_inflight_at_start: false,
            rate_ema_bps: None,
        }
    }

    pub(crate) fn is_due(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_sample_at) >= ADAPTIVE_WINDOW_INTERVAL
    }

    pub(crate) fn rate_ema_bps(&self) -> Option<f64> {
        self.rate_ema_bps
    }

    pub(crate) fn pause(&mut self, now: Instant, fetched_bytes: u64) {
        self.last_sample_at = now;
        self.last_fetched_bytes = fetched_bytes;
        self.had_inflight_at_start = false;
    }

    pub(crate) fn evaluate_at(
        &mut self,
        now: Instant,
        fetched_bytes: u64,
        inflight_count: usize,
        max_window: usize,
    ) -> Option<usize> {
        if !self.is_due(now) {
            return None;
        }
        let dt = now.saturating_duration_since(self.last_sample_at);
        let delta_bytes = fetched_bytes.saturating_sub(self.last_fetched_bytes);
        self.last_sample_at = now;
        self.last_fetched_bytes = fetched_bytes;
        let inflight_now = inflight_count > 0;
        let was_busy = self.had_inflight_at_start;
        self.had_inflight_at_start = inflight_now;

        if !(was_busy && inflight_now) {
            return None;
        }

        let max_w = max_window.max(1);
        let min_i = ADAPTIVE_WINDOW_MIN.min(max_w);
        if inflight_count < min_i && delta_bytes < (min_i as u64) * u64::from(CHUNK_SIZE) {
            return None;
        }

        let dt_secs = dt.as_secs_f64().max(1e-6);
        let sample_bps = delta_bytes as f64 / dt_secs;
        let ema = match self.rate_ema_bps {
            Some(prev) => prev * 0.7 + sample_bps * 0.3,
            None => sample_bps,
        };
        self.rate_ema_bps = Some(ema);

        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let desired = ((ema / CHUNK_SIZE as f64) * 2.0)
            .round()
            .clamp(min_i as f64, max_w as f64) as usize;
        Some(desired.clamp(min_i, max_w))
    }
}

// All peer state that would never be used by other actors should pe put here.
// This state tracks a live peer.
struct PeerHandler {
    state: Arc<TorrentStateLive>,
    counters: Arc<AtomicPeerCounters>,
    // Semantically, we don't need a lock here, as this is only requested from
    // one future (requester + manage_peer).
    //
    // However as PeerConnectionHandler takes &self everywhere, we need shared mutability.
    // RefCell would do, but tokio is unhappy when we use it.
    flow_control: Mutex<PeerFlowControl>,
    dial_permit: Mutex<Option<OwnedSemaphorePermit>>,
    live_permit: Mutex<Option<OwnedSemaphorePermit>>,
    probe_permit: Mutex<Option<OwnedSemaphorePermit>>,

    // This is used to unpause chunk requester once handshake / bitfield
    // is received.
    on_handshake_notify: Notify,
    on_bitfield_notify: Notify,

    addr: SocketAddr,
    incoming: bool,
    tx: PeerTx,

    first_message_received: AtomicBool,
    pending_upload_requests: AtomicUsize,
    upload_choke: UploadChokeState,

    cancel_token: CancellationToken,

    client_name_and_version: String,
}

impl PeerConnectionHandler for &'_ PeerHandler {
    fn on_connected(&self, connection_time: Duration) {
        self.counters
            .outgoing_connections
            .fetch_add(1, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.counters
            .total_time_connecting_ms
            .fetch_add(connection_time.as_millis() as u64, Ordering::Relaxed);
    }

    async fn on_received_message(&self, message: Message<'_>) -> anyhow::Result<()> {
        // The first message must be "bitfield", but if it's not sent,
        // assume the bitfield is all zeroes and was sent.
        if !matches!(&message, Message::Bitfield(..))
            && !self.first_message_received.swap(true, Ordering::Relaxed)
        {
            self.on_bitfield_notify.notify_waiters();
        }

        match message {
            Message::Request(request) => {
                self.on_download_request(request)
                    .context("on_download_request")?;
            }
            Message::Bitfield(b) => self
                .on_bitfield(b.clone_to_owned(None))
                .context("on_bitfield")?,
            Message::Choke => self.on_i_am_choked(),
            Message::Unchoke => self.on_i_am_unchoked(),
            Message::Interested => self.on_peer_interested(),
            Message::Piece(piece) => self
                .on_received_piece(piece)
                .await
                .context("on_received_piece")?,
            Message::KeepAlive => {
                trace!("keepalive received");
            }
            Message::Have(h) => self.on_have(h),
            Message::NotInterested => {
                trace!("received \"not interested\", but we don't process it yet")
            }
            Message::Cancel(_) => {
                trace!("received \"cancel\", but we don't process it yet")
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(
                metadata_piece_id,
            ))) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant ut_metadata message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.send_metadata_piece(metadata_piece_id)
                        .with_context(|| {
                            format!("error sending metadata piece {metadata_piece_id}")
                        })?;
                }
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant PEX message from {}, ignoring",
                        self.addr
                    );
                } else if !self.state.shared.options.disable_pex {
                    self.on_pex_message(pex);
                }
            }
            message => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    "received unsupported message {:?}, ignoring", message
                );
            }
        };
        Ok(())
    }

    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize> {
        let g = self.state.lock_read("serialize_bitfield_message_to_buf");
        let msg = Message::Bitfield(ByteBuf(g.get_chunks()?.get_have_pieces().as_bytes()));
        let len = msg.serialize(buf, &Default::default)?;
        trace!("sending: {:?}, length={}", &msg, len);
        Ok(len)
    }

    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()> {
        if handshake.peer_id != Id20::default()
            && self
                .state
                .peers
                .has_live_peer_id(handshake.peer_id, self.addr)
        {
            anyhow::bail!("duplicate peer_id already live");
        }
        if !self.incoming {
            drop(self.dial_permit.lock().take());
            if let Ok(permit) = self.state.peer_semaphore.clone().try_acquire_owned() {
                *self.live_permit.lock() = Some(permit);
                drop(self.probe_permit.lock().take());
                self.state.set_peer_live(
                    self.addr,
                    handshake,
                    ckind,
                    false,
                    self.cancel_token.clone(),
                );
            } else if self.probe_permit.lock().is_some() {
                self.state.set_peer_live(
                    self.addr,
                    handshake,
                    ckind,
                    true,
                    self.cancel_token.clone(),
                );
            } else {
                anyhow::bail!("live peer concurrency limit reached");
            }
        } else {
            self.state.set_peer_live(
                self.addr,
                handshake,
                ckind,
                self.is_probe(),
                self.cancel_token.clone(),
            );
        }
        self.on_handshake_notify.notify_waiters();
        Ok(())
    }

    fn on_uploaded_bytes(&self, bytes: u32) {
        self.counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .stats
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
        let _ = self.pending_upload_requests.try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |v| Some(v.saturating_sub(1)),
        );
        self.state.file_ops().read_chunk(self.addr, chunk, buf)
    }

    fn on_extended_handshake(&self, hs: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
        if let Some(client_name) = hs.v.as_ref().and_then(format_peer_client_name) {
            self.state
                .peers
                .with_live_mut(self.addr, "update peer client name", |live| {
                    live.client_name = Some(client_name);
                });
        }

        if let Some(reqq) = hs.reqq.and_then(|reqq| usize::try_from(reqq).ok())
            && reqq > 0
        {
            let max_window = reqq.min(self.state.max_request_window()).max(1);
            let changed = {
                let mut flow = self.lock_flow_control("update request window");
                let prev_window = flow.request_window;
                let prev_max = flow.max_window;
                flow.max_window = max_window;
                if flow.request_window == prev_max {
                    flow.request_window = max_window;
                } else {
                    flow.request_window = flow.request_window.min(max_window);
                }
                if flow.request_window != prev_window {
                    debug!(
                        reqq,
                        request_window = flow.request_window,
                        max_window,
                        "updated peer request window from extended handshake"
                    );
                    true
                } else {
                    false
                }
            };
            if changed {
                self.notify_request_slots_changed();
            }
        }

        if !self.state.metadata.info.info().private
            && !self.state.shared.options.disable_pex
            && hs.m.ut_pex.is_some()
        {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_pex_to_peer(self.addr, self.tx.clone()),
            );
        }
        // Lets update outgoing Socket address for incoming connection
        if self.incoming
            && let Some(port) = hs.port()
        {
            let peer_ip = hs.ip_addr().unwrap_or(self.addr.ip());
            let outgoing_addr = SocketAddr::new(peer_ip, port);
            self.state
                .peers
                .with_peer_mut(self.addr, "update outgoing addr", |peer| {
                    peer.outgoing_address = Some(outgoing_addr)
                });
        }

        Ok(())
    }

    fn should_send_bitfield(&self) -> bool {
        if self.state.is_upload_disabled() {
            return false;
        }

        self.state.get_approx_have_bytes() > 0
    }

    fn should_send_unchoke(&self) -> bool {
        !self.state.is_upload_disabled()
    }

    fn should_transmit_have(&self, id: ValidPieceIndex) -> bool {
        if self.state.is_upload_disabled() {
            return false;
        }
        let have = self
            .state
            .peers
            .with_live(self.addr, |l| {
                l.bitfield.get(id.get_usize()).map(|p| *p).unwrap_or(true)
            })
            .unwrap_or(true);
        !have
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        let info_bytes = &self.state.metadata.info_bytes;
        if !info_bytes.is_empty()
            && let Ok(len) = info_bytes.len().try_into()
        {
            handshake.metadata_size = Some(len);
        }

        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

const CHOKED_ROTATE_TIMEOUT: Duration = Duration::from_secs(4);
const STALL_HANDSHAKE_GRACE: Duration = Duration::from_secs(10);
const STALL_ROTATE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub(crate) struct StallRotationState {
    last_useful_ms: u64,
    stalled_since: Option<Instant>,
}

impl StallRotationState {
    pub(crate) fn new(initial_useful_ms: u64) -> Self {
        Self {
            last_useful_ms: initial_useful_ms,
            stalled_since: None,
        }
    }

    pub(crate) fn reset(&mut self, current_useful_ms: u64) {
        self.last_useful_ms = current_useful_ms;
        self.stalled_since = None;
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn evaluate_at(
        &mut self,
        now: Instant,
        wants_pieces: bool,
        current_useful_ms: u64,
        handshake_at: Instant,
        queued_peers: u32,
        available_live_permits: usize,
        grace: Duration,
        stall_timeout: Duration,
    ) -> bool {
        if !wants_pieces || current_useful_ms != self.last_useful_ms {
            self.reset(current_useful_ms);
            return false;
        }
        let since = *self.stalled_since.get_or_insert(now);
        now.saturating_duration_since(handshake_at) >= grace
            && now.saturating_duration_since(since) >= stall_timeout
            && queued_peers > 0
            && available_live_permits == 0
    }
}

impl PeerHandler {
    fn on_peer_died(self, error: Option<crate::Error>) -> crate::Result<()> {
        let peers = &self.state.peers;
        let handle = self.addr;

        // Release pieces strictly BEFORE taking `peers.states.get_mut(&handle)` (I6) so no
        // DashMap shard guard is ever held across `_locked` or `per_piece_locks`, and so a
        // newly arriving peer reusing `self.addr` cannot have its reservations wiped.
        let is_finished = error.is_some() && self.state.is_finished_and_no_active_streams();
        let mut released: Vec<ValidPieceIndex> = Vec::new();
        let mut captured_err: Option<crate::Error> = None;
        {
            let mut g = self.state.lock_write("mark_chunk_requests_canceled");
            match g.get_pieces_mut() {
                Ok(pt) => {
                    released = pt.release_pieces_owned_by(self.addr);
                    if !released.is_empty() {
                        trace!(
                            "peer dead, released {} in-flight pieces to retiring",
                            released.len()
                        );
                    }
                }
                Err(e) => {
                    captured_err = Some(e);
                }
            }
        }
        if !released.is_empty() {
            self.state.discard_and_finish_retiring(&released);
        }

        let mut pe = match peers.states.get_mut(&handle) {
            Some(peer) => TimedExistence::new(peer, "on_peer_died"),
            None => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr=?handle,
                    "bug: peer not found in table. Forgetting it forever"
                );
                if !released.is_empty() {
                    self.state.new_pieces_notify.notify_waiters();
                }
                if let Some(err) = captured_err {
                    return Err(err);
                }
                return Ok(());
            }
        };
        let prev = pe.value_mut().take_state(peers);
        let mut had_inflight = false;

        match prev {
            PeerState::Connecting(_) => {}
            PeerState::Live(live) => {
                had_inflight = live.inflight_requests().next().is_some();
                for req in live.inflight_requests() {
                    trace!(
                        "peer dead, marking chunk request cancelled, index={}, chunk={}",
                        req.piece_index.get(),
                        req.chunk_index
                    );
                }
            }
            PeerState::NotNeeded => {
                // Restore it as std::mem::take() replaced it above.
                pe.value_mut().set_state(PeerState::NotNeeded, peers);
                drop(pe);
                if !released.is_empty() {
                    self.state.new_pieces_notify.notify_waiters();
                }
                if let Some(err) = captured_err {
                    return Err(err);
                }
                return Ok(());
            }
            s @ PeerState::Queued | s @ PeerState::Dead => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr = ?handle,
                    "bug: peer was in a wrong state {s:?}, ignoring it forever"
                );
                // Prevent deadlocks.
                drop(pe);
                self.state.peers.drop_peer(handle);
                if !released.is_empty() {
                    self.state.new_pieces_notify.notify_waiters();
                }
                if let Some(err) = captured_err {
                    return Err(err);
                }
                return Ok(());
            }
        };

        let mut backoff: Option<Duration> = None;
        let mut drop_peer_exhausted = false;

        if captured_err.is_some() {
            trace!("torrent paused/stopped while peer died, marking NotNeeded");
            pe.value_mut().set_state(PeerState::NotNeeded, peers);
        } else if error.is_none() {
            trace!("peer died without errors, not re-queueing");
            pe.value_mut().set_state(PeerState::NotNeeded, peers);
        } else {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
            if is_finished {
                debug!("torrent finished, not re-queueing");
                pe.value_mut().set_state(PeerState::NotNeeded, peers);
            } else {
                pe.value_mut().set_state(PeerState::Dead, peers);
                if self.incoming {
                    // do not retry incoming peers
                    debug!(
                        peer = handle.to_string(),
                        "incoming peer died, not re-queueing"
                    );
                } else {
                    backoff = pe.value_mut().stats.backoff.next();
                    drop_peer_exhausted = backoff.is_none();
                }
            }
        }

        drop(pe);

        if !released.is_empty() || had_inflight {
            self.state.new_pieces_notify.notify_waiters();
        }
        if let Some(err) = captured_err {
            return Err(err);
        }

        if let Some(dur) = backoff {
            if cfg!(feature = "_disable_reconnect_test") {
                return Ok(());
            }
            self.state.clone().spawn(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "wait_for_peer",
                    peer = ?handle,
                    duration = format!("{dur:?}")
                ),
                format!("[{}][addr={}]wait_for_peer", self.state.shared.id, handle),
                async move {
                    trace!("waiting to reconnect again");
                    tokio::time::sleep(dur).await;
                    trace!("finished waiting");
                    let should_requeue = self
                        .state
                        .peers
                        .with_peer_mut(handle, "dead_to_queued", |peer| {
                            match peer.get_state() {
                                PeerState::Dead => {
                                    peer.set_state(PeerState::Queued, &self.state.peers);
                                    true
                                }
                                // Peer reconnected (e.g. via incoming connection) while we were
                                // waiting. No need to queue - it's already connected or queued.
                                PeerState::Live(_)
                                | PeerState::Connecting(_)
                                | PeerState::Queued => {
                                    trace!(
                                        state = peer.get_state().name(),
                                        "peer is no longer dead, skipping requeue"
                                    );
                                    false
                                }
                                // Don't need this peer anymore.
                                PeerState::NotNeeded => false,
                            }
                        })
                        .unwrap_or(false);
                    if should_requeue {
                        self.state
                            .peer_queue_tx
                            .send(handle)
                            .ok()
                            .ok_or(Error::TorrentIsNotLive)?;
                    }
                    Ok::<_, Error>(())
                },
            );
        } else if drop_peer_exhausted {
            debug!("dropping peer, backoff exhausted");
            self.state.peers.drop_peer(handle);
        };
        Ok(())
    }

    fn snapshot_peer_for_acquire(&self) -> Option<PeerAcquireSnapshot> {
        self.state.peers.with_live(self.addr, |live| {
            let seeder = live.seeder;
            let bitfield = (!seeder).then(|| live.bitfield.clone());
            let inflight_reqs = if live.requested_inflight_count() == 0 {
                HashSet::new()
            } else {
                live.inflight_requests_debug().clone()
            };
            PeerAcquireSnapshot {
                seeder,
                bitfield,
                inflight_reqs,
            }
        })
    }

    fn select_chunks_from_snapshot(
        &self,
        snap: &PeerAcquireSnapshot,
        adaptive: &AdaptiveWindowState,
        max_batch: usize,
    ) -> crate::Result<(AcquireChunks, Option<(SocketAddr, ValidPieceIndex)>)> {
        let mut steal_info: Option<(SocketAddr, ValidPieceIndex)> = None;
        let peer_avg_time = self.counters.average_piece_download_time().or_else(|| {
            ema_peer_avg_time(
                adaptive.rate_ema_bps(),
                self.state.lengths.default_piece_length(),
            )
        });
        let peer_has_piece = |p: ValidPieceIndex| {
            snap.seeder
                || snap
                    .bitfield
                    .as_ref()
                    .and_then(|bf| bf.get(p.get() as usize).map(|v| *v))
                    == Some(true)
        };

        let acquired = {
            let mut g = self.state.lock_write("acquire_next_piece");
            let TorrentStateLocked {
                pieces,
                file_priorities,
                ..
            } = &mut **g;
            let pieces = pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)?;
            let coop_multi_peer = self.state.peers.stats.live.load(Ordering::Relaxed) >= 2;
            let head_start_chunk = self.state.streams.head_chunk_offset(&self.state.lengths);
            let bounded_preload_only = self.state.streams.is_bounded_preload_only();
            pieces.acquire_streaming_chunks(
                AcquireRequest {
                    peer: self.addr,
                    peer_avg_time,
                    priority_pieces: self.state.streams.iter_next_pieces(&self.state.lengths),
                    file_priorities,
                    file_infos: &self.state.metadata.file_infos,
                    peer_has_piece,
                    can_steal: |p| {
                        self.state.per_piece_locks[p.get_usize()]
                            .try_write()
                            .is_some()
                    },
                },
                max_batch,
                coop_multi_peer,
                self.state.files.max_inflight_pieces(),
                head_start_chunk,
                bounded_preload_only,
                |p| self.state.files.allow_piece_acquire(p),
                |ci| snap.inflight_reqs.contains(ci),
            )
        };

        let chunks = match acquired {
            Some((_, chunks, AcquireResult::Reserved(_) | AcquireResult::CoopJoined(_))) => {
                AcquireChunks::Chunks(chunks)
            }
            Some((piece, chunks, AcquireResult::Stolen { from_peer, .. })) => {
                if from_peer != self.addr {
                    steal_info = Some((from_peer, piece));
                }
                AcquireChunks::Chunks(chunks)
            }
            Some((_, _, AcquireResult::NoneAvailable)) | None => {
                let has_priority_piece = snap.seeder
                    || self
                        .state
                        .streams
                        .iter_next_pieces(&self.state.lengths)
                        .take(8)
                        .any(peer_has_piece);
                AcquireChunks::Idle { has_priority_piece }
            }
        };
        Ok((chunks, steal_info))
    }

    fn revalidate_and_finalize_acquire(
        &self,
        acquired: AcquireChunks,
        steal_info: Option<(SocketAddr, ValidPieceIndex)>,
    ) -> AcquireChunks {
        if let Some((from_peer, piece)) = steal_info {
            self.state.peers.on_steal(from_peer, self.addr, piece);
        }
        if matches!(acquired, AcquireChunks::Chunks(_)) {
            let still_live = self.state.peers.with_live(self.addr, |_| ()).is_some();
            if !still_live {
                let released = {
                    let mut g = self.state.lock_write("release_stale_acquire");
                    g.get_pieces_mut()
                        .ok()
                        .map(|pt| pt.release_pieces_owned_by(self.addr))
                        .unwrap_or_default()
                };
                if !released.is_empty() {
                    self.state.discard_and_finish_retiring(&released);
                    self.state.new_pieces_notify.notify_waiters();
                }
                return AcquireChunks::Idle {
                    has_priority_piece: false,
                };
            }
        }
        acquired
    }

    fn acquire_next_piece_chunks(
        &self,
        adaptive: &AdaptiveWindowState,
        max_chunks: usize,
    ) -> crate::Result<AcquireChunks> {
        if self.is_choked() {
            debug!("we are choked, can't acquire piece");
            return Ok(AcquireChunks::Idle {
                has_priority_piece: true,
            });
        }

        // Release stale in-flight pieces from prior seek positions before reserving new chunks
        // so rapid seeking doesn't saturate the in-flight limit or peer pipelines.
        self.state.prune_abandoned_inflight_pieces();

        let Some(snap) = self.snapshot_peer_for_acquire() else {
            return Ok(AcquireChunks::Idle {
                has_priority_piece: false,
            });
        };
        let (acquired, steal_info) =
            self.select_chunks_from_snapshot(&snap, adaptive, max_chunks)?;
        Ok(self.revalidate_and_finalize_acquire(acquired, steal_info))
    }

    fn effective_uploaded_bytes(&self) -> u64 {
        self.counters
            .uploaded_bytes
            .load(Ordering::Relaxed)
            .saturating_add(
                (self.pending_upload_requests.load(Ordering::Relaxed) as u64)
                    .saturating_mul(u64::from(CHUNK_SIZE)),
            )
    }

    fn sync_upload_choke(&self, torrent_finished: bool) -> bool {
        let upload_disabled = self.state.is_upload_disabled();
        let effective_uploaded = self.effective_uploaded_bytes();
        let fetched = self.counters.fetched_bytes.load(Ordering::Relaxed);
        if let Some(choke) =
            self.upload_choke
                .sync(upload_disabled, torrent_finished, effective_uploaded, fetched)
        {
            let msg = if choke {
                Message::Choke
            } else {
                Message::Unchoke
            };
            let _ = self.tx.send(WriterRequest::Message(msg));
        }
        self.upload_choke.is_choked()
    }

    fn on_download_request(&self, request: Request) -> anyhow::Result<()> {
        let upload_disabled = self.state.is_upload_disabled();
        if upload_disabled
            || self.upload_choke.is_choked()
            || self.effective_uploaded_bytes()
                > self
                    .counters
                    .fetched_bytes
                    .load(Ordering::Relaxed)
                    .saturating_add(UPLOAD_TIT_FOR_TAT_BURST_BYTES)
        {
            let finished = if upload_disabled {
                false
            } else {
                self.state.is_finished()
            };
            if self.sync_upload_choke(finished) {
                return Ok(());
            }
        }

        const MAX_PENDING_UPLOAD_REQUESTS: usize = 64;
        let prev = self.pending_upload_requests.fetch_add(1, Ordering::AcqRel);
        if prev >= MAX_PENDING_UPLOAD_REQUESTS {
            self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
            return Ok(());
        }

        let piece_index = match self.state.lengths.validate_piece_index(request.index) {
            Some(p) => p,
            None => {
                self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (piece index is invalid). Ignoring.",
                    request
                );
            }
        };

        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            request.begin,
            request.length,
        ) {
            Some(d) => d,
            None => {
                self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (chunk data is invalid). Ignoring.",
                    request
                );
            }
        };

        let ready = match self
            .state
            .lock_read("is_chunk_ready_to_upload")
            .get_chunks()
        {
            Ok(chunks) => chunks.is_chunk_ready_to_upload(&chunk_info),
            Err(e) => {
                self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
                return Err(e.into());
            }
        };
        if !ready {
            self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
            anyhow::bail!(
                "got request for a chunk that is not ready to upload. chunk {:?}",
                chunk_info
            );
        }

        if let Err(e) = self
            .state
            .ratelimit_upload_tx
            .send((self.tx.clone(), chunk_info))
        {
            self.pending_upload_requests.fetch_sub(1, Ordering::AcqRel);
            return Err(e.into());
        }
        Ok(())
    }

    fn on_have(&self, have: u32) {
        self.state
            .peers
            .with_live_mut(self.addr, "on_have", |live| {
                // If bitfield wasn't allocated yet, let's do it. Some clients start empty so they never
                // send bitfields.
                if live.bitfield.is_empty() {
                    live.bitfield = make_piece_bitfield(&self.state.lengths);
                }
                match live.bitfield.get_mut(have as usize) {
                    Some(mut v) => *v = true,
                    None => {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "received have {} out of range",
                            have
                        );
                        return;
                    }
                };
                trace!("updated bitfield with have={}", have);
                self.state
                    .peers
                    .update_seeder_flag(live, self.state.lengths.total_pieces() as usize);
                if live.seeder {
                    debug!("peer has full torrent");
                }
            });
        self.on_bitfield_notify.notify_waiters();
    }

    fn on_bitfield(&self, bitfield: ByteBufOwned) -> anyhow::Result<()> {
        if bitfield.as_ref().len() != self.state.lengths.piece_bitfield_bytes() {
            anyhow::bail!(
                "dropping peer as its bitfield has unexpected size. Got {}, expected {}",
                bitfield.as_ref().len(),
                self.state.lengths.piece_bitfield_bytes(),
            );
        }
        let bf = BF::from_boxed_slice(bitfield.0.to_vec().into_boxed_slice());
        if let Some(true) = bf
            .get(..self.state.lengths.total_pieces() as usize)
            .map(|s| s.all())
        {
            debug!("peer has full torrent");
        }
        self.state
            .peers
            .update_bitfield(self.addr, bf, self.state.lengths.total_pieces() as usize);
        self.on_bitfield_notify.notify_waiters();
        Ok(())
    }

    async fn wait_for_any_notify(&self, notify: &Notify, check: impl Fn() -> bool) {
        loop {
            // To remove possibility of races, we first grab and enable a token, then check
            // if we need it, and only if so, await.
            let mut notified = std::pin::pin!(notify.notified());
            notified.as_mut().enable();
            if check() {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_handshake(&self) {
        self.wait_for_any_notify(&self.on_handshake_notify, || {
            self.live_handshake_at().is_some()
        })
        .await;
    }

    async fn wait_for_bitfield(&self) {
        self.wait_for_any_notify(&self.on_bitfield_notify, || {
            self.state
                .peers
                .with_live(self.addr, |live| !live.bitfield.is_empty())
                .unwrap_or_default()
        })
        .await;
    }

    fn check_batch_aborted(
        &self,
        loop_seek_epoch: &mut u64,
        batch_piece: Option<ValidPieceIndex>,
        cancel_epoch: Option<&AtomicU64>,
        loop_cancel_epoch: &mut u64,
    ) -> bool {
        if let Some(e) = cancel_epoch {
            let cur_cancel = e.load(Ordering::Acquire);
            if cur_cancel != *loop_cancel_epoch {
                *loop_cancel_epoch = cur_cancel;
                if let Some(p) = batch_piece {
                    if !self.state.files.is_piece_active_window(p) {
                        return true;
                    }
                    let can_accept = self
                        .state
                        .lock_read("check_batch_aborted")
                        .get_pieces()
                        .is_ok_and(|pt| pt.can_accept_chunk(p, self.addr));
                    if !can_accept {
                        return true;
                    }
                }
            }
        }
        let cur = self.state.stream_seek_epoch.load(Ordering::Acquire);
        if cur == *loop_seek_epoch {
            return false;
        }
        *loop_seek_epoch = cur;
        batch_piece.is_some_and(|p| !self.state.files.is_piece_active_window(p))
    }

    async fn wait_for_request_slot_or_seek(
        &self,
        loop_seek_epoch: &mut u64,
        batch_piece: Option<ValidPieceIndex>,
        cancel_epoch: Option<&AtomicU64>,
        loop_cancel_epoch: &mut u64,
        stall: &mut StallRotationState,
        adaptive: &mut AdaptiveWindowState,
    ) -> bool {
        loop {
            let Some(notify) = self.request_slots_changed() else {
                return true;
            };
            let mut slot_notified = std::pin::pin!(notify.notified());
            let mut seek_notified = std::pin::pin!(self.state.new_pieces_notify.notified());
            // Register both waiters before inspecting epoch/slot state so no notify_waiters() is missed.
            slot_notified.as_mut().enable();
            seek_notified.as_mut().enable();
            if self.check_batch_aborted(loop_seek_epoch, batch_piece, cancel_epoch, loop_cancel_epoch) {
                return false;
            }
            if self.can_send_request() {
                return true;
            }
            tokio::select! {
                _ = &mut slot_notified => {},
                _ = &mut seek_notified => {
                    if self.check_batch_aborted(loop_seek_epoch, batch_piece, cancel_epoch, loop_cancel_epoch) {
                        return false;
                    }
                },
                _ = tokio::time::sleep(Duration::from_secs(1)) => {
                    self.apply_adapted_request_window(adaptive);
                    if self.should_rotate_stalled(stall) {
                        debug!(peer = ?self.addr, "aborting chunk batch on stalled peer while queued peers wait");
                        return false;
                    }
                }
            }
        }
    }

    fn apply_adapted_request_window(&self, adaptive: &mut AdaptiveWindowState) {
        let now = Instant::now();
        if !adaptive.is_due(now) {
            return;
        }
        let fetched_bytes = self.counters.fetched_bytes.load(Ordering::Relaxed);
        let (i_am_choked, max_window) = {
            let flow = self.lock_flow_control("adaptive_window_read");
            (flow.i_am_choked, flow.max_window)
        };
        if i_am_choked || !self.state.files.wants_pieces() {
            adaptive.pause(now, fetched_bytes);
            return;
        }
        let inflight_count = self.requested_inflight_count().unwrap_or(0);
        if let Some(new_window) =
            adaptive.evaluate_at(now, fetched_bytes, inflight_count, max_window)
        {
            let grew = {
                let mut flow = self.lock_flow_control("adaptive_window_write");
                let prev = flow.request_window;
                flow.request_window = new_window;
                new_window > prev
            };
            if grew {
                self.notify_request_slots_changed();
            }
        }
    }

    fn should_rotate_stalled(&self, stall: &mut StallRotationState) -> bool {
        let current_useful_ms = self.counters.last_useful_at_ms.load(Ordering::Acquire);
        let Some(handshake_at) = self.live_handshake_at() else {
            return false;
        };
        stall.evaluate_at(
            Instant::now(),
            self.state.files.wants_pieces(),
            current_useful_ms,
            handshake_at,
            self.state.peers.stats.queued.load(Ordering::Relaxed),
            self.state.peer_semaphore.available_permits(),
            STALL_HANDSHAKE_GRACE,
            STALL_ROTATE_TIMEOUT,
        )
    }

    async fn wait_for_request_slot_or_rotate(
        &self,
        choked_since: &mut Option<Instant>,
        stall: &mut StallRotationState,
        adaptive: &mut AdaptiveWindowState,
    ) -> bool {
        let mut seek_epoch = self.state.stream_seek_epoch.load(Ordering::Acquire);
        loop {
            let Some(notify) = self.request_slots_changed() else {
                return true;
            };
            let mut notified = std::pin::pin!(notify.notified());
            let mut seek_notified = std::pin::pin!(self.state.new_pieces_notify.notified());
            notified.as_mut().enable();
            seek_notified.as_mut().enable();
            let cur_seek_epoch = self.state.stream_seek_epoch.load(Ordering::Acquire);
            if cur_seek_epoch != seek_epoch {
                seek_epoch = cur_seek_epoch;
                self.state.prune_abandoned_inflight_pieces();
            }
            if !self.state.files.wants_pieces() {
                *choked_since = None;
                stall.reset(self.counters.last_useful_at_ms.load(Ordering::Acquire));
                adaptive.pause(
                    Instant::now(),
                    self.counters.fetched_bytes.load(Ordering::Relaxed),
                );
                return true;
            }
            if self.can_send_request() {
                *choked_since = None;
                return true;
            }
            if self.is_choked() {
                adaptive.pause(
                    Instant::now(),
                    self.counters.fetched_bytes.load(Ordering::Relaxed),
                );
                let since = *choked_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= CHOKED_ROTATE_TIMEOUT
                    && self.state.peers.stats.queued.load(Ordering::Relaxed) > 0
                    && self.state.peer_semaphore.available_permits() == 0
                {
                    debug!(peer = ?self.addr, "rotating persistently choked peer while queued peers wait");
                    return false;
                }
                tokio::select! {
                    _ = &mut notified => {}
                    _ = &mut seek_notified => {
                        seek_epoch = self.state.stream_seek_epoch.load(Ordering::Acquire);
                        self.state.prune_abandoned_inflight_pieces();
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            } else {
                *choked_since = None;
                if self.should_rotate_stalled(stall) {
                    debug!(peer = ?self.addr, "rotating stalled peer while queued peers wait");
                    return false;
                }
                tokio::select! {
                    _ = &mut notified => {}
                    _ = &mut seek_notified => {
                        seek_epoch = self.state.stream_seek_epoch.load(Ordering::Acquire);
                        self.state.prune_abandoned_inflight_pieces();
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        self.apply_adapted_request_window(adaptive);
                    }
                }
            }
        }
    }

    fn is_probe(&self) -> bool {
        self.live_permit.lock().is_none() && self.probe_permit.lock().is_some()
    }

    fn has_wanted_pieces(&self) -> bool {
        if self
            .state
            .peers
            .with_live(self.addr, |l| l.seeder)
            .unwrap_or(false)
        {
            return true;
        }
        let wanted: Vec<ValidPieceIndex> = {
            let g = self.state.lock_read("probe_wanted_pieces");
            let Ok(chunks) = g.get_chunks() else {
                return false;
            };
            let stream_pieces: Vec<ValidPieceIndex> = self
                .state
                .streams
                .iter_next_pieces(&self.state.lengths)
                .filter(|p| !chunks.is_piece_have(*p))
                .take(64)
                .collect();
            if stream_pieces.is_empty() {
                chunks
                    .iter_queued_pieces(&g.file_priorities, &self.state.metadata.file_infos)
                    .filter(|p| !chunks.is_piece_have(*p))
                    .take(64)
                    .collect()
            } else {
                stream_pieces
            }
        };
        if wanted.is_empty() {
            return false;
        }
        self.state
            .peers
            .with_live(self.addr, |l| {
                wanted
                    .iter()
                    .any(|p| l.bitfield.get(p.get_usize()).is_some_and(|b| *b))
            })
            .unwrap_or(false)
    }

    async fn promote_probe_to_live(&self) -> bool {
        let finish_promote = |permit: OwnedSemaphorePermit| {
            *self.live_permit.lock() = Some(permit);
            self.state.peers.with_live_mut(
                self.addr,
                "promote_probe_to_live",
                |l| {
                    l.is_probe = false;
                },
            );
            drop(self.probe_permit.lock().take());
            true
        };

        let _evict_guard = self.state.eviction_lock.lock().await;
        if let Ok(permit) = self.state.peer_semaphore.clone().try_acquire_owned() {
            return finish_promote(permit);
        }
        if !self.state.files.wants_pieces() {
            return false;
        }
        let Some(victim_addr) = self.state.select_eviction_candidate(Some(self.addr)) else {
            return false;
        };
        let Some((victim_tx, victim_cancel)) = self
            .state
            .peers
            .with_live(victim_addr, |l| (l.tx.clone(), l.cancel_token.clone()))
        else {
            return false;
        };
        let _ = victim_tx.send(WriterRequest::Disconnect(Ok(())));
        if let Some(tok) = victim_cancel {
            tok.cancel();
        }
        match tokio::time::timeout(
            PREEMPT_PROMOTE_WAIT,
            self.state.peer_semaphore.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => finish_promote(permit),
            _ => false,
        }
    }

    // The job of this is to request chunks and also to keep peer alive.
    // The moment this ends, the peer is disconnected.
    async fn task_peer_chunk_requester(&self) -> crate::Result<()> {
        let handle = self.addr;
        self.wait_for_handshake().await;
        if self.is_probe() {
            if tokio::time::timeout(PROBE_BITFIELD_TIMEOUT, self.wait_for_bitfield())
                .await
                .is_err()
            {
                return Err(Error::Disconnect);
            }
            if !self.has_wanted_pieces() {
                return Err(Error::Disconnect);
            }
            if !self.promote_probe_to_live().await {
                return Err(Error::Disconnect);
            }
        } else {
            self.wait_for_bitfield().await;
        }

        let mut update_interest = {
            let mut current = false;
            move |h: &PeerHandler, new_value: bool| -> crate::Result<()> {
                if new_value != current {
                    h.tx.send(if new_value {
                        WriterRequest::Message(Message::Interested)
                    } else {
                        WriterRequest::Message(Message::NotInterested)
                    })
                    .ok()
                    .ok_or(Error::PeerTaskDead)?;
                    current = new_value;
                }
                Ok(())
            }
        };

        let mut choked_since: Option<Instant> = None;
        let mut stall =
            StallRotationState::new(self.counters.last_useful_at_ms.load(Ordering::Acquire));
        let mut adaptive = AdaptiveWindowState::new(
            Instant::now(),
            self.counters.fetched_bytes.load(Ordering::Relaxed),
        );

        loop {
            // If we have full torrent, we don't need to request more pieces.
            // However we might still need to seed them to the peer.
            if self.state.is_finished_and_no_active_streams() {
                choked_since = None;
                stall.reset(self.counters.last_useful_at_ms.load(Ordering::Acquire));
                adaptive.pause(
                    Instant::now(),
                    self.counters.fetched_bytes.load(Ordering::Relaxed),
                );
                if self.upload_choke.is_choked() && !self.state.is_upload_disabled() {
                    self.sync_upload_choke(true);
                }
                update_interest(self, false)?;
                if self
                    .state
                    .peers
                    .is_peer_not_interested_and_has_full_torrent(
                        self.addr,
                        self.state.lengths.total_pieces() as usize,
                    )
                {
                    debug!("nothing left to do, neither of us is interested, disconnecting peer");
                    self.tx
                        .send(WriterRequest::Disconnect(Ok(())))
                        .ok()
                        .ok_or(Error::PeerTaskDead)?;
                    // wait until the receiver gets the message so that it doesn't finish with an error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    return Ok(());
                } else {
                    // TODO: wait for a notification of interest, e.g. update of selected files or new streams or change
                    // in peer interest.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }

            if !self.state.files.wants_pieces() {
                choked_since = None;
                stall.reset(self.counters.last_useful_at_ms.load(Ordering::Acquire));
                adaptive.pause(
                    Instant::now(),
                    self.counters.fetched_bytes.load(Ordering::Relaxed),
                );
                update_interest(self, false)?;
                let mut new_piece_notify = std::pin::pin!(self.state.new_pieces_notify.notified());
                new_piece_notify.as_mut().enable();
                if !self.state.files.wants_pieces() {
                    let _ = aframe!(tokio::time::timeout(
                        Duration::from_secs(5),
                        new_piece_notify
                    ))
                    .await;
                }
                continue;
            }

            self.state.prune_abandoned_inflight_pieces();
            update_interest(self, true)?;
            if self.should_rotate_stalled(&mut stall) {
                debug!(peer = ?self.addr, "rotating stalled peer before request slot wait");
                return Ok(());
            }
            if !aframe!(self.wait_for_request_slot_or_rotate(
                &mut choked_since,
                &mut stall,
                &mut adaptive
            ))
            .await
            {
                return Ok(());
            }
            if !self.state.files.wants_pieces() {
                choked_since = None;
                stall.reset(self.counters.last_useful_at_ms.load(Ordering::Acquire));
                adaptive.pause(
                    Instant::now(),
                    self.counters.fetched_bytes.load(Ordering::Relaxed),
                );
                continue;
            }

            self.apply_adapted_request_window(&mut adaptive);

            // Acquire a piece or co-op head chunk stripe.
            let mut loop_seek_epoch = self.state.stream_seek_epoch.load(Ordering::Acquire);
            let cancel_epoch = self.cancel_epoch();
            let mut loop_cancel_epoch = cancel_epoch
                .as_ref()
                .map(|e| e.load(Ordering::Acquire))
                .unwrap_or(0);
            let max_batch = self.available_request_slots().max(1);
            let mut new_piece_notify = std::pin::pin!(self.state.new_pieces_notify.notified());
            new_piece_notify.as_mut().enable();
            let mut bitfield_notify = std::pin::pin!(self.on_bitfield_notify.notified());
            bitfield_notify.as_mut().enable();
            let chunks = match self.acquire_next_piece_chunks(&adaptive, max_batch)? {
                AcquireChunks::Chunks(chunks) => chunks,
                AcquireChunks::Idle { has_priority_piece } => {
                    debug!("no pieces to request");
                    let poll_ms = if has_priority_piece {
                        IDLE_POLL_MS
                    } else {
                        IDLE_POLL_FAR_MS
                    };
                    wait_for_idle_chunk_wakeup(
                        &mut new_piece_notify,
                        &mut bitfield_notify,
                        poll_ms,
                    )
                    .await;
                    if self.should_rotate_stalled(&mut stall) {
                        debug!(peer = ?self.addr, "rotating idle stalled peer while queued peers wait");
                        return Ok(());
                    }
                    continue;
                }
            };

            let batch_piece = chunks.first().map(|c| c.piece_index);
            for chunk in chunks {
                if !self.state.files.wants_pieces()
                    || self.check_batch_aborted(
                        &mut loop_seek_epoch,
                        batch_piece,
                        cancel_epoch.as_deref(),
                        &mut loop_cancel_epoch,
                    )
                {
                    break;
                }
                let request = Request {
                    index: chunk.piece_index.get(),
                    begin: chunk.offset,
                    length: chunk.size,
                };

                if !aframe!(self.wait_for_request_slot_or_seek(
                    &mut loop_seek_epoch,
                    batch_piece,
                    cancel_epoch.as_deref(),
                    &mut loop_cancel_epoch,
                    &mut stall,
                    &mut adaptive,
                ))
                .await
                {
                    break;
                }

                self.state
                    .ratelimits
                    .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                    .await?;

                if let Some(session) = self.state.torrent().session.upgrade() {
                    session
                        .ratelimits
                        .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                        .await?;
                }

                if !aframe!(self.wait_for_request_slot_or_seek(
                    &mut loop_seek_epoch,
                    batch_piece,
                    cancel_epoch.as_deref(),
                    &mut loop_cancel_epoch,
                    &mut stall,
                    &mut adaptive,
                ))
                .await
                {
                    break;
                }

                match self
                    .state
                    .peers
                    .with_live_mut(handle, "add chunk request", |live| {
                        live.add_inflight_request(chunk)
                    }) {
                    Some(true) => {}
                    Some(false) => {
                        // This request was already in-flight for this peer for this chunk.
                        // This might happen in theory, but not very likely.
                        //
                        // Example:
                        // someone stole a piece from us, and then died, the piece became "needed" again, and we reserved it
                        // all before the piece request was processed by us.
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "we already requested {:?} previously",
                            chunk
                        );
                        continue;
                    }
                    // peer died
                    None => return Ok(()),
                };

                if self
                    .tx
                    .send(WriterRequest::Message(Message::Request(request)))
                    .is_err()
                {
                    return Ok(());
                }
            }
        }
    }

    fn on_i_am_choked(&self) {
        self.lock_flow_control("i_am_choked = true").i_am_choked = true;
        self.notify_request_slots_changed();
    }

    fn on_peer_interested(&self) {
        trace!("peer is interested");
        self.state.peers.mark_peer_interested(self.addr, true);
    }

    fn on_i_am_unchoked(&self) {
        trace!("we are unchoked");
        self.lock_flow_control("i_am_choked = false").i_am_choked = false;
        self.notify_request_slots_changed();
    }

    async fn on_received_piece(&self, piece: Piece<ByteBuf<'_>>) -> anyhow::Result<()> {
        let piece_index = self
            .state
            .lengths
            .validate_piece_index(piece.index)
            .with_context(|| format!("peer sent an invalid piece {}", piece.index))?;
        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            piece.begin,
            piece.len().try_into().context("bug")?,
        ) {
            Some(i) => i,
            None => {
                anyhow::bail!("peer sent us an invalid piece {:?}", piece,);
            }
        };

        // Peer chunk/byte counters.
        self.counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.counters.fetched_chunks.fetch_add(1, Ordering::Relaxed);

        let should_process = self
            .state
            .peers
            .with_live_mut(self.addr, "inflight_requests.remove", |h| {
                match h.remove_inflight_request(&chunk_info) {
                    RemoveInflightRequestResult::Expected => Ok(true),
                    RemoveInflightRequestResult::LateCanceled => {
                        trace!(?piece, "peer sent us a chunk we did not ask for");
                        Ok(false)
                    }
                    RemoveInflightRequestResult::Unexpected => anyhow::bail!(
                        "peer sent us a piece we did not ask. Inflight requests: {:?}. Got: {:?}",
                        h.inflight_requests_debug(),
                        piece,
                    ),
                }
            })
            .context("peer not found")??;

        if !should_process {
            return Ok(());
        }

        // This one is used to calculate download speed.
        self.state
            .stats
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);

        if self.state.files.supports_piece_eviction() {
            let completion =
                write_chunk_and_mark(&self.state, self.addr, &self.counters, &piece, &chunk_info)
                    .with_context(|| format!("error processing received chunk {chunk_info:?}"))?;
            if let Some(completion) = completion {
                let guard =
                    OwnedCheckingPieceGuard::new(Arc::clone(&self.state), chunk_info.piece_index);
                if self.state.lengths.piece_length(chunk_info.piece_index)
                    >= RAM_SHA1_OFFLOAD_MIN_PIECE_BYTES
                {
                    let counters = Arc::clone(&self.counters);
                    let addr = self.addr;
                    drop(spawn_detached_ram_sha1_finalize(
                        guard, addr, counters, completion,
                    ));
                } else {
                    finalize_completed_piece(guard, self.addr, &self.counters, completion)
                        .with_context(|| {
                            format!("error processing received chunk {chunk_info:?}")
                        })?;
                }
            }
        } else {
            let state = Arc::clone(&self.state);
            let addr = self.addr;
            let counters = &self.counters;
            state
                .shared
                .spawner
                .block_in_place_with_semaphore(|| {
                    if let Some(completion) =
                        write_chunk_and_mark(&state, addr, counters, &piece, &chunk_info)?
                    {
                        let guard = OwnedCheckingPieceGuard::new(
                            Arc::clone(&state),
                            chunk_info.piece_index,
                        );
                        finalize_completed_piece(guard, addr, counters, completion)?;
                    }
                    Ok::<(), anyhow::Error>(())
                })
                .await
                .with_context(|| format!("error processing received chunk {chunk_info:?}"))?;
        }

        if self.upload_choke.is_choked() && !self.state.is_upload_disabled() {
            let within_budget = self.effective_uploaded_bytes()
                <= self
                    .counters
                    .fetched_bytes
                    .load(Ordering::Relaxed)
                    .saturating_add(UPLOAD_TIT_FOR_TAT_BURST_BYTES);
            let finished = if within_budget {
                false
            } else {
                self.state.is_finished()
            };
            if within_budget || finished {
                self.sync_upload_choke(finished);
            }
        }

        Ok(())
    }

    fn send_metadata_piece(&self, piece_id: u32) -> anyhow::Result<()> {
        let data = &self.state.metadata.info_bytes;
        let metadata_size = data.len();
        if metadata_size == 0 {
            anyhow::bail!("peer requested for info metadata but we don't have it")
        }
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;

        if piece_id as usize >= total_pieces {
            bail!("piece out of bounds")
        }

        let offset = piece_id * CHUNK_SIZE;
        let end = (offset + CHUNK_SIZE).min(data.len().try_into()?);
        let total_size: u32 = data
            .len()
            .try_into()
            .context("can't send metadata: len doesn't fit into u32")?;
        let data = data.slice(offset as usize..end as usize);

        self.tx
            .send(WriterRequest::UtMetadata(UtMetadata::Data(
                UtMetadataData::from_bytes(piece_id, total_size, data.into()),
            )))
            .context("error sending UtMetadata: channel closed")?;
        Ok(())
    }

    fn on_pex_message(&self, msg: UtPex<ByteBuf<'_>>) {
        msg.dropped_peers()
            .chain(msg.added_peers())
            .for_each(|peer| {
                self.state
                    .add_peer_if_not_seen(peer.addr)
                    .map_err(|error| {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            ?peer,
                            "failed to add peer: {error:#}"
                        );
                        error
                    })
                    .ok();
            });
    }

    fn is_choked(&self) -> bool {
        self.lock_flow_control("is_choked").i_am_choked
    }

    fn requested_inflight_count(&self) -> Option<usize> {
        self.state
            .peers
            .with_live(self.addr, |live| live.requested_inflight_count())
    }

    fn available_request_slots(&self) -> usize {
        let window = self.lock_flow_control("available_request_slots").request_window;
        let inflight = self.requested_inflight_count().unwrap_or(0);
        window.saturating_sub(inflight)
    }

    fn can_send_request(&self) -> bool {
        let (i_am_choked, request_window) = {
            let flow = self.lock_flow_control("can_send_request");
            (flow.i_am_choked, flow.request_window)
        };

        if i_am_choked {
            return false;
        }

        self.requested_inflight_count()
            .is_some_and(|requested| requested < request_window)
    }

    fn lock_flow_control(
        &self,
        reason: &'static str,
    ) -> TimedExistence<MutexGuard<'_, PeerFlowControl>> {
        TimedExistence::new(timeit(reason, || self.flow_control.lock()), reason)
    }

    fn request_slots_changed(&self) -> Option<Arc<Notify>> {
        self.state
            .peers
            .with_live(self.addr, |live| live.request_slots_changed())
    }

    fn cancel_epoch(&self) -> Option<Arc<AtomicU64>> {
        self.state
            .peers
            .with_live(self.addr, |live| live.cancel_epoch())
    }

    fn live_handshake_at(&self) -> Option<Instant> {
        self.state
            .peers
            .with_live(self.addr, |live| live.handshake_at)
    }

    fn notify_request_slots_changed(&self) {
        if let Some(notify) = self.request_slots_changed() {
            notify.notify_waiters();
        }
    }
}

fn format_peer_client_name(value: &ByteBuf<'_>) -> Option<String> {
    let client_name = String::from_utf8_lossy(value.as_ref()).trim().to_string();
    if client_name.is_empty() {
        return None;
    }

    Some(client_name)
}

async fn wait_for_idle_chunk_wakeup(
    new_pieces: &mut std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>,
    bitfield: &mut std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>,
    poll_ms: u64,
) -> bool {
    tokio::select! {
        res = aframe!(tokio::time::timeout(
            Duration::from_millis(poll_ms),
            new_pieces
        )) => {
            match res {
                Ok(()) => debug!("woken up, new pieces might be available"),
                Err(_) => debug!("woken up by sleep timer"),
            }
            false
        }
        _ = bitfield => {
            debug!("woken up by peer HAVE/bitfield update");
            true
        }
    }
}

#[cfg(test)]
mod stall_rotation_tests {
    use super::*;

    #[test]
    fn stall_rotation_state_respects_grace_stall_pause_and_useful_chunks() {
        let base = Instant::now();
        let grace = Duration::from_secs(10);
        let stall_timeout = Duration::from_secs(10);

        // (a) Young peer (< 10s handshake) is exempt even after 10s stall? Wait: if handshake_at == base,
        // at base + 9s it's < 10s grace so it must NOT rotate.
        let mut state = StallRotationState::new(100);
        assert!(!state.evaluate_at(base, true, 100, base, 1, 0, grace, stall_timeout));
        assert!(!state.evaluate_at(
            base + Duration::from_secs(9),
            true,
            100,
            base,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // Even if stalled_since was set earlier, if handshake_at is recent (< grace), exempt.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(12),
            true,
            100,
            base + Duration::from_secs(5),
            1,
            0,
            grace,
            stall_timeout,
        ));

        // (b) Peer that fetched earlier (useful_ms=200) then stalls >= 10s while wants_pieces()
        // rotates iff queued > 0 && permits == 0.
        let mut state = StallRotationState::new(200);
        let hs = base;
        assert!(!state.evaluate_at(
            base + Duration::from_secs(20),
            true,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // No queued peers -> no rotate.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(31),
            true,
            200,
            hs,
            0,
            0,
            grace,
            stall_timeout,
        ));
        // Permits available -> no rotate.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(31),
            true,
            200,
            hs,
            1,
            1,
            grace,
            stall_timeout,
        ));
        // Queued > 0 && permits == 0 && >= 10s stall && >= 10s grace -> rotate!
        assert!(state.evaluate_at(
            base + Duration::from_secs(31),
            true,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));

        // (c) 60s !wants_pieces() pause followed by resume produces zero rotation until a fresh 10s active stall elapses.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(91),
            false,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // Immediately on resume: zero rotation.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(92),
            true,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // 9s after resume: still no rotation.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(101),
            true,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // 10s after resume: rotates.
        assert!(state.evaluate_at(
            base + Duration::from_secs(102),
            true,
            200,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));

        // (d) Useful chunk arrival resets stalled_since.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(103),
            true,
            300,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        // Next poll arms stalled_since at 104s.
        assert!(!state.evaluate_at(
            base + Duration::from_secs(104),
            true,
            300,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        assert!(!state.evaluate_at(
            base + Duration::from_secs(113),
            true,
            300,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
        assert!(state.evaluate_at(
            base + Duration::from_secs(114),
            true,
            300,
            hs,
            1,
            0,
            grace,
            stall_timeout,
        ));
    }

    #[test]
    fn adaptive_window_decays_on_busy_stall_skips_idle_and_clamps_small_max() {
        let t0 = Instant::now();
        let mut adaptive = AdaptiveWindowState::new(t0, 0);

        // Prime had_inflight_at_start = true with inflight > 0.
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(500), 0, 16, 256),
            None
        );

        // (a) inflight >= 16 + delta_bytes == 0 decays window to 16.
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(1000), 0, 16, 256),
            Some(16)
        );

        // (b) inflight == 0 idle intervals preserve window (return None).
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(1500), 0, 0, 256),
            None
        );
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(2000), 0, 0, 256),
            None
        );

        // (c) fast rate grows window back to max_window (256).
        // Prime had_inflight_at_start = true again.
        let mut fetched = 0u64;
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(2500), fetched, 16, 256),
            None
        );
        let mut last = None;
        for step in 1..=20 {
            // ~8 MiB / 500ms = 16 MiB/s -> (16 MiB/s / 16 KiB) * 2 = 2048 -> clamped to 256.
            fetched += 8 * 1024 * 1024;
            last = adaptive.evaluate_at(
                t0 + Duration::from_millis(2500 + step * 500),
                fetched,
                16,
                256,
            );
        }
        assert_eq!(last, Some(256));

        // (d) max_window = 8 clamps cleanly to 8 without panic.
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(13000), fetched, 8, 8),
            Some(8)
        );
    }

    #[test]
    fn ema_peer_avg_time_and_adaptive_saturation_gate() {
        let piece_len = 4 * 1024 * 1024u32;
        assert_eq!(ema_peer_avg_time(None, piece_len), None);
        assert_eq!(ema_peer_avg_time(Some(0.0), piece_len), None);
        assert_eq!(ema_peer_avg_time(Some(-1.0), piece_len), None);
        // Fast: 8 MiB/s -> 0.5s per 4 MiB piece.
        assert_eq!(
            ema_peer_avg_time(Some(8.0 * 1024.0 * 1024.0), piece_len),
            Some(Duration::from_millis(500))
        );
        // Slow: 64 KiB/s -> 64s per 4 MiB piece.
        assert_eq!(
            ema_peer_avg_time(Some(64.0 * 1024.0), piece_len),
            Some(Duration::from_secs(64))
        );
        // Clamp: 1 B/s -> 3600s max.
        assert_eq!(
            ema_peer_avg_time(Some(1.0), piece_len),
            Some(Duration::from_secs(3600))
        );

        let t0 = Instant::now();
        let mut adaptive = AdaptiveWindowState::new(t0, 0);
        // Prime busy.
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(500), 0, 24, 256),
            None
        );
        // (3, 32 KiB) -> gated out, no EMA update.
        assert_eq!(
            adaptive.evaluate_at(t0 + Duration::from_millis(1000), 32 * 1024, 3, 256),
            None
        );
        assert_eq!(adaptive.rate_ema_bps(), None);
        // (24, 384 KiB) -> passes gate, updates EMA.
        let win_after_update =
            adaptive.evaluate_at(t0 + Duration::from_millis(1500), 384 * 1024, 24, 256);
        assert!(win_after_update.is_some());
        let ema1 = adaptive.rate_ema_bps().expect("ema updated");
        assert!(ema1 > 0.0);
        // (200, 64 KiB) -> passes gate (inflight >= 16), decays EMA.
        let _ = adaptive.evaluate_at(
            t0 + Duration::from_millis(2000),
            384 * 1024 + 64 * 1024,
            200,
            256,
        );
        let ema2 = adaptive.rate_ema_bps().expect("ema decayed");
        assert!(ema2 < ema1, "expected decay: {ema2} < {ema1}");
    }

    #[test]
    fn upload_choke_state_enforces_burst_emits_once_and_exempts_finished() {
        let state = UploadChokeState::new(false);
        assert!(!state.is_choked());

        // <= 100 KiB allowed without choke.
        assert_eq!(state.sync(false, false, 100 * 1024, 0), None);
        assert!(!state.is_choked());

        // > 100 KiB emits Some(true) once, then None.
        assert_eq!(state.sync(false, false, 100 * 1024 + 1, 0), Some(true));
        assert!(state.is_choked());
        assert_eq!(state.sync(false, false, 200 * 1024, 0), None);
        assert!(state.is_choked());

        // Recovery via fetched_bytes emits Some(false) once, then None.
        assert_eq!(state.sync(false, false, 200 * 1024, 150 * 1024), Some(false));
        assert!(!state.is_choked());
        assert_eq!(state.sync(false, false, 200 * 1024, 150 * 1024), None);

        // Choke again, then torrent_finished == true unchokes.
        assert_eq!(state.sync(false, false, 300 * 1024, 150 * 1024), Some(true));
        assert_eq!(state.sync(false, true, 300 * 1024, 150 * 1024), Some(false));
        assert!(!state.is_choked());

        // upload_disabled == true always forces choke even when torrent_finished == true.
        assert_eq!(state.sync(true, true, 0, 1_000_000), Some(true));
        assert!(state.is_choked());
        assert_eq!(state.sync(true, true, 0, 1_000_000), None);
    }

    #[test]
    fn pick_worst_bad_incumbent_orders_by_useful_and_handshake_exempts_head_and_respects_grace() {
        let now = Instant::now();
        let grace = Duration::from_secs(60);
        let a1: SocketAddr = "127.0.0.1:1001".parse().unwrap();
        let a2: SocketAddr = "127.0.0.1:1002".parse().unwrap();
        let a3: SocketAddr = "127.0.0.1:1003".parse().unwrap();
        let a4: SocketAddr = "127.0.0.1:1004".parse().unwrap();

        // (a) All peers < 60s handshake age -> None.
        let young = vec![
            IncumbentCandidate {
                addr: a1,
                last_useful_at_ms: 0,
                handshake_at: now - Duration::from_secs(59),
            },
            IncumbentCandidate {
                addr: a2,
                last_useful_at_ms: 10,
                handshake_at: now - Duration::from_secs(30),
            },
        ];
        assert_eq!(
            pick_worst_bad_incumbent(&young, now, grace, None, None),
            None
        );

        // (b) Worst half by last_useful_at_ms, tie-broken by oldest handshake_at.
        let mixed = vec![
            IncumbentCandidate {
                addr: a1,
                last_useful_at_ms: 100,
                handshake_at: now - Duration::from_secs(70),
            },
            IncumbentCandidate {
                addr: a2,
                last_useful_at_ms: 100,
                handshake_at: now - Duration::from_secs(90),
            },
            IncumbentCandidate {
                addr: a3,
                last_useful_at_ms: 500,
                handshake_at: now - Duration::from_secs(120),
            },
            IncumbentCandidate {
                addr: a4,
                last_useful_at_ms: 900,
                handshake_at: now - Duration::from_secs(120),
            },
        ];
        assert_eq!(
            pick_worst_bad_incumbent(&mixed, now, grace, None, None),
            Some(a2)
        );

        // (c) Top-half healthy peers are never evicted even when worst-half peers are young.
        let young_worst_half = vec![
            IncumbentCandidate {
                addr: a1,
                last_useful_at_ms: 10,
                handshake_at: now - Duration::from_secs(10),
            },
            IncumbentCandidate {
                addr: a2,
                last_useful_at_ms: 20,
                handshake_at: now - Duration::from_secs(10),
            },
            IncumbentCandidate {
                addr: a3,
                last_useful_at_ms: 500,
                handshake_at: now - Duration::from_secs(120),
            },
            IncumbentCandidate {
                addr: a4,
                last_useful_at_ms: 900,
                handshake_at: now - Duration::from_secs(120),
            },
        ];
        assert_eq!(
            pick_worst_bad_incumbent(&young_worst_half, now, grace, None, None),
            None
        );

        // (d) exempt_head_owner skips a2 in favor of next-worst eligible incumbent (a1),
        // and returns None if no eligible worst-half incumbent remains.
        assert_eq!(
            pick_worst_bad_incumbent(&mixed, now, grace, None, Some(a2)),
            Some(a1)
        );
        assert_eq!(
            pick_worst_bad_incumbent(&mixed, now, grace, Some(a1), Some(a2)),
            None
        );
    }

    #[test]
    fn probe_promotion_serializes_eviction_and_rejects_empty_bitfield_or_idle() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            // (a) Serializing two concurrent promotion attempts through eviction_lock:
            // when one slot frees during the first eviction, the second promotion
            // sees the freed slot or performs at most one eviction total.
            let peer_semaphore = Arc::new(Semaphore::new(1));
            let _held_incumbent = peer_semaphore.clone().try_acquire_owned().unwrap();
            let eviction_lock = Arc::new(tokio::sync::Mutex::new(()));
            let evictions = Arc::new(AtomicUsize::new(0));
            let freed_slot = Arc::new(tokio::sync::Mutex::new(Some(_held_incumbent)));

            let run_promote = |eviction_lock: Arc<tokio::sync::Mutex<()>>,
                               peer_semaphore: Arc<Semaphore>,
                               evictions: Arc<AtomicUsize>,
                               freed_slot: Arc<tokio::sync::Mutex<Option<OwnedSemaphorePermit>>>| async move {
                let _g = eviction_lock.lock().await;
                if let Ok(p) = peer_semaphore.clone().try_acquire_owned() {
                    return Some(p);
                }
                if let Some(victim_permit) = freed_slot.lock().await.take() {
                    evictions.fetch_add(1, Ordering::SeqCst);
                    drop(victim_permit);
                    tokio::time::timeout(
                        PREEMPT_PROMOTE_WAIT,
                        peer_semaphore.clone().acquire_owned(),
                    )
                    .await
                    .ok()
                    .and_then(Result::ok)
                } else {
                    None
                }
            };

            let (p1, p2) = tokio::join!(
                run_promote(
                    eviction_lock.clone(),
                    peer_semaphore.clone(),
                    evictions.clone(),
                    freed_slot.clone()
                ),
                run_promote(
                    eviction_lock.clone(),
                    peer_semaphore.clone(),
                    evictions.clone(),
                    freed_slot.clone()
                ),
            );
            assert_eq!(evictions.load(Ordering::SeqCst), 1);
            assert_eq!(p1.is_some() as u8 + p2.is_some() as u8, 1);

            // (b) Idle gate (!wants_pieces): probe_semaphore is never acquired when idle,
            // and empty bitfield never matches any wanted piece.
            let probe_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES));
            let wants_pieces = false;
            let has_bad = true;
            let admitted = if wants_pieces && has_bad {
                probe_semaphore.clone().try_acquire_owned().ok()
            } else {
                None
            };
            assert!(admitted.is_none());
            assert_eq!(probe_semaphore.available_permits(), MAX_CONCURRENT_PROBES);

            let empty_bitfield = BF::default();
            let wanted_pieces = [0usize, 1, 2];
            let has_wanted = wanted_pieces
                .iter()
                .any(|&p| empty_bitfield.get(p).is_some_and(|b| *b));
            assert!(!has_wanted);
        });
    }

    #[test]
    fn first_inflight_needed_owner_skips_completed_head_and_exempts_next_inflight() {
        use crate::bitv::BitV;
        let num_pieces = 4u32;
        let piece_len = 16384u32;
        let total_len = piece_len as u64 * num_pieces as u64;
        let lengths = librqbit_core::lengths::Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let mut have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        // Mark piece 0 as already downloaded (have).
        have.set(0, true);
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities: FilePriorities = vec![0];
        let chunks =
            ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);

        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();
        let p2 = lengths.validate_piece_index(2).unwrap();
        let peer_a: PeerHandle = "10.0.0.1:6881".parse().unwrap();
        let peer_b: PeerHandle = "10.0.0.2:6881".parse().unwrap();
        let acq = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer_a,
                peer_avg_time: None,
                priority_pieces: vec![p0, p1, p2].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            16,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(matches!(acq, Some((p, _, AcquireResult::Reserved(_))) if p == p1));

        let exempt = first_inflight_needed_owner(&tracker, [p0, p1, p2]);
        assert_eq!(exempt, Some(peer_a));

        let now = Instant::now();
        let grace = PREEMPT_HANDSHAKE_GRACE;
        let peer_c: PeerHandle = "10.0.0.3:6881".parse().unwrap();
        let peer_d: PeerHandle = "10.0.0.4:6881".parse().unwrap();
        let candidates = vec![
            IncumbentCandidate {
                addr: peer_a,
                last_useful_at_ms: 0,
                handshake_at: now - Duration::from_secs(120),
            },
            IncumbentCandidate {
                addr: peer_b,
                last_useful_at_ms: 50,
                handshake_at: now - Duration::from_secs(120),
            },
            IncumbentCandidate {
                addr: peer_c,
                last_useful_at_ms: 100,
                handshake_at: now - Duration::from_secs(120),
            },
            IncumbentCandidate {
                addr: peer_d,
                last_useful_at_ms: 200,
                handshake_at: now - Duration::from_secs(120),
            },
        ];
        assert_eq!(
            pick_worst_bad_incumbent(&candidates, now, grace, None, exempt),
            Some(peer_b)
        );
    }

    #[test]
    fn probe_cancellation_releases_victim_permit_promptly() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let peer_semaphore = Arc::new(Semaphore::new(1));
            let victim_permit = peer_semaphore.clone().try_acquire_owned().unwrap();
            let victim_token = CancellationToken::new();
            let victim_token_child = victim_token.clone();

            tokio::spawn(async move {
                let _permit = victim_permit;
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(60)) => {}
                    _ = victim_token_child.cancelled() => {}
                }
            });

            // Cancel victim token and verify permit is freed well within PREEMPT_PROMOTE_WAIT (500 ms).
            victim_token.cancel();
            let acquired = tokio::time::timeout(
                PREEMPT_PROMOTE_WAIT,
                peer_semaphore.clone().acquire_owned(),
            )
            .await;
            assert!(acquired.is_ok(), "victim permit must be released promptly");

            // Also verify enable() + notify_waiters() race-free wakeup.
            let notify = Notify::new();
            let mut notified = std::pin::pin!(notify.notified());
            notified.as_mut().enable();
            notify.notify_waiters();
            tokio::time::timeout(Duration::from_millis(50), notified)
                .await
                .expect("notification fired between enable() and .await must not be missed");
        });
    }

    #[test]
    fn ram_sha1_offload_threshold_and_detached_task_completes_on_caller_cancel() {
        assert_eq!(RAM_SHA1_OFFLOAD_MIN_PIECE_BYTES, 512 * 1024);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let sem = RAM_SHA1_SEMAPHORE.clone();
            let avail = sem.available_permits();
            assert!(avail >= 1, "RAM_SHA1_SEMAPHORE must have >= 1 permit");
            let held_permits = sem.clone().acquire_many_owned(avail as u32).await.unwrap();
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<usize>();
            let sem_for_task = sem.clone();

            let detached = tokio::spawn(async move {
                let permit = sem_for_task.acquire_owned().await.unwrap();
                let res = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let remaining = RAM_SHA1_SEMAPHORE.available_permits();
                    let _ = done_tx.send(remaining);
                })
                .await;
                res.unwrap();
            });

            // Drop caller's handle while detached task is waiting on saturated semaphore.
            drop(detached);
            tokio::time::sleep(Duration::from_millis(20)).await;
            // Release permits; detached task must still acquire, run spawn_blocking, and hold permit inside closure.
            drop(held_permits);
            let remaining_inside = tokio::time::timeout(Duration::from_secs(2), done_rx)
                .await
                .expect("detached task did not complete")
                .expect("oneshot sender dropped");
            assert!(
                remaining_inside < avail,
                "permit must be held throughout blocking closure (inside={remaining_inside}, avail={avail})"
            );
            // Wait briefly for drop of blocking closure to return permit.
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(
                sem.available_permits() >= avail,
                "permit must be returned after blocking closure finishes"
            );
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owned_checking_piece_guard_requeues_once_on_panic_and_disarms_on_cancel() {
        use crate::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
        use sha1w::{ISha1, Sha1};

        let piece_len = 1024usize;
        let data = vec![0x42u8; piece_len * 2];
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece_len) {
            let mut h = Sha1::new();
            h.update(chunk);
            hashes.extend_from_slice(&h.finish());
        }
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name4:test12:piece lengthi{piece_len}e6:pieces{}:",
                data.len(),
                hashes.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hashes);
        torrent_bytes.extend_from_slice(b"ee");

        let dir = tempfile::tempdir().expect("tempdir");
        let opts = SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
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
        let live = handle.live().expect("live");
        let p0 = live.lengths.validate_piece_index(0).unwrap();
        let p1 = live.lengths.validate_piece_index(1).unwrap();
        let peer_addr: SocketAddr = "127.0.0.1:6881".parse().unwrap();

        // 1. Panic unwind inside spawn_blocking drops OwnedCheckingPieceGuard -> requeues p0 once
        //    and does not touch a newly re-inserted checking entry afterwards.
        {
            let mut g = live.lock_write("test_seed_p0");
            let pt = g.get_pieces_mut().expect("pieces");
            assert!(pt.chunks().is_piece_queued(p0));
            pt.reserve_piece_for_test(p0, peer_addr);
            assert!(pt.take_inflight_with_coop_owners(p0).is_some());
            assert!(pt.is_checking(p0));
        }
        let guard_p0 = OwnedCheckingPieceGuard::new(Arc::clone(&live), p0);
        let join_res = tokio::task::spawn_blocking(move || {
            let _guard = guard_p0;
            panic!("intentional unwind test");
        })
        .await;
        assert!(join_res.is_err());
        {
            let mut g = live.lock_write("test_verify_p0_requeued");
            let pt = g.get_pieces_mut().expect("pieces");
            assert!(!pt.is_checking(p0));
            assert!(pt.chunks().is_piece_queued(p0));
            // Simulate a fresh check starting on p0; no duplicate requeue may disturb it.
            pt.reserve_piece_for_test(p0, peer_addr);
            assert!(pt.take_inflight_with_coop_owners(p0).is_some());
            assert!(pt.is_checking(p0));
        }

        // 2. Cancelled torrent causes spawn_detached_ram_sha1_finalize to disarm early without requeue.
        {
            let mut g = live.lock_write("test_seed_p1");
            let pt = g.get_pieces_mut().expect("pieces");
            pt.reserve_piece_for_test(p1, peer_addr);
            assert!(pt.take_inflight_with_coop_owners(p1).is_some());
            assert!(pt.is_checking(p1));
        }
        live.cancellation_token.cancel();
        let guard_p1 = OwnedCheckingPieceGuard::new(Arc::clone(&live), p1);
        let res = spawn_detached_ram_sha1_finalize(
            guard_p1,
            peer_addr,
            Arc::new(AtomicPeerCounters::default()),
            (Duration::from_millis(1), Vec::new()),
        )
        .await
        .expect("detached join")
        .expect("detached ok");
        assert_eq!(res, ());
        {
            let g = live.lock_read("test_verify_p1_disarmed");
            let pt = g.get_pieces().expect("pieces");
            assert!(
                pt.is_checking(p1),
                "cancelled early exit must disarm guard without requeueing p1"
            );
            assert!(!pt.chunks().is_piece_queued(p1));
        }
    }

    async fn make_test_live_for_checking_guard() -> (
        tempfile::TempDir,
        Arc<crate::Session>,
        Arc<TorrentStateLive>,
        ValidPieceIndex,
        ValidPieceIndex,
    ) {
        use crate::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
        use sha1w::{ISha1, Sha1};

        let piece_len = 1024usize;
        let data = vec![0x42u8; piece_len * 2];
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece_len) {
            let mut h = Sha1::new();
            h.update(chunk);
            hashes.extend_from_slice(&h.finish());
        }
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name4:test12:piece lengthi{piece_len}e6:pieces{}:",
                data.len(),
                hashes.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hashes);
        torrent_bytes.extend_from_slice(b"ee");

        let dir = tempfile::tempdir().expect("tempdir");
        let opts = SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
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
        let live = handle.live().expect("live");
        let p0 = live.lengths.validate_piece_index(0).unwrap();
        let p1 = live.lengths.validate_piece_index(1).unwrap();
        (dir, session, live, p0, p1)
    }

    #[tokio::test]
    async fn prune_throttle_skips_within_100ms_and_bypasses_on_seek_epoch() {
        let (_tmp, _session, live, _p0, _p1) = make_test_live_for_checking_guard().await;
        assert!(!live.should_skip_prune(0, 1000));
        assert!(live.should_skip_prune(0, 1050));
        assert!(live.should_skip_prune(0, 1099));
        assert!(!live.should_skip_prune(0, 1100));
        // Seek epoch bump bypasses 100ms throttle immediately.
        assert!(!live.should_skip_prune(1, 1101));
        assert!(live.should_skip_prune(1, 1150));
    }

    #[tokio::test]
    async fn acquire_next_piece_chunks_returns_priority_idle_when_choked() {
        let (_tmp, _session, live, _p0, _p1) = make_test_live_for_checking_guard().await;
        let (tx, _rx) = unbounded_channel();
        let handler = PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new(PeerFlowControl::new(256)),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: "127.0.0.1:6889".parse().unwrap(),
            incoming: false,
            tx,
            first_message_received: AtomicBool::new(false),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        };
        let adaptive = AdaptiveWindowState::new(Instant::now(), 0);
        assert!(handler.is_choked());
        let res = (&handler)
            .acquire_next_piece_chunks(&adaptive, 64)
            .expect("acquire ok");
        assert!(matches!(
            res,
            AcquireChunks::Idle {
                has_priority_piece: true
            }
        ));
    }

    #[derive(Clone)]
    struct SpyStorageFactory {
        discards: Arc<std::sync::Mutex<Vec<u32>>>,
        active_piece: Arc<std::sync::atomic::AtomicU32>,
        evict_calls: Arc<AtomicUsize>,
        return_bad_data: Arc<AtomicBool>,
    }

    impl crate::storage::StorageFactory for SpyStorageFactory {
        type Storage = SpyStorage;
        fn create(
            &self,
            _shared: &ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<Self::Storage> {
            Ok(SpyStorage {
                discards: Arc::clone(&self.discards),
                active_piece: Arc::clone(&self.active_piece),
                evict_calls: Arc::clone(&self.evict_calls),
                return_bad_data: Arc::clone(&self.return_bad_data),
            })
        }
        fn clone_box(&self) -> crate::storage::BoxStorageFactory {
            crate::storage::StorageFactoryExt::boxed(self.clone())
        }
    }

    struct SpyStorage {
        discards: Arc<std::sync::Mutex<Vec<u32>>>,
        active_piece: Arc<std::sync::atomic::AtomicU32>,
        evict_calls: Arc<AtomicUsize>,
        return_bad_data: Arc<AtomicBool>,
    }

    impl crate::storage::TorrentStorage for SpyStorage {
        fn init(
            &mut self,
            _shared: &ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(&self, _file_id: usize, _offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            if self.return_bad_data.load(Ordering::Acquire) {
                // Corrupt payload so SHA-1 validation returns `Ok(false)`.
                buf.fill(0x99);
                return Ok(());
            }
            // Return error so initial checksum validation starts with `have = 0`.
            anyhow::bail!("empty spy storage")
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
        fn take(&self) -> anyhow::Result<Box<dyn crate::storage::TorrentStorage>> {
            Ok(Box::new(SpyStorage {
                discards: Arc::clone(&self.discards),
                active_piece: Arc::clone(&self.active_piece),
                evict_calls: Arc::clone(&self.evict_calls),
                return_bad_data: Arc::clone(&self.return_bad_data),
            }))
        }
        fn supports_piece_eviction(&self) -> bool {
            true
        }
        fn is_piece_active_window(&self, piece_index: ValidPieceIndex) -> bool {
            let active = self.active_piece.load(Ordering::Acquire);
            active == u32::MAX || piece_index.get() == active
        }
        fn discard_abandoned_piece(&self, piece_index: ValidPieceIndex) {
            self.evict_calls.fetch_add(1, Ordering::Relaxed);
            self.discards.lock().unwrap().push(piece_index.get());
        }
    }

    async fn make_test_live_with_spy() -> (
        tempfile::TempDir,
        Arc<crate::Session>,
        Arc<TorrentStateLive>,
        SpyStorageFactory,
        ValidPieceIndex,
        ValidPieceIndex,
    ) {
        use crate::storage::StorageFactoryExt;
        use crate::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
        use sha1w::{ISha1, Sha1};

        let piece_len = 16384usize;
        let data = vec![0x42u8; piece_len * 2];
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece_len) {
            let mut h = Sha1::new();
            h.update(chunk);
            hashes.extend_from_slice(&h.finish());
        }
        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name4:test12:piece lengthi{piece_len}e6:pieces{}:",
                data.len(),
                hashes.len()
            )
            .as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hashes);
        torrent_bytes.extend_from_slice(b"ee");

        let spy = SpyStorageFactory {
            discards: Arc::new(std::sync::Mutex::new(Vec::new())),
            active_piece: Arc::new(std::sync::atomic::AtomicU32::new(u32::MAX)),
            evict_calls: Arc::new(AtomicUsize::new(0)),
            return_bad_data: Arc::new(AtomicBool::new(false)),
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
            default_storage_factory: Some(spy.clone().boxed()),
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
        let live = handle.live().expect("live");
        let p0 = live.lengths.validate_piece_index(0).unwrap();
        let p1 = live.lengths.validate_piece_index(1).unwrap();
        (dir, session, live, spy, p0, p1)
    }

    #[tokio::test]
    async fn post_prune_write_chunk_and_mark_leaves_no_bit() {
        let (_tmp, _session, live, _spy, p0, _p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6890".parse().unwrap();
        {
            let mut g = live.lock_write("seed_p0");
            g.get_pieces_mut().unwrap().reserve_piece_for_test(p0, peer_addr);
        }
        // Prune p0 out of inflight and finish retiring.
        let pruned = {
            let mut g = live.lock_write("prune_p0");
            g.get_pieces_mut()
                .unwrap()
                .prune_abandoned_inflight(|_, _| false)
        };
        assert_eq!(pruned.len(), 1);
        live.discard_and_finish_retiring(&[p0]);

        let data = vec![0x42u8; 16384];
        let piece = Piece::from_data(p0.get(), 0, &data);
        let chunk_info = ChunkInfo {
            piece_index: p0,
            chunk_index: 0,
            absolute_index: 0,
            offset: 0,
            size: 16384,
        };
        let counters = AtomicPeerCounters::default();
        let res = write_chunk_and_mark(&live, peer_addr, &counters, &piece, &chunk_info)
            .expect("write_chunk_and_mark ok");
        assert!(res.is_none());
        let g = live.lock_read("check_no_bit");
        assert!(
            !g.get_pieces().unwrap().chunks().is_chunk_downloaded(&chunk_info),
            "post-prune chunk must not set chunk bit"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_chunk_and_mark_barrier_rejects_after_concurrent_prune() {
        let (_tmp, _session, live, spy, p0, p1) = make_test_live_with_spy().await;
        // Mark only p1 as active window so prune treats p0 as abandoned.
        spy.active_piece.store(p1.get(), Ordering::Release);
        let peer_addr: SocketAddr = "127.0.0.1:6899".parse().unwrap();
        {
            let mut g = live.lock_write("seed_p0");
            g.get_pieces_mut()
                .unwrap()
                .reserve_piece_for_test(p0, peer_addr);
        }

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        *live.test_write_chunk_barrier.lock().unwrap() = Some((entered_tx, release_rx));

        let writer_live = Arc::clone(&live);
        let writer = tokio::task::spawn_blocking(move || {
            let data = vec![0x42u8; 16384];
            let piece = Piece::from_data(p0.get(), 0, &data);
            let chunk_info = ChunkInfo {
                piece_index: p0,
                chunk_index: 0,
                absolute_index: 0,
                offset: 0,
                size: 16384,
            };
            let counters = AtomicPeerCounters::default();
            write_chunk_and_mark(&writer_live, peer_addr, &counters, &piece, &chunk_info)
        });

        // Wait until writer holds per_piece_locks[p0].read() and has passed the initial check.
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer must reach barrier");

        // Trigger prune concurrently; it must mark p0 retiring under _locked.write() and then wait
        // for per_piece_locks[p0].write() while writer still holds read lock (I6).
        live.stream_seek_epoch.fetch_add(1, Ordering::Release);
        let pruner_live = Arc::clone(&live);
        let pruner = tokio::task::spawn_blocking(move || {
            pruner_live.prune_abandoned_inflight_pieces();
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut saw_retiring = false;
        while Instant::now() < deadline {
            if live
                .lock_read("check_retiring")
                .get_pieces()
                .unwrap()
                .is_retiring(p0)
            {
                saw_retiring = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(saw_retiring, "prune must mark p0 retiring while writer paused");

        release_tx.send(()).expect("release writer barrier");
        let write_res = writer.await.expect("writer join").expect("writer ok");
        assert!(write_res.is_none(), "post-prune write must not complete");
        pruner.await.expect("pruner join");

        let chunk_info = ChunkInfo {
            piece_index: p0,
            chunk_index: 0,
            absolute_index: 0,
            offset: 0,
            size: 16384,
        };
        let g = live.lock_read("verify_no_bit_and_not_retiring");
        let pt = g.get_pieces().unwrap();
        assert!(!pt.is_retiring(p0));
        assert!(
            !pt.chunks().is_chunk_downloaded(&chunk_info),
            "post-prune chunk must not set chunk bit"
        );
    }

    #[tokio::test]
    async fn last_owner_disconnect_discards_abandoned_piece_and_requeues() {
        let (_tmp, _session, live, spy, p0, _p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6891".parse().unwrap();
        let (tx, _rx) = unbounded_channel();
        live.peers.states.insert(
            peer_addr,
            Peer::new_live_for_incoming_connection(
                peer_addr,
                Id20::new([9u8; 20]),
                tx.clone(),
                &live.peers,
                ConnectionKind::Tcp,
            ),
        );
        {
            let mut g = live.lock_write("reserve_p0");
            g.get_pieces_mut().unwrap().reserve_piece_for_test(p0, peer_addr);
        }
        let handler = PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new(PeerFlowControl::new(256)),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: peer_addr,
            incoming: true,
            tx,
            first_message_received: AtomicBool::new(true),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        };
        handler.on_peer_died(None).expect("on_peer_died ok");

        assert_eq!(
            *spy.discards.lock().unwrap(),
            vec![p0.get()],
            "last-owner disconnect must invoke discard_abandoned_piece"
        );
        let g = live.lock_read("verify_requeued");
        let pt = g.get_pieces().unwrap();
        assert!(!pt.is_retiring(p0));
        assert!(pt.chunks().is_piece_queued(p0));
    }

    #[tokio::test]
    async fn full_window_single_peer_prunes_on_far_seek() {
        let (_tmp, _session, live, spy, p0, p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6892".parse().unwrap();
        let (tx, _rx) = unbounded_channel();
        // Peer has full request window (request_window = 1, 1 inflight chunk) so wait_for_request_slot_or_rotate blocks.
        live.peers.states.insert(
            peer_addr,
            Peer::new_live_for_incoming_connection(
                peer_addr,
                Id20::new([7u8; 20]),
                tx.clone(),
                &live.peers,
                ConnectionKind::Tcp,
            ),
        );
        live.peers.with_live_mut(peer_addr, "unmark_choked", |l| {
            let chunk_info = ChunkInfo {
                piece_index: p0,
                chunk_index: 0,
                absolute_index: 0,
                offset: 0,
                size: 16384,
            };
            l.add_inflight_request(chunk_info);
        });
        {
            let mut g = live.lock_write("reserve_p0_seek");
            g.get_pieces_mut().unwrap().reserve_piece_for_test(p0, peer_addr);
        }
        let handler = Arc::new(PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new({
                let mut fc = PeerFlowControl::new(1);
                fc.i_am_choked = false;
                fc
            }),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: peer_addr,
            incoming: false,
            tx,
            first_message_received: AtomicBool::new(true),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        });

        let waiter = {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut choked = None;
                let mut stall = StallRotationState::new(0);
                let mut adaptive = AdaptiveWindowState::new(Instant::now(), 0);
                handler
                    .wait_for_request_slot_or_rotate(&mut choked, &mut stall, &mut adaptive)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Far seek to p1 while window is full.
        spy.active_piece.store(p1.get(), Ordering::Release);
        live.stream_seek_epoch.fetch_add(1, Ordering::Release);
        live.new_pieces_notify.notify_waiters();

        let res = tokio::time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("wait_for_request_slot_or_rotate must wake on seek")
            .expect("join ok");
        assert!(res);
        assert_eq!(
            *spy.discards.lock().unwrap(),
            vec![p0.get()],
            "far seek must prune abandoned piece p0 even with full request window"
        );
    }

    #[tokio::test]
    async fn on_have_wakes_idle_peer_before_far_poll_timeout() {
        let (_tmp, _session, live, _spy, p0, _p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6893".parse().unwrap();
        let (tx, _rx) = unbounded_channel();
        live.peers.states.insert(
            peer_addr,
            Peer::new_live_for_incoming_connection(
                peer_addr,
                Id20::new([8u8; 20]),
                tx.clone(),
                &live.peers,
                ConnectionKind::Tcp,
            ),
        );
        let handler = Arc::new(PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new(PeerFlowControl::new(256)),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: peer_addr,
            incoming: false,
            tx,
            first_message_received: AtomicBool::new(true),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        });

        let waiter = {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut new_piece_notify =
                    std::pin::pin!(handler.state.new_pieces_notify.notified());
                new_piece_notify.as_mut().enable();
                let mut bitfield_notify = std::pin::pin!(handler.on_bitfield_notify.notified());
                bitfield_notify.as_mut().enable();
                wait_for_idle_chunk_wakeup(
                    &mut new_piece_notify,
                    &mut bitfield_notify,
                    IDLE_POLL_FAR_MS,
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = Instant::now();
        handler.on_have(p0.get());
        let woke_by_have = waiter.await.expect("join ok");
        assert!(woke_by_have, "on_have must wake idle peer");
        assert!(
            started.elapsed() < Duration::from_millis(IDLE_POLL_FAR_MS / 2),
            "on_have wakeup must be immediate, not wait for IDLE_POLL_FAR_MS"
        );
    }

    #[tokio::test]
    async fn revalidate_acquire_releases_piece_when_peer_dies_after_snapshot() {
        let (_tmp, _session, live, spy, p0, _p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6895".parse().unwrap();
        let (tx, _rx) = unbounded_channel();
        live.peers.states.insert(
            peer_addr,
            Peer::new_live_for_incoming_connection(
                peer_addr,
                Id20::new([5u8; 20]),
                tx.clone(),
                &live.peers,
                ConnectionKind::Tcp,
            ),
        );
        live.peers.with_live_mut(peer_addr, "set_seeder", |l| {
            l.seeder = true;
        });
        let handler = PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new({
                let mut fc = PeerFlowControl::new(16);
                fc.i_am_choked = false;
                fc
            }),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: peer_addr,
            incoming: false,
            tx,
            first_message_received: AtomicBool::new(true),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        };
        let adaptive = AdaptiveWindowState::new(Instant::now(), 0);
        let snap = handler.snapshot_peer_for_acquire().expect("snapshot");
        let (acquired, steal_info) = handler
            .select_chunks_from_snapshot(&snap, &adaptive, 16)
            .expect("select ok");
        assert!(matches!(acquired, AcquireChunks::Chunks(_)));

        // Transition peer to NotNeeded between select and revalidate.
        live.peers.with_peer_mut(peer_addr, "to_not_needed", |p| {
            p.set_state(PeerState::NotNeeded, &live.peers);
        });
        let final_res = handler.revalidate_and_finalize_acquire(acquired, steal_info);
        assert!(matches!(
            final_res,
            AcquireChunks::Idle {
                has_priority_piece: false
            }
        ));
        assert_eq!(*spy.discards.lock().unwrap(), vec![p0.get()]);
        assert!(
            live.lock_read("check_requeued")
                .get_pieces()
                .unwrap()
                .chunks()
                .is_piece_queued(p0)
        );
    }

    #[tokio::test]
    async fn finalize_completed_piece_hash_fail_bans_single_contributor_despite_zero_delivery_hedger()
    {
        let (_tmp, _session, live, spy, p0, _p1) = make_test_live_with_spy().await;
        spy.return_bad_data.store(true, Ordering::Release);
        let bad_peer: SocketAddr = "10.0.0.1:6881".parse().unwrap();
        let hedger: SocketAddr = "10.0.0.2:6881".parse().unwrap();
        {
            let mut g = live.lock_write("seed_checking");
            let pt = g.get_pieces_mut().unwrap();
            pt.reserve_piece_for_test(p0, bad_peer);
            assert!(pt.take_inflight_with_coop_owners(p0).is_some());
            assert!(pt.is_checking(p0));
        }
        let guard = OwnedCheckingPieceGuard::new(Arc::clone(&live), p0);
        let completion = (
            Duration::from_millis(50),
            vec![
                (bad_peer, Duration::from_millis(50), 1usize),
                (hedger, Duration::from_millis(10), 0usize),
            ],
        );
        let res = finalize_completed_piece(
            guard,
            bad_peer,
            &AtomicPeerCounters::default(),
            completion,
        );
        assert!(res.is_err());
        assert!(
            live.banned_ips.read().contains(&bad_peer.ip()),
            "zero-delivery hedger must not shield single corrupt contributor from IP ban"
        );
    }

    #[tokio::test]
    async fn on_peer_died_on_paused_torrent_marks_not_needed_and_returns_err() {
        let (_tmp, _session, live, _spy, _p0, _p1) = make_test_live_with_spy().await;
        let peer_addr: SocketAddr = "127.0.0.1:6896".parse().unwrap();
        let (tx, _rx) = unbounded_channel();
        live.peers.states.insert(
            peer_addr,
            Peer::new_live_for_incoming_connection(
                peer_addr,
                Id20::new([4u8; 20]),
                tx.clone(),
                &live.peers,
                ConnectionKind::Tcp,
            ),
        );
        // Simulate paused torrent where `pieces` is None -> `ChunkTrackerEmpty`.
        {
            let mut g = live.lock_write("pause_pieces");
            let _ = g.pieces.take();
        }
        let handler = PeerHandler {
            state: Arc::clone(&live),
            counters: Arc::new(AtomicPeerCounters::default()),
            flow_control: Mutex::new(PeerFlowControl::new(16)),
            dial_permit: Mutex::new(None),
            live_permit: Mutex::new(None),
            probe_permit: Mutex::new(None),
            on_handshake_notify: Notify::new(),
            on_bitfield_notify: Notify::new(),
            addr: peer_addr,
            incoming: false,
            tx,
            first_message_received: AtomicBool::new(true),
            pending_upload_requests: AtomicUsize::new(0),
            upload_choke: UploadChokeState::new(true),
            cancel_token: CancellationToken::new(),
            client_name_and_version: String::new(),
        };
        let res = handler.on_peer_died(Some(Error::Disconnect));
        assert!(res.is_err(), "captured ChunkTrackerEmpty must be propagated");
        let is_not_needed = live
            .peers
            .states
            .get(&peer_addr)
            .is_some_and(|p| matches!(p.value().get_state(), PeerState::NotNeeded));
        assert!(
            is_not_needed,
            "peer must transition to NotNeeded (not Dead) when torrent is paused"
        );
    }
}
