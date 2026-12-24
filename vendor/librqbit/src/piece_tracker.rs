//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
    pub last_chunk_at: Instant,
    pub chunks_at_start: usize,
}

const SLOW_DRIP_STEAL_MIN_CHUNKS: usize = 32;
const SLOW_DRIP_STEAL_MIN_ELAPSED: Duration = Duration::from_secs(2);
const SLOW_DRIP_STEAL_MAX_BPS: u64 = 512 * 1024; // 512 KiB/s (~4 Mbit/s)
const PRELOAD_COOP_WINDOW: usize = 18;
const MICRO_HEDGE_FRONTIER_CHUNKS: usize = 8;
const MICRO_HEDGE_AFTER_FAST: Duration = Duration::from_millis(60);
const MICRO_HEDGE_AFTER: Duration = Duration::from_millis(100);

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// Joined an existing cooperative head download rather than stealing exclusive ownership.
    CoopJoined(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Tracks mutable per-chunk hedge assignments separately from immutable co-op ownership
/// and actual first-accepted chunk delivery credit.
#[derive(Debug, Clone)]
struct SharedHeadState {
    slots: Vec<Option<(PeerHandle, Instant)>>,
    owner_started: HashMap<PeerHandle, Instant>,
    delivered_chunks: HashMap<PeerHandle, usize>,
}

impl SharedHeadState {
    #[cfg(test)]
    fn new(slots: Vec<Option<(PeerHandle, Instant)>>) -> Self {
        let mut owner_started = HashMap::new();
        for (owner, sent_at) in slots.iter().flatten() {
            owner_started
                .entry(*owner)
                .and_modify(|earliest| {
                    if *sent_at < *earliest {
                        *earliest = *sent_at;
                    }
                })
                .or_insert(*sent_at);
        }
        Self {
            slots,
            owner_started,
            delivered_chunks: HashMap::new(),
        }
    }
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// Tracks per-chunk assignment, co-op owners, and delivered credit when multiple peers
    /// co-download an urgent streaming piece in parallel.
    shared_head_chunks: HashMap<ValidPieceIndex, SharedHeadState>,
    /// Pieces where co-op download failed hash verification; fall back to single peer.
    no_coop_pieces: HashSet<ValidPieceIndex>,
    /// Pieces undergoing SHA-1 verification.
    checking: HashSet<ValidPieceIndex>,
    /// Pieces waiting for RAM buffers to be discarded before re-entering the queue.
    retiring: HashSet<ValidPieceIndex>,
}

pub type CoopOwnerStat = (PeerHandle, Duration, usize);
pub type CoopCompletion = (Duration, Vec<CoopOwnerStat>);

fn peer_speed_thresholds(default_piece_len: u32) -> (Duration, Duration) {
    let scale_bytes = u64::from(default_piece_len).max(4 * 1024 * 1024);
    let fast_ms = (1200u64.saturating_mul(scale_bytes)) / (4 * 1024 * 1024);
    let slow_ms = (3000u64.saturating_mul(scale_bytes)) / (4 * 1024 * 1024);
    (Duration::from_millis(fast_ms), Duration::from_millis(slow_ms))
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            shared_head_chunks: HashMap::new(),
            no_coop_pieces: HashSet::new(),
            checking: HashSet::new(),
            retiring: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight, checking, and retiring pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys().chain(self.checking).chain(self.retiring) {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    #[allow(dead_code)]
    pub fn acquire_piece<I, P, S>(&mut self, req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        self.acquire_piece_with_filter(req, |_| true)
    }

    pub fn acquire_piece_with_filter<I, P, S, A>(
        &mut self,
        mut req: AcquireRequest<I, P, S>,
        mut allow_piece: A,
    ) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
        A: FnMut(ValidPieceIndex) -> bool,
    {
        let priority_list: Vec<ValidPieceIndex> = req.priority_pieces.by_ref().collect();
        let has_priority = !priority_list.is_empty();

        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0, None) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        for &piece in &priority_list {
            if !self.chunks.is_piece_have(piece)
                && !self.inflight.contains_key(&piece)
                && !self.is_checking(piece)
                && !self.is_retiring(piece)
                && (req.peer_has_piece)(piece)
                && allow_piece(piece)
            {
                return self.reserve_piece(piece, req.peer);
            }
        }

        // Then check naturally ordered queued pieces without allocating the entire queue.
        let found = self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos)
            .find(|&piece| {
                !self.is_checking(piece)
                    && !self.is_retiring(piece)
                    && (req.peer_has_piece)(piece)
                    && allow_piece(piece)
            });

        if let Some(piece) = found {
            return self.reserve_piece(piece, req.peer);
        }

        // 3. Urgent fallback steal on priority pieces (>= 4s or 3x avg) when no unreserved pieces remain
        if has_priority
            && let Some(result) =
                self.try_steal_urgent(&req, &priority_list[..priority_list.len().min(2)], false)
        {
            return result;
        }

        // 4. Try steal with 3x threshold (3s streaming cap/floor so stalled peers don't hold lookahead)
        let cap = has_priority.then_some(Duration::from_millis(3000));
        if let Some(result) = self.try_steal(&req, 3.0, cap) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// Acquires missing chunks for streaming peers.
    ///
    /// When multiple live peers are connected (`coop_multi_peer`), the active urgent pieces
    /// (up to 2 concurrent stream cursors, e.g. Head + Tail MKV Cues probe) use co-operative
    /// chunk striping with 250ms oldest-first hedging so slow peers never stall playback start
    /// or tail-chunk fetches (even on smaller final torrent pieces), while lookahead reservations
    /// scale up to 24 in-flight pieces (naturally bounded by storage `allow_piece_acquire`).
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_streaming_chunks<I, P, S, A, F>(
        &mut self,
        mut req: AcquireRequest<I, P, S>,
        max_chunks: usize,
        coop_multi_peer: bool,
        storage_max_inflight: Option<usize>,
        head_start_chunk: Option<(ValidPieceIndex, u32)>,
        bounded_preload_only: bool,
        mut allow_piece: A,
        already_requested: F,
    ) -> Option<(ValidPieceIndex, Vec<ChunkInfo>, AcquireResult)>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
        A: FnMut(ValidPieceIndex) -> bool,
        F: Fn(&ChunkInfo) -> bool,
    {
        let priority_list: Vec<ValidPieceIndex> = req.priority_pieces.by_ref().collect();
        let lengths = *self.chunks.get_lengths();

        // Co-operative chunk striping for the front 3 urgent streaming pieces so fast peers finish
        // sequential pieces in parallel before the reader reaches them, without starving lookahead.
        let now = Instant::now();
        let head0_incomplete = priority_list
            .first()
            .is_some_and(|&h| !self.chunks.is_piece_have(h));
        let coop_take = if bounded_preload_only {
            PRELOAD_COOP_WINDOW
        } else {
            3
        };
        let urgent_candidates: Vec<(usize, ValidPieceIndex)> = priority_list
            .iter()
            .copied()
            .take(coop_take)
            .enumerate()
            .filter(|&(pos, head)| {
                !self.chunks.is_piece_have(head)
                    && !self.is_checking(head)
                    && !self.is_retiring(head)
                    && (self.inflight.contains_key(&head) || self.chunks.is_piece_queued(head))
                    && !self.no_coop_pieces.contains(&head)
                    && (lengths.chunks_per_piece(head) >= 128 || (coop_multi_peer && pos == 0))
                    && (req.peer_has_piece)(head)
            })
            .collect();

        let (fast_thresh, slow_thresh) = peer_speed_thresholds(lengths.default_piece_length());
        let fast_peer = req.peer_avg_time.is_some_and(|avg| avg <= fast_thresh);
        let slow_peer = req.peer_avg_time.is_some_and(|avg| avg > slow_thresh);

        for (pos, head) in urgent_candidates {
            let head_stalled = self
                .inflight
                .get(&head)
                .is_some_and(|i| i.last_chunk_at.elapsed() >= Duration::from_secs(2));
            if slow_peer
                && coop_multi_peer
                && !head_stalled
                && self.inflight.get(&head).is_some_and(|i| i.peer != req.peer)
            {
                continue;
            }
            let first_reserve = !self.inflight.contains_key(&head);
            if first_reserve
                && storage_max_inflight.is_some_and(|c| self.inflight.len() >= c.max(2))
            {
                continue;
            }
            if !allow_piece(head) {
                continue;
            }
            let hedge_after = if pos == 0 {
                if fast_peer {
                    Duration::from_millis(150)
                } else {
                    Duration::from_millis(250)
                }
            } else {
                Duration::from_millis(800)
            };
            let total_chunks = lengths.chunks_per_piece(head) as usize;
            let min_stripe = if total_chunks >= 24 { 4 } else { 1 };
            let target_stripe = if fast_peer {
                if pos > 0 && head0_incomplete { 64 } else { 96 }
            } else if slow_peer {
                12
            } else if total_chunks <= 64 {
                64
            } else {
                24
            };
            let stripe = target_stripe.min(total_chunks).min(max_chunks).max(min_stripe);

            if !self.shared_head_chunks.contains_key(&head) {
                let existing = self.inflight.get(&head).cloned();
                let mut slots = vec![None; total_chunks];
                let mut owner_started = HashMap::new();
                if !first_reserve && let Some(info) = existing {
                    owner_started.insert(info.peer, info.started);
                    for ci in lengths.iter_chunk_infos(head) {
                        if !self.chunks.is_chunk_downloaded(&ci)
                            && let Some(slot) = slots.get_mut(ci.chunk_index as usize)
                        {
                            *slot = Some((info.peer, info.started));
                        }
                    }
                }
                self.shared_head_chunks.insert(
                    head,
                    SharedHeadState {
                        slots,
                        owner_started,
                        delivered_chunks: HashMap::new(),
                    },
                );
            }

            let shared = self
                .shared_head_chunks
                .get_mut(&head)
                .expect("shared_head_chunks just initialized");
            if shared.slots.len() != total_chunks {
                shared.slots.resize(total_chunks, None);
            }
            let slots = &mut shared.slots;

            let mut picked = Vec::with_capacity(stripe);
            let start_idx = if pos == 0 {
                head_start_chunk
                    .and_then(|(h, sc)| (h == head).then_some((sc as usize) % total_chunks.max(1)))
            } else {
                None
            };

            // Micro-hedge: on pos == 0 with a known playback cursor and non-slow peer,
            // opportunistically duplicate stalled frontier chunks owned by another peer
            // before falling through to Pass 1 up to `stripe`.
            if let Some(sc) = start_idx
                && !slow_peer
            {
                let micro_hedge_after = if fast_peer {
                    MICRO_HEDGE_AFTER_FAST
                } else {
                    MICRO_HEDGE_AFTER
                };
                for ci in lengths
                    .iter_chunk_infos(head)
                    .skip(sc)
                    .chain(lengths.iter_chunk_infos(head).take(sc))
                    .take(MICRO_HEDGE_FRONTIER_CHUNKS)
                {
                    if picked.len() >= stripe {
                        break;
                    }
                    let idx = ci.chunk_index as usize;
                    if !self.chunks.is_chunk_downloaded(&ci)
                        && !already_requested(&ci)
                        && let Some(Some((owner, sent_at))) = slots.get(idx).copied()
                        && owner != req.peer
                        && sent_at.elapsed() >= micro_hedge_after
                    {
                        if let Some(slot) = slots.get_mut(idx) {
                            *slot = Some((req.peer, now));
                        }
                        picked.push(ci);
                    }
                }
            }

            // Pass 1: completely unclaimed and undownloaded chunks (wrap from head_start_chunk on pos == 0)
            let sc = start_idx.unwrap_or(0);
            for ci in lengths
                .iter_chunk_infos(head)
                .skip(sc)
                .chain(lengths.iter_chunk_infos(head).take(sc))
            {
                if picked.len() >= stripe {
                    break;
                }
                let idx = ci.chunk_index as usize;
                if !self.chunks.is_chunk_downloaded(&ci)
                    && slots.get(idx).and_then(|s| *s).is_none()
                    && !already_requested(&ci)
                {
                    if let Some(slot) = slots.get_mut(idx) {
                        *slot = Some((req.peer, now));
                    }
                    picked.push(ci);
                }
            }

            // Pass 2: oldest-first hedged re-requesting of stalled chunks (skip slow peers unless head stalled)
            let hedge_limit = if pos == 0 && !slow_peer {
                stripe.min(48)
            } else {
                stripe.min(24)
            };
            let pass2_budget = hedge_limit
                .saturating_sub(picked.len())
                .min(stripe.saturating_sub(picked.len()));
            if pass2_budget > 0 && picked.len() < stripe && (!slow_peer || head_stalled) {
                let mut candidates: Vec<(Instant, ChunkInfo)> = lengths
                    .iter_chunk_infos(head)
                    .filter_map(|ci| {
                        let idx = ci.chunk_index as usize;
                        if !self.chunks.is_chunk_downloaded(&ci)
                            && !already_requested(&ci)
                            && let Some(Some((_owner, sent_at))) = slots.get(idx).copied()
                            && sent_at != now
                            && sent_at.elapsed() >= hedge_after
                        {
                            Some((sent_at, ci))
                        } else {
                            None
                        }
                    })
                    .collect();
                let key_fn = |&(sent_at, ci): &(Instant, ChunkInfo)| {
                    let far = start_idx.is_some_and(|sc| {
                        ((ci.chunk_index as usize + total_chunks - sc) % total_chunks) >= 32
                    });
                    (far, sent_at)
                };
                if candidates.len() > pass2_budget {
                    candidates.select_nth_unstable_by_key(pass2_budget - 1, key_fn);
                    candidates.truncate(pass2_budget);
                }
                candidates.sort_by_key(key_fn);
                for (_, ci) in candidates.into_iter().take(pass2_budget) {
                    let idx = ci.chunk_index as usize;
                    if let Some(slot) = slots.get_mut(idx) {
                        *slot = Some((req.peer, now));
                    }
                    picked.push(ci);
                }
            }

            if !picked.is_empty() {
                shared.owner_started.entry(req.peer).or_insert(now);
                if first_reserve {
                    self.chunks.reserve_needed_piece(head);
                    let chunks_at_start = self.chunks.downloaded_chunks_count(head);
                    self.inflight.insert(
                        head,
                        InflightPiece {
                            peer: req.peer,
                            started: now,
                            last_chunk_at: now,
                            chunks_at_start,
                        },
                    );
                }
                let kind = if first_reserve {
                    AcquireResult::Reserved(head)
                } else {
                    AcquireResult::CoopJoined(head)
                };
                return Some((head, picked, kind));
            } else if first_reserve {
                self.shared_head_chunks.remove(&head);
            }
        }

        // Scale concurrent lookahead reservations up to 24 in-flight pieces (96 MiB for 4 MiB pieces)
        // so fast peers saturate WAN BDP while near-runway guard keeps slow peers out of indices 3..11.
        let urgent_pending = coop_multi_peer
            && priority_list
                .iter()
                .take(2)
                .any(|&h| !self.chunks.is_piece_have(h));
        let mut max_inflight = priority_list.len().clamp(8, 24);
        if head0_incomplete && coop_multi_peer && !bounded_preload_only {
            max_inflight = max_inflight.min(3);
        }
        if let Some(storage_cap) = storage_max_inflight {
            max_inflight = max_inflight.min(storage_cap.max(2));
        }
        let allow_new_reserve = !urgent_pending || self.inflight.len() < max_inflight;

        let res = if priority_list.is_empty() {
            // Non-streaming fallback when no active reader window exists.
            self.acquire_piece_with_filter(
                AcquireRequest {
                    peer: req.peer,
                    peer_avg_time: req.peer_avg_time,
                    priority_pieces: priority_list.into_iter(),
                    file_priorities: req.file_priorities,
                    file_infos: req.file_infos,
                    peer_has_piece: req.peer_has_piece,
                    can_steal: req.can_steal,
                },
                |p| allow_new_reserve && allow_piece(p),
            )
        } else {
            // Streaming hot path: reserve strictly within the active `priority_list` lookahead
            // window and NEVER scan all `iter_queued_pieces()` (up to tens of thousands of pieces)
            // under the global write lock when peers are idle.
            let mut acquired = None;
            if allow_new_reserve {
                // Keep the near runway (indices 4..12) free of proven slow peers so sequential
                // playback doesn't stall on a 4 MiB piece right after finishing the co-op head.
                let near_skip = if slow_peer && priority_list.len() > 16 {
                    12
                } else {
                    0
                };
                for &piece in priority_list.iter().skip(near_skip) {
                    if !self.chunks.is_piece_have(piece)
                        && self.chunks.is_piece_queued(piece)
                        && !self.inflight.contains_key(&piece)
                        && !self.is_checking(piece)
                        && !self.is_retiring(piece)
                        && (req.peer_has_piece)(piece)
                        && allow_piece(piece)
                    {
                        acquired = Some(self.reserve_piece(piece, req.peer));
                        break;
                    }
                }
            }
            acquired
                .or_else(|| {
                    self.try_steal_urgent(
                        &req,
                        &priority_list[..priority_list.len().min(8)],
                        fast_peer,
                    )
                })
                .or_else(|| self.try_steal(&req, 3.0, Some(Duration::from_millis(5000))))
                .unwrap_or(AcquireResult::NoneAvailable)
        };
        let piece = match res {
            AcquireResult::Reserved(p)
            | AcquireResult::CoopJoined(p)
            | AcquireResult::Stolen { piece: p, .. } => p,
            AcquireResult::NoneAvailable => return None,
        };
        let chunks: Vec<ChunkInfo> = lengths
            .iter_chunk_infos(piece)
            .filter(|ci| !self.chunks.is_chunk_downloaded(ci))
            .collect();
        if chunks.is_empty() {
            if matches!(res, AcquireResult::Reserved(_)) {
                self.inflight.remove(&piece);
                self.chunks.mark_piece_broken_if_not_have(piece);
            }
            return None;
        }
        Some((piece, chunks, res))
    }

    fn try_steal_urgent<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        urgent_heads: &[ValidPieceIndex],
        fast_peer: bool,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        for &piece in urgent_heads {
            if self.shared_head_chunks.contains_key(&piece) {
                continue;
            }
            let Some(info) = self.inflight.get(&piece) else {
                continue;
            };
            if info.peer == req.peer {
                continue;
            }
            let idle_stalled = info.last_chunk_at.elapsed() >= Duration::from_secs(1);
            let elapsed = info.started.elapsed();
            let total_chunks = self.chunks.get_lengths().chunks_per_piece(piece) as usize;
            let slow_drip_stalled = fast_peer
                && total_chunks >= SLOW_DRIP_STEAL_MIN_CHUNKS
                && elapsed >= SLOW_DRIP_STEAL_MIN_ELAPSED
                && {
                    let downloaded = self.chunks.downloaded_chunks_count(piece);
                    let delta_bytes = (downloaded.saturating_sub(info.chunks_at_start) as u64)
                        .saturating_mul(u64::from(librqbit_core::constants::CHUNK_SIZE));
                    delta_bytes.saturating_mul(1000)
                        < u64::try_from(elapsed.as_millis())
                            .unwrap_or(u64::MAX)
                            .saturating_mul(SLOW_DRIP_STEAL_MAX_BPS)
                };
            if !idle_stalled && !slow_drip_stalled {
                continue;
            }
            if !(req.peer_has_piece)(piece) || !(req.can_steal)(piece) {
                continue;
            }
            let old_peer = info.peer;
            let new_chunks_at_start = self.chunks.downloaded_chunks_count(piece);
            if let Some(slot) = self.inflight.get_mut(&piece) {
                let now = Instant::now();
                slot.peer = req.peer;
                slot.started = now;
                slot.last_chunk_at = now;
                slot.chunks_at_start = new_chunks_at_start;
                return Some(AcquireResult::Stolen {
                    piece,
                    from_peer: old_peer,
                });
            }
        }
        None
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        let now = Instant::now();
        let chunks_at_start = self.chunks.downloaded_chunks_count(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: now,
                last_chunk_at: now,
                chunks_at_start,
            },
        );
        AcquireResult::Reserved(piece)
    }

    #[cfg(test)]
    pub(crate) fn reserve_piece_for_test(&mut self, piece: ValidPieceIndex, peer: PeerHandle) {
        self.reserve_piece(piece, peer);
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
        max_elapsed_cap: Option<Duration>,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // Enforce a 3000ms streaming floor on bounded steals so healthy 4 MiB pieces
        // never ping-pong across fast seeders; callers should pass caps >= 3000ms.
        let streaming_floor = Duration::from_millis(3000);
        let min_elapsed = match (req.peer_avg_time, max_elapsed_cap) {
            (Some(my_avg), Some(cap)) => Duration::from_secs_f64(my_avg.as_secs_f64() * threshold)
                .clamp(streaming_floor, cap.max(streaming_floor)),
            (Some(my_avg), None) => Duration::from_secs_f64(my_avg.as_secs_f64() * threshold),
            (None, Some(cap)) => cap.max(streaming_floor),
            (None, None) => return None,
        };

        // Find the slowest non-coop piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(p, info)| info.peer != req.peer && !self.shared_head_chunks.contains_key(*p))
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let new_chunks_at_start = self.chunks.downloaded_chunks_count(piece);
        let info = self.inflight.get_mut(&piece)?;
        let now = Instant::now();
        info.peer = req.peer;
        info.started = now;
        info.last_chunk_at = now;
        info.chunks_at_start = new_chunks_at_start;

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    #[allow(dead_code)]
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        self.shared_head_chunks.remove(&piece);
        let inflight = self.inflight.remove(&piece)?;
        self.checking.insert(piece);
        Some(inflight.started.elapsed())
    }

    /// Removes a completed piece from inflight tracking and returns
    /// `(full_piece_elapsed, vec[(owner, owner_elapsed, owner_chunks)])` so each co-op peer is
    /// credited with its own elapsed time and chunk contribution before cancelling redundant requests.
    pub fn take_inflight_with_coop_owners(
        &mut self,
        piece: ValidPieceIndex,
    ) -> Option<CoopCompletion> {
        let now = Instant::now();
        let owners: Vec<CoopOwnerStat> = if let Some(shared) = self.shared_head_chunks.remove(&piece)
        {
            shared
                .owner_started
                .into_iter()
                .map(|(owner, earliest)| {
                    let chunks = shared.delivered_chunks.get(&owner).copied().unwrap_or(0);
                    (owner, now.saturating_duration_since(earliest), chunks)
                })
                .collect()
        } else {
            Vec::new()
        };
        let inflight = self.inflight.remove(&piece)?;
        self.checking.insert(piece);
        let full_elapsed = now.saturating_duration_since(inflight.started);
        Some((full_elapsed, owners))
    }

    /// Returns true if `piece` is currently undergoing SHA-1 verification.
    pub fn is_checking(&self, piece: ValidPieceIndex) -> bool {
        self.checking.contains(&piece)
    }

    /// Returns true if `piece` is waiting for its RAM buffer to be discarded before re-queueing.
    pub fn is_retiring(&self, piece: ValidPieceIndex) -> bool {
        self.retiring.contains(&piece)
    }

    /// Completes retirement of `piece`, clearing its chunk bits and re-queueing it if not `have`.
    pub fn finish_retiring_piece(&mut self, piece: ValidPieceIndex) {
        if self.retiring.remove(&piece) {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
    }

    /// Removes `piece` from `checking`, returning `true` iff it was actively checking.
    pub fn take_checking(&mut self, piece: ValidPieceIndex) -> bool {
        self.checking.remove(&piece)
    }

    /// Moves `piece` from `checking` into `retiring` iff it is still in `checking`.
    pub fn requeue_checking_piece(&mut self, piece: ValidPieceIndex) -> bool {
        if self.checking.remove(&piece) {
            self.retiring.insert(piece);
            true
        } else {
            false
        }
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.inflight.remove(&piece);
        self.checking.remove(&piece);
        self.retiring.remove(&piece);
        self.shared_head_chunks.remove(&piece);
        self.no_coop_pieces.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - moves piece into `retiring`.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex, was_coop: bool) {
        self.checking.remove(&piece);
        let had_shared = self.shared_head_chunks.remove(&piece).is_some();
        if was_coop || had_shared {
            self.no_coop_pieces.insert(piece);
        }
        self.retiring.insert(piece);
    }

    /// Release all pieces owned by a peer (on peer death), moving them into `retiring`.
    ///
    /// For co-operatively downloaded urgent head pieces, only clears this peer's
    /// uncompleted chunk claims so healthy peers continue finishing the piece.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> Vec<ValidPieceIndex> {
        for shared in self.shared_head_chunks.values_mut() {
            for slot in shared.slots.iter_mut() {
                if matches!(slot, Some((owner, _)) if *owner == peer) {
                    *slot = None;
                }
            }
            shared.owner_started.remove(&peer);
        }

        // Collect non-shared pieces or shared pieces with no remaining active owners,
        // and reassign primary owner deterministically to the earliest surviving owner.
        let mut pieces_to_release = Vec::new();
        for (p, info) in &mut self.inflight {
            if let Some(shared) = self.shared_head_chunks.get(p) {
                if let Some((&next_owner, _)) =
                    shared.owner_started.iter().min_by_key(|&(_, ts)| ts)
                {
                    if info.peer == peer {
                        info.peer = next_owner;
                    }
                } else {
                    pieces_to_release.push(*p);
                }
            } else if info.peer == peer {
                pieces_to_release.push(*p);
            }
        }

        for &piece in &pieces_to_release {
            self.inflight.remove(&piece);
            self.shared_head_chunks.remove(&piece);
            self.retiring.insert(piece);
        }
        pieces_to_release
    }

    /// Returns true if any incomplete in-flight piece fails `keep(piece, elapsed)`.
    pub fn has_abandoned_inflight<F>(&self, mut keep: F) -> bool
    where
        F: FnMut(ValidPieceIndex, Duration) -> bool,
    {
        self.inflight
            .iter()
            .any(|(&p, info)| !self.chunks.is_piece_have(p) && !keep(p, info.started.elapsed()))
    }

    /// Releases incomplete in-flight pieces that fail `keep(piece, elapsed)`, returning
    /// `(piece, owners)` so the caller can discard partial buffers and cancel peer requests.
    pub fn prune_abandoned_inflight<F>(
        &mut self,
        mut keep: F,
    ) -> Vec<(ValidPieceIndex, Vec<PeerHandle>)>
    where
        F: FnMut(ValidPieceIndex, Duration) -> bool,
    {
        let abandoned: Vec<ValidPieceIndex> = self
            .inflight
            .iter()
            .filter(|&(&p, info)| !self.chunks.is_piece_have(p) && !keep(p, info.started.elapsed()))
            .map(|(&p, _)| p)
            .collect();

        let mut pruned = Vec::with_capacity(abandoned.len());
        for piece in abandoned {
            let Some(info) = self.inflight.remove(&piece) else {
                continue;
            };
            let mut owners = vec![info.peer];
            if let Some(shared) = self.shared_head_chunks.remove(&piece) {
                for owner in shared.owner_started.into_keys() {
                    if !owners.contains(&owner) {
                        owners.push(owner);
                    }
                }
            }
            self.no_coop_pieces.remove(&piece);
            self.retiring.insert(piece);
            pruned.push((piece, owners));
        }
        pruned
    }

    // === QUERIES ===

    /// Returns true if an incoming chunk for `piece` from `addr` should be written.
    pub fn can_accept_chunk(&self, piece: ValidPieceIndex, addr: PeerHandle) -> bool {
        if self.shared_head_chunks.contains_key(&piece) && self.inflight.contains_key(&piece) {
            return true;
        }
        self.inflight
            .get(&piece)
            .is_some_and(|info| info.peer == addr)
    }

    /// Get the inflight info for a piece, if it's currently being downloaded.
    #[allow(dead_code)]
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    /// Evicts completed pieces (ignoring any currently in-flight or checking) and re-queues them.
    pub fn evict_pieces(&mut self, pieces: &[ValidPieceIndex], file_infos: &FileInfos) -> u64 {
        let non_inflight: Vec<ValidPieceIndex> = pieces
            .iter()
            .copied()
            .filter(|p| {
                !self.inflight.contains_key(p)
                    && !self.checking.contains(p)
                    && !self.retiring.contains(p)
            })
            .collect();
        for piece in &non_inflight {
            self.no_coop_pieces.remove(piece);
        }
        self.chunks.evict_pieces(&non_inflight, file_infos)
    }

    /// Snapshot of currently in-flight piece indices.
    pub fn inflight_piece_ids(&self) -> Vec<u32> {
        self.inflight.keys().map(|p| p.get()).collect()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    #[allow(dead_code)]
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.mark_chunk_downloaded_from(piece, None)
    }

    /// Mark a chunk as downloaded, crediting `from_peer` when the chunk was first accepted
    /// on a shared co-op piece (without inserting unsolicited peers into `owner_started`).
    pub fn mark_chunk_downloaded_from(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
        from_peer: Option<PeerHandle>,
    ) -> Option<ChunkMarkingResult> {
        let res = self.chunks.mark_chunk_downloaded(piece);
        if matches!(
            res,
            Some(ChunkMarkingResult::NotCompleted | ChunkMarkingResult::Completed)
        ) && let Some(valid_idx) = self.chunks.get_lengths().validate_piece_index(piece.index)
        {
            if let Some(inflight) = self.inflight.get_mut(&valid_idx) {
                inflight.last_chunk_at = Instant::now();
            }
            if let (Some(peer), Some(shared)) =
                (from_peer, self.shared_head_chunks.get_mut(&valid_idx))
            {
                *shared.delivered_chunks.entry(peer).or_insert(0) += 1;
            }
        }
        res
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check: piece enters `retiring` until RAM buffer is discarded.
        tracker.mark_piece_hash_failed(piece, false);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        assert!(tracker.is_retiring(piece));
        // Must not be re-reservable while retiring.
        let blocked = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece,
            can_steal: |_| true,
        });
        assert!(matches!(blocked, AcquireResult::NoneAvailable));

        tracker.finish_retiring_piece(piece);
        assert!(!tracker.is_retiring(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released.len(), 2);
        assert!(tracker.is_retiring(piece_a1));
        assert!(tracker.is_retiring(piece_a2));
        for p in released {
            tracker.finish_retiring_piece(p);
        }
        assert!(!tracker.is_retiring(piece_a1));
        assert!(!tracker.is_retiring(piece_a2));
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    #[test]
    fn test_streaming_skips_full_queue_scan_and_respects_steal_floor() {
        let num_pieces = 25_000u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let mut tracker = PieceTracker::new(chunks);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *tracker.chunks().get_lengths();

        let priority: Vec<_> = (0..250)
            .filter_map(|i| lengths.validate_piece_index(i))
            .collect();

        let p0 = lengths.validate_piece_index(0).unwrap();

        // While head0 (p0) is incomplete in co-op mode, inflight is capped tightly to 3 pieces.
        for idx in 0..3u8 {
            let res = tracker.acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(idx + 1),
                    peer_avg_time: Some(Duration::from_millis(100)),
                    priority_pieces: priority.iter().copied(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |p| p.get() < 250,
                |_| false,
            );
            assert!(res.is_some());
        }
        assert!(
            tracker
                .acquire_streaming_chunks(
                    AcquireRequest {
                        peer: peer(50),
                        peer_avg_time: Some(Duration::from_millis(100)),
                        priority_pieces: priority.iter().copied(),
                        file_priorities: &file_priorities,
                        file_infos: &file_infos,
                        peer_has_piece: |_| true,
                        can_steal: |_| true,
                    },
                    256,
                    true,
                    None,
                    None,
                    false,
                    |p| p.get() < 250,
                    |_| false,
                )
                .is_none(),
            "inflight must stay <= 3 while head0 is incomplete"
        );

        // Once head0 (p0) completes, lookahead expands back up to 24 concurrent inflight slots.
        assert!(tracker.take_inflight_with_coop_owners(p0).is_some());
        tracker.mark_piece_hash_ok(p0);

        for idx in 3..25u8 {
            let res = tracker.acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(idx + 1),
                    peer_avg_time: Some(Duration::from_millis(100)),
                    priority_pieces: priority.iter().copied(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |p| p.get() < 250,
                |_| false,
            );
            assert!(res.is_some());
        }

        // An idle 13th peer must NOT scan out-of-window pieces (`250..25_000`) and must NOT
        // immediately steal healthy < 2000ms pieces even when `peer_avg_time` is 100ms.
        let mut allow_calls = 0usize;
        let idle = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(99),
                peer_avg_time: Some(Duration::from_millis(100)),
                priority_pieces: priority.iter().copied(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            256,
            true,
            None,
            None,
            false,
            |p| {
                allow_calls += 1;
                assert!(p.get() < 250, "scanned out-of-window piece {}", p.get());
                p.get() < 250
            },
            |_| false,
        );
        assert!(idle.is_none());
        assert!(allow_calls <= 3, "unexpected extra allow calls when 24 inflight full: {allow_calls}");
    }

    #[test]
    fn test_streaming_skips_piece_undergoing_hash_check() {
        let num_pieces = 10u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let mut tracker = PieceTracker::new(chunks);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *tracker.chunks().get_lengths();

        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();
        let priority = vec![p0, p1];

        let first = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                priority_pieces: priority.iter().copied(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            256,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(matches!(first, Some((p, _, AcquireResult::Reserved(_))) if p == p0));
        assert!(tracker.take_inflight_with_coop_owners(p0).is_some());

        // While p0 is undergoing SHA-1 check (not inflight, not queued, not have yet),
        // another peer must skip p0 and acquire p1 without re-inserting p0 into inflight.
        let second = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: None,
                priority_pieces: priority.iter().copied(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            256,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(matches!(second, Some((p, _, AcquireResult::Reserved(_))) if p == p1));
        assert!(!tracker.is_inflight(p0));

        tracker.mark_piece_hash_ok(p0);
        assert!(!tracker.is_inflight(p0));
        assert!(tracker.evict_pieces(&[p0], &file_infos) > 0);
        assert!(!tracker.chunks().is_piece_have(p0));
    }

    #[test]
    fn test_fast_peer_grabs_full_1mib_piece_stripe() {
        // 1 MiB piece = 64 * 16 KiB chunks
        let lengths = Lengths::new(4 * 1024 * 1024, 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "1m.mkv".into(),
            offset_in_torrent: 0,
            len: 4 * 1024 * 1024,
            piece_range: 0..4,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let priority: Vec<_> = (0..4).filter_map(|i| lengths.validate_piece_index(i)).collect();

        let (_, chunks, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: Some(Duration::from_millis(50)),
                    priority_pieces: priority.iter().copied(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .expect("acquired stripe");
        assert_eq!(chunks.len(), 64);
    }

    #[test]
    fn test_large_piece_cold_peer_stripe_is_24_and_coop_elapsed_per_owner() {
        // 8 MiB piece = 512 * 16 KiB chunks
        let lengths = Lengths::new(16 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "8m.mkv".into(),
            offset_in_torrent: 0,
            len: 16 * 1024 * 1024,
            piece_range: 0..2,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let priority: Vec<_> = (0..2).filter_map(|i| lengths.validate_piece_index(i)).collect();

        let (p0, chunks1, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: priority.iter().copied(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .expect("cold peer acquires 24-chunk stripe");
        assert_eq!(chunks1.len(), 24);

        let (_, chunks2, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(50)),
                    priority_pieces: priority.iter().copied(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .expect("fast co-op peer acquires 96-chunk stripe");
        assert_eq!(chunks2.len(), 96);

        let buf = vec![0u8; librqbit_core::constants::CHUNK_SIZE as usize];
        for ci in &chunks1 {
            let _ = tracker.mark_chunk_downloaded_from(
                &Piece::from_data(ci.piece_index.get(), ci.offset, &buf),
                Some(peer(1)),
            );
        }
        for ci in &chunks2 {
            let _ = tracker.mark_chunk_downloaded_from(
                &Piece::from_data(ci.piece_index.get(), ci.offset, &buf),
                Some(peer(2)),
            );
        }

        let (_, owners) = tracker
            .take_inflight_with_coop_owners(p0)
            .expect("coop owners");
        assert_eq!(owners.len(), 2);
        assert!(owners.iter().any(|&(h, _, c)| h == peer(1) && c == 24));
        assert!(owners.iter().any(|&(h, _, c)| h == peer(2) && c == 96));

        // Late-join peer taking only 2 chunks must report chunk count < 8 for minimum-threshold filtering.
        let p1 = priority[1];
        let _ = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(3),
                peer_avg_time: None,
                priority_pieces: vec![p1].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            2,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        let (_, owners_p1) = tracker
            .take_inflight_with_coop_owners(p1)
            .expect("p1 owners");
        assert!(owners_p1.iter().any(|&(h, _, c)| h == peer(3) && c < 8));
    }

    #[test]
    fn mark_piece_hash_failed_records_no_coop_after_last_coop_chunk_completed() {
        let lengths = Lengths::new(16 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "coop-fail.mkv".into(),
            offset_in_torrent: 0,
            len: 16 * 1024 * 1024,
            piece_range: 0..2,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let p0 = lengths.validate_piece_index(0).unwrap();

        // Fail with was_coop=true even when shared_head_chunks was already emptied.
        tracker.mark_piece_hash_failed(p0, true);
        assert!(tracker.no_coop_pieces.contains(&p0));
        assert!(tracker.is_retiring(p0));
        tracker.finish_retiring_piece(p0);

        // Peer 1 reserves p0; peer 2 tries to co-op join p0 -> must not join p0.
        let (res_p, _, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |p| p == p0,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .expect("peer 1 reserves failed piece");
        assert_eq!(res_p, p0);

        let second = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: None,
                priority_pieces: vec![p0].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |p| p == p0,
                can_steal: |_| false,
            },
            24,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(second.is_none(), "no_coop_pieces must block co-op join");
    }

    #[test]
    fn release_pieces_owned_by_releases_shared_piece_after_both_coop_peers_die() {
        let lengths = Lengths::new(16 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "coop-die.mkv".into(),
            offset_in_torrent: 0,
            len: 16 * 1024 * 1024,
            piece_range: 0..2,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let p0 = lengths.validate_piece_index(0).unwrap();

        let (acq1, _, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |p| p == p0,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq1, p0);

        let (acq2, _, res2) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |p| p == p0,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq2, p0);
        assert!(matches!(res2, AcquireResult::CoopJoined(_)));

        // Primary owner (peer 1) dies while peer 2 still has slots -> p0 stays inflight owned by peer 2.
        assert!(tracker.release_pieces_owned_by(peer(1)).is_empty());
        assert!(tracker.is_inflight(p0));

        // Second owner (peer 2) dies -> last co-op owner gone, so p0 must be released (not orphaned!).
        let released = tracker.release_pieces_owned_by(peer(2));
        assert_eq!(released, vec![p0]);
        assert!(!tracker.is_inflight(p0));
        assert!(tracker.is_retiring(p0));
        tracker.finish_retiring_piece(p0);
        assert!(!tracker.is_retiring(p0));

        let (acq3, _, res3) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(3),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |p| p == p0,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq3, p0);
        assert!(matches!(res3, AcquireResult::Reserved(_)));
    }

    #[test]
    fn test_head_start_chunk_wrap_and_pass2_nearest_32() {
        // 4 MiB piece = 256 * 16 KiB chunks.
        let lengths = Lengths::new(8 * 1024 * 1024, 4 * 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "wrap.mkv".into(),
            offset_in_torrent: 0,
            len: 8 * 1024 * 1024,
            piece_range: 0..2,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let p0 = lengths.validate_piece_index(0).unwrap();

        // Pass 1 with head_start_chunk = Some((p0, 240)) wraps around chunk 255 -> 0..
        let (_, c1, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                Some((p0, 240)),
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        let idxs1: Vec<u32> = c1.iter().map(|c| c.chunk_index).collect();
        let expected_wrap: Vec<u32> = (240..256).chain(0..8).collect();
        assert_eq!(idxs1, expected_wrap);

        // Claim remaining chunks via peer(2) with older timestamp on chunk 100 (far from sc=20)
        // and slightly newer timestamp on chunk 30 (outside 8-chunk micro-hedge frontier, within 32 of sc=20).
        let now = Instant::now();
        let slots = &mut tracker.shared_head_chunks.get_mut(&p0).unwrap().slots;
        for (i, slot) in slots.iter_mut().enumerate() {
            if slot.is_none() {
                let ts = if i == 100 {
                    now - Duration::from_secs(5)
                } else if i == 30 {
                    now - Duration::from_secs(1)
                } else {
                    now - Duration::from_millis(50) // not yet >= 150ms/250ms hedge_after
                };
                *slot = Some((peer(2), ts));
            }
        }

        // Pass 2 for peer(3) at head_start_chunk = (p0, 20) must prioritize chunk 30 (dist < 32)
        // ahead of older chunk 100 (dist >= 32).
        let (_, c3, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(3),
                    peer_avg_time: Some(Duration::from_millis(100)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                Some((p0, 20)),
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(c3.len(), 2);
        assert_eq!(c3[0].chunk_index, 30);
        assert_eq!(c3[1].chunk_index, 100);
    }

    #[test]
    fn test_slow_peer_skipped_on_other_coop_head_allowed_on_unowned_or_own() {
        let lengths = Lengths::new(8 * 1024 * 1024, 4 * 1024 * 1024).unwrap();
        let have = BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let selected = BF::from_boxed_slice(vec![0xFFu8; 1].into_boxed_slice());
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "slow.mkv".into(),
            offset_in_torrent: 0,
            len: 8 * 1024 * 1024,
            piece_range: 0..2,
            attrs: Default::default(),
        }];
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let file_priorities = make_default_file_priorities(&file_infos);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        // Slow peer can reserve unowned head p0.
        let (acq0, _, res0) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: Some(Duration::from_secs(5)),
                    priority_pieces: vec![p0, p1].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq0, p0);
        assert!(matches!(res0, AcquireResult::Reserved(_)));

        // Slow peer(1) can still acquire more chunks on its OWN p0.
        let (acq_own, _, res_own) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: Some(Duration::from_secs(5)),
                    priority_pieces: vec![p0, p1].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq_own, p0);
        assert!(matches!(res_own, AcquireResult::CoopJoined(_)));

        // Different slow peer(2) must skip p0 (owned by peer(1)) and reserve p1 instead.
        let (acq_other, _, res_other) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_secs(5)),
                    priority_pieces: vec![p0, p1].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                24,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(acq_other, p1);
        assert!(matches!(res_other, AcquireResult::Reserved(_)));
    }

    #[test]
    fn test_try_steal_urgent_chunk_idle_1s_spares_fed_2s_piece() {
        let num_pieces = 4u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let mut tracker = PieceTracker::new(chunks);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *tracker.chunks().get_lengths();
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        // Reserve p0 and p1 via non-coop reserve_piece (e.g. simulating pieces not in shared_head_chunks).
        tracker.reserve_piece(p0, peer(1));
        tracker.reserve_piece(p1, peer(2));

        let now = Instant::now();
        // p0 is 2s old since `started`, but `last_chunk_at` is fresh (100ms ago) -> spared!
        if let Some(ip0) = tracker.inflight.get_mut(&p0) {
            ip0.started = now - Duration::from_secs(2);
            ip0.last_chunk_at = now - Duration::from_millis(100);
        }
        // p1 has `last_chunk_at` >= 1s idle -> stolen!
        if let Some(ip1) = tracker.inflight.get_mut(&p1) {
            ip1.started = now - Duration::from_millis(1100);
            ip1.last_chunk_at = now - Duration::from_millis(1100);
        }

        let req = AcquireRequest {
            peer: peer(3),
            peer_avg_time: Some(Duration::from_millis(100)),
            priority_pieces: vec![p0, p1].into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        };
        let stolen = tracker.try_steal_urgent(&req, &[p0, p1], false);
        assert!(
            matches!(stolen, Some(AcquireResult::Stolen { piece, from_peer }) if piece == p1 && from_peer == peer(2)),
            "must spare fed 2s-old p0 and steal >=1s-idle p1, got {stolen:?}"
        );
        let ip1_after = tracker.get_inflight(p1).unwrap();
        assert_eq!(ip1_after.peer, peer(3));
        assert!(ip1_after.started.elapsed() < Duration::from_millis(200));
        assert!(ip1_after.last_chunk_at.elapsed() < Duration::from_millis(200));
    }

    #[test]
    fn test_try_steal_refreshes_last_chunk_at_against_urgent_resteal() {
        let num_pieces = 2u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let mut tracker = PieceTracker::new(chunks);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *tracker.chunks().get_lengths();
        let p0 = lengths.validate_piece_index(0).unwrap();

        tracker.reserve_piece(p0, peer(1));
        let stale = Instant::now() - Duration::from_secs(5);
        if let Some(ip0) = tracker.inflight.get_mut(&p0) {
            ip0.started = stale;
            ip0.last_chunk_at = stale;
        }

        let steal_req = AcquireRequest {
            peer: peer(2),
            peer_avg_time: Some(Duration::from_millis(100)),
            priority_pieces: vec![p0].into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        };
        let stolen = tracker.try_steal(&steal_req, 2.0, Some(Duration::from_secs(4)));
        assert!(
            matches!(stolen, Some(AcquireResult::Stolen { piece, from_peer }) if piece == p0 && from_peer == peer(1)),
            "expected try_steal to steal p0 from peer(1), got {stolen:?}"
        );

        let ip0_after = tracker.get_inflight(p0).unwrap();
        assert_eq!(ip0_after.peer, peer(2));
        assert!(ip0_after.started.elapsed() < Duration::from_millis(200));
        assert!(ip0_after.last_chunk_at.elapsed() < Duration::from_millis(200));

        let urgent_req = AcquireRequest {
            peer: peer(3),
            peer_avg_time: Some(Duration::from_millis(100)),
            priority_pieces: vec![p0].into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        };
        let resteal = tracker.try_steal_urgent(&urgent_req, &[p0], false);
        assert!(
            resteal.is_none(),
            "try_steal_urgent must not immediately re-steal freshly stolen piece, got {resteal:?}"
        );
    }

    #[test]
    fn test_speed_thresholds_scale_with_large_pieces() {
        assert_eq!(
            peer_speed_thresholds(16 * 1024),
            (Duration::from_millis(1200), Duration::from_millis(3000))
        );
        assert_eq!(
            peer_speed_thresholds(4 * 1024 * 1024),
            (Duration::from_millis(1200), Duration::from_millis(3000))
        );
        assert_eq!(
            peer_speed_thresholds(16 * 1024 * 1024),
            (Duration::from_millis(4800), Duration::from_millis(12000))
        );
        assert_eq!(
            peer_speed_thresholds(32 * 1024 * 1024),
            (Duration::from_millis(9600), Duration::from_millis(24000))
        );

        // A 6 s EMA peer on a 16 MiB piece is NOT slow (threshold is 12 s), so it co-op joins another peer's head.
        let piece_len = 16 * 1024 * 1024u32;
        let num_pieces = 2u32;
        let total_len = piece_len as u64 * num_pieces as u64;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "large.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities = make_default_file_priorities(&file_infos);
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        let first = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: Some(Duration::from_secs(6)),
                    priority_pieces: vec![p0, p1].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(first.0, p0);

        let second = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_secs(6)),
                    priority_pieces: vec![p0, p1].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        assert_eq!(second.0, p0);
        assert!(matches!(second.2, AcquireResult::CoopJoined(p) if p == p0));
    }

    #[test]
    fn test_coop_pass2_recovers_aborted_own_slot_and_stalled_head_allows_slow_peer() {
        let piece_len = 4 * 1024 * 1024u32;
        let num_pieces = 2u32;
        let total_len = piece_len as u64 * num_pieces as u64;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test4m.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities = make_default_file_priorities(&file_infos);
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        // Reserve p0 for peer(1) and mark all slots owned by peer(1) with aged timestamp (1 s ago).
        tracker.reserve_piece(p0, peer(1));
        let aged = Instant::now() - Duration::from_secs(1);
        let total_chunks = lengths.chunks_per_piece(p0) as usize;
        tracker
            .shared_head_chunks
            .insert(p0, SharedHeadState::new(vec![Some((peer(1), aged)); total_chunks]));

        // Peer(1) calls again: chunk 0 is still actively requested, chunks >= 1 were aborted (already_requested == false).
        // Pass 2 must recover peer(1)'s own aged unrequested slots while skipping chunk 0.
        let recovered = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(1),
                    peer_avg_time: Some(Duration::from_millis(500)),
                    priority_pieces: vec![p0, p1].into_iter(),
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
                |ci| ci.chunk_index == 0,
            )
            .unwrap();
        assert_eq!(recovered.0, p0);
        assert!(matches!(recovered.2, AcquireResult::CoopJoined(p) if p == p0));
        assert!(
            recovered.1.iter().all(|ci| ci.chunk_index != 0),
            "active chunk 0 must be skipped"
        );
        assert!(
            !recovered.1.is_empty(),
            "aborted own slots must be recovered in Pass 2"
        );

        // Now mark p0 as stalled (>= 2 s since last_chunk_at) and verify a slow_peer (> 3 s) can hedge p0.
        if let Some(ip0) = tracker.inflight.get_mut(&p0) {
            ip0.last_chunk_at = Instant::now() - Duration::from_secs(3);
        }
        let slow_hedged = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_secs(5)),
                    priority_pieces: vec![p0, p1].into_iter(),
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
                |ci| ci.chunk_index == 0,
            )
            .unwrap();
        assert_eq!(slow_hedged.0, p0);
        assert!(matches!(slow_hedged.2, AcquireResult::CoopJoined(p) if p == p0));
        assert!(!slow_hedged.1.is_empty());
    }

    #[test]
    fn into_chunks_and_checking_gate_requeue_and_prevent_stale_finalize() {
        let num_pieces = 3u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let lengths = *chunks.get_lengths();
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        // (a) take_inflight_with_coop_owners inserts into `checking` and `into_chunks()` requeues it.
        let mut tracker = PieceTracker::new(chunks);
        tracker.reserve_piece(p0, peer(1));
        assert!(tracker.take_inflight_with_coop_owners(p0).is_some());
        assert!(tracker.checking.contains(&p0));
        let paused_chunks = tracker.into_chunks();
        assert!(paused_chunks.is_piece_queued(p0));

        // (b) take_checking returns true once and false on a duplicate/stale call.
        let mut tracker2 = PieceTracker::new(paused_chunks);
        tracker2.reserve_piece(p0, peer(1));
        assert!(tracker2.take_inflight_with_coop_owners(p0).is_some());
        assert!(tracker2.take_checking(p0));
        assert!(!tracker2.take_checking(p0));

        // (c) requeue_checking_piece moves from `checking` into `retiring`, is idempotent,
        // and finish_retiring_piece restores the piece to the queue.
        tracker2.reserve_piece(p1, peer(2));
        assert!(tracker2.take_inflight_with_coop_owners(p1).is_some());
        assert!(tracker2.requeue_checking_piece(p1));
        assert!(tracker2.is_retiring(p1));
        assert!(!tracker2.chunks().is_piece_queued(p1));
        assert!(!tracker2.requeue_checking_piece(p1));
        tracker2.finish_retiring_piece(p1);
        assert!(!tracker2.is_retiring(p1));
        assert!(tracker2.chunks().is_piece_queued(p1));
    }

    #[test]
    fn test_preload_mode_allows_more_than_three_inflight_while_head0_incomplete() {
        let num_pieces = 16u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *chunks.get_lengths();
        let priority_list: Vec<ValidPieceIndex> = (0..10)
            .map(|i| lengths.validate_piece_index(i).unwrap())
            .collect();

        // Playback mode (`bounded_preload_only = false`) caps inflight at <= 3 while head0 incomplete.
        let mut playback = PieceTracker::new(chunks);
        for p in 1..=3u8 {
            let _ = playback.acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(p),
                    peer_avg_time: None,
                    priority_pieces: priority_list.clone().into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            );
        }
        assert!(playback.inflight_count() <= 3);
        let fourth_pb = playback.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(4),
                peer_avg_time: None,
                priority_pieces: priority_list.clone().into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            256,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(fourth_pb.is_none());

        // Bounded preload mode (`bounded_preload_only = true`) scales past 3 inflight pieces.
        let chunks2 = make_test_chunk_tracker(num_pieces);
        let mut preload = PieceTracker::new(chunks2);
        for p in 1..=6u8 {
            let res = preload.acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(p),
                    peer_avg_time: None,
                    priority_pieces: priority_list.clone().into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                256,
                true,
                None,
                None,
                true,
                |_| true,
                |_| false,
            );
            assert!(res.is_some(), "preload peer {p} should acquire a piece");
        }
        assert!(
            preload.inflight_count() > 3,
            "bounded preload must scale past 3 inflight pieces, got {}",
            preload.inflight_count()
        );
    }

    #[test]
    fn test_try_steal_urgent_steals_slow_drip_4mib_piece_only_for_fast_peer_and_spares_healthy_mid_seeder()
    {
        use librqbit_core::constants::CHUNK_SIZE;
        use peer_binary_protocol::Piece;

        let piece_len = 4 * 1024 * 1024u32;
        let num_pieces = 2u32;
        let total_len = piece_len as u64 * num_pieces as u64;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        selected.get_mut(0..num_pieces as usize).unwrap().fill(true);
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "4m.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let buf = [0u8; CHUNK_SIZE as usize];
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();

        // p0: 160 total chunks downloaded, chunks_at_start = 150 -> delta = 10 chunks (~64 KiB/s over 2.5s).
        for c in 0..160u32 {
            chunks.mark_chunk_downloaded(&Piece::from_data(0, c * CHUNK_SIZE, &buf));
        }
        // p1: 160 total chunks downloaded, chunks_at_start = 0 -> delta = 160 chunks (~1 MiB/s over 2.5s).
        for c in 0..160u32 {
            chunks.mark_chunk_downloaded(&Piece::from_data(1, c * CHUNK_SIZE, &buf));
        }

        let mut tracker = PieceTracker::new(chunks);
        let now = Instant::now();
        tracker.reserve_piece(p0, peer(1));
        tracker.reserve_piece(p1, peer(2));
        if let Some(ip0) = tracker.inflight.get_mut(&p0) {
            ip0.started = now - Duration::from_millis(2500);
            ip0.last_chunk_at = now - Duration::from_millis(50);
            ip0.chunks_at_start = 150;
        }
        if let Some(ip1) = tracker.inflight.get_mut(&p1) {
            ip1.started = now - Duration::from_millis(2500);
            ip1.last_chunk_at = now - Duration::from_millis(50);
            ip1.chunks_at_start = 0;
        }

        let req = AcquireRequest {
            peer: peer(3),
            peer_avg_time: Some(Duration::from_millis(100)),
            priority_pieces: vec![p0, p1].into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        };

        // Slow/unproven peer must NOT steal slow-drip p0.
        assert!(tracker.try_steal_urgent(&req, &[p0], false).is_none());
        // Healthy mid-seeder p1 must be spared even for fast_peer.
        assert!(tracker.try_steal_urgent(&req, &[p1], true).is_none());
        // Fast peer MUST steal slow-drip p0 and refresh chunks_at_start.
        let stolen = tracker.try_steal_urgent(&req, &[p0], true);
        assert!(matches!(
            stolen,
            Some(AcquireResult::Stolen { piece, from_peer }) if piece == p0 && from_peer == peer(1)
        ));
        assert_eq!(tracker.get_inflight(p0).unwrap().chunks_at_start, 160);
    }

    #[test]
    fn checking_piece_cannot_be_re_reserved_after_update_only_files() {
        let num_pieces = 1u32;
        let chunks = make_test_chunk_tracker(num_pieces);
        let file_infos = make_test_file_infos(num_pieces);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = *chunks.get_lengths();
        let p0 = lengths.validate_piece_index(0).unwrap();

        let mut tracker = PieceTracker::new(chunks);
        tracker.reserve_piece(p0, peer(1));
        assert!(tracker.take_inflight_with_coop_owners(p0).is_some());
        assert!(tracker.is_checking(p0));

        // Deselect then re-select file 0 so update_only_files sees !prev_selected && selected and requeues p0.
        tracker
            .update_only_files(&file_infos, &HashSet::new())
            .expect("deselect file 0");
        tracker
            .update_only_files(&file_infos, &HashSet::from([0]))
            .expect("re-select file 0");
        assert!(tracker.chunks().is_piece_queued(p0));

        // Neither streaming nor non-streaming acquire may re-reserve or co-op join p0.
        let streaming = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: None,
                priority_pieces: vec![p0].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            64,
            true,
            None,
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(
            streaming.is_none(),
            "checking piece must not be re-reserved by acquire_streaming_chunks"
        );

        let non_streaming = tracker.acquire_piece_with_filter(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: None,
                priority_pieces: vec![p0].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            |_| true,
        );
        assert!(
            matches!(non_streaming, AcquireResult::NoneAvailable),
            "checking piece must not be re-reserved by acquire_piece_with_filter, got {non_streaming:?}"
        );
    }

    #[test]
    fn test_coop_pass2_select_nth_matches_ordered_top_hedge() {
        let piece_len = 4 * 1024 * 1024u32;
        let num_pieces = 1u32;
        let total_len = piece_len as u64;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        selected.set(0, true);
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "4m.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities = make_default_file_priorities(&file_infos);
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let total_chunks = lengths.chunks_per_piece(p0) as usize;
        assert_eq!(total_chunks, 256);

        let base = Instant::now() - Duration::from_secs(10);
        let start_idx = 10usize;
        let hedge_limit = 48usize;

        // Seed shared_head_chunks with chunks claimed by peer(1); keep the 8-chunk micro-hedge
        // frontier fresh so this test isolates Pass 2 select_nth_unstable_by_key ordering.
        tracker.reserve_piece(p0, peer(1));
        let fresh_now = Instant::now();
        let mut expected_candidates = Vec::with_capacity(total_chunks);
        let mut slots = vec![None; total_chunks];
        for ci in lengths.iter_chunk_infos(p0) {
            let idx = ci.chunk_index as usize;
            let in_frontier = ((idx + total_chunks - start_idx) % total_chunks)
                < MICRO_HEDGE_FRONTIER_CHUNKS;
            if in_frontier {
                slots[idx] = Some((peer(1), fresh_now));
            } else {
                let age_ms = ((ci.chunk_index as u64 * 37) % 1000) * 5;
                let sent_at = base + Duration::from_millis(age_ms);
                slots[idx] = Some((peer(1), sent_at));
                expected_candidates.push((sent_at, ci));
            }
        }
        tracker
            .shared_head_chunks
            .insert(p0, SharedHeadState::new(slots));

        let key_fn = |&(sent_at, ci): &(Instant, ChunkInfo)| {
            let far = ((ci.chunk_index as usize + total_chunks - start_idx) % total_chunks) >= 32;
            (far, sent_at)
        };
        expected_candidates.sort_by_key(key_fn);
        expected_candidates.truncate(hedge_limit);
        let expected_ids: Vec<u32> = expected_candidates
            .into_iter()
            .map(|(_, ci)| ci.chunk_index)
            .collect();

        // Drive real acquire_streaming_chunks Pass 2 with fast peer(2) and head_start_chunk = (p0, 10).
        let (got_piece, got_chunks, got_kind) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| true,
                },
                96,
                true,
                None,
                Some((p0, start_idx as u32)),
                false,
                |_| true,
                |_| false,
            )
            .expect("Pass 2 must return hedged chunks");
        assert_eq!(got_piece, p0);
        assert!(matches!(got_kind, AcquireResult::CoopJoined(p) if p == p0));
        let got_ids: Vec<u32> = got_chunks.into_iter().map(|ci| ci.chunk_index).collect();
        assert_eq!(got_ids.len(), hedge_limit);
        assert_eq!(got_ids, expected_ids);
    }

    fn make_test_tracker_256(num_pieces: u32) -> (PieceTracker, Lengths, FileInfos, FilePriorities) {
        let piece_len = 4 * 1024 * 1024u32;
        let total_len = piece_len as u64 * num_pieces as u64;
        let lengths = Lengths::new(total_len, piece_len).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "4m.mkv".into(),
            offset_in_torrent: 0,
            len: total_len,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];
        let file_priorities = make_default_file_priorities(&file_infos);
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        (PieceTracker::new(chunks), lengths, file_infos, file_priorities)
    }

    #[test]
    fn bounded_preload_only_coops_pos_ge_3_and_honors_storage_max_inflight() {
        let (mut tracker, lengths, file_infos, file_priorities) = make_test_tracker_256(10);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let p1 = lengths.validate_piece_index(1).unwrap();
        let p2 = lengths.validate_piece_index(2).unwrap();
        let p3 = lengths.validate_piece_index(3).unwrap();
        let p4 = lengths.validate_piece_index(4).unwrap();

        // Reserve p0..p3 so p3 is at pos == 3 and inflight.len() == 4.
        tracker.reserve_piece(p0, peer(1));
        tracker.reserve_piece(p1, peer(1));
        tracker.reserve_piece(p2, peer(1));
        tracker.reserve_piece(p3, peer(1));

        // Seed unclaimed shared_head_chunks on p3 so a joining peer has chunks to pick.
        let total = lengths.chunks_per_piece(p3) as usize;
        tracker
            .shared_head_chunks
            .insert(p3, SharedHeadState::new(vec![None; total]));

        // With bounded_preload_only = false, pos == 3 is outside urgent window (take(3)),
        // so peer(2) must not CoopJoin p3 when p0..p2 have no unclaimed slots.
        let mut slots_full = vec![Some((peer(1), Instant::now())); total];
        for p in [p0, p1, p2] {
            tracker
                .shared_head_chunks
                .insert(p, SharedHeadState::new(slots_full.clone()));
        }
        let non_preload = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: Some(Duration::from_millis(200)),
                priority_pieces: vec![p0, p1, p2, p3, p4].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| false,
            },
            64,
            true,
            Some(4),
            None,
            false,
            |_| true,
            |_| false,
        );
        assert!(
            !matches!(non_preload, Some((p, _, AcquireResult::CoopJoined(_))) if p == p3),
            "bounded_preload_only=false must not coop-join pos >= 3"
        );

        // With bounded_preload_only = true, peer(2) must CoopJoin p3 even at inflight.len() == cap.
        let preload_join = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0, p1, p2, p3, p4].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                64,
                true,
                Some(4),
                None,
                true,
                |_| true,
                |_| false,
            )
            .expect("bounded_preload_only=true must coop-join p3");
        assert_eq!(preload_join.0, p3);
        assert!(matches!(preload_join.2, AcquireResult::CoopJoined(p) if p == p3));

        // First-reserve on p4 at pos == 4 must be blocked by storage_max_inflight = Some(4).
        slots_full.iter_mut().for_each(|s| *s = Some((peer(1), Instant::now())));
        tracker
            .shared_head_chunks
            .insert(p3, SharedHeadState::new(slots_full));
        let capped = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: Some(Duration::from_millis(200)),
                priority_pieces: vec![p0, p1, p2, p3, p4].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| false,
            },
            64,
            true,
            Some(4),
            None,
            true,
            |_| true,
            |_| false,
        );
        assert!(
            capped.is_none(),
            "first_reserve must honor storage_max_inflight cap"
        );
    }

    #[test]
    fn micro_hedge_duplicates_stalled_frontier_and_tops_up_pass1() {
        let (mut tracker, lengths, file_infos, file_priorities) = make_test_tracker_256(2);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let total = lengths.chunks_per_piece(p0) as usize;
        let now = Instant::now();

        let seed_slots = |owner: PeerHandle, age: Duration, unclaimed_from: usize| {
            let mut slots = vec![None; total];
            for slot in slots.iter_mut().take(unclaimed_from) {
                *slot = Some((owner, now - age));
            }
            slots
        };

        tracker.reserve_piece(p0, peer(1));

        // 1. At 20ms (< 60ms fast threshold): micro-hedge silent, only unclaimed Pass 1 picked.
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(1), Duration::from_millis(20), 4)));
        let (_, picked_20, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .expect("Pass 1 chunks");
        assert!(picked_20.iter().all(|c| c.chunk_index >= 4));

        // 2. Fast peer at 70ms (>= 60ms): duplicates frontier 0..4 and tops up from Pass 1 (4..8).
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(1), Duration::from_millis(70), 4)));
        let (_, picked_fast, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .expect("micro-hedge + Pass 1");
        let ids_fast: Vec<u32> = picked_fast.iter().map(|c| c.chunk_index).collect();
        assert_eq!(ids_fast, vec![0, 1, 2, 3, 4, 5, 6, 7]);

        // 3. Unknown-speed peer at 110ms (>= 100ms): duplicates frontier 0..4 and tops up.
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(1), Duration::from_millis(110), 4)));
        let (_, picked_unk, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: None,
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .expect("unknown-speed micro-hedge");
        assert_eq!(
            picked_unk.iter().map(|c| c.chunk_index).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4, 5, 6, 7]
        );

        // 4. Slow peer: skipped (only unclaimed Pass 1 or head skip).
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(1), Duration::from_millis(200), 4)));
        let picked_slow = tracker.acquire_streaming_chunks(
            AcquireRequest {
                peer: peer(2),
                peer_avg_time: Some(Duration::from_secs(60)),
                priority_pieces: vec![p0].into_iter(),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| false,
            },
            8,
            true,
            None,
            Some((p0, 0)),
            false,
            |_| true,
            |_| false,
        );
        assert!(picked_slow.is_none());

        // 5. Own chunks: never micro-hedged.
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(2), Duration::from_millis(200), 4)));
        let (_, picked_own, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .expect("own chunks skip micro-hedge");
        assert!(picked_own.iter().all(|c| c.chunk_index >= 4));

        // 6. head_start_chunk == None: micro-hedge silent, only unclaimed Pass 1 picked.
        tracker.shared_head_chunks.insert(p0, SharedHeadState::new(seed_slots(peer(1), Duration::from_millis(200), 4)));
        let (_, picked_none, _) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                None,
                false,
                |_| true,
                |_| false,
            )
            .expect("no cursor skips micro-hedge");
        assert!(picked_none.iter().all(|c| c.chunk_index >= 4));
    }

    #[test]
    fn micro_hedge_tops_up_pass2_when_no_unclaimed_chunks_remain() {
        let (mut tracker, lengths, file_infos, file_priorities) = make_test_tracker_256(1);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let total = lengths.chunks_per_piece(p0) as usize;
        assert_eq!(total, 256);

        let now = Instant::now();
        tracker.reserve_piece(p0, peer(1));
        let mut slots = vec![None; total];
        for (i, slot) in slots.iter_mut().enumerate() {
            let age = if i < 4 {
                Duration::from_millis(70)
            } else if i < 8 {
                Duration::from_millis(10)
            } else {
                Duration::from_millis(500)
            };
            *slot = Some((peer(1), now - age));
        }
        tracker
            .shared_head_chunks
            .insert(p0, SharedHeadState::new(slots));

        let (got_piece, got_chunks, got_kind) = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: peer(2),
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                64,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .expect("micro-hedge + Pass 2 top-up");
        assert_eq!(got_piece, p0);
        assert!(matches!(got_kind, AcquireResult::CoopJoined(p) if p == p0));
        let ids: Vec<u32> = got_chunks.iter().map(|c| c.chunk_index).collect();
        assert_eq!(ids.len(), 48);
        assert_eq!(&ids[..4], &[0, 1, 2, 3]);
        assert!(ids[4..].iter().all(|&id| id >= 8));
        let unique: HashSet<u32> = ids.iter().copied().collect();
        assert_eq!(
            unique.len(),
            48,
            "must not duplicate chunks across micro-hedge and Pass 2"
        );
    }

    #[test]
    fn duplicate_mark_chunk_downloaded_does_not_bump_last_chunk_at() {
        let (mut tracker, lengths, _file_infos, _file_priorities) = make_test_tracker_256(1);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let buf = vec![0u8; librqbit_core::constants::CHUNK_SIZE as usize];
        tracker.reserve_piece(p0, peer(1));

        assert!(matches!(
            tracker.mark_chunk_downloaded(&Piece::from_data(0, 0, &buf)),
            Some(ChunkMarkingResult::NotCompleted)
        ));
        let old_ts = Instant::now() - Duration::from_secs(5);
        tracker.inflight.get_mut(&p0).unwrap().last_chunk_at = old_ts;

        assert!(matches!(
            tracker.mark_chunk_downloaded(&Piece::from_data(0, 0, &buf)),
            Some(ChunkMarkingResult::PreviouslyCompleted)
        ));
        assert_eq!(
            tracker.inflight.get(&p0).unwrap().last_chunk_at,
            old_ts,
            "duplicate chunk must not bump last_chunk_at"
        );
    }

    #[test]
    fn hedged_piece_retains_original_owner_for_cancel_and_credits_only_deliveries() {
        let buf = vec![0u8; librqbit_core::constants::CHUNK_SIZE as usize];
        let run_case = |deliver_peer: PeerHandle, expected_a: usize, expected_b: usize| {
            let (mut tracker, lengths, file_infos, file_priorities) = make_test_tracker_256(1);
            let p0 = lengths.validate_piece_index(0).unwrap();
            let a = peer(1);
            let b = peer(2);
            let c_unsolicited = peer(3);

            // A claims 0..8
            let (_, picked_a, _) = tracker
                .acquire_streaming_chunks(
                    AcquireRequest {
                        peer: a,
                        peer_avg_time: Some(Duration::from_millis(200)),
                        priority_pieces: vec![p0].into_iter(),
                        file_priorities: &file_priorities,
                        file_infos: &file_infos,
                        peer_has_piece: |_| true,
                        can_steal: |_| false,
                    },
                    8,
                    true,
                    None,
                    Some((p0, 0)),
                    false,
                    |_| true,
                    |_| false,
                )
                .expect("A picks 0..8");
            assert_eq!(picked_a.len(), 8);

            // Age A's slots past micro-hedge threshold so B hedges 0..8.
            let aged = Instant::now() - Duration::from_millis(120);
            let shared = tracker.shared_head_chunks.get_mut(&p0).unwrap();
            for s in shared.slots.iter_mut().take(8).flatten() {
                s.1 = aged;
            }
            let (_, picked_b, _) = tracker
                .acquire_streaming_chunks(
                    AcquireRequest {
                        peer: b,
                        peer_avg_time: Some(Duration::from_millis(200)),
                        priority_pieces: vec![p0].into_iter(),
                        file_priorities: &file_priorities,
                        file_infos: &file_infos,
                        peer_has_piece: |_| true,
                        can_steal: |_| false,
                    },
                    8,
                    true,
                    None,
                    Some((p0, 0)),
                    false,
                    |_| true,
                    |_| false,
                )
                .expect("B hedges 0..8");
            assert_eq!(
                picked_b.iter().map(|c| c.chunk_index).collect::<Vec<_>>(),
                (0..8).collect::<Vec<_>>()
            );

            // Deliver chunks 0..8 from `deliver_peer`, plus 1 unsolicited chunk 8 from peer(3).
            for idx in 0..8u32 {
                let _ = tracker.mark_chunk_downloaded_from(
                    &Piece::from_data(0, idx * librqbit_core::constants::CHUNK_SIZE, &buf),
                    Some(deliver_peer),
                );
            }
            let _ = tracker.mark_chunk_downloaded_from(
                &Piece::from_data(0, 8 * librqbit_core::constants::CHUNK_SIZE, &buf),
                Some(c_unsolicited),
            );

            let (_, owners) = tracker.take_inflight_with_coop_owners(p0).expect("owners");
            let a_stat = owners.iter().find(|&&(h, _, _)| h == a).expect("A retained");
            let b_stat = owners.iter().find(|&&(h, _, _)| h == b).expect("B retained");
            assert_eq!(a_stat.2, expected_a);
            assert_eq!(b_stat.2, expected_b);
            assert!(
                !owners.iter().any(|&(h, _, _)| h == c_unsolicited),
                "unsolicited peer delivery must not enter owner_started"
            );
        };

        // (a) A delivers -> A=8, B=0
        run_case(peer(1), 8, 0);
        // (b) B delivers -> B=8, A=0
        run_case(peer(2), 0, 8);

        // Non-shared piece returns empty coop_owners for single-peer full credit.
        let (mut tracker, lengths, _, _) = make_test_tracker_256(1);
        let p0 = lengths.validate_piece_index(0).unwrap();
        tracker.reserve_piece(p0, peer(1));
        let (_, owners) = tracker.take_inflight_with_coop_owners(p0).expect("non-shared");
        assert!(owners.is_empty());
    }

    #[test]
    fn hedged_piece_prune_cancels_all_owners_and_hedger_death_preserves_original() {
        let (mut tracker, lengths, file_infos, file_priorities) = make_test_tracker_256(1);
        let p0 = lengths.validate_piece_index(0).unwrap();
        let a = peer(1);
        let b = peer(2);

        let _ = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: a,
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .unwrap();
        let aged = Instant::now() - Duration::from_millis(120);
        for s in tracker.shared_head_chunks.get_mut(&p0).unwrap().slots.iter_mut().take(8).flatten() {
            s.1 = aged;
        }
        let _ = tracker
            .acquire_streaming_chunks(
                AcquireRequest {
                    peer: b,
                    peer_avg_time: Some(Duration::from_millis(200)),
                    priority_pieces: vec![p0].into_iter(),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: |_| true,
                    can_steal: |_| false,
                },
                8,
                true,
                None,
                Some((p0, 0)),
                false,
                |_| true,
                |_| false,
            )
            .unwrap();

        // B dies: A remains owner and piece stays inflight.
        assert!(tracker.release_pieces_owned_by(b).is_empty());
        assert_eq!(tracker.get_inflight(p0).unwrap().peer, a);

        // Add B and C with B strictly earlier than C, then kill primary owner A.
        let c = peer(3);
        let t_b = Instant::now() - Duration::from_millis(50);
        let t_c = t_b + Duration::from_millis(10);
        {
            let shared = tracker.shared_head_chunks.get_mut(&p0).unwrap();
            shared.owner_started.insert(b, t_b);
            shared.owner_started.insert(c, t_c);
        }
        assert!(tracker.release_pieces_owned_by(a).is_empty());
        assert_eq!(
            tracker.get_inflight(p0).unwrap().peer,
            b,
            "primary-owner death must reassign to earliest remaining owner"
        );

        // Prune: all remaining owners (B and C) are returned for cancellation.
        let pruned = tracker.prune_abandoned_inflight(|_, _| false);
        assert_eq!(pruned.len(), 1);
        assert!(pruned[0].1.contains(&b));
        assert!(pruned[0].1.contains(&c));
    }
}
