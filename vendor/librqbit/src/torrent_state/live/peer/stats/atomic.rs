use std::{
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};

static MONOTONIC_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

pub(crate) fn monotonic_now_ms() -> u64 {
    let elapsed_ms = u64::try_from(MONOTONIC_EPOCH.elapsed().as_millis()).unwrap_or(u64::MAX);
    elapsed_ms.saturating_add(1)
}

#[derive(Default, Debug)]
pub(crate) struct PeerCountersAtomic {
    pub fetched_bytes: AtomicU64,
    pub uploaded_bytes: AtomicU64,
    pub total_time_connecting_ms: AtomicU64,
    pub incoming_connections: AtomicU32,
    pub outgoing_connection_attempts: AtomicU32,
    pub outgoing_connections: AtomicU32,
    pub errors: AtomicU32,
    pub fetched_chunks: AtomicU32,
    pub downloaded_and_checked_pieces: AtomicU32,
    pub downloaded_and_checked_bytes: AtomicU64,
    pub total_piece_download_ms: AtomicU64,
    pub ema_piece_ms: AtomicU64,
    pub last_useful_at_ms: AtomicU64,
    pub times_stolen_from_me: AtomicU32,
    pub times_i_stole: AtomicU32,
}

impl PeerCountersAtomic {
    pub(crate) fn record_useful_chunk(&self) {
        self.last_useful_at_ms
            .store(monotonic_now_ms(), Ordering::Release);
    }

    pub(crate) fn on_piece_completed(&self, piece_len: u64, elapsed: Duration) {
        #[allow(clippy::cast_possible_truncation)]
        let elapsed_ms = elapsed.as_millis() as u64;
        self.total_piece_download_ms
            .fetch_add(elapsed_ms, Ordering::Release);
        self.downloaded_and_checked_pieces
            .fetch_add(1, Ordering::Release);
        self.downloaded_and_checked_bytes
            .fetch_add(piece_len, Ordering::Relaxed);

        let sample_ms = elapsed_ms.max(1);
        let _ = self
            .ema_piece_ms
            .try_update(Ordering::AcqRel, Ordering::Acquire, |prev| {
                let next = if prev == 0 {
                    sample_ms
                } else {
                    (prev.saturating_mul(4).saturating_add(sample_ms) / 5).max(1)
                };
                Some(next)
            });
    }

    pub(crate) fn average_piece_download_time(&self) -> Option<Duration> {
        let ema = self.ema_piece_ms.load(Ordering::Acquire);
        if ema == 0 {
            return None;
        }
        Some(Duration::from_millis(ema))
    }
}

fn backoff() -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(Duration::from_secs(10))
        .with_factor(6.)
        .with_jitter()
        .with_max_delay(Duration::from_secs(3600))
        .with_total_delay(Some(Duration::from_secs(86400)))
        .without_max_times()
        .build()
}

#[derive(Debug)]
pub(crate) struct PeerStats {
    pub counters: Arc<PeerCountersAtomic>,
    pub backoff: ExponentialBackoff,
}

impl Default for PeerStats {
    fn default() -> Self {
        Self {
            counters: Arc::new(Default::default()),
            backoff: backoff(),
        }
    }
}

impl PeerStats {
    pub fn reset_backoff(&mut self) {
        self.backoff = backoff();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ema_piece_download_time_seeds_converges_clamps_and_keeps_totals() {
        let counters = PeerCountersAtomic::default();
        assert_eq!(counters.average_piece_download_time(), None);

        // Clamps 0ms sample to 1ms while keeping total_piece_download_ms at 0.
        counters.on_piece_completed(1024, Duration::from_millis(0));
        assert_eq!(
            counters.average_piece_download_time(),
            Some(Duration::from_millis(1))
        );
        assert_eq!(counters.total_piece_download_ms.load(Ordering::Acquire), 0);

        // Fresh counters: seed on first sample (500ms).
        let counters = PeerCountersAtomic::default();
        counters.on_piece_completed(1024, Duration::from_millis(500));
        assert_eq!(
            counters.average_piece_download_time(),
            Some(Duration::from_millis(500))
        );

        // Step change fast -> slow (500ms -> 5000ms) converges within 4-5 pieces.
        for _ in 0..5 {
            counters.on_piece_completed(1024, Duration::from_millis(5000));
        }
        let fast_to_slow = counters.average_piece_download_time().unwrap().as_millis();
        assert!(
            fast_to_slow >= 3400,
            "expected fast->slow EMA >= 3400ms after 5 samples, got {fast_to_slow}ms"
        );

        // Step change slow -> fast (5000ms -> 500ms) converges within 4-5 pieces.
        let counters2 = PeerCountersAtomic::default();
        counters2.on_piece_completed(1024, Duration::from_millis(5000));
        for _ in 0..5 {
            counters2.on_piece_completed(1024, Duration::from_millis(500));
        }
        let slow_to_fast = counters2.average_piece_download_time().unwrap().as_millis();
        assert!(
            slow_to_fast <= 2000,
            "expected slow->fast EMA <= 2000ms after 5 samples, got {slow_to_fast}ms"
        );
        assert_eq!(
            counters2.total_piece_download_ms.load(Ordering::Acquire),
            5000 + 5 * 500
        );
        assert_eq!(
            counters2
                .downloaded_and_checked_pieces
                .load(Ordering::Acquire),
            6
        );
    }
}
