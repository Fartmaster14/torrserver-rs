#![forbid(unsafe_code)]

use std::{
    collections::VecDeque,
    fmt::Write as _,
    fs::File,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use axum::{Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use bytes::Bytes;
use clap::Parser;
use reqwest::Client;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Semaphore,
    task::JoinSet,
};

const DEFAULT_REAL_MAGNET: &str = "magnet:?xt=urn:btih:566081c25fc25dc850ad7b3616f1af4a9bcb9734&dn=rutor.info_%D0%9E%D0%B1%D0%B8%D1%82%D0%B5%D0%BB%D1%8C+%D0%B7%D0%BB%D0%B0+%2F+Resident+Evil+%282026%29+WEB-DL+1080p+%D0%BE%D1%82+EniaHD+%7C+D+%7C+MovieDalen&tr=udp://opentor.net:6969&tr=http://retracker.local/announce";
const BENCH_CACHE_BYTES: i64 = 64 * 1024 * 1024;
const SYNTH_PIECE_LEN: usize = 1024 * 1024;
const SYNTH_READ_LIMIT_BYTES: usize = 128 * 1024 * 1024;
const SEEK_CHUNK_BYTES: usize = 256 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "bench_compare",
    about = "Go TorrServer vs Rust torrserver-rs comparative benchmark"
)]
struct BenchArgs {
    /// Path to original Go TorrServer binary.
    #[arg(long, default_value = "dist/TorrServer-windows-amd64.exe")]
    go_bin: PathBuf,

    /// Path to Rust torrserver-rs binary.
    #[arg(long, default_value = "dist/torrserver-rs-windows-amd64.exe")]
    rs_bin: PathBuf,

    /// Synthetic loopback test file size in MiB.
    #[arg(long, default_value_t = 512)]
    synth_mb: usize,

    /// Real magnet link to benchmark after synthetic suite.
    #[arg(long, default_value = DEFAULT_REAL_MAGNET)]
    real_magnet: String,

    /// Skip the live internet real-magnet benchmark.
    #[arg(long, default_value_t = false)]
    skip_real: bool,

    /// Timeout in seconds for real-magnet metadata & stream phases.
    #[arg(long, default_value_t = 45)]
    real_timeout_secs: u64,

    /// Number of synthetic benchmark iterations to execute per binary (reports median + min..max).
    #[arg(long, default_value_t = 3)]
    iterations: usize,

    /// Output Markdown report path.
    #[arg(long, default_value = "BENCHMARK_RESULTS.md")]
    out_md: PathBuf,

    /// Run the deterministic multi-peer swarm suite instead of synthetic+real-magnet suites.
    #[arg(long, default_value_t = false)]
    swarm: bool,

    /// Seed for swarm composition (identical swarm for every binary).
    #[arg(long, default_value_t = 42)]
    swarm_seed: u64,

    /// Swarm iterations per binary (both cache profiles per iteration).
    #[arg(long, default_value_t = 2)]
    swarm_iterations: usize,

    /// Paced-playback segment duration in seconds (phase B).
    #[arg(long, default_value_t = 30)]
    swarm_playback_secs: u64,

    /// Optional third binary for a 3-way swarm comparison.
    #[arg(long)]
    third_bin: Option<PathBuf>,

    /// Display label for the optional third binary.
    #[arg(long, default_value = "Rust-B")]
    third_label: String,

    /// Run the opt-in 70s idle-reader pause/resume test in --swarm mode.
    #[arg(long, default_value_t = false)]
    pause_test: bool,

    /// Run the opt-in >=90s slow-drip preemption test in --swarm mode.
    #[arg(long, default_value_t = false)]
    preempt_test: bool,
}

struct TempWorkspace {
    path: PathBuf,
}

impl TempWorkspace {
    fn new(prefix: &str) -> anyhow::Result<Self> {
        let unique = format!(
            "torrserver-bench-{prefix}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let path = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&path)
            .with_context(|| format!("failed to create temp dir {}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn shutdown_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.shutdown_and_wait();
    }
}

#[derive(Debug, Clone)]
struct ApiPerf {
    requests: usize,
    concurrency: usize,
    total_ms: f64,
    rps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

#[derive(Debug, Clone)]
struct SynthPerf {
    file_mb: usize,
    streamed_mb: usize,
    play_ttfb_ms: f64,
    sustained_mbps: f64,
    seek_count: usize,
    seek_avg_ttfb_ms: f64,
    seek_p95_ttfb_ms: f64,
    peak_rss_mib: f64,
    avg_cpu_pct: f64,
    peak_cpu_pct: f64,
    cpu_ms: u64,
    data_verified: bool,
}

#[derive(Debug, Clone)]
struct RealMagnetPerf {
    attempted: bool,
    ok: bool,
    note: String,
    resolve_ms: Option<f64>,
    file_size_mib: Option<f64>,
    play_ttfb_ms: Option<f64>,
    burst_mbps: Option<f64>,
    seek_avg_ttfb_ms: Option<f64>,
    peers_play: Option<(i64, i64, i64)>,
    peers_end: Option<(i64, i64, i64)>,
    peak_rss_mib: f64,
    avg_cpu_pct: f64,
}

#[derive(Debug, Clone)]
struct MetricStats {
    median: f64,
    min: f64,
    max: f64,
}

impl MetricStats {
    fn from_samples(samples: &[f64]) -> Self {
        let mut sorted = samples.to_vec();
        sorted.sort_by(|a, b| a.total_cmp(b));
        if sorted.is_empty() {
            return Self {
                median: 0.0,
                min: 0.0,
                max: 0.0,
            };
        }
        let mid = sorted.len() / 2;
        let median = if sorted.len().is_multiple_of(2) {
            (sorted[mid - 1] + sorted[mid]) * 0.5
        } else {
            sorted[mid]
        };
        Self {
            median,
            min: sorted[0],
            max: sorted[sorted.len() - 1],
        }
    }

    fn fmt_range(&self, decimals: usize, suffix: &str) -> String {
        if (self.max - self.min).abs() < 1e-6 {
            format!("{:.decimals$}{suffix}", self.median)
        } else {
            format!(
                "{:.decimals$}{suffix} ({:.decimals$}..{:.decimals$})",
                self.median, self.min, self.max
            )
        }
    }
}

#[derive(Debug, Clone)]
struct SynthSummary {
    iterations: usize,
    streamed_mb: usize,
    seek_count: usize,
    play_ttfb_ms: MetricStats,
    sustained_mbps: MetricStats,
    seek_avg_ttfb_ms: MetricStats,
    seek_p95_ttfb_ms: MetricStats,
    peak_rss_mib: MetricStats,
    avg_cpu_pct: MetricStats,
    peak_cpu_pct: MetricStats,
    cpu_ms: MetricStats,
    all_verified: bool,
    runs: Vec<SynthPerf>,
}

impl SynthSummary {
    fn from_runs(runs: Vec<SynthPerf>) -> Self {
        let iterations = runs.len();
        let streamed_mb = runs.first().map(|r| r.streamed_mb).unwrap_or(0);
        let seek_count = runs.first().map(|r| r.seek_count).unwrap_or(0);
        let collect = |f: fn(&SynthPerf) -> f64| -> MetricStats {
            let vals: Vec<f64> = runs.iter().map(f).collect();
            MetricStats::from_samples(&vals)
        };
        Self {
            iterations,
            streamed_mb,
            seek_count,
            play_ttfb_ms: collect(|r| r.play_ttfb_ms),
            sustained_mbps: collect(|r| r.sustained_mbps),
            seek_avg_ttfb_ms: collect(|r| r.seek_avg_ttfb_ms),
            seek_p95_ttfb_ms: collect(|r| r.seek_p95_ttfb_ms),
            peak_rss_mib: collect(|r| r.peak_rss_mib),
            avg_cpu_pct: collect(|r| r.avg_cpu_pct),
            peak_cpu_pct: collect(|r| r.peak_cpu_pct),
            cpu_ms: collect(|r| r.cpu_ms as f64),
            all_verified: runs.iter().all(|r| r.data_verified),
            runs,
        }
    }
}

#[derive(Debug, Clone)]
struct ServerReport {
    label: String,
    version: String,
    binary_bytes: u64,
    startup_ms: f64,
    idle_rss_mib: f64,
    api: ApiPerf,
    synth: SynthSummary,
    real: RealMagnetPerf,
}

#[derive(Clone)]
struct TrackerState {
    peer_compact: Vec<u8>,
}

async fn tracker_announce(State(state): State<TrackerState>) -> impl IntoResponse {
    // BEP-3 compact peer dictionary: d8:intervali30e5:peers6:<ip4><port_be>e
    let mut body = Vec::with_capacity(32 + state.peer_compact.len());
    body.extend_from_slice(b"d8:intervali30e5:peers");
    body.extend_from_slice(format!("{}:", state.peer_compact.len()).as_bytes());
    body.extend_from_slice(&state.peer_compact);
    body.push(b'e');
    (StatusCode::OK, body)
}

fn free_loopback_port() -> anyhow::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind ephemeral loopback port")?;
    Ok(listener.local_addr()?.port())
}

fn deterministic_pattern_chunk(offset: usize, buf: &mut [u8]) {
    for (idx, b) in buf.iter_mut().enumerate() {
        let pos = (offset + idx) as u64;
        let x = pos.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (pos >> 17);
        *b = (x >> 24) as u8;
    }
}

fn create_synthetic_torrent_bundle(
    file_name: &str,
    size_bytes: usize,
    announce_url: &str,
) -> (Bytes, [u8; 20], usize) {
    create_torrent_bundle_plen(file_name, size_bytes, announce_url, SYNTH_PIECE_LEN)
}

fn create_torrent_bundle_plen(
    file_name: &str,
    size_bytes: usize,
    announce_url: &str,
    piece_len: usize,
) -> (Bytes, [u8; 20], usize) {
    let mut piece_buf = vec![0u8; piece_len];
    let num_pieces = size_bytes.div_ceil(piece_len);
    let mut pieces_sha1 = Vec::with_capacity(num_pieces * 20);

    let mut offset = 0usize;
    while offset < size_bytes {
        let take = (size_bytes - offset).min(piece_len);
        let slice = &mut piece_buf[..take];
        deterministic_pattern_chunk(offset, slice);
        pieces_sha1.extend_from_slice(&Sha1::digest(slice));
        offset += take;
    }

    // Build single-file bencode dict sorted keys: announce + info(length, name, piece length, pieces)
    let mut info = Vec::new();
    info.push(b'd');
    info.extend_from_slice(format!("6:lengthi{size_bytes}e").as_bytes());
    info.extend_from_slice(format!("4:name{}:{file_name}", file_name.len()).as_bytes());
    info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
    info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
    info.extend_from_slice(&pieces_sha1);
    info.push(b'e');

    let info_hash_arr: [u8; 20] = Sha1::digest(&info).into();

    let mut torrent = Vec::with_capacity(64 + announce_url.len() + info.len());
    torrent.push(b'd');
    torrent
        .extend_from_slice(format!("8:announce{}:{announce_url}", announce_url.len()).as_bytes());
    torrent.extend_from_slice(b"4:info");
    torrent.extend_from_slice(&info);
    torrent.push(b'e');

    (Bytes::from(torrent), info_hash_arr, num_pieces)
}

fn detect_local_ipv4() -> Ipv4Addr {
    if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0")
        && sock.connect("1.1.1.1:80").is_ok()
        && let Ok(SocketAddr::V4(addr)) = sock.local_addr()
        && !addr.ip().is_loopback()
    {
        return *addr.ip();
    }
    Ipv4Addr::LOCALHOST
}

async fn start_local_tracker(seeder_port: u16) -> anyhow::Result<String> {
    let ip_bytes = detect_local_ipv4().octets();
    let port_bytes = seeder_port.to_be_bytes();
    let mut peer_compact = Vec::with_capacity(6);
    peer_compact.extend_from_slice(&ip_bytes);
    peer_compact.extend_from_slice(&port_bytes);

    let app = Router::new()
        .route("/announce", get(tracker_announce))
        .with_state(TrackerState { peer_compact });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(format!("http://{addr}/announce"))
}

async fn serve_bep3_connection(
    mut stream: TcpStream,
    info_hash: [u8; 20],
    num_pieces: usize,
    size_bytes: usize,
    outbound_initiator: bool,
) {
    let _ = stream.set_nodelay(true);
    let mut our_hs = [0u8; 68];
    our_hs[0] = 19;
    our_hs[1..20].copy_from_slice(b"BitTorrent protocol");
    our_hs[28..48].copy_from_slice(&info_hash);
    our_hs[48..68].copy_from_slice(b"-TS0100-benchseeder1");

    let mut peer_hs = [0u8; 68];
    if outbound_initiator {
        if stream.write_all(&our_hs).await.is_err() {
            return;
        }
        if stream.read_exact(&mut peer_hs).await.is_err() {
            return;
        }
    } else {
        if stream.read_exact(&mut peer_hs).await.is_err() {
            return;
        }
        if stream.write_all(&our_hs).await.is_err() {
            return;
        }
    }

    if &peer_hs[1..20] != b"BitTorrent protocol" || peer_hs[28..48] != info_hash {
        return;
    }

    // Send Bitfield (all pieces present) + Unchoke
    let bf_len = num_pieces.div_ceil(8);
    let mut bf_msg = Vec::with_capacity(5 + bf_len);
    bf_msg.extend_from_slice(&((1 + bf_len) as u32).to_be_bytes());
    bf_msg.push(5);
    bf_msg.resize(5 + bf_len, 0xFF);
    let rem = num_pieces % 8;
    if rem != 0 && bf_len > 0 {
        bf_msg[4 + bf_len] = !((1u8 << (8 - rem)) - 1);
    }
    if stream.write_all(&bf_msg).await.is_err() {
        return;
    }

    let unchoke = [0u8, 0, 0, 1, 1];
    if stream.write_all(&unchoke).await.is_err() {
        return;
    }

    let mut rx_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut pending: VecDeque<(usize, usize, usize)> = VecDeque::new();
    let mut tmp = [0u8; 4096];
    let mut send_buf = Vec::with_capacity(64 * 1024);

    loop {
        // Non-blocking drain of all queued requests and cancellations before replying.
        loop {
            match stream.try_read(&mut tmp) {
                Ok(0) => return,
                Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => return,
            }
        }

        let mut consumed = 0usize;
        while rx_buf.len().saturating_sub(consumed) >= 4 {
            let msg_len = u32::from_be_bytes([
                rx_buf[consumed],
                rx_buf[consumed + 1],
                rx_buf[consumed + 2],
                rx_buf[consumed + 3],
            ]) as usize;
            if msg_len > 2 * 1024 * 1024 {
                return;
            }
            if rx_buf.len() - consumed < 4 + msg_len {
                break;
            }
            let msg = &rx_buf[consumed + 4..consumed + 4 + msg_len];
            if msg.len() >= 13 && (msg[0] == 6 || msg[0] == 8) {
                let piece_idx = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]) as usize;
                let begin = u32::from_be_bytes([msg[5], msg[6], msg[7], msg[8]]) as usize;
                let req_len = u32::from_be_bytes([msg[9], msg[10], msg[11], msg[12]]) as usize;
                if msg[0] == 6 {
                    pending.push_back((piece_idx, begin, req_len));
                } else {
                    pending.retain(|&(p, b, l)| !(p == piece_idx && b == begin && l == req_len));
                }
            }
            consumed += 4 + msg_len;
        }
        if consumed > 0 {
            rx_buf.drain(..consumed);
        }

        if let Some((piece_idx, begin, req_len)) = pending.pop_front() {
            let abs_off = piece_idx
                .saturating_mul(SYNTH_PIECE_LEN)
                .saturating_add(begin);
            if abs_off.saturating_add(req_len) > size_bytes || req_len > 256 * 1024 {
                continue;
            }

            let frame_len = (9 + req_len) as u32;
            send_buf.resize(13 + req_len, 0);
            send_buf[0..4].copy_from_slice(&frame_len.to_be_bytes());
            send_buf[4] = 7; // Piece
            send_buf[5..9].copy_from_slice(&(piece_idx as u32).to_be_bytes());
            send_buf[9..13].copy_from_slice(&(begin as u32).to_be_bytes());
            deterministic_pattern_chunk(abs_off, &mut send_buf[13..]);

            if stream.write_all(&send_buf).await.is_err() {
                break;
            }
        } else {
            let n = match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            rx_buf.extend_from_slice(&tmp[..n]);
        }
    }
}

struct Bep3Seeder {
    info_hash: [u8; 20],
    num_pieces: usize,
    size_bytes: usize,
}

async fn start_local_seeder(
    file_name: &str,
    size_bytes: usize,
) -> anyhow::Result<(Arc<Bep3Seeder>, Bytes, String, String)> {
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0")
        .await
        .context("bind BEP-3 seeder socket")?;
    let seeder_port = listener.local_addr()?.port();
    let announce_url = start_local_tracker(seeder_port).await?;
    let (torrent_bytes, info_hash, num_pieces) =
        create_synthetic_torrent_bundle(file_name, size_bytes, &announce_url);

    let seeder = Arc::new(Bep3Seeder {
        info_hash,
        num_pieces,
        size_bytes,
    });
    let s_clone = Arc::clone(&seeder);
    tokio::spawn(async move {
        while let Ok((stream, _peer)) = listener.accept().await {
            let ih = s_clone.info_hash;
            let np = s_clone.num_pieces;
            let sb = s_clone.size_bytes;
            tokio::spawn(serve_bep3_connection(stream, ih, np, sb, false));
        }
    });

    let hash_hex = hex::encode(info_hash);
    Ok((seeder, torrent_bytes, hash_hex, announce_url))
}

#[derive(Debug, Clone, Default)]
struct ResourceSample {
    peak_rss_mib: f64,
    avg_cpu_pct: f64,
    peak_cpu_pct: f64,
    cpu_ms: u64,
    sample_count: usize,
}

fn validate_resource_sample(
    init_res: anyhow::Result<ResourceSample>,
    pid_u32: u32,
) -> anyhow::Result<ResourceSample> {
    let sample = init_res?;
    if sample.sample_count == 0 {
        bail!("process sampler collected 0 samples for pid {pid_u32}");
    }
    Ok(sample)
}

struct ProcessSampler {
    pid_u32: u32,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<anyhow::Result<ResourceSample>>,
}

impl ProcessSampler {
    fn start(pid_u32: u32) -> anyhow::Result<Self> {
        let pid = Pid::from_u32(pid_u32);
        let mut sys =
            System::new().map_err(|e| anyhow::anyhow!("sysinfo System::new failed: {e}"))?;
        let kind = ProcessRefreshKind::nothing().with_memory().with_cpu();
        sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
        let Some(base_proc) = sys.process(pid) else {
            bail!("process {pid_u32} not found at sampler start");
        };
        let t0 = Instant::now();
        let start_acc_ms = base_proc.accumulated_cpu_time();
        let initial_rss_bytes = base_proc.memory();

        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let mut prev_t = t0;
            let mut prev_acc_ms = start_acc_ms;
            let mut end_acc_ms = start_acc_ms;
            let mut peak_rss_bytes = initial_rss_bytes;
            let mut peak_cpu_pct: f64 = 0.0;
            let mut fallback_cpu_sum: f64 = 0.0;
            let mut fallback_samples: usize = 0;
            let mut sample_count: usize = 1;

            let mut sample_once = |sys: &mut System| {
                sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
                if let Some(proc_info) = sys.process(pid) {
                    peak_rss_bytes = peak_rss_bytes.max(proc_info.memory());
                    let now = Instant::now();
                    let acc_ms = proc_info.accumulated_cpu_time();
                    let dt_ms = now.duration_since(prev_t).as_secs_f64() * 1000.0;
                    let d_cpu = acc_ms.saturating_sub(prev_acc_ms) as f64;
                    if dt_ms >= 1.0 && d_cpu > 0.0 {
                        peak_cpu_pct = peak_cpu_pct.max((d_cpu / dt_ms) * 100.0);
                    }
                    let inst_cpu = proc_info.cpu_usage() as f64;
                    if acc_ms == start_acc_ms {
                        peak_cpu_pct = peak_cpu_pct.max(inst_cpu);
                    }
                    fallback_cpu_sum += inst_cpu;
                    fallback_samples += 1;
                    prev_t = now;
                    prev_acc_ms = acc_ms;
                    end_acc_ms = acc_ms;
                    sample_count += 1;
                }
            };

            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        sample_once(&mut sys);
                    }
                }
            }
            // Mandatory final refresh immediately after stop_rx fires.
            sample_once(&mut sys);

            let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cpu_ms = end_acc_ms.saturating_sub(start_acc_ms);
            let avg_cpu_pct = if cpu_ms > 0 {
                (cpu_ms as f64 / wall_ms.max(1.0)) * 100.0
            } else if fallback_samples > 0 {
                fallback_cpu_sum / fallback_samples as f64
            } else {
                0.0
            };
            peak_cpu_pct = peak_cpu_pct.max(avg_cpu_pct);

            validate_resource_sample(
                Ok(ResourceSample {
                    peak_rss_mib: peak_rss_bytes as f64 / (1024.0 * 1024.0),
                    avg_cpu_pct,
                    peak_cpu_pct,
                    cpu_ms,
                    sample_count,
                }),
                pid_u32,
            )
        });
        Ok(Self {
            pid_u32,
            stop_tx: Some(stop_tx),
            handle,
        })
    }

    async fn finish(mut self) -> anyhow::Result<ResourceSample> {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        let res = self.handle.await.with_context(|| {
            format!("process sampler task join failed for pid {}", self.pid_u32)
        })?;
        validate_resource_sample(res, self.pid_u32)
    }
}

async fn finish_sampler(
    sampler: anyhow::Result<ProcessSampler>,
) -> (ResourceSample, Option<String>) {
    match sampler {
        Ok(s) => match s.finish().await {
            Ok(sample) => (sample, None),
            Err(err) => (
                ResourceSample::default(),
                Some(format!("resource sampler failed: {err:#}")),
            ),
        },
        Err(err) => (
            ResourceSample::default(),
            Some(format!("resource sampler failed: {err:#}")),
        ),
    }
}

fn sample_rss_mib(pid_u32: u32) -> anyhow::Result<f64> {
    let pid = Pid::from_u32(pid_u32);
    let mut sys = System::new().map_err(|e| anyhow::anyhow!("sysinfo System::new failed: {e}"))?;
    let kind = ProcessRefreshKind::nothing().with_memory();
    sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
    let proc_info = sys
        .process(pid)
        .with_context(|| format!("process {pid_u32} not found for RSS sample"))?;
    Ok(proc_info.memory() as f64 / (1024.0 * 1024.0))
}

async fn warmup_binary(bin_path: &Path, label: &str) -> anyhow::Result<()> {
    let ws = TempWorkspace::new(&format!("{label}-warmup"))?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let probe_client = Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_millis(40))
        .timeout(Duration::from_millis(120))
        .build()?;
    let (mut child, _, _, _) =
        spawn_server(bin_path, &ws.path, http_port, bt_port, &probe_client).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    child.shutdown_and_wait();
    Ok(())
}

async fn spawn_server(
    bin_path: &Path,
    data_dir: &Path,
    http_port: u16,
    bt_port: u16,
    _client: &Client,
) -> anyhow::Result<(ChildGuard, String, f64, String)> {
    let probe_client = Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_millis(40))
        .timeout(Duration::from_millis(120))
        .build()?;
    let bt_addr = format!("127.0.0.1:{bt_port}");
    let log_file = File::create(data_dir.join("server.log"))?;
    let log_err = log_file.try_clone()?;
    let t0 = Instant::now();
    let child = Command::new(bin_path)
        .arg("--port")
        .arg(http_port.to_string())
        .arg("--ip")
        .arg("127.0.0.1")
        .arg("--path")
        .arg(data_dir)
        .arg("--torrentaddr")
        .arg(&bt_addr)
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .spawn()
        .with_context(|| format!("failed to spawn {}", bin_path.display()))?;

    let mut guard = ChildGuard { child };
    let base_url = format!("http://127.0.0.1:{http_port}");
    let echo_url = format!("{base_url}/echo");

    let deadline = Instant::now() + Duration::from_secs(20);
    let version = loop {
        if Instant::now() > deadline {
            guard.shutdown_and_wait();
            bail!(
                "{} did not become ready on {echo_url} within 20s",
                bin_path.display()
            );
        }
        if let Ok(Ok(resp)) = tokio::time::timeout(
            Duration::from_millis(45),
            probe_client.get(&echo_url).send(),
        )
        .await
            && resp.status().is_success()
            && let Ok(text) = resp.text().await
        {
            break text.trim().to_owned();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let startup_ms = t0.elapsed().as_secs_f64() * 1000.0;

    Ok((guard, base_url, startup_ms, version))
}

async fn configure_server_settings(
    client: &Client,
    base_url: &str,
    disable_dht: bool,
) -> anyhow::Result<()> {
    let get_resp = client
        .post(format!("{base_url}/settings"))
        .json(&json!({ "action": "get" }))
        .send()
        .await
        .context("POST /settings get")?;
    if !get_resp.status().is_success() {
        let code = get_resp.status();
        let body = get_resp.text().await.unwrap_or_default();
        bail!("POST /settings get failed ({code}): {body}");
    }
    let mut sets: Value = get_resp.json().await.context("parse /settings get JSON")?;
    let obj = sets
        .as_object_mut()
        .context("/settings get did not return JSON object")?;
    obj.insert("CacheSize".to_owned(), json!(BENCH_CACHE_BYTES));
    obj.insert("ReaderReadAHead".to_owned(), json!(95));
    obj.insert("PreloadCache".to_owned(), json!(0));
    obj.insert("UseDisk".to_owned(), json!(false));
    obj.insert("RetrackersMode".to_owned(), json!(0));
    obj.insert("TorrentDisconnectTimeout".to_owned(), json!(30));
    obj.insert("EnableDebug".to_owned(), json!(false));
    obj.insert("ResponsiveMode".to_owned(), json!(true));
    obj.insert("DisableDHT".to_owned(), json!(disable_dht));
    obj.insert("DisablePEX".to_owned(), json!(disable_dht));
    obj.insert("EnableLPD".to_owned(), json!(false));
    obj.insert("DisableUPNP".to_owned(), json!(true));
    obj.insert("DisableUTP".to_owned(), json!(false));
    obj.insert("DisableTCP".to_owned(), json!(false));
    obj.insert("EnableIPv6".to_owned(), json!(false));
    obj.insert("ConnectionsLimit".to_owned(), json!(25));

    let resp = client
        .post(format!("{base_url}/settings"))
        .json(&json!({ "action": "set", "sets": sets }))
        .send()
        .await
        .context("POST /settings set")?;
    if !resp.status().is_success() {
        let code = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("POST /settings set failed ({code}): {body}");
    }
    Ok(())
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn bench_api_throughput(client: &Client, base_url: &str) -> anyhow::Result<ApiPerf> {
    let total_requests = 500usize;
    let concurrency = 64usize;
    let sem = Arc::new(Semaphore::new(concurrency));
    let url = format!("{base_url}/torrents");

    // Warm up connection pool
    for _ in 0..8 {
        let _ = client
            .post(&url)
            .json(&json!({ "action": "list" }))
            .send()
            .await;
    }

    let t_start = Instant::now();
    let mut tasks = JoinSet::new();
    for _ in 0..total_requests {
        let c = client.clone();
        let u = url.clone();
        let s = Arc::clone(&sem);
        tasks.spawn(async move {
            let _permit = s.acquire().await.ok()?;
            let req_start = Instant::now();
            let resp = c
                .post(&u)
                .json(&json!({ "action": "list" }))
                .send()
                .await
                .ok()?;
            let ok = resp.status().is_success();
            let _ = resp.bytes().await;
            let elapsed_ms = req_start.elapsed().as_secs_f64() * 1000.0;
            ok.then_some(elapsed_ms)
        });
    }

    let mut latencies = Vec::with_capacity(total_requests);
    while let Some(res) = tasks.join_next().await {
        if let Ok(Some(ms)) = res {
            latencies.push(ms);
        }
    }
    let total_ms = t_start.elapsed().as_secs_f64() * 1000.0;
    if latencies.len() < total_requests {
        bail!(
            "API benchmark only completed {}/{} requests successfully",
            latencies.len(),
            total_requests
        );
    }
    latencies.sort_by(|a, b| a.total_cmp(b));
    let rps = total_requests as f64 / (total_ms / 1000.0);

    Ok(ApiPerf {
        requests: total_requests,
        concurrency,
        total_ms,
        rps,
        p50_ms: percentile_sorted(&latencies, 0.50),
        p95_ms: percentile_sorted(&latencies, 0.95),
        p99_ms: percentile_sorted(&latencies, 0.99),
    })
}

async fn upload_torrent(
    client: &Client,
    base_url: &str,
    torrent_bytes: &[u8],
    file_name: &str,
) -> anyhow::Result<(String, i32)> {
    let boundary = "----TorrServerBenchBoundary987654321";
    let mut body = Vec::with_capacity(torrent_bytes.len() + 512);
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"save\"\r\n\r\nfalse\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\n{file_name}\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{file_name}\"\r\n\
             Content-Type: application/x-bittorrent\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(torrent_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let resp = client
        .post(format!("{base_url}/torrent/upload"))
        .header(
            reqwest::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(body)
        .send()
        .await
        .context("POST /torrent/upload")?;
    if !resp.status().is_success() {
        let st = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("upload failed ({st}): {body}");
    }
    let json_val: Value = resp.json().await.context("parse upload response")?;
    let hash = json_val
        .get("hash")
        .and_then(|v| v.as_str())
        .context("upload response missing hash")?
        .to_owned();
    let file_id = json_val
        .get("file_stats")
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|f| f.get("id"))
        .and_then(|v| v.as_i64())
        .unwrap_or(1) as i32;
    Ok((hash, file_id))
}

async fn stream_range_and_measure(
    client: &Client,
    url: &str,
    start: usize,
    end: usize,
    verify_pattern: bool,
) -> anyhow::Result<(f64, usize, bool, Option<f64>)> {
    let t0 = Instant::now();
    let mut resp = client
        .get(url)
        .timeout(Duration::from_secs(300))
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .with_context(|| format!("GET {url} range {start}-{end}"))?;
    if !resp.status().is_success() {
        bail!("stream request failed with {}", resp.status());
    }

    let mut ttfb_ms: Option<f64> = None;
    let mut one_mib_ms: Option<f64> = None;
    let mut total_read = 0usize;
    let expected_len = end - start + 1;
    let mut verified = true;
    let mut expected_buf = Vec::new();

    while let Some(chunk) = resp.chunk().await? {
        if ttfb_ms.is_none() {
            ttfb_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
        }
        if verify_pattern {
            expected_buf.resize(chunk.len(), 0);
            deterministic_pattern_chunk(start + total_read, &mut expected_buf);
            if chunk.as_ref() != expected_buf.as_slice() {
                if verified {
                    eprintln!(
                        "MISMATCH at range {start}-{end}, off={} len={}: got {:?}, expected {:?}",
                        start + total_read,
                        chunk.len(),
                        &chunk[..chunk.len().min(16)],
                        &expected_buf[..expected_buf.len().min(16)]
                    );
                }
                verified = false;
            }
        }
        total_read += chunk.len();
        if one_mib_ms.is_none() && total_read >= 1024 * 1024 {
            one_mib_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
        }
    }

    if total_read != expected_len {
        eprintln!("LEN MISMATCH at range {start}-{end}: got {total_read}, expected {expected_len}");
        verified = false;
    }
    Ok((
        ttfb_ms.unwrap_or_else(|| t0.elapsed().as_secs_f64() * 1000.0),
        total_read,
        verified,
        one_mib_ms,
    ))
}

async fn bench_synthetic_streaming(
    client: &Client,
    base_url: &str,
    bt_port: u16,
    pid: u32,
    seeder: &Bep3Seeder,
    torrent_bytes: &[u8],
    synth_mb: usize,
) -> anyhow::Result<SynthPerf> {
    let total_bytes = synth_mb * 1024 * 1024;
    let file_name = "bench_synth.mkv";
    let (hash, file_id) = upload_torrent(client, base_url, torrent_bytes, file_name).await?;
    // Proactively dial the server's BitTorrent port with plain BEP-3 handshake so
    // anacrolix/torrent (Go) receives an unencrypted peer immediately without MSE EOF.
    let ih = seeder.info_hash;
    let np = seeder.num_pieces;
    let sb = seeder.size_bytes;
    let dial_handle = tokio::spawn(async move {
        for _ in 0..20 {
            if let Ok(stream) = TcpStream::connect(("127.0.0.1", bt_port)).await {
                serve_bep3_connection(stream, ih, np, sb, true).await;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let stream_url = format!("{base_url}/stream/{file_name}?link={hash}&index={file_id}&play");

    let sampler = ProcessSampler::start(pid)?;

    // 1. Sequential 128 MiB streaming (2x 64 MiB cache window)
    let stream_bytes = SYNTH_READ_LIMIT_BYTES.min(total_bytes);
    let t_stream = Instant::now();
    let (play_ttfb_ms, read_len, seq_ok, _) =
        stream_range_and_measure(client, &stream_url, 0, stream_bytes - 1, true).await?;
    let stream_secs = t_stream.elapsed().as_secs_f64();
    let sustained_mbps = (read_len as f64 / (1024.0 * 1024.0)) / stream_secs.max(1e-6);

    // 2. 20 Rapid Range Seeks distributed across the full 512 MiB file
    let seek_count = 20usize;
    let mut seek_ttfbs = Vec::with_capacity(seek_count);
    let mut all_ok = seq_ok;
    for i in 0..seek_count {
        // Pseudo-random jumping forward and backward across the file
        let pct = ((i * 37 + 13) % 97) as f64 / 100.0;
        let offset = ((total_bytes - SEEK_CHUNK_BYTES) as f64 * pct) as usize;
        let end = offset + SEEK_CHUNK_BYTES - 1;
        let (ttfb, got_len, ok, _) =
            stream_range_and_measure(client, &stream_url, offset, end, true).await?;
        if got_len != SEEK_CHUNK_BYTES || !ok {
            all_ok = false;
        }
        seek_ttfbs.push(ttfb);
    }

    let sample = sampler.finish().await?;
    let (peak_rss_mib, avg_cpu_pct, peak_cpu_pct, cpu_ms) = (
        sample.peak_rss_mib,
        sample.avg_cpu_pct,
        sample.peak_cpu_pct,
        sample.cpu_ms,
    );

    // Clean up torrent from server before next iteration
    let _ = client
        .post(format!("{base_url}/torrents"))
        .json(&json!({ "action": "rem", "hash": hash }))
        .send()
        .await;
    dial_handle.abort();
    tokio::time::sleep(Duration::from_millis(200)).await;

    seek_ttfbs.sort_by(|a, b| a.total_cmp(b));
    let seek_avg_ttfb_ms = seek_ttfbs.iter().sum::<f64>() / seek_ttfbs.len() as f64;
    let seek_p95_ttfb_ms = percentile_sorted(&seek_ttfbs, 0.95);

    Ok(SynthPerf {
        file_mb: synth_mb,
        streamed_mb: stream_bytes / (1024 * 1024),
        play_ttfb_ms,
        sustained_mbps,
        seek_count,
        seek_avg_ttfb_ms,
        seek_p95_ttfb_ms,
        peak_rss_mib,
        avg_cpu_pct,
        peak_cpu_pct,
        cpu_ms,
        data_verified: all_ok,
    })
}

async fn query_swarm_peers(client: &Client, base_url: &str, hash: &str) -> Option<(i64, i64, i64)> {
    let resp = client
        .post(format!("{base_url}/torrents"))
        .json(&json!({ "action": "get", "hash": hash }))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let v: Value = resp.json().await.ok()?;
    let active = v.get("active_peers").and_then(|x| x.as_i64()).unwrap_or(0);
    let seeders = v
        .get("connected_seeders")
        .and_then(|x| x.as_i64())
        .unwrap_or(0);
    let total = v.get("total_peers").and_then(|x| x.as_i64()).unwrap_or(0);
    Some((active, seeders, total))
}

async fn bench_real_magnet(
    client: &Client,
    base_url: &str,
    pid: u32,
    magnet: &str,
    timeout_secs: u64,
) -> RealMagnetPerf {
    let sampler = ProcessSampler::start(pid);
    let timeout = Duration::from_secs(timeout_secs);
    let t_add = Instant::now();

    let add_res = client
        .post(format!("{base_url}/torrents"))
        .json(&json!({
            "action": "add",
            "link": magnet,
            "save_to_db": false
        }))
        .send()
        .await;

    let hash = match add_res {
        Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
            Ok(v) => match v.get("hash").and_then(|h| h.as_str()) {
                Some(h) => h.to_owned(),
                None => {
                    let (sample, sampler_err) = finish_sampler(sampler).await;
                    let note = match sampler_err {
                        Some(err) => format!("add response missing hash; {err}"),
                        None => "add response missing hash".to_owned(),
                    };
                    return RealMagnetPerf {
                        attempted: true,
                        ok: false,
                        note,
                        resolve_ms: None,
                        file_size_mib: None,
                        play_ttfb_ms: None,
                        burst_mbps: None,
                        seek_avg_ttfb_ms: None,
                        peers_play: None,
                        peers_end: None,
                        peak_rss_mib: sample.peak_rss_mib,
                        avg_cpu_pct: sample.avg_cpu_pct,
                    };
                }
            },
            Err(err) => {
                let (sample, sampler_err) = finish_sampler(sampler).await;
                let note = match sampler_err {
                    Some(s_err) => format!("invalid add JSON: {err}; {s_err}"),
                    None => format!("invalid add JSON: {err}"),
                };
                return RealMagnetPerf {
                    attempted: true,
                    ok: false,
                    note,
                    resolve_ms: None,
                    file_size_mib: None,
                    play_ttfb_ms: None,
                    burst_mbps: None,
                    seek_avg_ttfb_ms: None,
                    peers_play: None,
                    peers_end: None,
                    peak_rss_mib: sample.peak_rss_mib,
                    avg_cpu_pct: sample.avg_cpu_pct,
                };
            }
        },
        Ok(resp) => {
            let st = resp.status();
            let (sample, sampler_err) = finish_sampler(sampler).await;
            let note = match sampler_err {
                Some(s_err) => format!("add HTTP {st}; {s_err}"),
                None => format!("add HTTP {st}"),
            };
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note,
                resolve_ms: None,
                file_size_mib: None,
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play: None,
                peers_end: None,
                peak_rss_mib: sample.peak_rss_mib,
                avg_cpu_pct: sample.avg_cpu_pct,
            };
        }
        Err(err) => {
            let (sample, sampler_err) = finish_sampler(sampler).await;
            let note = match sampler_err {
                Some(s_err) => format!("add failed: {err}; {s_err}"),
                None => format!("add failed: {err}"),
            };
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note,
                resolve_ms: None,
                file_size_mib: None,
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play: None,
                peers_end: None,
                peak_rss_mib: sample.peak_rss_mib,
                avg_cpu_pct: sample.avg_cpu_pct,
            };
        }
    };

    // Poll until file_stats appears
    let mut target_file: Option<(i32, i64, String)> = None;
    while t_add.elapsed() < timeout {
        if let Ok(resp) = client
            .post(format!("{base_url}/torrents"))
            .json(&json!({ "action": "get", "hash": hash }))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(v) = resp.json::<Value>().await
            && let Some(files) = v.get("file_stats").and_then(|f| f.as_array())
            && !files.is_empty()
        {
            let best = files
                .iter()
                .max_by_key(|f| f.get("length").and_then(|l| l.as_i64()).unwrap_or(0));
            if let Some(f) = best {
                let id = f.get("id").and_then(|x| x.as_i64()).unwrap_or(1) as i32;
                let len = f.get("length").and_then(|x| x.as_i64()).unwrap_or(0);
                let path = f
                    .get("path")
                    .and_then(|x| x.as_str())
                    .unwrap_or("video.mkv")
                    .to_owned();
                if len > 0 {
                    target_file = Some((id, len, path));
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let Some((file_id, file_len, _file_path)) = target_file else {
        let (sample, sampler_err) = finish_sampler(sampler).await;
        let _ = client
            .post(format!("{base_url}/torrents"))
            .json(&json!({ "action": "rem", "hash": hash }))
            .send()
            .await;
        let note = match sampler_err {
            Some(s_err) => format!("metadata resolve timed out after {timeout_secs}s; {s_err}"),
            None => format!("metadata resolve timed out after {timeout_secs}s"),
        };
        return RealMagnetPerf {
            attempted: true,
            ok: false,
            note,
            resolve_ms: None,
            file_size_mib: None,
            play_ttfb_ms: None,
            burst_mbps: None,
            seek_avg_ttfb_ms: None,
            peers_play: None,
            peers_end: None,
            peak_rss_mib: sample.peak_rss_mib,
            avg_cpu_pct: sample.avg_cpu_pct,
        };
    };

    let resolve_ms = t_add.elapsed().as_secs_f64() * 1000.0;
    let file_size_mib = file_len as f64 / (1024.0 * 1024.0);
    let stream_url = format!("{base_url}/stream?link={hash}&index={file_id}&play");

    // Burst read first 8 MiB to test live swarm play TTFB and throughput
    let burst_len = (8 * 1024 * 1024usize).min(file_len as usize);
    let t_burst = Instant::now();
    let burst_res = tokio::time::timeout(
        timeout,
        stream_range_and_measure(client, &stream_url, 0, burst_len - 1, false),
    )
    .await;

    let peers_play = query_swarm_peers(client, base_url, &hash).await;
    let (play_ttfb_ms, burst_mbps) = match burst_res {
        Ok(Ok((ttfb, got, _, _))) if got > 0 => {
            let secs = t_burst.elapsed().as_secs_f64().max(1e-6);
            (ttfb, (got as f64 / (1024.0 * 1024.0)) / secs)
        }
        Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
            let (sample, sampler_err) = finish_sampler(sampler).await;
            let _ = client
                .post(format!("{base_url}/torrents"))
                .json(&json!({ "action": "rem", "hash": hash }))
                .send()
                .await;
            let note = match sampler_err {
                Some(s_err) => format!("stream play timed out or failed; {s_err}"),
                None => "stream play timed out or failed".to_owned(),
            };
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note,
                resolve_ms: Some(resolve_ms),
                file_size_mib: Some(file_size_mib),
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play,
                peers_end: None,
                peak_rss_mib: sample.peak_rss_mib,
                avg_cpu_pct: sample.avg_cpu_pct,
            };
        }
    };

    // 5 rapid seeks across real video file (10%, 35%, 60%, 80%, 92%)
    let mut seek_ttfbs = Vec::new();
    for pct in [0.10f64, 0.35, 0.60, 0.80, 0.92] {
        let max_off = (file_len as usize).saturating_sub(SEEK_CHUNK_BYTES);
        let offset = (max_off as f64 * pct) as usize;
        let end = (offset + SEEK_CHUNK_BYTES - 1).min(file_len as usize - 1);
        if let Ok(Ok((ttfb, _, _, _))) = tokio::time::timeout(
            timeout,
            stream_range_and_measure(client, &stream_url, offset, end, false),
        )
        .await
        {
            seek_ttfbs.push(ttfb);
        }
    }

    let peers_end = query_swarm_peers(client, base_url, &hash).await;
    let seek_avg_ttfb_ms = if !seek_ttfbs.is_empty() {
        Some(seek_ttfbs.iter().sum::<f64>() / seek_ttfbs.len() as f64)
    } else {
        None
    };

    let (sample, sampler_err) = finish_sampler(sampler).await;
    let _ = client
        .post(format!("{base_url}/torrents"))
        .json(&json!({ "action": "rem", "hash": hash }))
        .send()
        .await;
    let (ok, note) = match sampler_err {
        Some(s_err) => (false, format!("{}/5 seeks OK; {s_err}", seek_ttfbs.len())),
        None => (true, format!("{}/5 seeks OK", seek_ttfbs.len())),
    };

    RealMagnetPerf {
        attempted: true,
        ok,
        note,
        resolve_ms: Some(resolve_ms),
        file_size_mib: Some(file_size_mib),
        play_ttfb_ms: Some(play_ttfb_ms),
        burst_mbps: Some(burst_mbps),
        seek_avg_ttfb_ms,
        peers_play,
        peers_end,
        peak_rss_mib: sample.peak_rss_mib,
        avg_cpu_pct: sample.avg_cpu_pct,
    }
}

// ===================== Deterministic swarm suite (--swarm) =====================

struct XorShift(u64);

impl XorShift {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo + 1)
    }
}

#[derive(Clone)]
struct PeerProfile {
    have: Vec<bool>,
    bw_cap_bps: u64,
    rtt_ms: u32,
    choke_delay: Duration,
    never_unchoke: bool,
    die_after: Option<Duration>,
    join_delay: Duration,
    dead: bool,
    fast_seed: bool,
}

fn build_swarm_profiles(seed: u64, num_pieces: usize) -> Vec<PeerProfile> {
    let mut rng = XorShift(seed | 1);
    let full = vec![true; num_pieces];
    let mut profiles: Vec<PeerProfile> = Vec::new();
    let mbit = |mb: u64| mb * 1024 * 1024 / 8;

    // 6 fast seeders
    for base_cap in [200u64, 150, 100, 80, 60, 50] {
        let jitter = rng.range(85, 115);
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: mbit(base_cap * jitter / 100),
            rtt_ms: rng.range(5, 20) as u32,
            choke_delay: Duration::from_millis(rng.range(0, 3000)),
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: false,
            fast_seed: true,
        });
    }
    // 4 mid seeders
    for base_cap in [25u64, 20, 15, 10] {
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: mbit(base_cap),
            rtt_ms: rng.range(30, 80) as u32,
            choke_delay: Duration::from_millis(rng.range(0, 3000)),
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: false,
            fast_seed: false,
        });
    }
    // 18 partial leechers: contiguous 30-70% ranges
    for _ in 0..18 {
        let span_pct = rng.range(30, 70) as usize;
        let span = (num_pieces * span_pct / 100).max(1);
        let start = rng.range(0, (num_pieces - span) as u64) as usize;
        let mut have = vec![false; num_pieces];
        for slot in have.iter_mut().skip(start).take(span) {
            *slot = true;
        }
        profiles.push(PeerProfile {
            have,
            bw_cap_bps: mbit(rng.range(5, 50)),
            rtt_ms: rng.range(10, 100) as u32,
            choke_delay: Duration::from_millis(rng.range(0, 5000)),
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: false,
            fast_seed: false,
        });
    }
    // 4 slow-drip seeders (stall-rotation bait)
    for cap in [mbit(1) / 2, mbit(1), mbit(3) / 2, mbit(2)] {
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: cap,
            rtt_ms: rng.range(100, 200) as u32,
            choke_delay: Duration::ZERO,
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: false,
            fast_seed: false,
        });
    }
    // 4 dead peers (accept, then vanish)
    for _ in 0..4 {
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: 0,
            rtt_ms: 0,
            choke_delay: Duration::ZERO,
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: true,
            fast_seed: false,
        });
    }
    // 2 never-unchoke full seeders
    for _ in 0..2 {
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: mbit(100),
            rtt_ms: 20,
            choke_delay: Duration::ZERO,
            never_unchoke: true,
            die_after: None,
            join_delay: Duration::ZERO,
            dead: false,
            fast_seed: false,
        });
    }
    // 2 late joiners
    for _ in 0..2 {
        profiles.push(PeerProfile {
            have: full.clone(),
            bw_cap_bps: mbit(100),
            rtt_ms: 20,
            choke_delay: Duration::ZERO,
            never_unchoke: false,
            die_after: None,
            join_delay: Duration::from_secs(20),
            dead: false,
            fast_seed: false,
        });
    }
    profiles
}

struct BandwidthPacer {
    next_deadline: Instant,
    bw_cap_bps: u64,
    max_burst: Duration,
}

impl BandwidthPacer {
    fn new(now: Instant, bw_cap_bps: u64, max_burst: Duration) -> Self {
        Self {
            next_deadline: now,
            bw_cap_bps,
            max_burst,
        }
    }

    fn advance(&mut self, now: Instant, bytes: usize) -> Duration {
        if self.bw_cap_bps == 0 || bytes == 0 {
            return Duration::ZERO;
        }
        let floor = now.checked_sub(self.max_burst).unwrap_or(now);
        let base = self.next_deadline.max(floor);
        let wait = base.saturating_duration_since(now);
        self.next_deadline = base + Duration::from_secs_f64(bytes as f64 / self.bw_cap_bps as f64);
        wait
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_swarm_connection(
    mut stream: TcpStream,
    info_hash: [u8; 20],
    num_pieces: usize,
    size_bytes: usize,
    piece_len: usize,
    profile: PeerProfile,
    outbound_initiator: bool,
    peer_idx: usize,
) {
    let _ = stream.set_nodelay(true);
    if profile.dead {
        tokio::time::sleep(Duration::from_millis(100)).await;
        return;
    }
    let mut our_hs = [0u8; 68];
    our_hs[0] = 19;
    our_hs[1..20].copy_from_slice(b"BitTorrent protocol");
    our_hs[28..48].copy_from_slice(&info_hash);
    our_hs[48..68].copy_from_slice(b"-TS0100-swarmseeder1");
    // Unique peer_id per swarm peer (servers dedup live peers by peer_id).
    our_hs[66] = (peer_idx >> 8) as u8;
    our_hs[67] = peer_idx as u8;
    let mut peer_hs = [0u8; 68];
    if outbound_initiator {
        // Proactive dial (same trick as the synthetic suite): write our plain
        // handshake first so anacrolix accepts an unencrypted peer immediately.
        if stream.write_all(&our_hs).await.is_err() {
            return;
        }
        if stream.read_exact(&mut peer_hs).await.is_err() {
            return;
        }
    } else if stream.read_exact(&mut peer_hs).await.is_err()
        || stream.write_all(&our_hs).await.is_err()
    {
        return;
    }
    if &peer_hs[1..20] != b"BitTorrent protocol" || peer_hs[28..48] != info_hash {
        return;
    }

    let conn_start = Instant::now();
    let mut have = profile.have.clone();

    // Bitfield from profile
    let bf_len = num_pieces.div_ceil(8);
    let mut bf_msg = vec![0u8; 5 + bf_len];
    bf_msg[0..4].copy_from_slice(&((1 + bf_len) as u32).to_be_bytes());
    bf_msg[4] = 5;
    for (i, h) in have.iter().enumerate() {
        if *h {
            bf_msg[5 + i / 8] |= 1 << (7 - (i % 8));
        }
    }
    if stream.write_all(&bf_msg).await.is_err() {
        return;
    }

    let mut choked = profile.choke_delay > Duration::ZERO || profile.never_unchoke;
    let choke_msg: [u8; 5] = if choked {
        [0, 0, 0, 1, 0]
    } else {
        [0, 0, 0, 1, 1]
    };
    if stream.write_all(&choke_msg).await.is_err() {
        return;
    }

    let mut interested_at: Option<Instant> = None;
    let mut pending: VecDeque<(usize, usize, usize)> = VecDeque::new();
    let mut rx_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut tmp = [0u8; 8192];
    let mut pacer = BandwidthPacer::new(
        Instant::now(),
        profile.bw_cap_bps,
        Duration::from_millis(50),
    );
    let mut idle = true;

    loop {
        if let Some(die) = profile.die_after
            && conn_start.elapsed() >= die
        {
            return;
        }
        if choked
            && !profile.never_unchoke
            && let Some(t) = interested_at
            && t.elapsed() >= profile.choke_delay
        {
            if stream.write_all(&[0, 0, 0, 1, 1]).await.is_err() {
                return;
            }
            choked = false;
        }

        loop {
            match stream.try_read(&mut tmp) {
                Ok(0) => return,
                Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => return,
            }
        }

        let mut consumed = 0usize;
        while rx_buf.len().saturating_sub(consumed) >= 4 {
            let msg_len = u32::from_be_bytes([
                rx_buf[consumed],
                rx_buf[consumed + 1],
                rx_buf[consumed + 2],
                rx_buf[consumed + 3],
            ]) as usize;
            if msg_len > 2 * 1024 * 1024 {
                return;
            }
            if rx_buf.len() - consumed < 4 + msg_len {
                break;
            }
            if msg_len >= 1 {
                let msg = &rx_buf[consumed + 4..consumed + 4 + msg_len];
                match msg[0] {
                    2 => {
                        if interested_at.is_none() {
                            interested_at = Some(Instant::now());
                        }
                    }
                    6 if msg.len() >= 13 => {
                        let piece_idx =
                            u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]) as usize;
                        let begin = u32::from_be_bytes([msg[5], msg[6], msg[7], msg[8]]) as usize;
                        let req_len =
                            u32::from_be_bytes([msg[9], msg[10], msg[11], msg[12]]) as usize;
                        pending.push_back((piece_idx, begin, req_len));
                    }
                    8 if msg.len() >= 13 => {
                        let piece_idx =
                            u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]) as usize;
                        let begin = u32::from_be_bytes([msg[5], msg[6], msg[7], msg[8]]) as usize;
                        let req_len =
                            u32::from_be_bytes([msg[9], msg[10], msg[11], msg[12]]) as usize;
                        pending
                            .retain(|&(p, b, l)| !(p == piece_idx && b == begin && l == req_len));
                    }
                    4 if msg.len() >= 5 => {
                        let piece_idx =
                            u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]) as usize;
                        if piece_idx < have.len() {
                            have[piece_idx] = true;
                        }
                    }
                    _ => {}
                }
            }
            consumed += 4 + msg_len;
        }
        if consumed > 0 {
            rx_buf.drain(..consumed);
        }

        let mut served = false;
        if !choked && let Some((piece_idx, begin, req_len)) = pending.pop_front() {
            served = true;
            if piece_idx < have.len() && have[piece_idx] {
                let abs_off = piece_idx.saturating_mul(piece_len).saturating_add(begin);
                if abs_off.saturating_add(req_len) <= size_bytes && req_len <= 256 * 1024 {
                    if idle && profile.rtt_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(profile.rtt_ms as u64)).await;
                    }
                    idle = false;
                    let wait = pacer.advance(Instant::now(), req_len + 9);
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                    let frame_len = (9 + req_len) as u32;
                    let mut frame = vec![0u8; 13 + req_len];
                    frame[0..4].copy_from_slice(&frame_len.to_be_bytes());
                    frame[4] = 7;
                    frame[5..9].copy_from_slice(&(piece_idx as u32).to_be_bytes());
                    frame[9..13].copy_from_slice(&(begin as u32).to_be_bytes());
                    deterministic_pattern_chunk(abs_off, &mut frame[13..]);
                    if stream.write_all(&frame).await.is_err() {
                        return;
                    }
                }
            }
        }
        if !served {
            idle = true;
            if choked
                && !profile.never_unchoke
                && let Some(t) = interested_at
            {
                let wait = (t + profile.choke_delay).saturating_duration_since(Instant::now());
                tokio::select! {
                    res = stream.read(&mut tmp) => match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
                    },
                    _ = tokio::time::sleep(wait) => {}
                }
            } else {
                match stream.read(&mut tmp).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => rx_buf.extend_from_slice(&tmp[..n]),
                }
            }
        }
    }
}

struct DialGroup {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    dial_handles_ref: Arc<std::sync::Mutex<Vec<(usize, tokio::task::AbortHandle)>>>,
}

impl DialGroup {
    async fn shutdown(mut self) {
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        if let Ok(mut v) = self.dial_handles_ref.lock() {
            v.clear();
        }
    }
}

impl Drop for DialGroup {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

struct SwarmCtx {
    torrent_bytes: Bytes,
    info_hash: [u8; 20],
    size_bytes: usize,
    piece_len: usize,
    profiles: Vec<PeerProfile>,
    // (profile index is fast_seed) abort handles of live dial tasks, for churn phase
    dial_handles: Arc<std::sync::Mutex<Vec<(usize, tokio::task::AbortHandle)>>>,
    #[cfg_attr(not(test), allow(dead_code))]
    tracker_port: u16,
    tracker_shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    tracker_task: Option<tokio::task::JoinHandle<()>>,
}

impl SwarmCtx {
    /// Proactively dial the server's BT port from every swarm peer (plain BEP-3
    /// handshake written first, the same trick the synthetic suite uses so
    /// anacrolix accepts unencrypted peers). Returns owned `DialGroup`.
    fn dial_all(&self, bt_port: u16) -> DialGroup {
        let mut tasks = Vec::with_capacity(self.profiles.len());
        for (idx, profile) in self.profiles.iter().enumerate() {
            let profile = profile.clone();
            let info_hash = self.info_hash;
            let size_bytes = self.size_bytes;
            let piece_len = self.piece_len;
            let num_pieces = size_bytes.div_ceil(piece_len);
            let dial_handles = Arc::clone(&self.dial_handles);
            let join_delay = profile.join_delay;
            let h = tokio::spawn(async move {
                if join_delay > Duration::ZERO {
                    tokio::time::sleep(join_delay).await;
                }
                // Reconnect loop: when the server drops us (stall rotation, slot
                // pressure), come back like a real peer would.
                loop {
                    let mut connected = false;
                    for _ in 0..40 {
                        if let Ok(stream) = TcpStream::connect(("127.0.0.1", bt_port)).await {
                            connected = true;
                            serve_swarm_connection(
                                stream,
                                info_hash,
                                num_pieces,
                                size_bytes,
                                piece_len,
                                profile.clone(),
                                true,
                                idx,
                            )
                            .await;
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    if profile.die_after.is_some() || !connected {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            });
            let abort = h.abort_handle();
            if let Ok(mut v) = dial_handles.lock() {
                v.push((idx, abort));
            }
            tasks.push(h);
        }
        DialGroup {
            tasks,
            dial_handles_ref: Arc::clone(&self.dial_handles),
        }
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.tracker_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.tracker_task.take() {
            let _ = task.await;
        }
    }

    fn kill_fastest_two(&self) {
        let mut killed = 0usize;
        if let Ok(v) = self.dial_handles.lock() {
            for (idx, handle) in v.iter() {
                if killed >= 2 {
                    break;
                }
                if self.profiles[*idx].fast_seed {
                    handle.abort();
                    killed += 1;
                }
            }
        }
    }
}

impl Drop for SwarmCtx {
    fn drop(&mut self) {
        if let Some(task) = self.tracker_task.take() {
            task.abort();
        }
    }
}

async fn start_swarm_with_size(
    seed: u64,
    size_bytes: usize,
    piece_len: usize,
) -> anyhow::Result<SwarmCtx> {
    let num_pieces = size_bytes.div_ceil(piece_len);
    let profiles = build_swarm_profiles(seed, num_pieces);

    // Tracker with an empty peer list: discovery is deliberately bypassed (proactive
    // dials in dial_all), because server->peer outgoing conns may use MSE which the
    // fake peers do not implement. The torrent still carries a valid announce URL.
    let tracker_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let tracker_port = tracker_listener.local_addr()?.port();
    let tracker_app = Router::new()
        .route("/announce", get(tracker_announce))
        .with_state(TrackerState {
            peer_compact: Vec::new(),
        });
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let tracker_task = tokio::spawn(async move {
        let _ = axum::serve(tracker_listener, tracker_app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let announce_url = format!("http://127.0.0.1:{tracker_port}/announce");

    let (torrent_bytes, info_hash, _) =
        create_torrent_bundle_plen("bench_swarm.mkv", size_bytes, &announce_url, piece_len);

    Ok(SwarmCtx {
        torrent_bytes,
        info_hash,
        size_bytes,
        piece_len,
        profiles,
        dial_handles: Arc::new(std::sync::Mutex::new(Vec::new())),
        tracker_port,
        tracker_shutdown: Some(shutdown_tx),
        tracker_task: Some(tracker_task),
    })
}

async fn start_swarm(seed: u64) -> anyhow::Result<SwarmCtx> {
    start_swarm_with_size(seed, 4 * 1024 * 1024 * 1024, 4 * 1024 * 1024).await
}

fn configure_swarm_settings_body(cache_bytes: i64, preload_pct: i64, conn_limit: i64) -> Value {
    json!({
        "CacheSize": cache_bytes,
        "ReaderReadAHead": 95,
        "PreloadCache": preload_pct,
        "UseDisk": false,
        "RetrackersMode": 0,
        "TorrentDisconnectTimeout": 30,
        "EnableDebug": false,
        "ResponsiveMode": true,
        "DisableDHT": true,
        "DisablePEX": true,
        "EnableLPD": false,
        "DisableUPNP": true,
        "DisableUTP": false,
        "DisableTCP": false,
        "EnableIPv6": false,
        "ConnectionsLimit": conn_limit
    })
}

async fn configure_swarm_settings(
    client: &Client,
    base_url: &str,
    cache_bytes: i64,
    preload_pct: i64,
) -> anyhow::Result<()> {
    configure_swarm_settings_with_conn_limit(client, base_url, cache_bytes, preload_pct, 25).await
}

async fn configure_swarm_settings_with_conn_limit(
    client: &Client,
    base_url: &str,
    cache_bytes: i64,
    preload_pct: i64,
    conn_limit: i64,
) -> anyhow::Result<()> {
    let get_resp = client
        .post(format!("{base_url}/settings"))
        .json(&json!({ "action": "get" }))
        .send()
        .await
        .context("POST /settings get")?;
    if !get_resp.status().is_success() {
        let code = get_resp.status();
        let body = get_resp.text().await.unwrap_or_default();
        bail!("POST /settings get failed ({code}): {body}");
    }
    let mut sets: Value = get_resp.json().await.context("parse /settings get JSON")?;
    let obj = sets
        .as_object_mut()
        .context("/settings get did not return JSON object")?;
    for (k, v) in configure_swarm_settings_body(cache_bytes, preload_pct, conn_limit)
        .as_object()
        .cloned()
        .unwrap_or_default()
    {
        obj.insert(k, v);
    }
    let resp = client
        .post(format!("{base_url}/settings"))
        .json(&json!({ "action": "set", "sets": sets }))
        .send()
        .await
        .context("POST /settings set")?;
    if !resp.status().is_success() {
        let code = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("POST /settings set failed ({code}): {body}");
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PacedEndReason {
    BudgetElapsed,
    ChunkTimeout,
    EarlyEof,
}

#[allow(dead_code)]
struct PacedOutcome {
    first_byte_ms: f64,
    stalls: usize,
    stall_max_ms: f64,
    stall_total_ms: f64,
    bytes_read: usize,
    verified: bool,
    recovery_ms: Option<f64>,
    end_reason: PacedEndReason,
}

fn paced_outcome_meets_progress(
    outcome: &PacedOutcome,
    rate_bps: f64,
    budget: Duration,
    require_recovery: bool,
) -> bool {
    let min_bytes = (rate_bps * budget.as_secs_f64() * 0.70) as usize;
    outcome.verified
        && outcome.end_reason == PacedEndReason::BudgetElapsed
        && outcome.bytes_read >= min_bytes
        && (!require_recovery || outcome.recovery_ms.is_some())
}

#[allow(clippy::too_many_arguments)]
async fn paced_playback(
    client: &Client,
    url: &str,
    start_offset: usize,
    rate_bps: f64,
    budget: Duration,
    kill_mark: Option<Arc<std::sync::Mutex<Option<Instant>>>>,
) -> anyhow::Result<PacedOutcome> {
    let t0 = Instant::now();
    let mut resp = client
        .get(url)
        .timeout(budget + Duration::from_secs(180))
        .header(reqwest::header::RANGE, format!("bytes={start_offset}-"))
        .send()
        .await
        .with_context(|| format!("GET {url} paced playback"))?;
    if !resp.status().is_success() {
        bail!("paced playback failed with {}", resp.status());
    }
    let mut first_byte_ms: Option<f64> = None;
    let mut prev_arrival = t0;
    let mut prev_len = 0usize;
    let mut read_total = 0usize;
    let mut stalls = 0usize;
    let mut stall_max_ms = 0.0f64;
    let mut stall_total_ms = 0.0f64;
    let mut verified = true;
    let mut expected_buf: Vec<u8> = Vec::new();
    let mut good_streak = 0usize;
    let mut recovery_ms: Option<f64> = None;
    let mut end_reason = PacedEndReason::BudgetElapsed;

    loop {
        let remaining = budget.saturating_sub(t0.elapsed());
        if remaining.is_zero() {
            break;
        }
        let wait_start = Instant::now();
        let chunk = match tokio::time::timeout(remaining, resp.chunk()).await {
            Ok(Ok(Some(c))) => c,
            Ok(Ok(None)) => {
                end_reason = PacedEndReason::EarlyEof;
                let tail_ms = wait_start.elapsed().as_secs_f64() * 1000.0;
                if tail_ms > 300.0 {
                    stalls += 1;
                    stall_total_ms += tail_ms;
                    stall_max_ms = stall_max_ms.max(tail_ms);
                }
                break;
            }
            Ok(Err(e)) => return Err(e).context("paced playback chunk read"),
            Err(_) => {
                end_reason = PacedEndReason::ChunkTimeout;
                let tail_ms = wait_start.elapsed().as_secs_f64() * 1000.0;
                if tail_ms > 300.0 {
                    stalls += 1;
                    stall_total_ms += tail_ms;
                    stall_max_ms = stall_max_ms.max(tail_ms);
                }
                break;
            }
        };
        let now = Instant::now();
        if first_byte_ms.is_none() {
            first_byte_ms = Some(now.duration_since(t0).as_secs_f64() * 1000.0);
        }
        let excess_ms = if read_total == 0 {
            0.0
        } else {
            let expected_gap = prev_len as f64 / rate_bps;
            ((now.duration_since(prev_arrival).as_secs_f64() - expected_gap) * 1000.0).max(0.0)
        };
        if read_total > 0 && excess_ms > 300.0 {
            stalls += 1;
            stall_total_ms += excess_ms;
            if excess_ms > stall_max_ms {
                stall_max_ms = excess_ms;
            }
        }
        if let Some(mark) = &kill_mark
            && recovery_ms.is_none()
            && let Ok(guard) = mark.lock()
            && let Some(kt) = *guard
        {
            if excess_ms <= 300.0 {
                good_streak += 1;
                if good_streak >= 3 {
                    recovery_ms = Some(now.duration_since(kt).as_secs_f64() * 1000.0);
                }
            } else {
                good_streak = 0;
            }
        }
        expected_buf.resize(chunk.len(), 0);
        deterministic_pattern_chunk(start_offset + read_total, &mut expected_buf);
        if chunk.as_ref() != expected_buf.as_slice() {
            verified = false;
        }
        read_total += chunk.len();
        prev_arrival = now;
        prev_len = chunk.len();
        let sched = (t0 + Duration::from_secs_f64(read_total as f64 / rate_bps)).min(t0 + budget);
        let now2 = Instant::now();
        if sched > now2 {
            tokio::time::sleep(sched - now2).await;
        }
    }

    Ok(PacedOutcome {
        first_byte_ms: first_byte_ms.unwrap_or_else(|| t0.elapsed().as_secs_f64() * 1000.0),
        stalls,
        stall_max_ms,
        stall_total_ms,
        bytes_read: read_total,
        verified,
        recovery_ms,
        end_reason,
    })
}

#[derive(Default, Clone)]
struct SwarmIterReport {
    cold_ttfb_ms: f64,
    cold_4mib_ms: f64,
    play_stalls: usize,
    play_stall_max_ms: f64,
    seek_ttfbs_ms: Vec<f64>,
    seek_1mib_ms: Vec<f64>,
    seek_4mib_ms: Vec<f64>,
    churn_recovery_ms: Option<f64>,
    churn_stalls: usize,
    peak_rss_mib: f64,
    avg_cpu_pct: f64,
    peak_cpu_pct: f64,
    cpu_ms: u64,
    verified: bool,
}

#[derive(Default, Clone)]
struct PreloadReport {
    preload_ms: f64,
    goal_bytes: u64,
    ttfb0_ms: f64,
    ttfb50_ms: f64,
    peak_rss_mib: f64,
    avg_cpu_pct: f64,
    peak_cpu_pct: f64,
    cpu_ms: u64,
    verified: bool,
}

#[derive(Default, Clone)]
struct PauseTestReport {
    readers_after_65s: usize,
    resume_ttfb_ms: f64,
    resume_4mib_ms: f64,
    verified: bool,
}

#[derive(Clone)]
struct PreemptTestReport {
    play_stalls: usize,
    play_stall_max_ms: f64,
    seek_4mib_median_ms: f64,
    max_active_peers: i64,
    verified: bool,
}

#[derive(Clone)]
struct SwarmBinaryReport {
    label: String,
    version: String,
    binary_bytes: u64,
    startup_ms: f64,
    tv_iters: Vec<SwarmIterReport>,
    tv_preloads: Vec<PreloadReport>,
    desktop_preloads: Vec<PreloadReport>,
    pause_report: Option<PauseTestReport>,
    preempt_report: Option<PreemptTestReport>,
}

async fn run_swarm_preload_phase(
    client: &Client,
    bin_path: &Path,
    label: &str,
    swarm: &SwarmCtx,
    cache_bytes: i64,
    preload_pct: i64,
) -> anyhow::Result<PreloadReport> {
    let ws = TempWorkspace::new(&format!("{label}-swarmpreload"))?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let (mut child, base_url, _, _) =
        spawn_server(bin_path, &ws.path, http_port, bt_port, client).await?;
    let result = async {
        configure_swarm_settings(client, &base_url, cache_bytes, preload_pct).await?;
        tokio::time::sleep(Duration::from_millis(800)).await;
        let (hash, file_id) = upload_torrent(
            client,
            &base_url,
            swarm.torrent_bytes.as_ref(),
            "bench_swarm.mkv",
        )
        .await?;
        let dial_group = swarm.dial_all(bt_port);
        let sampler = ProcessSampler::start(child.pid())?;
        let stream_url =
            format!("{base_url}/stream/bench_swarm.mkv?link={hash}&index={file_id}&play");
        let preload_url =
            format!("{base_url}/stream/bench_swarm.mkv?link={hash}&index={file_id}&preload");
        let t0 = Instant::now();
        // Go preloads synchronously (response returns when done); Rust returns
        // immediately and preloads in background. Accept any status/body.
        let _ = tokio::time::timeout(Duration::from_secs(300), async {
            if let Ok(resp) = client.get(&preload_url).send().await {
                let _ = resp.bytes().await;
            }
        })
        .await;
        let mut goal_bytes: u64 = 0;
        let mut complete = false;
        let deadline = Instant::now() + Duration::from_secs(240);
        while Instant::now() < deadline {
            if let Ok(resp) = client
                .post(format!("{base_url}/torrents"))
                .json(&json!({ "action": "get", "hash": hash }))
                .send()
                .await
                && let Ok(v) = resp.json::<Value>().await
            {
                let size = v.get("preload_size").and_then(|x| x.as_u64()).unwrap_or(0);
                let done = v
                    .get("preloaded_bytes")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0);
                if size > 0 {
                    goal_bytes = size;
                    if done >= size {
                        complete = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        if !complete && goal_bytes == 0 {
            bail!("preload never reported a goal size");
        }
        let preload_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (ttfb0_ms, len0, ok0, _) =
            stream_range_and_measure(client, &stream_url, 0, 256 * 1024 - 1, true).await?;
        let half = swarm.size_bytes / 2;
        let aligned_half = half - (half % swarm.piece_len);
        let (ttfb50_ms, len50, ok50, _) = stream_range_and_measure(
            client,
            &stream_url,
            aligned_half,
            aligned_half + 256 * 1024 - 1,
            true,
        )
        .await?;
        let sample = sampler.finish().await?;
        dial_group.shutdown().await;
        Ok::<PreloadReport, anyhow::Error>(PreloadReport {
            preload_ms,
            goal_bytes,
            ttfb0_ms,
            ttfb50_ms,
            peak_rss_mib: sample.peak_rss_mib,
            avg_cpu_pct: sample.avg_cpu_pct,
            peak_cpu_pct: sample.peak_cpu_pct,
            cpu_ms: sample.cpu_ms,
            verified: ok0 && ok50 && len0 == 256 * 1024 && len50 == 256 * 1024 && complete,
        })
    }
    .await;
    child.shutdown_and_wait();
    result
}

async fn run_swarm_tv_iteration(
    client: &Client,
    bin_path: &Path,
    label: &str,
    swarm: &SwarmCtx,
    playback_secs: u64,
) -> anyhow::Result<SwarmIterReport> {
    let ws = TempWorkspace::new(&format!("{label}-swarmtv"))?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let (mut child, base_url, _, _) =
        spawn_server(bin_path, &ws.path, http_port, bt_port, client).await?;
    let result = async {
        configure_swarm_settings(client, &base_url, 64 * 1024 * 1024, 50).await?;
        tokio::time::sleep(Duration::from_millis(800)).await;
        let (hash, file_id) = upload_torrent(
            client,
            &base_url,
            swarm.torrent_bytes.as_ref(),
            "bench_swarm.mkv",
        )
        .await?;
        let stream_url =
            format!("{base_url}/stream/bench_swarm.mkv?link={hash}&index={file_id}&play");
        let dial_group = swarm.dial_all(bt_port);
        eprintln!("  [swarm-tv] upload done hash={hash}, dialed swarm peers");
        let sampler = ProcessSampler::start(child.pid())?;

        // Phase A: cold TTFB + first 4 MiB
        let t_a = Instant::now();
        let (cold_ttfb_ms, _len_a, ok_a, _) =
            stream_range_and_measure(client, &stream_url, 0, swarm.piece_len - 1, true).await?;
        let cold_4mib_ms = t_a.elapsed().as_secs_f64() * 1000.0;
        eprintln!("  [swarm-tv] phase A done ttfb={cold_ttfb_ms:.0}ms 4mib={cold_4mib_ms:.0}ms");

        // Phase B: paced playback at 25 Mbit/s
        let rate_bps = 25.0 * 1024.0 * 1024.0 / 8.0;
        let play_budget = Duration::from_secs(playback_secs);
        let played = paced_playback(client, &stream_url, 0, rate_bps, play_budget, None).await?;
        let play_ok = paced_outcome_meets_progress(&played, rate_bps, play_budget, false);

        // Phase C: seeded seeks (10/35/55/80/95%), 4 MiB each
        let mut seek_ttfbs = Vec::new();
        let mut seek_1mib = Vec::new();
        let mut seek_4mib = Vec::new();
        let mut verified = ok_a && play_ok;
        for pct in [10usize, 35, 55, 80, 95] {
            let off = swarm.size_bytes * pct / 100;
            let off = off - (off % swarm.piece_len);
            let t_s = Instant::now();
            let (ttfb, got, ok, one_mib) =
                stream_range_and_measure(client, &stream_url, off, off + swarm.piece_len - 1, true)
                    .await?;
            seek_ttfbs.push(ttfb);
            if let Some(m) = one_mib {
                seek_1mib.push(m);
            }
            seek_4mib.push(t_s.elapsed().as_secs_f64() * 1000.0);
            verified = verified && ok && got == swarm.piece_len;
        }

        // Phase E: churn — kill the two fastest seeders mid-playback
        let kill_mark: Arc<std::sync::Mutex<Option<Instant>>> =
            Arc::new(std::sync::Mutex::new(None));
        let kill_mark_c = Arc::clone(&kill_mark);
        let play_url = stream_url.clone();
        let client_c = client.clone();
        let half_offset = swarm.size_bytes / 2;
        let churn_budget = Duration::from_secs(25);
        let churn_handle = tokio::spawn(async move {
            paced_playback(
                &client_c,
                &play_url,
                half_offset,
                rate_bps,
                churn_budget,
                Some(kill_mark_c),
            )
            .await
        });
        tokio::time::sleep(Duration::from_secs(6)).await;
        {
            let mut guard = kill_mark.lock().unwrap();
            *guard = Some(Instant::now());
        }
        swarm.kill_fastest_two();
        let churn = churn_handle.await.context("churn playback join")??;
        let churn_ok = paced_outcome_meets_progress(&churn, rate_bps, churn_budget, true);
        let sample = sampler.finish().await?;
        dial_group.shutdown().await;

        Ok::<SwarmIterReport, anyhow::Error>(SwarmIterReport {
            cold_ttfb_ms,
            cold_4mib_ms,
            play_stalls: played.stalls,
            play_stall_max_ms: played.stall_max_ms,
            seek_ttfbs_ms: seek_ttfbs,
            seek_1mib_ms: seek_1mib,
            seek_4mib_ms: seek_4mib,
            churn_recovery_ms: churn.recovery_ms,
            churn_stalls: churn.stalls,
            peak_rss_mib: sample.peak_rss_mib,
            avg_cpu_pct: sample.avg_cpu_pct,
            peak_cpu_pct: sample.peak_cpu_pct,
            cpu_ms: sample.cpu_ms,
            verified: verified && churn_ok,
        })
    }
    .await;
    if result.is_err()
        && let Ok(log_txt) = std::fs::read_to_string(ws.path.join("server.log"))
    {
        let tail: String = log_txt
            .lines()
            .rev()
            .take(40)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        eprintln!(
            "=== {label} swarm-tv server.log tail ===\n{tail}\n==============================="
        );
    }
    child.shutdown_and_wait();
    result
}

async fn run_swarm_pause_phase(
    client: &Client,
    bin_path: &Path,
    label: &str,
    swarm: &SwarmCtx,
) -> anyhow::Result<PauseTestReport> {
    let ws = TempWorkspace::new(&format!("{label}-swarmpause"))?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let (mut child, base_url, _, _) =
        spawn_server(bin_path, &ws.path, http_port, bt_port, client).await?;
    let pause_client = Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(15))
        .build()?;
    let result = async {
        configure_swarm_settings(client, &base_url, 64 * 1024 * 1024, 50).await?;
        tokio::time::sleep(Duration::from_millis(800)).await;
        let (hash, file_id) = upload_torrent(
            client,
            &base_url,
            swarm.torrent_bytes.as_ref(),
            "bench_swarm.mkv",
        )
        .await?;
        let stream_url =
            format!("{base_url}/stream/bench_swarm.mkv?link={hash}&index={file_id}&play");
        let dial_group = swarm.dial_all(bt_port);
        eprintln!("  [swarm-pause] upload done hash={hash}, dialed swarm peers");

        // 1. Open Reader A at offset 0%, read 4 MiB (verify byte-exact), then stop reading.
        let mut resp_a = pause_client
            .get(&stream_url)
            .header(reqwest::header::RANGE, "bytes=0-")
            .send()
            .await?
            .error_for_status()?;
        let mut read_a = 0usize;
        let mut expected_buf = Vec::new();
        let mut verified = true;
        while read_a < swarm.piece_len {
            let chunk = tokio::time::timeout(Duration::from_secs(45), resp_a.chunk())
                .await
                .context("Reader A initial 4 MiB timeout")??
                .context("Reader A unexpected EOF during initial 4 MiB")?;
            expected_buf.resize(chunk.len(), 0);
            deterministic_pattern_chunk(read_a, &mut expected_buf);
            if chunk.as_ref() != expected_buf.as_slice() {
                verified = false;
            }
            read_a += chunk.len();
        }
        let pause_start = Instant::now();
        eprintln!("  [swarm-pause] Reader A read {read_a} B, now paused (kept open)");

        // 2. Open Reader B at offset 50% and stream continuously at paced rate for 70s.
        let half_off = (swarm.size_bytes / 2) - ((swarm.size_bytes / 2) % swarm.piece_len);
        let rate_bps = 25.0 * 1024.0 * 1024.0 / 8.0;
        let url_b = stream_url.clone();
        let client_b = pause_client.clone();
        let reader_b_handle = tokio::spawn(async move {
            paced_playback(
                &client_b,
                &url_b,
                half_off,
                rate_bps,
                Duration::from_secs(78),
                None,
            )
            .await
        });

        // 3. After 65s..75s (allowing up to 10s for Reader A's 1 MiB socket buffer to finish filling
        // before the 60s idle timer starts), query POST /cache and assert Reader A's cursor is dropped.
        let mut readers_after_65s = 0usize;
        for check_sec in [65u64, 70, 75] {
            tokio::time::sleep_until(tokio::time::Instant::from_std(
                pause_start + Duration::from_secs(check_sec),
            ))
            .await;
            let cache_resp: Value = client
                .post(format!("{base_url}/cache"))
                .json(&serde_json::json!({ "action": "get", "hash": hash }))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let readers = cache_resp["Readers"]
                .as_array()
                .context("missing Readers array in /cache response")?;
            readers_after_65s = readers.len();
            eprintln!(
                "  [swarm-pause] /cache Readers at {check_sec}s: len={readers_after_65s} ({readers:?})"
            );
            if readers_after_65s == 1 {
                let active_start = readers[0]["Start"].as_i64().unwrap_or(-1);
                let half_piece = (half_off / swarm.piece_len) as i64;
                if active_start < half_piece.saturating_sub(2) {
                    anyhow::bail!(
                        "expected remaining reader near piece {half_piece}, got Start={active_start}"
                    );
                }
                break;
            }
        }
        if readers_after_65s != 1 {
            if !label.starts_with("Go") {
                anyhow::bail!(
                    "expected 1 active reader after idle pause, got {readers_after_65s}"
                );
            }
            verified = false;
        }

        // 4. At 78s, join Reader B and resume reading 4 MiB from Reader A.
        tokio::time::sleep_until(tokio::time::Instant::from_std(
            pause_start + Duration::from_secs(78),
        ))
        .await;
        let played_b = reader_b_handle
            .await
            .context("Reader B task join")?
            .context("Reader B paced playback")?;
        verified = verified && played_b.verified && played_b.bytes_read > 0;

        let t_resume = Instant::now();
        let mut resume_ttfb_ms = None;
        let mut resume_read = 0usize;
        while resume_read < swarm.piece_len {
            let chunk = tokio::time::timeout(Duration::from_secs(30), resp_a.chunk())
                .await
                .context("Reader A resume 4 MiB timeout")??
                .context("Reader A unexpected EOF on resume")?;
            if resume_ttfb_ms.is_none() {
                resume_ttfb_ms = Some(t_resume.elapsed().as_secs_f64() * 1000.0);
            }
            expected_buf.resize(chunk.len(), 0);
            deterministic_pattern_chunk(read_a + resume_read, &mut expected_buf);
            if chunk.as_ref() != expected_buf.as_slice() {
                verified = false;
            }
            resume_read += chunk.len();
        }
        let resume_4mib_ms = t_resume.elapsed().as_secs_f64() * 1000.0;
        drop(resp_a);
        dial_group.shutdown().await;

        Ok::<PauseTestReport, anyhow::Error>(PauseTestReport {
            readers_after_65s,
            resume_ttfb_ms: resume_ttfb_ms.unwrap_or(resume_4mib_ms),
            resume_4mib_ms,
            verified,
        })
    }
    .await;
    if result.is_err()
        && let Ok(log_txt) = std::fs::read_to_string(ws.path.join("server.log"))
    {
        let tail: String = log_txt
            .lines()
            .rev()
            .take(40)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        eprintln!(
            "=== {label} swarm-pause server.log tail ===\n{tail}\n==============================="
        );
    }
    child.shutdown_and_wait();
    result
}

async fn run_swarm_preempt_phase(
    client: &Client,
    bin_path: &Path,
    label: &str,
    base_swarm: &SwarmCtx,
) -> anyhow::Result<PreemptTestReport> {
    let ws = TempWorkspace::new(&format!("{label}-swarmpreempt"))?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let (mut child, base_url, _, _) =
        spawn_server(bin_path, &ws.path, http_port, bt_port, client).await?;
    let preempt_client = Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(15))
        .build()?;
    let result = async {
        const CONN_LIMIT: i64 = 8;
        configure_swarm_settings_with_conn_limit(
            client,
            &base_url,
            64 * 1024 * 1024,
            50,
            CONN_LIMIT,
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(800)).await;
        let (hash, file_id) = upload_torrent(
            client,
            &base_url,
            base_swarm.torrent_bytes.as_ref(),
            "bench_swarm.mkv",
        )
        .await?;
        let stream_url =
            format!("{base_url}/stream/bench_swarm.mkv?link={hash}&index={file_id}&play");

        let num_pieces = base_swarm.size_bytes.div_ceil(base_swarm.piece_len);
        let full = vec![true; num_pieces];
        let mut profiles = Vec::with_capacity(12);
        // 8 slow-drip seeders (0.8-1.5 Mbit/s, aggregate ~9 Mbit/s): keep last_useful_at_ms
        // ticking so 10s idle stall rotation never fires, but too slow for 25 Mbit/s playback.
        for kbps in [800u64, 900, 1000, 1100, 1200, 1300, 1400, 1500] {
            profiles.push(PeerProfile {
                have: full.clone(),
                bw_cap_bps: kbps * 1_000 / 8,
                rtt_ms: 40,
                choke_delay: Duration::ZERO,
                never_unchoke: false,
                die_after: None,
                join_delay: Duration::ZERO,
                dead: false,
                fast_seed: false,
            });
        }
        // 4 fast seeders (80 Mbit/s each) joining at t = 65s.
        for _ in 0..4 {
            profiles.push(PeerProfile {
                have: full.clone(),
                bw_cap_bps: 80 * 1_000_000 / 8,
                rtt_ms: 5,
                choke_delay: Duration::ZERO,
                never_unchoke: false,
                die_after: None,
                join_delay: Duration::from_secs(65),
                dead: false,
                fast_seed: true,
            });
        }
        let preempt_swarm = SwarmCtx {
            torrent_bytes: base_swarm.torrent_bytes.clone(),
            info_hash: base_swarm.info_hash,
            size_bytes: base_swarm.size_bytes,
            piece_len: base_swarm.piece_len,
            profiles,
            dial_handles: Arc::new(std::sync::Mutex::new(Vec::new())),
            tracker_port: 0,
            tracker_shutdown: None,
            tracker_task: None,
        };
        let dial_group = preempt_swarm.dial_all(bt_port);
        let t_start = Instant::now();
        eprintln!(
            "  [swarm-preempt] upload done hash={hash}, 8 slow-drip seeders active, 4 fast seeders join at +65s"
        );

        // 1. Stream at 4 Mbit/s for 65s so all 8 slow-drip incumbents cross 60s grace.
        let slow_rate_bps = 4.0 * 1024.0 * 1024.0 / 8.0;
        let slow_play = paced_playback(
            &preempt_client,
            &stream_url,
            0,
            slow_rate_bps,
            Duration::from_secs(65),
            None,
        )
        .await
        .context("preempt 65s slow-drip phase")?;
        let mut verified = slow_play.verified && slow_play.bytes_read > 0;

        // 2. Poll active_peers from t = 65s..72s while fast seeders dial in and preempt.
        let mut max_active_peers = 0i64;
        for sec in [66u64, 68, 70, 72] {
            tokio::time::sleep_until(tokio::time::Instant::from_std(
                t_start + Duration::from_secs(sec),
            ))
            .await;
            let status: Value = client
                .post(format!("{base_url}/torrents"))
                .json(&json!({ "action": "get", "hash": hash }))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let active = status["active_peers"].as_i64().unwrap_or(0);
            max_active_peers = max_active_peers.max(active);
            eprintln!("  [swarm-preempt] t={sec}s active_peers={active}");
        }

        // 3. t = 72s..92s: 20s paced playback at 25 Mbit/s.
        let fast_off = 64 * preempt_swarm.piece_len;
        let fast_rate_bps = 25.0 * 1024.0 * 1024.0 / 8.0;
        let fast_play = paced_playback(
            &preempt_client,
            &stream_url,
            fast_off,
            fast_rate_bps,
            Duration::from_secs(20),
            None,
        )
        .await
        .context("preempt 25 Mbit/s playback phase")?;
        let expected_fast_min_bytes = ((fast_rate_bps * 20.0) * 0.80) as usize;
        verified = verified
            && fast_play.verified
            && fast_play.bytes_read >= expected_fast_min_bytes
            && fast_play.stalls <= 1;

        let status_after: Value = client
            .post(format!("{base_url}/torrents"))
            .json(&json!({ "action": "get", "hash": hash }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let active_after = status_after["active_peers"].as_i64().unwrap_or(0);
        max_active_peers = max_active_peers.max(active_after);
        if max_active_peers > CONN_LIMIT {
            anyhow::bail!(
                "active_peers ({max_active_peers}) exceeded ConnectionsLimit ({CONN_LIMIT})"
            );
        }

        // 4. 3 seeks (4 MiB each at 30%, 60%, 85%).
        let mut seek_4mib = Vec::with_capacity(3);
        for pct in [30usize, 60, 85] {
            let off = preempt_swarm.size_bytes * pct / 100;
            let off = off - (off % preempt_swarm.piece_len);
            let t_s = Instant::now();
            let (_ttfb, got, ok, _) = stream_range_and_measure(
                &preempt_client,
                &stream_url,
                off,
                off + preempt_swarm.piece_len - 1,
                true,
            )
            .await?;
            seek_4mib.push(t_s.elapsed().as_secs_f64() * 1000.0);
            verified = verified && ok && got == preempt_swarm.piece_len;
        }
        let seek_4mib_median_ms = median_of(seek_4mib);
        dial_group.shutdown().await;

        Ok::<PreemptTestReport, anyhow::Error>(PreemptTestReport {
            play_stalls: fast_play.stalls,
            play_stall_max_ms: fast_play.stall_max_ms,
            seek_4mib_median_ms,
            max_active_peers,
            verified,
        })
    }
    .await;
    if result.is_err()
        && let Ok(log_txt) = std::fs::read_to_string(ws.path.join("server.log"))
    {
        let tail: String = log_txt
            .lines()
            .rev()
            .take(40)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        eprintln!(
            "=== {label} swarm-preempt server.log tail ===\n{tail}\n==============================="
        );
    }
    child.shutdown_and_wait();
    result
}

async fn run_suite_for_binary(
    label: &str,
    bin_path: &Path,
    client: &Client,
    seeder: &Bep3Seeder,
    torrent_bytes: &[u8],
    synth_mb: usize,
    args: &BenchArgs,
) -> anyhow::Result<ServerReport> {
    println!("\n=== Benchmarking {label} ({}) ===", bin_path.display());
    let binary_bytes = std::fs::metadata(bin_path)
        .with_context(|| format!("missing binary {}", bin_path.display()))?
        .len();

    // Warm up OS binary cache / Windows Defender one-time hash scan before timing startup.
    warmup_binary(bin_path, label).await?;

    // Phase A: Synthetic isolated multi-iteration run (DHT/PEX disabled so peers stay strictly loopback)
    let ws_synth = TempWorkspace::new(label)?;
    let http_port = free_loopback_port()?;
    let bt_port = free_loopback_port()?;
    let (mut child, base_url, startup_ms, version) =
        spawn_server(bin_path, &ws_synth.path, http_port, bt_port, client).await?;
    println!("  Ready in {startup_ms:.1} ms | version={version}");

    configure_server_settings(client, &base_url, true).await?;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let idle_rss_mib = sample_rss_mib(child.pid())?;
    println!("  Idle RSS: {idle_rss_mib:.2} MiB");

    let api = bench_api_throughput(client, &base_url).await?;
    println!(
        "  API 500x64: {:.0} req/s (p50={:.2}ms, p99={:.2}ms)",
        api.rps, api.p50_ms, api.p99_ms
    );

    let iterations = args.iterations.max(1);
    let mut synth_runs = Vec::with_capacity(iterations);
    for iter_idx in 0..iterations {
        let run = match bench_synthetic_streaming(
            client,
            &base_url,
            bt_port,
            child.pid(),
            seeder,
            torrent_bytes,
            synth_mb,
        )
        .await
        {
            Ok(s) => s,
            Err(err) => {
                if let Ok(log_txt) = std::fs::read_to_string(ws_synth.path.join("server.log")) {
                    let tail: String = log_txt
                        .lines()
                        .rev()
                        .take(40)
                        .collect::<Vec<_>>()
                        .into_iter()
                        .rev()
                        .collect::<Vec<_>>()
                        .join("\n");
                    eprintln!(
                        "=== {label} server.log tail ===\n{tail}\n==============================="
                    );
                }
                if let Ok(st) = client.get(format!("{base_url}/stat")).send().await
                    && let Ok(txt) = st.text().await
                {
                    eprintln!("=== {label} /stat ===\n{txt}\n=====================");
                }
                return Err(err);
            }
        };
        println!(
            "  Synth iter {}/{iterations} ({} MiB): play_ttfb={:.1}ms, throughput={:.1} MiB/s, seek_avg={:.1}ms, seek_p95={:.1}ms, peak_rss={:.1} MiB, verified={}",
            iter_idx + 1,
            run.file_mb,
            run.play_ttfb_ms,
            run.sustained_mbps,
            run.seek_avg_ttfb_ms,
            run.seek_p95_ttfb_ms,
            run.peak_rss_mib,
            run.data_verified
        );
        synth_runs.push(run);
    }
    let synth = SynthSummary::from_runs(synth_runs);
    println!(
        "  Synth median ({} iters): play_ttfb={}, throughput={}, seek_avg={}, seek_p95={}, verified={}",
        synth.iterations,
        synth.play_ttfb_ms.fmt_range(1, "ms"),
        synth.sustained_mbps.fmt_range(1, " MiB/s"),
        synth.seek_avg_ttfb_ms.fmt_range(1, "ms"),
        synth.seek_p95_ttfb_ms.fmt_range(1, "ms"),
        synth.all_verified
    );
    child.shutdown_and_wait();
    drop(ws_synth);

    // Phase B: Real magnet run (fresh instance with DHT/PEX enabled)
    let real = if args.skip_real {
        RealMagnetPerf {
            attempted: false,
            ok: false,
            note: "skipped (--skip-real)".to_owned(),
            resolve_ms: None,
            file_size_mib: None,
            play_ttfb_ms: None,
            burst_mbps: None,
            seek_avg_ttfb_ms: None,
            peers_play: None,
            peers_end: None,
            peak_rss_mib: 0.0,
            avg_cpu_pct: 0.0,
        }
    } else {
        let ws_real = TempWorkspace::new(&format!("{label}-real"))?;
        let http_p2 = free_loopback_port()?;
        let bt_p2 = free_loopback_port()?;
        let (mut child2, base2, _, _) =
            spawn_server(bin_path, &ws_real.path, http_p2, bt_p2, client).await?;
        configure_server_settings(client, &base2, false).await?;
        let perf = bench_real_magnet(
            client,
            &base2,
            child2.pid(),
            &args.real_magnet,
            args.real_timeout_secs,
        )
        .await;
        println!(
            "  Real magnet: ok={} ({}) | resolve={:?}ms | play_ttfb={:?}ms | burst={:?} MiB/s | peers={} | peak_rss={:.1} MiB",
            perf.ok,
            perf.note,
            perf.resolve_ms,
            perf.play_ttfb_ms,
            perf.burst_mbps,
            fmt_swarm_peers(perf.peers_play, perf.peers_end),
            perf.peak_rss_mib
        );
        child2.shutdown_and_wait();
        perf
    };

    Ok(ServerReport {
        label: label.to_owned(),
        version,
        binary_bytes,
        startup_ms,
        idle_rss_mib,
        api,
        synth,
        real,
    })
}

fn fmt_swarm_peers(play: Option<(i64, i64, i64)>, end: Option<(i64, i64, i64)>) -> String {
    match (play, end) {
        (Some((a1, s1, t1)), Some((a2, s2, t2))) => format!("{a1}/{s1}/{t1} -> {a2}/{s2}/{t2}"),
        (Some((a, s, t)), None) | (None, Some((a, s, t))) => format!("{a}/{s}/{t}"),
        (None, None) => "N/A".to_owned(),
    }
}

fn fmt_opt(val: Option<f64>, decimals: usize, suffix: &str) -> String {
    match val {
        Some(v) => format!("{v:.decimals$}{suffix}"),
        None => "N/A".to_owned(),
    }
}

fn median_of(mut vals: Vec<f64>) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_by(|a, b| a.total_cmp(b));
    percentile_sorted(&vals, 0.5)
}

async fn run_swarm_for_binary(
    label: &str,
    bin_path: &Path,
    client: &Client,
    args: &BenchArgs,
) -> anyhow::Result<SwarmBinaryReport> {
    let seed = args.swarm_seed;
    let playback_secs = args.swarm_playback_secs;
    let iterations = args.swarm_iterations;
    let pause_test = args.pause_test;
    let preempt_test = args.preempt_test;
    println!(
        "\n=== Swarm benchmarking {label} ({}) ===",
        bin_path.display()
    );
    let binary_bytes = std::fs::metadata(bin_path)
        .with_context(|| format!("missing binary {}", bin_path.display()))?
        .len();
    warmup_binary(bin_path, label).await?;

    let mut version = String::new();
    let mut startup_ms = 0.0f64;
    let mut tv_iters = Vec::new();
    let mut tv_preloads = Vec::new();
    let mut desktop_preloads = Vec::new();

    for iter_idx in 0..iterations.max(1) {
        println!("  swarm iteration {}/{iterations}", iter_idx + 1);
        let swarm = start_swarm(seed).await?;

        // Probe version/startup once per binary on the first TV spawn wrapper:
        // run_swarm_tv_iteration spawns internally, so capture version via a throwaway check
        // is avoided; instead read it from the first spawn inside the iteration by
        // spawning here would double cost â€” version is filled from iter 0 preload spawn below.
        let tv = run_swarm_tv_iteration(client, bin_path, label, &swarm, playback_secs).await?;
        println!(
            "    TV: cold_ttfb={:.0}ms cold4={:.0}ms stalls={} (max {:.0}ms) seek_avg={:.0}ms churn_recovery={:?}ms rss={:.1}MiB cpu={:.1}%/{:.1}% verified={}",
            tv.cold_ttfb_ms,
            tv.cold_4mib_ms,
            tv.play_stalls,
            tv.play_stall_max_ms,
            tv.seek_ttfbs_ms.iter().sum::<f64>() / tv.seek_ttfbs_ms.len().max(1) as f64,
            tv.churn_recovery_ms.map(|v| v.round()),
            tv.peak_rss_mib,
            tv.avg_cpu_pct,
            tv.peak_cpu_pct,
            tv.verified
        );
        tv_iters.push(tv);

        let tv_pre =
            run_swarm_preload_phase(client, bin_path, label, &swarm, 64 * 1024 * 1024, 50).await?;
        println!(
            "    TV preload: {} bytes in {:.0}ms | ttfb0={:.0}ms ttfb50={:.0}ms verified={}",
            tv_pre.goal_bytes,
            tv_pre.preload_ms,
            tv_pre.ttfb0_ms,
            tv_pre.ttfb50_ms,
            tv_pre.verified
        );
        tv_preloads.push(tv_pre);

        let desk_pre =
            run_swarm_preload_phase(client, bin_path, label, &swarm, 1024 * 1024 * 1024, 10)
                .await?;
        println!(
            "    DESKTOP preload: {} bytes in {:.0}ms | ttfb0={:.0}ms ttfb50={:.0}ms verified={}",
            desk_pre.goal_bytes,
            desk_pre.preload_ms,
            desk_pre.ttfb0_ms,
            desk_pre.ttfb50_ms,
            desk_pre.verified
        );
        desktop_preloads.push(desk_pre);

        // Capture version/startup from a lightweight probe spawn on first iteration.
        if version.is_empty() {
            let ws = TempWorkspace::new(&format!("{label}-swarmprobe"))?;
            let http_port = free_loopback_port()?;
            let bt_port = free_loopback_port()?;
            let (mut child, _, startup, ver) =
                spawn_server(bin_path, &ws.path, http_port, bt_port, client).await?;
            version = ver;
            startup_ms = startup;
            child.shutdown_and_wait();
        }
        swarm.shutdown().await;
    }

    let pause_report = if pause_test {
        let swarm = start_swarm(seed).await?;
        let pr = run_swarm_pause_phase(client, bin_path, label, &swarm).await?;
        swarm.shutdown().await;
        println!(
            "    PAUSE TEST: readers_at_65s={} resume_ttfb={:.0}ms resume_4mib={:.0}ms verified={}",
            pr.readers_after_65s, pr.resume_ttfb_ms, pr.resume_4mib_ms, pr.verified
        );
        Some(pr)
    } else {
        None
    };

    let preempt_report = if preempt_test {
        let swarm = start_swarm(seed).await?;
        let pr = run_swarm_preempt_phase(client, bin_path, label, &swarm).await?;
        swarm.shutdown().await;
        println!(
            "    PREEMPT TEST: stalls={} (max {:.0}ms) seek_4mib_med={:.0}ms max_active_peers={} verified={}",
            pr.play_stalls,
            pr.play_stall_max_ms,
            pr.seek_4mib_median_ms,
            pr.max_active_peers,
            pr.verified
        );
        Some(pr)
    } else {
        None
    };

    Ok(SwarmBinaryReport {
        label: label.to_owned(),
        version,
        binary_bytes,
        startup_ms,
        tv_iters,
        tv_preloads,
        desktop_preloads,
        pause_report,
        preempt_report,
    })
}

fn render_swarm_markdown(reports: &[SwarmBinaryReport], args: &BenchArgs) -> String {
    let mut md = String::new();
    let _ = writeln!(md, "# Swarm Benchmark: deterministic multi-peer suite\n");
    let _ = writeln!(
        md,
        "- **Swarm:** seeded (seed={}), 42 fake BEP-3 peers: 6 fast seeders, 4 mid seeders, 18 partial leechers (30-70% contiguous), 4 slow-drip (0.5-2 Mbit/s), 4 dead, 2 never-unchoke, 2 late joiners (+20s). TCP only; DHT/PEX disabled; peers proactively dial plain handshakes (tracker empty).",
        args.swarm_seed
    );
    let _ = writeln!(
        md,
        "- **Torrent:** 4 GiB virtual file, 4 MiB pieces, deterministic pattern (served from memory)."
    );
    let _ = writeln!(
        md,
        "- **Profiles:** TV = CacheSize 64 MiB / PreloadCache 50% (goal 32 MiB, phases A/B/C/E + preload); DESKTOP = CacheSize 1 GiB / PreloadCache 10% (goal ~100 MiB, preload phase only). ConnectionsLimit=25 both."
    );
    let _ = writeln!(
        md,
        "- **Workload:** A cold TTFB+first 4 MiB; B paced playback at 25 Mbit/s ({}s, stall = chunk gap excess >300ms); C seeks at 10/35/55/80/95% (4 MiB each); E churn (kill 2 fastest seeders at +6s of a paced segment, recovery = 3 consecutive on-time chunks); D preload completion + post-preload TTFB at 0%/50%.",
        args.swarm_playback_secs
    );
    for r in reports {
        let _ = writeln!(
            md,
            "- **{}:** `{}` ({:.2} MiB, startup {:.0} ms)",
            r.label,
            r.version,
            r.binary_bytes as f64 / 1048576.0,
            r.startup_ms
        );
    }
    md.push('\n');

    let header = reports
        .iter()
        .map(|r| format!("{} ({})", r.label, r.version))
        .collect::<Vec<_>>()
        .join(" | ");
    let _ = writeln!(md, "## TV profile (CacheSize 64 MiB)\n");
    let _ = writeln!(md, "| Metric | {header} |");
    let _ = writeln!(md, "|---|---:|");
    type SwarmRowFn = Box<dyn Fn(&SwarmBinaryReport) -> String>;
    let tv_rows: Vec<(&str, SwarmRowFn)> = vec![
        (
            "Cold TTFB (median)",
            Box::new(|r| {
                format!(
                    "{:.0} ms",
                    median_of(r.tv_iters.iter().map(|i| i.cold_ttfb_ms).collect())
                )
            }),
        ),
        (
            "Cold first 4 MiB (median)",
            Box::new(|r| {
                format!(
                    "{:.0} ms",
                    median_of(r.tv_iters.iter().map(|i| i.cold_4mib_ms).collect())
                )
            }),
        ),
        (
            "Playback stalls / max (median)",
            Box::new(|r| {
                let stalls = r.tv_iters.iter().map(|i| i.play_stalls as f64).collect();
                let maxs = r.tv_iters.iter().map(|i| i.play_stall_max_ms).collect();
                format!("{:.0} / {:.0} ms", median_of(stalls), median_of(maxs))
            }),
        ),
        (
            "Seek TTFB median (all seeks)",
            Box::new(|r| {
                let all: Vec<f64> = r
                    .tv_iters
                    .iter()
                    .flat_map(|i| i.seek_ttfbs_ms.clone())
                    .collect();
                format!("{:.0} ms", median_of(all))
            }),
        ),
        (
            "Seek 1 MiB median (all seeks)",
            Box::new(|r| {
                let all: Vec<f64> = r
                    .tv_iters
                    .iter()
                    .flat_map(|i| i.seek_1mib_ms.clone())
                    .collect();
                if all.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!("{:.0} ms", median_of(all))
                }
            }),
        ),
        (
            "Seek 4 MiB median (all seeks)",
            Box::new(|r| {
                let all: Vec<f64> = r
                    .tv_iters
                    .iter()
                    .flat_map(|i| i.seek_4mib_ms.clone())
                    .collect();
                format!("{:.0} ms", median_of(all))
            }),
        ),
        (
            "Seek TTFB per offset median (10/35/55/80/95%)",
            Box::new(|r| {
                (0..5)
                    .map(|k| {
                        let vals: Vec<f64> = r
                            .tv_iters
                            .iter()
                            .filter_map(|i| i.seek_ttfbs_ms.get(k).copied())
                            .collect();
                        format!("{:.0}", median_of(vals))
                    })
                    .collect::<Vec<_>>()
                    .join("/")
            }),
        ),
        (
            "Churn recovery (median, stalls)",
            Box::new(|r| {
                let vals: Vec<f64> = r
                    .tv_iters
                    .iter()
                    .filter_map(|i| i.churn_recovery_ms)
                    .collect();
                let stalls = median_of(r.tv_iters.iter().map(|i| i.churn_stalls as f64).collect());
                if vals.is_empty() {
                    format!("DNF (stalls {stalls:.0})")
                } else {
                    format!("{:.0} ms (stalls {stalls:.0})", median_of(vals))
                }
            }),
        ),
        (
            "Preload 32 MiB goal (median)",
            Box::new(|r| {
                if r.tv_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.0} ms (goal {} B)",
                        median_of(r.tv_preloads.iter().map(|p| p.preload_ms).collect()),
                        r.tv_preloads[0].goal_bytes
                    )
                }
            }),
        ),
        (
            "Post-preload TTFB 0% / 50% (median)",
            Box::new(|r| {
                if r.tv_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.0} / {:.0} ms",
                        median_of(r.tv_preloads.iter().map(|p| p.ttfb0_ms).collect()),
                        median_of(r.tv_preloads.iter().map(|p| p.ttfb50_ms).collect())
                    )
                }
            }),
        ),
        (
            "Preload Peak RSS (median)",
            Box::new(|r| {
                if r.tv_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.1} MiB",
                        median_of(r.tv_preloads.iter().map(|p| p.peak_rss_mib).collect())
                    )
                }
            }),
        ),
        (
            "Preload CPU avg / peak (CPU ms)",
            Box::new(|r| {
                if r.tv_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.1}% / {:.1}% ({:.0} ms)",
                        median_of(r.tv_preloads.iter().map(|p| p.avg_cpu_pct).collect()),
                        median_of(r.tv_preloads.iter().map(|p| p.peak_cpu_pct).collect()),
                        median_of(r.tv_preloads.iter().map(|p| p.cpu_ms as f64).collect())
                    )
                }
            }),
        ),
        (
            "Peak RSS (median)",
            Box::new(|r| {
                format!(
                    "{:.1} MiB",
                    median_of(r.tv_iters.iter().map(|i| i.peak_rss_mib).collect())
                )
            }),
        ),
        (
            "CPU avg / peak (CPU ms)",
            Box::new(|r| {
                format!(
                    "{:.1}% / {:.1}% ({:.0} ms)",
                    median_of(r.tv_iters.iter().map(|i| i.avg_cpu_pct).collect()),
                    median_of(r.tv_iters.iter().map(|i| i.peak_cpu_pct).collect()),
                    median_of(r.tv_iters.iter().map(|i| i.cpu_ms as f64).collect()),
                )
            }),
        ),
        (
            "Verified (all iterations)",
            Box::new(|r| {
                let ok = r.tv_iters.iter().all(|i| i.verified)
                    && r.tv_preloads.iter().all(|p| p.verified);
                ok.to_string()
            }),
        ),
        (
            "Idle-park pause test (70s)",
            Box::new(|r| match &r.pause_report {
                Some(p) => format!(
                    "readers@65s={} resume={:.0}/{:.0} ms verified={}",
                    p.readers_after_65s, p.resume_ttfb_ms, p.resume_4mib_ms, p.verified
                ),
                None => "skipped".to_owned(),
            }),
        ),
        (
            "Slow-drip preemption test (>=90s)",
            Box::new(|r| match &r.preempt_report {
                Some(p) => format!(
                    "stalls={} (max {:.0}ms) seek_med={:.0}ms peers<={} verified={}",
                    p.play_stalls,
                    p.play_stall_max_ms,
                    p.seek_4mib_median_ms,
                    p.max_active_peers,
                    p.verified
                ),
                None => "skipped".to_owned(),
            }),
        ),
    ];
    for (name, f) in &tv_rows {
        let cells = reports.iter().map(f).collect::<Vec<_>>().join(" | ");
        let _ = writeln!(md, "| {name} | {cells} |");
    }

    let _ = writeln!(md, "\n## DESKTOP profile (CacheSize 1 GiB, preload only)\n");
    let _ = writeln!(md, "| Metric | {header} |");
    let _ = writeln!(md, "|---|---:|");
    let desk_rows: Vec<(&str, SwarmRowFn)> = vec![
        (
            "Preload ~100 MiB (median)",
            Box::new(|r| {
                if r.desktop_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.0} ms (goal {} B)",
                        median_of(r.desktop_preloads.iter().map(|p| p.preload_ms).collect()),
                        r.desktop_preloads[0].goal_bytes
                    )
                }
            }),
        ),
        (
            "Post-preload TTFB 0% / 50% (median)",
            Box::new(|r| {
                if r.desktop_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.0} / {:.0} ms",
                        median_of(r.desktop_preloads.iter().map(|p| p.ttfb0_ms).collect()),
                        median_of(r.desktop_preloads.iter().map(|p| p.ttfb50_ms).collect())
                    )
                }
            }),
        ),
        (
            "Preload Peak RSS (median)",
            Box::new(|r| {
                if r.desktop_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.1} MiB",
                        median_of(r.desktop_preloads.iter().map(|p| p.peak_rss_mib).collect())
                    )
                }
            }),
        ),
        (
            "Preload CPU avg / peak (CPU ms)",
            Box::new(|r| {
                if r.desktop_preloads.is_empty() {
                    "N/A".to_owned()
                } else {
                    format!(
                        "{:.1}% / {:.1}% ({:.0} ms)",
                        median_of(r.desktop_preloads.iter().map(|p| p.avg_cpu_pct).collect()),
                        median_of(r.desktop_preloads.iter().map(|p| p.peak_cpu_pct).collect()),
                        median_of(r.desktop_preloads.iter().map(|p| p.cpu_ms as f64).collect())
                    )
                }
            }),
        ),
        (
            "Verified (all iterations)",
            Box::new(|r| r.desktop_preloads.iter().all(|p| p.verified).to_string()),
        ),
    ];
    for (name, f) in &desk_rows {
        let cells = reports.iter().map(f).collect::<Vec<_>>().join(" | ");
        let _ = writeln!(md, "| {name} | {cells} |");
    }
    md
}

fn render_markdown(go: &ServerReport, rs: &ServerReport, args: &BenchArgs) -> String {
    let mut md = String::new();
    let _ = writeln!(
        md,
        "# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`\n"
    );
    let _ = writeln!(
        md,
        "- **Go ({}):** `{}` (`{}`)",
        go.label,
        args.go_bin.display(),
        go.version
    );
    let _ = writeln!(
        md,
        "- **Rust ({}):** `{}` (`{}`)",
        rs.label,
        args.rs_bin.display(),
        rs.version
    );
    let _ = writeln!(
        md,
        "- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)"
    );
    let _ = writeln!(
        md,
        "- **Synthetic Payload:** `{} MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)",
        args.synth_mb
    );
    let _ = writeln!(
        md,
        "- **Stream + Seek Workload:** `{} MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = {}` iterations; median with `min..max`)\n",
        rs.synth.streamed_mb, rs.synth.iterations
    );

    let _ = writeln!(md, "## 1. Core & Synthetic Loopback Comparison\n");
    let _ = writeln!(
        md,
        "| Metric | Go (`{}`) | Rust (`{}`) | Ratio / Delta |",
        go.version, rs.version
    );
    let _ = writeln!(md, "|---|---:|---:|---:|");

    let bin_go_mb = go.binary_bytes as f64 / (1024.0 * 1024.0);
    let bin_rs_mb = rs.binary_bytes as f64 / (1024.0 * 1024.0);
    let _ = writeln!(
        md,
        "| Binary Size (incl. embedded Web UI) | {:.2} MiB | {:.2} MiB | {:.2}x smaller |",
        bin_go_mb,
        bin_rs_mb,
        bin_go_mb / bin_rs_mb.max(0.01)
    );
    let _ = writeln!(
        md,
        "| Startup Time (to `/echo` 200 OK) | {:.1} ms | {:.1} ms | {:.2}x |",
        go.startup_ms,
        rs.startup_ms,
        go.startup_ms / rs.startup_ms.max(0.1)
    );
    let _ = writeln!(
        md,
        "| Idle RSS Memory | {:.2} MiB | {:.2} MiB | {:.2}x |",
        go.idle_rss_mib,
        rs.idle_rss_mib,
        go.idle_rss_mib / rs.idle_rss_mib.max(0.01)
    );
    let _ = writeln!(
        md,
        "| API Throughput (`{}` reqs, `{}` conc) | {:.0} req/s ({:.0} ms) | {:.0} req/s ({:.0} ms) | {:.2}x |",
        go.api.requests,
        go.api.concurrency,
        go.api.rps,
        go.api.total_ms,
        rs.api.rps,
        rs.api.total_ms,
        rs.api.rps / go.api.rps.max(0.1)
    );
    let _ = writeln!(
        md,
        "| API Latency p50 / p95 / p99 | {:.2} / {:.2} / {:.2} ms | {:.2} / {:.2} / {:.2} ms | {:.2}x (p99) |",
        go.api.p50_ms,
        go.api.p95_ms,
        go.api.p99_ms,
        rs.api.p50_ms,
        rs.api.p95_ms,
        rs.api.p99_ms,
        go.api.p99_ms / rs.api.p99_ms.max(0.01)
    );
    let _ = writeln!(
        md,
        "| Stream Play TTFB (`0..`) | {} | {} | {:.2}x |",
        go.synth.play_ttfb_ms.fmt_range(1, " ms"),
        rs.synth.play_ttfb_ms.fmt_range(1, " ms"),
        go.synth.play_ttfb_ms.median / rs.synth.play_ttfb_ms.median.max(0.1)
    );
    let _ = writeln!(
        md,
        "| Sustained Stream Throughput (`{} MiB`) | {} | {} | {:.2}x |",
        rs.synth.streamed_mb,
        go.synth.sustained_mbps.fmt_range(1, " MiB/s"),
        rs.synth.sustained_mbps.fmt_range(1, " MiB/s"),
        rs.synth.sustained_mbps.median / go.synth.sustained_mbps.median.max(0.1)
    );
    let _ = writeln!(
        md,
        "| {} Rapid Range Seeks Avg TTFB | {} | {} | {:.2}x |",
        rs.synth.seek_count,
        go.synth.seek_avg_ttfb_ms.fmt_range(1, " ms"),
        rs.synth.seek_avg_ttfb_ms.fmt_range(1, " ms"),
        go.synth.seek_avg_ttfb_ms.median / rs.synth.seek_avg_ttfb_ms.median.max(0.1)
    );
    let _ = writeln!(
        md,
        "| {} Rapid Range Seeks p95 TTFB | {} | {} | {:.2}x |",
        rs.synth.seek_count,
        go.synth.seek_p95_ttfb_ms.fmt_range(1, " ms"),
        rs.synth.seek_p95_ttfb_ms.fmt_range(1, " ms"),
        go.synth.seek_p95_ttfb_ms.median / rs.synth.seek_p95_ttfb_ms.median.max(0.1)
    );
    let _ = writeln!(
        md,
        "| Streaming + Seeking Peak RSS Memory | {} | {} | {:.2}x |",
        go.synth.peak_rss_mib.fmt_range(2, " MiB"),
        rs.synth.peak_rss_mib.fmt_range(2, " MiB"),
        go.synth.peak_rss_mib.median / rs.synth.peak_rss_mib.median.max(0.01)
    );
    let _ = writeln!(
        md,
        "| Streaming + Seeking Avg / Peak CPU (CPU ms) | {:.1}% / {:.1}% ({:.0} ms) | {:.1}% / {:.1}% ({:.0} ms) | - |",
        go.synth.avg_cpu_pct.median,
        go.synth.peak_cpu_pct.median,
        go.synth.cpu_ms.median,
        rs.synth.avg_cpu_pct.median,
        rs.synth.peak_cpu_pct.median,
        rs.synth.cpu_ms.median
    );
    let _ = writeln!(
        md,
        "| Byte-Exact Integrity Verified | {} | {} | - |\n",
        go.synth.all_verified, rs.synth.all_verified
    );

    if rs.synth.iterations > 1 || go.synth.iterations > 1 {
        let _ = writeln!(
            md,
            "### Per-Iteration Synthetic Runs (`N = {}`)\n",
            rs.synth.iterations
        );
        let _ = writeln!(
            md,
            "| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |"
        );
        let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|---:|---|");
        for (name, runs) in [("Go", &go.synth.runs), ("Rust", &rs.synth.runs)] {
            for (idx, r) in runs.iter().enumerate() {
                let _ = writeln!(
                    md,
                    "| {} | {} | {:.1} ms | {:.1} MiB/s | {:.1} ms | {:.1} ms | {:.2} MiB | {} |",
                    name,
                    idx + 1,
                    r.play_ttfb_ms,
                    r.sustained_mbps,
                    r.seek_avg_ttfb_ms,
                    r.seek_p95_ttfb_ms,
                    r.peak_rss_mib,
                    r.data_verified
                );
            }
        }
        let _ = writeln!(md);
    }

    if go.real.attempted || rs.real.attempted {
        let _ = writeln!(md, "## 2. Real-World Magnet Comparison\n");
        let _ = writeln!(md, "- **Magnet:** `{}`\n", args.real_magnet);
        let _ = writeln!(
            md,
            "| Metric | Go (`{}`) | Rust (`{}`) |",
            go.version, rs.version
        );
        let _ = writeln!(md, "|---|---:|---:|");
        let _ = writeln!(
            md,
            "| Status / Note | {} ({}) | {} ({}) |",
            if go.real.ok { "OK" } else { "Incomplete" },
            go.real.note,
            if rs.real.ok { "OK" } else { "Incomplete" },
            rs.real.note
        );
        let _ = writeln!(
            md,
            "| Magnet Metadata Resolve Time | {} | {} |",
            fmt_opt(go.real.resolve_ms, 0, " ms"),
            fmt_opt(rs.real.resolve_ms, 0, " ms")
        );
        let _ = writeln!(
            md,
            "| Main Video File Size | {} | {} |",
            fmt_opt(go.real.file_size_mib, 1, " MiB"),
            fmt_opt(rs.real.file_size_mib, 1, " MiB")
        );
        let _ = writeln!(
            md,
            "| Play First-Byte Latency (TTFB) | {} | {} |",
            fmt_opt(go.real.play_ttfb_ms, 0, " ms"),
            fmt_opt(rs.real.play_ttfb_ms, 0, " ms")
        );
        let _ = writeln!(
            md,
            "| 8 MiB Burst Read Speed | {} | {} |",
            fmt_opt(go.real.burst_mbps, 2, " MiB/s"),
            fmt_opt(rs.real.burst_mbps, 2, " MiB/s")
        );
        let _ = writeln!(
            md,
            "| 5-Point Seek Avg TTFB | {} | {} |",
            fmt_opt(go.real.seek_avg_ttfb_ms, 0, " ms"),
            fmt_opt(rs.real.seek_avg_ttfb_ms, 0, " ms")
        );
        let _ = writeln!(
            md,
            "| Live Swarm Peers (Active / Seeders / Total) | {} | {} |",
            fmt_swarm_peers(go.real.peers_play, go.real.peers_end),
            fmt_swarm_peers(rs.real.peers_play, rs.real.peers_end)
        );
        let _ = writeln!(
            md,
            "| Peak RSS Memory (Live Swarm) | {:.2} MiB | {:.2} MiB |",
            go.real.peak_rss_mib, rs.real.peak_rss_mib
        );
        let _ = writeln!(
            md,
            "| Avg CPU Usage (Live Swarm) | {:.1}% | {:.1}% |\n",
            go.real.avg_cpu_pct, rs.real.avg_cpu_pct
        );
    }

    md
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    torrserver_rs::init_crypto_provider();
    let args = BenchArgs::parse();

    if !args.go_bin.exists() {
        bail!("Go binary not found at {}", args.go_bin.display());
    }
    if !args.rs_bin.exists() {
        bail!("Rust binary not found at {}", args.rs_bin.display());
    }

    let client = Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(128)
        .timeout(Duration::from_secs(60))
        .build()?;

    if args.swarm {
        let mut bins: Vec<(String, PathBuf)> = vec![
            ("Go (original)".to_owned(), args.go_bin.clone()),
            ("Rust-A".to_owned(), args.rs_bin.clone()),
        ];
        if let Some(third) = &args.third_bin {
            if !third.exists() {
                bail!("third binary not found at {}", third.display());
            }
            bins.push((args.third_label.clone(), third.clone()));
        }
        let mut reports = Vec::new();
        for (label, path) in &bins {
            let report = run_swarm_for_binary(label, path, &client, &args).await?;
            reports.push(report);
        }
        let markdown = render_swarm_markdown(&reports, &args);
        std::fs::write(&args.out_md, &markdown)
            .with_context(|| format!("failed to write {}", args.out_md.display()))?;
        println!(
            "\nSwarm benchmark complete! Report written to {}",
            args.out_md.display()
        );
        println!("\n{markdown}");
        return Ok(());
    }

    let synth_bytes = args.synth_mb * 1024 * 1024;
    println!(
        "Generating & seeding {} MiB deterministic payload on 127.0.0.1...",
        args.synth_mb
    );
    let t_seed = Instant::now();
    let (seeder, torrent_bytes, info_hash, announce_url) =
        start_local_seeder("bench_synth.mkv", synth_bytes).await?;
    println!(
        "Seeder ready in {:.2}s | hash={info_hash} | tracker={announce_url}",
        t_seed.elapsed().as_secs_f64()
    );

    let go_report = run_suite_for_binary(
        "Go-Original",
        &args.go_bin,
        &client,
        &seeder,
        &torrent_bytes,
        args.synth_mb,
        &args,
    )
    .await?;
    let rs_report = run_suite_for_binary(
        "Rust-torrserver-rs",
        &args.rs_bin,
        &client,
        &seeder,
        &torrent_bytes,
        args.synth_mb,
        &args,
    )
    .await?;

    drop(seeder);

    let markdown = render_markdown(&go_report, &rs_report, &args);
    std::fs::write(&args.out_md, &markdown)
        .with_context(|| format!("failed to write {}", args.out_md.display()))?;
    println!(
        "\nBenchmark complete! Report written to {}",
        args.out_md.display()
    );
    println!("\n{markdown}");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn paced_playback_counts_terminal_stall_and_fails_progress() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await;
            let mut chunk = vec![0u8; 16 * 1024];
            deterministic_pattern_chunk(0, &mut chunk);
            let hdr = "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n";
            sock.write_all(hdr.as_bytes()).await.expect("write hdr");
            sock.write_all(&chunk).await.expect("write first chunk");
            // Hold socket open past budget without sending more data.
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        torrserver_rs::init_crypto_provider();
        let client = Client::builder().no_proxy().build().expect("client");
        let budget = Duration::from_millis(800);
        let rate_bps = 10.0 * 1024.0 * 1024.0 / 8.0;
        let outcome = paced_playback(
            &client,
            &format!("http://127.0.0.1:{port}/stream"),
            0,
            rate_bps,
            budget,
            None,
        )
        .await
        .expect("paced_playback ok");

        assert_eq!(outcome.end_reason, PacedEndReason::ChunkTimeout);
        assert!(outcome.stalls >= 1, "expected terminal stall");
        assert!(outcome.stall_max_ms >= 300.0);
        assert!(!paced_outcome_meets_progress(
            &outcome, rate_bps, budget, false
        ));
        server.abort();
    }

    #[test]
    fn bandwidth_pacer_caps_burst_after_long_idle() {
        let bw_cap_bps = 10 * 1024 * 1024 / 8; // 10 Mibit/s
        let mut t = Instant::now();
        let mut pacer = BandwidthPacer::new(t, bw_cap_bps, Duration::from_millis(50));

        // First chunk is sent immediately without artificial TTFB delay.
        assert_eq!(pacer.advance(t, 16 * 1024), Duration::ZERO);

        // Jump 4s forward (long idle) and send 256 x 16 KiB = 4 MiB.
        t += Duration::from_secs(4);
        let mut total_wait = Duration::ZERO;
        for _ in 0..256 {
            let w = pacer.advance(t, 16 * 1024);
            t += w;
            total_wait += w;
        }
        assert!(
            total_wait >= Duration::from_secs(3) && total_wait <= Duration::from_millis(3600),
            "expected cumulative wait in [3.0s, 3.6s] after idle burst, got {total_wait:?}"
        );
    }

    #[tokio::test]
    async fn swarm_ctx_and_dial_group_shutdown_release_tracker_port() {
        let swarm = start_swarm_with_size(42, 64 * 1024, 16 * 1024)
            .await
            .expect("start_swarm_with_size");
        let tracker_port = swarm.tracker_port;
        let closed_port = free_loopback_port().expect("closed port");
        let dial_group = swarm.dial_all(closed_port);
        dial_group.shutdown().await;
        swarm.shutdown().await;

        let rebound = tokio::net::TcpListener::bind(("127.0.0.1", tracker_port)).await;
        assert!(
            rebound.is_ok(),
            "tracker port {tracker_port} must be released after SwarmCtx::shutdown"
        );
    }

    #[tokio::test]
    async fn process_sampler_rejects_vanished_pid_and_init_error() {
        assert!(validate_resource_sample(Err(anyhow::anyhow!("boom")), 1).is_err());

        #[cfg(windows)]
        let mut child = std::process::Command::new("cmd")
            .args(["/c", "exit", "0"])
            .spawn()
            .expect("spawn short child");
        #[cfg(not(windows))]
        let mut child = std::process::Command::new("true")
            .spawn()
            .expect("spawn short child");
        let dead_pid = child.id();
        let _ = child.wait();

        let sampler = ProcessSampler::start(dead_pid);
        assert!(
            sampler.is_err(),
            "sampling a vanished PID must fail fast at start"
        );
    }

    #[tokio::test]
    async fn process_sampler_measures_cpu_ms_on_short_busy_loop() {
        let sampler = ProcessSampler::start(std::process::id()).expect("start sampler");
        let deadline = Instant::now() + Duration::from_millis(120);
        let mut acc = 1u64;
        while Instant::now() < deadline {
            acc = std::hint::black_box(acc.wrapping_mul(6364136223846793005).wrapping_add(1));
        }
        std::hint::black_box(acc);
        let sample = sampler.finish().await.expect("finish sampler");
        assert!(
            sample.cpu_ms > 0,
            "expected cpu_ms > 0 on short busy loop, got {sample:?}"
        );
        assert!(
            sample.avg_cpu_pct > 0.0,
            "expected avg_cpu_pct > 0.0, got {sample:?}"
        );
        assert!(
            sample.peak_cpu_pct >= sample.avg_cpu_pct,
            "expected peak_cpu_pct >= avg_cpu_pct, got {sample:?}"
        );
        assert!(
            sample.peak_rss_mib > 0.0,
            "expected peak_rss_mib > 0.0, got {sample:?}"
        );
    }

    async fn exchange_bep3_handshake_and_read_bf_choke(
        client: &mut TcpStream,
        info_hash: [u8; 20],
    ) {
        let mut hs = [0u8; 68];
        hs[0] = 19;
        hs[1..20].copy_from_slice(b"BitTorrent protocol");
        hs[28..48].copy_from_slice(&info_hash);
        hs[48..68].copy_from_slice(b"-TS0100-testclient01");
        client.write_all(&hs).await.expect("write hs");
        let mut peer_hs = [0u8; 68];
        client.read_exact(&mut peer_hs).await.expect("read hs");
        assert_eq!(&peer_hs[28..48], &info_hash);

        // Read Bitfield message.
        let mut len_buf = [0u8; 4];
        client.read_exact(&mut len_buf).await.expect("read bf len");
        let bf_len = u32::from_be_bytes(len_buf) as usize;
        let mut bf_payload = vec![0u8; bf_len];
        client
            .read_exact(&mut bf_payload)
            .await
            .expect("read bf payload");
        assert_eq!(bf_payload[0], 5);

        // Read initial Choke message.
        let mut choke = [0u8; 5];
        client.read_exact(&mut choke).await.expect("read choke");
        assert_eq!(choke, [0, 0, 0, 1, 0]);
    }

    fn test_swarm_profile(choke_delay: Duration, never_unchoke: bool) -> PeerProfile {
        PeerProfile {
            have: vec![true; 4],
            bw_cap_bps: 0,
            rtt_ms: 0,
            choke_delay,
            never_unchoke,
            join_delay: Duration::ZERO,
            die_after: None,
            dead: false,
            fast_seed: true,
        }
    }

    #[tokio::test]
    async fn serve_swarm_connection_unchokes_silent_peer_after_choke_delay() {
        let info_hash = [0x11u8; 20];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.expect("accept");
            serve_swarm_connection(
                sock,
                info_hash,
                4,
                64 * 1024,
                16 * 1024,
                test_swarm_profile(Duration::from_millis(150), false),
                false,
                0,
            )
            .await;
        });

        let mut client = TcpStream::connect(addr).await.expect("connect");
        exchange_bep3_handshake_and_read_bf_choke(&mut client, info_hash).await;
        // Send Interested and stay completely silent.
        client.write_all(&[0, 0, 0, 1, 2]).await.expect("write int");

        let mut unchoke = [0u8; 5];
        tokio::time::timeout(Duration::from_millis(500), client.read_exact(&mut unchoke))
            .await
            .expect("unchoke timeout")
            .expect("read unchoke");
        assert_eq!(unchoke, [0, 0, 0, 1, 1]);
        server.abort();
    }

    #[tokio::test]
    async fn serve_swarm_connection_never_unchoke_stays_choked() {
        let info_hash = [0x22u8; 20];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.expect("accept");
            serve_swarm_connection(
                sock,
                info_hash,
                4,
                64 * 1024,
                16 * 1024,
                test_swarm_profile(Duration::from_millis(50), true),
                false,
                1,
            )
            .await;
        });

        let mut client = TcpStream::connect(addr).await.expect("connect");
        exchange_bep3_handshake_and_read_bf_choke(&mut client, info_hash).await;
        client.write_all(&[0, 0, 0, 1, 2]).await.expect("write int");

        let mut buf = [0u8; 5];
        let res =
            tokio::time::timeout(Duration::from_millis(250), client.read_exact(&mut buf)).await;
        assert!(res.is_err(), "never_unchoke peer must stay choked");
        server.abort();
    }
}
