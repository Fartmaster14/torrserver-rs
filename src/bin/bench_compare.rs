#![forbid(unsafe_code)]

use std::{
    collections::VecDeque,
    fmt::Write as _,
    fs::File,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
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
    let mut piece_buf = vec![0u8; SYNTH_PIECE_LEN];
    let num_pieces = size_bytes.div_ceil(SYNTH_PIECE_LEN);
    let mut pieces_sha1 = Vec::with_capacity(num_pieces * 20);

    let mut offset = 0usize;
    while offset < size_bytes {
        let take = (size_bytes - offset).min(SYNTH_PIECE_LEN);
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
    info.extend_from_slice(format!("12:piece lengthi{SYNTH_PIECE_LEN}e").as_bytes());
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

struct ProcessSampler {
    stop: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<(f64, f64, f64)>,
}

impl ProcessSampler {
    fn start(pid_u32: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let handle = tokio::spawn(async move {
            let pid = Pid::from_u32(pid_u32);
            let Ok(mut sys) = System::new() else {
                return (0.0, 0.0, 0.0);
            };
            let kind = ProcessRefreshKind::nothing().with_memory().with_cpu();
            sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);

            let mut peak_rss_bytes: u64 = 0;
            let mut peak_cpu: f32 = 0.0;
            let mut cpu_sum: f64 = 0.0;
            let mut cpu_samples: usize = 0;

            while !stop_flag.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(200)).await;
                sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
                if let Some(proc_info) = sys.process(pid) {
                    peak_rss_bytes = peak_rss_bytes.max(proc_info.memory());
                    let cpu = proc_info.cpu_usage();
                    peak_cpu = peak_cpu.max(cpu);
                    cpu_sum += cpu as f64;
                    cpu_samples += 1;
                }
            }

            let avg_cpu = if cpu_samples > 0 {
                cpu_sum / cpu_samples as f64
            } else {
                0.0
            };
            (
                peak_rss_bytes as f64 / (1024.0 * 1024.0),
                avg_cpu,
                peak_cpu as f64,
            )
        });
        Self { stop, handle }
    }

    async fn finish(self) -> (f64, f64, f64) {
        self.stop.store(true, Ordering::Relaxed);
        self.handle.await.unwrap_or((0.0, 0.0, 0.0))
    }
}

fn sample_rss_mib(pid_u32: u32) -> f64 {
    let pid = Pid::from_u32(pid_u32);
    let Ok(mut sys) = System::new() else {
        return 0.0;
    };
    let kind = ProcessRefreshKind::nothing().with_memory();
    sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
    sys.process(pid)
        .map(|p| p.memory() as f64 / (1024.0 * 1024.0))
        .unwrap_or(0.0)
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
) -> anyhow::Result<(f64, usize, bool)> {
    let t0 = Instant::now();
    let mut resp = client
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .with_context(|| format!("GET {url} range {start}-{end}"))?;
    if !resp.status().is_success() {
        bail!("stream request failed with {}", resp.status());
    }

    let mut ttfb_ms: Option<f64> = None;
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
    }

    if total_read != expected_len {
        eprintln!("LEN MISMATCH at range {start}-{end}: got {total_read}, expected {expected_len}");
        verified = false;
    }
    Ok((
        ttfb_ms.unwrap_or_else(|| t0.elapsed().as_secs_f64() * 1000.0),
        total_read,
        verified,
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

    let sampler = ProcessSampler::start(pid);

    // 1. Sequential 128 MiB streaming (2x 64 MiB cache window)
    let stream_bytes = SYNTH_READ_LIMIT_BYTES.min(total_bytes);
    let t_stream = Instant::now();
    let (play_ttfb_ms, read_len, seq_ok) =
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
        let (ttfb, got_len, ok) =
            stream_range_and_measure(client, &stream_url, offset, end, true).await?;
        if got_len != SEEK_CHUNK_BYTES || !ok {
            all_ok = false;
        }
        seek_ttfbs.push(ttfb);
    }

    let (peak_rss_mib, avg_cpu_pct, peak_cpu_pct) = sampler.finish().await;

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
                    let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
                    return RealMagnetPerf {
                        attempted: true,
                        ok: false,
                        note: "add response missing hash".to_owned(),
                        resolve_ms: None,
                        file_size_mib: None,
                        play_ttfb_ms: None,
                        burst_mbps: None,
                        seek_avg_ttfb_ms: None,
                        peers_play: None,
                        peers_end: None,
                        peak_rss_mib,
                        avg_cpu_pct,
                    };
                }
            },
            Err(err) => {
                let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
                return RealMagnetPerf {
                    attempted: true,
                    ok: false,
                    note: format!("invalid add JSON: {err}"),
                    resolve_ms: None,
                    file_size_mib: None,
                    play_ttfb_ms: None,
                    burst_mbps: None,
                    seek_avg_ttfb_ms: None,
                    peers_play: None,
                    peers_end: None,
                    peak_rss_mib,
                    avg_cpu_pct,
                };
            }
        },
        Ok(resp) => {
            let st = resp.status();
            let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note: format!("add HTTP {st}"),
                resolve_ms: None,
                file_size_mib: None,
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play: None,
                peers_end: None,
                peak_rss_mib,
                avg_cpu_pct,
            };
        }
        Err(err) => {
            let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note: format!("add failed: {err}"),
                resolve_ms: None,
                file_size_mib: None,
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play: None,
                peers_end: None,
                peak_rss_mib,
                avg_cpu_pct,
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
        let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
        let _ = client
            .post(format!("{base_url}/torrents"))
            .json(&json!({ "action": "rem", "hash": hash }))
            .send()
            .await;
        return RealMagnetPerf {
            attempted: true,
            ok: false,
            note: format!("metadata resolve timed out after {timeout_secs}s"),
            resolve_ms: None,
            file_size_mib: None,
            play_ttfb_ms: None,
            burst_mbps: None,
            seek_avg_ttfb_ms: None,
            peers_play: None,
            peers_end: None,
            peak_rss_mib,
            avg_cpu_pct,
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
        Ok(Ok((ttfb, got, _))) if got > 0 => {
            let secs = t_burst.elapsed().as_secs_f64().max(1e-6);
            (ttfb, (got as f64 / (1024.0 * 1024.0)) / secs)
        }
        Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
            let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
            let _ = client
                .post(format!("{base_url}/torrents"))
                .json(&json!({ "action": "rem", "hash": hash }))
                .send()
                .await;
            return RealMagnetPerf {
                attempted: true,
                ok: false,
                note: "stream play timed out or failed".to_owned(),
                resolve_ms: Some(resolve_ms),
                file_size_mib: Some(file_size_mib),
                play_ttfb_ms: None,
                burst_mbps: None,
                seek_avg_ttfb_ms: None,
                peers_play,
                peers_end: None,
                peak_rss_mib,
                avg_cpu_pct,
            };
        }
    };

    // 5 rapid seeks across real video file (10%, 35%, 60%, 80%, 92%)
    let mut seek_ttfbs = Vec::new();
    for pct in [0.10f64, 0.35, 0.60, 0.80, 0.92] {
        let max_off = (file_len as usize).saturating_sub(SEEK_CHUNK_BYTES);
        let offset = (max_off as f64 * pct) as usize;
        let end = (offset + SEEK_CHUNK_BYTES - 1).min(file_len as usize - 1);
        if let Ok(Ok((ttfb, _, _))) = tokio::time::timeout(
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

    let (peak_rss_mib, avg_cpu_pct, _) = sampler.finish().await;
    let _ = client
        .post(format!("{base_url}/torrents"))
        .json(&json!({ "action": "rem", "hash": hash }))
        .send()
        .await;

    RealMagnetPerf {
        attempted: true,
        ok: true,
        note: format!("{}/5 seeks OK", seek_ttfbs.len()),
        resolve_ms: Some(resolve_ms),
        file_size_mib: Some(file_size_mib),
        play_ttfb_ms: Some(play_ttfb_ms),
        burst_mbps: Some(burst_mbps),
        seek_avg_ttfb_ms,
        peers_play,
        peers_end,
        peak_rss_mib,
        avg_cpu_pct,
    }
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
    let idle_rss_mib = sample_rss_mib(child.pid());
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
        "| Streaming + Seeking Avg / Peak CPU | {:.1}% / {:.1}% | {:.1}% / {:.1}% | - |",
        go.synth.avg_cpu_pct.median,
        go.synth.peak_cpu_pct.median,
        rs.synth.avg_cpu_pct.median,
        rs.synth.peak_cpu_pct.median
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
