# Post-v0.1.4 Stabilization — Benchmark Results

- **Rust binary:** `.\target\release\torrserver-rs.exe` (`MatriX.150.rs-0.1.4`, `8.81 MiB`)
- **Go binary:** `dist/TorrServer-windows-amd64.exe` (`MatriX.151`, `60.97 MiB`)
- **Verification gate (`just check`):** `fmt-check` ok, `clippy --all-targets -- -D warnings -D clippy::await_holding_lock -W clippy::large_futures` 0 lints, `cargo test` (`127` lib + `2` bin + `4` `torrserver-android` passed), `test-rqbit` (`77` passed, `5` ignored with `--test-threads=1`).

---

## 1. Swarm Benchmark (`--swarm --preempt-test`)

- **Swarm:** seeded (`seed=42`), 42 fake BEP-3 peers: 6 fast seeders, 4 mid seeders, 18 partial leechers (30–70% contiguous), 4 slow-drip (0.5–2 Mbit/s), 4 dead, 2 never-unchoke, 2 late joiners (+20s). TCP only; DHT/PEX disabled; peers proactively dial plain handshakes (tracker empty).
- **Torrent:** 4 GiB virtual file, 4 MiB pieces, deterministic pattern (served from memory).
- **Profiles:** TV = `CacheSize 64 MiB` / `PreloadCache 50%` (goal 32 MiB, phases A/B/C/E + preload); DESKTOP = `CacheSize 1 GiB` / `PreloadCache 10%` (goal ~100 MiB, preload phase only). `ConnectionsLimit=25` both.
- **Workload:** A cold TTFB + first 4 MiB; B paced playback at 25 Mbit/s (30s, stall = chunk gap excess >300ms); C seeks at 10/35/55/80/95% (4 MiB each); E churn (kill 2 fastest seeders at +6s of a paced segment, recovery = 3 consecutive on-time chunks); D preload completion + post-preload TTFB at 0%/50%.

### TV profile (`CacheSize 64 MiB`)

| Metric | Go (original) (`MatriX.151`) | Rust-A (`MatriX.150.rs-0.1.4`) |
|---|---:|---:|
| Startup Time | 270 ms | 82 ms |
| Cold TTFB (median) | 181 ms | 177 ms |
| Cold first 4 MiB (median) | 16015 ms | 14438 ms |
| Playback stalls / max (median) | 0 / 0 ms | 0 / 0 ms |
| Seek TTFB median (all seeks) | 14 ms | 156 ms |
| Seek 4 MiB median (all seeks) | 109 ms | 219 ms |
| Seek TTFB per offset median (10/35/55/80/95%) | 178/14/13/4/98 | 182/166/62/156/185 |
| Churn recovery (median, stalls) | 274 ms (stalls 0) | 327 ms (stalls 0) |
| Preload 32 MiB goal (median) | 10017 ms (goal 33554432 B) | 22113 ms (goal 33554432 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 30 ms | 2 / 62 ms |
| Peak RSS (median) | 213.1 MiB | 85.0 MiB |
| Verified (all iterations) | true | true |
| Idle-park pause test (70s) | skipped | skipped |
| Slow-drip preemption test (`>=90s`) | `stalls=0 (max 0ms) seek_med=112ms peers<=8 verified=true` | `stalls=0 (max 0ms) seek_med=181ms peers<=8 verified=true` |

### DESKTOP profile (`CacheSize 1 GiB`, preload only)

| Metric | Go (original) (`MatriX.151`) | Rust-A (`MatriX.150.rs-0.1.4`) |
|---|---:|---:|
| Preload ~100 MiB (median) | 12465 ms (goal 107374176 B) | 26782 ms (goal 107374182 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 30 ms | 2 / 252 ms |
| Verified (all iterations) | true | true |

### Per-iteration Swarm Runs

- **Go (iter 1):** `cold_ttfb=162ms cold4=16015ms stalls=0 (max 0ms) seek_avg=37ms churn_recovery=274.0ms rss=213.0MiB verified=true`, `TV preload=33554432B in 9115ms (ttfb0=2ms ttfb50=13ms)`, `DESKTOP preload=107374176B in 8383ms (ttfb0=2ms ttfb50=30ms)`
- **Go (iter 2):** `cold_ttfb=181ms cold4=9081ms stalls=0 (max 0ms) seek_avg=60ms churn_recovery=244.0ms rss=213.1MiB verified=true`, `TV preload=33554432B in 10017ms (ttfb0=2ms ttfb50=30ms)`, `DESKTOP preload=107374176B in 12465ms (ttfb0=2ms ttfb50=29ms)`
- **Go (`--preempt-test`):** `t=66/68/70/72s active_peers=8`, `stalls=0 (max 0ms) seek_4mib_med=112ms max_active_peers=8 verified=true`
- **Rust-A (iter 1):** `cold_ttfb=177ms cold4=14438ms stalls=0 (max 0ms) seek_avg=110ms churn_recovery=327.0ms rss=85.0MiB verified=true`, `TV preload=33554432B in 21434ms (ttfb0=2ms ttfb50=62ms)`, `DESKTOP preload=107374182B in 24647ms (ttfb0=1ms ttfb50=252ms)`
- **Rust-A (iter 2):** `cold_ttfb=165ms cold4=11344ms stalls=0 (max 0ms) seek_avg=119ms churn_recovery=286.0ms rss=84.7MiB verified=true`, `TV preload=33554432B in 22113ms (ttfb0=1ms ttfb50=47ms)`, `DESKTOP preload=107374182B in 26782ms (ttfb0=2ms ttfb50=37ms)`
- **Rust-A (`--preempt-test`):** `t=66/68/70/72s active_peers=8`, `stalls=0 (max 0ms) seek_4mib_med=181ms max_active_peers=8 verified=true`

---

## 2. Core, Synthetic Loopback & Real Magnet (`--iterations 3`)

- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

### Core & Synthetic Loopback Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.4`) | Ratio / Delta |
|---|---:|---:|---:|
| Binary Size (incl. embedded Web UI) | 60.97 MiB | 8.81 MiB | 6.92x smaller |
| Startup Time (to `/echo` 200 OK) | 256.9 ms | 79.3 ms | 3.24x |
| Idle RSS Memory | 43.29 MiB | 11.15 MiB | 3.88x |
| API Throughput (`500` reqs, `64` conc) | 47529 req/s (11 ms) | 60573 req/s (8 ms) | 1.27x |
| API Latency p50 / p95 / p99 | 0.38 / 7.71 / 8.84 ms | 0.79 / 2.04 / 2.73 ms | 3.24x (p99) |
| Stream Play TTFB (`0..`) | 4.9 ms (4.3..5.1) | 3.2 ms (2.2..7.0) | 1.55x |
| Sustained Stream Throughput (`128 MiB`) | 573.5 MiB/s (568.4..677.5) | 902.2 MiB/s (890.6..966.3) | 1.57x |
| 20 Rapid Range Seeks Avg TTFB | 6.7 ms (5.8..8.9) | 1.9 ms (1.8..2.0) | 3.50x |
| 20 Rapid Range Seeks p95 TTFB | 9.3 ms (9.1..15.2) | 3.0 ms (2.6..3.6) | 3.16x |
| Streaming + Seeking Peak RSS Memory | 118.23 MiB (117.21..122.61) | 81.00 MiB (80.82..81.27) | 1.46x |
| Streaming + Seeking Avg / Peak CPU | 171.4% / 342.9% | 0.0% / 0.0% | - |
| Byte-Exact Integrity Verified | true | true | - |

### Per-Iteration Synthetic Runs (`N = 3`)

| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 1 | 4.9 ms | 573.5 MiB/s | 8.9 ms | 15.2 ms | 117.21 MiB | true |
| Go | 2 | 5.1 ms | 677.5 MiB/s | 5.8 ms | 9.1 ms | 122.61 MiB | true |
| Go | 3 | 4.3 ms | 568.4 MiB/s | 6.7 ms | 9.3 ms | 118.23 MiB | true |
| Rust | 1 | 3.2 ms | 902.2 MiB/s | 1.9 ms | 3.0 ms | 81.00 MiB | true |
| Rust | 2 | 2.2 ms | 966.3 MiB/s | 2.0 ms | 3.6 ms | 81.27 MiB | true |
| Rust | 3 | 7.0 ms | 890.6 MiB/s | 1.8 ms | 2.6 ms | 80.82 MiB | true |

### Real-World Magnet Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.4`) |
|---|---:|---:|
| Status / Note | Incomplete (metadata resolve timed out after 45s) | OK (5/5 seeks OK) |
| Magnet Metadata Resolve Time | N/A | 1581 ms |
| Main Video File Size | N/A | 7092.1 MiB |
| Play First-Byte Latency (TTFB) | N/A | 197 ms |
| 8 MiB Burst Read Speed | N/A | 7.88 MiB/s |
| 5-Point Seek Avg TTFB | N/A | 411 ms |
| Live Swarm Peers (Active / Seeders / Total) | N/A | 11/11/734 -> 12/12/1518 |
| Peak RSS Memory (Live Swarm) | 46.00 MiB | 46.76 MiB |
| Avg CPU Usage (Live Swarm) | 0.1% | 16.1% |
