# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`

- **Go (Go-Original):** `dist/TorrServer-windows-amd64.exe` (`MatriX.151`)
- **Rust (Rust-torrserver-rs):** `.\target\release\torrserver-rs.exe` (`MatriX.150.rs-0.1.4`)
- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

## 1. Core & Synthetic Loopback Comparison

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

## 2. Real-World Magnet Comparison

- **Magnet:** `magnet:?xt=urn:btih:566081c25fc25dc850ad7b3616f1af4a9bcb9734&dn=rutor.info_%D0%9E%D0%B1%D0%B8%D1%82%D0%B5%D0%BB%D1%8C+%D0%B7%D0%BB%D0%B0+%2F+Resident+Evil+%282026%29+WEB-DL+1080p+%D0%BE%D1%82+EniaHD+%7C+D+%7C+MovieDalen&tr=udp://opentor.net:6969&tr=http://retracker.local/announce`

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

