# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`

- **Go (Go-Original):** `dist/TorrServer-windows-amd64.exe` (`MatriX.151`)
- **Rust (Rust-torrserver-rs):** `dist/torrserver-rs-windows-amd64.exe` (`MatriX.150.rs-0.1.3`)
- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

## 1. Core & Synthetic Loopback Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.3`) | Ratio / Delta |
|---|---:|---:|---:|
| Binary Size (incl. embedded Web UI) | 60.97 MiB | 8.76 MiB | 6.96x smaller |
| Startup Time (to `/echo` 200 OK) | 195.1 ms | 74.8 ms | 2.61x |
| Idle RSS Memory | 43.45 MiB | 10.95 MiB | 3.97x |
| API Throughput (`500` reqs, `64` conc) | 41755 req/s (12 ms) | 58484 req/s (9 ms) | 1.40x |
| API Latency p50 / p95 / p99 | 0.39 / 9.30 / 10.07 ms | 0.79 / 2.45 / 3.07 ms | 3.28x (p99) |
| Stream Play TTFB (`0..`) | 8.9 ms (5.4..14.8) | 3.0 ms (2.3..5.9) | 2.95x |
| Sustained Stream Throughput (`128 MiB`) | 701.2 MiB/s (665.1..722.6) | 1035.3 MiB/s (1020.1..1053.8) | 1.48x |
| 20 Rapid Range Seeks Avg TTFB | 6.2 ms (6.0..6.4) | 2.2 ms (2.1..2.2) | 2.85x |
| 20 Rapid Range Seeks p95 TTFB | 8.7 ms (8.6..10.4) | 3.0 ms (2.9..3.3) | 2.88x |
| Streaming + Seeking Peak RSS Memory | 117.62 MiB (116.91..117.94) | 80.34 MiB (80.30..80.59) | 1.46x |
| Streaming + Seeking Avg / Peak CPU | 92.9% / 185.7% | 0.0% / 0.0% | - |
| Byte-Exact Integrity Verified | true | true | - |

### Per-Iteration Synthetic Runs (`N = 3`)

| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 1 | 5.4 ms | 701.2 MiB/s | 6.2 ms | 8.7 ms | 117.94 MiB | true |
| Go | 2 | 14.8 ms | 665.1 MiB/s | 6.4 ms | 10.4 ms | 117.62 MiB | true |
| Go | 3 | 8.9 ms | 722.6 MiB/s | 6.0 ms | 8.6 ms | 116.91 MiB | true |
| Rust | 1 | 5.9 ms | 1020.1 MiB/s | 2.2 ms | 3.3 ms | 80.59 MiB | true |
| Rust | 2 | 3.0 ms | 1035.3 MiB/s | 2.2 ms | 3.0 ms | 80.34 MiB | true |
| Rust | 3 | 2.3 ms | 1053.8 MiB/s | 2.1 ms | 2.9 ms | 80.30 MiB | true |

## 2. Real-World Magnet Comparison

- **Magnet:** `magnet:?xt=urn:btih:566081c25fc25dc850ad7b3616f1af4a9bcb9734&dn=rutor.info_%D0%9E%D0%B1%D0%B8%D1%82%D0%B5%D0%BB%D1%8C+%D0%B7%D0%BB%D0%B0+%2F+Resident+Evil+%282026%29+WEB-DL+1080p+%D0%BE%D1%82+EniaHD+%7C+D+%7C+MovieDalen&tr=udp://opentor.net:6969&tr=http://retracker.local/announce`

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.3`) |
|---|---:|---:|
| Status / Note | Incomplete (metadata resolve timed out after 45s) | OK (5/5 seeks OK) |
| Magnet Metadata Resolve Time | N/A | 1542 ms |
| Main Video File Size | N/A | 7092.1 MiB |
| Play First-Byte Latency (TTFB) | N/A | 1299 ms |
| 8 MiB Burst Read Speed | N/A | 6.14 MiB/s |
| 5-Point Seek Avg TTFB | N/A | 1318 ms |
| Live Swarm Peers (Active / Seeders / Total) | N/A | 6/6/1238 -> 21/21/1276 |
| Peak RSS Memory (Live Swarm) | 45.46 MiB | 74.01 MiB |
| Avg CPU Usage (Live Swarm) | 0.2% | 5.3% |

