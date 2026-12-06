# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`

- **Go (Go-Original):** `dist/TorrServer-windows-amd64.exe` (`MatriX.151`)
- **Rust (Rust-torrserver-rs):** `dist/torrserver-rs-windows-amd64.exe` (`MatriX.150.rs-0.1.0`)
- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

## 1. Core & Synthetic Loopback Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.0`) | Ratio / Delta |
|---|---:|---:|---:|
| Binary Size (incl. embedded Web UI) | 60.97 MiB | 8.35 MiB | 7.30x smaller |
| Startup Time (to `/echo` 200 OK) | 188.7 ms | 68.4 ms | 2.76x |
| Idle RSS Memory | 44.01 MiB | 11.11 MiB | 3.96x |
| API Throughput (`500` reqs, `64` conc) | 38329 req/s (13 ms) | 48761 req/s (10 ms) | 1.27x |
| API Latency p50 / p95 / p99 | 0.39 / 10.49 / 11.27 ms | 0.99 / 2.46 / 3.20 ms | 3.52x (p99) |
| Stream Play TTFB (`0..`) | 5.9 ms (5.0..8.4) | 3.7 ms (3.6..7.0) | 1.58x |
| Sustained Stream Throughput (`128 MiB`) | 700.7 MiB/s (572.6..705.1) | 730.0 MiB/s (669.1..828.0) | 1.04x |
| 20 Rapid Range Seeks Avg TTFB | 5.8 ms (5.5..6.3) | 2.4 ms (2.3..2.5) | 2.44x |
| 20 Rapid Range Seeks p95 TTFB | 9.5 ms (9.4..9.9) | 3.4 ms (3.2..3.5) | 2.79x |
| Streaming + Seeking Peak RSS Memory | 116.75 MiB (116.33..117.12) | 82.13 MiB (81.54..82.19) | 1.42x |
| Streaming + Seeking Avg / Peak CPU | 103.6% / 207.1% | 3.6% / 7.1% | - |
| Byte-Exact Integrity Verified | true | true | - |

### Per-Iteration Synthetic Runs (`N = 3`)

| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 1 | 8.4 ms | 572.6 MiB/s | 5.8 ms | 9.4 ms | 116.33 MiB | true |
| Go | 2 | 5.9 ms | 705.1 MiB/s | 6.3 ms | 9.9 ms | 117.12 MiB | true |
| Go | 3 | 5.0 ms | 700.7 MiB/s | 5.5 ms | 9.5 ms | 116.75 MiB | true |
| Rust | 1 | 3.7 ms | 730.0 MiB/s | 2.4 ms | 3.4 ms | 81.54 MiB | true |
| Rust | 2 | 3.6 ms | 828.0 MiB/s | 2.3 ms | 3.2 ms | 82.13 MiB | true |
| Rust | 3 | 7.0 ms | 669.1 MiB/s | 2.5 ms | 3.5 ms | 82.19 MiB | true |

## 2. Real-World Magnet Comparison

- **Magnet:** `magnet:?xt=urn:btih:566081c25fc25dc850ad7b3616f1af4a9bcb9734&dn=rutor.info_%D0%9E%D0%B1%D0%B8%D1%82%D0%B5%D0%BB%D1%8C+%D0%B7%D0%BB%D0%B0+%2F+Resident+Evil+%282026%29+WEB-DL+1080p+%D0%BE%D1%82+EniaHD+%7C+D+%7C+MovieDalen&tr=udp://opentor.net:6969&tr=http://retracker.local/announce`

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.0`) |
|---|---:|---:|
| Status / Note | OK (5/5 seeks OK) | OK (5/5 seeks OK) |
| Magnet Metadata Resolve Time | 1541 ms | 512 ms |
| Main Video File Size | 7092.1 MiB | 7092.1 MiB |
| Play First-Byte Latency (TTFB) | 576 ms | 1817 ms |
| 8 MiB Burst Read Speed | 2.87 MiB/s | 4.40 MiB/s |
| 5-Point Seek Avg TTFB | 384 ms | 1112 ms |
| Live Swarm Peers (Active / Seeders / Total) | 7/7/225 -> 11/11/250 | 13/13/372 -> 24/22/407 |
| Peak RSS Memory (Live Swarm) | 109.20 MiB | 87.80 MiB |
| Avg CPU Usage (Live Swarm) | 22.8% | 13.1% |

