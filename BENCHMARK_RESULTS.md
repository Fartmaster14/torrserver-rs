# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`

- **Go (Go-Original):** `dist/TorrServer-windows-amd64.exe` (`MatriX.151`)
- **Rust (Rust-torrserver-rs):** `.\target\release\torrserver-rs.exe` (`MatriX.150.rs-0.1.4`)
- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

## 1. Core & Synthetic Loopback Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.4`) | Ratio / Delta |
|---|---:|---:|---:|
| Binary Size (incl. embedded Web UI) | 60.97 MiB | 8.78 MiB | 6.94x smaller |
| Startup Time (to `/echo` 200 OK) | 257.8 ms | 72.0 ms | 3.58x |
| Idle RSS Memory | 43.94 MiB | 10.89 MiB | 4.03x |
| API Throughput (`500` reqs, `64` conc) | 47570 req/s (11 ms) | 53539 req/s (9 ms) | 1.13x |
| API Latency p50 / p95 / p99 | 0.63 / 5.33 / 7.32 ms | 0.91 / 2.17 / 3.43 ms | 2.13x (p99) |
| Stream Play TTFB (`0..`) | 4.6 ms (4.2..6.4) | 3.1 ms (1.8..3.7) | 1.51x |
| Sustained Stream Throughput (`128 MiB`) | 540.9 MiB/s (526.8..561.6) | 973.4 MiB/s (847.0..996.3) | 1.80x |
| 20 Rapid Range Seeks Avg TTFB | 7.7 ms (7.7..8.2) | 1.9 ms (1.4..2.0) | 4.02x |
| 20 Rapid Range Seeks p95 TTFB | 12.4 ms (11.9..12.8) | 3.3 ms (3.2..4.1) | 3.72x |
| Streaming + Seeking Peak RSS Memory | 117.41 MiB (117.22..118.56) | 80.88 MiB (80.64..81.21) | 1.45x |
| Streaming + Seeking Avg / Peak CPU | 221.5% / 442.9% | 0.0% / 0.0% | - |
| Byte-Exact Integrity Verified | true | true | - |

### Per-Iteration Synthetic Runs (`N = 3`)

| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 1 | 6.4 ms | 526.8 MiB/s | 7.7 ms | 12.8 ms | 117.41 MiB | true |
| Go | 2 | 4.6 ms | 561.6 MiB/s | 8.2 ms | 11.9 ms | 117.22 MiB | true |
| Go | 3 | 4.2 ms | 540.9 MiB/s | 7.7 ms | 12.4 ms | 118.56 MiB | true |
| Rust | 1 | 3.1 ms | 973.4 MiB/s | 2.0 ms | 3.3 ms | 80.88 MiB | true |
| Rust | 2 | 1.8 ms | 996.3 MiB/s | 1.9 ms | 4.1 ms | 81.21 MiB | true |
| Rust | 3 | 3.7 ms | 847.0 MiB/s | 1.4 ms | 3.2 ms | 80.64 MiB | true |

