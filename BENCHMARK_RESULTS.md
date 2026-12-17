# Comparative Benchmark: Go TorrServer vs. Rust `torrserver-rs`

- **Go (Go-Original):** `.\dist\TorrServer-windows-amd64.exe` (`MatriX.151`)
- **Rust (Rust-torrserver-rs):** `.\target\release\torrserver-rs.exe` (`MatriX.150.rs-0.1.4`)
- **Cache Cap:** `64 MiB` (`CacheSize = 67108864`, `ReaderReadAHead = 95`, `PreloadCache = 0`)
- **Synthetic Payload:** `512 MiB` deterministic `.mkv` via loopback in-memory BEP-3 seeder (`127.0.0.1`)
- **Stream + Seek Workload:** `128 MiB` sequential stream + `20` rapid `256 KiB` `Range` seeks (`N = 3` iterations; median with `min..max`)

## 1. Core & Synthetic Loopback Comparison

| Metric | Go (`MatriX.151`) | Rust (`MatriX.150.rs-0.1.4`) | Ratio / Delta |
|---|---:|---:|---:|
| Binary Size (incl. embedded Web UI) | 60.97 MiB | 8.81 MiB | 6.92x smaller |
| Startup Time (to `/echo` 200 OK) | 3088.8 ms | 70.6 ms | 43.76x |
| Idle RSS Memory | 43.76 MiB | 10.88 MiB | 4.02x |
| API Throughput (`500` reqs, `64` conc) | 48674 req/s (10 ms) | 53589 req/s (9 ms) | 1.10x |
| API Latency p50 / p95 / p99 | 0.64 / 5.26 / 6.48 ms | 0.87 / 2.42 / 2.90 ms | 2.23x (p99) |
| Stream Play TTFB (`0..`) | 4.8 ms (3.8..20.2) | 3.8 ms (1.7..3.9) | 1.27x |
| Sustained Stream Throughput (`128 MiB`) | 541.2 MiB/s (487.8..550.8) | 877.7 MiB/s (867.8..977.3) | 1.62x |
| 20 Rapid Range Seeks Avg TTFB | 8.3 ms (8.0..8.5) | 2.0 ms (1.9..2.2) | 4.19x |
| 20 Rapid Range Seeks p95 TTFB | 12.1 ms (11.4..12.7) | 3.7 ms (3.3..3.8) | 3.26x |
| Streaming + Seeking Peak RSS Memory | 117.70 MiB (117.57..120.37) | 80.94 MiB (80.78..81.21) | 1.45x |
| Streaming + Seeking Avg / Peak CPU | 211.6% / 423.1% | 0.0% / 0.0% | - |
| Byte-Exact Integrity Verified | true | true | - |

### Per-Iteration Synthetic Runs (`N = 3`)

| Engine | Iter | Play TTFB | Throughput | Seek Avg | Seek p95 | Peak RSS | Verified |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 1 | 20.2 ms | 487.8 MiB/s | 8.0 ms | 12.1 ms | 120.37 MiB | true |
| Go | 2 | 3.8 ms | 541.2 MiB/s | 8.3 ms | 12.7 ms | 117.70 MiB | true |
| Go | 3 | 4.8 ms | 550.8 MiB/s | 8.5 ms | 11.4 ms | 117.57 MiB | true |
| Rust | 1 | 3.9 ms | 867.8 MiB/s | 2.0 ms | 3.7 ms | 80.94 MiB | true |
| Rust | 2 | 1.7 ms | 877.7 MiB/s | 1.9 ms | 3.3 ms | 81.21 MiB | true |
| Rust | 3 | 3.8 ms | 977.3 MiB/s | 2.2 ms | 3.8 ms | 80.78 MiB | true |
