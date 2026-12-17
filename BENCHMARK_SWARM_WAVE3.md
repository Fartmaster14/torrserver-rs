# Swarm Benchmark: deterministic multi-peer suite (Wave 3 — F1 Preemption)

- **Swarm:** seeded (seed=42), 42 fake BEP-3 peers: 6 fast seeders, 4 mid seeders, 18 partial leechers (30–70% contiguous), 4 slow-drip (0.5–2 Mbit/s), 4 dead, 2 never-unchoke, 2 late joiners (+20s). TCP only; DHT/PEX disabled; peers proactively dial plain handshakes (tracker empty).
- **Torrent:** 4 GiB virtual file, 4 MiB pieces, deterministic pattern (served from memory).
- **Profiles:** TV = CacheSize 64 MiB / PreloadCache 50% (goal 32 MiB, phases A/B/C/E + preload); DESKTOP = CacheSize 1 GiB / PreloadCache 10% (goal ~100 MiB, preload phase only). ConnectionsLimit=25 both (`ConnectionsLimit=8` for `--preempt-test`).
- **Workload:** A cold TTFB+first 4 MiB; B paced playback at 25 Mbit/s (30s, stall = chunk gap excess >300ms); C seeks at 10/35/55/80/95% (4 MiB each); E churn (kill 2 fastest seeders at +6s of a paced segment, recovery = 3 consecutive on-time chunks); D preload completion + post-preload TTFB at 0%/50%.
- **Go (original):** `MatriX.151` (60.97 MiB, startup 253 ms)
- **Rust-A:** `MatriX.150.rs-0.1.4` (8.81 MiB, startup 71 ms)

## TV profile (CacheSize 64 MiB)

| Metric | Go (original) (MatriX.151) | Rust-A (MatriX.150.rs-0.1.4) |
|---|---:|---:|
| Cold TTFB (median) | 60090 ms | 190 ms |
| Cold first 4 MiB (median) | 60254 ms | 10890 ms |
| Playback stalls / max (median) | 0 / 0 ms | 0 / 0 ms |
| Seek TTFB median (all seeks) | 25 ms | 78 ms |
| Seek 4 MiB median (all seeks) | 88 ms | 145 ms |
| Seek TTFB per offset median (10/35/55/80/95%) | 80/11/16/25/89 | 59/169/78/58/141 |
| Churn recovery (median, stalls) | 338 ms (stalls 0) | 306 ms (stalls 0) |
| Preload 32 MiB goal (median) | 10035 ms (goal 33554432 B) | 22064 ms (goal 33554432 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 23 ms | 2 / 46 ms |
| Peak RSS (median) | 215.4 MiB | 85.8 MiB |
| Verified (all iterations) | true | true |
| Idle-park pause test (70s) | skipped | skipped |
| Slow-drip preemption test (>=90s) | stalls=0 (max 0ms) seek_med=54ms peers<=8 verified=true | stalls=0 (max 0ms) seek_med=485ms peers<=8 verified=true |

## DESKTOP profile (CacheSize 1 GiB, preload only)

| Metric | Go (original) (MatriX.151) | Rust-A (MatriX.150.rs-0.1.4) |
|---|---:|---:|
| Preload ~100 MiB (median) | 8019 ms (goal 107374176 B) | 38398 ms (goal 107374182 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 80 ms | 1 / 47 ms |
| Verified (all iterations) | true | true |
