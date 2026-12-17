# Swarm Benchmark: deterministic multi-peer suite

- **Swarm:** seeded (seed=42), 42 fake BEP-3 peers: 6 fast seeders, 4 mid seeders, 18 partial leechers (30–70% contiguous), 4 slow-drip (0.5–2 Mbit/s), 4 dead, 2 never-unchoke, 2 late joiners (+20s). TCP only; DHT/PEX disabled; peers proactively dial plain handshakes (tracker empty).
- **Torrent:** 4 GiB virtual file, 4 MiB pieces, deterministic pattern (served from memory).
- **Profiles:** TV = CacheSize 64 MiB / PreloadCache 50% (goal 32 MiB, phases A/B/C/E + preload); DESKTOP = CacheSize 1 GiB / PreloadCache 10% (goal ~100 MiB, preload phase only). ConnectionsLimit=25 both.
- **Workload:** A cold TTFB+first 4 MiB; B paced playback at 25 Mbit/s (30s, stall = chunk gap excess >300ms); C seeks at 10/35/55/80/95% (4 MiB each); E churn (kill 2 fastest seeders at +6s of a paced segment, recovery = 3 consecutive on-time chunks); D preload completion + post-preload TTFB at 0%/50%.
- **Go (original):** `MatriX.151` (60.97 MiB, startup 305 ms)
- **Rust-A:** `MatriX.150.rs-0.1.4` (8.78 MiB, startup 72 ms)

## TV profile (CacheSize 64 MiB)

| Metric | Go (original) (MatriX.151) | Rust-A (MatriX.150.rs-0.1.4) |
|---|---:|---:|
| Cold TTFB (median) | 183 ms | 161 ms |
| Cold first 4 MiB (median) | 8014 ms | 11351 ms |
| Playback stalls / max (median) | 0 / 0 ms | 0 / 0 ms |
| Seek TTFB median (all seeks) | 14 ms | 75 ms |
| Seek 4 MiB median (all seeks) | 99 ms | 78 ms |
| Seek TTFB per offset median (10/35/55/80/95%) | 64/14/7/8/142 | 157/75/102/55/35 |
| Churn recovery (median, stalls) | 321 ms (stalls 0) | 284 ms (stalls 0) |
| Preload 32 MiB goal (median) | 8447 ms (goal 33554432 B) | 22467 ms (goal 33554432 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 29 ms | 2 / 191 ms |
| Peak RSS (median) | 213.9 MiB | 84.6 MiB |
| Verified (all iterations) | true | true |
| Idle-park pause test (70s) | readers@65s=2 resume=0/3 ms verified=false | readers@65s=1 resume=0/4 ms verified=true |

## DESKTOP profile (CacheSize 1 GiB, preload only)

| Metric | Go (original) (MatriX.151) | Rust-A (MatriX.150.rs-0.1.4) |
|---|---:|---:|
| Preload ~100 MiB (median) | 13271 ms (goal 107374176 B) | 25071 ms (goal 107374182 B) |
| Post-preload TTFB 0% / 50% (median) | 2 / 77 ms | 2 / 24 ms |
| Verified (all iterations) | true | true |
