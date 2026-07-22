# Ingress benchmarks

Measured 22 July 2026 on Linux x86_64 with Rust 1.97.0 and the Tokio multi-thread runtime.

Run the three release microbenchmarks with:

```bash
cd services/tinyanalytics
cargo run --release --bin ingress-bench
```

Observed representative results:

```text
session acceptance: 11.62 ns/op, 86,041,616.33 ops/s
spill: 125,060.84 ns/op, 7,996.11 ops/s
spill throughput: 1,999.03 MiB/s
supervisor route: 117.10 ns/op, 8,539,651.46 ops/s
supervisor unknown: 42.37 ns/op, 23,601,402.35 ops/s
```

Acceptance uses the real append-and-counter path with a preallocated buffer and resets outside timed batches. Spill prefills a real journal immediately below 256 KiB and times the crossing append into a unique spool. Supervisor routing uses 32 active mappings, performs the real lookup/state-check/`try_send` path, and drains the selected mailbox; unknown rejection is measured separately.

The RSS run used the optimized service with authentication, HTTP, supervisor, bounded channels, 32 persistent workers, and all 32 reusable 256 KiB buffers touched at startup. `/proc/{pid}/status` reported:

```text
VmRSS: 13,012 kB
VmHWM: 13,012 kB
Threads: 13
```

This is 19.3 MiB below the 32 MiB target. The measurement is the initial 32-worker configuration, not a hostile simultaneous-saturation benchmark.
