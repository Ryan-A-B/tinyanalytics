# Ingress memory benchmark

## 17 July 2026 pre-manifest-removal baseline

Environment:

- Rust 1.97.0
- optimized release build
- Linux x86_64
- Tokio multi-thread runtime, 13 process threads in this environment
- 32 configured and active sessions
- each session received 260 page views with an 850-byte path
- each 256 KiB session buffer was therefore touched to roughly 240 KiB
- authentication, HTTP parsing, JSON serialization, session tasks, manifest task, and storage lock were enabled

Observed from `/proc/{pid}/status` after the load:

```text
VmRSS:  13420 kB
VmHWM:  13420 kB
Threads: 13
```

The service stayed about 18.9 MiB below the 32 MiB target. Graceful shutdown then produced 32 session files and 32 manifest entries totaling 7.8 MiB. This historical run predates directory-based publication; the manifest task and entries no longer exist.

This is a representative baseline, not the final hostile-load acceptance run. Requests were sent sequentially, so the measurement did not hold all eight slots in all 32 session channels full at the same instant. The final deployment benchmark should add simultaneous channel saturation, spills, and normal observability while preserving the same release build and measurement method.
