# Benchmark results

Results are measured on the **builder machine, not the proposed 4-core/8 GiB reference machine**.
Compare them only with later runs on the same machine.
The raw samples are kept outside the repository. Run `bench/startup.sh --out <file>` to produce your own.

## S1 baseline B - startup and memory

- **Machine:** Apple M4 (10 cores), 16 GiB, macOS 27.0.1, APFS on internal SSD, Low Power Mode off, on AC power.
- **Build:** release (thin LTO, `codegen-units = 1`, stripped), Rust 1.99.1, bundled SQLite (libsqlite3-sys 0.35), revision of the S1 PR.
- **Method:** `bench/startup.sh --runs 3 --launches 50 --history-turns 200 --idle-secs 60`.
  Each launch starts the real `smiddy` client in a 24x80 pseudo terminal with a fresh `SMIDDY_HOME` under `/tmp` per run.
  The prompt goes to the local fixture provider (loopback HTTP, OpenRouter-shaped SSE, 3 words, no delay).
  Times run from process spawn until the parsed PTY screen shows the marker; the screen parse is not physical paint.
  - **Editable:** the composer frame.
  - **Hello:** the `connected` status, after the versioned hello and session open.
  - **First text:** the first reply text unique to this launch (see below).
- **Cases:**
  - **Stopped daemon:** each launch starts the daemon (the OS file cache is warm).
  - **Warm attach:** the daemon is already running.
  - **Long history:** 200 settled turns of about 60 words each are already in the session, the daemon is running, and the client replays the full transcript on attach.

All values are in milliseconds over 150 launches (3 runs x 50): median / p95 / worst.
"First visible text" is the reply piece unique to each launch ("You said: bench N."), which the fixture writes right after the reply's first piece.

| Case | Editable frame | Hello | First visible text | Client RSS (KiB, median) |
|---|---|---|---|---|
| Stopped daemon | 4.1 / 6.5 / 170.1 | 11.8 / 15.7 / 179.2 | 14.2 / 18.2 / 179.2 | 4,640 |
| Warm attach | 4.4 / 7.6 / 9.7 | 7.3 / 9.9 / 10.7 | 10.3 / 13.7 / 17.8 | 4,560 |
| Long history | 6.1 / 9.6 / 13.0 | 8.8 / 11.5 / 14.2 | 66.1 / 79.7 / 93.4 | 5,888 |

| Measure | Value |
|---|---|
| Daemon RSS after 50 launches: stopped / warm / long history | about 7.8 MiB / 8.5 MiB / 18-25 MiB |
| Daemon idle CPU, 60 s, one finished conversation | 0.00 s (below the 10 ms `ps` resolution) |
| Daemon RSS before / after 60 s idle | 6,432 / 4,064 KiB |
| Database after 50 short turns, checkpointed on stop | 200,704 B (WAL 0) |
| Database with 250 turns (200 x 60 words + 50 short) | 1,265,664 B (WAL 0) |
| Release binary | 5,719,232 B |

### Against the provisional targets

- **Editable frame:** meets the p95 target of 150 ms or less in every case.
  The stopped-daemon worst case (170 ms, one launch of 150) is above it; the median and p95 are not.
- **Warm ready:** meets the target of 100 ms or less.
- **Idle CPU:** meets the aim.
- **Long-history first text:** 66 ms median. On attach the client replays every committed event of the session, about 5,000 frames, before the new reply shows.
  The client now draws once per batch of events and wraps only what it shows, which brought this down from 168 ms in the first S1 run.
  Paging the transcript on attach is the next step and belongs with the S2 events-after/watch work.
- **Not measured yet:** key echo and typing latency, fragment-to-visible latency, PSS, bytes written and restart-to-recovered time. No claim is made about them.
