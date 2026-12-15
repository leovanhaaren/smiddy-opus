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
| Stopped daemon | 4.1 / 7.1 / 185.2 | 12.2 / 16.7 / 199.2 | 13.6 / 20.9 / 202.2 | 4,736 |
| Warm attach | 4.3 / 7.4 / 9.5 | 7.2 / 9.5 / 11.3 | 9.7 / 13.1 / 18.6 | 4,640 |
| Long history | 6.0 / 9.3 / 11.9 | 8.8 / 11.1 / 12.6 | 63.1 / 75.3 / 93.0 | 5,984 |

| Measure | Value |
|---|---|
| Daemon RSS after 50 launches: stopped / warm / long history | about 7.8 MiB / 8.7 MiB / 17-22 MiB |
| Daemon idle CPU, 60 s, one finished conversation | 0.00 s (`ps -o time` showed no change; its resolution on this machine is 10 ms) |
| Daemon RSS before / after 60 s idle | 6,576 / 4,128 KiB |
| Database after 50 short turns, checkpointed on stop | 200,704 B (WAL 0) |
| Database with 250 turns (200 x 60 words + 50 short) | 1,269,760 B (WAL 0) |
| Release binary | 5,803,040 B |

### Against the provisional targets

- **Editable frame:** meets the p95 target of 150 ms or less in every case.
  The stopped-daemon worst case (185 ms, one launch of 150) is above it; the median and p95 are not.
- **Warm ready:** meets the target of 100 ms or less.
- **Idle CPU:** meets the aim.
- **Long-history first text:** 63 ms median. On attach the client replays every committed event of the session (200 turns of about 60 words; the bench does not count the frames) before the new reply shows.
  The client now draws once per batch of events instead of once per event; with the other client changes in the same revision this came down from 168 ms in the first S1 run. The bench does not isolate which change caused it, and the client still wraps the whole transcript on every draw.
  Paging the transcript on attach is the next step and belongs with the S2 events-after/watch work.
- **Not measured yet:** key echo and typing latency, fragment-to-visible latency, PSS, bytes written and restart-to-recovered time. No claim is made about them.
