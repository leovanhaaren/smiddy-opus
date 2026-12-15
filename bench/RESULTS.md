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
  - **First text:** the start of the reply.
- **Cases:**
  - **Stopped daemon:** each launch starts the daemon (the OS file cache is warm).
  - **Warm attach:** the daemon is already running.
  - **Long history:** 200 settled turns of about 60 words each are already in the session, the daemon is running, and the client replays the full transcript on attach.

All values are in milliseconds over 150 launches (3 runs x 50): median / p95 / worst.

| Case | Editable frame | Hello | First visible text | Client RSS (KiB, median) |
|---|---|---|---|---|
| Stopped daemon | 4.1 / 4.3 / 7.8 | 10.2 / 13.7 / 21.6 | 13.2 / 16.8 / 22.1 | 4,688 |
| Warm attach | 4.2 / 4.6 / 7.1 | 7.2 / 7.4 / 7.8 | 9.3 / 10.4 / 12.3 | 4,592 |
| Long history | 6.8 / 8.4 / 12.6 | 9.8 / 11.3 / 12.6 | 167.6 / 188.3 / 196.7 | 10,304 |

| Measure | Value |
|---|---|
| Daemon RSS after 50 launches: stopped / warm / long history | about 7.7 MiB / 8.7 MiB / 17.2 MiB |
| Daemon idle CPU, 60 s, one finished conversation | 0.00 s (below the 10 ms `ps` resolution) |
| Daemon RSS before / after 60 s idle | 6,496 / 6,512 KiB |
| Database after 50 short turns, checkpointed on stop | 200,704 B (WAL 0) |
| Database with 250 turns (200 x 60 words + 50 short) | 1,265,664 B (WAL 0) |
| Release binary | 5,652,336 B |

### Against the provisional targets

- **Editable frame:** meets the p95 target of 150 ms or less in every case.
- **Warm ready:** meets the target of 100 ms or less.
- **Idle CPU:** meets the aim.
- **Long-history first text (miss):** the first text appears after 168 ms (median). On attach the client replays every committed event of the session, about 5,000 frames, before the new reply shows. The editable frame and typing are not delayed, but the first visible text is.
  Paging the transcript on attach is the obvious fix. It belongs with the S2 events-after/watch work and is recorded here rather than hidden.
- **Not measured yet:** key echo, fragment-to-visible latency, PSS, bytes written and restart-to-recovered time.
