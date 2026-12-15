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

## S2 - stream row batching

- **Machine:** the builder machine above, not the reference machine.
- **Method:** `bench/batching.sh --turns 64 --chunks 512`.
  Every layout writes the identical deterministic fixture through the real smiddy store (same schema and indexes, WAL, `synchronous=FULL`, one commit per row as one streaming session does) and retains the final answer.
  Each turn has a comment, a reasoning chunk, 512 text fragments of 2-24 bytes, finish, usage and done.
  Groups follow the runner's rule: the first visible delta alone, then the window or 64 KiB, lifecycle barriers at once.
  The first trace page is what the Inspector reads on open: up to 512 rows of one turn, decoded; two warm rounds over all 64 turns.
  Chunk wait is the simulated time a chunk waits for its row, before commit and display.
- **Profiles:** steady (5-45 ms between chunks, about 40 per second) and burst (1-9 ms, about 200 per second).

Steady, about 40 chunks per second:

| Layout | Frame rows | Checkpointed DB | Peak DB+WAL | Chunk wait p95 | First trace page median / p95 (ms) |
|---|---:|---:|---:|---:|---|
| Final only (control, no Inspector) | 0 | 606,208 B | 4,103,528 B | - | 0.014 / 0.016 |
| Per chunk | 33,088 | 5,386,240 B (8.9x) | 9,531,136 B | 0 ms | 0.271 / 0.280 |
| 16 ms groups (shipped) | 25,825 | 4,657,152 B (7.7x) | 8,781,448 B | 16 ms | 0.226 / 0.231 |
| 40 ms groups | 15,296 | 3,612,672 B (6.0x) | 7,745,136 B | 40 ms | 0.180 / 0.303 |
| 100 ms groups | 7,323 | 2,809,856 B (4.6x) | 6,946,464 B | 100 ms | 0.134 / 0.145 |

Burst, about 200 chunks per second:

| Layout | Frame rows | Checkpointed DB | Peak DB+WAL | Chunk wait p95 | First trace page median / p95 (ms) |
|---|---:|---:|---:|---:|---|
| Final only (control, no Inspector) | 0 | 606,208 B | 4,103,528 B | - | 0.013 / 0.022 |
| Per chunk | 33,088 | 5,361,664 B (8.8x) | 9,498,296 B | 0 ms | 0.271 / 0.296 |
| 16 ms groups (shipped) | 8,980 | 2,957,312 B (4.9x) | 7,048,840 B | 16 ms | 0.149 / 0.157 |
| 40 ms groups | 4,004 | 2,482,176 B (4.1x) | 6,549,080 B | 40 ms | 0.119 / 0.124 |
| 100 ms groups | 1,758 | 2,338,816 B (3.9x) | 6,282,816 B | 99 ms | 0.106 / 0.114 |

Per-chunk pages hold 511 chunks because a page is 512 rows including `attempt.started`; grouped pages reach the 517-chunk turn end in fewer rows.

### Reading

- **First trace page:** every layout opens a 500-chunk turn in under 0.5 ms, far inside the 100 ms target; batching does not decide Inspector latency at this size.
- **Disk:** at slow arrival 16 ms groups barely pack (most windows hold one chunk), so they cost nearly as much as per-chunk rows; at bursts they halve the size.
  40 ms saves a further 15-22 %, 100 ms 21-40 %, at the price of chunks waiting up to 40 or 100 ms before they can be shown.
- **Decision:** keep 16 ms groups. Wider windows trade disk for visible delay that would use most or all of the 50 ms fragment-to-visible target; per-chunk rows cost more disk and writes for no Inspector benefit.
  Revisit with real provider timing if disk growth becomes the binding budget.
- **Not measured:** fragment-to-visible through the PTY, CPU per 1,000 frames, and concurrent sessions sharing transactions (S3 capacity sweep).
