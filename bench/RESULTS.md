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
  Rows are shaped as the runner writes them: `turn.admitted` and `attempt.started` with their fields, frames with `text_start`, `text_end` and `closed_o`, and `attempt.settled` with the answer row.
  Each turn has a comment, a reasoning chunk, 512 text fragments of 2-24 bytes, finish, usage and done.
  Groups follow the runner's rule: the first visible delta alone, then the window or 64 KiB, lifecycle barriers at once.
  The database is measured after a checkpoint the bench verifies completed (WAL empty); "before checkpoint" is database plus WAL when writing ended, not a peak.
  The trace-page figure is the warm store read of a turn's first page (up to 512 rows, decoded), two rounds over all 64 turns: the store's share of opening a turn, not the whole Inspector open (no page bounding, protocol, socket or rendering).
  Chunk wait is the simulated time a chunk waits for its row, before commit and display.
  Raw samples (every chunk wait and page read) are kept with the summary outside the repository.
- **Profiles:** steady (5-45 ms between chunks, about 40 per second) and burst (1-9 ms, about 200 per second).

Steady, about 40 chunks per second:

| Layout | Frame rows | Checkpointed DB | DB+WAL before checkpoint | Chunk wait p95 | Trace page read median / p95 (ms) |
|---|---:|---:|---:|---:|---|
| Final only (control, no Inspector) | 0 | 638,976 B | 4,640,296 B | - | 0.020 / 0.065 |
| Per chunk | 33,088 | 7,184,384 B (11.2x) | 11,292,296 B | 0 ms | 0.327 / 0.722 |
| 16 ms groups (shipped) | 25,825 | 6,062,080 B (9.5x) | 10,194,616 B | 16 ms | 0.303 / 0.625 |
| 40 ms groups | 15,296 | 4,448,256 B (7.0x) | 8,560,264 B | 40 ms | 0.207 / 0.464 |
| 100 ms groups | 7,323 | 3,260,416 B (5.1x) | 7,356,088 B | 100 ms | 0.147 / 0.326 |

Burst, about 200 chunks per second:

| Layout | Frame rows | Checkpointed DB | DB+WAL before checkpoint | Chunk wait p95 | Trace page read median / p95 (ms) |
|---|---:|---:|---:|---:|---|
| Final only (control, no Inspector) | 0 | 638,976 B | 4,640,296 B | - | 0.035 / 0.051 |
| Per chunk | 33,088 | 7,143,424 B (11.2x) | 11,247,240 B | 0 ms | 0.324 / 0.752 |
| 16 ms groups (shipped) | 8,980 | 3,469,312 B (5.4x) | 7,577,200 B | 16 ms | 0.168 / 0.394 |
| 40 ms groups | 4,004 | 2,740,224 B (4.3x) | 6,872,712 B | 40 ms | 0.255 / 0.309 |
| 100 ms groups | 1,758 | 2,482,176 B (3.9x) | 6,557,296 B | 99 ms | 0.230 / 0.279 |

A per-chunk page holds 510 chunks, since a 512-row page also carries `turn.admitted` and `attempt.started`; grouped pages reach the 517-chunk end of the turn in fewer rows.

### Reading

- **Trace page read:** in every layout the store returns and decodes a 500-chunk turn's first page in under 1 ms (p95), far inside the 100 ms first-page target. This covers the store only; the full Inspector open (daemon, socket, client) is not measured here.
- **Disk:** at slow arrival, 16 ms groups barely pack (most windows hold one chunk) and cost 84 % of per-chunk rows; at bursts they cost less than half.
  40 ms saves a further 21-27 %, 100 ms 28-46 %, at the price of chunks waiting up to 40 or 100 ms before they can be shown.
- **Decision:** keep 16 ms groups. Wider windows trade disk for a visible delay that uses most or all of the 50 ms fragment-to-visible target; per-chunk rows cost more disk and writes for no read benefit.
  Revisit with real provider timing if disk growth becomes the binding budget.
- **Not measured:** the full Inspector open through daemon and client, fragment-to-visible through the PTY, CPU per 1,000 frames, and sessions sharing transactions (S3 capacity sweep).

## S3 - capacity sweep

- **Machine:** the builder machine above (Apple M4, 10 cores, 16 GiB, macOS 27.0.1, APFS on internal SSD, Low Power Mode off, on AC power), not the reference machine.
- **Build:** release, as above, revision of the S3 PR after review round 1 (bench and client fixes).
- **Method:** `bench/capacity.sh --runs 3 --duration-secs 10 --dormant <D> --max-active 64 --out <new file in a private directory>`, run once for D = 1000 and once for D = 0,100.
  The research contract asks for 5 minutes x 3 runs per point; this sweep runs 10 s x 3 per point and is a first reading, not the contract measurement.
  Each run uses a fresh `SMIDDY_HOME` under `/tmp` and the local fixture provider.
  Setup over the protocol: D dormant sessions (`open` with `new`, one settled 3-word turn each), a quiet session Q with one short turn, then A stream sessions S1..SA.
  The real `smiddy` client runs in a 24x80 pseudo terminal on S1; each stream session then gets a long fixture reply (one word every 20 ms) from its own protocol client, outlasting the run.
  Only S1's reply words are padded with `~`, so S1's screen is told apart from any other stream.
  - **Warm-up (untimed):** the bench opens the Workspace, waits until its header counts every session, moves the selection to S1 and checks that the highlighted row is S1, marked as the open session.
  - **Blocks:** while the streams run, the bench repeats blocks of 20 single letters typed into the composer (30 ms pause after each echo), a lost-key check, Ctrl+U, RSS samples (`ps -o rss=`, with a deadline), a stream progress check, and two switches (Ctrl+P, Up or Down, Enter, Enter: to Q and back to S1); after the switch back, the Workspace must again highlight S1 as the open session (untimed).
  - **Key echo:** from writing the key to the PTY until the parsed screen's composer row equals everything typed in the block.
  - **Switch:** from writing the key sequence until the Workspace is gone and the target shows: Q's prompt with nothing streaming, or S1's padded streaming reply without Q.
    Only the first switch to Q loads its history from the daemon; later switches reuse the client's parked session state.
  - **Streams:** each block reads every stream session's newly committed events over the protocol (`events` after a cursor) and counts `stream.frame` events that advance the reply text; keep-alive frames do not count.
    In this sweep the gap between frames was measured between the bench's checks.
    The bench now measures it on the frames' own commit timestamps (`ts`), within a window bounded by the log's high water at its start and end, including the stretch from the last frame to the end; the table below predates that change.
  - **Memory and disk:** daemon and client RSS per block; database and WAL sizes while the streams still run (before cancel), and after cancel and stop. An absent WAL counts as 0 B; an absent database is an error.
  Times come from the vt100 parse of the client output, polled every 250 us; the parse is not physical paint. A result first seen after its deadline counts as a timeout.
- **Gates (provisional), per point over all its runs:** key echo p95 <= 32 ms, switch p95 <= 100 ms, no lost keys, no timeouts, every switch back lands on S1, every stream commits reply text during the measured window with no gap over 5 s, all A streams still run at its end, and teardown succeeds.
  A failure in teardown (for example `cancel` finding nothing running because streams ended early) fails the run but keeps its samples and records the reason.
  Per D the sweep raises A through 1, 2, 4, ... and stops at the first failing point or the cap.

Raw samples (every echo, switch, RSS and per-stream frame count per run) and the summary are kept outside the repository.

Values in milliseconds: median / p95 / worst over all runs of a point. RSS in KiB, median. Frames: the fewest reply-text frames any stream committed in any run of the point.

| Dormant | Active | Key echo | Switch | Lost keys | Frames (min) | Daemon RSS | Client RSS | DB+WAL live (max) | Result |
|---:|---:|---|---|---:|---:|---:|---:|---:|---|
| 0 | 1 | 0.35 / 0.41 / 0.74 | 0.34 / 0.39 / 0.68 | 0 | 433 | 7,840 | 5,280 | 4,378,248 B | pass |
| 0 | 2 | 0.35 / 0.41 / 7.27 | 0.35 / 0.66 / 1.11 | 0 | 436 | 8,080 | 5,280 | 4,464,240 B | pass |
| 0 | 4 | 0.35 / 0.41 / 5.67 | 0.35 / 0.74 / 0.79 | 0 | 436 | 8,544 | 5,280 | 4,783,896 B | pass |
| 0 | 8 | 0.35 / 0.41 / 5.58 | 0.35 / 0.63 / 0.78 | 0 | 434 | 8,880 | 5,152 | 5,353,576 B | pass |
| 0 | 16 | 0.35 / 0.41 / 9.26 | 0.35 / 0.41 / 0.72 | 0 | 436 | 10,608 | 5,392 | 6,439,136 B | pass |
| 0 | 32 | 0.35 / 0.41 / 5.97 | 0.35 / 0.67 / 0.72 | 0 | 437 | 13,008 | 5,392 | 8,954,200 B | pass |
| 0 | 64 | 0.36 / 0.41 / 2.07 | 0.35 / 0.67 / 0.76 | 0 | 436 | 15,600 | 5,456 | 13,161,968 B | pass |
| 100 | 1 | 0.36 / 0.42 / 6.89 | 0.36 / 0.76 / 6.90 | 0 | 435 | 8,768 | 5,424 | 4,734,648 B | pass |
| 100 | 2 | 0.36 / 0.41 / 2.51 | 0.35 / 0.39 / 0.68 | 0 | 434 | 8,960 | 5,536 | 4,853,384 B | pass |
| 100 | 4 | 0.35 / 0.41 / 5.79 | 0.35 / 0.72 / 0.74 | 0 | 433 | 8,704 | 5,424 | 5,123,792 B | pass |
| 100 | 8 | 0.35 / 0.41 / 3.52 | 0.35 / 0.68 / 0.92 | 0 | 436 | 9,696 | 5,600 | 5,701,544 B | pass |
| 100 | 16 | 0.39 / 0.80 / 14.3 | 0.38 / 0.93 / 1.07 | 0 | 439 | 10,096 | 4,800 | 6,840,448 B | pass |
| 100 | 32 | 0.45 / 1.72 / 16.1 | 0.45 / 0.93 / 1.27 | 0 | 403 | 11,776 | 4,800 | 8,889,192 B | pass |
| 100 | 64 | 0.44 / 0.49 / 1.94 | 0.43 / 0.85 / 1.18 | 0 | 400 | 15,920 | 5,808 | 13,346,096 B | pass |
| 1000 | 1 | 0.36 / 0.77 / 7.13 | 0.38 / 0.75 / 0.80 | 0 | 437 | 10,896 | 5,632 | 8,056,648 B | pass |
| 1000 | 2 | 0.39 / 2.26 / 300.2 | 0.41 / 1.28 / 22.8 | 0 | 436 | 10,592 | 5,376 | 8,212,320 B | pass |
| 1000 | 4 | 0.74 / 4.84 / 92.6 | 0.73 / 4.62 / 19.1 | 0 | 401 | 9,840 | 5,264 | 8,565,152 B | pass |
| 1000 | 8 | 0.40 / 2.27 / 45.6 | 0.71 / 2.01 / 4.48 | 0 | 416 | 11,024 | 5,824 | 9,015,160 B | pass |
| 1000 | 16 | 0.38 / 0.76 / 9.39 | 0.68 / 0.82 / 1.07 | 0 | 436 | 11,840 | 5,504 | 10,244,656 B | pass |
| 1000 | 32 | 0.36 / 0.74 / 3.38 | 0.36 / 0.72 / 10.8 | 0 | 437 | 14,432 | 6,832 | 13,284,928 B | pass |
| 1000 | 64 | 0.36 / 0.71 / 9.90 | 0.36 / 0.72 / 1.10 | 0 | 439 | 16,368 | 6,576 | 17,369,784 B | pass |

| Dormant | Highest passing active | First failure |
|---:|---:|---|
| 0 | 64 (lower bound, still passing at the cap) | none |
| 100 | 64 (lower bound, still passing at the cap) | none |
| 1000 | 64 (lower bound, still passing at the cap) | none in this sweep; see the earlier intermittent failure below |

**Open: earlier intermittent switch timeout at 1,000 dormant sessions.**
In the first sweep, before review round 1, one switch to Q out of about 75 did not show within the 5 s deadline in run 3 of D=1000, A=1 (no screen was captured); the next 28 runs at D=1000 passed, so 1 of 29 runs failed.
Review round 1 found a plausible cause in the bench: its warm-up opened the Workspace before the paged session list was complete, so the selection could rest on a dormant session, and the timed Up, Enter, Enter then opened that session instead of Q.
The bench now waits for the full list, selects S1 explicitly and checks the selection before timing and after every switch back.
With this change the failure did not recur: 63 runs, 0 failures, 1,630 timed switches (21 runs and 542 switches at D=1000).
The diagnosis is not confirmed by a captured screen, so the item stays open until a longer run.

### Reading

- **Highest passing active:** the largest A whose point met every gate. A later point is not tried once one fails.
- **First failure:** the A that failed and why (which gate, lost keys, a timeout, a wrong session, a stalled or ended stream, or a teardown error).
  "Lower bound, still passing at cap" means no point failed up to `--max-active`; the real limit is higher than measured.
- **Tails:** single key echo samples up to 300 ms (D=1000, A=2 and A=4) stay far inside the p95 gate; they are not explained yet.
- **Not measured:** the 5-minute contract runs, cold switches to many different sessions (only the first switch per run is cold), fragment-to-visible latency, CPU, and the reference machine.
