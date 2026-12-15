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
- **Build:** release, as above, revision of the S3 PR.
- **Method:** `bench/capacity.sh --runs 3 --duration-secs 10 --dormant 0,100,1000 --max-active 64 --out <file>`.
  The research contract asks for 5 minutes x 3 runs per point; this first sweep runs 10 s x 3 per point and is a first reading, not the contract measurement.
  Each run uses a fresh `SMIDDY_HOME` under `/tmp` and the local fixture provider.
  Setup over the protocol: D dormant sessions (`open` with `new`, one settled 3-word turn each), a quiet session Q with one short turn, then A stream sessions.
  The real `smiddy` client runs in a 24x80 pseudo terminal on the first stream session; each stream session then gets a long fixture reply (one word every 20 ms) from its own protocol client, outlasting the run.
  While the streams run, the bench repeats blocks of 20 single letters typed into the composer (30 ms pause after each echo), a lost-key check, Ctrl+U, two switches (Ctrl+P, Up or Down, Enter, Enter: to Q and back) and RSS samples (`ps -o rss=`).
  - **Key echo:** from writing the key to the PTY until the parsed screen's composer row equals everything typed in the block.
  - **Switch:** from writing the key sequence until the Workspace is gone and the other session's content shows (Q's prompt, or the stream's `[streaming...]` without Q).
    Only the first switch to Q loads its history from the daemon; later switches reuse the client's parked session state.
  - **Memory and disk:** daemon and client RSS per block; database and WAL while streams run, and after cancel and stop.
  Times come from the vt100 parse of the client output, polled every 250 us; the parse is not physical paint.
- **Gates (provisional), per point over all its runs:** key echo p95 <= 32 ms, switch p95 <= 100 ms, no lost keys, no timeouts, and all A streams still running at the end of measurement (otherwise the point is invalid and counts as a failure).
  Per D the sweep raises A through 1, 2, 4, ... and stops at the first failing point or the cap.

Raw samples (every echo, switch and RSS sample per run) and the summary are kept outside the repository.

Values in milliseconds: median / p95 / worst over all runs of a point. RSS in KiB, median.

| Dormant | Active | Key echo | Switch | Lost keys | Daemon RSS | Client RSS | DB+WAL live (max) | Result |
|---:|---:|---|---|---:|---:|---:|---:|---|
| 0 | 1 | 0.42 / 0.47 / 4.1 | 0.41 / 0.44 / 0.8 | 0 | 7,648 | 4,944 | 4,308,544 B | pass |
| 0 | 2 | 0.40 / 2.54 / 268.8 | 0.39 / 0.79 / 12.1 | 0 | 7,024 | 4,464 | 4,410,992 B | pass |
| 0 | 4 | 0.36 / 0.86 / 326.9 | 0.35 / 1.25 / 7.1 | 0 | 7,952 | 4,736 | 4,611,720 B | pass |
| 0 | 8 | 0.35 / 0.40 / 9.3 | 0.35 / 0.66 / 0.7 | 0 | 8,848 | 5,024 | 5,127,792 B | pass |
| 0 | 16 | 0.35 / 0.40 / 3.8 | 0.35 / 0.67 / 0.8 | 0 | 10,128 | 5,232 | 6,070,280 B | pass |
| 0 | 32 | 0.35 / 0.41 / 2.4 | 0.35 / 0.67 / 0.7 | 0 | 12,512 | 5,104 | 7,974,848 B | pass |
| 0 | 64 | 0.37 / 0.78 / 11.0 | 0.36 / 0.75 / 1.4 | 0 | 15,200 | 5,328 | 12,088,792 B | pass |
| 100 | 1 | 0.36 / 0.43 / 16.6 | 0.36 / 0.74 / 0.9 | 0 | 8,048 | 5,216 | 4,644,488 B | pass |
| 100 | 2 | 0.35 / 0.41 / 1.5 | 0.35 / 0.67 / 0.7 | 0 | 8,640 | 5,328 | 4,763,320 B | pass |
| 100 | 4 | 0.35 / 0.40 / 18.4 | 0.35 / 0.41 / 0.7 | 0 | 8,960 | 5,360 | 4,984,552 B | pass |
| 100 | 8 | 0.35 / 0.77 / 10.6 | 0.36 / 0.71 / 0.8 | 0 | 9,280 | 5,344 | 5,414,632 B | pass |
| 100 | 16 | 0.35 / 0.42 / 10.9 | 0.35 / 0.71 / 9.9 | 0 | 10,800 | 5,456 | 6,357,024 B | pass |
| 100 | 32 | 0.35 / 0.40 / 1.2 | 0.35 / 0.40 / 0.7 | 0 | 13,120 | 5,600 | 8,392,856 B | pass |
| 100 | 64 | 0.42 / 0.47 / 14.0 | 0.41 / 0.71 / 0.9 | 0 | 14,272 | 5,424 | 11,746,216 B | pass |
| 1000 | 1 | 0.42 / 0.47 / 0.9 | 0.41 / 0.46 / 0.9 | 0 | 11,744 | 6,496 | 7,528,264 B | FAIL: run 3: switch to quiet not shown within 5s |
| 1000 (row re-run) | 1 | 0.36 / 0.73 / 8.4 | 0.36 / 0.72 / 1.0 | 0 | 9,520 | 5,136 | 7,487,208 B | pass |
| 1000 (row re-run) | 2 | 0.36 / 0.42 / 2.2 | 0.36 / 0.73 / 0.7 | 0 | 11,664 | 6,528 | 7,622,400 B | pass |
| 1000 (row re-run) | 4 | 0.35 / 0.41 / 5.6 | 0.35 / 0.71 / 1.0 | 0 | 11,904 | 6,560 | 7,876,352 B | pass |
| 1000 (row re-run) | 8 | 0.35 / 0.43 / 12.9 | 0.36 / 0.74 / 1.0 | 0 | 10,576 | 5,632 | 8,533,008 B | pass |
| 1000 (row re-run) | 16 | 0.35 / 0.41 / 1.0 | 0.35 / 0.67 / 0.8 | 0 | 12,704 | 6,480 | 9,293,664 B | pass |
| 1000 (row re-run) | 32 | 0.35 / 0.42 / 1.3 | 0.36 / 0.73 / 3.4 | 0 | 13,760 | 6,528 | 11,824,256 B | pass |
| 1000 (row re-run) | 64 | 0.36 / 0.42 / 7.2 | 0.36 / 0.71 / 2.5 | 0 | 16,208 | 6,672 | 15,550,416 B | pass |

| Dormant | Highest passing active | First failure |
|---:|---:|---|
| 0 | 64 (lower bound, still passing at the cap) | none |
| 100 | 64 (lower bound, still passing at the cap) | none |
| 1000 | 64 in the row re-run (lower bound, still passing at the cap) | A=1 in the first sweep: in 1 of 3 runs one switch to Q did not show within the 5 s switch deadline (open, see below) |

**Open: intermittent switch timeout at 1,000 dormant sessions (under investigation).**
At D=1000, A=1, one switch out of about 75 timed out in run 3 of the first sweep; no screen was captured, since the bench did not dump it then.
Since then, 26 more runs at D=1000 passed every switch: 5 re-runs of A=1 (about 130 switches) and the full row re-run, A = 1 ... 64, 3 runs each (about 550 switches, switch p95 at most 0.74 ms), with the bench now dumping the screen on a switch timeout.
So far 1 of 29 runs at D=1000 failed, all at A=1, and the failure has not recurred with the dump in place.
The cause is not known: it may be a client or daemon fault or a bench timing artifact, and it is not counted as resolved.

### Reading

- **Trace page read:** in every layout the store returns and decodes a 500-chunk turn's first page in under 1 ms (p95), far inside the 100 ms first-page target. This covers the store only; the full Inspector open (daemon, socket, client) is not measured here.
- **Disk:** at slow arrival, 16 ms groups barely pack (most windows hold one chunk) and cost 84 % of per-chunk rows; at bursts they cost less than half.
  40 ms saves a further 21-27 %, 100 ms 28-46 %, at the price of chunks waiting up to 40 or 100 ms before they can be shown.
- **Decision:** keep 16 ms groups. Wider windows trade disk for a visible delay that uses most or all of the 50 ms fragment-to-visible target; per-chunk rows cost more disk and writes for no read benefit.
  Revisit with real provider timing if disk growth becomes the binding budget.
- **Not measured:** the full Inspector open through daemon and client, fragment-to-visible through the PTY, CPU per 1,000 frames, and sessions sharing transactions (S3 capacity sweep).

## S3 - capacity sweep

- **Machine:** the builder machine above (Apple M4, 10 cores, 16 GiB, macOS 27.0.1, APFS on internal SSD, Low Power Mode off, on AC power), not the reference machine.
- **Build:** release, as above, revision of the S3 PR.
- **Method:** `bench/capacity.sh --runs 3 --duration-secs 10 --dormant 0,100,1000 --max-active 64 --out <file>`.
  The research contract asks for 5 minutes x 3 runs per point; this first sweep runs 10 s x 3 per point and is a first reading, not the contract measurement.
  Each run uses a fresh `SMIDDY_HOME` under `/tmp` and the local fixture provider.
  Setup over the protocol: D dormant sessions (`open` with `new`, one settled 3-word turn each), a quiet session Q with one short turn, then A stream sessions.
  The real `smiddy` client runs in a 24x80 pseudo terminal on the first stream session; each stream session then gets a long fixture reply (one word every 20 ms) from its own protocol client, outlasting the run.
  While the streams run, the bench repeats blocks of 20 single letters typed into the composer (30 ms pause after each echo), a lost-key check, Ctrl+U, two switches (Ctrl+P, Up or Down, Enter, Enter: to Q and back) and RSS samples (`ps -o rss=`).
  - **Key echo:** from writing the key to the PTY until the parsed screen's composer row equals everything typed in the block.
  - **Switch:** from writing the key sequence until the Workspace is gone and the other session's content shows (Q's prompt, or the stream's `[streaming...]` without Q).
    Only the first switch to Q loads its history from the daemon; later switches reuse the client's parked session state.
  - **Memory and disk:** daemon and client RSS per block; database and WAL while streams run, and after cancel and stop.
  Times come from the vt100 parse of the client output, polled every 250 us; the parse is not physical paint.
- **Gates (provisional), per point over all its runs:** key echo p95 <= 32 ms, switch p95 <= 100 ms, no lost keys, no timeouts, and all A streams still running at the end of measurement (otherwise the point is invalid and counts as a failure).
  Per D the sweep raises A through 1, 2, 4, ... and stops at the first failing point or the cap.

Raw samples (every echo, switch and RSS sample per run) and the summary are kept outside the repository.

Values in milliseconds: median / p95 / worst over all runs of a point. RSS in KiB, median.

| Dormant | Active | Key echo | Switch | Lost keys | Daemon RSS | Client RSS | DB+WAL live (max) | Result |
|---:|---:|---|---|---:|---:|---:|---:|---|
| 0 | 1 | 0.42 / 0.47 / 4.1 | 0.41 / 0.44 / 0.8 | 0 | 7,648 | 4,944 | 4,308,544 B | pass |
| 0 | 2 | 0.40 / 2.54 / 268.8 | 0.39 / 0.79 / 12.1 | 0 | 7,024 | 4,464 | 4,410,992 B | pass |
| 0 | 4 | 0.36 / 0.86 / 326.9 | 0.35 / 1.25 / 7.1 | 0 | 7,952 | 4,736 | 4,611,720 B | pass |
| 0 | 8 | 0.35 / 0.40 / 9.3 | 0.35 / 0.66 / 0.7 | 0 | 8,848 | 5,024 | 5,127,792 B | pass |
| 0 | 16 | 0.35 / 0.40 / 3.8 | 0.35 / 0.67 / 0.8 | 0 | 10,128 | 5,232 | 6,070,280 B | pass |
| 0 | 32 | 0.35 / 0.41 / 2.4 | 0.35 / 0.67 / 0.7 | 0 | 12,512 | 5,104 | 7,974,848 B | pass |
| 0 | 64 | 0.37 / 0.78 / 11.0 | 0.36 / 0.75 / 1.4 | 0 | 15,200 | 5,328 | 12,088,792 B | pass |
| 100 | 1 | 0.36 / 0.43 / 16.6 | 0.36 / 0.74 / 0.9 | 0 | 8,048 | 5,216 | 4,644,488 B | pass |
| 100 | 2 | 0.35 / 0.41 / 1.5 | 0.35 / 0.67 / 0.7 | 0 | 8,640 | 5,328 | 4,763,320 B | pass |
| 100 | 4 | 0.35 / 0.40 / 18.4 | 0.35 / 0.41 / 0.7 | 0 | 8,960 | 5,360 | 4,984,552 B | pass |
| 100 | 8 | 0.35 / 0.77 / 10.6 | 0.36 / 0.71 / 0.8 | 0 | 9,280 | 5,344 | 5,414,632 B | pass |
| 100 | 16 | 0.35 / 0.42 / 10.9 | 0.35 / 0.71 / 9.9 | 0 | 10,800 | 5,456 | 6,357,024 B | pass |
| 100 | 32 | 0.35 / 0.40 / 1.2 | 0.35 / 0.40 / 0.7 | 0 | 13,120 | 5,600 | 8,392,856 B | pass |
| 100 | 64 | 0.42 / 0.47 / 14.0 | 0.41 / 0.71 / 0.9 | 0 | 14,272 | 5,424 | 11,746,216 B | pass |
| 1000 | 1 | 0.42 / 0.47 / 0.9 | 0.41 / 0.46 / 0.9 | 0 | 11,744 | 6,496 | 7,528,264 B | FAIL: run 3: switch to quiet not shown within 5s |
| 1000 (row re-run) | 1 | 0.36 / 0.73 / 8.4 | 0.36 / 0.72 / 1.0 | 0 | 9,520 | 5,136 | 7,487,208 B | pass |
| 1000 (row re-run) | 2 | 0.36 / 0.42 / 2.2 | 0.36 / 0.73 / 0.7 | 0 | 11,664 | 6,528 | 7,622,400 B | pass |
| 1000 (row re-run) | 4 | 0.35 / 0.41 / 5.6 | 0.35 / 0.71 / 1.0 | 0 | 11,904 | 6,560 | 7,876,352 B | pass |
| 1000 (row re-run) | 8 | 0.35 / 0.43 / 12.9 | 0.36 / 0.74 / 1.0 | 0 | 10,576 | 5,632 | 8,533,008 B | pass |
| 1000 (row re-run) | 16 | 0.35 / 0.41 / 1.0 | 0.35 / 0.67 / 0.8 | 0 | 12,704 | 6,480 | 9,293,664 B | pass |
| 1000 (row re-run) | 32 | 0.35 / 0.42 / 1.3 | 0.36 / 0.73 / 3.4 | 0 | 13,760 | 6,528 | 11,824,256 B | pass |
| 1000 (row re-run) | 64 | 0.36 / 0.42 / 7.2 | 0.36 / 0.71 / 2.5 | 0 | 16,208 | 6,672 | 15,550,416 B | pass |

| Dormant | Highest passing active | First failure |
|---:|---:|---|
| 0 | 64 (lower bound, still passing at the cap) | none |
| 100 | 64 (lower bound, still passing at the cap) | none |
| 1000 | 64 in the row re-run (lower bound, still passing at the cap) | A=1 in the first sweep: in 1 of 3 runs one switch to Q did not show within the 5 s switch deadline (open, see below) |

**Open: intermittent switch timeout at 1,000 dormant sessions (under investigation).**
At D=1000, A=1, one switch out of about 75 timed out in run 3 of the sweep (no screen was captured: the bench did not dump it then).
A re-run of that point (5 runs, about 130 switches) passed every switch, with switch p95 0.77 ms; so far 1 of 8 runs at that point failed.
The cause is not known yet: it may be a client or daemon fault or a bench timing artifact, and it is not counted as resolved.
The bench now dumps the screen on a switch timeout, and the full D=1000 row (A = 1 ... 64) is being re-measured; its results follow in a bench-only commit.

### Reading

- **Highest passing active:** the largest A whose point met every gate. A later point is not tried once one fails.
- **First failure:** the A that failed and why (which gate, lost keys, a timeout, or a stream that ended early).
  "Lower bound, still passing at cap" means no point failed up to `--max-active`; the real limit is higher than measured.
- **Not measured:** the 5-minute contract runs, cold switches to many different sessions (only the first switch per run is cold), fragment-to-visible latency, CPU, and the reference machine.
