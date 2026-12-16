# Changelog

## Unreleased

### S3 - Switch while typing

You can now try:

- Press Ctrl+N to start a second session, and Ctrl+P to see every session in the Workspace: a stable list with each session's state, `/` to filter, arrows to move, Enter to show a session alongside and Enter again to open it.
  On terminals narrower than 100 columns the list and the selected session take turns.
- Start a long reply in one session, switch to another and type half a prompt, switch back and forth: each session keeps its draft, scroll position and Inspector state while the replies keep streaming.
- Leave a reply to finish unseen: it shows as unread (`*`) in the Workspace, the session is counted in the conversation's status line, and it stops being unread once the answer is on screen in its conversation. A failed or interrupted reply shows as needing you (`!`) and stays so after you read it, and while a new reply runs or is cancelled, until a new reply settles. Seen marks survive a daemon restart.
- Press Enter while a reply still runs: it is refused and your draft stays. Ctrl+C with a draft shelves it (Up on an empty prompt brings it back); without a draft it cancels the running reply. Esc never cancels.
- Run `bench/capacity.sh` to measure key echo and switch latency against dormant sessions and active streams.

The protocol is now version 5; a daemon from S2 or from an earlier S3 build (protocol 4, whose `cancel` ignores a named turn and attempt) refuses an S3 client with a message to stop it first, and the reverse.
The default session changed: `smiddy` without an id opens the session with the newest admitted turn or the newest created session, whichever came last; `smiddy replay` replays the newest admitted turn, retries included. Reading a session (its seen mark) redirects neither.
The event log gains a `seen` table and `session.seen` events. A log written by S1 or S2 (schema version 3) gains the table on first open, with its existing answers counted as seen; other schema versions are still refused.
Quitting warns about unsent text in any session, not only the one shown.

### S2 - Inspect a live reply

You can now try:

- Press Ctrl+O while a reply streams, or after it finished, to open the Inspector at the latest activity.
  Scroll the conversation back first to inspect that turn instead.
- Walk the reply as turn, step, attempt, block and timed chunk: Right or Enter drills in, Left collapses, End follows the latest activity, Esc goes back one level.
  A block is a run of same-kind chunks (text, reasoning, a tool call, stream control), in stream order.
  Each chunk shows its address (session, turn, step, attempt, seq, ordinal) and its time as the attempt's start plus an offset.
- Press Enter on a chunk to expand it, and Enter or `j` again for its event JSON. Terminal control characters show escaped in every view.
- Run `smiddy stop`, start `smiddy` again and find the same chunk at the same address with the same time.
- Run `smiddy replay` to replay the latest turn offline through the runner with a simulated provider, at its original timing or `--speed 10`.
  It checks the request digest, the chunk order and the end state; `--cut N` rehearses a stream that breaks off, which ends interrupted.
  A recorded cancel or interruption replays as one at the same time, after every recorded chunk (an attempt interrupted by a crash has no recorded end time, so it ends after its last chunk); a failure after `[DONE]` fails again; a failure whose cause was not recorded replays as breaking off, and says so; a recorded end the chunks cannot produce is refused.
  `--cut N` makes the recording one that breaks off after N chunks, also when saved.
  `--save FILE` writes the recording to a new file and `--from FILE` replays one.
  Replay reads the event log through a consistent SQLite snapshot, so it works while the daemon runs.

The client now attaches with turn summaries and loads a turn's full trace only when you open it in the Inspector.
A client that stops reading is disconnected instead of buffered without bound; on reconnect it continues after the last event it received.
The protocol is now version 3; a daemon from S1 refuses an S2 client with a message to stop it first, and the reverse.

Changes to S1 behaviour:

- `config.json` now limits the selected provider, provider names, models and base URLs to 1,024 bytes each, for new turns. A retry still runs with the configuration its turn pinned.
- A pinned configuration that cannot start a request now fails that attempt (retryable) instead of stopping new admissions until a restart.
- SSE comment lines lose exactly one leading space, as SSE field values do, instead of all leading whitespace. Every recorded S1 fixture decodes as before.

### S1 - Leave a reply running

You can now try:

- Run `smiddy` and start typing at once; the composer is editable before the daemon is ready, and a prompt you send early goes out as soon as it is.
- Send a prompt through OpenRouter (Chat Completions, streamed) and watch the reply arrive.
- Quit with Ctrl+Q halfway through a reply, run `smiddy` again and find the reply still streaming or finished. The daemon keeps working without a client.
- Cancel a running reply with Ctrl+C. If the daemon dies mid-reply, the reply shows as interrupted with its text so far; Ctrl+R retries it as one new attempt.
- Edit `$SMIDDY_HOME/prompts/system.md` or `config.json`; the next reply uses the change, a running one does not.
- Paste multi-line text without it sending. Quitting with unsent text asks for a second Ctrl+Q, since drafts are not kept.
- `smiddy status`, `smiddy stop` and `smiddy cancel` to see, stop or cancel the daemon's work; stop lets running replies finish, shows that in attached clients, and turns new clients away until it has stopped.

Not in S1: drafts kept across quitting, and migrating event logs from pre-release builds (they are refused unchanged).

Every streamed chunk is recorded in an append-only SQLite event log at `$SMIDDY_HOME/data/events.sqlite`.
