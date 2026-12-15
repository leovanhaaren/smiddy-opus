# smiddy

A small coding-agent harness in Rust: one binary that is both a terminal client and the persistent local daemon doing the work.
Story S1 gives a streamed conversation you can leave and return to, recorded in an append-only SQLite event log.
Story S2 adds the Inspector over that log and offline replay of a recorded turn.

## Try it

```sh
cargo build --release
export OPENROUTER_API_KEY=...   # read by the daemon only
./target/release/smiddy
```

The first `smiddy` starts the daemon in the background; later ones attach to it.

| Key | Does |
|---|---|
| Enter | Send the prompt |
| Alt+Enter, Ctrl+J | New line in the prompt (pasted text never sends by itself) |
| Ctrl+C | Cancel the running reply |
| Ctrl+R | Retry the latest reply after it was interrupted, failed or cancelled, as a new attempt |
| Ctrl+Q | Detach; the reply keeps running. With unsent text, or a prompt that can no longer be sent, the first Ctrl+Q warns, a second one quits and discards it, and any other key just dismisses the warning |
| PageUp, PageDown | Scroll; the view stays put while text streams until you page back down |
| Ctrl+O | Open the Inspector at the latest activity, or at the turn you scrolled to; Ctrl+O again closes it |

In the Inspector, Up/Down move, Right or Enter drill in (on a chunk: expand it, then show its event JSON; `j` jumps to the JSON), Left collapses, End follows the latest activity (chunk or event) and Esc goes back one level.
Ctrl+C still cancels the running reply; the composer ignores typing and pasting while the Inspector is open (a paste says so).
Each chunk shows its address (session, turn, step, attempt, seq, ordinal) and its time as the attempt's start plus an offset, the same after a restart.

`smiddy replay` replays the latest turn offline with a simulated provider in a temporary store and reports whether the request digest, chunk order and end state match; see `smiddy replay --help`.

`smiddy status` shows the daemon and the replies it is running.
`smiddy stop` stops admitting prompts and lets running replies finish, then the daemon exits.
It does not wait for or cut short a reply: it lists the running replies (session, turn, attempt), and attached clients show "daemon stopping, N running · Ctrl+C to cancel".
While it stops, a new `smiddy` is refused, says so and sends nothing.
A reply that never ends keeps the daemon alive until you cancel it: `smiddy cancel` cancels every running reply, or press Ctrl+C in a client that was attached before the stop.
`status`, `stop` and `cancel` take no arguments.
A second `smiddy stop` changes nothing.
A client only ever starts a daemon when it opens: once its daemon has gone away, for any reason, it shows "daemon stopped" and leaves restarting to you.

Not in S1: unsent drafts are not kept across quitting, and an event log written by an earlier pre-release build is refused rather than migrated (move `data/` aside to start fresh).

## Files

Everything lives in `SMIDDY_HOME` (default `~/.smiddy`):

| Path | What |
|---|---|
| `config.json` | Provider profile: `base_url`, `model`, optional `max_tokens`, and a `credential` reference |
| `prompts/system.md` | The system prompt; edits apply from the next turn |
| `secrets.json` | Optional, mode 600: `{"name": "key"}` for `"credential": {"secret": "name"}` |
| `data/events.sqlite` | The event log (WAL, `synchronous=FULL`) |
| `run/` | Private socket, lock and pid of the daemon |
| `logs/daemon.log` | Daemon diagnostics |

A credential reference is either `{"env": "VAR"}` (an environment variable of the daemon process) or `{"secret": "name"}`.
Keys never reach the client, the event log or the logs, and provider error messages are not recorded, since they can echo the request.
A new terminal does not change the daemon's environment: after changing a key variable, run `smiddy stop`, wait until `smiddy status` says it is not running, then start `smiddy` again from a terminal that has the new value.

The socket path must fit the platform limit (about 100 bytes), so keep `SMIDDY_HOME` short.
The socket grants control of the daemon to your user; smiddy is not a sandbox.

## Development

```sh
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
bench/startup.sh --out /tmp/bench.json   # startup and memory baseline, see bench/RESULTS.md
bench/batching.sh --out /tmp/batch.json  # stream row batching comparison
```

Tests and the bench run the real binary against a local fixture provider on a loopback port; nothing contacts a real model.
Some tests set `SMIDDY_TEST_HOOKS` to inject a delay or a failed write at a named point in the daemon (see `src/hooks.rs`); it is test-only, does nothing unless set, and the daemon logs it when active.

To try the client without a key, use the fixture provider (development only) and a throwaway home.
In a first terminal:

```sh
export SMIDDY_HOME="$(mktemp -d /tmp/smiddy-dev-XXXXXX)" && echo "SMIDDY_HOME=$SMIDDY_HOME"
./target/release/smiddy dev fixture-provider   # prints its base URL, e.g. http://127.0.0.1:50123/v1
```

In a second terminal, export the two printed values first; the lines stop if either is missing, so nothing touches your default home:

```sh
export SMIDDY_HOME=/tmp/smiddy-dev-XXXXXX URL=http://127.0.0.1:50123/v1   # the printed values
[ -d "$SMIDDY_HOME" ] && [ -n "$URL" ] && printf '{"provider":"fixture","providers":{"fixture":{"base_url":"%s","model":"fixture/echo","credential":{"env":"SMIDDY_DEV_KEY"}}}}\n' "$URL" > "$SMIDDY_HOME/config.json" && SMIDDY_DEV_KEY=unused ./target/release/smiddy
```

The fixture echoes the first line of the system prompt and your prompt, then streams numbered words.
Stop with `./target/release/smiddy stop`, end the fixture with Ctrl+C, and remove `$SMIDDY_HOME`.
