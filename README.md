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
Keys: Enter sends, Ctrl+C cancels the running reply, Ctrl+R retries an interrupted, failed or cancelled reply, Ctrl+Q detaches (the reply keeps running), PageUp/PageDown scroll.

Ctrl+O opens the Inspector at the latest activity, or at the turn you scrolled to.
In it, Up/Down move, Right/Enter drill in (on a chunk: expand it, then show its event JSON; `j` jumps to the JSON), Left collapses, End follows the latest chunk and Esc goes back one level.

`smiddy replay` replays the latest turn offline with a simulated provider in a temporary store and reports whether the request digest, chunk order and end state match; see `smiddy replay --help`.

`smiddy status` shows the daemon, `smiddy stop` stops it after running replies finish.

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
Keys never reach the client, the event log or the logs.
A new terminal does not change the daemon's environment: after changing a key variable, run `smiddy stop` and start again.

The socket path must fit the platform limit (about 100 bytes), so keep `SMIDDY_HOME` short.
The socket grants control of the daemon to your user; smiddy is not a sandbox.

## Development

```sh
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
bench/startup.sh --out /tmp/bench.json   # startup and memory baseline, see bench/RESULTS.md
bench/batching.sh --out /tmp/batch.json  # stream row batching comparison
```

Tests and the bench run the real binary against a local fixture provider on a loopback port; nothing contacts a real model.
To try the client without a key, start the fixture provider (development only) and point a throwaway home at it:

```sh
export SMIDDY_HOME=/tmp/smiddy-dev SMIDDY_DEV_KEY=unused
smiddy dev fixture-provider    # prints its base URL, e.g. http://127.0.0.1:50123/v1
```

then write `$SMIDDY_HOME/config.json` with that URL as `base_url`, `"credential": {"env": "SMIDDY_DEV_KEY"}` and any `model`.
