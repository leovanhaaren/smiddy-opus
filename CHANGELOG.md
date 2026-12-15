# Changelog

## Unreleased

### S1 - Leave a reply running

You can now try:

- Run `smiddy` and start typing at once; the composer is editable before the daemon is ready, and a prompt you send early goes out as soon as it is.
- Send a prompt through OpenRouter (Chat Completions, streamed) and watch the reply arrive.
- Quit with Ctrl+Q halfway through a reply, run `smiddy` again and find the reply still streaming or finished. The daemon keeps working without a client.
- Cancel a running reply with Ctrl+C. If the daemon dies mid-reply, the reply shows as interrupted with its text so far; Ctrl+R retries it as one new attempt.
- Edit `$SMIDDY_HOME/prompts/system.md` or `config.json`; the next reply uses the change, a running one does not.
- Quit with an unsent draft and find it back in the composer next time; paste multi-line text without it sending.
- `smiddy status` and `smiddy stop` to see or stop the daemon; stop lets running replies finish and shows that in attached clients.

Every streamed chunk is recorded in an append-only SQLite event log at `$SMIDDY_HOME/data/events.sqlite`.
