# diffgate

> Status: working prototype (v0.1).

A pre-edit review gate for AI coding agents. diffgate intercepts file edits from Claude Code and the Gemini (Antigravity) CLI before they touch disk and lets you approve, deny or amend each one from a keyboard-driven tmux TUI.

## How it works

- **Hook** (`diffgate-hook`): a stdlib-only `PreToolUse` hook client, so each intercepted tool call adds almost no latency.
- **Daemon** (`diffgate daemon`): one local Unix-socket daemon that collects proposals from every agent session and repo.
- **TUI** (`diffgate ui`): a full-screen [Textual](https://textual.textualize.io/) review screen with `delta` diff rendering.
- **Fail-safe:** if no TUI is connected, the hook falls back to the agent's native permission prompt. A proposal that times out is denied.

The design and the alternatives considered are in [ADR 0001](docs/adr/0001-pretooluse-daemon-and-tmux-tui.md). Domain terms are in [GLOSSARY.md](GLOSSARY.md).

## Install

```bash
uv tool install .
diffgate daemon &        # start the daemon
diffgate ui              # open the review TUI
diffgate status          # tmux status-bar badge when edits are pending
diffgate status --json   # one JSON line with live daemon state, for scripts
```

`diffgate status --json` queries the running daemon over its socket (0.5 s budget) and prints one compact line, for example:

```json
{"schema_version":1,"daemon":"up","error":null,"pending_count":2,"oldest_pending_age_seconds":41.207,"oldest_pending_created_at":1765500000.5,"subscribers":1}
```

- **Exit code:** `0` whenever JSON is printed, including when the daemon is down, so check the `daemon` field rather than the exit code. `1` means an internal error (stderr only, no JSON); `2` means bad arguments.
- **`daemon`:** `up`, `down` (`pending_count` is `0`), `unresponsive` or `protocol_error` (`pending_count` is `null`). `error` is `null` when up, otherwise one of `socket_not_found`, `connection_refused`, `timeout`, `protocol_error`, `os_error`.
- `subscribers` and both `oldest_pending_*` fields are `null` unless the daemon is up (the age fields also need at least one pending edit). New keys may be added without bumping `schema_version`; renames or removals bump it.

Then register `diffgate-hook` as a `PreToolUse` hook for file-editing tools in your agent's settings.

## Development

```bash
uv sync
uv run pytest -q
```

Requires Python 3.12+.
