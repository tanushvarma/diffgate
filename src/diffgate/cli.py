"""CLI entrypoint for diffgate (ui, daemon, status)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from diffgate.protocol import ProtocolRequestError, get_pending_count_path

STATUS_SCHEMA_VERSION = 1


def _cmd_status() -> None:
    p = get_pending_count_path()
    if not p.exists():
        return
    try:
        count = int(p.read_text(encoding="utf-8").strip() or "0")
    except ValueError:
        return
    if count > 0:
        label = "edit" if count == 1 else "edits"
        print(f"#[fg=#f7768e,bold]⚡ {count} {label}#[default] #[fg=#565f89]│ ", end="")


def format_status(result: dict[str, Any] | ProtocolRequestError, now: float) -> dict[str, Any]:
    """Map a validated daemon status reply (or a request error) to the --json payload."""
    payload: dict[str, Any] = {
        "schema_version": STATUS_SCHEMA_VERSION,
        "daemon": "up",
        "error": None,
        "pending_count": None,
        "oldest_pending_age_seconds": None,
        "oldest_pending_created_at": None,
        "subscribers": None,
    }
    if isinstance(result, ProtocolRequestError):
        code = result.code
        payload["error"] = code
        if code in ("socket_not_found", "connection_refused"):
            # Pending Proposals die with the daemon, so nothing can be waiting.
            payload["daemon"] = "down"
            payload["pending_count"] = 0
        elif code == "protocol_error":
            payload["daemon"] = "protocol_error"
        else:  # timeout | os_error
            payload["daemon"] = "unresponsive"
        return payload

    count = result["pending_count"]
    payload["pending_count"] = count
    payload["subscribers"] = result["subscribers"]
    if count > 0:
        ts = result["oldest_pending_created_at"]
        payload["oldest_pending_created_at"] = ts
        payload["oldest_pending_age_seconds"] = round(max(0.0, now - ts), 3)
    return payload


def query_status(
    socket_path: Path, *, timeout: float = 0.5, now: float | None = None
) -> dict[str, Any]:
    """Ask the live daemon for its status and return the --json payload."""
    import time

    from diffgate.protocol import request, validate_status_reply

    result: dict[str, Any] | ProtocolRequestError
    try:
        result = validate_status_reply(request(socket_path, {"type": "status"}, timeout=timeout))
    except ProtocolRequestError as e:
        result = e
    return format_status(result, time.time() if now is None else now)


def _cmd_status_json() -> int:
    try:
        import json

        from diffgate.protocol import get_socket_path

        payload = query_status(get_socket_path())
        line = json.dumps(payload, separators=(",", ":"), allow_nan=False)
    except Exception as e:  # noqa: BLE001 - exit 1 means "internal error, no JSON"
        _warn(f"diffgate status --json: internal error: {e!r}")
        return 1
    try:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()
    # OSError: BrokenPipeError and friends; ValueError: closed stream;
    # AttributeError: sys.stdout is None.
    except (OSError, ValueError, AttributeError) as e:
        _discard_stdout()
        _warn(f"diffgate status --json: cannot write output: {e!r}")
        return 1
    return 0


def _warn(message: str) -> None:
    """Best-effort diagnostic on stderr; never raises."""
    try:
        print(message, file=sys.stderr)
    except (OSError, ValueError, AttributeError):
        pass


def _discard_stdout() -> None:
    """Point stdout at devnull so the interpreter's exit-time flush can't fail again.

    Per the Python docs' SIGPIPE guidance; without it a broken pipe turns into an
    "Exception ignored" traceback and exit status 120.
    """
    import os

    try:
        fd = sys.stdout.fileno()
    except (AttributeError, OSError, ValueError):
        return  # not backed by a real fd (e.g. replaced in tests); nothing to flush
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
    except OSError:
        return
    try:
        os.dup2(devnull, fd)
    except OSError:
        pass
    finally:
        try:
            os.close(devnull)
        except OSError:
            pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="diffgate", description="Pre-edit review gate TUI")
    sub = parser.add_subparsers(dest="command")

    ui_p = sub.add_parser("ui", help="Launch the diffgate review TUI (default)")
    ui_p.add_argument("--repo", default=None, help="Current repository name for filtering")

    sub.add_parser("daemon", help="Run the background Unix-socket daemon")
    status_p = sub.add_parser("status", help="Print tmux status-bar badge if edits are pending")
    status_p.add_argument(
        "--json",
        action="store_true",
        help="Query the live daemon and print one JSON line (exit 0 whenever JSON is printed)",
    )

    args = parser.parse_args(argv)
    cmd = args.command or "ui"

    if cmd == "status":
        if args.json:
            return _cmd_status_json()
        _cmd_status()
    elif cmd == "daemon":
        from diffgate.daemon import run_daemon

        run_daemon()
    elif cmd == "ui":
        from diffgate.tui import DiffgateApp

        repo = getattr(args, "repo", None)
        if repo and "/" in repo:
            repo = Path(repo).name
        DiffgateApp(current_repo=repo).run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
