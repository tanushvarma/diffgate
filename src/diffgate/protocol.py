"""Shared wire protocol, paths, and domain types (stdlib only)."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_STATE_DIR = Path.home() / ".local" / "state" / "diffgate"
DEFAULT_CONFIG_PATH = Path.home() / ".config" / "diffgate" / "config.toml"


def get_socket_path() -> Path:
    env = os.environ.get("DIFFGATE_SOCKET")
    if env:
        return Path(env)
    return DEFAULT_STATE_DIR / "daemon.sock"


def get_pending_count_path() -> Path:
    env = os.environ.get("DIFFGATE_PENDING_FILE")
    if env:
        return Path(env)
    return DEFAULT_STATE_DIR / "pending_count"


def get_config_path() -> Path:
    env = os.environ.get("DIFFGATE_CONFIG")
    if env:
        return Path(env)
    return DEFAULT_CONFIG_PATH


def get_history_path() -> Path:
    env = os.environ.get("DIFFGATE_HISTORY_FILE")
    if env:
        return Path(env)
    return DEFAULT_STATE_DIR / "history.jsonl"


@dataclass
class Proposal:
    id: str
    harness: str  # "antigravity" | "claude"
    tool_name: str
    repo: str
    repo_root: str
    file_path: str
    rel_path: str
    before: str
    after: str
    is_new_file: bool
    created_at: float
    status: str = "pending"  # pending | approved | denied | amended | expired
    reason: str = ""
    amended_content: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Proposal:
        return cls(**data)


def encode_msg(msg: dict[str, Any]) -> bytes:
    return (json.dumps(msg, separators=(",", ":")) + "\n").encode("utf-8")


def decode_msg(line: bytes | str) -> dict[str, Any]:
    if isinstance(line, bytes):
        line = line.decode("utf-8")
    return json.loads(line)


# --- Synchronous request/reply client ---------------------------------------

REQUEST_ERROR_CODES = (
    "socket_not_found",
    "connection_refused",
    "timeout",
    "protocol_error",
    "os_error",
)
MAX_REPLY_BYTES = 64 * 1024


class ProtocolRequestError(Exception):
    """A one-shot daemon request failed; ``code`` is one of REQUEST_ERROR_CODES."""

    def __init__(self, code: str, detail: str = "") -> None:
        if code not in REQUEST_ERROR_CODES:
            raise ValueError(f"unknown request error code: {code!r}")
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code
        self.detail = detail


def _refused_error_code(path: Path | str) -> str:
    """Classify a refused connect: a real (stale) socket or vanished path is
    connection_refused; a non-socket or an unstat-able path is os_error."""
    import stat

    try:
        mode = os.stat(path).st_mode
    except FileNotFoundError:
        return "connection_refused"  # path vanished between connect and stat
    except OSError:
        return "os_error"  # e.g. PermissionError: inconclusive, never "down"
    return "connection_refused" if stat.S_ISSOCK(mode) else "os_error"


def request(socket_path: Path | str, msg: dict[str, Any], timeout: float = 0.5) -> dict[str, Any]:
    """Send one message to the daemon and return its first reply line as a dict.

    A single monotonic deadline of ``timeout`` seconds covers connect, send and
    every recv. Raises ProtocolRequestError on any failure.
    """
    import socket
    import time

    deadline = time.monotonic() + timeout

    def remaining() -> float:
        left = deadline - time.monotonic()
        if left <= 0:
            raise ProtocolRequestError("timeout", "deadline exceeded")
        return left

    buf = bytearray()
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(remaining())
            try:
                sock.connect(str(socket_path))
            except FileNotFoundError as e:
                raise ProtocolRequestError("socket_not_found", str(e)) from e
            except ConnectionRefusedError as e:
                # Linux reports ECONNREFUSED for a regular file or directory too;
                # only a real (stale) socket file means "nothing is listening".
                code = _refused_error_code(socket_path)
                raise ProtocolRequestError(code, str(e)) from e
            except TimeoutError as e:
                raise ProtocolRequestError("timeout", "connect timed out") from e

            try:
                payload = encode_msg(msg)
                sock.settimeout(remaining())
                sock.sendall(payload)
                while b"\n" not in buf:
                    if len(buf) > MAX_REPLY_BYTES:
                        raise ProtocolRequestError("protocol_error", "reply line too long")
                    sock.settimeout(remaining())
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise ProtocolRequestError("protocol_error", "EOF before newline")
                    buf += chunk
            except TimeoutError as e:
                raise ProtocolRequestError("timeout", "send/recv timed out") from e
            except (BrokenPipeError, ConnectionResetError) as e:
                raise ProtocolRequestError("protocol_error", str(e)) from e
    except ProtocolRequestError:
        raise
    except OSError as e:
        raise ProtocolRequestError("os_error", str(e)) from e

    line = bytes(buf).split(b"\n", 1)[0]
    if len(line) > MAX_REPLY_BYTES:
        raise ProtocolRequestError("protocol_error", "reply line too long")
    try:
        reply = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError) as e:
        raise ProtocolRequestError("protocol_error", f"undecodable reply: {e}") from e
    if not isinstance(reply, dict):
        raise ProtocolRequestError("protocol_error", "reply is not a JSON object")
    return reply


def _is_nonneg_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_status_reply(reply: dict[str, Any]) -> dict[str, Any]:
    """Strictly validate a daemon ``status`` reply; raise protocol_error otherwise."""
    def bad(why: str) -> ProtocolRequestError:
        return ProtocolRequestError("protocol_error", f"invalid status reply: {why}")

    if reply.get("type") != "status":
        raise bad("type is not 'status'")
    for key in ("pending_count", "oldest_pending_created_at", "subscribers"):
        if key not in reply:
            raise bad(f"missing key {key!r}")
    count = reply.get("pending_count")
    subs = reply.get("subscribers")
    ts = reply.get("oldest_pending_created_at")
    if not _is_nonneg_int(count):
        raise bad("pending_count must be a non-negative int")
    if not _is_nonneg_int(subs):
        raise bad("subscribers must be a non-negative int")
    if count == 0:
        if ts is not None:
            raise bad("oldest_pending_created_at must be null when nothing is pending")
    else:
        if not is_finite_number(ts):
            raise bad("oldest_pending_created_at must be a finite number when pending > 0")
    return reply


def is_finite_number(value: Any) -> bool:
    """True for a finite int/float that is not a bool (and fits in a float)."""
    import math

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False
