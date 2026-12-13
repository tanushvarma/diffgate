"""Tests for `diffgate status --json`, the shared protocol.request client, and the badge path."""

from __future__ import annotations

import asyncio
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Self

import pytest

from diffgate import cli, protocol, tui
from diffgate.config import Config
from diffgate.daemon import DiffgateDaemon
from diffgate.protocol import (
    MAX_REPLY_BYTES,
    Proposal,
    ProtocolRequestError,
    encode_msg,
    request,
)
from diffgate.tui import _daemon_is_alive, ensure_daemon_running, probe_daemon

STATUS_KEYS = {
    "schema_version",
    "daemon",
    "error",
    "pending_count",
    "oldest_pending_age_seconds",
    "oldest_pending_created_at",
    "subscribers",
}


# --- helpers ---------------------------------------------------------------


@pytest.fixture
def short_dir() -> Iterator[Path]:
    d = Path(tempfile.mkdtemp(dir="/tmp", prefix="dg-"))
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


class FakeServer:
    """A threaded AF_UNIX listener that runs ``handler(conn)`` for each connection."""

    def __init__(self, path: Path, handler: Callable[[socket.socket], None]) -> None:
        self.path = path
        self.handler = handler
        self.stop = threading.Event()
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(str(path))
        self.sock.listen(8)
        self.sock.settimeout(0.05)
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        while not self.stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with conn:
                try:
                    self.handler(conn)
                except OSError:
                    pass

    def close(self) -> None:
        self.stop.set()
        self.thread.join(timeout=3)
        self.sock.close()


@pytest.fixture
def fake_server(short_dir: Path) -> Iterator[Callable[[Callable[[socket.socket], None]], Path]]:
    servers: list[FakeServer] = []

    def start(handler: Callable[[socket.socket], None]) -> Path:
        path = short_dir / f"f{len(servers)}.sock"
        servers.append(FakeServer(path, handler))
        return path

    yield start
    for s in servers:
        s.close()


def _read_line(conn: socket.socket) -> bytes:
    conn.settimeout(2)
    buf = b""
    while b"\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            break
        buf += chunk
    return buf


def replies(*chunks: bytes, gap: float = 0.0) -> Callable[[socket.socket], None]:
    def handler(conn: socket.socket) -> None:
        _read_line(conn)
        for chunk in chunks:
            conn.sendall(chunk)
            if gap:
                time.sleep(gap)

    return handler


def hang(conn: socket.socket) -> None:
    """Accept, read the request, never reply; return once the client hangs up."""
    _read_line(conn)
    conn.settimeout(3)
    while conn.recv(4096):
        pass


def drip(conn: socket.socket) -> None:
    _read_line(conn)
    for _ in range(30):
        conn.sendall(b"x")
        time.sleep(0.1)


def _proposal(pid: str, created_at: float) -> Proposal:
    return Proposal(
        id=pid,
        harness="claude",
        tool_name="Edit",
        repo="r",
        repo_root="/tmp/r",
        file_path="/tmp/r/a.py",
        rel_path="a.py",
        before="",
        after="x",
        is_new_file=False,
        created_at=created_at,
    )


def _status_line(**overrides: object) -> bytes:
    msg: dict[str, object] = {
        "type": "status",
        "pending_count": 0,
        "oldest_pending_created_at": None,
        "subscribers": 0,
    }
    msg.update(overrides)
    return encode_msg(msg)


def _padded_status_line(line_len: int) -> bytes:
    """A VALID status object whose line (excluding the newline) is exactly line_len bytes."""
    head = b'{"type":"status","pending_count":0,"oldest_pending_created_at":null,"subscribers":0,"pad":"'
    tail = b'"}'
    line = head + b"x" * (line_len - len(head) - len(tail)) + tail
    assert len(line) == line_len
    return line + b"\n"


def _run_daemon(tmp_path: Path, sock: Path, body: Callable[[DiffgateDaemon], object]) -> None:
    async def scenario() -> None:
        daemon = DiffgateDaemon(
            socket_path=sock,
            pending_count_path=tmp_path / "pending_count",
            history_path=tmp_path / "history.jsonl",
            config=Config(timeout_seconds=5, notify_tmux=False),
        )
        await daemon.start()
        try:
            result = body(daemon)
            if asyncio.iscoroutine(result):
                await result
        finally:
            await daemon.stop()

    asyncio.run(scenario())


# --- daemon status handler ---------------------------------------------------


def test_daemon_status_handler_zero_pending(tmp_path: Path, short_dir: Path) -> None:
    sock = short_dir / "d.sock"

    async def body(daemon: DiffgateDaemon) -> None:
        reply = await asyncio.to_thread(request, sock, {"type": "status"})
        assert reply == {
            "type": "status",
            "pending_count": 0,
            "oldest_pending_created_at": None,
            "subscribers": 0,
        }
        payload = await asyncio.to_thread(cli.query_status, sock)
        assert set(payload) == STATUS_KEYS
        assert payload["daemon"] == "up"
        assert payload["error"] is None
        assert payload["pending_count"] == 0
        assert payload["subscribers"] == 0
        assert payload["oldest_pending_age_seconds"] is None
        assert payload["oldest_pending_created_at"] is None

    _run_daemon(tmp_path, sock, body)


def test_daemon_status_handler_n_pending_uses_min_created_at(
    tmp_path: Path, short_dir: Path
) -> None:
    sock = short_dir / "d.sock"
    now = time.time()
    stamps = [now - 5.0, now - 30.0, now - 1.0]  # out of order; min is the middle one

    async def body(daemon: DiffgateDaemon) -> None:
        for i, ts in enumerate(stamps):
            daemon.pending[f"p{i}"] = _proposal(f"p{i}", ts)
        reader, writer = await asyncio.open_unix_connection(str(sock))
        writer.write(encode_msg({"type": "subscribe"}))
        await writer.drain()
        await reader.readline()  # snapshot
        try:
            reply = await asyncio.to_thread(request, sock, {"type": "status"})
            assert reply["pending_count"] == 3
            assert reply["oldest_pending_created_at"] == min(stamps)
            assert reply["subscribers"] == 1

            payload = await asyncio.to_thread(cli.query_status, sock)
            assert payload["daemon"] == "up"
            assert payload["pending_count"] == 3
            assert payload["subscribers"] == 1
            assert payload["oldest_pending_created_at"] == min(stamps)
            assert payload["oldest_pending_age_seconds"] >= 29.0
        finally:
            writer.close()
            await writer.wait_closed()

    _run_daemon(tmp_path, sock, body)


def test_daemon_ping_pong_unchanged(tmp_path: Path, short_dir: Path) -> None:
    sock = short_dir / "d.sock"

    async def body(daemon: DiffgateDaemon) -> None:
        reply = await asyncio.to_thread(request, sock, {"type": "ping"})
        assert reply == {"type": "pong", "pending": 0, "subscribers": 0}
        assert await asyncio.to_thread(_daemon_is_alive, sock) is True

    _run_daemon(tmp_path, sock, body)


# --- down / unresponsive / protocol_error / os_error ------------------------


def test_no_socket_file_is_down(short_dir: Path) -> None:
    payload = cli.query_status(short_dir / "missing.sock")
    assert set(payload) == STATUS_KEYS
    assert payload["daemon"] == "down"
    assert payload["error"] == "socket_not_found"
    assert payload["pending_count"] == 0
    assert payload["subscribers"] is None
    assert payload["oldest_pending_age_seconds"] is None
    assert payload["oldest_pending_created_at"] is None


def test_stale_socket_file_is_connection_refused(short_dir: Path) -> None:
    path = short_dir / "stale.sock"
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(str(path))
    s.close()  # file remains, nobody listening
    assert path.exists()
    payload = cli.query_status(path)
    assert payload["daemon"] == "down"
    assert payload["error"] == "connection_refused"
    assert payload["pending_count"] == 0
    assert payload["subscribers"] is None


def test_listener_that_never_replies_times_out(fake_server) -> None:
    path = fake_server(hang)
    start = time.monotonic()
    payload = cli.query_status(path)
    elapsed = time.monotonic() - start
    assert payload["daemon"] == "unresponsive"
    assert payload["error"] == "timeout"
    assert payload["pending_count"] is None
    assert payload["subscribers"] is None
    assert 0.45 <= elapsed <= 2.0


def test_slow_drip_times_out_within_single_deadline(fake_server) -> None:
    path = fake_server(drip)
    start = time.monotonic()
    payload = cli.query_status(path)
    elapsed = time.monotonic() - start
    assert payload["daemon"] == "unresponsive"
    assert payload["error"] == "timeout"
    assert 0.45 <= elapsed <= 2.0


def test_listener_that_closes_immediately_is_protocol_error(fake_server) -> None:
    path = fake_server(lambda conn: None)
    payload = cli.query_status(path)
    assert payload["daemon"] == "protocol_error"
    assert payload["error"] == "protocol_error"
    assert payload["pending_count"] is None
    assert payload["subscribers"] is None


def test_old_daemon_unknown_type_is_protocol_error(tmp_path: Path, short_dir: Path) -> None:
    """A daemon that doesn't know a message type closes without replying -> EOF."""
    sock = short_dir / "d.sock"

    async def body(daemon: DiffgateDaemon) -> None:
        with pytest.raises(ProtocolRequestError) as ei:
            await asyncio.to_thread(request, sock, {"type": "no_such_type"})
        assert ei.value.code == "protocol_error"

    _run_daemon(tmp_path, sock, body)


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(b'{"type":"error"}\n', id="wrong-type"),
        pytest.param(b"[]\n", id="not-object"),
        pytest.param(b"not json\n", id="malformed-json"),
        pytest.param(_status_line(pending_count=True), id="bool-count"),
        pytest.param(_status_line(pending_count=-1), id="negative-count"),
        pytest.param(_status_line(subscribers=False), id="bool-subscribers"),
        pytest.param(_status_line(subscribers=-2), id="negative-subscribers"),
        pytest.param(_status_line(pending_count=1), id="count-1-null-ts"),
        pytest.param(_status_line(oldest_pending_created_at=1.0), id="count-0-with-ts"),
        pytest.param(_status_line(pending_count=1, oldest_pending_created_at=True), id="bool-ts"),
        pytest.param(_status_line(pending_count=1, oldest_pending_created_at="x"), id="str-ts"),
        pytest.param(
            b'{"type":"status","pending_count":1,"oldest_pending_created_at":NaN,"subscribers":0}\n',
            id="nan-ts",
        ),
        pytest.param(
            b'{"type":"status","pending_count":1,"oldest_pending_created_at":Infinity,'
            b'"subscribers":0}\n',
            id="inf-ts",
        ),
        pytest.param(
            b'{"type":"status","pending_count":1,"oldest_pending_created_at":1'
            + b"0" * 400
            + b',"subscribers":0}\n',
            id="overflow-int-ts",
        ),
        pytest.param(b'{"type":"status\xff\xfe"}\n', id="invalid-utf8"),
        pytest.param(
            b'{"type":"status","pending_count":0,"subscribers":0}\n', id="missing-ts-key"
        ),
        pytest.param(
            b'{"type":"status","oldest_pending_created_at":null,"subscribers":0}\n',
            id="missing-count-key",
        ),
        pytest.param(
            b'{"type":"status","pending_count":0,"oldest_pending_created_at":null}\n',
            id="missing-subscribers-key",
        ),
        pytest.param(_padded_status_line(MAX_REPLY_BYTES + 1), id="valid-json-over-64k"),
        pytest.param(_padded_status_line(MAX_REPLY_BYTES + 5000), id="valid-json-well-over-64k"),
        pytest.param(b"x" * (64 * 1024 + 10), id="over-64k-no-newline"),
        pytest.param(b"x" * (64 * 1024 + 10) + b"\n", id="over-64k-line"),
    ],
)
def test_protocol_error_matrix(
    fake_server, reply: bytes, capsys: pytest.CaptureFixture[str], monkeypatch
) -> None:
    path = fake_server(replies(reply))
    payload = cli.query_status(path)
    assert payload["daemon"] == "protocol_error"
    assert payload["error"] == "protocol_error"
    assert payload["pending_count"] is None
    assert payload["subscribers"] is None
    assert payload["oldest_pending_age_seconds"] is None
    assert payload["oldest_pending_created_at"] is None

    # And the CLI still prints valid JSON and exits 0.
    monkeypatch.setenv("DIFFGATE_SOCKET", str(path))
    assert cli.main(["status", "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["daemon"] == "protocol_error"


@pytest.mark.parametrize("kind", ["file", "dir"])
def test_non_socket_path_is_os_error(short_dir: Path, kind: str) -> None:
    path = short_dir / "notasock"
    if kind == "file":
        path.write_text("hi")
    else:
        path.mkdir()
    payload = cli.query_status(path)
    assert payload["daemon"] == "unresponsive"
    assert payload["error"] == "os_error"
    assert payload["pending_count"] is None
    assert payload["subscribers"] is None


# --- framing ---------------------------------------------------------------


def test_reply_split_across_two_chunks(fake_server) -> None:
    line = _status_line(pending_count=2, oldest_pending_created_at=100.0, subscribers=1)
    path = fake_server(replies(line[:10], line[10:], gap=0.05))
    payload = cli.query_status(path, now=110.0)
    assert payload["daemon"] == "up"
    assert payload["pending_count"] == 2
    assert payload["oldest_pending_age_seconds"] == 10.0
    assert payload["oldest_pending_created_at"] == 100.0


def test_two_lines_in_one_chunk_uses_first(fake_server) -> None:
    first = _status_line(pending_count=1, oldest_pending_created_at=5.0, subscribers=2)
    second = _status_line(pending_count=9, oldest_pending_created_at=1.0, subscribers=9)
    path = fake_server(replies(first + second))
    payload = cli.query_status(path, now=6.0)
    assert payload["pending_count"] == 1
    assert payload["subscribers"] == 2


# --- format_status (pure) -----------------------------------------------------


def test_future_created_at_age_clamped_to_zero() -> None:
    reply = {
        "type": "status",
        "pending_count": 1,
        "oldest_pending_created_at": 1000.0,
        "subscribers": 1,
    }
    payload = cli.format_status(reply, now=900.0)
    assert payload["oldest_pending_age_seconds"] == 0.0
    assert payload["oldest_pending_created_at"] == 1000.0


def test_age_rounded_to_milliseconds() -> None:
    reply = {
        "type": "status",
        "pending_count": 1,
        "oldest_pending_created_at": 100.0,
        "subscribers": 0,
    }
    assert cli.format_status(reply, now=101.23456)["oldest_pending_age_seconds"] == 1.235


@pytest.mark.parametrize(
    ("code", "daemon", "pending"),
    [
        ("socket_not_found", "down", 0),
        ("connection_refused", "down", 0),
        ("timeout", "unresponsive", None),
        ("protocol_error", "protocol_error", None),
        ("os_error", "unresponsive", None),
    ],
)
def test_error_state_table(code: str, daemon: str, pending: int | None) -> None:
    payload = cli.format_status(ProtocolRequestError(code, "x"), now=0.0)
    assert list(payload) == [
        "schema_version",
        "daemon",
        "error",
        "pending_count",
        "oldest_pending_age_seconds",
        "oldest_pending_created_at",
        "subscribers",
    ]
    assert payload["schema_version"] == 1
    assert payload["daemon"] == daemon
    assert payload["error"] == code
    assert payload["pending_count"] == pending
    assert payload["subscribers"] is None
    assert payload["oldest_pending_age_seconds"] is None
    assert payload["oldest_pending_created_at"] is None


def test_protocol_request_error_rejects_unknown_code() -> None:
    with pytest.raises(ValueError):
        ProtocolRequestError("nope")


# --- CLI end to end ----------------------------------------------------------


def test_json_cli_daemon_down_exit_0(
    short_dir: Path, monkeypatch, capsysbinary: pytest.CaptureFixture[bytes]
) -> None:
    monkeypatch.setenv("DIFFGATE_SOCKET", str(short_dir / "missing.sock"))
    assert cli.main(["status", "--json"]) == 0
    captured = capsysbinary.readouterr()
    assert captured.err == b""
    assert captured.out.endswith(b"\n") and captured.out.count(b"\n") == 1
    assert b" " not in captured.out  # compact separators
    payload = json.loads(captured.out)
    assert payload["schema_version"] == 1
    assert payload["daemon"] == "down"
    assert set(payload) == STATUS_KEYS


def test_json_cli_live_daemon_ignores_stale_pending_file(
    tmp_path: Path, short_dir: Path, monkeypatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sock = short_dir / "d.sock"
    pending_file = tmp_path / "stale_pending"
    monkeypatch.setenv("DIFFGATE_SOCKET", str(sock))
    monkeypatch.setenv("DIFFGATE_PENDING_FILE", str(pending_file))

    async def body(daemon: DiffgateDaemon) -> None:
        # The daemon writes its own count on start; overwrite it with a stale value.
        pending_file.write_text("7")
        assert await asyncio.to_thread(cli.main, ["status", "--json"]) == 0
        p0 = json.loads(capsys.readouterr().out)
        assert p0["daemon"] == "up"
        assert p0["pending_count"] == 0
        assert p0["oldest_pending_age_seconds"] is None

        now = time.time()
        daemon.pending["a"] = _proposal("a", now - 2.0)
        daemon.pending["b"] = _proposal("b", now - 4.0)
        assert await asyncio.to_thread(cli.main, ["status", "--json"]) == 0
        p2 = json.loads(capsys.readouterr().out)
        assert p2["pending_count"] == 2
        assert p2["oldest_pending_created_at"] == now - 4.0
        assert p2["oldest_pending_age_seconds"] >= 4.0

        assert pending_file.read_text() == "7"
        assert await asyncio.to_thread(_daemon_is_alive, sock) is True

    _run_daemon(tmp_path, sock, body)


def test_json_cli_internal_error_exit_1(monkeypatch, capsys: pytest.CaptureFixture[str]) -> None:
    def boom(*args: object, **kwargs: object) -> dict[str, object]:
        raise RuntimeError("kaboom")

    monkeypatch.setattr(cli, "query_status", boom)
    assert cli.main(["status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "kaboom" in captured.err


def test_json_cli_unserializable_payload_exit_1(
    monkeypatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "query_status", lambda *a, **k: {"x": float("nan")})
    assert cli.main(["status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err


def test_bad_args_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as ei:
        cli.main(["status", "--bogus"])
    assert ei.value.code == 2
    assert capsys.readouterr().out == ""


# --- badge path regression -------------------------------------------------


@pytest.fixture
def no_socket(monkeypatch) -> None:
    """Fail the test if anything touches the socket layer."""

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("badge path must not contact the daemon")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(protocol, "request", forbidden)


@pytest.mark.parametrize(
    ("count", "expected"),
    [
        ("0", b""),
        ("1", "#[fg=#f7768e,bold]⚡ 1 edit#[default] #[fg=#565f89]│ ".encode()),
        ("5", "#[fg=#f7768e,bold]⚡ 5 edits#[default] #[fg=#565f89]│ ".encode()),
        ("42", "#[fg=#f7768e,bold]⚡ 42 edits#[default] #[fg=#565f89]│ ".encode()),
    ],
)
def test_badge_bytes_unchanged(
    tmp_path: Path,
    monkeypatch,
    capsysbinary: pytest.CaptureFixture[bytes],
    no_socket: None,
    count: str,
    expected: bytes,
) -> None:
    pending = tmp_path / "pending_count"
    pending.write_text(count)
    monkeypatch.setenv("DIFFGATE_PENDING_FILE", str(pending))
    monkeypatch.setenv("DIFFGATE_SOCKET", str(tmp_path / "unused.sock"))
    assert cli.main(["status"]) == 0
    captured = capsysbinary.readouterr()
    assert captured.out == expected
    assert captured.err == b""


def test_badge_missing_file_prints_nothing(
    tmp_path: Path, monkeypatch, capsysbinary: pytest.CaptureFixture[bytes], no_socket: None
) -> None:
    monkeypatch.setenv("DIFFGATE_PENDING_FILE", str(tmp_path / "absent"))
    assert cli.main(["status"]) == 0
    assert capsysbinary.readouterr().out == b""


# --- tui._daemon_is_alive ------------------------------------------------------


def test_daemon_is_alive_missing_path(short_dir: Path) -> None:
    assert _daemon_is_alive(short_dir / "missing.sock") is False


def test_daemon_is_alive_fragmented_pong(fake_server) -> None:
    line = encode_msg({"type": "pong", "pending": 0, "subscribers": 0})
    path = fake_server(replies(line[:5], line[5:12], line[12:], gap=0.05))
    assert _daemon_is_alive(path) is True


def test_daemon_is_alive_malformed_reply(fake_server) -> None:
    path = fake_server(replies(b"pong but not json\n"))
    assert _daemon_is_alive(path) is False


def test_daemon_is_alive_wrong_type(fake_server) -> None:
    path = fake_server(replies(b'{"type":"status"}\n'))
    assert _daemon_is_alive(path) is False


def test_daemon_is_alive_timeout_uses_1s_budget(fake_server) -> None:
    path = fake_server(hang)
    start = time.monotonic()
    assert _daemon_is_alive(path) is False
    elapsed = time.monotonic() - start
    assert 0.95 <= elapsed <= 2.5


# --- review round 2 --------------------------------------------------------


def test_valid_reply_exactly_at_64k_limit_is_accepted(fake_server) -> None:
    path = fake_server(replies(_padded_status_line(MAX_REPLY_BYTES)))
    payload = cli.query_status(path)
    assert payload["daemon"] == "up"
    assert payload["pending_count"] == 0


def test_econnrefused_on_non_socket_path_is_os_error(short_dir: Path, monkeypatch) -> None:
    """Simulate Linux, which returns ECONNREFUSED (not ENOTSOCK) for a regular file."""
    regular = short_dir / "regular"
    regular.write_text("hi")

    class RefusingSocket(socket.socket):
        def connect(self, address: object) -> None:
            raise ConnectionRefusedError(111, "Connection refused")

    monkeypatch.setattr(socket, "socket", RefusingSocket)
    with pytest.raises(ProtocolRequestError) as ei:
        request(regular, {"type": "status"})
    assert ei.value.code == "os_error"

    directory = short_dir / "adir"
    directory.mkdir()
    with pytest.raises(ProtocolRequestError) as ei:
        request(directory, {"type": "status"})
    assert ei.value.code == "os_error"

    # A refused connect on a path that vanished (or never existed) stays connection_refused.
    with pytest.raises(ProtocolRequestError) as ei:
        request(short_dir / "gone.sock", {"type": "status"})
    assert ei.value.code == "connection_refused"


def test_econnrefused_on_stale_socket_stays_connection_refused(short_dir: Path) -> None:
    path = short_dir / "stale.sock"
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(str(path))
    s.close()
    with pytest.raises(ProtocolRequestError) as ei:
        request(path, {"type": "status"})
    assert ei.value.code == "connection_refused"


class _FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def _fake_socket_factory(clock: _FakeClock, record: dict[str, list], recv_cost: float, connect_cost: float = 0.0):
    class FakeSocket:
        def __init__(self, *args: object) -> None:
            pass

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def settimeout(self, value: float) -> None:
            record["timeouts"].append(round(value, 6))

        def connect(self, address: object) -> None:
            clock.now += connect_cost
            record["calls"].append("connect")

        def sendall(self, data: bytes) -> None:
            record["calls"].append("sendall")

        def recv(self, n: int) -> bytes:
            clock.now += recv_cost
            record["calls"].append("recv")
            return b"x"  # never a newline

    return FakeSocket


def test_deadline_arithmetic_with_controlled_clock(monkeypatch) -> None:
    clock = _FakeClock()
    record: dict[str, list] = {"timeouts": [], "calls": []}
    monkeypatch.setattr(socket, "socket", _fake_socket_factory(clock, record, recv_cost=0.1))
    monkeypatch.setattr(time, "monotonic", clock)

    with pytest.raises(ProtocolRequestError) as ei:
        request("/unused", {"type": "status"}, timeout=0.5)

    assert ei.value.code == "timeout"
    # connect, sendall, then each recv gets only what is left of the single budget.
    assert record["timeouts"] == [0.5, 0.5, 0.5, 0.4, 0.3, 0.2, 0.1]
    assert record["calls"] == ["connect", "sendall"] + ["recv"] * 5


def test_slow_connect_consumes_budget_before_send(monkeypatch) -> None:
    clock = _FakeClock()
    record: dict[str, list] = {"timeouts": [], "calls": []}
    monkeypatch.setattr(
        socket, "socket", _fake_socket_factory(clock, record, recv_cost=0.0, connect_cost=0.6)
    )
    monkeypatch.setattr(time, "monotonic", clock)

    with pytest.raises(ProtocolRequestError) as ei:
        request("/unused", {"type": "status"}, timeout=0.5)

    assert ei.value.code == "timeout"
    assert record["calls"] == ["connect"]  # never sends once the deadline has passed


# Item 3: only a confirmed absence may spawn a daemon.


@pytest.fixture
def spawns(monkeypatch) -> list[list[str]]:
    calls: list[list[str]] = []
    monkeypatch.setattr(tui.subprocess, "Popen", lambda cmd, **kw: calls.append(cmd))
    return calls


def test_probe_and_spawn_on_missing_path(short_dir: Path, spawns: list) -> None:
    path = short_dir / "missing.sock"
    assert probe_daemon(path) == "absent"
    ensure_daemon_running(path)
    assert len(spawns) == 1


def test_probe_and_spawn_on_stale_socket(short_dir: Path, spawns: list) -> None:
    path = short_dir / "stale.sock"
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(str(path))
    s.close()
    assert probe_daemon(path) == "absent"
    ensure_daemon_running(path)
    assert len(spawns) == 1


def test_timeout_does_not_launch_replacement_daemon(fake_server, spawns: list) -> None:
    path = fake_server(hang)
    assert probe_daemon(path) == "unknown"
    ensure_daemon_running(path)
    assert spawns == []


@pytest.mark.parametrize(
    "reply",
    [b"garbage\n", b'{"type":"status"}\n', b""],
    ids=["malformed", "wrong-type", "eof"],
)
def test_protocol_error_does_not_launch_replacement_daemon(
    fake_server, spawns: list, reply: bytes
) -> None:
    path = fake_server(replies(reply))
    assert probe_daemon(path) == "unknown"
    ensure_daemon_running(path)
    assert spawns == []


def test_os_error_does_not_launch_replacement_daemon(short_dir: Path, spawns: list) -> None:
    path = short_dir / "regular"
    path.write_text("not a socket")
    assert probe_daemon(path) == "unknown"
    ensure_daemon_running(path)
    assert spawns == []


def test_live_daemon_is_not_replaced(tmp_path: Path, short_dir: Path, spawns: list) -> None:
    sock = short_dir / "d.sock"

    async def body(daemon: DiffgateDaemon) -> None:
        assert await asyncio.to_thread(probe_daemon, sock) == "alive"
        await asyncio.to_thread(ensure_daemon_running, sock)

    _run_daemon(tmp_path, sock, body)
    assert spawns == []


# Item 4: stdout failures keep the exit contract.


class _FailingStdout:
    def __init__(self, fail_on: str) -> None:
        self.fail_on = fail_on
        self.written = ""

    def write(self, data: str) -> int:
        if self.fail_on == "write":
            raise BrokenPipeError(32, "Broken pipe")
        self.written += data
        return len(data)

    def flush(self) -> None:
        if self.fail_on == "flush":
            raise BrokenPipeError(32, "Broken pipe")


@pytest.mark.parametrize("fail_on", ["write", "flush"])
def test_stdout_failure_exits_1_without_traceback(
    short_dir: Path, monkeypatch, capsys: pytest.CaptureFixture[str], fail_on: str
) -> None:
    monkeypatch.setenv("DIFFGATE_SOCKET", str(short_dir / "missing.sock"))
    fake = _FailingStdout(fail_on)
    monkeypatch.setattr(sys, "stdout", fake)
    assert cli.main(["status", "--json"]) == 1
    assert "BrokenPipeError" in capsys.readouterr().err


def test_broken_pipe_subprocess_exit_1_no_traceback(short_dir: Path) -> None:
    r, w = os.pipe()
    os.close(r)  # every write to w now fails with EPIPE
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "diffgate.cli", "status", "--json"],
            check=False,
            stdout=w,
            stderr=subprocess.PIPE,
            env={**os.environ, "DIFFGATE_SOCKET": str(short_dir / "missing.sock")},
            timeout=30,
        )
    finally:
        os.close(w)
    assert proc.returncode == 1
    assert b"Traceback" not in proc.stderr
    assert b"Exception ignored" not in proc.stderr
    assert b"cannot write output" in proc.stderr


# Item 5: invalid created_at never enters self.pending.


@pytest.mark.parametrize(
    "created_at",
    ["yesterday", True, None, float("nan"), float("inf"), [1.0]],
    ids=["str", "bool", "null", "nan", "inf", "list"],
)
def test_submit_with_invalid_created_at_is_rejected(
    tmp_path: Path, short_dir: Path, created_at: object
) -> None:
    sock = short_dir / "d.sock"
    bad = _proposal("bad", 0.0).to_dict()
    bad["created_at"] = created_at

    async def body(daemon: DiffgateDaemon) -> None:
        sub_reader, sub_writer = await asyncio.open_unix_connection(str(sock))
        sub_writer.write(encode_msg({"type": "subscribe"}))
        await sub_writer.drain()
        await sub_reader.readline()  # snapshot
        try:
            reader, writer = await asyncio.open_unix_connection(str(sock))
            writer.write(encode_msg({"type": "submit", "proposal": bad}))
            await writer.drain()
            assert await asyncio.wait_for(reader.read(), timeout=2) == b""  # closed, no reply
            writer.close()
            await writer.wait_closed()

            assert daemon.pending == {}
            payload = await asyncio.to_thread(cli.query_status, sock)
            assert payload["daemon"] == "up"
            assert payload["pending_count"] == 0
        finally:
            sub_writer.close()
            await sub_writer.wait_closed()

    _run_daemon(tmp_path, sock, body)


def test_submit_with_malformed_proposal_is_rejected(tmp_path: Path, short_dir: Path) -> None:
    sock = short_dir / "d.sock"

    async def body(daemon: DiffgateDaemon) -> None:
        sub_reader, sub_writer = await asyncio.open_unix_connection(str(sock))
        sub_writer.write(encode_msg({"type": "subscribe"}))
        await sub_writer.drain()
        await sub_reader.readline()
        try:
            for msg in ({"type": "submit"}, {"type": "submit", "proposal": {"id": "x"}}):
                reader, writer = await asyncio.open_unix_connection(str(sock))
                writer.write(encode_msg(msg))
                await writer.drain()
                assert await asyncio.wait_for(reader.read(), timeout=2) == b""
                writer.close()
                await writer.wait_closed()
            assert daemon.pending == {}
        finally:
            sub_writer.close()
            await sub_writer.wait_closed()

    _run_daemon(tmp_path, sock, body)


# Item 9: the badge path stays light in a fresh interpreter.


@pytest.mark.parametrize(
    ("count", "expected"),
    [
        ("0", b""),
        ("1", "#[fg=#f7768e,bold]⚡ 1 edit#[default] #[fg=#565f89]│ ".encode()),
        ("3", "#[fg=#f7768e,bold]⚡ 3 edits#[default] #[fg=#565f89]│ ".encode()),
    ],
)
def test_badge_fresh_interpreter_import_isolation(
    tmp_path: Path, count: str, expected: bytes
) -> None:
    pending = tmp_path / "pending_count"
    pending.write_text(count)
    code = (
        "import sys\n"
        "from diffgate import cli\n"
        "rc = cli.main(['status'])\n"
        "sys.stdout.flush()\n"
        "loaded = [m for m in ('socket', 'diffgate.tui', 'textual') if m in sys.modules]\n"
        "sys.stderr.write(repr((rc, loaded)))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        env={
            **os.environ,
            "DIFFGATE_PENDING_FILE": str(pending),
            "DIFFGATE_SOCKET": str(tmp_path / "unused.sock"),
        },
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == expected
    assert proc.stderr == b"(0, [])"


# --- review round 3 --------------------------------------------------------


class _RefusingSocket(socket.socket):
    def connect(self, address: object) -> None:
        raise ConnectionRefusedError(111, "Connection refused")


@pytest.mark.parametrize(
    "stat_error",
    [PermissionError(13, "Permission denied"), OSError(5, "Input/output error")],
    ids=["permission-error", "generic-oserror"],
)
def test_refused_connect_with_unstatable_path_is_os_error(
    short_dir: Path, monkeypatch, spawns: list, stat_error: OSError
) -> None:
    path = short_dir / "d.sock"
    path.write_text("")  # exists, so the TUI's path check passes and the probe runs

    armed: list[bool] = []

    class ArmingRefusingSocket(_RefusingSocket):
        def connect(self, address: object) -> None:
            armed.append(True)  # fail only the stat that follows a refused connect
            super().connect(address)

    def failing_stat(p: object, *args: object, **kwargs: object) -> os.stat_result:
        if armed and str(p) == str(path):
            armed.clear()
            raise stat_error
        return real_stat(p, *args, **kwargs)

    real_stat = os.stat
    with monkeypatch.context() as m:
        m.setattr(socket, "socket", ArmingRefusingSocket)
        m.setattr(protocol.os, "stat", failing_stat)
        with pytest.raises(ProtocolRequestError) as ei:
            request(path, {"type": "status"})
        payload = cli.query_status(path)
        probe = probe_daemon(path)
        ensure_daemon_running(path)

    assert ei.value.code == "os_error"
    assert payload["daemon"] == "unresponsive"
    assert payload["error"] == "os_error"
    assert payload["pending_count"] is None
    assert probe == "unknown"
    assert spawns == []


def test_refused_connect_with_vanished_path_stays_connection_refused(
    short_dir: Path, monkeypatch
) -> None:
    path = short_dir / "gone.sock"

    def vanished(p: object, *args: object, **kwargs: object) -> os.stat_result:
        raise FileNotFoundError(2, "No such file or directory")

    with monkeypatch.context() as m:
        m.setattr(socket, "socket", _RefusingSocket)
        m.setattr(protocol.os, "stat", vanished)
        payload = cli.query_status(path)

    assert payload["daemon"] == "down"
    assert payload["error"] == "connection_refused"
    assert payload["pending_count"] == 0


def _closed_stream() -> io.StringIO:
    stream = io.StringIO()
    stream.close()
    return stream


@pytest.mark.parametrize(
    "make_stdout", [_closed_stream, lambda: None], ids=["closed-stream", "stdout-none"]
)
def test_unusable_stdout_exits_1_without_traceback(
    short_dir: Path, monkeypatch, capsys: pytest.CaptureFixture[str], make_stdout
) -> None:
    monkeypatch.setenv("DIFFGATE_SOCKET", str(short_dir / "missing.sock"))
    with monkeypatch.context() as m:
        m.setattr(sys, "stdout", make_stdout())
        rc = cli.main(["status", "--json"])
    assert rc == 1
    assert "cannot write output" in capsys.readouterr().err


class _BrokenFdStdout(_FailingStdout):
    """A failing stdout backed by a real (harmless) temp-file fd, so cleanup tries dup2."""

    def __init__(self, fd: int) -> None:
        super().__init__("write")
        self.fd = fd

    def fileno(self) -> int:
        return self.fd


@pytest.mark.parametrize("fail", ["open", "dup2"])
def test_devnull_cleanup_failure_still_exits_1(
    tmp_path: Path, short_dir: Path, monkeypatch, capsys: pytest.CaptureFixture[str], fail: str
) -> None:
    monkeypatch.setenv("DIFFGATE_SOCKET", str(short_dir / "missing.sock"))
    fd = os.open(tmp_path / "fake_stdout", os.O_WRONLY | os.O_CREAT)

    def boom(*args: object, **kwargs: object) -> int:
        raise OSError(24, "Too many open files")

    try:
        with monkeypatch.context() as m:
            m.setattr(sys, "stdout", _BrokenFdStdout(fd))
            m.setattr(os, fail, boom)
            rc = cli.main(["status", "--json"])
    finally:
        os.close(fd)
    assert rc == 1
    assert "cannot write output" in capsys.readouterr().err


@pytest.mark.parametrize(
    "setup", ["sys.stdout.close()", "sys.stdout = None"], ids=["closed", "none"]
)
def test_unusable_stdout_subprocess_exit_1_no_traceback(short_dir: Path, setup: str) -> None:
    code = f"import sys\n{setup}\nfrom diffgate import cli\nraise SystemExit(cli.main(['status', '--json']))\n"
    proc = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        env={**os.environ, "DIFFGATE_SOCKET": str(short_dir / "missing.sock")},
        timeout=30,
    )
    assert proc.returncode == 1
    assert b"Traceback" not in proc.stderr
    assert b"Exception ignored" not in proc.stderr
    assert b"cannot write output" in proc.stderr
