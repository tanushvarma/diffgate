"""Async Unix-socket daemon managing the global diffgate Queue (stdlib only)."""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from collections import deque
from pathlib import Path
from typing import Any

from diffgate.config import Config, load_config
from diffgate.protocol import (
    Proposal,
    decode_msg,
    encode_msg,
    get_history_path,
    get_pending_count_path,
    get_socket_path,
    is_finite_number,
)


class DiffgateDaemon:
    def __init__(
        self,
        socket_path: Path | None = None,
        pending_count_path: Path | None = None,
        history_path: Path | None = None,
        config: Config | None = None,
    ) -> None:
        self.socket_path = socket_path or get_socket_path()
        self.pending_count_path = pending_count_path or get_pending_count_path()
        self.history_path = history_path or get_history_path()
        self.config = config or load_config()
        self.pending: dict[str, Proposal] = {}
        self.futures: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self.history: deque[Proposal] = deque(maxlen=50)
        self.subscribers: set[asyncio.StreamWriter] = set()
        self._server: asyncio.Server | None = None
        self._load_history()

    def _load_history(self) -> None:
        if not self.history_path.exists():
            return
        loaded: list[Proposal] = []
        for line in self.history_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                loaded.append(Proposal.from_dict(decode_msg(line)))
            except (ValueError, TypeError, KeyError):
                continue
        for prop in loaded[-50:]:
            self.history.appendleft(prop)

    def _persist_history(self) -> None:
        self.history_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [encode_msg(p.to_dict()).decode("utf-8") for p in reversed(self.history)]
        self.history_path.write_text("".join(lines), encoding="utf-8")

    def _write_pending_count(self) -> None:
        count = len(self.pending)
        self.pending_count_path.parent.mkdir(parents=True, exist_ok=True)
        self.pending_count_path.write_text(str(count), encoding="utf-8")
        if self.config.notify_tmux and shutil.which("tmux"):
            subprocess.Popen(
                ["tmux", "refresh-client", "-S"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

    def _notify_tmux_toast(self, proposal: Proposal) -> None:
        if not self.config.notify_tmux or not shutil.which("tmux"):
            return
        count = len(self.pending)
        label = "edit" if count == 1 else "edits"
        msg = f"diffgate: {count} {label} waiting in 6:github ({proposal.repo}: {proposal.rel_path})"
        subprocess.Popen(
            ["tmux", "display-message", "-d", "3000", msg],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    async def _broadcast(self, msg: dict[str, Any]) -> None:
        data = encode_msg(msg)
        dead: list[asyncio.StreamWriter] = []
        for writer in list(self.subscribers):
            try:
                writer.write(data)
                await writer.drain()
            except OSError:
                dead.append(writer)
        for writer in dead:
            self.subscribers.discard(writer)

    def _status_reply(self) -> dict[str, Any]:
        oldest = min((p.created_at for p in self.pending.values()), default=None)
        return {
            "type": "status",
            "pending_count": len(self.pending),
            "oldest_pending_created_at": oldest,
            "subscribers": len(self.subscribers),
        }

    def _snapshot(self) -> list[dict[str, Any]]:
        items = [p.to_dict() for p in self.pending.values()]
        items.extend(p.to_dict() for p in self.history)
        return items

    async def _resolve_proposal(
        self,
        proposal_id: str,
        decision: str,
        reason: str = "",
        amended_content: str | None = None,
    ) -> bool:
        proposal = self.pending.pop(proposal_id, None)
        fut = self.futures.pop(proposal_id, None)
        if proposal is None:
            return False
        proposal.status = decision
        proposal.reason = reason
        proposal.amended_content = amended_content
        self.history.appendleft(proposal)
        self._persist_history()
        self._write_pending_count()
        await self._broadcast({"type": "event", "event": "updated", "proposal": proposal.to_dict()})
        if fut is not None and not fut.done():
            fut.set_result(
                {
                    "type": "decision",
                    "decision": decision,
                    "reason": reason,
                    "amended_content": amended_content,
                }
            )
        return True

    @staticmethod
    def _parse_submitted_proposal(msg: dict[str, Any]) -> Proposal:
        """Build a Proposal from a submit message; ValueError if it is malformed.

        _handle_client treats ValueError as a malformed message and closes the
        connection without a reply, so nothing invalid ever enters self.pending.
        """
        try:
            proposal = Proposal.from_dict(msg["proposal"])
        except (KeyError, TypeError) as e:
            raise ValueError(f"malformed proposal: {e}") from e
        if not is_finite_number(proposal.created_at):
            raise ValueError("proposal created_at must be a finite number")
        return proposal

    async def _handle_submit(
        self, msg: dict[str, Any], reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if not self.subscribers:
            writer.write(encode_msg({"type": "no_ui"}))
            await writer.drain()
            return

        proposal = self._parse_submitted_proposal(msg)
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self.pending[proposal.id] = proposal
        self.futures[proposal.id] = fut
        self._write_pending_count()
        await self._broadcast({"type": "event", "event": "added", "proposal": proposal.to_dict()})
        self._notify_tmux_toast(proposal)

        eof_task = asyncio.create_task(reader.read(1))
        try:
            done, _ = await asyncio.wait(
                [fut, eof_task],
                timeout=self.config.timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if fut in done:
                result = fut.result()
            elif eof_task in done:
                await self._resolve_proposal(proposal.id, "expired", "Harness cancelled tool call")
                return
            else:
                await self._resolve_proposal(
                    proposal.id, "expired", "diffgate timed out waiting for review"
                )
                result = {
                    "type": "decision",
                    "decision": "expired",
                    "reason": "diffgate timed out waiting for review",
                }
            writer.write(encode_msg(result))
            await writer.drain()
        except OSError:
            await self._resolve_proposal(proposal.id, "expired", "Hook client disconnected")
        finally:
            if not eof_task.done():
                eof_task.cancel()

    async def _handle_subscriber(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.subscribers.add(writer)
        try:
            writer.write(encode_msg({"type": "snapshot", "proposals": self._snapshot()}))
            await writer.drain()
            while True:
                line = await reader.readline()
                if not line:
                    break
                msg = decode_msg(line)
                mtype = msg.get("type")
                if mtype == "decide":
                    await self._resolve_proposal(
                        proposal_id=str(msg["id"]),
                        decision=str(msg["decision"]),
                        reason=str(msg.get("reason", "")),
                        amended_content=msg.get("amended_content"),
                    )
                elif mtype == "approve_all":
                    repo_filter = msg.get("repo")
                    ids = [
                        pid
                        for pid, prop in list(self.pending.items())
                        if repo_filter is None or prop.repo == repo_filter
                    ]
                    for pid in ids:
                        await self._resolve_proposal(pid, "approved")
        except (OSError, ValueError):
            pass
        finally:
            self.subscribers.discard(writer)

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            line = await reader.readline()
            if not line:
                return
            msg = decode_msg(line)
            mtype = msg.get("type")
            if mtype == "ping":
                writer.write(
                    encode_msg(
                        {
                            "type": "pong",
                            "pending": len(self.pending),
                            "subscribers": len(self.subscribers),
                        }
                    )
                )
                await writer.drain()
            elif mtype == "status":
                writer.write(encode_msg(self._status_reply()))
                await writer.drain()
            elif mtype == "submit":
                await self._handle_submit(msg, reader, writer)
            elif mtype == "subscribe":
                await self._handle_subscriber(reader, writer)
        except (OSError, ValueError):
            return
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass

    async def start(self) -> None:
        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        if self.socket_path.exists():
            self.socket_path.unlink()
        self._write_pending_count()
        self._server = await asyncio.start_unix_server(
            self._handle_client, path=str(self.socket_path)
        )

    async def stop(self) -> None:
        for pid in list(self.pending.keys()):
            await self._resolve_proposal(pid, "expired", "diffgate daemon shutting down")
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        if self.socket_path.exists():
            self.socket_path.unlink()

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        try:
            async with self._server:
                await self._server.serve_forever()
        finally:
            await self.stop()


def run_daemon() -> None:
    daemon = DiffgateDaemon()
    try:
        asyncio.run(daemon.serve_forever())
    except KeyboardInterrupt:
        pass
