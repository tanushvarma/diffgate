"""Full-screen Textual TUI for reviewing Edit Proposals in tmux window 6:github."""

from __future__ import annotations

import asyncio
import difflib
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, ClassVar, Literal

from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.widgets import Footer, Header, Input, ListItem, ListView, Static

from diffgate.config import load_config
from diffgate.gitscan import GitItem, load_commit_diff, scan_workspace_repos
from diffgate.hook import find_repo_root
from diffgate.protocol import (
    Proposal,
    ProtocolRequestError,
    decode_msg,
    encode_msg,
    get_socket_path,
    request,
)

DaemonProbe = Literal["alive", "absent", "unknown"]


def probe_daemon(socket_path: Path) -> DaemonProbe:
    """Classify the daemon as alive, confirmed absent, or unknown.

    Only "absent" (no socket file, socket_not_found, connection_refused) justifies
    starting a new daemon. A timeout, protocol_error or os_error means something
    is there but misbehaving, so it is "unknown" and must not be replaced.
    """
    if not socket_path.exists():
        return "absent"
    try:
        reply = request(socket_path, {"type": "ping"}, timeout=1.0)
    except ProtocolRequestError as e:
        if e.code in ("socket_not_found", "connection_refused"):
            return "absent"
        return "unknown"
    return "alive" if reply.get("type") == "pong" else "unknown"


def _daemon_is_alive(socket_path: Path) -> bool:
    return probe_daemon(socket_path) == "alive"


def ensure_daemon_running(socket_path: Path) -> None:
    """Start a daemon only when one is confirmed absent; never replace a live or stuck one."""
    if probe_daemon(socket_path) != "absent":
        return
    subprocess.Popen(
        [sys.executable, "-m", "diffgate.cli", "daemon"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )


def render_unified_diff_ansi(diff_str: str, width: int) -> Text:
    """Render any unified diff string via delta (or colored fallback)."""
    if not diff_str.strip():
        return Text("(No textual diff — file contents unchanged)", style="dim italic")

    delta_bin = shutil.which("delta")
    if delta_bin:
        cmd = [
            delta_bin,
            "--paging=never",
            "--width",
            str(max(width, 60)),
            "--line-numbers",
        ]
        if width >= 110:
            cmd.append("--side-by-side")
        try:
            proc = subprocess.run(
                cmd,
                input=diff_str,
                text=True,
                capture_output=True,
                timeout=3,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout:
                return Text.from_ansi(proc.stdout)
        except (OSError, subprocess.SubprocessError):
            pass

    rendered = Text()
    for line in diff_str.splitlines(keepends=True):
        if line.startswith(("+++", "---")):
            rendered.append(line, style="bold #7aa2f7")
        elif line.startswith("@@"):
            rendered.append(line, style="#bb9af7")
        elif line.startswith("+"):
            rendered.append(line, style="#9ece6a")
        elif line.startswith("-"):
            rendered.append(line, style="#f7768e")
        else:
            rendered.append(line, style="#c0caf5")
    return rendered


def render_diff_ansi(proposal: Proposal, width: int) -> Text:
    """Render before->after unified diff via delta (or colored fallback)."""
    before_lines = proposal.before.splitlines(keepends=True)
    after_lines = proposal.after.splitlines(keepends=True)
    if before_lines and not before_lines[-1].endswith("\n"):
        before_lines[-1] += "\n"
    if after_lines and not after_lines[-1].endswith("\n"):
        after_lines[-1] += "\n"

    from_label = "/dev/null" if proposal.is_new_file else f"a/{proposal.rel_path}"
    to_label = f"b/{proposal.rel_path}"
    diff_str = "".join(
        difflib.unified_diff(before_lines, after_lines, fromfile=from_label, tofile=to_label, n=3)
    )
    return render_unified_diff_ansi(diff_str, width)


STATUS_STYLE = {
    "pending": ("●", "#f7768e"),
    "approved": ("✓", "#9ece6a"),
    "denied": ("✗", "#f7768e"),
    "amended": ("✎", "#e0af68"),
    "expired": ("⏱", "#565f89"),
}


class ProposalListItem(ListItem):
    def __init__(self, proposal: Proposal) -> None:
        super().__init__()
        self.item_id = proposal.id
        icon, color = STATUS_STYLE.get(proposal.status, ("?", "#c0caf5"))
        harness_tag = "agy" if proposal.harness == "antigravity" else "claude"
        label = Text()
        label.append(f"{icon} ", style=f"bold {color}")
        label.append(f"[{proposal.repo}] ", style="#7aa2f7")
        label.append(f"{harness_tag} ", style="#bb9af7")
        label.append(proposal.rel_path, style="bold #c0caf5" if proposal.status == "pending" else "#565f89")
        self._label = label

    def compose(self) -> ComposeResult:
        yield Static(self._label)


class GitListItem(ListItem):
    def __init__(self, item: GitItem) -> None:
        super().__init__()
        self.item_id = item.id
        icon, color = ("◆", "#e0af68") if item.kind == "dirty" else ("⎇", "#7dcfff")
        label = Text()
        label.append(f"{icon} ", style=f"bold {color}")
        label.append(f"[{item.repo}] ", style="#7aa2f7")
        label.append("git ", style="#7dcfff")
        label.append(item.title, style="#c0caf5" if item.kind == "dirty" else "#a9b1d6")
        self._label = label

    def compose(self) -> ComposeResult:
        yield Static(self._label)


class DiffgateApp(App[None]):
    TITLE = "diffgate"
    SUB_TITLE = "Pre-edit review gate"

    CSS = """
    Screen {
        background: #1a1b26;
        color: #c0caf5;
    }
    Header {
        background: #1f2335;
        color: #7aa2f7;
    }
    Footer {
        background: #1f2335;
        color: #a9b1d6;
    }
    #body {
        height: 1fr;
    }
    #sidebar {
        width: 38;
        min-width: 28;
        border-right: solid #3b4261;
        background: #16161e;
    }
    #sidebar-header {
        padding: 0 1;
        height: 1;
        background: #1f2335;
        color: #7aa2f7;
        text-style: bold;
    }
    #queue-list {
        height: 1fr;
        background: #16161e;
    }
    #queue-list > ListItem {
        padding: 0 1;
        height: auto;
    }
    #queue-list > ListItem.--highlight {
        background: #283457;
    }
    #main-pane {
        width: 1fr;
        height: 1fr;
    }
    #proposal-meta {
        padding: 0 1;
        height: 2;
        background: #1f2335;
        border-bottom: solid #3b4261;
    }
    #diff-scroll {
        height: 1fr;
        padding: 0 1;
    }
    #deny-input {
        display: none;
        dock: bottom;
        border: tall #f7768e;
        background: #1f2335;
    }
    #deny-input.visible {
        display: block;
    }
    """

    BINDINGS: ClassVar[list[Binding]] = [
        Binding("a", "approve", "Approve"),
        Binding("d", "start_deny", "Deny"),
        Binding("e", "amend", "Amend (nvim)"),
        Binding("A", "approve_all", "Approve All"),
        Binding("f", "toggle_filter", "Filter Repo"),
        Binding("r", "refresh_git", "Refresh Git"),
        Binding("j", "cursor_down", "Down", show=False),
        Binding("k", "cursor_up", "Up", show=False),
        Binding("escape", "cancel_deny", "Cancel", show=False),
        Binding("q", "quit", "Quit"),
    ]

    def __init__(self, current_repo: str | None = None, socket_path: Path | None = None) -> None:
        super().__init__()
        self.config = load_config()
        self.socket_path = socket_path or get_socket_path()
        if current_repo:
            self.current_repo = current_repo
        else:
            repo_name, _ = find_repo_root("", os.getcwd())
            self.current_repo = repo_name
        self.filter_current_repo = False
        self.proposals: list[Proposal] = []
        self.git_items: list[GitItem] = []
        self._git_sig: list[tuple[str, float, str]] = []
        self._commit_diff_cache: dict[str, str] = {}
        self.selected_id: str | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._sub_task: asyncio.Task[None] | None = None
        self._git_task: asyncio.Task[None] | None = None
        self._denying_id: str | None = None

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        with Horizontal(id="body"):
            with Vertical(id="sidebar"):
                yield Static("Queue (all repos)", id="sidebar-header")
                yield ListView(id="queue-list")
            with Vertical(id="main-pane"):
                yield Static("Waiting for Edit Proposals…", id="proposal-meta")
                with VerticalScroll(id="diff-scroll"):
                    yield Static("", id="diff-view")
        yield Input(
            placeholder="Deny reason (optional, Enter to send, Esc to cancel)…",
            id="deny-input",
        )
        yield Footer()

    async def on_mount(self) -> None:
        ensure_daemon_running(self.socket_path)
        self._sub_task = asyncio.create_task(self._subscriber_loop())
        self._git_task = asyncio.create_task(self._git_refresh_loop())

    async def on_unmount(self) -> None:
        if self._sub_task:
            self._sub_task.cancel()
        if self._git_task:
            self._git_task.cancel()
        if self._writer:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except OSError:
                pass

    async def _git_refresh_loop(self) -> None:
        while True:
            try:
                await self._scan_git(force=False)
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                return

    async def _scan_git(self, force: bool = False) -> None:
        items = await asyncio.to_thread(
            scan_workspace_repos,
            self.config.workspace_roots,
            self.config.git_commits_per_repo,
        )
        sig = [(item.id, item.timestamp, item.subtitle) for item in items]
        if force or sig != self._git_sig:
            self._git_sig = sig
            self.git_items = items
            self._refresh_ui()

    async def action_refresh_git(self) -> None:
        self._commit_diff_cache.clear()
        await self._scan_git(force=True)

    async def _subscriber_loop(self) -> None:
        while True:
            try:
                if not self.socket_path.exists():
                    ensure_daemon_running(self.socket_path)
                    await asyncio.sleep(0.3)
                    continue
                reader, writer = await asyncio.open_unix_connection(str(self.socket_path))
                self._writer = writer
                writer.write(encode_msg({"type": "subscribe"}))
                await writer.drain()
                while True:
                    line = await reader.readline()
                    if not line:
                        break
                    msg = decode_msg(line)
                    self._handle_daemon_msg(msg)
            except asyncio.CancelledError:
                return
            except OSError:
                self._writer = None
                await asyncio.sleep(0.5)

    def _handle_daemon_msg(self, msg: dict[str, Any]) -> None:
        mtype = msg.get("type")
        if mtype == "snapshot":
            self.proposals = [Proposal.from_dict(p) for p in msg.get("proposals", [])]
            self._refresh_ui()
        elif mtype == "event":
            prop = Proposal.from_dict(msg["proposal"])
            event = msg.get("event")
            if event == "added":
                self.proposals.insert(0, prop)
                # Auto-select newly arrived pending Proposal if nothing pending is selected
                cur = self._get_selected_proposal()
                if cur is None or cur.status != "pending":
                    self.selected_id = prop.id
            elif event == "updated":
                self.proposals = [p for p in self.proposals if p.id != prop.id]
                # Place right after pending items
                first_non_pending = next(
                    (i for i, p in enumerate(self.proposals) if p.status != "pending"),
                    len(self.proposals),
                )
                self.proposals.insert(first_non_pending, prop)
                # Advance selection to next pending Proposal if available
                next_pending = next(
                    (p for p in self._visible_proposals() if p.status == "pending"), None
                )
                if next_pending is not None:
                    self.selected_id = next_pending.id
            self._refresh_ui()

    def _visible_proposals(self) -> list[Proposal]:
        if not self.filter_current_repo:
            return list(self.proposals)
        return [p for p in self.proposals if p.repo == self.current_repo]

    def _visible_git_items(self) -> list[GitItem]:
        if not self.filter_current_repo:
            return list(self.git_items)
        return [g for g in self.git_items if g.repo == self.current_repo]

    def _visible_entries(self) -> list[Proposal | GitItem]:
        return [*self._visible_proposals(), *self._visible_git_items()]

    def _get_selected_entry(self) -> Proposal | GitItem | None:
        visible = self._visible_entries()
        if not visible:
            return None
        for entry in visible:
            if entry.id == self.selected_id:
                return entry
        return visible[0]

    def _get_selected_proposal(self) -> Proposal | None:
        entry = self._get_selected_entry()
        return entry if isinstance(entry, Proposal) else None

    def _refresh_ui(self) -> None:
        proposals = self._visible_proposals()
        git_items = self._visible_git_items()
        visible: list[Proposal | GitItem] = [*proposals, *git_items]
        pending_count = sum(1 for p in proposals if p.status == "pending")
        dirty_count = sum(1 for g in git_items if g.kind == "dirty")
        scope = f"{self.current_repo}" if self.filter_current_repo else "all repos"
        header = self.query_one("#sidebar-header", Static)
        header.update(f"Queue ({pending_count} pending · {dirty_count} dirty · {scope})")

        lv = self.query_one("#queue-list", ListView)
        lv.clear()
        selected_idx = 0
        for idx, entry in enumerate(visible):
            if isinstance(entry, Proposal):
                lv.append(ProposalListItem(entry))
            else:
                lv.append(GitListItem(entry))
            if entry.id == self.selected_id:
                selected_idx = idx
        if visible:
            self.selected_id = visible[selected_idx].id
            lv.index = selected_idx
        self._render_selected()

    def _render_selected(self) -> None:
        meta = self.query_one("#proposal-meta", Static)
        diff_view = self.query_one("#diff-view", Static)
        entry = self._get_selected_entry()
        if entry is None:
            meta.update(Text("No Edit Proposals or git activity found. Waiting…", style="dim"))
            diff_view.update("")
            return

        scroll = self.query_one("#diff-scroll", VerticalScroll)
        width = max(scroll.size.width - 4, 80)

        if isinstance(entry, Proposal):
            icon, color = STATUS_STYLE.get(entry.status, ("?", "#c0caf5"))
            header_txt = Text()
            header_txt.append(f"{icon} {entry.status.upper()}  ", style=f"bold {color}")
            header_txt.append(f"{entry.repo}", style="bold #7aa2f7")
            header_txt.append(f" ({entry.harness} · {entry.tool_name})\n", style="#bb9af7")
            header_txt.append(entry.file_path, style="#c0caf5")
            if entry.reason:
                header_txt.append(f"  — {entry.reason}", style="#e0af68")
            meta.update(header_txt)
            diff_view.update(render_diff_ansi(entry, width=width))
            return

        icon, color = ("◆", "#e0af68") if entry.kind == "dirty" else ("⎇", "#7dcfff")
        kind_label = "UNCOMMITTED" if entry.kind == "dirty" else "COMMIT"
        header_txt = Text()
        header_txt.append(f"{icon} {kind_label}  ", style=f"bold {color}")
        header_txt.append(f"{entry.repo}", style="bold #7aa2f7")
        header_txt.append(f" ({entry.subtitle})\n", style="#7dcfff")
        detail = entry.rel_path if entry.kind == "dirty" else entry.title
        header_txt.append(detail, style="#c0caf5")
        meta.update(header_txt)

        if entry.kind == "commit":
            diff_str = self._commit_diff_cache.get(entry.id)
            if diff_str is None:
                diff_str = load_commit_diff(entry.repo_root, entry.commit_sha)
                self._commit_diff_cache[entry.id] = diff_str
        else:
            diff_str = entry.diff_text or ""
        diff_view.update(render_unified_diff_ansi(diff_str, width=width))

    def on_list_view_highlighted(self, event: ListView.Highlighted) -> None:
        if isinstance(event.item, (ProposalListItem, GitListItem)):
            self.selected_id = event.item.item_id
            self._render_selected()

    async def _send_daemon(self, msg: dict[str, Any]) -> None:
        if self._writer is None:
            return
        try:
            self._writer.write(encode_msg(msg))
            await self._writer.drain()
        except OSError:
            self._writer = None

    async def action_approve(self) -> None:
        prop = self._get_selected_proposal()
        if prop is None or prop.status != "pending":
            return
        await self._send_daemon({"type": "decide", "id": prop.id, "decision": "approved"})

    async def action_approve_all(self) -> None:
        repo_filter = self.current_repo if self.filter_current_repo else None
        await self._send_daemon({"type": "approve_all", "repo": repo_filter})

    def action_start_deny(self) -> None:
        prop = self._get_selected_proposal()
        if prop is None or prop.status != "pending":
            return
        self._denying_id = prop.id
        inp = self.query_one("#deny-input", Input)
        inp.value = ""
        inp.add_class("visible")
        inp.focus()

    def action_cancel_deny(self) -> None:
        self._denying_id = None
        inp = self.query_one("#deny-input", Input)
        inp.remove_class("visible")
        self.query_one("#queue-list", ListView).focus()

    async def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "deny-input" or self._denying_id is None:
            return
        pid = self._denying_id
        reason = event.value.strip()
        self.action_cancel_deny()
        await self._send_daemon(
            {"type": "decide", "id": pid, "decision": "denied", "reason": reason}
        )

    async def action_amend(self) -> None:
        prop = self._get_selected_proposal()
        if prop is None or prop.status != "pending":
            return
        suffix = Path(prop.file_path).suffix or ".txt"
        editor = os.environ.get("EDITOR") or shutil.which("nvim") or "vi"
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=suffix, prefix="diffgate-amend-", delete=False, encoding="utf-8"
        ) as tf:
            tf.write(prop.after)
            tmp_path = Path(tf.name)
        try:
            with self.suspend():
                subprocess.run([editor, str(tmp_path)], check=False)  # noqa: ASYNC221
            amended = tmp_path.read_text(encoding="utf-8", errors="replace")
        finally:
            tmp_path.unlink(missing_ok=True)
        await self._send_daemon(
            {
                "type": "decide",
                "id": prop.id,
                "decision": "amended",
                "amended_content": amended,
            }
        )

    def action_toggle_filter(self) -> None:
        self.filter_current_repo = not self.filter_current_repo
        self._refresh_ui()

    def action_cursor_down(self) -> None:
        self.query_one("#queue-list", ListView).action_cursor_down()

    def action_cursor_up(self) -> None:
        self.query_one("#queue-list", ListView).action_cursor_up()
