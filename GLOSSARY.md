# diffgate

Pre-edit review gate that holds AI agent file changes before they touch disk so a human can inspect and decide on them in one terminal view.

## Language

**Harness**:
An AI coding agent runtime (such as Antigravity CLI or Claude Code) that proposes file edits through tool calls.
_Avoid_: agent, client, CLI, tool

**Edit Proposal** (*Proposal*):
A single intercepted file creation or modification held before touching disk, carrying its repository, Harness, target path, before/after content, and current state.
_Avoid_: patch, request, diff, change, job

**Decision**:
The outcome of reviewing a Proposal: `Approved` (apply as proposed), `Denied` (block, optionally with feedback for the Harness), `Amended` (apply the human's edited version instead), or `Expired` (timed out and blocked).
_Avoid_: verdict, status, action, resolution

**Queue**:
The shared, ordered collection of pending and recent Proposals across all active repositories on the machine.
_Avoid_: inbox, list, buffer, backlog

**Auto-Allow Rule**:
A path pattern that bypasses the Queue and immediately grants an `Approved` Decision without human review.
_Avoid_: ignore rule, whitelist, bypass, exclusion

**Daemon state**:
The liveness of the diffgate daemon as seen by a client querying its socket: `up` (replied with a valid status), `down` (no socket or nothing listening, so no Proposals can be pending), `unresponsive` (timed out or failed with an OS error), or `protocol_error` (answered with something that isn't a valid reply).
_Avoid_: health, connection status, liveness
