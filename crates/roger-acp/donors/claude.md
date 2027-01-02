# Claude Code

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Native route · Claude Code 2.1.358

`roger acp streamjson -- claude` runs one persistent CLI child per open
session. Roger speaks ACPv2 to the Client and newline-delimited `stream-json`
to Claude over stdio. This Rust route replaces the Node adapter in the launch
recipe. Remove the old `setup_meta.when_lent` block: Roger selects the tools.

```json
{
  "id": "claude",
  "harness_label": "Claude",
  "transport": "local",
  "acp_version": 2,
  "command": "roger",
  "args": ["acp", "streamjson", "--", "claude"],
  "elicitation": "forward"
}
```

The 26 December 2026 checks used a disposable ACP Client and two Haiku
prompts across two runs on a real account. They exercised account status,
quota, options, a lent tool, usage, title, list, status, archive, restore,
replay, fork and deletion. The corrected trace used the fork cursor before
archiving. The ACP checker observed 16 methods with no findings. Separate checks used
the real 2.1.358 binary with a scripted Messages API. Neither run established
sustained Pi-ACP behavior on this route.

## Lending tools over stdio

The adapter starts Claude with `--input-format stream-json`,
`--output-format stream-json`, `--verbose`, `--permission-prompt-tool=stdio`,
`--include-partial-messages` and `--replay-user-messages`. It uses an empty
setting-source list and `--strict-mcp-config`.

For ACP-transport servers Roger includes the server names in
`initialize.sdkMcpServers` and adds `--tools Skill,CronCreate,CronList,CronDelete`.
Without those servers it omits the restriction. New loan-bearing sessions
showed only the selected built-ins alongside the loans. A session first opened
without loans could still show Bash, Edit and Write after resuming with loans.
Claude refused the attempted Bash call as disabled. Check execution as well
as the model's tool list.

`mcp_bridge.rs` handles the handshake and forwards `tools/list` and `tools/call`
from Claude's `mcp_message` control requests to the Client as ACP `mcp/message`.
The replies travel back on the same pipes. No HTTP listener or SDK process
is involved in this path. Three details matter on 2.1.358:

1. An inner MCP notification has no ID, but its outer `control_request` still
   waits for a response. Roger acknowledges it with an empty result inside
   `mcp_response`. Omitting the acknowledgement stalled initialization.
2. Claude echoes a `control_response` sent to it. Roger accepts a reply only
   if its `request_id` belongs to an outstanding request Roger sent.
3. `can_use_tool.tool_use_id` matched `tools/call.params._meta["claudecode/toolUseId"]`.
   Roger attaches the session and tool-call IDs to the reverse request. In the
   live check the loan and its tool row shared one `toolu_…` ID. A scripted
   catalog open also showed `roger/mcp` attribution.

Roger allows lent calls without a prompt except in plan mode. The scripted
checks covered permission allow and reject, and questions as forms. External
HTTP and stdio MCP servers use `--mcp-config`; those connections and MCP
elicitation were outside the live check.

## Prompts, settings and usage

**Admission.** Roger assigns a UUID and waits for `command_lifecycle` with
state `started` or a matching replayed user echo before issuing the prompt
receipt and `user_message`. A discarded or cancelled submission gets no
insertion receipt. Ordinary prompts wait in a per-session FIFO.
`roger.sameTurnSteering: "messageId/1"` lets a prompt name the active primary
receipt in `_meta["roger.sameTurnSteering"]` and join that work outside compaction.

**Stopping work.** `$/cancel_request` removes a held request by ID. For a
submission already sent but not admitted, Roger asks `cancel_async_message`
with its UUID and waits for the donor's disposition. Requests sharing an
idempotency key keep the prompt alive while a requester remains.
`session/cancel` clears held work and sends `interrupt` with `cancel_queued:true`.
For a tracked task, `tool_call/cancel` maps the tool ID to the native task ID
and calls `stop_task`. An unknown mapping returns `-32602`. This matters
because the native control can return `{}` for an unknown task. Later
[live checks](effects.md) covered withdrawal, foreground interruption and
independent background tasks. These controls are not a general terminal API.

**Settings.** Roger applies model, effort and permission mode after
`initialize`, once it knows the offered choices. It sends
`apply_flag_settings {effortLevel}` for effort. `set_max_thinking_tokens`
changes a token budget instead. A cold resume restored the model but reset
effort to the default. The scripted provider also exercised image, PDF and
text resources, API errors and manual `/compact` with a summary.

**Accounting.** `auth/status` reads the initialized account. `quota/status`
calls `get_usage` without a model prompt or inference tokens. An account query
can use a ready child or a detached one with `--no-session-persistence`.
Roger combines percentage readings from `get_usage` with fractions from
`rate_limit_event.rate_limit_info.unifiedWindows` and sends
`quota/status_update` when the snapshot changes. These subscription windows
are distinct from the prompt's token counts. The final `state_update.usage`
comes from the native result when counts are present. Subagent tool calls
appeared on the parent; child text and token counts were not reported.

## Saved conversations

The Rust store in `streamjson/store.rs` works on
`$CLAUDE_CONFIG_DIR/projects/<cwd-slug>/`. File operations start no Claude
process. Opening the resulting conversation for work is a separate step.

| ACP operation | What Roger does |
| --- | --- |
| `session/list`, `session/status` | Filter transcripts by working directory and archive state. Report live state for an open session and `saved` for an unloaded transcript. A missing saved ID fails before the first prompt. |
| `session/set_title` | Use `rename_session` on a ready child or update the saved title locally. |
| `session/archive`, `session/unarchive` | Stop the open session before archiving. Update `archived.json`; a later user prompt or queued command can make the session visible again. |
| `session/delete` | Remove the transcript, superseded copies and session directory; write deletion markers under `state/deleted-transcripts`. |
| `session/fork` | Copy the active chain to a distinct session, optionally at a cursor, repair parent links and copy subagent records. Roger then opens the child. Use the cursor before archiving invalidates it. |
| `session/rewind` | Record the cut in `rewind.json` and restart with `--resume-session-at`. A prompt cut drops that prompt and later entries. The first prompt lacks a rewind grant: the CLI refuses to reuse a saved ID for an empty session. |
| `session/resume` | With `replayFrom: {"type":"start"}`, `replay_updates` reconstructs the active chain and ends with `replay_complete`. Omit the field for silent resume. |

The initial replay stopped at the latest compaction and changed assistant
message IDs. In the follow-up store tests, the reader followed
`logicalParentUuid` across a `compact_boundary` with no parent. It emitted
`tool_call_update` and `compaction_update` directly and filtered local command
output. Assistant messages used the live message ID and block slot when
available; cursor cuts still used transcript entry UUIDs. Rewind was tested
with scripted replies. Recheck the revised replay across a live compaction.

`/clear`, `/reset` and `/new` return `-32602` because they would change the
underlying session ID. Open a distinct session with `session/new`.

## Earlier routes and remaining checks

- The Node wrapper `claude-acp` at `ae6f0a3` (SDK 0.3.357, CLI 2.1.357)
  wired 13 of 33 non-proxy ACPv2 methods. It kept loans in process but started
  a new CLI per prompt, listed only sessions from that adapter process and
  deferred a missing resume ID until the first prompt. Its live fork kept a
  child marker out of the parent. A separate wrapper check reduced context
  from 12,304 to 3,380 tokens. Cancellation during a Haiku stream settled
  in 0.01 s in one trial; the next prompt succeeded.
- The separate `claude-agent-acp` 0.118.1 Pi-ACP run used HTTP for 31 host
  calls in 13 prompts. Native compaction reduced context from 61,483 to
  17,138 tokens with recall. Version 0.119.2 handled 31 of 33 non-proxy
  methods, gating archive and restore behind a private interface. Its
  provider configuration and login support do not describe the Rust route.
- **Next:** repeat the cold resume after automatic compaction. Check
  quota refusal, external MCP elicitation and a
  selected task stop with a continuing sibling. The native adapter offers
  account status, not an ACP sign-in flow or provider configuration.

## Installed route · 26 December 2026

Pi-ACP `e76ff1329` opened `claude/haiku` through Roger, read a random marker
with Pi's `read`, then exited. After the file was removed, a new Pi process
recalled the marker without another tool call. Both work receipts named the
same Claude session. A separate ACP Client matched the lent call to its
`toolu_` ID, saved a title, checked status, archived and restored the session.
After deletion neither list contained the test sessions. The trace checker
observed 12 methods with no findings. This was a short run.

[Pi-ACP coverage · R63](https://github.com/JangKLabs/pi-acp/commit/f81a608f7dcb044a5904af6d6fdfb8d4dbb9d3f4)
