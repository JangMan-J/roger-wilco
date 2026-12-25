# Grok Build

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## How it is started

Grok Build (`agent-host-2.0.25-linux-x86_64`, `2.0.25 d45bc0d81417`) speaks ACP v1 over `agent --no-leader stdio` plus `x.ai/*` vendor RPCs. Its built-in workspace and subagent tools are denied on the command line (`--no-subagents`, `--deny`, `--disallowed-tools`) so the model uses Pi-ACP's lent tools through Roger's private stdio MCP relay ([lend.rs](../src/lend.rs)). `hooks` stage `hooks/roger-acpx.json` in a `GROK_HOME` overlay rooted at `~/.grok`, `vendor_rpc` maps Grok's `_x.ai/*` methods onto ACPv2 operations, and `wire_events` unwraps `_x.ai/session_notification` while dropping non-ACP vendor broadcasts:

```json
{
  "id": "grok",
  "harness_label": "Grok",
  "acp_version": 1,
  "transport": "local",
  "command": "~/.local/share/donors/grok-2.0.25/home/.grok/downloads/agent-host-2.0.25-linux-x86_64",
  "args": [
    "--no-auto-update",
    "--no-subagents",
    "--deny", "Bash",
    "--deny", "Read",
    "--deny", "Edit",
    "--deny", "Grep",
    "--disallowed-tools",
    "run_terminal_cmd,read_file,hashline_read,search_replace,hashline_edit,write,grep,hashline_grep,list_dir,glob,StrReplace,Delete",
    "agent",
    "--no-leader",
    "stdio"
  ],
  "hook_args": [],
  "allow_models": [
    "grok-4.7",
    "grok-4.6",
    "grok-4.5"
  ],
  "env": {
    "GROK_PROMPT_SUGGESTIONS": "false"
  },
  "hooks": {
    "transport": "command",
    "format": "nested_hooks_map",
    "overlay": {
      "env_key": "GROK_HOME",
      "base_dir": "~/.grok",
      "preserve_subdirs": [],
      "config_rel_path": "hooks/roger-acpx.json"
    },
    "reply_style": "additional_context",
    "events": [
      { "wire_event": "SessionStart", "kind": "session_start", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "PreToolUse", "kind": "tool_before", "matcher": ".*", "timeout_secs": 5 },
      { "wire_event": "PostToolUse", "kind": "tool_after", "matcher": ".*", "timeout_secs": 5 },
      { "wire_event": "SubagentStart", "kind": "subagent_begin", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "SubagentStop", "kind": "subagent_finish", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "PreCompact", "kind": "compaction_begin", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "PostCompact", "kind": "compaction_finish", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "Notification", "kind": "notice", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "Stop", "kind": "work_complete", "matcher": null, "timeout_secs": 5 }
    ]
  },
  "vendor_rpc": {
    "rules": [
      {
        "method": "quota/status",
        "donor_method": "_x.ai/account/usage",
        "mapper": "quota"
      },
      {
        "method": "session/options",
        "donor_method": "_x.ai/models/list",
        "mapper": "options"
      },
      {
        "method": "session/set_title",
        "donor_method": "_x.ai/session/rename",
        "mapper": "title",
        "params": { "sessionId": "/sessionId", "title": "/title" }
      },
      {
        "method": "session/delete",
        "donor_method": "_x.ai/session/delete",
        "mapper": "delete"
      },
      {
        "method": "session/fork",
        "donor_method": "_x.ai/session/fork",
        "mapper": "fork",
        "params": {
          "sourceSessionId": "/sessionId",
          "sourceCwd": "/cwd",
          "newCwd": "/cwd"
        },
        "session_pointer": "/newSessionId",
        "load_after": true
      },
      {
        "method": "session/rewind",
        "donor_method": "_x.ai/rewind/execute",
        "mapper": "rewind",
        "params": {
          "sessionId": "/sessionId",
          "messageId": "/cursorId"
        }
      }
    ],
    "quota_status_method": "_x.ai/account/usage",
    "usage_method": "_x.ai/session/usage"
  },
  "wire_events": {
    "rules": [
      {
        "method": "_x.ai/session_notification",
        "action": "session_update",
        "session_pointer": "/sessionId",
        "update_pointer": "/update",
        "compaction": true
      },
      { "method": "_x.ai/models/update", "action": "drop" },
      { "method": "_x.ai/queue/changed", "action": "drop" },
      { "method": "_x.ai/settings/update", "action": "drop" },
      { "method": "_x.ai/sessions/changed", "action": "drop" },
      { "method": "_x.ai/announcements/update", "action": "drop" }
    ]
  }
}
```

(The live `~/.config/roger-acp/targets.json` carries `quota`, `fork`, and `rewind`; `options`, `title`, and `delete` were verified on 2.0.25 on 25 December 2026 in [vendor/rpc.rs](../src/vendor/rpc.rs) and [vendor/project.rs](../src/vendor/project.rs).)

## The ten (in Pi-ACP)

Measured across the 13-prompt Pi-ACP coding run on 2.0.21 (`grok-4.7`, Pi-ACP `548d35806` / Roger `2e8a5a2`) and signed-in 2.0.25 runs (`59b24be` / `8cb4c43` / `9ae16d2`):

- **Prompt, answer, thinking, model and effort — Pass (`Implemented`).** Repeated prompts streamed `agent_thought_chunk` and `agent_message_chunk` frames cleanly on both 2.0.21 and 2.0.25. `grok-4.7` accepted `thought_level` `high` → `xhigh`. Native `WebSearch` and `FetchURL` remained observable in Pi-ACP.
- **Stop and background jobs — Pass (`Implemented`).** Escape (`session/cancel`) terminated the active foreground Pi shell sleep and allowed the next prompt to complete. Three 150-second background jobs each delivered one exact completion answer via typed `notice` handoff.
- **Compaction — Pass (`Implemented`).** Sending native `/compact` shrank the matched recall prompt from **38,287 → 22,661** input tokens across three follow-up answers that all retained the codeword.
- **Host tool calls — Partial (`Accessible` in Pi-ACP, duplicate echo rows).** Pi's lent `read`, `bash`, `edit`, and `write` executed real workspace edits and commands through `lend.rs`, while 0 of 28 calls shared an ID with Grok's MCP echo update, producing a second display row in Pi-ACP.
- **Model error — Partial (`Accessible`).** A real provider refusal arrived on the wire as `-32602` (`message: "Invalid params"`) with the provider refusal text inside `data.message`.

## Saved sessions, options and quota on 2.0.25 (25 December 2026)

- **Options without a session (`Accessible`).** Unbound `session/options {cwd}` mapped to `_x.ai/models/list {}`, returning 60 models plus `grok-4.7` reasoning efforts (`low`, `medium`, `high`, `xhigh`) with zero sessions created (`session/list` stayed empty) and zero leaked `_x.ai/*` notifications.
- **Title, delete and fork (`Accessible`).** With `mapper: "title"`, `session/set_title` called `_x.ai/session/rename {sessionId, title}`, emitted `session_info_update` before `{"title": "Dos Durable"}`, persisted across process restart in `session/list` and `session/resume` (`_meta["x.ai/sessionDetail"].title`), worked on inactive sessions, and mapped unknown UUIDs to `-32002` with `data.sessionId`. With `mapper: "delete"`, `session/delete` called `_x.ai/session/delete`, purged Roger's saved index/receipts, removed the session from fresh `session/list`, and caused `session/resume` to fail (`FS_NOT_FOUND`). With `mapper: "fork"`, `session/fork` copied two live turns (`ALPINE730`, `BALTIC946`) into a child session that answered `COBALT819` independently while the parent retained only its two turns.
- **Quota (`Accessible`).** Unlike 2.0.21 (`0.0`), signed-in 2.0.25 `_x.ai/account/usage {}` returned live weekly `Premium` `planUsage` (`54.63%` → `54.67%`, `resetsAt: "2026-12-29T06:09:21Z"`), matching both explicit `quota/status` and post-turn `quota/status_update`.
- **Rewind and turn paging (`Inspectable` / native `Accessible`).** `session/load` with `_meta["x.ai/session/excludeTurns"]: true` returned backwards cursors that paged real turns via `_x.ai/session/turns/list`. Native `_x.ai/rewind/execute {sessionId, messageId, mode: "conversation_only", force: true}` removed the second turn, invalidated the old cursor, and left a disk file witness and forked child untouched; ACP `session/rewind` remains gated at `acp/work.rs` until `_x.ai/rewind/points` is projected as anchored `cursor_update` grants.
