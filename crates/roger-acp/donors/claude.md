# Claude Code

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## How it is started

The configured `claude` target runs `claude-acp` (`ae6f0a3`, `@anthropic-ai/claude-agent-sdk` `0.3.357`, which spawns its bundled `claude` `2.1.357` over `--output-format stream-json --verbose --input-format stream-json`). `claude-acp` pins `permissionMode: "default"`, loads no user/project setting files (`settingSources: []`) so system prompt bytes stay stable across turns, serves `type: "acp"` lent Pi-ACP tools in-process without a local HTTP port, and narrows Claude's own remaining tool list via `setup_meta.when_lent` whenever the host lends tools:

```json
{
  "id": "claude",
  "harness_label": "Claude",
  "transport": "local",
  "command": "~/.local/share/donors/claude-acp-ae6f0a3/bin/claude-acp.js",
  "acp_version": 2,
  "setup_meta": {
    "namespace": "claudeCode",
    "when_lent": {
      "options": {
        "tools": [
          "Skill",
          "CronCreate",
          "CronList",
          "CronDelete"
        ]
      }
    }
  }
}
```

Two comparison routes are also present on this host:
1. `@agentclientprotocol/claude-agent-acp` (`0.118.1` in the 23 December 13-prompt Pi-ACP session; `0.119.2` on SDK `0.3.355` / `@agentclientprotocol/sdk` `2.15.0` in the 25 December comparison).
2. Direct `claude` `2.1.357` (`~/.local/share/claude/versions/2.1.357`) via `--output-format stream-json --verbose --input-format stream-json --permission-prompt-tool=stdio`.

## Primary route: `claude-acp` (`ae6f0a3` / `2d41197`)

Measured on signed-in Claude Max 5x across `2d41197` and `ae6f0a3` (`@anthropic-ai/claude-agent-sdk` `0.3.357`, `claude` `2.1.357`) through Roger:

- **Prompt, answer, thinking, usage and compaction — Working (`Accessible` / bridge-verified; matched long Pi-ACP run interrupted).** Prompts returned `messageId` receipts, streamed `agent_message_chunk` and summarized `agent_thought_chunk` blocks (`thinking: adaptive` with summarized display), emitted `usage_update {used, cost}` plus idle `usage` on 5/5 turns, and compacted live context **12,304 → 3,380** tokens through Roger.
- **In-process lent Pi tools and permissions — Working (`Accessible`).** `type: "acp"` lent tools executed in-process through Roger (`mcp/message` `request`) with no sidecar HTTP port. Direct permission trials confirmed allowing a write created the witness file while rejecting left it absent; under `roger acp open`, Roger answers `session/request_permission` locally from target policy.
- **Selector, stop, fork, resume and status — Working with known `ae6f0a3` limits (`Accessible` / `Inspectable`).**
  - `session/new` and `session/set_config_option` exposed 15 Claude models (defaulting to Opus 5.6) and `thought_level`.
  - Active `session/cancel` during a live streaming Haiku turn (265 updates in flight) settled `idle` (`stopReason: "cancelled"`, `background: []`) in **0.01 s** with zero trailing chunks, and the next prompt returned `POST-CANCEL-OK`.
  - Live Haiku `session/fork {sessionId, cwd}` created an isolated child that recalled the parent marker (`CLAUDE-M12E-...`) and stored `BRANCH-M12E-...` without polluting the re-resumed parent.
  - Cold `session/resume` recovered parent state and kept the initial system-prompt append until compaction, while omitting history replay and `replay_complete`. Unknown `session/resume` IDs are accepted lazily and fail on the first prompt (`idle/error`: `No conversation found with session ID`).
  - `session/list` lists only sessions opened in the current `claude-acp` process (ignoring `cwd` and `cursor`). Roger supplies local `session/status` (`open`, `saved`, `-32002`).
  - `claude-acp` `ae6f0a3` spawns a fresh CLI process per prompt, hides background child processes (`background: []`), and returns `-32601` to `auth/*`, `providers/*`, `quota/*`, `elicitation/*`, `session/{options,set_title,delete,rewind,archive,unarchive}`, `tool_call/cancel`, and `terminal/cancel`.

## Comparison routes: `claude-agent-acp` (`0.118.1` / `0.119.2`) and direct `stream-json` (`2.1.357`)

- **`claude-agent-acp` `0.118.1` in Pi-ACP (13-prompt Opus 5.5 session — `Implemented` on that route):** Passed prompt, answer, 31 host tool calls (over local bearer-authenticated HTTP), model (`claude-opus-5-5`), effort (`xhigh` → `max`), Escape stop (`0.12–0.21 s`), native `/compact` (**61,483 → 17,138** tokens with codeword recall across 3 follow-ups), `/name` (`session/set_title`), and 150-second background job completion (by 152 s), plus opt-in `CLAUDE_CODE_THINKING_DISPLAY=summarized` thought summaries.
- **`claude-agent-acp` `0.119.2` (25 December 2026):** Implements 31 of 33 non-proxy ACPv2 methods (all except standard `session/archive` and `session/unarchive`, which it gates behind JetBrains AIR `_session/archive`), keeps one persistent `claude` child per session, and supports `session/rewind` (now working across replay and silent resume through Roger `acp/work.rs`), cursor `session/fork`, `session/options` (`--no-session-persistence`), `session/status`, `session/set_title`, `session/delete`, `auth/status`, `quota/status`, and `providers/{list,set,disable}`. Defaults to `mode: "auto"` unless `session/new` passes `configOptions: [{"configId": "mode", "type": "id", "value": "default"}]`.
- **Direct `claude` `2.1.357` `stream-json` + SDK `0.3.357` file helpers (next Rust adapter seam):** Spawning `claude --output-format stream-json --verbose --input-format stream-json --permission-prompt-tool=stdio` (`84 ms` startup, `0.00 s` EOF exit) answered all 16 tested `control_request` subtypes live (`initialize`, `get_settings`, `get_status`, `get_usage`, `get_context_usage`, `background_tasks`, `stop_task`, `rename_session`, `export_conversation`, `rewind_conversation`, `mcp_status`, `mcp_set_servers`, `mcp_message`, `list_permission_rules`, `end_session`). Meanwhile, SDK `0.3.357`'s eight session-store helpers (`listSessions`, `getSessionInfo`, `getSessionMessages`, `renameSession`, `deleteSession`, `archiveSession`, `unarchiveSession`, `forkSession`) are pure local JSONL file operations under `$CLAUDE_CONFIG_DIR/projects/<cwd-slug>/` (`<13 ms`, zero `claude` spawn).
