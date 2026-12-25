# Kimi Code

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## How it is started

Kimi Code CLI (`kimi` `2.11.0`) speaks ACP v1 over `kimi acp`. Built-in workspace and subagent tools are disabled via `KIMI_CODE_TOOLS_DISABLED` so Kimi calls Pi-ACP's lent tools through Roger's private stdio MCP relay ([lend.rs](../src/lend.rs)). `hooks` stage a `toml_rules_array` `config.toml` inside a `KIMI_CODE_HOME` overlay rooted at `~/.kimi-code` (tracking `PreCompact`/`PostCompact` and tool lifecycle), `turn_outcome` reads `agents/main/wire.jsonl` for structured turn failures, and `diagnostic_rules` map `provider.rate_limit` and `provider.connection_error`:

```json
{
  "id": "kimi",
  "acp_version": 1,
  "transport": "local",
  "harness_label": "Kimi Code",
  "command": "~/.local/share/donors/kimi-2.11.0/kimi",
  "args": [
    "acp"
  ],
  "hook_args": [],
  "model_prefix": "kimi-code/",
  "env": {
    "KIMI_CODE_NO_AUTO_UPDATE": "1",
    "KIMI_CODE_TOOLS_DISABLED": "Bash,Read,Edit,Write,Grep,Glob,Agent,AgentSwarm",
    "KIMI_MCP_TOOL_TIMEOUT_MS": "86400000"
  },
  "turn_outcome": {
    "source": "session_log",
    "base_env": "KIMI_CODE_HOME",
    "fallback_dir": "~/.kimi-code",
    "path_glob": "sessions/*/{session_id}/agents/main/wire.jsonl",
    "match_pointer": "/type",
    "match_equals": "turn.ended",
    "filter_pointer": "/agentId",
    "filter_equals": "main",
    "outcome_pointer": "/reason",
    "failure_values": ["failed"],
    "error_code_pointer": "/error/code",
    "error_message_pointer": "/error/message",
    "retryable_pointer": "/error/retryable",
    "settle_timeout_ms": 2000
  },
  "diagnostic_rules": [
    {
      "code_equals": "provider.rate_limit",
      "class": "usage_limit",
      "quota_pool_id": "kimi-rate-limit",
      "quota_label": "Rate limit"
    },
    {
      "code_equals": "provider.connection_error",
      "class": "transport_error"
    }
  ],
  "hooks": {
    "transport": "command",
    "format": "toml_rules_array",
    "overlay": {
      "env_key": "KIMI_CODE_HOME",
      "base_dir": "~/.kimi-code",
      "preserve_subdirs": [],
      "config_rel_path": "config.toml"
    },
    "reply_style": "nested_additional_context",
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
  }
}
```

## The ten (in Pi-ACP)

Measured across the 13-prompt Pi-ACP coding run on 2.10.2 (`Pi-ACP 548d35806` / Roger `2e8a5a2`) and signed-in 2.11.0 sessions with hooks active (`Pi-ACP 5a5d3774d` / Roger `432565b` and `9ae16d2`):

- **Prompt, answer, thinking, model, effort and compaction — Pass (`Implemented` on 2.11.0 with hooks).** Without hooks, prompts typed during compaction failed with `turn.agent_busy`. With `PreCompact`/`PostCompact` hooks enabled on 2.11.0, `usage_update.used` fell **34,944 → 11,315** tokens (out of `1,048,576`) while three prompts submitted during compaction were held and answered in order with the recalled codeword. Thought chunks streamed before answers, 7 models listed cleanly (`kimi-for-coding`, `kimi-for-coding-highspeed`, `k3`, `k3-256k`, `k3.1-pro`, `k3.1-pro-highspeed`, `k3.2-flash`), and effort changes sent `thinking=max`. Native `WebSearch` and `FetchURL` remained observable in Pi-ACP.
- **Stop and background jobs — Pass (`Implemented`).** Escape (`session/cancel`) aborted an active foreground Pi shell command (`stop-finish` prevented), and three 150-second background jobs each delivered one exact completion answer by 165 s. Escape did not cancel an already-running Kimi background compaction.
- **Host tool calls — Partial (`Accessible` in Pi-ACP, duplicate echo rows).** With the 8 built-in tools disabled, Kimi executed real `read`, `bash`, `edit`, and `write` calls in Pi-ACP via `lend.rs` (for example `mcp__pi__edit` on `NOTES.md` and `mcp__pi__write` creating `separate-write.txt`), while donor tool updates still carried distinct tool-call IDs (`0/20` matched).
- **Model error — Gap (`Untested`).** `turn_outcome` and `diagnostic_rules` are wired for `wire.jsonl`, with no natural provider failure observed during the live Pi-ACP run.

## Saved sessions, terminal auth and KAP (`2.11.0`, 25 December 2026)

- **Negotiation and terminal auth (`Implemented` / `Accessible`).** `kimi acp` 2.11.0 returns v1 `authMethods` with `"type": "terminal"` and `"env": {}` (object). Roger normalizes `env` maps to ACPv2 `EnvVariable` arrays and withholds `type: "terminal"` methods unless the client offers `capabilities.auth.terminal` (`0` `measure.py` issues in both modes).
- **Delete, status, list, close, resume and fork (`Accessible`).** `session/delete` removes the session directory from `~/.kimi-code/sessions/`, appends `{"deleted": true}` to `session_index.jsonl`, purges Roger's `state_dir/sessions` and receipts (`delete_saved`), omits the session from `kimi acp` and Roger `session/list`, and refuses `session/resume` with `-32002` (`data.sessionId`). `listSessions` filters by `cwd` and ignores `cursor`. `session/close` immediately releases `SessionLockService` while the ACP connection remains open.
- **Title, archive and restore via local KAP (`Accessible` on native KAP, not yet wired in Roger).** Standard ACP `session/set_title`, `session/archive`, and `session/unarchive` return `-32601` on `kimi acp`. Launching ephemeral `kimi web --port 0 --no-open --json` after `session/close` allows `POST /api/v1/sessions/{id}/profile {"title": ...}` (read back via `GET /api/v1/sessions/{id}` and fresh `kimi acp session/list`), `POST /api/v1/sessions/{id}:archive {}` (hiding the session from `kimi acp session/list` while `session/resume` still works), and `POST /api/v1/sessions/{id}:restore {}` (restoring it to `session/list`). Note `kimi web` holds a writer lock on any session it mutates until `kimi web` exits.
