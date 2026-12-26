# Antigravity (agy)

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

**Settled by the operator, 25 December 2026.** `agy` 1.6.4 runs as a native ACPv2 target via `roger acp cascade --home-overlay --agent-name bridge -- agy server run` (with `agy acp --process-per-session` + `sidecar_rpc` retained as an alternate v1-adaptive route; companion Pi-ACP coverage table commit [`b695d115b`](https://github.com/JangKLabs/pi-acp/commit/b695d115ba3dcf6fc3dda413c7ede0caefeaef01)). Each connection isolates `daemon/cli-server.json`, `log/`, `plugins/`, and `mcp_config.json` inside a `HOME` overlay that preserves cached Google sign-in and stored trajectories/summaries, denies built-in workspace tools through `GetAgentScripts` (`agentScriptItem: bridge`), lends Pi-ACP tools over stdio MCP (`lend.rs` + `RefreshMcpServers`), and speaks Connect-RPC directly over `daemon/cli-server.json`.

## How it is started (`agy server run` via `roger acp cascade`)

`agy server run` starts `LanguageServerService` and `product.v1.ConversationService` in the foreground, acquires `<HOME>/.gemini/antigravity-cli/daemon/cli-server.lock`, and writes `{pid, port, csrfToken}` atomically to `daemon/cli-server.json` (inspectable with `agy server status`). `roger acp cascade --home-overlay --agent-name bridge` watches `daemon/` via `inotify` (no fake `agy acp` bootstrap trajectory or `/proc/net/tcp` port scan), stages `pi` stdio MCP loans dynamically with `RefreshMcpServers`, loads `GetCascadeModelConfigData` (`23` variants → `8` base models + `thought_level` `[low, medium, high, xhigh]`), and passes the `"bridge"` entry from `GetAgentScripts` as `StartCascadeRequest.agentScriptItem`:

```json
{
  "id": "agy",
  "harness": "agy",
  "harness_label": "Antigravity",
  "acp_version": 2,
  "transport": "local",
  "command": "roger",
  "args": [
    "acp",
    "cascade",
    "--home-overlay",
    "--agent-name",
    "bridge",
    "--",
    "agy",
    "server",
    "run"
  ],
  "exclude_models": [
    "gemini-pro-orchestrator*"
  ],
  "hooks": {
    "transport": "command",
    "format": "named_event_groups",
    "overlay": {
      "env_key": "HOME",
      "base_dir": "~",
      "preserve_subdirs": [
        ".gemini",
        ".gemini/config"
      ],
      "config_rel_path": ".gemini/config/hooks.json",
      "staged_files": [
        {
          "rel_path": ".gemini/config/agents/bridge.md",
          "content": "<see bridge.md below>"
        }
      ],
      "session_files": [
        {
          "rel_path": ".gemini/antigravity-cli/annotations/{session_id}.pbtxt",
          "content": "title: \"ACPx Session\"\n"
        }
      ]
    },
    "reply_style": "inject_system_steps",
    "events": [
      { "wire_event": "SessionStart", "kind": "session_start", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "PreToolUse", "kind": "tool_before", "matcher": "*", "timeout_secs": 5 },
      { "wire_event": "PostToolUse", "kind": "tool_after", "matcher": "*", "timeout_secs": 5 },
      { "wire_event": "Stop", "kind": "work_complete", "matcher": null, "timeout_secs": 5 }
    ]
  }
}
```

### Alternate v1-adaptive route (`agy acp --process-per-session` + `sidecar_rpc`)

Stock `agy acp --worker` sets `singleSession: true` and exits when its session closes; `agy acp --process-per-session` spawns an isolated worker per session and accepts multiple sessions on one connection. When hooks are active on the v1 route, Roger appends `hook_args` (`--agent=bridge`, `--include-default-customizations=false`, `--gemini-dir={overlay}/.gemini`), disables built-in workspace tools when MCP tools are lent (`setup_meta`), and reaches each worker's loopback Connect-RPC `LanguageServerService` via `sidecar_rpc` (including dual-store `delete` with `summary_path: "/exa.language_server_pb.LanguageServerService/JetboxDeleteSummary"` and `auth_status`):

```json
{
  "id": "agy",
  "harness_label": "Antigravity",
  "acp_version": 1,
  "transport": "local",
  "command": "agy",
  "args": [
    "acp",
    "--process-per-session"
  ],
  "hook_args": [
    "--agent=bridge",
    "--include-default-customizations=false",
    "--gemini-dir={overlay}/.gemini"
  ],
  "exclude_models": [
    "gemini-pro-orchestrator*"
  ],
  "hooks": {
    "transport": "command",
    "format": "named_event_groups",
    "overlay": {
      "env_key": "HOME",
      "base_dir": "~",
      "preserve_subdirs": [
        ".gemini",
        ".gemini/config"
      ],
      "config_rel_path": ".gemini/config/hooks.json",
      "staged_files": [
        {
          "rel_path": ".gemini/config/agents/bridge.md",
          "content": "<see bridge.md below>"
        }
      ],
      "session_files": [
        {
          "rel_path": ".gemini/antigravity-cli/annotations/{session_id}.pbtxt",
          "content": "title: \"ACPx Session\"\n"
        }
      ]
    },
    "reply_style": "inject_system_steps",
    "events": [
      { "wire_event": "SessionStart", "kind": "session_start", "matcher": null, "timeout_secs": 5 },
      { "wire_event": "PreToolUse", "kind": "tool_before", "matcher": "*", "timeout_secs": 5 },
      { "wire_event": "PostToolUse", "kind": "tool_after", "matcher": "*", "timeout_secs": 5 },
      { "wire_event": "Stop", "kind": "work_complete", "matcher": null, "timeout_secs": 5 }
    ]
  },
  "setup_meta": {
    "namespace": "antigravity",
    "disable_builtin_tools_on_mcp_key": "disableBuiltInTools",
    "force_eager_mcp_tools_key": "forceAllToolsEager",
    "eager_mcp_servers_key": "eagerMcpServers",
    "additional_roots_key": "additionalRoots",
    "fork_point_key": "forkPoint",
    "system_prompt_append_key": "systemPrompt"
  },
  "sidecar_rpc": {
    "token_env": "ANTIGRAVITY_SERVER_CSRF_TOKEN",
    "token_header": "x-antigravity-csrf-token",
    "headers": {
      "Connect-Protocol-Version": "1"
    },
    "step_cancel": {
      "exclude_tools": ["ask_question"],
      "steps_path": "/exa.language_server_pb.LanguageServerService/GetCascadeTrajectorySteps",
      "cancel_path": "/exa.language_server_pb.LanguageServerService/CancelCascadeSteps",
      "session_field": "cascadeId",
      "steps_pointer": "/steps",
      "tool_id_pointer": "/metadata/toolCall/id",
      "indices_field": "stepIndices"
    },
    "quota": {
      "path": "/exa.language_server_pb.LanguageServerService/RetrieveUserQuotaSummary",
      "groups_pointer": "/response/groups",
      "group_label_pointer": "/displayName",
      "buckets_pointer": "/buckets",
      "id_pointer": "/bucketId",
      "label_pointer": "/displayName",
      "window_pointer": "/window",
      "remaining_fraction_pointer": "/remainingFraction",
      "reset_time_pointer": "/resetTime"
    },
    "title": {
      "path": "/exa.language_server_pb.LanguageServerService/UpdateConversationAnnotations",
      "session_field": "cascadeId",
      "annotations_field": "annotations",
      "title_field": "title",
      "merge_field": "mergeAnnotations"
    },
    "compaction": {
      "stream_path": "/exa.language_server_pb.LanguageServerService/StreamAgentStateUpdates",
      "send_path": "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage",
      "cancel_path": "/exa.language_server_pb.LanguageServerService/CancelCascadeInvocation",
      "metadata_path": "/exa.language_server_pb.LanguageServerService/GetConversationMetadata",
      "session_field": "cascadeId",
      "stream_session_field": "conversationId",
      "subscriber_field": "subscriberId",
      "session_file": "{session_id}.db",
      "send_body": {
        "items": [{ "item": { "slashCommand": { "info": { "name": "compact" } } } }],
        "blocking": false,
        "propagateError": true
      },
      "steps_count_pointer": "/numSteps",
      "hook": "context_summary",
      "checkpoint": "CORTEX_STEP_TYPE_CHECKPOINT",
      "done": "CORTEX_STEP_STATUS_DONE",
      "running": "CASCADE_RUN_STATUS_RUNNING",
      "canceling": "CASCADE_RUN_STATUS_CANCELING",
      "idle": "CASCADE_RUN_STATUS_IDLE",
      "frame": {
        "update": "/update",
        "hook": "/activeHook/hookName",
        "status": "/status",
        "error": "/mainTrajectoryUpdate/lastStepError/shortError",
        "steps": "/mainTrajectoryUpdate/stepsUpdate/steps",
        "indices": "/mainTrajectoryUpdate/stepsUpdate/indices",
        "after": "/contextWindowUsage/estimatedTokensUsed",
        "after_estimated": "/contextWindowUsage/estimatedAfterCompaction"
      },
      "step": {
        "type": "/type",
        "status": "/status",
        "summary": "/checkpoint/sessionSummary",
        "first": "/checkpoint/includedStepIndexStart",
        "last": "/checkpoint/includedStepIndexEnd",
        "input": "/metadata/modelUsage/inputTokens",
        "cached": "/metadata/modelUsage/cacheReadTokens",
        "output": "/metadata/modelUsage/responseOutputTokens"
      }
    },
    "delete": {
      "path": "/exa.language_server_pb.LanguageServerService/DeleteCascadeTrajectory",
      "summary_path": "/exa.language_server_pb.LanguageServerService/JetboxDeleteSummary",
      "session_field": "cascadeId"
    },
    "auth_status": {
      "path": "/exa.language_server_pb.LanguageServerService/GetAuthStatus",
      "state_pointer": "/authResult/hasValidAuth"
    }
  }
}
```

### Staged `.gemini/config/agents/bridge.md`

`excludeDefaultComponents: true` strips default built-in tools and subagent delegation (`manage_task` remains a fundamental component in `core.addFundamentalComponents`, so `bridge.md` explicitly instructs the model not to treat `manage_task` or `list_resources`/`read_resource` as workspace execution tools):

````markdown
---
name: bridge
description: Antigravity agent for coding and file management
mainAgent: true
subagent: false
excludeDefaultComponents: true
---

# System Prompt
<identity>
You are an Antigravity agent. You help the user write code and manage files.
</identity>

<tools>
Workspace tools are available through the MCP server `pi`. They can be lazy-loaded. Use `call_mcp_tool` directly with these case-sensitive fields and an object for Arguments:
{"ServerName":"pi","ToolName":"read","Arguments":{"path":"README.md"}}
{"ServerName":"pi","ToolName":"bash","Arguments":{"command":"pwd"}}
If a tool has a direct declaration such as `mcp_pi_read`, use that declaration with just its arguments. `list_resources` and `read_resource` access MCP resources, not tools. `manage_task` tracks work; it does not execute commands.

Tool names and arguments (optional fields marked ?):
- read(path, offset?, limit?): text or images; line numbers start at 1.
- bash(command, timeout?, background?): shell in the workspace; timeout in seconds.
- bash_jobs(action, job_id?): list jobs, or use status or cancel with a job ID.
- edit(path, edits): exact replacements using [{"oldText":"...","newText":"..."}]. Each match needs to be unique and non-overlapping.
- write(path, content): create or replace a file.
- ast_search(pattern, path?, lang?): find code by syntax.
- ast_rewrite(pattern, replacement, path, lang?, dryRun?): preview first; dryRun:false applies the rewrite.
- web_search(objective, search_queries): ranked sources and excerpts; give 1–3 short search phrases.
- web_fetch(urls, objective?, full_content?): read known URLs.
- web_check(state, questions): check claims about one public topic.
- web_answer(question, effort?): request a cited answer asynchronously.
- web_research(input, output_description?): request a background investigation.
- web_recall(query?, reference?, handle?): retrieve prior results or stored evidence.

The session controls which tools are enabled. For detailed arguments, use `read` on `~/.gemini/antigravity-cli/mcp/pi/<tool>.json`. Cached schemas do not grant access.
</tools>

<rules>
- Follow the user's request and applicable project instructions. Read referenced skill files with `read`.
- Use `bash` for ls, rg, fd, builds and tests. Inspect files with `read`, use `edit` for targeted changes and `write` for new files or complete rewrites.
- Check results before reporting success. A job ID means work started, not that it finished. If a call fails, report the specific failure rather than assuming all tools are missing.
- Answer directly and concisely. Show relevant file paths and verification results.
</rules>
````

## The ten (in Pi-ACP)

Measured on `agy` 1.6.3 (13-prompt Carbon session on Pi-ACP `183f8884d` / Roger `59b24be`, release check on Pi-ACP `e3ab0dc19` / Roger `3cc50dd`) and `agy` 1.6.4 controls (25 December 2026):

- **Prompt, answer, thinking, model and effort — Pass (`Implemented`).** Thirteen prompts completed in one Gemini 4 Carbon session; overlapping prompts queued cleanly behind active work. One Carbon turn streamed 17 `agent_thought_chunk` frames. Native configuration accepted `gemini-4-carbon` and `thought_level` `high` → `low`.
- **Host tool calls and background jobs — Pass (`Implemented`).** Roger's private stdio MCP loan ([lend.rs](../src/lend.rs)) served 16 real Pi tool calls (8 `read`, 2 `edit`, 1 `write`, 5 `bash`), modifying code and running tests with zero native workspace tool leaks. A 150-second `bash` job moved to the background at 60 s and delivered its completion UUID once at 150 s.
- **Stop — Pass (`Implemented`).** Escape (`session/cancel`) ended an active foreground shell (`stop-start` written, `stop-finish` prevented, `stopReason: "cancelled"`), and the next prompt succeeded. Escape during a second `/compact` also cancelled compaction cleanly.
- **Compaction — Pass (`Implemented`, with `sidecar_rpc.compaction`).** Host-only compaction left donor context growing (57,374 → 57,680). With `sidecar_rpc.compaction` (`SendUserCascadeMessage` `/compact` + `StreamAgentStateUpdates`), donor `usage_update.used` dropped **8,742 → 3,067** tokens across matched answer boundaries and recalled `N1-SMOKE-ROWAN-592`. Lowering the auto-compaction threshold to 22,000 in a separate run also delivered automatic compaction progress and notice updates to Pi-ACP.
- **Session title — Pass (`Implemented`, note `session_files` overlay interaction).** Standard ACP `session/set_title` returns `-32601` on `agy acp`; `sidecar_rpc.title` calls `UpdateConversationAnnotations` (`mergeAnnotations: true`), emitting `session_info_update` and preserving unrelated `.pbtxt` fields (`last_user_view_time`, `marked_as_unread`). In the 13-prompt and smoke runs, `agy conversations list` retained the title after exit. On 1.6.4, staging `.gemini/antigravity-cli/annotations/{session_id}.pbtxt` under `hooks.overlay.session_files` materializes a private overlay `annotations/` directory on `session/new` that disappears on exit, whereas `session/resume` (or omitting that `session_files` entry) writes directly to `~/.gemini/antigravity-cli/annotations/{sid}.pbtxt`.
- **Quota — Pass (`Implemented` / `Accessible`).** `sidecar_rpc.quota` (`RetrieveUserQuotaSummary`) delivered both unsolicited `quota/status_update` and zero-inference `quota/status` across 4 real pools (`gemini-weekly`, `gemini-5h`, `3p-weekly`, `3p-5h`).
- **Model error — Gap (`Untested`).** No genuine model/provider failure occurred during the live sessions.

## Live `roger acp cascade` (`agy server run`, `1.6.4`)

Verified on 25 December 2026 against signed-in `agy` 1.6.4 and Pi-ACP `584b79c9c` (`0` `tests/acp-coverage/v2/measure.py` issues across live ACPv2 traces):

- **Zero-inference catalog and options (`session/options`, `session/new`, `session/set_config_option`).** `roger acp list --stream --target agy` and `pi-acp --list-models agy` discovered `agy/gemini-4-neon`, `agy/gemini-4-carbon`, `agy/gemini-helium`, `agy/gemini-4-hydrogen`, `agy/claude-opus-5-5`, and `agy/claude-sonnet-5-5` (filtering `gemini-pro-orchestrator*`) from `GetCascadeModelConfigData`, projecting per-model `thought_level` (`[low, medium, high, xhigh]`) onto `plannerConfig.planModel`.
- **Lent Pi tools with built-in workspace tools stripped.** In live `pi-acp --provider ACPx --model agy/gemini-helium`, `GetAgentScripts` (`agentScriptItem: bridge`) exposed only `call_mcp_tool`, `list_resources`, `read_resource`, and `manage_task` (neither `read_file` nor `run_command`), executed Pi's lent `read` tool over `lend.rs` (with hook-linked `roger/toolCallId` stamping), and cold `pi-acp -c` resumed the same cascade across a fresh `agy server run` process and recalled the witness codeword without tools.
- **Full lifecycle, compaction, rewind, fork, archive, and dual-store delete.** Live `roger acp open agy/gemini-helium` verified `auth/status` + `auth/status_update` (`GetAuthStatus`), `quota/status` + `quota/status_update` (`RetrieveUserQuotaSummary`), `available_commands_update` + `/compact` (`compaction_update` `in_progress` → `completed` with summary), `session/fork` (`ForkConversation` at step cursor), `session/rewind` (`RevertToCascadeStep` with `conversationOnly: true` → `session_rewound`), `session/archive` / `session/unarchive` (`UpdateConversationAnnotations` `archived: true|false` + `session/list` `exclude|include|only` filtering and cursor validation), cold `session/resume` with `replayFrom` (`GetCascadeTrajectorySteps` → `replay_complete`), `session/status` (`open`, `saved`, `-32002`), and dual-store `session/delete` (`DeleteCascadeTrajectory` + `JetboxDeleteSummary`).
- **Same-turn steering and checkpoint-grounded compaction settlement (26 December 2026).** `roger acp cascade` advertises `capabilities.session._meta["pi.sameTurnSteering"] = "messageId/1"`, validates steered `session/prompt` insertions against the active primary receipt, waits for the steered `clientMessageId` echo before settling on stale quiet frames, and gates hook-only `context_summary` compaction starts on explicit `/compact` while closing `CORTEX_STEP_TYPE_CHECKPOINT` items across `completed`, `failed`, `cancelled`, and turn-end boundaries (`0` `measure.py` findings against live `agy server run`, companion Pi-ACP `e2d44e999`).
