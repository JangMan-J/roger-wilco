# Antigravity (agy)

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

Use `agy server run` for Antigravity. [`agy acp`](#secondary-route-agy-acp-with-sidecar_rpc) remains an explicit alternative. Roger does not start it alongside Cascade or fall back to it.

`roger acp cascade --home-overlay --agent-name bridge -- agy server run` speaks ACPv2 to the Client and Connect-RPC to agy. Each connection gets a private `HOME` overlay with its own `daemon/`, `log/`, `plugins/` and `mcp_config.json`. Google sign-in and saved conversations stay linked to the real ones, so an archive, rewind or delete changes the user's history.

## How it is started

`agy server run` starts `LanguageServerService` and `product.v1.ConversationService` in the foreground, acquires `<HOME>/.gemini/antigravity-cli/daemon/cli-server.lock`, and writes `{pid, port, csrfToken}` atomically to `daemon/cli-server.json` (inspectable with `agy server status`). Roger watches `daemon/` for that file, loads the models from `GetCascadeModelConfigData` (`23` variants → `8` base models + `thought_level` `[low, medium, high, xhigh]`), and passes the `"bridge"` entry from `GetAgentScripts` as `StartCascadeRequest.agentScriptItem`. Tools lent by the Client go into `mcp_config.json`; `RefreshMcpServers` reloads them for later sessions.

### Target

Save this as `agy.json` and the [bridge agent](#staged-geminiconfigagentsbridgemd) below as `bridge.md`. Then fill in the staged content and add the result to `targets` in `targets.json`:

```sh
jq --rawfile bridge bridge.md '.hooks.overlay.staged_files[0].content = $bridge' agy.json
```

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

**Keep `--agent-name bridge`.** The bridge agent is what keeps agy's own workspace tools out of the session. If `GetAgentScripts` fails or does not list that name, setup returns `-32603` with `GetAgentScripts did not resolve configured agent "bridge"`, and Roger does not start a conversation with agy's default tools. A miss is not remembered: the next request looks again. The check is by name only. It does not read whether the file excludes the default tools, and without `--agent-name` there is no check.

**Keep the ID `agy`.** It selects agy's settings in [lend.rs](../src/lend.rs), including the 170 s limit on a lent call, which ends before agy's own 180 s deadline. Under another ID Roger does not lend the Client's tools unless the target's `env` sets `ROGER_ACP_LEND_STDIO` to `agy`.

### Staged `.gemini/config/agents/bridge.md`

`excludeDefaultComponents: true` strips default built-in tools and subagent delegation (`manage_task` remains a fundamental component in `core.addFundamentalComponents`, so `bridge.md` explicitly instructs the model not to treat `manage_task` or `list_resources`/`read_resource` as workspace execution tools). The file names the lending MCP server `pi` and lists its tools; change both to match the Client that lends them:

````markdown
---
name: bridge
description: Antigravity agent for coding and file management
mainAgent: true
subagent: false
excludeDefaultComponents: true
tools:
  - generate_image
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

## Live `roger acp cascade` (`agy server run`, `1.6.4`)

Verified on 25 December 2026 against signed-in `agy` 1.6.4 and Pi-ACP `584b79c9c` (`0` `tests/acp-coverage/v2/measure.py` issues across live ACPv2 traces):

- **Zero-inference catalog and options (`session/options`, `session/new`, `session/set_config_option`).** `roger acp list --stream --target agy` and `pi-acp --list-models agy` discovered `agy/gemini-4-neon`, `agy/gemini-4-carbon`, `agy/gemini-helium`, `agy/gemini-4-hydrogen`, `agy/claude-opus-5-5`, and `agy/claude-sonnet-5-5` (filtering `gemini-pro-orchestrator*`) from `GetCascadeModelConfigData`, projecting per-model `thought_level` (`[low, medium, high, xhigh]`) onto `plannerConfig.planModel`.
- **Lent Pi tools with built-in workspace tools stripped.** In live `pi-acp --provider ACPx --model agy/gemini-helium`, `GetAgentScripts` (`agentScriptItem: bridge`) exposed only `call_mcp_tool`, `list_resources`, `read_resource`, and `manage_task` (neither `read_file` nor `run_command`), executed Pi's lent `read` tool over `lend.rs` (with hook-linked `roger/toolCallId` stamping), and cold `pi-acp -c` resumed the same cascade across a fresh `agy server run` process and recalled the witness codeword without tools.
- **Full lifecycle, compaction, rewind, fork, archive, and dual-store delete.** Live `roger acp open agy/gemini-helium` verified `auth/status` + `auth/status_update` (`GetAuthStatus`), `quota/status` + `quota/status_update` (`RetrieveUserQuotaSummary`), `available_commands_update` + `/compact` (`compaction_update` `in_progress` → `completed` with summary), `session/fork` (`ForkConversation` at step cursor), `session/rewind` (`RevertToCascadeStep` with `conversationOnly: true` → `session_rewound`), `session/archive` / `session/unarchive` (`UpdateConversationAnnotations` `archived: true|false` + `session/list` `exclude|include|only` filtering and cursor validation), cold `session/resume` with `replayFrom` (`GetCascadeTrajectorySteps` → `replay_complete`), `session/status` (`open`, `saved`, `-32002`), and dual-store `session/delete` (`DeleteCascadeTrajectory` + `JetboxDeleteSummary`).
- **Same-turn steering and checkpoint-grounded compaction settlement (26 December 2026).** `roger acp cascade` advertises `capabilities.session._meta["roger.sameTurnSteering"] = "messageId/1"`, validates steered `session/prompt` insertions against the active primary receipt, waits for the steered `clientMessageId` echo before settling on stale quiet frames, and gates hook-only `context_summary` compaction starts on explicit `/compact` while closing `CORTEX_STEP_TYPE_CHECKPOINT` items across `completed`, `failed`, `cancelled`, and turn-end boundaries (`0` `measure.py` findings against live `agy server run`, companion Pi-ACP `e2d44e999`).

### Images and host skills · 26 December 2026

The host supplies its own skills on Cascade. Leaving donor skill and command menus out of the bridge is intentional. Neither skills nor images require a second `agy acp` process.

**Recognition.** Send a text instruction and an ACP image block in `session/prompt`. Roger sends the base64 bytes as `media[].inlineData` with `mimeType`. The older nested `imageData` shape was accepted but arrived empty. Through `roger acp open agy/gemini-4-neon`, Neon read eight random digits and their color from a PNG and called a lent host tool in the same response.

**Generation.** The bridge above explicitly adds `generate_image`. It does not restore the default tool set. Remove that two-line `tools` list to disable native generation without losing image input. The tool can spend image quota independently of text requests.

The first test used the same bridge in a private target copy, with delegation off by default in `open`. The native tool named `gemini-nano-banana-3` and returned a generated file. Roger sent the image as `tool_call_update.content[].content` on completion. The decoded 1024 × 1024 JPEG matched the generated file byte for byte. One attempt returned HTTP 503 for model capacity; the failed call had no image. This verifies the direct tool, not how the vendor runs it internally.

The installed build (`ae85179`) then ran all three checks together on the normal `agy` target. A bare ACPv2 host sent a new PNG and lent a marker tool. In one request Neon returned the exact digits, color and marker, plus a 381,302-byte JPEG matching the generated file. The host read the bytes from the tool update before the disposable session was deleted. A path in the text reply can expire with the private overlay; use the image block instead.

For file-backed output Roger reads only a regular file in the session's own `brain/<id>` directory on Unix, not arbitrary paths supplied by a tool. It recognizes JPEG, PNG and WebP signatures up to 8 MiB. Missing or unsupported images leave the raw tool result intact.

### Native questions and approvals

On 26 December 2026 a disposable ACPv2 host opened the same Neon model through the local Cascade target. The following additions were confined to private target copies. The normal bridge still lists only `generate_image` and keeps `excludeDefaultComponents: true`.

- **Approvals.** The test added `write_file` to the bridge and staged `{"toolPermission":"request-review","permissions":{"ask":["write_file(*)"]}}` in a private `settings.json` beside the [daemon directory](#how-it-is-started). Both writes reached `requires_action`. Roger answered the internal `session/request_permission` locally: `"permission_policy":"allow"` created a file containing `VERIFIED`; `"deny"` left no file. This setting controls requests for approval, not which tools the model can use. An exact-name `tool_policy` still needs a matching enforcement hook.
- **Questions.** Add `ask_question` alongside `generate_image`, set `"elicitation":"forward"`, and offer `capabilities.elicitation.form: {}`. Roger cancels the question and its invocation, waits for native work to stop, then sends the choices with their native IDs in a session-scoped `elicitation/create`. A selection starts a new prompt in that conversation. While the host is silent, Roger continues handling donor calls. A newer prompt, cancellation or close withdraws the outstanding request. Without form forwarding Roger shows the choices as text.
- **MCP URLs.** Offer `capabilities.elicitation.url: {}` and forwarding. On 1.6.4 an independent MCP request on the older protocol received an immediate donor cancellation. With MCP 2026-07-28, the server returned `input_required` inside `tools/call`. The donor retried with the selected action and the original `requestState`. Roger tracks an accepted URL until that call returns a successful result. Consent and a running step do not establish completion.

See the [effect checks](effects.md#antigravity-164-questions-urls-and-rewind) for the live traces and the controlled background case.

### Cancelling a single tool

On the native Cascade route, use `tool_call/cancel` only when the latest merged `tool_call_update` for that session and call advertises `capabilities.cancel: {}`. A queued ID is visible but has no offer. In agy 1.6.4, `CancelCascadeSteps` acknowledged a queued stop and still dispatched the tool. Roger now sends only the active step mapped to the advertised ID. It rejects unknown, unoffered and settled calls with `-32602`.

An empty reply acknowledges the request. Read the final status from the tool update: completion can beat cancellation. Roger sends `capabilities: null` to clear the offer, since omitting the field would leave it in place. See the [two-timer check](effects.md#antigravity-selective-tool-cancellation).

## Secondary route: `agy acp` with `sidecar_rpc`

The table compares what each route offered. An advertised difference is not a reason to run a second process.

| ACP feature | `agy acp`, 1.6.4 | `agy server run` through Roger |
| --- | --- | --- |
| Mode selector | `default`, `accept-edits`, `auto`, `plan` | Not offered |
| Prompt content | Advertises images, audio and embedded resources | Text with optional images; other blocks, including `resource_link`, return `-32602` |
| Commands | Listed `/plan`, `/learn`, `/usage` and installed skills beside `/compact` | Lists `/compact` only |
| `auth/login`, `auth/logout` | Offers Google, Gemini API key and agent platform; Roger forwards both calls | `-32601` |

The first three left-hand cells and the sign-in methods come from a live 25 December 2026 capture. They show what agy offered. Audio, embedded resources, the extra commands and sign-in were not exercised in it.

Give this target its own ID to keep both routes. If two local entries share the ID `agy`, Roger uses the v2 one. Under another ID, set `"env": {"ROGER_ACP_LEND_STDIO": "agy"}` or Roger does not lend the Client's tools.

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

### Results on this route

These grades belong to `agy acp --process-per-session` with `sidecar_rpc`, not to the main route.

Measured on `agy` 1.6.3 (13-prompt Carbon session on Pi-ACP `183f8884d` / Roger `59b24be`, release check on Pi-ACP `e3ab0dc19` / Roger `3cc50dd`) and `agy` 1.6.4 controls (25 December 2026):

- **Prompt, answer, thinking, model and effort — Pass (`Implemented`).** Thirteen prompts completed in one Gemini 4 Carbon session; overlapping prompts queued cleanly behind active work. One Carbon turn streamed 17 `agent_thought_chunk` frames. Native configuration accepted `gemini-4-carbon` and `thought_level` `high` → `low`.
- **Host tool calls and background jobs — Pass (`Implemented`).** Roger's private stdio MCP loan ([lend.rs](../src/lend.rs)) served 16 real Pi tool calls (8 `read`, 2 `edit`, 1 `write`, 5 `bash`), modifying code and running tests with zero native workspace tool leaks. A 150-second `bash` job moved to the background at 60 s and delivered its completion UUID once at 150 s.
- **Stop — Pass (`Implemented`).** Escape (`session/cancel`) ended an active foreground shell (`stop-start` written, `stop-finish` prevented, `stopReason: "cancelled"`), and the next prompt succeeded. Escape during a second `/compact` also cancelled compaction cleanly.
- **Compaction — Pass (`Implemented`, with `sidecar_rpc.compaction`).** Host-only compaction left donor context growing (57,374 → 57,680). With `sidecar_rpc.compaction` (`SendUserCascadeMessage` `/compact` + `StreamAgentStateUpdates`), donor `usage_update.used` dropped **8,742 → 3,067** tokens across matched answer boundaries and recalled `N1-SMOKE-ROWAN-592`. Lowering the auto-compaction threshold to 22,000 in a separate run also delivered automatic compaction progress and notice updates to Pi-ACP.
- **Session title — Pass (`Implemented`, note `session_files` overlay interaction).** Standard ACP `session/set_title` returns `-32601` on `agy acp`; `sidecar_rpc.title` calls `UpdateConversationAnnotations` (`mergeAnnotations: true`), emitting `session_info_update` and preserving unrelated `.pbtxt` fields (`last_user_view_time`, `marked_as_unread`). In the 13-prompt and smoke runs, `agy conversations list` retained the title after exit. On 1.6.4, staging `.gemini/antigravity-cli/annotations/{session_id}.pbtxt` under `hooks.overlay.session_files` materializes a private overlay `annotations/` directory on `session/new` that disappears on exit, whereas `session/resume` (or omitting that `session_files` entry) writes directly to `~/.gemini/antigravity-cli/annotations/{sid}.pbtxt`.
- **Quota — Pass (`Implemented` / `Accessible`).** `sidecar_rpc.quota` (`RetrieveUserQuotaSummary`) delivered both unsolicited `quota/status_update` and zero-inference `quota/status` across 4 real pools (`gemini-weekly`, `gemini-5h`, `3p-weekly`, `3p-5h`).
- **Model error — Gap (`Untested`).** No genuine model/provider failure occurred during the live sessions.
