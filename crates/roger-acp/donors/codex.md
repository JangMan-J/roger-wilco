# Codex

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

The donor is codex-acp, which runs the codex app-server. Everything below was seen on 23 December 2026 with codex-acp 2.16.1 and the
codex 0.178.0 it carries, unless it says otherwise. codex-acp 2.17.0 and codex 0.180.0 were out that day and not tried.

## How it is started

The host's tools are lent through ACP (`mcpServers` of type `acp`, `mcp/message`) and codex takes them without being told. Its own
copies are taken away before it starts, so the target's command is this script, not the adapter:

```json
{ "id": "codex", "harness_label": "Codex", "acp_version": 2, "transport": "local",
  "command": "/bin/sh", "args": ["host-tools.sh", "/path/to/codex-acp", "/path/to/the/codex/it/runs"] }
```

Give `host-tools.sh` as an absolute path.

```sh
#!/bin/sh
# Start codex-acp with codex's own copies of the host's tools taken away.
# usage: host-tools.sh CODEX_ACP CODEX      (CODEX: the binary that adapter runs)
# At every start the model list is read from codex itself, so a new model is never missing.
set -eu
acp=$1
codex=$2
catalog=${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/host-tools-models-$(id -u).json

# apply_patch has no switch: the catalog entry's apply_patch_tool_type is what offers it.
# direct + no search tool: the lent tools are declared as they are, not behind `exec` or `tool_search`.
# The removed names are tools whose calls never reach the client.
# jq -e fails on an empty list, so codex never starts with the tools still on.
"$codex" debug models | jq -ec '
  {models: [(.models // .)[]
    | .apply_patch_tool_type = null
    | .tool_mode = "direct"
    | .supports_search_tool = false
    | .multi_agent_version = "disabled"
    | .experimental_supported_tools = ((.experimental_supported_tools // [])
        - ["clock", "send_message_to_user_async", "send_user_message_async"])]}
  | select(.models | length > 0)' >"$catalog.$$"
mv "$catalog.$$" "$catalog"

# Sub-agents are off: codex encrypts the task it gives them. The catalog field decides; the
# feature flags alone leave the tools on.
CODEX_CONFIG=$(jq -nc --arg catalog "$catalog" '{
  model_catalog_json: $catalog,
  web_search: "disabled",
  features: {shell_tool: false, view_image: false, sleep_tool: false, goals: false,
             tool_suggest: false, model_catalog_lookup: false,
             multi_agent: false, multi_agent_v2: false}}')
export CODEX_CONFIG
exec "$acp"
```

Seen: a model taken out of a stale cache was back after a start, because `codex debug models` fetches again once its cache is 300 s
old. With an empty list the script stops and codex does not start. The operator's own `~/.codex` is used as it is.

**Next:** codex gets no shell and no patch tool even when a client lends none. codex-acp takes configuration only at its start, so
"only when the host lends" needs a way to set it per session.

## The ten

### Tool call

**Pass.** ACP: `tool_call_update`. With the script, codex is offered no shell, patch tool, code mode, web search or image viewer, and
calls the lent `read`, `bash`, `edit` and `write`. Each shows in the host with its output, and the commands are children of the host,
not of codex. Its instructions still name `exec_command` and `rg`; in code mode it spent three calls looking for them, in direct mode
none. No session with codex's own tools was run beside it, so nothing here says it works as well.

### Answer, thinking, prompt, model selected, session named

**Pass**, in the installed host over several long sessions. The streaming itself was not timed.

### Effort changed

**Pass.** `session/set_config_option`. Codex's own record of the request went from `max` to `medium`.

### Stopped by the person

**Pass.** `session/cancel`. The host's `bash` was gone 0.11 s after Escape, and codex sends `notifications/cancelled` to the lent tool
at once. A command the model starts in the background, or through another host tool that holds a terminal, runs on, as with any model
in the host.

### Compaction

**Fail, accessible.** The host's `/compact` shortens only the host's transcript: codex's context went from 93k to 96k tokens.

**Native:** `/compact` sent to codex as a prompt (`thread/compact/start`).

**Shown:** it answered with `compaction_update` `in_progress` then `completed`. With a large tool result in context: 58,951 tokens
before, 43,851 after, and an earlier codeword was still known. A large pasted message was kept whole (72,368 to 72,518).

**Next:** have the host's compaction reach the donor. Nothing in ACP tells Roger the host compacted.

### Error from the model

**Fail, accessible.** ACP: `state_update` with `stopReason: "error"`. Codex's `error.message` is the provider's whole JSON
body, and the host shows it as it comes. Seen with a provider set up to refuse.

**Next:** give the person the body's `error.message`.

## Tools that stay with the donor

A tool that only the donor has passes if Roger sees what it was called with, what it did and how it ended.

| Tool | Seen by the client | Now |
| --- | --- | --- |
| image generation | call, input, result, end | stays |
| MCP resources | call, input, result, end | stays |
| account apps (`codex_apps`) | call, input, result, end (one tried) | stays |
| a question to the person (`request_user_input_async`) | message text with title and options, answered by the next prompt | stays |
| `request_user_input` | never triggered | not known |
| sleep | nothing; the app-server's `sleep` item is dropped by the adapter | off |
| clock | nothing | off |
| goals | nothing; the adapter publishes them only to a JetBrains AIR client | off |
| message to the person (`send_message_to_user_async`) | the text only, no call | off |
| model listing, plugin suggestions | not tried | off |

### Sub-agents

**Fail, accessible.** ACP: subagents, `session_message`. Off, because what a sub-agent was told to do cannot be read.

**Shown:** with codex's v2 tools (`spawn_agent`, `send_message`, `followup_task`) the client gets the child, its tool calls and its
reply, and no task. The codex source marks the task and message arguments encrypted (`with_encrypted`, rust-v0.178.0,
`multi_agents_spec.rs`). It is not readable at the child's first request, which carries `encrypted_content`, nor on the wire to the
model, which is sent the same, nor in memory: codex is given ciphertext and passes it on.

**Tried, not a way in:** the adapter's private route for JetBrains AIR clients (ACP v1) sends `subagent_spawned` with a `task` field
documented to hold the prompt. With v2 tools it held `Delegated task for Reply`, a placeholder the adapter writes when codex gives
none (2.16.1; 2.17.0 not tried).

**Way in, tried:** the v1 tools encrypt nothing. With `.multi_agent_version = "v1"` in the catalog, `multi_agent: true` and
`"subagents": true` on the target, the client received `session_message` with the task word for word, then the child's tool calls and
its reply.

**Next:** the operator's choice to switch v1 on. v1 has no `followup_task` or `list_agents`; it has `send_input`, `resume_agent` and
`close_agent`, none of which were tried. Ask also whether codex keeps offering v1.

## Limits

Codex cancels a call to a lent tool after **300 s** (`codex-mcp/src/rmcp_client.rs`; measured). The call fails with
`timed out awaiting tools/call after 300s`, codex is told, the work ends normally and the session goes on. The adapter sets no
`tool_timeout_sec`. The host's `bash` moves a command to the background after 60 s, so a long command does not reach the limit.

**Next:** a lent tool that does not move to the background and takes longer than 300 s still fails.
