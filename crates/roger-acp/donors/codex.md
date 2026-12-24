# Codex

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Direct app-server · Codex 0.180.0

**Accessible, short checks only.** On 23 December 2026, Pi-ACP `584b79c9c` ran the [Roger bridge](../src/appserver/mod.rs)
under the same `codex` ID in a scratch catalog. The installed route stayed on codex-acp 2.17.0.
[ACP messages and revisions](https://github.com/JangKLabs/pi-acp/blob/0214a5d206eaf488784a899c05208bafcf69c16c/docs/acp-coverage.md#v2-messages).

The launch script uses the model catalog and feature settings below. Pass Roger as its first argument and Codex as its
second. Replace the final `export` and `exec` with `exec "$acp" acp appserver --config "$CODEX_CONFIG" -- "$codex" app-server`.

- **Resume and tools.** After `/compact` and a restart, the same thread recalled the earlier key and byte count.
  Its saved `pi` namespace held 35 functions. Codex called `pi_mcp__context7__resolve_library_id`; the host received
  `mcp__context7__resolve_library_id` once and showed one row. Only `thread/start` takes `dynamicTools`. On resume Roger
  compares names, not listing order or connection-local server IDs. A mismatch gets `-32002` so the host can start fresh.
- **Name, model and effort.** The generated and manual names reached Codex's session index. After Roger waited for
  `thread/name/set` and returned `{title}`, Pi confirmed `/name` without warning. The same rollout recorded the switch
  from GPT-6.2 Sol low to GPT-6.1 Sol medium.
- **Stop.** Escape ended the host shell and its foreground sleep within 0.118 s in one check. On the resumed thread
  the sleep also disappeared and Codex recorded `turn_aborted`. This says nothing about background commands.
- **Reasoning activity.** A separate check with [Pi-ACP `ce2046aac`](https://github.com/JangKLabs/pi-acp/commit/ce2046aac804260ab7149837957d953ccdf09f46)
  resumed the same thread on GPT-6.2 Sol high. Codex sent `item/started` and `item/completed` for a reasoning item
  without a summary. Roger sent `agent_thought` with the item ID and `_meta["roger/thought"]` set to `started` and
  then `completed`. Pi showed `thinking` and then `thought for 5s` (5,038 ms between events). Only the answer was saved.

**Next:** check a public summary, an actual provider error and a measurable context reduction in a long session.
`turn/start.summary: "auto"` yielded no visible summary here. The [rollout field](https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/core/src/session/turn_context.rs#L1061)
is hardcoded to `none`; check `item/reasoning/summaryTextDelta` or a completed item's `summary` instead.
The short compaction preserved recall but did not shrink the context.

## Adapter route · codex-acp

The remaining checks used codex-acp 2.16.1 with Codex 0.178.0 on 23 December 2026 unless noted otherwise.

### How it is started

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

# Sub-agents are off. The catalog field decides it: the feature flags alone leave the tools on.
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

**Pass,** with sub-agents off, which is the default. `session/cancel`: the host's `bash` was gone 0.11 s after Escape, and codex sends
`notifications/cancelled` to the lent tool at once. That run still offered sub-agents and used none. A command the model starts in
the background, or through another host tool that holds a terminal, runs on, as with any model in the host.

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

**Off,** by the operator's default for every donor: they are too hard to observe. `multi_agent_version: "disabled"` in the catalog;
`multi_agent: false` alone leaves the tools on. With it, codex's own record of the tools it was offered lists none for delegating,
and asked to delegate it answered that it could not.

Turning them on is a setting the person makes (`multi_agent_version: "v1"`, `multi_agent: true`, `"subagents": true` on the target).
What was seen then, one session: the v2 tools encrypt the task, which is not readable at the child's first request, on the wire or in
memory. With v1 Roger received the call, the task, the child's tool calls and its end. Every child call to a lent tool was refused by
the installed host. A child did not stop with its parent: it ran 25 s more and started another tool call. v1 lacks v2's task names,
`list_agents`, `followup_task`, `send_message` and `interrupt_agent`. The work on stopping and naming children stays on `n1-children`,
not tried against codex.

**What happens instead,** when asked to delegate with them off: codex started another agent itself, `codex exec` through the host's
`bash`, and once a second harness through a terminal tool, whose command Escape did not end. The shell is not blocked.

## Limits

Codex cancels a call to a lent tool after **300 s** (`codex-mcp/src/rmcp_client.rs`; measured). The call fails with
`timed out awaiting tools/call after 300s`, codex is told, the work ends normally and the session goes on. The adapter sets no
`tool_timeout_sec`. The host's `bash` moves a command to the background after 60 s, so a long command does not reach the limit.

**Next:** a lent tool that does not move to the background and takes longer than 300 s still fails.

## Open faults in Roger

`roger acp open` sometimes dies before its first reply, on `n1-next` (2e8a5a2), 23 December 2026. In 60 runs of
`tests/acp_process.py` at load average 24, two failed this way on `n1-next` and four on `n1-children`; one printed
`open local/m: Internal error: "Broken pipe (os error 32)"`, and the host got an empty line and left with status 1. It is not a
donor's doing: the test's donor is a small script. Cause unknown.
