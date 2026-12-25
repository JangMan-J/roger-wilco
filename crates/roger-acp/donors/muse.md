---
test_host: "Pi-ACP 584b79c9c and 0392db22d"
companion: https://github.com/JangKLabs/pi-acp/commit/0392db22df1aa0213c2367d16c28d1791fbf0005
coverage: https://github.com/JangKLabs/pi-acp/blob/0392db22df1aa0213c2367d16c28d1791fbf0005/docs/acp-coverage.md#v2-messages
---

# Muse

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Native MSP · Muse Code 1.5.5 R11585.1

25 December 2026 UTC. [Roger 90dfa74df](https://github.com/JangMan-J/roger-wilco/commit/90dfa74df5658489ad2e8e9cf253540a985961c4) ran as a scratch release with `muse serve --provider meta --preset empty --trust-workspace`. The host used private workspaces, session files and target definitions. The [caller map](muse-msp-callers.md) separates registration, execution and output. The companion commit above links a callback to its later report when their IDs differ. Neither installation changed.

### What the live session retained

**Shown with inference.** Wonder used the host's `read` on a newly generated file and answered `INLET-4f74efb90`. After release and a process restart, the host resumed MSP session `01a2abe5-3382-7520-bdbf-87a7d5818596`. Wonder repeated the marker without a tool. On that same session:

- ACP `session/set_title` with `Harbor test 614` became `session/rename`. The reply, `session/nameChanged` and a subsequent fresh resume agreed on `harbor test 614`. The stored `name` and automatically generated `title` were different fields.
- `session/setModel` selected Ember 1.1, then `session/setReasoningEffort` selected `high`. Both change events arrived before the next prompt. Ember read a different file through the new registration and answered `COAST-d910f930b`. Each host received one `tools/call` for its own file.
- After a prompt containing 4,200 disposable numbers, the host requested compaction. Roger sent `session/compact`; the manual item's outcome was `compacted`. Its counts were 36,043 → 34,500. Host occupancy was 36,296 → 34,500. The next prompt returned both markers and brought occupancy to 37,005. These readings show an immediate reduction, not a lasting bound.
- A fresh host at `0392db22d` resumed that session and recalled both markers without tools. During a subsequent host command, RPC `abort` caused an interrupt for the active ID. The donor reported `cancelled`, the host reported `aborted`, and the observed `sleep 60` PID had disappeared at the first check, 51 ms after abort. This was whole-request cancellation, not selective task stop.

### Separate execution from observation

**Fixed in the companion host.** The first read had one MCP request but two host start/end pairs. The callback arrived with the provider ID before the report arrived with an item ID. The report carried `_meta.providerToolCallId` and a matching `roger/mcp.requestId`. The host now moves the verified link to the item ID only when registration, tool and request agree. It keeps the item ID available for cancellation.

On a fresh live read of `FJORD-c5d339f7da`, one local start/end pair and both observation updates shared one local ID. The answer arrived as 7 + 9 characters. Usage was 23,923 uncached input + 22,388 cache read + 209 output = 46,520 total. The 138 reasoning tokens were part of output. When the report arrives first, the host can still show provisional activity before linking it.

### Public summary and provider failure

**Shown with inference.** Spark 1.3 answered `731921 × 62903 − 8233 × 7471` with `45978517920`. Native `summary.0` yielded one 94-character public summary between matching `roger/thought` start and completion markers. The host emitted one thinking delta, closed the block and then emitted the answer. Usage reported 658 reasoning tokens. Wonder reported reasoning tokens without a reasoning item in the file test; counts alone do not open a thinking block.

A separate disposable target started Spark 1.2 with `-c 'reasoning_effort="max"'`. No later setter overrode the launch value. The prompt was admitted; the provider returned HTTP 400: `reasoning_effort 'max' is not supported for model 'muse-spark-1.2-contributor'`. MSP reported `failed` with `kind: "modelError"` and `retryable: false`. Roger returned `stopReason: "error"` and `-32603` with the native error, and the host displayed the message. This was not a local selector rejection or a quota test.

**Next:** compare an independently triggered name change with the stored ACP title, and test selective stop while a second task continues.

## Setup and fixture controls · 24 December 2026

These earlier checks used no inference.

### Select a model before the first prompt, then change it

**Shown without inference.** The test host had two locally supplied picker entries. Signed out, Muse returned `models: []` to `model/list`. With no initial model, the old bridge received `modelId: null` and the host had no selector. The [MSP bridge](../src/msp/mod.rs) now opts into the initial model option. [Roger](../src/open_model.rs) passed Wonder at setup and Muse returned `modelId: "muse-wonder-1.0"`.

The host sent `session/set_config_option` with these parameters:

```json
{"sessionId":"01a2abc8-e80f-7e82-8323-613d968a4b56","configId":"model","type":"id","value":"muse-ember-1.1"}
```

Roger sent `session/setModel` with `model: {"modelId":"muse-ember-1.1"}`. Muse emitted `session/modelChanged`. A different Muse process answered `session/read` with these fields:

```json
{"sessionId":"01a2abc8-e80f-7e82-8323-613d968a4b56","modelId":"muse-ember-1.1","turnCount":0}
```

In a separate native control, setting `reasoningEffort: "xhigh"`, leaving, and resuming with `history: "snapshot"` returned `state.reasoningEffort: {"reasoningEffort":"xhigh","source":"user"}`. The [selector fixtures](../../../tests/acp_msp_features.py) exercise different model catalogs, a missing tier and a switch back. Inline history alone does not supply that standing preference.

**Live comparison, 25 December.** The signed-in session returned six entries. The picker still used scratch entries. A separate two-prompt check selected Ember at low effort and then Wonder at high effort. The change events confirmed the settings, and the usage records confirmed the selected models. These events do not measure provider-side effort.

### Release a session and replace the host's tools

**Discovery with the echo provider.** The target was `muse`, local ACPv2, with `muse serve --provider echo --preset empty --trust-workspace` and no lending override. The host declared `{"type":"acp","name":"hostfixture","serverId":"host-1"}`. Muse started Roger's stdio relay. The host received `server/discover` and `tools/list`, and returned `marker_before`.

For ACP `session/close`, Roger sent `session/leave` with `stop:true`. Muse accepted the command and later sent `session/leaveCompleted`:

```json
{"sessionId":"01a2abc8-e60a-7563-bb81-d66dcb0608f8","commandId":"01a2abc8-f20c-776a-a055-5f1ffe02be89","outcome":"released"}
```

After both processes exited, a new host resumed that ID with `hostfixture` under `host-2`. Muse requested discovery and listing from `host-2`, whose reply offered `marker_after`. Neither listing invoked a tool.

The [synthetic peer](../../../tests/acp_msp_session.py) did invoke `stamp` through the real stdio relay. With `itemId: "task-42"` and `callId: "provider-7"`, the report kept `task-42` as the cancellation ID. Its `roger/mcp.requestId` matched the host's reverse request, and the result came back as `host-executed`.

The live file checks above used the same relay with different host registrations. They verified execution in addition to listing.

### Streaming, interruption and compaction

**Protocol fixtures only.** `cargo t --test acp_msp` drives the adapter with local peers. The [lifecycle trace](../../../tests/acp_msp_lifecycle.py) covers snapshot replay, cancellation before catalog delivery, completion during setup, permission withdrawal and release before a late catalog reply. The [feature trace](../../../tests/acp_msp_features.py) checks that only public summaries reach the host and that earlier work is not charged again. The [control trace](../../../tests/acp_msp_controls.py) sends a single text block containing `/compact` through `session/prompt`. The peer receives `session/compact`, not model input. A receipt is not completion: the manual outcome closes the request even when the item arrives before the command reply.

The live checks above cover successful manual compaction and a running host process. Early completion, release failure and deferred no-op remain fixture checks.
