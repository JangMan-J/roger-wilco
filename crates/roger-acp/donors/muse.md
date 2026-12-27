---
test_host: "Pi-ACP 584b79c9c, 0392db22d and 1d15d677d"
companion: https://github.com/JangKLabs/pi-acp/commit/1d15d677d76f1d7163e6a8847cfe0f26c56bfdc4
coverage: https://github.com/JangKLabs/pi-acp/blob/1d15d677d76f1d7163e6a8847cfe0f26c56bfdc4/docs/acp-coverage.md#v2-messages
---

# Muse

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Native MSP · Muse Code 1.5.5 R11585.1

Use the [guarded MSP target](../../../README.md#connect-an-msp-host) for host tools. With `--client-hooks`, Roger waits for Muse to grant `experimentalApi` and acknowledge `hook/declare` before replying to ACP initialization. A refusal returns `-32603`; Roger does not retry without hooks. Keep the donor launch restrictions too: the hook only acts on events Muse sends for sessions with a tool loan.

Plain MSP and direct `muse acp` remain explicit alternatives. The older CLI negotiated ACPv1. That does not establish equivalent tool isolation or show that a saved session can move between routes.

25 December 2026 UTC. [Roger 90dfa74df](https://github.com/JangMan-J/roger-wilco/commit/90dfa74df5658489ad2e8e9cf253540a985961c4) ran as a scratch release with `muse serve --provider meta --preset empty --trust-workspace`. The host used private workspaces, session files and target definitions. The [caller map](muse-msp-callers.md) separates registration, execution and output. [Pi-ACP 0392db22d](https://github.com/JangKLabs/pi-acp/commit/0392db22df1aa0213c2367d16c28d1791fbf0005) links a callback to its later report when their IDs differ. Neither installation changed.

### Submission and replay · 25 December 2026 UTC

[Scratch Roger a200cca63](https://github.com/JangMan-J/roger-wilco/commit/a200cca63d6d260439cdf2b2fb1ec7e8bb5bb5d7) and [Pi-ACP 1d15d677d](https://github.com/JangKLabs/pi-acp/commit/1d15d677d76f1d7163e6a8847cfe0f26c56bfdc4) used the registered ACPv2 route with Wonder. The tests kept the installed targets and programs unchanged.

**Restart and retry.** Pi read a file once and returned `SOUND-ea63e11c0a`. A fresh Roger process resumed the session first with replay and then without it. Replay used the original receipt, `01a2ac57-0859-7139-950e-cc7b168fffe4`, for the user message. Retrying the same key after each resume returned that receipt with no new message. The native start count stayed at one.

The session appeared on the workspace list. Bad list and replay cursors returned `-32602`. Muse refused to rename the unloaded session (`-32024`); Roger did not reopen it. While loaded, `Lighthouse M7` became `lighthouse m7` in the reply, title update, next list and silent resume.

**Concurrent requests.** A separate ACP client sent four prompts with two keys before reading the replies. Two receipts, two starts and two completions arrived in order. The first answer was the name of a resource link, `LARK-2dfe1a30`. The next answer was `LARK-2dfe1a30 OAR-09587a6e`. The adapter passed a text reference without opening the URI. A separate fixture checks that the link’s private `_meta` stays out of model input. Replay uses the text retained by Muse, not the original ACP block types.

**Recovery limits.** [Receipt records](../src/msp/receipts.rs) associate key digests with native command IDs. A native rejection frees the key. If the connection was lost before acknowledgment, a matching active request, last request or retained user message can confirm insertion. Missing evidence does not prove absence: Roger refuses to repeat an uncertain submission. Explicitly ephemeral hosts use memory only.

**Fixture checks.** The [lifecycle trace](../../../tests/acp_msp_lifecycle.py) confirms a lost acknowledgment in a second process and recovers the same receipt in a third process without history. It also covers release overtaking admission, cancellation during a silent rebind, an item arriving both live and in the replay snapshot, and a live rename arriving before replay. Requested but unavailable history fails; a genuine empty array yields one delimiter. Snapshot plans, public summaries and compactions depend on the history Muse retains.

### Steering and questions · 25 December 2026 UTC

**Steering during a tool call.** The catalog route had stripped the steering capability. After restoring it, a live instruction reached Muse, but Pi treated the next tool result as a fresh empty prompt. Pi now excludes confirmed insertions when deciding whether to start a new request. It keeps the steering handler across tool calls. In the final run Wonder read a file, then ran `sleep 5` through Pi. During the second call, Pi asked for a new marker instead of `READY`. Muse returned `SOUND-f8643a2bef`. The trace contained one primary start, one steer targeting its receipt, two distinct receipts, one completion and one release.

**Question and answer.** The empty preset rejected `request_user_input` as an unknown tool. With `--preset native-basic --disable-write --disable-shell`, Muse asked “Which tree?” Roger acknowledged the request, sent `userInput/interrupt` and waited for the cancelled native work to end. ACP reported `end_turn` before `elicitation/create`. Pi RPC selected Juniper and submitted the form. Roger sent “You asked: Which tree? My answer: Juniper” as a new ordinary prompt. Muse answered “Juniper” and Pi recorded it as `acp.background-answer`. This demonstrated RPC selection and answer text, not a second interactive foreground lifecycle. The [form fixture](../../../tests/acp_msp_features.py) also covers dismissal, invalid answers and withdrawal on close.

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

## Deepened ACPv2 controls and tool isolation (26 December 2026)

Verified on 26 December 2026 against signed-in Muse Code 1.5.5 R11585.1 (`muse-bin-1.5.5-R11585.1`) and Pi-ACP `e2d44e999` (`0` `tests/acp-coverage/v2/measure.py` findings across live ACPv2 traces):

- **Tool isolation via `--client-hooks` (`hook/declare` `preToolUse`).** Passing `roger acp msp --client-hooks` sets `MUSE_EXPERIMENTAL_MSP_CLIENT_HOOKS=1` on the spawned `muse serve` child and registers a `preToolUse` hook (`pluginId: "roger-acp"`, `hookId: "mcp-loan-guard"`). On sessions with lent MCP servers (`has_mcp`, preserved across warm `session/resume`), overlapping built-in workspace tools (`read_file`, `search`, `write_file`, `edit_file`, `shell`, `bash`, `web_search`, `web_fetch`, memory/cron/goal/subagent tools) receive `{"answer":"deny"}` while lent `mcp__*` tools and donor-only observable tools (`request_user_input`, `read_skill`, `write_todos`) receive `{"answer":"continue"}`. Sessions opened with `mcpServers: []` (such as ephemeral summary sessions) keep built-in tools unaffected without triggering `configError: unknown tool mcp__pi__*`. In live `pi-acp` verification (`01a2b4a1-5d0b-7d71-835a-7e1a58bdd939`), Turn 1 (`muse serve` PID `2661695`) ran `roger-acp/mcp-loan-guard` and executed Pi's lent `mcp__pi__read`, and cold-process Turn 2 (`muse serve` PID `2665493`) resumed the session and recalled the witness codeword with 0 tool calls.
- **Device-code `auth/login`, `auth/logout`, and `not_required` status.** When `experimentalApi` and client `elicitation.url` are negotiated, `initialize` advertises `authMethods: [{"type":"agent","methodId":"device_code",...}]`. `auth/login` calls `account/loginStart {type:"deviceCode"}` against `auth.meta.com`, sends a request-scoped URL `elicitation/create`, translates `account/loginCompleted` (`granted` → `elicitation/complete` or `$/cancel_request` withdrawal if completion arrives before client acceptance; `cancelled`/`failed` → rejection), cancels via `account/loginCancel` (`-32800`), and `auth/logout` calls `account/logout`. When `account/read` reports `state: "loggedOut"` with `credentialRequired: false` (such as `--provider echo`), `auth/status` reports `{"state":"not_required"}`.
- **Approval mode selector (`mode`) and live permissions.** `session/options`, `session/{new,resume,fork}`, and `session/set_config_option` expose `configId: "mode"` (`onRequest`, `promptUnmatched`, `denyUnmatched`, `allowAll`), lowered to `approvalMode` on `session/start` and `session/setApprovalMode` (`session/approvalModeChanged` → `config_option_update`). Direct `approval/request` maps `decision:"abort", scope:"once"` to `reject_once`, joins `subject.toolCall.toolCallId` to `itemId` (fallback `taskId`), and withdraws unanswered prompts via `$/cancel_request` on `approval/resolved`. Live `write_file` against `.git/hooks/witness` under `promptUnmatched` delivered `session/request_permission` and blocked the write on `reject_once`.
- **Setup parity, rich inputs, skills, guided `/compact`, and `$/cancel_request`.** `session/new`, `session/resume` (omitting `workspaceRoot`/`workspaceRoots` on already-loaded warm sessions), and `session/fork` (attaching sticky `workspaceRoots` until the child's first `turn/start` is accepted) share `mcpServers`, `systemPrompt` (`append` → `config.developerPrompt`; `override` rejected `-32602`), validated initial `configOptions` (malformed entries rejected `-32602`; unoffered values ignored; initial options applied before replay), `skill/list` + `skill/changed` → `availableCommands` / `available_commands_update`, position-0 `skill` prompt blocks (`-32032` → `-32602`), `resource` blocks (UTF-8 text and `application/pdf` `document`), 8x8 PNG `image` blocks, guided `/compact <instructions>` (`input` advertised under `experimentalApi`, completing `in_progress` → `completed` live), cross-idle background compaction `item/delta` routing without clearing `last_answer` fork cursors, `_msp/recap/request` (`recap/request` / `recap/cancel`), and `$/cancel_request` withdrawal for queued prompts, read-only queries, quota waiters, recaps, and login.
- **Verified donor boundaries in 1.5.5 R11585.1.** Recovering the complete 146-variant incoming MSP dispatch enum (`0x00..0x91`) from `muse-bin-1.5.5-R11585.1` confirmed no hidden `session/delete`, `session/archive`, or `session/unarchive` RPCs exist (`session-index.db` also enforces `rewind_catalog_heads_delete_forbidden` SQLite triggers), `session/rewind` rejects `childSessionId == sessionId` (`-32602`), `session/userShell` is unimplemented (`-32601` / `-32030`), and `modelEndpointTransportOverride` is ignored on wire (`providers/*` unadvertised).
