# Codex

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Native route · Codex 0.180.0

`roger acp appserver --strip-workspace-tools -- codex app-server` speaks ACPv2 to the
Client and the native stdio protocol to Codex. The local target needs neither
`codex-acp` nor a shell script to prepare the tool catalog:

```json
{
  "id": "codex",
  "harness_label": "Codex",
  "transport": "local",
  "acp_version": 2,
  "command": "roger",
  "args": ["acp", "appserver", "--strip-workspace-tools", "--", "codex", "app-server"]
}
```

The 26–27 December 2026 checks used separate builds of the Rust adapter and the
real CLI. A disposable ACP Client drove them. Where a loopback provider supplied
scripted Responses events, the observations concern what Roger and Codex sent
or executed, not what a model would choose. See the installed-route check
below for the separate Pi-ACP run.

## Which process runs a tool?

With the switch above, `workspace.rs` runs `codex debug models` once per connection
and writes two private catalogs. A failed command or empty model list stops
startup. Roger selects the catalog **after** paging through the Client's
`tools/list` replies. It supplies the path and feature settings in the thread's
`config` on start, resume and fork.

| Thread | What Codex sees |
| --- | --- |
| The Client lends functions over ACP | Direct declarations for the lent functions. Roger removes native shell, patch, image viewer, web search and code-mode access. On the tested Astra model the two question tools remained. |
| `mcpServers: []`, or a server lists no functions | Native workspace tools. A summary request can run beside a loan-bearing session without inheriting its restrictions. |
| Roger's private title request | Stripped catalog, no loans. |

Both catalogs set `multi_agent_version: "disabled"` and disable both multi-agent
flags. Flags alone left delegation and code-mode tools visible. The stripped
catalog alone still offered `exec_command`, `write_stdin` and `view_image`. The
combination removed them. In the provider requests, Astra put the declarations
in `input` under `additional_tools`; GPT-5.5 used `tools`. Explicit attempts to call
`exec_command` and `apply_patch` returned “unsupported call” on both models.

Only `thread/start` takes `dynamicTools`. Roger compares saved names on resume
and fork, ignoring list order and connection-local server IDs. A mismatched
resume returns `-32002`; a mismatched fork returns `-32602`. With matching
names, new, fork and unloaded resume each
produced one `mcp/message` request for `loan/sample_read`; the next model request
contained the Client's result. This is tool selection, not a sandbox. An empty
loan list restores native execution, and a host shell can start other programs.

## Prompts, skills and compaction

- **Steer or wait.** The Agent advertises `roger.sameTurnSteering: "messageId/1"`
  in session metadata. A prompt's `_meta["roger.sameTurnSteering"]` names the active
  primary receipt. Roger steers the active work and returns a new receipt without
  restarting the running state. A malformed marker gets `-32602`; a stale target
  gets `-32000`. With a lent tool held open, steering changed the first answer.
  The ordinary follow-up ran after the terminal state. The native trace showed
  two starts with one steering request between them.
- **Withdraw one request.** Ordinary prompts wait in a per-session FIFO through
  admission, active work and compaction. `$/cancel_request` names the held request
  ID, not the prompt receipt. The withdrawn request returned `-32800` without a
  native start. Roger can also retire pending reads and ignore their late replies.
  `session/cancel` and `session/close` reject the queued prompts. The stdio
  fixture tested the queue across manual compaction, not context exhaustion.
- **Invoke a skill.** With Client `session.commands.skill: {}`, the Agent offers
  `session.prompt.skill: {}` and lists enabled, unambiguous names from
  `skills/list` for the working directory in `availableCommands`. Put one
  `{"type":"skill","name":"…"}` at position 0. Roger resolves the path from
  that list and refreshes it on `skills/changed`. In the loopback check the
  provider received the body of the selected skill, and replay retained the
  skill block. A file link does not invoke a skill.
- **Validate before insertion.** `prompt.rs` accepts text, inline PNG, JPEG,
  WebP or GIF, resource links as URI text, embedded text and UTF-8 blobs of
  supported textual MIME types. A mixed skill, text, UTF-8 and PNG prompt
  reached the provider. An unsupported block rejects the whole prompt with
  `-32602`; the PDF test did not admit its text sibling. Audio, misplaced
  skills and malformed base64 are rejected.
- **Compact the donor.** Send a single text block containing `/compact`.
  Roger calls `thread/compact/start {threadId}` and maps the native
  `contextCompaction` item's start and end to `compaction_update` with one ID.
  Codex accepted an extra `instructions` field but omitted its witness from
  the provider request. Roger rejects guided or mixed-block invocations.
  Changing `config.compact_prompt` replaced the thread's template in a
  separate probe. Shortening the host transcript does not send this command.

## Options, accounts and errors

`session/options` can preview model and effort without loading a saved thread.
New, resume and fork validate the initial `configOptions` array before native
setup. Duplicate IDs returned `-32602`. Well-formed but unavailable choices
were ignored. Explicit setters reject unavailable choices.

| Selector | Native field and observed effect |
| --- | --- |
| `mode` | `approvalPolicy` on the thread. Under `untrusted`, a harmless print command requested approval. Under `on-request` the same command ran directly. This is separate from the sandbox. The old `config.approval_policy` spelling was rejected. |
| `speed` | `serviceTier`, from the selected model's `serviceTiers`. Selecting Fast (`priority`) produced `service_tier: "priority"` in the provider request. Selecting `default` cleared the override. This did not measure latency or billing. |

Roger waits for `thread/settings/update` before acknowledging a setter or
admitting queued work. A model without tiers clears the prior speed selection.
The loopback trace showed a mode change on resume and a speed selection on
fork. For a native count of 22 input tokens including 9 cached reads, Roger
reported 13 input and 9 cached reads separately. With 7 output tokens the
total stayed 29.

**Approvals.** The direct Agent translates command, file-change and permission
callbacks to `session/request_permission`. The subject's `toolCallId` is the native
`itemId`; separate callback IDs distinguish retries. Roger offers session approval
only when the callback permits it. A profile grant covers the requested
network and file-system permissions for the chosen scope. A live `allow_once`
became `accept`: the command exited with code 0 and its output reached the
provider. The peer test covered refusal,
out-of-order answers and withdrawal on `serverRequest/resolved`, cancellation
and completion. Local catalog opens can answer from Roger's tool policy before
the host sees the question. Native `item/tool/requestUserInput` is different:
Roger displays the question, returns empty answers and interrupts the work.

**Sign-in.** A Client offering `elicitation.url: {}` gets Agent auth methods
`chatgpt` and `chatgpt_device_code`. The nonempty `authMethods` list enables
`auth/login` and `auth/logout`. Without it, account status remains queryable.
Roger scopes `elicitation/create` to the login request and includes the device
code in the challenge. Opening the page is not success: Roger waits for the
matching `account/login/completed` and refreshes `account/read`. Browser
cancellation returned `-32800`, device decline returned `-32000`, and logout
reported `unauthenticated` through `auth/status_update`. Successful sign-in and
`elicitation/complete` were peer tests, not a person completing the challenge.

**Quota and providers.** `quota/status` reads `account/rateLimits/read`; sparse
`account/rateLimits/updated` events merge into the held snapshot. In a disposable
profile, `modelProvider/config/write` created and renamed a gateway, and
`modelProvider/default/set` routed a new thread to it. Both
`modelProvider/disable` and a `disabled` field were rejected. ACP groups
`providers/list`, `providers/set` and `providers/disable` under one capability.
Roger leaves it unadvertised: switching defaults does not disable a provider,
and full header replacement was not demonstrated.

**Failed work.** For a scripted HTTP 400, Codex put a JSON body in the
failure message. `items::plain` extracted its inner `error.message`. The Client
received “Probe refuses the sample.” in the final `state_update` with
`stopReason: "error"`, code `-32603` and the native reason. This check covered
a failure after admission, not an immediate RPC error.

## Stop one native process

`terminals.rs` tracks `commandExecution` launches with a confirmed `processId`.
A stdin write does not open another terminal. Roger links the tool row to an
opaque `terminalId`, streams `terminal_output_chunk`, and retains the handle
after foreground completion. Resume uses one `thread/backgroundTerminals/list`
snapshot. Live events drive subsequent updates without polling.

Two bounded commands remained active after their prompts ended.
`terminal/cancel` called `thread/backgroundTerminals/terminate` for the first
process. Its tool ended `failed`; the second process kept running.
`tool_call/cancel` on the second command ended its tool `cancelled`.
The replies were acceptance. Later `terminal_update` events carried
`exitStatus: {}` for the donor's sentinel `-1` and cleared the cancel grants.
Unknown and finished IDs returned `-32602`. This does not grant selective
control over arbitrary lent tools, non-process items or the host's shell jobs.

## Earlier checks and remaining work

- On 23 December, Pi-ACP `584b79c9c` used the [direct bridge](../src/appserver/mod.rs)
  in a scratch catalog. After compaction and restart the thread recalled a key
  and byte count. The saved namespace held 35 functions; the escaped MCP name
  reached the host once. Renames and a model/effort switch reached disk.
  Escape ended the foreground host shell and sleep within 0.118 s in one trial.
  A [later Pi check](https://github.com/JangKLabs/pi-acp/commit/ce2046aac804260ab7149837957d953ccdf09f46)
  showed reasoning boundaries 5,038 ms apart without a public summary.
  Check summary deltas or the completed item's `summary`, not the
  [rollout field](https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/core/src/session/turn_context.rs#L1061).
- The older `codex-acp` 2.16.1 / CLI 0.178.0 route stripped tools process-wide
  through a shell wrapper. Host-only compaction grew donor context from about
  93k to 96k tokens. Native compaction reduced a large tool result from 58,951
  to 43,851 tokens with recall; a large paste stayed intact. A lent tool timed
  out after 300 s. These numbers do not measure the Rust route. The 2.17.0
  wrapper returned `-32601` for standard status, archive and unarchive.
- The older wrapper showed calls, inputs and results for image generation,
  MCP resources and one account app. Its sleep and clock operations were not
  visible. In one opt-in delegation test a child ran 25 s after its parent
  stopped. With delegation disabled, Codex still launched `codex exec` through
  the host's shell. The catalog switch does not constrain that shell.
- A separate 23 December test of `roger acp open` used a script as the donor.
  At load average 24, `tests/acp_process.py` lost the first reply twice on
  `n1-next` (2e8a5a2) and four times on `n1-children` in 60 runs. One run
  reported a broken pipe. This did not isolate a Codex failure.
- **Next:** repeat a long Pi-ACP session on the combined adapter. Check
  [history cuts and archive](equivalence.md#codex), an approval while another
  command runs, real account access after login and logout, and context size
  after a large native compaction.

## Installed route · 26 December 2026

Pi-ACP `e76ff1329` opened `codex/gpt-5.6-luna` through Roger. Pi's `read`
returned a random marker. A second process recalled it after the file was
removed, with the same thread ID on both receipts and no second read. A
separate ACP Client matched the lent call by ID, checked status and saw the
saved title in both the archived and restored listings. Both test threads
were absent from the lists after deletion. The trace checker observed 13
methods with no findings. This was a short run.

[Pi-ACP coverage · R62](https://github.com/JangKLabs/pi-acp/commit/7ade9be2ad9be56bad4a267dae7ff3495570d9f4)
