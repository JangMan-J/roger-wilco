---
build: Muse Code 1.5.5 R11585.1, x86-64 ELF EXEC
sha256: cd34211ca3e22a1847108c0ea2631a54f5e682b5c4ccda2312443685cde409af
test_host: Pi-ACP 584b79c9c (switch and compact), 0392db22d (read, summary, model error and resumed stop)
companion: https://github.com/JangKLabs/pi-acp/commit/0392db22df1aa0213c2367d16c28d1791fbf0005
msp_methods:
  prompt: turn/start
  admitted: turn/started
  attempt: turn/modelAttemptStarted
  stop: turn/interrupt
  terminal: turn/completed
---

# Muse Code 1.5.5: where to observe MSP

25 December 2026 UTC · [Roger 90dfa74df](https://github.com/JangMan-J/roger-wilco/commit/90dfa74df5658489ad2e8e9cf253540a985961c4) · [Live tests](https://github.com/JangMan-J/roger-wilco/blob/n1-muse/crates/roger-acp/donors/muse.md)

The command registry runs at startup. To count prompts, look for a new command ID and its receipt, **not** a registry hit or a handler entry. One Spark prompt entered the same handler three times. One host read entered the native MCP sender twice.

These are hexadecimal virtual addresses in the build above, not offsets or recovered Rust names. `caller @ instruction → callee` means the callee ran with a return address immediately after that instruction. A string reference identifies a branch, not a call. The six process samples below yielded 48 distinct call-site/destination pairs across ten tests. The two shared item paths occur under both answer and thinking.

## Incoming requests

Diego's direct caller search for `10d46110` returned nothing. The live caller was `11a1de50 @ 11a1df1a`, an indirect call through slot `+18`. REA showed the preceding `+28` call returning the object used by the second call. The other five controls share a different pair of call sites.

| Test | First call site → constructor | Second call site → handler | Independent check |
|---|---|---|---|
| Prompt | `11a1df03 → 10d45dd0` | `11a1df1a → 10d46110` | `command/turn_start.rs:281`; method literal `10d46812`. The command, receipt and user echo had the same ID. |
| Effort | `110d2569 → 10eecc00` | `10fabb4f → 10ef6580` | `session/setReasoningEffort` at `10ef661e`; `session/reasoningEffortChanged` reported `high` before the next prompt. |
| Model | `110d2569 → 10f98c60` | `10fabb4f → 10f9f310` | `session/setModel` at `10f9f39b`; `session/modelChanged` and the next `session/tokenUsage` both identified Ember. |
| Stop | `110d2569 → 110d2070` | `10fabb4f → 110d4960` | `command/turn_stop.rs:244`; receipt marker `110d6a94`. Native cancellation matched the active ID, the host reported `cancelled`, and the process disappeared. |
| Compaction | `110d2569 → 10f3f780` | `10fabb4f → 10f449a0` | `session/compact` at `10f44a3b`; `10f463d2 → 10f48e20` handles a reply. Count only the manual item's outcome. |
| Session name | `110d2569 → 10eecaa0` | `10fabb4f → 10ef5720` | `session/rename` at `10ef5a70`; `10ef5941 → 10efda70` and `10ef6138 → 10efce50`. The normalized name survived a new process. |

The shared callers are `110d2240 @ 110d2569` and `10faba70 @ 10fabb4f`. Their return PCs are `110d256c` and `10fabb52`. The prompt pair returns to `11a1df06` and `11a1df1d`. For each row, Diego found these matching Rust tables, in constructor/handler order, with the second table loaded at the listed instruction:

| Test | Table +28 | Table +18 | Load of second table |
|---|---|---|---|
| Prompt | `215ed798` | `215ed128` | `10d460d9` |
| Effort | `215f1a90` | `215f1328` | `10eecde8` |
| Model | `215f4d60` | `215f47c8` | `10f98e01` |
| Stop | `215f89b0` | `215f8260` | `110d220a` |
| Compaction | `215f3988` | `215f3140` | `10f3f8bd` |
| Session name | `215f19d0` | `215f1308` | `10eecbd6` |

**Registration, not execution.** `10613520 @ 10614e4e → 10d57cf0` and `@ 10615086 → 110e9040` set up prompt and stop. `108552b0 @ 10855849 → 10f4deb0` covers compact, model and effort. REA shows method strings and tables passed to `1251c380`; the string loads are at `10f4e0a1`, `10f4e1fb` and `10f4e438`. Registration of rename goes via `10f4deb0 @ 10f4e2f1 → 10efdc70`. For compact, the live constructor was the `+28` entry, not the plausible `+18` candidate `10f4a530`.

**Admission and persistence.** `10d46110 @ 10d46e12 → 10d054c0 @ 10d06351 → 10ed4a50` checks prompt parameters, including nonempty input. Release passed through `10355980 @ 103581f4 → 1004b620` (`session/leave/run.rs:598`); REA shows `session/leaveCompleted`. Resume reached `105ca900 @ 105d266f → 106224b0` (`session/resume/register/after_reply.rs:167`). Check the session ID and a new host registration, not just a successful reply.

## Outputs and work behind the commands

| Test | Live sites | What distinguishes the event |
|---|---|---|
| Tool call | `1c0afa20 @ 1c0afa9a → 1c0ac3c0 @ 1c0ae291 → 1c0c1070`; separately `1c111870 @ 1c1118dc → 1c083640 @ 1c08367d → 1c07b400` | `mcp.tool_call` at `1c0c1162`, `tools/call` at `1c07bc55`. No direct edge between these two paths was established. Match the host's registration and reverse request ID to the report; retain the task ID for cancellation. |
| Answer | `1265df90 @ 1265dfdb → 12666320`; calls at `1266656b → 12a2bdc0`, `12666559 → 12a28f60`, `12666427 → 12a28ad0` | `item/started`, `item/delta`, `item/completed` share these encoders. Join on `itemId` and require `agentMessage` and field `text`. A 7 + 9 character stream returned the 16-character file marker once. |
| Thinking | `128dcf70 @ 128dd046 → 12d39280 @ 12d393db → 12651920`; same delta writer as the answer | The Spark sample hit the `reasoning` branch at `12651ab3`, then `agentMessage` at `12651b6b`. One `summary.0` reached the host between matching start and completion IDs. `12666320 @ 12666511 → 12a29f40` means an attempt started; it does not establish thinking. |
| Model error | `8bf9730 @ 8bf9ab2 → 8c03810`; `8c03981 → 8ce9650`, `8c03e7c → 8ce8b60`. Output: `12666320 @ 126664db → 12a26ab0`; `12a26cdb → 12c8b950`, `12a26db8 → 12c72610 @ 12c7273e → 12a2adc0` | HTTP 400 on Spark 1.2 with `max`. The terminal carried `failed`, `kind: modelError`, `retryable: false`; ACP reported `-32603` and the host displayed an error. The provider and serializer paths ran in the same sample; no synchronous call between them is implied. |

**Effective settings.** `8cfcac0 @ 8cfcbbe → 8c50e10` builds provider requests. `8c5219b` loads `meta.reasoning.effort`; `8c521db → 8c4f740` maps the effort word. A hit does not reveal its value. Check the standing setting and the next usage record, keeping `modelId` distinct from `reportedModelId`. The latter can carry a contributor suffix.

**Compaction decision.** The live path was `16324a40 @ 16327c29 → 1970b730 @ 1970b77a → 1811a3d0 @ 1811ba20 → 1730ee70 @ 1730eee4 → 1730d790 @ 1730d9a6 → 1730e4b0`. The first destination carries `prepare_terminal.rs:39`. The plausible completion function `687f5e0` was not hit. The manual item's `itemId` matched the ACP `compactionId`, not the command ID. The item reported 36,043 → 34,500 tokens. Context occupancy independently reported 36,296 → 34,500, then 37,005 after the next answer.

## Evidence limits

Diego 0.7.1 supplied disassembly, references and table slots. REA 7.2.0 with a focused Ghidra project (base `200000`, address delta 0) produced 49 decompilations. Six failed on instruction decoding: `10d46110`, `10f449a0`, `110d2240`, `110d4960`, `12651920`, `1c111870`. Their entries above rely on disassembly and live observations, not pseudocode. Do not infer an output send from `12909730`'s shared string references or `12662700`'s method comparisons.

GDB 18.1 ran only disposable `muse serve` children. It checked the instruction bytes against the pinned binary and recorded monotonic time, PC and caller return PC, not arguments or model content. Table addresses come from static analysis; the live evidence is the call site and destination. The elapsed times are observations under instrumentation, not performance estimates. Re-resolve addresses on another build.
