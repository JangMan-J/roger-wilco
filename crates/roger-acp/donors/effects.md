# Tool and interruption checks · 26–27 December 2026

A disposable ACPv2 host opened each installed route through `roger acp open`.
The first runs used Roger `f1f42a5` (runtime `ae85179`). The Codex app server
used a loopback Responses provider so the requested commands were repeatable.
The other five donors used their normal services. The checks below distinguish
a donor result from a reply to the host's request.

## Match a host tool to its visible row

Offer a marker tool through `mcpServers` with `type: "acp"`. Answer discovery
and listing. Save the session, server, request and tool-call IDs on
`mcp/message` → `tools/call`. Merge `tool_call_update` patches by session and
tool-call ID. Check the tool name and arguments, then compare
`_meta["roger/mcp"]` with the live request. The first patch can precede the
request ID. A replay is not a second request. Return a fresh marker in the
inner MCP result and check the visible result and terminal status.

- **Antigravity 1.6.4.** The lent marker and native image generator ran in the same prompt. Only the loan carried the host request identity. The generator returned JPEG bytes on its own completed row.
- **Codex 0.180.0.** Two reads, one after resume, had distinct request and tool-call IDs. Both completed rows and both subsequent model requests contained the marker. Replay retained the old result without reopening the loan.
- **Claude Code 2.1.358.** A successful read ended completed. After a cold resume with a newly offered tool, an MCP error reached the model verbatim and the matching row ended failed. Native Bash rows had their own command, result and status, not an MCP claim.
- **Grok Build 2.0.25.** The completed row matched the loan, including its argument object, and the model repeated the marker. A fresh process recalled it without a tool. Explicit replay restored the tool history, then emitted `replay_complete` and state before success.
- **Kimi 2.11.0.** The tool loader completed first. The actual read showed a server, name and arguments. Its reverse request lacked a tool-call ID, and its row lacked a request ID. Matching by order or name could misattribute simultaneous calls. An interrupted read reported MCP error -32800 and a failed tool row while the session ended cancelled.
- **Muse 1.5.5-R11585.1.** The cancellation run stopped before a tool started. It adds no loan evidence. See the [earlier host-tool checks](muse.md).

## Check progress and permission separately

**Progress.** Hold a call open. Echo its offered progress token in a Client
`mcp/message` notification with the original `serverId` and `requestId`,
`method: "notifications/progress"`, `progress: 1` and `total: 2` in `params`.
On three Antigravity calls the same step returned `rawOutput.progress: 1` and
`progressTotal: 2` with its original call ID. These were terminal patches;
they do not demonstrate intermediate rendering. The first checks found no progress
for Codex, Claude or Kimi. None offered the host a token on the checked calls.
A native stream-json capture showed that the donor had supplied
`_meta.progressToken: 2`, but the adapter removed it.

On 27 December a disposable ACPv2 host tested the changes in `e55ec84`
through `roger acp open` against the first two donors:

- **App server 0.180.0.** [Roger](../src/appserver/lent.rs) offered a token for
  the dynamic tool call. The host saw three progress updates on that call’s
  ACP row before releasing the result. The donor received the result, not
  the notifications. In two overlapping sessions, stopping one withdrew its
  loan before its failed row appeared. The other session finished normally.
- **Stream-json 2.1.358.** The [stream adapter](../src/streamjson/mcp_bridge.rs)
  preserved the donor’s token and routed progress back to the waiting process.
  The donor acknowledged four reports before the host returned the tool result.
  This check did not establish visible progress on the host.

After a restart, both sessions replayed the completed call and its result
without running the tool again. The pinned ACP checker reported no findings
on the five traces.

[The stdio relay test](../../../tests/acp_lend.py) exposed a routing error:
a notification for another server with a matching request ID reached the
donor. Roger now checks both IDs against the live loan. The controlled donor
received the valid notification, not the wrong-server or stale-request probes.
The [Cascade stream test](../../../tests/acp_cascade.py) sent a running step
with progress 1/3, 1/3 and 2/3. Roger formerly showed only the final payload.
It now emits both distinct readings and the message on the same tool row
before the final result. The [two-timer check](#antigravity-selective-tool-cancellation)
also demonstrated live intermediate 3/5 updates on the original IDs.

**Permission.** Run the same file-creating command twice with Codex approval
required. Roger answered locally. Allow produced a marker, output and exit 0.
Deny produced native `declined`, no process ID, no exit code and no file.
This proves enforcement without a prompt in the outer host. It does not
establish late-reply handling.

On Antigravity 1.6.4 both native `write_file` calls requested permission with
the [private approval settings](agy.md#native-questions-and-approvals).
The allowed file contained `VERIFIED`. The denied tool failed and the file
was absent. No outer host prompt was needed.

## Antigravity 1.6.4: questions, URLs and rewind

A disposable ACPv2 host opened Neon via the [local Cascade target](agy.md#target) on 26 December 2026.

- **Single and multiple choice.** With `ask_question` enabled, the native tool ended cancelled and the invocation stopped before Roger offered the form. Two status reads while the host withheld its answer confirmed no active work. Selecting ID `2` produced `Pear`; selecting `2` and `3` on another form produced `Pear, Plum`. The answers appeared as new user messages in the original sessions. Closing an unanswered session withdrew the form. A late answer left the session saved.
- **Background request.** The [controlled Cascade peer](../../../tests/acp_cascade.py) waited for the host to receive the form and then requested approval for another write. Roger denied the new call and the host saw the failed row before answering the form. This ordering came from the peer, not a live background task.
- **URL.** A local MCP 2026-07-28 stdio server returned `input_required` and a loopback URL. After consent the server received a second call with the original state and waited for a separate HTTP POST. The old adapter announced completion before the POST. With the fix, the host saw no completion until the server received `green` and returned the result. Roger then sent one `elicitation/complete` with the original ID. Declining produced no completion. The older standalone MCP `elicitation/create` received an immediate donor cancellation, not an ACP request.
- **Active rewind.** Save the first reply's `after` cursor. Hold a lent call during the second prompt and write a workspace receipt. The earlier adapter emitted the rewind before cancelled rows. Now the loan is withdrawn, the tool ends cancelled and the host sees `stopReason: "cancelled"` before `session_rewound` and success. Reusing the cursor returns `-32602`. Cold replay kept the first exchange and omitted the second. The receipt survived.

## Interrupt work and then continue

- **Antigravity and Kimi.** Park the loan and queue string ID `"404"` and number ID `404`. Withdrawing the string returned -32800 once. Repeating it left the number pending. `session/cancel` withdrew the number, stopped active work and left the session usable. Neither queued message appeared. A new prompt answered normally. In separate runs `session/close` withdrew the loan and left saved history. Both resumed with state for the original session. Kimi returned options without repeating the ID in the reply. The [two-timer check](#antigravity-selective-tool-cancellation) separately tested stopping one tool without stopping the prompt.
- **Codex.** Cancellation ended the provider stream and withdrew queued work. An independent command emitted another chunk after foreground work stopped. A separate active close stopped owned work before deletion. Replay restored the previous answer without the dropped input. After deletion both lists omitted the session and resume failed with -32002. In an earlier selective stop one command ended cancelled and its sibling exited 0; attempts against settled calls returned -32602.
- **Claude.** A queued request withdrawn by ID did not displace another. Session cancellation dropped a waiting prompt and stopped a foreground command while independent background output continued. Close stopped that command. Stopping one of two background commands separately left its sibling writing and rejected a repeat. Rewind stopped work and emitted `session_rewound` before success; recall omitted the cut prompt, its file remained and cursor reuse failed. Restarting for rewind also stopped older background work.
- **Grok.** Active close withdrew the parked reverse RPC and ended the foreground work cancelled. No terminal tool result arrived. The probe host omitted the final response to the withdrawn RPC. This run does not establish standalone session cancellation.
- **Muse.** After `session/cancel` the first admitted prompt stopped with reason `cancelled`. A later request was admitted despite a withdrawal, and close preceded its final state. That trace does not isolate the second cancellation. Both disposable sessions were closed or already detached; their private files were moved out of the store and a fresh workspace list was empty.

Claude marked an interrupted command as an error with an explicit correction
that the call was stopped while running, not refused. Roger now recognizes
that correction on live and replayed rows, keeping the raw output. Both
captured messages passed through the [installed adapter with a controlled
peer](../../../tests/acp_streamjson.py). An ordinary denial still ends failed.
The corrected build was not retested with paid inference.

## Read back changes

- **Claude:** after an invalid model was rejected, changing Haiku to Sonnet affected the next model call inside ongoing work and the following queued prompt. Usage identified the model. Low effort was reported, not independently measured.
- **Codex:** invalid effort left low effort and priority service effective. After resume, high effort and default service changed the provider payload to high with the service tier omitted.
- **Grok and Kimi:** Grok effort changed from high to medium and Kimi thinking from high to low. Both rejected invalid values and retained the selected value across a fresh process. Kimi emitted the replay delimiter and current state before success on an empty history. Neither readback measures model reasoning. Both offered a bound options read but not an unbound preview on the installed targets. Grok's installed target refused deletion; native cleanup and a fresh host index confirmed removal.
- **Accounts:** Claude returned unauthenticated with an empty profile and authenticated on the signed-in profile. Muse pushed the same two quota pools that the explicit read returned. Kimi advertised quota but reported -32603, no snapshot, before a session, after opening it and after cold resume. None of the six installed routes advertised provider management; all returned -32601 to `providers/list`. No provider writes were attempted.

The [pinned checker](../../../tests/acp-coverage/v2/README.md) observed 17
names and 18 forms with no findings in 16 positive traces. That sample excludes
deliberately unadvertised requests, late retries flagged by the checker and
the incomplete Grok close exchange. A clean trace is not an effect count.

## Antigravity: selective tool cancellation

On 26 December 2026 a disposable ACPv2 host opened Neon through the
installed Cascade target (1.6.4, Roger `e068d6c`). The host lent two
five-second timers, One and Two. Each reported 3/5 progress and returned a
random receipt if allowed to finish. Neon announced both IDs up front but
started the loans sequentially, even when asked to run them in parallel.

- **Before the fix.** On `f63c8c3`, Roger offered cancellation on queued Two. The request returned `{}`, but Two started 4.4 seconds later and both tools completed. The final rows still advertised cancellation.
- **Stop running One.** Roger accepted the request, withdrew only One's loan and reported One `cancelled`. Two started on its original ID, reported 3/5 while running and completed. Its receipt matched the row and the model's answer. The prompt ended with `end_turn`.
- **Wait for Two.** A deliberate request while Two was pending returned `-32602`. One continued and returned its receipt. Two then advertised cancellation on the same ID. Stopping it withdrew its loan and ended it `cancelled`. Retrying either settled ID or using an unknown ID returned `-32602`.
- **Race a result.** The host sent One's result and then requested cancellation, once immediately and once 7 ms later. Both times agy marked One `cancelled` but retained its receipt in `rawOutput`. Two completed normally. A cancelled status does not undo work the host already performed. The [controlled peer](../../../tests/acp_cascade.py) exercised the other outcome: `{}` followed by `completed` with the original result.

Across the four fixed runs the eight loans matched their session, server,
request, call, name and arguments. Each had one final patch with
`capabilities: null`. The pinned checker found no issues in the three
positive traces. It flagged the four deliberate requests without a current
offer in the separate rejection trace. The host deleted the test sessions.
These runs show a queued sibling surviving a stop, not two simultaneous loans.
