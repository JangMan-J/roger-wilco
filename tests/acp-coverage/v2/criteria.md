# How to check an ACPv2 capability

Start with the [quick reference](#evidence-by-method) or pick a test:
[stopping work](#what-are-you-stopping) · [tools and questions](#tools-and-questions) · [live sessions](#starting-and-using-a-session) · [saved sessions](#finding-and-changing-saved-conversations) · [accounts and limits](#accounts-and-limits) · [providers](#provider-settings) · [proxies](#proxy-chains).

**Judge one effect on one route.** Ask what the person wanted to happen. Did Roger carry the right request or update? What did the vendor program (the donor) actually do? A short test through a small ACP host counts. A particular UI, a long session and a matching vendor method name are not prerequisites. A controlled peer can test Roger’s handling of a race, but cannot establish what a live donor did.

- **Implemented:** the route demonstrated the effect. Name the case that worked. Record variants still to check separately.
- **Accessible:** the donor did the job, but the ACP effect is not yet established.
- **Inspectable:** there is a lead, such as a native method, a controlled peer or a blocked attempt. **Untested:** there is no evidence yet.
- Only implemented counts as a pass. For an open check, say what was missing: a feature offer, a valid setup, an observable result, or working behavior. An unsupported optional feature is a gap in coverage, not by itself a protocol violation. Report a specific broken requirement even when a different case passed.

**Read the words before ruling something out.** MUST is required when its conditions apply. SHOULD is a recommendation. MAY gives a choice. Examples below are ways to obtain evidence, not extra ACP requirements. A response proves only what that method promises. A notification has no response of its own. A missing button does not disprove a method; use the [trace checker](README.md) with a host that can send the right form.

The [pinned schema](https://github.com/agentclientprotocol/agent-client-protocol/blob/4c9d154b65e8b47947892e825d7b4e1c8ffaad1b/schema/v2/schema.unstable.json) and Rust SDK 5.10.0 define the wire checks. The short quotations cite the local draft in `~/wikis/acp/protocol/v2/draft/`, revision `a354936e`, fetched 23 December 2026. Line ranges refer to that copy. If the wiki changes, find the quoted words and check the revision before reporting a difference.

## How to make a timing test reliable

1. **Use an event, not a guess.** Make the test tool signal STARTED and wait for the host to release it. Keep reading ACP messages while it waits. Act only after the relevant call, state or permission offer appears. Record IDs, order and the actual result. Use a fresh random receipt so the model cannot guess it.
2. **Leave room for the slow path.** If a gate is unavailable, use a 30-second timer instead of five seconds and report progress at five-second intervals when possible. Start the clock when the tool starts, not when the prompt is sent. Allow up to 90 seconds for the sequence, subject to the donor’s own timeout. These are test settings, not protocol deadlines.
3. **Separate the tests.** First show that a stop works with time to spare. For a race, release the result just before sending the stop, while the offer is still live. For repeatability, have a controlled peer accept the stop and then deliver an already-finished result. If the work ended before the intended test, report a missed window and retry with a gate.
4. **Keep negative tests separate.** Ordinary Clients use current offers. Deliberately invalid IDs and retries after settlement test rejection; label these traces so expected checker findings are not mistaken for Agent errors. Keep the connection open until the outcome is clear. Closing early can stop work by itself.
5. **Clean up.** Use disposable sessions and directories. Release held work on timeout. For sign-in and provider changes use an authorized test account and an isolated profile, including its credential store. If isolation is uncertain, leave the live change untested.

## Rust SDK equivalents

35 method names have 37 forms. Count the two forms of each name below separately. The types are in `agent_client_protocol::v2::schema`.

| Wire name | Request → response | Notification |
|---|---|---|
| mcp/message | `MessageMcpRequest` → `MessageMcpResponse` (Agent asks Client) | `MessageMcpNotification` (Client notifies Agent) |
| proxy/successor | `ProxySuccessorRequest` → `ProxySuccessorResponse` (either direction) | `ProxySuccessorNotification` (either direction) |

## Evidence by method

| Method | When to test | What it does |
|---|---|---|
| `$/cancel_request` | Sender of a pending request | Withdraw one request by its original ID. The original still gets one reply. |
| `auth/login` | Offered protocol login method | Use an advertised login flow to gain access. |
| `auth/logout` | Nonempty authMethods; disposable account | End the current sign-in so a new protected request needs login again. |
| `auth/status` | Agent offers auth.status | Read sign-in state without changing it. |
| `auth/status_update` | Agent offers auth.status | Receive the connection’s current sign-in state without asking for it. |
| `elicitation/complete` | Outstanding URL interaction | Report that an external URL step finished, using the original ID. |
| `elicitation/create` | Client offers the chosen form or URL mode | Ask for structured input and handle the user’s actual choice. |
| `initialize` | Fresh connection | Agree on the protocol version and the features each side offers. |
| `mcp/message` | Agent offers session.mcp.acp | Request: call a host service. Notification: send an update for an active call. |
| `providers/disable` | Agent offers providers | Disable only the selected provider. |
| `providers/list` | Agent offers providers | List providers the Client can configure and their current routing. |
| `providers/set` | Agent offers providers | Replace the entire configuration for one provider. |
| `proxy/initialize` | Conductor to proxy | Start a proxy and let it negotiate with the next component first. |
| `proxy/successor` | Proxy and conductor | Request: carry a request and its reply. Notification: deliver a message without a reply. |
| `quota/status` | Agent offers quota | Read the account limits the agent knows about, without starting a prompt. |
| `quota/status_update` | Agent offers quota | Receive a full account-limit snapshot pushed by the agent. |
| `session/archive` | Agent offers session.archive | Hide a session from the default list while keeping its history. |
| `session/cancel` | Foreground work; child needs a grant | Stop the current work and earlier waiting prompts. Leave listed background work alone. |
| `session/close` | Active session | End the session on this connection and release its work, including background jobs. |
| `session/delete` | Agent offers session.delete | Remove saved history from use through ACP. |
| `session/fork` | Agent offers session.fork | Make an independent conversation from a point in the original. |
| `session/list` | Agent offers session | Find real sessions by ID and workspace without opening them. |
| `session/new` | Agent offers session | Start a separate conversation with its own ID and workspace. |
| `session/options` | Agent offers session.options | Preview a setup without opening or changing a session. |
| `session/prompt` | Agent offers session | Insert one user message and identify it, independently of the final answer. |
| `session/request_permission` | Agent asks the Client | Get a decision before acting. A rejection prevents the operation. |
| `session/resume` | Agent offers session | Continue the same conversation. Replay history only when requested. |
| `session/rewind` | Client offers rewind and cursor permits it | Remove later conversation history while keeping the same ID. |
| `session/set_config_option` | Session offers a changeable option | Change one setting and report the complete current set. |
| `session/set_title` | Agent offers session.title | Save a name for this session, not just a label on one screen. |
| `session/status` | Agent offers session.status | Check whether a known session is open or saved, without joining it. |
| `session/unarchive` | Agent offers session.archive | Restore a hidden session to the default list without resuming it. |
| `session/update` | Agent offers session | Report what changed in the right session, on the right item. |
| `terminal/cancel` | This terminal offers cancel | Stop one process and keep its output. |
| `tool_call/cancel` | This call offers cancel | Stop one tool without stopping the rest of the work. |

## What are you stopping?

### `tool_call/cancel` · request

**Try:** Offer two timer tools. Ask: “Start One and Two together. Return each receipt. Do not retry.” Have One signal STARTED and wait. Once its ID offers cancel, stop One. Let Two report progress and return a fresh receipt.

**Look for:** {} accepts the request. Watch One’s tool_call_update for cancelled and check that its work stopped. Two keeps its ID and can finish. If queued, it can start after One stops. The prompt can end normally.

**Watch for:** A race can end completed or failed if work finished first. That alone does not demonstrate a stop. A pending call can offer cancel, but an ID alone gives no permission. Unknown, unoffered and final IDs get -32602.

**ACP:** “An empty result means the Agent accepted the request. The tool call can still be running.”

`~/wikis/acp/protocol/v2/draft/tool-calls.md:469-473` · `~/wikis/acp/protocol/v2/draft/tool-calls.md:453`

**One and Two, step by step.** In the live Cascade check, One was running and Two was waiting. The host stopped One. Roger acknowledged the stop, One ended cancelled, and Two started on its original ID, reported 3/5 and returned its receipt. The foreground stayed active until the normal `end_turn` report. This proves the queued sibling survived. It does not claim that both ran at once.

- If the donor can run both, hold both at STARTED. Stop One, wait for One’s final update, then release Two. If it runs them in sequence, do not wait for Two to start before stopping One.
- If only One was announced, that run cannot show what happened to a sibling. If Two was announced without a cancel offer, wait for the offer before targeting it. In a separate rejection test, a premature request gets `-32602`.
- Merge patches for the same ID. Omitting `capabilities` keeps the previous value. `null` clears it. A replacement object without `cancel` removes permission. A successful cancellation request does not promise to remove a receipt or undo an earlier write.

> “Cancelling a tool call does not change the foreground state by itself.”
> `~/wikis/acp/protocol/v2/draft/tool-calls.md:453-473`

### `terminal/cancel` · request

**Try:** Start a process that prints READY, waits for a signal and then prints FINISHED. After READY and a cancel offer, stop that terminal ID. If a second process is running, let it print Two.

**Look for:** Wait for terminal_update with exitStatus. Confirm the process exited, READY is still readable and the unrelated process continued.

**Watch for:** {} is acceptance, not exit. A tool referring to the terminal need not say cancelled. Target the terminal ID, not the tool ID. Exited, unknown or ineligible IDs get -32602.

**ACP:** “The Agent confirms that it has stopped by setting `exitStatus` in a `terminal_update`.”

`~/wikis/acp/protocol/v2/draft/tool-calls.md:625-629`

### `$/cancel_request` · notification

**Try:** Hold a tool open. On a route that queues prompts, submit two more with distinct keys and request IDs "404" and 404. Confirm both are waiting. Withdraw only the string ID. Wait for its reply before releasing the tool.

**Look for:** If withdrawn before insertion, that prompt gets -32800 and no user message. The numeric ID can proceed. Repeat the withdrawal after the reply: no second response.

**Watch for:** Cancellation is optional. An already inserted prompt still succeeds with its messageId. A normal reply can be legal without demonstrating withdrawal. The notification gets no reply of its own.

**ACP:** “If the request already finished, or the receiver doesn't cancel it, the receiver sends its normal response.”

`~/wikis/acp/protocol/v2/draft/cancellation.md:31-46` · `~/wikis/acp/protocol/v2/draft/cancellation.md:19` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:443-452`

### `session/cancel` · notification

**Try:** Hold a foreground tool at READY. If available, start a separate heartbeat and wait until it appears in background. Send session/cancel, then prompt “Say Three.”

**Look for:** The last foreground updates precede a state_update with stopReason cancelled, before new work starts. Three can still run. Earlier uninserted prompts get -32800. A listed heartbeat continues.

**Watch for:** An inserted message keeps its receipt. If nothing was running, no extra completion is due. If children exist, work the parent was waiting on stops too. A granted stop on just the child spares its parent and siblings.

**ACP:** “Work in the latest `background` list is not covered and keeps running.”

`~/wikis/acp/protocol/v2/draft/schema.md:655-675` · `~/wikis/acp/protocol/v2/draft/subagents.md:409-412` · `~/wikis/acp/protocol/v2/draft/subagents.md:384-389` · `~/wikis/acp/protocol/v2/draft/subagents.md:416`

### `session/close` · request

**Try:** Repeat the heartbeat test with session/close. Wait for both jobs to start first. After success, check the processes, the connection and, if history is retained, resume the same ID.

**Look for:** Owned work and descendants stop. Active foreground work ends with stopReason cancelled before success. No new session notifications or requests follow close. Outstanding prompt replies can still arrive.

**Watch for:** Close is not delete. If nothing was running, no extra completion is due. Final updates for listed background work are optional, so check the process itself.

**ACP:** “Unlike `session/cancel`, closing also stops the session's background work.”

`~/wikis/acp/protocol/v2/draft/schema.md:719-737` · `~/wikis/acp/protocol/v2/draft/session-setup.md:504` · `~/wikis/acp/protocol/v2/draft/session-setup.md:61`

## Tools and questions

### `mcp/message` · request

**Try:** Lend read_marker over ACP. Generate a new random word only when the tool runs. Ask the agent to read it. Repeat in a second session with a different word; return the answers in reverse order.

**Look for:** Match the serverId, inner requestId, tool name and arguments. The outer reply answers the right RPC. Each caller gets its own result or MCP error. A repeated random word is useful independent confirmation.

**Watch for:** An inner MCP error can travel in a successful ACP reply. sessionId and toolCallId are optional. Without a reliable link, leave attribution to a particular row unproven rather than guessing from order.

**ACP:** “The successful outer ACP `mcp/message` response carries exactly one inner MCP outcome: an opaque result (including JSON null), or an MCP error.”

`~/wikis/acp/protocol/v2/draft/schema.md:2578-2585` · `~/wikis/acp/protocol/v2/draft/schema.md:2517-2523` · `~/wikis/acp/protocol/v2/draft/schema.md:2546-2570` · `~/wikis/acp/protocol/v2/draft/error.md:90`

### `mcp/message` · notification

**Try:** Hold a lent tool open. If it supplied a progress token, send notifications/progress at 1/5 and 3/5 with that token and the same serverId and requestId. Wait for the receiver to record 3/5 before returning the result.

**Look for:** Confirm the update reached that call, not another one. Check the receiving side or a matching tool update. Record separately whether progress appeared before completion.

**Watch for:** No reply is due. A final result alone does not prove a notification arrived. A visible progress bar is not required. No progress token means this particular example needs a different call.

**ACP:** “Notification for an active request, sent from provider to consumer.”

`~/wikis/acp/protocol/v2/draft/schema.md:322-323` · `~/wikis/acp/protocol/v2/draft/schema.md:339-348` · `~/wikis/acp/protocol/v2/draft/overview.md:344`

### `session/request_permission` · request

**Try:** Require review for a disposable write. Ask: “Write ONE to receipt.txt.” Allow it. In a fresh directory ask for the same write and select the offered rejection. Verify the actual request and answer both times.

**Look for:** The first file contains ONE. The second file is absent and the write did not run. Match the selected option ID to its offered kind. A withdrawn request or late reply cannot grant permission.

**Watch for:** Roger can answer from user settings. No pop-up is needed. A startup tool ban or a model refusing to try does not show that a permission request was handled.

**ACP:** “Clients **MAY** automatically allow or reject permission requests according to the user settings.”

`~/wikis/acp/protocol/v2/draft/tool-calls.md:335` · `~/wikis/acp/protocol/v2/draft/schema.md:2683-2691` · `~/wikis/acp/protocol/v2/draft/tool-calls.md:320-337`

### `elicitation/create` · request

**Try:** Offer form support. Ask: “Use the question tool to let me choose Apple or Pear.” Select Pear by its offered ID. Repeat with decline and with dismissal. For URL mode, ask to open a test page.

**Look for:** Match the request to its session or originating request. Confirm the accepted form value fits the offered schema and reaches the intended workflow. Decline and cancel are distinct answers.

**Watch for:** Text listing two fruits is not an ACP form. An accepted URL means consent to open it. A question need not block unrelated work or keep the original invocation running.

**ACP:** “Accepting a URL does not mean the external interaction completed.”

`~/wikis/acp/protocol/v2/draft/schema.md:2202-2215` · `~/wikis/acp/protocol/v2/draft/elicitation.md:235-237` · `~/wikis/acp/protocol/v2/draft/elicitation.md:254-263`

### `elicitation/complete` · notification

**Try:** Run a local page that waits for a color. Accept the URL but hold the submission. Check the event log. Submit green, wait for the server to confirm it, then finish the tool.

**Look for:** If sent, completion goes to the same Client with the original elicitationId after the external action, not at consent. Compare the event order with the server record.

**Watch for:** This notification is optional. Its absence leaves delivery unproven; it does not prove a protocol violation. A form answer, a browser opening or a prompt ending is not URL completion.

**ACP:** “The Agent **MAY** send `elicitation/complete` after the external interaction finishes.”

`~/wikis/acp/protocol/v2/draft/elicitation.md:267-274` · `~/wikis/acp/protocol/v2/draft/schema.md:2172-2174`

## Starting and using a session

### `initialize` · request

**Try:** On a new connection request v2. Read the chosen version and capabilities before sending work. To test a repeat, wait for the first reply and initialize again before any other request.

**Look for:** The chosen version is the highest supported one no greater than requested. For this v2 check look for 2. If none qualifies, expect -32022. The last successful negotiation applies.

**Watch for:** An Agent offering session: {} supports the baseline methods. An omitted or null session field does not. A lower negotiated version can be valid but does not test v2.

**ACP:** “The Agent **MUST** select the highest protocol version it supports that is less than or equal to the requested version.”

`~/wikis/acp/protocol/v2/draft/initialization.md:117-119` · `~/wikis/acp/protocol/v2/draft/initialization.md:146` · `~/wikis/acp/protocol/v2/draft/initialization.md:295-299`

### `session/new` · request

**Try:** Open two sessions in different absolute directories. In each, create a file called marker with a different word. Ask each session to read its marker with a tool that resolves paths in the session workspace.

**Look for:** The IDs differ. Each session uses its own directory and history. Where offered, check initial options, instructions, extra directories and tool servers by using them.

**Watch for:** Creating an ID does not prove optional settings worked. Updates may arrive before the reply. A session that starts with no work need not emit an initial state update.

**ACP:** “Sessions represent independent conversation contexts with their own history and state.”

`~/wikis/acp/protocol/v2/draft/schema.md:1070-1078` · `~/wikis/acp/protocol/v2/draft/schema.md:1105-1143` · `~/wikis/acp/protocol/v2/draft/schema.md:1151-1156`

### `session/options` · request

**Try:** List sessions. Preview options for an absolute cwd with no session ID. Repeat for a saved ID with the same cwd. Compare the lists before and after and watch for session updates.

**Look for:** The preview reports the offered choices without creating, resuming or changing a session or sending session/update. Compare with a separate real setup under the same conditions.

**Watch for:** Starting a helper process is allowed. A picker shown only after opening a session proves less than a preview. The actual setup reply decides the starting values.

**ACP:** “It MAY start a process to learn its options, and the same rules apply to that process.”

`~/wikis/acp/protocol/v2/draft/schema.md:1208-1211` · `~/wikis/acp/protocol/v2/draft/schema.md:1240-1247` · `~/wikis/acp/protocol/v2/draft/schema.md:1255-1256`

### `session/set_config_option` · request

**Try:** Select another offered model or effort level. Check the next model request, then send an invalid value and inspect the settings again.

**Look for:** The response lists the current options, including any dependent changes. The new choice takes effect. An invalid value gets -32602 and leaves the last good configuration intact.

**Watch for:** A change can apply only to future work. Do not demand a mid-reply switch, an extra notification or a separate session.options grant.

**ACP:** “The Agent decides whether the change applies to work in progress or only to future work.”

`~/wikis/acp/protocol/v2/draft/schema.md:1647-1656` · `~/wikis/acp/protocol/v2/draft/schema.md:1751-1752`

### `session/prompt` · request

**Try:** Send “Say One” with a fresh idempotency key. Match its receipt to the user_message update. Retry the identical input with the same key and a new RPC ID. Then use another key for the same text.

**Look for:** The response and user message share a messageId. A recognized retry reuses it without a second insertion. A distinct insertion has a different ID. Check the work outcome separately.

**Watch for:** A queue receipt is not insertion. The user update and even the final state can arrive before the reply. During work the agent can hold a prompt instead of steering. Do not infer identity from text or arrival order.

**ACP:** “The Agent **MUST** respond successfully once the message is inserted, without waiting for foreground work to finish, and **MUST NOT** do so before insertion.”

`~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:370` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:421-427` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:439` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:491-495`

### `session/update` · notification

**Try:** Start one tool and pause after its first progress report. Send another progress value, finish the tool and ask for a short answer. Keep a second session open with different text.

**Look for:** Apply patches by session and item ID. The same tool advances rather than appearing twice. Text and state stay in the correct session. Check replay, child and background updates separately if present.

**Watch for:** Background work can continue after foreground work ends. A background list replaces the old list; [] means none and omission means unknown. One example proves only the variants exercised.

**ACP:** “Most updates patch the entity. A `plan_update` replaces the whole plan.”

`~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:83` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:185` · `~/wikis/acp/protocol/v2/draft/prompt-lifecycle.md:234-236` · `~/wikis/acp/protocol/v2/draft/schema.md:2769-2775`

### `session/status` · request

**Try:** Ask from a second connection while the first has the session open. Close it on the first, check again if retained, then query an invented ID.

**Look for:** The query reads the current status without attaching, reopening or changing the session. An unknown ID gets -32002 with the requested sessionId in the error data.

**Watch for:** Open can mean open elsewhere. Missing foreground state means unknown. A snapshot is not a new completion.

**ACP:** “The Agent does not resume, create, close, or change the session, and does not attach the requesting connection to it.”

`~/wikis/acp/protocol/v2/draft/schema.md:1855-1857` · `~/wikis/acp/protocol/v2/draft/schema.md:1902-1905` · `~/wikis/acp/protocol/v2/draft/schema.md:10447-10458`

### `session/resume` · request

**Try:** On connection A store a random word, note the session ID and disconnect. On B resume that ID with the same cwd and no replayFrom. Ask for the word without providing a summary. On C request replayFrom: {"type":"start"}.

**Look for:** The ID stays the same. Without replay, expect current state before success but no history or replay marker. With replay, expect retained history, replay_complete, current state, then success.

**Watch for:** A host can use its own log to summarize into a new session. That is useful recovery, not proof of resume. An empty requested replay still needs its marker. Check child markers separately when present.

**ACP:** “A resume without replay synchronizes the session's state, not its conversation.”

`~/wikis/acp/protocol/v2/draft/session-setup.md:188-198` · `~/wikis/acp/protocol/v2/draft/schema.md:1520-1522` · `~/wikis/acp/protocol/v2/draft/schema.md:1494-1498` · `~/wikis/acp/protocol/v2/draft/session-setup.md:386-391` · `~/wikis/acp/protocol/v2/draft/session-setup.md:440-445`

## Finding and changing saved conversations

### `session/list` · request

**Try:** Create sessions in a directory and its subdirectory. Record their IDs and, where supported, set different titles. List the parent cwd. Follow nextCursor with the same filters while one is returned.

**Look for:** The parent ID appears with its stored metadata. The subdirectory alone does not qualify. Compare all returned pages with the known examples.

**Watch for:** One page can be the entire result. Use the same cwd, not a child directory. An empty string can be a cursor; only omission or null ends paging.

**ACP:** “Only sessions with the same `cwd` match.”

`~/wikis/acp/protocol/v2/draft/schema.md:1031-1036` · `~/wikis/acp/protocol/v2/draft/schema.md:1056-1059` · `~/wikis/acp/protocol/v2/draft/session-list.md:13`

### `session/set_title` · request

**Try:** Close a retained session. Use its listed ID to set the title to “Orchard 42”. List it from a fresh connection. If supported, check the active-session update separately.

**Look for:** The title is stored before success. The listing shows the stored title on the same ID. An unknown ID gets -32002 with that ID in the error data.

**Watch for:** Compare with the title returned, since normalization is allowed. A title update is recommended on active connections, not a prerequisite for changing an inactive session.

**ACP:** “The Agent MUST store the title before returning success.”

`~/wikis/acp/protocol/v2/draft/schema.md:1771-1778` · `~/wikis/acp/protocol/v2/draft/schema.md:1800-1805` · `~/wikis/acp/protocol/v2/draft/schema.md:1830-1831` · `~/wikis/acp/protocol/v2/draft/session-titles.md:129-132`

### `session/archive` · request

**Try:** Save a distinctive message. Archive the session twice. Compare the default listing with archived: "only". Restore it and check the message. For an active case wait for a tool to start first.

**Look for:** The original ID leaves the default list and appears as archived. The message survives. Repeating succeeds. An active session closes before it is archived.

**Watch for:** Disappearance alone could be deletion or filtering. Check the archived record. Archiving a session with no work need not generate a completion event.

**ACP:** “Archiving hides the session from default `session/list` results. It keeps the session ID and saved history.”

`~/wikis/acp/protocol/v2/draft/schema.md:611-614` · `~/wikis/acp/protocol/v2/draft/schema.md:1014-1018` · `~/wikis/acp/protocol/v2/draft/schema.md:728-731` · `~/wikis/acp/protocol/v2/draft/session-list.md:244-252`

### `session/unarchive` · request

**Try:** Start with an ID verified in the archived-only list. Unarchive it twice, list again, then separately resume with replay.

**Look for:** Both requests succeed. The original ID returns to the default list with the saved conversation. Verify that history on the separate resume.

**Watch for:** Restoring visibility does not start a session. No new reply, running event or new ID is required.

**ACP:** “Unarchiving returns the session to default `session/list` results with the same ID and saved history.”

`~/wikis/acp/protocol/v2/draft/schema.md:1935-1939`

### `session/delete` · request

**Try:** Create a disposable conversation. Confirm its ID in the list, delete just that ID, then list and try to resume it from a fresh connection with the same cwd.

**Look for:** The ID is gone, including from archived results where available. Resume gets -32002. If it was active, its work and resources were released first.

**Watch for:** A hidden listing alone is insufficient. Soft deletion is allowed. Do not demand physical erasure or a particular on-disk layout.

**ACP:** “Agents **MAY** implement soft delete or hard delete.”

`~/wikis/acp/protocol/v2/draft/session-delete.md:97-102`

### `session/fork` · request

**Try:** Save the offered fork cursor after reply One. Add Two. Fork at that cursor. Send Three only to the new ID. Replay both histories.

**Look for:** The copy has One and Three, not Two. The source has One and Two, not Three. Its history and cursors are unaffected by the fork.

**Watch for:** The fork response need not contain copied messages. Without a cursor the agent chooses the cut. Do not require a new folder or a copy of the files.

**ACP:** “The Agent MUST copy all of the source session's history before the fork point and nothing after it.”

`~/wikis/acp/protocol/v2/draft/schema.md:842-848` · `~/wikis/acp/protocol/v2/draft/session-fork.md:108-126` · `~/wikis/acp/protocol/v2/draft/session-fork.md:134-142`

### `session/rewind` · request

**Try:** Save an offered rewind cursor after One. During Two, write a disposable file and hold a tool at READY. Rewind to that cursor. Replay the session and check the file.

**Look for:** Foreground work and background work started by removed items stop first. session_rewound comes before success. One remains, Two is gone, the file remains and the consumed cursor is invalid.

**Watch for:** Rewind does not edit files or run a replacement prompt. Use the announced cursor, not a guessed step number. Reusing an invalidated cursor gets -32602.

**ACP:** “A rewind does not restore files or start new work.”

`~/wikis/acp/protocol/v2/draft/schema.md:1575-1587` · `~/wikis/acp/protocol/v2/draft/session-rewind.md:88` · `~/wikis/acp/protocol/v2/draft/session-rewind.md:127-148`

## Accounts and limits

### `auth/status` · request

**Try:** Initialize an isolated signed-out profile and query twice without logging in. Compare with a separately authorized test profile. Record the state, not account details.

**Look for:** The read works when signed out, without triggering login. A configured profile can report authenticated. A route that needs no account can report not_required.

**Watch for:** Configured credentials need not be valid. A status reply does not prove login works. Different profiles are useful controls, not required account transitions.

**ACP:** “Credentials are configured. This does not guarantee that they are valid.”

`~/wikis/acp/protocol/v2/draft/authentication.md:396-410`

### `auth/status_update` · notification

**Try:** After initialization, record a pushed snapshot. Compare it with a separate status read. If safe in an isolated account, change sign-in state and watch for another push.

**Look for:** The push describes the current connection. Replace the entire old status with it, including the account list. Do not merge stale accounts into it.

**Watch for:** A sign-out transition tests replacement. An unchanged snapshot also counts as a push. A response to auth/status alone is not a push.

**ACP:** “An update can repeat the status the Client already holds.”

`~/wikis/acp/protocol/v2/draft/schema.md:2126-2132`

### `auth/login` · request

**Try:** With a disposable account, try an operation known to require sign-in. Choose an offered agent methodId, complete its interactive step, then retry that operation.

**Look for:** A request previously blocked for authentication now works. Verify the change, not just the appearance of a URL or code.

**Watch for:** The request can stay pending during user input. A terminal login method is launched separately, not passed to auth/login. Persistence after disconnect is a different check.

**ACP:** “`auth/login` may stay pending while the user completes an interactive flow.”

`~/wikis/acp/protocol/v2/draft/authentication.md:185-190` · `~/wikis/acp/protocol/v2/draft/authentication.md:60-65` · `~/wikis/acp/protocol/v2/draft/schema.md:36-40`

### `auth/logout` · request

**Try:** In an isolated account, confirm a protected operation works. Log out and repeat it as a new request. Do not run this against a shared credential store.

**Look for:** The fresh protected request needs authentication again. A read-only status query, if supported, still works.

**Watch for:** An existing session can keep running or end. Logging out twice is not evidence that the first logout changed access. No separate logout flag is needed.

**ACP:** “The protocol does not guarantee what happens to already-running sessions after `auth/logout`.”

`~/wikis/acp/protocol/v2/draft/authentication.md:280-289` · `~/wikis/acp/protocol/v2/draft/authentication.md:60-65`

### `quota/status` · request

**Try:** After initialization, query without a session ID. Compare pool IDs, meters and reset times with a trusted account view when available.

**Look for:** An account snapshot. An explicit empty pools list means the agent has no data. Record that separately from a verified nonempty reading.

**Watch for:** No data does not mean the allowance is exhausted. Token counts from a prompt are not account limits. An error saying “no snapshot” is not an empty success.

**ACP:** “An empty list means the Agent has no quota data for the accounts it uses.”

`~/wikis/acp/protocol/v2/draft/schema.md:585-587` · `~/wikis/acp/protocol/v2/draft/schema.md:531-534`

### `quota/status_update` · notification

**Try:** Watch for a push after initialization. Compare it with a separate quota read. With a controlled sender, send pools A and B, then B alone.

**Look for:** The latest snapshot replaces the whole previous one. Only B remains in the example. Match meters by identity, not display order.

**Watch for:** The snapshot may repeat unchanged. No spending or reset is required. A read reply and a per-session usage update are different messages.

**ACP:** “Each notification has the same fields as a `quota/status` result. It is a complete snapshot that replaces the quota data the Client holds for the whole connection.”

`~/wikis/acp/protocol/v2/draft/schema.md:2649-2654`

## Provider settings

### `providers/list` · request

**Try:** Use an isolated profile with two known test providers. Request the list twice before any change. Compare the IDs and reported routes with the test setup.

**Look for:** The returned entries describe configurable providers and their current settings. Check the list without sending an edit.

**Watch for:** A model menu or vendor account list is not this operation. No providers grant means no advertised ACP test on this route. It says nothing definitive about a native interface.

**ACP:** “Lists providers that can be configured by the Client.”

`~/wikis/acp/protocol/v2/draft/schema.md:410` · `~/wikis/acp/protocol/v2/draft/schema.md:454` · `~/wikis/acp/protocol/v2/draft/initialization.md:315-319`

### `providers/set` · request

**Try:** In a disposable profile, point test provider A at a second local recorder. Send its full configuration with a harmless new header and omit an old test header. Make a test request through A.

**Look for:** The new recorder receives the request with the new header and without the old one. Check the listing and compare unchanged provider B.

**Watch for:** This is replacement, not a patch. A reply alone cannot show which route handled traffic. The recorder is a way to check, not an ACP requirement.

**ACP:** “Replaces the full configuration for one provider ID.”

`~/wikis/acp/protocol/v2/draft/schema.md:473` · `~/wikis/acp/protocol/v2/draft/schema.md:488-501` · `~/wikis/acp/protocol/v2/draft/initialization.md:315-319`

### `providers/disable` · request

**Try:** Verify two isolated test providers work. Disable A, read the list again and try the same operation. Compare the request logs for A and B.

**Look for:** A no longer handles new requests as an enabled provider. B is a control: if both fail, check the test setup before attributing the outage to disabling A.

**Watch for:** Disabled need not mean deleted. A listed but inactive entry can be valid. A failure reaching an already broken endpoint proves little.

**ACP:** “Disables a provider.”

`~/wikis/acp/protocol/v2/draft/schema.md:357` · `~/wikis/acp/protocol/v2/draft/schema.md:380` · `~/wikis/acp/protocol/v2/draft/initialization.md:315-319`

## Proxy chains

### `proxy/initialize` · request

**Try:** Build a test chain with a conductor, one proxy and a final agent. Hold the final initialize reply. Check whether the proxy has already claimed success. Then release it.

**Look for:** The proxy forwards initialize through proxy/successor before success. Its reply keeps the negotiated version and reflects the chain’s capabilities.

**Watch for:** The final agent receives ordinary initialize. A direct host-to-agent connection does not exercise a proxy.

**ACP:** “Before answering successfully, the proxy MUST forward an `initialize` request to its successor through `proxy/successor`.”

`~/wikis/acp/protocol/v2/draft/schema.md:2830-2837` · `~/wikis/acp/protocol/v2/draft/schema.md:2847-2849` · `~/wikis/acp/protocol/v2/draft/schema.md:2808-2812`

### `proxy/successor` · request

**Try:** Forward a session/list request downstream and a permission request upstream through a test chain. Have the receiver return a distinct value, then a structured error on a separate attempt.

**Look for:** Check both ends. The method and params arrive intact. The wrapped result or error comes back as the same JSON value. Cancellation names the request on that connection only.

**Watch for:** A faithfully returned error is successful forwarding. Do not demand the same outer request ID on different connections or mistake a dead successor for a wrapped error.

**ACP:** “The result or error of the wrapped request is returned unchanged, as the same JSON value, as the result or error of the `proxy/successor` request.”

`~/wikis/acp/protocol/v2/draft/schema.md:2913-2918` · `~/wikis/acp/protocol/v2/draft/schema.md:2907-2911` · `~/wikis/acp/protocol/v2/draft/schema.md:2942-2946`

### `proxy/successor` · notification

**Try:** Send a session/update with a distinct message ID upstream. Send a session/cancel notification for a disposable active session downstream. Record both ends.

**Look for:** Each receiver sees the original notification method and params once in the intended direction. Match the message or session ID. No response is due.

**Watch for:** A forwarded request proves only the request path. Check delivery instead of waiting for a reply.

**ACP:** “The envelope wraps one notification: `method` and `params` are the wrapped notification's method and params.”

`~/wikis/acp/protocol/v2/draft/schema.md:2865-2869` · `~/wikis/acp/protocol/v2/draft/overview.md:344`
