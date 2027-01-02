# Routes tried when a donor operation was missing

23–27 December 2026 UTC. These are checks of a particular build and route, not a list of things a donor cannot do. The host was Pi-ACP for interactive work and a disposable ACP driver for direct controls. The latter also tested native requests outside Roger. An error describes one route. A follow-up read, new prompt, file or running process tells us whether the operation took effect.

[How to continue the search](README.md) · [Terms](../design/glossary.md) · [35 ACPv2 names, 37 forms](../../../tests/acp-coverage/v2/criteria.md)

- **Inspectable**: a lead in a schema, document, binary or trace. **Accessible**: the donor performed the operation. A returned ID alone does not show what a fork retained.
- **Implemented** means Roger demonstrated the specified ACP effect. The [tool and interruption checks](effects.md) use the same criterion for short controls and longer sessions. Earlier host-specific ratings below describe the runs that produced them.
- The two proxy methods belong to [Roger’s proxy role](../src/proxy.rs), not to these six donors. Older wire names below describe alternate routes only. An empty capability offer and a refused method are different observations.

## Muse Code

Native [MSP](muse.md), `muse serve` 1.5.5 R11585.1. The earlier 23 December direct ACP comparison identified itself as 1.5.4 and selected v1. Results from that route do not grade MSP. For handler evidence see [native calls](muse-msp-callers.md).

- **Inspect without attaching.** On 25 December 2026, Muse Code 1.5.5 R11585.1 via `muse serve` returned six models to unbound `model/list {}` before creation. Roger's `session/options` showed Wonder/high; setup agreed. `session/read {sessionId,excludeItems:true}` backed `session/status`: open/idle, open/running during a prompt, saved after `session/leaveCompleted`, and `-32002` with the missing ID from native `-32020`. A second host resumed while the reader stayed connected. Load state was host-local. A bound catalog query after release returned `-32024`; a read-only backward `view/page` plus the unbound catalog recovered a saved medium override, confirmed on resume. A separate query-only run left listings, three transcript hashes and mtimes unchanged and emitted no session updates. **Next:** check waiting for user action, a large compacted view and a remote writer changing settings during preview.
- **Rename and retain.** `session/rename` with an unloaded ID returned `-32024` (“is not loaded on this host”). The same ID after explicit resume accepted the name; a fresh listing and silent resume showed the normalized name. Roger did not take a lease to rename. The earlier close/reopen failure (“a session/leave is in progress for this session”) went away when Roger waited for `session/leaveCompleted`, not command acceptance. **Next:** look for a stored-metadata writer independent of the active session; interrupt a real tool during release and check its cleanup.
- **Delete or archive.** After initialization, native `session/delete {commandId,sessionId}` returned `-32601 method not found` with kind `methodNotFound`, and full binary dispatch inspection of `muse-bin-1.5.5-R11585.1` (`146` incoming variants `0x00..0x91`) confirmed only `session/closed` exists near that prefix (no `session/delete`, `archive` or `unarchive` handler in 1.5.5 MSP, and `session-index.db` enforces `rewind_catalog_heads_delete_forbidden` SQLite triggers). A following `session/list {workspaceRoot}` still contained the scratch session. Direct ACP `session/delete {sessionId}` also returned `-32601`. **Next:** recheck future serving profiles and schema revisions for deletion and archive actions; verify cold list and resume after each. Removing a file would not test the donor.
- **Fork or move a history cut.** On 1.5.5 R11585.1 a string `cutPoint` returned `-32602` (expected `WireCutPoint`). After two Wonder prompts Roger used the first answer's fork cursor to send `session/fork` with `cutPoint:{lastTurnId:"01a2ad97-d88e-723b-94aa-2e523ed16f14"}`. MSP reported an explicit first-turn cut. After child-only work and both releases, fresh ACP replay showed P1/P2 in the parent and P1/C3 in the child, with both P1 message IDs preserved. On 26 December, `session/fork` and `session/resume` also gained full setup parity (`mcpServers`, `developerPrompt`, `mode`, `thought_level`, validated `model`, and sticky forked `workspaceRoots` on the child's first accepted `turn/start`, while warm `session/resume` omits `workspaceRoot`/`workspaceRoots` on loaded sessions). Native MSP `session/rewind` publishes a distinct `childSessionId` and rejects `childSessionId == sessionId` (`-32602`) rather than truncating history in place under the original session ID. **Next:** check a fork cut across compaction and look for an in-place history edit that keeps identity and leaves a file witness untouched.
- **Stop one thing.** `turn/interrupt` stopped a lent foreground sleep, including after resume. Selective `task/background` → `task/stop` with a continuing sibling remains fixture evidence ([Roger’s task path](../src/msp/cancel.rs) uses the native item ID, not the provider callback ID). A running depth-one item with both `childSessionId` and `subagentId` now grants child cancellation during the active parent turn: the fixture mapped `session/cancel` on the child to `subagent/stop` on the parent using the durable ID, ending the child cancelled while the parent continued. On 26 December, live `$/cancel_request` withdrawal was verified for queued prompts, read-only `session/{status,options,list}`, `auth/status`, `quota/status`, `_msp/subagent/list`, `_msp/recap/request`, and `auth/login`. **Next:** capture two live eligible tasks or children, stop one, check its final item or process and verify the sibling’s continued output. A request withdrawal (`$/cancel_request`) is not a task stop.
- **Questions and permissions.** The empty preset did not furnish a native question. With the `native-basic` preset and shell and writes disabled, `userInput/request` reached the host as a form after a native interrupt and foreground completion. The chosen answer went into a new ordinary prompt. On 26 December, live `approval/request` / `approval/decide` under `mode: "promptUnmatched"` delivered `session/request_permission` (`abort/once` → `reject_once`, `itemId`/`taskId` subject join, `approval/resolved` → `$/cancel_request` withdrawal) and blocked a disposable `.git/hooks/witness` write, `--client-hooks` (`hook/declare` `preToolUse`) denied overlapping built-in workspace tools while allowing lent `mcp__*` tools in live `pi-acp`, and live `device_code` `auth/login` against `auth.meta.com` delivered request-scoped URL `elicitation/create` with cancel/decline/logout verified on an isolated profile (`granted` → `elicitation/complete` verified in adapter control; person-in-browser approval remains manual).
- **Account and subscription.** On 25–26 December 2026, Muse 1.5.5 R11585.1 granted `experimentalApi: true`. `account/read {}` reported `AccountStateKind` (`loggedOut` with `credentialRequired:true` → `unauthenticated`; `loggedOut` with `credentialRequired:false` → `not_required`; `envKey`, `apiKey`, `accountLogin` → `authenticated`); Roger returned `{"state":"authenticated"}` without personal details, mapped `account/changed` to `auth/status_update`, and wired `device_code` `auth/login` + `auth/logout` (`account/logout`). `modelEndpointTransportOverride` was ignored on wire (`providers/*` unadvertised). A cold `usage/read {}` returned `{}`; the first explicit `quota/status` triggered one host-coalesced `usage/refresh {}` with 0 prompts, and the unsolicited `usage/changed` plus two `quota/status` reads agreed. **Next:** compare a live reset and person-approved device sign-in on a disposable account. Do not substitute the model selector for a provider configuration API.
- **Accounting and replay.** With one real lent read, two native `session/tokenUsage` records (23,160 and 23,224 tokens) matched two SDK `token_usage` updates. A cold replay and two retries of the original submission caused no additional native start. On 26 December, live signed-in runs also verified UTF-8 text and `application/pdf` `resource` blocks, 8x8 PNG `image` inference (`Red`), position-0 `skill` execution + `skill/list` (`availableCommands`), and guided `/compact <instructions>` (`in_progress` → `completed`). Resuming with a smaller history budget can lose original block types or omit items. **Next:** compare reduced history and live catch-up during a disconnection, including a surviving task. Audio remains ungraded.

## Codex

[Native app-server checks](codex.md), CLI 0.180.0, 23–27 December 2026.
`roger acp appserver --strip-workspace-tools -- codex app-server` replaces
the process-wide shell configuration used with `codex-acp`. The newer
controls used separate builds. Pi-ACP also verified a lent read and cold recall on the installed route.

- **Host tools and native tools.** `workspace.rs` selects one of two private
  catalogs on start, resume and fork. With loans, the Client's tool result
  reached the provider on each path. Without loans, including an empty
  listing, native execution remained available. Feature flags alone left
  delegation visible; disabling it in the catalogs removed it. Check a cold
  reconnect with a changed host inventory: a saved namespace mismatch on
  resume gives `-32002`, not a fresh conversation.
- **Prompt admission.** `roger.sameTurnSteering` targeted the primary receipt
  while a lent call was pending. Steering changed the first answer;
  an ordinary prompt ran after settlement. The FIFO also holds prompts
  through compaction. `$/cancel_request` withdrew one held request with
  `-32800`. A bare `/compact` uses `thread/compact/start`; the native probe
  ignored extra guidance, so the adapter rejects it. The earlier 58,951 →
  43,851 token reduction was on the wrapper route. Check a large compact
  and a public reasoning summary on the native route.
- **Skills, inputs and options.** With skill negotiation, `skills/list`
  supplied position-0 skills. A loopback provider saw the chosen skill body,
  UTF-8 context, image and `service_tier: "priority"`; replay kept the skill.
  A PDF rejected the entire prompt before insertion. `mode` selects
  `approvalPolicy`; `speed` selects a supported `serviceTier`. Setters
  wait for `thread/settings/update`. Neither the speed label nor the
  request proves a service entitlement or response time.
- **Sign-in, approvals and errors.** Client URL support enables browser and
  device `auth/login` plus `auth/logout`. Cancellation, decline and signed-out
  logout ran live; successful completion used a peer. Direct
  `session/request_permission` with `allow_once` produced a command witness.
  Catalog policy can answer locally. A scripted HTTP 400 reached the Client
  as the inner error sentence, not the JSON body. Check a person-approved
  login, protected work after logout and a natural provider refusal.
- **Quota and provider routing.** `account/rateLimits/read` backs
  `quota/status`; sparse updates merge with the held windows, credits and
  spend limits. A disposable gateway configured by `modelProvider/config/write`
  handled the next thread after `modelProvider/default/set`. No disable
  operation or full provider replacement was demonstrated. Roger withholds
  the bundled `providers/*` capability.
- **Selective stop.** Two native commands survived foreground completion.
  `terminal/cancel` stopped one and left its sibling running. A separate
  `tool_call/cancel` stopped the sibling. The former tool ended failed, the
  latter cancelled. Both terminals reported exit. Roger uses a resume
  snapshot from `thread/backgroundTerminals/list`, item events and
  `thread/backgroundTerminals/terminate`, not polling. This covers tracked
  processes, not arbitrary MCP calls or host jobs.
- **Stored history.** On 25 December, `thread/archive` and `thread/unarchive`
  moved a rollout out of and back into the default list without changing
  its hash. `thread/list` uses `modelProviders:[]` to include other providers;
  `thread/read` checks status without loading. Close waited for
  `thread/closed`. A fork can use `beforeTurnId`; `thread/revert` kept the
  session ID and left the witness file untouched. Persisted
  `clientUserMessageId` kept receipt anchors stable on replay. An unsaved
  thread has no history to fork. A child referencing its parent blocked
  deletion of the parent until the child was removed. The 2.17.0 wrapper
  returned `-32601` for standard status, archive and restore.

## Claude Code

[Native stream-json checks](claude.md), CLI 2.1.358, 26 December 2026.
`roger acp streamjson -- claude` keeps a CLI child per open session.
The earlier Node `claude-acp` wrapper at `ae6f0a3` wired 13 of 33 non-proxy
methods and spawned a child per prompt. On the installed Rust route, Pi-ACP
verified a lent read and cold recall with Haiku. The older 13-prompt run used `claude-agent-acp` 0.118.1.

- **Tool ownership.** Roger registers `sdkMcpServers` and carries
  `mcp_message` over stdio without an HTTP port. It acknowledges the outer
  request for an inner notification and ignores echoed `control_response`
  frames without a pending ID. `claudecode/toolUseId` tied a live call to
  its tool row. With loans, `--tools Skill,CronCreate,CronList,CronDelete`
  limits built-ins. A resumed model could still see earlier tool names;
  the binary refused a disabled Bash call.
- **Saved sessions.** The Rust JSONL store performs list, saved status,
  title, archive, restore, deletion, fork, rewind cuts and replay without
  starting a CLI. Opening a child or resuming at a cut does start one.
  Live checks covered listing, status, title, archive, restore, deletion,
  fork and replay. Rewind used scripted responses. A first-prompt cut cannot restart an empty
  conversation under the saved ID. Follow-up store tests crossed a
  compaction boundary and matched assistant block IDs. Repeat that check
  in the host after a real automatic compaction.
- **Intervention.** Scripted checks exercised `roger.sameTurnSteering`, FIFO
  prompts, `$/cancel_request`, manual compaction, permission decisions,
  form questions and background stops. `tool_call/cancel` resolves a tracked
  task before calling `stop_task`; the native reply alone does not prove
  exit. Check a live sibling's progress and external MCP elicitation.
- **Settings and accounting.** `apply_flag_settings {effortLevel}` changes
  effort; cold resume restored the model but reset effort. Live
  `quota/status` read `get_usage` without inference. `rate_limit_event`
  contributes subscription windows to `quota/status_update`; final
  `state_update.usage` reports prompt tokens. The adapter exposes
  `auth/status`, not the login and provider operations of the separate
  `claude-agent-acp` 0.119.2 route. Check quota exhaustion and child usage
  separately: subagent rows do not account for their text or tokens.

## Antigravity, Grok and Kimi: shared checks

The 25 December checks used agy **1.6.4**, Grok **2.0.25** and Kimi **2.11.0** (earlier 23–24 December controls used agy **1.6.3** / **1.6.1**, Grok **2.0.21** and Kimi **2.10.2** where noted).

| ACP effect wanted | Tried and observed | Next way in, untried |
|---|---|---|
| `initialize`, `session/new`: negotiate and create the requested workspace and capabilities | Stock stdio returned v1 to a v2 offer; Roger served v2 and opened real sessions. Binary inspection confirmed `agy acp` 1.6.4 dispatches 15 methods (`--worker` sets `singleSession:true` and exits on last close; `--process-per-session` routes multi-session), Kimi 2.11.0 dispatches 15 ACP methods plus `_session/steering`, and Grok 2.0.25 exposes 109 `x.ai/*` methods. | Check mismatched and repeated negotiation separately. For optional setup, change one input and read back its actual effect: second root, prompt append, or non-text content. |
| `session/list`, `session/options`, `session/status`: inspect without reopening | On Grok 2.0.25, `_x.ai/models/list` (`mapper:"options"`) supplied a read-only 60-model + reasoning-effort preview without creating a session. On `roger acp cascade` (agy 1.6.4), `GetConversationMetadata` backed read-only `session/status` (`open`, `saved`, or `-32002` on HTTP 404). Kimi 2.11.0 `listSessions` ignores `cursor` (`params.cwd` only). Roger no longer advertises unbound `session/options` on synthesized v1 targets without a native or vendor options source, and validates cursors on local `session/list`. | Page stored sessions across two workspaces. Verify Grok `_x.ai/session/info` against a persisted turn-bearing session (unloaded sessions without prompts and unknown UUIDs both return `{}`). Wire unbound `GetCascadeModelConfigData` (`23` models) on `cascade`. |
| `session/close`, `session/cancel`, `$/cancel_request`, `terminal/cancel`: distinguish scopes | Disposable sessions closed over ACP (on Kimi 2.11.0, `session/close` immediately released `SessionLockService` while the connection stayed open). Escape stopped a foreground shell on each measured host route. Older agy **1.6.1** host tests withdrew pending permissions via `$/cancel_request`. | Use two independent jobs and a pending request. Test Grok `task/kill` / `terminal/kill` and Kimi KAP `agents/{id}:close` with a sibling still running. |
| `auth/status`, `auth/login`, `auth/logout`, `auth/status_update`: observe and change only one profile’s sign-in | Stock `agy acp`, Grok and Kimi returned `-32601` to v2 `auth/status`. On `roger acp cascade` (agy 1.6.4), `GetAuthStatus {}` answered `auth/status` both signed out (`unauthenticated`, without `-32000`) and signed in (`authenticated`). `agy acp` 1.6.4 (`handleAuthenticate`, `handleLogout`) and Kimi 2.11.0 (`authenticate`, `logout`) have v1 handlers. | Exercise sign-in and sign-out on a disposable profile, confirm protected access changes, and verify `auth/status_update` without disturbing operator profiles. |

## Antigravity (agy)

- **Setup and selectors — `session/options`, `session/new`, `session/set_config_option`.** On **1.6.4** `roger acp cascade --home-overlay --agent-name bridge -- agy server run`, `daemon/cli-server.json` (`inotify` wakeup, inspectable via `agy server status`) replaced the `agy acp` bootstrap trajectory and `/proc/net/tcp` scan, `GetCascadeModelConfigData {}` projected 8 base models and per-model `thought_level` (`[low, medium, high, xhigh]`) into `session/options`, `session/new`, and `session/set_config_option` (`planModel` resolution verified live), `GetAgentScripts` (`agentScriptItem: bridge`) stripped built-in workspace tools while `RefreshMcpServers` reloaded lent Pi stdio MCP tools across sessions, and `pi-acp` ran multi-turn lent tool execution plus cold `pi-acp -c` resume (`0` `measure.py` findings).
- **Saved history — `session/resume`, `session/fork`, `session/rewind`, `session/archive`, `session/unarchive`, `session/delete`.** On **1.6.4** `roger acp cascade`, dual-store `session/delete` (`DeleteCascadeTrajectory` + `JetboxDeleteSummary`) erased both the trajectory files and the `conversation_summaries.db` row (omitting the ID from `session/list` and returning `-32002` with `data.sessionId` on `session/status` and `session/resume`). Two-turn live checks verified `session/fork` (`forkAtStepIndex`), `session/rewind` (`RevertToCascadeStep` with `conversationOnly:true` + `session_rewound`), `session/archive` and `session/unarchive` (`UpdateConversationAnnotations` `archived:true|false` with `session/list` `exclude|include|only` filtering), and cold `session/resume` with `replayFrom` (`GetCascadeTrajectorySteps` → `replay_complete`).
- **Title and quota — `session/set_title`, `quota/status`, `quota/status_update`.** On **1.6.4** `agy acp --process-per-session`, configuring `.gemini/antigravity-cli/annotations/{session_id}.pbtxt` under `overlay.session_files` isolates new-session `.pbtxt` writes inside the ephemeral overlay (lost on exit, per `overlay_stage` invariants), whereas resumed sessions—and brand-new sessions without that `session_files` entry, including on `roger acp cascade`—create/merge persistent `annotations/{sid}.pbtxt` via `UpdateConversationAnnotations` (`mergeAnnotations:true`), preserving `last_user_view_time` and `marked_as_unread` across exit. On **1.6.4**, explicit `quota/status` without inference (`RetrieveUserQuotaSummary`) matched the 4-pool `quota/status_update` snapshot (`gemini-weekly`, `gemini-5h`, `3p-weekly`, `3p-5h`), and v1→v2 upgraded `initialize` now initializes `acp/account.rs` so `quota/status_update` notifications are delivered. **Next:** verify quota reset transitions on a live turn.
- **Tools and questions.** On 26 December 2026 a disposable ACPv2 host used `agy server run` 1.6.4 through Cascade. Roger allowed and denied real writes locally. Native questions reached the host after the invocation stopped. Both single and multiple selections reached the same conversation as new input. The older claim that MCP elicitation had no callers was incorrect: an independent request received an immediate cancellation, but MCP 2026-07-28 `input_required` produced a real URL request and matching completion after a loopback submission. [Setup and limits](agy.md#native-questions-and-approvals). [Stopping a running host tool](effects.md#antigravity-selective-tool-cancellation) left the queued sibling on its original ID. It reported progress and completed. The two loans did not run simultaneously.
- **Updates — `session/prompt`, `session/update`.** The configured bridge shrank **8,742 → 3,067** tokens on `/compact` at matched answer boundaries and queued overlapping prompts. **Next:** compare native key retries across a cold reconnect and record a naturally failed model turn’s final state.

## Grok Build

- **2.0.25 (`d45bc0d81417`), 25 December 2026 — title, delete, options and history.** Short disposable-host controls through Roger. With `mapper:"title"`, `session/set_title` called `_x.ai/session/rename {sessionId,title}`; `session_info_update` preceded `{"success":true}`, fresh `session/list` and `session/resume` (`_meta["x.ai/sessionDetail"].title`) agreed, inactive rename worked, blank/control titles returned `-32602`, and unknown IDs mapped `-32600` `"session not found: <id>"` to `-32002`. With `mapper:"delete"`, `session/delete` called `_x.ai/session/delete {sessionId}`, emitted `_x.ai/sessions/changed` (`removed:[id]`) and `_x.ai/agent_host/session_ended`, purged Roger's saved index/receipts on `{"success":true}`, omitted the session from fresh `session/list`, and caused `session/resume` to fail (`FS_NOT_FOUND`). With `mapper:"options"`, unbound `session/options {cwd}` queried `_x.ai/models/list {}` read-only (60 models + active model `reasoningEfforts`, `session/list` left empty). `session/load` with `_meta["x.ai/session/excludeTurns"]:true` issued a backwards cursor (`18383716564993469246:2`); `_x.ai/session/turns/list` (`limit:1`) recovered both turns in order and rejected a bogus cursor (`-32602`). Configured tip fork (`_x.ai/session/fork`) loaded a distinct child with both turns whose follow-up diverged cleanly from the parent; binary decompilation also recovered `ForkSessionRequest.targetPromptIndex` (`u32`) for cursor-cut forks. `_x.ai/session/info` returned live metadata while open, but returned identical `{}` for unknown UUIDs and unloaded sessions without prompts (deferred for `session/status`).
- **2.0.25 — rewind and quota.** No `cursor_update` grant is synthesized yet, so ACP `session/rewind` returned `-32602` at `acp/work.rs`. Native `_x.ai/rewind/execute` with `_x.ai/rewind/points`'s second `messageId`, `mode:"conversation_only"` and `force:false` returned `success:false` and kept both turns; `force:true` removed the second turn, invalidated the old page cursor, and left the file witness and forked child intact. Unlike **2.0.21** (`0.0`), `_x.ai/account/usage {}` without inference on **2.0.25** returned live weekly `planUsage` (`54.67%`, `resetsAtMs`), matching Roger's `quota/status` and post-turn `quota/status_update` (`onDemand` is not yet projected). `_x.ai/commands/list {}` returned 10 slash commands read-only. **Next:** bind `_x.ai/rewind/points` to anchored `cursor_update` grants, pass `mode:"conversation_only"` and `force:true` on rewind, test `targetPromptIndex` fork cuts, and project `_x.ai/commands/list` into `availableCommands`.
- **Tools and intervention — `mcp/message` (both forms), `session/request_permission`, `tool_call/cancel`, `terminal/cancel`.** Binary decompilation of **2.0.25** confirmed `McpServer` (`Http`/`Sse`/`Stdio`) still has no `Acp` variant; Roger's stdio loan (`lend.rs`) executes real host tools (**0/28** shared the donor echo's tool-call ID). Binary allowlist inspection uncovered `x.ai/mcp/elicit` + `x.ai/mcp/elicit_complete` alongside `x.ai/task/{list,kill}`, `x.ai/terminal/{list,kill}`, `x.ai/subagent/cancel` and `x.ai/background_work/{list,kill}`. **Next:** probe `task/kill` and `terminal/kill` with a running sibling, check `x.ai/mcp/elicit`, and correlate hook/echo call IDs.
- **Prompt, steering and compaction.** `_x.ai/interject` returned `queued` during shell work and altered the answer (admission is not yet tied to an insertion event). Native `/compact` reduced input on matched recall. A provider refusal arrived as `-32602` with details in `data.message`. **Next:** correlate interjection insertion, verify model switch readback across turns, and recheck live error display on a natural refusal.

## Kimi Code

- **Saved sessions — `session/resume`, `session/fork`, `session/delete`, `session/set_title`, `session/archive`.** On **2.11.0**, `kimi acp` (`server.ts` embedded bundle) handles 15 methods (`authenticate`, `logout`, `session/{new,load,resume,list,close,delete,fork,setMode,setConfigOption,prompt,set_model,cancel}` and `_session/steering`). `listSessions` reads `params.cwd` only and silently ignores `cursor`. `session/delete` removed the session directory from `sessions/`, appended `{"deleted":true}` to `session_index.jsonl`, omitted the row from `kimi acp` and Roger `session/list` (`synthesis.rs` now purges `state_dir/sessions` and receipts on delete), and denied `session/resume` (`-32602` direct, `-32002` with `data.sessionId` through Roger). Standard `session/set_title` is absent (`-32601`). Over ephemeral KAP (`kimi web --port 0 --no-open --json`), `POST /api/v1/sessions/{id}/profile` while ACP held the session returned `40931` (`SessionLockService` exclusive lock); immediately after ACP `session/close` (on the same open connection) the KAP `POST` succeeded (`code:0`), and `GET /api/v1/sessions/{id}` (`GET .../profile` is 404 on 2.11.0) plus fresh `kimi acp` and Roger `session/list` agreed on the new title (note `kimi web` holds its acquired writer lock until stopped). Single-session KAP `POST /api/v1/sessions/{id}:archive {}` returned `{"archived":true}` and hid the session from `kimi acp session/list` while `kimi acp session/resume` continued to work; `POST /api/v1/sessions/{id}:restore {}` restored it to `session/list`. **Next:** check two-turn cold replay and fork divergence on 2.11.0, and test a short-lived closed-session KAP helper for title and archive/unarchive that releases its lock immediately.
- **Tools and questions — `mcp/message` (both forms), `session/request_permission`, `elicitation/create`, `elicitation/complete`, `tool_call/cancel`, `terminal/cancel`.** `kimi acp` drops `type:"acp"` MCP declarations; Roger's stdio loan (`lend.rs`) executes real host edits and writes (**0/20** shared the donor echo's tool-call ID). In the installed 2.11.0 bundle (SHA-256 prefix `6c2beb8e2c9aa8f5`), `handleQuestion` calls `this.conn.createElicitation` when `elicitationForm` is set and falls back to `request_permission` on error. This is a code path, not proof of form delivery. `TaskStop` is an internal plan-mode tool name rather than an ACP/KAP RPC (KAP exposes whole-session `:cancel` and `agents/{id}:close`). **Next:** test KAP `interactions` (`question`/`answers`) and `agents/{id}:close` with a running sibling, and correlate donor tool-call IDs.
- **Prompt, steering, configuration and meters.** On **2.11.0** with hooks enabled, follow-up prompts during `/compact` were held and delivered in order; compaction shrank **34,944 → 11,315** tokens at answer boundaries, and Escape did not cancel compaction. `_session/steering` (`acpSession.steer(params.prompt)`) is present in 2.11.0's ACP server. Context occupancy is reported per turn; no account-level quota RPC exists in 2.11.0 ACP or KAP. **Next:** probe `_session/steering` during an active tool turn, verify explicit model switch readback, and observe a naturally failed ACP turn through settlement.

## Remaining checks across Antigravity, Grok and Kimi

- **`providers/list`, `providers/set`, `providers/disable`:** no model-provider mutation RPC exists on these three donors (`agy` `ListPluginAuthProviders` manages IDE plugin auth, not LLM gateways; Kimi KAP `GET /api/v1/models` exposes a read-only `{provider, model}` inventory). Start with read-only inventory or config-file staging on disposable profiles.
- **`session/archive`, `session/unarchive` on Grok:** Antigravity 1.6.4 (`UpdateConversationAnnotations` `archived:true|false` on `cascade`) and Kimi 2.11.0 KAP (`:archive`/`:restore`) are now verified; Grok 2.0.25 `x.ai/*` exposed no archive/unarchive handler.
- **Grok and Kimi `elicitation/create` and `elicitation/complete`:** test Grok `x.ai/mcp/elicit` + `elicit_complete` and Kimi KAP `interactions` with a real form/URL fixture; permission replies are not elicitation results.
- **Kimi `session/rewind`:** binary inspection of 2.11.0 found no conversation-rewind handlers; fork + delete does not preserve session identity.
- **Configured launch recipes:** see [agy.md](agy.md), [claude.md](claude.md), [codex.md](codex.md), [grok.md](grok.md), [kimi.md](kimi.md), and [muse.md](muse.md).

Reader references: [Pi-ACP coverage notes](https://github.com/JangKLabs/pi-acp/blob/main/docs/acp-coverage.md); [Antigravity conversations](https://antigravity.google/docs/cli/conversations) and [MCP](https://antigravity.google/docs/cli/mcp); [Grok CLI](https://docs.grok.com/build/cli/reference) and [headless scripting](https://docs.grok.com/build/cli/headless-scripting); [Kimi ACP](https://moonshotai.github.io/kimi-code/en/reference/kimi-acp), [provider configuration](https://moonshotai.github.io/kimi-code/en/configuration/providers), and [Kimi source](https://github.com/MoonshotAI/kimi-code) (release 2.11.0, `packages/acp-server/src/server.ts`, `session.ts`). Roger source: [sidecar RPCs](../src/sidecar.rs), [Cascade operations](../src/cascade/mod.rs), [stdio loan](../src/lend.rs), and [local peer regressions](../../../tests/acp_synthesis.rs). Source and fixture results are not live donor evidence.
