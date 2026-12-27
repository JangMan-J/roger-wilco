# Wire a new harness to Roger ACP

If the harness supplies models, it is a **donor**. Add a local target, then prove that the host can use it through `roger acp open`. If you are writing the **host** instead, start at [Drive the connection](#4-drive-the-connection) with an existing target.

The host starts Roger. Roger starts and supervises the donor, directly or through an adapter. Local `list` and `open` do not need `wilco`. `acp` and `acpx` are CLI aliases. The host speaks ACPv2 even when the donor does not.

## 1. Choose the smallest route that works

| What the installed harness speaks | What to put in the target |
| --- | --- |
| ACP over stdio | Launch the executable directly. `acp_version: 1` is the default minimum: Roger offers v2 first and can translate v1. Use `2` to require v2. |
| A protocol Roger already translates | Set `command` to `roger`, `acp_version` to `2` and `args` to `["acp", "<adapter>", …, "--", "<program>", …]`. Match the protocol, not the product name. |
| ACP plus vendor operations | Check whether `vendor_rpc`, `wire_events`, `setup_meta`, hooks or a declared `sidecar_rpc` express the missing effect. Check the supported mappings before adding one. |
| A different native service | [Add a translator](#5-when-a-new-translator-is-needed) only for behavior the other routes cannot carry. A terminal UI or an MCP tool server alone is not an ACP agent. |

The four translator commands are `msp`, `cascade`, `appserver` and `streamjson`. For example, the `streamjson` launch uses `"command":"roger","args":["acp","streamjson","--","<donor-executable>"]`. The local `adapter` field is `acp` by default. Do not set it to the translator name. See [routes and trade-offs](equivalence.md) before changing one. Keep alternate routes explicit until the replacement can do their work. A failed native launch is an error, not a reason to start a different program.

### Find the operation before spending a model call

Read the donor page, [prior probes](effects.md), local notes, installed target and staged files. Check `git log --all -S 'methodName' -- crates/roger-acp`, the installed version, help and any generated schemas. Follow the launcher to the actual executable. Record the build hash and the setting, hook or profile that makes the operation available.

For an opaque native donor, use the `opaque-targets` workflow: follow a symbol to its handler and inspect the disassembly before the live call. For example, on the [native Cascade route](agy.md), resolve the handler in the installed build:

```sh
bin=$(command -v agy)
sha256sum "$bin"
diego info "$bin"
diego search "$bin" 'StartCascade$'
# Select the service implementation rather than a client declaration or stub.
diego disasm "$bin" -e 'language_server\.\(\*Server\)\.StartCascade$'
```

On 1.6.4 (SHA-256 prefix `043f28fec0cb2dcf`), `(*Server).StartCascade` calls `rcBackendForStartCascade`. That points to routing, not proof that a conversation was created. Look for the returned conversation ID and use it. For a script or bundled application, follow the module dispatch and schema rather than disassembling a generic interpreter. A missing symbol in a stripped build is inconclusive.

Choose one question the evidence has not answered. Prefer a short call through the installed harness to designing a synthetic test. Reuse existing fixtures only for gaps the live path cannot reliably expose, such as which reply wins a race. Keep account data, prompts and raw captures out of commits.

## 2. Register one isolated target

Start in a private directory. This example assumes the donor has a documented `acp` subcommand. Replace the program and arguments with the actual launch you found. `command` is one executable, not a shell expression. Each argument gets its own entry.

```sh
umask 077
lab=$(mktemp -d)
mkdir "$lab/work" "$lab/state"
export ROGER_ACP_CACHE="$lab/catalog.json" XDG_STATE_HOME="$lab/state"
config="$lab/targets.json"
id=trial
```

Save this as `$config`:

```json
{
  "targets": [{
    "id": "trial",
    "harness_label": "Trial agent",
    "transport": "local",
    "acp_version": 1,
    "command": "my-agent",
    "args": ["acp"],
    "subagents": false,
    "permission_policy": "deny"
  }]
}
```

This isolates the catalog, cache and [Roger records](../src/records.rs), **not** the donor’s home or account. `XDG_STATE_HOME` can also change where the donor looks for state. Before launching, choose a disposable workspace and an authorized test profile. Isolate writable daemon state, locks, plugins and indexes using the donor's profile options or a supported overlay. Keep a way to remove sessions you create. A local deny policy only rejects operations that ask. Check the donor’s own execution permissions separately. `open` disables subagents by default. Also use the donor’s own switch where available.

To rehearse with an installed target instead, copy just its full entry into the private catalog. Preserve `env`, hooks, overlays, filters and the target ID. For instance, with an existing `agy` entry:

```sh
id=agy
source_config=${ROGER_ACP_CONFIG:-${XDG_CONFIG_HOME:-$HOME/.config}/roger-acp/targets.json}
jq -e '{targets:[.targets[] | select(.id=="agy")]} | select(.targets|length==1)' \
  "$source_config" > "$config"
```

For this example, keep `--home-overlay --agent-name bridge -- agy server run`, the staged `bridge.md` and `excludeDefaultComponents: true` together. A missing bridge should fail discovery rather than launch `agy acp`.

Do not use a production catalog as the output file. Within one catalog a later `(id, acp_version)` replaces the earlier entry, and `open` prefers the higher version for the same ID. Give side-by-side routes different IDs. A renamed target may lose ID-specific behavior, including tool lending.

## 3. Discover a model, then open it

Run the commands in the same shell, from the disposable workspace.

```sh
cd "$lab/work"
roger acp list --config "$config" --target "$id" --json --no-probe
roger acp list --config "$config" --target "$id" --json --refresh > "$lab/list.json"
jq '{models: [.models[] | {key,agent_default}], unprobed_targets, auth_required}' "$lab/list.json"
```

`--no-probe` reads pinned and cached entries. An empty first result is normal. `--refresh` can launch the donor, create sessions and exercise optional operations. Check stderr for ignored fields and refusals. A private `--config` alone does not redirect the catalog cache. Do not invent model IDs or treat `--candidate` as a successful selection.

If `auth_required` lists the target, resolve sign-in separately before testing inference. Select a returned `key` verbatim, including any additional slashes. This example selects the first explicit model. Check the key before starting it. If there is no such row, check for an agent default below.

```sh
key=$(jq -er 'first(.models[] | select(.agent_default != true) | .key)' "$lab/list.json")
printf '%s\n' "$key"
```

Have the host spawn the following command with stdin and stdout connected. It waits for ACP input, not a shell prompt.

```sh
roger acp open --config "$config" "$key"
```

For a row marked `agent_default: true`, use `roger acp open --config "$config" --agent-default "$id/default"` instead. A model literally named `default` is different. Confirm the effective selection in session settings or donor traffic. A catalog row alone does not prove which model ran.

Leave `models` unset for discovery. Use `allow_models` for exact IDs or `exclude_models` for exclusions (a trailing `*` matches a prefix). The [target definition](../src/catalog.rs) accepts `default_config` values as strings or booleans. Use the option IDs returned by the donor. Check [model selection and setup defaults](../src/open_model.rs) before adding a second selector.

## 4. Drive the connection

Read and write newline-delimited JSON-RPC over stdio. Keep stderr separate. Run the reader while requests are outstanding: the agent may ask the host for tools **before** `session/new` returns. Match replies by sender and original JSON ID, not arrival order. Buffer early updates by session ID.

1. Send `initialize` and wait for successful negotiation. Check `protocolVersion: 2` and `capabilities.session`. Advertise only the client features the host handles.
2. Send `session/new` with an absolute `cwd` and `mcpServers: []` for a basic conversation. For the tool check below, use the declaration instead. Save the returned `sessionId`.
3. Send `session/prompt` with that ID, a fresh `idempotencyKey` and `prompt: [{"type":"text","text":"…"}]`. The returned `messageId` confirms insertion, not completion. Read the answer and tool changes from `session/update` until the foreground state reports its stop reason. Background work can continue.
4. Send `session/close`, read its reply, close stdin and reap Roger. Confirm its owned donor processes exited. Close releases work; it does not promise to erase history.

Example host frames, **not** a batch to pipe into Roger. Replace the workspace and session ID. Wait for the relevant replies between lines.

```jsonl
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"example-host","version":"1"},"capabilities":{}}}
{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/absolute/disposable/work","mcpServers":[]}}
{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"<returned-id>","idempotencyKey":"<fresh-key>","prompt":[{"type":"text","text":"Reply with READY"}]}}
{"jsonrpc":"2.0","id":4,"method":"session/close","params":{"sessionId":"<returned-id>"}}
```

### Lend a host tool over ACP

Look for `capabilities.session.mcp.acp` in the negotiated result. The [MCP-over-ACP RFD](https://agentclientprotocol.com/rfds/mcp-over-acp) is a draft. The **host** assigns an opaque `serverId` when it provides a server. Have the handler ready before sending this in `session/new.params`:

```json
{"cwd":"/absolute/disposable/work","mcpServers":[{"type":"acp","name":"workspace","serverId":"work-1"}]}
```

Use a distinct ID for each distinct registration on a connection. Keep the same ID on messages for that registration. A server ID is not the session ID, tool-call ID, inner MCP `requestId` or outer JSON-RPC `id`.

- **Requests and replies.** Dispatch `mcp/message` by `params.serverId` and `params.method`. Handle `server/discover` when requested, `tools/list` and `tools/call`. An adapter may start with listing. Return the outer request's `id` and exactly one inner result or MCP error. A successful tool reply looks like this:

  ```json
  {"jsonrpc":"2.0","id":"<outer-id>","result":{"result":{"resultType":"complete","content":[{"type":"text","text":"<fresh-marker>"}],"cacheScope":"private","ttlMs":0}}}
  ```

- **Notifications.** These have no outer `id` and receive no reply. For progress, use the active `serverId` and `requestId` and the provided progress token. Separately, `notifications/subscriptions/acknowledged` confirms the accepted event filters for `subscriptions/listen`, not initial tool access. Do not infer subscription support from working progress or vice versa.

For a donor that accepts stdio MCP servers but not ACP transport, inspect [the Unix relay](../src/lend.rs). A local target can opt into its standard profile with `"env":{"ROGER_ACP_LEND_STDIO":"1"}`. Verify the donor can launch the supplied stdio command. The relay rewrites the declaration to `roger acp lend` and retains its ID; its method set is narrower than the RFD. Some built-in target IDs select profiles in [the catalog](../src/catalog.rs). Other adapters implement [native tool declarations](../src/appserver/lent.rs) or an [in-process MCP bridge](../src/streamjson/mcp_bridge.rs). Do not layer the relay over an adapter that already handles the registration.

Offer just `read_marker`. Generate a random word inside the host tool, outside the prompt and workspace. Check the actual call, arguments, reply, tool status and echoed word. In a loan-bearing session, disable duplicate native workspace tools and check the effective tool list. Compare a session without loans so that a session-specific change does not silently remove unrelated tools. Record missing attribution separately: `toolCallId` is optional and two identical calls cannot be distinguished by name or order alone. A successful call is not proof that a progress notification arrived. Inspect both sides of Roger before attributing a missing token to the donor.

### Check control and recovery

- **Authority:** compare the same harmless, review-gated write with local `permission_policy` set to `allow` and `deny` in separate runs. Verify Roger received and answered the request, then check the file. The default is allow-once. No outer approval dialog is required. For a startup ban such as `"tool_policy":{"deny":["run_command"]}`, declare a working deny hook. Roger rejects a ban it cannot enforce. Prefer to leave elicitation off. The target’s `elicitation` values `text` and `forward` select handling, not an off switch. Questions and URL consent are not tool approvals.
- **Questions:** if the route supports detached questions, stop the native question and its invocation before presenting the host form. Keep unrelated work available. A valid answer starts a same-session continuation. In a URL interaction, consent to open the page is not completion. Keep an MCP tool’s input request separate from donor questions.
- **Stops:** hold the tool after it signals that it started. Use `session/cancel` for foreground work, `$/cancel_request` for a pending request, or `tool_call/cancel` for a particular offered tool ID. Check the outcome before closing. Acceptance is not settlement or rollback. See the [two-timer example](../../../tests/acp-coverage/v2/criteria.md#what-are-you-stopping).
- **Cold continuation:** start a fresh Roger process, initialize, then `session/resume` the saved ID with the workspace and current server declarations. Omit the marker tool and ask for the word without supplying it. With `replayFrom: {"type":"start"}`, expect retained history, `replay_complete`, then current `state_update` before success. Without replay, expect current state but no transcript. A new session seeded with a host summary is useful recovery, not proof of resume. The draft says, “A resume without replay synchronizes the session's state, not its conversation.” See `~/wikis/acp/protocol/v2/draft/session-setup.md:188-198,386-391,452-456` (revision `a354936e`).

### Worked example: one loan, then a cold start

On 26 December 2026 a bare ACPv2 host used the installed `roger acp open` with the first discovered key from a private copy of the native `agy` 1.6.4 target. Discovery went from no cached rows to six models. The host numbered frames in both directions, starting at 1 on each connection.

| Connection | Frames | What happened |
| --- | --- | --- |
| First | 3–8 | The host declared `witness` in `session/new`. Roger asked for discovery at 4 and tools at 6. Setup succeeded at 8. A reader waiting only for the setup reply would have blocked. |
| First | 20–30 | A pending read started. Roger called the host at 22. The tool returned a fresh marker at 23, the row completed at 25 and the answer repeated the marker. Foreground work ended at 30. The host closed the session and exited Roger. |
| Fresh process | 3–11 | The host resumed the same ID with replay from the start and no tools. Replay ended at 9, current state arrived at 10 and the reply followed at 11. |
| Fresh process | 12–29 | The next answer recalled the word with no tool call. The host deleted its disposable conversation. |

The [pinned checker](../../../tests/acp-coverage/v2/README.md) saw 10 forms and reported no findings. The fresh word and second answer establish delivery and continuity. This run did not test progress or permissions.

## 5. When a new translator is needed

Use an existing adapter as a map, not a second protocol stack. For a new subprocess protocol:

1. Start in `crates/roger-acp/src/<adapter>/mod.rs` with `async fn run(args: &[String])`. Follow [CLI dispatch](../src/cli.rs) to [an existing entry point](../src/msp/mod.rs) and [the shared ACP boundary](../src/acp/mod.rs). Keep native framing, launch flags, process ownership and event translation together. For a v1 donor, inspect [the existing v1 translation](../src/synthesis.rs) first. Use the existing Rust SDK decoding and [reverse-request handling](../src/acp/reverse.rs).
2. Register the module in [the library](../src/lib.rs) and the subcommand in CLI usage and dispatch. Expose it as `roger acp <adapter> [flags] -- PROGRAM [ARG]...`. Add a local v2 catalog entry, not a new `transport` value. Review `TargetSpec::open_policy`, `is_roger_v2_adapter` and [interaction policy](../src/interaction.rs) for explicit adapter checks. An alias can run the same binary yet miss policy or steering setup.
3. Keep a map from native events to the right session, request and tool IDs. Publish a capability only where the operation works. Preserve optional fields and remove a stale cancellation grant explicitly. Tie exit, cancellation and cleanup to the owned child. Exercise both [discovery](../src/probe.rs) and public `open`; calling the translator directly bypasses catalog behavior. Static files for native discovery are selected by `TargetSpec::discovery_overlay`. Live sessions use [the hook broker](../src/hooks.rs). Do not depend on a live-only `hook_args` value for discovery.

## 6. Decide what failed and ship only what worked

| Observation | Next check |
| --- | --- |
| Works directly, not through `open` | Compare executable, argument boundaries, selected version, target ID, environment, overlay and hook readiness. Discovery can omit live hook arguments. |
| Setup succeeds but a field has no effect | Check stderr, exact union tags, omitted versus null fields, and the next native request. Change one input. |
| A control fails before the first message | Retry on a disposable session after a confirmed insertion and settlement. Compare the grant and actual effect. |
| A saved change disappears on restart | Compare the donor's record and its list index in a fresh process. Do not edit the operator's history to make the test pass. |
| A stop arrived too late | Wait for the next observed start and hold the result. Report a missed window separately from a refusal. |

Capture both directions on the **host–Roger** connection. Save one private JSONL file per connection, each line `{"sender":"client","frame":…}` or `{"sender":"agent","frame":…}` with the unmodified frame. Run from the repo root:

```sh
uv run tests/acp-coverage/v2/measure.py "$first_trace" "$cold_trace"
```

The [checker](../../../tests/acp-coverage/v2/README.md) checks wire behavior, not whether a file changed or a process stopped. Record the host, donor build, route, observed effect, remaining limit and next discriminating check on the donor page. Use the [criteria for all 37 forms](../../../tests/acp-coverage/v2/criteria.md) and [evidence definitions](../design/glossary.md#how-far-we-are). Do not transfer a result between routes.

Remove just the disposable sessions and verify their absence from a fresh listing or isolated store. Keep the traces private. Remove only paths you created, not a wildcard in a shared directory. For Rust changes run `cargo t` at the workspace root and the repository checks. Back up the installed binary and active catalog. Install a changed release with `cargo install --path .`; a catalog-only addition needs no rebuild. Merge the reviewed entry into the existing catalog, validate the whole staged file with `list --config … --no-probe`, then rename it into place on the same filesystem. Preserve permissions and other entries.

Leave the test shell and run `roger acp list --json --target <id> --refresh` and `roger acp open <key>` through the normal host without temporary overrides. Confirm the intended executable, model, tool use, close and cold recovery. If the default route regresses, restore the backed-up files, refresh the affected target and repeat the check.
