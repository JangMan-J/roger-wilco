<p align="center">
  <img src="design/roger_wilco_banner.png" width="60%" alt="Roger-Wilco — Programs coordinate across machines, across owners, across time">
</p>

# Your program can exit before mine starts.

<div align="center">

**English** · [简体中文](README.zh-CN.md)

</div>

Roger-Wilco is a **peer-to-peer coordination layer written in Rust**. Programs run by different owners can exchange signed messages, move terabyte-scale files, replicate a shared history, and claim work from a common pool. Two binaries run the whole system, with no central broker or external database.

```sh
cargo install roger-wilco
```

Run the same command to upgrade `roger` and `wilco` together. If both are up to date, Cargo leaves them in place.

Prebuilt binaries for Linux and macOS (x86_64 and aarch64) ship with each GitHub release, so [cargo-binstall](https://github.com/cargo-bins/cargo-binstall) skips the compile:

```sh
cargo binstall roger-wilco
# or without crates.io metadata:
cargo binstall --git https://github.com/JangMan-J/roger-wilco roger-wilco
```

To pin the tools per-project with [cargo-run-bin](https://github.com/dustinblackman/cargo-run-bin), add this to your `Cargo.toml` and run `cargo bin roger` / `cargo bin wilco` (uses cargo-binstall when installed, so no compile):

```toml
[package.metadata.bin] # or [workspace.metadata.bin]
roger-wilco = { version = "0.1.9", bins = ["roger", "wilco"], locked = true }
```

[Roger-Wilco v0.1.13](https://crates.io/crates/roger-wilco/0.1.13) ships both binaries: `wilco` runs the local peer and `roger` provides the [CLI](design/implementation.md#41-daemon-and-client-cli-grammar) and [MCP server](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface). Rust programs can embed the [same client library](crates/roger) directly.

## Delivery outlives the sender

Pair machines with short, single-use passes. Peers exchange signed routing information and find paths across multiple QUIC hops. If the destination is offline, your peer stores the signed message and attachment on disk and gives you a receipt for that local copy.

Your program can exit. When a route opens, `wilco` [finishes delivery](tests/s5_routing.rs) without polling or holding your program’s private key. A different process can come back later and verify the destination’s signed receipt.

## A million chunks, one edit

Change a texture in a scene and send it back to the render farm. [FastCDC](crates/roger-wire/src/cdc.rs) finds chunk boundaries by content rather than file offset, so even an insertion near the start leaves it mostly reusable.

Robust file transfer methods support moving multi-TiB files between peers. The receiver compares a manifest of SHA-256 hashes against its local store and asks only for what’s missing.

In the [transfer test](tests/s4_blobs.rs), we edit a chunk and cut the connection on the last page of the manifest. On retry, the receiver rechecks the manifest and requests **only the changed chunk**. We stall that transfer midstream. A small message still gets through on the same QUIC connection because the bulk streams [leave room for control traffic](crates/wilco/src/tls.rs).

## Who gets the job?

> **Roger** — “I got the message.” A whole pool of workers can say that.<br>
> **Wilco** — “I’ll do it.” Only one can claim the offer.

“Fix the parser without changing its public API.” Bundle that brief, a failing test, and a snapshot of your worktree into a single blob. Attach it to a signed offer.

Segmented groups arranged in the Usenet configuration allow you to open the offer while Roger posts a compact listing to the group’s board. People [several hops away](tests/s11_offers_and_retention.rs) can browse it without subscribing. Workers can watch for new listings without downloading the files.

The peer hosting the offer keeps the blob while the offer is open and through the claimant’s submission window. A worker can inspect the snapshot before claiming the job, make the fix in a local copy, and send back a patch **without access to your machine**.

The same board can list a translation job with a subtitle track or a GPU benchmark with a model checkpoint. Each offer’s host records the first valid claim before replying. That’s when the clock starts. Even after [lost replies and a restart](tests/s7_claims.rs), competing workers get the same signed decision. Expiry doesn’t reopen the offer.

## Replication follows subscriptions

A group is an ordered log with two signatures per entry: the author signs the post and the group owner signs its position. Wildcard subscriptions drive replication. Even intermediate peers along a subscription path keep verifiable copies that [remain readable while the owner is offline](tests/s6_groups.rs).

A group keeps its full history. Mailbox delivery and group history have [independent lifetimes](tests/offers_and_retention.rs): acknowledging a snapshot from your mailbox leaves the group's copy available to the next worker.

## Connect an ACP client

Run `roger acp list --json` to get model keys. Add `--target <id>` to list and probe only that target, or `--no-probe` to read pinned and cached rows without launching agents. Concurrent probes merge their results after setup. If the cache writer stays busy for 250 ms, Roger returns the live rows without updating the cache. Launch `roger acp open <key>` as the client's stdio process, then select the model in the ACP session. Local targets work without `wilco`. Roger reads `~/.config/roger-acp/targets.json` unless `ROGER_ACP_CONFIG` points elsewhere.

Clients with an exact model ID from their own catalog can run `roger acp list --json --target <id> --candidate <model>`. On an uncached local target, Roger checks the target’s filters without launching the agent. The optional `candidate` is separate from `models`: it still needs confirmation in the live session. It does not populate the cache or override pinned or cached lists.

If a local agent opens a session without listing models, the picker shows **Agent default**. For a row marked `agent_default: true`, use `roger acp open --agent-default <target>/default`. This keeps the agent’s own selection even if it later offers a model literally named `default`. Pi-ACP saves that choice as `ACPx/@agent/<target>`, separate from `ACPx/<target>/default`. When the same target gains models, the JSON catalog keeps its previous choice in `restore_agent_defaults` for exact lookups, outside the picker. `/acpx-options` shows the live settings and `/acpx-command` lists the guest’s commands. Both work before the first prompt.

For local targets, put the executable in `command` and each argument in its own `args` entry. Roger passes the strings directly, without shell splitting.

On a local target, `"permission_policy": "deny"` tells Roger to reject one-time approval requests. The default, `"allow"`, selects allow-once. Roger answers locally. This controls operations that ask for approval, not tools that run without asking. See the [native Antigravity checks](crates/roger-acp/donors/agy.md#native-questions-and-approvals) for the required donor settings and interactive questions.

A client can send `capabilities._meta["roger.toolPolicy"] = {"deny":["tool_name"]}` at initialize. A local target with `hooks.deny_policy` maps exact names through optional `aliases`, supplies its native denial `reply`, and declares either a fail-closed `on_failure` handler or independent `native_settings` denial rules. Roger installs the gate before launching that donor. A target that cannot enforce the requested ban rejects initialize; an empty list adds no gate. This is a tool-name policy, not a sandbox for other tools.

```json
{
  "targets": [
    {
      "id": "my-agent",
      "harness_label": "My Agent",
      "transport": "local",
      "command": "my-agent",
      "args": ["acp"]
    }
  ]
}
```

For Antigravity, copy the [complete `agy` target](crates/roger-acp/donors/agy.md#target). It runs `agy server run` through `roger acp cascade`. The same page has a secondary `agy acp` target; Roger uses it only if you configure it. The target stages a `bridge` agent that keeps Antigravity’s own workspace tools out of the session. If Antigravity does not report that agent, Roger returns an error instead of opening the session. Keep the ID `agy`, because tool lending depends on it.

If the target defines `hooks`, Roger appends `hook_args` only for live sessions, replacing `{overlay}` with the session’s overlay directory. Discovery omits `hook_args`. For Cascade with `--home-overlay` and `--agent-name`, it stages the same static files without starting the hook service. Older `command` arrays and `hooks.extra_args` still work. Put each argument list in one place to avoid duplicates.

To run an agent directly, use `roger acp agent -- PROGRAM [ARG]...`. With `wilco` running, `roger acp serve -- PROGRAM [ARG]...` makes it available to `roger acp connect --local` or `roger acp connect --peer ID32`. Both also accept `--target ID`. With neither a target nor a program they use `ROGER_ACP_AGENT`, and stop with an error if it is not set.

### Connect an MSP host

`roger acp msp -- PROGRAM [ARG]...` starts a fresh MSP stdio host and serves ACPv2 on stdin/stdout. To keep an existing ACP route, give the new local target a different ID. For example:

```json
{
  "id": "muse-native",
  "harness": "muse",
  "harness_label": "Muse Code",
  "transport": "local",
  "acp_version": 2,
  "command": "roger",
  "args": ["acp", "msp", "--client-hooks", "--", "muse", "serve",
           "--trust-workspace", "--disable-write", "--disable-shell",
           "-c", "agents.execution_capacity=1", "-c", "run.workflow_trigger_mode=\"off\"",
           "-c", "run.subagent_delegation_mode=\"off\"", "-c", "tools.web_search.mode=\"off\"",
           "-c", "tools.web_fetch.enabled=false", "-c", "run.reminder_roster=[]"],
  "env": {"MUSE_NO_AUTO_UPDATE": "1"},
  "subagents": false,
  "elicitation": "forward"
}
```

Use this example only in a trusted workspace. With `--client-hooks`, Roger rejects initialization unless Muse grants the experimental API and acknowledges the tool hook. Plain MSP and direct `muse acp` are still available explicitly, without this guard.

Use this route for text, images and resource links. Roger passes a link as a text reference without opening its URI. Setup accepts extra workspace directories, a developer prompt, and HTTP or stdio MCP servers when the host grants session MCP support. Local catalog opens apply the usual one-time permission policy.

Ordinary prompts wait in arrival order while work runs. Reusing an `idempotencyKey` joins the pending submission or returns its original receipt. For durable sessions Roger records the key digest and native command ID under its private state directory. If an interrupted submission cannot be verified on resume, Roger reports an error rather than repeating it. Explicit `roger.sameTurnSteering` targets the running receipt instead of joining the queue. Cancel and close discard held prompts.

`session/resume` restores current state. Request `replayFrom: {"type":"start"}` for retained messages, tool calls, public thought summaries, compactions and any plan supplied in the snapshot. Replay ends with `replay_complete` before the current state. Missing history is an error. `session/fork` binds a new session. `session/list` supports a workspace filter and opaque page cursors. `session/set_title` uses the stored name; the host can refuse to rename a session it has unloaded.

The MSP host needs a tool preset that offers questions. For example, `muse serve --preset native-basic` offers `request_user_input`; `--preset empty` does not. For a native question Roger interrupts the waiting work. A client with form support receives `elicitation/create` after the work ends. An accepted answer starts a new prompt containing the question and answer. Other clients see the question as text and can reply with their next prompt.

The model and `thought_level` selectors apply to the session. Roger reports request token counts at completion, context occupancy in `usage_update`, and subscription windows through `quota/status` and `quota/status_update`. Native todo lists and child agents produce `plan_update` and `subagent_update`.

Roger offers tool cancellation while a tool can be manually backgrounded or is already in the background. It waits for both stop admission and cancellation of that item. If the stop fails, the tool may still run. Roger does not interrupt the whole session as a fallback.

### Steer a running ACP turn

Set `capabilities._meta["roger.sameTurnSteering"]` to `"messageId/1"` on `initialize` and check for the same value in `capabilities.session._meta` on the reply. Send the extra `session/prompt` with a new `idempotencyKey`, one text block and `_meta["roger.sameTurnSteering"]` set to the **primary** receipt's `messageId`. A late instruction cannot steer the next turn. A confirmed insertion gets its own receipt but shares the primary turn's final idle. Some agents, including Antigravity over `agy acp`, finish the first request while the steered answer is still streaming. After that `end_turn`, foreground output for the same session restarts a ten-second wait for the second reply. Catalog and usage updates do not restart it, nor does output after cancellation. If the wait expires, Roger disconnects. Do not resend the instruction as a fresh prompt.

The final idle carries one set of token counts. Roger uses the primary result when complete, otherwise the steering result if complete. It does not add potentially overlapping counts. If the primary already returned `end_turn` and the remaining request confirms a session-wide cancellation, the idle reports `cancelled`. Cancelling only the instruction leaves the primary result intact.

When the client disconnects, Roger stops the local agent. Opening again starts a new process.

## Connect an MCP client

With `wilco` running, add this entry to a host that supports event subscriptions in `mcp.json`. Set `ROGER_HARNESS` to the name you want other participants to see. Hosts that pass only `PATH` to child processes also need the directory settings below.

```json
{
  "mcpServers": {
    "roger": {
      "command": "roger",
      "args": ["mcp", "--ephemeral"],
      "env": {
        "HOME": "${HOME}",
        "XDG_RUNTIME_DIR": "${XDG_RUNTIME_DIR:-}",
        "ROGER_HARNESS": "editor"
      },
      "subscribe": ["roger.mail"]
    }
  }
}
```

Each stdio session gets a fresh mailbox, for example `editor-project` or `editor-project-2`. Use the `who` tool to find recipients, then call `send` with `to: "sam@laptop"` and `body`. Mail arrives by push. Save your work before calling `ack`: reading an event does not acknowledge delivery. On EOF, Roger removes the session mailbox unless another session, a locked store, pending outbound work or unacknowledged mail prevents removal.

For a persistent mailbox, run `roger identity use sam` and replace `--ephemeral` with `--id sam`. Both modes supply a default for tools and subscriptions. Set `arguments.id` to select another identity or `cursor: "0"` to include history.

From a shell, use `roger who --reconnect` to retry admitted peers. `roger who --nearby` probes SSH config hosts and online devices in your Tailnet account via noninteractive SSH. Use `roger join --ssh HOST --alias laptop` to pair one, or `roger join --nearby` to pair the reachable unpaired hosts. To wait for one delivery, run `roger --as sam inbox --listen --once`.

**Deletion:** `roger identity remove sam` deletes the key and local history. `--force` also discards unacknowledged mail. Unfiltered `roger identity prune` removes all eligible disconnected identities, including persistent ones. Narrow it with `--nick NAME` or `--unused-for 7d`.

The [MCP adapter](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface) also serves group articles, resource and task notifications, and three guides: `roger-mail`, `roger-groups` and `roger-offers`. For HTTP, `roger mcp --http 127.0.0.1:0` prints the endpoint. Use it only where local processes can be trusted with the same files and keys as Roger. It has no bearer-token check.

## Pull the plug

**Store before act. Sign before delivery. Record before reply.**

| What we interrupt | What survives |
| --- | --- |
| [Stop a recipient](tests/s3_custody.rs) between saving a message and acknowledging it. | It recovers the pending acknowledgment without duplicating the message. |
| [Disconnect an MCP reader](tests/s9_mcp.rs) after event 12. Publish 13 and 14 while it’s gone, then 15 during reconnect. | The reader crosses from replay to live push and gets 13, 14, 15 in order, once each. |
| [Kill both peers and delete the worker’s files](tests/s10_pool.rs) after it sends a request for item 21. | With one peer back online, a replacement restores the checkpoint through item 20 and looks up the outcome of 21 without repeating the request. |

## Who do you trust?

Peers authenticate each other over encrypted links. Ed25519 signatures let recipients verify the author across multiple relays and key rotations. Encryption is hop by hop: peers that forward or store a payload can read it unless you encrypt it first.

---

[Design principles](design/kernel.md) · [Protocol](design/protocol.md) · [Implementation](design/implementation.md) · [Glossary](design/glossary.md) · [Design decisions](design/defense-ledger.md) · MIT
