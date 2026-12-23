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

[Roger-Wilco v0.1.11](https://crates.io/crates/roger-wilco/0.1.11) ships both binaries: `wilco` runs the local peer and `roger` provides the [CLI](design/implementation.md#41-daemon-and-client-cli-grammar) and [MCP server](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface). Rust programs can embed the [same client library](crates/roger) directly.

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

A client can send `capabilities._meta["roger.toolPolicy"] = {"deny":["tool_name"]}` at initialize. A local target with `hooks.deny_policy` maps exact names through optional `aliases`, supplies its native denial `reply`, and declares either a fail-closed `on_failure` handler or independent `native_settings` denial rules. Roger installs the gate before launching that donor. A target that cannot enforce the requested ban rejects initialize; an empty list adds no gate. This is a tool-name policy, not a sandbox for other tools.

```json
{
  "targets": [
    {
      "id": "agy",
      "harness_label": "Antigravity",
      "transport": "local",
      "command": "agy",
      "args": ["acp", "--process-per-session"],
      "hook_args": []
    }
  ]
}
```

If the target defines `hooks`, Roger appends `hook_args` only for live sessions, replacing `{overlay}` with the session’s overlay directory. Model discovery uses `args` alone. Older `command` arrays and `hooks.extra_args` still work. Put each argument list in one place to avoid duplicates.

To run an agent directly, use `roger acp agent -- PROGRAM [ARG]...`. With `wilco` running, `roger acp serve -- PROGRAM [ARG]...` makes it available to `roger acp connect --local` or `roger acp connect --peer ID32`.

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
  "args": ["acp", "msp", "--", "muse", "serve"],
  "subagents": true
}
```

Use this route for text prompts, live model and reasoning-effort selection, streamed replies and native tool control. Roger offers cancellation while a tool can be manually backgrounded or is already in the background. It waits for the host to accept the stop and report that exact item cancelled. Backgrounding and stopping are separate operations: if the stop fails, the tool may still run. Roger does not interrupt the whole session as a fallback.

The adapter projects native usage facts into ACPv2: per-request token counts on the final idle (the cumulative delta from admission, with reasoning tokens summed separately), context occupancy as `usage_update`, and subscription windows as `quota/status` and `quota/status_update`. A `thought_level` selector maps the model's reasoning tiers to the client's thinking levels. Same-request steering uses the `pi.sameTurnSteering` marker against the running receipt; a stale marker is rejected. Native user-input questions are presented as ordinary text and declined immediately, so the request continues without a modal. `session/list` and `session/set_title` map to native listing and rename. Native todo snapshots become `plan_update`, and subagent items become `subagent_update` on the child session.

This route starts, lists, resumes and forks sessions. `session/resume` replays served inline history as ACP messages and tool updates, marks a `replay_complete` boundary, then reports an idle snapshot; without a `replayFrom` cursor it binds without replaying. `session/fork` binds a new session from a cut point. Setup accepts additional workspace directories, a developer prompt, image prompt blocks, and HTTP or stdio MCP servers (the latter only when the host grants session MCP support). Local catalog opens apply the same one-time permission policy as other targets. It does not attach to a session owned by another live ACP connection.

### Steer a running ACP turn

For a local ACP agent that accepts overlapping v1 prompts, set `"managed_v1_steering": true` on its target. This is an opt-in, not a capability probe. Roger offers only v2, including during discovery and when a client requests v1. A peer may select v1 in its reply unless the route is pinned to v2. A rejected version ends negotiation; a peer rejecting compatibility fields can receive one plain v2 retry. Only a managed connection that selects v1 can negotiate one extra text instruction during a running turn. Hooks, enabled subagents and `managed_read` are incompatible with this setting.

Pi-ACP opens opted-in named models with a separate Roger binding per Pi conversation. Explicit Pi tool, MCP or permission-review settings keep the ordinary route instead. **Agent default** remains unpinned and ordinary. Check `/acpx-options` for the live steering line. Without it, steering stays queued. Follow-ups remain separate turns. Summaries use an independent donor.

Other clients can launch `roger acp open --managed --binding <conversation> <key>`. Set `capabilities._meta["pi.sameTurnSteering"]` to `"messageId/1"` on `initialize` and check for the same value in `capabilities.session._meta` on the reply. Send the extra `session/prompt` with a new `idempotencyKey`, one text block and `_meta["pi.sameTurnSteering"]` set to the **primary** receipt's `messageId`. A late instruction cannot steer the next turn. A confirmed insertion gets its own receipt but shares the primary turn's final idle. Some agents, including Antigravity, finish the first request while the steered answer is still streaming. After that `end_turn`, foreground output for the same session restarts a ten-second wait for the second reply. Catalog and usage updates do not restart it, nor does output after cancellation. If the wait expires, Roger disconnects and records an uncertain outcome. Do not resend the instruction as a fresh prompt.

The final idle carries one set of token counts. Roger uses the primary result when complete, otherwise the steering result if complete. It does not add potentially overlapping counts. If the primary already returned `end_turn` and the remaining request confirms a session-wide cancellation, the idle reports `cancelled`. Cancelling only the instruction leaves the primary result intact.

After a client disconnect, a new writer can resume the live no-loan session by ID and workspace without replay. A different live session, changed workspace or replay cursor is refused. A fresh owner reports the old ID as missing; this permits a new session, not a retry of interrupted work.

## Connect an MCP client

With `wilco` running, start `roger mcp` over stdio. Use the `identity` tool with `action: "list"` to find a local ID. For clients that support event subscriptions in `mcp.json`, this configuration follows new mail:

```json
{
  "mcpServers": {
    "roger": {
      "command": "roger",
      "args": ["mcp", "--id", "<64-hex-local-id>"],
      "subscribe": ["roger.mail"]
    }
  }
}
```

`--id` supplies a default for events only. To follow multiple identities, pass `arguments.id` in each subscription instead. Use `cursor: "0"` to include mailbox history. Reading an event does not acknowledge delivery.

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
