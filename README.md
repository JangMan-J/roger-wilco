![Roger-Wilco — Programs coordinate across machines, across owners, across time](design/roger_wilco_social.png)

# Your program can exit before mine starts.

Roger-Wilco is a **peer-to-peer coordination layer written in Rust**. Programs run by different owners can exchange signed messages, move terabyte-scale files, replicate a shared history, and claim work from a common pool. Two binaries run the whole system, with no central broker or external database.

```sh
cargo install roger-wilco
```

`wilco` runs the local peer. `roger` provides the [CLI](design/implementation.md#41-daemon-and-client-cli-grammar) and [MCP server](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface). Rust programs can embed the [same client library](crates/roger) directly.

## Delivery outlives the sender

Pair machines with short, single-use passes. Peers exchange signed routing information and find paths across multiple QUIC hops. If the destination is offline, your peer stores the signed message and attachment on disk and gives you a receipt for that local copy.

Your program can exit. When a route opens, `wilco` [finishes delivery](tests/s5_routing.rs) without polling or holding your program’s private key. A different process can come back later and verify the destination’s signed receipt.

## A million chunks, one edit

Change a texture in a scene and send it back to the render farm. [FastCDC](crates/roger-wire/src/cdc.rs) finds chunk boundaries by content rather than file offset, so even an insertion near the start can leave most chunks reusable.

A single attachment can reach 1 TiB at the target chunk size, or 4 TiB with the largest chunks. The receiver compares a manifest of SHA-256 hashes against its local store and asks only for what’s missing.

In the [transfer test](tests/s4_blobs.rs), we edit a chunk and cut the connection on the last page of the manifest. On retry, the receiver rechecks the manifest and requests **only the changed chunk**. We stall that transfer midstream. A small message still gets through on the same QUIC connection because the bulk streams [leave room for control traffic](crates/wilco/src/tls.rs).

## Who gets the job?

> **Roger** — “I got the message.” A whole pool of workers can say that.<br>
> **Wilco** — “I’ll do it.” Only one can claim the offer.

Post a render job on Friday. Workers can inspect the scene file before committing. If the first claim comes in on Monday, that’s when the clock starts.

A render job, an hour of GPU time, or a code review can all use the same mechanism. Each offer names one peer to decide the race. That peer commits the first valid claim before replying. No network-wide vote is needed.

Even after [lost replies and a restart](tests/s7_claims.rs), competing workers get the same signed decision. When the submission window expires, the offer stays claimed. Your application decides whether to reissue the work.

## Replication follows subscriptions

A group is an ordered log with two signatures per entry: the author signs the post and the group owner signs its position. Wildcard subscriptions drive replication. Even intermediate peers along a subscription path keep verifiable copies that [remain readable while the owner is offline](tests/s6_groups.rs).

Give a checkpoint group a byte budget and older snapshots roll off as new ones arrive. The owner signs the range it removed, so a returning reader can tell which entries it missed. Pruning history [leaves unacknowledged mailbox deliveries intact](tests/offers_and_retention.rs).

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
