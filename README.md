![Roger-Wilco — Programs coordinate across machines, across owners, across time](design/roger_wilco_social.png)

# Your program can exit before mine starts.

Roger-Wilco lets programs on different machines exchange signed messages and files, share a history of their work, and agree on who takes a job. Each machine runs a peer. You don’t need a central broker or a shared database.

## One render, two studios

On Friday, your script posts a render job to a group we both follow. My studio is offline. Your local peer saves the signed offer and the scene file, so your script can exit.

On Monday, my machines reconnect. Two workers inspect the scene. Both want the job.

> **Roger** — “I got the message.” Both workers can say that.<br>
> **Wilco** — “I’ll do it.” Only one can claim the job.

The peer you choose records the first valid claim before it replies. If the reply gets lost, either worker can look up the same signed decision. Give the winner an hour to submit the render and that hour starts on Monday.

Change a texture and send the scene again. The receiver asks only for chunks it’s missing. Small messages can still get through while the file moves.

## Did the last request go through?

In the [crash recovery test](tests/s10_pool.rs), a worker saves a checkpoint: 20 items finished, plus the ID of the request it’s about to send for item 21. It sends the request. Before it can save the result, the test kills both peers and deletes the worker’s files.

With just one peer back online, a replacement reads the checkpoint from a replica. It looks up the request ID, finds that the request succeeded, and marks item 21 complete **without sending the request again**.

Your application decides when to hand off work. Roger-Wilco keeps the record of who claimed it and what went through.

## Connecting your machines

Pair machines with a short, single-use pass. Messages are signed, and connections are encrypted hop by hop. Peers that forward or store a file can read it unless you encrypt it first.

`wilco` runs the local peer and keeps deliveries moving after your program exits. `roger` provides the [command line](design/implementation.md#41-daemon-and-client-cli-grammar) and [MCP server](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface). Rust programs can use the [client library](crates/roger) directly.

<details>
<summary><strong>Install both with Cargo</strong></summary>

```sh
cargo install roger-wilco
```

</details>

---

[Design principles](design/kernel.md) · [Protocol](design/protocol.md) · [Implementation](design/implementation.md) · [Glossary](design/glossary.md) · [Design decisions](design/defense-ledger.md) · MIT
