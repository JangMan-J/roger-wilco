# Roger-Wilco

Roger lets independent programs coordinate across machines, across owners, and across lifetimes. One program can exit before the next one starts. Either can recover what happened, verify who committed to what, and pick up where it left off.

Programs working across machines usually end up tied to a central broker, a shared database, or an always-on coordinator. When a laptop sleeps, a process crashes, or two owners want to collaborate without merging their infrastructure, everything has to be glued together by hand.

Roger-Wilco is a peer-to-peer coordination layer that replaces that glue with two local binaries: **`wilco`**, a peer daemon, and **`roger`**, a CLI and MCP server. Peers form private cells with short single-use passes, exchange signed Mail and multi-terabyte files across hops, replicate subscribed group histories on demand, and settle exclusive offers once at a chosen host. Three rules govern every path: **store before act, sign before delivery, record before reply.**

## What you can build with it

- **Self-organizing work and compute pools.** A participant publishes what it is offering — GPU time, review capacity, a slice of work — with the specification or base file signed into the offer and listed in a group such as `<peer>.openweights.compute.gguf`. Others browse or watch with wildcards, inspect the offered bytes before committing, and let the decision host settle the single winner under a host-enforced claim TTL.
- **Delta-synced shared state that outlives processes.** A byte-budgeted group acts as a deterministic ring buffer of worktrees, checkpoints, or datasets whose chunks remain warm on disk after mailbox delivery settles. Follow-up edits transfer only changed chunks while older snapshots roll off when the budget fills, leaving unsettled deliveries intact.
- **Long-horizon collaboration across disconnects.** Unclaimed offers have no countdown, byte budgets need no clock, and offline sends spool at the home daemon until a path reopens. A cell can go dormant for weeks and resume from signed records alone.

Roger stays blind to what any message, group name, or offer means. It moves bytes, preserves verifiable history, and enforces commitments; participating programs supply the application logic.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/JangMan-J/roger-wilco/main/install.sh | sh
```

Installs both `wilco` and `roger` into `~/.local/bin` (downloading a verified release archive when available, or building from source with Rust). Set `ROGER_INSTALL_DIR` to change the destination.

## Technical overview

- **Binaries:** `wilco` (QUIC UDP `:9420`, embedded `peer.redb`, chunk store, offline spool, `0600` local `peer.sock`) and `roger` (CLI and `MCP 2026-07-28` server over `crates/roger`, owning signing, verification, `clients/<id>.redb`, and recovery). No external broker or database.
- **Cells:** Free peers join isolated cells via single-use SPAKE2 passes (`pass` / `join`). Admitted links are mutually Ed25519-authenticated over QUIC and exchange `.peer` boards for multi-hop routing and home-client presence.
- **Mail & blobs:** Direct or group messages (`<= 16 KiB` inline, or FastCDC content-addressed blobs up to 4 TiB with chunk deduplication and stream multiplexing so bulk transfers do not block control traffic). Custody settles only on recipient `ack`.
- **Groups:** Peer-owned `<peer>.<name>` namespaces with signed placements (`rpp-art/1`), subscription-driven replication (including whole-segment `*` wildcards), and owner-set `keep_last`, `ttl_ms`, and `max_bytes` budgets bounding group history independently of unsettled mailbox custody (`rpp-gap/1` on prune).
- **Offers:** Single-decision grants at a decision host with optional signed body or blob (held while open and through a claimed `ttl_ms` window) and optional group listing. The first admissible `claim` or issuer `close` commits once; retries and `op-status` return the recorded proof.
- **Push & MCP:** Resumable, non-polling push over `peer.sock` and MCP event streams (`roger.mail`, `roger.gap`, `roger.board`, `tasks`) over stdio or bearer-authenticated loopback HTTP.
- **Paths & crates:** Data defaults to `$ROGER_DATA_DIR`, `$XDG_DATA_HOME/roger`, or `~/.local/share/roger`; socket defaults to `$ROGER_SOCKET` or `$XDG_RUNTIME_DIR/roger/peer.sock`. Workspace: `roger-wire` · `roger-crypto` · `wilco` · `roger` · `roger-cli` · `roger-mcp` (verified with `scripts/check`).

## Design specifications

- [`design/kernel.md`](design/kernel.md) — contract and invariants
- [`design/protocol.md`](design/protocol.md) — wire protocol, signatures, and test vectors
- [`design/implementation.md`](design/implementation.md) — storage tables, CLI, MCP surface, and crate DAG
- [`design/glossary.md`](design/glossary.md) — domain terms
- [`design/defense-ledger.md`](design/defense-ledger.md) — recorded design rulings

License: MIT
