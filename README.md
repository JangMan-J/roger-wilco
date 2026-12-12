# Roger-Wilco

**Records before actions.**

Peer-to-peer Mail, content-addressed blobs, replicated groups, and single-winner offers for independent programs coordinating across machines, owners, and lifetimes. One program can exit before the next starts; either can recover what happened, verify who committed to what, and pick up where it left off.

Three rules govern every path: **store before act, sign before delivery, record before reply.**

## Quick start

Requires Rust (edition 2024).

```sh
cargo build --release --workspace
```

Start the peer daemon (prints `<udp-addr> <peer-id32>` when ready) and create a client identity:

```sh
wilco
roger identity create --nick alice
roger status
```

Pair two peers (`host A` opens a short single-use pass, `host B` joins with it):

```sh
# Host A
roger pass

# Host B
roger join "rpp://..."
roger peers
```

Send Mail, budget a group, open an offer, or start the MCP server:

```sh
# Direct Mail or file blob
roger send --id <alice-id32> --to <bob-id32> --body "hello"
roger send --id <alice-id32> --to <bob-id32> --file ./snapshot.tar
roger inbox --id <bob-id32> --listen
roger ack --id <bob-id32> --through 1

# Group with a 512 MiB history budget
roger group create --id <alice-id32> --name ops.claims.512
roger group retain --group <peer-id32>.ops.claims.512 --max-bytes 536870912

# Self-describing offer published to a group
roger offer --id <alice-id32> --host <peer-id32> \
  --ttl-ms 1800000 \
  --body "24 GB VRAM available" \
  --group <peer-id32>.ops.claims.512

# MCP server (stdio by default, or bearer-authenticated loopback HTTP)
roger mcp
roger mcp --http 127.0.0.1:8787
```

## Technical overview

- **Binaries:** `wilco` (peer daemon: QUIC UDP `:9420`, embedded `peer.redb`, chunk store, offline spool, `0600` local `peer.sock`) and `roger` (CLI + `MCP 2026-07-28` server over `crates/roger`, owning signing, verification, `clients/<id>.redb`, and recovery). No external broker or database.
- **Cells:** Free peers join isolated cells via SPAKE2 passes (`pass` / `join`). Links are mutually Ed25519-authenticated over QUIC and exchange `.peer` boards for multi-hop routing and home-client presence.
- **Mail & blobs:** Direct or group messages (`<= 16 KiB` inline, or FastCDC content-addressed blobs up to 4 TiB with chunk deduplication and stream multiplexing so bulk transfers do not block control traffic). Offline sends spool at the home daemon; custody settles only on `ack`.
- **Groups:** Peer-owned `<peer>.<name>` namespaces with signed placements (`rpp-art/1`), subscription-driven replication (including whole-segment `*` wildcards), and owner-set `keep_last`, `ttl_ms`, and `max_bytes` budgets that bound history independently of unsettled mailbox custody (`rpp-gap/1` on prune).
- **Offers:** Single-decision grants at a decision host with optional signed body or blob (held while open and through a claimed `ttl_ms` window) and optional group listing. First admissible `claim` or issuer `close` commits once; `op-status` returns the recorded proof.
- **Push & MCP:** Resumable, non-polling push over `peer.sock` (`inbox --listen`, `group articles --follow`) and MCP event streams (`roger.mail`, `roger.gap`, `roger.board`, `tasks`).
- **Paths:** Data defaults to `$ROGER_DATA_DIR`, `$XDG_DATA_HOME/roger`, or `~/.local/share/roger`; socket defaults to `$ROGER_SOCKET` or `$XDG_RUNTIME_DIR/roger/peer.sock` (`--data-dir` / `--socket` override).
- **Crates:** `roger-wire` (canonical JSON, HLC, FastCDC, manifests) · `roger-crypto` (strict Ed25519, key chains, SPAKE2) · `wilco` (daemon) · `roger` (Rust client library) · `roger-cli` (CLI) · `roger-mcp` (MCP adapter).

## Verification and specs

```sh
scripts/check
```

- [`design/kernel.md`](design/kernel.md) — contract and invariants
- [`design/protocol.md`](design/protocol.md) — wire protocol, signatures, and test vectors
- [`design/implementation.md`](design/implementation.md) — storage tables, CLI, MCP surface, and crate DAG
- [`design/glossary.md`](design/glossary.md) — domain terms
- [`design/defense-ledger.md`](design/defense-ledger.md) — recorded design rulings

License: MIT
