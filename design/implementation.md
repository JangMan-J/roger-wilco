# Roger clean-sheet implementation specification

11 December 2026 · [Design contract](kernel.md) · [Protocol specification](protocol.md) · [Glossary](glossary.md) · [Defense ledger](defense-ledger.md)

This document maps the settled contract ([kernel.md](kernel.md)) and wire specification ([protocol.md](protocol.md)) onto concrete Rust workspace crates, `redb 5.0` tables, write-transaction boundaries, QUIC flow-control windows, the two standalone executables (**`wilco`** peer daemon and **`roger`** local client / `roger mcp` bridge), and ordered vertical slices. Prior prototype code archived at `~/janglabs/.archived_work/roger-wilco-attempt02` (`main @ 90b29ba`) carries no backward-compatibility obligation and is salvaged selectively.

---

## 1. On-disk directory layout and fsync durability ordering

Default data directory (`--data-dir` or `$ROGER_DATA_DIR`, falling back to `$XDG_DATA_HOME/roger`, `$HOME/.local/share/roger`, or `%LOCALAPPDATA%\roger`):

```text
<data-dir>/
├── peer.lock                       # 0600 non-blocking exclusive OS lock (flock / share_mode(0))
├── peer.redb                       # redb 5.0 daemon store (admissions, mailboxes, groups, offers, pins, blob refs)
├── peer.key                        # 0600 daemon active secret key + pre-committed next secret key
├── owner.key                       # 0600 local owner secret key + next secret key (present on single-owner hosts)
├── blobs/
│   ├── chunks/<aa>/<sha256>        # immutable content-addressed chunk files (first byte hex fanout)
│   └── manifests/<root_sha256>     # immutable verified binary manifests (36 * chunk_count bytes, >500 chunks)
└── clients/
    ├── <id32>.lock                 # 0600 exclusive lock per store operation, not per stream
    ├── <id32>.key                  # 0600 client active secret key + next secret key (immutable home_peer)
    └── <id32>.redb                 # redb 5.0 client store (pending sends/ops/joins, settled deliveries, cursors)
```

Runtime sockets and endpoint files:
- Host-local client IPC socket (`$ROGER_SOCKET` or `$XDG_RUNTIME_DIR/roger/peer.sock` on Unix, `0600`; owner-ACL named pipe `\\.\pipe\roger-<user-sid>-<dir-hash>` on Windows, falling back to `<data-dir>/peer.sock`): carries all host-local `client`-role traffic and `roger mcp` calls, while cross-machine collaboration runs over inter-peer RPP (`wilco ↔ wilco`). Local blob ingestion and `blob` export clone or write verified chunk files directly on disk (`ioctl(FICLONE)` copy-on-write reflink on XFS/Btrfs/APFS, falling back to verified stream copy + `File::sync_data()` + `sync_dir()`) without streaming bulk bytes over sockets.
- Inter-peer UDP endpoint discovery file (`<runtime-dir>/roger/peer.addr` or `<data-dir>/peer.addr`): contains `<udp_ip>:<port> <peer_id32>\n`, written atomically after the QUIC UDP `:9420` socket binds and `peer.lock` is held. QUIC UDP `:9420` accepts **`peer`-role `wilco` and `pass` exclusively**, rejecting any `client`-role frame with `unauthorized`.

### File-before-database ordering rule

Every blob chunk or out-of-line binary manifest written to `blobs/` obeys a strict four-step sequence **outside** any `redb` write transaction:

1. Stream verified bytes to `<target_dir>/.<hex>.tmp.<pid>.<atomic_seq>` (never replacing an existing extension via `Path::with_extension`, so concurrent threads in one process cannot collide).
2. Call `File::sync_data()` on the temporary file and close the descriptor.
3. Atomically `std::fs::rename` onto the final digest path (idempotent when an identical verified file already exists).
4. Call `sync_dir()` (`File::open(parent)?.sync_all()` on Unix) on `<target_dir>` before starting the `redb` write transaction that increments `BLOB_CHUNK_REFS` / `BLOB_MANIFESTS` or commits `ENVELOPES`.

On rotation (`key_seq -> key_seq + 1`), generate `next_sk_{k+1}` from OS randomness, write and `sync_data()` the updated `.key` temp file (zeroizing the retired `sk_{k-1}` in memory via `zeroize::Zeroize`), rename + `sync_dir()`, and then commit the updated public `KeyChain` to `redb` before presenting the new key on TLS (`LiveRpkResolver::update`).

---

## 2. `redb 5.0` schemas and write-transaction boundaries

Keys use fixed-width big-endian integers (`u64`, `i64`, `[u8; 32]`) and UTF-8 string tuples so lexicographic B-tree order matches numeric sequence order. Structured JSON payloads inside `redb` values are stored in canonical `C(x)` UTF-8 so signature inputs and wire replays require zero re-sorting.

### 2.1 Daemon store (`peer.redb`)

| Table (`TableDefinition`) | Key type | Value layout | Purpose |
| --- | --- | --- | --- |
| `META` | `&str` | `&[u8]` | `"self_chain"`, `"owner_chain"`, `"hlc_last"` (`i64`), `"last_leave_hlc"` (`i64`), `"host_clock_hwm_ms"` (`i64`), `"default_offer_ttl_ms"` (`i64`) |
| `ADMITTED_PEERS` | `&str` (`peer_id32`) | `C({admitted_hlc,endpoint,peer,[alias]})` | Mutual peer admissions; `len() == 0` is **free**, `len() >= 1` is **bound** |
| `ENROLLED_CLIENTS` | `&str` (`client_id32`) | `C({enrolled_hlc,[last_seen_ms],next_pk_hash_0,next_seq,nick,pk_0})` | Locally enrolled home clients and per-mailbox monotonic `next_seq` counter (`starts at 1`) |
| `PINS` | `&str` (`id32`) | `C(KeyChain)` | Verified monotonic key histories for daemons, owners, and remote cell clients |
| `ENVELOPES` | `(&str, &str)` (`from, mail`) | `C({accepted_hlc,accepted_reply,envelope,envelope_sha256,[group,article]})` | Lifetime Mail deduplication, full verified envelope, and signed `accepted` proof |
| `MAILBOX_QUEUE` | `(&str, u64)` (`client_id32, seq`) | `C({from,mail,[group,article],settled_hlc})` | Ordered home-client delivery queue (`settled_hlc: null` while unsettled) |
| `MAILBOX_DEDUP` | `(&str, &str, &str)` (`client_id32, from, mail`) | `u64` (`seq`) | Guarantees at-most-once enqueue per recipient across overlapping wildcard patterns |
| `SETTLEMENTS` | `(&str, &str, &str)` (`from, mail, recipient_id32`) | `i64` (`settled_hlc`) | Ordered by `recipient_id32` for bounded `<= 1,000` `after_recipient` `receipt` pagination |
| `GROUPS` | `&str` (`qualified_group`) | `C({create_id,creator,head_hlc,head_seq,high_water,keep_last,latest_head,max_bytes,pruned_through,retired,ttl_ms})` | Concrete `<P>.*` reservations and replicated remote group watermarks (`<P>.peer` provisioned at startup with `keep_last: 1, max_bytes: null, ttl_ms: null, retired: false`) |
| `ARTICLES` | `(&str, u64)` (`group, article`) | `C({charged_bytes,committed_ms,envelope_sha256,from,mail,owner_sig,owner_signer_key_seq})` | Authoritative `<P>.*` placements and verified remote group replicas |
| `GAPS` | `(&str, u64)` (`group, through_article`) | `C({from_article,hlc,owner_sig,owner_signer_key_seq})` | Owner-signed `rpp-gap/1` pruned ranges (`1 <= from_article <= through_article`) |
| `SUBS_LOCAL` | `(&str, &str)` (`client_id32, pattern`) | `i64` (`hlc`) | Durable home-client `<peer>.*` subscription patterns |
| `SUBS_DOWNSTREAM` | `(&str, &str)` (`peer_id32, pattern`) | `i64` (`hlc`) | Durable downstream `peer_subscribe` interest per admitted neighbor and exact `pattern` |
| `REPLICA_PROGRESS` | `&str` (`group`) | `C({last_contiguous_article,missed_ranges})` | Local replica catch-up cursor and recorded owner-signed gap ranges |
| `PEER_BOARDS` | `&str` (`peer_id32`) | `C({article,board,envelope,owner_sig,owner_signer_key_seq})` | Latest-wins `<X>.peer` snapshots (`article > prev.article`) for presence, one-hash home proof, and routing |
| `OPS` | `(&str, &str)` (`actor_id32, op_id`) | `C({op_result,request_sha256,status})` | Lifetime `(host==self, from, id)` idempotency and signed `rpp-outcome/1` proof |
| `OFFERS` | `(&str, &str)` (`issuer_id32, offer_id`) | `C({[blob_held,]opening,[proof]})` | Single-decision state machine (`open` -> `claimed` or `closed`) and offer blob custody flag |
| `OFFER_BLOB_EXPIRY` | `(i64, &str, &str)` (`expires_ms, issuer_id32, offer_id`) | `()` | Claimed offers holding a blob reference until `expires_ms`, reaped on demand without timers |
| `ORIGIN_OUTBOX_SENDS` | `(&str, u64)` (`target_peer, order`) | `C({envelope_sha256,from,mail,needs_resign,send_frame})` | Home-daemon pre-signed outbound Mail spool (pins blob refs so short-lived callers can exit after `queued`) |
| `ORIGIN_OUTBOX_OPS` | `(&str, u64)` (`host_peer, order`) | `C({from,id,needs_resign,op_frame,request_sha256})` | Home-daemon pre-signed outbound `op` spool for offline decision/group hosts (pins offer blob refs) |
| `ORIGIN_PROOFS` | `(&str, &str, &str)` (`kind, from, id_or_mail`) | `C({proof_frame,target_peer})` | Verified remote `accepted` and `op_result` proofs recorded by the home daemon after asynchronous dispatch |
| `BLOB_MANIFESTS` | `[u8; 32]` (`root_sha256`) | `C({chunk_count,inline,ref_count,total_bytes})` | Verified blob root metadata and reference count across retained envelopes/queues/articles/origin-outbox |
| `BLOB_CHUNK_REFS` | `[u8; 32]` (`chunk_sha256`) | `(u32, u64)` (`len, ref_count`) | Per-chunk durable reference count (`0` eligible for serialized unlink when unleased) |

### 2.2 Client store (`clients/<id32>.redb`)

| Table (`TableDefinition`) | Key type | Value layout | Purpose |
| --- | --- | --- | --- |
| `CLIENT_META` | `&str` | `&[u8]` | `"chain"`, `"nick"`, `"hlc_last"` (`i64`), `"next_out_order"` (`u64`) |
| `PENDING_SENDS` | `(&str, u64)` (`target_peer, order`) | `C({blob_source,envelope_sha256,from,mail,send_frame})` | Committed outbound Mail waiting for signed `accepted`/`receipt` from `target_peer` |
| `SEND_OUTBOX_INDEX` | `(&str, &str)` (`from, mail`) | `(&str, u64)` (`target_peer, order`) | Secondary lookup by Mail identity |
| `SENT_PROOFS` | `(&str, &str)` (`from, mail`) | `C({accepted_or_receipt,envelope_sha256,target_peer})` | Verified custody proofs retained after clearing `PENDING_SENDS` |
| `PENDING_OPS` | `(&str, u64)` (`host_peer, order`) | `C({from,id,op_frame,request_sha256})` | Committed outbound `op` requests waiting for signed `op_result` from `host_peer` |
| `OP_PROOFS` | `(&str, &str, &str)` (`host, from, id`) | `C(op_result)` | Verified `rpp-outcome/1` decisions |
| `PENDING_JOINS` | `i64` (`hlc`) | `C({join_record,target})` | Signed `rpp-join/1` committed before dialing `target` |
| `INBOX_LOCAL` | `u64` (`seq`) | `C({ack_confirmed,delivery_frame,envelope_sha256})` | Verified mailbox deliveries stored locally before sending `ack`; tracks unconfirmed `ack`s across restarts |
| `INBOX_DEDUP` | `(&str, &str)` (`from, mail`) | `u64` (`seq`) | Local recipient deduplication |
| `GROUP_CURSORS` | `(&str, &str)` (`reader_key, group`) | `C({last_article,missed_ranges})` | Contiguous concrete-group cursors and accepted owner-signed gap ranges |
| `STREAM_CURSORS` | `&str` (`stream_key`) | `C({after,filter,updated_ms})` | Persisted native `follow` stream scan positions (distinct from `INBOX_LOCAL` `ack` settlement) |
| `TRANSFERS` | `&str` (`transfer_key`) | `C({created_ms,error,error_data,kind,result,state,updated_ms})` | Latest local transfer state and outcome |
| `TRANSFER_EVENTS` | `u64` (position) | `(transfer_key, record)` | Last 1,024 state transitions, committed with the latest state for cursor replay |

### 2.3 Commit-point proof of the three ordering rules

1. **Origin `send` / `op` / `join` & exit-safe `queued` spool (store before act, record before reply):**
   - Client signs `rpp-env/1` / `rpp-op/1` / `rpp-join/1`, commits its intent row in `PENDING_SENDS` / `PENDING_OPS` / `PENDING_JOINS` in `<id32>.redb`, ingests/reflinks any local file chunks into `<data-dir>/blobs/` (`sync_data` + `sync_dir`), and submits over `0600` `peer.sock`.
   - For a remote target peer `T`, the home daemon `P` commits the client's pre-signed frame into `ORIGIN_OUTBOX_SENDS` or `ORIGIN_OUTBOX_OPS` in `peer.redb` (incrementing `BLOB_MANIFESTS` / `BLOB_CHUNK_REFS`) **before** attempting QUIC `via` forwarding. If `T` is unreachable or returns `unavailable`, `P` signs and returns `{type:"queued", ...}` so the short-lived CLI or caller process can exit immediately; `P`'s `PendingDispatcher` scans `ORIGIN_OUTBOX_*` non-destructively (holding no client private key) when a usable route to `T` opens, moving the row to `ORIGIN_PROOFS` (and releasing the outbox blob ref) only in the write transaction that records `T`'s verified `accepted` or `op_result`.
2. **Pass exchange & `leave` (record before reply, serialized admissions):**
   - Daemon `P` holds one process-wide `tokio::sync::Mutex<()>` (`admission_lock`) covering listener `pass` step-4 commit, outbound `join` (pre-dial check + `PENDING_JOINS` commit and step-4 pin commit), and `leave`.
   - Listener `pass` step 2 acquires the `slot_lock`, checks `open && now_ms < expires_ms && remaining > 0`, decrements `remaining` immediately (registering a connection-drop guard that deletes the slot if the connection closes before step 4 while `remaining == 0`), and replies `pass_reply`.
   - Listener `pass` step 4 acquires `admission_lock` then `slot_lock`, verifies `wilco`, constant-time `pass_confirm == confirm_c`, and that `slot` is still open and unexpired, deletes `slot`, commits `ADMITTED_PEERS` + `PINS` + a new `<P>.peer` board article in **one** `peer.redb` write transaction, releases locks, and only then sends `roger`.
   - `leave` verifies `owner_sig`, `peer == P.id32`, acquires `admission_lock`, opens a `peer.redb` write transaction checking `hlc > last_leave_hlc`, removes the target (or all) `ADMITTED_PEERS` entries, updates `last_leave_hlc`, appends a new `<P>.peer` article, commits `peer.redb`, closes affected QUIC peer links, and then replies.
3. **Accepting Mail & blob GC lease safety (sign before delivery, record before reply):**
   - Before diffing a manifest for `blob_need` (or opening a `blob_fetch`), the daemon registers an in-memory `TransferLease` holding the `HashSet<[u8; 32]>` of matched and newly written chunk digests plus `root_sha256` under `gc_lock`.
   - Chunk reclamation acquires `gc_lock`, opens a `peer.redb` write transaction, verifies `BLOB_CHUNK_REFS.get(digest) == 0` **and** `!active_leases.contains(digest)`, removes the `0`-ref row, unlinks `blobs/chunks/<aa>/<sha256>` while still holding `gc_lock`, and commits — preventing any race between new reference acquisition and filesystem `unlink`.
   - Once manifest and all chunks are verified and `sync_data` + `sync_dir` complete on disk, one `peer.redb` write transaction:
     1. Re-checks `ENVELOPES.get((from, mail))` (returning stored `accepted_reply` on identical `envelope_sha256`, or `conflict` on mismatch).
     2. Checks `PINS` / author signature; if `claim` is present, reads `host_now_ms` against `META["host_clock_hwm_ms"]` (returning `unavailable` on rollback; otherwise advancing and committing `host_clock_hwm_ms` even when rejecting at or after `expires_ms`), checks `OFFERS.get((claim.issuer, claim.offer))` is `claimed` by `from` with `claimed_at_ms <= host_now_ms < expires_ms` (committing the advanced `host_clock_hwm_ms` and returning `unauthorized` otherwise).
     3. For `kind == "group"`, assigns `article = group.high_water + 1`, signs `rpp-art/1`, inserts `ARTICLES`, updates `GROUPS`, and enqueues matching `SUBS_LOCAL` recipients (consulting `MAILBOX_DEDUP` so overlapping patterns enqueue once). For `kind == "direct"`, enqueues into `MAILBOX_QUEUE` at `client.next_seq` (consulting `MAILBOX_DEDUP`).
     4. Increments `BLOB_MANIFESTS` / `BLOB_CHUNK_REFS` by the number of retained references created (article + unsettled mailbox entries).
     5. Signs `accepted` (`authority_sig` over `C(frame without req, via and authority_sig)`), stores `ENVELOPES`, commits `peer.redb`, releases the `TransferLease`, notifies commit listeners, and sends `accepted`.
4. **Offers, closes, and claims (`op`):**
   - One `peer.redb` write transaction checks `OPS.get((from, id))` first (returning stored `op_result` on identical `request_sha256`, `conflict` on mismatch), validates monotonic `host_clock_hwm_ms`, checks `open_at_ms + ttl_ms <= i64::MAX` (on `offer`) or transitions `OFFERS` (`open` -> `claimed` with `expires_ms = at_ms + ttl_ms`, or `open` -> `closed`; if already `claimed` or `closed`, returns existing `opening` + terminal `proof` without writing a second `OPS` decision), signs `rpp-outcome/1`, commits `peer.redb`, and then sends `op_result`.
5. **Recipient custody & settlement (`ack` / `ack_through`):**
   - Recipient verifies `rpp-env/1` (and `rpp-art/1` on group Mail), fetches and persists any required blob chunks + manifest to disk (`sync_data` + `sync_dir`), commits `INBOX_LOCAL` (`ack_confirmed: false`) + `INBOX_DEDUP` in `<id32>.redb`, and only then sends `ack` / `ack_through`.
   - Home peer commits `settled_hlc` in `MAILBOX_QUEUE` and `SETTLEMENTS` (decrementing `BLOB_MANIFESTS` / `BLOB_CHUNK_REFS` by one for that settled mailbox entry, while retained group `ARTICLES` hold their own independent reference until pruned) in one `peer.redb` write transaction before returning `acked`. Recipient sets `ack_confirmed: true` in `<id32>.redb`.

---

## 3. QUIC link multiplexing, flow control, and pass-through `via` relays

### 3.1 `quinn 0.11` + `rustls 0.23` transport profile

- **TLS 1.3 Raw Public Keys (inter-peer QUIC only):** Reuse `LiveRpkResolver` and `Ed25519RpkVerifier` (`only_raw_public_keys() -> true`, `requires_raw_public_keys() -> true`, OID `1.3.101.112`, RFC 8032 §5.1.7 `verify_strict` on the SPKI key + `rustls::crypto::verify_tls13_signature_with_raw_key`, ALPN `b"rpp"`). Reject `client`-role `wilco` on QUIC; serve clients exclusively on `0600` `peer.sock` (`roger` 32-byte `nonce` -> `wilco` `rpp-local-auth/1` signature).
- **Flow-control isolation (preventing bulk-induced Stream 0 deadlocks):**
  - `max_concurrent_bidi_streams = 1` (Stream 0 carries handshake and all LF-terminated `<= 524,288`-byte JSON control frames).
  - `max_concurrent_uni_streams = 8` (bulk blob streams).
  - `stream_receive_window = 4 MiB` (`4_194_304` B) per stream.
  - `receive_window = 64 MiB` (`67_108_864` B) per connection (`8 × 4 MiB = 32 MiB < 64 MiB`, reserving at least `32 MiB` of connection-level `MAX_DATA` credit permanently for Stream 0 even if all 8 incoming unidirectional bulk streams stall!).
  - `send_window = 64 MiB`, with an application-level sender semaphore capping in-flight unacknowledged bulk bytes per link at `16 MiB` (`4` max-size bulk records).
- **Control-preempts-bulk scheduling:**
  - Set `quinn::SendStream::set_priority(100)` on Stream 0 and `set_priority(0)` on every unidirectional bulk `SendStream`.
  - Bulk senders chunk writes at record boundaries (`u32be(len) || sha256(data) || data`, `36 + len <= 4,194,340` bytes) and yield between slices whenever the link's outbound control channel is non-empty, guaranteeing ready Stream 0 replies preempt bulk traffic at the next scheduling choice.

### 3.2 Multi-hop routing, `.peer` graph, and pass-through `via` bulk piping

- **Routing graph (`PeerGraph`):** Rebuilt in memory from `ADMITTED_PEERS` and `PEER_BOARDS`, keeping only nodes reachable through `peers[]` edges rooted at `ADMITTED_PEERS`. Breadth-first search over edges where the upstream board reports `{peer: next, connected: true}` (preferring bidirectional `connected:true`, falling back to one-sided fresh edges) yields shortest usable routes (`<= 64` transit hops).
- **Home verification:** Resolving a direct-Mail recipient `R` looks up `R` across reachable `PEER_BOARDS` and verifies `hex(H("roger-id\n" || C({home_peer: P, next_pk_hash_0, pk_0}))) == R` before accepting `P` as `R`'s `authority`.
- **Event-driven retry trigger (zero polling):** Ingesting a `<X>.peer` snapshot (`article > prev.article`) recomputes `PeerGraph`. For every target peer `T` whose shortest usable `connected:true` route newly appeared or changed next-hop/epoch (ignoring `addresses[]`-only presence updates), signal the local `PendingDispatcher` channel to resend uncommitted `PENDING_SENDS` / `PENDING_OPS` indexed under `T`.
- **Pass-through `via` bulk piping:**
  - When relay `Y` forwards `send(req_up)` to next hop `Z` as `send(req_down)` and `Z` replies `blob_need { req: req_down, transfer_id, ... }`, `Y` registers `PipeRoute { transfer_id, downstream_link: Z, upstream_link: F, expires_on_send_done }` under a per-relay semaphore (`MAX_ACTIVE_RELAY_PIPES = 16`, returning `unavailable` if saturated) and forwards `blob_need { req: req_up, transfer_id, ... }` to `F`.
  - When `F` opens a unidirectional bulk stream starting with `transfer_id`, `Y` matches `PipeRoute`, opens an outbound unidirectional bulk stream to `Z` starting with `transfer_id`, and forwards records one by one using a single `4,194,340`-byte buffer (`u32be(len) || H(data) || data`, verifying `len <= 4_194_304` and terminating on `0u32`), touching zero `redb` locks or disk files on `Y`.

---

## 4. Two-executable `wilco` and `roger` CLI and `roger mcp` specification

Two standalone binaries deliver the system:
- **`wilco`** (pure peer daemon — no management subcommands): starts and runs the node (`peer.redb`, `peer.key`, `blobs/`, QUIC UDP `:9420`, mDNS/Tailscale discovery, and the `0600` `peer.sock` server). Holds `peer.key` alone and links zero HTTP or MCP dependencies.
- **`roger`** (operator/participant CLI & `roger mcp`): owns `clients/<id32>.redb`, `clients/<id32>.key`, and `owner.key` signing (when present on the host), talking strictly over `0600` `peer.sock` (`ipc_version: 1`, failing fast on daemon/client version skew). Links zero QUIC, TLS, UDP, or discovery dependencies.

All `roger` commands support `--data-dir <dir>`, `--socket <peer.sock>`, and `--json` (machine-readable canonical output).

### 4.1 Daemon and client CLI grammar

```text
# Peer daemon executable (`wilco` — runs the peer; not an admin subcommand tool)
wilco [--data-dir <dir>] [--socket <peer.sock>] [--bind <ip:port>] [--no-discovery] [--default-offer-ttl-ms <ms>]

# Client & MCP executable (`roger` — owner.key when present authorizes pass / bound join / leave)
roger status
roger peers [--reconnect]
roger peers alias <peer> <name>
roger who [--reconnect] [--nearby]
roger pass [--ttl-ms <ms>]                                  # owner.key required; prints <slot>-<phrase> and rpp:// URI
roger join [<pass-or-uri> | --ssh <host>] [--alias <name>] [--id <client>]
roger join --nearby
roger leave [<peer-id32> | --all]                           # owner.key required

roger identity create [--nick <name>]
roger identity use <nick> [--auto-suffix]
roger identity remove <client> [--force]
roger identity prune [--nick <name>] [--unused-for <duration>]
roger identity list
roger identity rotate [--id <client-id32> | --owner | --peer]

roger send [--as <client>] [--force] (--to <recipient> | --group <peer.local>) (--body <text> | --file <path> | --blob <root_sha256>)
           [--mail <mail-id>] [--header <k=v>]... [--claim <host>/<issuer>/<offer>]
roger inbox --id <client-id32> [--after <seq>] [--limit <1..200>] [--listen [--once | --count <n>]]
roger ack --id <client-id32> (--seq <n> | --through <n>)
roger receipt --id <client-id32> --from <id32> --mail <mail-id> [--authority <peer-id32>] [--after-recipient <id32>]
roger blob --id <client-id32> --root <root_sha256> (--out <path> | --offset <u64> --len <1..65536>) [--authority <peer-id32>]

roger group create --id <client-id32> --name <local-name> [--op-id <id>]
roger group list [--id <client>] [--peer <peer>] [--prefix <seg-prefix>]
roger group articles [--id <client>] --group <peer.local> [--after <n>] [--limit <1..500>] [--follow]
roger group subscribe --id <client-id32> --pattern <peer.pattern>
roger group unsubscribe --id <client-id32> --pattern <peer.pattern>
roger group subscriptions --id <client-id32>
roger group ack-gap --id <client-id32> --group <peer.local> --through <article>

roger offer --id <client-id32> --host <peer-id32> [--op-id <id>] [--ttl-ms <ms>] [--body <text> | --file <path> | --blob <root_sha256>] [--group <peer.local>] [--no-publish] [--mail <mail-id>]
roger claim --id <client-id32> --host <peer-id32> --issuer <id32> --offer <offer-id> [--op-id <id>]
roger close --id <client-id32> --host <peer-id32> --offer <offer-id> [--op-id <id>]
roger op-status --id <client-id32> --host <peer-id32> --from <id32> --op-id <id>

roger mcp [--data-dir <dir>] [--socket <path>] [--id <id32>] [--http <127.0.0.1:port>] [--endpoint </mcp>] [--allow-origin <origin>]...
roger mcp --ephemeral [--nick <pattern>]
```

Local selection accepts a nickname, a unique hex prefix (8+ digits) or a full ID. `--id` and `--as` override `ROGER_ID`. With no selector, mailbox commands require one unlocked, non-ACP mailbox. `status`, `peers`, group browsing and offer browsing use transient authentication without opening a client database or advertising presence.

For `nick@peer`, resolve the peer by local alias, prefix or ID. A missing nickname at an admitted peer requests a dial and waits on board commits up to the roster deadline. Concurrent demands share the dial. The daemon tries signed board endpoints before the admission endpoint and saves a verified address. Aliases stay in local storage.

`unenroll` on local IPC accepts the owner or the mailbox itself. The daemon excludes active sessions and checks store locks, local pending sends and operations, origin outboxes and unsettled mail. Force bypasses only mail settlement. The removal transaction drops enrollment, subscriptions, queue and dedup rows, and records a retired ID in `META` to prevent sequence reuse. The daemon republishes the roster and removes the key, database and lock. Unfiltered prune applies these checks to all enrollments accessible to the caller.

### 4.2 `roger mcp` (`MCP 2026-07-28`) surface

**Transports.** By default Roger reads one JSON-RPC message per line on stdin and writes replies and notifications to stdout. `notifications/cancelled` targets an in-flight request on that pipe. With `--http 127.0.0.1:0`, Roger prints a local HTTP/1.1 or h2c endpoint. POST requests use JSON; streams return SSE. Closing the response detaches just that stream. Discovery documents are available at `<endpoint>/server-card` and `/.well-known/ai-catalog.json`.

HTTP checks the bind and peer addresses for loopback and rejects an `Origin` outside `--allow-origin`. There is no bearer token or per-user authentication. Local callers can exercise the keys and file access of the server process. Prefer stdio on shared hosts.

**Requests.** Use `server/discover` for capabilities. Modern requests carry `io.modelcontextprotocol/protocolVersion` and `io.modelcontextprotocol/clientCapabilities` in `params._meta`. HTTP routing headers `MCP-Protocol-Version`, `Mcp-Method` and, for named calls, `Mcp-Name` identify the same operation as the body. The compatibility path accepts `initialize` for `2025-11-25`. List results use `nextCursor`; catalog pages are private with `ttlMs: 0`.

**Tools.** `tools/list` exposes the same input and output schemas with or without `owner.key`. Identity-scoped tools accept a local nickname, prefix or full `id`. Stdio `--ephemeral` reserves a fresh `{harness}-{cwd}` nickname with a numeric suffix on collision. The pooled client supplies the default for tools and streams. EOF drains requests, cancels streams and attempts `unenroll` without force. Schema errors return `-32602`; domain errors return `isError: true` with a structured `error`. A join elicitation retry carries the original arguments, a single-use `requestState` valid for five minutes and `inputResponses.pass`.

| MCP Tool | Key parameters | Behavior & return (`structuredContent`) |
| --- | --- | --- |
| `status` | optional `id` | Inspect home peer state, admissions and clients. The result’s `id` identifies the peer. |
| `identity` | `action: "list" \| "create" \| "use" \| "rotate" \| "remove" \| "prune"` | Manage local mailboxes. `remove` takes `id` and optional `force`; `prune` accepts `nick` and `unused_for_ms`. |
| `pass` | optional `ttl_ms` | Requires mounted `owner.key` (returns `unauthorized` otherwise); opens a pass on the home daemon and returns `{slot, phrase, uri, expires_ms}`. |
| `join` | optional `id`, optional `pass` | If `pass` is omitted, triggers `SEP-2322` `elicitation/create` asking for `<slot>-<phrase>` or `rpp://` URI. Signs `rpp-join/1` with `owner.key` when mounted (required when `bound`) or `clients/<id>.key` when `free`, pairs, and returns `{peer, endpoint, state: "bound"}`. |
| `leave` | optional `peer` | Requires mounted `owner.key` (returns `unauthorized` otherwise); signs `rpp-leave/1`, removes one or all peer admissions, and returns `{removed, state}`. |
| `peers` | optional `id`, `reconnect`, `peer`, `alias` | Lists admissions and boards; the owner can set a local alias. |
| `who` | optional `reconnect` | Lists handles, presence and local ACP listeners. |
| `send` | `id`, `to` or `group`, `body` or `file` or `root_sha256`, optional `mail`, `headers`, `claim` | Auto-selects `body` (`<= 16,384` UTF-8 B) vs. `blob` (`> 16,384` B). Inline sends return `{id, mail, envelope_sha256, status: "accepted" \| "queued", proof}`; large `file` uploads spawn an async `SEP-2663` Task (`{id, mail, taskId, status: "working"}`) resolving to the verified `accepted` or `queued` proof. |
| `inbox` | `id`, optional `after`, `limit` | Non-settling page from the home mailbox (`{id, messages[], next_after, high_water, has_more}`), delivering compact blob descriptors `{root_sha256, total_bytes, chunk_count}`. |
| `ack` | `id`, `seq` or `through_seq` | Verifies the record and any required blob bytes for the covered deliveries are durable locally (either in `<id>.redb` / `blobs/` or previously written via `blob`), sends `ack` / `ack_through`, and returns `{id, settled_through}`. |
| `receipt` | `id`, `from`, `mail`, optional `authority`, `after_recipient` | Queries signed `receipt` at `authority` (`{id, from, mail, envelope_sha256, accepted_hlc, settlements[], has_more, authority_sig}`). |
| `blob` | `id`, `root_sha256`, (`path` \| `offset` + `length <= 65536`), optional `authority` | With `path`, runs a `SEP-2663` Task streaming verified chunks directly to `path` (`sync_data` + atomic rename) up to 4 TiB (`{id, root_sha256, taskId}` or completed `{path, total_bytes}`). With `offset` + `length`, returns bounded slice `{id, offset, length, data_base64}` (`<= 65,536` B). |
| `group` | `id`, `action: "create" \| "list" \| "articles" \| "subscribe" \| "unsubscribe" \| "subscriptions" \| "ack_gap"`, `group` / `name` / `pattern`, optional `op_id`, `after`, `limit`, `through_article` | Executes the corresponding §4 group operation; `articles` returns verified author + `rpp-art/1` proofs and compact blob descriptors. |
| `offer` | `id`, `action: "open" \| "claim" \| "close" \| "status"`, `host`, optional `op_id`, `issuer`, `offer`, `ttl_ms`, `body`, `file`, `root_sha256`, `group`, `publish`, `mail` | Executes `op` (`offer`, `claim`, `close`) or non-mutating `op_status`, returning verified `rpp-outcome/1` `proof` (plus `opening` on `claimed`/`closed`). On `open`, attaches optional inline body or blob (spawning a `SEP-2663` Task for large files when declared) and publishes a listing article to `group` by default, reporting `opening` and `publication` separately. |

**Named events.** `events/list` describes the push and poll filters. Pass `arguments.id` or configure the session default with `--id` or `--ephemeral`. An explicit ID takes precedence. The flag does not restrict access to other identities.

| Event | Native channel | Selection |
| --- | --- | --- |
| `roger.mail` | `mail` | Optional `kind`, `from`, `pattern`. A live pattern registers a durable group subscription; use `group` with `action: "unsubscribe"` to remove it. |
| `roger.article` | `articles` | Required full `group`. The cursor is the article number in that group. |
| `roger.gap` | `gap` | Optional `group` or `pattern` for signed pruned ranges. |
| `roger.board` | `board` | Optional `peer`. A fresh stream includes reachable board snapshots. |
| `tasks` | `transfers` | Local task transitions in commit order, independent of task ID. |

`events/stream` sends `notifications/events/active` with the granted `heartbeatMs`, starting `cursor`, `watermarkCursor` and `truncated` flag. Save a cursor per identity, channel and filter. Use `"0"` to request retained history. Without a cursor, mail and transfer streams start at the latest position unless `maxAgeMs` requests initial history. A saved cursor wins. Heartbeats report scanned progress; they do not settle mail. `replayOnly: true` stops at the captured watermark. `events/poll` returns up to `maxEvents` (cap 500), `hasMore` and `nextPollMs`. Webhook registration and removal return `-32026`.

Roger attaches a native `Client::follow` before reading the watermark. Wilco supplies peer history over `peer.sock`. For transfers, Roger reads committed positions from the client database and uses a local change signal to resume scanning. A cursor behind retention resumes at the oldest retained transition with `truncated: true`.

**Resources and subscriptions.** `resources/list` includes bundled guides and each identity’s inbox and boards. Under `roger://{id}/`, `resources/templates/list` exposes `inbox`, `boards`, `groups/{group}/articles`, `receipts/{from}/{mail}` and `blobs/{root}/{offset}/{length}`. Reads return JSON or a blob slice of up to 65,536 bytes. `review-inbox` is a non-settling prompt; `completion/complete` suggests local identity IDs.

`subscriptions/listen` acknowledges the granted subset of `notifications` before sending updates. Request `resourcesListChanged` for identity creation through this adapter, `resourceSubscriptions` for inbox, boards or article URIs, and `taskIds` for task snapshots and subsequent changes. Re-read invalidated URIs for current contents. Stream notifications identify their request via `params._meta["io.modelcontextprotocol/subscriptionId"]`. The tool, event and prompt catalogs are static.

**Skills.** `skills/list` and `skills/get` describe `roger-mail`, `roger-groups` and `roger-offers`. `resources/directory/read` lists bundled files; `resources/read` returns the Markdown at `skill://<name>/SKILL.md`. Clients can verify size and SHA-256 against the manifest. Neither local paths nor peer content supply guides.

**File tasks.** With `io.modelcontextprotocol/tasks` declared, large file sends and offer uploads, plus blob exports, return a task handle. Otherwise the call waits. Save the handle: `tasks/get` restores its persisted outcome after restart. `tasks/list` shows tasks known to this process. A worker interrupted by restart is reported as failed on lookup, without resubmitting a possibly committed operation. `tasks/cancel` returns the actual terminal state and cannot undo a committed send. These transfers do not await input, so `tasks/update` returns `-32602`.

**Interoperability check.** With the [TypeScript client](https://github.com/JangMan-J/mcp) built in `../mcp` (or `MCP_ROOT`), run `cargo build --bins --locked && node tests/mcp-interop.mjs` from the workspace root. The test starts temporary peers and exercises both transports.

---

## 5. Workspace crate layout and salvage map

Split the workspace into six crates + one 15-line `src/bin/roger.rs` dispatcher, producing two installed executables (`wilco` and `roger`) while enforcing non-overlapping responsibilities in `Cargo.toml` (`wilco` knows zero HTTP/MCP; `crates/roger` is an embeddable pure Rust client library knowing zero CLI/JSON-RPC/MCP; `roger-cli` and `roger-mcp` are non-overlapping siblings that depend strictly on `crates/roger` and cannot invoke each other or speak raw `peer.sock` around `crates/roger`). Keeping `ipc_client` and `client_db` `pub(crate)` inside `crates/roger` makes the outer `roger-cli` and `roger-mcp` crates safe to tweak, extend, or reimplement (`kernel.md:46`): contributors can reshape schemas, prompts, or transports without being able to bypass signature verification, custody ordering, or `redb` transaction boundaries underneath:

```text
roger-wilco/
├── Cargo.toml                      # workspace: roger-wire, roger-crypto, wilco, roger, roger-cli, roger-mcp + bin `roger`
├── src/
│   └── bin/
│       └── roger.rs                # 15-line binary dispatcher: `argv[1] == "mcp"` -> roger_mcp::run, else roger_cli::run
├── crates/
│   ├── roger-wire/                 # zero-async pure primitives (sha2 = 0.10 only)
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── canon.rs            # C(x) parser/serializer + ordered [[k,v],...] headers_sha256
│   │       ├── sha256.rs           # SHA-256 wrapper + hex helpers
│   │       ├── hlc.rs              # 47+16 bit HLC (wall_ms skew check + 0xffff carry, no 7-day cutoff)
│   │       ├── cdc.rs              # splitmix64 Gear FastCDC (256 KiB..=4 MiB, <=1,048,576 chunks) + blob_root_sha256
│   │       ├── manifest.rs         # 36-byte binary manifest encode/decode + streaming page verifier
│   │       └── wire.rs             # id32, mail_id, group/pattern validators, 512 KiB line/bulk framing, atomic_write_file
│   ├── roger-crypto/               # strict Ed25519 + KeyChain + Ristretto255 PAKE + RPP domain signers
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── ed25519_strict.rs   # RFC 8032 §5.1.7 strict verify + zeroizing KeyPair
│   │       ├── pake.rs             # NEW: Ristretto255 pass generator (RFC 9496 §4.3.4) + K/confirm_s/confirm_c
│   │       ├── keychain.rs         # REWRITE: immutable home_peer client/owner inception + daemon owner inception
│   │       └── sig.rs              # REWRITE: rpp-peer-owner/1, rpp-local-auth/1, rpp-join/1, rpp-leave/1, rpp-env/1,
│   │                               #          rpp-art/1, rpp-head/1, rpp-gap/1, rpp-op/1, rpp-outcome/1, authority_sig
│   ├── wilco/                      # `wilco` peer daemon binary (quinn, rustls, redb, tokio — NO subcommands, NO hyper/JSON-RPC/MCP)
│   │   └── src/
│   │       ├── main.rs             # `wilco` daemon entry point (binds peer.lock, peer.redb, UDP :9420, 0600 peer.sock)
│   │       ├── sys.rs              # SALVAGE: XDG/runtime dirs, 0600 locks, signal handling, auto_bind
│   │       ├── tls.rs              # SALVAGE + UPDATE: Ed25519 RPK + 64 MiB/4 MiB QUIC flow-control windows
│   │       ├── discovery.rs        # SALVAGE + UPDATE: Avahi mDNS + Tailscale neighbor + open pass slot hint
│   │       ├── ipc_server.rs       # 0600 `peer.sock` server (`ipc_version: 1`, `rpp-local-auth/1`, native peer.redb history follow & transfer progress)
│   │       ├── blob_store.rs       # File-before-redb chunk/manifest store + FICLONE reflink + TransferLease GC serialization
│   │       ├── peer_db.rs          # peer.redb tables, ORIGIN_OUTBOX_* key-free spool & atomic write transactions
│   │       └── peer/
│   │           ├── mod.rs          # QUIC server/dialer (peer-only), admission_lock, pass slot table, Stream 0 scheduler
│   │           ├── graph.rs        # Latest-wins .peer board sync, 1-hash home verify, BFS <=64-hop routing
│   │           ├── relay.rs        # via forwarding & bounded 16-pipe 4 MiB pass-through bulk streaming
│   │           ├── groups.rs       # <P>.* reservations, exact-pattern peer_subscribe, replicas, pruning/gaps
│   │           └── offers.rs       # offer/claim/close state machine & host_clock_hwm_ms TTL enforcement
│   ├── roger/                      # Pure Rust participant client library (redb, tokio — NO CLI args, NO hyper, NO JSON-RPC/MCP, NO quinn/rustls)
│   │   └── src/
│   │       ├── lib.rs              # Embeddable `Client` + `OwnerAuthority` API (send, inbox, ack, receipt, blob, group, offer, follow, pass/join/leave)
│   │       ├── ipc_client.rs       # `pub(crate)` 0600 `peer.sock` transport (`ipc_version: 1`) + FICLONE/local-disk blob ingest & export
│   │       └── client_db.rs        # clients/<id32>.redb local intent/settlement log & consumer checkpoints
│   ├── roger-cli/                  # Human/shell command library (depends ONLY on `crates/roger`; zero MCP or raw `peer.sock` access)
│   │   └── src/
│   │       └── lib.rs              # Argument parsing, TTY pass prompt, human/JSON formatting, command-lifetime exit codes
│   └── roger-mcp/                  # Agent MCP `2026-07-28` library (native operations via `crates/roger`; no `roger-cli` or raw `peer.sock` access)
│       └── src/
│           ├── lib.rs              # McpEngine over `roger::Client` pool + optional `OwnerAuthority` (`kernel.md:46` constant schema)
│           ├── tools.rs            # Static SEP-2575 tools/list, SEP-2567 id handles, SEP-2322 pass elicitation
│           ├── protocol.rs         # Wire validation, pagination and elicitation state
│           ├── events.rs           # SEP-3415 mapping of `roger::Client::follow` onto MCP notifications
│           ├── subscriptions.rs    # Resource and task notifications
│           ├── resources.rs        # Native read projections, templates, prompts and completion
│           ├── skills.rs           # Bundled guides, manifests and file reads
│           ├── tasks.rs            # SEP-2663 async file-path blob upload/download Task lifecycle over `roger` transfer handles
│           ├── stdio.rs            # stdio JSON-RPC transport
│           └── http.rs             # Loopback HTTP/1.1 + h2c SSE transport (loopback bind and peer, Origin allowlist)
└── scripts/
    ├── check                       # Top-level gate running all four checks + cargo fmt/clippy/test
    ├── check-boundaries            # Enforces design-set presence, Markdown links, and six-crate Cargo DAG firewall
    ├── check-vocabulary            # Enforces consumer-activity, retired-term, and banned-phrase exclusions
    ├── check-harness-free          # Enforces zero harness/model names or SDKs
    └── check-no-poll               # Token-aware Rust check blocking unmarked sleep/interval/spin on correctness paths
```

### Concrete salvage audit fixes required when porting existing files

1. `crates/roger-wire/src/canon.rs`: Reject negative `Value::Int` in `write_canon_value` (not only on wire parse), and replace the legacy JSON-object `validate_and_hash_headers` (`{"k":"v"}`) with ordered array-of-pairs `[[key, value], ...]` (`<= 32` pairs, `C(headers) <= 131,072` bytes).
2. `crates/roger-wire/src/hlc.rs`: Remove `SEEN_ID_RETENTION_MS` (the deleted 7-day fresh-send cutoff) and replace `std::thread::sleep` in `tick_send_paced` with non-blocking `HlcError::ClockSkew` when `(wall + 1) - now_ms > 300_000`.
3. `crates/roger-wire/src/wire.rs`: Fix `atomic_write_file` to append `.tmp.<pid>.<atomic_counter>` to the file name instead of `Path::with_extension` so extensions are preserved and concurrent threads never share a temp filename.
4. `crates/wilco/src/tls.rs`: Configure `TransportConfig` with `receive_window(64 MiB)`, `stream_receive_window(4 MiB)`, `max_concurrent_uni_streams(8)`, and `max_concurrent_bidi_streams(1)` in `shared_transport_config`.

---

## 6. Ordered vertical implementation slices and red-on-base checks

Every slice cuts an isolated worktree, lands compiling seam stubs first, proves its `protocol.md` §7 check **red on the base**, implements the slice until green, and runs `scripts/check` (`check-boundaries`, `check-vocabulary`, `check-harness-free`, `check-no-poll`, `cargo fmt`, `cargo clippy`, `cargo test`).

| Slice | Scope | Paired `protocol.md` §7 conformance / crash check (proven red on base) |
| --- | --- | --- |
| **S1. Canonical wire, HLC, FastCDC & crypto** | `roger-wire` (`canon.rs` `[[k,v]]` headers + escaping, `hlc.rs`, `cdc.rs`, `manifest.rs`) and `roger-crypto` (`ed25519_strict.rs`, `pake.rs`, `keychain.rs` immutable `home_peer` + daemon `owner` inception, `sig.rs`). | Recompute all three §7 group-post signing vectors (`q-1`, `q-2`, and `q-3\tcafé`), reject non-canonical Ed25519/Ristretto255 points, reject any `home_peer` mutation on rotation, and verify FastCDC drip-reader parity + `1,048,576`-chunk ceiling enforcement. |
| **S2. Peer-only QUIC RPK, `0600` `peer.sock` IPC, `pass` PAKE & `free`/`bound`** | `crates/roger-wire/src/wire.rs`, `crates/wilco/src/{tls,ipc_server,peer_db,peer/mod}.rs` (`META`, `ADMITTED_PEERS`, `ENROLLED_CLIENTS`, `PINS`), `0600` `peer.sock` (`rpp-local-auth/1` nonce handshake), `admission_lock`, monotonic `slot` table (step-2 attempt charge, step-4 open+unexpired consumption), `leave` (`peer == self` + `last_leave_hlc`). | Reject `client`-role `wilco` on UDP `:9420` with `unauthorized`; enroll client over `0600` `peer.sock`; free peer `J` joins `Y` via pass `7-amber-wolf`, reconnects on `wilco`/`roger`, and a replayed pass (plus a 4th early-abort guess connection and a concurrent client `join` once `bound`) fails with `unauthorized`; owner `join` between bound `J` and `K` succeeds. |
| **S3. Direct Mail, custody, crash-safe `ack` & `receipt`** | `crates/roger/src/client_db.rs`, `crates/wilco/src/peer_db.rs` (`ENVELOPES`, `MAILBOX_QUEUE`, `MAILBOX_DEDUP`, `SETTLEMENTS`), non-destructive `PENDING_SENDS`, `pull`/`ack`/`ack_through`/`receipt`. | Origin crash after `<id32>.redb` commit before send retries to one accepted delivery; recipient crash after storing `seq 1` before `ack`, then receiving `seq 2`, settles `1` on restart without duplicate Mail or skipping holes. |
| **S4. 9-page 36 MiB manifest-first blobs, GC leases & Stream 0 preemption** | `crates/wilco/src/blob_store.rs` (`blobs/`, `FICLONE` reflink, `TransferLease` GC serialization), manifest-first `blob_need` (`want_manifest:true` -> `missing_ranges`) and `blob_fetch` (`manifest_only`, `ranges`), Stream 0 priority over 8 uni streams. | (a) Upload of an edited >500-chunk blob interrupted during manifest page 9 retries manifest first, transfers only changed chunk ranges (skipping held chunks while holding `TransferLease` against concurrent GC), commits, and serves after restart; (b) pausing a bulk record mid-stream on a live link lets an independent small `send` complete `accepted` on Stream 0 first. |
| **S5. `.peer` boards, 1-hash home proof, `via` routing & exit-safe `queued` spool** | `crates/wilco/src/peer/{graph,relay}.rs` (`<= 64`-hop loop-checked `via`, 16-pipe `4 MiB` pass-through bulk piping), live latest-wins `<X>.peer` propagation, `ORIGIN_OUTBOX_*` / `ORIGIN_PROOFS` key-free daemon spooling. | Short-lived client on `F` submits direct Mail (with a multi-chunk blob) and an `op` to offline `J` via `Y`, receives `F`-signed `queued`, and **exits completely** (`Y` returns `unavailable` with zero relay outbox); `J` connects to `Y` -> `Y.peer` propagates across hops to `F`, triggering `F` without polling or the client’s private key to complete delivery and record `J`'s signed `accepted` and `op_result` for a subsequent reader process on `F`. |
| **S6. Segmented `<peer>.*` groups, exact-pattern `peer_subscribe` & replicas** | `crates/wilco/src/peer/groups.rs` (`GROUPS`, `ARTICLES`, `GAPS`, `SUBS_LOCAL`, `SUBS_DOWNSTREAM`, `REPLICA_PROGRESS`), `group_create`, wildcard matching, route-change re-subscription, owner-signed `rpp-head/1` & `rpp-gap/1`, owner `retain`/`retire`. | Concurrent `ops.msg` creations at `P` (one wins, one `conflict`) and independent `H.ops.msg`; `J` subscribes to `F.ops.*` via `Y`, `F` posts article 8 with signed headers + blob and disconnects -> `Y` serves verified `(F.ops.msg, 8)` and `blob_fetch` while `F` is offline, and rejects any non-owner `rpp-gap/1`. |
| **S7. Indefinitely-open offers & persisted-clock post-claim `ttl_ms`** | `crates/wilco/src/peer/offers.rs` (`OPS`, `OFFERS`, `host_clock_hwm_ms`), atomic `claim`/`close`, custody-commit `[at_ms, expires_ms)` check on unseen claim-bound `send`. | Two claimants race on a days-old open offer across an immediate host crash; losing reply recovery + Carol retry both return Bob's `claimed` proof; Bob's claim-bound Mail commits before `expires_ms` (and recovers `accepted` on retry after `expires_ms`), while unseen claim-bound sends at/after `expires_ms` fail `unauthorized` and simulated clock rollback returns `unavailable`. |
| **S8. Embeddable `roger` client library (incl. native `follow`) + `wilco` & `roger-cli`** | `crates/roger/src/{lib,ipc_client,client_db}.rs`, `crates/wilco/src/main.rs`, `crates/roger-cli/src/lib.rs`, `src/bin/roger.rs`. | End-to-end multi-daemon test running `wilco` daemons and exercising `crates/roger` (including native `follow` reconnect at `after: 12` -> `13, 14, 15` and `bounded:true` watermark stop) from Rust and through `roger status|peers|pass|join|leave|identity|send|inbox|ack|receipt|blob|group|offer|claim|close|op-status` (including upgrading/restarting `roger` while `wilco` stays live, and rejecting mismatched `ipc_version` cleanly). |
| **S9. `roger-mcp` (stdio + loopback HTTP)** | `crates/roger-mcp/src` translates tools, tasks, event streams, subscriptions, resources, prompts and skills onto Roger. | `tests/s9_mcp.rs` checks replay across reconnect, loopback access, origin rejection, elicitation and task recovery. `tests/mcp-interop.mjs` checks both transports against a real client. |
| **S10. Pool crash-handoff & repository gate sweep** | Full §7 two-worker crash-recovery pool test + repository-wide `check-vocabulary`, `check-harness-free`, `check-no-poll`, and `cargo test --workspace`. | Worker 1 claims at `Y`, checkpoints through `(Y.ops.msg, 20)` via blob Mail, memoizes outbound request ID for article 21, and dies; Worker 2 restores checkpoint from replica, probes memoized ID without re-executing, completes 21, and `Y` still records Worker 1's original claim. |
