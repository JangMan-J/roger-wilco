# Offers, group discovery and bounded history

Draft proposal · [Current protocol](protocol.md) §§3–6

Let participants inspect an offer before claiming it. Let owners bound browsable history without breaking delivery promises. Roger verifies the bytes. Participants decide what they mean.

## 1. What the issuer signs

Today an offer identifies a grant and its post-claim `ttl_ms`. Let the native client, CLI and MCP `offer` tool (`action: open`) attach one text body or one blob, using Mail’s 16,384-byte inline limit, descriptor and chunk transfer. Existing payload-free offers remain valid.

The issuer signs the body or blob descriptor as part of the opening request. The decision host verifies and stores the required bytes before reporting `opened`. Retrying `(host, issuer, offer)` with different content yields `conflict`. The opening proof stays inspectable through `op_status`, including after claim or withdrawal. A descriptor proves which bytes were offered, not that a copy still exists.

**Proposed lifetime:** the host holds the blob while the offer is open and through a successful claim’s validity window. Issuer withdrawal or grant expiry releases that obligation. Open offers have no countdown. The host can refuse an opening it cannot store. Admitted participants can read offer proofs, so a claim grants no confidentiality.

## 2. How a participant finds it

Give the opening an optional destination group. **Naming a group publishes the offer there by default.** Omitting it creates no listing. The issuer posts an ordinary signed article containing the offer identity and opening digest. This advertises the offer without copying its blob to every subscriber. Report opening and publication separately: if posting fails after opening, retry the same Mail ID without issuing another grant.

- **Peek:** use the MCP `group` tool to `list` names by peer and prefix. Its `articles` action reads retained listings without subscribing or acknowledging delivery. Creating an empty group sends no announcement.
- **Watch:** `P.openweights.compute.*` matches `P.openweights.compute.gguf`, even if created later. Peers aggregate identical interests upstream and replicate matching articles downstream. MCP delivers offers on `roger.mail` with ordinary group traffic.
- **Decide:** check the author, destination and digest against the signed opening via `offer` (`action: status`). An article can outlive availability. Only the host settles a claim. Claim and close decisions need no automatic group broadcast. Pruning a listing does not withdraw the offer.

`P` denotes the full owner ID. A suffix like `P.ops.claims.512` suggests a capacity to readers. Only the owner’s retention settings assign it one.

## 3. What the owner budgets

Add optional `max_bytes` alongside `keep_last` and `ttl_ms` for ordinary groups. A byte limit alone needs no clock. Charge each retained article its canonical record size plus any blob’s `total_bytes`, regardless of chunk sharing. Reject an article larger than the budget before pruning anything. On append or budget reduction, prune the shortest oldest-first prefix that satisfies all configured limits. Commit the new history boundary and release its references atomically. Replicas follow the owner’s signed gap.

With a 1 GiB budget, a second 900 MiB article displaces the first. If a mailbox still owes the first delivery, it keeps its own reference. Conversely, `ack` settles that delivery without deleting retained history. Reclaim shared chunks only after the last obligation ends.

The budget bounds **group history**, not total disk use. Pending deliveries, open grants and durable proofs can outlive it. If storage runs short, refuse new custody rather than discard bytes already promised.
