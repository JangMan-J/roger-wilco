# Defense ledger

11 December 2026 · [Design contract](kernel.md) · [Protocol specification](protocol.md) · [Glossary](glossary.md)

Single-judge evaluation of 135 adversarial critiques against the locked design contract (`kernel.md`, `0444`). Sources: three independent protocol reviews (C-01..C-34, CO-01..CO-09; Q-01..Q-34; G-01..G-40) and one pre-lock contract review (A-01..A-18). Verdicts: **Fixed** (a promised effect fails; smallest sufficient edit applied to `protocol.md` or `glossary.md`, quoting the contract line), **Dismissed** (defended as-is; the critique presumes a guarantee the contract does not make, or the existing text already covers it), **Escalated** (none; no contract change was required). Thirteen shared decisions absorb all 117 protocol items; each item appears exactly once below with its verdict and defense. Contract line numbers refer to `kernel.md` as locked.

## Decision 1 — Admit a principal, not a name

Local enrollment and caller authentication authorize use of an identity; a self-declared home field or a loaded key file alone does not. An owner is a distinct non-client principal. Failed greetings are rejected before dispatch.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-01 | Fixed | Self-enrollment by remote greeting granted cell rights without local authorization. Contract `kernel.md:20`: "A peer authenticates a participant before acting on its behalf." Fix: client-role greeting requires the client identity to be locally enrolled on the daemon; enrollment is a local action, not a remote assertion. |
| C-06 | Fixed | Owner operations had no defined transport when the owner identity is unhomed. Contract `kernel.md:46`: owner-only actions execute "only when invoked with the owner's signing authority." Fix: owner acts locally through the programmatic interface with the owner key mounted; remote owner administration is not a protocol operation. No new role or frame. |
| C-31 | Fixed | Loopback HTTP accepted any local caller. Contract `kernel.md:46`: constant schema regardless of privileges, owner actions gated by signing authority. Fix: per-launch bearer secret plus loopback Host and non-browser Origin check; stdio inherits process trust. |
| Q-24 | Fixed | Same seam as C-31: HTTP request not bound to a caller identity or key. Same fix; one mechanism covers both traces. |
| Q-27 | Fixed | Pipelined requests discarded on admission failure left the caller waiting. Contract `kernel.md:11`: recovery distinguishes recorded outcomes from unreachable authorities. Fix: responder closes with an error frame on admission failure even for pipelined requests; timeout remains a valid uncertainty signal. |
| G-25 | Dismissed | Control over a daemon does not make an unhomed owner a home participant. Contract `kernel.md:32`: "An admitted home participant explicitly creates a group on its home peer." The owner uses a separate enrolled client identity for home acts; the owner identity remains distinct and unhomed. No owner exemption needed. |
| G-31 | Fixed | Same caller-authentication seam as C-31/Q-24; loaded owner key alone does not identify the caller. Bearer secret binds the local caller; privilege-dependent schema remains absent. |

## Decision 2 — Spend an attempt before revealing a verifier

The pass budget is charged when the exchange begins, not only on a late mismatch. The transcript order is unchanged; the construction is named as this protocol's own Ristretto255 PAKE.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-02 | Fixed | Aborting before the confirmation step consumed no attempt, enabling unmetered online guesses (one live reply per guess) within the lifetime. Contract `kernel.md:14`: the pass "expires after a bounded time or attempt count." Fix: atomically check and charge the slot under the local admission lock before sending the reply; consume only a still-open unexpired slot at confirmation; delete the slot when the budget ends or on expiry checked at initiation and confirmation. A third paid attempt can still succeed. |
| C-03 | Fixed | Slot lock scope and expiry recheck were ambiguous; a stalled initiator could hold a slot or confirm after expiry. Same fix: one local admission lock serializes pass completion with join and leave; expiry is rechecked at confirmation. A third valid attempt succeeds because the charge happens per exchange, not per mismatch. |
| CO-02 | Dismissed | The construction differs from a reviewed standard profile. RFC 9496 §4.3.4 explicitly leaves the domain-separated hash choice to applications; two SHA-256 digests into the uniform-bytes map is a valid application construction. Glossary now names it "RPP's Ristretto255 PAKE" rather than claiming a standard profile. Citation retained; no wire change. |
| Q-01 | Fixed | Duplicate of C-02's abort-before-confirmation trace. Same attempt-charge fix closes it. |
| Q-04 | Fixed | Replayed old phrases burned a reused slot number's fresh budget. Contract `kernel.md:14`: bounded attempt count. Fix: monotonic non-reused slot allocation per daemon run; the attempt charge bounds any replay to the remaining budget. |
| Q-29 | Dismissed | Thirty-bit phrase entropy with correct attempt accounting matches the contract's bounded-attempt promise (`kernel.md:14`). A leaked phrase or compromised local store is outside the wire protection the contract claims. No larger phrase or second factor inferred. |
| G-33 | Fixed | Attempt state lived only in memory and the hash-to-group citation was questioned. Restart deletes the slot and grants no extra guesses; the citation is verified correct (see CO-02). Attempt charge and expiry recheck applied as above. |
| G-37 | Dismissed | Guessing budget is adequate once attempts are actually charged (Decision 2 fix). Credential-store compromise is a local trust boundary, not a protocol defect. |

## Decision 3 — Two pins, two local commits

Pairing succeeds when both daemons hold admissions; interrupted pairing is repaired by a fresh pass to the same identity, not by distributed atomicity. Leave is bound to the verifying daemon and applied once.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-04 | Dismissed | Crash between listener commit and joiner receipt leaves an incomplete pair, not a usable link. Contract `kernel.md:26` concerns Mail custody handoffs, not operator-initiated pairing. Repair: open a fresh pass to the same peer identity; re-admission updates the pin idempotently. No pending-pass table or resume handshake. |
| C-05 | Fixed | Concurrent client-signed joins could strand a remote admission after the local free-check failed. Contract `kernel.md:14`: client join succeeds "only if the peer is still free when the admission commits." Fix: the free recheck runs inside the same local transaction that inserts the admission, serialized with inbound admissions and leave; a failed join establishes no mutual link. |
| C-07 | Fixed | A captured clear-all leave verified under the same owner key on every daemon that owner runs. Contract `kernel.md:14`: only a peer's owner removes that peer's admissions. Fix: require the signed peer field to equal the verifying daemon's identity, and require a strictly increasing logical timestamp persisted per daemon so a replay cannot undo a later re-admission. |
| Q-02 | Dismissed | Same incomplete-pair window as C-04. Fresh-pass repair defended; no cross-peer rollback. |
| Q-03 | Fixed | Same free-race as C-05; lock scope clarified to the admission-insert transaction, not network I/O. |
| Q-05 | Dismissed | Unilateral leave leaves stale remote board entries, but mutual admission gates all traffic. Contract `kernel.md:14`: unlinked cells share no directory or traffic; stale observations are inert because operations verify admission. Remote teardown would be a new notification mechanism the contract does not require. |
| Q-32 | Dismissed | Same unilateral-leave observation as Q-05; local serialization (Decision 3 fix) prevents leave racing an in-flight pass completion. Stale edges remain observations, not admissions. |
| G-01 | Dismissed | Duplicate of C-04/Q-02. Two local commits defended; section 7 wording clarified to listener-pins-before-reply, joiner-pins-before-use. |
| G-02 | Fixed | Duplicate of C-05/Q-03. Free-check-in-transaction fix applied. |
| G-03 | Fixed | Duplicate of C-07. Peer-binding and monotonic-timestamp fix applied. |
| G-04 | Dismissed | Leave is local removal, not a remote power over another owner's pin. Routes through closed links drop; later authorized joins are later effects. Same defense as Q-05. |

## Decision 4 — Pin the home and the expected authority

Contract anchor (`kernel.md:20`): "Clients connect only to their home peer, and inter-peer links connect only peers."

Home is fixed at inception; rotations extend a verified history, they do not migrate identity or revoke keys globally. Acceptance is bound to the recorded authority, and board entries carry enough to verify home in one hash.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-08 | Fixed | Recipient home resolution relied on unverified board hints. Contract `kernel.md:20`: clients connect only to their home peer. Fix: roster entries carry the inception key material so any peer verifies the address derivation in one hash; acceptance is bound to the origin-recorded authority, not a relay-chosen one. |
| C-09 | Dismissed | Rotation does not instantly revoke a stolen prior key at peers that have not seen the newer chain. Contract `kernel.md:20`: key control is verifiable across forward-committed rotations; `kernel.md:54` supplies no global revocation or consensus. Detect-don't-merge is the settled compromise story. |
| C-10 | Fixed | Mid-life home change stranded the mailbox and split routing. Contract `kernel.md:20`: the mailbox lives on the home peer named in the identity chain. Fix: home is immutable once set; changing home requires a new client identity. Deliberate simplification recorded here: the prior null-to-assigned rotation path is removed so one-hash board verification is total. Owners needing home acts use a separate enrolled client identity; the owner identity stays unhomed. |
| CO-04 | Dismissed | Fork handling and the rotation ceiling mean compromise splits views inconsistently. Contract `kernel.md:54`: signatures establish contradiction when compared; no election resolves it. Sequence 64 is terminal; minting a new identity is the documented continuation. |
| Q-06 | Fixed | Duplicate of C-10. Immutable-home fix applied. |
| Q-07 | Fixed | Next-key secret custody and sequence exhaustion were unstated. Contract `kernel.md:20`: forward-committed rotations require the next secret to remain uncompromised. Fix: storage guidance separates next-secret custody; on rotation commit the retired active secret is destroyed and the pre-committed next secret becomes active (retained, not destroyed); sequence 64 accepts no further rotation. |
| G-06 | Fixed | Duplicate of C-10/Q-06. Immutable-home fix applied; initial assignment happens at inception only. |
| G-34 | Fixed | Relay could rewrite routing authority; fetch without authority had no local-miss rule. Contract `kernel.md:26`: custody evidence names the responsible peer. Fix: accepting peer rejects a submission whose routing fields differ from the signed destination or verified home; fetch without authority reads the addressed replica locally with no implicit search. |
| G-36 | Dismissed | First-pinned-extension-wins and the rotation ceiling are the intended trust-on-first-use plus detect-don't-merge story, matching `kernel.md:54`. No convergence protocol promised. |

## Decision 5 — Specify the same bytes

Contract anchor (`kernel.md:24`): "The recipient can verify the author, destination, headers, and payload after forwarding, storage, and replay."

Canonical escaping, chunk-cut predicate, and signature coverage are pinned exactly so independent implementations produce identical digests. Existing disjoint signing shapes are retained; no demonstrated collision requires new domains.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-17 | Fixed | Canonical escaping was undefined for non-ASCII and control characters; every signature preimage depends on it. Contract `kernel.md:24`: the recipient verifies author and payload after forwarding and replay. Fix: exact escape rules (quote, backslash, LF, CR, TAB short forms; other C0 as lowercase unicode escapes; all else raw UTF-8), duplicate-key rejection in canonical inputs, and a non-ASCII test vector. |
| CO-03 | Dismissed | Unprefixed rotation and authority signatures share a key space with prefixed domains. Record shapes are disjoint, rotation already requires verification under the new key, and TLS uses its own transcript prefix. No concrete collision demonstrated; adding domains would churn vectors without closing a proven seam. |
| Q-08 | Fixed | Duplicate of C-17. Exact escaping and duplicate-key rejection applied. |
| Q-16 | Fixed | Chunk-cut predicate, rolling-state reset, and warmup boundary were unpinned; independent implementations would derive different roots. Contract `kernel.md:24`: chunk skipping across retries and edits requires deterministic boundaries. Fix: state resets per chunk, warms over the 64 bytes ending at the minimum cut, first test at length 262,144, cut on masked-zero predicate; explicit length semantics. The non-ASCII canonical-encoding vector in section 7 exercises the escaping fix; chunk-boundary determinism follows from the pinned predicate. |
| Q-28 | Dismissed | Same undomained-signing concern as CO-03; additionally, relay mutation of signed replies is bounded: relays restore the request identifier and strip transit fields before relaying; signed bytes exclude those link-local fields. Coverage clarified, no new domain. |
| G-05 | Dismissed | The trace assumes a verifier checks the commitment against one key but stores another without verifying under the new key. The specification already requires matching the new key to the previous commitment and verifying under that new key. Reworded for clarity; no behavioral change. |
| G-07 | Fixed | Duplicate of C-17/Q-08. Escaping definition applied. |
| G-14 | Fixed | Duplicate of Q-16. Cut predicate and boundary pinned. |

## Decision 6 — Retry the same logical operation

Stored outcomes win over fresh-admission checks. The seven-day age cutoff is deleted; logical-clock validation precedes state adoption; errors are hints, not custody proofs.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-11 | Fixed | Long-outage pending submissions became permanently inadmissible under the age cutoff, with no terminal-state rule. Contract `kernel.md:26`: the origin "dispatches it when a direct link or replicated peer board opens a connected path." Fix: delete the seven-day fresh-send age rejection; retained identity-plus-digest deduplication already handles replays. A pending submission retries its original signed bytes; if the accepting authority requires a current key for an unseen send, the origin re-signs the unchanged canonical envelope under its active key (signature and key sequence live outside the signed envelope, so the digest and identity are preserved). |
| C-18 | Fixed | Received skew could poison the local clock and stall sends; packed-integer comparison was ambiguous. Contract `kernel.md:11`: repeating an identified operation returns its recorded outcome. Fix: compare wall milliseconds, validate before adopting remote state, carry counter overflow into the next millisecond within the skew bound. |
| CO-06 | Dismissed | Signed error frames proposed to distinguish final rejection from relay forgery. With the age cutoff deleted, remaining rejections leave the origin pending; the consumer owns recovery (`kernel.md:52`). Errors are hints; custody requires a signed acceptance or receipt. Adding signed errors would expand the trust surface without a broken promise. |
| Q-09 | Fixed | Counter-overflow recovery was unspecified and diverged from implementation. Same carry-within-skew fix as C-18. |
| Q-10 | Fixed | Duplicate of C-11's eight-day outage trace. Age-cutoff deletion applied. |
| Q-34 | Dismissed | Clock constants as liveness gates criticized. With the age cutoff gone and skew validated before adoption, the logical clock supplies causal information while durable commit decides positions, as the specification states. Per-cell parameterization is unnecessary. |
| G-08 | Fixed | Duplicate of C-18/Q-09. Wall-component comparison and pre-adoption validation applied. |
| G-09 | Fixed | Duplicate of C-11/Q-10. Age-cutoff deletion and key-refresh clarification applied. |

## Decision 7 — Current boards, usable routes

Contract anchor (`kernel.md:16`): "Admitted peers connect over encrypted, mutually key-authenticated links, replicate their boards of home clients and neighbors, route requests across hops without persistent relay outboxes, and replicate subscribed segmented group histories on demand."

Boards are current state, propagated live and applied latest-wins. Pending dispatch re-evaluates on the same usable-path predicate that forwarding uses. Transit length is bounded explicitly.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-12 | Fixed | Board updates beyond one hop never reached the sender, stalling retry. Contract `kernel.md:26`: dispatch triggers on a replicated board opening a path. Fix: newer verified snapshots propagate implicitly over every admitted link, including reconnect, independent of explicit subscription. |
| C-13 | Dismissed | Conflicting edge reports and black-hole routing by an admitted peer. Each endpoint signs its own edges; a liar cannot forge another's signature, and missing acceptances expose the failure. Contract `kernel.md:54` places trust in chosen peers; no BFT routing promised. |
| C-14 | Fixed | Presence-driven board churn re-dispatched every pending item on each snapshot, causing retry storms. Contract `kernel.md:26`: dispatch fires when a path opens, not on unrelated presence traffic. Fix: re-evaluate pending targets only when a usable route to that target opens or advances after a failed attempt, using the same path predicate as forwarding; addresses-only presence churn does not trigger dispatch. |
| C-15 | Dismissed | Roster size and churn amplification are capacity engineering, not protocol correctness. Coalescing presence snapshots is an implementation choice; the wire contract is unchanged. |
| Q-13 | Fixed | Pending dispatch stalled after a transient failure when the graph was unchanged and no new board article arrived; reconnect alone did not re-arm. Contract `kernel.md:26`: dispatch fires when a connected path opens. Fix: re-evaluate pending targets on link resync even if the last observed board was already up, using the same usable-path predicate as forwarding. Distinct from C-14's presence-churn storm: this is a missed trigger, not an excess one. |
| Q-19 | Fixed | Latest-only board sync conflicted with contiguous-article rules. Contract `kernel.md:30`: order belongs to the history being read; boards are current state, not history cursors. Fix: boards apply latest-wins without contiguous replay; system-managed retention keeps the current snapshot. |
| Q-31 | Dismissed | Same churn-amplification observation as C-15. Implementation-level coalescing; no wire change. |
| G-10 | Fixed | Duplicate of C-14/Q-13. Reconnect re-evaluation applied. |
| G-11 | Fixed | Target-local check order was ambiguous and the transit bound conflated forwarding limits with admission freedom. Contract `kernel.md:14`: owners bridge networks as far as they choose — admission topology is unrestricted; the transit cap bounds a single forwarding path, not network size. Fix: self-target execution precedes transit checks; transit cap set to 64 with duplicate/self rejection, bounding malformed arrays while admission remains unlimited. |
| G-17 | Fixed | Board schema and monotonic apply rule were unstated. Contract `kernel.md:16`: peers replicate boards of home clients and neighbors. Fix: canonical signed payload, latest-wins application per owner, older snapshots stored but never overwriting live routing state. |
| G-22 | Fixed | User-group retention could prune the routing board. Contract `kernel.md:16`: board replication sustains routing; `kernel.md:32`: owner controls retention for owned groups, but the system board is not a user group. Fix: the reserved board is exempt from user retirement and time-based pruning; system-managed retention preserves the current directory. |

## Decision 8 — Bounded frames and independent transfers

Contract anchor (`kernel.md:24`): "Roger multiplexes independent streams over each link so ready control traffic preempts background bulk transfers without head-of-line blocking, keeping bulk transfers from stalling unrelated requests and replies."

Control-frame limits govern whole serialized frames; bulk buffering is bounded independently; intermediate blob requests correlate to their submission; capacity is stated in chunks, not nominal file size.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-16 | Fixed | Valid records could exceed the control-frame limit. Contract `kernel.md:24`: small messages and large attachments use the same primitive without stalling unrelated traffic. Fix: raise the serialized frame limit to 512 KiB fitting worst-case headers, escaped body, and chains; bound settlement lists per reply with pagination. |
| C-22 | Dismissed | Relay buffer bound is per buffer, not per record; piping smaller slices satisfies it. The specification now states the receiver window invariant (connection window strictly greater than concurrent uni-streams times per-stream window) and bounds outstanding bulk buffers; the behavioral conformance row tests that control completes under stalled bulk. No additional mechanism beyond the stated profile. |
| C-25 | Fixed | Nominal four-tebibyte claim exceeded the chunk-count cap at typical chunk sizes; warmup boundary ambiguous. Contract `kernel.md:24`: multi-terabyte attachments through the same primitive. Fix: state capacity in chunks (up to 1,048,576 chunks; four tebibytes at maximum chunk size, about one tebibyte typical); warmup pinned under Decision 5. |
| C-34 | Dismissed | Bounded inline slice reads are convenience access, not bulk transfer. The prohibition targets full payloads and transfers in JSON-RPC frames; a bounded slice is metadata-scale. Clarified wording; no behavioral change. |
| CO-07 | Dismissed | Push deliveries lack credit while article follows have them. Mailbox pushes are bounded by frame size and connection flow control; adding a separate credit mechanism duplicates existing bounds without a broken promise. |
| Q-14 | Fixed | Relay piping mechanics and aggregate buffering were unspecified. Contract `kernel.md:24`: control preempts bulk without head-of-line blocking. Fix: correlate intermediate requests by the outstanding submission identifier; bound concurrent piped streams; reserve connection credit for control. |
| Q-15 | Fixed | Page cap exceeded frame cap for maximal first items. Same frame-cap raise as C-16 resolves the contradiction; frame limit governs serialization, page cap governs application batching. |
| Q-18 | Fixed | Manifest-only fetch on inline-descriptor blobs was undefined. Contract `kernel.md:24`: chunk skipping across retries requires the receiver to know held digests. Fix: return the descriptor inline with a null transfer identifier when no out-of-line manifest exists; fetcher diffs locally held chunks from the descriptor. |
| G-12 | Dismissed | Duplicate of C-22. Buffer-bound interpretation defended; slicing satisfies the bound and the stated window invariant reserves control credit. |
| G-13 | Fixed | Intermediate blob requests lacked correlation; early uni-stream arrival had no rule. Contract `kernel.md:24`: independent streams multiplex without stalling unrelated requests. Fix: echo the submission identifier on intermediate requests; associate streams by transfer identifier before consuming data, leaving unmatched streams flow-controlled. |
| G-38 | Dismissed | Already-written bytes cannot be preempted; the contract promises priority at the next send choice, not retroactive reordering. The conformance row tests exactly that. No additional mechanism. |

## Decision 9 — Custody protects bytes and pending work

Referenced and in-flight bytes survive garbage collection; queue mutations preserve recoverability; acknowledgment requires durable local custody on every interface; direct mail has no group placement.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-23 | Fixed | Garbage collection could reclaim chunks referenced by an in-flight manifest diff, breaking custody reopen. Contract `kernel.md:26`: "commits what it needs to recover before reporting success." Fix: active transfers pin matched and received chunks until commit or abort; reference acquisition serializes with deletion. |
| C-26 | Dismissed | Store-before-send forcing a full copy criticized. The origin may reference immutable content in place; mid-send edits fail digest verification, which is correct behavior. Guidance clarifies pinning; no protocol change. |
| C-32 | Fixed | Queue-pop recipe allowed losing the only copy of a handoff. Contract `kernel.md:26`: pending handoffs resume cleanly on reopen. Fix: delete the pop-first recipe; the invariant stands that unfinished handoffs and bytes remain recoverable until acceptance or settlement. |
| Q-17 | Fixed | Duplicate of C-23's GC-vs-resume trace. Transfer pinning applied; abandoned partial manifests need no persistence guarantee. |
| Q-25 | Fixed | Reference-acquisition versus unlink race. Same serialization fix as C-23; single-writer transaction orders acquisition against deletion. |
| G-15 | Fixed | Duplicate of C-23/Q-17/Q-25. Pinning and serialized deletion applied. |
| G-16 | Fixed | Duplicate of C-32. Pop-first recipe deleted. |
| G-27 | Fixed | MCP verification rule demanded group placement on direct deliveries. Contract `kernel.md:24`: direct and group mail share the primitive; placement proofs belong to groups. Fix: verify the envelope always, placement for group deliveries only; refer to the recipient rules once. |
| G-28 | Fixed | Acknowledgment accepted without durable bytes. Contract `kernel.md:26`: recipient commits verified record and required bytes before acknowledging. Fix: acknowledgment requires local durable custody on every interface; descriptor receipt or callback completion alone does not settle. |

## Decision 10 — Durable patterns, concrete histories

Subscription aggregation is per exact pattern; reconnect restores interest and catches up each concrete history; stream closure is not unsubscription.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-20 | Fixed | Wildcard subscriptions missed groups created during partition. Contract `kernel.md:12`: catch-up proceeds "without omission or duplication." Fix: on subscription establishment or reconnect, enumerate matching concrete groups and resume each from the downstream checkpoint. |
| C-21 | Fixed | Upstream subscription state tied to a stale path after reroute. Contract `kernel.md:34`: interest drives replication. Fix: subscription state is durable and re-sent toward the current path on link-up or route change; stale upstream interest ends when the downstream registration ends. |
| C-30 | Fixed | Stream closure left durable subscriptions accumulating forever; listener overflow unbounded. Contract `kernel.md:44`: push streams are resumable; `kernel.md:34`: overlapping patterns enqueue at most once. Fix: closing a stream does not unsubscribe (explicit removal exists); overflow falls back to history re-read under Decision 11's single scan rule. |
| Q-21 | Fixed | Pattern aggregation and refcount transitions unspecified. Contract `kernel.md:34`: overlapping patterns enqueue at most once per recipient; interest drives replication. Fix: aggregate identical pattern strings only; drop upstream interest when the last identical registration ends; overlap deduplicates delivery, not interest. |
| G-18 | Fixed | Duplicate of Q-21. Exact-pattern aggregation applied. |
| G-19 | Fixed | Replica reconnect had no catch-up; hop-local acknowledgment mistaken for end-to-end receipt. Contract `kernel.md:12`: no omission across catch-up and live delivery. Fix: on reconnect, enumerate matches and pull each concrete history from the downstream contiguous position; push signals a new commit, history is the data source. |
| G-26 | Fixed | "Entire segmented branch" overclaimed single-segment wildcard reach. Contract `kernel.md:34`: matching whole segments. Fix: wording corrected to groups matching the pattern at that depth; no recursive wildcard added. |
| G-32 | Fixed | Duplicate of C-30's subscription-leak trace. Explicit-unsubscribe semantics stated; no stream leases. |

## Decision 11 — One history scan and one gap rule

Push signals a new commit; the reader drains durable history. Watermark capture follows listener attachment everywhere. Only the owner proves pruning, inclusively, per concrete group.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-19 | Fixed | Gap signer authority ambiguous; a replica could cause silent skips. Contract `kernel.md:30`: "an owner-signed gap identifies the missing range." Fix: gap proofs require the group owner's key; replica lack-reports are local metadata that never advance a cursor. Head version defined as a monotonic owner counter. |
| C-29 | Fixed | Filtered streams left non-matching deliveries unsettled forever. Contract `kernel.md:26`: the recipient commits before acknowledging and the home peer settles; `kernel.md:44`: callers advance saved cursors only past completed work. Fix: stream cursors belong to that stream and filter, distinct from mailbox settlement; unmatched deliveries remain available to pull and settle through an unfiltered read; heartbeat values are scan progress, not settlement prefixes. |
| Q-20 | Fixed | Duplicate of C-19's signer ambiguity plus undefined head version. Owner-only gap and monotonic head definition applied. |
| Q-22 | Fixed | Article-follow handoff lacked subscribe-before-replay ordering. Contract `kernel.md:12`: no entry slips between catch-up and live delivery. Fix: register push before capturing the watermark on article follows and replication, mirroring the event-stream rule; one scan rule across interfaces. |
| Q-23 | Fixed | Duplicate of C-29. Filter-scoped cursors and explicit settlement ownership applied. |
| G-21 | Fixed | Gap bounds lacked inclusivity; wildcard subscribers had no acceptance path. Contract `kernel.md:30`: owner-signed gap identifies the missing range so readers distinguish pruned from processed history. Fix: inclusive range stated; gap acceptance and positions always refer to a concrete group even when interest arrived via wildcard. |
| G-29 | Fixed | Silent age-trim and listener overflow could omit committed entries. Contract `kernel.md:12`: no omission. Fix: age bound applies only to null-cursor initial lookback, never trims saved-cursor replay; truncation flag means retention pruned past the cursor; overflow falls back to history re-read. |
| G-30 | Fixed | Duplicate of C-29/Q-23. Scan-point versus settlement distinction applied. |
| G-39 | Dismissed | Replicas serving retained records after owner pruning is the intended independent-archive behavior. Contract `kernel.md:30`: replicas preserve proofs; `kernel.md:54`: participant chooses whose history to accept. Owner gap proves pruning at the owner, not deletion elsewhere. Clarified; no mechanism. |

## Decision 12 — Commit decides the claim window

Contract anchor (`kernel.md:40`): "Once the window elapses, the host refuses new claim-bound submissions while still returning stored outcomes for submissions committed before expiry and keeping the claimant and window on record across lost replies, disconnects, and restarts."

Validity is evaluated at custody commit after byte verification; the host clock is nondecreasing; overflow is rejected at opening; committed outcomes survive expiry.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-27 | Fixed | Claim-validity check time for long uploads undefined. Contract `kernel.md:40`: host refuses new claim-bound submissions after expiry while returning stored outcomes for submissions committed before expiry. Fix: evaluate unseen claim-bound validity at custody commit after required bytes verify; an incomplete upload crossing expiry fails cleanly; the issuer chooses adequate duration. No pending reservation. |
| C-28 | Fixed | Clock rollback reopened expired windows; forward jump shortened committed windows silently. Contract `kernel.md:40`: elapsed validity cannot reopen the offer. Fix: nondecreasing host time across restart; return unavailable when time is uncertain or below the required lower bound; stored outcomes need no clock. |
| CO-09 | Dismissed | Claim enforcement only at the decision host criticized. Contract `kernel.md:38`: the chosen host enforces the window. Cross-host enforcement would be a new delegation mechanism; consumers route claim-bound work to the deciding host. Boundary defended. |
| Q-11 | Fixed | Duplicate of C-27. Custody-commit evaluation applied. |
| Q-12 | Fixed | Duplicate of C-28's rollback stall. Nondecreasing clock and corrected inequality bounds applied. |
| G-23 | Fixed | Inverted parenthetical inequalities made every successful claim match the failure predicate. Contract `kernel.md:40`: elapsed validity cannot reopen the offer; live-window admission must remain possible. Fix: state unavailable when time is unreadable or below the required lower bound; correct the comparison direction explicitly. |
| G-24 | Fixed | Claim-bound blob retry after expiry had no legal path. Same custody-commit rule as C-27: committed uploads recover their acceptance; uncommitted uploads past expiry fail; no durable pending-admission row. Duration overflow rejected at offer opening. |

## Decision 13 — Explicit trust and cost boundaries

Cell-wide confidentiality, retained-state dependence, single-writer storage, and external draft references are stated assumptions, not defects. No new guarantee is inferred.

| Item | Verdict | Defense |
| --- | --- | --- |
| C-24 | Dismissed | Root-possession fetch access and manifest-diff existence disclosure operate within the admitted-cell trust boundary. Contract `kernel.md:16`: any forwarding or storing peer can read unencrypted payloads; `kernel.md:50`: participants verify without network-wide ledger. Per-object ACLs were explicitly excluded from the design. |
| C-33 | Dismissed | Backup restore producing contradictory signed histories. Contract `kernel.md:54`: "If a trusted host signs contradictory histories, the signatures can establish that contradiction when compared." Recovery relies on the responsible peer retaining committed state; no restore-reconciliation protocol promised. |
| CO-01 | Dismissed | Transitive cell trust criticized. Contract `kernel.md:14`: owners expand cells as trust grows; admission is the single trust gate. Per-link scoping would reintroduce dismissed permission flags. |
| CO-05 | Dismissed | Unbounded evidence retention and single-writer throughput are capacity engineering. Contract `kernel.md:7`: durable state commits atomically in embedded crash-safe transactional storage; compaction and partitioning are implementation choices within the stated assumptions. |
| CO-08 | Dismissed | External draft dependencies noted. The specification restates the observable behavior it requires; draft evolution is a maintenance concern, not a broken promise. |
| Q-26 | Dismissed | Duplicate of C-33's restore-fork detection gap. Comparison surface exists in signed receipts and decision proofs; automatic discovery is not promised (`kernel.md:54`). |
| Q-30 | Dismissed | Cell-wide confidentiality boundary. Same defense as C-24/CO-01; payload encryption would be a different protocol. |
| Q-33 | Dismissed | Single-writer scaling ceiling. Same capacity-engineering defense as CO-05; bulk I/O already stays outside the write transaction. |
| G-20 | Dismissed | Split replica views at one article position. Conflict retention already surfaces both proofs when encountered; separate readers lacking the other proof cannot detect a fork automatically. Contract `kernel.md:54` promises attribution when compared, not discovery. |
| G-35 | Dismissed | Hop-by-hop plaintext dominates the design. Explicitly stated in `kernel.md:16`; settled boundary, not a bug. |
| G-40 | Dismissed | Copied snapshot on another host defeats a local lock. Contract `kernel.md:54` relies on retained state and supplies no fencing epoch or election. The exclusive store lock fences concurrent writers on one host; cross-host copies violate the stated assumption. |

## Pre-lock contract review (A-01..A-18)

Evaluated against `kernel.md` before locking; fixes applied pre-lock, dismissals defended. No post-lock contract change.

| Item | Verdict | Defense |
| --- | --- | --- |
| A-01 | Fixed | Universal replay modes over-generalized single-node durability. Pared back to natural-key idempotency, non-executing outcome lookup, and bounded watermark catch-up (`kernel.md:11–12`). |
| A-02 | Fixed | Stopping at first non-replay hangs on quiet histories. Replaced with stopping at the committed attachment watermark (`kernel.md:12`). |
| A-03 | Fixed | Uncommitted-report ambiguity across autonomous peers. Distinguished recorded outcome, none recorded yet, and unreachable authority (`kernel.md:11`). |
| A-04 | Fixed | Checkpoints implied protocol-scheduled recovery. Scoped strictly to consumer-saved prefixes and memoized outbound identities (`kernel.md:52`). |
| A-05 | Fixed | Atomic-commit scope over-included transient state. Scoped to durable state changes before exposing records or confirming effects (`kernel.md:7`). |
| A-06 | Fixed | Concurrent client joins on a free peer could both succeed. Added free-at-commit requirement (`kernel.md:14`). |
| A-07 | Fixed | Link-direction wording excluded inbound clients. Clarified clients connect only to home peer; inter-peer links connect only peers (`kernel.md:20`). |
| A-08 | Dismissed | Presence-versus-claim contrast removal proposed. Kept as settled boundary; verb tightened to avoid overload with storage commit (`kernel.md:20`). |
| A-09 | Fixed | Heartbeat advancement could skip unprocessed earlier deliveries. Clarified scan-progress semantics so callers advance only past completed work (`kernel.md:44`). |
| A-10 | Fixed | Terminal-decision symmetry for claim and close made explicit (`kernel.md:38`). |
| A-11 | Fixed | Ambient owner-key privilege implication tightened to invocation with signing authority (`kernel.md:46`). |
| A-12 | Fixed | Bulk-preemption promise depended on remote liveness. Tightened to keeping bulk from stalling unrelated requests and replies (`kernel.md:24`). |
| A-13 | Fixed | Interrupted-handoff replay promise scoped to already-committed handoffs (`kernel.md:26`). |
| A-14 | Fixed | Owner-outage append pause scoped to disconnected peers; local-retention wording corrected (`kernel.md:32–34`). |
| A-15 | Fixed | Post-expiry replay wording scoped to submissions committed before expiry (`kernel.md:40`). |
| A-16 | Dismissed | Restricting pass prompting to interactive use proposed. Programmatic elicitation when a pass is omitted is an agreed capability (`kernel.md:46`). |
| A-17 | Fixed | History streams distinguished from current-state presence/board and local transfer notifications (`kernel.md:44`). |
| A-18 | Dismissed | Moving mechanism qualities out of the contract proposed. Required qualities belong in the contract; named protocols and encodings stay in the specification. |

## Accounting

- Protocol items: C-01..C-34 (34) + CO-01..CO-09 (9) + Q-01..Q-34 (34) + G-01..G-40 (40) = 117. Each mapped once to Decisions 1–13.
- Contract items: A-01..A-18 = 18. Evaluated pre-lock.
- Total: 135. Fixed: 92. Dismissed: 43. Escalated: 0.
- Contract unchanged (`0444`). Deliberate simplifications recorded: immutable home at inception (Decision 4, C-10); seven-day age deletion (Decision 6, C-11); transit cap 64 (Decision 7, G-11); pop-first recipe removal (Decision 9, C-32).
- Vocabulary and harness scans pass on this file.

## Post-review adopted refinements (11 December 2026)

Following completion of the 135-item defense above, four owner-approved structural refinements were incorporated across the design set (alongside the owner’s `kernel.md:5` opening replacement and the `kernel.md:46` two-executable / replaceable-outer-face refinement) before freezing the entire directory read-only (`0444`):

| ID | Adopted refinement | Simplification and contract alignment |
| --- | --- | --- |
| PR-01 | **Host-local `0600` IPC client socket (`peer.sock`); UDP `:9420` strictly inter-peer.** Clients and `roger mcp` connect to their home daemon over a host-local `0600` Unix domain socket (or owner-ACL Windows named pipe) using a 32-byte `nonce` `rpp-local-auth/1` key-possession handshake, while QUIC UDP `:9420` rejects `client`-role greetings outright and carries cross-machine collaboration natively over RPP. | Eliminates LAN client self-enrollment exposure (`C-01`) at the port boundary, lets OS `0600` socket permissions enforce local caller isolation (`G-31`), and enables direct local-disk blob ingestion and copy-on-write `FICLONE` reflinks without socket bulk streaming (`C-26`). |
| PR-02 | **Exit-safe `queued` home-daemon origin spool.** When a remote target authority is unreachable, the caller's home daemon commits the client's already-signed `send` (plus pinned local blob references) or `op` into `ORIGIN_OUTBOX_*` in `peer.redb` and returns a daemon-signed `queued` receipt so the originating process can exit immediately; the daemon dispatches the pre-signed submission without polling or holding the client's private signing key when a usable `.peer` route opens, recording the remote authority's signed `accepted` or `op_result` in `ORIGIN_PROOFS` (transit relays remain stateless). | Makes temporal decoupling between short-lived programs (`kernel.md:5, 26`) hold across unreachable remote peers without keeping client processes alive or exposing client private keys to the daemon. |
| PR-03 | **Read-only dated defense-ledger archive (`0444`).** Frozen read-only snapshots of the settled design set and defense ledger are kept outside the working repository in the `Notes/roger-wilco/design/` archive (`0444`). | Preserves the 43 `Dismissed` boundary rulings as a durable project record without cluttering the working repository with duplicate dated snapshot files. |
| PR-04 | **Subcommand-free `wilco` daemon + embeddable `crates/roger` library with replaceable `roger-cli` / `roger-mcp` outer faces.** `kernel.md:46` separates the long-running peer daemon from local client interfaces: `crates/wilco` (`wilco` binary, no management subcommands) owns QUIC `:9420`, `peer.redb`, `blobs/`, `ORIGIN_OUTBOX_*`, and native `follow` streams on `peer.sock` (holding only `peer.key`, with no HTTP or MCP dependencies); `crates/roger` is an embeddable Rust participant library (`<client>.key` + optional `OwnerAuthority` signing, `clients/<id32>.redb`, `pub(crate)` `peer.sock` transport, knowing no CLI/JSON-RPC/MCP); `crates/roger-cli` and `crates/roger-mcp` sit independently on `crates/roger` behind a 15-line `src/bin/roger.rs` dispatcher. | Enforces single implementations of signing, custody, subscription, and recovery in `crates/roger`, lets native Rust consumers link `crates/roger` directly without HTTP/MCP, keeps `wilco` free of management subcommands and MCP concepts, and makes the outer CLI/MCP faces safe to tweak or replace (`kernel.md:46`). |