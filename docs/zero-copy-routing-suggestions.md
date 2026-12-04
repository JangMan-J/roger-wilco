# Zero-Copy Stream Routing & Wire Layout Specification

## 1. Wire Format & Byte Layout

To maximize zero-copy routing speed while keeping metadata semantics out of the daemon's scope, place the **routing key first**, followed immediately by the **opaque metadata suffix**:

```text
<route_key>[<u16_hex>:<arbitrary_callsign>:<u16_hex>]
```

### Concrete Examples
* **Direct UUIDv4 (Empty Call-Sign):** `550e8400e29b41d4a716446655440000[0000::0000]` (**44 bytes**)
* **Direct UUIDv4 (With Call-Sign):** `550e8400e29b41d4a716446655440000[0000:edge-node:0000]` (**53 bytes**)
* **Dot-Delimited Group:** `sys.net.alerts[0000:netmon:0000]` (**32 bytes**)

### Sizing & Cache-Line Guardrails
* **Use 32-character hyphenless UUIDs.** Dropping the 4 hyphens saves 4 bytes per address and allows faster SIMD ASCII hex decoding (`Uuid::try_parse_ascii`) without dash validation.
* **Target the 64-byte L1 cache line.** A 44-byte empty UUID token leaves **20 bytes** of headroom inside a single 64-byte cache line for surrounding NDJSON field keys (`"to":"..."`) or a call-sign up to ~16 characters.
* **Preserve opaque metadata untouched.** The daemon treats `[...]` strictly as an unparsed `&[u8]` slice (`&rest[bracket_idx..]`). Arbitrary UTF-8, colons, or symbols inside the call-sign require zero escaping or parsing during routing.

---

## 2. Protocol Invariants for Zero-Copy Shortcuts

Enforce these invariants at the protocol boundary so the hot-path router never needs full JSON deserialization or string allocations:

1. **Canonical First-Field Envelope:** Emit `"to":"` as the first key in every NDJSON frame without whitespace after the colon (`{"to":"...`).
2. **Bounded Header Scan:** Only scan the first `128–256` bytes of each line for `"to":"`. This eliminates false positives if a message `"body"` contains the literal substring `"to":"` and avoids scanning large payloads.
3. **Reserved `[` Delimiter in Route Keys:** Prohibit `[` inside routing keys (restricting keys to 32-char hex UUIDs or `[a-z0-9._-]` Usenet-style segments). This guarantees `memchr(b'[', rest)` always locates the exact boundary between `<route_key>` and `<opaque_meta>`.
4. **Concrete Publishers Only:** Publishers always emit concrete topics or UUIDs. Wildcard tokens (`*`, `>`) appear only during control-plane subscription registration.

---

## 3. Zero-Copy Extraction (`memchr` + Fixed Offsets)

Use precompiled SIMD searchers (`memchr::memmem::Finder`) to locate the routing key directly inside the incoming socket read buffer (`&[u8]`):

```rust
use memchr::{memchr, memmem};
use uuid::Uuid;

pub enum RouteTarget<'a> {
    DirectUuid(u128),
    Group(&'a [u8]),
}

pub struct ZeroCopyRouter {
    to_finder: memmem::Finder<'static>,
}

impl ZeroCopyRouter {
    pub fn new() -> Self {
        Self {
            to_finder: memmem::Finder::new(b"\"to\":\""),
        }
    }

    #[inline]
    pub fn extract_target<'a>(&self, line: &'a [u8]) -> Option<RouteTarget<'a>> {
        // 1. Bound the scan window to prevent body collisions and full-line scans
        let header_window = &line[..line.len().min(256)];

        // 2. Jump past `"to":"` (6 bytes)
        let start = self.to_finder.find(header_window)? + 6;
        let rest = line.get(start..)?;

        // 3. Find the `[` starting the opaque metadata block
        let bracket_idx = memchr(b'[', rest)?;
        let key = &rest[..bracket_idx];

        // 4. Fast-path 32-byte hex check for direct UUID delivery
        if key.len() == 32 {
            if let Ok(uuid) = Uuid::try_parse_ascii(key) {
                return Some(RouteTarget::DirectUuid(uuid.as_u128()));
            }
        }

        Some(RouteTarget::Group(key))
    }
}
```

---

## 4. Segment-Aligned Wildcard Trie (Push Subscriptions)

Because wildcards only replace full `.`-delimited segments (and never appear on the publish hot path), route group messages using a **Segment Prefix Trie** keyed on `Box<[u8]>`:

```rust
use rustc_hash::FxHashMap;

pub type SubscriberId = u128;

#[derive(Default)]
pub struct TopicNode {
    /// Exact segment transitions (e.g., b"sys" -> child)
    children: FxHashMap<Box<[u8]>, TopicNode>,
    /// Single-segment wildcard edge (`*` or `+`)
    single_wild: Option<Box<TopicNode>>,
    /// Multi-segment tail wildcard subscribers (`>` or `#`)
    tail_wild_subs: Vec<SubscriberId>,
    /// Exact-match subscribers at this depth
    exact_subs: Vec<SubscriberId>,
}

impl TopicNode {
    /// Walks dot-delimited `&[u8]` segments without allocating.
    pub fn match_subscribers<'a>(&'a self, topic: &[u8], out: &mut Vec<&'a [SubscriberId]>) {
        let mut segments = topic.split(|&b| b == b'.');
        self.walk(&mut segments, out);
    }

    fn walk<'a, I>(&'a self, segments: &mut I, out: &mut Vec<&'a [SubscriberId]>)
    where
        I: Iterator<Item = &'a [u8]> + Clone,
    {
        if !self.tail_wild_subs.is_empty() {
            out.push(&self.tail_wild_subs);
        }

        let Some(seg) = segments.next() else {
            if !self.exact_subs.is_empty() {
                out.push(&self.exact_subs);
            }
            return;
        };

        if let Some(child) = self.children.get(seg) {
            child.walk(&mut segments.clone(), out);
        }

        if let Some(wild_child) = &self.single_wild {
            wild_child.walk(segments, out);
        }
    }
}
```

### Hot-Path Guardrails & Performance Checklist
* **Use `FxHashMap` / `AHashMap` for trie edges.** Avoid SipHash overhead on short ASCII segments (`3–16` bytes).
* **Reuse per-worker scratch buffers.** Keep a reusable `Vec<&[SubscriberId]>` (and a `FxHashSet<SubscriberId>` if overlapping wildcards must be deduplicated) per worker thread, calling `.clear()` after each message to maintain zero steady-state heap allocations.
* **Forward the raw NDJSON slice verbatim.** Once target `SubscriberId`s are resolved, write the original `&[u8]` line buffer directly to each subscriber's outbound stream without re-serializing JSON.
* **Validate empty segments.** Reject leading, trailing, or consecutive dots (`..`) during topic validation so `split(|&b| b == b'.')` never yields empty `b""` segments unexpectedly.
