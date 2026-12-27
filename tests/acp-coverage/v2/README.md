# Measuring ACPv2

Use the [plain-language tests and ACP quotations](criteria.md) to judge an effect.
The examples apply to any host, bridge or donor.
Count a method name once. Of the 37 request and notification forms, two pairs
share a name: `mcp/message` and `proxy/successor`. A response, error, direction,
capability or `session/update` variant does not add a method. Extensions and
other protocol versions do not enter either count.

## Run from the repository root

Use `uv` and a Rust toolchain capable of building the SDK. The first run downloads
the two pinned inputs and builds the probe under `target/acp-v2/`. To use local
copies, set `ACP_V2_SDK` to the tarball and `ACP_V2_SCHEMA` to the JSON file.
Both paths and downloads go through the same SHA-256 check.

```sh
v2=tests/acp-coverage/v2
uv run "$v2/measure.py"                          # names, forms and applicability
uv run "$v2/measure.py" --json > catalog.json    # SDK types, fields, variants and review text
uv run "$v2/measure.py" --json trace.jsonl       # evidence for one connection
uv run --no-project python -I "$v2/check.py"      # exercise the checker itself
```

Pass one complete ACP connection per file, in order, starting with negotiation.
Use `-` for standard input. Put one object per line with the sending protocol
role and the unmodified JSON-RPC frame. For example:

```jsonl
{"sender":"client","frame":{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"host","version":"1"}}}}
{"sender":"agent","frame":{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":2,"info":{"name":"bridge","version":"1"},"capabilities":{"session":{}}}}}
```

Use `conductor` and `proxy` for proxy traffic. On host-side ACP captures the
checker also accepts `direction: "to-donor"` and `"from-donor"` as aliases for
the Client and Agent senders. Do not feed native donor traffic or discovery
output to this check. Keep captures private. The report uses connection and
line numbers, not prompt text, tool output, credentials or request IDs.

## What the numbers mean

- The catalog cross-checks the schema's `x-methods` against the compiled SDK's
  tagged payload definitions. It includes all 28 named session updates and the
  open branch. `review` indexes schema descriptions containing normative language
  by JSON Pointer. Those descriptions are reading material, not automated tests.
- The checker tests the envelope, direction, request or notification shape,
  pending IDs per sender, method-specific result or error, and SDK decoding.
  It checks selected behavior across frames: negotiation, optional features,
  replay boundaries, receipts, cursor grants, background snapshots and
  selective cancellation. It reports missing replies at end of file.
- Exit 1 means the checker found a problem or could not establish its reference.
  Exit 0 on a trace means no checked violation was detected. A method observed
  with an error is still observed. The JSON report separates requests, results,
  errors and notifications. A connection without v2 negotiation contributes no methods.
- **Observation is not a pass.** Neither a schema match nor the SDK accepting a
  message proves an effect. A missing optional grant does not violate ACP by itself.
  For example, a successful `tool_call/cancel` response proves acceptance. Look for
  the final tool update and check that unrelated work can continue. A tool
  need not be a process. An exit status belongs to the separate terminal test.
  A trace alone cannot prove persistence, process lifetime, correct handling of
  malformed input by a receiver, or behavior across a disconnect.

For Roger evidence, use the [glossary](../../../crates/roger-acp/design/glossary.md)
and [donor evidence rules](../../../crates/roger-acp/donors/README.md). Name the
host and donor versions and Roger revision. Separate what the host exercised,
what Roger translated and what the donor did. If the test host lacks a control,
exercise the ACP boundary directly rather than dropping the row.

## Reference inputs

- [Rust SDK 5.10.0](https://github.com/agentclientprotocol/rust-sdk/archive/refs/tags/v5.10.0.tar.gz),
  with its own lockfile (schema crate 1.26.1) and features
  `unstable_protocol_v2,unstable,schemars`. The probe imports `v2::schema` only.
- [Unstable v2 schema, 4c9d154, 24 December 2026 UTC](https://github.com/agentclientprotocol/agent-client-protocol/blob/4c9d154b65e8b47947892e825d7b4e1c8ffaad1b/schema/v2/schema.unstable.json).
  [sources.py](sources.py) pins both digests. Update them deliberately and
  review the catalog, criteria and transport tests together.

The published schema adds nine envelope definitions around the SDK's inline
dispatch types. Of 300 shared definitions, four differ after normalizing
reference syntax and documentation. The published schema bounds numeric
`RequestId`, requires structured data for `Error` code `-32022`, and requires
`name` on an unknown `McpServer` type and `currentValue` on an unknown
`SessionConfigOption` type. Check the published shape and SDK decoding separately.

## Rust SDK 5.10.0 v2 client notes

A host built with Rust SDK 5.10.0 and its `Client.v2()` API (`unstable_protocol_v2`)
can use Roger's ACPv2 face. The current consumer-visible notes are:

- **Negotiation depends on the Roger path.** `roger acpx open` answers v2 for
  both `acp_version: 1` targets (AdaptiveV2 ingestion) and `acp_version: 2` targets
  (pinned v2); `roger acpx agent --synthesize` and the native v2 bridges
  (`roger acp msp`, `roger acp appserver`, `roger acp cascade`, `roger acp proxy`)
  also speak v2. Plain `roger acpx agent` without `--synthesize` passes the donor's
  reply through: a v1-only donor answers `protocolVersion: 1`, which SDK 5.10.0's
  `send_initialize` reports as `LowerVersion` rather than an initialized v2
  connection. Use a v2-capable donor or one of the v2-serving paths when the host
  needs v2.
- **Token usage emission differs by route.** Native MSP (`roger acp msp`) emits
  schema 1.26.1 `token_usage` (`SessionUpdate::TokenUsage`) per model completion
  alongside compatibility `usage` on the final `state_update`. Other routes still
  attach per-request counts to `state_update.usage` and context occupancy to
  `usage_update` (without `usage_update.cumulativeUsage`). A typed SDK 5.10.0
  client reading only `SessionUpdate::TokenUsage` receives per-completion counts
  on MSP, whereas clients reading `state_update.usage` receive final per-request
  counts across routes.
- **Roger pins Rust SDK, conductor, and polyfill 5.10.0 (schema 1.26.1).**
  Method-directed v2 envelopes, correlation, and `roger acp proxy` run on SDK
  5.10.0, while preserving raw compatibility fields for mixed initialization and
  vendor extensions. The four SDK/schema constraint deltas under
  [Reference inputs](#reference-inputs) remain inherent to upstream SDK 5.10.0 vs
  the published schema: SDK 5.10.0 accepts numeric `RequestId` values outside
  `±9007199254740991`, `-32022` errors without structured `data`, unknown
  `McpServer` entries without `name`, and unknown `SessionConfigOption` entries
  without `currentValue`, while the published schema requires the bounds and
  structured fields. Consumers validating against the published schema must still
  check the published shape and SDK decoding separately, as `measure.py` does.

A typed `Client.v2()` check (initialize, `session/new`, `session/prompt`,
updates and `session/close`) passed against AdaptiveV2 ingestion and native v2
routes. That is a transport check, not a full conformance result for every method.
