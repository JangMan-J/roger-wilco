# Glossary

For a word of the protocol, read the protocol's own documents. For a word of a donor, read the donor's.

## The chain

**Host**, or **host harness**: the harness the user sits at and selects a donor's model in. Here that is pi-acp.

**Donor**: the harness that provides its model to us: Claude, Codex, agy, Muse, Kimi or Grok. Claude Code is the donor; the model it provides is not.

**Roger**: the bridge between host and donor. Roger is not a harness.

**Custodial chain**: which process is the parent of which, and so which parent each depends on in order to run: host, then Roger, then donor. Where an event goes is not the chain; that is its route, or its direction.

**Vendor**: the brand or creator of a donor.

**Target**: in older documents, a harness we want to support as a donor. There are six, the donors named above.

## The connection

**Session**: a single, established, persistent connection between the host harness and the donor harness, which provides its model by way of Roger. Two sessions with one donor are two sessions, as are sessions with two donors.

**Resume**: continue a session from its transcript after it has ended, even if the machine was off in between. No donor is still running to go back to.

**Event**: any transaction originating from a harness directed toward another harness. A prompt is an event, and so is each piece of the text that streams back. A record is not; Roger is no harness.

**Record**: the entry Roger writes to its redb immediately upon receipt or delivery of an event, prior to the action that correlates to it. A prompt arrives, Roger records it, and only then passes it to the donor.

**ACPx**: our ACP. It follows the most current ACP specification, including finalized RFDs, and disregards ACPv1 and ACPv2 as bundles. It is always wire-correct between Roger and the host. The capabilities it confers will likely never be the full set of either version. A session that lacks a capability, such as fork, is still ACPx. It is not ACPx when the one thing every session needs, a prompt going in and the donor's response coming back, cannot by any means be put into correct ACP.

**ACPx model**: a donor's model as listed in the host's picker.

## Capabilities

**Primitive**: the most fundamental function that a program can provide, which capabilities depend on but which has no dependencies itself. Stopping a process is a primitive. `MOV RAX` is not; that belongs to the processor.

**Capability**: something optional that a harness can do in a session, such as fork. It depends on primitives.

**Native capability**: a capability of the donor that can satisfy an ACP event, though its shape and name may be unique to the vendor. The donor may not advertise it, and ordinary means may not reach it, but it is immediately relevant to the objective. Codex stops a leftover command with `backgroundTerminals/terminate`; ACP calls that `terminal/cancel`.

**Ingestion**: the internal process by which Roger translates wire-correct ACPx, from or to the host, into vendor-specific traffic, from or to the donor. It joins capabilities that share no name but are the same capability. Turning a vendor's own token report into the ACP one is ingestion. Listing a model the donor was never asked about is not; that is making it up.

**Synthesis**: in older documents and code, ingestion. The word suggested that Roger may invent what is missing. It may not.

**Improperly derived**: said of an event that can be derived from what the donor did, but was not; Roger concluded it from something less, or gave it a form of its own when the protocol already has one. The donor's process ends and Roger tells the host the work failed, without having looked.

**False blocker**: an error a donor advertises although discovery has demonstrated that it can go on. "Resume the session to continue" is one when the same session does continue.

## How far we are

**Measuring stick**: our standard for ACPv2 compliance across hosts and donors. The [method criteria](../../../tests/acp-coverage/v2/criteria.md) and [trace checker](../../../tests/acp-coverage/v2/README.md) use the pinned ACPv2 schema and Rust SDK 5.10.0. We count 35 method names and 37 forms: `mcp/message` and `proxy/successor` each have a request and a notification. The test host’s capabilities do not narrow the list. Seeing a message on the wire is evidence; a pass requires the effect ACP specifies.

**Inspectable**: a suspected candidate for a needed capability of a donor. We can detect it, generally through binary disassembly or wire traffic, but have not established or confirmed it. A method name found in a binary is inspectable.

**Accessible**: a capability of a donor that we can reach, meaning interact with. We called the method and it did what it is for. A refusal is an answer, but not that.

**Implemented**: a capability of a donor that satisfies the ACP protocol's expectation of the event.

**Pass, fail**: the only results against ACP. Implemented is a pass. Anything less is a fail, however far along it is.
