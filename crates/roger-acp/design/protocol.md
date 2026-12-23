# How Roger carries a session

[What it is for](kernel.md) · [Words](glossary.md) · [Where it is built](implementation.md) · [Settled](defense-ledger.md)

Between host and Roger the protocol is ACP, in its most current form with finalized RFDs. Finalized means *Completed* in the protocol's own list of RFDs. Its documents are the reference for every message, and this page does not repeat them. It says what ACP leaves to Roger. The rules of the whole project hold here too: [store before act, sign before delivery, record before reply](../../../design/kernel.md).

## Establishing a session

The host starts Roger for the ACPx model the person selected, and Roger starts the donor. One Roger carries one session. The host is Roger's parent and Roger is the donor's.

Roger answers `initialize` with the capabilities that are implemented for this donor, and no others. What the donor advertises does not decide the answer. The version number on the wire is what ACP's version negotiation gives; it says nothing about capabilities. A donor that needs signing in gives the protocol's authentication error at this point, with the way to sign in.

Listing asks each donor which models it has and reports each donor as it answers: its models, that it needs signing in, or why it could not say. A donor that has not answered yet is shown as such, with no models. Listing establishes no session.

## Records

Roger records at four moments: an event received from the host, one about to be delivered to the donor, one received from the donor, one about to be delivered to the host. The record is committed before anything else happens to the event. If it cannot be committed, the action does not take place.

A record holds the event as it came or as it goes, its direction and its position in this session. It is signed with this Roger's key, so that it can be shown later who made it. Input that is not a protocol message is recorded as well, and so is the way a process ended.

A record of an event delivered to the host names the records it was derived from. An event with nothing to name was made up, and is not delivered.

A record that a prompt was delivered does not show that the donor acted on it.

Records contain whatever the harnesses sent, secrets included. Only the person can read them.

## Ingestion

The donor may speak ACP in any form, something like it, or something else entirely. Roger brings it to ACPx in both directions. An ACP event and a native capability belong together when the primitives the capability provides bring about the result the event is meant to have. Names and shapes do not decide it.

A donor event that has no ACPx counterpart yet is recorded and not delivered.

## A donor's error

An error from the donor is recorded. Then one of three things holds:

- It is not known whether the donor can go on. Roger tries, and what the donor does is recorded.
- It has been demonstrated that the donor can go on, which makes the error a false blocker. Roger goes on in the way that was shown to work. The host is not told.
- Going on was tried now and failed. The host gets the protocol's error.

A demonstration names the donor's version and what was seen. On another version it is where to begin, not proof.

Going on never repeats work on a guess. Before a prompt is delivered a second time, Roger finds out from its records and from what the donor left behind that the first had no effect. If that cannot be found out, the host gets the error and the person decides.

## Where a tool runs

Host and donor often have the same tool. The donor is denied its own copy, and the host lends it the host's. The donor still uses the tool, and it runs in the host: the person sees it there like any other tool call, and stopping it stops it.

The channel for lending is MCP over ACP: the tools travel over the session's own connection, by stdio, as the protocol's pages on session setup describe. There is no server beside it, no port and no second connection to fail, and it ends with the session. Host and Roger always use it. Roger offers it to every donor, also to one that does not mention it. Where a donor can by no means be brought to take it, Roger hands it the same tools as an ordinary MCP server, one that the donor starts itself and speaks to by stdio, or by HTTP if that fails too. That is a way through, and the donor's page keeps looking for the channel.

Some tools can run nowhere but in the donor's process: the host does not have them, or the donor's copy cannot be taken away. For those the gate is observability. The tool may run there if Roger can observe it: that it was called, with what, what it did and how it ended. The host then gets all of that as the tool call's events. A tool that runs unseen does not pass the gate and is denied.

A denial therefore does not mean that something must not be done. It decides where it is done.

## A donor's question

A donor may stop to ask the person something. Roger tells every donor that it can, since some never ask otherwise. It separates the question from the donor that is waiting for it:

1. The question arrives. Roger cancels it towards the donor and ends the work that waits for it.
2. Roger delivers the same event to the host, `elicitation/create` as it was received, for this session. The donor's work has ended, and the question stands open for as long as the person needs. ACP allows that.
3. The person answers. Roger delivers the question with its answer to the donor as a prompt, and the donor goes on from there. If the person declines or dismisses it, nothing is sent; the next prompt is theirs.

A host that has not declared the form gets the question as text at the end of the answer, and the person's next prompt is the reply.

This needs only what every donor can do, stop and take a prompt, so it holds for all of them.

Questions from MCP servers are cancelled and go no further.

## When the donor's process ends

Roger records how it ended. It reads what the donor left behind, its transcript and its exit status, together with its own records, to learn what became of the work.

| What is found | What the host gets |
| --- | --- |
| The work was finished | The events that were still missing, and the end the donor gave it |
| The work was not finished, and a request, the prompt included, has not been answered yet | The protocol's internal error `-32603`, with the `sessionId` |
| The work was not finished, and the prompt had already been answered as accepted | A final status for each unfinished tool call, then the end of the work with stop reason `error`, as ACP's *Failures* describes |

Then the donor is started again for the next prompt, with the session's settings and limits, if it can continue where it was. To the host it is the same session. If it cannot, Roger ends, and the host sees the connection close, as ACP expects.

Roger uses the protocol's own codes. It invents none in the ranges the protocol reserves.

## Limits

What a donor may do is a configuration, as it is in every harness. The person writes it, the host sends it with `initialize`, and Roger puts it into the donor's own configuration for that session, in the donor's own words. It does not change while the session lasts. Roger adds no rule of its own.

A donor that asks permission is answered at once from the configuration: no for a tool that is ruled out, yes this once for any other. Since a donor may never ask, the limit is also set where the donor itself will keep it, before the donor starts, and in a way that holds if Roger is slow or gone. Each start sets it again.

If a tool's name is unknown to the donor, or the limit cannot be confirmed, `initialize` fails and says which tool and why.

## The end

When the host closes the connection or its process ends, Roger ends the donor and every process the donor started, and then itself.
