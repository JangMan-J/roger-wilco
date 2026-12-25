---
test_host: "Pi-ACP 584b79c9c"
companion: https://github.com/JangKLabs/pi-acp/commit/df85e786eeb08cc10b7fe6ce8c9816a7180103d2
coverage: https://github.com/JangKLabs/pi-acp/blob/df85e786eeb08cc10b7fe6ce8c9816a7180103d2/docs/acp-coverage.md#v2-messages
---

# Muse

[How to use these pages](README.md) · [Words](../design/glossary.md) · [Settled](../design/defense-ledger.md)

## Native MSP · Muse Code 1.5.5 R11585.1

24 December 2026. [Roger 90dfa74df](https://github.com/JangMan-J/roger-wilco/commit/90dfa74df5658489ad2e8e9cf253540a985961c4) ran as a scratch release binary. The checks below used disposable workspaces and private home directories. They sent no inference requests. The companion host change makes a refusal visible instead of ending with an empty success.

### Select a model before the first prompt, then change it

**Shown without inference.** The test host had two locally supplied picker entries. Signed out, Muse returned `models: []` to `model/list`. With no initial model, the old bridge received `modelId: null` and the host had no selector. The [MSP bridge](../src/msp/mod.rs) now opts into the initial model option. [Roger](../src/open_model.rs) passed Wonder at setup and Muse returned `modelId: "muse-wonder-1.0"`.

The host sent `session/set_config_option` with these parameters:

```json
{"sessionId":"01a2abc8-e80f-7e82-8323-613d968a4b56","configId":"model","type":"id","value":"muse-ember-1.1"}
```

Roger sent `session/setModel` with `model: {"modelId":"muse-ember-1.1"}`. Muse emitted `session/modelChanged`. A different Muse process answered `session/read` with these fields:

```json
{"sessionId":"01a2abc8-e80f-7e82-8323-613d968a4b56","modelId":"muse-ember-1.1","turnCount":0}
```

In a separate native control, setting `reasoningEffort: "xhigh"`, leaving, and resuming with `history: "snapshot"` returned `state.reasoningEffort: {"reasoningEffort":"xhigh","source":"user"}`. The [selector fixtures](../../../tests/acp_msp_features.py) exercise different model catalogs, a missing tier and a switch back. Inline history alone does not supply that standing preference.

**Next:** compare the signed-in catalog, host selector and effective effort after a change between models with different tiers. The local picker entries did not test discovery.

### Release a session and replace the host's tools

**Discovery shown, execution open.** The target was `muse`, local ACPv2, with `muse serve --provider echo --preset empty --trust-workspace` and no lending override. The host declared `{"type":"acp","name":"hostfixture","serverId":"host-1"}`. Muse started Roger's stdio relay. The host received `server/discover` and `tools/list`, and returned `marker_before`.

For ACP `session/close`, Roger sent `session/leave` with `stop:true`. Muse accepted the command and later sent `session/leaveCompleted`:

```json
{"sessionId":"01a2abc8-e60a-7563-bb81-d66dcb0608f8","commandId":"01a2abc8-f20c-776a-a055-5f1ffe02be89","outcome":"released"}
```

After both processes exited, a new host resumed that ID with `hostfixture` under `host-2`. Muse requested discovery and listing from `host-2`, whose reply offered `marker_after`. Neither listing invoked a tool.

The [synthetic peer](../../../tests/acp_msp_session.py) did invoke `stamp` through the real stdio relay. With `itemId: "task-42"` and `callId: "provider-7"`, the report kept `task-42` as the cancellation ID. Its `roger/mcp.requestId` matched the host's reverse request, and the result came back as `host-executed`.

**Next:** have Muse itself invoke a host-only marker before and after rebinding. Compare the real MCP metadata and MSP item IDs, check that only the new host executes the second call, and verify that the host displays it once.

### Streaming, interruption and compaction

**Protocol fixtures only.** `cargo t --test acp_msp` drives the adapter with local peers. The [lifecycle trace](../../../tests/acp_msp_lifecycle.py) covers snapshot replay, cancellation before catalog delivery, completion during setup, permission withdrawal and release before a late catalog reply. The [feature trace](../../../tests/acp_msp_features.py) checks that only public summaries reach the host and that earlier work is not charged again. The [control trace](../../../tests/acp_msp_controls.py) sends a single text block containing `/compact` through `session/prompt`. The peer receives `session/compact`, not model input. A receipt is not completion: the manual outcome closes the request even when the item arrives before the command reply.

**Next:** in a long session, compare context occupancy before and after compaction, resume and recall a marker, then interrupt a running tool and check its process. The fixture's counters and lifecycle events are not measurements of Muse inference.
