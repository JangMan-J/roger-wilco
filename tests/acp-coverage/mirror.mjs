// Mirror ACP agent for the Roger coverage harness. argv: KEYS [--agy]. Answers every client->agent method and, on prompt, emits every agent->client message in KEYS.
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
const keys = readFileSync(process.argv[2], "utf8").split("\n").filter(Boolean);
const agy = process.argv.includes("--agy");
const send = (f) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...f }) + "\n");
let v = "v1"; const got = []; const replies = {}; let promptId; let pendingOut = 0; const sid = "s1"; let heldClient;
const sel = (dir, kind) => keys.filter((k) => k.startsWith(`${v} ${dir} ${kind} `)).map((k) => k.split(" ")[3]);
const P = (m) => ({ sessionId: sid, ...(m === "elicitation/create" ? { mode: "form", message: "Q", requestedSchema: { type: "object", properties: {} } } : m === "session/request_permission" ? (v === "v1" ? { toolCall: { toolCallId: "t1" }, options: [{ optionId: "a", name: "A", kind: "allow_once" }] } : { title: "T", options: [{ optionId: "a", name: "A", kind: "allow_once" }] }) : m.startsWith("terminal/") ? { terminalId: "t1", command: "true" } : m.startsWith("fs/") ? { path: "/tmp/x", content: "c" } : m === "mcp/message" ? { connectionId: "c1", method: "tools/list", params: {} } : m === "elicitation/complete" ? { elicitationId: "e1" } : {}) });
const finish = () => {
  const text = JSON.stringify({ got, replies });
  if (v === "v1") send({ id: promptId, result: { stopReason: "end_turn", _meta: { report: text } } });
  else { send({ method: "session/update", params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", messageId: "r", content: { type: "text", text } } } }); send({ method: "session/update", params: { sessionId: sid, update: { sessionUpdate: "state_update", state: process.env.ACP_STOP_STATE, stopReason: "end_turn" } } }); }
};
for await (const line of createInterface({ input: process.stdin })) {
  const m = JSON.parse(line);
  if (m.method && m.id === undefined) { got.push(`ntf ${m.method}`); if (m.method === "$/cancel_request" && heldClient !== undefined && m.params?.requestId === heldClient) { send({ id: heldClient, error: { code: -32800, message: "Request cancelled" } }); got.push("cancelled-held"); heldClient = undefined; } continue; }
  if (!m.method) { replies[String(m.id).replace(/^out-/, "")] = m.error ? `err ${m.error.code}` : "ok"; if (--pendingOut === 0) finish(); continue; }
  got.push(`req ${m.method}`); const { id, method } = m;
  if (method === "initialize") {
    v = m.params.protocolVersion === 1 ? "v1" : "v2";
    const info = agy ? { name: "Antigravity ACP Server", version: "1.5.32" } : { name: "mirror", version: "1" };
    send({ id, result: v === "v1" ? { protocolVersion: 1, agentInfo: info, agentCapabilities: { loadSession: true, sessionCapabilities: { resume: {}, close: {}, list: {} }, mcpCapabilities: { http: true } }, authMethods: [] } : { protocolVersion: 2, info, capabilities: { session: {} } } });
  } else if (method === "_x/hold") { heldClient = id; // answered only via $/cancel_request
  } else if (method === "session/prompt") {
    promptId = id;
    if (v === "v2") send({ id, result: { messageId: "u" } });
    for (const u of sel("A>C", "upd")) send({ method: "session/update", params: { sessionId: sid, update: { sessionUpdate: u, content: { type: "text", text: u }, toolCallId: "t1", entries: [], availableCommands: [], configOptions: [], currentModeId: "default", used: 1, size: 2, state: "running", title: "t" } } });
    send({ method: "session/update", params: { sessionId: sid, update: { sessionUpdate: "zz_invalid_kind" } } });
    for (const n of sel("A>C", "ntf")) if (n === "_*") send({ method: "_x/agentnote", params: {} }); else if (n !== "session/update" && n !== "$/cancel_request") send({ method: n, params: P(n) });
    const reqs = sel("A>C", "req").map((r) => (r === "_*" ? "_x/agentreq" : r)).concat(["_x/agenthold"]); pendingOut = reqs.length;
    for (const r of reqs) send({ id: `out-${r}`, method: r, params: P(r) });
    send({ method: "$/cancel_request", params: { requestId: "out-_x/agenthold" } });
  } else if (method === "session/new" || method === "session/fork") send({ id, result: { sessionId: sid } });
  else if (method === "session/list") send(m.params?.cursor === "bad" ? { id, error: { code: -32603, message: "Internal error", data: { details: "invalid cursor: bad" } } } : { id, result: { sessions: [] } });
  else if (method === "session/set_config_option") send({ id, result: { configOptions: [] } });
  else send({ id, result: {} });
}
