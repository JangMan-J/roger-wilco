// Coverage driver. argv: KEYS v1|v2 -- AGENT_CMD... Sends every client->agent message, answers agent requests, prints KEY<TAB>observation.
import { readFileSync } from "node:fs"; import { spawn } from "node:child_process";
const keys = readFileSync(process.argv[2], "utf8").split("\n").filter(Boolean); const v = process.argv[3]; const v1 = v === "v1";
const i = process.argv.indexOf("--"); const [cmd, ...args] = process.argv.slice(i + 1);
const c = spawn(cmd, args, { stdio: ["pipe", "pipe", "pipe"] });
const send = (o) => c.stdin.write(JSON.stringify({ jsonrpc: "2.0", ...o }) + "\n");
const obs = {}; const note = (k, s) => { obs[k] = obs[k] ? obs[k] + "; " + s : s; };
const pend = new Map(); let n = 0; let buf = ""; let report; let finish; const done = new Promise((r) => (finish = r)); const heldAgent = new Map();
const ANSWER = { "session/request_permission": { outcome: { outcome: "cancelled" } }, "elicitation/create": { action: "decline" }, "fs/read_text_file": { content: "" }, "terminal/create": { terminalId: "t1" }, "terminal/output": { output: "", truncated: false }, "terminal/wait_for_exit": { exitCode: 0 } };
c.stdout.on("data", (b) => { buf += b; let k; while ((k = buf.indexOf("\n")) >= 0) { const m = JSON.parse(buf.slice(0, k)); buf = buf.slice(k + 1);
  if (m.method && m.id !== undefined) { if (m.method === "_x/agenthold") { heldAgent.set(JSON.stringify(m.id), m.id); continue; } note(`${v} A>C req ${m.method.startsWith("_") ? "_*" : m.method}`, "delivered"); send({ id: m.id, result: ANSWER[m.method] ?? {} }); continue; }
  if (m.method === "$/cancel_request") { const id = heldAgent.get(JSON.stringify(m.params.requestId)); note(`${v} A>C ntf $/cancel_request`, id !== undefined ? "delivered (id matches held request)" : `delivered (unknown id ${JSON.stringify(m.params.requestId)})`); if (id !== undefined) send({ id, error: { code: -32800, message: "Request cancelled" } }); continue; }
  if (m.method === "session/update") { const u = m.params.update; if (u.sessionUpdate === "agent_message_chunk" && u.messageId === "r") report = u.content.text; if (u.sessionUpdate === "state_update" && u.state === process.env.ACP_STOP_STATE) finish();
    if (u.sessionUpdate === "zz_invalid_kind") note("INVALID-UPD", "delivered"); else note(`${v} A>C upd ${u.sessionUpdate}`, "delivered"); note(`${v} A>C ntf session/update`, "delivered"); continue; }
  if (m.method) { note(`${v} A>C ntf ${m.method.startsWith("_") ? "_*" : m.method}`, "delivered"); continue; }
  const r = pend.get(m.id); if (r) { pend.delete(m.id); r(m); } } });
const req = (method, params, ms = 4000) => new Promise((r) => { const id = ++n; pend.set(id, r); send({ id, method, params }); setTimeout(() => { if (pend.delete(id)) r({ timeout: true, id }); }, ms); });
const sum = (m) => (m.timeout ? "TIMEOUT" : m.error ? `err ${m.error.code}` : "ok");
const S = { sessionId: "s1" };
const init = await req("initialize", v1 ? { protocolVersion: 1, clientCapabilities: { fs: { readTextFile: true, writeTextFile: true }, terminal: true, elicitation: { form: {} } } } : { protocolVersion: 2, info: { name: "d", version: "1" }, capabilities: { elicitation: { form: {} } } });
note(`${v} C>A req initialize`, sum(init) + " caps=" + JSON.stringify(init.result?.agentCapabilities?.mcpCapabilities ?? init.result?.capabilities?.session?.mcp ?? null));
note(`${v} C>A req session/new`, sum(await req("session/new", { cwd: "/tmp", mcpServers: [] })));
for (const k of keys.filter((k) => k.startsWith(`${v} C>A req `))) { const m = k.split(" ")[3]; if (["initialize", "session/new", "session/prompt"].includes(m)) continue;
  const method = m === "_*" ? "_x/clientreq" : m; const p = { ...S, cwd: "/tmp", mcpServers: [], configId: "model", type: "select", value: "m", modeId: "default", title: "t", toolCallId: "t1", terminalId: "t1", messageId: "u", methodId: "m", providerId: "p", connectionId: "c1", method: "tools/list", params: {} };
  note(k, sum(await req(method, p))); }
note(`${v} C>A req session/list`, "bad-cursor:" + sum(await req("session/list", { cursor: "bad" })));
// real-id client cancel
const held = req("_x/hold", {}, 3000); await new Promise((r) => setTimeout(r, 200)); send({ method: "$/cancel_request", params: { requestId: n } });
note(`${v} C>A ntf $/cancel_request`, "held request answered " + sum(await held));
send({ method: "session/cancel", params: S }); send({ method: "mcp/message", params: { ...S, connectionId: "c1", method: "notifications/x" } }); send({ method: "_x/clientnote", params: {} });
const p = req("session/prompt", { ...S, prompt: [{ type: "text", text: "emit" }] }, 8000);
if (v1) { const r = await p; note(`${v} C>A req session/prompt`, sum(r)); report = r.result?._meta?.report; } else { note(`${v} C>A req session/prompt`, sum(await p)); await Promise.race([done, new Promise((r) => setTimeout(r, 8000))]); }
note(`${v} C>A req session/close`, sum(await req("session/close", S)));
const rep = report ? JSON.parse(report) : { got: [], replies: {} };
for (const k of keys.filter((k) => k.startsWith(`${v} C>A ntf `))) { const m = k.split(" ")[3]; const want = m === "_*" ? "ntf _x/clientnote" : `ntf ${m}`; note(k, rep.got.includes(want) ? "reached agent" : "NOT reached agent"); }
for (const [r, res] of Object.entries(rep.replies)) note(r === "_x/agenthold" ? `${v} A>C ntf $/cancel_request` : `${v} A>C req ${r.startsWith("_") ? "_*" : r}`, `agent got reply ${res}`);
for (const k of keys.filter((k) => k.startsWith(v + " "))) console.log(`${k}\t${obs[k] ?? "NOT OBSERVED"}`);
console.log(`INVALID-UPD\t${obs["INVALID-UPD"] ?? "NOT delivered"}`); c.kill();
