// Builds the Roger column (KEY<TAB>status<TAB>file:line<TAB>behavior) from the route transcripts in the cwd. Prints DIFFERS for an unexplained change.
import { readFileSync } from "node:fs";
const keys = readFileSync(process.argv[2], "utf8").split("\n").filter(Boolean);
const load = (f) => Object.fromEntries(readFileSync(f, "utf8").split("\n").filter(Boolean).map((l) => l.split("\t")));
const R = { d1: load("d1.tsv"), d2: load("d2.tsv"), dagy1: load("dagy1.tsv") };
const routes = { v1: [["open", "open1.tsv", "d1"], ["wilco", "wilco-mir-1.tsv", "d1"], ["bridge-open", "bridge1.tsv", "dagy1"], ["bridge-wilco", "wilco-agy-1.tsv", "dagy1"]], v2: [["open", "open2.tsv", "d2"], ["wilco", "wilco-mir-2.tsv", "d2"]] };
const obs = {}; for (const v of ["v1", "v2"]) for (const [name, f, base] of routes[v]) { const o = load(f); for (const k of keys.filter((k) => k.startsWith(v))) (obs[k] ??= []).push([name, o[k] === R[base][k], o[k]]); }
const relay = "lib.rs:297";
const special = {
  "C>A req initialize": ["MODIFIES", "lib.rs:127,344; lib.rs:177,237; probe.rs:73; http_mcp.rs:53,76", "Relayed; Roger pins protocolVersion to the catalog key (down-converts params when the client asks for a higher version); drops snake_case capability keys that duplicate a camelCase key (keeps _meta); capability expansion is a no-op (VALIDATED empty). v1 only: an initialize reply from Antigravity ACP Server 1.5.32 with http MCP + resume switches the stream onto the SDK conductor with McpOverAcpPolyfill (bridge) and adds agentCapabilities.mcpCapabilities.acp=true"],
  "C>A req session/list": ["MODIFIES", "lib.rs:145,209", "Relayed; an agent -32603 whose data.details is exactly 'invalid cursor: <sent cursor>' is rewritten to -32602 Invalid params (v1+v2, all routes). Other errors untouched"],
  "v1 C>A req session/load": ["MODIFIES", "lib.rs:151,216,273", "Relayed; v1 only: agent -32603 with a known missing-session diagnostic naming the requested id becomes -32002 Resource not found + data.sessionId (verified with 'no rollout found for thread id <id>'). No Roger unit test covers this"],
  "v1 C>A req session/resume": ["MODIFIES", "lib.rs:151,216,273", "Relayed; v1 only: same -32603 -> -32002 missing-session rewrite as session/load. v2 session/resume errors pass unchanged (verified)"],
  "v1 C>A ntf mcp/message": ["PASS/BRIDGE-CONSUMES", "lib.rs:297; http_mcp.rs:76", "Plain open/wilco: reaches agent unchanged. Bridge (v1 agy 1.5.32 handshake): not forwarded; the MCP-over-ACP polyfill terminates mcp/* (a client mcp/message request gets -32601 from the conductor)"],
  "C>A ntf $/cancel_request": ["PASS", "lib.rs:297; http_mcp.rs:77", "Cancel of a real pending client request reaches agent and the -32800 reply returns, all routes. Bridge rewrites request ids to UUIDs and maps the cancel to the rewritten id; a cancel naming an id the conductor never saw is dropped (spec: receivers ignore unknown ids)"],
  "A>C ntf $/cancel_request": ["PASS", "lib.rs:297; http_mcp.rs:77", "Agent cancel of a real pending agent request (incl. a pending elicitation/create) reaches client with the id the client saw; client -32800 reaches agent, all routes. Bridge: ids are UUIDs, cancel follows the mapping; unknown-id cancels dropped"],
  "A>C req elicitation/create": ["PASS", "lib.rs:297; http_mcp.rs:77", "Session- and request-scoped forms reach the client; accept/decline/cancel replies return; concurrent forms + per-request cancel correct; request-scoped requestId shows the client's own session/new id on every route including bridge. Client capability elicitation.form passes unchanged (absent stays absent)"],
};
const proxy = ["N/A", "http_mcp.rs:76-77", "Not on Roger's client or agent wire. Roger is not an ACP proxy component; the bridge runs the SDK conductor internally and its proxy/* traffic never crosses either edge"];
for (const k of keys) {
  const [v, dir, kind, m] = k.split(" "); const short = `${dir} ${kind} ${m}`;
  let row = special[k] ?? special[short];
  if (!row && m.startsWith("proxy/")) row = proxy;
  if (!row) { const o = obs[k] ?? []; const bad = o.filter(([, same]) => !same); const what = kind === "upd" ? "session/update payload" : kind === "req" ? "request + reply" : "notification";
    row = bad.length ? ["DIFFERS", relay, bad.map(([n, , x]) => `${n}: ${x}`).join("; ")] : ["PASS", relay, `${what} relayed unchanged on ${o.map(([n]) => n).join(", ")} (identical to direct)${kind === "upd" ? "; conductor does not validate session/update (an unknown kind also passed)" : ""}`]; }
  console.log([k, ...row].join("\t").replace(/\|/g, "/"));
}
