// Builds the Roger column (KEY<TAB>status<TAB>file:line<TAB>behavior) from the route transcripts in the cwd. Prints DIFFERS for an unexplained change.
import { readFileSync } from "node:fs";
const keys = readFileSync(process.argv[2], "utf8").split("\n").filter(Boolean);
const load = (f) => Object.fromEntries(readFileSync(f, "utf8").split("\n").filter(Boolean).map((l) => l.split("\t")));
const R = { d1: load("d1.tsv"), d2: load("d2.tsv"), dhttp1: load("dhttp1.tsv") };
const routes = { v1: [["agent", "agent1.tsv", "d1"], ["wilco", "wilco-mir-1.tsv", "d1"], ["bridge-agent", "bridge1.tsv", "dhttp1"], ["bridge-wilco", "wilco-http-1.tsv", "dhttp1"]], v2: [["open", "open2.tsv", "d2"], ["wilco", "wilco-mir-2.tsv", "d2"]] };
const obs = {}; for (const v of ["v1", "v2"]) for (const [name, f, base] of routes[v]) { const o = load(f); for (const k of keys.filter((k) => k.startsWith(v))) (obs[k] ??= []).push([name, o[k] === R[base][k], o[k]]); }
const relay = "lib.rs:595";
const restore = ["MODIFIES", "lib.rs:335,505,562", "A known -32603 missing-session diagnostic naming the requested id becomes -32002 Resource not found with data.sessionId; unrelated errors pass unchanged"];
const special = {
  "C>A req initialize": ["MODIFIES", "lib.rs:146,434,526,657; http_mcp.rs:23,47", "Negotiates the protocol, removes duplicate snake_case capabilities outside _meta, and bridges HTTP MCP when ACP transport is absent (v1 and v2). A v2 offer to a v1 catalog target can select native v2 or in-band synthesis"],
  "v1 C>A req session/list": ["MODIFIES", "lib.rs:604,776", "Relays results. Repairs a matching -32603 invalid-cursor diagnostic to -32602; other errors pass unchanged"],
  "v2 C>A req session/list": ["MODIFIES", "lib.rs:528,604,736,776; synthesis.rs:710,906", "Native v2 appends missing open sessions matching cwd without changing upstream rows or pagination. Over v1 also merges saved sessions. Repairs matching -32603 invalid-cursor diagnostics to -32602"],
  "v1 C>A req session/load": restore,
  "C>A req session/resume": restore,
  "v1 C>A ntf mcp/message": ["PASS/BRIDGE-CONSUMES", "lib.rs:595; http_mcp.rs:107", "Plain agent/wilco: reaches agent unchanged. With HTTP-only MCP, the conductor consumes the notification instead of forwarding it"],
  "C>A ntf $/cancel_request": ["PASS", "lib.rs:595; http_mcp.rs:107", "Cancel of a real pending client request reaches agent and the -32800 reply returns, all routes. Bridge rewrites request ids to UUIDs and maps the cancel to the rewritten id; a cancel naming an id the conductor never saw is dropped (spec: receivers ignore unknown ids)"],
  "A>C ntf $/cancel_request": ["PASS", "lib.rs:595; http_mcp.rs:107", "Agent cancel of a real pending agent request (incl. a pending elicitation/create) reaches client with the id the client saw; client -32800 reaches agent, all routes. Bridge: ids are UUIDs, cancel follows the mapping; unknown-id cancels dropped"],
  "A>C req elicitation/create": ["PASS", "lib.rs:595; http_mcp.rs:107", "Session- and request-scoped forms reach the client; accept/decline/cancel replies return; concurrent forms + per-request cancel correct; request-scoped requestId shows the client's own session/new id on every route including bridge. Client capability elicitation.form passes unchanged (absent stays absent)"],
};
const proxy = ["N/A", "http_mcp.rs:107", "Not on Roger's client or agent wire. Roger is not an ACP proxy component; the bridge runs the SDK conductor internally and its proxy/* traffic never crosses either edge"];
for (const k of keys) {
  const [v, dir, kind, m] = k.split(" "); const short = `${dir} ${kind} ${m}`;
  let row = special[k] ?? special[short];
  if (!row && m.startsWith("proxy/")) row = proxy;
  if (!row) { const o = obs[k] ?? []; const bad = o.filter(([, same]) => !same); const what = kind === "upd" ? "session/update payload" : kind === "req" ? "request + reply" : "notification";
    row = bad.length ? ["DIFFERS", relay, bad.map(([n, , x]) => `${n}: ${x}`).join("; ")] : ["PASS", relay, `${what} relayed unchanged on ${o.map(([n]) => n).join(", ")} (identical to direct)${kind === "upd" ? "; conductor does not validate session/update (an unknown kind also passed)" : ""}`]; }
  // The mirror compares success/error, not whether the request reached the peer.
  if (k === "v2 C>A req session/status" && row[0] === "PASS") {
    row = ["MODIFIES", "lib.rs:489,698,1006; synthesis.rs:691,938", "Relays advertised status. Otherwise answers locally from tracked sessions: open with state, saved, or -32002 for an unknown ID"];
  }
  if (k === "v2 C>A ntf session/cancel" && row[0] === "PASS") {
    row = ["PASS", "lib.rs:998; synthesis.rs:944,964", "Relays the notification. Also accepts request form, forwards a notification and acknowledges locally"];
  }
  console.log([k, ...row].join("\t").replace(/\|/g, "/"));
}
