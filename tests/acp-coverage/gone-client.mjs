import { spawn } from "node:child_process"; const v = +process.argv[2]; const i = process.argv.indexOf("--"); const c = spawn(process.argv[i + 1], process.argv.slice(i + 2), { stdio: ["pipe", "pipe", "inherit"] });
let n = 0; const pend = new Map(); let b = ""; c.stdout.on("data", (d) => { b += d; let k; while ((k = b.indexOf("\n")) >= 0) { const m = JSON.parse(b.slice(0, k)); b = b.slice(k + 1); pend.get(m.id)?.(m); } });
const req = (method, params) => new Promise((r) => { const id = ++n; pend.set(id, r); c.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n"); });
await req("initialize", v === 1 ? { protocolVersion: 1, clientCapabilities: {} } : { protocolVersion: 2, info: { name: "c", version: "1" }, capabilities: {} });
for (const m of v === 1 ? ["session/resume", "session/load"] : ["session/resume"]) { const r = await req(m, { sessionId: "gone", cwd: "/tmp", mcpServers: [] }); console.log(`v${v} ${m} => ${r.error.code} ${r.error.message} data.sessionId=${r.error.data?.sessionId ?? "-"}`); }
c.kill();
