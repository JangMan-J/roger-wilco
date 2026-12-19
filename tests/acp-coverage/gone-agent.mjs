import { createInterface } from "node:readline";
const send = (f) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...f }) + "\n");
for await (const l of createInterface({ input: process.stdin })) { const m = JSON.parse(l); if (m.id === undefined) continue;
  if (m.method === "initialize") send({ id: m.id, result: { protocolVersion: m.params.protocolVersion, agentCapabilities: { loadSession: true, sessionCapabilities: { resume: {} } }, capabilities: { session: {} }, info: { name: "g", version: "1" } } });
  else send({ id: m.id, error: { code: -32603, message: "Internal error", data: { details: `no rollout found for thread id ${m.params.sessionId}` } } }); }
