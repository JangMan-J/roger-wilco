// After cargo build --bins, run node tests/mcp-interop.mjs with a built
// sibling mcp checkout (or set MCP_ROOT to its path). No registry dependencies.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import test from "node:test";

const root = process.env.MCP_ROOT ?? "../mcp";
const { connect, TaskHandle } = await import(pathToFileURL(resolve(root, "dist/client/index.js")));
const bin = name => resolve(process.env.CARGO_TARGET_DIR ?? "target", "debug", name);
const deadline = promise => Promise.race([
  promise, delay(5000, null, { ref: false }).then(() => { throw Error("no frame within 5 s"); }),
]);

for (const transport of ["http", "stdio"]) {
  test(transport, async t => {
    const dir = mkdtempSync(resolve(tmpdir(), "roger-interop-"));
    const args = ["--data-dir", dir + "/data", "--socket", dir + "/peer.sock"];
    const children = [];
    let conn;
    t.after(async () => {
      await conn?.close({ graceMs: 100 });
      for (const child of children.reverse()) {
        if (child.exitCode === null && child.signalCode === null) {
          const exited = once(child, "exit");
          child.kill();
          await deadline(exited);
        }
      }
      rmSync(dir, { recursive: true, force: true });
    });
    async function start(name, ...argv) {
      const p = spawn(bin(name), argv, { stdio: ["ignore", "pipe", "inherit"] });
      children.push(p);
      return String((await deadline(once(p.stdout, "data")))[0]).trim();
    }
    await start("wilco", ...args, "--bind", "127.0.0.1:0", "--no-discovery");
    const binding = transport === "stdio"
      ? { stdio: { command: bin("roger"), args: ["mcp", ...args] } }
      : { http: { url: await start("roger", "mcp", ...args, "--http", "127.0.0.1:0") } };
    conn = await connect({ ...binding, tasks: true, skills: true, timeoutMs: 5000 });
    const call = async (name, args) => (await conn.tools.call(name, args, { strictOutput: true })).structuredContent;
    const entries = await conn.tools.list();
    const { id } = await call("identity", { action: "create" });
    const inbox = "roger://" + id + "/inbox";

    await t.test("live mail and cursor polling", async () => {
      const sub = await conn.events.subscribe("roger.mail", { id });
      try {
        await sub.poll(); // establish the starting cursor before racing the send
        const pushed = sub[Symbol.asyncIterator]().next();
        await call("send", { id, to: id, mail: "one", body: "first" });
        const frame = await deadline(pushed);
        assert.equal(frame.done, false);
        assert.equal(frame.value.data.mail, "one");
        await call("send", { id, to: id, mail: "two", body: "second" });
        const page = await conn.client.request("events/poll", {name:"roger.mail",arguments:{id},cursor:"0",maxEvents:1});
        assert.equal(page.value.events.length, 1);
        assert.equal(page.value.hasMore, true);
      } finally { await sub.close(); }
    });

    await t.test("verified skills, including directory and resource reads", async () => {
      const list = await conn.skills.listAll();
      assert.equal(list.kind, "ok");
      assert.ok(list.value.skills.some(s => s.name === "roger-mail"));
      for (const { uri, files } of list.value.skills) {
        assert.equal((await conn.skills.get(uri)).kind, "ok");
        const dir = await conn.skills.readDirectory(uri, uri.slice(0, uri.lastIndexOf("/")));
        assert.ok(dir.value.uris.includes(uri));
        for (const f of files) assert.equal((await conn.skills.readFile(uri, f.uri)).kind, "ok");
      }
    });

    await t.test("acknowledged updates are filtered by resource", async () => {
      const s = conn.listen({ resourceUris: [inbox], tools: true });
      try {
        const ack = await deadline(s.acknowledged);
        assert.deepEqual(ack.granted.resourceSubscriptions, [inbox]);
        assert.equal(ack.unsupported.toolsListChanged, true);
        await call("send", { id, to: id, mail: "three", body: "third" });
        const n = (await deadline(s.events[Symbol.asyncIterator]().next())).value;
        assert.equal(n.method, "notifications/resources/updated");
        assert.equal(n.params.uri, inbox);
        const read = await conn.ops.resources.read(inbox);
        assert.ok(JSON.parse(read.value.contents[0].text).messages.some(m => m.mail === "three" && !m.settled));
      } finally { s.close(); }
    });

    await t.test("task subscription sees completion even when the task wins the race", async () => {
      const file = dir + "/large";
      writeFileSync(file, "x".repeat(40000));
      const h = await conn.tasks.call("send", { id, to: id, mail: "large", file });
      assert.ok(h instanceof TaskHandle);
      const s = conn.listen({ taskIds: [h.id] });
      try {
        assert.deepEqual((await deadline(s.acknowledged)).granted.taskIds, [h.id]);
        const it = s.events[Symbol.asyncIterator]();
        let n;
        do {
          n = (await deadline(it.next())).value;
          assert.equal(n.method, "notifications/tasks");
          assert.equal(n.params.taskId, h.id);
        } while (n.params.status === "working");
        assert.equal(n.params.status, "completed");
        assert.equal((await h.cancel()).value.status, "completed");
        assert.equal((await h.update({})).kind, "jsonrpc-error");
      } finally { s.close(); }
    });

    await t.test("tool contracts and discovery", async () => {
      assert.ok(entries.length >= 12 && entries.every(e => e.outputValidation === "valid"));
      const discover = await conn.client.discover();
      assert.equal(discover.value.cacheScope, "private");
      assert.equal((await call("inbox", { id })).id, id);
      if (transport === "http") assert.equal((await conn.serverCard({allowInsecureDev:true})).card.name, "roger");
    });
  });
}
