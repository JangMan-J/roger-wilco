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
    const { id, home_peer } = await call("identity", { action: "create" });
    const inbox = "roger://" + id + "/inbox";

    if (transport === "http") await t.test("HTTP rejects invalid envelopes and conflicting routing hints", async () => {
      const post = async (body, headers) => {
        const response = await fetch(binding.http.url, {
          method: "POST", body,
          headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream", ...headers },
        });
        const json = await response.json();
        return [response.status, json.error?.code];
      };
      const version = "2026-07-28";
      const headers = { "Mcp-Method": "tools/list", "MCP-Protocol-Version": version };
      const request = { jsonrpc: "2.0", id: 7, method: "tools/list" };
      assert.deepEqual(await post("{", headers), [400, -32700]);
      assert.deepEqual(await post("[]", headers), [400, -32600]);
      assert.deepEqual(await post(JSON.stringify(request), headers), [200, -32602]);
      assert.deepEqual(await post(JSON.stringify(request), {
        "MCP-Protocol-Version": "2025-11-25",
      }), [200, undefined]);
      const _meta = {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientCapabilities": {},
      };
      const call = JSON.stringify({ ...request, method: "tools/call", params: { name: "identity", _meta } });
      assert.deepEqual(await post(call, headers), [400, -32020]);
      assert.deepEqual(await post(call, {
        ...headers, "Mcp-Method": "tools/call", "Mcp-Name": "pass",
      }), [400, -32020]);
    });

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
        const page = await conn.client.request("events/poll", {
          name: "roger.mail", arguments: { id }, cursor: "0", maxEvents: 1,
        });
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

    await t.test("resource list changes and group article delivery", async () => {
      const group = home_peer + ".demo";
      await call("group", { action: "create", id, name: "demo" });
      const uri = "roger://" + id + "/groups/" + group + "/articles";
      const s = conn.listen({ resources: true, resourceUris: [uri] });
      try {
        const ack = await deadline(s.acknowledged);
        assert.equal(ack.granted.resourcesListChanged, true);
        assert.deepEqual(ack.granted.resourceSubscriptions, [uri]);
        const it = s.events[Symbol.asyncIterator]();
        await call("identity", { action: "create" });
        assert.equal((await deadline(it.next())).value.method, "notifications/resources/list_changed");
        await call("send", { id, group, mail: "post", body: "article" });
        const update = (await deadline(it.next())).value;
        assert.equal(update.method, "notifications/resources/updated");
        assert.equal(update.params.uri, uri);
        const read = await conn.ops.resources.read(uri);
        const articles = JSON.parse(read.value.contents[0].text).articles;
        assert.equal(articles[0].mail, "post");
        const poll = await conn.client.request("events/poll", {
          name: "roger.article", arguments: { id, group }, cursor: "0",
        });
        assert.deepEqual(poll.value.events.map(e => e.data), articles);
        await call("send", { id, group, mail: "new", body: "retained" });
        await call("group", { id, action: "retain", group, keep_last: 1 });
        const afterPrune = name => conn.client.request("events/poll", {
          name, arguments: { id, group }, cursor: "0",
        });
        const retained = (await afterPrune("roger.article")).value;
        assert.equal(retained.truncated, true);
        assert.deepEqual(retained.events.map(e => e.data.mail), ["new"]);
        const gaps = (await afterPrune("roger.gap")).value;
        assert.equal(gaps.events[0].data.through_article, 1);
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
        const poll = opts => conn.client.request("events/poll", {
          name: "tasks", arguments: { id }, ...opts,
        });
        const history = (await poll({ maxAgeMs: 60_000 })).value;
        assert.deepEqual(history.events.map(e => [e.data.taskId, e.data.transfer.state, e.cursor]), [
          [h.id, "working", "1"], [h.id, "completed", "2"],
        ]);
        const resumed = (await poll({ cursor: "1", maxAgeMs: 0 })).value;
        assert.deepEqual(resumed.events, history.events.slice(1));
      } finally { s.close(); }
    });

    await t.test("peer boards, signed receipts and bounded blob reads", async () => {
      const boards = await conn.client.request("events/poll", { name: "roger.board", arguments: { id } });
      assert.ok(boards.value.events.some(e => e.data.peer === home_peer));
      const read = path => conn.ops.resources.read("roger://" + id + "/" + path);
      const receipt = await read("receipts/" + id + "/large");
      assert.equal(JSON.parse(receipt.value.contents[0].text).mail, "large");
      const { messages } = await call("inbox", { id });
      const root = messages.find(m => m.mail === "large").record.blob.root_sha256;
      const slice = await read("blobs/" + root + "/42/4");
      assert.equal(Buffer.from(slice.value.contents[0].blob, "base64").toString(), "xxxx");
      assert.equal((await read("blobs/" + root + "/0/65537")).kind, "jsonrpc-error");
    });

    await t.test("tool contracts and discovery", async () => {
      assert.ok(entries.length >= 13 && entries.every(e => e.outputValidation === "valid"));
      assert.equal((await call("status", { id })).id, home_peer);
      assert.equal((await conn.ops.prompts.get("review-inbox", { id })).kind, "ok");
      const completion = await conn.ops.completion.complete({
        ref: { type: "ref/prompt", name: "review-inbox" }, argument: { name: "id", value: id },
      });
      assert.deepEqual(completion.value.values, [id]);
      const ambiguous = await conn.client.request("tools/call", {
        name: "blob", arguments: { id, path: dir + "/out", offset: 0, length: 5, root_sha256: "a".repeat(64) },
      });
      assert.equal(ambiguous.kind, "jsonrpc-error");
      const discover = await conn.client.discover();
      assert.equal(discover.value.cacheScope, "private");
      assert.equal((await call("inbox", { id })).id, id);
      if (transport === "http") assert.equal((await conn.serverCard({ allowInsecureDev: true })).card.name, "roger");
    });
  });
}
