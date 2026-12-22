// The self-hosted server end to end: a fake Hikka module connects over a real WebSocket, Claude's side calls /mcp.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import WebSocket from "ws";
import { startServer, loadDotEnv } from "../src/node.js";

const quiet = { log() {}, warn() {}, error() {} };

async function boot() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "tgmcp-"));
  const app = startServer({ MCP_TOKEN: "mcp-secret", RELAY_TOKEN: "relay-secret", PORT: "0", HOST: "127.0.0.1", DATA_DIR: dir }, { log: quiet });
  await new Promise((r) => app.server.listening ? r() : app.server.once("listening", r));
  const base = `http://127.0.0.1:${app.server.address().port}`;
  return { app, base, dir };
}

function module(base, { token = "relay-secret", account = "personal" } = {}) {
  const ws = new WebSocket(`${base.replace("http", "ws")}/mcp/ws?account=${account}`, { headers: { Authorization: `Bearer ${token}` } });
  const got = [];
  ws.on("message", (d) => {
    const msg = JSON.parse(d.toString());
    got.push(msg);
    if (msg.type === "call") ws.send(JSON.stringify({ type: "result", id: msg.id, content: [{ type: "text", text: `${msg.name} ok ${JSON.stringify(msg.arguments)}` }], isError: false }));
  });
  return { ws, got, open: new Promise((res, rej) => { ws.once("open", res); ws.once("error", rej); ws.once("unexpected-response", (_q, r) => rej(new Error(`HTTP ${r.statusCode}`))); }) };
}

const mcp = (base, body, token = "mcp-secret") => fetch(`${base}/mcp`, { method: "POST", headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" }, body: JSON.stringify(body) });
const until = async (check) => { for (let i = 0; i < 100 && !(await check()); i++) await new Promise((r) => setTimeout(r, 10)); };

test("self-hosted: a module connects, Claude lists and calls its tools, state survives a restart", async () => {
  const { app, base, dir } = await boot();
  try {
    assert.match(await (await fetch(base + "/")).text(), /relay is running/);
    assert.equal((await mcp(base, { jsonrpc: "2.0", id: 1, method: "ping" }, "wrong")).status, 401);
    await assert.rejects(module(base, { token: "wrong" }).open, /HTTP 403/);
    await assert.rejects(module(base, { account: "bad name!" }).open, /HTTP 400/);

    const m = module(base);
    await m.open;
    m.ws.send(JSON.stringify({ type: "hello", version: 2, account: "personal", user_id: 42, tools: [{ name: "get_me", description: "Me.", inputSchema: { type: "object", properties: {} } }] }));
    await until(async () => (await app.relay.status())[0]?.tools.length);

    const list = await (await mcp(base, { jsonrpc: "2.0", id: 2, method: "tools/list" })).json();
    assert.deepEqual(list.result.tools.map((t) => t.name), ["userbot_status", "get_me"]);
    const call = await (await mcp(base, { jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "get_me", arguments: { account: "personal", x: 1 } } })).json();
    assert.equal(call.result.content[0].text, 'get_me ok {"x":1}');

    // Approvals through a notifier, answered by the owner.
    const asked = [];
    app.relay.notifier = { onConfirm: async (x) => { asked.push(x); return true; } };
    m.ws.send(JSON.stringify({ type: "confirm", id: "0a1b2c3d", text: "may I?" }));
    await until(() => m.got.some((g) => g.type === "confirm_status"));
    assert.deepEqual(m.got.find((g) => g.type === "confirm_status"), { type: "confirm_status", id: "0a1b2c3d", delivered: true });
    assert.equal(asked[0].ownerId, 42);
    assert.deepEqual(await app.relay.answerConfirm("0a1b2c3d", true, 42), { ok: true, account: "personal" });
    await until(() => m.got.some((g) => g.type === "confirm_result"));

    m.ws.close();
    await until(async () => !(await app.relay.status())[0].online);
  } finally {
    await app.close();
  }
  const again = startServer({ MCP_TOKEN: "m", RELAY_TOKEN: "r", PORT: "0", HOST: "127.0.0.1", DATA_DIR: dir }, { log: quiet });
  try {
    assert.deepEqual((await again.relay.status()).map((a) => [a.name, a.online, a.tools.length]), [["personal", false, 1]]);
  } finally {
    await again.close();
  }
});

test("self-hosted: .env values fill only what the environment does not set", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "tgmcp-env-"));
  const file = path.join(dir, ".env");
  fs.writeFileSync(file, "# comment\nMCP_TOKEN=from-file\nRELAY_TOKEN='quoted'\nPORT=1\n");
  const env = { PORT: "2" };
  loadDotEnv(file, env);
  assert.deepEqual(env, { PORT: "2", MCP_TOKEN: "from-file", RELAY_TOKEN: "quoted" });
});

test("self-hosted: a download link streams the whole file, and a broken one never looks complete", async () => {
  const { app, base } = await boot();
  const piece = 512 * 1024, blob = Buffer.alloc(piece * 2 + 7, "abcdefg"), good = "g".repeat(43), broken = "b".repeat(43);
  try {
    const m = module(base, { account: encodeURIComponent("личный") });
    await m.open;
    m.ws.on("message", (d) => {
      const { type, id, token, offset } = JSON.parse(d.toString());
      if (type !== "file") return;
      const answer = ![good, broken].includes(token) ? { error: "This link is wrong or has expired." }
        : token === broken && offset ? { error: "Telegram is down" }
          : { name: 'мод "1".exe', size: blob.length, data: blob.subarray(offset, offset + piece).toString("base64") };
      m.ws.send(JSON.stringify({ type: "file_piece", id, ...answer }));
    });
    const url = (token, account = "личный") => `${base}/file/${encodeURIComponent(account)}/${token}`;
    const res = await fetch(url(good));
    assert.equal(res.status, 200);
    assert.equal(res.headers.get("content-type"), "application/octet-stream");
    assert.match(res.headers.get("content-disposition"), /^attachment; filename="___ _1_.exe"; filename\*=UTF-8''%D0%BC/);
    assert.ok(Buffer.from(await res.arrayBuffer()).equals(blob));
    assert.equal(m.got.filter((g) => g.type === "file").length, 3);

    await assert.rejects(fetch(url(broken)).then((r) => r.arrayBuffer()));
    assert.equal((await fetch(url("x".repeat(43)))).status, 404);
    assert.equal((await fetch(url("short"))).status, 404);
    assert.equal((await fetch(url(good, "other"))).status, 404);
    assert.equal((await fetch(`${base}/file/%ff/${good}`)).status, 404);
    m.ws.close();
  } finally {
    await app.close();
  }
});
