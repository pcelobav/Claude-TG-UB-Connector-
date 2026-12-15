import test from "node:test";
import assert from "node:assert/strict";
import { TgRelay, cleanContent, MAX_IMAGE_B64 } from "../src/relay.js";
import { relayClient } from "../src/worker.js";

function fakeCtx() {
  const data = new Map();
  const sockets = [];
  return {
    sockets,
    storage: {
      async get(k) { return structuredClone(data.get(k)); },
      async put(k, v) { data.set(k, structuredClone(v)); },
      async delete(k) { for (const key of [k].flat()) data.delete(key); },
      async list({ prefix = "" } = {}) { return new Map([...data].filter(([k]) => k.startsWith(prefix)).map(([k, v]) => [k, structuredClone(v)])); },
    },
    getWebSockets: (tag) => sockets.filter((s) => !tag || s.account === tag),
    acceptWebSocket: (ws) => { if (!sockets.includes(ws)) sockets.push(ws); },
  };
}
function fakeSocket(account, onSend) {
  let att = { account, connectedAt: 5 };
  return {
    account, sent: [], closed: null,
    send(s) { this.sent.push(JSON.parse(s)); onSend?.(JSON.parse(s)); },
    close(code) { this.closed = code; },
    serializeAttachment(v) { att = v; },
    deserializeAttachment: () => att,
  };
}
const hello = (tools, userId) => JSON.stringify({ type: "hello", user_id: userId, tools: tools.map((name) => ({ name })) });

test("relay: each call goes to the socket of its account and is settled by its result", async () => {
  const ctx = fakeCtx();
  const relay = new TgRelay(ctx);
  const answer = (ws) => (m) => queueMicrotask(() => relay.webSocketMessage(ws, JSON.stringify({ type: "result", id: m.id, content: [{ type: "text", text: `from ${ws.account}` }] })));
  const a = fakeSocket("personal", (m) => answer(a)(m));
  const p = fakeSocket("work", (m) => answer(p)(m));
  await relay.attach(a, "personal");
  await relay.attach(p, "work");
  await relay.webSocketMessage(a, hello(["get_me", "send_message", "bad name!"], 1));
  await relay.webSocketMessage(p, hello(["get_me"], 2));
  const status = await relay.status();
  assert.deepEqual(status.map((s) => [s.name, s.online, s.tools.map((t) => t.name)]), [["personal", true, ["get_me", "send_message"]], ["work", true, ["get_me"]]]);
  assert.equal((await relay.call("work", "get_me", {})).content[0].text, "from work");
  assert.equal((await relay.call("personal", "get_me", {})).content[0].text, "from personal");
  assert.match((await relay.call("work", "send_message", {})).content[0].text, /not available on account "work"/);
  assert.match((await relay.call("other", "get_me", {})).content[0].text, /Unknown account "other"/);
});

test("relay: a new connection replaces the old one; a renamed account drops its old name; offline, timeout and disconnect end calls", async () => {
  const ctx = fakeCtx();
  const relay = new TgRelay(ctx, { timeoutMs: 20 });
  const first = fakeSocket("old");
  await relay.attach(first, "old");
  const second = fakeSocket("old");
  await relay.attach(second, "old");
  assert.equal(first.closed, 4000);
  ctx.sockets.length = 0;
  await relay.webSocketClose(second, 1006, "");
  await relay.webSocketMessage(second, hello(["get_me"], 7));
  assert.match((await relay.call("old", "get_me", {})).content[0].text, /offline/);
  const renamed = fakeSocket("new");
  await relay.attach(renamed, "new");
  await relay.webSocketMessage(renamed, hello(["get_me"], 7));
  assert.deepEqual((await relay.status()).map((s) => s.name), ["new"]);
  assert.match((await relay.call("new", "get_me", {})).content[0].text, /did not answer/);
  const slow = new TgRelay(ctx, { timeoutMs: 5000 });
  const pending = slow.call("new", "get_me", {});
  await new Promise((r) => setTimeout(r, 0));
  ctx.sockets.length = 0;
  await slow.webSocketClose(renamed, 1006, "");
  assert.match((await pending).content[0].text, /disconnected/);
});

test("relay: module results keep text and pictures, drop other blocks and bad pictures", () => {
  const ok = { type: "image", mimeType: "image/png", data: "aGVsbG8=" };
  assert.deepEqual(cleanContent([{ type: "text", text: "hi" }, ok, { type: "image", mimeType: "image/svg+xml", data: "aGVsbG8=" },
    { type: "image", mimeType: "image/png", data: "not base64!" }, { type: "image", mimeType: "image/png", data: "A".repeat(MAX_IMAGE_B64 + 4) },
    { type: "resource", uri: "x" }]), [{ type: "text", text: "hi" }, ok]);
  assert.deepEqual(cleanContent("plain"), [{ type: "text", text: "plain" }]);
});

test("relay: approval requests go to the account's owner through the notifier, and only that owner's answer comes back", async () => {
  const ctx = fakeCtx(), asked = [], audit = [];
  let deliver = true;
  const relay = new TgRelay(ctx, { notifier: { onConfirm: async (x) => { asked.push(x); return deliver; }, onAudit: async (x) => { audit.push(x); } } });
  const ws = fakeSocket("personal");
  await relay.attach(ws, "personal");
  await relay.webSocketMessage(ws, hello(["send_message"], 7));
  await relay.webSocketMessage(ws, JSON.stringify({ type: "confirm", id: "0a1b2c3d", text: "may I?" }));
  assert.deepEqual(asked, [{ ownerId: 7, account: "personal", id: "0a1b2c3d", text: "may I?" }]);
  assert.deepEqual(ws.sent.at(-1), { type: "confirm_status", id: "0a1b2c3d", delivered: true });
  await relay.webSocketMessage(ws, JSON.stringify({ type: "confirm", id: "../x", text: "bad" }));
  assert.equal(asked.length, 1);
  assert.deepEqual(await relay.answerConfirm("0a1b2c3d", true, 8), { ok: false, error: "not the owner" });
  assert.deepEqual(await relay.answerConfirm("0a1b2c3d", true, 7), { ok: true, account: "personal" });
  assert.deepEqual(ws.sent.at(-1), { type: "confirm_result", id: "0a1b2c3d", ok: true });
  assert.deepEqual(await relay.answerConfirm("0a1b2c3d", false, 7), { ok: false, error: "expired" }, "one answer per request");
  deliver = false; // no bot chat: the module asks in Saved Messages instead, and the id is not kept
  await relay.webSocketMessage(ws, JSON.stringify({ type: "confirm", id: "ffffffff", text: "x" }));
  assert.deepEqual(ws.sent.at(-1), { type: "confirm_status", id: "ffffffff", delivered: false });
  assert.equal((await relay.answerConfirm("ffffffff", true, 7)).error, "expired");
  await relay.webSocketMessage(ws, JSON.stringify({ type: "audit", text: "🤖 sent" }));
  await relay.webSocketMessage(ws, JSON.stringify({ type: "audit", text: "  " }));
  assert.deepEqual(audit, [{ ownerId: 7, account: "personal", text: "🤖 sent" }]);
});

test("relay without a notifier: approvals are reported as not delivered (the module falls back to Saved Messages)", async () => {
  const ctx = fakeCtx(), relay = new TgRelay(ctx);
  const ws = fakeSocket("personal");
  await relay.attach(ws, "personal");
  await relay.webSocketMessage(ws, hello(["send_message"], 7));
  await relay.webSocketMessage(ws, JSON.stringify({ type: "confirm", id: "0a1b2c3d", text: "?" }));
  assert.deepEqual(ws.sent.at(-1), { type: "confirm_status", id: "0a1b2c3d", delivered: false });
});

test("worker relay client: calls and answers reach the Durable Object", async () => {
  const seen = [];
  const ns = { idFromName: (n) => n, get: () => ({ fetch: async (url, init) => { seen.push({ url: String(url.url || url), body: init?.body && JSON.parse(init.body) }); return Response.json({ ok: true }); } }) };
  const client = relayClient(ns);
  await client.confirm("0a1b2c3d", false, 7);
  await client.call("personal", "get_me", { a: 1 });
  assert.deepEqual(seen, [
    { url: "https://relay/confirm", body: { id: "0a1b2c3d", ok: false, from: 7 } },
    { url: "https://relay/call", body: { account: "personal", name: "get_me", arguments: { a: 1 } } },
  ]);
});
