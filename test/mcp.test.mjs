import test from "node:test";
import assert from "node:assert/strict";
import { handleMcp, STATUS_TOOL } from "../src/mcp.js";

const TOKEN = "t0ken";
const post = (body, token = TOKEN) =>
  new Request("https://w.test/mcp", {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
const rpc = (id, method, params) => ({ jsonrpc: "2.0", id, method, ...(params ? { params } : {}) });

function fakeRelay({ accounts } = {}) {
  const calls = [];
  const list = accounts || [
    { name: "personal", online: true, connectedAt: 1, lastSeen: 1, tools: [{ name: "get_me", description: "Me.", inputSchema: { type: "object", properties: {} } }, { name: "send_message", description: "Send.", inputSchema: { type: "object", properties: { chat: {} }, required: ["chat"] } }] },
    { name: "пубpersonal", online: false, connectedAt: null, lastSeen: 1, tools: [{ name: "get_me", description: "Me.", inputSchema: { type: "object", properties: {} } }] },
  ];
  return {
    calls,
    async status() { return list; },
    async call(account, name, args) { calls.push({ account, name, args }); return { content: [{ type: "text", text: `ran ${name} on ${account}` }], isError: false }; },
  };
}

test("mcp: wrong or missing token is refused, missing config is 503", async () => {
  assert.equal((await handleMcp(post(rpc(1, "ping"), "nope"), { token: TOKEN, relay: fakeRelay() })).status, 401);
  assert.equal((await handleMcp(post(rpc(1, "ping")), { token: "", relay: fakeRelay() })).status, 503);
  assert.equal((await handleMcp(new Request("https://w.test/mcp", { headers: { Authorization: `Bearer ${TOKEN}` } }), { token: TOKEN, relay: fakeRelay() })).status, 405);
});

test("mcp: initialize echoes a known protocol version, notifications get 202", async () => {
  const res = await handleMcp(post(rpc(1, "initialize", { protocolVersion: "2025-06-18" })), { token: TOKEN, relay: fakeRelay() });
  const { result } = await res.json();
  assert.equal(result.protocolVersion, "2025-06-18");
  assert.ok(result.capabilities.tools);
  const unknown = await (await handleMcp(post(rpc(1, "initialize", { protocolVersion: "1999-01-01" })), { token: TOKEN, relay: fakeRelay() })).json();
  assert.equal(unknown.result.protocolVersion, "2025-11-25");
  const note = await handleMcp(post({ jsonrpc: "2.0", method: "notifications/initialized" }), { token: TOKEN, relay: fakeRelay() });
  assert.equal(note.status, 202);
});

test("mcp: tools are merged across accounts with a required account limited to the accounts that have the tool", async () => {
  const list = await (await handleMcp(post(rpc(2, "tools/list")), { token: TOKEN, relay: fakeRelay() })).json();
  const tools = Object.fromEntries(list.result.tools.map((t) => [t.name, t]));
  assert.deepEqual(Object.keys(tools), [STATUS_TOOL.name, "get_me", "send_message"]);
  assert.deepEqual(tools.get_me.inputSchema.properties.account.enum, ["personal", "пубpersonal"]);
  assert.deepEqual(tools.send_message.inputSchema.properties.account.enum, ["personal"]);
  assert.deepEqual(tools.send_message.inputSchema.required, ["account", "chat"]);
  assert.match(tools.send_message.description, /Accounts: personal\./);
  assert.equal(tools[STATUS_TOOL.name].inputSchema.properties.account, undefined);
});

test("mcp: tools/call needs an account and passes the rest of the arguments to it", async () => {
  const relay = fakeRelay();
  const call = await (await handleMcp(post(rpc(3, "tools/call", { name: "get_me", arguments: { account: "personal", a: 1 } })), { token: TOKEN, relay })).json();
  assert.equal(call.result.content[0].text, "ran get_me on personal");
  assert.deepEqual(relay.calls, [{ account: "personal", name: "get_me", args: { a: 1 } }]);
  const noAccount = await (await handleMcp(post(rpc(4, "tools/call", { name: "get_me", arguments: {} })), { token: TOKEN, relay })).json();
  assert.equal(noAccount.result.isError, true);
  assert.match(noAccount.result.content[0].text, /ask the owner which account.*personal, пубpersonal/);
  assert.equal(relay.calls.length, 1);
  const status = await (await handleMcp(post(rpc(5, "tools/call", { name: STATUS_TOOL.name })), { token: TOKEN, relay })).json();
  assert.match(status.result.content[0].text, /personal: online/);
  assert.match(status.result.content[0].text, /пубpersonal: offline/);
  const missing = await (await handleMcp(post(rpc(6, "nope/nope")), { token: TOKEN, relay })).json();
  assert.equal(missing.error.code, -32601);
});
