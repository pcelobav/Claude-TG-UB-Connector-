import test from "node:test";
import assert from "node:assert/strict";
import { createNotifier, webhookSecret } from "../src/notifier.js";

const OWNER = 100, OTHER = 200;
const silent = { warn() {} };
function fakeTg({ fail = false } = {}) {
  const calls = [];
  const tg = async (method, params) => {
    calls.push({ method, params });
    if (fail) throw new Error("Forbidden: bot was blocked by the user");
    return { message_id: 1 };
  };
  return { tg, calls };
}

test("notifier: the owner is asked with buttons, and only their own press in the bot chat is passed on", async () => {
  const { tg, calls } = fakeTg();
  const answers = [];
  const relay = { confirm: async (id, ok, from) => { answers.push({ id, ok, from }); return id === "0a1b2c3d" ? { ok: true } : { ok: false, error: "expired" }; } };
  const bot = createNotifier({ tg, relay, log: silent });
  assert.equal(await bot.onConfirm({ ownerId: OWNER, account: "personal", id: "0a1b2c3d", text: "🤖 may I?" }), true);
  assert.equal(calls.at(-1).params.chat_id, OWNER);
  assert.deepEqual(calls.at(-1).params.reply_markup.inline_keyboard[0].map((b) => b.callback_data), ["mcp:0a1b2c3d:y", "mcp:0a1b2c3d:n"]);
  assert.equal(await bot.onConfirm({ ownerId: OWNER, account: "x", id: "nope", text: "" }), false);
  const press = (from, chat, data = "mcp:0a1b2c3d:y") => bot.handleUpdate({ callback_query: { id: "q", from: { id: from }, data, message: { message_id: 9, chat: { id: chat, type: "private" }, text: "🤖 may I?" } } });
  calls.length = 0;
  await press(OTHER, OWNER);
  assert.equal(answers.length, 0);
  assert.equal(calls.at(-1).params.show_alert, true);
  await press(OWNER, OWNER);
  assert.deepEqual(answers, [{ id: "0a1b2c3d", ok: true, from: OWNER }]);
  assert.equal(calls.find((c) => c.method === "editMessageText").params.text, "🤖 may I?\n\n✅ Allowed");
  calls.length = 0;
  await press(OWNER, OWNER, "mcp:ffffffff:n");
  assert.match(calls.at(-1).params.text, /expired/);
  assert.equal(calls.some((c) => c.method === "editMessageText"), false);
  calls.length = 0;
  assert.equal(await bot.onAudit({ ownerId: OWNER, account: "personal", text: "🤖 sent" }), true);
  assert.equal(calls[0].params.disable_notification, true);
  await bot.handleUpdate({ message: { chat: { id: OWNER, type: "private" }, text: "/start" } });
  assert.match(calls.at(-1).params.text, /approval requests/);
});

test("notifier: Russian words with BOT_LANG=ru; a failed send is reported so the module can use Saved Messages", async () => {
  const { tg, calls } = fakeTg();
  const ru = createNotifier({ tg, relay: {}, lang: "ru", log: silent });
  await ru.onConfirm({ ownerId: OWNER, account: "x", id: "0a1b2c3d", text: "?" });
  assert.equal(calls[0].params.reply_markup.inline_keyboard[0][0].text, "✅ Разрешить");
  const blocked = createNotifier({ tg: fakeTg({ fail: true }).tg, relay: {}, log: silent });
  assert.equal(await blocked.onConfirm({ ownerId: OWNER, account: "x", id: "0a1b2c3d", text: "?" }), false);
});

test("notifier: the webhook secret is stable, hex, and depends on the token", async () => {
  const a = await webhookSecret("123:abc"), b = await webhookSecret("123:abd");
  assert.match(a, /^[0-9a-f]{48}$/);
  assert.equal(a, await webhookSecret("123:abc"));
  assert.notEqual(a, b);
});
