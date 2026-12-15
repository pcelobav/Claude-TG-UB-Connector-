// Optional Telegram bot (BOT_TOKEN from @BotFather) that talks to the owner for the relay:
//   - approval requests from the module (its "confirm" setting): a message with ✅ Allow / ❌ Deny buttons;
//   - the audit log (its "audit_log" setting): every action the agent took, sent silently.
// Without a bot the module asks for approvals in Saved Messages instead (reply «yes» / «no»), and there is no audit log.
//
// The owner is the Telegram account itself: the bot writes to the user id the module reported, so that account
// has to open the bot and press Start once. A button press is accepted only from that same user, in the private
// chat with the bot, and the relay checks again that they own the account that asked.
//
// Updates reach handleUpdate by webhook (Cloudflare: /bot/webhook) or long polling (self-hosted: src/node.js).

export const CONFIRM_DATA_RE = /^mcp:([0-9a-f]{8}):([yn])$/;

const TEXT = {
  en: {
    allow: "✅ Allow", deny: "❌ Deny", allowed: "✅ Allowed", denied: "❌ Denied",
    notYours: "This request is not yours", failed: "Could not pass the answer on, try again",
    no: (why) => `Did not work: ${why}`,
    why: { expired: "the request has expired", offline: "the userbot is offline", "not the owner": "the request is from another account" },
    start: "This bot delivers approval requests and the action log of your Claude ↔ Telegram connector (TgMcp module). Nothing to set up here: just keep this chat.",
  },
  ru: {
    allow: "✅ Разрешить", deny: "❌ Отклонить", allowed: "✅ Разрешено", denied: "❌ Отклонено",
    notYours: "Это не ваш запрос", failed: "Не удалось передать ответ, попробуйте ещё раз",
    no: (why) => `Не получилось: ${why}`,
    why: { expired: "запрос устарел", offline: "юзербот не в сети", "not the owner": "запрос не от вашего аккаунта" },
    start: "Этот бот присылает запросы на подтверждение и журнал действий вашего коннектора Claude ↔ Telegram (модуль TgMcp). Настраивать здесь ничего не нужно: просто не удаляйте этот чат.",
  },
};

// Telegram Bot API client: tg(method, params) → result; throws on errors.
export function botApi(token, fetchImpl = fetch) {
  return async (method, params = {}) => {
    const res = await fetchImpl(`https://api.telegram.org/bot${token}/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(params),
    });
    const data = await res.json().catch(() => null);
    if (!data?.ok) {
      const err = new Error(`${method}: ${data?.description || res.status}`);
      err.status = data?.error_code || res.status;
      throw err;
    }
    return data.result;
  };
}

// The secret Telegram sends with every webhook update (derived from the token, so nothing else to configure).
export async function webhookSecret(token) {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(`tgmcp-webhook:${token}`));
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 48);
}

// tg: botApi(...) or a test double; relay: {confirm(id, ok, from)}; lang: "en" or "ru" for the bot's own words.
export function createNotifier({ tg, relay, lang = "en", log = console }) {
  const T = TEXT[lang] || TEXT.en;

  async function onConfirm({ ownerId, account, id, text }) {
    if (!Number.isSafeInteger(ownerId) || !/^[0-9a-f]{8}$/.test(id || "")) return false;
    try {
      await tg("sendMessage", {
        chat_id: ownerId,
        text: String(text || `${account}: ${id}`).slice(0, 3500),
        link_preview_options: { is_disabled: true },
        reply_markup: { inline_keyboard: [[
          { text: T.allow, callback_data: `mcp:${id}:y` },
          { text: T.deny, callback_data: `mcp:${id}:n` },
        ]] },
      });
      return true;
    } catch (err) {
      log.warn?.(`[confirm] could not ask the owner: ${err.message}`);
      return false;
    }
  }

  async function onAudit({ ownerId, text }) {
    if (!Number.isSafeInteger(ownerId) || !text) return false;
    try {
      await tg("sendMessage", { chat_id: ownerId, text: String(text).slice(0, 3500), disable_notification: true, link_preview_options: { is_disabled: true } });
      return true;
    } catch (err) {
      log.warn?.(`[audit] ${err.message}`);
      return false;
    }
  }

  async function onButton(cq, id, ok) {
    const answer = (text, alert = false) => tg("answerCallbackQuery", { callback_query_id: cq.id, text, show_alert: alert }).catch((e) => log.warn?.(`[cb] ${e.message}`));
    const msg = cq.message;
    if (!msg || msg.chat?.type !== "private" || msg.chat.id !== cq.from?.id) return answer(T.notYours, true);
    let res;
    try {
      res = await relay.confirm(id, ok, cq.from.id);
    } catch (err) {
      log.warn?.(`[confirm] ${err.message}`);
      return answer(T.failed, true);
    }
    if (!res?.ok) return answer(T.no(T.why[res?.error] || res?.error || "error"), true);
    const verdict = ok ? T.allowed : T.denied;
    await tg("editMessageText", { chat_id: msg.chat.id, message_id: msg.message_id, text: `${msg.text || ""}\n\n${verdict}`.slice(0, 4096), link_preview_options: { is_disabled: true } })
      .catch((e) => log.warn?.(`[confirm] edit: ${e.message}`));
    return answer(verdict);
  }

  async function handleUpdate(update) {
    const cq = update?.callback_query;
    if (cq) {
      const m = CONFIRM_DATA_RE.exec(cq.data || "");
      if (m) return onButton(cq, m[1], m[2] === "y");
      return tg("answerCallbackQuery", { callback_query_id: cq.id }).catch(() => {});
    }
    const msg = update?.message;
    if (msg?.chat?.type === "private" && /^\/start\b/.test(msg.text || "")) {
      return tg("sendMessage", { chat_id: msg.chat.id, text: T.start });
    }
    return null;
  }

  return { onConfirm, onAudit, handleUpdate };
}
