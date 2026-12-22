// Cloudflare Workers entry point. The relay lives in one Durable Object (TgRelay) so that every request and every
// module WebSocket meet in the same place; it hibernates between calls while the sockets stay open.
//
// Secrets (npx wrangler secret put NAME): MCP_TOKEN, RELAY_TOKEN; optional BOT_TOKEN (approvals and audit log).
// Optional vars (wrangler.jsonc): PUBLIC_URL (a custom domain), BOT_LANG ("en" or "ru").

import { TgRelay as RelayCore } from "./relay.js";
import { botApi, createNotifier, webhookSecret } from "./notifier.js";
import { handleHttp, originOf, ownerAuthorized, relayAuthorized } from "./app.js";
import { timingSafeEqual } from "./mcp.js";

const notifierFor = (env, relay) => (env.BOT_TOKEN ? createNotifier({ tg: botApi(env.BOT_TOKEN), relay, lang: env.BOT_LANG }) : null);

export class TgRelay extends RelayCore {
  constructor(ctx, env) {
    super(ctx);
    this.notifier = notifierFor(env, { confirm: (id, ok, from) => this.answerConfirm(id, ok, from) });
  }
}

// Talks to the TgRelay Durable Object (one instance for the whole server).
export function relayClient(namespace) {
  const stub = () => namespace.get(namespace.idFromName("userbot"));
  const post = async (path, body) => (await stub().fetch(`https://relay${path}`, { method: "POST", body: JSON.stringify(body) })).json();
  return {
    status: async () => (await stub().fetch("https://relay/status")).json(),
    call: (account, name, args) => post("/call", { account, name, arguments: args }),
    file: (account, token) => stub().fetch("https://relay/file", { method: "POST", body: JSON.stringify({ account, token }) }),
    confirm: (id, ok, from) => post("/confirm", { id, ok, from }),
    connect: (request) => stub().fetch(new Request(`https://relay/ws${new URL(request.url).search}`, request)),
  };
}

const json = (body, status = 200) => new Response(JSON.stringify(body, null, 2), { status, headers: { "Content-Type": "application/json" } });

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const relay = relayClient(env.RELAY);

    // The Hikka module's WebSocket.
    if (url.pathname === "/mcp/ws") {
      if (!relayAuthorized(request, env.RELAY_TOKEN)) return new Response("forbidden", { status: 403 });
      return relay.connect(request);
    }

    // The approval bot's updates (button presses). Telegram signs them with a secret derived from BOT_TOKEN.
    if (url.pathname === "/bot/webhook" && request.method === "POST") {
      if (!env.BOT_TOKEN) return new Response("not found", { status: 404 });
      if (!timingSafeEqual(request.headers.get("X-Telegram-Bot-Api-Secret-Token") || "", await webhookSecret(env.BOT_TOKEN))) {
        return new Response("forbidden", { status: 403 });
      }
      const update = await request.json().catch(() => null);
      if (update) {
        ctx.waitUntil(notifierFor(env, relay).handleUpdate(update).catch((err) => console.error("[bot]", err?.stack || err)));
      }
      return new Response("ok");
    }

    // One-time: point the bot's webhook here. curl -X POST https://<server>/bot/setup -H "Authorization: Bearer <MCP_TOKEN>"
    if (url.pathname === "/bot/setup") {
      if (!ownerAuthorized(request, env.MCP_TOKEN)) return new Response("forbidden", { status: 403 });
      if (!env.BOT_TOKEN) return json({ ok: false, error: "BOT_TOKEN is not set" }, 400);
      const tg = botApi(env.BOT_TOKEN);
      try {
        await tg("setWebhook", {
          url: `${originOf(request, env.PUBLIC_URL)}/bot/webhook`,
          secret_token: await webhookSecret(env.BOT_TOKEN),
          allowed_updates: ["message", "callback_query"],
          drop_pending_updates: true,
        });
        const me = await tg("getMe");
        return json({ ok: true, bot: `@${me.username}`, next: `Open @${me.username} from each connected Telegram account and press Start.` });
      } catch (err) {
        return json({ ok: false, error: err.message }, 502);
      }
    }

    const res = await handleHttp(request, { mcpToken: env.MCP_TOKEN, relay, publicUrl: env.PUBLIC_URL });
    return res || new Response("Not found", { status: 404 });
  },
};
