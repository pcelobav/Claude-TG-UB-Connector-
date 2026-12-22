// The relay: holds one WebSocket per Telegram account from the Hikka module (hikka/tgmcp.py) and passes MCP tool
// calls to the account they name. The module connects out to /mcp/ws?account=<name>, so the Hikka host needs no
// open port.
//
// The same class runs in two places:
//   - Cloudflare: as the Durable Object TgRelay (src/worker.js), with the WebSocket Hibernation API (sockets
//     tagged by account name): between calls the object can sleep while the sockets stay open;
//   - your own server: in the Node.js process (src/node.js), which gives it the same small "ctx" interface.
//
// ctx: { storage: {get, put, delete, list({prefix})}, getWebSockets(tag?), acceptWebSocket(ws, [tag]) }
// A socket: { send(string), close(code, reason), serializeAttachment(v), deserializeAttachment() }.
//
// Module → relay:  {type:"hello", version, account, user_id, tools:[{name, description, inputSchema, annotations?}]}
//                  {type:"result", id, content:[{type:"text", text} | {type:"image", data, mimeType}], isError}
//                  {type:"confirm", id, text}  — a tool call that needs the owner's approval: the bot asks them
//                  with ✅ / ❌ buttons (src/notifier.js)
//                  {type:"file_piece", id, name, size, data (base64)} or {type:"file_piece", id, error}
//                  {type:"audit", text}  — a log line about an action the agent took (sent to the owner silently)
// Relay → module:  {type:"call", id, name, arguments}
//                  {type:"file", id, token, offset}  — the next piece of a file somebody opened a download_file link to
//                  {type:"confirm_status", id, delivered}  — whether the bot could show the request to the owner
//                  {type:"confirm_result", id, ok}  — the owner pressed ✅ (ok) or ❌
//
// Storage: "accounts" → {[name]: {userId, tools, lastSeen}}; kept while offline so the agent still sees the account.
//          "confirm:<id>" → {account, at}: an open approval request, until answered or CONFIRM_TTL_MS old.

// Longer than the module's own wait for an approval (confirm_wait, at most 55 s) plus a slow Telegram request.
export const CALL_TIMEOUT_MS = 120_000;
const MAX_TOOLS = 128;
export const CONFIRM_TTL_MS = 60 * 60_000;
export const CONFIRM_ID_RE = /^[0-9a-f]{8}$/;
export const FILE_TOKEN_RE = /^[A-Za-z0-9_-]{43}$/;
export const ACCOUNT_RE = /^[\p{L}\p{N}_.-]{1,32}$/u;

const json = (body, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
export const errorResult = (text) => ({ content: [{ type: "text", text }], isError: true });

function cleanTools(tools) {
  if (!Array.isArray(tools)) return [];
  return tools
    .filter((t) => t && typeof t.name === "string" && /^[A-Za-z0-9_.-]{1,64}$/.test(t.name))
    .slice(0, MAX_TOOLS)
    .map((t) => ({
      name: t.name,
      description: typeof t.description === "string" ? t.description : "",
      inputSchema: t.inputSchema && typeof t.inputSchema === "object" ? t.inputSchema : { type: "object", properties: {} },
      ...(t.annotations && typeof t.annotations === "object" ? { annotations: t.annotations } : {}),
    }));
}

const IMAGE_TYPES = new Set(["image/jpeg", "image/png", "image/webp", "image/gif"]);
export const MAX_IMAGE_B64 = 1_300_000; // ~950 KB of picture; the module sends at most 900 KB

// Text and pictures (view_media, get_profile) only; anything else the module sends is dropped.
export function cleanContent(content) {
  if (!Array.isArray(content)) return [{ type: "text", text: String(content ?? "") }];
  return content.flatMap((c) => {
    if (c?.type === "text" && typeof c.text === "string") return [{ type: "text", text: c.text }];
    if (c?.type === "image" && IMAGE_TYPES.has(c.mimeType) && typeof c.data === "string" && c.data.length <= MAX_IMAGE_B64 && /^[A-Za-z0-9+/]*={0,2}$/.test(c.data)) {
      return [{ type: "image", data: c.data, mimeType: c.mimeType }];
    }
    return [];
  });
}

function fromBase64(data) {
  const s = atob(data);
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}

const fileError = (text, status) => new Response(`${text}\n`, { status, headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" } });

// Always a download, never a page: the file is somebody else's and this origin also serves the OAuth page.
function fileHeaders(name) {
  const plain = name.replace(/[^\x20-\x7e]|["\\%]/g, "_");
  const encoded = encodeURIComponent(name.toWellFormed?.() ?? name).replace(/['()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
  return {
    "Content-Type": "application/octet-stream",
    "Content-Disposition": `attachment; filename="${plain}"; filename*=UTF-8''${encoded}`,
    "X-Content-Type-Options": "nosniff",
    "Cache-Control": "no-store",
  };
}

export class TgRelay {
  // notifier: the approval / audit bot ({onConfirm, onAudit}, src/notifier.js), or null: then approvals fall back to
  // Saved Messages in the module and there is no audit log.
  constructor(ctx, { timeoutMs = CALL_TIMEOUT_MS, notifier = null } = {}) {
    this.ctx = ctx;
    this.timeoutMs = timeoutMs;
    this.notifier = notifier;
    this.pending = new Map(); // call id → {account, settle}; only lives while a call is waiting
    this.cache = null; // the "accounts" record, read once per lifetime
  }

  socket(account) {
    return this.ctx.getWebSockets(account)[0] || null;
  }

  accountOf(ws) {
    return ws.deserializeAttachment()?.account || null;
  }

  async accounts() {
    if (!this.cache) this.cache = (await this.ctx.storage.get("accounts")) || {};
    return this.cache;
  }

  async save(all) {
    this.cache = all;
    await this.ctx.storage.put("accounts", all);
  }

  async touch(account, patch) {
    const all = { ...(await this.accounts()) };
    all[account] = { ...(all[account] || { tools: [] }), ...patch, lastSeen: Date.now() };
    await this.save(all);
    return all;
  }

  // A module connected (already authenticated by the caller). One connection per account: a new one (module
  // reloaded, host restarted) replaces the old one.
  async attach(ws, account) {
    for (const old of this.ctx.getWebSockets(account)) {
      if (old === ws) continue;
      try { old.close(4000, "replaced by a new connection"); } catch { /* already closing */ }
    }
    this.failPending(account, "The userbot reconnected while this call was running; try again.");
    this.ctx.acceptWebSocket(ws, [account]);
    ws.serializeAttachment({ account, connectedAt: Date.now() });
    await this.touch(account, {});
  }

  // Durable Object entry (src/worker.js talks to it through a stub).
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if ((request.headers.get("Upgrade") || "").toLowerCase() !== "websocket") return new Response("expected websocket", { status: 426 });
      const account = (url.searchParams.get("account") || "").trim();
      if (!ACCOUNT_RE.test(account)) return new Response("bad account name", { status: 400 });
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      await this.attach(server, account);
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === "/status") return json(await this.status());
    if (url.pathname === "/call" && request.method === "POST") {
      const { account, name, arguments: args } = await request.json();
      return json(await this.call(account, name, args || {}));
    }
    if (url.pathname === "/file" && request.method === "POST") {
      const { account, token } = await request.json();
      return this.file(account, token);
    }
    if (url.pathname === "/confirm" && request.method === "POST") {
      const { id, ok, from } = await request.json();
      return json(await this.answerConfirm(id, ok === true, from));
    }
    return new Response("not found", { status: 404 });
  }

  // [{name, userId, online, connectedAt, lastSeen, tools}] sorted by name.
  async status() {
    const all = await this.accounts();
    return Object.keys(all).sort().map((name) => {
      const ws = this.socket(name);
      return {
        name,
        userId: all[name].userId ?? null,
        online: !!ws,
        connectedAt: ws?.deserializeAttachment()?.connectedAt || null,
        lastSeen: all[name].lastSeen || null,
        tools: all[name].tools || [],
      };
    });
  }

  async call(account, name, args) {
    const all = await this.accounts();
    if (!all[account]) return errorResult(`Unknown account "${account}". Known: ${Object.keys(all).join(", ") || "none"}.`);
    const ws = this.socket(account);
    if (!ws) return errorResult(`Account "${account}" is offline: its TgMcp module in Hikka is not connected. Ask the owner to check it (.mcp in Telegram).`);
    if (!all[account].tools.some((t) => t.name === name)) return errorResult(`Tool ${name} is not available on account "${account}".`);
    return this.ask(ws, account, { type: "call", name, arguments: args });
  }

  // Sends one request down the account's socket and waits for the answer with the same id.
  ask(ws, account, message) {
    const id = crypto.randomUUID();
    return new Promise((resolve) => {
      const timer = setTimeout(() => settle(errorResult(`Account "${account}" did not answer in ${Math.round(this.timeoutMs / 1000)} s.`)), this.timeoutMs);
      const settle = (result) => {
        clearTimeout(timer);
        this.pending.delete(id);
        resolve(result);
      };
      this.pending.set(id, { account, settle });
      try {
        ws.send(JSON.stringify({ ...message, id }));
      } catch (err) {
        settle(errorResult(`Could not reach account "${account}": ${err?.message || err}`));
      }
    });
  }

  // A download_file link was opened. The module made the token and checks it; the file is passed on piece by piece,
  // each asked for only when the previous one has been taken, so it is never held here whole.
  async file(account, token) {
    if (!ACCOUNT_RE.test(account) || typeof token !== "string" || !FILE_TOKEN_RE.test(token)) return fileError("This link is wrong or has expired.", 404);
    const ws = this.socket(account);
    if (!ws) return fileError("This link is wrong, or its account is offline.", 404);
    const piece = async (offset) => {
      const got = await this.ask(ws, account, { type: "file", token, offset });
      if (got.isError) throw new Error(got.content[0].text);
      if (got.error) throw new Error(String(got.error));
      return { name: String(got.name || "file"), size: got.size, bytes: fromBase64(got.data) };
    };
    let next;
    try {
      next = await piece(0);
    } catch (err) {
      return fileError(err.message, 404);
    }
    const { name, size } = next;
    let sent = 0;
    const body = new ReadableStream({
      async pull(controller) {
        const { bytes } = next || (await piece(sent));
        next = null;
        sent += bytes.length;
        // An error breaks the connection off, so a short file is never taken for a whole one.
        if (!bytes.length || sent > size) throw new Error(`Bad piece of a file at ${sent} of ${size} bytes`);
        controller.enqueue(bytes);
        if (sent === size) controller.close();
      },
    });
    return new Response(body, { headers: fileHeaders(name) });
  }

  // Passes a module report to the notifier, for the owner: the Telegram account itself (its user id). Returns the
  // notifier's answer (undefined when there is no owner id yet, no notifier, or it failed).
  async report(account, method, args) {
    const ownerId = (await this.accounts())[account]?.userId;
    if (!Number.isSafeInteger(ownerId) || !this.notifier?.[method]) return undefined;
    try {
      return await this.notifier[method](args(ownerId));
    } catch (err) {
      console.error(`[${method}]`, err?.stack || err);
      return undefined;
    }
  }

  // The module asks the owner to approve a tool call: remembered here so the bot's button can be routed back.
  async confirm(ws, account, msg) {
    const id = typeof msg.id === "string" && CONFIRM_ID_RE.test(msg.id) ? msg.id : null;
    if (!id) return;
    const text = typeof msg.text === "string" ? msg.text.slice(0, 3500) : "";
    const now = Date.now();
    const old = await this.ctx.storage.list({ prefix: "confirm:" });
    const stale = [...old].filter(([, v]) => !v || now - v.at > CONFIRM_TTL_MS).map(([k]) => k);
    if (stale.length) await this.ctx.storage.delete(stale);
    await this.ctx.storage.put(`confirm:${id}`, { account, at: now });
    const delivered = (await this.report(account, "onConfirm", (ownerId) => ({ ownerId, account, id, text }))) === true;
    if (!delivered) await this.ctx.storage.delete(`confirm:${id}`);
    try { ws.send(JSON.stringify({ type: "confirm_status", id, delivered })); } catch { /* gone; the module falls back */ }
  }

  // The owner pressed ✅ / ❌ under a request (src/notifier.js): only the account's own owner may answer it.
  async answerConfirm(id, ok, from) {
    if (typeof id !== "string" || !CONFIRM_ID_RE.test(id)) return { ok: false, error: "bad id" };
    const req = await this.ctx.storage.get(`confirm:${id}`);
    if (!req || Date.now() - req.at > CONFIRM_TTL_MS) return { ok: false, error: "expired" };
    const owner = (await this.accounts())[req.account]?.userId;
    if (!Number.isSafeInteger(owner) || owner !== from) return { ok: false, error: "not the owner" };
    const ws = this.socket(req.account);
    if (!ws) return { ok: false, error: "offline" };
    try {
      ws.send(JSON.stringify({ type: "confirm_result", id, ok }));
    } catch {
      return { ok: false, error: "offline" };
    }
    await this.ctx.storage.delete(`confirm:${id}`);
    return { ok: true, account: req.account };
  }

  failPending(account, text) {
    for (const p of [...this.pending.values()]) if (p.account === account) p.settle(errorResult(text));
  }

  async webSocketMessage(ws, data) {
    let msg;
    try {
      msg = JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data));
    } catch {
      return;
    }
    const account = this.accountOf(ws);
    if (!account) return;
    if (msg?.type === "hello") {
      const userId = Number.isSafeInteger(msg.user_id) ? msg.user_id : null;
      const all = await this.touch(account, { userId, tools: cleanTools(msg.tools) });
      // The same Telegram account under a new name (renamed in the module config): forget the old name.
      if (userId !== null) {
        let changed = false;
        for (const [name, info] of Object.entries(all)) {
          if (name !== account && info.userId === userId && !this.socket(name)) {
            delete all[name];
            changed = true;
          }
        }
        if (changed) await this.save(all);
      }
    } else if (msg?.type === "confirm") {
      await this.confirm(ws, account, msg);
    } else if (msg?.type === "audit" && typeof msg.text === "string" && msg.text.trim()) {
      await this.report(account, "onAudit", (ownerId) => ({ ownerId, account, text: msg.text.slice(0, 3500) }));
    } else if (msg?.type === "file_piece" && typeof msg.id === "string") {
      this.pending.get(msg.id)?.settle(msg);
    } else if (msg?.type === "result" && typeof msg.id === "string") {
      this.pending.get(msg.id)?.settle({ content: cleanContent(msg.content), isError: !!msg.isError });
    }
  }

  async webSocketClose(ws, code, reason) {
    const account = this.accountOf(ws);
    if (account) {
      await this.touch(account, {});
      // A socket replaced by a newer one closes too; calls already sent to the new one must keep waiting.
      if (!this.ctx.getWebSockets(account).some((w) => w !== ws)) this.failPending(account, `Account "${account}" disconnected while this call was running.`);
    }
    try { ws.close([1005, 1006, 1015].includes(code) ? 1000 : code, reason); } catch { /* already closed */ }
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws, 1011, "error");
  }
}
