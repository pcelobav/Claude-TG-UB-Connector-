#!/usr/bin/env node
// Self-hosted entry point: the same relay as on Cloudflare, as one Node.js process (a VPS, a home server, a PC).
//
//   npm install --omit=dev && npm start      (or: docker compose up -d)
//
// Settings come from the environment or a .env file next to package.json (see .env.example):
//   MCP_TOKEN, RELAY_TOKEN       required: what Claude and the Hikka module present
//   PORT (8787), HOST (0.0.0.0)  where to listen
//   PUBLIC_URL                   the public https address, when behind a reverse proxy or a tunnel
//   DATA_DIR (./data)            where the relay keeps its small state (known accounts, open approvals)
//   BOT_TOKEN, BOT_LANG          optional approval / audit bot; it uses long polling, so no webhook is needed

import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";
import { ACCOUNT_RE, TgRelay } from "./relay.js";
import { botApi, createNotifier } from "./notifier.js";
import { handleHttp, relayAuthorized } from "./app.js";
import { FileStorage } from "./storage.js";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// KEY=value lines; values already in the environment win. Quotes around a value are dropped.
export function loadDotEnv(file, env = process.env) {
  if (!fs.existsSync(file)) return;
  for (const line of fs.readFileSync(file, "utf8").split(/\r?\n/)) {
    const m = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/.exec(line);
    if (!m || line.trim().startsWith("#")) continue;
    const value = m[2].replace(/^(['"])(.*)\1$/, "$2");
    if (env[m[1]] === undefined) env[m[1]] = value;
  }
}

// The Durable Object's ctx, for a plain process: sockets in a Set, state in a JSON file.
export function nodeContext(storage) {
  const sockets = new Set();
  return {
    sockets,
    storage,
    getWebSockets: (tag) => [...sockets].filter((s) => !tag || s.tag === tag),
    acceptWebSocket(ws, tags) {
      ws.tag = tags?.[0];
      sockets.add(ws);
    },
  };
}

// A `ws` socket dressed as a Workers WebSocket for the relay.
function wrap(raw) {
  let attachment = null;
  return {
    raw,
    send: (s) => raw.send(s),
    close: (code, reason) => raw.close(code, reason),
    serializeAttachment: (v) => { attachment = v; },
    deserializeAttachment: () => attachment,
  };
}

async function toRequest(req, publicUrl) {
  const proto = String(req.headers["x-forwarded-proto"] || (req.socket.encrypted ? "https" : "http")).split(",")[0].trim();
  const base = publicUrl ? publicUrl.replace(/\/$/, "") : `${proto}://${req.headers.host || "localhost"}`;
  const chunks = [];
  if (req.method !== "GET" && req.method !== "HEAD") for await (const c of req) chunks.push(c);
  const headers = new Headers();
  for (const [k, v] of Object.entries(req.headers)) if (v !== undefined) headers.set(k, Array.isArray(v) ? v.join(", ") : v);
  return new Request(base + req.url, { method: req.method, headers, body: chunks.length ? Buffer.concat(chunks) : undefined });
}

async function send(res, response) {
  const headers = {};
  response.headers.forEach((v, k) => { headers[k] = v; });
  res.writeHead(response.status, headers);
  if (response.body) await pipeline(Readable.fromWeb(response.body), res);
  else res.end();
}

// Long polling for the approval bot: no public address needed for it.
async function pollBot(tg, notifier, log, stop) {
  try { await tg("deleteWebhook", { drop_pending_updates: false }); } catch (err) { log.warn(`[bot] ${err.message}`); }
  let offset = 0;
  while (!stop.stopped) {
    try {
      const updates = await tg("getUpdates", { offset, timeout: 50, allowed_updates: ["message", "callback_query"] });
      for (const u of updates) {
        offset = u.update_id + 1;
        await notifier.handleUpdate(u).catch((err) => log.error("[bot]", err?.stack || err));
      }
    } catch (err) {
      log.warn(`[bot] ${err.message}`);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

export function startServer(env = process.env, { log = console } = {}) {
  if (!env.MCP_TOKEN || !env.RELAY_TOKEN) throw new Error("Set MCP_TOKEN and RELAY_TOKEN (see .env.example).");
  const dataDir = path.resolve(ROOT, env.DATA_DIR || "data");
  const ctx = nodeContext(new FileStorage(path.join(dataDir, "relay.json")));
  const relay = new TgRelay(ctx);
  const api = { status: () => relay.status(), call: (a, n, args) => relay.call(a, n, args), file: (a, t) => relay.file(a, t) };
  const stop = { stopped: false };

  if (env.BOT_TOKEN) {
    const tg = botApi(env.BOT_TOKEN);
    relay.notifier = createNotifier({ tg, relay: { confirm: (id, ok, from) => relay.answerConfirm(id, ok, from) }, lang: env.BOT_LANG, log });
    pollBot(tg, relay.notifier, log, stop);
  }

  const server = http.createServer(async (req, res) => {
    try {
      const request = await toRequest(req, env.PUBLIC_URL);
      const response = await handleHttp(request, { mcpToken: env.MCP_TOKEN, relay: api, publicUrl: env.PUBLIC_URL });
      await send(res, response || new Response("Not found", { status: 404 }));
    } catch (err) {
      if (err?.code === "ERR_STREAM_PREMATURE_CLOSE") return; // the client went away
      log.error("[http]", err?.stack || err);
      if (res.headersSent) return res.destroy();
      res.writeHead(500);
      res.end("internal error");
    }
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: 32 * 2 ** 20 });
  server.on("upgrade", (req, socket, head) => {
    const url = new URL(req.url, "http://local");
    const account = (url.searchParams.get("account") || "").trim();
    const reject = (code, text) => { socket.end(`HTTP/1.1 ${code} ${text}\r\nConnection: close\r\n\r\n`); };
    if (url.pathname !== "/mcp/ws") return reject(404, "Not Found");
    if (!relayAuthorized(new Request("http://local", { headers: { Authorization: req.headers.authorization || "" } }), env.RELAY_TOKEN)) return reject(403, "Forbidden");
    if (!ACCOUNT_RE.test(account)) return reject(400, "Bad Request");
    wss.handleUpgrade(req, socket, head, (raw) => {
      const ws = wrap(raw);
      // Messages of one socket are handled in order, after it is registered.
      let queue = relay.attach(ws, account).catch((err) => log.error("[ws]", err?.stack || err));
      raw.on("message", (data, isBinary) => {
        queue = queue.then(() => relay.webSocketMessage(ws, isBinary ? data : data.toString())).catch((err) => log.error("[ws]", err?.stack || err));
      });
      raw.on("close", (code, reason) => {
        ctx.sockets.delete(ws);
        queue = queue.then(() => relay.webSocketClose(ws, code, reason.toString())).catch(() => {});
      });
      raw.on("error", () => {});
      log.log(`[ws] account "${account}" connected`);
    });
  });

  const port = Number(env.PORT || 8787), host = env.HOST || "0.0.0.0";
  server.listen(port, host, () => log.log(`Claude-TG-UB-Connector relay on http://${host}:${port} (MCP: /mcp, module: /mcp/ws)`));
  return {
    server,
    relay,
    close() {
      stop.stopped = true;
      for (const s of ctx.sockets) s.raw.terminate();
      wss.close();
      return new Promise((r) => server.close(r));
    },
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  loadDotEnv(path.join(ROOT, ".env"));
  const app = startServer();
  for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => app.close().then(() => process.exit(0)));
}
