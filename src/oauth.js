// OAuth 2.1 for /mcp, as MCP clients such as claude.ai connectors expect it (MCP authorization spec):
// protected resource metadata, authorization server metadata, dynamic client registration, authorization code + PKCE (S256),
// refresh tokens. The owner approves a client once by typing MCP_TOKEN on the /authorize page.
//
// Everything is stateless: client ids, codes and tokens are HMAC-signed JSON, with the key derived from MCP_TOKEN.
// Rotating MCP_TOKEN therefore revokes every client and token at once.

import { timingSafeEqual } from "./mcp.js";

const CODE_TTL = 5 * 60;
const ACCESS_TTL = 60 * 60;
const REFRESH_TTL = 90 * 24 * 60 * 60;
const MAX_FIELD = 2048;

const enc = new TextEncoder();
const dec = new TextDecoder();

function b64url(bytes) {
  let s = "";
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function unb64url(str) {
  const s = atob(str.replace(/-/g, "+").replace(/_/g, "/"));
  return Uint8Array.from(s, (c) => c.charCodeAt(0));
}

async function hmacKey(secret) {
  const base = await crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const derived = new Uint8Array(await crypto.subtle.sign("HMAC", base, enc.encode("tgmcp-oauth-v1")));
  return crypto.subtle.importKey("raw", derived, { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
}

async function sign(secret, payload) {
  const body = b64url(enc.encode(JSON.stringify(payload)));
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", await hmacKey(secret), enc.encode(body)));
  return `${body}.${b64url(sig)}`;
}

// The payload when the signature is good, the type matches and it has not expired; null otherwise.
export async function verify(secret, token, type, now = Date.now()) {
  if (!secret || typeof token !== "string" || token.length > 8192) return null;
  const parts = token.split(".");
  if (parts.length !== 2) return null;
  try {
    const ok = await crypto.subtle.verify("HMAC", await hmacKey(secret), unb64url(parts[1]), enc.encode(parts[0]));
    if (!ok) return null;
    const payload = JSON.parse(dec.decode(unb64url(parts[0])));
    if (payload?.t !== type) return null;
    if (payload.exp !== undefined && !(now / 1000 < payload.exp)) return null;
    return payload;
  } catch {
    return null;
  }
}

async function sha256b64url(text) {
  return b64url(new Uint8Array(await crypto.subtle.digest("SHA-256", enc.encode(text))));
}

// Only https redirects, or http on loopback for local clients; no fragments.
function validRedirect(uri) {
  if (typeof uri !== "string" || !uri || uri.length > MAX_FIELD) return false;
  try {
    const u = new URL(uri);
    if (u.hash) return false;
    if (u.protocol === "https:") return true;
    return u.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(u.hostname);
  } catch {
    return false;
  }
}

const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Authorization, Content-Type, MCP-Protocol-Version",
};
const json = (body, status = 200, extra = {}) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...CORS, ...extra } });
const oauthError = (error, description, status = 400) => json({ error, error_description: description }, status);

export const resourceUrl = (origin) => `${origin}/mcp`;
export const resourceMetadataUrl = (origin) => `${origin}/.well-known/oauth-protected-resource/mcp`;

function protectedResource(origin) {
  return { resource: resourceUrl(origin), authorization_servers: [origin], bearer_methods_supported: ["header"], resource_name: "Telegram (userbot)" };
}

function authServer(origin) {
  return {
    issuer: origin,
    authorization_endpoint: `${origin}/authorize`,
    token_endpoint: `${origin}/token`,
    registration_endpoint: `${origin}/register`,
    response_types_supported: ["code"],
    grant_types_supported: ["authorization_code", "refresh_token"],
    code_challenge_methods_supported: ["S256"],
    token_endpoint_auth_methods_supported: ["none"],
    scopes_supported: ["mcp"],
  };
}

// The resource a token is for must be this server's /mcp (RFC 8707); clients that send none get it by default.
function resourceOk(resource, origin) {
  if (resource === undefined || resource === null || resource === "") return true;
  return resource.replace(/\/$/, "") === resourceUrl(origin) || resource.replace(/\/$/, "") === origin;
}

async function register(request, secret) {
  let body;
  try {
    body = await request.json();
  } catch {
    return oauthError("invalid_client_metadata", "Body must be JSON");
  }
  const uris = body?.redirect_uris;
  if (!Array.isArray(uris) || !uris.length || uris.length > 10 || !uris.every(validRedirect)) {
    return oauthError("invalid_redirect_uri", "redirect_uris must be https (or http on localhost) URLs");
  }
  const name = typeof body.client_name === "string" ? body.client_name.slice(0, 100) : "";
  const clientId = await sign(secret, { t: "client", ru: uris, n: name, iat: Math.floor(Date.now() / 1000) });
  return json({
    client_id: clientId,
    client_id_issued_at: Math.floor(Date.now() / 1000),
    client_name: name || undefined,
    redirect_uris: uris,
    token_endpoint_auth_method: "none",
    grant_types: ["authorization_code", "refresh_token"],
    response_types: ["code"],
  }, 201);
}

const escapeHtml = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

// The consent page speaks the browser's language: Russian for ru, English otherwise.
const TEXT = {
  en: {
    title: "Telegram access", error: "Error", empty: "Empty request.", long: "The request is too long.",
    client: "Unknown client. Connect the connector again.", redirect: "The return address does not match the registered one.",
    head: "Access to your Telegram", someClient: "MCP client",
    asks: (n) => `<b>${n}</b> asks for access to the Telegram tools: reading chats and, where the module allows it, acting on your behalf.`,
    to: (o) => `The answer goes to <code>${o}</code>. If you don't know this address, deny.`,
    wrong: "Wrong token.", deny: "Deny", allow: "Allow",
  },
  ru: {
    title: "Доступ к Telegram", error: "Ошибка", empty: "Пустой запрос.", long: "Слишком длинный запрос.",
    client: "Неизвестный клиент. Подключите коннектор заново.", redirect: "Адрес возврата не совпадает с зарегистрированным.",
    head: "Доступ к вашему Telegram", someClient: "MCP-клиент",
    asks: (n) => `<b>${n}</b> просит доступ к инструментам Telegram: чтение чатов и, где это разрешено в модуле, действия от вашего имени.`,
    to: (o) => `Ответ уйдёт на <code>${o}</code>. Если этот адрес вам незнаком, откажите.`,
    wrong: "Неверный токен.", deny: "Отказать", allow: "Разрешить",
  },
};
export const langOf = (request) => (/^ru\b/i.test(request.headers.get("Accept-Language") || "") ? "ru" : "en");

function page(body, status = 200, lang = "en") {
  const html = `<!doctype html><html lang="${lang}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${TEXT[lang].title}</title><style>
:root{color-scheme:light dark;--bg:#f6f6f4;--card:#fff;--fg:#1d1d1b;--muted:#6b6b66;--line:#dcdcd6;--accent:#2b6cb0;--err:#b42318}
@media (prefers-color-scheme:dark){:root{--bg:#161615;--card:#20201e;--fg:#ececea;--muted:#a0a09a;--line:#3a3a36;--accent:#6ea8e8;--err:#f0857a}}
body{margin:0;background:var(--bg);color:var(--fg);font:16px/1.5 system-ui,sans-serif;display:flex;justify-content:center;padding:40px 16px}
main{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:24px;max-width:440px;width:100%;box-sizing:border-box}
h1{font-size:20px;margin:0 0 12px}p{margin:0 0 12px}.muted{color:var(--muted);font-size:14px}.err{color:var(--err)}
code{word-break:break-all}input[type=password]{width:100%;box-sizing:border-box;padding:10px;font:inherit;border:1px solid var(--line);border-radius:8px;background:transparent;color:inherit;margin:4px 0 16px}
.row{display:flex;gap:8px}button{flex:1;padding:10px;font:inherit;border-radius:8px;border:1px solid var(--line);background:transparent;color:inherit;cursor:pointer}
button.primary{background:var(--accent);border-color:var(--accent);color:#fff}
</style></head><body><main>${body}</main></body></html>`;
  return new Response(html, {
    status,
    headers: {
      "Content-Type": "text/html; charset=utf-8",
      "Cache-Control": "no-store",
      "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https: http://localhost:* http://127.0.0.1:*; frame-ancestors 'none'",
      "X-Frame-Options": "DENY",
      "Referrer-Policy": "no-referrer",
    },
  });
}

const AUTH_FIELDS = ["response_type", "client_id", "redirect_uri", "code_challenge", "code_challenge_method", "state", "resource", "scope"];

function redirectWith(redirectUri, params) {
  const u = new URL(redirectUri);
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== "") u.searchParams.set(k, v);
  return new Response(null, { status: 302, headers: { Location: u.toString(), "Cache-Control": "no-store" } });
}

async function authorize(request, secret, origin) {
  const lang = langOf(request), T = TEXT[lang];
  const fail = (text) => page(`<h1>${T.error}</h1><p>${text}</p>`, 400, lang);
  let params;
  if (request.method === "POST") {
    const form = await request.formData().catch(() => null);
    if (!form) return fail(T.empty);
    params = Object.fromEntries(AUTH_FIELDS.concat(["owner_token", "decision"]).map((k) => [k, String(form.get(k) ?? "")]));
  } else {
    const q = new URL(request.url).searchParams;
    params = Object.fromEntries(AUTH_FIELDS.map((k) => [k, q.get(k) ?? ""]));
  }
  if (AUTH_FIELDS.some((k) => params[k].length > MAX_FIELD)) return fail(T.long);

  // An unknown client or a redirect it did not register is shown here, never redirected to.
  const client = await verify(secret, params.client_id, "client");
  if (!client) return fail(T.client);
  if (!client.ru.includes(params.redirect_uri)) return fail(T.redirect);

  const back = (error, description) => redirectWith(params.redirect_uri, { error, error_description: description, state: params.state });
  if (params.response_type !== "code") return back("unsupported_response_type", "Only response_type=code");
  if (params.code_challenge_method !== "S256" || !/^[A-Za-z0-9_-]{43,128}$/.test(params.code_challenge)) {
    return back("invalid_request", "PKCE with code_challenge_method=S256 is required");
  }
  if (!resourceOk(params.resource, origin)) return back("invalid_target", "Unknown resource");

  if (request.method === "POST" && params.decision === "deny") return back("access_denied", "The owner declined");

  let wrong = false;
  if (request.method === "POST") {
    if (timingSafeEqual(params.owner_token, secret)) {
      const code = await sign(secret, {
        t: "code",
        c: await sha256b64url(params.client_id),
        ru: params.redirect_uri,
        cc: params.code_challenge,
        sc: params.scope || "mcp",
        exp: Math.floor(Date.now() / 1000) + CODE_TTL,
      });
      return redirectWith(params.redirect_uri, { code, state: params.state, iss: origin });
    }
    wrong = true;
  }

  const target = new URL(params.redirect_uri);
  const hidden = AUTH_FIELDS.map((k) => `<input type="hidden" name="${k}" value="${escapeHtml(params[k])}">`).join("");
  const body = `<h1>${T.head}</h1>
<p>${T.asks(escapeHtml(client.n || T.someClient))}</p>
<p class="muted">${T.to(escapeHtml(target.origin))}</p>
<form method="post" action="/authorize">${hidden}
<label for="t">MCP_TOKEN</label>
<input id="t" type="password" name="owner_token" autocomplete="current-password" autofocus>
${wrong ? `<p class="err">${T.wrong}</p>` : ""}
<div class="row"><button type="submit" name="decision" value="deny">${T.deny}</button><button class="primary" type="submit" name="decision" value="allow">${T.allow}</button></div>
</form>`;
  return page(body, wrong ? 401 : 200, lang);
}

async function issueTokens(secret, clientHash, scope) {
  const now = Math.floor(Date.now() / 1000);
  return json({
    access_token: await sign(secret, { t: "access", c: clientHash, sc: scope, exp: now + ACCESS_TTL }),
    token_type: "Bearer",
    expires_in: ACCESS_TTL,
    refresh_token: await sign(secret, { t: "refresh", c: clientHash, sc: scope, exp: now + REFRESH_TTL }),
    scope,
  });
}

async function token(request, secret, origin) {
  const form = await request.formData().catch(() => null);
  if (!form) return oauthError("invalid_request", "Expected application/x-www-form-urlencoded");
  const get = (k) => String(form.get(k) ?? "");
  const grant = get("grant_type");
  if (!resourceOk(get("resource"), origin)) return oauthError("invalid_target", "Unknown resource");

  if (grant === "authorization_code") {
    const code = await verify(secret, get("code"), "code");
    if (!code) return oauthError("invalid_grant", "Code is invalid or expired");
    if (code.ru !== get("redirect_uri")) return oauthError("invalid_grant", "redirect_uri does not match");
    if (code.c !== (await sha256b64url(get("client_id")))) return oauthError("invalid_grant", "client_id does not match");
    const verifier = get("code_verifier");
    if (!/^[A-Za-z0-9._~-]{43,128}$/.test(verifier) || (await sha256b64url(verifier)) !== code.cc) {
      return oauthError("invalid_grant", "PKCE verification failed");
    }
    return issueTokens(secret, code.c, code.sc);
  }

  if (grant === "refresh_token") {
    const refresh = await verify(secret, get("refresh_token"), "refresh");
    if (!refresh) return oauthError("invalid_grant", "Refresh token is invalid or expired");
    if (get("client_id") && refresh.c !== (await sha256b64url(get("client_id")))) return oauthError("invalid_grant", "client_id does not match");
    return issueTokens(secret, refresh.c, refresh.sc);
  }

  return oauthError("unsupported_grant_type", "Use authorization_code or refresh_token");
}

// Whether an /mcp request carries an access token issued here.
export async function validAccessToken(secret, accessToken) {
  return Boolean(await verify(secret, accessToken, "access"));
}

// The OAuth routes; null when the path is not one of them.
export async function handleOAuth(request, { secret, origin }) {
  const { pathname } = new URL(request.url);
  const routes = ["/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-authorization-server", "/register", "/authorize", "/token"];
  if (!routes.includes(pathname)) return null;
  if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
  if (!secret) return oauthError("temporarily_unavailable", "MCP is not configured: set the MCP_TOKEN secret", 503);

  if (pathname.startsWith("/.well-known/oauth-protected-resource") && request.method === "GET") return json(protectedResource(origin));
  if (pathname === "/.well-known/oauth-authorization-server" && request.method === "GET") return json(authServer(origin));
  if (pathname === "/register" && request.method === "POST") return register(request, secret);
  if (pathname === "/authorize" && (request.method === "GET" || request.method === "POST")) return authorize(request, secret, origin);
  if (pathname === "/token" && request.method === "POST") return token(request, secret, origin);
  return new Response("Method Not Allowed", { status: 405, headers: CORS });
}
