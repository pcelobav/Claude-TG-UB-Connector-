// HTTP routes shared by both ways to run the server (src/worker.js on Cloudflare, src/node.js on your own machine):
//   /mcp                      — the MCP endpoint (Streamable HTTP) for Claude
//   /.well-known/*, /register, /authorize, /token — OAuth 2.1 for claude.ai connectors (src/oauth.js)
//   /file/<account>/<token>   — a file from a chat, by a temporary download_file link
//   /                         — a short "it works" page
// The module's WebSocket (/mcp/ws) and the bot's webhook (/bot/*) are handled by each entry point itself.

import { bearer, handleMcp, timingSafeEqual } from "./mcp.js";
import { handleOAuth, resourceMetadataUrl, validAccessToken } from "./oauth.js";

export const originOf = (request, publicUrl) => (publicUrl ? publicUrl.replace(/\/$/, "") : new URL(request.url).origin);

// The Hikka module authenticates with Authorization: Bearer <RELAY_TOKEN>.
export const relayAuthorized = (request, relayToken) => !!relayToken && timingSafeEqual(bearer(request), relayToken);

// The owner's own calls to admin routes (/bot/setup): Authorization: Bearer <MCP_TOKEN>, or ?token=<MCP_TOKEN>.
export function ownerAuthorized(request, mcpToken) {
  if (!mcpToken) return false;
  const given = bearer(request) || new URL(request.url).searchParams.get("token") || "";
  return timingSafeEqual(given, mcpToken);
}

const CORS_PREFLIGHT = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
  "Access-Control-Allow-Headers": "Authorization, Content-Type, MCP-Protocol-Version, Mcp-Session-Id",
};

// relay: {status(), call(account, name, args), file(account, token)}. Returns a Response, or null when the path is not one of these routes.
export async function handleHttp(request, { mcpToken, relay, publicUrl }) {
  const url = new URL(request.url);
  const origin = originOf(request, publicUrl);

  if (url.pathname === "/mcp") {
    if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS_PREFLIGHT });
    return handleMcp(request, {
      token: mcpToken,
      relay,
      verifyToken: (t) => validAccessToken(mcpToken, t),
      resourceMetadata: resourceMetadataUrl(origin),
    });
  }

  // No other credentials: the random token in the link is the key, and the module checks it.
  const file = /^\/file\/([^/]+)\/([^/]+)$/.exec(url.pathname);
  if (file && request.method === "GET") {
    let account = "";
    try { account = decodeURIComponent(file[1]); } catch { /* not an account name */ }
    return relay.file(account, file[2]);
  }

  const oauth = await handleOAuth(request, { secret: mcpToken, origin });
  if (oauth) return oauth;

  if (url.pathname === "/" && request.method === "GET") {
    const accounts = mcpToken ? (await relay.status()).length : 0;
    const text = mcpToken
      ? `Claude-TG-UB-Connector relay is running.\nMCP endpoint: ${origin}/mcp\nAccounts known: ${accounts}\n`
      : "Claude-TG-UB-Connector relay is running, but MCP_TOKEN is not set: /mcp is off.\n";
    return new Response(text, { headers: { "Content-Type": "text/plain; charset=utf-8" } });
  }
  return null;
}
