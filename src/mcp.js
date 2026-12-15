// MCP server (Streamable HTTP, JSON responses only) at /mcp for Claude Code and other MCP clients.
// The Telegram tools themselves live in the Hikka module (hikka/tgmcp.py): each account's module keeps a WebSocket
// open to the relay (src/relay.js), sends its tool list on connect, and runs the calls addressed to its account.

export const MCP_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const SERVER_INFO = { name: "claude-tg-ub-connector", title: "Telegram (userbot)", version: "1.0.0" };
const INSTRUCTIONS =
  "Tools act on the owner's personal Telegram accounts through their Hikka userbot; there can be several accounts, " +
  "each with its own name. Every tool takes a required \"account\" argument. Never guess it: unless the owner named " +
  "the account for this exact action, ask them which account to use before calling the tool. " +
  "Messages you send go out under the owner's name: send only what the owner asked for. " +
  "Identify chats by the numeric id from list_chats, @username, a t.me link (a message link also points at " +
  "that message), or \"me\" for Saved Messages (Saved Messages can only be sent to, never read). " +
  "For \"what's new\" call get_unread once instead of reading chats one by one; read_messages pages with " +
  "before_id / after_id and takes since / until. get_profile, get_gifts, get_stories and get_shared_media study " +
  "a person; view_media shows photos, stories and avatars as pictures. Nothing here marks messages or stories as read. " +
  "Buttons under messages (bots, rich messages, reply keyboards) appear in read_messages as [1 text] [2 text]: " +
  "press them with press_button, and wait_messages waits for the answer. Channels: comments via read_messages comments_of and send_message comment_to, " +
  "the channel's direct messages via direct: true. If a chat charges Stars per message, ask the owner before paying. " +
  "Some actions need the owner's approval in Telegram: such a tool may answer that it is waiting, with a confirm_id. " +
  "Tell the owner, and once they approved call the same tool again with exactly the same arguments plus that " +
  "confirm_id; never ask for approval of something the owner did not request. " +
  "If a tool says an account is offline, call userbot_status and tell the owner.";

// Answered by the server itself, so the client always sees at least one tool, even before any module connected.
export const STATUS_TOOL = {
  name: "userbot_status",
  description: "Which Telegram accounts are known, which are connected right now, and their tools.",
  inputSchema: { type: "object", properties: {}, additionalProperties: false },
  annotations: { readOnlyHint: true },
};

// One MCP tool per tool name across all accounts, with a required "account" limited to the accounts that have it.
export function mergeTools(accounts) {
  const byName = new Map();
  for (const acc of accounts) {
    for (const tool of acc.tools || []) {
      if (!tool?.name || tool.name === STATUS_TOOL.name) continue;
      const entry = byName.get(tool.name) || { tool, accounts: [] };
      entry.accounts.push(acc.name);
      byName.set(tool.name, entry);
    }
  }
  return [...byName.values()].map(({ tool, accounts: names }) => {
    const schema = tool.inputSchema && typeof tool.inputSchema === "object" ? tool.inputSchema : {};
    const { account: _drop, ...props } = schema.properties || {};
    return {
      ...tool,
      description: `${tool.description || ""} Accounts: ${names.join(", ")}.`.trim(),
      inputSchema: {
        ...schema,
        type: "object",
        properties: {
          account: { type: "string", enum: names, description: "Which Telegram account to use. Ask the owner if they did not say." },
          ...props,
        },
        required: ["account", ...(schema.required || []).filter((r) => r !== "account")],
      },
    };
  });
}

const json = (body, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
const rpcResult = (id, result) => ({ jsonrpc: "2.0", id, result });
const errorResult = (text) => ({ content: [{ type: "text", text }], isError: true });
const rpcError = (id, code, message) => ({ jsonrpc: "2.0", id: id ?? null, error: { code, message } });

export function timingSafeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

export function bearer(request) {
  const m = /^Bearer\s+(.+)$/i.exec(request.headers.get("Authorization") || "");
  return m ? m[1].trim() : "";
}

function formatStatus(accounts) {
  if (!accounts.length) return "No account has connected yet. Load the TgMcp module in Hikka and set server_url and relay_token (.config TgMcp).";
  return accounts.map((a) => {
    const tools = (a.tools || []).map((t) => t.name).join(", ") || "none";
    const state = a.online
      ? `online since ${new Date(a.connectedAt).toISOString()}`
      : `offline, last seen ${a.lastSeen ? new Date(a.lastSeen).toISOString() : "never"} (check .mcp in that account)`;
    return `${a.name}: ${state}. Tools: ${tools}.`;
  }).join("\n");
}

async function dispatch(msg, relay) {
  const { id, method, params } = msg;
  switch (method) {
    case "initialize": {
      const asked = params?.protocolVersion;
      return rpcResult(id, {
        protocolVersion: MCP_VERSIONS.includes(asked) ? asked : MCP_VERSIONS[0],
        capabilities: { tools: { listChanged: false } },
        serverInfo: SERVER_INFO,
        instructions: INSTRUCTIONS,
      });
    }
    case "ping":
      return rpcResult(id, {});
    case "tools/list": {
      return rpcResult(id, { tools: [STATUS_TOOL, ...mergeTools(await relay.status())] });
    }
    case "tools/call": {
      const name = params?.name;
      if (typeof name !== "string" || !name) return rpcError(id, -32602, "params.name is required");
      const { account, ...args } = params.arguments && typeof params.arguments === "object" ? params.arguments : {};
      if (name === STATUS_TOOL.name) {
        return rpcResult(id, { content: [{ type: "text", text: formatStatus(await relay.status()) }], isError: false });
      }
      if (typeof account !== "string" || !account.trim()) {
        const names = (await relay.status()).map((a) => a.name).join(", ") || "none connected yet";
        return rpcResult(id, errorResult(`"account" is required: ask the owner which account to use (${names}).`));
      }
      return rpcResult(id, await relay.call(account.trim(), name, args));
    }
    default:
      return rpcError(id, -32601, `Method not found: ${method}`);
  }
}

// relay: { status(): [{name, online, connectedAt, lastSeen, tools}], call(account, name, args): {content, isError} }
// Accepted credentials: MCP_TOKEN itself, or an OAuth access token when verifyToken says so (src/oauth.js).
// resourceMetadata is the protected resource metadata URL a 401 points OAuth clients to.
export async function handleMcp(request, { token, relay, verifyToken, resourceMetadata }) {
  if (!token || !relay) return json(rpcError(null, -32000, "MCP is not configured: set the MCP_TOKEN secret"), 503);
  const given = bearer(request);
  if (!given || !(timingSafeEqual(given, token) || (verifyToken && (await verifyToken(given))))) {
    const challenge = resourceMetadata ? `Bearer resource_metadata="${resourceMetadata}"` : "Bearer";
    return new Response("unauthorized", { status: 401, headers: { "WWW-Authenticate": challenge, "Access-Control-Allow-Origin": "*", "Access-Control-Expose-Headers": "WWW-Authenticate" } });
  }
  // No server-initiated stream and no sessions: GET (SSE) and DELETE are not offered.
  if (request.method !== "POST") return new Response("Method Not Allowed", { status: 405, headers: { Allow: "POST" } });

  let body;
  try {
    body = await request.json();
  } catch {
    return json(rpcError(null, -32700, "Parse error"), 400);
  }
  const batch = Array.isArray(body);
  const messages = batch ? body : [body];
  const replies = [];
  for (const msg of messages) {
    if (!msg || typeof msg !== "object" || msg.jsonrpc !== "2.0") {
      replies.push(rpcError(msg?.id, -32600, "Invalid Request"));
      continue;
    }
    if (msg.id === undefined || msg.id === null) continue; // notification or a response to us: nothing to answer
    try {
      replies.push(await dispatch(msg, relay));
    } catch (err) {
      replies.push(rpcError(msg.id, -32603, `Internal error: ${err?.message || err}`));
    }
  }
  if (!replies.length) return new Response(null, { status: 202 });
  return json(batch ? replies : replies[0]);
}
