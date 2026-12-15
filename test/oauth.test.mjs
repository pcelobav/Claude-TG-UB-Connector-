import test from "node:test";
import assert from "node:assert/strict";
import { handleOAuth, validAccessToken, verify, resourceMetadataUrl } from "../src/oauth.js";
import { handleMcp } from "../src/mcp.js";

const SECRET = "owner-secret-token";
const ORIGIN = "https://w.test";
const REDIRECT = "https://claude.ai/api/mcp/auth_callback";
const oauth = (req) => handleOAuth(req, { secret: SECRET, origin: ORIGIN });
const b64url = (buf) => Buffer.from(buf).toString("base64url");
const VERIFIER = "v".repeat(50);
const CHALLENGE = b64url(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(VERIFIER)));

async function registerClient(uris = [REDIRECT]) {
  const res = await oauth(new Request(`${ORIGIN}/register`, { method: "POST", body: JSON.stringify({ client_name: "Claude", redirect_uris: uris }) }));
  return { res, body: await res.json() };
}
const authParams = (clientId, extra = {}) => new URLSearchParams({
  response_type: "code", client_id: clientId, redirect_uri: REDIRECT, code_challenge: CHALLENGE,
  code_challenge_method: "S256", state: "st", resource: `${ORIGIN}/mcp`, ...extra,
});
const approve = (clientId, ownerToken, extra = {}) => {
  const form = authParams(clientId, extra);
  form.set("owner_token", ownerToken);
  form.set("decision", "allow");
  return oauth(new Request(`${ORIGIN}/authorize`, { method: "POST", body: form }));
};
const tokenReq = (fields) => oauth(new Request(`${ORIGIN}/token`, { method: "POST", body: new URLSearchParams(fields) }));

test("oauth: metadata points clients at the endpoints", async () => {
  const pr = await (await oauth(new Request(`${ORIGIN}/.well-known/oauth-protected-resource/mcp`))).json();
  assert.equal(pr.resource, `${ORIGIN}/mcp`);
  assert.deepEqual(pr.authorization_servers, [ORIGIN]);
  const as = await (await oauth(new Request(`${ORIGIN}/.well-known/oauth-authorization-server`))).json();
  assert.equal(as.token_endpoint, `${ORIGIN}/token`);
  assert.deepEqual(as.code_challenge_methods_supported, ["S256"]);
  assert.equal(await oauth(new Request(`${ORIGIN}/other`)), null);
});

test("oauth: registration only takes https or loopback redirects", async () => {
  const ok = await registerClient();
  assert.equal(ok.res.status, 201);
  assert.ok(await verify(SECRET, ok.body.client_id, "client"));
  assert.equal((await registerClient(["http://evil.test/cb"])).res.status, 400);
  assert.equal((await registerClient(["javascript:alert(1)"])).res.status, 400);
  assert.equal((await registerClient(["http://localhost:3000/cb"])).res.status, 201);
});

test("oauth: full flow — approve with MCP_TOKEN, exchange code with PKCE, use and refresh the token", async () => {
  const { body: client } = await registerClient();
  const pageRes = await oauth(new Request(`${ORIGIN}/authorize?${authParams(client.client_id)}`));
  assert.equal(pageRes.status, 200);
  assert.match(await pageRes.text(), /claude\.ai/);

  assert.equal((await approve(client.client_id, "wrong")).status, 401);
  const redirect = await approve(client.client_id, SECRET);
  assert.equal(redirect.status, 302);
  const loc = new URL(redirect.headers.get("Location"));
  assert.equal(loc.origin + loc.pathname, REDIRECT);
  assert.equal(loc.searchParams.get("state"), "st");
  const code = loc.searchParams.get("code");

  const base = { grant_type: "authorization_code", code, redirect_uri: REDIRECT, client_id: client.client_id };
  assert.equal((await tokenReq({ ...base, code_verifier: "x".repeat(50) })).status, 400);
  assert.equal((await tokenReq({ ...base, code_verifier: VERIFIER, redirect_uri: "https://claude.ai/other" })).status, 400);
  const tokRes = await tokenReq({ ...base, code_verifier: VERIFIER });
  assert.equal(tokRes.status, 200);
  const tok = await tokRes.json();
  assert.equal(tok.token_type, "Bearer");
  assert.ok(await validAccessToken(SECRET, tok.access_token));
  assert.equal(await validAccessToken(SECRET, tok.refresh_token), false);
  assert.equal(await validAccessToken("rotated", tok.access_token), false);

  const relay = { async status() { return []; }, async call() { return {}; } };
  const mcpReq = (t) => new Request(`${ORIGIN}/mcp`, { method: "POST", headers: { Authorization: `Bearer ${t}` }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }) });
  const opts = { token: SECRET, relay, verifyToken: (t) => validAccessToken(SECRET, t), resourceMetadata: resourceMetadataUrl(ORIGIN) };
  assert.equal((await handleMcp(mcpReq(tok.access_token), opts)).status, 200);
  assert.equal((await handleMcp(mcpReq(SECRET), opts)).status, 200);
  const denied = await handleMcp(mcpReq("nope"), opts);
  assert.equal(denied.status, 401);
  assert.match(denied.headers.get("WWW-Authenticate"), /resource_metadata="https:\/\/w\.test\/\.well-known\/oauth-protected-resource\/mcp"/);

  const refreshed = await (await tokenReq({ grant_type: "refresh_token", refresh_token: tok.refresh_token, client_id: client.client_id })).json();
  assert.ok(await validAccessToken(SECRET, refreshed.access_token));
  assert.equal((await tokenReq({ grant_type: "refresh_token", refresh_token: tok.access_token })).status, 400);
});

test("oauth: bad requests are shown, not redirected, until the client and redirect are known", async () => {
  const { body: client } = await registerClient();
  assert.equal((await oauth(new Request(`${ORIGIN}/authorize?${authParams("forged")}`))).status, 400);
  assert.equal((await oauth(new Request(`${ORIGIN}/authorize?${authParams(client.client_id, { redirect_uri: "https://evil.test/cb" })}`))).status, 400);
  const noPkce = await oauth(new Request(`${ORIGIN}/authorize?${authParams(client.client_id, { code_challenge_method: "plain" })}`));
  assert.equal(noPkce.status, 302);
  assert.equal(new URL(noPkce.headers.get("Location")).searchParams.get("error"), "invalid_request");
  const form = authParams(client.client_id);
  form.set("decision", "deny");
  const deny = await oauth(new Request(`${ORIGIN}/authorize`, { method: "POST", body: form }));
  assert.equal(new URL(deny.headers.get("Location")).searchParams.get("error"), "access_denied");
});

test("oauth: codes expire", async () => {
  const { body: client } = await registerClient();
  const code = new URL((await approve(client.client_id, SECRET)).headers.get("Location")).searchParams.get("code");
  assert.ok(await verify(SECRET, code, "code"));
  assert.equal(await verify(SECRET, code, "code", Date.now() + 6 * 60 * 1000), null);
});
