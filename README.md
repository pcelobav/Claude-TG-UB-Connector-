# Claude ↔ Telegram userbot connector

**English** · [Русский](README.ru.md)

Give Claude your real Telegram account: chats, channels, groups, media, buttons, stories, folders, the profile.
It works through the **Hikka userbot you already run**: in Claude Code, in claude.ai (web, desktop, mobile) as a
custom connector, and with any other MCP client.

```
Claude ──HTTPS /mcp──▶ relay server ◀──WebSocket── TgMcp module in Hikka (account "personal")
 (Code, claude.ai)     (Cloudflare Worker      ◀──WebSocket── TgMcp module in Hikka (account "work")
                        or your own server)
```

## How it is different

Most Telegram MCP servers are either **bots** or **standalone user clients**:

- **Bot API servers** act as a bot. A bot can't read your chats, can't write as you and doesn't see your channels,
  folders or history.
- **Standalone clients** (Telethon / Pyrogram / TDLib) need their own API id / hash and a separate login. Then a
  session string — the key to your whole account — sits in yet another config on the machine that runs the server.
  Most of them run locally over stdio, so the phone or the claude.ai website can't use them.

This connector is neither: **it works inside your userbot.**

- **No new login, no new copy of the session.** The TgMcp module uses the Telethon client Hikka has already
  logged in. The relay server never gets any Telegram credentials: it only passes tool calls along.
- **No open port on the userbot host.** The module connects *out* to the relay over a WebSocket. Hikka can sit
  behind NAT, on a home PC or on a phone.
- **Works wherever Claude does.** The relay is a public HTTPS MCP endpoint with OAuth 2.1, so you can add it as a
  claude.ai connector (web, desktop, mobile) or use it from Claude Code.
- **Several accounts at once.** Install the module in each Hikka account. Claude gets one set of tools and has to
  name the account in every call.
- **Everything the account can do**, because it is a full user account and not a bot: about 70 tools (see below).
- **You control it from Telegram itself:**
  - each group of risky actions has its own switch in `.config`;
  - chosen kinds of actions need your ✅ first;
  - every action goes to a log group that is archived and that the agent can't see;
  - you can also hide chats, allow sending only to some chats and cap the send rate.

## What Claude can do

Each group is turned on separately in the module's config (`.config TgMcp`). By default it is read-only.

| Group | Switch | Tools |
| --- | --- | --- |
| Read | always | `get_me`, `get_unread` (everything new in one call), `list_chats`, `read_messages` (by date, around a message, forum topics, channel comments, channel direct messages), `search_messages`, `search_global`, `get_chat`, `get_profile` (bio, NFT usernames, emoji-status gift, birthday, business info, avatar as a picture), `get_gifts`, `get_stories`, `get_shared_media`, `view_media` (photos, video previews, stories, avatars — Claude sees them), `transcribe_voice`, `read_file`, `message_details`, `wait_messages`, `inline_query`, `list_folders`, `list_members`, `list_contacts`, `list_topics`, `list_scheduled`, `find_stickers`, `translate`, `get_stats`, `admin_log`, `get_privacy`, `list_blocked`, `stars_status`, `gift_catalog` |
| Send | `allow_send` | `send_message` (replies, channel posts, comments under a post, channel direct messages, silent, scheduled), `send_file` (photos, video, voice, round video, documents, albums — from a URL, a Telegram message or content Claude makes), `forward_messages`, `edit_message`, `delete_messages`, `send_reaction`, `pin_message`, `press_button` (bot buttons, rich-message buttons, reply keyboards), `send_inline_result`, `send_poll`, `vote_poll`, `send_extra` (dice, location, venue, contact), `send_sticker`, `post_story`, `delete_stories`, `story_action`, `manage_scheduled`, `save_draft`, `mark_read` |
| Manage chats | `allow_manage` | `create_chat` (groups, forums, channels), `edit_chat`, `manage_members` (add, kick, ban, promote), `invite_link`, `join_chat`, `leave_chat`, `edit_folder`, `chat_settings` (mute, archive, pin, auto-delete, report spam), `delete_chat`, `manage_topic` |
| Account | `allow_account` | `update_profile` (name, bio, username, photo, birthday, personal channel, emoji status incl. NFT, online), `set_privacy`, `manage_contacts` (add, delete, block, close friends) |
| Sessions | `allow_security` | `list_sessions`, `terminate_session` (never the userbot's own) |
| Stars | `allow_payments` | `send_gift`, `manage_gift` (show, hide, convert, upgrade, transfer), paid reactions and paid messages |
| Downloads | `allow_download` | `download_file`: a temporary link to a file of any type and size, streamed through your server |

The server adds one more tool, `userbot_status`, which shows the connected accounts.

Wherever a tool takes a chat, a link works too: `t.me/name`, `t.me/name/123` (that message), `t.me/c/…`, topic links,
invite links. Buttons under messages show up in `read_messages` as `[1 Yes] [2 No]` and are pressed by number.

**What it never does:**
- delete the account;
- change the 2FA password, phone number or login email;
- make calls or open secret chats;
- open mini apps;
- press buttons that share your phone, location or payment details.

## Safety

| Setting | What it does | Default |
| --- | --- | --- |
| `allow_send` / `allow_manage` / `allow_account` / `allow_security` / `allow_payments` | Turn each group of tools on | off |
| `confirm` | Which kinds of actions need your approval: `send`, `delete`, `manage`, `account`, `privacy`, `contacts`, `security`, `payments` | `account`, `privacy`, `security`, `payments` |
| `confirm_wait` | Seconds a call waits for your answer (5–55) | 45 |
| `audit_log` | Log every action the agent takes | on |
| `log_to` | Where the log goes: `group`, `bot` (the server's bot) or `both` | `group` |
| `hidden_chats` | Chats the agent never sees and can't touch | — |
| `send_allowlist` | If set, the agent may write only to these chats (Saved Messages always) | — |
| `max_sends_per_hour` | Cap on messages, files, forwards and stories per hour (0 = no cap) | 60 |
| `allow_saved_read` | Let the agent read Saved Messages (otherwise it can only send there) | off |
| `allow_download` | Let the agent make download links. Anyone who has a link can download that one file for 15 minutes; each link is logged | off |

**The log group.** When the module first needs it, it creates a private group (only your account is in it), mutes
it for good and moves it to the archive, so it never clutters your chat list or Saved Messages. Everything the
agent does is written there. The group is invisible to the agent: it can't read it, write to it or change it. If
you delete the group, a new one is created the next time it's needed.

**Approvals.** If the relay has a bot, an action that needs approval arrives in the bot chat, showing exactly what
the agent wants to do, with ✅ Allow / ❌ Deny buttons. The bot is optional. Without it, the request goes to the
log group, and you reply «yes» or «no» to it.

If you don't answer within `confirm_wait`, the agent gets a `confirm_id`. It tells you, and after you approve it
retries with that id. The id is valid for an hour, works once, and only for exactly the same arguments.

The agent can't approve its own requests. It can't press the approval buttons and can't see the log group.

## Setup

You need:
- **Hikka** with the account(s) you want to connect;
- **a relay server** (step 1 below);
- **Claude:** Claude Code, or a claude.ai plan with custom connectors.

### 1. The relay server

Choose one of the two options. Both run the same code (`src/relay.js`, `src/mcp.js`, `src/oauth.js`).

| | Cloudflare Workers | Your own server (VPS, home server, PC) |
| --- | --- | --- |
| Cost | the Workers free plan is enough | your machine |
| HTTPS | automatic (`*.workers.dev` or your domain) | your reverse proxy or a tunnel; plain `http://localhost` is fine for local Claude Code |
| State (known accounts, open approvals) | Durable Object storage | `data/relay.json` |
| Approval bot | webhook (`/bot/setup` once) | long polling, nothing to set up |
| Start | `npx wrangler deploy` | `docker compose up -d` or `npm start` (Node.js 20+) |

First generate two long random tokens, for example by running `openssl rand -hex 32` twice:
- `MCP_TOKEN` is what Claude presents. You also type it once on the connector's authorization page.
- `RELAY_TOKEN` is what the Hikka module presents.

#### Option A: Cloudflare Workers

```sh
git clone https://github.com/pcelobav/Claude-TG-UB-Connector-.git && cd Claude-TG-UB-Connector-
npm install
npx wrangler login
npx wrangler secret put MCP_TOKEN
npx wrangler secret put RELAY_TOKEN
npx wrangler secret put BOT_TOKEN      # optional: a bot from @BotFather for approval buttons
npm run deploy                          # prints https://tg-mcp.<you>.workers.dev
```

If you set `BOT_TOKEN`, point the bot at the worker once:

```sh
curl -X POST https://tg-mcp.<you>.workers.dev/bot/setup -H "Authorization: Bearer <MCP_TOKEN>"
```

To use your own domain, add it to the worker in the Cloudflare dashboard. Then set `PUBLIC_URL` in
`wrangler.jsonc` → `vars`.

#### Option B: your own server

```sh
git clone https://github.com/pcelobav/Claude-TG-UB-Connector-.git && cd Claude-TG-UB-Connector-
cp .env.example .env        # fill in MCP_TOKEN, RELAY_TOKEN (and BOT_TOKEN if you want the bot)
docker compose up -d        # or: npm install --omit=dev && npm start
```

The server listens on port 8787; `GET /` answers "relay is running".

claude.ai connectors need a **public HTTPS** address. Put a reverse proxy in front of the server, for example
[Caddy](https://caddyserver.com), which gets the certificate by itself:

```
mcp.example.com {
    reverse_proxy 127.0.0.1:8787
}
```

Then set `PUBLIC_URL=https://mcp.example.com` in `.env`.

- **Home PC with no public IP:** a tunnel works too (Cloudflare Tunnel, ngrok and similar).
- **WebSockets** must pass through the proxy. Caddy does this out of the box; nginx needs the `Upgrade` headers.
- **Claude Code on the same machine** can simply use `http://localhost:8787`.

### 2. The Hikka module

In the account you want to connect:

```
.dlm https://raw.githubusercontent.com/pcelobav/Claude-TG-UB-Connector-/main/hikka/tgmcp.py
```

Then open `.config TgMcp` and set:
- `account_name`: how Claude will refer to this account, e.g. `personal` (letters, digits, `_ . -`);
- `server_url`: the relay address, e.g. `https://tg-mcp.<you>.workers.dev`;
- `relay_token`: the `RELAY_TOKEN` value.

`.mcp` shows the state, the switches and the approval list. `.mcp restart` reconnects. Config changes are picked up
in about 10 seconds.

If you use the approval bot, open it **from this Telegram account** and press Start once, so the bot can write to
you. Repeat this step for each account, giving each its own `account_name`.

### 3. Connect Claude

**claude.ai (web, desktop, mobile):** Settings → Connectors → *Add custom connector*.
1. Enter the URL `https://<your server>/mcp` and leave the OAuth fields empty.
2. A page of your server opens. Enter `MCP_TOKEN` there and press Allow.

**Claude Code:**

```sh
claude mcp add --transport http --scope user telegram https://<your server>/mcp \
  --header "Authorization: Bearer <MCP_TOKEN>"
```

After you change a switch or connect another account, reconnect the MCP server in Claude so it sees the new tool
list. In Claude Code, that's `/mcp` → reconnect.

## Server settings

| Variable | Where | Meaning |
| --- | --- | --- |
| `MCP_TOKEN` | both | Claude's key to `/mcp`; OAuth tokens are signed with it, so changing it revokes every connector |
| `RELAY_TOKEN` | both | the module's key to `/mcp/ws` |
| `BOT_TOKEN` | both, optional | approval buttons (and the log, with `log_to` = `bot` / `both`) |
| `BOT_LANG` | both, optional | the bot's own words: `en` or `ru` |
| `PUBLIC_URL` | both, optional | the public address behind a custom domain, proxy or tunnel |
| `PORT`, `HOST`, `DATA_DIR` | self-hosted | where to listen (8787, 0.0.0.0) and where to keep state (`./data`) |

## Good to know

- **Hikka's Telegram library.** Hikka ships its own fork of Telethon, often on an older Telegram API layer. Features
  newer than that layer answer "not supported by this Hikka's Telegram library" instead of failing in silence. On
  older builds that includes gifts, Stars, rich-message buttons and channel direct messages. Updating Hikka fixes
  this.
- **Telegram's own limits:**
  - user accounts can't send polls in private chats (groups, channels and Saved Messages work);
  - dice can't be deleted during their first day;
  - Premium features need Premium.
- **One connection per account.** If the same account connects twice (a second Hikka, an old process), the newer
  connection wins. The older one stays stopped until `.mcp restart`.
- **Use at your own risk.** An AI acting in your account can make mistakes, and Telegram may restrict accounts that
  behave like spam. Leave the switches you don't need off, and keep approvals on for what matters.

## Project layout

| Path | What it is |
| --- | --- |
| `hikka/tgmcp.py` | The Hikka module: all Telegram tools, switches, approvals, the log group, the WebSocket client |
| `src/relay.js` | The relay: one WebSocket per account, call routing, approval requests (a Durable Object on Cloudflare, a plain class in Node) |
| `src/mcp.js` | MCP over Streamable HTTP: the tools of all accounts merged, with a required `account` |
| `src/oauth.js` | OAuth 2.1 for claude.ai connectors: stateless, signed with `MCP_TOKEN` |
| `src/notifier.js` | The optional approval bot |
| `src/app.js` | HTTP routes shared by both runtimes |
| `src/worker.js` | Cloudflare Workers entry point |
| `src/node.js`, `src/storage.js` | Self-hosted entry point: HTTP + WebSocket server, state in a JSON file, bot long polling |
| `test/` | Server tests (`npm test`): MCP, OAuth, relay, bot, the self-hosted server end to end |
| `test/hikka/` | Module tests against a fake Hikka and a fake Telegram client (`test/hikka/run.sh`) |

```sh
npm install
npm test             # server
npm run check        # eslint
test/hikka/run.sh    # module (needs Python 3.10+; installs Telethon into a local venv)
```

## License

[MIT](LICENSE)
