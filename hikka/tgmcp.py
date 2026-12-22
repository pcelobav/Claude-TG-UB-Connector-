#  TgMcp — Claude ↔ Telegram connector for the Hikka userbot.
#  https://github.com/pcelobav/Claude-TG-UB-Connector-
#
#  Gives Claude (Claude Code, claude.ai connectors, any MCP client) access to this Telegram account through the
#  userbot's own, already logged-in Telethon client: no second login, no API id / hash, no open port on the host.
#
#  The module keeps a WebSocket open to your relay server (/mcp/ws): a Cloudflare Worker or the self-hosted Node.js
#  server from the same repository. Claude connects to the server's /mcp; each tool call is passed down this socket
#  and run here.
#
#  Several accounts: load the module in each one and give each its own account_name (e.g. "personal", "work");
#  the agent has to name the account in every call.
#
#  Safe by default: read-only until allow_send; managing chats, the profile, sessions and Stars each have their
#  own switch; chosen kinds of actions need your approval (✅ / ❌ from the server's bot, or a reply in the log
#  group); Saved Messages are write-only for the agent unless allow_saved_read; hidden_chats, send_allowlist,
#  max_sends_per_hour; a log of everything the agent does in a private group the module makes itself (muted,
#  archived, invisible to the agent).
#
#  Setup: .config TgMcp → account_name, server_url, relay_token (= RELAY_TOKEN of the server).
#  .mcp shows the connection state, .mcp restart reconnects.

# meta developer: @pcelobav
# meta desc: Claude ↔ Telegram MCP connector: Claude reads and (if you allow) acts in this account through your relay server

import asyncio
import base64
import io
import mimetypes
import json
import logging
import re
import secrets
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, quote, urlparse

import aiohttp
from telethon import events
from telethon import utils as tl_utils
from telethon.errors import FloodWaitError, MediaInvalidError
from telethon.tl import functions as tlf
from telethon.tl import types as tlt
from telethon.tl.functions.account import UpdateNotifySettingsRequest
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.tl.functions.messages import GetCommonChatsRequest
from telethon.tl.functions.photos import GetUserPhotosRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetFullChatRequest
from telethon.tl.types import (
    Channel,
    Chat,
    InputNotifyPeer,
    InputPeerNotifySettings,
    InputPeerSelf,
    InputPeerUser,
    InputUserSelf,
    User,
)

from .. import loader, utils

logger = logging.getLogger(__name__)

PROTOCOL = 2
MAX_TEXT = 60_000  # characters returned per tool call
MAX_IMAGE = 900_000  # bytes of one picture sent to the agent
MAX_IMAGES = 10  # pictures per call
DIALOG_SCAN = 2000  # dialogs looked through for a chat id the client has not cached
UNREAD_SCAN = 400  # recent dialogs get_unread looks through
MAX_DOWNLOAD = 50 * 2**20  # bytes of a file fetched from a URL to send
MAX_TEXT_FILE = 2 * 2**20  # bytes of a text file read_file reads
FILE_CHUNK = 512 * 1024  # bytes per piece of a download (the most Telegram gives per request)
FILE_LINK_TTL = 900  # seconds a download_file link can be opened
FILE_LINK_GRACE = 3600  # seconds more for a download that has already started
INLINE_TTL = 600  # seconds inline results are kept for send_inline_result
TEXT_EXT = {"txt", "md", "csv", "tsv", "json", "jsonl", "xml", "yaml", "yml", "toml", "ini", "cfg", "conf", "log",
            "py", "js", "ts", "jsx", "tsx", "mjs", "html", "htm", "css", "scss", "sql", "sh", "bat", "ps1", "c", "h",
            "cpp", "hpp", "cs", "java", "kt", "go", "rs", "rb", "php", "swift", "lua", "r", "tex", "srt", "vtt", "env"}
TEXT_MIMES = {"application/json", "application/xml", "application/javascript", "application/x-yaml",
              "application/x-sh", "application/sql", "application/x-python", "application/toml"}
WATCH_EVERY = 10  # seconds between config checks
ACCOUNT_RE = re.compile(r"^[\w.-]{1,32}$")  # same rule as the server: letters (any script), digits, _ . -
MUTE_FOREVER = 2**31 - 1
SAVED_HIDDEN = ("Saved Messages are write-only for the agent: it can send there but not read, search, edit or delete "
                "(the owner can allow reading with allow_saved_read).")


class ToolError(Exception):
    """An error the agent should see as is."""


def _clamp(value, low, high, default):
    try:
        value = int(value)
    except (TypeError, ValueError):
        return default
    return max(low, min(high, value))


def _schema(props=None, required=()):
    return {
        "type": "object",
        "properties": props or {},
        "required": list(required),
        "additionalProperties": False,
    }


_LINK_RE = re.compile(r"^(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/(.*)$", re.I)
_SUBDOMAIN_RE = re.compile(r"^(?:https?://)?([a-z0-9_]{4,32})\.t\.me/?$", re.I)
_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{2,31}$")
_NOT_CHATS = {"nft", "addstickers", "addemoji", "addlist", "addtheme", "proxy", "socks", "share", "boost", "giftcode",
              "invoice", "setlanguage", "login", "confirmphone", "bg", "m", "a", "k", "z", "iv"}


def _channel_id(n):
    """The marked id ("-100…") of a channel or supergroup from its bare id."""
    return -(1_000_000_000_000 + int(n))


def _num(value):
    return int(value) if value is not None and str(value).isdigit() else None


def _parse_link(text):
    """A Telegram link → (chat, message_id, topic). chat: "@name", a marked id, "+phone" or ("invite", hash).
    None when the text is not a link at all; ToolError for a link that names no chat."""
    s = str(text).strip()
    if s.lower().startswith("tg://"):
        u = urlparse(s)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        kind = (u.netloc or u.path.lstrip("/")).lower()
        topic = _num(q.get("thread") or q.get("topic"))
        if kind == "resolve" and q.get("domain"):
            return "@" + q["domain"], _num(q.get("post")), topic
        if kind == "resolve" and q.get("phone"):
            return "+" + q["phone"].lstrip("+"), None, None
        if kind == "privatepost" and _num(q.get("channel")):
            return _channel_id(q["channel"]), _num(q.get("post")), topic
        if kind == "user" and _num(q.get("id")):
            return int(q["id"]), None, None
        if kind == "join" and q.get("invite"):
            return ("invite", q["invite"]), None, None
        raise ToolError(f"{s} is not a link to a chat or a message.")
    m = _SUBDOMAIN_RE.match(s)
    if m:
        return "@" + m.group(1), None, None
    m = _LINK_RE.match(s)
    if not m:
        return None
    rest = m.group(1)
    path, _, query = rest.partition("?")
    q = {k: v[0] for k, v in parse_qs(query).items()}
    parts = [p for p in path.split("/") if p]
    if parts and parts[0] == "s":
        parts = parts[1:]
    if not parts:
        raise ToolError(f"{s} is not a link to a chat.")
    head, nums = parts[0], parts[1:]
    if head == "c" and nums and nums[0].isdigit():
        chat, nums = _channel_id(nums[0]), nums[1:]
    elif head == "joinchat" and nums:
        return ("invite", nums[0]), None, None
    elif head.startswith("+"):
        if head[1:].isdigit():
            return head, None, None
        return ("invite", head[1:]), None, None
    elif head.lower() in _NOT_CHATS or not _NAME_RE.match(head):
        raise ToolError(f"{s} is not a link to a chat or a message.")
    else:
        chat = "@" + head
    nums = [n for n in nums if n.isdigit()]
    topic = _num(q.get("thread") or q.get("topic"))
    msg_id = None
    if len(nums) == 1:
        msg_id = int(nums[0])
    elif len(nums) >= 2:
        topic, msg_id = int(nums[0]), int(nums[1])
    return chat, msg_id, topic


_AGO_RE = re.compile(r"^(\d+)\s*(m|min|h|d|w)$")
_AGO_UNIT = {"m": "minutes", "min": "minutes", "h": "hours", "d": "days", "w": "weeks"}


def _when(value, tz, now=None, future=False):
    """A point in time: ISO date or date-time (in the module's time zone unless it has an offset), "today",
    "yesterday", or "30m" / "12h" / "3d" / "2w" ago (from now with future=True, "in 2h" too)."""
    if value is None or value == "":
        return None
    now = now or datetime.now(timezone.utc)
    s = str(value).strip().lower()
    if future and s.startswith("in "):
        s = s[3:].strip()
    m = _AGO_RE.match(s)
    if m:
        span = timedelta(**{_AGO_UNIT[m.group(2)]: int(m.group(1))})
        return now + span if future else now - span
    if s in ("today", "yesterday"):
        day = now.astimezone(tz).replace(hour=0, minute=0, second=0, microsecond=0)
        return day - timedelta(days=1) if s == "yesterday" else day
    text = str(value).strip().replace("T", " ")
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        d = datetime.fromisoformat(text)
    except ValueError:
        raise ToolError(f'Bad date {value!r}: use 2026-12-14, "2026-12-14 18:30", today, yesterday or 3h / 2d ago.')
    return d if d.tzinfo else d.replace(tzinfo=tz)


def _image_mime(data):
    if data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    return None


def _is_tl(obj):
    return hasattr(obj, "CONSTRUCTOR_ID")


def _iter_tl(obj, depth=0):
    """Every Telegram object inside obj (itself included), depth first."""
    if depth > 60 or obj is None:
        return
    if isinstance(obj, list):
        for x in obj:
            yield from _iter_tl(x, depth + 1)
        return
    if not _is_tl(obj):
        return
    yield obj
    for value in vars(obj).values():
        if isinstance(value, list) or _is_tl(value):
            yield from _iter_tl(value, depth + 1)


_RICH_FIELDS = (("text", ""), ("texts", ""), ("title", ""), ("items", "\n"), ("blocks", "\n"),
                ("cells", " | "), ("rows", "\n"), ("caption", ""))


def _rich_text(obj, depth=0):
    """Plain text of a rich message (page blocks and rich text), buttons left out."""
    if obj is None or depth > 60:
        return ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, list):
        return "\n".join(filter(None, (_rich_text(x, depth + 1) for x in obj)))
    if not _is_tl(obj):
        return ""
    name = type(obj).__name__
    if name in ("PageBlockButtonRow", "PageButton"):
        return ""
    if name == "TextButton":
        return f"[{_rich_text(obj.text, depth + 1)}]"
    parts = []
    for key, sep in _RICH_FIELDS:
        value = getattr(obj, key, None)
        if value is None:
            continue
        if isinstance(value, list):
            parts.append(sep.join(filter(None, (_rich_text(x, depth + 1) for x in value))))
        else:
            parts.append(_rich_text(value, depth + 1))
    text = "\n".join(p for p in parts if p)
    url = getattr(obj, "url", None)
    if name == "TextUrl" and isinstance(url, str) and url not in text:
        text += f" ({url})"
    return text


_BUTTON_PREFIXES = ("InlineButtonType", "ButtonType", "KeyboardButton")
_BUTTON_MARK = {"url": " ↗", "webview": " ↗", "simplewebview": " ↗", "urlauth": " ↗", "switchinline": " @",
                "text": " ⌨", "copy": " ⧉"}


def _button_info(b):
    """{text, kind, src} for an inline, reply-keyboard or rich-message button, old and new Telegram layers alike:
    kind is callback, url, switchinline, game, buy, urlauth, webview, simplewebview, copy, userprofile,
    requestphone, requestgeolocation, requestpoll, requestpeer, disabled, or text (a reply-keyboard button)."""
    src = getattr(b, "type", None)
    if not _is_tl(src):
        src = b
    name = type(src).__name__
    for prefix in _BUTTON_PREFIXES:
        if name.startswith(prefix):
            name = name[len(prefix):]
            break
    kind = name.lower() or "text"
    if kind == "default":
        kind = "text"
    text = b.text if isinstance(b.text, str) else _rich_text(b.text)
    return {"text": text, "kind": kind, "src": src}


def _buttons(m):
    out = []
    for row in getattr(getattr(m, "reply_markup", None), "rows", None) or []:
        out.extend(_button_info(b) for b in row.buttons)
    rich = getattr(m, "rich_message", None)
    if rich is not None:
        out.extend(_button_info(o) for o in _iter_tl(rich.blocks) if type(o).__name__ in ("PageButton", "TextButton"))
    return out


def _poll_text(m):
    """A poll with its options, vote counts (* your vote, ✓ the right quiz answer) and total."""
    media = getattr(m, "media", None)
    poll = getattr(media, "poll", None)
    if poll is None or type(media).__name__ != "MessageMediaPoll":
        return ""
    text = lambda t: t if isinstance(t, str) else getattr(t, "text", "")  # noqa: E731
    votes = {r.option: r for r in (getattr(media.results, "results", None) or [])}
    opts = []
    for i, a in enumerate(poll.answers, 1):
        r = votes.get(a.option)
        count = f" {r.voters}" if r is not None and getattr(r, "voters", None) is not None else ""
        marks = ("*" if r is not None and r.chosen else "") + (" ✓" if r is not None and r.correct else "")
        opts.append(f"{i}) {text(a.text)}{count}{marks}")
    total = getattr(media.results, "total_voters", None)
    kind = "quiz" if poll.quiz else "poll"
    state = ", closed" if poll.closed else ""
    return f"[{kind}{state}] {text(poll.question)}: " + "; ".join(opts) + (f" (voters {total})" if total is not None else "")


def _reactions(m):
    out = []
    for rc in getattr(getattr(m, "reactions", None), "results", None) or []:
        r = rc.reaction
        kind = type(r).__name__
        face = getattr(r, "emoticon", None) or ("⭐" if kind == "ReactionPaid" else f"custom:{getattr(r, 'document_id', '?')}")
        mine = "*" if getattr(rc, "chosen_order", None) is not None else ""
        out.append(f"{face}{rc.count}{mine}")
    return " ".join(out)


# Telegram error codes that need a plain explanation for the agent.
_EXPLAIN = (
    ("ALLOW_PAYMENT_REQUIRED", "This chat charges Stars for every message. Ask the owner; if they agree, repeat with "
                               "allow_paid_stars = the price (get_profile shows it)."),
    ("CHAT_GUEST_SEND_FORBIDDEN", "Join the discussion group first (join_chat with its id from get_profile), then comment."),
    ("CHAT_SEND_PLAIN_FORBIDDEN", "Text messages are not allowed in this chat."),
    ("CHAT_WRITE_FORBIDDEN", "The account cannot write here (not a member, or no rights to post)."),
    ("CHAT_ADMIN_REQUIRED", "This needs admin rights in that chat."),
    ("USER_BANNED_IN_CHANNEL", "The account is banned from writing in public groups or this chat."),
    ("REACTION_INVALID", "This reaction is not allowed in that chat."),
    ("REACTIONS_TOO_MANY", "Too many reactions on one message (several at once need Premium)."),
    ("PREMIUM_ACCOUNT_REQUIRED", "This needs Telegram Premium on the account."),
    ("STORIES_TOO_MUCH", "Too many active stories already."),
    ("STORY_PERIOD_INVALID", "Stories other than 24 h need Premium."),
    ("USER_PRIVACY_RESTRICTED", "Their privacy settings don't allow this."),
    ("USER_NOT_MUTUAL_CONTACT", "Only a mutual contact can be added this way."),
    ("USERNAME_OCCUPIED", "That @username is taken."),
    ("USERNAME_INVALID", "That @username is not valid."),
    ("CHANNELS_ADMIN_PUBLIC_TOO_MUCH", "The account already has too many public groups and channels."),
    ("INVITE_HASH_EXPIRED", "The invite link has expired."),
    ("INVITE_REQUEST_SENT", "A join request was sent; an admin has to approve it."),
    ("USER_ALREADY_PARTICIPANT", "The account is already a member."),
    ("MESSAGE_NOT_MODIFIED", "Nothing changed."),
    ("SCHEDULE_DATE_TOO_LATE", "Messages can be scheduled up to a year ahead."),
    ("BOT_RESPONSE_TIMEOUT", "The bot did not answer in time; the press reached it anyway."),
)


def _explain(err):
    text = str(err)
    for code, hint in _EXPLAIN:
        if code in text:
            return f"{hint} ({code})"
    return None


CHAT = {
    "type": ["string", "integer"],
    "description": (
        'Chat: numeric id (from list_chats), "@username", or a t.me link (https://t.me/name, t.me/c/123/45, '
        "a message link also points at that message)."
    ),
}
SEND_CHAT = {
    "type": ["string", "integer"],
    "description": (
        'Chat: numeric id (from list_chats), "@username", a t.me link, or "me" for Saved Messages (send only).'
    ),
}
WHEN = 'ISO date or date-time ("2026-12-14", "2026-12-14 18:30", in the account\'s time zone), today, yesterday, or "3h" / "2d" ago.'
LIMIT = lambda default, top: {"type": "integer", "minimum": 1, "maximum": top, "default": default}  # noqa: E731

SEND_OPTIONS = {
    "comment_to": {"type": "integer", "description": "Channel post id: write a comment under it."},
    "direct": {"type": "boolean", "default": False, "description": "Write to the channel's direct messages."},
    "silent": {"type": "boolean", "default": False, "description": "Without a notification sound."},
    "schedule": {"type": "string", "description": 'Send later: ISO date-time or "in" form like "2h", "1d".'},
    "allow_paid_stars": {"type": "integer", "minimum": 1,
                         "description": "Stars the owner agreed to pay, for chats that charge per message."},
}
FILE_SOURCE = {
    "file": {"type": "string", "description": "https URL to download, or a t.me link to a message whose media to reuse."},
    "file_text": {"type": "string", "description": "Make a text file with this content (name it with file_name)."},
    "file_base64": {"type": "string", "description": "File contents in base64 (name it with file_name)."},
    "file_name": {"type": "string", "description": "File name, e.g. report.csv."},
}

READ_TOOLS = [
    {
        "name": "get_me",
        "description": "The account this userbot is logged in as.",
        "inputSchema": _schema(),
    },
    {
        "name": "get_unread",
        "description": (
            "What is new, in one call: every chat with unread messages (newest first) with its unread messages, "
            "oldest to newest. Does not mark anything as read. Muted chats are left out unless muted is true."
        ),
        "inputSchema": _schema(
            {
                "limit": {**LIMIT(20, 50), "description": "Chats at most."},
                "per_chat": {"type": "integer", "minimum": 0, "maximum": 50, "default": 10,
                             "description": "Unread messages shown per chat (the latest ones); 0 = only the counts."},
                "muted": {"type": "boolean", "default": False, "description": "Include muted chats."},
                "archived": {"type": "boolean", "default": False, "description": "Look in the archive instead."},
                "types": {"type": "array", "items": {"type": "string", "enum": ["user", "bot", "group", "channel"]},
                          "description": "Only these kinds of chats, e.g. [\"user\"] for private messages."},
            }
        ),
    },
    {
        "name": "list_chats",
        "description": "Recent chats (dialogs), newest first: id, type, name, unread count, last message (hidden for Saved Messages).",
        "inputSchema": _schema(
            {
                "limit": LIMIT(30, 100),
                "unread_only": {"type": "boolean", "default": False},
                "archived": {"type": "boolean", "default": False, "description": "List the archive instead."},
            }
        ),
    },
    {
        "name": "read_messages",
        "description": (
            "Messages of one chat, oldest to newest; the answer ends with before_id / after_id to page further. "
            "Does not mark them as read. Without other filters: the latest. around_id (or a message link as chat): "
            "the messages around that one. since / until: a time range. Saved Messages cannot be read."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "limit": LIMIT(30, 100),
                "before_id": {"type": "integer", "description": "Only messages older than this id."},
                "after_id": {"type": "integer", "description": "Only messages newer than this id."},
                "around_id": {"type": "integer", "description": "Messages before and after this id (it included)."},
                "since": {"type": "string", "description": "From this time on, oldest first. " + WHEN},
                "until": {"type": "string", "description": "Only before this time. " + WHEN},
                "topic": {"type": "integer", "description": "Forum topic id (groups with topics); a topic link sets it."},
                "comments_of": {"type": "integer", "description": "Channel post id: read the comments under it."},
                "direct": {"type": "boolean", "default": False,
                           "description": "Read the channel's direct messages (its DM chat) instead of its posts."},
            },
            ["chat"],
        ),
    },
    {
        "name": "search_messages",
        "description": "Search message text in one chat, or across all chats when chat is omitted (Saved Messages excluded).",
        "inputSchema": _schema(
            {
                "query": {"type": "string", "minLength": 1},
                "chat": CHAT,
                "limit": LIMIT(20, 50),
                "from_user": {"type": ["string", "integer"], "description": "Only messages from this person (needs chat)."},
                "since": {"type": "string", "description": "Only after this time. " + WHEN},
                "until": {"type": "string", "description": "Only before this time. " + WHEN},
            },
            ["query"],
        ),
    },
    {
        "name": "get_chat",
        "description": "Short details of a user, group or channel: name, username, phone (contacts), bio/description, members.",
        "inputSchema": _schema({"chat": CHAT}, ["chat"]),
    },
    {
        "name": "get_profile",
        "description": (
            "Full profile of a person (or group / channel), as the account sees it: all usernames (collectible NFT "
            "usernames marked), status and last seen, bio, birthday, personal channel, NFT gift worn as emoji status, "
            "Premium / verified / scam marks, business info, gifts and stories count, profile photos count, groups in "
            "common, and how many photos, videos, files, links and voice messages the chat with them has. "
            "With photo (default) the current avatar comes as a picture."
        ),
        "inputSchema": _schema(
            {"chat": CHAT, "photo": {"type": "boolean", "default": True, "description": "Attach the current avatar."}},
            ["chat"],
        ),
    },
    {
        "name": "get_gifts",
        "description": (
            "Gifts shown on a profile (person or channel): regular gifts (price in Stars, sender, message, date) and "
            "unique NFT gifts (name and number, model / backdrop / symbol with rarity, t.me/nft link, value)."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "limit": LIMIT(30, 100),
                "offset": {"type": "string", "description": "next_offset from the previous answer."},
                "nft_only": {"type": "boolean", "default": False, "description": "Only unique (NFT) gifts."},
            },
            ["chat"],
        ),
    },
    {
        "name": "get_stories",
        "description": (
            "Stories of a person or channel: the active ones (last 24 h) and the ones posted to the profile, with "
            "date, caption, media, links, gifts and places on them. Does not mark them as seen. "
            "view_media with story_id shows the picture."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "kind": {"type": "string", "enum": ["all", "active", "profile"], "default": "all"},
                "limit": LIMIT(20, 100),
                "offset_id": {"type": "integer", "description": "Profile stories older than this story id."},
            },
            ["chat"],
        ),
    },
    {
        "name": "get_shared_media",
        "description": (
            "Shared media of a chat (like the Media / Files / Links tabs of a profile): photos, videos, files, links, "
            "voice and video messages, music, GIFs, pinned messages, locations, polls. Links come with their URLs. "
            "Page with offset_id; view_media shows a photo."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "kind": {
                    "type": "string",
                    "enum": ["photo", "video", "photo_video", "file", "link", "voice", "round", "music", "gif",
                             "pinned", "location", "poll", "contact", "chat_photo"],
                    "default": "photo",
                },
                "limit": LIMIT(20, 100),
                "offset_id": {"type": "integer", "description": "Only older than this message id."},
                "from_user": {"type": ["string", "integer"], "description": "Only from this person (groups)."},
            },
            ["chat"],
        ),
    },
    {
        "name": "view_media",
        "description": (
            "See a picture: a message's photo (a whole album; video, GIF, sticker and file previews), a story "
            "(story_id), or a profile photo (profile_photo: 0 = current avatar, 1 = the one before, …)."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_id": {"type": "integer", "description": "Message with the media (a message link sets it)."},
                "story_id": {"type": "integer"},
                "profile_photo": {"type": "integer", "minimum": 0, "maximum": 99},
            },
            ["chat"],
        ),
    },
    {
        "name": "transcribe_voice",
        "description": "Text of a voice or video message (Telegram's own speech recognition: needs Premium or a free trial).",
        "inputSchema": _schema({"chat": CHAT, "message_id": {"type": "integer"}}, ["chat"]),
    },
    {
        "name": "read_file",
        "description": "Contents of a text file sent in a chat (txt, md, csv, json, code, logs…), up to 2 MB.",
        "inputSchema": _schema(
            {"chat": CHAT, "message_id": {"type": "integer"}, "max_chars": LIMIT(20000, 200000)}, ["chat"]
        ),
    },
    {
        "name": "inline_query",
        "description": (
            "Ask an inline bot (like typing \"@bot query\" in a chat): the list of results it offers, numbered. "
            "send_inline_result sends one. chat: where it would be sent (some bots answer per chat)."
        ),
        "inputSchema": _schema(
            {
                "bot": {"type": "string", "description": "@username of the inline bot."},
                "query": {"type": "string", "default": ""},
                "chat": CHAT,
                "offset": {"type": "string", "description": "next_offset from the previous answer."},
            },
            ["bot"],
        ),
    },
    {
        "name": "list_folders",
        "description": "Chat folders: id, name, emoji, which kinds of chats they take and which chats are in them.",
        "inputSchema": _schema(),
    },
    {
        "name": "list_members",
        "description": "Members of a group or channel (as far as the account may see them): id, name, role, admin title.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "kind": {"type": "string", "enum": ["all", "admins", "bots", "banned", "restricted"], "default": "all"},
                "query": {"type": "string", "description": "Filter by name or username."},
                "limit": LIMIT(50, 200),
            },
            ["chat"],
        ),
    },
    {
        "name": "list_contacts",
        "description": "The account's contacts, optionally filtered by name, username or phone.",
        "inputSchema": _schema({"query": {"type": "string"}}),
    },
]
for _tool in READ_TOOLS:
    _tool["annotations"] = {"readOnlyHint": True}

WRITE_TOOLS = [
    {
        "name": "send_message",
        "description": (
            "Send a text message from the owner's account: to a person, group, channel (as a post, if the account "
            "may post there), a post's comments (comment_to), a channel's direct messages (direct), or Saved Messages "
            "(chat \"me\"). With a message link as chat it replies to that message. Returns the new message id."
        ),
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                "text": {"type": "string", "minLength": 1, "maxLength": 4096},
                "reply_to": {"type": "integer", "description": "Message id to reply to."},
                "format": {"type": "string", "enum": ["plain", "markdown", "html"], "default": "plain"},
                **SEND_OPTIONS,
                "link_preview": {"type": "boolean", "default": True},
                "direct_user": {"type": ["string", "integer"],
                                "description": "Channel admins: answer this person in the channel's direct messages."},
            },
            ["chat", "text"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "edit_message",
        "description": "Edit the text of a message the owner sent (message_id, or a message link as chat).",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_id": {"type": "integer"},
                "text": {"type": "string", "minLength": 1, "maxLength": 4096},
                "format": {"type": "string", "enum": ["plain", "markdown", "html"], "default": "plain"},
            },
            ["chat", "text"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "delete_messages",
        "description": "Delete messages (for everyone where Telegram allows it): message_ids, or a message link as chat.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_ids": {"type": "array", "items": {"type": "integer"}, "minItems": 1, "maxItems": 100},
                "for_everyone": {"type": "boolean", "default": True},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "mark_read",
        "description": "Mark a chat as read (the other side sees the messages as read).",
        "inputSchema": _schema({"chat": CHAT}, ["chat"]),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "send_file",
        "description": (
            "Send a photo, video, voice, document or an album (files, up to 10) with an optional caption, from a URL, "
            "an existing Telegram message (its media is reused) or content you make (file_text / file_base64)."
        ),
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                **FILE_SOURCE,
                "files": {"type": "array", "items": {"type": "string"}, "maxItems": 10,
                          "description": "Several URLs / message links: sent as an album."},
                "caption": {"type": "string", "maxLength": 4096},
                "format": {"type": "string", "enum": ["plain", "markdown", "html"], "default": "plain"},
                "kind": {"type": "string", "enum": ["auto", "document", "voice", "video_note"], "default": "auto",
                         "description": "auto: photos and videos as media; document: as a file."},
                "reply_to": {"type": "integer"},
                **SEND_OPTIONS,
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "forward_messages",
        "description": "Forward messages to another chat (hide_author: send as a copy without \"Forwarded from\").",
        "inputSchema": _schema(
            {
                "from_chat": CHAT,
                "message_ids": {"type": "array", "items": {"type": "integer"}, "minItems": 1, "maxItems": 100,
                                "description": "Or a message link as from_chat."},
                "to_chat": SEND_CHAT,
                "hide_author": {"type": "boolean", "default": False},
                "silent": {"type": "boolean", "default": False},
            },
            ["from_chat", "to_chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "send_reaction",
        "description": "Put reactions on a message or post (emoji like \"👍\", or a custom emoji id); remove: true takes yours off.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_id": {"type": "integer", "description": "Or a message link as chat."},
                "reaction": {"type": ["string", "array"], "items": {"type": "string"},
                             "description": "One emoji or several (Premium)."},
                "big": {"type": "boolean", "default": False, "description": "With the big animation."},
                "remove": {"type": "boolean", "default": False},
                "stars": {"type": "integer", "minimum": 1, "maximum": 2500,
                          "description": "A paid ⭐ reaction of this many Stars (channels; needs allow_payments)."},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "pin_message",
        "description": "Pin a message (notify: tell the members) or unpin it.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_id": {"type": "integer", "description": "Or a message link as chat."},
                "unpin": {"type": "boolean", "default": False},
                "notify": {"type": "boolean", "default": False},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "press_button",
        "description": (
            "Press a button under a message: inline buttons of bots, buttons of rich messages, and reply-keyboard "
            "buttons (those send their text). read_messages lists them as [1 text] [2 text]…; give the number or the "
            "text. Shows the bot's answer and the message after the press. Link buttons only return their URL."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "message_id": {"type": "integer", "description": "Or a message link as chat."},
                "button": {"type": ["integer", "string"], "description": "Number from the list (from 1) or the button text."},
            },
            ["chat", "button"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "send_inline_result",
        "description": "Send one result of inline_query to a chat (as \"via @bot\").",
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                "bot": {"type": "string"},
                "query": {"type": "string", "default": ""},
                "result": {"type": "integer", "minimum": 1, "description": "Number from inline_query."},
                "reply_to": {"type": "integer"},
                "comment_to": {"type": "integer"},
                "silent": {"type": "boolean", "default": False},
            },
            ["chat", "bot", "result"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "post_story",
        "description": (
            "Post a story (photo or video) to the owner's profile or to a channel the account may post stories in. "
            "Visible to everyone, contacts, close friends or selected people."
        ),
        "inputSchema": _schema(
            {
                **FILE_SOURCE,
                "chat": {"type": ["string", "integer"], "default": "me", "description": "\"me\" (default) or a channel."},
                "caption": {"type": "string", "maxLength": 2048},
                "format": {"type": "string", "enum": ["plain", "markdown", "html"], "default": "plain"},
                "privacy": {"type": "string", "enum": ["everyone", "contacts", "close_friends", "selected"], "default": "everyone"},
                "users": {"type": "array", "items": {"type": ["string", "integer"]}, "description": "For privacy=selected."},
                "period_hours": {"type": "integer", "enum": [6, 12, 24, 48], "default": 24,
                                 "description": "Other than 24 needs Premium."},
                "pin": {"type": "boolean", "default": True, "description": "Keep it on the profile after it expires."},
                "protect": {"type": "boolean", "default": False, "description": "Forbid screenshots and forwarding."},
            }
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "delete_stories",
        "description": "Delete stories of the owner (or of a channel the account manages).",
        "inputSchema": _schema(
            {
                "chat": {"type": ["string", "integer"], "default": "me"},
                "story_ids": {"type": "array", "items": {"type": "integer"}, "minItems": 1, "maxItems": 100},
            },
            ["story_ids"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
]
WRITE_NAMES = {t["name"] for t in WRITE_TOOLS}

# Creating and changing chats, folders and members: allow_manage, separate from allow_send.
MANAGE_TOOLS = [
    {
        "name": "create_chat",
        "description": "Create a group (supergroup), a forum group with topics, or a channel. Returns its id and an invite link.",
        "inputSchema": _schema(
            {
                "kind": {"type": "string", "enum": ["group", "forum", "channel"]},
                "title": {"type": "string", "minLength": 1, "maxLength": 128},
                "about": {"type": "string", "maxLength": 255},
                "users": {"type": "array", "items": {"type": ["string", "integer"]}, "maxItems": 50,
                          "description": "People to add right away (they must allow being added)."},
                "username": {"type": "string", "description": "Make it public with this @username."},
            },
            ["kind", "title"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "edit_chat",
        "description": (
            "Change a group or channel the account administers: title, description, photo, public @username, "
            "slow mode, post signatures, content protection, discussion group (comments), direct messages."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "title": {"type": "string", "maxLength": 128},
                "about": {"type": "string", "maxLength": 255},
                "username": {"type": "string", "description": "\"\" makes it private."},
                "photo": {"type": "string", "description": "https URL of a picture or a t.me link to a message with a photo."},
                "slowmode_seconds": {"type": "integer", "enum": [0, 10, 30, 60, 300, 900, 3600]},
                "signatures": {"type": "boolean", "description": "Channels: sign posts with the author."},
                "protect_content": {"type": "boolean", "description": "Forbid forwarding and saving."},
                "discussion_group": {"type": ["string", "integer"],
                                     "description": "Channels: group for comments; \"\" turns comments off."},
                "direct_messages": {"type": "boolean", "description": "Channels: let people write to the channel."},
                "direct_price": {"type": "integer", "minimum": 0, "description": "Stars per direct message (0: free)."},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "manage_members",
        "description": "Add, remove, ban, unban, promote to admin (with rights and title) or demote people in a group or channel.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "action": {"type": "string", "enum": ["add", "remove", "ban", "unban", "promote", "demote"]},
                "users": {"type": "array", "items": {"type": ["string", "integer"]}, "minItems": 1, "maxItems": 50},
                "rights": {
                    "type": "array",
                    "items": {"type": "string", "enum": ["change_info", "post_messages", "edit_messages", "delete_messages",
                                                          "ban_users", "invite_users", "pin_messages", "add_admins",
                                                          "manage_call", "anonymous"]},
                    "description": "promote: which rights (default: delete, ban, invite, pin, and posting for channels).",
                },
                "title": {"type": "string", "maxLength": 16, "description": "promote: admin title."},
            },
            ["chat", "action", "users"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "invite_link",
        "description": "Make a new invite link to a group or channel (with expiry, use limit, join requests).",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "title": {"type": "string", "maxLength": 32},
                "expire": {"type": "string", "description": 'When it stops working: ISO date-time or "1d", "12h" from now.'},
                "usage_limit": {"type": "integer", "minimum": 1, "maximum": 99999},
                "request_approval": {"type": "boolean", "default": False},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "join_chat",
        "description": "Join a public group or channel (@username or link) or a private one by its invite link (t.me/+…).",
        "inputSchema": _schema({"chat": CHAT}, ["chat"]),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "leave_chat",
        "description": "Leave a group or channel.",
        "inputSchema": _schema({"chat": CHAT}, ["chat"]),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "edit_folder",
        "description": (
            "Create, change or delete a chat folder: name, emoji, chats to add / remove / pin, and kinds of chats it "
            "takes automatically. list_folders shows the ids."
        ),
        "inputSchema": _schema(
            {
                "action": {"type": "string", "enum": ["create", "update", "delete"]},
                "folder_id": {"type": "integer", "description": "For update and delete."},
                "title": {"type": "string", "maxLength": 12},
                "emoji": {"type": "string"},
                "add_chats": {"type": "array", "items": {"type": ["string", "integer"]}, "maxItems": 100},
                "remove_chats": {"type": "array", "items": {"type": ["string", "integer"]}, "maxItems": 100},
                "pin_chats": {"type": "array", "items": {"type": ["string", "integer"]}, "maxItems": 100},
                "include": {"type": "array", "items": {"type": "string", "enum": ["contacts", "non_contacts", "groups", "channels", "bots"]},
                            "description": "Kinds of chats it takes automatically (replaces the current set)."},
                "exclude": {"type": "array", "items": {"type": "string", "enum": ["muted", "read", "archived"]},
                            "description": "Leave these out (replaces the current set)."},
            },
            ["action"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": False},
    },
]
MANAGE_NAMES = {t["name"] for t in MANAGE_TOOLS}

# ── more tools: what the account can do beyond chatting ──────────────────────

READ_TOOLS += [
    {
        "name": "search_global",
        "description": "Find people, bots, groups and channels by name or @username: your own chats and contacts first, then public ones.",
        "inputSchema": _schema({"query": {"type": "string", "minLength": 2}, "limit": LIMIT(20, 50)}, ["query"]),
    },
    {
        "name": "message_details",
        "description": (
            "Everything about one message: its link, views, forwards, replies, reactions with who put them, who read it "
            "(small groups) or when it was read (private chats), poll results, media details, all buttons with their "
            "URLs / data."
        ),
        "inputSchema": _schema({"chat": CHAT, "message_id": {"type": "integer"}}, ["chat"]),
    },
    {
        "name": "list_topics",
        "description": "Topics of a forum group: id, title, unread, closed / pinned. read_messages topic=<id> reads one.",
        "inputSchema": _schema({"chat": CHAT, "query": {"type": "string"}, "limit": LIMIT(50, 100)}, ["chat"]),
    },
    {
        "name": "wait_messages",
        "description": "Wait for new messages in a chat (for example a bot's answer after send_message or press_button) "
        "and return them as soon as they come, or after timeout seconds. after_id: wait for messages newer than "
        "this id (default: the newest message now).",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "after_id": {"type": "integer"},
                "timeout": {"type": "integer", "minimum": 3, "maximum": 50, "default": 30},
                "include_own": {"type": "boolean", "default": False, "description": "Also return the account's own messages."},
            },
            ["chat"],
        ),
        "annotations": {"readOnlyHint": True, "openWorldHint": True},
    },
    {
        "name": "list_scheduled",
        "description": "Scheduled (not yet sent) messages in a chat, with the time each goes out.",
        "inputSchema": _schema({"chat": SEND_CHAT}, ["chat"]),
    },
    {
        "name": "find_stickers",
        "description": "Sticker packs: the installed ones (no query) or found by a query. send_sticker sends from a pack or by emoji.",
        "inputSchema": _schema({"query": {"type": "string"}, "limit": LIMIT(20, 50)}),
    },
    {
        "name": "translate",
        "description": "Translate a text or a message with Telegram's translator (may need Premium).",
        "inputSchema": _schema(
            {"to": {"type": "string", "description": "Language code: ru, en, de…"}, "text": {"type": "string"},
             "chat": CHAT, "message_id": {"type": "integer"}},
            ["to"],
        ),
    },
    {
        "name": "get_stats",
        "description": "Statistics of a channel or big group the account administers: followers, views and shares per post, reactions, notifications.",
        "inputSchema": _schema({"chat": CHAT}, ["chat"]),
    },
    {
        "name": "admin_log",
        "description": "Recent admin actions in a group or channel (last 48 h): who deleted, edited, banned, changed what.",
        "inputSchema": _schema({"chat": CHAT, "query": {"type": "string"}, "limit": LIMIT(30, 100)}, ["chat"]),
    },
    {
        "name": "get_privacy",
        "description": "The account's privacy settings: who sees the phone number, last seen, photo, bio, birthday, gifts, who can call, forward, invite, send voice messages.",
        "inputSchema": _schema(),
    },
    {
        "name": "list_blocked",
        "description": "People and bots the account has blocked.",
        "inputSchema": _schema({"limit": LIMIT(50, 100)}),
    },
    {
        "name": "stars_status",
        "description": "The account's Telegram Stars balance and recent Stars transactions.",
        "inputSchema": _schema({"limit": LIMIT(10, 50)}),
    },
    {
        "name": "gift_catalog",
        "description": "Gifts that can be sent now: id (for send_gift), emoji, name, price in Stars, how many are left.",
        "inputSchema": _schema({"limit": LIMIT(50, 200), "available_only": {"type": "boolean", "default": True}}),
    },
]
for _tool in READ_TOOLS:
    _tool["annotations"] = {"readOnlyHint": True}

WRITE_TOOLS += [
    {
        "name": "send_poll",
        "description": "Send a poll or a quiz.",
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                "question": {"type": "string", "minLength": 1, "maxLength": 255},
                "options": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 12},
                "quiz": {"type": "boolean", "default": False},
                "correct": {"type": "integer", "minimum": 1, "description": "Quiz: number of the right option."},
                "explanation": {"type": "string", "maxLength": 200, "description": "Quiz: shown after answering."},
                "anonymous": {"type": "boolean", "default": True},
                "multiple": {"type": "boolean", "default": False},
                "close_in_seconds": {"type": "integer", "minimum": 5, "maximum": 600},
                "reply_to": {"type": "integer"},
                **SEND_OPTIONS,
            },
            ["chat", "question", "options"],
        ),
    },
    {
        "name": "vote_poll",
        "description": "Vote in a poll (option numbers from 1 or their texts); an empty list takes the vote back.",
        "inputSchema": _schema(
            {"chat": CHAT, "message_id": {"type": "integer"},
             "options": {"type": "array", "items": {"type": ["integer", "string"]}}},
            ["chat", "options"],
        ),
    },
    {
        "name": "send_extra",
        "description": "Send a dice / dart / ball / slot animation (shows the value), a location, a place (venue) or a contact card.",
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                "kind": {"type": "string", "enum": ["dice", "location", "venue", "contact"]},
                "emoji": {"type": "string", "enum": ["🎲", "🎯", "🏀", "⚽", "🎳", "🎰"], "default": "🎲"},
                "latitude": {"type": "number"},
                "longitude": {"type": "number"},
                "title": {"type": "string"},
                "address": {"type": "string"},
                "phone": {"type": "string"},
                "first_name": {"type": "string"},
                "last_name": {"type": "string"},
                "reply_to": {"type": "integer"},
                **SEND_OPTIONS,
            },
            ["chat", "kind"],
        ),
    },
    {
        "name": "send_sticker",
        "description": "Send a sticker: by emoji (Telegram's suggestions for it) and/or from a pack (short name from find_stickers).",
        "inputSchema": _schema(
            {
                "chat": SEND_CHAT,
                "emoji": {"type": "string"},
                "pack": {"type": "string", "description": "Pack short name (t.me/addstickers/<name>)."},
                "index": {"type": "integer", "minimum": 1, "default": 1, "description": "Which of the matching stickers."},
                "reply_to": {"type": "integer"},
                **SEND_OPTIONS,
            },
            ["chat"],
        ),
    },
    {
        "name": "story_action",
        "description": (
            "Do something with a story: view (marks it seen), react, reply (a private message to its author), "
            "and for the account's own stories: edit caption / privacy, pin to or unpin from the profile."
        ),
        "inputSchema": _schema(
            {
                "chat": {"type": ["string", "integer"], "description": "Whose story (\"me\" for your own)."},
                "story_id": {"type": "integer"},
                "action": {"type": "string", "enum": ["view", "react", "reply", "edit", "pin", "unpin"]},
                "text": {"type": "string", "description": "reply: the message."},
                "reaction": {"type": "string", "description": "react: an emoji."},
                "caption": {"type": "string", "description": "edit: new caption."},
                "privacy": {"type": "string", "enum": ["everyone", "contacts", "close_friends", "selected"]},
                "users": {"type": "array", "items": {"type": ["string", "integer"]}},
            },
            ["chat", "story_id", "action"],
        ),
    },
    {
        "name": "manage_scheduled",
        "description": "Scheduled messages: send some now or delete them (ids from list_scheduled).",
        "inputSchema": _schema(
            {"chat": SEND_CHAT, "action": {"type": "string", "enum": ["send_now", "delete"]},
             "message_ids": {"type": "array", "items": {"type": "integer"}, "minItems": 1}},
            ["chat", "action", "message_ids"],
        ),
    },
    {
        "name": "save_draft",
        "description": "Put a draft into a chat's input field for the owner to review and send themselves (empty text clears it).",
        "inputSchema": _schema(
            {"chat": SEND_CHAT, "text": {"type": "string"}, "reply_to": {"type": "integer"},
             "format": {"type": "string", "enum": ["plain", "markdown", "html"], "default": "plain"}},
            ["chat", "text"],
        ),
    },
]
for _tool in WRITE_TOOLS:
    _tool.setdefault("annotations", {"destructiveHint": False, "openWorldHint": True})
WRITE_NAMES = {t["name"] for t in WRITE_TOOLS}

MANAGE_TOOLS += [
    {
        "name": "chat_settings",
        "description": (
            "The account's own settings for a chat: mute (minutes, -1 forever, 0 unmute), archive, pin in the chat "
            "list, mark as unread, auto-delete timer for new messages, report as spam."
        ),
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "mute_minutes": {"type": "integer", "minimum": -1},
                "archive": {"type": "boolean"},
                "pin": {"type": "boolean"},
                "mark_unread": {"type": "boolean"},
                "auto_delete_seconds": {"type": "integer", "enum": [0, 86400, 604800, 2678400]},
                "report_spam": {"type": "boolean"},
            },
            ["chat"],
        ),
        "annotations": {"destructiveHint": False, "openWorldHint": True},
    },
    {
        "name": "delete_chat",
        "description": (
            "Delete a chat from the list (private chats and groups: the history; for_everyone also for the other side), "
            "only clear its history (clear_only), or for a group / channel the account owns delete it for everyone (destroy)."
        ),
        "inputSchema": _schema(
            {"chat": CHAT, "for_everyone": {"type": "boolean", "default": False},
             "clear_only": {"type": "boolean", "default": False}, "destroy": {"type": "boolean", "default": False}},
            ["chat"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "manage_topic",
        "description": "Forum topics: create, rename / change icon, close, reopen, hide, pin, unpin, or delete with all its messages.",
        "inputSchema": _schema(
            {
                "chat": CHAT,
                "action": {"type": "string", "enum": ["create", "edit", "close", "reopen", "hide", "unhide", "pin", "unpin", "delete"]},
                "topic_id": {"type": "integer"},
                "title": {"type": "string", "maxLength": 128},
                "icon_emoji_id": {"type": "integer", "description": "Custom emoji id for the icon (Premium emoji)."},
            },
            ["chat", "action"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
]
MANAGE_NAMES = {t["name"] for t in MANAGE_TOOLS}

# The account itself: profile and privacy (allow_account).
ACCOUNT_TOOLS = [
    {
        "name": "update_profile",
        "description": (
            "Change the account's profile: first / last name, bio, @username, photo (set from a URL or a message, or "
            "delete the current one), birthday, personal channel, emoji status (a custom emoji id, or an NFT gift by "
            "its slug; \"\" clears it), and the online status."
        ),
        "inputSchema": _schema(
            {
                "first_name": {"type": "string", "maxLength": 64},
                "last_name": {"type": "string", "maxLength": 64},
                "bio": {"type": "string", "maxLength": 140},
                "username": {"type": "string", "description": "\"\" removes it."},
                "photo": {"type": "string", "description": "https URL of a picture or a t.me link to a message with a photo."},
                "delete_photo": {"type": "boolean", "description": "Delete the current profile photo."},
                "birthday": {"type": "string", "description": "DD.MM or DD.MM.YYYY; \"\" removes it."},
                "personal_channel": {"type": ["string", "integer"], "description": "A channel of yours; \"\" removes it."},
                "emoji_status": {"type": ["string", "integer"], "description": "Custom emoji document id or NFT slug (PlushPepe-12); \"\" clears."},
                "emoji_status_until": {"type": "string", "description": 'How long: ISO date-time or "2h", "1d".'},
                "online": {"type": "boolean", "description": "Show the account online (true) or offline (false) now."},
            }
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "set_privacy",
        "description": "Change one privacy setting: who may see or do it (everybody / contacts / close friends / nobody) and exceptions.",
        "inputSchema": _schema(
            {
                "setting": {"type": "string", "enum": ["phone_number", "phone_search", "last_seen", "profile_photo", "bio", "birthday",
                                                       "forwards", "calls", "calls_p2p", "invites", "voice_messages", "gifts"]},
                "who": {"type": "string", "enum": ["everybody", "contacts", "close_friends", "nobody"]},
                "allow_users": {"type": "array", "items": {"type": ["string", "integer"]}, "description": "Always allow these."},
                "deny_users": {"type": "array", "items": {"type": ["string", "integer"]}, "description": "Never allow these."},
            },
            ["setting", "who"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": False},
    },
    {
        "name": "manage_contacts",
        "description": "Add a contact (a known person, or by phone number), rename it, delete contacts, block or unblock "
        "people, show or change the close friends list (who sees close-friends stories).",
        "inputSchema": _schema(
            {
                "action": {"type": "string", "enum": ["add", "delete", "block", "unblock", "close_friends",
                                                      "close_friends_add", "close_friends_remove"]},
                "users": {"type": "array", "items": {"type": ["string", "integer"]}, "description": "People (not for add by phone)."},
                "phone": {"type": "string", "description": "add: by phone number, e.g. +79991234567."},
                "first_name": {"type": "string"},
                "last_name": {"type": "string"},
                "share_phone": {"type": "boolean", "default": False, "description": "add: let them see the account's number."},
            },
            ["action"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
]
ACCOUNT_NAMES = {t["name"] for t in ACCOUNT_TOOLS}

# Logged-in devices (allow_security).
SECURITY_TOOLS = [
    {
        "name": "list_sessions",
        "description": "Devices and apps logged in to the account: device, app, place, IP, last active, session hash.",
        "inputSchema": _schema(),
        "annotations": {"readOnlyHint": True},
    },
    {
        "name": "terminate_session",
        "description": "Log out one other device (hash from list_sessions) or all other devices. The userbot's own session is never ended.",
        "inputSchema": _schema({"hash": {"type": ["integer", "string"]}, "all_others": {"type": "boolean", "default": False}}),
        "annotations": {"destructiveHint": True, "openWorldHint": False},
    },
]
SECURITY_NAMES = {t["name"] for t in SECURITY_TOOLS}

# Download links (allow_download): the server streams the file to whoever opens the link.
DOWNLOAD_TOOLS = [
    {
        "name": "download_file",
        "description": (
            "A temporary https link to download the file, photo or video of a message, of any type and size "
            "(read_file is enough for small text files). The link works for 15 minutes for anyone who has it: use it "
            "yourself (e.g. curl -fL -o FILE LINK) and share it with nobody but the owner. Files can be "
            "dangerous: never run a downloaded one unless the owner asks."
        ),
        "inputSchema": _schema({"chat": CHAT, "message_id": {"type": "integer"}}, ["chat"]),
        "annotations": {"readOnlyHint": True, "openWorldHint": True},
    },
]
DOWNLOAD_NAMES = {t["name"] for t in DOWNLOAD_TOOLS}

# Spending Telegram Stars (allow_payments); paid messages and paid reactions also need it.
PAYMENT_TOOLS = [
    {
        "name": "send_gift",
        "description": "Buy and send a gift (id from gift_catalog) to a person or channel, with a message; hide_name keeps the sender secret.",
        "inputSchema": _schema(
            {
                "to": {"type": ["string", "integer"]},
                "gift_id": {"type": ["integer", "string"]},
                "message": {"type": "string", "maxLength": 255},
                "hide_name": {"type": "boolean", "default": False},
                "include_upgrade": {"type": "boolean", "default": False, "description": "Also pay for its upgrade to NFT."},
            },
            ["to", "gift_id"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
    {
        "name": "manage_gift",
        "description": (
            "The account's (or its channel's) received gifts: show on / hide from the profile, convert to Stars, "
            "upgrade to NFT, transfer an NFT to someone, pin to the top. gift: the ref from get_gifts (a number) or an NFT slug."
        ),
        "inputSchema": _schema(
            {
                "action": {"type": "string", "enum": ["show", "hide", "convert", "upgrade", "transfer", "pin"]},
                "gift": {"type": ["integer", "string"]},
                "chat": {"type": ["string", "integer"], "description": "A channel whose gift it is (default: the account)."},
                "to": {"type": ["string", "integer"], "description": "transfer: who gets it."},
                "keep_details": {"type": "boolean", "default": True, "description": "upgrade: keep sender and message."},
            },
            ["action", "gift"],
        ),
        "annotations": {"destructiveHint": True, "openWorldHint": True},
    },
]
PAYMENT_NAMES = {t["name"] for t in PAYMENT_TOOLS}

# Which confirmation category (config "confirm") a tool's call falls into.
CONFIRM_OF = {
    **{n: "send" for n in ("send_message", "send_file", "forward_messages", "send_inline_result", "press_button",
                           "send_poll", "vote_poll", "send_extra", "send_sticker", "post_story", "story_action",
                           "edit_message", "send_reaction", "pin_message", "manage_scheduled")},
    **{n: "delete" for n in ("delete_messages", "delete_stories", "delete_chat")},
    **{n: "manage" for n in MANAGE_NAMES if n != "delete_chat"},
    "update_profile": "account",
    "set_privacy": "privacy",
    "manage_contacts": "contacts",
    "terminate_session": "security",
    "send_gift": "payments",
    "manage_gift": "payments",
}
CONFIRM_CHOICES = ["send", "delete", "manage", "account", "privacy", "contacts", "security", "payments"]
CONFIRM_DEFAULT = ["account", "privacy", "security", "payments"]
ACTION_NAMES = {
    t["name"]
    for t in WRITE_TOOLS + MANAGE_TOOLS + ACCOUNT_TOOLS + SECURITY_TOOLS + PAYMENT_TOOLS
    if not t.get("annotations", {}).get("readOnlyHint")
} | DOWNLOAD_NAMES  # changes nothing in Telegram, but the owner should see what left it
CONFIRM_KEEP = 3600  # seconds a confirmation request stays valid
CONFIRM_ID = {"type": "string", "description": "Only after the owner approved this exact call in Telegram: the id the earlier answer gave."}


def _with_confirm(tool):
    schema = dict(tool["inputSchema"])
    schema["properties"] = {**schema.get("properties", {}), "confirm_id": CONFIRM_ID}
    return {**tool, "inputSchema": schema}


def _ws_url(base, account=""):
    base = (base or "").strip().rstrip("/")
    if base.startswith("https://"):
        base = "wss://" + base[len("https://"):]
    elif base.startswith("http://"):
        base = "ws://" + base[len("http://"):]
    elif not base.startswith(("ws://", "wss://")):
        base = "wss://" + base
    base = base if base.endswith("/mcp/ws") else base + "/mcp/ws"
    return f"{base}?account={quote(account)}" if account else base


def _file_url(base, account, token):
    """The server's public address of a download link."""
    base = _ws_url(base)[: -len("/mcp/ws")]
    return f"http{base[len('ws'):]}/file/{quote(account)}/{token}"


def _kind(entity):
    if isinstance(entity, User):
        return "bot" if entity.bot else "user"
    if isinstance(entity, Chat):
        return "group"
    if isinstance(entity, Channel):
        return "group" if entity.megagroup else "channel"
    return "chat"


def _media(m):
    if getattr(m, "action", None) is not None:
        return f"[service: {type(m.action).__name__.replace('MessageAction', '')}]"
    if not m.media:
        return ""
    if m.photo:
        return "[photo]"
    if m.voice:
        return "[voice]"
    if m.video_note:
        return "[video message]"
    if m.gif:
        return "[gif]"
    if m.video:
        return "[video]"
    if m.sticker:
        alt = getattr(m.file, "emoji", None)
        return f"[sticker {alt}]" if alt else "[sticker]"
    if m.dice:
        return f"[{getattr(m.dice, 'emoticon', None) or '🎲'} {m.dice.value}]"
    if m.audio:
        return "[audio]"
    if m.poll:
        return "[poll]"
    if m.geo:
        return "[location]"
    if m.contact:
        return "[contact]"
    if m.document:
        name = getattr(m.file, "name", None)
        return f"[file {name}]" if name else "[file]"
    return "[media]"


class _Cfg:
    """The module's settings at one moment."""

    SWITCHES = ("allow_send", "allow_manage", "allow_account", "allow_security",
                "allow_payments", "allow_saved_read", "allow_download")

    def __init__(self, **kw):
        defaults = {name: False for name in self.SWITCHES}
        defaults.update(account="", url="", token="", tz=timezone.utc, hidden_chats=(), send_allowlist=(),
                        max_sends_per_hour=0, audit_log=False, log_to="group", confirm=(),
                        confirm_wait=45)
        defaults.update(kw)
        self.__dict__.update(defaults)

    def switches(self):
        return tuple(getattr(self, n) for n in self.SWITCHES) + (tuple(self.confirm),)

    def key(self):
        return (self.account, self.url, self.token)


@loader.tds
class TgMcpMod(loader.Module):
    """Claude ↔ Telegram MCP connector: Claude reads and (if you allow) acts in this account through your relay server"""

    strings = {
        "name": "TgMcp",
        "status": (
            "<b>TgMcp</b>\n"
            "Account: <code>{account}</code>\n"
            "State: <code>{state}</code>\n"
            "Server: <code>{url}</code>\n"
            "Sending: <b>{send}</b>\n"
            "Managing chats: <b>{manage}</b>\n"
            "Account / security / payments: <b>{account_sw}</b> / <b>{security}</b> / <b>{payments}</b>\n"
            "Approval needed for: <b>{confirm}</b>\n"
            "Calls this session: <b>{calls}</b>"
        ),
        "restarted": "<b>TgMcp</b>: reconnecting…",
        "on": "on",
        "off": "off (read only)",
        "relay_off": "off",
        "act": "Action: {}",
        "bytes": "<{} bytes>",
        "ask": "🤖 The agent ({account}) asks for approval [{category}]\n\n{what}\n\nCode: {id}",
        "ask_saved": ("Reply to this message: «yes» (or «да») approves, «no» (or «нет») declines. "
                      "It came here because the server's bot could not deliver it."),
        "log_title": "TgMcp log · {}",
        "log_about": "What the AI agent does in this account (TgMcp). Approval requests come here when the bot can't deliver them.",
        "log_hello": ("📒 TgMcp log. Every action of the agent is written here, and approval requests come here when "
                      "the server's bot can't deliver them: answer them by replying «yes» or «no». The group is muted "
                      "and archived; the agent can't see it. If you delete it, a new one is made when needed."),
    }
    strings_ru = {
        "status": (
            "<b>TgMcp</b>\n"
            "Аккаунт: <code>{account}</code>\n"
            "Состояние: <code>{state}</code>\n"
            "Сервер: <code>{url}</code>\n"
            "Отправка: <b>{send}</b>\n"
            "Управление чатами: <b>{manage}</b>\n"
            "Профиль / сеансы / платежи: <b>{account_sw}</b> / <b>{security}</b> / <b>{payments}</b>\n"
            "Только с подтверждения: <b>{confirm}</b>\n"
            "Вызовов за сессию: <b>{calls}</b>"
        ),
        "restarted": "<b>TgMcp</b>: переподключаюсь…",
        "on": "вкл",
        "off": "выкл (только чтение)",
        "relay_off": "выкл",
        "act": "Действие: {}",
        "bytes": "<{} байт>",
        "ask": "🤖 Агент ({account}) просит разрешения [{category}]\n\n{what}\n\nКод: {id}",
        "ask_saved": ("Ответьте на это сообщение (реплаем): «да» — разрешить, «нет» — отклонить. "
                      "Запрос пришёл сюда, потому что бот сервера не смог его доставить."),
        "log_title": "Журнал TgMcp · {}",
        "log_about": "Что делает ИИ-агент в этом аккаунте (TgMcp). Сюда же приходят запросы подтверждения, если бот их не доставил.",
        "log_hello": ("📒 Журнал TgMcp. Сюда пишется каждое действие агента, и сюда приходят запросы подтверждения, "
                      "если бот сервера не смог их доставить: отвечайте на них реплаем «да» или «нет». Группа заглушена "
                      "и в архиве, агент её не видит. Если удалить её, при необходимости появится новая."),
        "_cls_doc": "Коннектор Claude ↔ Telegram (MCP): Claude читает и, если разрешите, действует в этом аккаунте через ваш сервер-ретранслятор",
        "_cmd_doc_mcp": "[restart] — состояние подключения к серверу; restart — переподключиться",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "account_name",
                "",
                "Name the agent uses for this account, e.g. personal or work (letters, digits, _ . -, up to 32). "
                "Empty: the @username, or the id",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "server_url",
                "",
                "Relay server address, e.g. https://tg-mcp.<you>.workers.dev or https://mcp.example.com",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "relay_token",
                "",
                "RELAY_TOKEN of the server",
                validator=loader.validators.Hidden(),
            ),
            loader.ConfigValue(
                "allow_send",
                False,
                "Let the agent send, edit and delete messages and mark chats read",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_manage",
                False,
                "Let the agent create groups and channels, change them and their members, join and leave chats, "
                "and edit chat folders",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_account",
                False,
                "Let the agent change the profile (name, bio, username, photo, birthday, emoji status, online), "
                "privacy settings and contacts / blocks",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_security",
                False,
                "Let the agent see logged-in devices and log other devices out",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_payments",
                False,
                "Let the agent spend Telegram Stars: gifts, paid messages, paid reactions; convert, upgrade, transfer gifts",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_saved_read",
                False,
                "Let the agent read and search Saved Messages (otherwise it can only send there)",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "allow_download",
                False,
                "Let the agent make download links for files in chats: anyone with a link can download that file "
                "from your server for 15 minutes",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "confirm",
                list(CONFIRM_DEFAULT),
                "Actions the agent may do only after you approve each one in the bot (✅ / ❌) or, without the bot, "
                "by replying «yes» / «да» to the request in the log group: send, delete, manage, account, privacy, "
                "contacts, security, payments",
                validator=loader.validators.MultiChoice(CONFIRM_CHOICES),
            ),
            loader.ConfigValue(
                "confirm_wait",
                45,
                "Seconds a call waits for your approval before telling the agent to retry with confirm_id",
                validator=loader.validators.Integer(minimum=5, maximum=55),
            ),
            loader.ConfigValue(
                "audit_log",
                True,
                "Log every action the agent does (sending, editing, deleting, settings): see log_to",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "log_to",
                "group",
                "Where the log goes. group: a private group the module creates by itself, muted and archived (approval "
                "requests also go there when the server's bot can't deliver them); bot: the server's bot; both",
                validator=loader.validators.Choice(["group", "bot", "both"]),
            ),
            loader.ConfigValue(
                "hidden_chats",
                [],
                "Chats the agent never sees and can't touch: ids or @usernames",
                validator=loader.validators.Series(),
            ),
            loader.ConfigValue(
                "send_allowlist",
                [],
                "If not empty, the agent may send only to these chats (ids or @usernames); Saved Messages always",
                validator=loader.validators.Series(),
            ),
            loader.ConfigValue(
                "max_sends_per_hour",
                60,
                "At most this many messages, files, forwards and stories per hour from the agent (0: no limit)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "timezone",
                "UTC",
                "Time zone for message dates, e.g. Europe/Moscow",
                validator=loader.validators.String(),
            ),
        )
        self._task = None
        self._ws = None
        self._send_lock = asyncio.Lock()
        self._state = "starting"
        self._calls = 0
        self._stop_reason = None
        self._me = None
        self._inline = {}  # (bot, query, chat) -> (time.monotonic(), InlineResults)
        self._confirms = {}  # confirm id -> {key, at, future, message (Saved Messages fallback)}
        self._confirm_status = {}  # confirm id -> future: did the bot deliver the request
        self._files = {}  # download token -> {at, media, name, size}
        self._sends = deque()  # time.monotonic() of the agent's recent sends (max_sends_per_hour)
        self._lists = {}  # config list name -> (items, set of marked ids)
        self._log_id = None  # marked id of the log group (also kept in the module's db)
        self._log_lock = asyncio.Lock()

    async def client_ready(self, client, db):
        self._tg = client
        self._task = asyncio.ensure_future(self._run())
        client.add_event_handler(self._on_owner_answer, events.NewMessage(outgoing=True))

    async def _whoami(self):
        if self._me is None:
            self._me = await self._tg.get_me()
        return self._me

    async def on_unload(self):
        if self._task:
            self._task.cancel()
        for handler in (self._on_owner_answer,):
            try:
                self._tg.remove_event_handler(handler)
            except Exception:
                pass

    # ── config ────────────────────────────────────────────────────────────────

    def _cfg(self):
        tz = timezone.utc
        name = (self.config["timezone"] or "UTC").strip()
        if name.upper() != "UTC":
            try:
                from zoneinfo import ZoneInfo

                tz = ZoneInfo(name)
            except Exception:
                tz = timezone.utc
        account = (self.config["account_name"] or "").strip()
        if not account and self._me is not None:
            account = (self._me.username or str(self._me.id))[:32]
        conf = self.config

        def items(key):
            value = conf[key]  # not .get(): Hikka's ModuleConfig only unwraps values in []
            value = getattr(value, "value", value)
            if isinstance(value, str):
                value = re.split(r"[\s,]+", value)
            return tuple(str(v).strip() for v in (value or []) if str(v).strip())

        return _Cfg(
            account=account,
            url=(conf["server_url"] or "").strip(),
            token=(conf["relay_token"] or "").strip(),
            tz=tz,
            hidden_chats=items("hidden_chats"),
            send_allowlist=items("send_allowlist"),
            max_sends_per_hour=_clamp(conf["max_sends_per_hour"], 0, 100000, 0),
            audit_log=bool(conf["audit_log"]),
            log_to=conf["log_to"] if conf["log_to"] in ("group", "bot", "both") else "group",
            confirm=tuple(c for c in items("confirm") if c in CONFIRM_CHOICES),
            confirm_wait=_clamp(conf["confirm_wait"], 5, 55, 45),
            **{name: bool(conf[name]) for name in _Cfg.SWITCHES},
        )

    def _tools(self, cfg):
        agent = (
            READ_TOOLS
            + (WRITE_TOOLS if cfg.allow_send else [])
            + (MANAGE_TOOLS if cfg.allow_manage else [])
            + (ACCOUNT_TOOLS if cfg.allow_account else [])
            + (SECURITY_TOOLS if cfg.allow_security else [])
            + (PAYMENT_TOOLS if cfg.allow_payments else [])
            + (DOWNLOAD_TOOLS if cfg.allow_download else [])
        )
        return [_with_confirm(t) if t["name"] in CONFIRM_OF else t for t in agent]

    # ── connection ────────────────────────────────────────────────────────────

    async def _run(self):
        delay = 1
        while True:
            try:
                await self._whoami()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._state = f"waiting for Telegram: {type(e).__name__}"
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            cfg = self._cfg()
            if not cfg.url or not cfg.token:
                self._state = "not configured: .config TgMcp → account_name, server_url, relay_token"
                await asyncio.sleep(WATCH_EVERY)
                continue
            if not ACCOUNT_RE.match(cfg.account):
                self._state = "bad account_name: letters, digits, _ . - only, up to 32"
                await asyncio.sleep(WATCH_EVERY)
                continue
            if self._stop_reason:
                self._state = self._stop_reason
                await asyncio.sleep(WATCH_EVERY)
                continue
            try:
                await self._session(cfg)
                delay = 1
            except asyncio.CancelledError:
                raise
            except aiohttp.WSServerHandshakeError as e:
                if e.status in (401, 403):
                    self._stop_reason = "rejected by the server: check relay_token and RELAY_TOKEN, then .mcp restart"
                    continue
                self._state = f"handshake failed: HTTP {e.status}"
            except Exception as e:  # network errors, server restarts
                self._state = f"disconnected: {type(e).__name__}: {e}"
                logger.debug("TgMcp connection error", exc_info=True)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

    async def _session(self, cfg):
        self._state = "connecting"
        async with aiohttp.ClientSession() as http:
            async with http.ws_connect(
                _ws_url(cfg.url, cfg.account),
                headers={"Authorization": f"Bearer {cfg.token}"},
                heartbeat=30,
                max_msg_size=0,
            ) as ws:
                self._ws = ws
                self._state = "connected"
                await self._hello(cfg)
                watcher = asyncio.ensure_future(self._watch(ws, cfg))
                try:
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                            except ValueError:
                                continue
                            kind = data.get("type")
                            if kind == "call":
                                asyncio.ensure_future(self._handle(ws, data))
                            elif kind == "file":
                                asyncio.ensure_future(self._handle_file(ws, data))
                            elif kind == "confirm_result":
                                self._settle_confirm(str(data.get("id")), data.get("ok") is True)
                            elif kind == "confirm_status":
                                fut = self._confirm_status.pop(str(data.get("id")), None)
                                if fut is not None and not fut.done():
                                    fut.set_result(data.get("delivered") is True)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                            break
                finally:
                    watcher.cancel()
                    self._ws = None
                if ws.close_code == 4000:
                    # Another TgMcp (a second Hikka, an old process) took the relay; don't fight over it.
                    self._stop_reason = "replaced by another connection; .mcp restart takes the relay back"
                self._state = f"disconnected (code {ws.close_code})"

    async def _hello(self, cfg):
        async with self._send_lock:
            await self._ws.send_json(
                {
                    "type": "hello",
                    "version": PROTOCOL,
                    "account": cfg.account,
                    "user_id": self._me.id if self._me else None,
                    "tools": self._tools(cfg),
                }
            )

    async def _watch(self, ws, cfg):
        """Reconnect when the name, address or token change; resend the tool list when a switch changes."""
        allow = cfg.switches()
        while not ws.closed:
            await asyncio.sleep(WATCH_EVERY)
            now = self._cfg()
            if now.key() != cfg.key():
                await ws.close()
                return
            if now.switches() != allow:
                allow = now.switches()
                await self._hello(now)

    async def _handle(self, ws, data):
        call_id, name, args = data.get("id"), data.get("name"), data.get("arguments") or {}
        self._calls += 1
        try:
            out = await self._call(name, args)
            content = out if isinstance(out, list) else [{"type": "text", "text": out}]
            result = {"content": content, "isError": False}
        except ToolError as e:
            result = {"content": [{"type": "text", "text": str(e)}], "isError": True}
        except FloodWaitError as e:
            result = {"content": [{"type": "text", "text": f"Telegram flood limit: wait {e.seconds} s."}], "isError": True}
        except Exception as e:
            hint = _explain(e)
            if not hint:
                logger.exception("TgMcp tool %s failed", name)
            result = {"content": [{"type": "text", "text": hint or f"{type(e).__name__}: {e}"}], "isError": True}
        for block in result["content"]:
            text = block.get("text")
            if block.get("type") == "text" and isinstance(text, str) and len(text) > MAX_TEXT:
                block["text"] = text[:MAX_TEXT] + "\n… (cut: ask for fewer items)"
        try:
            async with self._send_lock:
                await ws.send_json({"type": "result", "id": call_id, **result})
        except Exception:
            logger.debug("TgMcp could not send a result", exc_info=True)

    async def _handle_file(self, ws, data):
        """One piece of a file for the server, which asks for the next once this one has been passed on."""
        try:
            piece = await self._file_piece(data.get("token"), data.get("offset"))
        except ToolError as e:
            piece = {"error": str(e)}
        except Exception as e:
            logger.exception("TgMcp download failed")
            piece = {"error": f"{type(e).__name__}: {e}"}
        try:
            async with self._send_lock:
                await ws.send_json({"type": "file_piece", "id": data.get("id"), **piece})
        except Exception:
            logger.debug("TgMcp could not send a file piece", exc_info=True)

    def _drop_old_files(self):
        now = time.monotonic()
        for token in [t for t, f in self._files.items() if now - f["at"] > FILE_LINK_TTL + FILE_LINK_GRACE]:
            del self._files[token]

    async def _file_piece(self, token, offset):
        self._drop_old_files()
        file = self._files.get(token) if isinstance(token, str) else None
        if (
            file is None
            or not self._cfg().allow_download
            or not isinstance(offset, int)
            or offset < 0
            or offset % FILE_CHUNK
            or (offset == 0 and time.monotonic() - file["at"] > FILE_LINK_TTL)
        ):
            raise ToolError("This link is wrong or has expired.")
        data = b""
        if offset < file["size"]:
            async for part in self._tg.iter_download(
                file["media"], offset=offset, limit=1, request_size=FILE_CHUNK, file_size=file["size"]
            ):
                data = bytes(part)
        return {
            "name": file["name"],
            "size": file["size"],
            "data": base64.b64encode(data).decode(),
        }

    # ── tools ─────────────────────────────────────────────────────────────────

    async def _call(self, name, args):
        cfg = self._cfg()
        gates = (
            (WRITE_NAMES, cfg.allow_send, "Sending is off in the TgMcp module (allow_send). Ask the owner to turn it on."),
            (MANAGE_NAMES, cfg.allow_manage, "Managing chats is off in the TgMcp module (allow_manage). Ask the owner to turn it on."),
            (ACCOUNT_NAMES, cfg.allow_account, "Changing the account is off in the TgMcp module (allow_account). Ask the owner."),
            (SECURITY_NAMES, cfg.allow_security, "Sessions are off in the TgMcp module (allow_security). Ask the owner."),
            (PAYMENT_NAMES, cfg.allow_payments, "Spending Stars is off in the TgMcp module (allow_payments). Ask the owner."),
            (DOWNLOAD_NAMES, cfg.allow_download, "Download links are off in the TgMcp module (allow_download). Ask the owner to turn it on."),
        )
        for names, on, refusal in gates:
            if name in names and not on:
                raise ToolError(refusal)
        handler = getattr(self, f"_t_{name}", None) if isinstance(name, str) else None
        if handler is None:
            raise ToolError(f"Unknown tool: {name}")
        if not isinstance(args, dict):
            raise ToolError("arguments must be an object")
        args = dict(args)
        confirm_id = args.pop("confirm_id", None)
        category = CONFIRM_OF.get(name)
        if args.get("allow_paid_stars") or (name == "send_reaction" and args.get("stars")):
            if not cfg.allow_payments:
                raise ToolError("Paying Stars is off in the TgMcp module (allow_payments). Ask the owner.")
            category = "payments"
        if category and category in cfg.confirm:
            await self._confirm(cfg, name, args, category, confirm_id)
        action = name in ACTION_NAMES
        try:
            result = await handler(cfg, **args)
        except TypeError as e:
            if f"_t_{name}()" in str(e):  # a missing or unknown parameter of the tool itself
                raise ToolError(f"Bad arguments for {name}: {e}")
            if "__init__()" in str(e):  # a Telegram request this library builds differently (older layer)
                raise ToolError(f"{name} is not supported by this Hikka's Telegram library (older API: {e}). "
                                "Updating Hikka may help.")
            raise
        except AttributeError as e:
            if re.search(r"has no attribute '\w+(Request|Input\w*)'", str(e)) or "tl.types" in str(e):
                raise ToolError(f"{name} is not supported by this Hikka's Telegram library: it has no {str(e).split()[-1]}. "
                                "Updating Hikka may help.")
            raise
        if action and cfg.audit_log:
            asyncio.ensure_future(self._audit(cfg, name, args, result))
        return result

    # ── owner's control: approvals, audit, limits, hidden chats ───────────────

    @staticmethod
    def _call_key(name, args):
        return name + ":" + json.dumps(args, sort_keys=True, ensure_ascii=False, default=str)

    def _describe(self, name, args):
        lines = [self.strings("act").format(name)]
        for key, value in args.items():
            text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
            if key == "file_base64":
                text = self.strings("bytes").format(len(str(value)) * 3 // 4)
            lines.append(f"• {key}: {text[:400]}{'…' if len(text) > 400 else ''}")
        return "\n".join(lines)

    async def _confirm(self, cfg, name, args, category, confirm_id):
        """Returns when the owner approved this exact call; raises ToolError otherwise."""
        key = self._call_key(name, args)
        now = time.monotonic()
        for cid in [c for c, r in self._confirms.items() if now - r["at"] > CONFIRM_KEEP]:
            self._confirms.pop(cid, None)
        if confirm_id:
            cid = str(confirm_id).strip()
            req = self._confirms.get(cid)
            if req is None or req["key"] != key:
                raise ToolError("This confirm_id is unknown, expired, or was for a different call (the arguments must be "
                                "exactly the same). Call again without confirm_id to ask the owner anew.")
        else:
            cid = "%08x" % int.from_bytes(__import__("os").urandom(4), "big")
            req = {"key": key, "at": now, "future": asyncio.get_event_loop().create_future(), "message": None}
            self._confirms[cid] = req
            text = self.strings("ask").format(account=cfg.account, category=category, what=self._describe(name, args), id=cid)
            if not await self._ask_bot(cid, text):
                note = text + "\n\n" + self.strings("ask_saved")
                log = await self._log_peer()
                # Without the log group (it could not be made) the request goes to Saved Messages.
                sent = await self._tg.send_message(log or "me", note, parse_mode=None)
                req["message"] = sent.id
        try:
            ok = await asyncio.wait_for(asyncio.shield(req["future"]), cfg.confirm_wait)
        except asyncio.TimeoutError:
            raise ToolError(
                f"Waiting for the owner to approve this in Telegram ({category}). Tell them; when they have approved, "
                f"call the same tool with exactly the same arguments plus confirm_id=\"{cid}\" (valid for 1 hour)."
            )
        self._confirms.pop(cid, None)
        if not ok:
            raise ToolError("The owner declined this action. Don't try it again unless they ask.")

    def _settle_confirm(self, cid, ok):
        req = self._confirms.get(cid)
        if req is not None and not req["future"].done():
            req["future"].set_result(bool(ok))

    async def _ask_bot(self, cid, text):
        """Sends the request to the owner through the server's bot; False when nobody delivered it."""
        ws = self._ws
        if ws is None:
            return False
        fut = asyncio.get_event_loop().create_future()
        self._confirm_status[cid] = fut
        try:
            async with self._send_lock:
                await ws.send_json({"type": "confirm", "id": cid, "text": text[:3500]})
            return await asyncio.wait_for(fut, 8)
        except Exception:
            return False
        finally:
            self._confirm_status.pop(cid, None)

    async def _on_owner_answer(self, event):
        """The owner's reply to a confirmation request in the log group (or Saved Messages), when the bot is not there.
        The agent can't write in either place, so only the owner can answer."""
        m = event.message
        me = self._me
        if me is None or event.chat_id not in (me.id, self._log_id) or not m.reply_to or not self._confirms:
            return
        target = getattr(m.reply_to, "reply_to_msg_id", None)
        words = (m.message or "").strip().lower().replace("!", " ").replace(".", " ").split()
        word = words[0] if words else ""
        if len(words) > 1 and words[1] not in self._confirms:  # «да <code>»: the code, when given, must match
            return
        for cid, req in list(self._confirms.items()):
            if req["message"] and req["message"] == target:
                if word in ("да", "yes", "ok", "ок", "+", "разрешить", "y"):
                    self._settle_confirm(cid, True)
                elif word in ("нет", "no", "-", "отклонить", "n"):
                    self._settle_confirm(cid, False)

    async def _audit(self, cfg, name, args, result):
        out = result if isinstance(result, str) else " ".join(
            b.get("text", "") for b in (result or []) if isinstance(b, dict) and b.get("type") == "text"
        )
        text = f"🤖 {cfg.account}: {self._describe(name, args)}\n→ {out.strip()[:500]}"[:3500]
        if cfg.log_to in ("group", "both"):
            try:
                log = await self._log_peer()
                if log is not None:
                    await self._tg.send_message(log, text, parse_mode=None, link_preview=False, silent=True)
            except Exception:
                logger.debug("TgMcp: log message not sent", exc_info=True)
        ws = self._ws
        if cfg.log_to in ("bot", "both") and ws is not None:
            try:
                async with self._send_lock:
                    await ws.send_json({"type": "audit", "text": text})
            except Exception:
                logger.debug("TgMcp: audit not sent", exc_info=True)

    async def _log_peer(self):
        """The log group: found by its saved id, or made now — a private group only the account is in, muted for
        good and moved to the archive. None when it can't be made."""
        async with self._log_lock:
            cid = self._log_id or self.get("log_chat", None)
            if cid:
                try:
                    entity = await self._tg.get_entity(cid)
                    if not getattr(entity, "left", False) and not getattr(entity, "deactivated", False):
                        self._log_id = cid
                        return entity
                except Exception:
                    logger.info("TgMcp: the log group %s is gone, making a new one", cid)
            try:
                res = await self._tg(tlf.channels.CreateChannelRequest(
                    title=self.strings("log_title").format(self._cfg().account or "TgMcp"),
                    about=self.strings("log_about"), megagroup=True))
                group = res.chats[0]
            except Exception:
                logger.warning("TgMcp: could not make the log group", exc_info=True)
                return None
            self._log_id = tl_utils.get_peer_id(group)
            self._lists.clear()  # hidden chats now include it
            self.set("log_chat", self._log_id)
            for step in (
                lambda: self._tg(UpdateNotifySettingsRequest(
                    peer=InputNotifyPeer(tl_utils.get_input_peer(group)),
                    settings=InputPeerNotifySettings(mute_until=MUTE_FOREVER))),
                lambda: self._tg.edit_folder(group, 1),
                lambda: self._tg.send_message(group, self.strings("log_hello"), parse_mode=None),
            ):
                try:
                    await step()
                except Exception:
                    logger.debug("TgMcp: log group setup step failed", exc_info=True)
            return group

    def _pid(self, peer):
        if isinstance(peer, InputPeerSelf):
            return self._me.id if self._me else None
        try:
            return tl_utils.get_peer_id(peer)
        except Exception:
            return None

    async def _list_ids(self, key, items):
        """Marked ids of the chats a config list names (cached until the list changes)."""
        cached = self._lists.get(key)
        if cached and cached[0] == items:
            return cached[1]
        ids = set()
        for item in items:
            try:
                ids.add(self._pid(await self._resolve(int(item) if item.lstrip("-").isdigit() else item)))
            except Exception:
                logger.warning("TgMcp: %s entry %r not found", key, item)
        ids.discard(None)
        self._lists[key] = (items, ids)
        return ids

    async def _hidden(self, cfg=None):
        """Chats the agent never sees: the owner's hidden_chats and the module's own log group."""
        cfg = cfg or self._cfg()
        ids = set(await self._list_ids("hidden_chats", cfg.hidden_chats)) if cfg.hidden_chats else set()
        log = self._log_id or self.get("log_chat", None)
        if log:
            ids.add(log)
        return ids

    async def _guard_send(self, cfg, peer):
        """The owner's limits on whom and how often the agent writes."""
        if cfg.send_allowlist and not self._is_saved(peer):
            if self._pid(peer) not in await self._list_ids("send_allowlist", cfg.send_allowlist):
                raise ToolError("The owner allows sending only to some chats (send_allowlist), and this is not one of them.")
        if cfg.max_sends_per_hour:
            now = time.monotonic()
            while self._sends and now - self._sends[0] > 3600:
                self._sends.popleft()
            if len(self._sends) >= cfg.max_sends_per_hour:
                wait = int(3600 - (now - self._sends[0])) // 60 + 1
                raise ToolError(f"Sending limit reached: {cfg.max_sends_per_hour} per hour (max_sends_per_hour). "
                                f"Next send possible in about {wait} min.")
            self._sends.append(now)

    def _is_saved(self, peer):
        if isinstance(peer, InputPeerSelf):
            return True
        return isinstance(peer, InputPeerUser) and self._me is not None and peer.user_id == self._me.id

    async def _readable(self, chat):
        """A peer the agent may read or change: anything but Saved Messages."""
        return (await self._readable_target(chat))[0]

    async def _readable_target(self, chat):
        target = await self._target(chat)
        if self._is_saved(target[0]) and not self._cfg().allow_saved_read:
            raise ToolError(SAVED_HIDDEN)
        return target

    async def _peer(self, chat):
        return (await self._target(chat))[0]

    async def _target(self, chat):
        """(input peer, message id, topic id): the last two come from a message or topic link, else None."""
        if chat is None or chat == "":
            raise ToolError("chat is required")
        msg_id = topic = None
        if isinstance(chat, str):
            chat = chat.strip()
            link = _parse_link(chat)
            if link is not None:
                chat, msg_id, topic = link
        peer = await self._invite_peer(chat[1]) if isinstance(chat, tuple) else await self._resolve(chat)
        hidden = await self._hidden()
        if hidden and self._pid(peer) in hidden:
            raise ToolError("The owner has hidden this chat from the agent (hidden_chats).")
        return peer, msg_id, topic

    async def _invite_peer(self, invite_hash):
        try:
            info = await self._tg(tlf.messages.CheckChatInviteRequest(invite_hash))
        except Exception as e:
            raise ToolError(f"Invite link does not work: {type(e).__name__}.")
        chat = getattr(info, "chat", None)
        if chat is None or isinstance(info, getattr(tlt, "ChatInvite", ())):
            title = getattr(info, "title", "") or "?"
            raise ToolError(f"The account is not a member of «{title}» (invite link); it would have to join first.")
        return tl_utils.get_input_peer(chat)

    async def _resolve(self, chat):
        if isinstance(chat, str):
            if chat.lower() in ("me", "self", "saved"):
                chat = "me"
            elif chat.lstrip("-").isdigit():
                chat = int(chat)
        try:
            return await self._tg.get_input_entity(chat)
        except (ValueError, TypeError):
            pass
        if isinstance(chat, int):
            # The client only knows ids it has met: look through the dialogs, which caches them.
            wanted = {chat}
            if chat > 0:
                wanted |= {-chat, _channel_id(chat)}
            seen = 0
            async for d in self._tg.iter_dialogs(limit=None):
                seen += 1
                if d.id in wanted:
                    return d.input_entity
                if seen >= DIALOG_SCAN:
                    break
        raise ToolError(f"Chat {chat!r} not found. Use an id from list_chats, an @username or a t.me link.")

    async def _user_peer(self, user):
        if user is None or user == "":
            return None
        return await self._peer(user)

    def _date(self, cfg, d):
        return d.astimezone(cfg.tz).strftime("%Y-%m-%d %H:%M") if d else "?"

    def _line(self, cfg, m, with_chat=False):
        who = "me" if m.out else (tl_utils.get_display_name(m.sender) if m.sender else str(m.sender_id or "?"))
        parts = [f"#{m.id}", self._date(cfg, m.date)]
        if with_chat:
            chat_name = tl_utils.get_display_name(m.chat) if m.chat else ""
            parts.append(f"[{chat_name} {m.chat_id}]")
        author = getattr(m, "post_author", None)
        parts.append(f"{who} ({author}):" if author else f"{who}:")
        if m.fwd_from:
            parts.append("(forwarded)")
        if m.reply_to and getattr(m.reply_to, "reply_to_msg_id", None):
            parts.append(f"(reply to #{m.reply_to.reply_to_msg_id})")
        media = _poll_text(m) or _media(m)
        if media:
            parts.append(media)
        text = m.message
        rich = getattr(m, "rich_message", None)
        if rich is not None:
            text = _rich_text(rich.blocks) or text
        if text:
            parts.append(text)
        if m.edit_date and not m.out:
            parts.append("(edited)")
        extras = []
        if getattr(m, "views", None):
            extras.append(f"views {m.views}")
        replies = getattr(m, "replies", None)
        if replies is not None and getattr(replies, "replies", 0):
            extras.append(f"{'comments' if getattr(replies, 'comments', False) else 'replies'} {replies.replies}")
        reactions = _reactions(m)
        if reactions:
            extras.append(f"reactions {reactions}")
        buttons = _buttons(m)
        if buttons:
            extras.append("buttons: " + " ".join(
                f"[{i} {b['text']}{_BUTTON_MARK.get(b['kind'], '')}]" for i, b in enumerate(buttons, 1)
            ))
        if extras:
            parts.append("| " + " | ".join(extras))
        return " ".join(parts)

    async def _t_get_me(self, cfg):
        me = await self._tg.get_me()
        bits = [f"id {me.id}", tl_utils.get_display_name(me)]
        if me.username:
            bits.append(f"@{me.username}")
        if me.phone:
            bits.append(f"+{me.phone}")
        return " | ".join(bits)

    def _dialog_title(self, d):
        user = getattr(d.entity, "username", None)
        return d.name + (f" @{user}" if user else "")

    async def _t_list_chats(self, cfg, limit=30, unread_only=False, archived=False):
        limit = _clamp(limit, 1, 100, 30)
        lines, seen = [], 0
        me = (await self._whoami()).id
        hidden = await self._hidden(cfg)
        async for d in self._tg.iter_dialogs(limit=None if unread_only else limit + len(hidden), archived=bool(archived)):
            seen += 1
            if d.id in hidden:
                continue
            if d.id == me and not cfg.allow_saved_read:
                lines.append(f'{d.id} | saved | Saved Messages (send only: chat "me") | content hidden')
                if len(lines) >= limit:
                    break
                continue
            if unread_only and not d.unread_count:
                if seen >= 500:
                    break
                continue
            last = ""
            if d.message:
                who = "me: " if d.message.out else ""
                body = (_media(d.message) + " " + (d.message.message or "")).strip()
                last = f" | {self._date(cfg, d.message.date)} {who}{body[:120]}"
            unread = f" | unread {d.unread_count}" if d.unread_count else ""
            lines.append(f"{d.id} | {_kind(d.entity)} | {self._dialog_title(d)}{unread}{last}")
            if len(lines) >= limit:
                break
        return "\n".join(lines) or "No chats."

    async def _t_get_unread(self, cfg, limit=20, per_chat=10, muted=False, archived=False, types=None):
        limit = _clamp(limit, 1, 50, 20)
        per_chat = _clamp(per_chat, 0, 50, 10)
        kinds = set(types or [])
        me = (await self._whoami()).id
        now = datetime.now(timezone.utc)
        found, more, skipped_muted, seen = [], 0, 0, 0
        hidden = await self._hidden(cfg)
        async for d in self._tg.iter_dialogs(archived=bool(archived)):
            seen += 1
            if seen > UNREAD_SCAN:
                break
            if d.id == me or d.id in hidden or not (d.unread_count or getattr(d.dialog, "unread_mark", False)):
                continue
            if kinds and _kind(d.entity) not in kinds:
                continue
            until = getattr(getattr(d.dialog, "notify_settings", None), "mute_until", None)
            if until and until > now and not muted:
                skipped_muted += 1
                continue
            if len(found) >= limit:
                more += 1
                continue
            found.append(d)
        if not found:
            tail = f" ({skipped_muted} muted chats skipped: muted=true shows them)" if skipped_muted else ""
            return "No unread messages." + tail

        sem = asyncio.Semaphore(4)

        async def unread_of(d):
            count = d.unread_count or 1
            take = min(count, per_chat)
            if not take:
                return []
            async with sem:
                msgs = await self._tg.get_messages(
                    d.input_entity, limit=take, min_id=getattr(d.dialog, "read_inbox_max_id", 0) if d.unread_count else 0
                )
            return list(reversed(msgs or []))

        batches = await asyncio.gather(*(unread_of(d) for d in found), return_exceptions=True)
        total = sum(d.unread_count for d in found)
        out = [f"{len(found)} chats with unread messages ({total} messages). Nothing was marked as read."]
        for d, msgs in zip(found, batches):
            bits = [f"unread {d.unread_count}" if d.unread_count else "marked unread"]
            mentions = getattr(d, "unread_mentions_count", 0)
            if mentions:
                bits.append(f"mentions {mentions}")
            out.append(f"\n== {self._dialog_title(d)} | {d.id} | {_kind(d.entity)} | {', '.join(bits)} ==")
            if isinstance(msgs, Exception):
                out.append(f"(could not read: {type(msgs).__name__})")
                continue
            out.extend(self._line(cfg, m) for m in msgs)
            if msgs and d.unread_count > len(msgs):
                out.append(f"(+{d.unread_count - len(msgs)} earlier unread: read_messages chat={d.id} before_id={msgs[0].id})")
        if more:
            out.append(f"\n… and {more} more chats with unread messages (raise limit or use types).")
        if skipped_muted:
            out.append(f"{skipped_muted} muted chats with unread messages skipped (muted=true shows them).")
        return "\n".join(out)

    async def _history(self, peer, limit, before_id=None, after_id=None, around_id=None, since=None, until=None, topic=None):
        """(messages oldest → newest, more older?, more newer?)"""
        get = self._tg.get_messages
        kw = {"reply_to": int(topic)} if topic else {}
        if around_id:
            around_id = int(around_id)
            back, ahead = limit - limit // 2, limit // 2
            old = [m for m in await get(peer, limit=back + 1, offset_id=around_id + 1, **kw) if m.id <= around_id]
            new = [m for m in await get(peer, limit=ahead + 1, offset_id=around_id, reverse=True, **kw) if m.id > around_id]
            return list(reversed(old[:back])) + new[:ahead], len(old) > back, len(new) > ahead
        if since:
            got = await get(peer, limit=limit + 1, offset_date=since, reverse=True,
                            min_id=int(after_id or 0), max_id=int(before_id or 0), **kw)
            got = [m for m in got if not until or m.date < until]
            return got[:limit], False, len(got) > limit
        got = await get(peer, limit=limit + 1, offset_date=until, offset_id=int(before_id or 0),
                        min_id=int(after_id or 0), **kw)
        return list(reversed(got[:limit])), len(got) > limit, bool(before_id or until)

    async def _t_read_messages(self, cfg, chat, limit=30, before_id=None, after_id=None, around_id=None,
                               since=None, until=None, topic=None, comments_of=None, direct=False):
        peer, link_id, link_topic = await self._readable_target(chat)
        if direct:
            peer = await self._direct_peer(peer)
        elif link_id and not comments_of and not any((around_id, before_id, after_id, since, until)):
            around_id = link_id
        msgs, older, newer = await self._history(
            peer, _clamp(limit, 1, 100, 30), before_id, after_id, around_id,
            _when(since, cfg.tz), _when(until, cfg.tz), comments_of or topic or link_topic,
        )
        if not msgs:
            return "No comments." if comments_of else "No messages."
        lines = [self._line(cfg, m) for m in msgs]
        if comments_of:
            group = msgs[0].chat_id
            lines.insert(0, f"Comments under post #{comments_of} (they live in the discussion group {group}: "
                            f"send_message comment_to={comments_of} adds one; chat={group} reply_to=<id> answers one).")
        nav = []
        if older:
            nav.append(f"older: before_id={msgs[0].id}")
        if newer:
            nav.append(f"newer: after_id={msgs[-1].id}")
        lines.append("— " + "; ".join(nav) if nav else "— no more messages in this range")
        return "\n".join(lines)

    async def _t_search_messages(self, cfg, query, chat=None, limit=20, from_user=None, since=None, until=None):
        if not str(query).strip():
            raise ToolError("query is empty")
        peer, topic = None, None
        if chat not in (None, ""):
            peer, _, topic = await self._readable_target(chat)
        sender = await self._user_peer(from_user)
        if sender is not None and peer is None:
            raise ToolError("from_user works only together with chat.")
        limit = _clamp(limit, 1, 50, 20)
        since_d, until_d = _when(since, cfg.tz), _when(until, cfg.tz)
        kw = {"from_user": sender} if sender is not None else {}
        if topic:
            kw["reply_to"] = topic
        msgs = await self._tg.get_messages(
            peer, search=str(query), limit=limit if peer else limit + 20, offset_date=until_d, **kw
        )
        if peer is None:
            me = (await self._whoami()).id
            hidden = await self._hidden(cfg)
            msgs = [m for m in msgs if (m.chat_id != me or cfg.allow_saved_read) and m.chat_id not in hidden]
        if since_d:
            msgs = [m for m in msgs if m.date >= since_d]
        msgs = msgs[:limit]
        if not msgs:
            return "Nothing found."
        return "\n".join(self._line(cfg, m, with_chat=peer is None) for m in msgs)

    async def _t_get_chat(self, cfg, chat):
        entity = await self._tg.get_entity(await self._readable(chat))
        lines = [
            f"id: {tl_utils.get_peer_id(entity)}",
            f"type: {_kind(entity)}",
            f"name: {tl_utils.get_display_name(entity)}",
        ]
        if getattr(entity, "username", None):
            lines.append(f"username: @{entity.username}")
        try:
            if isinstance(entity, User):
                if entity.phone:
                    lines.append(f"phone: +{entity.phone}")
                lines.append(f"contact: {'yes' if entity.contact else 'no'}")
                full = await self._tg(GetFullUserRequest(entity))
                if full.full_user.about:
                    lines.append(f"bio: {full.full_user.about}")
            elif isinstance(entity, Channel):
                full = await self._tg(GetFullChannelRequest(entity))
                if full.full_chat.about:
                    lines.append(f"description: {full.full_chat.about}")
                if full.full_chat.participants_count:
                    lines.append(f"members: {full.full_chat.participants_count}")
            elif isinstance(entity, Chat):
                full = await self._tg(GetFullChatRequest(entity.id))
                if full.full_chat.about:
                    lines.append(f"description: {full.full_chat.about}")
                if entity.participants_count:
                    lines.append(f"members: {entity.participants_count}")
        except Exception as e:  # full info is optional (private channels, restrictions)
            lines.append(f"(details unavailable: {type(e).__name__})")
        lines.append("(get_profile gives the full profile)")
        return "\n".join(lines)

    # ── profile ───────────────────────────────────────────────────────────────

    def _status(self, cfg, st):
        kind = type(st).__name__ if st is not None else ""
        if kind == "UserStatusOnline":
            return "online now"
        if kind == "UserStatusOffline":
            return f"last seen {self._date(cfg, st.was_online)}"
        return {
            "UserStatusRecently": "last seen recently (exact time hidden)",
            "UserStatusLastWeek": "last seen within a week",
            "UserStatusLastMonth": "last seen within a month",
        }.get(kind, "last seen a long time ago (or hidden)")

    @staticmethod
    def _usernames(entity):
        names = {}
        if getattr(entity, "username", None):
            names["@" + entity.username] = []
        for u in getattr(entity, "usernames", None) or []:
            notes = names.setdefault("@" + u.username, [])
            if not u.editable:
                notes.append("collectible NFT username (Fragment)")
            if not u.active:
                notes.append("hidden")
        return [name + (f" ({', '.join(notes)})" if notes else "") for name, notes in names.items()]

    def _emoji_status(self, cfg, es):
        if es is None or type(es).__name__ == "EmojiStatusEmpty":
            return None
        until = getattr(es, "until", None)
        tail = f" (until {self._date(cfg, until)})" if until else ""
        if getattr(es, "slug", None):
            return f"NFT gift worn as emoji status: {getattr(es, 'title', '') or '?'} — https://t.me/nft/{es.slug}{tail}"
        return f"custom emoji status (Premium){tail}"

    async def _counters(self, peer):
        filters = [
            ("photos", tlt.InputMessagesFilterPhotos),
            ("videos", tlt.InputMessagesFilterVideo),
            ("files", tlt.InputMessagesFilterDocument),
            ("links", tlt.InputMessagesFilterUrl),
            ("voice", tlt.InputMessagesFilterVoice),
            ("video messages", tlt.InputMessagesFilterRoundVideo),
            ("music", tlt.InputMessagesFilterMusic),
            ("GIFs", tlt.InputMessagesFilterGif),
        ]
        res = await self._tg(tlf.messages.GetSearchCountersRequest(peer=peer, filters=[f() for _, f in filters]))
        return ", ".join(f"{name} {c.count}" for (name, _), c in zip(filters, res) if c.count) or "none"

    async def _t_get_profile(self, cfg, chat, photo=True):
        peer = (await self._target(chat))[0]  # "me" is the account's own profile, not Saved Messages
        entity = await self._tg.get_entity(peer)
        lines = [
            f"id: {tl_utils.get_peer_id(entity)}",
            f"type: {_kind(entity)}",
            f"name: {tl_utils.get_display_name(entity)}",
        ]
        names = self._usernames(entity)
        if names:
            lines.append("usernames: " + ", ".join(names))

        async def section(label, coro):
            try:
                return await coro
            except Exception as e:
                lines.append(f"({label} unavailable: {type(e).__name__})")
                return None

        if isinstance(entity, User):
            await self._profile_user(cfg, entity, peer, lines, section)
        else:
            await self._profile_chat(cfg, entity, lines, section)
        counts = await section("shared media", self._counters(peer))
        if counts:
            lines.append(f"shared media in this chat: {counts} (get_shared_media)")
        lines.append("More: get_gifts, get_stories, get_shared_media, view_media (profile_photo=N).")
        out = [{"type": "text", "text": "\n".join(lines)}]
        if photo and getattr(entity, "photo", None) and type(entity.photo).__name__ not in ("UserProfilePhotoEmpty", "ChatPhotoEmpty"):
            pic = await section("avatar", self._tg.download_profile_photo(entity, file=bytes, download_big=True))
            img = self._image_block(pic)
            if img:
                out.append(img)
        return out

    async def _profile_user(self, cfg, u, peer, lines, section):
        if u.phone:
            note = " (anonymous Fragment number, NFT)" if u.phone.startswith("888") else ""
            lines.append(f"phone: +{u.phone}{note}")
        marks = [
            label
            for label, on in (
                ("bot", u.bot), ("Premium", u.premium), ("verified", u.verified), ("scam", u.scam), ("fake", u.fake),
                ("Telegram support", u.support), ("deleted account", u.deleted),
                ("in contacts", u.contact), ("mutual contact", u.mutual_contact),
                ("close friend", getattr(u, "close_friend", False)),
            )
            if on
        ]
        if marks:
            lines.append("marks: " + ", ".join(marks))
        lines.append(f"status: {self._status(cfg, u.status)}")
        es = self._emoji_status(cfg, getattr(u, "emoji_status", None))
        if es:
            lines.append(es)
        full = await section("full profile", self._tg(GetFullUserRequest(u)))
        if full is not None:
            f = full.full_user
            chats = {tl_utils.get_peer_id(c): c for c in getattr(full, "chats", [])}
            if f.about:
                lines.append(f"bio: {f.about}")
            bd = getattr(f, "birthday", None)
            if bd:
                lines.append(f"birthday: {bd.day:02d}.{bd.month:02d}" + (f".{bd.year}" if bd.year else ""))
            ch_id = getattr(f, "personal_channel_id", None)
            if ch_id:
                ch = chats.get(_channel_id(ch_id))
                title = tl_utils.get_display_name(ch) if ch else str(ch_id)
                uname = f" @{ch.username}" if ch is not None and getattr(ch, "username", None) else ""
                lines.append(f"personal channel: {title}{uname} (id {_channel_id(ch_id)})")
            note = getattr(f, "note", None)
            if note and getattr(note, "text", ""):
                lines.append(f"your private note about them: {note.text}")
            if getattr(f, "stargifts_count", None):
                lines.append(f"gifts on profile: {f.stargifts_count} (get_gifts)")
            rating = getattr(f, "stars_rating", None)
            if rating:
                lines.append(f"Stars rating: level {rating.level}")
            stories = getattr(getattr(f, "stories", None), "stories", None)
            if stories:
                lines.append(f"active stories: {len(stories)} (get_stories)")
            elif getattr(f, "stories_pinned_available", False):
                lines.append("has stories on the profile (get_stories)")
            if f.common_chats_count:
                lines.append(f"groups in common: {f.common_chats_count}")
            if f.blocked:
                lines.append("blocked by you")
            if getattr(f, "send_paid_messages_stars", None):
                lines.append(f"charges {f.send_paid_messages_stars} Stars per message")
            if getattr(f, "private_forward_name", None):
                lines.append(f"forwards are signed as: {f.private_forward_name}")
            if getattr(f, "personal_photo", None):
                lines.append("you set a personal photo for them")
            if getattr(f, "fallback_photo", None):
                lines.append("has a public (fallback) photo")
            loc = getattr(f, "business_location", None)
            if loc:
                lines.append(f"business address: {loc.address}")
            intro = getattr(f, "business_intro", None)
            if intro:
                lines.append(f"business intro: {intro.title} — {intro.description}")
            if getattr(f, "business_work_hours", None):
                lines.append("has business opening hours")
            info = getattr(f, "bot_info", None)
            if info and getattr(info, "description", None):
                lines.append(f"bot description: {info.description}")
            if f.common_chats_count:
                common = await section("groups in common", self._tg(GetCommonChatsRequest(user_id=u, max_id=0, limit=20)))
                if common is not None and common.chats:
                    lines.append("  " + "; ".join(f"{tl_utils.get_display_name(c)} ({tl_utils.get_peer_id(c)})" for c in common.chats))
        photos = await section("profile photos", self._tg(GetUserPhotosRequest(u, offset=0, max_id=0, limit=1)))
        if photos is not None:
            count = getattr(photos, "count", None) or len(photos.photos)
            if count:
                lines.append(f"profile photos: {count} (view_media profile_photo=0…{count - 1})")

    async def _profile_chat(self, cfg, entity, lines, section):
        marks = [
            label
            for label, on in (
                ("verified", getattr(entity, "verified", False)), ("scam", getattr(entity, "scam", False)),
                ("fake", getattr(entity, "fake", False)), ("forum with topics", getattr(entity, "forum", False)),
                ("you are the owner", getattr(entity, "creator", False)), ("you left", getattr(entity, "left", False)),
            )
            if on
        ]
        if marks:
            lines.append("marks: " + ", ".join(marks))
        if getattr(entity, "date", None):
            lines.append(f"created / joined: {self._date(cfg, entity.date)}")
        es = self._emoji_status(cfg, getattr(entity, "emoji_status", None))
        if es:
            lines.append(es)
        if isinstance(entity, Channel):
            full = await section("full info", self._tg(GetFullChannelRequest(entity)))
            if full is None:
                return
            f = full.full_chat
            if f.about:
                lines.append(f"description: {f.about}")
            if f.participants_count:
                lines.append(f"members: {f.participants_count}")
            if getattr(f, "linked_chat_id", None):
                lines.append(f"linked {'discussion group' if not entity.megagroup else 'channel'}: {_channel_id(f.linked_chat_id)}")
            if getattr(f, "stargifts_count", None):
                lines.append(f"gifts on profile: {f.stargifts_count} (get_gifts)")
            if getattr(f, "stories_pinned_available", False) or getattr(f, "stories", None):
                lines.append("has stories (get_stories)")
            if getattr(f, "slowmode_seconds", None):
                lines.append(f"slow mode: {f.slowmode_seconds} s")
        elif isinstance(entity, Chat):
            full = await section("full info", self._tg(GetFullChatRequest(entity.id)))
            if full is not None and full.full_chat.about:
                lines.append(f"description: {full.full_chat.about}")
            if entity.participants_count:
                lines.append(f"members: {entity.participants_count}")

    # ── gifts ─────────────────────────────────────────────────────────────────

    @staticmethod
    def _rarity(attr):
        r = getattr(attr, "rarity", None)
        permille = getattr(attr, "rarity_permille", None)
        if permille is None and r is not None:
            permille = getattr(r, "permille", None)
            if permille is None:
                return type(r).__name__.replace("StarGiftAttributeRarity", "").lower() or None
        return f"{permille / 10:g}%" if permille is not None else None

    def _gift_line(self, cfg, sg, names):
        g = sg.gift
        if getattr(g, "slug", None):
            attrs = []
            for a in g.attributes or []:
                kind = {"StarGiftAttributeModel": "model", "StarGiftAttributeBackdrop": "backdrop",
                        "StarGiftAttributePattern": "symbol"}.get(type(a).__name__)
                if kind:
                    rarity = self._rarity(a)
                    attrs.append(f"{kind} {a.name}" + (f" ({rarity})" if rarity else ""))
            line = f"NFT «{g.title} #{g.num}» https://t.me/nft/{g.slug}"
            if attrs:
                line += " | " + ", ".join(attrs)
            line += f" | issued {g.availability_issued}/{g.availability_total}"
            usd = getattr(g, "value_usd_amount", None)
            if usd:
                line += f" | value ≈ ${usd / 100:,.0f}"
            owner = getattr(g, "owner_name", None) or names.get(self._peer_id(getattr(g, "owner_id", None)))
            if owner:
                line += f" | owner {owner}"
            if getattr(g, "owner_address", None):
                line += f" | on TON: {g.owner_address}"
        else:
            emoji = ""
            for a in getattr(getattr(g, "sticker", None), "attributes", None) or []:
                if getattr(a, "alt", None):
                    emoji = a.alt + " "
                    break
            title = getattr(g, "title", None) or "gift"
            line = f"{emoji}{title} — {g.stars}★"
            if getattr(g, "limited", False):
                line += f" | limited ({g.availability_total} made)" + (", sold out" if getattr(g, "sold_out", False) else "")
            if getattr(sg, "can_upgrade", False) or getattr(sg, "upgrade_stars", None):
                line += " | can be upgraded to NFT"
        sender = "hidden" if getattr(sg, "name_hidden", False) else names.get(self._peer_id(getattr(sg, "from_id", None)))
        line += f" | from {sender or 'anonymous'}"
        if sg.date:
            line += f" | {self._date(cfg, sg.date)}"
        if getattr(sg, "pinned_to_top", False):
            line += " | pinned"
        text = getattr(getattr(sg, "message", None), "text", None)
        if text:
            line += f" | message: {text}"
        return line

    @staticmethod
    def _peer_id(peer):
        try:
            return tl_utils.get_peer_id(peer) if peer is not None else None
        except Exception:
            return None

    async def _t_get_gifts(self, cfg, chat, limit=30, offset="", nft_only=False):
        peer = await self._readable(chat)
        limit = _clamp(limit, 1, 100, 30)
        saved = getattr(tlf.payments, "GetSavedStarGiftsRequest", None)
        if saved is not None:
            try:
                req = saved(peer=peer, offset=str(offset or ""), limit=limit, exclude_unlimited=True if nft_only else None)
            except TypeError:  # a layer without that flag
                req = saved(peer=peer, offset=str(offset or ""), limit=limit)
            res = await self._tg(req)
        else:  # older Telethon layers: users only
            old = getattr(tlf.payments, "GetUserStarGiftsRequest", None)
            if old is None:
                raise ToolError("This Telethon version has no gifts API; update Hikka.")
            res = await self._tg(old(user_id=await self._tg.get_input_entity(peer), offset=str(offset or ""), limit=limit))
        names = {}
        for x in list(getattr(res, "users", [])) + list(getattr(res, "chats", [])):
            names[tl_utils.get_peer_id(x)] = tl_utils.get_display_name(x) + (f" @{x.username}" if getattr(x, "username", None) else "")
        gifts = [g for g in res.gifts if not nft_only or getattr(g.gift, "slug", None)]
        if not gifts:
            return "No gifts shown on this profile." if not offset else "No more gifts."
        out = [f"Gifts on profile: {getattr(res, 'count', len(gifts))} total; shown {len(gifts)}."]
        out += [self._gift_line(cfg, g, names) for g in gifts]
        if getattr(res, "next_offset", None):
            out.append(f'— more: offset="{res.next_offset}"')
        return "\n".join(out)

    # ── stories ───────────────────────────────────────────────────────────────

    def _story_line(self, cfg, s):
        if type(s).__name__ != "StoryItem":
            return f"story {s.id} (not loaded: view_media story_id={s.id} loads it)"
        parts = [f"story {s.id}", self._date(cfg, s.date)]
        if not getattr(s, "pinned", False) and s.expire_date:
            parts.append(f"expires {self._date(cfg, s.expire_date)}")
        media = s.media
        if isinstance(media, tlt.MessageMediaPhoto):
            parts.append("[photo]")
        elif isinstance(media, tlt.MessageMediaDocument):
            dur = next((a.duration for a in getattr(media.document, "attributes", []) if hasattr(a, "duration")), None)
            parts.append(f"[video {dur:.0f} s]" if dur else "[video]")
        flags = [label for label, attr in (("on profile", "pinned"), ("close friends", "close_friends"),
                                           ("contacts only", "contacts"), ("selected people", "selected_contacts"),
                                           ("edited", "edited")) if getattr(s, attr, False)]
        if flags:
            parts.append("(" + ", ".join(flags) + ")")
        if getattr(s, "caption", None):
            parts.append(s.caption)
        areas = []
        for a in getattr(s, "media_areas", None) or []:
            kind = type(a).__name__
            if kind == "MediaAreaUrl":
                areas.append(f"link {a.url}")
            elif kind == "MediaAreaStarGift":
                areas.append(f"gift https://t.me/nft/{a.slug}")
            elif kind in ("MediaAreaVenue", "MediaAreaGeoPoint"):
                areas.append("place " + (getattr(a, "title", "") or getattr(getattr(a, "address", None), "street", "") or "on map"))
            elif kind == "MediaAreaChannelPost":
                areas.append(f"post #{a.msg_id} of channel {_channel_id(a.channel_id)}")
            elif kind == "MediaAreaWeather":
                areas.append(f"weather {a.emoji} {a.temperature_c}°C")
        if areas:
            parts.append("| on it: " + ", ".join(areas))
        views = getattr(s, "views", None)
        if views:
            reactions = getattr(views, "reactions_count", 0)
            parts.append(f"| views {views.views_count}" + (f", reactions {reactions}" if reactions else ""))
        if getattr(s, "fwd_from", None):
            parts.append("(repost)")
        return " ".join(str(p) for p in parts)

    async def _t_get_stories(self, cfg, chat, kind="all", limit=20, offset_id=0):
        peer = await self._readable(chat)
        limit = _clamp(limit, 1, 100, 20)
        out = []
        if kind in ("all", "active"):
            res = await self._tg(tlf.stories.GetPeerStoriesRequest(peer=peer))
            items = getattr(getattr(res, "stories", None), "stories", None) or []
            out.append(f"Active stories (24 h): {len(items)}")
            out += [self._story_line(cfg, s) for s in items[:limit]]
        if kind in ("all", "profile"):
            res = await self._tg(tlf.stories.GetPinnedStoriesRequest(peer=peer, offset_id=int(offset_id or 0), limit=limit))
            items = res.stories or []
            out.append(f"Stories on the profile: {getattr(res, 'count', len(items))}")
            out += [self._story_line(cfg, s) for s in items]
            if items and getattr(res, "count", 0) > len(items) + (1 if offset_id else 0):
                out.append(f"— older: offset_id={items[-1].id}")
        out.append("Stories were not marked as seen. view_media story_id=N shows one.")
        return "\n".join(out)

    # ── shared media ──────────────────────────────────────────────────────────

    MEDIA_FILTERS = {
        "photo": "InputMessagesFilterPhotos",
        "video": "InputMessagesFilterVideo",
        "photo_video": "InputMessagesFilterPhotoVideo",
        "file": "InputMessagesFilterDocument",
        "link": "InputMessagesFilterUrl",
        "voice": "InputMessagesFilterVoice",
        "round": "InputMessagesFilterRoundVideo",
        "music": "InputMessagesFilterMusic",
        "gif": "InputMessagesFilterGif",
        "pinned": "InputMessagesFilterPinned",
        "location": "InputMessagesFilterGeo",
        "poll": "InputMessagesFilterPoll",
        "contact": "InputMessagesFilterContacts",
        "chat_photo": "InputMessagesFilterChatPhotos",
    }

    @staticmethod
    def _urls(m):
        urls = []
        for ent, text in m.get_entities_text() if m.entities else []:
            url = getattr(ent, "url", None) or (text if type(ent).__name__ == "MessageEntityUrl" else None)
            if url and url not in urls:
                urls.append(url)
        page = getattr(m, "web_preview", None)
        if page is not None and getattr(page, "url", None) and page.url not in urls:
            urls.append(page.url + (f" ({page.title})" if getattr(page, "title", None) else ""))
        return urls

    async def _t_get_shared_media(self, cfg, chat, kind="photo", limit=20, offset_id=0, from_user=None):
        flt = self.MEDIA_FILTERS.get(kind)
        if flt is None:
            raise ToolError(f"kind must be one of: {', '.join(self.MEDIA_FILTERS)}")
        peer = await self._readable(chat)
        limit = _clamp(limit, 1, 100, 20)
        sender = await self._user_peer(from_user)
        kw = {"from_user": sender} if sender is not None else {}
        msgs = await self._tg.get_messages(
            peer, filter=getattr(tlt, flt)(), limit=limit + 1, offset_id=int(offset_id or 0), **kw
        )
        total = getattr(msgs, "total", None)
        more = len(msgs) > limit
        msgs = list(msgs)[:limit]
        if not msgs:
            return f"No {kind} in this chat."
        out = [f"{kind}: {total if total is not None else len(msgs)} in this chat; newest first."]
        for m in msgs:
            line = self._line(cfg, m)
            if kind == "link":
                urls = self._urls(m)
                if urls:
                    line += " | links: " + ", ".join(urls)
            out.append(line)
        if more:
            out.append(f"— older: offset_id={msgs[-1].id}")
        if kind in ("photo", "photo_video", "video", "gif", "chat_photo", "file"):
            out.append("view_media chat=… message_id=N shows a picture (previews for videos and files).")
        return "\n".join(out)

    # ── pictures ──────────────────────────────────────────────────────────────

    @staticmethod
    def _image_block(data):
        if not data or len(data) > MAX_IMAGE:
            return None
        mime = _image_mime(data)
        if not mime:
            return None
        return {"type": "image", "data": base64.b64encode(data).decode("ascii"), "mimeType": mime}

    async def _picture(self, media):
        """An image block for a photo, a picture file, or the preview of a video / GIF / sticker / file."""
        if isinstance(media, tlt.MessageMediaWebPage):
            page = media.webpage
            media = getattr(page, "photo", None) or getattr(page, "document", None)
        elif isinstance(media, tlt.MessageMediaPhoto):
            media = media.photo
        elif isinstance(media, tlt.MessageMediaDocument):
            media = media.document
        if isinstance(media, tlt.Photo):
            tries = (-1, -2, -3)
        elif isinstance(media, tlt.Document):
            small_image = media.mime_type in ("image/jpeg", "image/png", "image/webp", "image/gif") and media.size <= MAX_IMAGE
            tries = ((None,) if small_image else ()) + ((-1,) if media.thumbs else ())
        else:
            return None
        for thumb in tries:
            try:
                data = await self._tg.download_media(media, file=bytes, thumb=thumb)
            except Exception:
                logger.debug("TgMcp: picture download failed", exc_info=True)
                continue
            block = self._image_block(data)
            if block:
                return block
        return None

    async def _t_view_media(self, cfg, chat, message_id=None, story_id=None, profile_photo=None):
        peer, link_id, _ = await self._readable_target(chat)
        message_id = message_id or (link_id if story_id is None and profile_photo is None else None)
        if sum(x is not None for x in (message_id, story_id, profile_photo)) != 1:
            raise ToolError("Give exactly one of message_id (or a message link), story_id, profile_photo.")
        if profile_photo is not None:
            n = _clamp(profile_photo, 0, 99, 0)
            entity = await self._tg.get_entity(peer)
            photos = await self._tg.get_profile_photos(entity, limit=n + 1)
            if len(photos) <= n:
                raise ToolError(f"There are only {getattr(photos, 'total', len(photos))} profile photos.")
            p = photos[n]
            video = " (a video avatar: its still frame)" if getattr(p, "video_sizes", None) else ""
            text = f"Profile photo {n} of {getattr(photos, 'total', '?')}, set {self._date(cfg, p.date)}{video}."
            items = [(text, p)]
        elif story_id is not None:
            res = await self._tg(tlf.stories.GetStoriesByIDRequest(peer=peer, id=[int(story_id)]))
            if not res.stories or type(res.stories[0]).__name__ != "StoryItem":
                raise ToolError(f"Story {story_id} not found (expired, deleted or hidden).")
            s = res.stories[0]
            items = [(self._story_line(cfg, s), s.media)]
        else:
            msg = await self._tg.get_messages(peer, ids=int(message_id))
            if not msg:
                raise ToolError(f"Message #{message_id} not found.")
            msgs = [msg]
            if msg.grouped_id:
                near = await self._tg.get_messages(peer, min_id=msg.id - 11, max_id=msg.id + 11, limit=21)
                msgs = sorted((m for m in near if m.grouped_id == msg.grouped_id), key=lambda m: m.id) or [msg]
            items = [(self._line(cfg, m), m.media) for m in msgs[:MAX_IMAGES]]
        out = []
        for text, media in items:
            block = await self._picture(media) if media is not None else None
            out.append({"type": "text", "text": text + ("" if block else " — no picture to show (no media or no preview)")})
            if block:
                out.append(block)
        return out

    async def _t_list_contacts(self, cfg, query=None):
        result = await self._tg(GetContactsRequest(hash=0))
        q = (query or "").strip().lower().lstrip("@+")
        lines = []
        for u in getattr(result, "users", []):
            name = tl_utils.get_display_name(u)
            hay = " ".join(filter(None, [name, u.username, u.phone])).lower()
            if q and q not in hay:
                continue
            bits = [str(u.id), name]
            if u.username:
                bits.append(f"@{u.username}")
            if u.phone:
                bits.append(f"+{u.phone}")
            lines.append(" | ".join(bits))
        return "\n".join(lines) or "No contacts found."

    @staticmethod
    def _parse_mode(fmt):
        return {"markdown": "md", "html": "html"}.get(fmt or "plain")

    async def _t_edit_message(self, cfg, chat, text, message_id=None, format="plain"):
        peer, link_id, _ = await self._readable_target(chat)
        message_id = message_id or link_id
        if not message_id:
            raise ToolError("message_id is required (or a message link as chat).")
        await self._tg.edit_message(peer, int(message_id), str(text), parse_mode=self._parse_mode(format))
        return f"Edited #{int(message_id)}"

    async def _t_delete_messages(self, cfg, chat, message_ids=None, for_everyone=True):
        peer, link_id, _ = await self._readable_target(chat)
        ids = [int(i) for i in (message_ids or ([link_id] if link_id else []))][:100]
        if not ids:
            raise ToolError("message_ids is required (or a message link as chat).")
        done = await self._tg.delete_messages(peer, ids, revoke=bool(for_everyone))
        count = sum(getattr(r, "pts_count", 0) for r in (done or []))
        return f"Deleted {count or len(ids)} message(s)."

    async def _t_mark_read(self, cfg, chat):
        await self._tg.send_read_acknowledge(await self._readable(chat))
        return "Marked as read."

    # ── sending ───────────────────────────────────────────────────────────────

    async def _direct_peer(self, peer):
        """The direct-messages chat (monoforum) of a channel."""
        entity = await self._tg.get_entity(peer)
        if not isinstance(entity, Channel):
            raise ToolError("direct works with channels only.")
        if getattr(entity, "monoforum", False):
            return tl_utils.get_input_peer(entity)
        mono = getattr(entity, "linked_monoforum_id", None)
        if not mono:
            raise ToolError("This channel does not take direct messages (or this Telethon is too old to know them).")
        full = await self._tg(GetFullChannelRequest(entity))
        for c in full.chats:
            if c.id == mono:
                return tl_utils.get_input_peer(c)
        raise ToolError("Could not find the channel's direct-messages chat.")

    async def _dest(self, cfg, chat, reply_to=None, comment_to=None, direct=False, silent=False, schedule=None,
                    allow_paid_stars=None):
        """(peer, send keyword arguments) for send_message / send_file / forward_messages."""
        peer, link_id, topic = await self._target(chat)
        if direct:
            peer = await self._direct_peer(peer)
        await self._guard_send(cfg, peer)
        kw = {}
        if comment_to:
            kw["comment_to"] = int(comment_to)
        else:
            reply = reply_to or link_id or topic
            if reply:
                if self._is_saved(peer):
                    raise ToolError(SAVED_HIDDEN + " Replying there is not allowed either.")
                kw["reply_to"] = int(reply)
        if silent:
            kw["silent"] = True
        when = _when(schedule, cfg.tz, future=True)
        if when is not None:
            if when <= datetime.now(timezone.utc):
                raise ToolError("schedule must be in the future.")
            kw["schedule"] = when
        if allow_paid_stars:
            kw["allow_paid_stars"] = int(allow_paid_stars)
        return peer, kw

    @staticmethod
    def _sent_ids(result):
        """Ids of the messages a raw send request created."""
        ids = []
        for u in getattr(result, "updates", None) or []:
            msg = getattr(u, "message", None)
            if getattr(msg, "id", None) is not None and msg.id not in ids:
                ids.append(msg.id)
            elif type(u).__name__ == "UpdateMessageID" and u.id not in ids:
                ids.append(u.id)
        return ids

    async def _client_send(self, method, *args, **kw):
        try:
            return await method(*args, **kw)
        except TypeError as e:
            if "allow_paid_stars" in str(e) or "comment_to" in str(e) or "drop_author" in str(e):
                raise ToolError(f"This Telethon in Hikka is too old for that option ({e}); update Hikka.")
            raise

    async def _t_send_message(self, cfg, chat, text, reply_to=None, format="plain", comment_to=None, direct=False,
                              silent=False, schedule=None, allow_paid_stars=None, link_preview=True, direct_user=None):
        peer, kw = await self._dest(cfg, chat, reply_to, comment_to, direct or bool(direct_user), silent, schedule,
                                    allow_paid_stars)
        if direct_user not in (None, ""):
            # An admin answering one person in the channel's direct messages: only the raw request can say whom.
            user = await self._peer(direct_user)
            body, entities = await self._tg._parse_message_text(str(text), self._parse_mode(format))
            reply = (tlt.InputReplyToMessage(reply_to_msg_id=kw["reply_to"], monoforum_peer_id=user)
                     if kw.get("reply_to") else tlt.InputReplyToMonoForum(monoforum_peer_id=user))
            res = await self._tg(tlf.messages.SendMessageRequest(
                peer=peer, message=body, entities=entities or None, reply_to=reply, silent=kw.get("silent"),
                schedule_date=kw.get("schedule"), no_webpage=None if link_preview else True,
                allow_paid_stars=kw.get("allow_paid_stars"),
            ))
            ids = self._sent_ids(res)
            return f"Sent to their direct messages: #{ids[0]}" if ids else "Sent to their direct messages."
        msg = await self._client_send(
            self._tg.send_message, peer, str(text), parse_mode=self._parse_mode(format), link_preview=bool(link_preview), **kw
        )
        logger.info("TgMcp sent message %s to %s", msg.id, chat)
        where = " (scheduled)" if kw.get("schedule") else ""
        return f"Sent: #{msg.id} at {self._date(cfg, msg.date)}{where} in chat {msg.chat_id}"

    async def _download_url(self, url):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as http:
            async with http.get(url) as r:
                if r.status != 200:
                    raise ToolError(f"Could not download {url}: HTTP {r.status}.")
                if r.content_length and r.content_length > MAX_DOWNLOAD:
                    raise ToolError(f"The file is larger than {MAX_DOWNLOAD // 2**20} MB.")
                data = bytearray()
                async for chunk in r.content.iter_chunked(1 << 16):
                    data += chunk
                    if len(data) > MAX_DOWNLOAD:
                        raise ToolError(f"The file is larger than {MAX_DOWNLOAD // 2**20} MB.")
                name = ""
                disp = r.headers.get("Content-Disposition", "")
                m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)', disp)
                if m:
                    name = m.group(1)
                if not name:
                    name = urlparse(url).path.rstrip("/").rsplit("/", 1)[-1]
                if "." not in name:
                    ext = mimetypes.guess_extension((r.headers.get("Content-Type") or "").split(";")[0].strip()) or ""
                    name = (name or "file") + ext
                return bytes(data), name

    async def _file_from(self, file=None, file_text=None, file_base64=None, file_name=None):
        """What to send: a Telegram media object (reused, no upload) or a named in-memory file."""
        if file_text is not None:
            data, name = str(file_text).encode("utf-8"), file_name or "file.txt"
        elif file_base64:
            try:
                data = base64.b64decode(str(file_base64), validate=True)
            except Exception:
                raise ToolError("file_base64 is not valid base64.")
            name = file_name or "file.bin"
        elif file:
            src = str(file).strip()
            link = _parse_link(src)
            if link is not None:
                chat, msg_id, _ = link
                if not msg_id:
                    raise ToolError("Give a link to a message with media (t.me/<chat>/<id>).")
                peer = await self._readable(chat if not isinstance(chat, tuple) else src)
                msg = await self._tg.get_messages(peer, ids=msg_id)
                if not msg or not msg.media:
                    raise ToolError(f"Message {src} has no media.")
                return msg.media
            if not src.lower().startswith(("https://", "http://")):
                raise ToolError("file must be an https URL or a t.me message link.")
            data, name = await self._download_url(src)
            name = file_name or name
        else:
            raise ToolError("Give file (URL or message link), file_text or file_base64.")
        if len(data) > MAX_DOWNLOAD:
            raise ToolError(f"The file is larger than {MAX_DOWNLOAD // 2**20} MB.")
        bio = io.BytesIO(data)
        bio.name = name
        return bio

    async def _t_send_file(self, cfg, chat, file=None, files=None, file_text=None, file_base64=None, file_name=None,
                           caption="", format="plain", kind="auto", reply_to=None, comment_to=None, direct=False,
                           silent=False, schedule=None, allow_paid_stars=None):
        peer, kw = await self._dest(cfg, chat, reply_to, comment_to, direct, silent, schedule, allow_paid_stars)
        sources = ([file] if file else []) + list(files or [])[:10]
        items = [await self._file_from(src) for src in sources[:10]]
        if not items:
            items = [await self._file_from(None, file_text, file_base64, file_name)]
        opts = {
            "force_document": kind == "document",
            "voice_note": kind == "voice",
            "video_note": kind == "video_note",
            "supports_streaming": kind == "auto",
        }
        res = await self._client_send(
            self._tg.send_file, peer, items if len(items) > 1 else items[0], caption=caption or None,
            parse_mode=self._parse_mode(format), **opts, **kw,
        )
        msgs = res if isinstance(res, list) else [res]
        where = " (scheduled)" if kw.get("schedule") else ""
        return f"Sent{where}: " + ", ".join(f"#{m.id}" for m in msgs) + f" in chat {msgs[0].chat_id}"

    async def _t_forward_messages(self, cfg, from_chat, to_chat, message_ids=None, hide_author=False, silent=False):
        src, link_id, _ = await self._readable_target(from_chat)
        ids = [int(i) for i in (message_ids or ([link_id] if link_id else []))][:100]
        if not ids:
            raise ToolError("message_ids is required (or a message link as from_chat).")
        dst, _, _ = await self._target(to_chat)
        await self._guard_send(cfg, dst)
        kw = {"silent": True} if silent else {}
        if hide_author:
            kw["drop_author"] = True
        res = await self._client_send(self._tg.forward_messages, dst, ids, src, **kw)
        msgs = [m for m in (res if isinstance(res, list) else [res]) if m]
        return f"Forwarded {len(msgs)}: " + ", ".join(f"#{m.id}" for m in msgs)

    async def _message_id(self, chat, message_id):
        peer, link_id, _ = await self._readable_target(chat)
        mid = message_id or link_id
        if not mid:
            raise ToolError("message_id is required (or a message link as chat).")
        return peer, int(mid)

    async def _t_send_reaction(self, cfg, chat, message_id=None, reaction=None, big=False, remove=False, stars=None):
        peer, mid = await self._message_id(chat, message_id)
        if stars:
            await self._tg(tlf.messages.SendPaidReactionRequest(peer=peer, msg_id=mid, count=int(stars)))
            return f"Sent a paid reaction of {int(stars)} ⭐ to #{mid}."
        faces = [] if remove else ([reaction] if isinstance(reaction, str) else list(reaction or []))
        if not remove and not faces:
            raise ToolError("Give reaction (an emoji), or remove: true.")
        rx = [tlt.ReactionCustomEmoji(int(f)) if str(f).isdigit() else tlt.ReactionEmoji(str(f)) for f in faces]
        await self._tg(tlf.messages.SendReactionRequest(peer=peer, msg_id=mid, reaction=rx, big=bool(big) or None,
                                                         add_to_recent=True))
        return f"Reactions removed from #{mid}." if remove else f"Reacted {' '.join(map(str, faces))} to #{mid}."

    async def _t_pin_message(self, cfg, chat, message_id=None, unpin=False, notify=False):
        peer, mid = await self._message_id(chat, message_id)
        if unpin:
            await self._tg.unpin_message(peer, mid)
            return f"Unpinned #{mid}."
        await self._tg.pin_message(peer, mid, notify=bool(notify))
        return f"Pinned #{mid}."

    # ── buttons and inline bots ───────────────────────────────────────────────

    @staticmethod
    def _pick_button(buttons, button):
        if isinstance(button, int) or str(button).strip().isdigit():
            n = int(button)
            if 1 <= n <= len(buttons):
                return buttons[n - 1]
            raise ToolError(f"There are {len(buttons)} buttons; pick 1…{len(buttons)}.")
        want = str(button).strip().lower()
        exact = [b for b in buttons if b["text"].strip().lower() == want]
        near = exact or [b for b in buttons if want in b["text"].lower()]
        if len(near) == 1:
            return near[0]
        names = ", ".join(f"{i} {b['text']}" for i, b in enumerate(buttons, 1))
        raise ToolError(f"{'Several' if near else 'No'} buttons match {button!r}. Buttons: {names}.")

    async def _after(self, cfg, peer, mid, wait=1.5):
        """The message after a press and what the bot sent right after it."""
        await asyncio.sleep(wait)
        msg = await self._tg.get_messages(peer, ids=mid)
        newer = await self._tg.get_messages(peer, min_id=mid, limit=5)
        lines = [f"Message now: {self._line(cfg, msg)}" if msg else "The message is gone."]
        lines += [self._line(cfg, m) for m in reversed(newer or [])]
        return lines

    async def _t_press_button(self, cfg, chat, button, message_id=None):
        peer, mid = await self._message_id(chat, message_id)
        msg = await self._tg.get_messages(peer, ids=mid)
        if not msg:
            raise ToolError(f"Message #{mid} not found.")
        buttons = _buttons(msg)
        if not buttons:
            raise ToolError("This message has no buttons.")
        if any(bytes(getattr(x["src"], "data", b"") or b"").startswith(b"mcp:") for x in buttons):
            raise ToolError("These are the owner's approval buttons for the agent's own requests: only the owner presses them.")
        b = self._pick_button(buttons, button)
        kind, src, label = b["kind"], b["src"], b["text"]
        if kind in ("callback", "game"):
            if getattr(src, "requires_password", False):
                raise ToolError("This button asks for the account's 2FA password; the owner has to press it.")
            out = [f"Pressed «{label}»."]
            try:
                ans = await self._tg(tlf.messages.GetBotCallbackAnswerRequest(
                    peer=peer, msg_id=mid, data=getattr(src, "data", None) if kind == "callback" else None,
                    game=True if kind == "game" else None,
                ))
                if getattr(ans, "message", None):
                    out.append(f"Bot {'alert' if ans.alert else 'notice'}: {ans.message}")
                if getattr(ans, "url", None):
                    out.append(f"Bot opens: {ans.url}")
            except Exception as e:
                if "BOT_RESPONSE_TIMEOUT" not in str(e):
                    raise
                out.append("The bot did not answer the press in time (it still got it).")
            return "\n".join(out + await self._after(cfg, peer, mid))
        if kind == "text":
            await self._guard_send(cfg, peer)
            sent = await self._tg.send_message(peer, label)
            return "\n".join([f"Sent the button text «{label}» as #{sent.id}."] + await self._after(cfg, peer, sent.id, 2))
        if kind in ("url", "webview", "simplewebview", "urlauth"):
            return f"«{label}» is a link (not opened): {getattr(src, 'url', '?')}"
        if kind == "copy":
            return f"«{label}» copies this text: {getattr(src, 'copy_text', '')}"
        if kind == "userprofile":
            return f"«{label}» opens the profile of user {getattr(src, 'user_id', '?')} (get_profile)."
        if kind == "switchinline":
            via = getattr(msg, "via_bot_id", None) or msg.sender_id
            bot = await self._tg.get_entity(via)
            return (f"«{label}» starts an inline query: inline_query bot=@{getattr(bot, 'username', '?')} "
                    f"query={getattr(src, 'query', '')!r}")
        if kind.startswith("request"):
            raise ToolError(f"«{label}» would share the owner's {kind[7:]}; the owner has to press it themselves.")
        if kind == "buy":
            raise ToolError(f"«{label}» is a payment button; the owner has to pay themselves.")
        raise ToolError(f"«{label}» ({kind}) can't be pressed from here.")

    async def _inline_results(self, bot, query, chat, offset=None):
        key = (str(bot).lower(), str(query), str(chat or ""), str(offset or ""))
        hit = self._inline.get(key)
        if hit and time.monotonic() - hit[0] < INLINE_TTL:
            return hit[1]
        bot_peer = await self._peer(bot)
        peer = await self._peer(chat) if chat not in (None, "") else None
        res = await self._tg.inline_query(bot_peer, str(query), entity=peer, offset=offset or None)
        self._inline = {k: v for k, v in self._inline.items() if time.monotonic() - v[0] < INLINE_TTL}
        self._inline[key] = (time.monotonic(), res)
        return res

    async def _t_inline_query(self, cfg, bot, query="", chat=None, offset=None):
        res = await self._inline_results(bot, query, chat, offset)
        if not res:
            return "The bot offered nothing."
        lines = []
        for i, r in enumerate(res, 1):
            bits = [f"{i}. [{r.type or '?'}]", r.title or ""]
            if r.description:
                bits.append(f"— {r.description}")
            if r.url:
                bits.append(r.url)
            text = getattr(getattr(r.result, "send_message", None), "message", None)
            if text and text != r.title:
                bits.append(f"| sends: {text[:200]}")
            lines.append(" ".join(b for b in bits if b))
        if getattr(res, "next_offset", None):
            lines.append(f'— more: offset="{res.next_offset}"')
        lines.append("send_inline_result with the same bot, query and chat sends one.")
        return "\n".join(lines)

    async def _t_send_inline_result(self, cfg, chat, bot, result, query="", reply_to=None, comment_to=None, silent=False):
        peer, kw = await self._dest(cfg, chat, reply_to, comment_to, silent=silent)
        res = await self._inline_results(bot, query, chat)
        n = int(result)
        if not 1 <= n <= len(res):
            raise ToolError(f"The bot offered {len(res)} results; pick 1…{len(res)}.")
        msg = await res[n - 1].click(peer, reply_to=kw.get("reply_to"), comment_to=kw.get("comment_to"),
                                     silent=bool(silent))
        return f"Sent: #{msg.id}" if msg else "Sent."

    # ── voice and files ───────────────────────────────────────────────────────

    async def _t_transcribe_voice(self, cfg, chat, message_id=None):
        peer, mid = await self._message_id(chat, message_id)
        res = None
        for _ in range(12):
            res = await self._tg(tlf.messages.TranscribeAudioRequest(peer=peer, msg_id=mid))
            if not getattr(res, "pending", False):
                break
            await asyncio.sleep(2)
        text = (res.text or "").strip() if res else ""
        tail = ""
        if getattr(res, "trial_remains_num", None) is not None:
            tail = f"\n(free transcriptions left: {res.trial_remains_num})"
        if getattr(res, "pending", False):
            return f"Still transcribing; so far: {text or '…'}{tail}"
        return (text or "(no speech recognized)") + tail

    async def _t_read_file(self, cfg, chat, message_id=None, max_chars=20000):
        peer, mid = await self._message_id(chat, message_id)
        msg = await self._tg.get_messages(peer, ids=mid)
        doc = getattr(msg, "document", None) if msg else None
        if doc is None:
            raise ToolError(f"Message #{mid} has no file.")
        name = getattr(msg.file, "name", None) or ""
        ext = name.rsplit(".", 1)[-1].lower() if "." in name else ""
        mime = doc.mime_type or ""
        if not (mime.startswith("text/") or mime in TEXT_MIMES or ext in TEXT_EXT):
            raise ToolError(f"{name or 'This file'} ({mime}) is not a text file; view_media shows pictures and "
                            "previews, download_file (if the owner turned on allow_download) gives a link to any file.")
        if doc.size > MAX_TEXT_FILE:
            raise ToolError(f"The file is {doc.size // 1024} KB; at most {MAX_TEXT_FILE // 1024} KB can be read.")
        data = await self._tg.download_media(msg, file=bytes)
        text = data.decode("utf-8", errors="replace")
        limit = _clamp(max_chars, 1, 200000, 20000)
        cut = f"\n… ({len(text) - limit} more characters; raise max_chars)" if len(text) > limit else ""
        return f"{name} ({doc.size} bytes):\n{text[:limit]}{cut}"

    async def _t_download_file(self, cfg, chat, message_id=None):
        peer, mid = await self._message_id(chat, message_id)
        msg = await self._tg.get_messages(peer, ids=mid)
        media = (getattr(msg, "document", None) or getattr(msg, "photo", None)) if msg else None
        size = getattr(msg.file, "size", None) if media else None
        if not size:
            raise ToolError(f"Message #{mid} has no file.")
        name = getattr(msg.file, "name", None) or f"file_{mid}{getattr(msg.file, 'ext', None) or ''}"
        self._drop_old_files()
        token = secrets.token_urlsafe(32)
        self._files[token] = {"at": time.monotonic(), "media": media, "name": name, "size": size}
        return (f"{name}, {size} bytes. Link for {FILE_LINK_TTL // 60} minutes (check the size after downloading):\n"
                f"{_file_url(cfg.url, cfg.account, token)}")

    # ── stories ───────────────────────────────────────────────────────────────

    async def _input_media(self, src):
        if _is_tl(src) and type(src).__name__.startswith("MessageMedia"):
            return tl_utils.get_input_media(src)
        _, media, _ = await self._tg._file_to_media(src, supports_streaming=True)
        return media

    async def _input_users(self, users):
        out = []
        for u in users or []:
            out.append(tl_utils.get_input_user(await self._peer(u)))
        return out

    async def _story_peer(self, chat):
        if chat in (None, "", "me", "self"):
            return InputPeerSelf()
        return await self._peer(chat)

    async def _t_post_story(self, cfg, file=None, file_text=None, file_base64=None, file_name=None, chat="me",
                            caption="", format="plain", privacy="everyone", users=None, period_hours=24, pin=True,
                            protect=False):
        if file_text is not None:
            raise ToolError("A story needs a photo or a video.")
        peer = await self._story_peer(chat)
        await self._guard_send(cfg, peer)
        media = await self._input_media(await self._file_from(file, None, file_base64, file_name))
        rules = {
            "everyone": [tlt.InputPrivacyValueAllowAll()],
            "contacts": [tlt.InputPrivacyValueAllowContacts()],
            "close_friends": [tlt.InputPrivacyValueAllowCloseFriends()],
        }.get(privacy)
        if privacy == "selected":
            if not users:
                raise ToolError("privacy=selected needs users.")
            rules = [tlt.InputPrivacyValueAllowUsers(users=await self._input_users(users))]
        if rules is None:
            raise ToolError("privacy must be everyone, contacts, close_friends or selected.")
        text, entities = await self._tg._parse_message_text(str(caption or ""), self._parse_mode(format))
        res = await self._tg(tlf.stories.SendStoryRequest(
            peer=peer, media=media, privacy_rules=rules, pinned=bool(pin) or None, noforwards=bool(protect) or None,
            caption=text or None, entities=entities or None, period=int(period_hours) * 3600,
        ))
        story_id = None
        for u in getattr(res, "updates", None) or []:
            story_id = getattr(u, "id", None) if type(u).__name__ == "UpdateStoryID" else story_id
            if type(u).__name__ == "UpdateStory":
                story_id = getattr(u.story, "id", story_id)
        return f"Story posted{f': id {story_id}' if story_id else ''} ({privacy}, {period_hours} h)."

    async def _t_delete_stories(self, cfg, story_ids, chat="me"):
        peer = await self._story_peer(chat)
        ids = [int(i) for i in story_ids][:100]
        done = await self._tg(tlf.stories.DeleteStoriesRequest(peer=peer, id=ids))
        return f"Deleted stories: {', '.join(map(str, done or ids))}."

    # ── folders ───────────────────────────────────────────────────────────────

    async def _filters(self):
        res = await self._tg(tlf.messages.GetDialogFiltersRequest())
        return list(getattr(res, "filters", res) or [])

    @staticmethod
    def _filter_title(f):
        t = f.title
        return t if isinstance(t, str) else getattr(t, "text", "")

    async def _dialog_names(self):
        names, hidden = {}, await self._hidden()
        async for d in self._tg.iter_dialogs(limit=DIALOG_SCAN):
            names[d.id] = "(hidden)" if d.id in hidden else self._dialog_title(d)
        return names

    async def _t_list_folders(self, cfg):
        filters = [f for f in await self._filters() if hasattr(f, "include_peers")]
        if not filters:
            return "No chat folders."
        names = await self._dialog_names()

        def chats(peers):
            out = []
            for p in peers:
                pid = self._peer_id(p) if not isinstance(p, InputPeerSelf) else self._me.id
                out.append(f"{names.get(pid, '?')} ({pid})")
            return ", ".join(out)

        lines = []
        for f in filters:
            kinds = [k for k, attr in (("contacts", "contacts"), ("non-contacts", "non_contacts"), ("groups", "groups"),
                                       ("channels", "broadcasts"), ("bots", "bots")) if getattr(f, attr, False)]
            minus = [k for k, attr in (("muted", "exclude_muted"), ("read", "exclude_read"),
                                       ("archived", "exclude_archived")) if getattr(f, attr, False)]
            head = f"folder {f.id}: {f.emoticon + ' ' if getattr(f, 'emoticon', None) else ''}{self._filter_title(f)}"
            if type(f).__name__ == "DialogFilterChatlist":
                head += " (shared folder)"
            lines.append(head)
            if kinds:
                lines.append("  takes all: " + ", ".join(kinds))
            if minus:
                lines.append("  leaves out: " + ", ".join(minus))
            if getattr(f, "pinned_peers", None):
                lines.append("  pinned: " + chats(f.pinned_peers))
            if f.include_peers:
                lines.append("  chats: " + chats(f.include_peers))
            if getattr(f, "exclude_peers", None):
                lines.append("  never: " + chats(f.exclude_peers))
        return "\n".join(lines)

    async def _peers_of(self, chats):
        return [await self._peer(c) for c in chats or []]

    async def _t_edit_folder(self, cfg, action, folder_id=None, title=None, emoji=None, add_chats=None,
                             remove_chats=None, pin_chats=None, include=None, exclude=None):
        filters = await self._filters()
        if action == "delete":
            if not folder_id:
                raise ToolError("folder_id is required.")
            await self._tg(tlf.messages.UpdateDialogFilterRequest(id=int(folder_id)))
            return f"Folder {folder_id} deleted."
        if action == "create":
            if not title:
                raise ToolError("title is required.")
            used = {f.id for f in filters if hasattr(f, "id")}
            fid = next(i for i in range(2, 256) if i not in used)
            new_title = tlt.TextWithEntities(text=title, entities=[]) if "TextWithEntities" in str(
                tlt.DialogFilter.__init__.__annotations__.get("title", "")) else title
            f = tlt.DialogFilter(id=fid, title=new_title, pinned_peers=[], include_peers=[], exclude_peers=[])
        elif action == "update":
            f = next((x for x in filters if getattr(x, "id", None) == folder_id), None)
            if f is None:
                raise ToolError(f"No folder {folder_id}; list_folders shows the ids.")
            if title:
                f.title = tlt.TextWithEntities(text=title, entities=[]) if not isinstance(f.title, str) else title
        else:
            raise ToolError("action must be create, update or delete.")
        if emoji is not None:
            f.emoticon = emoji or None
        key = lambda p: self._peer_id(p)  # noqa: E731
        drop = {key(p) for p in await self._peers_of(remove_chats)}
        f.include_peers = [p for p in f.include_peers if key(p) not in drop]
        f.pinned_peers = [p for p in (f.pinned_peers or []) if key(p) not in drop]
        have = {key(p) for p in f.include_peers + f.pinned_peers}
        for p in await self._peers_of(pin_chats):
            if key(p) not in {key(x) for x in f.pinned_peers}:
                f.pinned_peers.append(p)
            f.include_peers = [x for x in f.include_peers if key(x) != key(p)]
        for p in await self._peers_of(add_chats):
            if key(p) not in have:
                f.include_peers.append(p)
                have.add(key(p))
        if include is not None and hasattr(f, "contacts"):
            for name, attr in (("contacts", "contacts"), ("non_contacts", "non_contacts"), ("groups", "groups"),
                               ("channels", "broadcasts"), ("bots", "bots")):
                setattr(f, attr, True if name in include else None)
        if exclude is not None and hasattr(f, "exclude_muted"):
            for name in ("muted", "read", "archived"):
                setattr(f, f"exclude_{name}", True if name in exclude else None)
        if hasattr(f, "exclude_peers"):
            f.exclude_peers = [p for p in f.exclude_peers if key(p) not in have]
        if not (f.include_peers or f.pinned_peers or any(getattr(f, a, False) for a in
                                                          ("contacts", "non_contacts", "groups", "broadcasts", "bots"))):
            raise ToolError("A folder needs at least one chat or one kind of chats (include).")
        await self._tg(tlf.messages.UpdateDialogFilterRequest(id=f.id, filter=f))
        return f"Folder {f.id} «{self._filter_title(f)}» {'created' if action == 'create' else 'updated'}: " \
               f"{len(f.include_peers) + len(f.pinned_peers)} chats."

    # ── members and chats ─────────────────────────────────────────────────────

    async def _t_list_members(self, cfg, chat, kind="all", query=None, limit=50):
        entity = await self._tg.get_entity(await self._readable(chat))
        flt = {
            "admins": tlt.ChannelParticipantsAdmins,
            "bots": tlt.ChannelParticipantsBots,
            "banned": lambda: tlt.ChannelParticipantsKicked(q=""),
            "restricted": lambda: tlt.ChannelParticipantsBanned(q=""),
        }.get(kind)
        users = await self._tg.get_participants(
            entity, limit=_clamp(limit, 1, 200, 50), search=query or "", filter=flt() if flt else None
        )
        lines = [f"{getattr(users, 'total', len(users))} members match; shown {len(users)}."]
        for u in users:
            part = getattr(u, "participant", None)
            role = type(part).__name__.replace("ChannelParticipant", "").replace("ChatParticipant", "").lower() or "member"
            if role in ("", "self"):
                role = "member"
            rank = getattr(part, "rank", None)
            bits = [str(u.id), tl_utils.get_display_name(u)]
            if u.username:
                bits.append(f"@{u.username}")
            bits.append(role + (f" «{rank}»" if rank else ""))
            if u.bot:
                bits.append("bot")
            lines.append(" | ".join(bits))
        return "\n".join(lines)

    async def _chat_entity(self, chat):
        entity = await self._tg.get_entity(await self._readable(chat))
        if not isinstance(entity, (Channel, Chat)):
            raise ToolError("That is a person, not a group or channel.")
        return entity

    async def _export_link(self, entity, **kw):
        res = await self._tg(tlf.messages.ExportChatInviteRequest(peer=entity, **kw))
        return getattr(res, "link", None)

    async def _t_create_chat(self, cfg, kind, title, about="", users=None, username=None):
        res = await self._tg(tlf.channels.CreateChannelRequest(
            title=title, about=about or "", broadcast=True if kind == "channel" else None,
            megagroup=True if kind in ("group", "forum") else None, forum=True if kind == "forum" else None,
        ))
        entity = res.chats[0]
        notes = []
        if users:
            try:
                await self._tg(tlf.channels.InviteToChannelRequest(channel=entity, users=await self._input_users(users)))
            except Exception as e:
                notes.append(f"could not add everyone: {_explain(e) or type(e).__name__}")
        if username:
            try:
                await self._tg(tlf.channels.UpdateUsernameRequest(channel=entity, username=username.lstrip("@")))
                notes.append(f"public: https://t.me/{username.lstrip('@')}")
            except Exception as e:
                notes.append(f"username not set: {_explain(e) or type(e).__name__}")
        link = await self._export_link(entity)
        return (f"Created {kind} «{title}»: id {tl_utils.get_peer_id(entity)}, invite link {link}"
                + ("".join(f"; {n}" for n in notes)))

    async def _t_edit_chat(self, cfg, chat, title=None, about=None, username=None, photo=None, slowmode_seconds=None,
                           signatures=None, protect_content=None, discussion_group=None, direct_messages=None,
                           direct_price=None):
        entity = await self._chat_entity(chat)
        is_channel = isinstance(entity, Channel)
        done = []
        if title:
            await self._tg(tlf.channels.EditTitleRequest(entity, title) if is_channel
                           else tlf.messages.EditChatTitleRequest(entity.id, title))
            done.append("title")
        if about is not None:
            await self._tg(tlf.messages.EditChatAboutRequest(peer=entity, about=about))
            done.append("description")
        if username is not None:
            if not is_channel:
                raise ToolError("A basic group can't have a username; make it a supergroup in Telegram first.")
            await self._tg(tlf.channels.UpdateUsernameRequest(channel=entity, username=username.lstrip("@")))
            done.append("username")
        if photo:
            src = await self._file_from(photo)
            if _is_tl(src):
                pic = getattr(src, "photo", None)
                if pic is None:
                    raise ToolError("That message has no photo.")
                new = tlt.InputChatPhoto(id=tl_utils.get_input_photo(pic))
            else:
                new = tlt.InputChatUploadedPhoto(file=await self._tg.upload_file(src))
            await self._tg(tlf.channels.EditPhotoRequest(entity, new) if is_channel
                           else tlf.messages.EditChatPhotoRequest(entity.id, new))
            done.append("photo")
        if slowmode_seconds is not None:
            await self._tg(tlf.channels.ToggleSlowModeRequest(channel=entity, seconds=int(slowmode_seconds)))
            done.append("slow mode")
        if signatures is not None:
            await self._tg(tlf.channels.ToggleSignaturesRequest(entity, bool(signatures)))
            done.append("signatures")
        if protect_content is not None:
            await self._tg(tlf.messages.ToggleNoForwardsRequest(peer=entity, enabled=bool(protect_content)))
            done.append("content protection")
        if discussion_group is not None:
            group = tlt.InputChannelEmpty() if discussion_group == "" else tl_utils.get_input_channel(
                await self._peer(discussion_group))
            await self._tg(tlf.channels.SetDiscussionGroupRequest(broadcast=entity, group=group))
            done.append("discussion group")
        if direct_messages is not None or direct_price is not None:
            req = getattr(tlf.channels, "UpdatePaidMessagesPriceRequest", None)
            if req is None:
                raise ToolError("This Telethon is too old for channel direct messages; update Hikka.")
            await self._tg(req(channel=entity, send_paid_messages_stars=int(direct_price or 0),
                               broadcast_messages_allowed=bool(direct_messages if direct_messages is not None else True)))
            done.append("direct messages")
        if not done:
            raise ToolError("Nothing to change: give title, about, username, photo or another field.")
        return f"Changed: {', '.join(done)}."

    DEFAULT_RIGHTS = ("delete_messages", "ban_users", "invite_users", "pin_messages", "manage_call")
    ALL_RIGHTS = ("change_info", "post_messages", "edit_messages", "delete_messages", "ban_users", "invite_users",
                  "pin_messages", "add_admins", "manage_call", "anonymous")

    async def _t_manage_members(self, cfg, chat, action, users, rights=None, title=None):
        entity = await self._chat_entity(chat)
        is_channel = isinstance(entity, Channel)
        broadcast = is_channel and entity.broadcast
        done, failed = [], []
        if action == "add" and is_channel:
            try:
                await self._tg(tlf.channels.InviteToChannelRequest(channel=entity, users=await self._input_users(users)))
                return f"Added {len(users)}."
            except Exception as e:
                raise ToolError(_explain(e) or f"{type(e).__name__}: {e}")
        for u in users:
            try:
                user = await self._peer(u)
                if action == "add":
                    await self._tg(tlf.messages.AddChatUserRequest(entity.id, tl_utils.get_input_user(user), fwd_limit=50))
                elif action == "remove":
                    await self._tg.kick_participant(entity, user)
                elif action == "ban":
                    await self._tg.edit_permissions(entity, user, view_messages=False)
                elif action == "unban":
                    await self._tg.edit_permissions(entity, user)
                elif action == "promote":
                    wanted = set(rights or self.DEFAULT_RIGHTS + (("post_messages", "edit_messages") if broadcast else ()))
                    perms = {r: (r in wanted) for r in self.ALL_RIGHTS}
                    await self._tg.edit_admin(entity, user, title=title, **perms)
                elif action == "demote":
                    await self._tg.edit_admin(entity, user, is_admin=False, **{r: False for r in self.ALL_RIGHTS})
                else:
                    raise ToolError("action must be add, remove, ban, unban, promote or demote.")
                done.append(str(u))
            except ToolError:
                raise
            except Exception as e:
                failed.append(f"{u}: {_explain(e) or type(e).__name__}")
        out = f"{action}: done for {', '.join(done) or 'nobody'}."
        return out + (" Failed: " + "; ".join(failed) if failed else "")

    async def _t_invite_link(self, cfg, chat, title=None, expire=None, usage_limit=None, request_approval=False):
        entity = await self._chat_entity(chat)
        kw = {"title": title or None, "usage_limit": usage_limit or None, "request_needed": bool(request_approval) or None,
              "expire_date": _when(expire, cfg.tz, future=True)}
        return f"Invite link: {await self._export_link(entity, **kw)}"

    async def _t_join_chat(self, cfg, chat):
        link = _parse_link(chat) if isinstance(chat, str) else None
        if link is not None and isinstance(link[0], tuple):
            res = await self._tg(tlf.messages.ImportChatInviteRequest(link[0][1]))
        else:
            entity = await self._tg.get_entity(await self._peer(chat))
            if not isinstance(entity, Channel):
                raise ToolError("Only public groups and channels can be joined by name; use an invite link otherwise.")
            res = await self._tg(tlf.channels.JoinChannelRequest(entity))
        chats = getattr(res, "chats", None) or []
        name = f" «{tl_utils.get_display_name(chats[0])}» (id {tl_utils.get_peer_id(chats[0])})" if chats else ""
        return f"Joined{name}."

    async def _t_leave_chat(self, cfg, chat):
        entity = await self._chat_entity(chat)
        if isinstance(entity, Channel):
            await self._tg(tlf.channels.LeaveChannelRequest(entity))
        else:
            await self._tg(tlf.messages.DeleteChatUserRequest(entity.id, InputUserSelf()))
        return f"Left «{tl_utils.get_display_name(entity)}»."

    # ── discovery and details ─────────────────────────────────────────────────

    async def _t_search_global(self, cfg, query, limit=20):
        res = await self._tg(tlf.contacts.SearchRequest(q=str(query), limit=_clamp(limit, 1, 50, 20)))
        by_id = {tl_utils.get_peer_id(x): x for x in list(res.users) + list(res.chats)}
        hidden = await self._hidden(cfg)
        lines = []
        for label, peers in (("yours", res.my_results), ("public", res.results)):
            for p in peers:
                pid = tl_utils.get_peer_id(p)
                e = by_id.get(pid)
                if e is None or pid in hidden:
                    continue
                bits = [str(pid), _kind(e), tl_utils.get_display_name(e)]
                if getattr(e, "username", None):
                    bits.append(f"@{e.username}")
                members = getattr(e, "participants_count", None)
                if members:
                    bits.append(f"{members} members")
                if getattr(e, "verified", False):
                    bits.append("verified")
                bits.append(label)
                lines.append(" | ".join(bits))
        return "\n".join(lines) or "Nothing found."

    async def _t_message_details(self, cfg, chat, message_id=None):
        peer, mid = await self._message_id(chat, message_id)
        msg = await self._tg.get_messages(peer, ids=mid)
        if not msg:
            raise ToolError(f"Message #{mid} not found.")
        out = [self._line(cfg, msg)]
        entity = await self._tg.get_entity(peer)
        if isinstance(entity, Channel):
            try:
                link = await self._tg(tlf.channels.ExportMessageLinkRequest(channel=entity, id=mid))
                out.append(f"link: {link.link}")
            except Exception:
                pass
        if getattr(msg, "forwards", None):
            out.append(f"forwards: {msg.forwards}")
        if msg.edit_date:
            out.append(f"edited: {self._date(cfg, msg.edit_date)}")
        if msg.fwd_from:
            src = getattr(msg.fwd_from, "from_name", None) or self._peer_id(getattr(msg.fwd_from, "from_id", None))
            out.append(f"forwarded from: {src} ({self._date(cfg, msg.fwd_from.date)})")
        if getattr(msg, "via_bot_id", None):
            out.append(f"via bot: {msg.via_bot_id}")
        f = getattr(msg, "file", None)
        if msg.media is not None and f is not None:
            bits = [b for b in (
                f"name {f.name}" if f.name else "", f"{f.size} bytes" if f.size else "", f.mime_type or "",
                f"{f.width}x{f.height}" if getattr(f, "width", None) else "",
                f"{f.duration:.0f} s" if getattr(f, "duration", None) else "",
            ) if b]
            if bits:
                out.append("file: " + ", ".join(bits))
        for i, b in enumerate(_buttons(msg), 1):
            src = b["src"]
            extra = getattr(src, "url", None) or getattr(src, "query", None) or getattr(src, "copy_text", None)
            if extra is None and getattr(src, "data", None) is not None:
                extra = f"data {bytes(src.data)[:40]!r}"
            out.append(f"button {i}: «{b['text']}» {b['kind']}" + (f" → {extra}" if extra else ""))
        try:
            rl = await self._tg(tlf.messages.GetMessageReactionsListRequest(peer=peer, id=mid, limit=50))
            names = {tl_utils.get_peer_id(x): tl_utils.get_display_name(x) for x in list(rl.users) + list(rl.chats)}
            who = [f"{names.get(self._peer_id(r.peer_id), '?')} {getattr(r.reaction, 'emoticon', '…')}" for r in rl.reactions]
            if who:
                out.append("reacted: " + ", ".join(who))
        except Exception:
            pass
        if msg.out:
            try:
                if isinstance(entity, User):
                    req = getattr(tlf.messages, "GetOutboxReadDateRequest", None)
                    if req is None:
                        out.append("(read time: not supported by this Hikka's Telegram library)")
                    else:
                        read = await self._tg(req(peer=peer, msg_id=mid))
                        out.append(f"read at: {self._date(cfg, read.date)}")
                elif isinstance(entity, (Chat, Channel)) and not getattr(entity, "broadcast", False):
                    seen = await self._tg(tlf.messages.GetMessageReadParticipantsRequest(peer=peer, msg_id=mid))
                    users = {}
                    for r in seen:
                        users[getattr(r, "user_id", r)] = self._date(cfg, getattr(r, "date", None))
                    if users:
                        out.append("read by: " + ", ".join(f"{u} ({d})" for u, d in users.items()))
            except Exception as e:
                out.append(f"(read info unavailable: {_explain(e) or type(e).__name__})")
        return "\n".join(out)

    async def _forum(self, name, peer, **kw):
        """A forum-topic request: messages.* in new layers, channels.* (channel=) in older ones."""
        req = getattr(tlf.messages, name, None)
        if req is not None:
            return await self._tg(req(peer=peer, **kw))
        req = getattr(tlf.channels, name, None)
        if req is None:
            raise ToolError("This Telethon has no forum topics API; update Hikka.")
        return await self._tg(req(channel=peer, **kw))

    async def _t_list_topics(self, cfg, chat, query=None, limit=50):
        peer = await self._readable(chat)
        res = await self._forum("GetForumTopicsRequest", peer, offset_date=None, offset_id=0, offset_topic=0,
                                limit=_clamp(limit, 1, 100, 50), q=query or None)
        lines = [f"{getattr(res, 'count', len(res.topics))} topics."]
        for t in res.topics:
            if type(t).__name__ != "ForumTopic":
                continue
            flags = [x for x, on in (("pinned", t.pinned), ("closed", t.closed), ("hidden", t.hidden)) if on]
            unread = f" | unread {t.unread_count}" if t.unread_count else ""
            lines.append(f"topic {t.id} | {t.title}{unread}" + (f" | {', '.join(flags)}" if flags else ""))
        return "\n".join(lines)

    async def _t_wait_messages(self, cfg, chat, after_id=None, timeout=30, include_own=False):
        peer = await self._readable(chat)
        if after_id is None:
            last = await self._tg.get_messages(peer, limit=1)
            after_id = last[0].id if last else 0
        deadline = time.monotonic() + _clamp(timeout, 3, 50, 30)
        while True:
            msgs = await self._tg.get_messages(peer, limit=20, min_id=int(after_id))
            got = [m for m in msgs if include_own or not getattr(m, "out", False)]
            if got:
                got.sort(key=lambda m: m.id)
                return "\n".join(self._line(cfg, m) for m in got) + f"\n(next: after_id={max(m.id for m in msgs)})"
            if msgs:
                after_id = max(m.id for m in msgs)  # only our own messages came: keep waiting after them
            if time.monotonic() >= deadline:
                return f"Nothing new yet (after_id={after_id}). Call again to keep waiting."
            await asyncio.sleep(2)

    async def _t_list_scheduled(self, cfg, chat):
        peer = await self._readable(chat)
        res = await self._tg(tlf.messages.GetScheduledHistoryRequest(peer=peer, hash=0))
        msgs = [m for m in getattr(res, "messages", []) if getattr(m, "id", None)]
        if not msgs:
            return "No scheduled messages."
        lines = []
        for m in sorted(msgs, key=lambda x: x.date):
            body = (m.message or "")[:300]
            lines.append(f"#{m.id} goes out {self._date(cfg, m.date)}: {body or '[media]'}")
        return "\n".join(lines)

    async def _t_find_stickers(self, cfg, query=None, limit=20):
        limit = _clamp(limit, 1, 50, 20)
        if query:
            res = await self._tg(tlf.messages.SearchStickerSetsRequest(q=str(query), hash=0))
            sets = [c.set for c in getattr(res, "sets", [])]
        else:
            res = await self._tg(tlf.messages.GetAllStickersRequest(hash=0))
            sets = list(getattr(res, "sets", []))
        if not sets:
            return "No sticker packs found."
        return "\n".join(f"{s.short_name} | {s.title} | {s.count} stickers" for s in sets[:limit]) + \
            "\nsend_sticker pack=<short name> emoji=… sends one."

    async def _t_translate(self, cfg, to, text=None, chat=None, message_id=None):
        if text:
            res = await self._tg(tlf.messages.TranslateTextRequest(to_lang=str(to), text=[tlt.TextWithEntities(text=str(text), entities=[])]))
        else:
            peer, mid = await self._message_id(chat, message_id)
            res = await self._tg(tlf.messages.TranslateTextRequest(to_lang=str(to), peer=peer, id=[mid]))
        return "\n".join(r.text for r in res.result) or "(nothing translated)"

    @staticmethod
    def _stat(value):
        cur, prev = getattr(value, "current", None), getattr(value, "previous", None)
        if cur is None:
            part, total = getattr(value, "part", None), getattr(value, "total", None)
            return f"{part / total * 100:.1f}%" if part is not None and total else "?"
        delta = f" ({cur - prev:+g})" if prev is not None else ""
        return f"{cur:g}{delta}"

    async def _t_get_stats(self, cfg, chat):
        entity = await self._chat_entity(chat)
        if not isinstance(entity, Channel):
            raise ToolError("Statistics exist only for channels and supergroups.")
        req = tlf.stats.GetBroadcastStatsRequest if entity.broadcast else tlf.stats.GetMegagroupStatsRequest
        try:
            st = await self._tg(req(channel=entity))
        except Exception as e:
            raise ToolError(f"No statistics: {_explain(e) or type(e).__name__} (they need admin rights and enough members).")
        lines = []
        period = getattr(st, "period", None)
        if period:
            lines.append(f"period: {self._date(cfg, period.min_date)} – {self._date(cfg, period.max_date)}")
        for field in ("followers", "members", "views_per_post", "shares_per_post", "reactions_per_post",
                      "views_per_story", "shares_per_story", "reactions_per_story", "enabled_notifications",
                      "messages", "viewers", "posters"):
            value = getattr(st, field, None)
            if value is not None:
                lines.append(f"{field.replace('_', ' ')}: {self._stat(value)}")
        recent = getattr(st, "recent_posts_interactions", None) or []
        for r in recent[:10]:
            mid = getattr(r, "msg_id", None)
            lines.append(f"  {'post #' + str(mid) if mid else 'story ' + str(getattr(r, 'story_id', '?'))}: "
                         f"views {getattr(r, 'views', 0)}, forwards {getattr(r, 'forwards', 0)}, reactions {getattr(r, 'reactions', 0)}")
        return "\n".join(lines) or "No statistics returned."

    async def _t_admin_log(self, cfg, chat, query=None, limit=30):
        entity = await self._chat_entity(chat)
        if not isinstance(entity, Channel):
            raise ToolError("The admin log exists for channels and supergroups.")
        lines = []
        async for e in self._tg.iter_admin_log(entity, limit=_clamp(limit, 1, 100, 30), search=query or None):
            who = tl_utils.get_display_name(e.user) if getattr(e, "user", None) else str(getattr(e.original, "user_id", "?"))
            act = type(e.action).__name__.replace("ChannelAdminLogEventAction", "")
            line = f"{self._date(cfg, e.date)} {who}: {act}"
            old, new = getattr(e, "old", None), getattr(e, "new", None)
            show = lambda v: (v.message if hasattr(v, "message") and isinstance(getattr(v, "message", None), str) else str(v))[:150]  # noqa: E731
            if old is not None and not isinstance(old, bool):
                line += f" | was: {show(old)}"
            if new is not None and not isinstance(new, bool):
                line += f" | now: {show(new)}"
            lines.append(line)
        return "\n".join(lines) or "No admin actions in the last 48 hours."

    # ── privacy, blocks, contacts ─────────────────────────────────────────────

    PRIVACY_KEYS = {
        "phone_number": "InputPrivacyKeyPhoneNumber", "phone_search": "InputPrivacyKeyAddedByPhone",
        "last_seen": "InputPrivacyKeyStatusTimestamp", "profile_photo": "InputPrivacyKeyProfilePhoto",
        "bio": "InputPrivacyKeyAbout", "birthday": "InputPrivacyKeyBirthday", "forwards": "InputPrivacyKeyForwards",
        "calls": "InputPrivacyKeyPhoneCall", "calls_p2p": "InputPrivacyKeyPhoneP2P", "invites": "InputPrivacyKeyChatInvite",
        "voice_messages": "InputPrivacyKeyVoiceMessages", "gifts": "InputPrivacyKeyStarGiftsAutoSave",
    }

    @staticmethod
    def _rules_text(rules, names):
        base, plus, minus = "nobody", [], []
        for r in rules:
            kind = type(r).__name__.replace("PrivacyValue", "")
            if kind in ("AllowAll", "AllowContacts", "AllowCloseFriends", "AllowPremium", "AllowBots"):
                base = {"AllowAll": "everybody", "AllowContacts": "contacts", "AllowCloseFriends": "close friends",
                        "AllowPremium": "Premium users", "AllowBots": "bots"}[kind] if base == "nobody" else base
            elif kind in ("AllowUsers", "AllowChatParticipants"):
                plus += [names.get(u) or str(u) for u in getattr(r, "users", None) or getattr(r, "chats", [])]
            elif kind in ("DisallowUsers", "DisallowChatParticipants"):
                minus += [names.get(u) or str(u) for u in getattr(r, "users", None) or getattr(r, "chats", [])]
            elif kind == "DisallowContacts":
                minus.append("contacts")
        text = base
        if plus:
            text += " + " + ", ".join(plus)
        if minus:
            text += " − " + ", ".join(minus)
        return text

    async def _t_get_privacy(self, cfg):
        lines = []
        for name, cls in self.PRIVACY_KEYS.items():
            key = getattr(tlt, cls, None)
            if key is None:
                continue
            try:
                res = await self._tg(tlf.account.GetPrivacyRequest(key=key()))
            except Exception as e:
                lines.append(f"{name}: ({type(e).__name__})")
                continue
            names = {u.id: tl_utils.get_display_name(u) for u in res.users}
            lines.append(f"{name}: {self._rules_text(res.rules, names)}")
        return "\n".join(lines)

    async def _t_set_privacy(self, cfg, setting, who, allow_users=None, deny_users=None):
        cls = self.PRIVACY_KEYS.get(setting)
        key = getattr(tlt, cls, None) if cls else None
        if key is None:
            raise ToolError(f"Unknown setting: {setting}.")
        base = {"everybody": tlt.InputPrivacyValueAllowAll, "contacts": tlt.InputPrivacyValueAllowContacts,
                "close_friends": tlt.InputPrivacyValueAllowCloseFriends, "nobody": tlt.InputPrivacyValueDisallowAll}[who]
        rules = []
        if allow_users:
            rules.append(tlt.InputPrivacyValueAllowUsers(users=await self._input_users(allow_users)))
        if deny_users:
            rules.append(tlt.InputPrivacyValueDisallowUsers(users=await self._input_users(deny_users)))
        rules.append(base())
        res = await self._tg(tlf.account.SetPrivacyRequest(key=key(), rules=rules))
        names = {u.id: tl_utils.get_display_name(u) for u in res.users}
        return f"{setting}: {self._rules_text(res.rules, names)}"

    async def _t_list_blocked(self, cfg, limit=50):
        res = await self._tg(tlf.contacts.GetBlockedRequest(offset=0, limit=_clamp(limit, 1, 100, 50)))
        by_id = {tl_utils.get_peer_id(x): x for x in list(res.users) + list(res.chats)}
        lines = []
        for b in res.blocked:
            pid = self._peer_id(b.peer_id)
            e = by_id.get(pid)
            name = tl_utils.get_display_name(e) if e else "?"
            uname = f" @{e.username}" if e is not None and getattr(e, "username", None) else ""
            lines.append(f"{pid} | {name}{uname} | since {self._date(cfg, b.date)}")
        total = getattr(res, "count", len(lines))
        return (f"{total} blocked.\n" + "\n".join(lines)) if lines else "Nobody is blocked."

    async def _t_manage_contacts(self, cfg, action, users=None, phone=None, first_name=None, last_name=None, share_phone=False):
        if action.startswith("close_friends"):
            res = await self._tg(tlf.contacts.GetContactsRequest(hash=0))
            close = {u.id: u for u in getattr(res, "users", []) if getattr(u, "close_friend", False)}
            if action != "close_friends":
                if not users:
                    raise ToolError("users is required.")
                ids = set(close)
                for raw in users:
                    peer = await self._peer(raw)
                    uid = getattr(peer, "user_id", None)
                    if uid is None:
                        raise ToolError(f"{raw} is not a person.")
                    (ids.add if action == "close_friends_add" else ids.discard)(uid)
                await self._tg(tlf.contacts.EditCloseFriendsRequest(id=sorted(ids)))
                return f"Close friends now: {len(ids)}."
            if not close:
                return "The close friends list is empty."
            return "Close friends:\n" + "\n".join(
                f"{u.id} | {tl_utils.get_display_name(u)}" + (f" | @{u.username}" if u.username else "") for u in close.values())
        if action == "add" and phone:
            res = await self._tg(tlf.contacts.ImportContactsRequest(contacts=[tlt.InputPhoneContact(
                client_id=int(time.time()), phone=str(phone), first_name=first_name or str(phone), last_name=last_name or "")]))
            if not res.users:
                return f"No Telegram account found for {phone} (or their privacy hides it)."
            u = res.users[0]
            return f"Added contact {tl_utils.get_display_name(u)} (id {u.id})."
        if not users:
            raise ToolError("users is required (or phone for add).")
        done = []
        for raw in users:
            peer = await self._peer(raw)
            if action == "add":
                entity = await self._tg.get_entity(peer)
                await self._tg(tlf.contacts.AddContactRequest(
                    id=tl_utils.get_input_user(peer), first_name=first_name or entity.first_name or "",
                    last_name=last_name if last_name is not None else (entity.last_name or ""), phone="",
                    add_phone_privacy_exception=bool(share_phone) or None))
            elif action == "delete":
                await self._tg(tlf.contacts.DeleteContactsRequest(id=[tl_utils.get_input_user(peer)]))
            elif action == "block":
                await self._tg(tlf.contacts.BlockRequest(id=peer))
            elif action == "unblock":
                await self._tg(tlf.contacts.UnblockRequest(id=peer))
            else:
                raise ToolError("action must be add, delete, block or unblock.")
            done.append(str(raw))
        return f"{action}: {', '.join(done)}."

    # ── the account's profile ─────────────────────────────────────────────────

    async def _t_update_profile(self, cfg, first_name=None, last_name=None, bio=None, username=None, photo=None,
                                delete_photo=False, birthday=None, personal_channel=None, emoji_status=None,
                                emoji_status_until=None, online=None):
        done = []
        if first_name is not None or last_name is not None or bio is not None:
            await self._tg(tlf.account.UpdateProfileRequest(first_name=first_name, last_name=last_name, about=bio))
            done += [n for n, v in (("first name", first_name), ("last name", last_name), ("bio", bio)) if v is not None]
        if username is not None:
            await self._tg(tlf.account.UpdateUsernameRequest(username=str(username).lstrip("@")))
            done.append("username")
        if delete_photo:
            photos = await self._tg.get_profile_photos("me", limit=1)
            if photos:
                await self._tg(tlf.photos.DeletePhotosRequest(id=[tl_utils.get_input_photo(photos[0])]))
                done.append("photo deleted")
        if photo:
            src = await self._file_from(photo)
            if _is_tl(src):
                pic = getattr(src, "photo", None)
                if pic is None:
                    raise ToolError("That message has no photo.")
                await self._tg(tlf.photos.UpdateProfilePhotoRequest(id=tl_utils.get_input_photo(pic)))
            else:
                await self._tg(tlf.photos.UploadProfilePhotoRequest(file=await self._tg.upload_file(src)))
            done.append("photo")
        if birthday is not None:
            bd = None
            if birthday:
                m = re.fullmatch(r"(\d{1,2})\.(\d{1,2})(?:\.(\d{4}))?", str(birthday).strip())
                if not m:
                    raise ToolError("birthday must be DD.MM or DD.MM.YYYY.")
                bd = tlt.Birthday(day=int(m.group(1)), month=int(m.group(2)), year=int(m.group(3)) if m.group(3) else None)
            await self._tg(tlf.account.UpdateBirthdayRequest(birthday=bd))
            done.append("birthday")
        if personal_channel is not None:
            ch = tlt.InputChannelEmpty() if personal_channel == "" else tl_utils.get_input_channel(await self._peer(personal_channel))
            await self._tg(tlf.account.UpdatePersonalChannelRequest(channel=ch))
            done.append("personal channel")
        if emoji_status is not None:
            until = _when(emoji_status_until, cfg.tz, future=True)
            if emoji_status in ("", 0):
                status = tlt.EmojiStatusEmpty()
            elif str(emoji_status).isdigit():
                status = tlt.EmojiStatus(document_id=int(emoji_status), until=until)
            else:
                gift = await self._tg(tlf.payments.GetUniqueStarGiftRequest(slug=str(emoji_status)))
                status = tlt.InputEmojiStatusCollectible(collectible_id=gift.gift.id, until=until)
            await self._tg(tlf.account.UpdateEmojiStatusRequest(emoji_status=status))
            done.append("emoji status")
        if online is not None:
            await self._tg(tlf.account.UpdateStatusRequest(offline=not online))
            done.append("online" if online else "offline")
        if not done:
            raise ToolError("Nothing to change.")
        try:  # the cached account info is stale now; other parts rely on it being set
            self._me = await self._tg.get_me()
        except Exception:
            logger.debug("TgMcp: get_me after profile change failed", exc_info=True)
        return "Profile changed: " + ", ".join(done) + "."

    # ── sessions ──────────────────────────────────────────────────────────────

    async def _t_list_sessions(self, cfg):
        res = await self._tg(tlf.account.GetAuthorizationsRequest())
        lines = []
        for a in res.authorizations:
            flags = [x for x, on in (("this userbot", a.current), ("official app", a.official_app),
                                     ("waiting for 2FA", getattr(a, "password_pending", False))) if on]
            lines.append(
                f"hash {a.hash} | {a.device_model}, {a.platform} {a.system_version} | {a.app_name} {a.app_version} | "
                f"{a.country} {a.region}, IP {a.ip} | active {self._date(cfg, a.date_active)}, since {self._date(cfg, a.date_created)}"
                + (f" | {', '.join(flags)}" if flags else "")
            )
        return "\n".join(lines)

    async def _t_terminate_session(self, cfg, hash=None, all_others=False):
        if all_others:
            await self._tg(tlf.auth.ResetAuthorizationsRequest())
            return "All other devices are logged out (this userbot stays)."
        if hash in (None, "", 0, "0"):
            raise ToolError("Give hash (from list_sessions) or all_others: true.")
        res = await self._tg(tlf.account.GetAuthorizationsRequest())
        target = next((a for a in res.authorizations if str(a.hash) == str(hash)), None)
        if target is None:
            raise ToolError(f"No session with hash {hash}.")
        if target.current:
            raise ToolError("That is this userbot's own session; it is never ended from here.")
        await self._tg(tlf.account.ResetAuthorizationRequest(hash=int(target.hash)))
        return f"Logged out {target.device_model} ({target.app_name})."

    # ── stars and gifts ───────────────────────────────────────────────────────

    @staticmethod
    def _stars(amount):
        if amount is None:
            return "?"
        value = getattr(amount, "amount", amount)
        nanos = getattr(amount, "nanos", 0) or 0
        return f"{value + nanos / 1e9:g}"

    async def _t_stars_status(self, cfg, limit=10):
        res = await self._tg(tlf.payments.GetStarsStatusRequest(peer=InputPeerSelf()))
        lines = [f"Balance: {self._stars(res.balance)} ⭐"]
        names = {tl_utils.get_peer_id(x): tl_utils.get_display_name(x) for x in list(getattr(res, "users", [])) + list(getattr(res, "chats", []))}
        for t in (getattr(res, "history", None) or [])[:_clamp(limit, 1, 50, 10)]:
            peer = getattr(t.peer, "peer", None)
            who = names.get(self._peer_id(peer)) if peer is not None else type(t.peer).__name__.replace("StarsTransactionPeer", "")
            what = [x for x, on in (("gift", getattr(t, "gift", False)), ("reaction", getattr(t, "reaction", False)),
                                    ("refund", getattr(t, "refund", False))) if on]
            lines.append(f"{self._date(cfg, t.date)} {self._stars(t.amount)} ⭐ {who or ''} {getattr(t, 'title', '') or ''}"
                         + (f" ({', '.join(what)})" if what else ""))
        return "\n".join(lines)

    async def _t_gift_catalog(self, cfg, limit=50, available_only=True):
        res = await self._tg(tlf.payments.GetStarGiftsRequest(hash=0))
        lines = []
        for g in getattr(res, "gifts", []):
            if available_only and getattr(g, "sold_out", False):
                continue
            emoji = next((a.alt for a in getattr(g.sticker, "attributes", []) if getattr(a, "alt", None)), "")
            bits = [f"id {g.id}", f"{emoji} {getattr(g, 'title', None) or ''}".strip(), f"{g.stars} ⭐"]
            if getattr(g, "limited", False):
                bits.append(f"left {g.availability_remains}/{g.availability_total}")
            if getattr(g, "upgrade_stars", None):
                bits.append(f"upgrade to NFT +{g.upgrade_stars} ⭐")
            if getattr(g, "require_premium", False):
                bits.append("Premium only")
            lines.append(" | ".join(bits))
            if len(lines) >= _clamp(limit, 1, 200, 50):
                break
        return "\n".join(lines) or "No gifts available."

    async def _pay_stars(self, invoice):
        form = await self._tg(tlf.payments.GetPaymentFormRequest(invoice=invoice))
        price = None
        for p in getattr(getattr(form, "invoice", None), "prices", None) or []:
            price = (price or 0) + p.amount
        await self._tg(tlf.payments.SendStarsFormRequest(form_id=form.form_id, invoice=invoice))
        return price

    async def _t_send_gift(self, cfg, to, gift_id, message=None, hide_name=False, include_upgrade=False):
        peer = await self._peer(to)
        invoice = tlt.InputInvoiceStarGift(
            peer=peer, gift_id=int(gift_id), hide_name=bool(hide_name) or None, include_upgrade=bool(include_upgrade) or None,
            message=tlt.TextWithEntities(text=str(message), entities=[]) if message else None,
        )
        price = await self._pay_stars(invoice)
        return f"Gift sent{f' for {price} ⭐' if price else ''}."

    async def _saved_gift(self, gift, chat=None):
        if isinstance(gift, str) and not gift.strip().isdigit():
            return tlt.InputSavedStarGiftSlug(slug=gift.strip().rsplit("/", 1)[-1])
        if chat not in (None, "", "me"):
            return tlt.InputSavedStarGiftChat(peer=await self._peer(chat), saved_id=int(gift))
        return tlt.InputSavedStarGiftUser(msg_id=int(gift))

    async def _t_manage_gift(self, cfg, action, gift, chat=None, to=None, keep_details=True):
        ref = await self._saved_gift(gift, chat)
        if action in ("show", "hide"):
            await self._tg(tlf.payments.SaveStarGiftRequest(stargift=ref, unsave=True if action == "hide" else None))
            return f"Gift {'hidden from' if action == 'hide' else 'shown on'} the profile."
        if action == "convert":
            await self._tg(tlf.payments.ConvertStarGiftRequest(stargift=ref))
            return "Gift converted to Stars."
        if action == "pin":
            owner = await self._story_peer(chat)
            await self._tg(tlf.payments.ToggleStarGiftsPinnedToTopRequest(peer=owner, stargift=[ref]))
            return "Gift pinned to the top of the profile."
        if action == "upgrade":
            try:
                await self._tg(tlf.payments.UpgradeStarGiftRequest(stargift=ref, keep_original_details=bool(keep_details) or None))
                return "Gift upgraded to NFT."
            except Exception as e:
                if "PAYMENT" not in str(e).upper():
                    raise
            price = await self._pay_stars(tlt.InputInvoiceStarGiftUpgrade(stargift=ref, keep_original_details=bool(keep_details) or None))
            return f"Gift upgraded to NFT for {price} ⭐."
        if action == "transfer":
            if to in (None, ""):
                raise ToolError("transfer needs to.")
            dest = await self._peer(to)
            try:
                await self._tg(tlf.payments.TransferStarGiftRequest(stargift=ref, to_id=dest))
                return "NFT transferred."
            except Exception as e:
                if "PAYMENT" not in str(e).upper():
                    raise
            price = await self._pay_stars(tlt.InputInvoiceStarGiftTransfer(stargift=ref, to_id=dest))
            return f"NFT transferred for {price} ⭐."
        raise ToolError("action must be show, hide, convert, upgrade, transfer or pin.")

    # ── more ways to send ─────────────────────────────────────────────────────

    @staticmethod
    def _twe_or_str(cls, field, text):
        """Text for a field that is TextWithEntities in new layers and a plain string in old ones."""
        ann = str(getattr(cls.__init__, "__annotations__", {}).get(field, ""))
        return tlt.TextWithEntities(text=text, entities=[]) if "TextWithEntities" in ann else text

    async def _send_media(self, cfg, chat, media, reply_to=None, comment_to=None, direct=False, silent=False,
                          schedule=None, allow_paid_stars=None):
        peer, kw = await self._dest(cfg, chat, reply_to, comment_to, direct, silent, schedule, allow_paid_stars)
        msg = await self._client_send(self._tg.send_file, peer, media, **kw)
        return msg

    async def _t_send_poll(self, cfg, chat, question, options, quiz=False, correct=None, explanation=None, anonymous=True,
                           multiple=False, close_in_seconds=None, reply_to=None, **send):
        if quiz and not correct:
            raise ToolError("A quiz needs correct (the number of the right option).")
        answers = [tlt.PollAnswer(text=self._twe_or_str(tlt.PollAnswer, "text", str(o)), option=bytes([i]))
                   for i, o in enumerate(options[:12])]
        poll = tlt.Poll(id=int.from_bytes(__import__("os").urandom(7), "big"), question=self._twe_or_str(tlt.Poll, "question", str(question)),
                        answers=answers, hash=0, quiz=bool(quiz) or None, public_voters=not anonymous or None,
                        multiple_choice=bool(multiple) or None, close_period=close_in_seconds) \
            if "hash" in tlt.Poll.__init__.__code__.co_varnames else \
            tlt.Poll(id=int.from_bytes(__import__("os").urandom(7), "big"), question=self._twe_or_str(tlt.Poll, "question", str(question)),
                     answers=answers, quiz=bool(quiz) or None, public_voters=not anonymous or None,
                     multiple_choice=bool(multiple) or None, close_period=close_in_seconds)
        correct_ann = str(tlt.InputMediaPoll.__init__.__annotations__.get("correct_answers", ""))
        right = None
        if quiz:
            right = [int(correct) - 1] if "int" in correct_ann else [bytes([int(correct) - 1])]
        media = tlt.InputMediaPoll(poll=poll, correct_answers=right, solution=explanation or None,
                                   solution_entities=[] if explanation else None)
        try:
            msg = await self._send_media(cfg, chat, media, reply_to, **send)
        except MediaInvalidError:
            entity = await self._tg.get_entity(await self._target(chat))
            if isinstance(entity, User) and not entity.is_self:
                raise ToolError("Telegram doesn't let user accounts send polls in private chats: only in groups, "
                                "channels and Saved Messages.")
            raise
        return f"Poll sent: #{msg.id}"

    async def _t_vote_poll(self, cfg, chat, options, message_id=None):
        peer, mid = await self._message_id(chat, message_id)
        msg = await self._tg.get_messages(peer, ids=mid)
        poll = getattr(getattr(msg, "media", None), "poll", None)
        if poll is None:
            raise ToolError("That message is not a poll.")
        texts = [self._poll_answer_text(a) for a in poll.answers]
        chosen = []
        for o in options or []:
            if isinstance(o, int) or str(o).isdigit():
                i = int(o) - 1
            else:
                i = next((k for k, t in enumerate(texts) if t.lower() == str(o).lower()), -1)
            if not 0 <= i < len(texts):
                raise ToolError(f"No option {o!r}. Options: " + "; ".join(f"{k + 1}) {t}" for k, t in enumerate(texts)))
            chosen.append(poll.answers[i].option)
        await self._tg(tlf.messages.SendVoteRequest(peer=peer, msg_id=mid, options=chosen))
        return "Vote taken back." if not chosen else "Voted: " + ", ".join(texts[poll.answers.index(next(a for a in poll.answers if a.option == c))] for c in chosen)

    @staticmethod
    def _poll_answer_text(a):
        return a.text if isinstance(a.text, str) else getattr(a.text, "text", "")

    async def _t_send_extra(self, cfg, chat, kind, emoji="🎲", latitude=None, longitude=None, title=None, address=None,
                            phone=None, first_name=None, last_name=None, reply_to=None, **send):
        if kind == "dice":
            media = tlt.InputMediaDice(emoticon=emoji or "🎲")
        elif kind in ("location", "venue"):
            if latitude is None or longitude is None:
                raise ToolError("latitude and longitude are required.")
            geo = tlt.InputGeoPoint(lat=float(latitude), long=float(longitude))
            media = tlt.InputMediaGeoPoint(geo_point=geo) if kind == "location" else tlt.InputMediaVenue(
                geo_point=geo, title=title or "", address=address or "", provider="", venue_id="", venue_type="")
        elif kind == "contact":
            if not phone:
                raise ToolError("phone is required.")
            media = tlt.InputMediaContact(phone_number=str(phone), first_name=first_name or "", last_name=last_name or "", vcard="")
        else:
            raise ToolError("kind must be dice, location, venue or contact.")
        msg = await self._send_media(cfg, chat, media, reply_to, **send)
        value = getattr(getattr(msg, "media", None), "value", None)
        return f"Sent: #{msg.id}" + (f" — it shows {value}" if kind == "dice" and value is not None else "")

    async def _t_send_sticker(self, cfg, chat, emoji=None, pack=None, index=1, reply_to=None, **send):
        if pack:
            res = await self._tg(tlf.messages.GetStickerSetRequest(
                stickerset=tlt.InputStickerSetShortName(short_name=str(pack).rsplit("/", 1)[-1]), hash=0))
            docs = list(res.documents)
            if emoji:
                wanted = {d for p in res.packs if emoji in p.emoticon for d in p.documents}
                docs = [d for d in docs if d.id in wanted] or docs
        elif emoji:
            res = await self._tg(tlf.messages.GetStickersRequest(emoticon=str(emoji), hash=0))
            docs = list(getattr(res, "stickers", []))
        else:
            raise ToolError("Give emoji and/or pack.")
        if not docs:
            raise ToolError("No sticker found.")
        doc = docs[min(max(int(index or 1), 1), len(docs)) - 1]
        msg = await self._send_media(cfg, chat, doc, reply_to, **send)
        return f"Sticker sent: #{msg.id}"

    async def _t_story_action(self, cfg, chat, story_id, action, text=None, reaction=None, caption=None, privacy=None, users=None):
        peer = await self._story_peer(chat)
        sid = int(story_id)
        if action == "view":
            await self._tg(tlf.stories.ReadStoriesRequest(peer=peer, max_id=sid))
            return f"Story {sid} marked as seen."
        if action == "react":
            rx = tlt.ReactionEmoji(emoticon=reaction or "❤️") if not str(reaction or "").isdigit() else tlt.ReactionCustomEmoji(document_id=int(reaction))
            await self._tg(tlf.stories.SendReactionRequest(peer=peer, story_id=sid, reaction=rx, add_to_recent=True))
            return f"Reacted to story {sid}."
        if action == "reply":
            if not text:
                raise ToolError("reply needs text.")
            await self._guard_send(cfg, peer)
            res = await self._tg(tlf.messages.SendMessageRequest(
                peer=peer, message=str(text), reply_to=tlt.InputReplyToStory(peer=peer, story_id=sid)))
            ids = self._sent_ids(res)
            return f"Replied to story {sid}" + (f": #{ids[0]}" if ids else ".")
        if action in ("pin", "unpin"):
            await self._tg(tlf.stories.TogglePinnedRequest(peer=peer, id=[sid], pinned=action == "pin"))
            return f"Story {sid} {'pinned to' if action == 'pin' else 'removed from'} the profile."
        if action == "edit":
            kw = {}
            if caption is not None:
                body, entities = await self._tg._parse_message_text(str(caption), None)
                kw.update(caption=body, entities=entities or [])
            if privacy:
                kw["privacy_rules"] = await self._privacy_rules(privacy, users)
            if not kw:
                raise ToolError("edit needs caption and/or privacy.")
            await self._tg(tlf.stories.EditStoryRequest(peer=peer, id=sid, **kw))
            return f"Story {sid} edited."
        raise ToolError("action must be view, react, reply, edit, pin or unpin.")

    async def _privacy_rules(self, privacy, users=None):
        if privacy == "selected":
            if not users:
                raise ToolError("privacy=selected needs users.")
            return [tlt.InputPrivacyValueAllowUsers(users=await self._input_users(users))]
        rules = {"everyone": tlt.InputPrivacyValueAllowAll, "contacts": tlt.InputPrivacyValueAllowContacts,
                 "close_friends": tlt.InputPrivacyValueAllowCloseFriends}.get(privacy)
        if rules is None:
            raise ToolError("privacy must be everyone, contacts, close_friends or selected.")
        return [rules()]

    async def _t_manage_scheduled(self, cfg, chat, action, message_ids):
        peer = (await self._target(chat))[0]
        ids = [int(i) for i in message_ids][:100]
        if action == "send_now":
            await self._tg(tlf.messages.SendScheduledMessagesRequest(peer=peer, id=ids))
            return f"Sent now: {len(ids)}."
        if action == "delete":
            await self._tg(tlf.messages.DeleteScheduledMessagesRequest(peer=peer, id=ids))
            return f"Deleted scheduled: {len(ids)}."
        raise ToolError("action must be send_now or delete.")

    async def _t_save_draft(self, cfg, chat, text, reply_to=None, format="plain"):
        peer, link_id, _ = await self._target(chat)
        body, entities = await self._tg._parse_message_text(str(text), self._parse_mode(format))
        reply = reply_to or link_id
        reply_cls = getattr(tlt, "InputReplyToMessage", None)
        try:
            if reply and reply_cls is None:
                raise TypeError("no InputReplyToMessage")
            req = tlf.messages.SaveDraftRequest(
                peer=peer, message=body, entities=entities or None,
                reply_to=reply_cls(reply_to_msg_id=int(reply)) if reply else None)
        except TypeError:  # older layers: reply_to_msg_id
            req = tlf.messages.SaveDraftRequest(peer=peer, message=body, entities=entities or None,
                                                reply_to_msg_id=int(reply) if reply else None)
        await self._tg(req)
        return "Draft cleared." if not body else "Draft saved: the owner sees it in the input field of that chat."

    # ── the account's chat list ───────────────────────────────────────────────

    async def _t_chat_settings(self, cfg, chat, mute_minutes=None, archive=None, pin=None, mark_unread=None,
                               auto_delete_seconds=None, report_spam=None):
        peer = await self._readable(chat)
        done = []
        if mute_minutes is not None:
            until = 0 if mute_minutes == 0 else (MUTE_FOREVER if mute_minutes < 0 else int(time.time()) + int(mute_minutes) * 60)
            await self._tg(UpdateNotifySettingsRequest(peer=InputNotifyPeer(peer), settings=InputPeerNotifySettings(mute_until=until)))
            done.append("unmuted" if until == 0 else "muted")
        if archive is not None:
            await self._tg.edit_folder(peer, 1 if archive else 0)
            done.append("archived" if archive else "unarchived")
        if pin is not None:
            await self._tg(tlf.messages.ToggleDialogPinRequest(peer=tlt.InputDialogPeer(peer=peer), pinned=bool(pin) or None))
            done.append("pinned" if pin else "unpinned")
        if mark_unread is not None:
            await self._tg(tlf.messages.MarkDialogUnreadRequest(peer=tlt.InputDialogPeer(peer=peer), unread=bool(mark_unread) or None))
            done.append("marked unread" if mark_unread else "unread mark removed")
        if auto_delete_seconds is not None:
            await self._tg(tlf.messages.SetHistoryTTLRequest(peer=peer, period=int(auto_delete_seconds)))
            done.append(f"auto-delete {auto_delete_seconds} s" if auto_delete_seconds else "auto-delete off")
        if report_spam:
            await self._tg(tlf.messages.ReportSpamRequest(peer=peer))
            done.append("reported as spam")
        if not done:
            raise ToolError("Nothing to change.")
        return "Done: " + ", ".join(done) + "."

    async def _t_delete_chat(self, cfg, chat, for_everyone=False, clear_only=False, destroy=False):
        peer = await self._readable(chat)
        entity = await self._tg.get_entity(peer)
        name = tl_utils.get_display_name(entity)
        if destroy:
            if not isinstance(entity, Channel) or not entity.creator:
                raise ToolError("Only a group or channel the account created can be destroyed.")
            await self._tg(tlf.channels.DeleteChannelRequest(channel=entity))
            return f"«{name}» deleted for everyone."
        if clear_only:
            await self._tg(tlf.messages.DeleteHistoryRequest(peer=peer, max_id=0, just_clear=True, revoke=bool(for_everyone) or None))
            return f"History of «{name}» cleared."
        await self._tg.delete_dialog(entity, revoke=bool(for_everyone))
        return f"«{name}» removed from the chat list" + (" and deleted for both sides." if for_everyone else ".")

    async def _t_manage_topic(self, cfg, chat, action, topic_id=None, title=None, icon_emoji_id=None):
        peer = await self._readable(chat)
        if action == "create":
            if not title:
                raise ToolError("create needs title.")
            res = await self._forum("CreateForumTopicRequest", peer, title=title, icon_emoji_id=icon_emoji_id)
            ids = self._sent_ids(res)
            return f"Topic «{title}» created" + (f": id {ids[0]}" if ids else ".")
        if not topic_id:
            raise ToolError("topic_id is required.")
        tid = int(topic_id)
        if action == "delete":
            await self._forum("DeleteTopicHistoryRequest", peer, top_msg_id=tid)
            return f"Topic {tid} deleted."
        if action in ("pin", "unpin"):
            await self._forum("UpdatePinnedForumTopicRequest", peer, topic_id=tid, pinned=action == "pin")
            return f"Topic {tid} {action}ned."
        kw = {"edit": {"title": title, "icon_emoji_id": icon_emoji_id}, "close": {"closed": True},
              "reopen": {"closed": False}, "hide": {"hidden": True}, "unhide": {"hidden": False}}.get(action)
        if kw is None:
            raise ToolError("Unknown action.")
        await self._forum("EditForumTopicRequest", peer, topic_id=tid, **kw)
        return f"Topic {tid}: {action} done."


    # ── command ───────────────────────────────────────────────────────────────

    async def mcpcmd(self, message):
        """[restart] — connection to the relay server; restart reconnects"""
        if (utils.get_args_raw(message) or "").strip().lower() == "restart":
            self._stop_reason = None
            if self._task:
                self._task.cancel()
            self._task = asyncio.ensure_future(self._run())
            await utils.answer(message, self.strings("restarted"))
            return
        cfg = self._cfg()
        await utils.answer(
            message,
            self.strings("status").format(
                account=utils.escape_html(cfg.account or "—"),
                state=utils.escape_html(self._state),
                url=utils.escape_html(_ws_url(cfg.url) if cfg.url else "—"),
                send=self.strings("on") if cfg.allow_send else self.strings("off"),
                manage=self.strings("on") if cfg.allow_manage else self.strings("relay_off"),
                account_sw=self.strings("on") if cfg.allow_account else self.strings("relay_off"),
                security=self.strings("on") if cfg.allow_security else self.strings("relay_off"),
                payments=self.strings("on") if cfg.allow_payments else self.strings("relay_off"),
                confirm=utils.escape_html(", ".join(cfg.confirm) or "—"),
                calls=self._calls,
            ),
        )
