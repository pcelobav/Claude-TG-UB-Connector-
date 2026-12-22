import asyncio, base64, io
from types import SimpleNamespace as NS
from datetime import datetime, timezone, timedelta
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE

# ── buttons: old-style classes, new-style typed buttons, rich message buttons ──
class OldCallback:  # mimics a pre-233 KeyboardButtonCallback
    CONSTRUCTOR_ID = 1
    def __init__(self, text, data): self.text, self.data = text, data
OldCallback.__name__ = "KeyboardButtonCallback"
class OldUrl:
    CONSTRUCTOR_ID = 2
    def __init__(self, text, url): self.text, self.url = text, url
OldUrl.__name__ = "KeyboardButtonUrl"
old_msg = NS(reply_markup=NS(rows=[NS(buttons=[OldCallback("Да", b"y"), OldUrl("Сайт", "https://x")])]), rich_message=None)
assert [(b["text"], b["kind"]) for b in M._buttons(old_msg)] == [("Да", "callback"), ("Сайт", "url")]
new_msg = NS(reply_markup=T.ReplyInlineMarkup(rows=[T.KeyboardInlineButtonRow(buttons=[
    T.KeyboardInlineButton(text="Ok", type=T.InlineButtonTypeCallback(data=b"ok")),
    T.KeyboardInlineButton(text="Find", type=T.InlineButtonTypeSwitchInline(query="cats"))])]), rich_message=None)
assert [(b["text"], b["kind"]) for b in M._buttons(new_msg)] == [("Ok", "callback"), ("Find", "switchinline")]
kb = NS(reply_markup=T.ReplyKeyboardMarkup(rows=[T.KeyboardButtonRow(buttons=[T.KeyboardButton(text="Меню", type=T.ButtonTypeDefault()), T.KeyboardButton(text="Телефон", type=T.ButtonTypeRequestPhone())])]), rich_message=None)
assert [(b["kind"]) for b in M._buttons(kb)] == ["text", "requestphone"]
rich = T.RichMessage(blocks=[
    T.PageBlockParagraph(text=T.TextConcat(texts=[T.TextBold(text=T.TextPlain(text="Привет")), T.TextPlain(text=", выберите:")])),
    T.PageBlockButtonRow(buttons=[T.PageButton(text=T.TextPlain(text="Контакты"), type=T.InlineButtonTypeCallback(data=b"c"), style=T.RichButtonStyle(bg_primary=True)),
                                  T.PageButton(text=T.TextPlain(text="ИИ"), type=T.InlineButtonTypeCallback(data=b"ai"))]),
], photos=[], documents=[])
rmsg = NS(reply_markup=None, rich_message=rich)
assert M._rich_text(rich.blocks) == "Привет, выберите:", M._rich_text(rich.blocks)
assert [(b["text"], b["kind"]) for b in M._buttons(rmsg)] == [("Контакты", "callback"), ("ИИ", "callback")]
print("buttons parse ok")

async def main():
    m = mod(); cfg = m._cfg()
    # a rich bot message with reactions and views as message 70
    HIST[69].rich_message = rich; HIST[69].reply_markup = None; HIST[69].message = "fallback"
    HIST[69].reactions = T.MessageReactions(results=[T.ReactionCount(reaction=T.ReactionEmoji("👍"), count=3, chosen_order=0)])
    HIST[69].views = 120; HIST[69].replies = T.MessageReplies(replies=4, replies_pts=0, comments=True)
    line = m._line(cfg, HIST[69])
    assert "Привет, выберите:" in line and "fallback" not in line and "views 120" in line and "comments 4" in line and "reactions 👍3*" in line and "buttons: [1 Контакты] [2 ИИ]" in line, line
    print(line)

    calls = []
    async def call(req):
        calls.append(req)
        if isinstance(req, F.messages.GetBotCallbackAnswerRequest):
            HIST[69].message = "after"; return T.messages.BotCallbackAnswer(cache_time=0, message="Готово")
        if isinstance(req, F.messages.SendReactionRequest): return None
        if isinstance(req, F.messages.TranscribeAudioRequest):
            return T.messages.TranscribedAudio(transcription_id=1, text="привет как дела", pending=len([c for c in calls if isinstance(c, F.messages.TranscribeAudioRequest)]) < 2, trial_remains_num=2)
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call(req)
    M.asyncio_sleep = asyncio.sleep
    async def nosleep(*a): pass
    M.asyncio.sleep = nosleep
    out = await m._t_press_button(cfg, "https://t.me/durov/70", "ии")
    req = [c for c in calls if isinstance(c, F.messages.GetBotCallbackAnswerRequest)][0]
    assert req.data == b"ai" and req.msg_id == 70 and "Bot notice: Готово" in out and "Message now:" in out, out
    try: await m._t_press_button(cfg, "https://t.me/durov/70", 5); raise SystemExit("bad index ok?")
    except M.ToolError as e: assert "pick 1…2" in str(e)
    HIST[70].reply_markup = kb.reply_markup; HIST[70].rich_message = None
    try: await m._t_press_button(cfg, "@durov", "Телефон", message_id=71); raise SystemExit("phone pressed")
    except M.ToolError as e: assert "phone" in str(e)
    print("press_button ok")

    await m._t_send_reaction(cfg, "https://t.me/durov/5", reaction="🔥")
    r = calls[-1]; assert r.msg_id == 5 and r.reaction[0].emoticon == "🔥"
    out = await m._t_transcribe_voice(cfg, "@durov", message_id=9)
    assert out.startswith("привет как дела") and "left: 2" in out, out
    print("reaction/transcribe ok")

    # send_message: comment_to, schedule, reply via link, paid
    sent = []
    async def send_message(peer, text, **kw):
        sent.append(kw); return NS(id=500, date=BASE, chat_id=-1)
    m._tg.send_message = send_message
    await m._t_send_message(cfg, "@durov", "hi", comment_to=12)
    assert sent[-1].get("comment_to") == 12 and "reply_to" not in sent[-1]
    await m._t_send_message(cfg, "t.me/durov/33", "hi", schedule="in 2h", silent=True, allow_paid_stars=10)
    k = sent[-1]; assert k["reply_to"] == 33 and k["silent"] and k["allow_paid_stars"] == 10 and k["schedule"] > datetime.now(timezone.utc) + timedelta(minutes=119), k
    try: await m._t_send_message(cfg, "@durov", "x", schedule="2020-01-01"); raise SystemExit("past schedule")
    except M.ToolError: pass
    print("send_message ok")

    # direct messages of a channel
    chan = T.Channel(id=10, title="Ch", photo=None, date=None, broadcast=True, linked_monoforum_id=11, access_hash=1)
    mono = T.Channel(id=11, title="Ch DMs", photo=None, date=None, monoforum=True, access_hash=2)
    async def ge(p): return chan
    m._tg.get_entity = ge
    async def call2(req):
        if isinstance(req, F.channels.GetFullChannelRequest): return NS(chats=[chan, mono])
        if isinstance(req, F.messages.SendMessageRequest):
            calls.append(req); return T.Updates(updates=[T.UpdateMessageID(id=77, random_id=1)], users=[], chats=[], date=BASE, seq=0)
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call2(req)
    peer = await m._direct_peer("x")
    assert isinstance(peer, T.InputPeerChannel) and peer.channel_id == 11
    await m._t_send_message(cfg, "@durov", "hello", direct=True)
    async def pmt(text, mode): return text, []
    m._tg._parse_message_text = pmt
    out = await m._t_send_message(cfg, "@durov", "answer", direct_user="@durov")
    req = calls[-1]; assert isinstance(req.reply_to, T.InputReplyToMonoForum) and req.peer.channel_id == 11 and "#77" in out, out
    print("direct ok")

    # send_file from text and from a URL-less message link
    files = []
    async def send_file(peer, f, **kw):
        files.append((f, kw)); return NS(id=600, chat_id=-1)
    m._tg.send_file = send_file
    out = await m._t_send_file(cfg, "@durov", file_text="a,b\n1,2", file_name="t.csv", caption="data")
    f, kw = files[-1]; assert isinstance(f, io.BytesIO) and f.name == "t.csv" and f.getvalue() == b"a,b\n1,2" and kw["caption"] == "data", kw
    photo = T.Photo(id=1, access_hash=0, file_reference=b"", date=BASE, sizes=[], dc_id=1)
    HIST[59].media = T.MessageMediaPhoto(photo=photo)
    await m._t_send_file(cfg, "me", file="https://t.me/durov/60")
    assert isinstance(files[-1][0], T.MessageMediaPhoto)
    print("send_file ok")

    # read_file
    doc = T.Document(id=1, access_hash=0, file_reference=b"", date=None, mime_type="text/csv", size=20, dc_id=1, attributes=[])
    HIST[79].document = doc; HIST[79].file = NS(name="a.csv")
    async def dl(msg, file=None, thumb=None): return "x,y\nпривет".encode()
    m._tg.download_media = dl
    out = await m._t_read_file(cfg, "@durov", message_id=80)
    assert out.endswith("x,y\nпривет"), out
    HIST[80].document = T.Document(id=1, access_hash=0, file_reference=b"", date=None, mime_type="application/zip", size=20, dc_id=1, attributes=[]); HIST[80].file = NS(name="a.zip")
    try: await m._t_read_file(cfg, "@durov", message_id=81); raise SystemExit("zip read")
    except M.ToolError: pass
    print("read_file ok")

    # download_file: off by default; then a link whose pieces add up to the file
    try: await m._call("download_file", {"chat": "@durov", "message_id": 81}); raise SystemExit("download without allow_download")
    except M.ToolError as e: assert "allow_download" in str(e)
    blob = bytes(range(256)) * 4096  # 1 MB
    blob += b"tail"
    async def iter_download(media, offset=0, limit=None, request_size=None, file_size=None):
        assert media is HIST[80].document and limit == 1 and file_size == len(blob)
        yield memoryview(blob)[offset:offset + request_size]
    m._tg.iter_download = iter_download
    HIST[80].file = NS(name="a.zip", size=len(blob))
    m.config.update(allow_download=True, server_url="https://relay.example/", account_name="личный", audit_log=False)
    assert "download_file" in [t["name"] for t in m._tools(m._cfg())]
    out = await m._call("download_file", {"chat": "@durov", "message_id": 81})
    link = out.splitlines()[-1]
    assert link.startswith("https://relay.example/file/%D0%BB") and str(len(blob)) in out, out
    token = link.rsplit("/", 1)[-1]
    assert len(token) == 43
    got = b""
    while len(got) < len(blob):
        piece = await m._file_piece(token, len(got))
        assert piece["name"] == "a.zip" and piece["size"] == len(blob)
        got += base64.b64decode(piece["data"])
    assert got == blob
    async def refused(tok, offset=0):
        try: await m._file_piece(tok, offset)
        except M.ToolError: return True
    assert await refused("x" * 43) and await refused(None) and await refused(token, 5) and await refused(token, -M.FILE_CHUNK)
    m._files[token]["at"] -= M.FILE_LINK_TTL + 1
    assert await refused(token) and not await refused(token, M.FILE_CHUNK), "expired links only finish what they began"
    m.config.update(allow_download=False)
    assert await refused(token, M.FILE_CHUNK), "turning the switch off kills open links"
    print("download_file ok")

    # folders
    existing = T.DialogFilter(id=2, title=T.TextWithEntities(text="Work", entities=[]), pinned_peers=[], include_peers=[T.InputPeerUser(5, 0)], exclude_peers=[], groups=True)
    sent_f = []
    async def call3(req):
        if isinstance(req, F.messages.GetDialogFiltersRequest): return T.messages.DialogFilters(filters=[T.DialogFilterDefault(), existing])
        if isinstance(req, F.messages.UpdateDialogFilterRequest): sent_f.append(req); return True
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call3(req)
    out = await m._t_edit_folder(cfg, "create", title="Friends", emoji="🎉", add_chats=["@durov"])
    r = sent_f[-1]; assert r.id == 3 and r.filter.title.text == "Friends" and r.filter.emoticon == "🎉" and len(r.filter.include_peers) == 1, out
    out = await m._t_edit_folder(cfg, "update", folder_id=2, remove_chats=[], include=["contacts"], exclude=["muted"])
    r = sent_f[-1]; assert r.filter.contacts and not r.filter.groups and r.filter.exclude_muted, out
    try: await m._t_edit_folder(cfg, "create", title="Empty"); raise SystemExit("empty folder")
    except M.ToolError: pass
    m._tg.dialogs = [NS(id=7, entity=T.User(id=7, first_name="Ann"), name="Ann", input_entity=T.InputPeerUser(7, 0))]
    out = await m._t_list_folders(cfg); print(out)
    assert "folder 2: Work" in out and "takes all: contacts" in out and "leaves out: muted" in out
    print("folders ok")

    # inline
    class R:
        def __init__(s, i): s.type, s.title, s.description, s.url, s.result = "article", f"Res {i}", "d", None, NS(send_message=NS(message=f"text {i}"))
        async def click(s, peer, **kw): return NS(id=900)
    class Results(list): next_offset = "n2"
    async def iq(bot, q, entity=None, offset=None): return Results([R(1), R(2)])
    m._tg.inline_query = iq
    out = await m._t_inline_query(cfg, "@durov", "cats")
    assert "1. [article] Res 1 — d | sends: text 1" in out and 'offset="n2"' in out, out
    out = await m._t_send_inline_result(cfg, "@durov", "@durov", 2, query="cats")
    assert out == "Sent: #900"
    print("inline ok")

    # tool lists and gates
    names = [t["name"] for t in M.READ_TOOLS + M.WRITE_TOOLS + M.MANAGE_TOOLS]
    assert len(names) == len(set(names)), "duplicate tool names"
    missing = [n for n in names if not hasattr(m, f"_t_{n}")]
    assert not missing, missing
    try: await m._call("create_chat", {"kind": "group", "title": "x"}); raise SystemExit("manage not gated")
    except M.ToolError as e: assert "allow_manage" in str(e)
    print(len(names), "tools, all implemented and gated")
asyncio.run(main())
