import asyncio, json, base64
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M

UTC = timezone.utc
P = M._parse_link
assert P("hello") is None
assert P("https://t.me/durov") == ("@durov", None, None)
assert P("t.me/durov/123") == ("@durov", 123, None)
assert P("https://t.me/c/1234567/89") == (-1000001234567, 89, None)
assert P("https://t.me/c/1234567/45/89") == (-1000001234567, 89, 45)
assert P("https://t.me/somegroup/12?thread=7") == ("@somegroup", 12, 7)
assert P("https://t.me/s/durov/5") == ("@durov", 5, None)
assert P("https://t.me/+AbCdEf") == (("invite", "AbCdEf"), None, None)
assert P("https://t.me/joinchat/XyZ") == (("invite", "XyZ"), None, None)
assert P("t.me/+79991234567") == ("+79991234567", None, None)
assert P("tg://resolve?domain=durov&post=3") == ("@durov", 3, None)
assert P("tg://privatepost?channel=555&post=9") == (-1000000000555, 9, None)
assert P("tg://user?id=42") == (42, None, None)
assert P("https://durov.t.me") == ("@durov", None, None)
for bad in ("https://t.me/nft/PlushPepe-1", "https://t.me/addstickers/x", "https://t.me/"):
    try: P(bad); raise SystemExit("no error " + bad)
    except M.ToolError: pass
now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
msk = timezone(timedelta(hours=3))
assert M._when("3h", msk, now) == now - timedelta(hours=3)
assert M._when("2d", msk, now) == now - timedelta(days=2)
assert M._when("today", msk, now) == datetime(2026, 12, 15, 0, 0, tzinfo=msk)
assert M._when("yesterday", msk, now) == datetime(2026, 12, 14, 0, 0, tzinfo=msk)
assert M._when("2026-12-14", msk) == datetime(2026, 12, 14, tzinfo=msk)
assert M._when("2026-12-14T18:30Z", msk) == datetime(2026, 12, 14, 18, 30, tzinfo=UTC)
try: M._when("вчера вечером", msk); raise SystemExit("no date error")
except M.ToolError: pass
print("links/dates ok")

# ── fake client ──
BASE = datetime(2026, 12, 1, tzinfo=UTC)
def msg(i, chat=-1, out=False, **kw):
    d = dict(id=i, date=BASE + timedelta(hours=i), out=out, sender=NS(first_name="Ann", last_name=None), sender_id=7,
             chat=None, chat_id=chat, fwd_from=None, reply_to=None, action=None, media=None, message=f"m{i}",
             edit_date=None, grouped_id=None, entities=None, photo=None)
    d.update(kw); return NS(**d)
HIST = [msg(i) for i in range(1, 101)]

class TL(list):
    total = None

class Client:
    def __init__(self): self.dialogs = []; self.calls = []; self.cache = {"@durov": T.InputPeerUser(7, 0), "me": T.InputPeerSelf()}
    async def get_input_entity(self, x):
        if x in self.cache: return self.cache[x]
        raise ValueError("nope")
    async def get_me(self): return NS(id=1)
    async def iter_dialogs(self, limit=None, archived=None):
        for d in self.dialogs: yield d
    async def get_messages(self, peer, limit=None, offset_id=0, min_id=0, max_id=0, reverse=False, offset_date=None, ids=None, reply_to=None, **kw):
        self.calls.append(dict(limit=limit, offset_id=offset_id, min_id=min_id, reverse=reverse, offset_date=offset_date))
        if ids is not None: return next((m for m in HIST if m.id == ids), None)
        ms = [m for m in HIST if m.id > min_id and (not max_id or m.id < max_id)]
        if reverse:
            ms = [m for m in ms if (not offset_id or m.id > offset_id) and (not offset_date or m.date > offset_date)]
            return TL(ms[:limit])
        ms = [m for m in ms if (not offset_id or m.id < offset_id) and (not offset_date or m.date < offset_date)]
        r = TL(list(reversed(ms))[:limit]); r.total = len(ms); return r

def mod():
    m = M.TgMcpMod(); m._tg = Client(); m._me = NS(id=1)
    m.strings = lambda k: M.TgMcpMod.strings[k]
    m.config.update(account_name="a", server_url="x", relay_token="y", timezone="UTC")
    return m
cfg_of = lambda m: m._cfg()

async def main():
    m = mod(); m._tg.cache[-1000001234567] = T.InputPeerChannel(1234567, 0); cfg = cfg_of(m)
    out = await m._t_read_messages(cfg, "@durov", limit=5)
    assert out.splitlines()[0].startswith("#96") and out.splitlines()[-1] == "— older: before_id=96", out
    out = await m._t_read_messages(cfg, "https://t.me/c/1234567/50", limit=5)
    ids = [l.split()[0] for l in out.splitlines()[:-1]]
    assert ids == ["#48", "#49", "#50", "#51", "#52"], out
    assert out.splitlines()[-1] == "— older: before_id=48; newer: after_id=52", out
    out = await m._t_read_messages(cfg, "@durov", limit=3, since="2026-12-03", until="2026-12-03 05:30")
    # ids with date ≥ Dec 3 00:00 → i ≥ 48; until 05:30 → i ≤ 53
    assert [l.split()[0] for l in out.splitlines()[:-1]] == ["#49", "#50", "#51"], out
    assert out.endswith("newer: after_id=51"), out
    out = await m._t_read_messages(cfg, "@durov", limit=10, since="2026-12-03", until="2026-12-03 03:30")
    assert out.endswith("no more messages in this range"), out
    print("read_messages ok")

    # resolve fallback through dialogs
    m._tg.dialogs = [NS(id=-1000000000999, input_entity="PEER999")]
    assert await m._resolve("999") == "PEER999"
    try: await m._resolve(12345); raise SystemExit("resolved unknown")
    except M.ToolError: pass

    # get_unread
    u = T.User(id=7, first_name="Ann", username="ann")
    later = datetime.now(UTC) + timedelta(days=1)
    mk = lambda id, ent, unread, mute=None, read=0: NS(id=id, entity=ent, name=tl_name(ent), unread_count=unread, unread_mentions_count=0,
                                                 input_entity=id, dialog=NS(unread_mark=False, read_inbox_max_id=read, notify_settings=NS(mute_until=mute)))
    m._tg.dialogs = [mk(1, T.User(id=1, first_name="me"), 3), mk(7, u, 4, read=96), mk(-100, T.Channel(id=100, title="News", photo=None, date=None), 50, mute=later),
                     mk(-5, T.Chat(id=5, title="Grp", photo=None, participants_count=3, date=None, version=1), 0)]
    out = await m._t_get_unread(cfg, per_chat=2)
    assert "1 chats with unread messages (4 messages)" in out and "#99" in out and "#100" in out and "#98" not in out, out
    assert "+2 earlier unread: read_messages chat=7 before_id=99" in out and "1 muted chats" in out, out
    out = await m._t_get_unread(cfg, muted=True, types=["channel"], per_chat=0)
    assert "News" in out and "Ann" not in out, out
    print("get_unread ok")

    # gifts
    rar = getattr(T, "StarGiftAttributeRarity")
    uniq = T.StarGiftUnique(id=1, gift_id=2, title="Plush Pepe", slug="PlushPepe-12", num=12, availability_issued=100, availability_total=3000,
        attributes=[T.StarGiftAttributeModel(name="Gold", document=T.DocumentEmpty(1), rarity=rar(permille=12)),
                    T.StarGiftAttributeBackdrop(name="Onyx", backdrop_id=1, center_color=0, edge_color=0, pattern_color=0, text_color=0, rarity=T.StarGiftAttributeRarityLegendary())],
        value_usd_amount=1234500)
    sticker = T.Document(id=1, access_hash=0, file_reference=b"", date=None, mime_type="application/x-tgsticker", size=1, dc_id=1,
                         attributes=[T.DocumentAttributeSticker(alt="🧸", stickerset=T.InputStickerSetEmpty())])
    plain = T.StarGift(id=3, sticker=sticker, stars=15, convert_stars=13)
    res = NS(count=2, gifts=[T.SavedStarGift(date=BASE, gift=uniq, from_id=T.PeerUser(7), message=T.TextWithEntities("hi", [])),
                             T.SavedStarGift(date=BASE, gift=plain, name_hidden=True)], next_offset="abc", users=[u], chats=[])
    async def call(req):
        assert isinstance(req, F.payments.GetSavedStarGiftsRequest); return res
    m._tg.__class__.__call__ = lambda self, req: call(req)
    out = await m._t_get_gifts(cfg, "@durov")
    assert "NFT «Plush Pepe #12» https://t.me/nft/PlushPepe-12 | model Gold (1.2%), backdrop Onyx (legendary)" in out, out
    assert "value ≈ $12,345" in out and "from Ann @ann" in out and "message: hi" in out and "🧸 gift — 15★" in out and "from hidden" in out and 'offset="abc"' in out, out
    print(out); print("gifts ok")

    # view_media with a photo album
    jpeg = b"\xff\xd8\xff" + b"0" * 100
    photo = T.Photo(id=1, access_hash=0, file_reference=b"", date=BASE, sizes=[T.PhotoSize("y", 1, 1, 100)], dc_id=1)
    for i in (60, 61): HIST[i - 1].media = T.MessageMediaPhoto(photo=photo); HIST[i - 1].grouped_id = 9; HIST[i - 1].photo = photo
    async def dl(media, file=None, thumb=None): return jpeg
    m._tg.download_media = dl
    out = await m._t_view_media(cfg, "https://t.me/durov/60")
    assert [b["type"] for b in out] == ["text", "image", "text", "image"] and out[1]["mimeType"] == "image/jpeg", out
    try: await m._t_view_media(cfg, "@durov", message_id=1, story_id=2); raise SystemExit("two sources")
    except M.ToolError: pass
    print("view_media ok")

    # profile
    user = T.User(id=7, first_name="Ann", username=None, phone="88801234567", premium=True, contact=True,
                  usernames=[T.Username("ann", editable=True, active=True), T.Username("crown", editable=False, active=True)],
                  status=T.UserStatusRecently(), photo=T.UserProfilePhoto(photo_id=1, dc_id=1),
                  emoji_status=T.EmojiStatusCollectible(collectible_id=1, document_id=1, title="Plush Pepe #12", slug="PlushPepe-12",
                                                        pattern_document_id=1, center_color=0, edge_color=0, pattern_color=0, text_color=0))
    full = NS(full_user=T.UserFull(id=7, settings=T.PeerSettings(), notify_settings=T.PeerNotifySettings(), common_chats_count=1,
                                   about="bio here", birthday=T.Birthday(5, 3, 1999), stargifts_count=2, personal_channel_id=55,
                                   stars_rating=T.StarsRating(level=3, current_level_stars=0, stars=0)),
              chats=[T.Channel(id=55, title="Ann blog", photo=None, date=None, username="annblog")], users=[user])
    async def call2(req):
        if isinstance(req, F.users.GetFullUserRequest): return full
        if isinstance(req, F.messages.GetCommonChatsRequest): return NS(chats=[T.Chat(id=5, title="Grp", photo=None, participants_count=3, date=None, version=1)])
        if isinstance(req, F.photos.GetUserPhotosRequest): return NS(count=4, photos=[photo])
        if isinstance(req, F.messages.GetSearchCountersRequest): return [NS(count=c) for c in (3, 0, 1, 7, 0, 0, 0, 0)]
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call2(req)
    async def ge(p): return user
    async def dpp(e, file=None, download_big=False): return jpeg
    m._tg.get_entity, m._tg.download_profile_photo = ge, dpp
    out = await m._t_get_profile(cfg, "@durov")
    text = out[0]["text"]; print(text)
    for want in ("@ann, @crown (collectible NFT username (Fragment))", "+88801234567 (anonymous Fragment number, NFT)",
                 "NFT gift worn as emoji status: Plush Pepe #12 — https://t.me/nft/PlushPepe-12", "birthday: 05.03.1999",
                 "personal channel: Ann blog @annblog", "gifts on profile: 2", "Stars rating: level 3", "Grp (-5)",
                 "profile photos: 4", "photos 3, files 1, links 7", "last seen recently"):
        assert want in text, want
    assert out[1]["type"] == "image"
    print("profile ok")

    # _handle wraps lists and strings
    sent = []
    class WS:
        async def send_json(self, d): sent.append(d)
    async def fake_call(name, args): return [{"type": "text", "text": "x" * (M.MAX_TEXT + 5)}, {"type": "image", "data": "AA", "mimeType": "image/png"}]
    m._call = fake_call
    await m._handle(WS(), {"id": "1", "name": "view_media", "arguments": {}})
    assert sent[0]["content"][0]["text"].endswith("(cut: ask for fewer items)") and sent[0]["content"][1]["type"] == "image"
    print("handle ok")

from telethon import utils as tu
tl_name = tu.get_display_name
if __name__ == '__main__': asyncio.run(main())
