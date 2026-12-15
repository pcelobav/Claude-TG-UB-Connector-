import asyncio
from types import SimpleNamespace as NS
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE
async def main():
    m = mod(); m.config["allow_manage"] = True; cfg = m._cfg()
    reqs = []
    chan = T.Channel(id=10, title="New", photo=None, date=None, broadcast=True, access_hash=1)
    async def call(req):
        reqs.append(req)
        if isinstance(req, F.stories.SendStoryRequest): return T.Updates(updates=[T.UpdateStoryID(id=42, random_id=1)], users=[], chats=[], date=BASE, seq=0)
        if isinstance(req, F.channels.CreateChannelRequest): return NS(chats=[chan])
        if isinstance(req, F.messages.ExportChatInviteRequest): return NS(link="https://t.me/+abc")
        if isinstance(req, F.channels.UpdateUsernameRequest): return True
        if isinstance(req, F.channels.InviteToChannelRequest): return True
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call(req)
    async def ftm(src, **kw): return None, T.InputMediaUploadedPhoto(file=T.InputFile(1, 1, "a.jpg", "")), True
    async def pmt(t, mode): return t, []
    m._tg._file_to_media, m._tg._parse_message_text = ftm, pmt
    out = await m._t_post_story(cfg, file_base64="/9j/AA==", file_name="a.jpg", caption="hi", privacy="close_friends", period_hours=12)
    r = reqs[-1]; assert isinstance(r.privacy_rules[0], T.InputPrivacyValueAllowCloseFriends) and r.period == 43200 and r.caption == "hi" and isinstance(r.peer, T.InputPeerSelf), r
    assert "id 42" in out, out
    out = await m._t_create_chat(cfg, "channel", "New", about="a", username="@newchan")
    cr = [x for x in reqs if isinstance(x, F.channels.CreateChannelRequest)][0]
    assert cr.broadcast and not cr.megagroup and "https://t.me/+abc" in out and "t.me/newchan" in out, out
    print(out)
    async def ge(p): return chan
    m._tg.get_entity = ge
    ea = []
    async def edit_admin(e, u, **kw): ea.append(kw)
    m._tg.edit_admin = edit_admin
    out = await m._t_manage_members(cfg, "@durov", "promote", ["@durov"], title="Ред"); print("RESULT", out)
    assert ea[-1]["post_messages"] and ea[-1]["delete_messages"] and not ea[-1]["add_admins"] and ea[-1]["title"] == "Ред", ea
    print(out, "\nstory/create/promote ok")
asyncio.run(main())
