import asyncio
from types import SimpleNamespace as NS
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, BASE

GROUP = T.Channel(id=555, title="TgMcp log · a", photo=T.ChatPhotoEmpty(), date=BASE, megagroup=True, access_hash=9)
LOG_ID = -1000000000555

async def main():
    m = mod(); m.config.update(allow_send=True, allow_account=True, confirm=["account"], confirm_wait=5)
    reqs, sent, folders = [], [], []
    async def call(req):
        reqs.append(req)
        if isinstance(req, F.channels.CreateChannelRequest): return NS(chats=[GROUP])
        if isinstance(req, F.account.UpdateProfileRequest): return True
        return True
    m._tg.__class__.__call__ = lambda self, req: call(req)
    async def send_message(peer, text, **kw):
        sent.append((peer, text, kw)); return NS(id=700 + len(sent))
    m._tg.send_message = send_message
    async def edit_folder(e, f): folders.append((e, f))
    m._tg.edit_folder = edit_folder
    entities = {}
    async def get_entity(x):
        if x in entities: return entities[x]
        raise ValueError("gone")
    m._tg.get_entity = get_entity

    # Audit: the group is made once, muted forever, archived, and gets the log line silently.
    cfg = m._cfg(); assert cfg.log_to == "group"
    await m._audit(cfg, "send_message", {"chat": "@x", "text": "hi"}, "Sent: #1")
    creates = [r for r in reqs if isinstance(r, F.channels.CreateChannelRequest)]
    assert len(creates) == 1 and creates[0].megagroup and "TgMcp log" in creates[0].title
    mute = [r for r in reqs if isinstance(r, F.account.UpdateNotifySettingsRequest)][0]
    assert mute.settings.mute_until == M.MUTE_FOREVER
    assert folders == [(GROUP, 1)], folders
    assert sent[0][0] is GROUP and "TgMcp log" in sent[0][1]  # the greeting
    assert sent[1][0] is GROUP and "send_message" in sent[1][1] and sent[1][2]["silent"] is True
    assert m.get("log_chat") == LOG_ID and m._log_id == LOG_ID
    entities[LOG_ID] = GROUP
    await m._audit(cfg, "edit_message", {"chat": "@x"}, "ok")
    assert len([r for r in reqs if isinstance(r, F.channels.CreateChannelRequest)]) == 1, "made once"
    print("log group made, muted, archived; log lines go there")

    # The agent never sees it.
    assert LOG_ID in await m._hidden()
    try: await m._target(LOG_ID); raise SystemExit("log group visible")
    except M.ToolError: pass
    print("log group hidden from the agent")

    # No bot: the approval request goes to the group; the owner's reply there approves it.
    m._ws = None
    async def answer():
        await asyncio.sleep(0.1)
        req_msg = sent[-1]
        assert req_msg[0] is GROUP and "Reply to this message" in req_msg[1], req_msg
        await m._on_owner_answer(NS(chat_id=LOG_ID, message=NS(reply_to=NS(reply_to_msg_id=700 + len(sent)), message="yes")))
    asyncio.ensure_future(answer())
    out = await m._call("update_profile", {"first_name": "B"})
    assert out.startswith("Profile changed"), out
    print("approval through the log group ok")

    # Deleted by the owner: a new one is made next time.
    entities.clear()
    await m._audit(cfg, "send_message", {"chat": "@x"}, "ok")
    assert len([r for r in reqs if isinstance(r, F.channels.CreateChannelRequest)]) == 2
    print("deleted log group is made again")

    # log_to = bot: nothing goes to a group.
    await asyncio.sleep(0.1)  # let the audit of the call above finish
    m2 = mod(); m2.config.update(log_to="bot")
    async def no_create(req): raise AssertionError("no group with log_to=bot")
    m2._tg.__class__.__call__ = lambda self, req: no_create(req)
    sent_ws = []
    class WS:
        async def send_json(self, d): sent_ws.append(d)
    m2._ws = WS()
    await m2._audit(m2._cfg(), "send_message", {"chat": "@x"}, "ok")
    assert sent_ws and sent_ws[0]["type"] == "audit"
    print("log_to=bot ok")

asyncio.run(main())
