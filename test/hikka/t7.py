import asyncio
from types import SimpleNamespace as NS
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE

async def main():
    m = mod(); cfg = m._cfg()
    last = HIST[-1].id
    async def later():
        await asyncio.sleep(0.5)
        import copy; new = copy.copy(HIST[-1]); new.id = last + 1; new.message = "ответ бота"; new.out = False
        HIST.append(new)
    asyncio.ensure_future(later())
    out = await m._t_wait_messages(cfg, "@durov", timeout=5)
    print(out); assert "ответ бота" in out and f"after_id={last+1}" in out
    out = await m._t_wait_messages(cfg, "@durov", after_id=last + 1, timeout=3)
    print(out); assert "Nothing new" in out
    reqs = []
    async def call(req):
        reqs.append(req)
        if isinstance(req, F.contacts.GetContactsRequest):
            return NS(users=[T.User(id=7, first_name="Ann", close_friend=True), T.User(id=8, first_name="Bob")])
        return True
    m._tg.__class__.__call__ = lambda self, req: call(req)
    print(await m._t_manage_contacts(cfg, "close_friends"))
    print(await m._t_manage_contacts(cfg, "close_friends_remove", users=["@durov"]))
    assert reqs[-1].id == []
    tools = {t["name"] for t in m._tools(m._cfg())}; assert "wait_messages" in tools
asyncio.run(main())
from telethon.tl.custom.message import Message
mm = Message(id=1, peer_id=T.PeerUser(1), date=BASE, message="", media=T.MessageMediaDice(value=53, emoticon="🎰"))
assert M._media(mm) == "[🎰 53]", M._media(mm)
print("dice label ok")
