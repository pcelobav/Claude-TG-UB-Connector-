import asyncio
from types import SimpleNamespace as NS
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE

async def main():
    m = mod(); cfg = m._cfg(); reqs = []
    async def call(req):
        reqs.append(req)
        if isinstance(req, F.contacts.SearchRequest):
            return NS(users=[T.User(id=5, first_name="Pavel", username="durov")], chats=[T.Channel(id=77, title="News", photo=T.ChatPhotoEmpty(), date=BASE, username="news", broadcast=True, participants_count=10)], my_results=[T.PeerUser(5)], results=[T.PeerChannel(77)])
        if isinstance(req, F.messages.GetPeerDialogsRequest):
            return NS(dialogs=[NS(peer=T.PeerUser(5), folder_id=None, pinned=False)])
        return True
    m._tg.__class__.__call__ = lambda self, req: call(req)
    async def edit_folder(e, f): reqs.append(F.folders.EditPeerFoldersRequest([]))
    m._tg.edit_folder = edit_folder
    async def get_entity(p): return T.User(id=5, first_name='Pavel', username='durov')
    m._tg.get_entity = get_entity
    async def delete_dialog(e, revoke=False): reqs.append(('del', revoke))
    m._tg.delete_dialog = delete_dialog
    out = await m._t_search_global(cfg, "durov"); print(out); assert "News" in out
    out = await m._t_chat_settings(cfg, "@durov", mute_minutes=60, archive=True, pin=True, mark_unread=True)
    print(out); kinds = {type(r).__name__ for r in reqs}
    assert {"UpdateNotifySettingsRequest", "EditPeerFoldersRequest", "ToggleDialogPinRequest", "MarkDialogUnreadRequest"} <= kinds, kinds
    try:
        out = await m._t_manage_topic(cfg, "@durov", "create", title="T"); print(out)
    except M.ToolError as e: print("topic:", e)
    try:
        out = await m._t_message_details(cfg, "@durov", 90); print(out[:300])
    except Exception as e: print("details:", type(e).__name__, e)
    try:
        out = await m._t_delete_chat(cfg, "@durov", clear_only=True); print(out)
    except Exception as e: print("delete:", type(e).__name__, e)
asyncio.run(main())
