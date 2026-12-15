import asyncio
from types import SimpleNamespace as NS
from datetime import datetime, timezone
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE

async def main():
    m = mod(); cfg = m._cfg()
    photo = T.Photo(id=1, access_hash=0, file_reference=b"", date=BASE, sizes=[], dc_id=1)
    st = T.StoryItem(id=3, date=BASE, expire_date=BASE, media=T.MessageMediaPhoto(photo=photo), caption="hello",
                     media_areas=[T.MediaAreaUrl(coordinates=T.MediaAreaCoordinates(0,0,0,0,0), url="https://x.y"),
                                  T.MediaAreaStarGift(coordinates=T.MediaAreaCoordinates(0,0,0,0,0), slug="Pepe-1")], close_friends=True)
    pinned = T.StoryItem(id=2, date=BASE, expire_date=BASE, media=T.MessageMediaPhoto(photo=photo), pinned=True)
    async def call(req):
        if isinstance(req, F.stories.GetPeerStoriesRequest): return NS(stories=NS(stories=[st]))
        if isinstance(req, F.stories.GetPinnedStoriesRequest): return NS(count=5, stories=[pinned])
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call(req)
    out = await m._t_get_stories(cfg, "@durov"); print(out)
    assert "close friends" in out and "link https://x.y" in out and "gift https://t.me/nft/Pepe-1" in out and "older: offset_id=2" in out

    ents = [T.MessageEntityUrl(0, 9), T.MessageEntityTextUrl(10, 4, "https://hidden.example")]
    HIST[9].entities = ents; HIST[9].message = "https://a here"
    HIST[9].get_entities_text = lambda: [(ents[0], "https://a"), (ents[1], "here")]
    HIST[9].web_preview = NS(url="https://a", title="A site")
    for i, mm in enumerate(HIST):
        if i != 9: mm.get_entities_text = lambda: []; mm.web_preview = None
    out = await m._t_get_shared_media(cfg, "@durov", kind="link", limit=2); print(out)
    assert "older: offset_id=99" in out and "100 in this chat" in out
    out = await m._t_get_shared_media(cfg, "@durov", kind="link", limit=1, offset_id=11); print(out)
    assert "links: https://a, https://hidden.example" in out, out
asyncio.run(main())
