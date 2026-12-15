import asyncio, json
from types import SimpleNamespace as NS
from datetime import datetime, timezone
from telethon.tl import types as T, functions as F
import hk.modules.tgmcp as M
from t import mod, HIST, BASE

class WS:
    def __init__(s, mod, auto=None, deliver=True): s.sent, s.mod, s.auto, s.deliver = [], mod, auto, deliver
    async def send_json(s, d):
        s.sent.append(d)
        if d["type"] == "confirm":
            fut = s.mod._confirm_status.get(d["id"])
            if fut: fut.set_result(s.deliver)
            if s.auto is not None:
                asyncio.get_event_loop().call_later(0.05, s.mod._settle_confirm, d["id"], s.auto)

async def main():
    # tool list: confirm_id on action tools, gated groups hidden by default
    m = mod(); cfg = m._cfg()
    names = {t["name"] for t in m._tools(cfg)}
    assert "update_profile" not in names and "list_sessions" not in names and "send_gift" not in names and "send_message" not in names
    m.config.update(allow_send=True, allow_account=True, allow_security=True, allow_payments=True, allow_manage=True)
    tools = {t["name"]: t for t in m._tools(m._cfg())}
    assert "confirm_id" in tools["send_message"]["inputSchema"]["properties"] and "confirm_id" not in tools["read_messages"]["inputSchema"]["properties"]
    assert "confirm_id" not in M.WRITE_TOOLS[0]["inputSchema"]["properties"], "shared schema mutated"
    all_names = [t["name"] for t in tools.values()]
    missing = [n for n in all_names if not hasattr(m, f"_t_{n}")]
    assert not missing, missing
    print(len(all_names), "agent tools with everything on, all implemented")

    # confirmation through the bot: approved
    m.config.update(confirm=["account"], confirm_wait=5, audit_log=True, log_to="bot")
    calls = []
    async def call(req):
        calls.append(req)
        if isinstance(req, F.account.UpdateProfileRequest): return True
        raise AssertionError(req)
    m._tg.__class__.__call__ = lambda self, req: call(req)
    m._ws = WS(m, auto=True)
    out = await m._call("update_profile", {"bio": "AI here"})
    assert out.startswith("Profile changed: bio") and calls[-1].about == "AI here", out
    kinds = [d["type"] for d in m._ws.sent]
    assert kinds[0] == "confirm" and "bio: AI here" in m._ws.sent[0]["text"], m._ws.sent
    await asyncio.sleep(0.05)
    assert m._ws.sent[-1]["type"] == "audit" and "update_profile" in m._ws.sent[-1]["text"], m._ws.sent
    # declined
    m._ws = WS(m, auto=False)
    try: await m._call("update_profile", {"bio": "x"}); raise SystemExit("declined ran")
    except M.ToolError as e: assert "declined" in str(e)
    # timeout → confirm_id, then the same call with confirm_id after approval
    m.config["confirm_wait"] = 5
    m._ws = WS(m, auto=None)
    M_wait = m._cfg
    m._cfg = lambda: (lambda c: (setattr(c, "confirm_wait", 0.1), c)[1])(M_wait())
    try: await m._call("update_profile", {"bio": "later"}); raise SystemExit("no wait")
    except M.ToolError as e:
        msg = str(e); cid = msg.split('confirm_id="')[1].split('"')[0]
    try: await m._call("update_profile", {"bio": "other", "confirm_id": cid}); raise SystemExit("other args accepted")
    except M.ToolError as e: assert "different call" in str(e)
    m._settle_confirm(cid, True)
    out = await m._call("update_profile", {"bio": "later", "confirm_id": cid})
    assert calls[-1].about == "later"
    try: await m._call("update_profile", {"bio": "later", "confirm_id": cid}); raise SystemExit("reused confirm")
    except M.ToolError as e: assert "unknown" in str(e)
    m._cfg = M_wait
    print("confirm via bot ok (approve, decline, wait + confirm_id, one use)")

    # fallback to Saved Messages when the bot does not deliver; owner replies «да»
    m._ws = WS(m, deliver=False)
    saved = []
    async def send_message(peer, text, **kw):
        saved.append((peer, text)); return NS(id=4242, date=BASE, chat_id=1)
    m._tg.send_message = send_message
    async def answer():
        await asyncio.sleep(0.1)
        await m._on_owner_answer(NS(chat_id=1, message=NS(reply_to=NS(reply_to_msg_id=4242), message="Да")))
    asyncio.ensure_future(answer())
    out = await m._call("update_profile", {"first_name": "Bot"})
    assert saved[0][0] == "me" and "Reply to this message" in saved[0][1] and calls[-1].first_name == "Bot"
    # the agent cannot answer in Saved Messages: replies there are refused
    try: await m._t_send_message(m._cfg(), "me", "да", reply_to=4242); raise SystemExit("agent replied in saved")
    except M.ToolError: pass
    print("confirm via Saved Messages ok")

    # the agent can't press the owner's approval buttons
    HIST[89].reply_markup = T.ReplyInlineMarkup(rows=[T.KeyboardInlineButtonRow(buttons=[
        T.KeyboardInlineButton(text="✅", type=T.InlineButtonTypeCallback(data=b"mcp:abc:y"))])])
    try: await m._t_press_button(m._cfg(), "@durov", 1, message_id=90); raise SystemExit("pressed approval")
    except M.ToolError as e: assert "approval" in str(e)
    print("approval buttons protected")

    # hidden chats, allowlist, rate limit
    m2 = mod(); m2.config.update(hidden_chats=["@durov"], allow_send=True)
    try: await m2._target("@durov"); raise SystemExit("hidden visible")
    except M.ToolError as e: assert "hidden" in str(e)
    m3 = mod(); m3._tg.cache["@other"] = T.InputPeerUser(9, 0)
    m3.config.update(send_allowlist=["@other"], max_sends_per_hour=2)
    cfg3 = m3._cfg()
    try: await m3._dest(cfg3, "@durov"); raise SystemExit("allowlist ignored")
    except M.ToolError as e: assert "send_allowlist" in str(e)
    await m3._dest(cfg3, "@other"); await m3._dest(cfg3, "me")
    try: await m3._dest(cfg3, "@other"); raise SystemExit("rate ignored")
    except M.ToolError as e: assert "2 per hour" in str(e)
    print("hidden / allowlist / rate limit ok")

    # payments gate on paid sends
    m4 = mod(); m4.config.update(allow_send=True)
    try: await m4._call("send_message", {"chat": "@durov", "text": "x", "allow_paid_stars": 10}); raise SystemExit("paid without allow")
    except M.ToolError as e: assert "allow_payments" in str(e)

    # poll send + render + vote
    m5 = mod(); cfg5 = m5._cfg(); files = []
    async def send_file(peer, media, **kw):
        files.append(media); return NS(id=700, chat_id=1, media=None)
    m5._tg.send_file = send_file
    await m5._t_send_poll(cfg5, "@durov", "Чай или кофе?", ["Чай", "Кофе"], quiz=True, correct=2, explanation="кофе")
    p = files[-1]; assert p.poll.question.text == "Чай или кофе?" and p.correct_answers == [1] and p.poll.quiz
    poll = T.Poll(id=1, question=T.TextWithEntities("Q?", []), answers=[T.PollAnswer(T.TextWithEntities("A", []), b"\x00"), T.PollAnswer(T.TextWithEntities("B", []), b"\x01")], hash=0)
    HIST[94].media = T.MessageMediaPoll(poll=poll, results=T.PollResults(results=[T.PollAnswerVoters(option=b"\x00", voters=3, chosen=True), T.PollAnswerVoters(option=b"\x01", voters=1)], total_voters=4))
    line = m5._line(cfg5, HIST[94]); assert "[poll] Q?: 1) A 3*; 2) B 1 (voters 4)" in line, line
    votes = []
    async def call5(req):
        votes.append(req); return None
    m5._tg.__class__.__call__ = lambda self, req: call5(req)
    out = await m5._t_vote_poll(cfg5, "@durov", ["b"], message_id=95)
    assert votes[-1].options == [b"\x01"] and out == "Voted: B", out
    print("polls ok")

    # privacy, sessions, gifts, emoji status
    reqs = []
    async def call6(req):
        reqs.append(req)
        if isinstance(req, F.account.SetPrivacyRequest):
            return NS(rules=[T.PrivacyValueDisallowUsers(users=[7]), T.PrivacyValueAllowContacts()], users=[T.User(id=7, first_name="Ann")])
        if isinstance(req, F.account.GetAuthorizationsRequest):
            mk = lambda h, cur: T.Authorization(hash=h, device_model="Phone", platform="iOS", system_version="18", api_id=1, app_name="Telegram", app_version="11", date_created=BASE, date_active=BASE, ip="1.2.3.4", country="RU", region="Msk", current=cur)
            return NS(authorizations=[mk(0, True), mk(55, False)])
        if isinstance(req, F.account.ResetAuthorizationRequest): return True
        if isinstance(req, F.payments.GetPaymentFormRequest): return NS(form_id=9, invoice=NS(prices=[NS(amount=25)]))
        if isinstance(req, F.payments.SendStarsFormRequest): return True
        if isinstance(req, F.payments.GetUniqueStarGiftRequest): return NS(gift=NS(id=777))
        if isinstance(req, F.account.UpdateEmojiStatusRequest): return True
        raise AssertionError(req)
    m5._tg.__class__.__call__ = lambda self, req: call6(req)
    out = await m5._t_set_privacy(cfg5, "last_seen", "contacts", deny_users=["@durov"])
    assert out == "last_seen: contacts − Ann", out
    out = await m5._t_list_sessions(cfg5); assert "hash 55" in out and "this userbot" in out
    try: await m5._t_terminate_session(cfg5, hash=0); raise SystemExit("own session")
    except M.ToolError: pass
    out = await m5._t_terminate_session(cfg5, hash="55"); assert reqs[-1].hash == 55, out
    out = await m5._t_send_gift(cfg5, "@durov", 123, message="С днём рождения")
    inv = reqs[-1].invoice; assert inv.gift_id == 123 and inv.message.text == "С днём рождения" and "25 ⭐" in out, out
    await m5._t_update_profile(cfg5, emoji_status="PlushPepe-12", emoji_status_until="1d")
    st = reqs[-1].emoji_status; assert isinstance(st, T.InputEmojiStatusCollectible) and st.collectible_id == 777 and st.until > datetime.now(timezone.utc)
    print("privacy / sessions / gifts / emoji status ok")

asyncio.run(main())
