# Module tests

`./run.sh` creates a local venv with Telethon, copies `hikka/tgmcp.py` into a fake Hikka package (`hk/`) and runs
the scripts:

| Script | Covers |
| --- | --- |
| `t.py` | the fake client and shared helpers; links, dates, profile, unread, history paging |
| `t2.py` | search, shared media, pictures, gifts, stories |
| `t3.py` | sending, files, buttons, inline bots, folders, every tool implemented and gated by its switch |
| `t4.py` | channels, comments, direct messages, stories, creating and managing chats |
| `t5.py` | approvals (bot, log-group fallback, confirm_id), hidden chats, allowlist, rate limit, polls, privacy, sessions, gifts |
| `t6.py` | global search, chat settings, topics, message details, deleting chats |
| `t7.py` | waiting for messages, close friends, dice labels |
| `t8.py` | the log group: made, muted, archived, hidden from the agent, approvals answered there |
